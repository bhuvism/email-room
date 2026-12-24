package worker

import (
	"context"
	"encoding/json"
	"sync/atomic"

	"golang.org/x/sync/semaphore"
)

// Admitter decides when a message may start, by bytes rather than by count.
//
// Attachments span ~2,000:1 (a 50KB PDF to a 100MB scan), so "N messages at a
// time" is the wrong unit: size N for the p99 and concurrency collapses to 1;
// size it for the median and a few large ones OOM the pod. Instead a message
// acquires its wire size from a byte budget before any byte is fetched, and
// anything over the large threshold goes to a small, counted set of lanes.
//
// Constraints are per pod: when demand outruns them the answer is more pods,
// never more goroutines.
type Admitter struct {
	sem    *semaphore.Weighted
	budget int64
	large  chan struct{}
	thresh int64

	bytesInUse atomic.Int64
	largeInUse atomic.Int64
}

// NewAdmitter builds an admitter with a byte budget, a large-message threshold
// and a number of large lanes (all clamped to at least 1).
func NewAdmitter(budgetBytes, thresholdBytes int64, largeLanes int) *Admitter {
	if budgetBytes < 1 {
		budgetBytes = 1
	}
	if thresholdBytes < 1 {
		thresholdBytes = 1
	}
	if largeLanes < 1 {
		largeLanes = 1
	}
	return &Admitter{
		sem:    semaphore.NewWeighted(budgetBytes),
		budget: budgetBytes,
		large:  make(chan struct{}, largeLanes),
		thresh: thresholdBytes,
	}
}

// IsLarge reports whether a message of this size takes a large lane.
func (a *Admitter) IsLarge(size int64) bool { return size > a.thresh }

// Acquire blocks until a message of the given wire size may run, and returns
// the release func. Sizes over the threshold take a large lane (counted, not
// weighed). A weight larger than the whole budget is clamped to the budget —
// otherwise Acquire would block forever on a weight it can never be granted.
func (a *Admitter) Acquire(ctx context.Context, size int64) (func(), error) {
	if size < 0 {
		size = 0
	}
	if a.IsLarge(size) {
		select {
		case a.large <- struct{}{}:
			a.largeInUse.Add(1)
			return func() {
				a.largeInUse.Add(-1)
				<-a.large
			}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	w := size
	if w > a.budget {
		w = a.budget
	}
	if err := a.sem.Acquire(ctx, w); err != nil {
		return nil, err
	}
	a.bytesInUse.Add(w)
	return func() {
		a.bytesInUse.Add(-w)
		a.sem.Release(w)
	}, nil
}

// Occupancy is a point-in-time view for the scaling endpoint. Sustained
// saturation of either figure means pods, not goroutines, are short.
type Occupancy struct {
	BytesInUse  int64
	BudgetBytes int64
	LargeInUse  int64
	LargeLanes  int
}

func (a *Admitter) Occupancy() Occupancy {
	return Occupancy{
		BytesInUse:  a.bytesInUse.Load(),
		BudgetBytes: a.budget,
		LargeInUse:  a.largeInUse.Load(),
		LargeLanes:  cap(a.large),
	}
}

// messageWeight extracts what admission needs from an SQS body without a full
// decode: the attachment bytes, and whether they are known. Messages from
// older publishers (or Graph) don't carry sizes; they will fetch the whole
// message, so the caller must treat them as large.
func messageWeight(body string) (bytes int64, known bool) {
	var m struct {
		PartsKnown      bool  `json:"parts_known"`
		AttachmentBytes int64 `json:"attachment_bytes"`
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return 0, false
	}
	return m.AttachmentBytes, m.PartsKnown
}
