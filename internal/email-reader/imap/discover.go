package imap

import (
	"context"
	"fmt"
	"log"
	"sort"
	"time"

	"emailroom/internal/shared/constants"

	goimap "github.com/emersion/go-imap"
)

// The watcher's whole job: hold the IDLE connection, learn which UIDs are new,
// and hand them to the shared processors. It fetches no message content.

// initDiscovery runs once per connection. On the first connection it also
// establishes the discovery cursor (from the Redis watermark, or from the
// initial fetch window on a cold start); on reconnects the in-memory cursor
// is kept and UIDs that failed in-process are redispatched.
func (w *Worker) initDiscovery(ctx context.Context) error {
	if !w.cursorReady {
		if err := w.initCursor(ctx); err != nil {
			return err
		}
		w.cursorReady = true
		// Also for a mailbox without new mail: otherwise its place would expire, and
		// mail that arrives while the service is down could be missed.
		w.persistWatermark()
		return nil
	}
	failed := sortedUIDs(w.marks.Failed())
	if len(failed) > 0 {
		log.Printf("[worker:%s] redispatching %d previously failed UIDs", w.email, len(failed))
	}
	if err := w.dispatch(ctx, failed); err != nil {
		return err
	}
	return w.discover(ctx)
}

func (w *Worker) initCursor(ctx context.Context) error {
	lastUID, err := w.redis.GetLastUID(ctx, w.email)
	if err != nil {
		return fmt.Errorf("get last UID: %w", err)
	}

	uidNext := uint32(1)
	if mb := w.imapClient.Mailbox(); mb != nil && mb.UidNext > 0 {
		uidNext = mb.UidNext
		if lastUID >= uidNext {
			log.Printf("[worker:%s] saved UID %d is past the end of the mailbox; it was recreated, starting over", w.email, lastUID)
			lastUID = 0
		}
	}

	if lastUID > 0 {
		log.Printf("[worker:%s] resuming after UID %d", w.email, lastUID)
		w.marks.Reset(lastUID)
		w.nextUID = lastUID + 1
		return w.discover(ctx)
	}

	// Cold start: look back over the initial window. Any UID below the
	// mailbox's current UIDNEXT that the window excludes is old news.
	criteria := goimap.NewSearchCriteria()
	criteria.Since = time.Now().Add(-w.initialFetchWindow())
	uids, err := w.imapClient.UidSearch(criteria)
	if err != nil {
		return fmt.Errorf("uid search: %w", err)
	}

	w.nextUID = uidNext
	if n := len(uids); n > 0 {
		sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
		if last := uids[n-1] + 1; last > w.nextUID {
			w.nextUID = last
		}
		// Everything below the window's first UID is outside the window.
		w.marks.Reset(uids[0] - 1)
	} else {
		w.marks.Reset(uidNext - 1)
		log.Printf("[worker:%s] no emails in the initial fetch window", w.email)
		return nil
	}

	log.Printf("[worker:%s] dispatching %d emails from the initial fetch window", w.email, len(uids))
	return w.dispatch(ctx, uids)
}

// discover finds UIDs >= nextUID and dispatches them.
//
// "UID SEARCH n:*" always includes the mailbox's highest UID even when n is
// beyond it (RFC 3501), which is why the result is filtered here — and why this
// is a search, not a fetch: asking for the message itself would re-download the
// newest mail on every poll.
func (w *Worker) discover(ctx context.Context) error {
	if w.nextUID == 0 {
		// No cursor yet (initial discovery failed). Searching from UID 0 would
		// dispatch the whole mailbox, so establish the cursor first.
		return w.initDiscovery(ctx)
	}
	criteria := goimap.NewSearchCriteria()
	seq := new(goimap.SeqSet)
	seq.AddRange(w.nextUID, 0)
	criteria.Uid = seq

	found, err := w.imapClient.UidSearch(criteria)
	if err != nil {
		return fmt.Errorf("uid search: %w", err)
	}
	uids := found[:0]
	for _, uid := range found {
		if uid >= w.nextUID {
			uids = append(uids, uid)
		}
	}
	if len(uids) == 0 {
		return nil
	}
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	log.Printf("[worker:%s] discovered %d new UIDs (from %d)", w.email, len(uids), w.nextUID)
	return w.dispatch(ctx, uids)
}

// dispatch hands UIDs to the processors. The jobs channel is bounded: when the
// processors fall behind, the send blocks, the watcher stops discovering, and
// the mail simply stays in IMAP (durable). That blocking is the backpressure.
func (w *Worker) dispatch(ctx context.Context, uids []uint32) error {
	w.undispatched.Store(int64(len(uids)))
	defer w.undispatched.Store(0)

	for _, uid := range uids {
		w.marks.Dispatch(uid)
		select {
		case w.jobs <- Job{Worker: w, UID: uid}:
		case <-ctx.Done():
			return ctx.Err()
		case <-w.stopCh:
			return nil
		}
		w.undispatched.Add(-1)
		if uid >= w.nextUID {
			w.nextUID = uid + 1
		}
		w.meter.Discovered(1)
	}
	return nil
}

// Backlog is B for this mailbox: UIDs discovered but not yet finished, plus
// those the watcher is still blocked on handing over.
func (w *Worker) Backlog() int64 {
	return int64(w.marks.InFlight()) + w.undispatched.Load()
}

// Handle runs one job on a processor goroutine. A failure is retried a few
// times (re-queued without blocking, so a full channel cannot deadlock the
// processor); after that the UID stops counting as backlog but pins the
// Redis watermark below it, so it is replayed on the next restart/reconnect
// rather than silently skipped.
func (w *Worker) Handle(ctx context.Context, job Job) {
	select {
	case <-w.stopCh:
		return // watcher gone; another pod resumes from the persisted watermark
	default:
	}

	err := w.process(ctx, job.UID)
	if err == nil {
		w.marks.Done(job.UID)
		w.persistWatermark()
		return
	}

	job.Attempt++
	log.Printf("[worker:%s] process UID %d failed (attempt %d/%d): %v",
		w.email, job.UID, job.Attempt, constants.MaxJobAttempts, err)
	if job.Attempt < constants.MaxJobAttempts {
		select {
		case w.jobs <- job:
			return // still in flight
		default:
		}
	}
	log.Printf("[worker:%s] giving up on UID %d for now; it will be retried on reconnect/restart", w.email, job.UID)
	w.marks.Fail(job.UID)
}

func (w *Worker) persistWatermark() {
	safe := w.marks.Safe()
	if safe == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.redis.SetLastUID(ctx, w.email, safe); err != nil {
		log.Printf("[worker:%s] update uid cache: %v", w.email, err)
	}
}

func sortedUIDs(in []uint32) []uint32 {
	sort.Slice(in, func(i, j int) bool { return in[i] < in[j] })
	return in
}
