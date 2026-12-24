// Package metrics measures the three quantities the ingest scaling rule is
// built from — arrival rate λ, backlog B and service time W — and turns them
// into the concurrency the work requires:
//
//	C = (λ + B/T) × W × S
//
// Each pod samples its own λ/B/W and publishes them to Redis; /v1/scaling sums
// across pods, because KEDA polls a Service that reaches only one pod.
package metrics

import (
	"context"
	"log"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/redisstore"
)

// RequiredConcurrency is Little's Law with a backlog drain term.
//
//	lambda  arrival rate, msg/s
//	backlog messages discovered but not yet processed
//	wSec    average service time per message, seconds
//	drainT  seconds in which the backlog should clear
//	safety  headroom multiplier
func RequiredConcurrency(lambda, backlog, wSec, drainT, safety float64) float64 {
	if drainT <= 0 {
		drainT = constants.DefaultDrainTargetSeconds
	}
	return (lambda + backlog/drainT) * wSec * safety
}

// Meter holds one pod's λ and W estimates.
type Meter struct {
	discovered atomic.Int64

	mu         sync.Mutex
	lastCount  int64
	lambda     float64 // msg/s, EMA
	wMs        float64 // ms, EMA
	haveLambda bool
}

func NewMeter() *Meter { return &Meter{} }

// Discovered counts n messages the watchers found. Safe on a nil Meter.
func (m *Meter) Discovered(n int) {
	if m != nil {
		m.discovered.Add(int64(n))
	}
}

// Processed records one message's service time. Failures are recorded too:
// a 90-second timeout is exactly the sample W must not miss. Callers should
// time dequeue→persist only; including queue wait would make W grow with the
// backlog and turn the controller into an oscillator.
func (m *Meter) Processed(d time.Duration) {
	if m == nil {
		return
	}
	ms := float64(d) / float64(time.Millisecond)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.wMs == 0 {
		m.wMs = ms
		return
	}
	a := constants.ScalingEMAAlpha
	m.wMs = a*ms + (1-a)*m.wMs
}

// Tick folds the arrivals since the previous Tick into λ. dt is the elapsed time.
func (m *Meter) Tick(dt time.Duration) {
	if m == nil || dt <= 0 {
		return
	}
	cur := m.discovered.Load()
	m.mu.Lock()
	defer m.mu.Unlock()
	rate := float64(cur-m.lastCount) / dt.Seconds()
	m.lastCount = cur
	if !m.haveLambda {
		m.lambda, m.haveLambda = rate, true
		return
	}
	a := constants.ScalingEMAAlpha * 2 // λ samples are 10s apart; α=0.1 ≈ 90s time constant
	m.lambda = a*rate + (1-a)*m.lambda
}

func (m *Meter) Lambda() float64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lambda
}

func (m *Meter) AvgProcessingMs() float64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.wMs
}

// Source is what the Reporter needs from the pod.
type Source interface {
	Backlog() int64
	Concurrency() int
}

// Reporter samples the Meter and publishes this pod's numbers to Redis.
type Reporter struct {
	Meter *Meter
	Redis *redisstore.Store
	Src   Source
	PodID string
}

// PodID returns a stable-per-process identifier.
func PodID() string {
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "pod-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// Run ticks λ and publishes until ctx is done.
func (r *Reporter) Run(ctx context.Context) {
	t := time.NewTicker(constants.ScalingSampleInterval)
	defer t.Stop()
	last := time.Now()
	// The EMA ticks every ScalingSampleInterval, but Redis only needs the
	// latest value every ScalingPublishInterval — publishing each tick tripled
	// the Redis traffic for no change in what /v1/scaling reports.
	publishEvery := int(constants.ScalingPublishInterval / constants.ScalingSampleInterval)
	if publishEvery < 1 {
		publishEvery = 1
	}
	ticks := 0
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			r.Meter.Tick(now.Sub(last))
			last = now
			if ticks%publishEvery == 0 {
				r.publish(ctx)
			}
			ticks++
		}
	}
}

func (r *Reporter) publish(ctx context.Context) {
	err := r.Redis.PublishScalingStats(ctx, r.PodID, map[string]any{
		"lambda":      r.Meter.Lambda(),
		"backlog":     r.Src.Backlog(),
		"w_ms":        r.Meter.AvgProcessingMs(),
		"concurrency": r.Src.Concurrency(),
	})
	if err != nil {
		log.Printf("[metrics] publish scaling stats: %v", err)
	}
}

// Cluster is the cluster-wide view returned by /v1/scaling.
type Cluster struct {
	Pods                int
	Lambda              float64
	Backlog             float64
	AvgProcessingMs     float64
	RequiredConcurrency float64
	ConcurrencyPerPod   int
}

// Aggregate sums the pods' samples. W is λ-weighted (a busy pod's service time
// matters more than an idle one's), falling back to a plain mean when nothing
// is arriving.
func Aggregate(ctx context.Context, rs *redisstore.Store, drainT, safety float64) (Cluster, error) {
	samples, err := rs.ScanScalingStats(ctx)
	if err != nil {
		return Cluster{}, err
	}
	return aggregate(samples, drainT, safety), nil
}

func aggregate(samples []map[string]string, drainT, safety float64) Cluster {
	var c Cluster
	var wWeighted, wSum float64
	var wN int
	for _, s := range samples {
		lam, _ := strconv.ParseFloat(s["lambda"], 64)
		b, _ := strconv.ParseFloat(s["backlog"], 64)
		w, _ := strconv.ParseFloat(s["w_ms"], 64)
		k, _ := strconv.Atoi(s["concurrency"])
		c.Pods++
		c.Lambda += lam
		c.Backlog += b
		if k > c.ConcurrencyPerPod {
			c.ConcurrencyPerPod = k
		}
		if w > 0 {
			wWeighted += w * lam
			wSum += w
			wN++
		}
	}
	switch {
	case c.Lambda > 0 && wWeighted > 0:
		c.AvgProcessingMs = wWeighted / c.Lambda
	case wN > 0:
		c.AvgProcessingMs = wSum / float64(wN)
	}
	c.RequiredConcurrency = RequiredConcurrency(c.Lambda, c.Backlog, c.AvgProcessingMs/1000, drainT, safety)
	return c
}
