package worker

import (
	"sync"
	"time"

	"emailroom/internal/shared/constants"
)

// ema is an exponential moving average of a duration in milliseconds.
//
// α is ~0.05 (≈20 samples). A larger α lets one 50-second large attachment
// drag W to ~25s, and the autoscaler would demand replicas off a single
// outlier. Each size class keeps its own: a blended average over a 100:1 spread
// over-provisions for small attachments and starves large ones at once.
type ema struct {
	mu sync.Mutex
	ms float64
}

func (e *ema) record(d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ms == 0 {
		e.ms = ms
		return
	}
	a := constants.ScalingEMAAlpha
	e.ms = a*ms + (1-a)*e.ms
}

func (e *ema) value() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ms
}
