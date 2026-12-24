package imap

import "sync"

// Marks tracks which dispatched UIDs are still being processed so the Redis
// watermark only ever advances over UIDs that are provably complete.
//
// With a shared processor pool, completions arrive out of order. Persisting
// "highest UID seen" (the old behaviour) would skip a message whose processing
// failed or is still in flight; persisting Safe() cannot. On restart we replay
// from Safe(), and Mongo dedup absorbs the already-processed messages.
type Marks struct {
	mu       sync.Mutex
	inflight map[uint32]struct{} // dispatched, not finished: counts as backlog
	failed   map[uint32]struct{} // gave up in-process: pins the watermark, not backlog
	maxSeen  uint32
}

// NewMarks starts with everything up to base already complete.
func NewMarks(base uint32) *Marks {
	return &Marks{
		inflight: make(map[uint32]struct{}),
		failed:   make(map[uint32]struct{}),
		maxSeen:  base,
	}
}

// Reset re-bases the tracker: everything up to base is complete, nothing is
// in flight. Used when the discovery cursor is (re)established.
func (m *Marks) Reset(base uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight = make(map[uint32]struct{})
	m.failed = make(map[uint32]struct{})
	m.maxSeen = base
}

// Dispatch records a UID handed to the processors.
func (m *Marks) Dispatch(uid uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight[uid] = struct{}{}
	delete(m.failed, uid)
	if uid > m.maxSeen {
		m.maxSeen = uid
	}
}

// Done marks a UID successfully processed.
func (m *Marks) Done(uid uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inflight, uid)
	delete(m.failed, uid)
}

// Fail marks a UID abandoned for now. It stops counting as backlog but keeps
// the watermark below it, so it is replayed after a restart or reconnect.
func (m *Marks) Fail(uid uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inflight, uid)
	m.failed[uid] = struct{}{}
}

// Safe returns the highest UID such that everything at or below it is
// complete: one less than the lowest UID still in flight or failed.
func (m *Marks) Safe() uint32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	low := m.maxSeen + 1
	for uid := range m.inflight {
		if uid < low {
			low = uid
		}
	}
	for uid := range m.failed {
		if uid < low {
			low = uid
		}
	}
	return low - 1
}

// InFlight is the number of dispatched, unfinished UIDs.
func (m *Marks) InFlight() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.inflight)
}

// Failed returns the UIDs abandoned in-process, for redispatch.
func (m *Marks) Failed() []uint32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]uint32, 0, len(m.failed))
	for uid := range m.failed {
		out = append(out, uid)
	}
	return out
}
