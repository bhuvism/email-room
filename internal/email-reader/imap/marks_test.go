package imap

import "testing"

func TestMarks_WatermarkNeverPassesIncompleteUID(t *testing.T) {
	m := NewMarks(10)
	for _, u := range []uint32{11, 12, 13, 14} {
		m.Dispatch(u)
	}
	// Completions arrive out of order: 12, 13, 14 finish; 11 is still running.
	m.Done(12)
	m.Done(13)
	m.Done(14)
	if got := m.Safe(); got != 10 {
		t.Fatalf("Safe = %d, want 10 (11 still in flight)", got)
	}
	m.Done(11)
	if got := m.Safe(); got != 14 {
		t.Fatalf("Safe = %d, want 14", got)
	}
}

func TestMarks_FailedPinsWatermarkButNotBacklog(t *testing.T) {
	m := NewMarks(0)
	m.Dispatch(5)
	m.Dispatch(6)
	m.Fail(5)
	m.Done(6)
	if m.InFlight() != 0 {
		t.Errorf("failed UID must not count as backlog, InFlight=%d", m.InFlight())
	}
	if got := m.Safe(); got != 4 {
		t.Errorf("Safe = %d, want 4: a failed UID must be replayed, not skipped", got)
	}
	if f := m.Failed(); len(f) != 1 || f[0] != 5 {
		t.Errorf("Failed = %v", f)
	}
	// Redispatch and succeed: the watermark releases.
	m.Dispatch(5)
	m.Done(5)
	if got := m.Safe(); got != 6 {
		t.Errorf("Safe = %d, want 6", got)
	}
}

func TestMarks_Reset(t *testing.T) {
	m := NewMarks(0)
	m.Dispatch(3)
	m.Reset(99)
	if m.InFlight() != 0 || m.Safe() != 99 {
		t.Errorf("after Reset: inflight=%d safe=%d", m.InFlight(), m.Safe())
	}
}
