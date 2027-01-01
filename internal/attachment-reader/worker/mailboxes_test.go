package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMailboxes_NeverOverTheLimit(t *testing.T) {
	m := NewMailboxes()
	var busy, most atomic.Int64
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if i%5 == 0 { // some callers give up, perhaps just as their turn comes
				time.AfterFunc(time.Duration(i)*20*time.Microsecond, cancel)
			}
			release, err := m.Acquire(ctx, "a", 3)
			if err != nil {
				return
			}
			n := busy.Add(1)
			for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
			}
			time.Sleep(200 * time.Microsecond)
			busy.Add(-1)
			release()
		})
	}
	wg.Wait()
	if most.Load() != 3 {
		t.Errorf("%d at once, want 3", most.Load())
	}
	if len(m.boxes) != 0 {
		t.Errorf("%d mailboxes kept after use", len(m.boxes))
	}
}

func TestMailboxes_AFullMailboxHoldsUpNoOther(t *testing.T) {
	m := NewMailboxes()
	release, _ := m.Acquire(context.Background(), "busy", 1)
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := m.Acquire(ctx, "busy", 1); err == nil {
		t.Error("a second connection was given to a mailbox with a limit of 1")
	}
	other, err := m.Acquire(context.Background(), "quiet", 1)
	if err != nil {
		t.Fatal(err)
	}
	other()
}

func TestMailboxes_ANewLimitCounts(t *testing.T) {
	m := NewMailboxes()
	first, _ := m.Acquire(context.Background(), "a", 1)
	second, err := m.Acquire(context.Background(), "a", 2)
	if err != nil {
		t.Fatal(err)
	}
	first()
	second()
}
