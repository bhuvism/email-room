package worker

import (
	"context"
	"testing"
	"time"
)

func TestAdmitter_BytesNotCount(t *testing.T) {
	a := NewAdmitter(100, 1000, 2)
	ctx := context.Background()

	// Many small messages share the budget...
	var rels []func()
	for i := 0; i < 10; i++ {
		r, err := a.Acquire(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		rels = append(rels, r)
	}
	if occ := a.Occupancy(); occ.BytesInUse != 100 {
		t.Fatalf("bytes in use = %d", occ.BytesInUse)
	}
	// ...and the next one waits for bytes to free up.
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := a.Acquire(short, 10); err == nil {
		t.Fatal("budget exhausted: Acquire should have blocked")
	}
	rels[0]()
	if r, err := a.Acquire(ctx, 10); err != nil {
		t.Fatal(err)
	} else {
		r()
	}
	for _, r := range rels[1:] {
		r()
	}
	if a.Occupancy().BytesInUse != 0 {
		t.Fatal("bytes not released")
	}
}

func TestAdmitter_OversizeWeightIsClampedNotDeadlocked(t *testing.T) {
	// Threshold above the budget: a weight bigger than the whole budget that is
	// still "small" would block forever without the clamp.
	a := NewAdmitter(100, 1_000_000, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := a.Acquire(ctx, 500)
	if err != nil {
		t.Fatalf("clamped acquire failed: %v", err)
	}
	r()
}

func TestAdmitter_LargeLanesAreCounted(t *testing.T) {
	a := NewAdmitter(1<<30, 10, 2)
	ctx := context.Background()
	r1, _ := a.Acquire(ctx, 50<<20)
	r2, _ := a.Acquire(ctx, 90<<20)
	if occ := a.Occupancy(); occ.LargeInUse != 2 || occ.BytesInUse != 0 {
		t.Fatalf("large messages are counted, not weighed: %+v", occ)
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := a.Acquire(short, 20<<20); err == nil {
		t.Fatal("third large message must wait for a lane")
	}
	// A small message is unaffected by busy large lanes.
	rs, err := a.Acquire(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	rs()
	r1()
	r2()
}

func TestMessageWeight(t *testing.T) {
	if b, known := messageWeight(`{"parts_known":true,"attachment_bytes":123}`); b != 123 || !known {
		t.Errorf("got %d,%v", b, known)
	}
	if _, known := messageWeight(`{"mongo_id":"x"}`); known {
		t.Error("an older message has no sizes: must be reported unknown")
	}
	if _, known := messageWeight(`not json`); known {
		t.Error("garbage must be unknown")
	}
}

func TestEMA_SingleOutlierDoesNotDominate(t *testing.T) {
	var e ema
	for i := 0; i < 40; i++ {
		e.record(500 * time.Millisecond)
	}
	e.record(50 * time.Second)
	if v := e.value(); v > 4000 {
		t.Fatalf("W = %.0fms after one outlier; α=0.05 keeps it ~3s", v)
	}
}
