package metrics

import (
	"math"
	"testing"
	"time"
)

func near(a, b float64) bool { return math.Abs(a-b) < 0.05 }

// The scenarios from the design's table, reproduced from λ, B, W alone.
func TestRequiredConcurrency(t *testing.T) {
	cases := []struct {
		name            string
		lambda, backlog float64
		wSec, T, S      float64
		want            float64
	}{
		{"today, sustained", 5.6, 0, 0.4, 120, 1.3, 2.9},
		{"today, peak", 22, 0, 0.4, 120, 1.3, 11.4},
		{"today, peak + burst backlog", 22, 4000, 0.4, 120, 1.3, 28.8},
		{"after change 1, peak + backlog", 22, 4000, 0.08, 120, 1.3, 5.8},
		{"50,000 accounts, peak", 925, 0, 0.08, 120, 1.3, 96.2},
	}
	for _, c := range cases {
		if got := RequiredConcurrency(c.lambda, c.backlog, c.wSec, c.T, c.S); !near(got, c.want) {
			t.Errorf("%s: C = %.2f, want %.1f", c.name, got, c.want)
		}
	}
}

func TestMeter_FailuresCountAndAlphaIsSmooth(t *testing.T) {
	m := NewMeter()
	for i := 0; i < 40; i++ {
		m.Processed(100 * time.Millisecond)
	}
	m.Processed(50 * time.Second) // one outlier (a timeout, a failure)
	w := m.AvgProcessingMs()
	if w < 2000 || w > 4000 {
		t.Fatalf("W after one 50s outlier = %.0fms; α=0.05 should move it ~2.5s, not to ~25s", w)
	}
	if w <= 100 {
		t.Fatal("the outlier must register")
	}
}

func TestMeter_LambdaFromDiscoveredCounter(t *testing.T) {
	m := NewMeter()
	m.Discovered(100)
	m.Tick(10 * time.Second)
	if got := m.Lambda(); !near(got, 10) {
		t.Fatalf("first λ = %.2f, want 10 msg/s", got)
	}
	m.Tick(10 * time.Second) // nothing new arrived
	if got := m.Lambda(); got >= 10 || got <= 0 {
		t.Fatalf("λ should decay smoothly toward 0, got %.2f", got)
	}
}

func TestMeter_NilIsSafe(t *testing.T) {
	var m *Meter
	m.Discovered(1)
	m.Processed(time.Second)
	m.Tick(time.Second)
	if m.Lambda() != 0 || m.AvgProcessingMs() != 0 {
		t.Fatal("nil meter must read zero")
	}
}

func TestAggregate_SumsAcrossPods(t *testing.T) {
	c := aggregate([]map[string]string{
		{"lambda": "10", "backlog": "100", "w_ms": "100", "concurrency": "64"},
		{"lambda": "30", "backlog": "20", "w_ms": "200", "concurrency": "64"},
		{"lambda": "0", "backlog": "0", "w_ms": "0", "concurrency": "64"}, // idle, no samples yet
	}, 120, 1.3)

	if c.Pods != 3 || c.Lambda != 40 || c.Backlog != 120 {
		t.Fatalf("totals wrong: %+v", c)
	}
	// λ-weighted: (100×10 + 200×30) / 40 = 175ms — the busy pod dominates.
	if !near(c.AvgProcessingMs, 175) {
		t.Errorf("W = %.1f, want 175", c.AvgProcessingMs)
	}
	want := RequiredConcurrency(40, 120, 0.175, 120, 1.3)
	if !near(c.RequiredConcurrency, want) {
		t.Errorf("C = %.2f, want %.2f", c.RequiredConcurrency, want)
	}
	if c.ConcurrencyPerPod != 64 {
		t.Errorf("per pod = %d", c.ConcurrencyPerPod)
	}
}

func TestAggregate_NoPodsIsZero(t *testing.T) {
	if c := aggregate(nil, 120, 1.3); c.RequiredConcurrency != 0 || c.Pods != 0 {
		t.Fatalf("%+v", c)
	}
}
