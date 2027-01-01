package imap

import "testing"

func TestShareConnections(t *testing.T) {
	for limit, want := range map[int][2]int{0: {5, 7}, 1: {1, 1}, 3: {1, 1}, 5: {2, 2}, 10: {4, 4}, 15: {5, 7}} {
		if r, s := ShareConnections(limit); r != want[0] || s != want[1] {
			t.Errorf("limit %d: reading %d, storing %d, want %v", limit, r, s, want)
		}
	}
	for limit := MinConnLimit; limit <= 200; limit++ {
		if r, s := ShareConnections(limit); r < 1 || s < 1 || 1+r+s > limit {
			t.Errorf("limit %d: 1 + %d + %d connections", limit, r, s)
		}
	}
}
