package imap

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emersion/go-imap/client"
)

func testPool(k int, dials *atomic.Int64, pingErr func(*client.Client) error) *ConnPool {
	p := NewConnPool(k, func(ctx context.Context) (*client.Client, error) {
		dials.Add(1)
		return &client.Client{}, nil
	})
	p.ping = pingErr
	p.close = func(*client.Client) {}
	p.kill = func(*client.Client) {}
	return p
}

func TestConnPool_CapsConcurrentBorrowsAtK(t *testing.T) {
	var dials atomic.Int64
	p := testPool(3, &dials, func(*client.Client) error { return nil })

	var cur, peak atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := p.Borrow(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			n := cur.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			cur.Add(-1)
			p.Return(c, true)
		}()
	}
	wg.Wait()
	if peak.Load() > 3 {
		t.Fatalf("peak concurrent connections = %d, K = 3", peak.Load())
	}
	if dials.Load() > 3 {
		t.Fatalf("dialed %d connections for K = 3; healthy ones must be reused", dials.Load())
	}
}

func TestConnPool_UnhealthyReturnIsDiscarded(t *testing.T) {
	var dials atomic.Int64
	p := testPool(1, &dials, func(*client.Client) error { return nil })
	c, _ := p.Borrow(context.Background())
	p.Return(c, false)
	if _, err := p.Borrow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 2 {
		t.Fatalf("dials = %d, want 2 (broken connection must not be reused)", dials.Load())
	}
}

func TestConnPool_StaleIdleConnectionIsRedialled(t *testing.T) {
	var dials atomic.Int64
	p := testPool(1, &dials, func(*client.Client) error { return errors.New("server closed") })
	c, _ := p.Borrow(context.Background())
	p.Return(c, true)
	if _, err := p.Borrow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 2 {
		t.Fatalf("dials = %d, want 2", dials.Load())
	}
}

func TestConnPool_BorrowHonoursContextAndClose(t *testing.T) {
	var dials atomic.Int64
	p := testPool(1, &dials, func(*client.Client) error { return nil })
	c, _ := p.Borrow(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := p.Borrow(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded while all K are busy", err)
	}

	p.Return(c, true)
	p.Close()
	if _, err := p.Borrow(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("err = %v, want ErrPoolClosed", err)
	}
}

func TestConnPool_DialFailureFreesSlot(t *testing.T) {
	p := NewConnPool(1, func(ctx context.Context) (*client.Client, error) { return nil, errors.New("boom") })
	for i := 0; i < 3; i++ {
		if _, err := p.Borrow(context.Background()); err == nil {
			t.Fatal("expected dial error")
		}
	}
}
