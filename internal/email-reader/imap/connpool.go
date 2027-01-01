package imap

import (
	"context"
	"errors"
	"sync"

	"github.com/emersion/go-imap/client"
)

// ErrPoolClosed is returned by Borrow after Close.
var ErrPoolClosed = errors.New("imap connection pool closed")

// ConnPool bounds how many IMAP connections one mailbox has open for
// processing, so the shared processor pool cannot exceed this service's share
// of the provider's per-mailbox limit (K, see ShareConnections). The watcher's IDLE connection
// is separate and never enters the pool.
//
// Connections are created lazily, reused while healthy, and the slots channel
// doubles as the semaphore.
type ConnPool struct {
	slots chan struct{}

	dial  func(ctx context.Context) (*client.Client, error)
	ping  func(*client.Client) error // liveness check before reuse
	close func(*client.Client)       // graceful: LOGOUT a healthy connection
	kill  func(*client.Client)       // abrupt: drop a failed/stale socket without a round trip

	mu     sync.Mutex
	idle   []*client.Client
	closed bool
}

// NewConnPool builds a pool of at most k connections.
func NewConnPool(k int, dial func(ctx context.Context) (*client.Client, error)) *ConnPool {
	if k < 1 {
		k = 1
	}
	return &ConnPool{
		slots: make(chan struct{}, k),
		dial:  dial,
		ping:  func(c *client.Client) error { return c.Noop() },
		close: func(c *client.Client) { _ = c.Logout() },
		// A connection that failed a ping or an operation is likely dead; LOGOUT
		// on it would wait out the command timeout while holding a pool slot.
		kill: func(c *client.Client) { _ = c.Terminate() },
	}
}

// Borrow returns a live connection, waiting for a slot if all K are in use.
// Every successful Borrow must be paired with Return.
func (p *ConnPool) Borrow(ctx context.Context) (*client.Client, error) {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			<-p.slots
			return nil, ErrPoolClosed
		}
		var c *client.Client
		if n := len(p.idle); n > 0 {
			c = p.idle[n-1]
			p.idle = p.idle[:n-1]
		}
		p.mu.Unlock()

		if c == nil {
			break
		}
		if err := p.ping(c); err == nil {
			return c, nil
		}
		p.kill(c) // stale (server dropped it): try the next idle one, else redial
	}

	c, err := p.dial(ctx)
	if err != nil {
		<-p.slots
		return nil, err
	}
	return c, nil
}

// Return gives a connection back. healthy=false (any IMAP/network error)
// discards it instead of reusing it.
func (p *ConnPool) Return(c *client.Client, healthy bool) {
	defer func() { <-p.slots }()
	if c == nil {
		return
	}
	p.mu.Lock()
	if healthy && !p.closed {
		p.idle = append(p.idle, c)
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	if healthy {
		p.close(c) // pool is shutting down: say goodbye properly
	} else {
		p.kill(c)
	}
}

// Close logs out idle connections and makes further Borrows fail. Connections
// currently borrowed are closed when returned.
func (p *ConnPool) Close() {
	p.mu.Lock()
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, c := range idle {
		p.close(c)
	}
}
