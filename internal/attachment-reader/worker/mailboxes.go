package worker

import (
	"context"
	"sync"
)

// Mailboxes limits how many emails of one mailbox are stored at once, as each needs a
// connection and the provider allows only so many. Emails of one mailbox go in turn.
type Mailboxes struct {
	mu    sync.Mutex
	boxes map[string]*mailbox // only those in use
}

type mailbox struct {
	limit, busy int
	waiting     []chan struct{} // closed when it is their turn
}

func NewMailboxes() *Mailboxes { return &Mailboxes{boxes: map[string]*mailbox{}} }

// Acquire waits for a free connection of the mailbox and returns the func that gives it back.
// The limit may differ from the last call: the newest counts.
func (m *Mailboxes) Acquire(ctx context.Context, email string, limit int) (func(), error) {
	turn := make(chan struct{})
	m.mu.Lock()
	box := m.boxes[email]
	if box == nil {
		box = &mailbox{}
		m.boxes[email] = box
	}
	box.limit = max(limit, 1)
	box.waiting = append(box.waiting, turn)
	box.next()
	m.mu.Unlock()

	release := func() { m.release(email, box) }
	select {
	case <-turn:
		return release, nil
	case <-ctx.Done():
	}

	m.mu.Lock()
	for i, w := range box.waiting {
		if w == turn {
			box.waiting = append(box.waiting[:i], box.waiting[i+1:]...)
			m.mu.Unlock()
			return nil, ctx.Err()
		}
	}
	m.mu.Unlock()
	release() // its turn came at the same moment
	return nil, ctx.Err()
}

func (m *Mailboxes) release(email string, box *mailbox) {
	m.mu.Lock()
	defer m.mu.Unlock()
	box.busy--
	box.next()
	if box.busy == 0 {
		delete(m.boxes, email) // then nobody waits either
	}
}

func (b *mailbox) next() {
	for b.busy < b.limit && len(b.waiting) > 0 {
		close(b.waiting[0])
		b.waiting = b.waiting[1:]
		b.busy++
	}
}
