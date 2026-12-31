// Package handoff passes an email on to attachment-reader, and makes sure none is forgotten.
//
// Saving an email and sending it on are two steps, and the second can fail. So the message
// is saved together with the email, and taken off only once it was sent; what is still there
// after a while is sent again. A message may therefore arrive twice: whoever receives it
// must not mind.
package handoff

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"emailroom/internal/shared/models"
)

// Publisher sends a message on: to a queue, or over HTTP.
type Publisher interface {
	Publish(ctx context.Context, msg any) error
}

// HTTP sends each message as JSON to one address. On Cloudflare that is our own Worker,
// which starts a workflow for the email.
type HTTP struct {
	URL    string
	Client *http.Client // nil = http.DefaultClient
}

func (h *HTTP) Publish(ctx context.Context, msg any) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal message: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := h.Client
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		why, _ := io.ReadAll(io.LimitReader(res.Body, 200))
		return fmt.Errorf("HTTP %d %s", res.StatusCode, why)
	}
	return nil
}

// Store keeps the messages that were not sent yet (mongostore.Store).
type Store interface {
	UnsentMessages(ctx context.Context, savedBefore time.Time, limit int) ([]models.SQSEmailMessage, error)
	MarkSent(ctx context.Context, mongoID string) error
}

const (
	resendEvery = time.Minute
	// resendAfter is longer than one attempt to send may take, so a message that is
	// being sent right now is left alone.
	resendAfter  = 2 * time.Minute
	resendAtOnce = 100
	// maxFailures ends a round early when the receiver is down. It is more than one, so
	// that a single message that is always refused does not hold up the others.
	maxFailures = 5
	sendTimeout = 30 * time.Second
)

// Outbox is a Publisher that remembers what was sent.
type Outbox struct {
	to    Publisher
	store Store
}

func NewOutbox(to Publisher, store Store) *Outbox { return &Outbox{to: to, store: store} }

// Publish sends the message and notes that it was sent. Failing to note it is no error:
// the message is then sent once more.
func (o *Outbox) Publish(ctx context.Context, msg any) error {
	if err := o.to.Publish(ctx, msg); err != nil {
		return err
	}
	if m, ok := msg.(*models.SQSEmailMessage); ok {
		if err := o.store.MarkSent(ctx, m.MongoID); err != nil {
			log.Printf("[handoff] mongo_id=%s was sent but not noted, it will be sent again: %v", m.MongoID, err)
		}
	}
	return nil
}

// Run sends again what was not sent, now and every minute, until ctx ends.
func (o *Outbox) Run(ctx context.Context) {
	ticker := time.NewTicker(resendEvery)
	defer ticker.Stop()
	for {
		if err := o.Resend(ctx, time.Now()); err != nil && ctx.Err() == nil {
			log.Printf("[handoff] resend: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Resend makes one round.
func (o *Outbox) Resend(ctx context.Context, now time.Time) error {
	msgs, err := o.store.UnsentMessages(ctx, now.Add(-resendAfter), resendAtOnce)
	if err != nil {
		return err
	}
	failures := 0
	for i := range msgs {
		sendCtx, cancel := context.WithTimeout(ctx, sendTimeout)
		err := o.Publish(sendCtx, &msgs[i])
		cancel()
		if err != nil {
			log.Printf("[handoff] mongo_id=%s still not sent: %v", msgs[i].MongoID, err)
			if failures++; failures == maxFailures {
				return fmt.Errorf("stopped after %d failures", failures)
			}
			continue
		}
		log.Printf("[handoff] mongo_id=%s sent on a later try", msgs[i].MongoID)
	}
	return nil
}
