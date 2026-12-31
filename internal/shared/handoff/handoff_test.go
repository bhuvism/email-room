package handoff

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"emailroom/internal/shared/models"
)

type memStore struct {
	unsent []models.SQSEmailMessage
	before time.Time
	sent   []string
	err    error
}

func (s *memStore) UnsentMessages(_ context.Context, before time.Time, _ int) ([]models.SQSEmailMessage, error) {
	s.before = before
	return s.unsent, nil
}
func (s *memStore) MarkSent(_ context.Context, id string) error {
	s.sent = append(s.sent, id)
	return s.err
}

type publisher func(id string) error

func (p publisher) Publish(_ context.Context, msg any) error {
	return p(msg.(*models.SQSEmailMessage).MongoID)
}

func messages(n int) []models.SQSEmailMessage {
	out := make([]models.SQSEmailMessage, n)
	for i := range out {
		out[i].MongoID = fmt.Sprint("m", i)
	}
	return out
}

func TestOutboxNotesOnlyWhatWasSent(t *testing.T) {
	store := &memStore{}
	o := NewOutbox(publisher(func(id string) error {
		if id == "bad" {
			return errors.New("down")
		}
		return nil
	}), store)
	if err := o.Publish(context.Background(), &models.SQSEmailMessage{MongoID: "bad"}); err == nil {
		t.Error("a failed send must be reported")
	}
	if err := o.Publish(context.Background(), &models.SQSEmailMessage{MongoID: "good"}); err != nil {
		t.Error(err)
	}
	if fmt.Sprint(store.sent) != "[good]" {
		t.Errorf("noted as sent: %v", store.sent)
	}
	store.err = errors.New("mongo down")
	if err := o.Publish(context.Background(), &models.SQSEmailMessage{MongoID: "good"}); err != nil {
		t.Errorf("it was sent, so this is no error: %v", err)
	}
}

func TestResend(t *testing.T) {
	now := time.Now()
	store := &memStore{unsent: messages(4)}
	o := NewOutbox(publisher(func(id string) error {
		if id == "m1" {
			return errors.New("refused")
		}
		return nil
	}), store)
	if err := o.Resend(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(store.sent) != "[m0 m2 m3]" {
		t.Errorf("one bad message must not hold up the others: %v", store.sent)
	}
	if !store.before.Equal(now.Add(-resendAfter)) {
		t.Errorf("messages that may be on their way must be left alone: %v", store.before)
	}
}

func TestResendStopsWhenTheReceiverIsDown(t *testing.T) {
	tries := 0
	o := NewOutbox(publisher(func(string) error { tries++; return errors.New("down") }), &memStore{unsent: messages(50)})
	if err := o.Resend(context.Background(), time.Now()); err == nil || tries != maxFailures {
		t.Errorf("err = %v after %d tries", err, tries)
	}
}

func TestHTTP(t *testing.T) {
	status := http.StatusAccepted
	var got models.SQSEmailMessage
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(status)
	}))
	defer srv.Close()
	p := &HTTP{URL: srv.URL}
	sent := &models.SQSEmailMessage{MongoID: "m1", PartsKnown: true, Attachments: []models.SQSAttachmentPart{{Path: []int{2, 1}, FileName: "a.pdf"}}}
	if err := p.Publish(context.Background(), sent); err != nil || got.MongoID != "m1" || got.Attachments[0].Path[1] != 1 {
		t.Errorf("err = %v, got %+v", err, got)
	}
	status = http.StatusServiceUnavailable
	if err := p.Publish(context.Background(), sent); err == nil {
		t.Error("HTTP 503 must be an error")
	}
}
