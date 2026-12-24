package imap

import (
	"context"
	"testing"

	"emailroom/internal/shared/models"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/testutil/sqstest"
)

func TestPublish_OnlyWithAttachments(t *testing.T) {
	for count, want := range map[int]int{0: 0, 1: 1, 3: 1} {
		q, pub := sqstest.New(t)
		w := newWorker(WorkerConfig{Email: "a@example.com", SQS: pub, CfgHolder: serviceconfig.New(nil, &models.IMAPConfiguration{SQSPublishTimeoutSeconds: 5})})
		info := structureInfo{Attachments: make([]models.SQSAttachmentPart, count)}
		doc := &models.EmailDocument{MongoID: "m1", Email: models.EmailInfo{HasAttachments: count > 0, AttachmentCount: count}}
		w.publish(context.Background(), doc, info)
		if got := len(q.Bodies()); got != want {
			t.Errorf("%d attachments: queued %d messages, want %d", count, got, want)
		}
	}
}
