package graphworker

import (
	"context"
	"testing"

	"emailroom/internal/shared/models"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/testutil/sqstest"
)

func TestPublish_OnlyWithAttachments(t *testing.T) {
	cases := []struct {
		name  string
		email models.EmailInfo
		want  int
	}{
		{"none", models.EmailInfo{}, 0},
		{"one", models.EmailInfo{HasAttachments: true, AttachmentCount: 1}, 1},
		{"count call failed", models.EmailInfo{HasAttachments: true}, 1},
	}
	for _, c := range cases {
		q, pub := sqstest.New(t)
		w := &Worker{sqs: pub, cfgHolder: serviceconfig.New(nil, &models.IMAPConfiguration{})}
		w.publish(context.Background(), &models.EmailDocument{MongoID: "m1", Email: c.email})
		if got := len(q.Bodies()); got != c.want {
			t.Errorf("%s: queued %d messages, want %d", c.name, got, c.want)
		}
	}
}
