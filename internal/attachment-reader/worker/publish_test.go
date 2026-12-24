package worker

import (
	"context"
	"testing"

	"emailroom/internal/shared/models"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/testutil/sqstest"
)

func TestPublishProcessed(t *testing.T) {
	cases := []struct {
		name    string
		enabled bool
		stored  int
		want    int
	}{
		{"nothing stored", true, 0, 0},
		{"one stored", true, 1, 1},
		{"push switched off", false, 2, 0},
	}
	for _, c := range cases {
		q, pub := sqstest.New(t)
		h := &Handler{publisher: pub, serviceCfg: serviceconfig.New(nil, &models.IMAPConfiguration{PushToDownstreamQueue: c.enabled})}
		if err := h.publishProcessed(context.Background(), "m1", c.stored); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := len(q.Bodies()); got != c.want {
			t.Errorf("%s: sent %d messages, want %d", c.name, got, c.want)
		}
	}
}
