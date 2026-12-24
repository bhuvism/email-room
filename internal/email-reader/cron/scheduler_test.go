package cron

import (
	"sort"
	"testing"
	"time"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"
)

func TestUnclaimedSet(t *testing.T) {
	tests := []struct {
		name    string
		all     []string
		claimed []string
		want    []string
	}{
		{
			name: "nothing in redis yet",
		},
		{
			name:    "steady state — every mailbox claimed, so the pass does no work",
			all:     []string{"a@x.com", "b@x.com"},
			claimed: []string{"a@x.com", "b@x.com"},
		},
		{
			name:    "sync job added a mailbox",
			all:     []string{"a@x.com", "b@x.com", "c@x.com"},
			claimed: []string{"a@x.com", "b@x.com"},
			want:    []string{"c@x.com"},
		},
		{
			name: "cold start — configs present, no pod holds anything",
			all:  []string{"a@x.com", "b@x.com"},
			want: []string{"a@x.com", "b@x.com"},
		},
		{
			name:    "heartbeat outlives its config — must not be reported as unclaimed",
			all:     []string{"a@x.com"},
			claimed: []string{"a@x.com", "deleted@x.com"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := unclaimedSet(tt.all, tt.claimed)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d unclaimed %v, want %d %v", len(got), keys(got), len(tt.want), tt.want)
			}
			for _, email := range tt.want {
				if _, ok := got[email]; !ok {
					t.Errorf("missing %q from %v", email, keys(got))
				}
			}
		})
	}
}

func keys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func TestIneligibleMailboxesAreSkippedUntilRecheck(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	s := &Scheduler{ineligible: map[string]time.Time{}, now: func() time.Time { return now }}
	unclaimed := map[string]struct{}{"bad@x.com": {}, "new@x.com": {}}

	if got := sortedStrings(s.toLoad(unclaimed)); len(got) != 2 {
		t.Fatalf("first pass loads %v, want both", got)
	}
	if s.eligible(&models.EmailConfig{Email: "bad@x.com", IntegrationType: constants.IntegrationIMAP, Status: constants.StatusAuthFailed}) {
		t.Fatal("auth_failed mailbox reported eligible")
	}
	if s.eligible(&models.EmailConfig{Email: "new@x.com", IntegrationType: "pop3"}) {
		t.Fatal("unsupported integration reported eligible")
	}
	if !s.eligible(&models.EmailConfig{Email: "ok@x.com", IntegrationType: constants.IntegrationGraphAPI}) {
		t.Fatal("graph mailbox reported ineligible")
	}

	// Next passes skip both until the recheck time...
	now = now.Add(time.Minute)
	if got := s.toLoad(unclaimed); len(got) != 0 {
		t.Fatalf("loads %v before recheck, want none", got)
	}
	// ...then read them again (a sync may have fixed the password).
	now = now.Add(constants.ClaimIneligibleRecheck)
	if got := s.toLoad(unclaimed); len(got) != 2 {
		t.Fatalf("loads %v after recheck, want both", got)
	}

	// A mailbox that stops being unclaimed (claimed elsewhere, removed) is forgotten.
	s.eligible(&models.EmailConfig{Email: "bad@x.com", Status: constants.StatusAuthFailed})
	s.toLoad(map[string]struct{}{})
	if _, ok := s.ineligible["bad@x.com"]; ok {
		t.Fatal("mark kept for a mailbox that is no longer unclaimed")
	}
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
