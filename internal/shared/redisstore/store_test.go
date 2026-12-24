package redisstore

import (
	"context"
	"os"
	"testing"
	"time"

	"emailroom/internal/shared/constants"
)

// These tests need a real Redis (Lua scripts, TTLs). Point REDIS_TEST_URL at a
// scratch database, e.g. redis://localhost:6379/15. They are skipped otherwise.
func testStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("REDIS_TEST_URL not set")
	}
	s := New(url)
	if err := s.Ping(context.Background()); err != nil {
		t.Skipf("redis unreachable: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func cleanup(t *testing.T, s *Store, keys ...string) {
	t.Helper()
	ctx := context.Background()
	s.client.Del(ctx, keys...)
	t.Cleanup(func() { s.client.Del(ctx, keys...) })
}

func TestRenewHeartbeatIfConfigured(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	email := "reader-test@example.com"
	cleanup(t, s, emailConfKey(email), heartbeatKey(email))

	// Config present: heartbeat TTL is pushed back to HeartbeatTTL.
	s.client.HSet(ctx, emailConfKey(email), "provider", "gmail")
	s.client.Set(ctx, heartbeatKey(email), "1", 5*time.Second)
	ok, err := s.RenewHeartbeatIfConfigured(ctx, email)
	if err != nil || !ok {
		t.Fatalf("with config: got ok=%v err=%v, want true", ok, err)
	}
	if ttl := s.client.TTL(ctx, heartbeatKey(email)).Val(); ttl < constants.HeartbeatTTL-2*time.Second {
		t.Fatalf("heartbeat TTL = %s, want ~%s", ttl, constants.HeartbeatTTL)
	}

	// Config removed by the sync job: reports false and leaves the TTL alone.
	s.client.Del(ctx, emailConfKey(email))
	s.client.Expire(ctx, heartbeatKey(email), 5*time.Second)
	ok, err = s.RenewHeartbeatIfConfigured(ctx, email)
	if err != nil || ok {
		t.Fatalf("without config: got ok=%v err=%v, want false", ok, err)
	}
	if ttl := s.client.TTL(ctx, heartbeatKey(email)).Val(); ttl > 5*time.Second {
		t.Fatalf("heartbeat renewed although config is gone (TTL %s)", ttl)
	}
}

func TestPublishScalingStats(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	key := constants.RedisScalingPrefix + "pod-test"
	cleanup(t, s, key)

	err := s.PublishScalingStats(ctx, "pod-test", map[string]any{
		"lambda": 1.5, "backlog": 3, "w_ms": 120.25, "concurrency": 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := s.client.HGetAll(ctx, key).Val()
	want := map[string]string{"lambda": "1.5", "backlog": "3", "w_ms": "120.25", "concurrency": "16"}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("field %s = %q, want %q", k, got[k], v)
		}
	}
	if ttl := s.client.TTL(ctx, key).Val(); ttl <= 0 || ttl > constants.ScalingStatsTTL {
		t.Errorf("TTL = %s, want (0, %s]", ttl, constants.ScalingStatsTTL)
	}
	stats, err := s.ScanScalingStats(ctx)
	if err != nil || len(stats) == 0 {
		t.Fatalf("ScanScalingStats: %v, %d samples", err, len(stats))
	}
}

func TestGetEmailConfigs(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	a, b, gone := "mailbox-a@example.com", "mailbox-b@example.com", "mailbox-gone@example.com"
	cleanup(t, s, emailConfKey(a), emailConfKey(b), emailConfKey(gone))
	s.client.HSet(ctx, emailConfKey(a), "integration_type", "imap", "status", "active", "hospital_id", "7")
	s.client.HSet(ctx, emailConfKey(b), "integration_type", "graph", "status", "auth_failed")

	cfgs, err := s.GetEmailConfigs(ctx, []string{a, gone, b})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfgs) != 2 {
		t.Fatalf("got %d configs, want 2 (missing key skipped)", len(cfgs))
	}
	if cfgs[0].Email != a || cfgs[0].HospitalID != 7 || cfgs[0].IntegrationType != "imap" {
		t.Errorf("first config = %+v", cfgs[0])
	}
	if cfgs[1].Email != b || cfgs[1].Status != "auth_failed" {
		t.Errorf("second config = %+v", cfgs[1])
	}
	if got, _ := s.GetEmailConfigs(ctx, nil); got != nil {
		t.Errorf("empty input returned %v", got)
	}
}
