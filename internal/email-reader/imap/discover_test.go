package imap

import (
	"context"
	"os"
	"testing"

	"emailroom/internal/email-reader/metrics"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/testutil/imaptest"
)

// The place in a mailbox must survive the time email-reader is down, also
// when a restart finds no new mail. Needs REDIS_TEST_URL, like the store's tests.
func TestPlaceInMailboxSurvivesRestarts(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("REDIS_TEST_URL not set")
	}
	ctx := context.Background()
	redis := redisstore.New(url)
	defer redis.Close()
	const email = "place-test@example.com"
	clear := func() { _ = redis.DeleteEmailConfig(ctx, email) }
	clear()
	t.Cleanup(clear)

	srv := imaptest.Start(t)
	last := srv.Append(t, []byte("Subject: old\r\n\r\nread before\r\n"))
	// start starts a new worker, as after a restart, and returns the UIDs it finds.
	start := func() []uint32 {
		t.Helper()
		jobs := make(chan Job, 10)
		w := newWorker(WorkerConfig{
			Email: email, Redis: redis, Jobs: jobs, Meter: metrics.NewMeter(),
			// Two days: this test server wrongly leaves the first day out of a SINCE search.
			CfgHolder: serviceconfig.New(nil, &models.IMAPConfiguration{InitialFetchWindowMinutes: 2 * 24 * 60}),
		})
		w.imapClient = srv.Client(t)
		if err := w.initDiscovery(ctx); err != nil {
			t.Fatal(err)
		}
		close(jobs)
		var uids []uint32
		for job := range jobs {
			uids = append(uids, job.UID)
		}
		return uids
	}
	place := func() uint32 {
		t.Helper()
		uid, err := redis.GetLastUID(ctx, email)
		if err != nil {
			t.Fatal(err)
		}
		return uid
	}

	// Every start saves the place, before any mail is processed: that is what keeps it from expiring.
	if start(); place() == 0 {
		t.Fatal("first start: no place saved")
	}
	if err := redis.SetLastUID(ctx, email, last); err != nil {
		t.Fatal(err)
	}
	if got := start(); len(got) != 0 || place() != last {
		t.Fatalf("quiet restart: found %v, place %d; want none, %d", got, place(), last)
	}

	missed := srv.Append(t, []byte("Subject: new\r\n\r\narrived while down\r\n"))
	if got := start(); len(got) != 1 || got[0] != missed {
		t.Fatalf("after the restart: found %v, want [%d]", got, missed)
	}
	if place() != last {
		t.Fatalf("place moved to %d before the mail was processed", place())
	}

	// A mailbox that was recreated counts from 1 again: an old place must not hide its mail.
	if err := redis.SetLastUID(ctx, email, missed+1000); err != nil {
		t.Fatal(err)
	}
	if got := start(); len(got) == 0 || got[len(got)-1] != missed {
		t.Fatalf("recreated mailbox: found %v, want it to include %d", got, missed)
	}
}
