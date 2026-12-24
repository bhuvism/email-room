package accountsource

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"emailroom/internal/shared/models"
)

type fakeDB struct {
	mu       sync.Mutex
	accounts []models.FlatEmailAccount
	err      error
	calls    atomic.Int64
	delay    time.Duration
}

func (f *fakeDB) GetEmailAccounts(ctx context.Context) ([]models.FlatEmailAccount, error) {
	f.calls.Add(1)
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]models.FlatEmailAccount(nil), f.accounts...), f.err
}

func (f *fakeDB) set(a ...models.FlatEmailAccount) { f.mu.Lock(); f.accounts = a; f.mu.Unlock() }

type fakeCache struct {
	mu             sync.Mutex
	data           []byte
	ttl            time.Duration
	getErr, setErr error
	gets, sets     int
}

func (c *fakeCache) GetCachedAccounts(ctx context.Context) ([]byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gets++
	if c.getErr != nil {
		return nil, false, c.getErr
	}
	return c.data, c.data != nil, nil
}

func (c *fakeCache) SetCachedAccounts(ctx context.Context, d []byte, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sets++
	if c.setErr != nil {
		return c.setErr
	}
	c.data, c.ttl = d, ttl
	return nil
}

func acct(h, c int, email string) models.FlatEmailAccount {
	return models.FlatEmailAccount{HospitalID: h, EmailConfigurationID: c, EmailAddress: email, EmailPassword: "pw"}
}

func TestMissReadsMongoAndCachesForAnHour(t *testing.T) {
	db, cache := &fakeDB{}, &fakeCache{}
	db.set(acct(1, 10, "a@x"), acct(1, 11, "b@x"))
	s := New(db, cache)

	got, err := s.FetchActiveAccounts(context.Background())
	if err != nil || len(got) != 2 {
		t.Fatalf("got %v, %v", got, err)
	}
	if cache.ttl != time.Hour {
		t.Errorf("cache ttl = %v, want 1h", cache.ttl)
	}

	// Second read is served from Redis: Mongo is not touched again.
	got, err = s.FetchActiveAccounts(context.Background())
	if err != nil || len(got) != 2 || got[0].EmailPassword != "pw" {
		t.Fatalf("cached read: %v, %v", got, err)
	}
	if db.calls.Load() != 1 {
		t.Fatalf("mongo calls = %d, want 1", db.calls.Load())
	}
}

func TestExpiredCacheIsRefilledFromMongo(t *testing.T) {
	db, cache := &fakeDB{}, &fakeCache{}
	db.set(acct(1, 10, "a@x"))
	s := New(db, cache)
	_, _ = s.FetchActiveAccounts(context.Background())

	cache.data = nil // TTL elapsed
	db.set(acct(1, 10, "a@x"), acct(2, 20, "new@x"))
	got, _ := s.FetchActiveAccounts(context.Background())
	if len(got) != 2 || db.calls.Load() != 2 {
		t.Fatalf("got %d accounts, mongo calls %d", len(got), db.calls.Load())
	}
}

func TestRedisFailureDegradesToMongo(t *testing.T) {
	db := &fakeDB{}
	db.set(acct(1, 10, "a@x"))
	cache := &fakeCache{getErr: errors.New("redis down"), setErr: errors.New("redis down")}
	got, err := New(db, cache).FetchActiveAccounts(context.Background())
	if err != nil || len(got) != 1 {
		t.Fatalf("a Redis outage must not fail the read: %v, %v", got, err)
	}
}

func TestCorruptCacheValueIsAMiss(t *testing.T) {
	db := &fakeDB{}
	db.set(acct(1, 10, "a@x"))
	cache := &fakeCache{data: []byte("{not json")}
	got, err := New(db, cache).FetchActiveAccounts(context.Background())
	if err != nil || len(got) != 1 || db.calls.Load() != 1 {
		t.Fatalf("%v %v calls=%d", got, err, db.calls.Load())
	}
}

func TestMongoErrorPropagates(t *testing.T) {
	db := &fakeDB{err: errors.New("mongo down")}
	if _, err := New(db, &fakeCache{}).FetchActiveAccounts(context.Background()); err == nil {
		t.Fatal("want error; a failed load must not look like 'no accounts' (it would purge Redis)")
	}
}

func TestConcurrentMissesShareOneMongoQuery(t *testing.T) {
	db := &fakeDB{delay: 50 * time.Millisecond}
	db.set(acct(1, 10, "a@x"))
	s := New(db, &fakeCache{})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = s.FetchActiveAccounts(context.Background()) }()
	}
	wg.Wait()
	if n := db.calls.Load(); n != 1 {
		t.Fatalf("mongo calls = %d, want 1", n)
	}
}

func TestLookupMissRequeriesMongoOnceThenCoolsDown(t *testing.T) {
	db, cache := &fakeDB{}, &fakeCache{}
	db.set(acct(1, 10, "a@x"))
	clock := time.Now()
	s := New(db, cache)
	s.now = func() time.Time { return clock }

	if _, err := s.FetchAccountByConfig(context.Background(), 1, 10); err != nil { // warm
		t.Fatal(err)
	}
	// Account added after the cache was filled: found by the forced re-read.
	db.set(acct(1, 10, "a@x"), acct(2, 20, "new@x"))
	clock = clock.Add(time.Minute)
	got, err := s.FetchAccountByConfig(context.Background(), 2, 20)
	if err != nil || got.EmailAddress != "new@x" {
		t.Fatalf("got %v, %v", got, err)
	}

	// An account that really doesn't exist: one more re-read, then cooldown.
	before := db.calls.Load()
	clock = clock.Add(time.Minute)
	for i := 0; i < 5; i++ {
		if _, err := s.FetchAccountByConfig(context.Background(), 9, 99); !errors.Is(err, ErrAccountNotFound) {
			t.Fatalf("err = %v", err)
		}
	}
	if n := db.calls.Load() - before; n != 1 {
		t.Fatalf("mongo calls for 5 lookups of a missing account = %d, want 1 (cooldown)", n)
	}
}

func TestFetchAccountFreshBypassesCacheButIsRateLimited(t *testing.T) {
	db, cache := &fakeDB{}, &fakeCache{}
	db.set(acct(1, 10, "a@x"))
	clock := time.Now()
	s := New(db, cache)
	s.now = func() time.Time { return clock }
	_, _ = s.FetchActiveAccounts(context.Background())

	// Password rotated in Mongo; the cached copy is stale.
	changed := acct(1, 10, "a@x")
	changed.EmailPassword = "rotated"
	db.set(changed)
	clock = clock.Add(time.Minute)

	got, err := s.FetchAccountFresh(context.Background(), 1, 10)
	if err != nil || got.EmailPassword != "rotated" {
		t.Fatalf("fresh read should see the rotated password: %v %v", got, err)
	}
	// Immediately again: cooldown, served from the (now refreshed) cache.
	before := db.calls.Load()
	if _, err := s.FetchAccountFresh(context.Background(), 1, 10); err != nil {
		t.Fatal(err)
	}
	if db.calls.Load() != before {
		t.Fatal("second fresh read inside the cooldown must not hit Mongo")
	}
}
