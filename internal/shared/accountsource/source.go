// Package accountsource answers "which mailboxes should be read?" from MongoDB
// (application_configurations), through a Redis read-through cache.
//
// Reads go Redis first; on a miss (expired after
// an hour, or never written) one caller per process queries Mongo and
// repopulates the cache. Mongo is therefore touched about once an hour
// cluster-wide in steady state, plus when a looked-up account is not in the
// cached list.
package accountsource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"

	"golang.org/x/sync/singleflight"
)

// ErrAccountNotFound means no active account matches, even after re-reading Mongo.
var ErrAccountNotFound = errors.New("email account not found")

// Database is the Mongo side.
type Database interface {
	GetEmailAccounts(ctx context.Context) ([]models.FlatEmailAccount, error)
}

// Cache is the Redis side.
type Cache interface {
	GetCachedAccounts(ctx context.Context) (data []byte, found bool, err error)
	SetCachedAccounts(ctx context.Context, data []byte, ttl time.Duration) error
}

const (
	// forceCooldown bounds how often a lookup miss or login failure may bypass
	// the cache. Without it a mailbox that does not exist (or an outage that fails
	// every login at once) would turn each attempt into a Mongo query.
	forceCooldown = 30 * time.Second
	loadTimeout   = 15 * time.Second
)

type Source struct {
	db    Database
	cache Cache
	ttl   time.Duration
	group singleflight.Group

	lastForce atomic.Int64 // unix nanos of the last cache-bypassing load
	now       func() time.Time
}

func New(db Database, cache Cache) *Source {
	return &Source{db: db, cache: cache, ttl: constants.EmailAccountsCacheTTL, now: time.Now}
}

// FetchActiveAccounts returns every active account: from the cache if present,
// otherwise from Mongo (and the cache is repopulated).
func (s *Source) FetchActiveAccounts(ctx context.Context) ([]models.FlatEmailAccount, error) {
	return s.load(ctx, false)
}

// FetchAccountByConfig finds one account. If it is not in the cached list the
// cache may simply predate it, so Mongo is queried once more (rate-limited)
// before giving up.
func (s *Source) FetchAccountByConfig(ctx context.Context, hospitalID, emailConfigID int) (*models.FlatEmailAccount, error) {
	accounts, err := s.load(ctx, false)
	if err != nil {
		return nil, err
	}
	if a := find(accounts, hospitalID, emailConfigID); a != nil {
		return a, nil
	}
	if s.allowForce() {
		if accounts, err = s.load(ctx, true); err != nil {
			return nil, err
		}
		if a := find(accounts, hospitalID, emailConfigID); a != nil {
			return a, nil
		}
	}
	return nil, fmt.Errorf("%w: hospitalID=%d emailConfigID=%d", ErrAccountNotFound, hospitalID, emailConfigID)
}

// FetchAccountFresh is FetchAccountByConfig for callers that have evidence the
// cached copy is stale — a login was rejected, or a token was refused. It reads
// Mongo (rate-limited) instead of trusting an hour-old cache entry; when the
// cooldown is active it falls back to the cached view.
func (s *Source) FetchAccountFresh(ctx context.Context, hospitalID, emailConfigID int) (*models.FlatEmailAccount, error) {
	if s.allowForce() {
		accounts, err := s.load(ctx, true)
		if err != nil {
			return nil, err
		}
		if a := find(accounts, hospitalID, emailConfigID); a != nil {
			return a, nil
		}
		return nil, fmt.Errorf("%w: hospitalID=%d emailConfigID=%d", ErrAccountNotFound, hospitalID, emailConfigID)
	}
	return s.FetchAccountByConfig(ctx, hospitalID, emailConfigID)
}

func (s *Source) allowForce() bool {
	now := s.now().UnixNano()
	last := s.lastForce.Load()
	if now-last < int64(forceCooldown) {
		return false
	}
	return s.lastForce.CompareAndSwap(last, now)
}

func find(accounts []models.FlatEmailAccount, hospitalID, emailConfigID int) *models.FlatEmailAccount {
	for i := range accounts {
		if accounts[i].HospitalID == hospitalID && accounts[i].EmailConfigurationID == emailConfigID {
			return &accounts[i]
		}
	}
	return nil
}

// load is the read-through. Concurrent callers share one load. It runs on a
// context detached from any single caller's cancellation, so one impatient
// caller cannot fail the load for the others.
func (s *Source) load(ctx context.Context, bypassCache bool) ([]models.FlatEmailAccount, error) {
	key := "cached"
	if bypassCache {
		key = "bypass"
	}
	v, err, _ := s.group.Do(key, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loadTimeout)
		defer cancel()

		if !bypassCache {
			if accounts, ok := s.fromCache(ctx); ok {
				return accounts, nil
			}
		}
		accounts, err := s.db.GetEmailAccounts(ctx)
		if err != nil {
			return nil, err
		}
		s.toCache(ctx, accounts)
		log.Printf("[accounts] loaded %d active accounts from MongoDB (cache ttl %s)", len(accounts), s.ttl)
		return accounts, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]models.FlatEmailAccount), nil
}

// fromCache treats every cache problem as a miss: Redis being down or holding a
// corrupt value must degrade to a Mongo read, never fail the caller.
func (s *Source) fromCache(ctx context.Context) ([]models.FlatEmailAccount, bool) {
	data, found, err := s.cache.GetCachedAccounts(ctx)
	if err != nil {
		log.Printf("[accounts] cache read failed, falling back to MongoDB: %v", err)
		return nil, false
	}
	if !found {
		return nil, false
	}
	var accounts []models.FlatEmailAccount
	if err := json.Unmarshal(data, &accounts); err != nil {
		log.Printf("[accounts] cache value unreadable, falling back to MongoDB: %v", err)
		return nil, false
	}
	return accounts, true
}

func (s *Source) toCache(ctx context.Context, accounts []models.FlatEmailAccount) {
	data, err := json.Marshal(accounts)
	if err != nil {
		log.Printf("[accounts] marshal for cache: %v", err)
		return
	}
	if err := s.cache.SetCachedAccounts(ctx, data, s.ttl); err != nil {
		log.Printf("[accounts] cache write failed: %v", err)
	}
}
