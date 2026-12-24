package graph

import (
	"context"
	"fmt"
	"log"

	"emailroom/internal/shared/accountsource"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/redisstore"

	"golang.org/x/sync/singleflight"
)

// TokenManager resolves per-user delegated access tokens from the account
// source (application_configurations, via its Redis cache) and caches them
// per mailbox in Redis. When a worker needs a token (cache miss, or a 401 from
// Graph), it looks the account up and uses its access_token. Tokens are keyed by
// mailbox so each account has its own independent cache entry; concurrent
// fetches for the same mailbox are coalesced through singleflight.
type TokenManager struct {
	accounts *accountsource.Source
	redis    *redisstore.Store
	group    singleflight.Group
}

// NewTokenManager builds a TokenManager backed by the account source. Tokens are kept in Redis under graph_token:{email} with a
// TTL slightly under one hour.
func NewTokenManager(accounts *accountsource.Source, redis *redisstore.Store) *TokenManager {
	return &TokenManager{
		accounts: accounts,
		redis:    redis,
	}
}

// Token returns a valid bearer token for the given mailbox. It serves the
// cached value when available; otherwise it asks the account list for a fresh one and
// caches the result. forceRefresh bypasses the cache (used after a 401
// from Graph indicates the cached token is no longer valid).
func (t *TokenManager) Token(ctx context.Context, hospitalID, emailConfigID int, email string, forceRefresh bool) (string, error) {
	if email == "" {
		return "", fmt.Errorf("email is required for graph token lookup")
	}

	if !forceRefresh {
		if cached, err := t.redis.GetGraphToken(ctx, email); err == nil && cached != "" {
			return cached, nil
		}
	}

	v, err, _ := t.group.Do(email, func() (any, error) {
		// Re-check cache inside singleflight — another goroutine for the
		// same mailbox may have populated it while we were waiting.
		if !forceRefresh {
			if cached, err := t.redis.GetGraphToken(ctx, email); err == nil && cached != "" {
				return cached, nil
			}
		}
		return t.refreshFromSource(ctx, hospitalID, emailConfigID, email, forceRefresh)
	})
	if err != nil {
		return "", err
	}
	return v.(string), nil
}

// refreshFromSource reads the token from the account document. force is set
// after a 401, meaning the token we held was refused: bypass the cached account
// list (rate-limited) in case Mongo already holds a newer one.
func (t *TokenManager) refreshFromSource(ctx context.Context, hospitalID, emailConfigID int, email string, force bool) (string, error) {
	var (
		account *models.FlatEmailAccount
		err     error
	)
	if force {
		account, err = t.accounts.FetchAccountFresh(ctx, hospitalID, emailConfigID)
	} else {
		account, err = t.accounts.FetchAccountByConfig(ctx, hospitalID, emailConfigID)
	}
	if err != nil {
		return "", fmt.Errorf("lookup access token for %s: %w", email, err)
	}
	if account.AccessToken == "" {
		return "", fmt.Errorf("no access token configured for %s", email)
	}
	if err := t.redis.SetGraphToken(ctx, email, account.AccessToken, constants.GraphTokenCacheTTL); err != nil {
		log.Printf("[graph-token] cache write %s: %v", email, err)
	}
	return account.AccessToken, nil
}
