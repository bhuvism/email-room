package cron

import (
	"context"
	"fmt"
	"log"
	"sync"

	"emailroom/internal/shared/constants"
	sharedimap "emailroom/internal/shared/imap"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/redisstore"
)

// AccountLister yields the active mailbox list (accountsource.Source: Redis
// cache first, MongoDB on a miss).
type AccountLister interface {
	FetchActiveAccounts(ctx context.Context) ([]models.FlatEmailAccount, error)
}

// Syncer mirrors the active-mailbox list into per-account Redis configs, then
// exits. Pods claim from Redis themselves (see Scheduler), so the list is
// resolved once per slot cluster-wide instead of once per pod.
//
// Run by `email-reader --sync-once` as the email-reader-sync CronJob, whose
// manifest infra maintains. The list comes from application_configurations
// through a one-hour Redis cache, so the Job only opens a MongoDB connection
// (briefly, then closes it) when that cache has expired.
type Syncer struct {
	accounts AccountLister
	redis    *redisstore.Store
}

// NewSyncer creates a Syncer.
func NewSyncer(accounts AccountLister, redis *redisstore.Store) *Syncer {
	return &Syncer{
		accounts: accounts,
		redis:    redis,
	}
}

// Run writes every active account to Redis and deletes the entries the list no
// longer returns.
//
// Errors only if the read fails. A single bad account is logged and skipped
// so it cannot cost the run every other mailbox — so a partial sync still
// exits 0 and the Job shows green.
func (s *Syncer) Run(ctx context.Context) error {
	log.Println("[sync] loading active mailbox list (cache, then MongoDB)...")

	accounts, err := s.accounts.FetchActiveAccounts(ctx)
	if err != nil {
		log.Printf("[sync] fetch active accounts: %v", err)
		return err
	}
	log.Printf("[sync] fetched %d active accounts", len(accounts))

	// Fixed rather than the Mongo-backed cron_sync_max_concurrency: a 0 there
	// would make this unbuffered and deadlock the first send below.
	sem := make(chan struct{}, constants.CronSyncMaxConcurrency)
	var wg sync.WaitGroup

	for _, account := range accounts {
		account := account
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() {
				<-sem
				wg.Done()
			}()
			s.storeAccount(ctx, account)
		}()
	}
	wg.Wait()

	s.removeStaleAccounts(ctx, accounts)

	log.Printf("[sync] complete — %d accounts mirrored to Redis", len(accounts))
	return nil
}

// storeAccount writes one account to Redis. It does not claim the account:
// this process exits immediately, so the claim would strand that mailbox until
// the heartbeat TTL expired.
func (s *Syncer) storeAccount(ctx context.Context, account models.FlatEmailAccount) {
	status := constants.StatusActive
	if account.PasswordDecryptFailed {
		status = constants.StatusAuthFailed
	}

	authMethod := sharedimap.ResolveAuthMethod(account.IntegrationType, account.AccessToken)

	cfg := &models.EmailConfig{
		Email:           account.EmailAddress,
		Password:        account.EmailPassword,
		Provider:        account.EmailProvider,
		IntegrationType: account.IntegrationType,
		AuthMethod:      authMethod,
		Status:          status,
		ConnectionLimit: account.ConnectionLimit,
		ProviderID:      fmt.Sprintf("%d", account.EmailConfigurationID),
		HospitalID:      account.HospitalID,
		EmailConfigID:   account.EmailConfigurationID,
	}

	if err := s.redis.SaveEmailConfig(ctx, account.EmailAddress, cfg); err != nil {
		log.Printf("[sync] save redis config %s: %v", account.EmailAddress, err)
		return
	}

	// Warm the token cache so a worker's first connect need not re-fetch a token
	// we already hold. Covers Graph (delta polling) and Gmail IMAP (XOAUTH2).
	if account.AccessToken != "" &&
		(cfg.IntegrationType == constants.IntegrationGraphAPI || authMethod == constants.AuthMethodXOAUTH2) {
		ttl := constants.OAuthTokenTTL(account.AccessTokenExpiresAt)
		if err := s.redis.SetGraphToken(ctx, account.EmailAddress, account.AccessToken, ttl); err != nil {
			log.Printf("[sync] seed oauth token %s: %v", account.EmailAddress, err)
		}
	}

	// Stored, but with status=auth_failed so the pods' claim loop skips it.
	if account.PasswordDecryptFailed {
		log.Printf("[sync] %s marked %s — its password failed to decrypt", account.EmailAddress, constants.StatusAuthFailed)
	}
}

// removeStaleAccounts deletes Redis configs no longer in the list. Only runs
// after a successful load, so a Mongo failure leaves Redis as last-known-good.
//
// It stops no workers — this process owns none. The pod holding one stops it
// on its next tick, when EmailConfigExists returns false.
func (s *Syncer) removeStaleAccounts(ctx context.Context, accounts []models.FlatEmailAccount) {
	active := make(map[string]struct{}, len(accounts))
	for _, account := range accounts {
		active[account.EmailAddress] = struct{}{}
	}

	emails, err := s.redis.ScanEmailConfigEmails(ctx)
	if err != nil {
		log.Printf("[sync] scan redis configs for cleanup: %v", err)
		return
	}

	removed := 0
	for _, email := range emails {
		if _, ok := active[email]; ok {
			continue
		}
		if err := s.redis.DeleteEmailConfig(ctx, email); err != nil {
			log.Printf("[sync] delete stale redis config %s: %v", email, err)
			continue
		}
		log.Printf("[sync] removed stale account %s (no longer in the account list)", email)
		removed++
	}
	if removed > 0 {
		log.Printf("[sync] removed %d stale accounts from Redis", removed)
	}
}
