package cron

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	workerpool "emailroom/internal/email-reader/pool"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/redisstore"
)

// Scheduler keeps this pod's worker set in step with Redis. It never reads
// the account list: the email-reader-sync CronJob writes it to Redis (see Syncer), and
// each tick this pod claims whatever no pod currently holds.
//
// It runs continuously rather than on the CronJob's schedule so a pod starting
// mid-interval (rolling deploy, KEDA scale-up, OOMKill) picks up its share now
// instead of at the next 8-hourly slot.
type Scheduler struct {
	redis    *redisstore.Store
	pool     *workerpool.Pool
	interval time.Duration
	stop     chan struct{}
	stopOnce sync.Once

	// ineligible holds mailboxes the last read showed cannot be claimed
	// (auth_failed, unsupported integration), with when to read them again.
	// They stay unclaimed forever, so without this every pass would re-read
	// their configs. Only the claim-loop goroutine touches it.
	ineligible map[string]time.Time
	now        func() time.Time
}

// New creates a Scheduler.
func New(redis *redisstore.Store, pool *workerpool.Pool) *Scheduler {
	return &Scheduler{
		redis:      redis,
		pool:       pool,
		interval:   constants.ClaimLoopInterval,
		stop:       make(chan struct{}),
		ineligible: make(map[string]time.Time),
		now:        time.Now,
	}
}

// Start runs one claim pass immediately, then one every ClaimLoopInterval.
func (s *Scheduler) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()

		s.claimPass(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stop:
				return
			case <-ticker.C:
				s.claimPass(ctx)
			}
		}
	}()
	log.Printf("[claim] loop started (interval=%s)", s.interval)
}

// Stop ends the claim loop. Safe to call more than once.
func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() { close(s.stop) })
}

// unclaimedSet returns the mailboxes in all that no pod currently holds. A
// heartbeat with no config behind it is ignored — it expires on its own.
func unclaimedSet(all, claimed []string) map[string]struct{} {
	held := make(map[string]struct{}, len(claimed))
	for _, email := range claimed {
		held[email] = struct{}{}
	}
	unclaimed := make(map[string]struct{})
	for _, email := range all {
		if _, ok := held[email]; !ok {
			unclaimed[email] = struct{}{}
		}
	}
	return unclaimed
}

// toLoad returns the unclaimed mailboxes whose config is worth reading this
// pass: those not marked ineligible, or whose recheck time has come. It also
// forgets marks for mailboxes that are no longer unclaimed.
func (s *Scheduler) toLoad(unclaimed map[string]struct{}) []string {
	now := s.now()
	for email := range s.ineligible {
		if _, ok := unclaimed[email]; !ok {
			delete(s.ineligible, email) // claimed or removed: drop the mark
		}
	}
	emails := make([]string, 0, len(unclaimed))
	for email := range unclaimed {
		if until, ok := s.ineligible[email]; ok && now.Before(until) {
			continue
		}
		emails = append(emails, email)
	}
	return emails
}

// eligible reports whether this pod may claim cfg. Ineligible mailboxes are
// remembered so the next passes skip reading them until the recheck time.
func (s *Scheduler) eligible(cfg *models.EmailConfig) bool {
	ok := (cfg.IntegrationType == constants.IntegrationIMAP || cfg.IntegrationType == constants.IntegrationGraphAPI) &&
		// Password failed to decrypt — claiming it would burn a worker
		// slot on a guaranteed login failure until the next sync fixes it.
		cfg.Status != constants.StatusAuthFailed
	if ok {
		delete(s.ineligible, cfg.Email)
	} else {
		s.ineligible[cfg.Email] = s.now().Add(constants.ClaimIneligibleRecheck)
	}
	return ok
}

// claimPass claims every mailbox in Redis that no pod currently holds.
//
// Two SCANs are the whole steady-state cost: with nothing unclaimed the pass
// returns without reading a single hash. A pass that finds unclaimed mailboxes
// reads only their configs, and mailboxes known to be unclaimable (auth_failed,
// unsupported type) are re-read only every ClaimIneligibleRecheck. That keeps a
// 1-minute cadence affordable on per-command billed Redis.
func (s *Scheduler) claimPass(ctx context.Context) {
	all, err := s.redis.ScanEmailConfigEmails(ctx)
	if err != nil {
		log.Printf("[claim] scan email configs: %v", err)
		return
	}
	claimed, err := s.redis.ScanHeartbeatEmails(ctx)
	if err != nil {
		log.Printf("[claim] scan heartbeats: %v", err)
		return
	}

	unclaimed := unclaimedSet(all, claimed)
	if len(unclaimed) == 0 {
		return
	}

	emails := s.toLoad(unclaimed)
	if len(emails) == 0 {
		return
	}
	configs, err := s.redis.GetEmailConfigs(ctx, emails)
	if err != nil {
		log.Printf("[claim] load email configs: %v", err)
		return
	}

	sem := make(chan struct{}, constants.CronSyncMaxConcurrency)
	var wg sync.WaitGroup
	var started atomic.Int64

	for _, cfg := range configs {
		if !s.eligible(cfg) {
			continue
		}

		cfg := cfg
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() {
				<-sem
				wg.Done()
			}()

			won, err := s.redis.ClaimAccount(ctx, cfg.Email)
			if err != nil {
				log.Printf("[claim] claim %s: %v", cfg.Email, err)
				return
			}
			if !won {
				return
			}
			// Never hold a claim we are not running: at the maxWorkers ceiling
			// the claim would block every other pod for the heartbeat TTL.
			if !s.pool.StartWorker(ctx, cfg) {
				if err := s.redis.ReleaseAccount(ctx, cfg.Email); err != nil {
					log.Printf("[claim] release %s after failed start: %v", cfg.Email, err)
				}
				return
			}
			started.Add(1)
		}()
	}
	wg.Wait()

	if n := started.Load(); n > 0 {
		log.Printf("[claim] started %d worker(s) — %d active", n, s.pool.ActiveCount())
	}
}
