package pool

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"emailroom/internal/email-reader/graphworker"
	"emailroom/internal/email-reader/imap"
	"emailroom/internal/email-reader/metrics"
	"emailroom/internal/shared/accountsource"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/shared/sqspublisher"
)

// workerHandle is satisfied by both imap.Worker and graph.Worker so the pool
// can manage either transparently.
type workerHandle interface {
	Run(ctx context.Context)
	Stop()
}

// Options sizes the pipeline. Zero values take the defaults in constants.
type Options struct {
	MaxWorkers    int // watchers (one per mailbox) per pod — the entity-bound cap
	MaxProcessors int // shared processor goroutines per pod — the work-bound cap
	MaxBodyBytes  int
	Meter         *metrics.Meter
}

// Pool manages workers — one per active email account, IMAP or Graph.
//
// IMAP mailboxes run as two goroutine populations: one watcher per mailbox
// (holds IDLE, discovers UIDs, dispatches jobs, never processes) and a shared
// pool of processors that pull jobs from a bounded channel. The channel is the
// backpressure point: when processors fall behind, watchers block on send.
type Pool struct {
	mu          sync.RWMutex
	workers     map[string]workerHandle
	cancelFns   map[string]context.CancelFunc
	redis       *redisstore.Store
	mongo       *mongostore.Store
	sqs         *sqspublisher.Publisher
	accounts    *accountsource.Source
	graphTokens *graph.TokenManager
	maxWorkers  int
	cfgHolder   *serviceconfig.Holder

	jobs          chan imap.Job
	maxProcessors int
	maxBodyBytes  int
	meter         *metrics.Meter
}

// New creates an empty worker pool with opts.MaxWorkers watchers per pod and
// opts.MaxProcessors shared processors (call Start to launch them).
// graphTokens may be nil if Graph integration is not configured; in that case
// any GraphAPI account will be skipped with a log line.
func New(
	redis *redisstore.Store,
	mongo *mongostore.Store,
	sqs *sqspublisher.Publisher,
	accounts *accountsource.Source,
	graphTokens *graph.TokenManager,
	opts Options,
	cfgHolder *serviceconfig.Holder,
) *Pool {
	maxWorkers := opts.MaxWorkers
	maxProcessors := opts.MaxProcessors
	if maxProcessors <= 0 {
		maxProcessors = constants.DefaultMaxProcessors
	}
	return &Pool{
		jobs:          make(chan imap.Job, maxProcessors*2),
		maxProcessors: maxProcessors,
		maxBodyBytes:  opts.MaxBodyBytes,
		meter:         opts.Meter,
		workers:       make(map[string]workerHandle),
		cancelFns:     make(map[string]context.CancelFunc),
		redis:         redis,
		mongo:         mongo,
		sqs:           sqs,
		accounts:      accounts,
		graphTokens:   graphTokens,
		maxWorkers:    maxWorkers,
		cfgHolder:     cfgHolder,
	}
}

// Start launches the shared processors. They run until ctx is cancelled.
func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.maxProcessors; i++ {
		go p.processor(ctx)
	}
	log.Printf("[pool] %d processors started (job queue depth %d)", p.maxProcessors, cap(p.jobs))
}

func (p *Pool) processor(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-p.jobs:
			// W is timed from dequeue to persisted. Queue wait is excluded: it
			// grows with the backlog and would feed back into C. Failures are
			// included — a timeout is the sample W most needs to see.
			start := time.Now()
			job.Worker.Handle(ctx, job)
			p.meter.Processed(time.Since(start))
		}
	}
}

// Backlog is B for this pod: UIDs discovered and not yet finished, summed over
// its IMAP watchers.
func (p *Pool) Backlog() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var b int64
	for _, w := range p.workers {
		if iw, ok := w.(interface{ Backlog() int64 }); ok {
			b += iw.Backlog()
		}
	}
	return b
}

// Concurrency is the number of processors this pod runs: concurrency_per_pod,
// the value KEDA's targetValue must equal.
func (p *Pool) Concurrency() int { return p.maxProcessors }

// StartWorker launches (or restarts) a worker for the given account. It
// reports whether one is now running: the caller has already claimed the
// account, so false means that claim must be released.
func (p *Pool) StartWorker(ctx context.Context, cfg *models.EmailConfig) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, exists := p.workers[cfg.Email]; !exists && len(p.workers) >= p.maxWorkers {
		log.Printf("[pool] max workers reached (%d), skipping %s", p.maxWorkers, cfg.Email)
		return false
	}

	if cancel, ok := p.cancelFns[cfg.Email]; ok {
		cancel()
	}
	if w, ok := p.workers[cfg.Email]; ok {
		w.Stop()
	}

	workerCtx, cancel := context.WithCancel(ctx)
	p.cancelFns[cfg.Email] = cancel

	worker, err := p.buildWorker(cfg)
	if err != nil {
		cancel()
		delete(p.cancelFns, cfg.Email)
		log.Printf("[pool] cannot start worker for %s: %v", cfg.Email, err)
		return false
	}

	p.workers[cfg.Email] = worker

	go func() {
		defer func() {
			p.mu.Lock()
			delete(p.workers, cfg.Email)
			delete(p.cancelFns, cfg.Email)
			p.mu.Unlock()
		}()
		worker.Run(workerCtx)
	}()

	log.Printf("[pool] started %s worker for %s", cfg.IntegrationType, cfg.Email)
	return true
}

// buildWorker dispatches to the IMAP or Graph constructor based on the
// account's integration type.
func (p *Pool) buildWorker(cfg *models.EmailConfig) (workerHandle, error) {
	switch cfg.IntegrationType {
	case constants.IntegrationIMAP:
		return imap.NewWorker(imap.WorkerConfig{
			Email:           cfg.Email,
			Password:        cfg.Password,
			Provider:        cfg.Provider,
			ProviderID:      cfg.ProviderID,
			IntegrationType: cfg.IntegrationType,
			AuthMethod:      cfg.AuthMethod,
			ConnectionLimit: cfg.ConnectionLimit,
			HospitalID:      cfg.HospitalID,
			EmailConfigID:   cfg.EmailConfigID,
			Redis:           p.redis,
			Mongo:           p.mongo,
			SQS:             p.sqs,
			Tokens:          p.graphTokens,
			CfgHolder:       p.cfgHolder,
			CredRefreshFn:   p.credRefreshFn(),
			Jobs:            p.jobs,
			Meter:           p.meter,
			MaxBodyBytes:    p.maxBodyBytes,
		}), nil

	case constants.IntegrationGraphAPI:
		if p.graphTokens == nil {
			return nil, fmt.Errorf("graph token manager not configured")
		}
		return graphworker.NewWorker(graphworker.WorkerConfig{
			Email:           cfg.Email,
			Provider:        cfg.Provider,
			IntegrationType: cfg.IntegrationType,
			HospitalID:      cfg.HospitalID,
			EmailConfigID:   cfg.EmailConfigID,
			Tokens:          p.graphTokens,
			Redis:           p.redis,
			Mongo:           p.mongo,
			SQS:             p.sqs,
			CfgHolder:       p.cfgHolder,
			Meter:           p.meter,
		}), nil

	default:
		return nil, fmt.Errorf("unsupported integration type %q", cfg.IntegrationType)
	}
}

// credRefreshFn returns the closure used by IMAP workers to refresh
// per-account credentials from the account list.
func (p *Pool) credRefreshFn() func(ctx context.Context, hospitalID, emailConfigID int) (string, error) {
	return func(ctx context.Context, hospitalID, emailConfigID int) (string, error) {
		// A rejected login is evidence the cached copy may be stale (password
		// rotated), so read Mongo rather than trusting an hour-old cache entry.
		account, err := p.accounts.FetchAccountFresh(ctx, hospitalID, emailConfigID)
		if err != nil {
			return "", err
		}
		if account.PasswordDecryptFailed {
			if err := p.redis.SetStatus(ctx, account.EmailAddress, constants.StatusAuthFailed); err != nil {
				log.Printf("[pool] redis SetStatus %s: %v", account.EmailAddress, err)
			}
			return "", fmt.Errorf("invalid credentials: stored password failed to decrypt")
		}
		if err := p.redis.UpdatePassword(ctx, account.EmailAddress, account.EmailPassword); err != nil {
			log.Printf("[pool] redis UpdatePassword %s: %v", account.EmailAddress, err)
		}
		if err := p.redis.SetStatus(ctx, account.EmailAddress, constants.StatusActive); err != nil {
			log.Printf("[pool] redis SetStatus %s: %v", account.EmailAddress, err)
		}
		if err := p.redis.PublishCredentialRefresh(ctx, account.EmailAddress); err != nil {
			log.Printf("[pool] publish credential_refresh %s: %v", account.EmailAddress, err)
		}
		return account.EmailPassword, nil
	}
}

// StopWorker stops the worker for a given email address.
func (p *Pool) StopWorker(email string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if cancel, ok := p.cancelFns[email]; ok {
		cancel()
		delete(p.cancelFns, email)
	}
	if w, ok := p.workers[email]; ok {
		w.Stop()
		delete(p.workers, email)
	}
	log.Printf("[pool] stopped worker for %s", email)
}

// StopAll stops every running worker.
func (p *Pool) StopAll() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for email, cancel := range p.cancelFns {
		cancel()
		if w, ok := p.workers[email]; ok {
			w.Stop()
		}
		log.Printf("[pool] stopped worker for %s", email)
	}
	p.workers = make(map[string]workerHandle)
	p.cancelFns = make(map[string]context.CancelFunc)
}

// ActiveCount returns the number of currently running workers.
func (p *Pool) ActiveCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.workers)
}
