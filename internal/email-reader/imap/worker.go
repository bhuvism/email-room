package imap

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"emailroom/internal/email-reader/metrics"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/handoff"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"

	goimap "github.com/emersion/go-imap"
	idle "github.com/emersion/go-imap-idle"
	"github.com/emersion/go-imap/client"

	sharedimap "emailroom/internal/shared/imap"
)

var IST = time.FixedZone("IST", 5*60*60+30*60)

func compilePatterns(patterns []string) []*regexp.Regexp {
	var out []*regexp.Regexp
	for _, p := range patterns {
		re, err := regexp.Compile(p)
		if err != nil {
			log.Printf("[imap] invalid regex %q: %v (skipped)", p, err)
			continue
		}
		out = append(out, re)
	}
	return out
}

type WorkerConfig struct {
	Email           string
	Password        string
	Provider        string
	ProviderID      string
	IntegrationType string
	AuthMethod      string // password | xoauth2
	ConnectionLimit int
	HospitalID      int
	EmailConfigID   int

	Redis *redisstore.Store
	Mongo *mongostore.Store
	SQS   handoff.Publisher

	// Tokens resolves OAuth access tokens from the account list (cached in Redis,
	// force-refreshed on auth failure). Required when AuthMethod is xoauth2;
	// unused for password accounts.
	Tokens *graph.TokenManager

	CfgHolder *serviceconfig.Holder

	CredRefreshFn func(ctx context.Context, hospitalID, emailConfigID int) (string, error)

	// Jobs is the shared, bounded channel the processors consume. The watcher
	// only discovers UIDs and sends them here; it never processes a message.
	Jobs chan<- Job
	// Meter receives λ (discovered) samples. May be nil.
	Meter *metrics.Meter
	// MaxBodyBytes caps each stored text body (BSON documents max out at 16MB).
	MaxBodyBytes int
}

// Job is one message to process. Any processor may run it.
type Job struct {
	Worker  *Worker
	UID     uint32
	Attempt int
}

const maxCredRefreshAttempts = 3

// errCredentialsExhausted means login failed and credential refresh attempts
// are exhausted; the Run loop stops the worker instead of retrying.
var errCredentialsExhausted = fmt.Errorf("credential refresh exhausted")

// errConfigInvalid means a non-credential configuration error (unknown
// provider, INBOX unavailable) — retrying won't fix it, the Run loop stops.
var errConfigInvalid = fmt.Errorf("invalid IMAP configuration")

type Worker struct {
	email            string
	password         string
	provider         string
	providerID       string
	integrType       string
	authMethod       string
	connLimit        int
	hospitalID       int
	emailConfigID    int
	redis            *redisstore.Store
	mongo            *mongostore.Store
	sqs              handoff.Publisher
	tokens           *graph.TokenManager
	cfgHolder        *serviceconfig.Holder
	credRefresh      func(ctx context.Context, hospitalID, emailConfigID int) (string, error)
	otpClassifier    *OTPClassifier
	credRefreshCount int

	imapClient *client.Client
	idleClient *idle.Client
	newMail    <-chan struct{} // see notices

	// credMu guards password/credRefreshCount, which the watcher's reconnect
	// path rewrites while pooled dials read them.
	credMu sync.Mutex

	jobs         chan<- Job
	meter        *metrics.Meter
	maxBodyBytes int
	conns        *ConnPool // K connections for the processors; the watcher's IDLE connection is separate

	// Discovery cursor: next UID to look for, and the completion tracker the
	// Redis watermark is derived from. Both survive reconnects (not restarts).
	cursorReady  bool
	nextUID      uint32
	marks        *Marks
	undispatched atomic.Int64

	stopOnce sync.Once
	stopCh   chan struct{}
}

func NewWorker(cfg WorkerConfig) *Worker {
	w := newWorker(cfg)
	// K processor connections. The watcher holds one more for IDLE, and
	// attachment-reader has a share of its own.
	k, _ := sharedimap.ShareConnections(cfg.ConnectionLimit)
	if l := cfg.ConnectionLimit; l > 0 && l < sharedimap.MinConnLimit {
		log.Printf("[worker:%s] connection_limit %d is too low: up to %d connections are used", cfg.Email, l, sharedimap.MinConnLimit)
	}
	w.conns = NewConnPool(k, w.dialForPool)
	return w
}

func newWorker(cfg WorkerConfig) *Worker {
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = constants.DefaultMaxBodyBytes
	}
	return &Worker{
		jobs:          cfg.Jobs,
		marks:         NewMarks(0),
		meter:         cfg.Meter,
		maxBodyBytes:  maxBody,
		email:         cfg.Email,
		password:      cfg.Password,
		provider:      cfg.Provider,
		providerID:    cfg.ProviderID,
		integrType:    cfg.IntegrationType,
		authMethod:    cfg.AuthMethod,
		connLimit:     cfg.ConnectionLimit,
		hospitalID:    cfg.HospitalID,
		emailConfigID: cfg.EmailConfigID,
		redis:         cfg.Redis,
		mongo:         cfg.Mongo,
		sqs:           cfg.SQS,
		tokens:        cfg.Tokens,
		cfgHolder:     cfg.CfgHolder,
		credRefresh:   cfg.CredRefreshFn,
		otpClassifier: NewOTPClassifier(cfg.CfgHolder.Snapshot()),
		stopCh:        make(chan struct{}),
	}
}

// Stop signals the worker to stop processing.
func (w *Worker) Stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
}

func (w *Worker) reconnectBackoff() time.Duration {
	return time.Duration(w.cfgHolder.Snapshot().ReconnectBackoffSeconds) * time.Second
}

func (w *Worker) initialFetchWindow() time.Duration {
	return time.Duration(w.cfgHolder.Snapshot().InitialFetchWindowMinutes) * time.Minute
}

func (w *Worker) sqsPublishTimeout() time.Duration {
	return time.Duration(w.cfgHolder.Snapshot().SQSPublishTimeoutSeconds) * time.Second
}

func (w *Worker) idlePollInterval() time.Duration {
	if secs := w.cfgHolder.Snapshot().IdlePollIntervalSeconds; secs > 0 {
		return time.Duration(secs) * time.Second
	}
	return 10 * time.Second
}

// Run is the main worker loop: connect -> fetch -> IDLE, reconnect on failure.
func (w *Worker) Run(ctx context.Context) {
	hbCtx, hbCancel := context.WithCancel(ctx)
	go w.renewHeartbeat(hbCtx)

	defer func() {
		hbCancel()
		if w.imapClient != nil {
			_ = w.imapClient.Logout()
		}
		w.conns.Close()
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = w.redis.ReleaseAccount(cleanupCtx, w.email)
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		default:
		}

		if err := w.connect(ctx); err != nil {
			if err == errCredentialsExhausted {
				log.Printf("[worker:%s] stopping — credentials exhausted, waiting for cron sync", w.email)
				return
			}
			if err == errConfigInvalid {
				log.Printf("[worker:%s] stopping — invalid IMAP configuration, waiting for cron sync", w.email)
				return
			}
			log.Printf("[worker:%s] connect error: %v — retrying in %v", w.email, err, w.reconnectBackoff())
			select {
			case <-time.After(w.reconnectBackoff()):
			case <-ctx.Done():
				return
			case <-w.stopCh:
				return
			}
			continue
		}

		if err := w.initDiscovery(ctx); err != nil {
			log.Printf("[worker:%s] initial discovery error: %v", w.email, err)
		}

		w.idleLoop(ctx)

		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		default:
			log.Printf("[worker:%s] reconnecting...", w.email)
			if w.imapClient != nil {
				_ = w.imapClient.Logout()
				w.imapClient = nil
			}
			_ = w.redis.SetIsActive(ctx, w.email, false)
		}
	}
}

// connect opens the watcher's connection: dial + authenticate + select INBOX
// (read-only), with the Redis/credential bookkeeping that only the watcher owns.
func (w *Worker) connect(ctx context.Context) error {
	c, err := w.dialAndAuth(ctx, true)
	if err != nil {
		return err
	}

	if _, err := c.Select(constants.IMAPInboxName, true); err != nil {
		_ = c.Logout()
		log.Printf("[worker:%s] invalid IMAP configuration: select INBOX failed: %v — stopping worker, will retry on next cron sync",
			w.email, err)
		return errConfigInvalid
	}

	w.imapClient = c
	w.idleClient = idle.NewClient(c)
	w.setCredRefreshCount(0)

	if err := w.redis.SetIsActive(ctx, w.email, true); err != nil {
		log.Printf("[worker:%s] redis SetIsActive error: %v", w.email, err)
	}
	log.Printf("[worker:%s] connected and authenticated", w.email)
	return nil
}

// dialForPool opens a processor connection: authenticated, INBOX selected
// read-only, no unilateral-update channel, bounded command timeout. It never
// refreshes credentials or touches Redis status — a login failure here is
// left for the watcher's reconnect path to repair.
func (w *Worker) dialForPool(ctx context.Context) (*client.Client, error) {
	c, err := w.dialAndAuth(ctx, false)
	if err != nil {
		return nil, err
	}
	c.Timeout = pooledCmdTimeout
	if _, err := c.Select(constants.IMAPInboxName, true); err != nil {
		_ = c.Logout()
		return nil, fmt.Errorf("select INBOX: %w", err)
	}
	return c, nil
}

const pooledCmdTimeout = 60 * time.Second

// notices reports new mail on c, however many notices the server sends, as one signal.
// It takes them at all times: go-imap reads answers and notices from the same connection,
// so a notice left waiting would hold up the answer to the next command, for good.
func notices(c *client.Client) <-chan struct{} {
	updates := make(chan client.Update, 16)
	c.Updates = updates
	newMail := make(chan struct{}, 1)
	go func() {
		for {
			select {
			case u := <-updates:
				if _, ok := u.(*client.MailboxUpdate); ok {
					select {
					case newMail <- struct{}{}:
					default: // already said
					}
				}
			case <-c.LoggedOut():
				return
			}
		}
	}()
	return newMail
}

// dialAndAuth dials TLS and authenticates (password or XOAUTH2). When
// watcher is true it is told of new mail, and also owns the failure bookkeeping:
// auth_failed status and credential refresh.
func (w *Worker) dialAndAuth(ctx context.Context, watcher bool) (*client.Client, error) {
	provCfg, ok := sharedimap.GetProviderConfig(w.provider)
	if !ok {
		log.Printf("[worker:%s] invalid IMAP configuration: unknown provider %q — stopping worker, will retry on next cron sync",
			w.email, w.provider)
		return nil, errConfigInvalid
	}

	if watcher {
		log.Printf("[worker:%s] connecting to %s", w.email, provCfg.Addr())
	}
	c, err := client.DialTLS(provCfg.Addr(), nil)
	if err != nil {
		return nil, fmt.Errorf("dial TLS: %w", err)
	}
	if watcher {
		w.newMail = notices(c)
	}

	if w.useOAuth() {
		if err := w.authenticateOAuth(ctx, c, watcher); err != nil {
			_ = c.Logout()
			return nil, err
		}
		return c, nil
	}

	if err := c.Login(w.email, w.getPassword()); err != nil {
		_ = c.Logout()
		if !watcher {
			return nil, fmt.Errorf("login: %w", err)
		}
		_ = w.redis.SetStatus(ctx, w.email, constants.StatusAuthFailed)

		if n := w.getCredRefreshCount(); n >= maxCredRefreshAttempts {
			log.Printf("[worker:%s] login failed and credential refresh exhausted (%d/%d) — stopping worker, will retry on next cron sync",
				w.email, n, maxCredRefreshAttempts)
			return nil, errCredentialsExhausted
		}

		log.Printf("[worker:%s] login failed — refreshing credentials from the account list", w.email)
		w.tryCredentialRefresh(ctx)
		return nil, fmt.Errorf("login: %w", err)
	}
	return c, nil
}

func (w *Worker) getPassword() string {
	w.credMu.Lock()
	defer w.credMu.Unlock()
	return w.password
}

func (w *Worker) getCredRefreshCount() int {
	w.credMu.Lock()
	defer w.credMu.Unlock()
	return w.credRefreshCount
}

func (w *Worker) setCredRefreshCount(n int) {
	w.credMu.Lock()
	defer w.credMu.Unlock()
	w.credRefreshCount = n
}

// useOAuth reports whether this account logs in with an OAuth bearer token
// (SASL XOAUTH2) rather than a password.
func (w *Worker) useOAuth() bool {
	return w.authMethod == constants.AuthMethodXOAUTH2
}

// authenticateOAuth logs in with SASL XOAUTH2 using an access token resolved
// from the shared TokenManager (Redis cache → the account list). On an auth rejection it
// force-refreshes the token from the account list once and retries, mirroring the Graph
// client's 401 handling. A persistent failure returns errCredentialsExhausted
// so Run() stops the worker until the next cron sync supplies a fresh token.
func (w *Worker) authenticateOAuth(ctx context.Context, c *client.Client, watcher bool) error {
	if w.tokens == nil {
		log.Printf("[worker:%s] invalid IMAP configuration: OAuth account but token manager not configured", w.email)
		return errConfigInvalid
	}
	if ok, err := c.SupportAuth(sharedimap.XOAUTH2); err != nil || !ok {
		log.Printf("[worker:%s] invalid IMAP configuration: server does not advertise %s (err=%v)", w.email, sharedimap.XOAUTH2, err)
		return errConfigInvalid
	}

	const oauthAttempts = 2
	var lastErr error
	for attempt := 0; attempt < oauthAttempts; attempt++ {
		token, err := w.tokens.Token(ctx, w.hospitalID, w.emailConfigID, w.email, attempt > 0)
		if err != nil {
			// Couldn't even obtain a token from cache or the account list — transient;
			// let Run() back off and retry rather than stopping the worker.
			return fmt.Errorf("acquire oauth token: %w", err)
		}

		if err := c.Authenticate(sharedimap.NewXOAUTH2Client(w.email, token)); err != nil {
			lastErr = err
			log.Printf("[worker:%s] XOAUTH2 authenticate failed (attempt %d/%d): %v", w.email, attempt+1, oauthAttempts, err)
			continue // next iteration force-refreshes the token
		}

		w.setCredRefreshCount(0)
		return nil
	}

	if !watcher {
		return fmt.Errorf("xoauth2 authenticate: %w", lastErr)
	}
	_ = w.redis.SetStatus(ctx, w.email, constants.StatusAuthFailed)
	log.Printf("[worker:%s] XOAUTH2 authentication exhausted (last error: %v) — stopping worker, will retry on next cron sync", w.email, lastErr)
	return errCredentialsExhausted
}

func (w *Worker) renewHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(constants.HeartbeatRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		case <-ticker.C:
			// One command: renews the claim only while the config still exists.
			exists, err := w.redis.RenewHeartbeatIfConfigured(ctx, w.email)
			if err != nil {
				log.Printf("[worker:%s] heartbeat renew error: %v", w.email, err)
			} else if !exists {
				log.Printf("[worker:%s] account no longer in Redis (removed from the account list) — stopping worker", w.email)
				w.Stop()
				return
			}
		}
	}
}

func (w *Worker) tryCredentialRefresh(ctx context.Context) {
	if w.credRefresh == nil {
		return
	}

	w.credMu.Lock()
	if w.credRefreshCount >= maxCredRefreshAttempts {
		n := w.credRefreshCount
		w.credMu.Unlock()
		log.Printf("[worker:%s] credential refresh skipped — already tried %d times, waiting for cron sync", w.email, n)
		return
	}
	w.credRefreshCount++
	attempt := w.credRefreshCount
	w.credMu.Unlock()
	log.Printf("[worker:%s] credential refresh attempt %d/%d — re-reading the account list for hospitalID=%d emailConfigID=%d",
		w.email, attempt, maxCredRefreshAttempts, w.hospitalID, w.emailConfigID)

	newPwd, err := w.credRefresh(ctx, w.hospitalID, w.emailConfigID)
	if err != nil {
		log.Printf("[worker:%s] credential refresh error: %v", w.email, err)
		return
	}

	w.credMu.Lock()
	w.password = newPwd
	w.credMu.Unlock()
	log.Printf("[worker:%s] credential refresh complete (attempt %d/%d) — retrying login with fresh stored password",
		w.email, attempt, maxCredRefreshAttempts)
}

func (w *Worker) idleLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		default:
		}

		log.Printf("[worker:%s] entering IDLE (poll interval %v)", w.email, w.idlePollInterval())
		stopIdle := make(chan struct{})
		idleDone := make(chan error, 1)

		go func() {
			idleDone <- w.idleClient.IdleWithFallback(stopIdle, 0)
		}()

		pollTimer := time.NewTimer(w.idlePollInterval())

	waitLoop:
		for {
			select {
			case <-w.newMail:
				pollTimer.Stop()
				close(stopIdle)
				<-idleDone
				log.Printf("[worker:%s] new mail notification, fetching...", w.email)
				if err := w.discover(ctx); err != nil {
					log.Printf("[worker:%s] fetch after IDLE notify: %v", w.email, err)
				}
				break waitLoop

			case <-pollTimer.C:
				close(stopIdle)
				<-idleDone
				log.Printf("[worker:%s] IDLE poll interval reached, checking for new mail...", w.email)
				if err := w.discover(ctx); err != nil {
					log.Printf("[worker:%s] fetch after poll: %v", w.email, err)
				}
				break waitLoop

			case err := <-idleDone:
				pollTimer.Stop()
				if err != nil {
					log.Printf("[worker:%s] IDLE error: %v", w.email, err)
					_ = w.redis.SetIsActive(ctx, w.email, false)
					return
				}
				break waitLoop

			case <-ctx.Done():
				pollTimer.Stop()
				close(stopIdle)
				<-idleDone
				return

			case <-w.stopCh:
				pollTimer.Stop()
				close(stopIdle)
				<-idleDone
				return
			}
		}
	}
}

func (w *Worker) classifyOTP(subject, sender, bodyHTML, bodyPlain string) (bool, string) {
	return w.otpClassifier.Classify(subject, sender, bodyHTML, bodyPlain)
}

func sanitizeUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b.WriteRune('\uFFFD')
		} else {
			b.WriteRune(r)
		}
		i += size
	}
	return b.String()
}

func formatAddress(a *goimap.Address) string {
	if a == nil {
		return ""
	}
	return fmt.Sprintf("%s@%s", a.MailboxName, a.HostName)
}

func singleAddress(addrs []*goimap.Address) string {
	if len(addrs) == 0 {
		return ""
	}
	return formatAddress(addrs[0])
}

func addressSlice(addrs []*goimap.Address) []string {
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if a == nil {
			continue
		}
		out = append(out, formatAddress(a))
	}
	return out
}

// Exported wrappers for integration tests.

func (w *Worker) TryCredentialRefresh(ctx context.Context) { w.tryCredentialRefresh(ctx) }

func (w *Worker) ClassifyOTP(subject, sender, bodyHTML, bodyPlain string) (bool, string) {
	return w.classifyOTP(subject, sender, bodyHTML, bodyPlain)
}
