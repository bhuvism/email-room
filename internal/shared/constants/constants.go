package constants

import "time"

// ── IMAP ─────────────────────────────────────────────────────────────────────

const (
	IMAPTLSPort    = 993
	IMAPInboxName  = "INBOX"
	DefaultAttName = "unnamed_attachment"
)

// ── Providers ────────────────────────────────────────────────────────────────

const (
	ProviderGmail   = "gmail"
	ProviderYahoo   = "yahoo"
	ProviderOutlook = "outlook"
)

// ── Integration types ────────────────────────────────────────────────────────

const (
	IntegrationIMAP     = "IMAP"
	IntegrationGRAPH    = "GRAPH"
	IntegrationGraphAPI = "GraphAPI"
)

// ── IMAP auth methods ────────────────────────────────────────────────────────
//
// How an IMAP account authenticates. Password is the default (app password);
// XOAUTH2 is used for Gmail/Workspace accounts where the account list supplies an OAuth
// access token instead of a password.

const (
	AuthMethodPassword = "password"
	AuthMethodXOAUTH2  = "xoauth2"
)

// ── Account statuses ─────────────────────────────────────────────────────────

const (
	StatusActive     = "active"
	StatusAuthFailed = "auth_failed"
	StatusInactive   = "inactive"
)

// ── MongoDB ──────────────────────────────────────────────────────────────────

const (
	MongoCollectionEmails  = "emails"
	MongoCollectionAppCfg  = "application_configurations"
	MongoCollectionResults = "email_ai_results"
	MongoConnectTimeout    = 30 * time.Second
)

// ── Email types ─────────────────────────────────────────────────────────────

const (
	EmailTypeOTP = "OTP"
)

// ── Application configuration keys ──────────────────────────────────────────

const (
	AppCfgUsageIMAPService = "imap_service"
	// AppCfgUsageEmailAccounts is the usage value of the application_configurations
	// document that lists the mailboxes to read.
	AppCfgUsageEmailAccounts = "email_accounts"
)

// ── Redis key prefixes & channels ────────────────────────────────────────────

const (
	RedisEmailConfPrefix       = "email_conf:"
	RedisUIDCachePrefix        = "uid_cache:"
	RedisCredentialRefreshChan = "credential_refresh"
	// RedisUIDCacheTTL is how long a mailbox's place is kept. It must outlast the
	// time email-reader may be down.
	RedisUIDCacheTTL      = 24 * time.Hour
	RedisGraphDeltaPrefix = "graph_delta:"
	RedisGraphTokenPrefix = "graph_token:"
	// RedisEmailAccountsCacheKey holds the whole account list (one JSON blob),
	// read-through cached from Mongo for EmailAccountsCacheTTL.
	RedisEmailAccountsCacheKey = "email_accounts:cache"
	EmailAccountsCacheTTL      = time.Hour
	// GraphTokenCacheTTL is shorter than the typical 1-hour Microsoft access
	// token lifetime so we always refresh from the account list with a comfortable margin.
	GraphTokenCacheTTL = 55 * time.Minute

	// OAuthTokenSafetyMargin is subtracted from a token's reported lifetime so
	// the cached copy always expires before the token itself does.
	OAuthTokenSafetyMargin = 5 * time.Minute
)

// OAuthTokenTTL derives a cache TTL from a token's reported remaining lifetime
// (in seconds), leaving a safety margin so we never serve a token that has
// already expired upstream. Falls back to GraphTokenCacheTTL when the lifetime
// is unknown (0) or too small to be useful after the margin.
func OAuthTokenTTL(expiresInSeconds int) time.Duration {
	if expiresInSeconds <= 0 {
		return GraphTokenCacheTTL
	}
	ttl := time.Duration(expiresInSeconds)*time.Second - OAuthTokenSafetyMargin
	if ttl <= 0 {
		return GraphTokenCacheTTL
	}
	return ttl
}

// ── Timeouts & durations ─────────────────────────────────────────────────────

const (
	GracefulShutdownTimeout      = 15 * time.Second
	HTTPClientTimeout            = 30 * time.Second
	PollRetryBackoff             = 5 * time.Second
	ServiceConfigRefreshInterval = 60 * time.Minute
)

// ── Worker pool ──────────────────────────────────────────────────────────────

const (
	CronSyncMaxConcurrency = 10
)

// ── Heartbeat (multi-pod account claiming) ──────────────────────────────

const (
	RedisHeartbeatPrefix   = "heartbeat:"
	HeartbeatTTL           = 60 * time.Second
	HeartbeatRenewInterval = 20 * time.Second
)

// ── Account claim loop (Deployment pods) ────────────────────────────────
//
// How often each pod rescans Redis for accounts no other pod holds. The account list
// fetch and the Redis writes belong to the email-reader-sync CronJob.
//
// A pass costs two SCANs unless something is actually unclaimed, so it can run
// far more often than the old 8-hourly sync: a new mailbox is picked up within
// a minute, and so is one whose worker died.
const ClaimLoopInterval = 1 * time.Minute

// ── Ingest scaling ──────────────────────────────────────────────────────────
//
// See the ingest scaling design: work-based scaling signal
// C = (λ + B/T) × W × S, and per-pod caps on processors / connections / bytes.

const (
	// RedisScalingPrefix keys hold each email-reader pod's λ/B/W sample so
	// /v1/scaling can return cluster-wide totals (KEDA polls a single pod).
	RedisScalingPrefix = "scaling:pod:"
	ScalingStatsTTL    = 90 * time.Second // 3 × ScalingPublishInterval

	DefaultMaxProcessors       = 64
	DefaultConnsPerMailbox     = 10               // K — below providers' per-mailbox limit
	DefaultMaxBodyBytes        = 1 << 20          // BSON caps a document at 16MB
	DefaultDrainTargetSeconds  = 120              // T
	DefaultSafetyFactor        = 1.3              // S
	ScalingEMAAlpha            = 0.05             // ~20-sample time constant
	ScalingSampleInterval      = 10 * time.Second // local EMA tick (ScalingEMAAlpha is tuned to it)
	ScalingPublishInterval     = 30 * time.Second // how often a pod writes its sample to Redis
	ClaimIneligibleRecheck     = 10 * time.Minute // claim loop re-reads an auth_failed/unsupported mailbox this often
	MaxJobAttempts             = 3
	DefaultAttachmentBudgetMB  = 256
	DefaultLargeThresholdMB    = 10
	DefaultLargeLanes          = 2
	DefaultMaxConcurrentAttach = 16
	FetchChunkBytes            = 4 << 20 // ranged-fetch window when streaming a part
	MinFetchThroughputBps      = 1 << 20 // 1MB/s floor used to derive fetch timeouts
)
