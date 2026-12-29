package redisstore

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"

	"github.com/redis/go-redis/v9"
)

// Store wraps a Redis client with domain-specific operations.
type Store struct {
	client *redis.Client
}

// New creates a Store connected to Redis.
// The url can be a full Redis URL (redis:// or rediss:// for TLS, optionally
// including credentials like "redis://:password@host:6379") or a plain
// host:port for unauthenticated local instances.
func New(url string) *Store {
	opts, err := redis.ParseURL(url)
	if err != nil {
		// Fallback: treat as plain host:port (e.g., "localhost:6379")
		opts = &redis.Options{Addr: url}
	}
	return &Store{
		client: redis.NewClient(opts),
	}
}

// Deprecated: NewSimple creates a Store with just a host:port address. Use New instead.
func NewSimple(addr string) *Store {
	return &Store{
		client: redis.NewClient(&redis.Options{Addr: addr}),
	}
}

// URL returns the connection address for logging.
func (s *Store) URL() string {
	return fmt.Sprintf("%s (db=%d)", s.client.Options().Addr, s.client.Options().DB)
}

// Ping verifies the Redis connection is alive.
func (s *Store) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

// Close closes the underlying Redis connection.
func (s *Store) Close() error {
	return s.client.Close()
}

func emailConfKey(email string) string {
	return constants.RedisEmailConfPrefix + email
}

func uidCacheKey(email string) string {
	return constants.RedisUIDCachePrefix + email
}

func heartbeatKey(email string) string {
	return constants.RedisHeartbeatPrefix + email
}

func graphDeltaKey(email string) string {
	return constants.RedisGraphDeltaPrefix + email
}

func graphTokenKey(tenantID string) string {
	return constants.RedisGraphTokenPrefix + tenantID
}

// SaveEmailConfig writes the email config fields to Redis as a hash.
// It does NOT touch the isactive field — that is managed by ClaimAccount / ReleaseAccount
// so that concurrent pods never overwrite each other's claim state.
func (s *Store) SaveEmailConfig(ctx context.Context, email string, cfg *models.EmailConfig) error {
	return s.client.HSet(ctx, emailConfKey(email), map[string]any{
		"password":         cfg.Password,
		"provider":         cfg.Provider,
		"integration_type": cfg.IntegrationType,
		"auth_method":      cfg.AuthMethod,
		"status":           cfg.Status,
		"connection_limit": cfg.ConnectionLimit,
		"hospital_id":      cfg.HospitalID,
		"email_config_id":  cfg.EmailConfigID,
		"provider_id":      cfg.ProviderID,
	}).Err()
}

// hsetIfExistsScript sets hash fields only when the key already exists.
//
// Why? Once the cron sync deletes an email_conf key for an account removed
// from the account list, a worker that is still shutting down may write isactive/status.
// A plain HSET would recreate a partial hash that ScanAllEmailConfigs and
// TotalAccountCount would then pick up as a phantom account.
//
// KEYS[1] = email_conf:<email>
// ARGV    = field1, value1, field2, value2, ...
// Returns 1 if written, 0 if the key does not exist.
var hsetIfExistsScript = redis.NewScript(`
	if redis.call("EXISTS", KEYS[1]) == 0 then
		return 0
	end
	redis.call("HSET", KEYS[1], unpack(ARGV))
	return 1
`)

func (s *Store) hsetIfExists(ctx context.Context, email string, fieldValues ...any) error {
	return hsetIfExistsScript.Run(ctx, s.client, []string{emailConfKey(email)}, fieldValues...).Err()
}

// SetIsActive updates only the isactive field. No-op if the config was deleted.
func (s *Store) SetIsActive(ctx context.Context, email string, active bool) error {
	return s.hsetIfExists(ctx, email, "isactive", active)
}

// SetStatus updates only the status field. No-op if the config was deleted.
func (s *Store) SetStatus(ctx context.Context, email string, status string) error {
	return s.hsetIfExists(ctx, email, "status", status)
}

// UpdatePassword updates only the password field. No-op if the config was deleted.
func (s *Store) UpdatePassword(ctx context.Context, email, password string) error {
	return s.hsetIfExists(ctx, email, "password", password)
}

// EmailConfigExists reports whether an email_conf key exists for the account.
// Workers use it to detect that the account was removed from the account list.
func (s *Store) EmailConfigExists(ctx context.Context, email string) (bool, error) {
	n, err := s.client.Exists(ctx, emailConfKey(email)).Result()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// DeleteEmailConfig removes an account's config, UID cache, and Graph delta
// link / token cache. Called by the cron sync when the account list no longer returns the
// account. The heartbeat key is left to the owning worker, which releases it
// when it notices the config is gone.
func (s *Store) DeleteEmailConfig(ctx context.Context, email string) error {
	return s.client.Del(ctx,
		emailConfKey(email),
		uidCacheKey(email),
		graphDeltaKey(email),
		graphTokenKey(email),
	).Err()
}

// ScanEmailConfigEmails returns the email address of every email_conf:* key.
func (s *Store) ScanEmailConfigEmails(ctx context.Context) ([]string, error) {
	var emails []string
	var cursor uint64
	for {
		keys, next, err := s.client.Scan(ctx, cursor, constants.RedisEmailConfPrefix+"*", 1000).Result()
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			emails = append(emails, strings.TrimPrefix(key, constants.RedisEmailConfPrefix))
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return emails, nil
}

// GetEmailConfig returns the full email config hash from Redis.
func (s *Store) GetEmailConfig(ctx context.Context, email string) (*models.EmailConfigRedis, error) {
	vals, err := s.client.HGetAll(ctx, emailConfKey(email)).Result()
	if err != nil {
		return nil, err
	}
	if len(vals) == 0 {
		return nil, nil
	}

	connLimit, _ := strconv.Atoi(vals["connection_limit"])
	isActive, _ := strconv.ParseBool(vals["isactive"])
	hospitalID, _ := strconv.Atoi(vals["hospital_id"])
	emailConfigID, _ := strconv.Atoi(vals["email_config_id"])

	return &models.EmailConfigRedis{
		Password:        vals["password"],
		Provider:        vals["provider"],
		IntegrationType: vals["integration_type"],
		AuthMethod:      vals["auth_method"],
		Status:          vals["status"],
		ConnectionLimit: connLimit,
		IsActive:        isActive,
		HospitalID:      hospitalID,
		EmailConfigID:   emailConfigID,
	}, nil
}

// GetLastUID returns the last processed UID for an account. Returns 0 if not cached.
func (s *Store) GetLastUID(ctx context.Context, email string) (uint32, error) {
	val, err := s.client.Get(ctx, uidCacheKey(email)).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	uid, err := strconv.ParseUint(val, 10, 32)
	if err != nil {
		return 0, nil
	}
	return uint32(uid), nil
}

// SetLastUID stores the last processed UID for RedisUIDCacheTTL.
func (s *Store) SetLastUID(ctx context.Context, email string, uid uint32) error {
	return s.client.Set(ctx, uidCacheKey(email), strconv.FormatUint(uint64(uid), 10), constants.RedisUIDCacheTTL).Err()
}

// PublishCredentialRefresh emits a credential_refresh pub/sub event.
func (s *Store) PublishCredentialRefresh(ctx context.Context, email string) error {
	return s.client.Publish(ctx, constants.RedisCredentialRefreshChan, email).Err()
}

// SubscribeCredentialRefresh returns a PubSub subscription on the credential_refresh channel.
func (s *Store) SubscribeCredentialRefresh(ctx context.Context) *redis.PubSub {
	return s.client.Subscribe(ctx, constants.RedisCredentialRefreshChan)
}

// ScanAllEmailConfigs scans all email_conf:* keys and returns full EmailConfig
// structs. Used on pod startup to bootstrap workers from Redis without calling
// the account list.
func (s *Store) ScanAllEmailConfigs(ctx context.Context) ([]*models.EmailConfig, error) {
	var configs []*models.EmailConfig
	var cursor uint64
	for {
		keys, next, err := s.client.Scan(ctx, cursor, constants.RedisEmailConfPrefix+"*", 1000).Result()
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			email := strings.TrimPrefix(key, constants.RedisEmailConfPrefix)
			vals, err := s.client.HGetAll(ctx, key).Result()
			if err != nil {
				log.Printf("[redis] HGetAll %s: %v", key, err)
				continue
			}
			if len(vals) == 0 {
				continue
			}
			configs = append(configs, emailConfigFromHash(email, vals))
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return configs, nil
}

// GetEmailConfigs loads the configs of the given accounts only, in one pipelined
// round trip. Accounts whose config has disappeared are skipped. The claim loop
// uses it so a pass reads just the unclaimed mailboxes, not every mailbox.
func (s *Store) GetEmailConfigs(ctx context.Context, emails []string) ([]*models.EmailConfig, error) {
	if len(emails) == 0 {
		return nil, nil
	}
	pipe := s.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(emails))
	for i, email := range emails {
		cmds[i] = pipe.HGetAll(ctx, emailConfKey(email))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, err
	}
	configs := make([]*models.EmailConfig, 0, len(emails))
	for i, cmd := range cmds {
		vals, err := cmd.Result()
		if err != nil || len(vals) == 0 {
			continue // removed between the SCAN and this read
		}
		configs = append(configs, emailConfigFromHash(emails[i], vals))
	}
	return configs, nil
}

func emailConfigFromHash(email string, vals map[string]string) *models.EmailConfig {
	connLimit, _ := strconv.Atoi(vals["connection_limit"])
	hospitalID, _ := strconv.Atoi(vals["hospital_id"])
	emailConfigID, _ := strconv.Atoi(vals["email_config_id"])
	return &models.EmailConfig{
		Email:           email,
		Password:        vals["password"],
		Provider:        vals["provider"],
		IntegrationType: vals["integration_type"],
		AuthMethod:      vals["auth_method"],
		Status:          vals["status"],
		ConnectionLimit: connLimit,
		ProviderID:      vals["provider_id"],
		HospitalID:      hospitalID,
		EmailConfigID:   emailConfigID,
	}
}

// ── Multi-pod account claiming via heartbeat ────────────────────────────────
//
// How it works:
//   - Each account gets a Redis key "heartbeat:<email>" with a TTL (60s).
//   - ClaimAccount atomically checks if the key exists and sets it if not (Lua script).
//   - The owning worker renews the heartbeat every 20s to keep the claim alive.
//   - On graceful shutdown, ReleaseAccount deletes the key immediately.
//   - On crash, the key expires after 60s, allowing another pod to reclaim.

// claimScript is a Redis Lua script that atomically claims an account.
//
// Why Lua? Without it, two pods can both read "key doesn't exist" and both
// write the key — a classic check-then-act race condition. Redis executes a
// Lua script as a single atomic operation (the server is single-threaded for
// commands), so the EXISTS check and SET happen with no gap for another pod
// to sneak in between.
//
// KEYS[1] = heartbeat:<email>
// ARGV[1] = TTL in seconds
// Returns 1 if claimed, 0 if already claimed by another pod.
var claimScript = redis.NewScript(`
	if redis.call("EXISTS", KEYS[1]) == 1 then
		return 0
	end
	redis.call("SET", KEYS[1], "1", "EX", ARGV[1])
	return 1
`)

// ClaimAccount atomically claims an account for this pod by setting a heartbeat
// key with a TTL. Returns true if this pod won the claim, false if another pod
// already holds it.
func (s *Store) ClaimAccount(ctx context.Context, email string) (bool, error) {
	ttlSec := int(constants.HeartbeatTTL.Seconds())
	res, err := claimScript.Run(ctx, s.client, []string{heartbeatKey(email)}, ttlSec).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

// RenewHeartbeat extends the TTL on an account's heartbeat key.
// Prefer RenewHeartbeatIfConfigured in worker loops: it also checks the config
// in the same command.
func (s *Store) RenewHeartbeat(ctx context.Context, email string) error {
	return s.client.Expire(ctx, heartbeatKey(email), constants.HeartbeatTTL).Err()
}

// renewIfConfiguredScript renews the heartbeat only while the account's config
// still exists. One script call replaces EXISTS + EXPIRE, which halves the
// heartbeat traffic — the largest share of Redis commands, and what per-command
// billed providers (Upstash) charge for.
//
// KEYS[1] = email_conf:<email>, KEYS[2] = heartbeat:<email>, ARGV[1] = TTL seconds
// Returns 1 if the config exists (heartbeat renewed), 0 if it is gone.
var renewIfConfiguredScript = redis.NewScript(`
	if redis.call("EXISTS", KEYS[1]) == 0 then
		return 0
	end
	redis.call("EXPIRE", KEYS[2], ARGV[1])
	return 1
`)

// RenewHeartbeatIfConfigured renews this pod's claim on email and reports
// whether the account's config still exists. When it returns false the config
// was removed by the sync job, the heartbeat was not renewed, and the worker
// should stop.
func (s *Store) RenewHeartbeatIfConfigured(ctx context.Context, email string) (bool, error) {
	ttlSec := int(constants.HeartbeatTTL.Seconds())
	res, err := renewIfConfiguredScript.Run(ctx, s.client,
		[]string{emailConfKey(email), heartbeatKey(email)}, ttlSec).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

// ReleaseAccount removes the heartbeat claim and marks the account as inactive.
// Called on graceful worker shutdown so the account can be immediately reclaimed
// by another pod without waiting for the TTL to expire.
func (s *Store) ReleaseAccount(ctx context.Context, email string) error {
	if err := s.client.Del(ctx, heartbeatKey(email)).Err(); err != nil {
		return err
	}
	return s.SetIsActive(ctx, email, false)
}

// CountHeartbeats returns the number of active heartbeat keys in Redis.
// Used by the metrics endpoint so KEDA knows the total claimed account count.
func (s *Store) CountHeartbeats(ctx context.Context) (int64, error) {
	var count int64
	var cursor uint64
	for {
		keys, next, err := s.client.Scan(ctx, cursor, constants.RedisHeartbeatPrefix+"*", 1000).Result()
		if err != nil {
			return 0, err
		}
		count += int64(len(keys))
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return count, nil
}

// ScanHeartbeatEmails returns every currently claimed email address. SCAN only,
// so the claim loop can diff it against ScanEmailConfigEmails each tick and skip
// ScanAllEmailConfigs (one HGETALL per mailbox) when nothing is unclaimed.
func (s *Store) ScanHeartbeatEmails(ctx context.Context) ([]string, error) {
	var emails []string
	var cursor uint64
	for {
		keys, next, err := s.client.Scan(ctx, cursor, constants.RedisHeartbeatPrefix+"*", 1000).Result()
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			emails = append(emails, strings.TrimPrefix(key, constants.RedisHeartbeatPrefix))
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return emails, nil
}

// ── Microsoft Graph delta link & token cache ─────────────────────────────────

// GetGraphDeltaLink returns the cached delta link for an account, or "" if absent.
func (s *Store) GetGraphDeltaLink(ctx context.Context, email string) (string, error) {
	val, err := s.client.Get(ctx, graphDeltaKey(email)).Result()
	if err == redis.Nil {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return val, nil
}

// SetGraphDeltaLink persists the delta link for an account (no expiry — it
// is rotated by Graph and refreshed on every successful sync).
func (s *Store) SetGraphDeltaLink(ctx context.Context, email, deltaLink string) error {
	return s.client.Set(ctx, graphDeltaKey(email), deltaLink, 0).Err()
}

// DeleteGraphDeltaLink removes the cached delta link, forcing a full
// re-sync on the next worker cycle (used on 410 Gone responses).
func (s *Store) DeleteGraphDeltaLink(ctx context.Context, email string) error {
	return s.client.Del(ctx, graphDeltaKey(email)).Err()
}

// GetGraphToken returns the cached OAuth access token for a tenant.
func (s *Store) GetGraphToken(ctx context.Context, tenantID string) (string, error) {
	val, err := s.client.Get(ctx, graphTokenKey(tenantID)).Result()
	if err == redis.Nil {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return val, nil
}

// SetGraphToken caches an OAuth token for a tenant with the given TTL.
func (s *Store) SetGraphToken(ctx context.Context, tenantID, token string, ttl time.Duration) error {
	return s.client.Set(ctx, graphTokenKey(tenantID), token, ttl).Err()
}

// TotalAccountCount returns the number of email_conf keys in Redis.
// This represents the total accounts across all pods — the metric KEDA scales on.
func (s *Store) TotalAccountCount(ctx context.Context) (int64, error) {
	var count int64
	var cursor uint64
	for {
		keys, next, err := s.client.Scan(ctx, cursor, constants.RedisEmailConfPrefix+"*", 1000).Result()
		if err != nil {
			return 0, err
		}
		count += int64(len(keys))
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return count, nil
}

// PublishScalingStats stores one pod's scaling sample (λ, B, W, concurrency)
// under a short-TTL key. A pod that dies stops contributing within the TTL.
func (s *Store) PublishScalingStats(ctx context.Context, podID string, stats map[string]any) error {
	if len(stats) == 0 {
		return nil
	}
	args := make([]any, 0, 1+2*len(stats))
	args = append(args, int(constants.ScalingStatsTTL.Seconds()))
	for k, v := range stats {
		args = append(args, k, v)
	}
	return hsetExpireScript.Run(ctx, s.client, []string{constants.RedisScalingPrefix + podID}, args...).Err()
}

// hsetExpireScript writes a hash and sets its TTL in one command (a pipeline of
// HSET + EXPIRE is one round trip but still two billed commands).
//
// KEYS[1] = key, ARGV[1] = TTL seconds, ARGV[2..] = field, value pairs
var hsetExpireScript = redis.NewScript(`
	redis.call("HSET", KEYS[1], unpack(ARGV, 2))
	redis.call("EXPIRE", KEYS[1], ARGV[1])
	return 1
`)

// ScanScalingStats returns the live scaling sample of every pod.
func (s *Store) ScanScalingStats(ctx context.Context) ([]map[string]string, error) {
	var out []map[string]string
	iter := s.client.Scan(ctx, 0, constants.RedisScalingPrefix+"*", 100).Iterator()
	for iter.Next(ctx) {
		m, err := s.client.HGetAll(ctx, iter.Val()).Result()
		if err != nil || len(m) == 0 {
			continue // expired between SCAN and HGETALL
		}
		out = append(out, m)
	}
	return out, iter.Err()
}

// GetCachedAccounts returns the cached account-list blob. found is false on a
// cache miss (expired or never written).
func (s *Store) GetCachedAccounts(ctx context.Context) (data []byte, found bool, err error) {
	b, err := s.client.Get(ctx, constants.RedisEmailAccountsCacheKey).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

// SetCachedAccounts stores the account-list blob with a TTL.
func (s *Store) SetCachedAccounts(ctx context.Context, data []byte, ttl time.Duration) error {
	return s.client.Set(ctx, constants.RedisEmailAccountsCacheKey, data, ttl).Err()
}
