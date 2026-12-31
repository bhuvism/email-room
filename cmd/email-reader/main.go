package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"emailroom/internal/email-reader/api"
	cronscheduler "emailroom/internal/email-reader/cron"
	"emailroom/internal/email-reader/metrics"
	workerpool "emailroom/internal/email-reader/pool"
	"emailroom/internal/shared/accountsource"
	"emailroom/internal/shared/config"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/handoff"
	"emailroom/internal/shared/logging"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/shared/sqspublisher"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type emailReaderConfig struct {
	config.BaseConfig
	SQSQueueURL      string
	HandoffURL       string // send emails here and not to SQS; set by the Worker on Cloudflare
	MongoMaxPoolSize int    // 0 = default
	MaxWorkers       int    // watchers (one per mailbox) per pod
	MaxProcessors    int    // shared processors per pod; = KEDA targetValue
	MaxBodyBytes     int    // cap on each stored email body
	DrainTargetSecs  int    // T: seconds in which a backlog should clear
	SafetyFactor     float64
}

func loadConfig() *emailReaderConfig {
	if os.Getenv("ENV") == "" {
		config.LoadEnv(".env")
	}
	base := config.LoadBaseConfig()
	return &emailReaderConfig{
		BaseConfig:       base,
		SQSQueueURL:      config.GetEnv("SQS_QUEUE_URL"),
		HandoffURL:       config.GetEnv("HANDOFF_URL"),
		MongoMaxPoolSize: config.GetEnvInt("MONGO_MAX_POOL_SIZE"),
		MaxWorkers:       config.GetEnvInt("MAX_WORKERS"),
		MaxProcessors:    intOr(config.GetEnvInt("MAX_PROCESSORS"), constants.DefaultMaxProcessors),
		MaxBodyBytes:     intOr(config.GetEnvInt("MAX_BODY_BYTES"), constants.DefaultMaxBodyBytes),
		DrainTargetSecs:  intOr(config.GetEnvInt("SCALING_DRAIN_TARGET_SECONDS"), constants.DefaultDrainTargetSeconds),
		SafetyFactor:     floatOr(config.GetEnv("SCALING_SAFETY_FACTOR"), constants.DefaultSafetyFactor),
	}
}

func intOr(v, def int) int {
	if v > 0 {
		return v
	}
	return def
}

func floatOr(raw string, def float64) float64 {
	if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 {
		return v
	}
	return def
}

func main() {
	// Appended to the image's ENTRYPOINT by the email-reader-sync CronJob.
	syncOnce := flag.Bool("sync-once", false,
		"read the active mailbox list, mirror it into Redis, and exit; "+
			"starts no workers and serves no HTTP (the email-reader-sync CronJob)")
	flag.Parse()

	if logWriter := logging.Setup("email-reader.log"); logWriter != nil {
		defer logWriter.Close()
	}

	cfg := loadConfig()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ── Redis ──────────────────────────────────────────────────────────────────
	redisStore := redisstore.New(cfg.RedisURL)
	if err := redisStore.Ping(ctx); err != nil {
		log.Fatalf("redis: %v", err)
	}
	log.Println("connected to Redis")

	// ── Sync-once: the email-reader-sync CronJob ──────────────────────────────
	// Mirror the account list into Redis and exit. The list is read through the
	// one-hour Redis cache, so MongoDB is only contacted when that cache has
	// expired — and then through a minimal connection (pool of 2, no index
	// work) that is closed as soon as the list is in hand, rather than held
	// open for the rest of the Job.
	//
	// Side effect: the Job is outside the imap_service.isactive kill switch.
	// Suspend the email-reader-sync CronJob to stop it.
	if *syncOnce {
		lister := &lazyMongoLister{
			uri: cfg.MongoURI, dbName: cfg.MongoDBName, cache: redisStore,
		}
		err := cronscheduler.NewSyncer(lister, redisStore).Run(ctx)
		lister.close()
		if err != nil {
			log.Fatalf("sync-once: %v", err)
		}
		log.Println("sync-once complete")
		return
	}

	// ── MongoDB ────────────────────────────────────────────────────────────────
	// One client for the pod's lifetime (a mongo.Client is a connection pool and
	// is meant to be shared); the pool is bounded and idle connections expire.
	mongoStore, err := mongostore.New(ctx, cfg.MongoURI, cfg.MongoDBName, mongostore.WithMaxPoolSize(cfg.MongoMaxPoolSize))
	if err != nil {
		log.Fatalf("mongodb: %v", err)
	}
	defer mongoStore.Close(context.Background())
	log.Println("connected to MongoDB")

	// Active-account list: Redis cache (1h) → MongoDB. Shared by the token
	// manager and credential refresh so they use the same cached copy.
	accounts := accountsource.New(mongoStore, redisStore)

	// ── IMAP service config ──────────────────────────────────────────────────
	imapCfg, err := mongoStore.GetIMAPServiceConfig(ctx)
	if err != nil {
		if errors.Is(err, mongostore.ErrIMAPServiceConfigInactive) {
			log.Fatal("imap service config inactive")
		}
		log.Fatalf("imap service config: %v", err)
	}
	serviceCfg := &imapCfg.Configuration
	log.Printf("loaded IMAP service config from DB (otp_strong_kw=%d, otp_medium_kw=%d, otp_threshold=%d)",
		len(serviceCfg.OTPKeywordsStrong), len(serviceCfg.OTPKeywordsMedium), serviceCfg.OTPScoreThreshold)

	cfgHolder := serviceconfig.New(mongoStore, serviceCfg)
	go cfgHolder.RunRefresh(ctx, constants.ServiceConfigRefreshInterval)
	log.Printf("imap_service config refresher started (interval=%s)", constants.ServiceConfigRefreshInterval)

	// ── Handing emails on: over HTTP, or to SQS ───────────────────────────────
	var sender handoff.Publisher
	switch {
	case cfg.HandoffURL != "":
		sender = &handoff.HTTP{URL: cfg.HandoffURL}
		log.Printf("emails with attachments go to %s", cfg.HandoffURL)
	case cfg.SQSQueueURL != "":
		sqsClient, err := buildSQSClient(ctx, cfg)
		if err != nil {
			log.Fatalf("sqs client: %v", err)
		}
		sender = sqspublisher.New(sqsClient, cfg.SQSQueueURL)
		log.Println("emails with attachments go to SQS")
	default:
		log.Fatal("set HANDOFF_URL or SQS_QUEUE_URL: emails with attachments have nowhere to go")
	}
	publisher := handoff.NewOutbox(sender, mongoStore)
	go publisher.Run(ctx)

	// ── Graph token manager (stored user-delegated access tokens) ────────
	graphTokens := graph.NewTokenManager(accounts, redisStore)
	log.Println("Microsoft Graph token manager ready (tokens from the account list)")

	// ── Worker pool (IMAP + Graph) ─────────────────────────────────────────────
	meter := metrics.NewMeter()
	pool := workerpool.New(redisStore, mongoStore, publisher, accounts, graphTokens, workerpool.Options{
		MaxWorkers:    cfg.MaxWorkers,
		MaxProcessors: cfg.MaxProcessors,
		MaxBodyBytes:  cfg.MaxBodyBytes,
		Meter:         meter,
	}, cfgHolder)
	log.Printf("worker pool ready (max %d watchers, %d processors per pod; body cap %d bytes)",
		cfg.MaxWorkers, cfg.MaxProcessors, cfg.MaxBodyBytes)
	defer pool.StopAll()
	pool.Start(ctx)

	// λ/B/W sampling → Redis, so /v1/scaling can return cluster-wide totals.
	go (&metrics.Reporter{Meter: meter, Redis: redisStore, Src: pool, PodID: metrics.PodID()}).Run(ctx)

	// ── Claim loop ────────────────────────────────────────────────────────────
	// The CronJob writes the mailbox list; this loop only claims from it.
	//
	// Bootstrap: pods only ever claim what is already mirrored into Redis, and
	// normally the sync CronJob does that. If Redis holds no mailboxes at all
	// (fresh Redis, local dev, flushed cache) the pod would otherwise sit idle
	// until the next CronJob slot, so run the same idempotent sync once here.
	// Concurrent pods doing this at once is harmless: the writes are identical.
	if existing, err := redisStore.ScanEmailConfigEmails(ctx); err != nil {
		log.Printf("bootstrap: scan redis: %v", err)
	} else if len(existing) == 0 {
		log.Println("no mailboxes in Redis — bootstrapping from the account list")
		if err := cronscheduler.NewSyncer(accounts, redisStore).Run(ctx); err != nil {
			log.Printf("bootstrap sync failed (the sync CronJob will retry): %v", err)
		}
	}
	scheduler := cronscheduler.New(redisStore, pool)
	scheduler.Start(ctx)
	defer scheduler.Stop()

	// ── HTTP server ────────────────────────────────────────────────────────────
	apiServer := api.New(redisStore, pool, mongoStore, publisher, api.ScalingParams{
		DrainTargetSeconds: float64(cfg.DrainTargetSecs),
		SafetyFactor:       cfg.SafetyFactor,
	})
	httpServer := &http.Server{
		Addr:    ":" + cfg.Port,
		Handler: apiServer.Engine(),
	}

	go func() {
		log.Printf("HTTP server listening on :%s", cfg.Port)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	// ── Graceful shutdown ──────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down...")
	cancel()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), constants.GracefulShutdownTimeout)
	defer shutCancel()

	if err := httpServer.Shutdown(shutCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	log.Println("stopped")
}

func buildSQSClient(ctx context.Context, cfg *emailReaderConfig) (*sqs.Client, error) {
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.AWSRegion),
	}
	// Use static credentials only when explicitly provided (local/dev).
	// In EKS, leave this unset so the SDK picks up IRSA credentials
	// from the service account.
	if cfg.AWSAccessKeyID != "" && cfg.AWSSecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				cfg.AWSAccessKeyID,
				cfg.AWSSecretAccessKey,
				"",
			),
		))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	var sqsOpts []func(*sqs.Options)
	if cfg.SQSEndpoint != "" {
		sqsOpts = append(sqsOpts, func(o *sqs.Options) {
			o.BaseEndpoint = &cfg.SQSEndpoint
		})
	}
	return sqs.NewFromConfig(awsCfg, sqsOpts...), nil
}

// lazyMongoLister is the sync Job's account source. It opens MongoDB only if
// the cache misses, and close() releases the connection immediately.
type lazyMongoLister struct {
	uri, dbName string
	cache       accountsource.Cache

	store *mongostore.Store
}

func (l *lazyMongoLister) GetEmailAccounts(ctx context.Context) ([]models.FlatEmailAccount, error) {
	if l.store == nil {
		s, err := mongostore.New(ctx, l.uri, l.dbName, mongostore.Light())
		if err != nil {
			return nil, fmt.Errorf("mongodb: %w", err)
		}
		l.store = s
	}
	return l.store.GetEmailAccounts(ctx)
}

func (l *lazyMongoLister) FetchActiveAccounts(ctx context.Context) ([]models.FlatEmailAccount, error) {
	return accountsource.New(l, l.cache).FetchActiveAccounts(ctx)
}

func (l *lazyMongoLister) close() {
	if l.store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.store.Close(ctx); err != nil {
		log.Printf("mongodb close: %v", err)
	}
	l.store = nil
}
