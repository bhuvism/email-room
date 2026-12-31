package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"emailroom/internal/attachment-reader/api"
	"emailroom/internal/attachment-reader/s3upload"
	"emailroom/internal/attachment-reader/sqsconsumer"
	"emailroom/internal/attachment-reader/worker"
	"emailroom/internal/shared/accountsource"
	"emailroom/internal/shared/config"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/logging"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"
	"emailroom/internal/shared/sqspublisher"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type attachmentReaderConfig struct {
	config.BaseConfig
	SQSInputQueueURL     string
	SQSOutputQueueURL    string
	SQSMaxMessages       int
	SQSWaitTimeSeconds   int
	SQSVisibilityTimeout int
	MaxConcurrent        int // messages held per pod (slots)

	// S3 destination for attachments.
	S3Bucket   string
	S3Prefix   string
	S3Region   string
	S3Endpoint string // LocalStack/MinIO only; empty for AWS
	S3KMSKeyID string // optional

	// Separate credentials for the object store (e.g. Cloudflare R2). When empty the
	// shared AWS credentials are used, so SQS and S3 can live on different providers.
	S3AccessKeyID     string
	S3SecretAccessKey string
	S3DisableSSE      bool // omit the x-amz-server-side-encryption header (R2 encrypts at rest itself)

	// Byte-weighted admission (see worker.Admitter).
	ByteBudgetMB  int
	LargeThreshMB int
	LargeLanes    int
}

func loadConfig() *attachmentReaderConfig {
	if os.Getenv("ENV") == "" {
		config.LoadEnv(".env")
	}
	base := config.LoadBaseConfig()
	return &attachmentReaderConfig{
		BaseConfig:           base,
		SQSInputQueueURL:     config.GetEnv("SQS_INPUT_QUEUE_URL"),
		SQSOutputQueueURL:    config.GetEnv("SQS_OUTPUT_QUEUE_URL"),
		SQSMaxMessages:       config.GetEnvInt("SQS_MAX_MESSAGES"),
		SQSWaitTimeSeconds:   config.GetEnvInt("SQS_WAIT_TIME_SECONDS"),
		SQSVisibilityTimeout: config.GetEnvInt("SQS_VISIBILITY_TIMEOUT"),
		MaxConcurrent:        config.GetEnvInt("MAX_CONCURRENT"),
		S3Bucket:             config.GetEnv("S3_BUCKET"),
		S3Prefix:             strOr(config.GetEnv("S3_PREFIX"), "attachments/"),
		S3Region:             config.GetEnv("S3_REGION"),
		S3Endpoint:           config.GetEnv("S3_ENDPOINT"),
		S3KMSKeyID:           config.GetEnv("S3_KMS_KEY_ID"),
		S3AccessKeyID:        config.GetEnv("S3_ACCESS_KEY_ID"),
		S3SecretAccessKey:    config.GetEnv("S3_SECRET_ACCESS_KEY"),
		S3DisableSSE:         config.GetEnv("S3_DISABLE_SSE") == "true" || isR2Endpoint(config.GetEnv("S3_ENDPOINT")),
		ByteBudgetMB:         intOr(config.GetEnvInt("ATTACHMENT_BYTE_BUDGET_MB"), constants.DefaultAttachmentBudgetMB),
		LargeThreshMB:        intOr(config.GetEnvInt("LARGE_MESSAGE_THRESHOLD_MB"), constants.DefaultLargeThresholdMB),
		LargeLanes:           intOr(config.GetEnvInt("LARGE_LANES"), constants.DefaultLargeLanes),
	}
}

func strOr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

func intOr(v, def int) int {
	if v > 0 {
		return v
	}
	return def
}

func main() {
	if logWriter := logging.Setup("attachment-reader.log"); logWriter != nil {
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

	// ── MongoDB ────────────────────────────────────────────────────────────────
	mongoStore, err := mongostore.New(ctx, cfg.MongoURI, cfg.MongoDBName, mongostore.WithMaxPoolSize(config.GetEnvInt("MONGO_MAX_POOL_SIZE")))
	if err != nil {
		log.Fatalf("mongodb: %v", err)
	}
	defer mongoStore.Close(context.Background())
	log.Println("connected to MongoDB")

	// ── SQS clients ────────────────────────────────────────────────────────────
	// Without an input queue, emails come only over HTTP, one call per email (api/emails.go).
	var consumer *sqsconsumer.Consumer
	var publisher *sqspublisher.Publisher
	if cfg.SQSInputQueueURL != "" {
		if cfg.SQSOutputQueueURL == "" {
			log.Fatal("SQS_OUTPUT_QUEUE_URL is required together with SQS_INPUT_QUEUE_URL")
		}
		sqsClient, err := buildSQSClient(ctx, cfg)
		if err != nil {
			log.Fatalf("sqs client: %v", err)
		}
		consumer = sqsconsumer.New(
			sqsClient,
			cfg.SQSInputQueueURL,
			cfg.SQSMaxMessages,
			cfg.SQSWaitTimeSeconds,
			cfg.SQSVisibilityTimeout,
		)
		publisher = sqspublisher.New(sqsClient, cfg.SQSOutputQueueURL)
		log.Println("SQS consumer and publisher ready")
	} else {
		log.Println("no SQS queue: waiting for calls")
	}

	// ── IMAP service config ──────────────────────────────────────────────────
	imapCfg, err := mongoStore.GetIMAPServiceConfig(ctx)
	if err != nil {
		log.Fatalf("imap service config: %v", err)
	}
	serviceCfg := &imapCfg.Configuration
	log.Printf("loaded IMAP service config from DB (push_to_downstream_queue=%t)", serviceCfg.PushToDownstreamQueue)

	cfgHolder := serviceconfig.New(mongoStore, serviceCfg)
	go cfgHolder.RunRefresh(ctx, constants.ServiceConfigRefreshInterval)
	log.Printf("imap_service config refresher started (interval=%s)", constants.ServiceConfigRefreshInterval)

	// ── S3 attachment store ────────────────────────────────────────────────────
	if cfg.S3Bucket == "" {
		log.Fatal("S3_BUCKET is required: attachments are stored in S3")
	}
	s3Client, err := buildS3Client(ctx, cfg)
	if err != nil {
		log.Fatalf("s3 client: %v", err)
	}
	uploader := s3upload.New(s3Client, s3upload.Config{
		Bucket:     cfg.S3Bucket,
		Prefix:     cfg.S3Prefix,
		KMSKeyID:   cfg.S3KMSKeyID,
		DisableSSE: cfg.S3DisableSSE,
	})
	endpointNote := "AWS"
	if cfg.S3Endpoint != "" {
		endpointNote = cfg.S3Endpoint
	}
	log.Printf("S3 uploader ready (bucket=%s prefix=%q region=%s endpoint=%s kms=%t)",
		cfg.S3Bucket, cfg.S3Prefix, s3Region(cfg), endpointNote, cfg.S3KMSKeyID != "")
	// Warning only: HeadBucket needs s3:ListBucket, which an upload-only role may lack.
	checkCtx, checkCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := uploader.Check(checkCtx); err != nil {
		log.Printf("WARNING: S3 bucket %q check failed (uploads may still work if the role has only s3:PutObject): %v", cfg.S3Bucket, err)
	} else {
		log.Printf("S3 bucket %q is reachable", cfg.S3Bucket)
	}
	checkCancel()

	// ── Account source (Redis cache → MongoDB) + Graph token manager (Outlook attachments) ──
	accounts := accountsource.New(mongoStore, redisStore)
	graphTokens := graph.NewTokenManager(accounts, redisStore)
	log.Println("Microsoft Graph token manager ready (tokens from the account list)")

	// ── Worker pool ────────────────────────────────────────────────────────────
	handler := worker.NewHandler(redisStore, mongoStore, publisher, uploader, cfgHolder, graphTokens)
	admit := worker.NewAdmitter(int64(cfg.ByteBudgetMB)<<20, int64(cfg.LargeThreshMB)<<20, cfg.LargeLanes)
	pool := worker.NewPool(consumer, handler, cfg.MaxConcurrent, admit)
	log.Printf("worker pool ready (max %d messages per pod; byte budget %dMB; messages over %dMB use %d large lanes)",
		pool.MaxConcurrent(), cfg.ByteBudgetMB, cfg.LargeThreshMB, cfg.LargeLanes)

	// ── HTTP server ────────────────────────────────────────────────────────────
	apiServer := api.New(pool, consumer, mongoStore)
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

	// ── Start workers ──────────────────────────────────────────────────────────
	if consumer != nil {
		go pool.Run(ctx)
	}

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

// loadAWSConfig builds the shared AWS config. Static credentials are used only
// when explicitly provided (local/dev); in EKS leave them unset so the SDK picks
// up IRSA credentials from the service account.
func loadAWSConfig(ctx context.Context, cfg *attachmentReaderConfig) (aws.Config, error) {
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.AWSRegion),
	}
	if cfg.AWSAccessKeyID != "" && cfg.AWSSecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey, ""),
		))
	}
	return awsconfig.LoadDefaultConfig(ctx, opts...)
}

func buildSQSClient(ctx context.Context, cfg *attachmentReaderConfig) (*sqs.Client, error) {
	awsCfg, err := loadAWSConfig(ctx, cfg)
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

func s3Region(cfg *attachmentReaderConfig) string {
	if cfg.S3Region != "" {
		return cfg.S3Region
	}
	return cfg.AWSRegion
}

func buildS3Client(ctx context.Context, cfg *attachmentReaderConfig) (*s3.Client, error) {
	awsCfg, err := loadAWSConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	awsCfg.Region = s3Region(cfg) // the bucket may live in a different region than the queues
	if cfg.S3AccessKeyID != "" && cfg.S3SecretAccessKey != "" {
		awsCfg.Credentials = credentials.NewStaticCredentialsProvider(cfg.S3AccessKeyID, cfg.S3SecretAccessKey, "")
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.S3Endpoint != "" {
			o.BaseEndpoint = &cfg.S3Endpoint
			o.UsePathStyle = true // LocalStack/MinIO/R2 don't need bucket subdomains
			// Recent SDKs add CRC trailers to every request; non-AWS S3 backends
			// (R2 included) reject them. Only compute checksums when the API requires one.
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		}
	}), nil
}

// isR2Endpoint reports whether endpoint is a Cloudflare R2 S3 endpoint.
func isR2Endpoint(endpoint string) bool {
	return strings.Contains(endpoint, ".r2.cloudflarestorage.com")
}
