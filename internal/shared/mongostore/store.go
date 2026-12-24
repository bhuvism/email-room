package mongostore

import (
	"context"
	"fmt"
	"log"
	"time"

	"emailroom/internal/shared/constants"
	sharedimap "emailroom/internal/shared/imap"
	"emailroom/internal/shared/models"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Store wraps a MongoDB client with domain-specific operations.
type Store struct {
	client *mongo.Client
	db     *mongo.Database
}

func NewFromDB(client *mongo.Client, db *mongo.Database) *Store {
	return &Store{client: client, db: db}
}

// Option tunes how a Store connects.
type Option func(*connConfig)

type connConfig struct {
	maxPoolSize uint64
	indexes     bool
}

// WithMaxPoolSize caps the driver's connection pool.
func WithMaxPoolSize(n int) Option {
	return func(c *connConfig) {
		if n > 0 {
			c.maxPoolSize = uint64(n)
		}
	}
}

// Light is for short-lived processes that make a query or two and exit (the
// sync CronJob): a tiny pool and no index maintenance.
func Light() Option {
	return func(c *connConfig) {
		c.maxPoolSize = 2
		c.indexes = false
	}
}

const (
	defaultMaxPoolSize = 32
	maxConnIdleTime    = 5 * time.Minute // idle connections are closed, not held open forever
	serverSelectionTO  = 10 * time.Second
)

// New opens one client for the process lifetime. A mongo.Client is a pool and
// is meant to be shared: create it once, hand the Store around, Close at exit.
//
// The pool is bounded and starts empty (MinPoolSize 0): connections are opened
// on demand and idle ones are closed after maxConnIdleTime, so an idle pod
// holds almost nothing open on the server.
func New(ctx context.Context, uri, dbName string, opts ...Option) (*Store, error) {
	cfg := connConfig{maxPoolSize: defaultMaxPoolSize, indexes: true}
	for _, o := range opts {
		o(&cfg)
	}

	ctx, cancel := context.WithTimeout(ctx, constants.MongoConnectTimeout)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().
		ApplyURI(uri).
		SetMaxPoolSize(cfg.maxPoolSize).
		SetMinPoolSize(0).
		SetMaxConnIdleTime(maxConnIdleTime).
		SetServerSelectionTimeout(serverSelectionTO).
		SetAppName("emailroom"))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}

	s := &Store{client: client, db: client.Database(dbName)}
	if cfg.indexes {
		// Best-effort: a unique index cannot be built over a collection that
		// already holds duplicates, and that must not stop a pod from starting.
		// The upsert filter in SaveEmailMetadata still guards duplicates; the
		// indexes close the race between concurrent processors.
		if err := s.ensureIndexes(ctx); err != nil {
			log.Printf("[mongostore] ensureIndexes: %v (continuing; dedup falls back to the upsert filter)", err)
		}
	}
	return s, nil
}

// ensureIndexes creates the unique indexes that back SaveEmailMetadata's
// dedup. Safe to call from every pod: CreateOne is a no-op when the index
// already exists with the same definition.
func (s *Store) ensureIndexes(ctx context.Context) error {
	col := s.db.Collection(constants.MongoCollectionEmails)

	_, _ = col.Indexes().DropOne(ctx, "email.uid_1")

	indexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "email.uid", Value: 1}, {Key: "email.account", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			// Partial: documents without a Message-ID (Graph, or written before
			// this field existed) are excluded instead of colliding on null.
			Keys: bson.D{{Key: "email.message_id", Value: 1}, {Key: "email.account", Value: 1}},
			Options: options.Index().SetUnique(true).SetPartialFilterExpression(
				bson.M{"email.message_id": bson.M{"$gt": ""}}),
		},
	}
	var firstErr error
	for _, m := range indexes {
		if _, err := col.Indexes().CreateOne(ctx, m); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *Store) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

var (
	ErrEmailDocumentNotFound     = fmt.Errorf("email document not found")
	ErrAppConfigNotFound         = fmt.Errorf("app config not found")
	ErrIMAPServiceConfigNotFound = fmt.Errorf("imap service config not found")
	ErrIMAPServiceConfigInactive = fmt.Errorf("imap service config inactive")
	ErrEmailAccountsNotFound     = fmt.Errorf("email accounts config not found")
	ErrEmailAccountsInactive     = fmt.Errorf("email accounts config inactive")
)

// dedupFilter matches an already-stored copy of doc. Message-ID (scoped to the
// account) is preferred because it survives forwarding and UID reassignment;
// the (uid, account) clause is kept so rows written before message_id existed
// still dedup when a UID is replayed after a restart.
func dedupFilter(doc *models.EmailDocument) bson.M {
	byUID := bson.M{"email.uid": doc.Email.UID, "email.account": doc.Email.Account}
	if doc.Email.MessageID == "" {
		return byUID
	}
	return bson.M{"$or": bson.A{
		bson.M{"email.message_id": doc.Email.MessageID, "email.account": doc.Email.Account},
		byUID,
	}}
}

// SaveEmailMetadata upserts an EmailDocument, deduplicating on Message-ID (or,
// failing that, (email.uid, email.account)). Replaying a UID is therefore safe,
// which the sliding watermark in the IMAP worker depends on.
// Returns true if a new document was inserted, false if it already existed.
func (s *Store) SaveEmailMetadata(ctx context.Context, doc *models.EmailDocument) (bool, error) {
	col := s.db.Collection(constants.MongoCollectionEmails)
	result, err := col.UpdateOne(
		ctx,
		dedupFilter(doc),
		bson.M{"$setOnInsert": doc},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return false, nil
		}
		return false, fmt.Errorf("save email metadata uid=%s account=%s: %w",
			doc.Email.UID, doc.Email.Account, err)
	}
	return result.UpsertedCount > 0, nil
}

func (s *Store) GetIMAPServiceConfig(ctx context.Context) (*models.IMAPServiceConfig, error) {
	col := s.db.Collection(constants.MongoCollectionAppCfg)
	var cfg models.IMAPServiceConfig
	err := col.FindOne(ctx, bson.M{"usage": constants.AppCfgUsageIMAPService}).Decode(&cfg)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, ErrIMAPServiceConfigNotFound
		}
		return nil, fmt.Errorf("get IMAP service config: %w", err)
	}
	if !cfg.IsActive {
		return nil, ErrIMAPServiceConfigInactive
	}
	if cfg.Configuration.CronScheduleExpr == "" {
		return nil, fmt.Errorf("key nonexistent: cron_schedule_expr")
	}
	return &cfg, nil
}

func (s *Store) GetAppConfig(ctx context.Context, key string) (*models.AppConfig, error) {
	col := s.db.Collection(constants.MongoCollectionAppCfg)
	var cfg models.AppConfig
	err := col.FindOne(ctx, bson.M{"key": key}).Decode(&cfg)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, fmt.Errorf("%w: key=%s", ErrAppConfigNotFound, key)
		}
		return nil, fmt.Errorf("get app config key=%s: %w", key, err)
	}
	return &cfg, nil
}

func (s *Store) GetEmailDocument(ctx context.Context, mongoID string) (*models.EmailDocumentMinimal, error) {
	col := s.db.Collection(constants.MongoCollectionEmails)
	var doc models.EmailDocumentMinimal
	err := col.FindOne(ctx, bson.M{"mongo_id": mongoID}).Decode(&doc)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, fmt.Errorf("%w: mongo_id=%s", ErrEmailDocumentNotFound, mongoID)
		}
		return nil, fmt.Errorf("find document mongo_id=%s: %w", mongoID, err)
	}
	return &doc, nil
}

func (s *Store) UpdateAttachmentGuids(ctx context.Context, mongoID string, attachments []models.AttachmentInfo) error {
	col := s.db.Collection(constants.MongoCollectionEmails)
	res, err := col.UpdateOne(
		ctx,
		bson.M{"mongo_id": mongoID},
		bson.M{"$set": bson.M{"attachments": attachments}},
	)
	if err != nil {
		return fmt.Errorf("update attachments mongo_id=%s: %w", mongoID, err)
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("%w: mongo_id=%s", ErrEmailDocumentNotFound, mongoID)
	}
	return nil
}

func (s *Store) MarkProcessingFailed(ctx context.Context, mongoID, reason string) error {
	col := s.db.Collection(constants.MongoCollectionEmails)
	_, err := col.UpdateOne(
		ctx,
		bson.M{"mongo_id": mongoID},
		bson.M{"$set": bson.M{
			"processing.status":    "failed",
			"processing.reason":    reason,
			"processing.failed_at": time.Now(),
		}},
	)
	return err
}

// GetEmailAccounts reads the mailbox list from application_configurations.
//
// One FindOne with a projection of just the fields used, so the document is
// the only thing transferred. A missing or inactive document is an error, not
// an empty list: an empty list makes the sync purge every mailbox, and a
// misconfiguration must never do that. A present, active document with no
// accounts is a legitimate "nothing to read".
func (s *Store) GetEmailAccounts(ctx context.Context) ([]models.FlatEmailAccount, error) {
	col := s.db.Collection(constants.MongoCollectionAppCfg)
	var doc models.EmailAccountsConfig
	err := col.FindOne(ctx,
		bson.M{"usage": constants.AppCfgUsageEmailAccounts},
		options.FindOne().SetProjection(bson.M{"isactive": 1, "configuration.accounts": 1}),
	).Decode(&doc)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, ErrEmailAccountsNotFound
		}
		return nil, fmt.Errorf("get email accounts: %w", err)
	}
	if !doc.IsActive {
		return nil, ErrEmailAccountsInactive
	}

	accounts := make([]models.FlatEmailAccount, 0, len(doc.Configuration.Accounts))
	for _, a := range doc.Configuration.Accounts {
		if a.EmailAddress == "" {
			log.Printf("[mongostore] skipping email account with no email_address (email_config_id=%d)", a.EmailConfigID)
			continue
		}
		if a.IsActive != nil && !*a.IsActive {
			continue
		}
		accounts = append(accounts, models.FlatEmailAccount{
			HospitalID:           a.HospitalID,
			EmailConfigurationID: a.EmailConfigID,
			EmailAddress:         a.EmailAddress,
			EmailPassword:        a.EmailPassword,
			EmailProvider:        sharedimap.ResolveProvider(a.EmailProvider, a.ServerHost),
			IntegrationType:      a.IntegrationType,
			ConnectionLimit:      a.ConnectionLimit,
			AccessToken:          a.AccessToken,
			AccessTokenExpiresAt: a.AccessTokenExpiresAt,
		})
	}
	return accounts, nil
}
