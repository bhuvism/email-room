package graphworker

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"emailroom/internal/email-reader/imap"
	"emailroom/internal/email-reader/metrics"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/handoff"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// IST mirrors the timezone used by the IMAP worker so timestamps are
// consistent across both code paths in MongoDB.
var IST = time.FixedZone("IST", 5*60*60+30*60)

// WorkerConfig is the constructor argument for GraphWorker.
type WorkerConfig struct {
	Email           string
	Provider        string
	IntegrationType string
	HospitalID      int
	EmailConfigID   int

	Tokens *graph.TokenManager
	Redis  *redisstore.Store
	Mongo  *mongostore.Store
	SQS    handoff.Publisher

	CfgHolder *serviceconfig.Holder

	// Meter receives λ and W samples so Graph mailboxes count toward the
	// pod's scaling signal. May be nil.
	Meter *metrics.Meter
}

// Worker mirrors the contract of imap.Worker (Run/Stop) so the pool can
// drive both transparently. It pulls new mail from the Microsoft Graph
// /messages/delta endpoint instead of IMAP IDLE.
type Worker struct {
	email         string
	provider      string
	integrType    string
	hospitalID    int
	emailConfigID int

	client     *graph.Client
	redis      *redisstore.Store
	mongo      *mongostore.Store
	sqs        handoff.Publisher
	cfgHolder  *serviceconfig.Holder
	classifier *imap.OTPClassifier
	meter      *metrics.Meter

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewWorker constructs a Graph worker. The TokenManager is shared across
// workers so the per-mailbox token cache is pooled.
func NewWorker(cfg WorkerConfig) *Worker {
	return &Worker{
		email:         cfg.Email,
		provider:      cfg.Provider,
		integrType:    cfg.IntegrationType,
		hospitalID:    cfg.HospitalID,
		emailConfigID: cfg.EmailConfigID,
		client:        graph.NewClient(cfg.Tokens),
		redis:         cfg.Redis,
		mongo:         cfg.Mongo,
		sqs:           cfg.SQS,
		cfgHolder:     cfg.CfgHolder,
		classifier:    imap.NewOTPClassifier(cfg.CfgHolder.Snapshot()),
		meter:         cfg.Meter,
		stopCh:        make(chan struct{}),
	}
}

// Stop signals the worker to terminate.
func (w *Worker) Stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
}

func (w *Worker) pollInterval() time.Duration {
	if w.cfgHolder.Snapshot().IdlePollIntervalSeconds > 0 {
		return time.Duration(w.cfgHolder.Snapshot().IdlePollIntervalSeconds) * time.Second
	}
	return 30 * time.Second
}

func (w *Worker) initialFetchWindow() time.Duration {
	if w.cfgHolder.Snapshot().InitialFetchWindowMinutes > 0 {
		return time.Duration(w.cfgHolder.Snapshot().InitialFetchWindowMinutes) * time.Minute
	}
	return 15 * time.Minute
}

func (w *Worker) reconnectBackoff() time.Duration {
	if w.cfgHolder.Snapshot().ReconnectBackoffSeconds > 0 {
		return time.Duration(w.cfgHolder.Snapshot().ReconnectBackoffSeconds) * time.Second
	}
	return 30 * time.Second
}

func (w *Worker) sqsPublishTimeout() time.Duration {
	if w.cfgHolder.Snapshot().SQSPublishTimeoutSeconds > 0 {
		return time.Duration(w.cfgHolder.Snapshot().SQSPublishTimeoutSeconds) * time.Second
	}
	return 30 * time.Second
}

// Run is the main worker loop: tick → delta query → process → repeat.
func (w *Worker) Run(ctx context.Context) {
	hbCtx, hbCancel := context.WithCancel(ctx)
	go w.renewHeartbeat(hbCtx)

	defer func() {
		hbCancel()
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = w.redis.ReleaseAccount(cleanupCtx, w.email)
	}()

	if err := w.redis.SetIsActive(ctx, w.email, true); err != nil {
		log.Printf("[graph:%s] redis SetIsActive: %v", w.email, err)
	}
	log.Printf("[graph:%s] started (poll=%v)", w.email, w.pollInterval())

	if err := w.deltaSync(ctx); err != nil {
		log.Printf("[graph:%s] initial sync error: %v", w.email, err)
	}

	ticker := time.NewTicker(w.pollInterval())
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		case <-ticker.C:
			if err := w.deltaSync(ctx); err != nil {
				log.Printf("[graph:%s] sync error: %v — backing off %v", w.email, err, w.reconnectBackoff())
				_ = w.redis.SetIsActive(ctx, w.email, false)
				select {
				case <-time.After(w.reconnectBackoff()):
				case <-ctx.Done():
					return
				case <-w.stopCh:
					return
				}
				_ = w.redis.SetIsActive(ctx, w.email, true)
			}
		}
	}
}

// deltaSync drives one full delta cycle: fetch starting cursor, page through
// all results, persist messages, and store the new deltaLink for next time.
func (w *Worker) deltaSync(ctx context.Context) error {
	cursor, err := w.redis.GetGraphDeltaLink(ctx, w.email)
	if err != nil {
		log.Printf("[graph:%s] read delta link: %v — starting fresh", w.email, err)
		cursor = ""
	}
	initialSync := cursor == ""
	cutoff := time.Now().Add(-w.initialFetchWindow())

	auth := graph.AuthContext{
		HospitalID:    w.hospitalID,
		EmailConfigID: w.emailConfigID,
		Email:         w.email,
	}

	var (
		page      *graph.DeltaPage
		nextDelta string
		processed int
	)
	for {
		page, err = w.client.DeltaList(ctx, auth, cursor)
		if err != nil {
			if err == graph.ErrDeltaExpired {
				log.Printf("[graph:%s] delta link expired — clearing and restarting on next tick", w.email)
				_ = w.redis.DeleteGraphDeltaLink(ctx, w.email)
				return nil
			}
			return err
		}

		for _, msg := range page.Messages {
			if msg.Removed != nil {
				continue
			}
			if initialSync && msg.ReceivedDateTime.Before(cutoff) {
				continue
			}
			w.meter.Discovered(1)
			start := time.Now()
			err := w.processMessage(ctx, &msg)
			w.meter.Processed(time.Since(start))
			if err != nil {
				log.Printf("[graph:%s] process id=%s: %v", w.email, msg.ID, err)
				continue
			}
			processed++
		}

		if page.NextLink != "" {
			cursor = page.NextLink
			continue
		}
		nextDelta = page.DeltaLink
		break
	}

	if nextDelta != "" {
		if err := w.redis.SetGraphDeltaLink(ctx, w.email, nextDelta); err != nil {
			log.Printf("[graph:%s] save delta link: %v", w.email, err)
		}
	}
	if processed > 0 {
		log.Printf("[graph:%s] processed %d new message(s)", w.email, processed)
	}
	return nil
}

func (w *Worker) processMessage(ctx context.Context, msg *graph.Message) error {
	now := time.Now().In(IST)

	bodyHTML, bodyPlain := splitBody(msg.Body)
	sender := formatRecipient(&msg.From)

	classificationType := ""
	var otpValue string
	if isOTP, otp := w.classifier.Classify(msg.Subject, sender, bodyHTML, bodyPlain); isOTP {
		classificationType = constants.EmailTypeOTP
		otpValue = otp
		log.Printf("[graph:%s] id=%s classified as OTP (otp=%s)", w.email, msg.ID, otpValue)
	}

	// /messages/delta does not support $expand, so the message body alone
	// only carries the boolean hasAttachments flag. When it's true we make
	// one extra Graph call to count non-inline attachments — paying that
	// round-trip only on attachment-bearing emails.
	attachmentCount := 0
	if msg.HasAttachments {
		auth := graph.AuthContext{
			HospitalID:    w.hospitalID,
			EmailConfigID: w.emailConfigID,
			Email:         w.email,
		}
		if n, err := w.client.CountAttachments(ctx, auth, msg.ID); err != nil {
			log.Printf("[graph:%s] count attachments id=%s: %v", w.email, msg.ID, err)
		} else {
			attachmentCount = n
		}
	}

	appID := primitive.NewObjectID()
	doc := &models.EmailDocument{
		MongoID: appID.Hex(),
		Transaction: models.TransactionInfo{
			CreatedAt:   now,
			ExtractedAt: now,
		},
		Email: models.EmailInfo{
			UID:                msg.ID,
			Account:            w.email,
			ReceivedAt:         msg.ReceivedDateTime.In(IST),
			Subject:            msg.Subject,
			From:               sender,
			To:                 recipientSlice(msg.ToRecipients),
			CC:                 recipientSlice(msg.CcRecipients),
			BCC:                recipientSlice(msg.BccRecipients),
			BodyHTML:           bodyHTML,
			BodyPlainText:      bodyPlain,
			Provider:           w.provider,
			IntegrationType:    w.integrType,
			ClassificationType: classificationType,
			OTP:                otpValue,
			HasAttachments:     msg.HasAttachments,
			AttachmentCount:    attachmentCount,
		},
		Hospital: models.HospitalInfo{
			HospitalID:    w.hospitalID,
			EmailConfigID: w.emailConfigID,
		},
		Attachments: []models.AttachmentInfo{},
		QC:          models.QCInfo{},
	}
	doc.Handoff = models.NewHandoff(w.message(doc), now)

	inserted, err := w.mongo.SaveEmailMetadata(ctx, doc)
	if err != nil {
		return fmt.Errorf("mongo save: %w", err)
	}
	if !inserted {
		return nil
	}

	w.publish(ctx, doc)
	log.Printf("[graph:%s] processed id=%s mongo_id=%s subject=%q", w.email, msg.ID, doc.MongoID, doc.Email.Subject)
	return nil
}

// publish hands an email to attachment-reader. Emails without attachments are
// complete once saved, so they are not queued.
func (w *Worker) publish(ctx context.Context, doc *models.EmailDocument) {
	msg := w.message(doc)
	if msg == nil {
		log.Printf("[graph:%s] no attachments, not queued id=%s mongo_id=%s", w.email, doc.Email.UID, doc.MongoID)
		return
	}
	sqsCtx, sqsCancel := context.WithTimeout(ctx, w.sqsPublishTimeout())
	defer sqsCancel()
	if err := w.sqs.Publish(sqsCtx, msg); err != nil {
		log.Printf("[graph:%s] publish FAILED id=%s, it will be sent again: %v", w.email, doc.Email.UID, err)
	} else {
		log.Printf("[graph:%s] publish OK id=%s mongo_id=%s", w.email, doc.Email.UID, doc.MongoID)
	}
}

// message is what attachment-reader needs to know about an email; nil if it has no attachments.
func (w *Worker) message(doc *models.EmailDocument) *models.SQSEmailMessage {
	if !doc.Email.NeedsAttachmentProcessing() {
		return nil
	}
	return &models.SQSEmailMessage{
		MongoID:         doc.MongoID,
		EmailUUID:       doc.Email.UID,
		EmailProvider:   doc.Email.Provider,
		IntegrationType: doc.Email.IntegrationType,
		EmailID:         w.email,
	}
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
			// Stop if the cron sync removed this account (the account list no longer returns it).
			// One command: renews the claim only while the config still exists.
			exists, err := w.redis.RenewHeartbeatIfConfigured(ctx, w.email)
			if err != nil {
				log.Printf("[graph:%s] heartbeat renew error: %v", w.email, err)
			} else if !exists {
				log.Printf("[graph:%s] account no longer in Redis (removed from the account list) — stopping worker", w.email)
				w.Stop()
				return
			}
		}
	}
}

func splitBody(body graph.MessageBody) (html, plain string) {
	switch strings.ToLower(body.ContentType) {
	case "html":
		return body.Content, ""
	default:
		return "", body.Content
	}
}

func formatRecipient(r *graph.Recipient) string {
	if r == nil || r.EmailAddress.Address == "" {
		return ""
	}
	return r.EmailAddress.Address
}

func recipientSlice(rs []graph.Recipient) []string {
	out := make([]string, 0, len(rs))
	for _, r := range rs {
		if r.EmailAddress.Address == "" {
			continue
		}
		out = append(out, r.EmailAddress.Address)
	}
	return out
}
