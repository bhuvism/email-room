package worker

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"
	"time"

	graphfetcher "emailroom/internal/attachment-reader/graph"
	"emailroom/internal/attachment-reader/imap"
	"emailroom/internal/attachment-reader/s3upload"
	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/handoff"
	sharedimap "emailroom/internal/shared/imap"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"
	"emailroom/internal/shared/serviceconfig"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// Uploader stores an attachment and reports where it went (s3upload.Client).
type Uploader interface {
	Upload(ctx context.Context, req s3upload.Request, src io.Reader) (*s3upload.Result, error)
}

type Handler struct {
	redis       *redisstore.Store
	mongo       *mongostore.Store
	publisher   handoff.Publisher
	uploader    Uploader
	graphTokens *graph.TokenManager
	graphClient *graph.Client
	serviceCfg  *serviceconfig.Holder
}

// NewHandler builds a handler with both IMAP and Graph capabilities.
// graphTokens may be nil if Graph integration isn't configured; in that case
// any GraphAPI message is logged and skipped (the email row remains in
// Mongo with body_html intact, just no attachments).
func NewHandler(
	redis *redisstore.Store,
	mongo *mongostore.Store,
	publisher handoff.Publisher,
	uploader Uploader,
	serviceCfg *serviceconfig.Holder,
	graphTokens *graph.TokenManager,
) *Handler {
	h := &Handler{
		redis:       redis,
		mongo:       mongo,
		publisher:   publisher,
		uploader:    uploader,
		serviceCfg:  serviceCfg,
		graphTokens: graphTokens,
	}
	if graphTokens != nil {
		h.graphClient = graph.NewClient(graphTokens)
	}
	return h
}

// maxReceiveCount drops poison-pill messages after N failed deliveries
// instead of retrying forever.
const maxReceiveCount = 5

func (h *Handler) Handle(ctx context.Context, sqsMsg types.Message) error {
	receiveCount := getReceiveCount(sqsMsg)
	if receiveCount > maxReceiveCount {
		log.Printf("[handler] POISON: dropping message after %d deliveries (body=%s)",
			receiveCount, truncate(*sqsMsg.Body, 200))
		var msg models.SQSEmailMessage
		if err := json.Unmarshal([]byte(*sqsMsg.Body), &msg); err == nil {
			h.markAsFailed(ctx, msg.MongoID, fmt.Sprintf("dropped after %d delivery attempts", receiveCount))
		}
		return nil
	}

	var msg models.SQSEmailMessage
	if err := json.Unmarshal([]byte(*sqsMsg.Body), &msg); err != nil {
		return fmt.Errorf("unmarshal SQS message: %w", err)
	}
	log.Printf("[handler] processing mongo_id=%s (delivery %d/%d)", msg.MongoID, receiveCount, maxReceiveCount)
	infos, err := h.Store(ctx, &msg)
	if err != nil {
		return err
	}
	return h.publishProcessed(ctx, msg.MongoID, len(infos))
}

// connectionsFor is how many emails of this one's mailbox may be fetched at once over IMAP,
// or 0 if this one needs no IMAP connection.
func (h *Handler) connectionsFor(ctx context.Context, msg *models.SQSEmailMessage) (int, error) {
	if msg.IntegrationType != constants.IntegrationIMAP && msg.IntegrationType != "" || msg.EmailID == "" || msg.PartsKnown && len(msg.Attachments) == 0 {
		return 0, nil
	}
	account, err := h.redis.GetEmailConfig(ctx, msg.EmailID)
	if err != nil {
		return 0, fmt.Errorf("get connection limit: %w", err)
	}
	limit := 0
	if account != nil { // without one, Store reports it
		limit = account.ConnectionLimit
	}
	_, storing := sharedimap.ShareConnections(limit)
	return storing, nil
}

// Store fetches the attachments of one email, stores them, and records them on the email.
// Doing it again gives the same files.
func (h *Handler) Store(ctx context.Context, msg *models.SQSEmailMessage) ([]models.AttachmentInfo, error) {
	log.Printf("[handler] storing attachments mongo_id=%s uid=%s email=%s integration=%s",
		msg.MongoID, msg.EmailUUID, msg.EmailID, msg.IntegrationType)

	doc, err := h.mongo.GetEmailDocument(ctx, msg.MongoID)
	if err != nil {
		return nil, fmt.Errorf("get email document: %w", err)
	}

	start := time.Now()
	infos, err := h.fetchAndUpload(ctx, msg, doc)
	if err != nil {
		return nil, fmt.Errorf("fetch attachments: %w", err)
	}
	switch {
	case len(infos) == 0:
		log.Printf("[handler] mongo_id=%s has no attachments to store", msg.MongoID)
	default:
		log.Printf("[handler] mongo_id=%s stored %d attachment(s) in S3 in %s", msg.MongoID, len(infos), time.Since(start).Round(time.Millisecond))
	}

	if len(infos) > 0 {
		if err := h.mongo.UpdateAttachmentGuids(ctx, msg.MongoID, infos); err != nil {
			return nil, fmt.Errorf("update attachment guids: %w", err)
		}
		log.Printf("[handler] recorded %d attachment(s) on mongo_id=%s", len(infos), msg.MongoID)
	}

	log.Printf("[handler] completed mongo_id=%s (%d attachments)", msg.MongoID, len(infos))
	return infos, nil
}

// SendsOn reports whether stored attachments go on to document-intelligence.
func (h *Handler) SendsOn() bool { return h.serviceCfg.ShouldPushToDownstreamQueue() }

// publishProcessed tells the downstream queue an email's attachments are stored.
// With none stored there is nothing to process, so nothing is sent.
func (h *Handler) publishProcessed(ctx context.Context, mongoID string, stored int) error {
	switch {
	case stored == 0:
		log.Printf("[handler] no attachments stored, skipping downstream publish mongo_id=%s", mongoID)
		return nil
	case !h.serviceCfg.ShouldPushToDownstreamQueue():
		log.Printf("[handler] downstream queue push disabled, skipping publish mongo_id=%s", mongoID)
		return nil
	}
	if err := h.publisher.Publish(ctx, &models.ProcessedEmailMessage{MongoID: mongoID}); err != nil {
		return fmt.Errorf("publish processed message: %w", err)
	}
	return nil
}

// fetchAndUpload gets the message's attachments from IMAP or Graph and
// stores them in S3, returning what was recorded. Three paths:
//
//   - IMAP with part paths on the SQS message (email-reader walked
//     BODYSTRUCTURE): each attachment is fetched alone, in ranged chunks, and
//     streamed to the upload with its MD5 taken on the way through. Nothing
//     proportional to attachment size is ever held in memory, and a message
//     with no attachments never opens an IMAP connection.
//   - IMAP without part paths (older publisher): the whole message is buffered,
//     as before.
//   - Graph: attachments are fetched per file and buffered, as before.
func (h *Handler) fetchAndUpload(ctx context.Context, msg *models.SQSEmailMessage, doc *models.EmailDocumentMinimal) ([]models.AttachmentInfo, error) {
	integration := msg.IntegrationType

	switch integration {
	case constants.IntegrationGraphAPI:
		if h.graphClient == nil {
			log.Printf("[handler] mongo_id=%s is GraphAPI but graph client not configured — skipping attachment fetch", msg.MongoID)
			return nil, nil
		}
		hospitalID, emailConfigID, err := h.lookupHospitalAndConfig(ctx, msg.EmailID)
		if err != nil {
			return nil, fmt.Errorf("lookup hospital/config for graph fetch: %w", err)
		}
		fetched, err := graphfetcher.FetchAttachments(ctx, h.graphClient, hospitalID, emailConfigID, msg.EmailID, doc.Email.UID)
		if err != nil {
			return nil, err
		}
		return h.uploadBuffered(ctx, msg.MongoID, fetched)

	case constants.IntegrationIMAP, "":
		if msg.PartsKnown && len(msg.Attachments) == 0 {
			return nil, nil // email-reader saw no attachments: nothing to fetch
		}
		uid64, parseErr := strconv.ParseUint(doc.Email.UID, 10, 32)
		if parseErr != nil {
			log.Printf("[handler] mongo_id=%s uid=%s is non-numeric, skipping IMAP fetch", msg.MongoID, doc.Email.UID)
			return nil, nil
		}
		creds, err := h.redis.GetEmailConfig(ctx, msg.EmailID)
		if err != nil {
			return nil, fmt.Errorf("get credentials: %w", err)
		}
		if creds == nil {
			return nil, fmt.Errorf("no email config in redis for %s", msg.EmailID)
		}

		// OAuth (XOAUTH2) IMAP accounts authenticate with a stored access
		// token instead of a password. Resolve a fresh token (Redis cache →
		// the account list) via the same TokenManager the email-reader uses.
		auth := imap.PasswordAuth(msg.EmailID, creds.Password)
		if creds.AuthMethod == constants.AuthMethodXOAUTH2 {
			if h.graphTokens == nil {
				log.Printf("[handler] mongo_id=%s is XOAUTH2 IMAP but token manager not configured — skipping attachment fetch", msg.MongoID)
				return nil, nil
			}
			if creds.HospitalID == 0 || creds.EmailConfigID == 0 {
				return nil, fmt.Errorf("redis EmailConfig for %s missing hospital_id/email_config_id", msg.EmailID)
			}
			token, err := h.graphTokens.Token(ctx, creds.HospitalID, creds.EmailConfigID, msg.EmailID, false)
			if err != nil {
				return nil, fmt.Errorf("acquire oauth token: %w", err)
			}
			auth = imap.XOAuth2Auth(msg.EmailID, token)
		}

		if msg.PartsKnown {
			return h.streamIMAP(ctx, msg, creds.Provider, uint32(uid64), auth)
		}
		fetched, err := imap.FetchAttachmentsWithAuth(creds.Provider, msg.EmailID, uint32(uid64), auth)
		if err != nil {
			return nil, err
		}
		return h.uploadBuffered(ctx, msg.MongoID, fetched)

	default:
		log.Printf("[handler] mongo_id=%s has unknown integration_type=%q — skipping attachment fetch", msg.MongoID, integration)
		return nil, nil
	}
}

// streamIMAP fetches each attachment part by itself and pipes it into the S3
// upload. The MD5 is computed over the decoded bytes as they pass, which is
// what lets the []byte disappear.
func (h *Handler) streamIMAP(ctx context.Context, msg *models.SQSEmailMessage, provider string, uid uint32, auth imap.Auth) ([]models.AttachmentInfo, error) {
	var infos []models.AttachmentInfo
	err := imap.StreamParts(ctx, provider, msg.EmailID, uid, auth, msg.Attachments,
		func(part models.SQSAttachmentPart, r io.Reader) error {
			name := part.FileName
			if name == "" {
				name = constants.DefaultAttName
			}
			sum := md5.New()
			res, err := h.uploader.Upload(ctx, s3upload.Request{MongoID: msg.MongoID, Part: partID(part.Path), FileName: name, Size: -1}, io.TeeReader(r, sum))
			if err != nil {
				log.Printf("[handler] mongo_id=%s upload of %q to S3 failed (failing the message so it is retried): %v", msg.MongoID, name, err)
				return err
			}
			infos = append(infos, models.AttachmentInfo{
				FileGUID: res.GUID,
				FileName: name,
				FileHash: fmt.Sprintf("%x", sum.Sum(nil)),
				S3Bucket: res.Bucket,
				S3Key:    res.Key,
			})
			log.Printf("[handler] mongo_id=%s stored %q -> s3://%s/%s (%d bytes, md5=%x)", msg.MongoID, name, res.Bucket, res.Key, res.Bytes, sum.Sum(nil))
			return nil
		})
	if err != nil {
		return nil, err
	}
	return infos, nil
}

// uploadBuffered uploads attachments that are already in memory (Graph, and
// the legacy whole-message IMAP path). A failed upload is logged and skipped.
func (h *Handler) uploadBuffered(ctx context.Context, mongoID string, atts []models.FetchedAttachment) ([]models.AttachmentInfo, error) {
	var infos []models.AttachmentInfo
	seen := map[string]int{}
	for _, att := range atts {
		sum := md5.Sum(att.Data)
		// The order can differ from one time to the next, so the content says which one it is.
		same := fmt.Sprintf("%s\n%x", att.FileName, sum)
		seen[same]++
		res, err := h.uploader.Upload(ctx, s3upload.Request{MongoID: mongoID, Part: fmt.Sprintf("%s\n%d", same, seen[same]), FileName: att.FileName, Size: int64(len(att.Data))}, bytes.NewReader(att.Data))
		if err != nil {
			log.Printf("[handler] mongo_id=%s upload of %q to S3 failed (%d of %d stored); failing the message so it is retried: %v", mongoID, att.FileName, len(infos), len(atts), err)
			return nil, fmt.Errorf("upload %q to S3: %w", att.FileName, err)
		}
		infos = append(infos, models.AttachmentInfo{
			FileGUID: res.GUID,
			FileName: att.FileName,
			FileHash: fmt.Sprintf("%x", sum),
			S3Bucket: res.Bucket,
			S3Key:    res.Key,
		})
		log.Printf("[handler] mongo_id=%s stored %q -> s3://%s/%s (%d bytes, md5=%x)", mongoID, att.FileName, res.Bucket, res.Key, res.Bytes, sum)
	}
	return infos, nil
}

// partID is an attachment's place in the email, e.g. "2.1".
func partID(path []int) string {
	return strings.Trim(strings.ReplaceAll(fmt.Sprint(path), " ", "."), "[]")
}

// lookupHospitalAndConfig pulls the hospital_id + email_config_id needed
// for Graph token resolution. They live on the EmailConfig hash in Redis,
// written by email-reader's cron sync.
func (h *Handler) lookupHospitalAndConfig(ctx context.Context, email string) (int, int, error) {
	cfg, err := h.redis.GetEmailConfig(ctx, email)
	if err != nil {
		return 0, 0, err
	}
	if cfg == nil {
		return 0, 0, fmt.Errorf("no email config in redis for %s", email)
	}
	if cfg.HospitalID == 0 || cfg.EmailConfigID == 0 {
		return 0, 0, fmt.Errorf("redis EmailConfig for %s missing hospital_id/email_config_id", email)
	}
	return cfg.HospitalID, cfg.EmailConfigID, nil
}

func getReceiveCount(sqsMsg types.Message) int {
	raw, ok := sqsMsg.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)]
	if !ok || raw == "" {
		return 1
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 1
	}
	return n
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func (h *Handler) markAsFailed(ctx context.Context, mongoID, reason string) {
	if h.mongo == nil || mongoID == "" {
		return
	}
	if err := h.mongo.MarkProcessingFailed(ctx, mongoID, reason); err != nil {
		log.Printf("[handler] markAsFailed mongo_id=%s: %v", mongoID, err)
	}
}
