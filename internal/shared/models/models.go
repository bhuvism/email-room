package models

import (
	"encoding/json"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// ── Redis models ──────────────────────────────────────────────────────────────

// EmailConfig holds the account details fetched from the credential provider API.
type EmailConfig struct {
	Email           string `json:"email"`
	Password        string `json:"app_password"`
	Provider        string `json:"email_provider"`
	IntegrationType string `json:"integration_type"` // IMAP | GRAPH | GraphAPI
	AuthMethod      string `json:"auth_method"`      // password | xoauth2 (how an IMAP account logs in)
	Status          string `json:"status"`
	ConnectionLimit int    `json:"connection_limit"`
	ProviderID      string `json:"providerId"`
	HospitalID      int    `json:"hospital_id"`
	EmailConfigID   int    `json:"email_config_id"`
}

// EmailConfigRedis maps to the Redis hash fields for key email_conf:{email}.
type EmailConfigRedis struct {
	Password        string `redis:"password"`
	Provider        string `redis:"provider"`
	IntegrationType string `redis:"integration_type"`
	AuthMethod      string `redis:"auth_method"`
	Status          string `redis:"status"`
	ConnectionLimit int    `redis:"connection_limit"`
	IsActive        bool   `redis:"isactive"`
	HospitalID      int    `redis:"hospital_id"`
	EmailConfigID   int    `redis:"email_config_id"`
}

// ── MongoDB document models ───────────────────────────────────────────────────

// EmailDocument is the top-level document stored in MongoDB collection emails.
type EmailDocument struct {
	ID          primitive.ObjectID `bson:"_id,omitempty" json:"_id"`
	MongoID     string             `bson:"mongo_id"      json:"mongo_id"`
	Transaction TransactionInfo    `bson:"transaction"   json:"transaction"`
	Email       EmailInfo          `bson:"email"         json:"email"`
	Hospital    HospitalInfo       `bson:"hospital"      json:"hospital"`
	Attachments []AttachmentInfo   `bson:"attachments"   json:"attachments"`
	QC          QCInfo             `bson:"qc"            json:"qc"`
	// Handoff is there only until the email was sent to attachment-reader.
	Handoff *Handoff `bson:"handoff,omitempty" json:"-"`
}

// Handoff is a message for attachment-reader that was not sent yet. It is saved with the
// email, because where the attachments are in it is known only while it is being read.
type Handoff struct {
	Message string    `bson:"message"` // an SQSEmailMessage as JSON
	SavedAt time.Time `bson:"saved_at"`
}

// NewHandoff returns nil if there is no message to send.
func NewHandoff(msg *SQSEmailMessage, now time.Time) *Handoff {
	if msg == nil {
		return nil
	}
	body, err := json.Marshal(msg)
	if err != nil {
		panic(err) // only strings, numbers and lists: cannot fail
	}
	return &Handoff{Message: string(body), SavedAt: now}
}

// TransactionInfo holds application-level timestamps.
type TransactionInfo struct {
	CreatedAt   time.Time `bson:"created_at"   json:"created_at"`
	ExtractedAt time.Time `bson:"extracted_at" json:"extracted_at"`
}

// EmailInfo holds all email metadata.
type EmailInfo struct {
	UID string `bson:"uid"              json:"uid"`
	// MessageID is the RFC 5322 Message-ID header. Globally unique and stable
	// across forwarding, so it is the dedup key once UID is assigned by a
	// shared mailbox. Empty for sources that don't supply one (Graph).
	MessageID          string    `bson:"message_id,omitempty" json:"message_id,omitempty"`
	Account            string    `bson:"account"          json:"account"`
	ReceivedAt         time.Time `bson:"received_at"      json:"received_at"`
	Subject            string    `bson:"subject"          json:"subject"`
	From               string    `bson:"from"             json:"from"`
	To                 []string  `bson:"to"               json:"to"`
	CC                 []string  `bson:"cc"               json:"cc"`
	BCC                []string  `bson:"bcc"              json:"bcc"`
	BodyHTML           string    `bson:"body_html"        json:"body_html"`
	BodyPlainText      string    `bson:"body_plaintext"   json:"body_plaintext"`
	Provider           string    `bson:"provider"         json:"provider"`
	IntegrationType    string    `bson:"integration_type" json:"integration_type"`
	ClassificationType string    `bson:"classification_type" json:"classification_type"`
	OTP                string    `bson:"otp,omitempty"    json:"otp,omitempty"`
	HasAttachments     bool      `bson:"has_attachments"  json:"has_attachments"`
	AttachmentCount    int       `bson:"attachment_count" json:"attachment_count"`
}

// NeedsAttachmentProcessing reports whether the email goes to the attachment
// queue. The flag is checked as well as the count because for Outlook the count
// is a separate call: if that fails, the count is 0 but the flag is still set.
func (e EmailInfo) NeedsAttachmentProcessing() bool {
	return e.HasAttachments || e.AttachmentCount > 0
}

// HospitalInfo holds the business context.
type HospitalInfo struct {
	HospitalID    int `bson:"hospital_id"     json:"hospital_id"`
	EmailConfigID int `bson:"email_config_id" json:"email_config_id"`
}

// AttachmentInfo holds metadata for a single attachment.
type AttachmentInfo struct {
	FileGUID string `bson:"file_guid"  json:"file_guid"` // generated id
	FileName string `bson:"file_name"  json:"file_name"`
	FileHash string `bson:"file_hash"  json:"file_hash"` // MD5 of the decoded content
	S3Bucket string `bson:"s3_bucket,omitempty" json:"s3_bucket,omitempty"`
	S3Key    string `bson:"s3_key,omitempty"    json:"s3_key,omitempty"`
}

// QCInfo holds quality check state (populated by downstream).
type QCInfo struct {
	User     string `bson:"user"     json:"user"`
	Status   string `bson:"status"   json:"status"`
	Required bool   `bson:"required" json:"required"`
}

// EmailDocumentMinimal is the subset needed by attachment-reader to get the IMAP UID.
type EmailDocumentMinimal struct {
	MongoID string       `bson:"mongo_id"`
	Email   EmailInfoUID `bson:"email"`
}

// EmailInfoUID is a minimal projection of EmailInfo for UID lookup.
type EmailInfoUID struct {
	UID string `bson:"uid"`
}

// ── Application configuration models ─────────────────────────────────────────

// AppConfig represents a generic document in the application_configurations collection.
type AppConfig struct {
	Key    string   `bson:"key"    json:"key"`
	Values []string `bson:"values" json:"values"`
}

// IMAPServiceConfig is the configuration document for the IMAP service.
type IMAPServiceConfig struct {
	Usage         string            `bson:"usage"         json:"usage"`
	IsActive      bool              `bson:"isactive"      json:"isactive"`
	Configuration IMAPConfiguration `bson:"configuration" json:"configuration"`
}

// IMAPConfiguration holds all tunable parameters for the IMAP email-reader service.
type IMAPConfiguration struct {
	CronScheduleExpr string `bson:"cron_schedule_expr" json:"cron_schedule_expr"`

	OTPKeywordsStrong []string `bson:"otp_keywords_strong" json:"otp_keywords_strong"`
	OTPKeywordsMedium []string `bson:"otp_keywords_medium" json:"otp_keywords_medium"`
	OTPSenderHints    []string `bson:"otp_sender_hints"    json:"otp_sender_hints"`
	OTPScoreThreshold int      `bson:"otp_score_threshold" json:"otp_score_threshold"`

	OTPCodeMinLen  int    `bson:"otp_code_min_len" json:"otp_code_min_len"`
	OTPCodeMaxLen  int    `bson:"otp_code_max_len" json:"otp_code_max_len"`
	OTPCodePattern string `bson:"otp_code_pattern" json:"otp_code_pattern"`

	InitialFetchWindowMinutes int `bson:"initial_fetch_window_minutes" json:"initial_fetch_window_minutes"`
	ReconnectBackoffSeconds   int `bson:"reconnect_backoff_seconds"    json:"reconnect_backoff_seconds"`
	SQSPublishTimeoutSeconds  int `bson:"sqs_publish_timeout_seconds"  json:"sqs_publish_timeout_seconds"`
	UIDCacheTTLMinutes        int `bson:"uid_cache_ttl_minutes"        json:"uid_cache_ttl_minutes"`
	IdlePollIntervalSeconds   int `bson:"idle_poll_interval_seconds"   json:"idle_poll_interval_seconds"`

	CronSyncMaxConcurrency int `bson:"cron_sync_max_concurrency" json:"cron_sync_max_concurrency"`

	// Downstream pipeline
	PushToDownstreamQueue bool `bson:"push_to_downstream_queue" json:"push_to_downstream_queue"`
}

// EmailAccountsConfig is the application_configurations document
// (usage = "email_accounts") that lists the mailboxes to read.
//
//	{ usage: "email_accounts", isactive: true,
//	  configuration: { accounts: [ { hospital_id, email_config_id, email_address,
//	    email_password, email_provider, server_host, integration_type,
//	    connection_limit, access_token, access_token_expires_at, is_active } ] } }
type EmailAccountsConfig struct {
	Usage         string `bson:"usage"`
	IsActive      bool   `bson:"isactive"`
	Configuration struct {
		Accounts []EmailAccountDoc `bson:"accounts"`
	} `bson:"configuration"`
}

// EmailAccountDoc is one mailbox entry of EmailAccountsConfig.
type EmailAccountDoc struct {
	HospitalID           int    `bson:"hospital_id"`
	EmailConfigID        int    `bson:"email_config_id"`
	EmailAddress         string `bson:"email_address"`
	EmailPassword        string `bson:"email_password"` // plaintext
	EmailProvider        string `bson:"email_provider"`
	ServerHost           string `bson:"server_host"`
	IntegrationType      string `bson:"integration_type"`
	ConnectionLimit      int    `bson:"connection_limit"`
	AccessToken          string `bson:"access_token"`
	AccessTokenExpiresAt int    `bson:"access_token_expires_at"` // remaining lifetime, seconds
	// IsActive is a per-mailbox switch; absent means active.
	IsActive *bool `bson:"is_active,omitempty"`
}

// ── SQS message models ───────────────────────────────────────────────────────

// SQSEmailMessage is published by email-reader and consumed by attachment-reader.
type SQSEmailMessage struct {
	MongoID         string `json:"mongo_id"`
	EmailUUID       string `json:"email_uuid"`
	EmailProvider   string `json:"email_provider"`
	IntegrationType string `json:"integration_type"`
	EmailID         string `json:"email_id"`

	// PartsKnown is true when email-reader walked BODYSTRUCTURE and filled in
	// Attachments/AttachmentBytes below (an empty list then means "no
	// attachments"). False for messages from older publishers and for Graph:
	// attachment-reader must fall back to fetching the whole message and treat
	// the size as unknown.
	PartsKnown      bool                `json:"parts_known,omitempty"`
	AttachmentBytes int64               `json:"attachment_bytes,omitempty"` // sum of wire sizes
	Attachments     []SQSAttachmentPart `json:"attachments,omitempty"`
}

// SQSAttachmentPart locates one attachment inside an IMAP message so
// attachment-reader can fetch exactly that part instead of the whole message.
type SQSAttachmentPart struct {
	Path     []int  `json:"path"` // IMAP part path, e.g. [2] or [2,1]
	FileName string `json:"file_name"`
	Size     int64  `json:"size"`     // wire size (still transfer-encoded)
	Encoding string `json:"encoding"` // Content-Transfer-Encoding: base64, quoted-printable, 7bit, ...
}

// ProcessedEmailMessage is published by attachment-reader for downstream.
type ProcessedEmailMessage struct {
	MongoID string `json:"mongo_id"`
}

// FetchedAttachment represents a single attachment extracted from IMAP.
type FetchedAttachment struct {
	FileName string
	Data     []byte
}

// FlatEmailAccount is the flattened version of an email configuration.
// PasswordDecryptFailed is true when the account list value looked encrypted but
// could not be decrypted; callers must treat it as invalid credentials.
// AccessToken is populated for GraphAPI accounts only.
type FlatEmailAccount struct {
	HospitalID            int
	EmailConfigurationID  int
	EmailAddress          string
	EmailPassword         string
	EmailProvider         string
	IntegrationType       string
	ConnectionLimit       int
	AccessToken           string
	AccessTokenExpiresAt  int
	PasswordDecryptFailed bool
}
