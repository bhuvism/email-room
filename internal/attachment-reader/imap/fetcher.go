package imap

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"time"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"

	sharedimap "emailroom/internal/shared/imap"

	goimap "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/client"
	"github.com/emersion/go-message/mail"
)

const imapClientTimeout = 30 * time.Second

// legacyWireBytes is the message size assumed when the SQS message carries no
// part sizes (older publisher): the stated worst case, 100MB, inflated ~1.37x
// by base64. The old fixed 90s ceiling could never fit a transfer that large.
const legacyWireBytes = 140 << 20

// FetchTimeout derives a deadline for a transfer whose size is known: a fixed
// allowance for connect/login/select plus the time to move wireBytes at the
// minimum throughput we accept. A constant timeout on a variable-size transfer
// makes every large attachment time out, be redelivered, and re-download
// until SQS drops it as a poison pill.
func FetchTimeout(wireBytes int64) time.Duration {
	if wireBytes < 0 {
		wireBytes = 0
	}
	return 30*time.Second + time.Duration(wireBytes/constants.MinFetchThroughputBps)*time.Second
}

// Auth authenticates an IMAP client (password or XOAUTH2).
type Auth func(*client.Client) error

// PasswordAuth logs in with an (app) password.
func PasswordAuth(email, password string) Auth {
	return func(c *client.Client) error { return c.Login(email, password) }
}

// XOAuth2Auth authenticates with a SASL XOAUTH2 bearer token.
func XOAuth2Auth(email, accessToken string) Auth {
	return func(c *client.Client) error {
		if ok, err := c.SupportAuth(sharedimap.XOAUTH2); err != nil || !ok {
			return fmt.Errorf("server does not advertise %s (err=%v)", sharedimap.XOAUTH2, err)
		}
		return c.Authenticate(sharedimap.NewXOAUTH2Client(email, accessToken))
	}
}

// openSession dials, authenticates and selects INBOX read-only. The caller
// must Logout the returned client.
func openSession(provider, email string, uid uint32, authenticate Auth) (*client.Client, error) {
	provCfg, ok := sharedimap.GetProviderConfig(provider)
	if !ok {
		return nil, fmt.Errorf("unknown provider: %s", provider)
	}

	log.Printf("[fetcher:%s] IMAP connecting to %s for UID %d", email, provCfg.Addr(), uid)
	c, err := client.DialTLS(provCfg.Addr(), nil)
	if err != nil {
		log.Printf("[fetcher:%s] IMAP connection failed (dial TLS) for UID %d: %v", email, uid, err)
		return nil, fmt.Errorf("dial TLS: %w", err)
	}
	c.Timeout = imapClientTimeout

	if err := authenticate(c); err != nil {
		_ = c.Logout()
		log.Printf("[fetcher:%s] IMAP connection failed (login) for UID %d: %v", email, uid, err)
		return nil, fmt.Errorf("login: %w", err)
	}
	if _, err := c.Select(constants.IMAPInboxName, true); err != nil {
		_ = c.Logout()
		log.Printf("[fetcher:%s] IMAP connection failed (select INBOX) for UID %d: %v", email, uid, err)
		return nil, fmt.Errorf("select INBOX: %w", err)
	}
	log.Printf("[fetcher:%s] IMAP session ready for UID %d", email, uid)
	return c, nil
}

// FetchAttachments is the whole-message fallback for SQS messages that do not
// say where their attachments are. It buffers the entire message; prefer
// StreamParts whenever part paths are known.
func FetchAttachments(provider, email, password string, uid uint32) ([]models.FetchedAttachment, error) {
	return FetchAttachmentsWithAuth(provider, email, uid, PasswordAuth(email, password))
}

// FetchAttachmentsXOAUTH2 is the OAuth variant of FetchAttachments.
func FetchAttachmentsXOAUTH2(provider, email, accessToken string, uid uint32) ([]models.FetchedAttachment, error) {
	return FetchAttachmentsWithAuth(provider, email, uid, XOAuth2Auth(email, accessToken))
}

// FetchAttachmentsWithAuth is FetchAttachments with a caller-supplied login.
func FetchAttachmentsWithAuth(provider, email string, uid uint32, authenticate Auth) ([]models.FetchedAttachment, error) {
	return fetchAttachments(provider, email, uid, authenticate)
}

// fetchAttachments opens a short-lived IMAP connection, runs the supplied
// authentication step, fetches the message by UID, extracts attachments, and
// disconnects. Bounded by a size-derived timeout.
func fetchAttachments(provider, email string, uid uint32, authenticate Auth) ([]models.FetchedAttachment, error) {
	c, err := openSession(provider, email, uid, authenticate)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Logout() }()
	overallTimeout := FetchTimeout(legacyWireBytes)

	seqSet := new(goimap.SeqSet)
	seqSet.AddNum(uid)

	section := &goimap.BodySectionName{}
	messages := make(chan *goimap.Message, 1)
	fetchDone := make(chan error, 1)
	go func() {
		fetchDone <- c.UidFetch(seqSet, []goimap.FetchItem{section.FetchItem()}, messages)
	}()

	overallTimer := time.NewTimer(overallTimeout)
	defer overallTimer.Stop()

	var msg *goimap.Message
	select {
	case msg = <-messages:
	case <-overallTimer.C:
		log.Printf("[fetcher:%s] UID %d: timed out waiting for message after %v", email, uid, overallTimeout)
		return nil, fmt.Errorf("timeout waiting for message UID %d after %v", uid, overallTimeout)
	}

	select {
	case err := <-fetchDone:
		if err != nil {
			return nil, fmt.Errorf("uid fetch: %w", err)
		}
	case <-overallTimer.C:
		log.Printf("[fetcher:%s] UID %d: timed out waiting for fetch completion", email, uid)
		return nil, fmt.Errorf("timeout waiting for fetch UID %d", uid)
	}

	if msg == nil {
		return nil, fmt.Errorf("message UID %d not found", uid)
	}
	log.Printf("[fetcher:%s] UID %d: message received, parsing body", email, uid)

	literal := msg.GetBody(section)
	if literal == nil {
		return nil, fmt.Errorf("no body section for UID %d", uid)
	}

	raw, err := io.ReadAll(literal)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	log.Printf("[fetcher:%s] UID %d: body size %d bytes", email, uid, len(raw))

	mr, err := mail.CreateReader(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("parse MIME: %w", err)
	}

	var attachments []models.FetchedAttachment
	for {
		p, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("[fetcher:%s] UID %d: MIME part error: %v", email, uid, err)
			break
		}

		switch h := p.Header.(type) {
		case *mail.AttachmentHeader:
			fileName, _ := h.Filename()
			if fileName == "" {
				fileName = constants.DefaultAttName
			}
			data, err := io.ReadAll(p.Body)
			if err != nil {
				log.Printf("[fetcher:%s] UID %d: read attachment %s: %v", email, uid, fileName, err)
				continue
			}
			attachments = append(attachments, models.FetchedAttachment{
				FileName: fileName,
				Data:     data,
			})
			log.Printf("[fetcher:%s] UID %d: extracted attachment: %s (%d bytes)", email, uid, fileName, len(data))

		case *mail.InlineHeader:
			_, _ = io.Copy(io.Discard, p.Body)
		}
	}

	log.Printf("[fetcher:%s] UID %d: %d attachments extracted", email, uid, len(attachments))
	return attachments, nil
}
