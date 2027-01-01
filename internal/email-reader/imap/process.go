package imap

import (
	"context"
	"fmt"
	"io"
	"log"
	"time"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"

	goimap "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/client"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// process fetches one message cheaply and persists it. It borrows a connection
// only for the IMAP round trips and returns it before touching Mongo/SQS.
//
// Two small fetches replace the old BODY[] download of the whole raw message:
//  1. ENVELOPE + BODYSTRUCTURE (a few KB) — metadata, attachment list and sizes
//  2. BODY.PEEK[<text parts>]<0.cap> — only the text/plain and text/html parts,
//     truncated at the body cap
//
// Attachment bytes are never fetched here; they are described on the SQS
// message for attachment-reader. PEEK keeps shared mailboxes from having
// \Seen set on everything we read.
func (w *Worker) process(ctx context.Context, uid uint32) error {
	c, err := w.conns.Borrow(ctx)
	if err != nil {
		return fmt.Errorf("borrow connection: %w", err)
	}
	healthy := true
	msg, info, texts, err := w.fetchMessage(c, uid)
	if err != nil {
		healthy = false
	}
	w.conns.Return(c, healthy)
	if err != nil {
		return err
	}
	if msg == nil {
		log.Printf("[worker:%s] UID %d no longer exists (expunged?) — nothing to do", w.email, uid)
		return nil
	}
	return w.persist(ctx, msg, info, texts)
}

type fetchedText struct {
	part textPart
	text string
}

func (w *Worker) fetchMessage(c *client.Client, uid uint32) (*goimap.Message, structureInfo, []fetchedText, error) {
	seq := new(goimap.SeqSet)
	seq.AddNum(uid)

	msgs, err := uidFetchAll(c, seq, []goimap.FetchItem{
		goimap.FetchEnvelope, goimap.FetchUid, goimap.FetchInternalDate, goimap.FetchBodyStructure,
	})
	if err != nil {
		return nil, structureInfo{}, nil, fmt.Errorf("fetch envelope/structure: %w", err)
	}
	if len(msgs) == 0 {
		return nil, structureInfo{}, nil, nil
	}
	msg := msgs[0]
	if msg.Envelope == nil {
		return nil, structureInfo{}, nil, fmt.Errorf("nil envelope for UID %d", uid)
	}

	info := analyzeStructure(msg.BodyStructure)
	if len(info.Text) == 0 {
		return msg, info, nil, nil
	}

	sections := make([]*goimap.BodySectionName, len(info.Text))
	items := make([]goimap.FetchItem, len(info.Text))
	for i, tp := range info.Text {
		sections[i] = &goimap.BodySectionName{
			BodyPartName: goimap.BodyPartName{Path: tp.Path},
			Peek:         true,
			Partial:      []int{0, wireCap(tp.Encoding, w.maxBodyBytes)},
		}
		items[i] = sections[i].FetchItem()
	}
	bodies, err := uidFetchAll(c, seq, items)
	if err != nil {
		return nil, structureInfo{}, nil, fmt.Errorf("fetch text parts: %w", err)
	}

	var out []fetchedText
	if len(bodies) > 0 {
		for i, tp := range info.Text {
			lit := bodies[0].GetBody(sections[i])
			if lit == nil {
				continue
			}
			raw, err := io.ReadAll(lit)
			if err != nil {
				continue
			}
			out = append(out, fetchedText{part: tp, text: decodeText(raw, tp, w.maxBodyBytes)})
		}
	}
	return msg, info, out, nil
}

// uidFetchAll runs UID FETCH and collects every response. go-imap requires the
// channel to be drained while the command runs.
func uidFetchAll(c *client.Client, seq *goimap.SeqSet, items []goimap.FetchItem) ([]*goimap.Message, error) {
	ch := make(chan *goimap.Message, 4)
	done := make(chan error, 1)
	go func() { done <- c.UidFetch(seq, items, ch) }()
	var out []*goimap.Message
	for m := range ch {
		out = append(out, m)
	}
	return out, <-done
}

func (w *Worker) persist(ctx context.Context, msg *goimap.Message, info structureInfo, texts []fetchedText) error {
	now := time.Now().In(IST)

	var htmlParts, plainParts []string
	for _, t := range texts {
		if t.part.HTML {
			htmlParts = append(htmlParts, t.text)
		} else {
			plainParts = append(plainParts, t.text)
		}
	}
	bodyHTML := joinCapped(htmlParts, w.maxBodyBytes)
	bodyPlain := joinCapped(plainParts, w.maxBodyBytes)
	attachmentCount := len(info.Attachments)

	classificationType := ""
	var otpValue string
	sender := singleAddress(msg.Envelope.From)
	if isOTP, otp := w.classifyOTP(msg.Envelope.Subject, sender, bodyHTML, bodyPlain); isOTP {
		classificationType = constants.EmailTypeOTP
		otpValue = otp
		log.Printf("[worker:%s] UID=%d classified as OTP (otp=%s)", w.email, msg.Uid, otpValue)
	}

	appID := primitive.NewObjectID()
	doc := &models.EmailDocument{
		MongoID: appID.Hex(),
		Transaction: models.TransactionInfo{
			CreatedAt:   now,
			ExtractedAt: now,
		},
		Email: models.EmailInfo{
			UID:                fmt.Sprintf("%d", msg.Uid),
			MessageID:          msg.Envelope.MessageId,
			Account:            w.email,
			ReceivedAt:         msg.InternalDate.In(IST),
			Subject:            sanitizeUTF8(msg.Envelope.Subject),
			From:               sender,
			To:                 addressSlice(msg.Envelope.To),
			CC:                 addressSlice(msg.Envelope.Cc),
			BCC:                addressSlice(msg.Envelope.Bcc),
			BodyHTML:           bodyHTML,
			BodyPlainText:      bodyPlain,
			Provider:           w.provider,
			IntegrationType:    w.integrType,
			ClassificationType: classificationType,
			OTP:                otpValue,
			HasAttachments:     attachmentCount > 0,
			AttachmentCount:    attachmentCount,
		},
		Hospital: models.HospitalInfo{
			HospitalID:    w.hospitalID,
			EmailConfigID: w.emailConfigID,
		},
		Attachments: []models.AttachmentInfo{},
		QC:          models.QCInfo{},
	}
	doc.Handoff = models.NewHandoff(w.message(doc, info), now)

	inserted, err := w.mongo.SaveEmailMetadata(ctx, doc)
	if err != nil {
		log.Printf("[worker:%s] mongo save uid=%d: %v", w.email, msg.Uid, err)
		return err
	}

	if !inserted {
		log.Printf("[worker:%s] UID=%d already exists, not sent again", w.email, msg.Uid)
		return nil
	}

	w.publish(ctx, doc, info)

	log.Printf("[worker:%s] processed UID=%d mongo_id=%s subject=%q", w.email, msg.Uid, doc.MongoID, doc.Email.Subject)
	return nil
}

// publish hands an email to attachment-reader. Emails without attachments are
// complete once saved, so they are not queued.
func (w *Worker) publish(ctx context.Context, doc *models.EmailDocument, info structureInfo) {
	msg := w.message(doc, info)
	if msg == nil {
		log.Printf("[worker:%s] no attachments, not queued uid=%s mongo_id=%s", w.email, doc.Email.UID, doc.MongoID)
		return
	}
	sqsCtx, sqsCancel := context.WithTimeout(ctx, w.sqsPublishTimeout())
	defer sqsCancel()
	if err := w.sqs.Publish(sqsCtx, msg); err != nil {
		log.Printf("[worker:%s] publish FAILED uid=%s, it will be sent again: %v", w.email, doc.Email.UID, err)
	} else {
		log.Printf("[worker:%s] publish OK uid=%s mongo_id=%s", w.email, doc.Email.UID, doc.MongoID)
	}
}

// message is what attachment-reader needs to know about an email; nil if it has no attachments.
func (w *Worker) message(doc *models.EmailDocument, info structureInfo) *models.SQSEmailMessage {
	if !doc.Email.NeedsAttachmentProcessing() {
		return nil
	}
	return &models.SQSEmailMessage{
		MongoID:         doc.MongoID,
		EmailUUID:       doc.Email.UID,
		EmailProvider:   doc.Email.Provider,
		IntegrationType: doc.Email.IntegrationType,
		EmailID:         w.email,
		PartsKnown:      true,
		AttachmentBytes: info.attachmentBytes(),
		Attachments:     info.Attachments,
	}
}

// joinCapped joins parts with newlines and truncates to maxBytes. BSON caps a
// whole document at 16MB, so an oversized body fails the insert however much
// memory we have; truncating is the only safe response.
func joinCapped(parts []string, maxBytes int) string {
	var out string
	for i, p := range parts {
		if i > 0 {
			out += "\n"
		}
		out += p
	}
	if len(out) > maxBytes {
		out = sanitizeUTF8(out[:maxBytes])
	}
	return out
}
