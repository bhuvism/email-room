package graph

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"

	"emailroom/internal/shared/graph"
	"emailroom/internal/shared/models"
)

const graphBaseURL = "https://graph.microsoft.com/v1.0"

// attachmentEntry is the subset of Graph attachment metadata we read from
// the list endpoint. We deliberately ignore contentBytes here — for files
// over ~3MB Graph omits it, so we always fetch raw bytes via /$value.
type attachmentEntry struct {
	OData    string `json:"@odata.type"`
	ID       string `json:"id"`
	Name     string `json:"name"`
	IsInline bool   `json:"isInline"`
	Size     int    `json:"size"`
}

const (
	odataFileAttachment      = "#microsoft.graph.fileAttachment"
	odataReferenceAttachment = "#microsoft.graph.referenceAttachment"
	odataItemAttachment      = "#microsoft.graph.itemAttachment"
)

// FetchAttachments lists the file attachments on a Graph message and
// downloads each one's bytes via /$value. Reference attachments
// (OneDrive/SharePoint links) and itemAttachments (nested emails/events)
// are skipped — references stay in body_html for the user to follow.
func FetchAttachments(
	ctx context.Context,
	client *graph.Client,
	hospitalID, emailConfigID int,
	email, messageID string,
) ([]models.FetchedAttachment, error) {
	auth := graph.AuthContext{
		HospitalID:    hospitalID,
		EmailConfigID: emailConfigID,
		Email:         email,
	}

	// $filter=isInline eq false skips the inline images embedded in HTML
	// bodies; $select keeps the response small. @odata.type is always
	// returned by Graph for attachment list responses (it's the
	// discriminator for fileAttachment vs itemAttachment vs
	// referenceAttachment) — Graph rejects $select that names it explicitly.
	listURL := fmt.Sprintf(
		"%s/users/%s/messages/%s/attachments?$select=id,name,isInline,size&$filter=isInline%%20eq%%20false",
		graphBaseURL, url.PathEscape(email), url.PathEscape(messageID),
	)

	body, status, err := client.Get(ctx, auth, listURL)
	if err != nil {
		return nil, fmt.Errorf("list attachments: %w", err)
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("list attachments: status %d: %s", status, string(body))
	}

	var raw struct {
		Value []attachmentEntry `json:"value"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode attachments list: %w", err)
	}

	var out []models.FetchedAttachment
	for _, entry := range raw.Value {
		if entry.IsInline {
			continue
		}
		switch entry.OData {
		case odataFileAttachment:
			data, err := fetchAttachmentBytes(ctx, client, auth, email, messageID, entry.ID)
			if err != nil {
				log.Printf("[graph-fetcher:%s] download id=%s name=%q failed: %v", email, entry.ID, entry.Name, err)
				continue
			}
			fileName := entry.Name
			if fileName == "" {
				fileName = "unnamed_attachment"
			}
			out = append(out, models.FetchedAttachment{FileName: fileName, Data: data})
			log.Printf("[graph-fetcher:%s] downloaded %s (%d bytes)", email, fileName, len(data))

		case odataReferenceAttachment, odataItemAttachment:
			log.Printf("[graph-fetcher:%s] skipping %s (type=%s) — not a downloadable file", email, entry.Name, entry.OData)

		default:
			log.Printf("[graph-fetcher:%s] skipping %s (unknown @odata.type=%q)", email, entry.Name, entry.OData)
		}
	}
	return out, nil
}

// fetchAttachmentBytes downloads a single attachment's bytes.
//
// Graph returns the raw file bytes from /$value for fileAttachments above
// ~3MB and from the JSON envelope's contentBytes for smaller ones. /$value
// works for both sizes (Graph serves the same bytes either way), so we use
// it uniformly — simpler than branching on size.
func fetchAttachmentBytes(
	ctx context.Context,
	client *graph.Client,
	auth graph.AuthContext,
	email, messageID, attachmentID string,
) ([]byte, error) {
	// Try /$value first — works for any fileAttachment regardless of size.
	valueURL := fmt.Sprintf(
		"%s/users/%s/messages/%s/attachments/%s/$value",
		graphBaseURL, url.PathEscape(email), url.PathEscape(messageID), url.PathEscape(attachmentID),
	)
	body, status, err := client.Get(ctx, auth, valueURL)
	if err != nil {
		return nil, fmt.Errorf("get $value: %w", err)
	}
	if status == http.StatusOK {
		return body, nil
	}

	// Fallback: some Graph deployments don't expose /$value for small
	// attachments and require reading contentBytes from the metadata
	// document. This branch handles that edge case.
	metaURL := fmt.Sprintf(
		"%s/users/%s/messages/%s/attachments/%s",
		graphBaseURL, url.PathEscape(email), url.PathEscape(messageID), url.PathEscape(attachmentID),
	)
	metaBody, metaStatus, err := client.Get(ctx, auth, metaURL)
	if err != nil {
		return nil, fmt.Errorf("get attachment metadata: %w", err)
	}
	if metaStatus != http.StatusOK {
		return nil, fmt.Errorf("attachment metadata: status %d (after $value status %d)", metaStatus, status)
	}
	var meta struct {
		ContentBytes string `json:"contentBytes"`
	}
	if err := json.Unmarshal(metaBody, &meta); err != nil {
		return nil, fmt.Errorf("decode attachment metadata: %w", err)
	}
	if meta.ContentBytes == "" {
		return nil, fmt.Errorf("attachment has no contentBytes and $value returned %d", status)
	}
	decoded, err := base64.StdEncoding.DecodeString(meta.ContentBytes)
	if err != nil {
		return nil, fmt.Errorf("decode contentBytes base64: %w", err)
	}
	return decoded, nil
}
