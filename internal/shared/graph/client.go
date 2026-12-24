package graph

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	graphBaseURL = "https://graph.microsoft.com/v1.0"
)

// AuthContext carries the identifiers TokenManager needs to mint or refresh
// an access token from the account list. The mailbox identifier (Email) is also used as
// the user principal name in Graph URLs.
type AuthContext struct {
	HospitalID    int
	EmailConfigID int
	Email         string
}

// Client is a thin REST wrapper around the Microsoft Graph mail API. It
// resolves bearer tokens through the TokenManager, refreshing them on 401.
type Client struct {
	tokens     *TokenManager
	httpClient *http.Client
}

// NewClient builds a Graph client backed by the given TokenManager.
func NewClient(tokens *TokenManager) *Client {
	return &Client{
		tokens:     tokens,
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
}

// Message is the subset of Graph message JSON we use. Other fields are
// ignored — we deliberately keep this struct minimal so it doesn't drift
// when Graph adds new properties.
type Message struct {
	ID                string       `json:"id"`
	Subject           string       `json:"subject"`
	BodyPreview       string       `json:"bodyPreview"`
	ReceivedDateTime  time.Time    `json:"receivedDateTime"`
	HasAttachments    bool         `json:"hasAttachments"`
	From              Recipient    `json:"from"`
	ToRecipients      []Recipient  `json:"toRecipients"`
	CcRecipients      []Recipient  `json:"ccRecipients"`
	BccRecipients     []Recipient  `json:"bccRecipients"`
	Body              MessageBody  `json:"body"`
	InternetMessageID string       `json:"internetMessageId"`
	Removed           *RemovedFlag `json:"@removed,omitempty"`
}

// Recipient holds an email address & display name from Graph.
type Recipient struct {
	EmailAddress EmailAddress `json:"emailAddress"`
}

// EmailAddress is the inner address structure Graph nests inside Recipient.
type EmailAddress struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

// MessageBody holds the message body and its content type ("html" | "text").
type MessageBody struct {
	ContentType string `json:"contentType"`
	Content     string `json:"content"`
}

// RemovedFlag — Graph populates this object on delta entries when a message
// has been deleted. Presence (not value) is the signal.
type RemovedFlag struct {
	Reason string `json:"reason"`
}

// DeltaPage is one page of a delta query response.
type DeltaPage struct {
	Messages  []Message
	NextLink  string // continue paging the same delta cycle
	DeltaLink string // persist this for the next sync
}

// DeltaList performs a paged delta query. If pageOrDeltaLink is empty, it
// starts a fresh delta cycle on the inbox; otherwise it follows the given
// nextLink or deltaLink. Returns ErrDeltaExpired when the delta cursor is
// gone (HTTP 410) — callers must restart from scratch.
func (c *Client) DeltaList(ctx context.Context, auth AuthContext, pageOrDeltaLink string) (*DeltaPage, error) {
	endpoint := pageOrDeltaLink
	if endpoint == "" {
		endpoint = fmt.Sprintf("%s/users/%s/mailFolders/inbox/messages/delta", graphBaseURL, auth.Email)
	}

	body, status, err := c.do(ctx, http.MethodGet, endpoint, auth)
	if err != nil {
		return nil, err
	}
	if status == http.StatusGone {
		return nil, ErrDeltaExpired
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("delta query: status %d: %s", status, string(body))
	}

	var raw struct {
		Value     []Message `json:"value"`
		NextLink  string    `json:"@odata.nextLink"`
		DeltaLink string    `json:"@odata.deltaLink"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode delta page: %w", err)
	}

	return &DeltaPage{
		Messages:  raw.Value,
		NextLink:  raw.NextLink,
		DeltaLink: raw.DeltaLink,
	}, nil
}

// ErrDeltaExpired indicates the cached delta link is no longer valid.
// Caller should clear the link and start a fresh delta cycle.
var ErrDeltaExpired = fmt.Errorf("graph delta expired (410)")

// Get issues an authenticated GET against any Graph endpoint and returns
// the response bytes. Token resolution, 401 refresh, and 429/5xx retry
// follow the same rules as DeltaList. Used by other Graph callers that
// need raw bytes (e.g., attachment downloads).
func (c *Client) Get(ctx context.Context, auth AuthContext, rawURL string) ([]byte, int, error) {
	return c.do(ctx, http.MethodGet, rawURL, auth)
}

// CountAttachments returns the number of non-inline attachments on a
// message. /messages/delta does not support $expand, so the email-reader
// worker calls this once per attachment-bearing email to populate
// email.attachment_count at write-time. Filters isInline=false to match
// the attachment-reader's fetch filter, so the count agrees with what
// will eventually land in the attachments[] array.
func (c *Client) CountAttachments(ctx context.Context, auth AuthContext, messageID string) (int, error) {
	endpoint := fmt.Sprintf(
		"%s/users/%s/messages/%s/attachments?$select=id&$filter=isInline%%20eq%%20false",
		graphBaseURL, url.PathEscape(auth.Email), url.PathEscape(messageID),
	)
	body, status, err := c.do(ctx, http.MethodGet, endpoint, auth)
	if err != nil {
		return 0, err
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("count attachments: status %d: %s", status, string(body))
	}
	var raw struct {
		Value []struct{} `json:"value"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return 0, fmt.Errorf("decode attachments list: %w", err)
	}
	return len(raw.Value), nil
}

// do issues an authenticated GET, refreshing the token from the account list once on
// 401, and honouring Retry-After on 429/5xx. Returns the body bytes and
// final status.
func (c *Client) do(ctx context.Context, method, endpoint string, auth AuthContext) ([]byte, int, error) {
	const maxAttempts = 3

	for attempt := 0; attempt < maxAttempts; attempt++ {
		token, err := c.tokens.Token(ctx, auth.HospitalID, auth.EmailConfigID, auth.Email, attempt > 0)
		if err != nil {
			return nil, 0, fmt.Errorf("acquire token: %w", err)
		}

		req, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
		if err != nil {
			return nil, 0, fmt.Errorf("build request: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "application/json")

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, 0, fmt.Errorf("graph request: %w", err)
		}

		if resp.StatusCode == http.StatusUnauthorized {
			_ = resp.Body.Close()
			// Force token refresh on next iteration.
			continue
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
			_ = resp.Body.Close()
			if attempt == maxAttempts-1 {
				return nil, resp.StatusCode, fmt.Errorf("graph throttled/5xx: status %d", resp.StatusCode)
			}
			select {
			case <-time.After(retryAfter):
			case <-ctx.Done():
				return nil, 0, ctx.Err()
			}
			continue
		}

		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, resp.StatusCode, fmt.Errorf("read body: %w", err)
		}
		return body, resp.StatusCode, nil
	}
	return nil, 0, fmt.Errorf("graph request exhausted retries")
}

func parseRetryAfter(s string) time.Duration {
	if s == "" {
		return 5 * time.Second
	}
	if secs, err := strconv.Atoi(s); err == nil {
		return time.Duration(secs) * time.Second
	}
	return 5 * time.Second
}
