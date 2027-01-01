// Package s3upload stores attachments in Amazon S3.
//
// Uploads are streamed: the S3 transfer manager
// reads the source in PartSize pieces and sends them as a multipart upload, so
// memory is bounded by PartSize × Concurrency however large the attachment is,
// and the total length need not be known up front (a transfer-decoded IMAP
// stream has none).
package s3upload

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log"
	"mime"
	"path"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	defaultPartSize    = 8 << 20 // S3's minimum is 5MiB
	defaultConcurrency = 2       // peak buffering ≈ PartSize × Concurrency = 16MiB per upload
	maxNameLen         = 200
)

// Config configures the uploader.
type Config struct {
	Bucket      string
	Prefix      string // key prefix, e.g. "attachments/"
	KMSKeyID    string // optional: encrypt with this KMS key; otherwise SSE-S3 (AES256)
	DisableSSE  bool   // send no encryption header (backends such as R2 always encrypt at rest)
	PartSize    int64
	Concurrency int
}

// Request describes one attachment.
type Request struct {
	MongoID string // owning email document; part of the key
	// Part says which attachment of the email this is. The same email and part always give
	// the same id and key, so trying again replaces the file instead of adding a second one.
	Part     string
	FileName string // original name, used (sanitised) as the key's last segment
	Size     int64  // exact length if known, -1 if not; used for logging only
}

// Result is what was stored.
type Result struct {
	GUID   string // stored as file_guid
	Bucket string
	Key    string
	ETag   string
	Bytes  int64
}

// Client uploads to one bucket.
type Client struct {
	api *s3.Client
	up  *manager.Uploader
	cfg Config
}

// New builds a Client. api is shared with nothing else, so its connection
// pool is the uploader's alone.
func New(api *s3.Client, cfg Config) *Client {
	if cfg.PartSize <= 0 {
		cfg.PartSize = defaultPartSize
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = defaultConcurrency
	}
	cfg.Prefix = normalizePrefix(cfg.Prefix)
	up := manager.NewUploader(api, func(u *manager.Uploader) {
		u.PartSize = cfg.PartSize
		u.Concurrency = cfg.Concurrency
	})
	return &Client{api: api, up: up, cfg: cfg}
}

// Bucket returns the configured bucket name.
func (c *Client) Bucket() string { return c.cfg.Bucket }

// Check verifies the bucket is reachable with the current credentials. It needs
// s3:ListBucket, which an upload-only role may lack, so callers should treat a
// failure as a warning.
func (c *Client) Check(ctx context.Context) error {
	_, err := c.api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.cfg.Bucket)})
	return err
}

// Upload streams src to S3 and returns where it landed. If it fails part-way
// the transfer manager aborts the multipart upload, so no orphaned parts are
// left billing in the bucket.
func (c *Client) Upload(ctx context.Context, req Request, src io.Reader) (*Result, error) {
	guid := fileGUID(req.MongoID, req.Part)
	key := objectKey(c.cfg.Prefix, req.MongoID, guid, req.FileName)

	declared := "unknown"
	if req.Size >= 0 {
		declared = fmt.Sprintf("%d", req.Size)
	}
	log.Printf("[s3] upload start mongo_id=%s file=%q bucket=%s key=%s declared_bytes=%s part_size=%d concurrency=%d",
		req.MongoID, req.FileName, c.cfg.Bucket, key, declared, c.cfg.PartSize, c.cfg.Concurrency)

	counter := &countingReader{r: src}
	in := &s3.PutObjectInput{
		Bucket:      aws.String(c.cfg.Bucket),
		Key:         aws.String(key),
		Body:        counter,
		ContentType: aws.String(contentType(req.FileName)),
		Metadata:    map[string]string{"mongo-id": req.MongoID, "guid": guid},
	}
	if c.cfg.KMSKeyID != "" {
		in.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		in.SSEKMSKeyId = aws.String(c.cfg.KMSKeyID)
	} else if !c.cfg.DisableSSE {
		in.ServerSideEncryption = types.ServerSideEncryptionAes256
	}

	start := time.Now()
	out, err := c.up.Upload(ctx, in)
	elapsed := time.Since(start)
	if err != nil {
		log.Printf("[s3] upload FAILED mongo_id=%s key=%s bytes_read=%d elapsed=%s: %v",
			req.MongoID, key, counter.n.Load(), elapsed.Round(time.Millisecond), err)
		return nil, fmt.Errorf("s3 upload %s: %w", key, err)
	}

	res := &Result{GUID: guid, Bucket: c.cfg.Bucket, Key: key, ETag: aws.ToString(out.ETag), Bytes: counter.n.Load()}
	mbps := 0.0
	if s := elapsed.Seconds(); s > 0 {
		mbps = float64(res.Bytes) / (1 << 20) / s
	}
	log.Printf("[s3] upload OK mongo_id=%s key=%s bytes=%d etag=%s parts=%s elapsed=%s throughput=%.1fMiB/s",
		req.MongoID, key, res.Bytes, res.ETag, partsOf(out), elapsed.Round(time.Millisecond), mbps)
	return res, nil
}

func partsOf(out *manager.UploadOutput) string {
	if out.UploadID == "" {
		return "1(single put)"
	}
	return "multipart"
}

type countingReader struct {
	r io.Reader
	n atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func normalizePrefix(p string) string {
	p = strings.TrimLeft(strings.TrimSpace(p), "/")
	if p != "" && !strings.HasSuffix(p, "/") {
		p += "/"
	}
	return p
}

// objectKey is <prefix><mongoID>/<guid>/<name>. The guid segment keeps two
// attachments with the same filename on one email apart; the mongo id groups an
// email's files and lets them be found from the document.
func objectKey(prefix, mongoID, guid, fileName string) string {
	if mongoID == "" {
		mongoID = "unknown"
	}
	return prefix + mongoID + "/" + guid + "/" + sanitizeName(fileName)
}

// sanitizeName makes a filename safe as the last key segment: no path
// separators or control characters, bounded length, extension preserved.
func sanitizeName(name string) string {
	name = strings.Map(func(r rune) rune {
		switch {
		case r == '/' || r == '\\':
			return '_'
		case unicode.IsControl(r):
			return -1
		}
		return r
	}, name)
	name = strings.TrimSpace(strings.Trim(name, "."))
	if name == "" {
		return "unnamed_attachment"
	}
	if len(name) > maxNameLen {
		ext := path.Ext(name)
		if len(ext) > 20 {
			ext = ""
		}
		// Cut where a rune starts, so a multi-byte character is never split.
		cut := maxNameLen - len(ext)
		for cut > 0 && !utf8.RuneStart(name[cut]) {
			cut--
		}
		base := name[:cut]
		name = base + ext
	}
	return name
}

func contentType(name string) string {
	if t := mime.TypeByExtension(strings.ToLower(path.Ext(name))); t != "" {
		return t
	}
	return "application/octet-stream"
}

// fileGUID returns the id of one attachment: an RFC 9562 v8 UUID (made by our own rule).
func fileGUID(mongoID, part string) string {
	b := sha256.Sum256([]byte(mongoID + "\n" + part))
	b[6] = b[6]&0x0f | 0x80
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
