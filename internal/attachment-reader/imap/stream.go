package imap

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"log"
	"mime/quotedprintable"

	"emailroom/internal/shared/constants"
	"emailroom/internal/shared/models"

	goimap "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/client"
)

// StreamParts fetches exactly the listed attachment parts of one message and
// hands each, transfer-decoded, to fn as an io.Reader — nothing is buffered
// beyond one FetchChunkBytes window.
//
// go-imap materialises every literal in memory, so a single BODY[2] of a 100MB
// attachment would cost ~137MB. Instead each part is read as a series of
// ranged fetches, BODY.PEEK[path]<off.len>, so peak memory is one chunk
// (plus the decoder's small buffers) regardless of attachment size.
//
// Any failure to read or to store a part is returned, so that the whole email is tried
// again. Only a part whose content cannot be decoded is skipped: it would be the same
// next time, and must not hold up the others.
func StreamParts(
	ctx context.Context,
	provider, email string,
	uid uint32,
	authenticate Auth,
	parts []models.SQSAttachmentPart,
	fn func(part models.SQSAttachmentPart, r io.Reader) error,
) error {
	if len(parts) == 0 {
		return nil
	}

	var wire int64
	for _, p := range parts {
		wire += p.Size
	}
	ctx, cancel := context.WithTimeout(ctx, FetchTimeout(wire))
	defer cancel()

	c, err := openSession(provider, email, uid, authenticate)
	if err != nil {
		return err
	}
	defer func() { _ = c.Logout() }()

	return streamParts(ctx, c, email, uid, parts, fn)
}

func streamParts(
	ctx context.Context,
	c *client.Client,
	email string,
	uid uint32,
	parts []models.SQSAttachmentPart,
	fn func(part models.SQSAttachmentPart, r io.Reader) error,
) error {
	for _, part := range parts {
		pr := &partReader{ctx: ctx, c: c, uid: uid, path: part.Path, size: part.Size}
		dec := &errReader{r: transferDecoder(part.Encoding, pr)}

		log.Printf("[fetcher:%s] UID %d: streaming part %v %q (%d wire bytes)", email, uid, part.Path, part.FileName, part.Size)
		if err := fn(part, dec); err != nil {
			if pr.err != nil {
				return fmt.Errorf("fetch part %v of UID %d: %w", part.Path, uid, pr.err)
			}
			if ctx.Err() != nil {
				return fmt.Errorf("fetch part %v of UID %d: %w", part.Path, uid, ctx.Err())
			}
			if dec.err == nil {
				return fmt.Errorf("store part %v of UID %d: %w", part.Path, uid, err)
			}
			log.Printf("[fetcher:%s] UID %d: part %v has broken content, skipping: %v", email, uid, part.Path, dec.err)
		}
	}
	return nil
}

// errReader remembers that reading failed, which tells it apart from a failed upload.
type errReader struct {
	r   io.Reader
	err error
}

func (e *errReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && err != io.EOF {
		e.err = err
	}
	return n, err
}

// transferDecoder undoes the Content-Transfer-Encoding. The base64 decoder
// ignores the CRLFs between lines.
func transferDecoder(encoding string, r io.Reader) io.Reader {
	switch encoding {
	case "base64":
		return base64.NewDecoder(base64.StdEncoding, r)
	case "quoted-printable":
		return quotedprintable.NewReader(r)
	default: // 7bit, 8bit, binary
		return r
	}
}

// partReader reads one MIME part as consecutive ranged fetches.
type partReader struct {
	ctx  context.Context
	c    *client.Client
	uid  uint32
	path []int
	size int64 // wire size from BODYSTRUCTURE

	off int64
	cur io.Reader // current chunk's literal; read directly, not copied
	err error     // first IMAP/deadline failure, as opposed to a downstream error
}

func (r *partReader) Read(p []byte) (int, error) {
	for {
		if r.cur != nil {
			n, err := r.cur.Read(p)
			if err == io.EOF {
				r.cur = nil
				if n > 0 {
					return n, nil
				}
				continue
			}
			return n, err
		}
		if r.err != nil {
			return 0, r.err
		}
		if r.off >= r.size {
			return 0, io.EOF
		}
		if err := r.ctx.Err(); err != nil {
			r.err = err
			return 0, err
		}
		if err := r.fetchChunk(); err != nil {
			r.err = err
			return 0, err
		}
		if r.cur == nil {
			return 0, io.EOF // server returned nothing: part is shorter than declared
		}
	}
}

func (r *partReader) fetchChunk() error {
	n := r.size - r.off
	if n > constants.FetchChunkBytes {
		n = constants.FetchChunkBytes
	}
	section := &goimap.BodySectionName{
		BodyPartName: goimap.BodyPartName{Path: r.path},
		Peek:         true,
		Partial:      []int{int(r.off), int(n)},
	}
	seq := new(goimap.SeqSet)
	seq.AddNum(r.uid)

	ch := make(chan *goimap.Message, 1)
	done := make(chan error, 1)
	go func() { done <- r.c.UidFetch(seq, []goimap.FetchItem{section.FetchItem()}, ch) }()
	var msg *goimap.Message
	for m := range ch {
		msg = m
	}
	if err := <-done; err != nil {
		return fmt.Errorf("ranged fetch %v<%d.%d>: %w", r.path, r.off, n, err)
	}
	if msg == nil {
		return fmt.Errorf("message UID %d not found", r.uid)
	}
	lit := msg.GetBody(section)
	if lit == nil {
		return fmt.Errorf("no body section %v<%d.%d> for UID %d", r.path, r.off, n, r.uid)
	}
	if lit.Len() == 0 {
		r.cur = nil
		r.off = r.size // nothing more to read
		return nil
	}
	r.off += int64(lit.Len())
	r.cur = lit
	return nil
}
