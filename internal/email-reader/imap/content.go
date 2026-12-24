package imap

import (
	"bytes"
	"encoding/base64"
	"io"
	"mime/quotedprintable"
	"strings"

	"emailroom/internal/shared/models"

	goimap "github.com/emersion/go-imap"
	"github.com/emersion/go-message/charset"
)

// textPart is a body part worth downloading: a text/plain or text/html part
// that is displayed inline rather than attached.
type textPart struct {
	Path     []int
	HTML     bool
	Encoding string // Content-Transfer-Encoding
	Charset  string
	Size     uint32 // wire size
}

// structureInfo is everything we need from BODYSTRUCTURE: which parts to
// download for the body, and which parts are attachments (never downloaded
// here — only counted and described for attachment-reader).
type structureInfo struct {
	Text        []textPart
	Attachments []models.SQSAttachmentPart
}

func (s structureInfo) attachmentBytes() int64 {
	var n int64
	for _, a := range s.Attachments {
		n += a.Size
	}
	return n
}

// analyzeStructure classifies every leaf part using the same rule as
// go-message's mail.Reader (so counts match what the full-message parser used
// to produce): a part is inline if its disposition is "inline", or it is
// text/* with no "attachment" disposition; everything else is an attachment.
func analyzeStructure(bs *goimap.BodyStructure) structureInfo {
	var info structureInfo
	if bs == nil {
		// Server gave no structure: assume a single plain-text body.
		info.Text = []textPart{{Path: []int{1}, Encoding: "7bit"}}
		return info
	}

	bs.Walk(func(path []int, part *goimap.BodyStructure) bool {
		if len(part.Parts) > 0 {
			return true // multipart container: visit children
		}
		mt := strings.ToLower(part.MIMEType)
		st := strings.ToLower(part.MIMESubType)
		disp := strings.ToLower(part.Disposition)
		inline := disp == "inline" || (disp != "attachment" && mt == "text")

		switch {
		case !inline:
			name, _ := part.Filename()
			info.Attachments = append(info.Attachments, models.SQSAttachmentPart{
				Path:     append([]int(nil), path...),
				FileName: name,
				Size:     int64(part.Size),
				Encoding: strings.ToLower(part.Encoding),
			})
		case mt == "text" && (st == "html" || st == "plain") && part.Size > 0:
			info.Text = append(info.Text, textPart{
				Path:     append([]int(nil), path...),
				HTML:     st == "html",
				Encoding: strings.ToLower(part.Encoding),
				Charset:  part.Params["charset"],
				Size:     part.Size,
			})
		}
		return false
	})
	return info
}

// wireCap is how many wire bytes to request for a part so that, after
// transfer-decoding, up to maxBytes of text survive. Base64 inflates by 4/3.
func wireCap(encoding string, maxBytes int) int {
	if encoding == "base64" {
		return maxBytes/3*4 + 1024
	}
	return maxBytes + 1024
}

// decodeText undoes the transfer encoding and charset of a (possibly
// truncated) text part and returns at most maxBytes of UTF-8. A truncated
// base64/QP stream is not an error: whatever decoded cleanly is kept.
func decodeText(raw []byte, tp textPart, maxBytes int) string {
	var r io.Reader = bytes.NewReader(raw)
	switch tp.Encoding {
	case "base64":
		r = base64.NewDecoder(base64.StdEncoding, r)
	case "quoted-printable":
		r = quotedprintable.NewReader(r)
	}
	if tp.Charset != "" {
		if cr, err := charset.Reader(tp.Charset, r); err == nil {
			r = cr
		}
	}
	data, _ := io.ReadAll(io.LimitReader(r, int64(maxBytes)))
	return sanitizeUTF8(string(data))
}
