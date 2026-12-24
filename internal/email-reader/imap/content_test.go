package imap

import (
	"encoding/base64"
	"testing"

	goimap "github.com/emersion/go-imap"
)

func leaf(mt, st, disp, enc string, size uint32, params map[string]string) *goimap.BodyStructure {
	return &goimap.BodyStructure{MIMEType: mt, MIMESubType: st, Disposition: disp, Encoding: enc, Size: size, Params: params,
		DispositionParams: map[string]string{}}
}

func TestAnalyzeStructure_ClassifiesLikeMailReader(t *testing.T) {
	att := leaf("application", "pdf", "attachment", "BASE64", 5000, map[string]string{"name": "a.pdf"})
	att.DispositionParams["filename"] = "a.pdf"
	bs := &goimap.BodyStructure{MIMEType: "multipart", MIMESubType: "mixed", Parts: []*goimap.BodyStructure{
		{MIMEType: "multipart", MIMESubType: "alternative", Parts: []*goimap.BodyStructure{
			leaf("text", "plain", "", "7bit", 40, map[string]string{"charset": "utf-8"}),
			leaf("text", "html", "", "quoted-printable", 90, map[string]string{"charset": "utf-8"}),
		}},
		att,
		leaf("image", "png", "inline", "base64", 300, nil),  // inline image: not an attachment
		leaf("application", "zip", "", "base64", 700, nil),  // no disposition, non-text: attachment
		leaf("text", "csv", "attachment", "7bit", 120, nil), // text with attachment disposition: attachment
		leaf("text", "calendar", "", "7bit", 60, nil),       // other text/*: neither body nor attachment
	}}

	info := analyzeStructure(bs)

	if len(info.Text) != 2 || info.Text[0].HTML || !info.Text[1].HTML {
		t.Fatalf("text parts = %+v", info.Text)
	}
	if got := info.Text[1].Path; len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("html path = %v, want [1 2]", got)
	}
	if info.Text[1].Encoding != "quoted-printable" {
		t.Errorf("encoding must be lower-cased, got %q", info.Text[1].Encoding)
	}

	if len(info.Attachments) != 3 {
		t.Fatalf("attachments = %d, want 3: %+v", len(info.Attachments), info.Attachments)
	}
	if a := info.Attachments[0]; a.FileName != "a.pdf" || a.Encoding != "base64" || a.Size != 5000 || a.Path[0] != 2 {
		t.Errorf("first attachment = %+v", a)
	}
	if got := info.attachmentBytes(); got != 5000+700+120 {
		t.Errorf("attachmentBytes = %d", got)
	}
}

func TestAnalyzeStructure_SinglePartAndNil(t *testing.T) {
	info := analyzeStructure(leaf("text", "plain", "", "7bit", 12, nil))
	if len(info.Text) != 1 || len(info.Text[0].Path) != 1 || info.Text[0].Path[0] != 1 {
		t.Fatalf("single-part message must expose part [1], got %+v", info.Text)
	}
	if got := analyzeStructure(nil); len(got.Text) != 1 {
		t.Fatalf("nil structure should fall back to one plain part, got %+v", got)
	}
}

func TestDecodeText(t *testing.T) {
	b64 := base64.StdEncoding.EncodeToString([]byte("héllo wörld, this is a longer body"))

	if got := decodeText([]byte(b64), textPart{Encoding: "base64"}, 1000); got != "héllo wörld, this is a longer body" {
		t.Errorf("base64: %q", got)
	}
	if got := decodeText([]byte("caf=C3=A9"), textPart{Encoding: "quoted-printable"}, 1000); got != "café" {
		t.Errorf("qp: %q", got)
	}
	// A body truncated mid-quantum (partial fetch) keeps what decoded cleanly.
	if got := decodeText([]byte(b64[:13]), textPart{Encoding: "base64"}, 1000); got == "" {
		t.Error("truncated base64 should still yield its decodable prefix")
	}
	// Cap applies to decoded bytes.
	if got := decodeText([]byte(b64), textPart{Encoding: "base64"}, 5); len(got) > 5 {
		t.Errorf("not capped: %d bytes", len(got))
	}
	// Non-UTF-8 charset is converted.
	if got := decodeText([]byte{0x63, 0x61, 0x66, 0xe9}, textPart{Encoding: "8bit", Charset: "iso-8859-1"}, 100); got != "café" {
		t.Errorf("latin-1: %q", got)
	}
}

func TestWireCap(t *testing.T) {
	if wireCap("base64", 3000) <= 4000 {
		t.Error("base64 inflates 4/3: cap must exceed the decoded limit's wire equivalent")
	}
	if wireCap("7bit", 1000) < 1000 {
		t.Error("cap below the decoded limit")
	}
}
