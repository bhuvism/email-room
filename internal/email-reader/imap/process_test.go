package imap

import (
	"strings"
	"testing"

	"emailroom/internal/testutil/imaptest"
)

// The point of change 01: the body fetch must return the text parts decoded,
// describe the attachment from BODYSTRUCTURE, and never pull attachment bytes.
func TestFetchMessage_NarrowFetch(t *testing.T) {
	srv := imaptest.Start(t)
	attachment := imaptest.RandomBytes(300 << 10)
	uid := srv.Append(t, imaptest.MultipartMessage(
		"<claim-1@example.org>",
		"Your OTP is =E2=82=B9 123456", // QP: "₹ 123456"
		"<p>Hello <b>world</b></p>",
		"discharge.pdf", attachment))
	c := srv.Client(t)

	w := &Worker{email: "shared@example.org", maxBodyBytes: 1 << 20}
	msg, info, texts, err := w.fetchMessage(c, uid)
	if err != nil {
		t.Fatal(err)
	}
	if msg == nil || msg.Envelope == nil {
		t.Fatal("no envelope")
	}
	if got := msg.Envelope.MessageId; got != "<claim-1@example.org>" {
		t.Errorf("Message-ID = %q", got)
	}

	if len(info.Attachments) != 1 {
		t.Fatalf("attachments = %d, want 1 (the inline image must not count)", len(info.Attachments))
	}
	a := info.Attachments[0]
	if a.FileName != "discharge.pdf" || a.Encoding != "base64" || len(a.Path) != 1 || a.Path[0] != 2 {
		t.Errorf("attachment part = %+v", a)
	}
	if a.Size < int64(len(attachment)) {
		t.Errorf("wire size %d smaller than the decoded attachment %d", a.Size, len(attachment))
	}
	if info.attachmentBytes() != a.Size {
		t.Errorf("attachmentBytes = %d", info.attachmentBytes())
	}

	var plain, html string
	for _, tx := range texts {
		if tx.part.HTML {
			html = tx.text
		} else {
			plain = tx.text
		}
	}
	if !strings.Contains(plain, "₹ 123456") {
		t.Errorf("plain body not QP-decoded: %q", plain)
	}
	if html != "<p>Hello <b>world</b></p>" {
		t.Errorf("html body not base64-decoded: %q", html)
	}
	if len(texts) != 2 {
		t.Errorf("fetched %d text parts, want 2", len(texts))
	}
}

func TestFetchMessage_BodyCapTruncates(t *testing.T) {
	srv := imaptest.Start(t)
	big := strings.Repeat("A", 50_000)
	uid := srv.Append(t, imaptest.MultipartMessage("<big@x>", big, "<p>x</p>", "a.bin", []byte("zz")))
	c := srv.Client(t)

	w := &Worker{email: "shared@example.org", maxBodyBytes: 1000}
	_, _, texts, err := w.fetchMessage(c, uid)
	if err != nil {
		t.Fatal(err)
	}
	for _, tx := range texts {
		if len(tx.text) > 1000 {
			t.Errorf("part %v is %d bytes, cap is 1000", tx.part.Path, len(tx.text))
		}
	}
}

func TestFetchMessage_MissingUIDIsNotAnError(t *testing.T) {
	srv := imaptest.Start(t)
	c := srv.Client(t)
	w := &Worker{email: "x", maxBodyBytes: 1000}
	msg, _, _, err := w.fetchMessage(c, 4242)
	if err != nil || msg != nil {
		t.Fatalf("expunged UID should yield (nil, nil), got msg=%v err=%v", msg, err)
	}
}

func TestJoinCapped(t *testing.T) {
	if got := joinCapped([]string{"ab", "cd"}, 100); got != "ab\ncd" {
		t.Errorf("got %q", got)
	}
	if got := joinCapped([]string{strings.Repeat("é", 10)}, 5); len(got) > 8 {
		t.Errorf("not truncated: %d bytes", len(got))
	}
}
