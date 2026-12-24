// Package imaptest runs go-imap's in-memory server for tests and builds MIME
// fixtures, so IMAP code can be exercised against a real protocol peer.
package imaptest

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend/memory"
	"github.com/emersion/go-imap/client"
	"github.com/emersion/go-imap/server"
)

// Server is a running in-memory IMAP server with user "username"/"password".
type Server struct {
	Addr string
	be   *memory.Backend
	srv  *server.Server
}

// Start launches the server on a free localhost port.
func Start(t *testing.T) *Server {
	t.Helper()
	be := memory.New()
	s := server.New(be)
	s.AllowInsecureAuth = true
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() { _ = s.Close() })
	return &Server{Addr: l.Addr().String(), be: be, srv: s}
}

// Append adds a raw RFC 5322 message to INBOX and returns its UID.
func (s *Server) Append(t *testing.T, raw []byte) uint32 {
	t.Helper()
	u, err := s.be.Login(nil, "username", "password")
	if err != nil {
		t.Fatal(err)
	}
	mb, err := u.GetMailbox("INBOX")
	if err != nil {
		t.Fatal(err)
	}
	if err := mb.CreateMessage(nil, time.Now(), bytes.NewBuffer(raw)); err != nil {
		t.Fatal(err)
	}
	st, err := mb.Status([]imap.StatusItem{imap.StatusUidNext})
	if err != nil {
		t.Fatal(err)
	}
	return st.UidNext - 1
}

// Client connects, logs in and selects INBOX read-only.
func (s *Server) Client(t *testing.T) *client.Client {
	t.Helper()
	c, err := client.Dial(s.Addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Logout() })
	if err := c.Login("username", "password"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Select("INBOX", true); err != nil {
		t.Fatal(err)
	}
	return c
}

// RandomBytes returns n random bytes.
func RandomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

// WrapBase64 encodes b the way a mail client does: 76-column lines, CRLF.
func WrapBase64(b []byte) string {
	enc := base64.StdEncoding.EncodeToString(b)
	var sb strings.Builder
	for len(enc) > 76 {
		sb.WriteString(enc[:76])
		sb.WriteString("\r\n")
		enc = enc[76:]
	}
	sb.WriteString(enc)
	return sb.String()
}

// MultipartMessage builds: multipart/mixed [ multipart/alternative [plain (QP),
// html (base64)], attachment (base64), inline image (base64) ].
func MultipartMessage(messageID, plain, html string, attachName string, attachment []byte) []byte {
	const outer, inner = "OUTER-BOUNDARY", "INNER-BOUNDARY"
	var b strings.Builder
	w := func(s string) { b.WriteString(s) }
	w("From: Sender <sender@example.org>\r\n")
	w("To: shared@example.org\r\n")
	w("Subject: Claim documents\r\n")
	w("Date: Wed, 11 May 2016 14:31:59 +0000\r\n")
	w("Message-ID: " + messageID + "\r\n")
	w("MIME-Version: 1.0\r\n")
	w(fmt.Sprintf("Content-Type: multipart/mixed; boundary=%s\r\n\r\n", outer))

	w("--" + outer + "\r\n")
	w(fmt.Sprintf("Content-Type: multipart/alternative; boundary=%s\r\n\r\n", inner))
	w("--" + inner + "\r\n")
	w("Content-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n")
	w(plain + "\r\n")
	w("--" + inner + "\r\n")
	w("Content-Type: text/html; charset=utf-8\r\nContent-Transfer-Encoding: base64\r\n\r\n")
	w(WrapBase64([]byte(html)) + "\r\n")
	w("--" + inner + "--\r\n")

	w("--" + outer + "\r\n")
	w(fmt.Sprintf("Content-Type: application/pdf; name=%q\r\n", attachName))
	w(fmt.Sprintf("Content-Disposition: attachment; filename=%q\r\n", attachName))
	w("Content-Transfer-Encoding: base64\r\n\r\n")
	w(WrapBase64(attachment) + "\r\n")

	w("--" + outer + "\r\n")
	w("Content-Type: image/png\r\nContent-Disposition: inline; filename=\"logo.png\"\r\n")
	w("Content-Transfer-Encoding: base64\r\n\r\n")
	w(WrapBase64([]byte("png-bytes")) + "\r\n")

	w("--" + outer + "--\r\n")
	return []byte(b.String())
}
