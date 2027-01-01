package main

import (
	"bytes"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	"github.com/emersion/go-imap/backend/memory"
)

// mailServer behaves like Gmail where it matters here: it takes time to answer, tells
// connected clients about new mail, and refuses logins above a mailbox's limit.
type mailServer struct {
	login, command time.Duration
	updates        chan backend.Update
	boxes          map[string]*account
}

type account struct {
	name  string
	limit int
	inbox backend.Mailbox
	mail  sync.RWMutex // the memory mailbox itself is not safe to change while it is read

	mu                  sync.Mutex
	open, most, refused int
}

func newMailServer(names []string, limit int, login, command time.Duration) *mailServer {
	s := &mailServer{login: login, command: command, updates: make(chan backend.Update, 1000), boxes: map[string]*account{}}
	for _, name := range names {
		user, err := memory.New().Login(nil, "username", "password")
		must(err)
		inbox, err := user.GetMailbox("INBOX")
		must(err)
		s.boxes[name] = &account{name: name, limit: limit, inbox: inbox}
	}
	return s
}

func (s *mailServer) Updates() <-chan backend.Update { return s.updates }

func (s *mailServer) Login(_ *imap.ConnInfo, name, _ string) (backend.User, error) {
	time.Sleep(s.login)
	a := s.boxes[name]
	if a == nil {
		return nil, errors.New("no such account")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.open >= a.limit {
		a.refused++
		return nil, errors.New("[ALERT] Too many simultaneous connections. (Failure)")
	}
	a.open++
	a.most = max(a.most, a.open)
	return &session{account: a, server: s}, nil
}

// deliver puts an email with one attachment into the mailbox and returns the attachment's MD5.
func (s *mailServer) deliver(to, messageID string, size int) string {
	file := make([]byte, size)
	_, _ = rand.Read(file)
	a := s.boxes[to]
	a.mail.Lock()
	must(a.inbox.CreateMessage(nil, time.Now(), bytes.NewBuffer(email(to, messageID, file))))
	status, err := a.inbox.Status([]imap.StatusItem{imap.StatusMessages})
	a.mail.Unlock()
	must(err)
	s.updates <- &backend.MailboxUpdate{Update: backend.NewUpdate(to, "INBOX"), MailboxStatus: status}
	sum := md5.Sum(file)
	return hex.EncodeToString(sum[:])
}

func email(to, messageID string, file []byte) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "From: sender@example.org\r\nTo: %s\r\nSubject: Load test\r\nDate: %s\r\nMessage-ID: %s\r\nMIME-Version: 1.0\r\n", to, time.Now().Format(time.RFC1123Z), messageID)
	b.WriteString("Content-Type: multipart/mixed; boundary=B\r\n\r\n--B\r\nContent-Type: text/plain\r\n\r\nPlease find the file attached.\r\n")
	b.WriteString("--B\r\nContent-Type: application/pdf; name=\"file.pdf\"\r\nContent-Disposition: attachment; filename=\"file.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\n")
	for text := base64.StdEncoding.EncodeToString(file); text != ""; {
		n := min(76, len(text))
		b.WriteString(text[:n] + "\r\n")
		text = text[n:]
	}
	b.WriteString("--B--\r\n")
	return []byte(b.String())
}

// session is one logged-in connection. It has only the inbox, and only for reading.
type session struct {
	backend.User // nil: whatever is not below is not used by our services
	account      *account
	server       *mailServer
	once         sync.Once
}

func (s *session) Username() string { return s.account.name }

func (s *session) Logout() error {
	s.once.Do(func() { s.account.mu.Lock(); s.account.open--; s.account.mu.Unlock() })
	return nil
}

func (s *session) GetMailbox(string) (backend.Mailbox, error) {
	time.Sleep(s.server.command)
	return &inbox{Mailbox: s.account.inbox, session: s}, nil
}

type inbox struct {
	backend.Mailbox
	session *session
}

func (i *inbox) Status(items []imap.StatusItem) (*imap.MailboxStatus, error) {
	i.session.account.mail.RLock()
	defer i.session.account.mail.RUnlock()
	return i.Mailbox.Status(items)
}

func (i *inbox) SearchMessages(uid bool, c *imap.SearchCriteria) ([]uint32, error) {
	time.Sleep(i.session.server.command)
	c.Since = time.Time{} // the memory mailbox leaves out mail of that day, real servers do not
	i.session.account.mail.RLock()
	defer i.session.account.mail.RUnlock()
	return i.Mailbox.SearchMessages(uid, c)
}

func (i *inbox) ListMessages(uid bool, set *imap.SeqSet, items []imap.FetchItem, out chan<- *imap.Message) error {
	defer close(out)
	time.Sleep(i.session.server.command)
	found := make(chan *imap.Message, 100)
	i.session.account.mail.RLock()
	err := i.Mailbox.ListMessages(uid, set, items, found) // our services ask for one email at a time
	i.session.account.mail.RUnlock()
	for m := range found {
		out <- m
	}
	return err
}
