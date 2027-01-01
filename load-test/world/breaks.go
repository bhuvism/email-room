package main

import (
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/emersion/go-imap/server"
)

// breaks is the failure in the middle of a test, if there is one. run.sh causes it and says
// so here; the mail server and the file store are ours, so they then refuse by themselves.
type breaks struct {
	mu         sync.Mutex
	what       string // "" = nothing is broken now
	at, backAt time.Time
	mail       *server.Server
}

func (b *breaks) now() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.what
}

func (b *breaks) times() (at, back time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.at, b.backAt
}

// ServeHTTP takes /broken?what=mail and /back.
func (b *breaks) ServeHTTP(_ http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.URL.Path == "/back" {
		log.Printf("%s is back", b.what)
		b.what, b.backAt = "", time.Now()
		return
	}
	b.what, b.at = r.URL.Query().Get("what"), time.Now()
	log.Printf("%s breaks", b.what)
	if b.what == "mail" {
		b.mail.ForEachConn(func(c server.Conn) { go c.Close() })
	}
}

// mailDoor lets nobody in while the mail server is broken.
type mailDoor struct {
	net.Listener
	breaks *breaks
}

func (d mailDoor) Accept() (net.Conn, error) {
	for {
		c, err := d.Listener.Accept()
		if err != nil || d.breaks.now() != "mail" {
			return c, err
		}
		_ = c.Close()
	}
}
