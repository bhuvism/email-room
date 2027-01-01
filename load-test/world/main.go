// The world around the two services, for a load test on one machine: a mail server, a file
// store, and a stand-in for the store workflow. It sends the mail, then checks that every
// email was saved once and every attachment stored unharmed. See load-test/README.md.
package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/emersion/go-imap/server"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const storeURL = "http://attachment-reader:8081/services/email-attachment/api/v1/emails/store"

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func setting(name string) int {
	n, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		log.Fatalf("%s: %v", name, err)
	}
	return n
}

func ms(name string) time.Duration { return time.Duration(setting(name)) * time.Millisecond }

// sent is one email and what became of it.
type sent struct {
	md5        string
	at, stored time.Time
}

type world struct {
	breaks breaks

	mu                       sync.Mutex
	emails                   map[string]*sent     // by Message-ID
	files                    map[string]bool      // keys in the bucket
	handedOn                 map[string]time.Time // by ID in MongoDB
	waiting                  int                  // emails waiting for a place in the workflow
	mostWaiting, failedCalls int
}

func main() {
	rate, seconds, mailboxes := setting("RATE"), setting("SECONDS"), setting("MAILBOXES")
	ctx := context.Background()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(os.Getenv("MONGO_URI")))
	must(err)
	db := client.Database(os.Getenv("MONGO_DB_NAME"))

	names := make([]string, mailboxes)
	for i := range names {
		names[i] = fmt.Sprintf("box%d@example.com", i+1)
	}
	must(addMailboxes(ctx, db, names, setting("CONNECTION_LIMIT")))
	mail := newMailServer(names, setting("CONNECTION_LIMIT"), ms("LOGIN_MS"), ms("COMMAND_MS"))
	w := &world{emails: map[string]*sent{}, files: map[string]bool{}, handedOn: map[string]time.Time{}}
	serveMail(mail, &w.breaks)
	go func() { must(http.ListenAndServe(":9000", w.fileStore(ms("UPLOAD_MS")))) }()
	http.Handle("/", w.workflow(db, setting("STORE_AT_ONCE")))
	http.Handle("/broken", &w.breaks)
	http.Handle("/back", &w.breaks)
	go func() { must(http.ListenAndServe(":80", nil)) }()

	for !everyMailboxWatched(mail) {
		time.Sleep(200 * time.Millisecond)
	}
	total := rate * seconds / 60
	log.Printf("sending %d emails, %d a minute, to %d mailbox(es)", total, rate, mailboxes)
	start := time.Now()
	for i := range total {
		time.Sleep(time.Until(start.Add(time.Duration(i) * time.Minute / time.Duration(rate))))
		id := fmt.Sprintf("<%d@load.test>", i)
		e := &sent{at: time.Now()}
		w.mu.Lock()
		w.emails[id] = e
		w.mu.Unlock()
		sum := mail.deliver(names[i%mailboxes], id, setting("FILE_KB")<<10)
		w.mu.Lock()
		e.md5 = sum
		w.mu.Unlock()
	}
	atEnd := w.unstored()
	for deadline := time.Now().Add(time.Duration(setting("CATCH_UP_SECONDS")) * time.Second); w.unstored() > 0 && time.Now().Before(deadline); {
		time.Sleep(200 * time.Millisecond)
	}
	if !w.report(ctx, db, mail, atEnd, rate) {
		os.Exit(1)
	}
}

func addMailboxes(ctx context.Context, db *mongo.Database, names []string, limit int) error {
	accounts := bson.A{}
	for i, name := range names {
		accounts = append(accounts, bson.M{
			"hospital_id": 1, "email_config_id": i + 1, "email_address": name, "email_password": "x",
			"email_provider": "gmail", "server_host": "imap.gmail.com", "integration_type": "IMAP", "connection_limit": limit,
		})
	}
	settings := db.Collection("application_configurations")
	if _, err := settings.UpdateOne(ctx, bson.M{"usage": "email_accounts"}, bson.M{"$set": bson.M{"configuration.accounts": accounts}}); err != nil {
		return err
	}
	_, err := settings.UpdateOne(ctx, bson.M{"usage": "imap_service"}, bson.M{"$set": bson.M{"configuration.push_to_downstream_queue": false}})
	return err
}

func serveMail(mail *mailServer, breaks *breaks) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(err)
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"imap.gmail.com"}, IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	must(err)
	l, err := tls.Listen("tcp", ":993", &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	must(err)
	s := server.New(mail)
	s.ErrorLog = log.New(io.Discard, "", 0)
	breaks.mail = s
	go func() { must(s.Serve(mailDoor{l, breaks})) }()
	// The services start once this file is there, and trust it.
	must(os.WriteFile(os.Getenv("CERTIFICATE"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644))
}

func everyMailboxWatched(mail *mailServer) bool {
	for _, a := range mail.boxes {
		a.mu.Lock()
		open := a.open
		a.mu.Unlock()
		if open == 0 {
			return false
		}
	}
	return true
}

// fileStore takes uploads like S3, whole or in parts.
func (w *world) fileStore(delay time.Duration) http.Handler {
	return http.HandlerFunc(func(res http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if w.breaks.now() == "storage" {
			http.Error(res, "", http.StatusServiceUnavailable)
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodHead:
			return
		case q.Has("uploads"):
			fmt.Fprint(res, `<InitiateMultipartUploadResult><UploadId>1</UploadId></InitiateMultipartUploadResult>`)
			return
		}
		time.Sleep(delay)
		res.Header().Set("ETag", `"x"`)
		if q.Has("partNumber") {
			return
		}
		if q.Has("uploadId") {
			fmt.Fprint(res, `<CompleteMultipartUploadResult><ETag>"x"</ETag></CompleteMultipartUploadResult>`)
		}
		w.mu.Lock()
		w.files[r.URL.Path] = true
		w.mu.Unlock()
	})
}

// workflow does what cloudflare/store-workflow.ts does: each email once, so many at a time,
// and again after a while if it failed.
func (w *world) workflow(db *mongo.Database, atOnce int) http.Handler {
	places := make(chan struct{}, atOnce)
	return http.HandlerFunc(func(res http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var in struct {
			MongoID string `json:"mongo_id"`
		}
		must(json.Unmarshal(body, &in))
		now := time.Now()
		w.mu.Lock()
		_, again := w.handedOn[in.MongoID]
		if !again {
			w.handedOn[in.MongoID] = now
			w.waiting++
			w.mostWaiting = max(w.mostWaiting, w.waiting)
		}
		w.mu.Unlock()
		res.WriteHeader(http.StatusAccepted)
		if again {
			return
		}
		go func() {
			places <- struct{}{}
			defer func() { <-places }()
			w.mu.Lock()
			w.waiting--
			w.mu.Unlock()
			for wait := 30 * time.Second; !store(body); wait *= 2 { // like PATIENT in cloudflare/workflow-steps.ts
				w.mu.Lock()
				w.failedCalls++
				w.mu.Unlock()
				time.Sleep(wait)
			}
			done := time.Now()
			var doc savedEmail
			must(db.Collection("emails").FindOne(context.Background(), bson.M{"mongo_id": in.MongoID}).Decode(&doc))
			w.mu.Lock()
			if e := w.emails[doc.Email.MessageID]; e != nil {
				e.stored = done
			}
			w.mu.Unlock()
		}()
	})
}

func store(body []byte) bool {
	res, err := http.Post(storeURL, "application/json", bytes.NewReader(body))
	if err != nil {
		return false
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode == http.StatusOK
}

func (w *world) unstored() (n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.emails {
		if e.stored.IsZero() {
			n++
		}
	}
	return n
}

type savedEmail struct {
	MongoID string `bson:"mongo_id"`
	Email   struct {
		MessageID string `bson:"message_id"`
	} `bson:"email"`
	Attachments []struct {
		Hash string `bson:"file_hash"`
	} `bson:"attachments"`
}

// report prints what happened and says whether the test passed.
func (w *world) report(ctx context.Context, db *mongo.Database, mail *mailServer, atEnd, rate int) bool {
	cursor, err := db.Collection("emails").Find(ctx, bson.M{"email.message_id": bson.M{"$regex": "@load.test>$"}})
	must(err)
	var docs []savedEmail
	must(cursor.All(ctx, &docs))

	w.mu.Lock()
	defer w.mu.Unlock()
	saved := map[string]int{}
	intact, damaged := 0, 0
	var toSaved, toStored []time.Duration
	for _, d := range docs {
		saved[d.Email.MessageID]++
		e := w.emails[d.Email.MessageID]
		if e == nil {
			continue
		}
		if at, ok := w.handedOn[d.MongoID]; ok {
			toSaved = append(toSaved, at.Sub(e.at))
		}
		switch {
		case len(d.Attachments) == 1 && d.Attachments[0].Hash == e.md5:
			intact++
		case len(d.Attachments) > 0 && d.Attachments[0].Hash != "":
			damaged++
		}
	}
	for _, e := range w.emails {
		if !e.stored.IsZero() {
			toStored = append(toStored, e.stored.Sub(e.at))
		}
	}
	most, refused := 0, 0
	for _, a := range mail.boxes {
		a.mu.Lock()
		most, refused = max(most, a.most), refused+a.refused
		a.mu.Unlock()
	}

	n := len(w.emails)
	type check struct {
		what string
		ok   bool
	}
	checks := []check{
		{"every email saved", len(saved) == n},
		{"none saved twice", len(docs) == len(saved)},
		{"every attachment stored in time for this report", intact+damaged == n},
		{"none damaged", damaged == 0},
		{"none stored twice", len(w.files) <= n},
		{"no login refused", refused == 0},
	}
	brokeAt, backAt := w.breaks.times()
	if brokeAt.IsZero() {
		checks = append(checks,
			check{"keeps up: at most 10 s of mail left when sending ended", atEnd <= max(rate/6, 5)},
			check{"95% saved within 90 s", within(toSaved, n, 90*time.Second)},
			check{"95% stored within 3 min", within(toStored, n, 3*time.Minute)},
		)
	}
	fmt.Printf("emails: sent %d, saved %d; attachments: intact %d, damaged %d, still to store %d\n", n, len(saved), intact, damaged, n-intact-damaged)
	fmt.Printf("sent to saved:   %s\n", spread(toSaved))
	fmt.Printf("sent to stored:  %s\n", spread(toStored))
	fmt.Printf("not stored yet when sending ended: %d; most waiting for a workflow place: %d; failed store calls: %d\n", atEnd, w.mostWaiting, w.failedCalls)
	if !brokeAt.IsZero() {
		late := w.caughtUp(backAt)
		fmt.Printf("broken for %.0f s; all mail sent until then was stored %.0f s after it was back\n", backAt.Sub(brokeAt).Seconds(), late.Seconds())
		checks = append(checks, check{"caught up within 5 min", !backAt.IsZero() && late <= 5*time.Minute})
	}
	fmt.Printf("connections: most in one mailbox %d, refused %d\n", most, refused)
	passed := true
	for _, c := range checks {
		if !c.ok {
			passed = false
			fmt.Println("FAILED:", c.what)
		}
	}
	if passed {
		fmt.Println("PASSED")
	}
	return passed
}

// caughtUp is how long after that moment the last email sent before it was stored.
// Emails that were not stored at all have a check of their own.
func (w *world) caughtUp(back time.Time) (late time.Duration) {
	for _, e := range w.emails {
		if e.at.Before(back) && !e.stored.IsZero() {
			late = max(late, e.stored.Sub(back))
		}
	}
	return late
}

func within(d []time.Duration, of int, limit time.Duration) bool {
	n := 0
	for _, t := range d {
		if t <= limit {
			n++
		}
	}
	return n*100 >= of*95
}

func spread(d []time.Duration) string {
	if len(d) == 0 {
		return "none"
	}
	slices.Sort(d)
	at := func(p int) float64 { return d[(len(d)-1)*p/100].Seconds() }
	return fmt.Sprintf("half %.1f s, 95%% %.1f s, slowest %.1f s", at(50), at(95), at(100))
}
