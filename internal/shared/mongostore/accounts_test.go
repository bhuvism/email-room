package mongostore

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"emailroom/internal/shared/constants"

	"emailroom/internal/shared/models"

	"go.mongodb.org/mongo-driver/bson"
)

// Integration test: set MONGO_TEST_URI (e.g. mongodb://localhost:27017) to run.
func TestGetEmailAccounts(t *testing.T) {
	uri := os.Getenv("MONGO_TEST_URI")
	if uri == "" {
		t.Skip("MONGO_TEST_URI not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s, err := New(ctx, uri, "emailroom_test_accounts", Light())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	col := s.db.Collection(constants.MongoCollectionAppCfg)
	_ = col.Drop(ctx)
	defer col.Drop(ctx)

	if _, err := s.GetEmailAccounts(ctx); !errors.Is(err, ErrEmailAccountsNotFound) {
		t.Fatalf("no doc: err = %v, want not found (must never look like an empty list)", err)
	}

	doc := bson.M{
		"usage": constants.AppCfgUsageEmailAccounts, "isactive": false, "other": "ignored",
		"configuration": bson.M{"accounts": bson.A{
			bson.M{"hospital_id": 1, "email_config_id": 10, "email_address": "a@gmail.com", "email_password": "pw-a",
				"email_provider": "", "server_host": "imap.gmail.com", "integration_type": "IMAP", "connection_limit": 5,
				"access_token": "tok", "access_token_expires_at": 3000},
			bson.M{"hospital_id": 2, "email_config_id": 20, "email_address": "off@x.com", "is_active": false},
			bson.M{"hospital_id": 3, "email_config_id": 30}, // no address: skipped
			bson.M{"hospital_id": 4, "email_config_id": 40, "email_address": "o@x.com", "email_provider": "outlook", "integration_type": "GraphAPI"},
		}},
	}
	if _, err := col.InsertOne(ctx, doc); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetEmailAccounts(ctx); !errors.Is(err, ErrEmailAccountsInactive) {
		t.Fatalf("inactive doc: err = %v", err)
	}

	if _, err := col.UpdateOne(ctx, bson.M{"usage": constants.AppCfgUsageEmailAccounts}, bson.M{"$set": bson.M{"isactive": true}}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetEmailAccounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d accounts, want 2 (inactive and address-less entries dropped): %+v", len(got), got)
	}
	a := got[0]
	if a.EmailAddress != "a@gmail.com" || a.EmailPassword != "pw-a" || a.HospitalID != 1 || a.EmailConfigurationID != 10 ||
		a.EmailProvider != "gmail" || a.ConnectionLimit != 5 || a.AccessToken != "tok" || a.AccessTokenExpiresAt != 3000 {
		t.Errorf("mapping wrong: %+v", a)
	}
	if got[1].EmailProvider != "outlook" || got[1].IntegrationType != "GraphAPI" {
		t.Errorf("second: %+v", got[1])
	}
}

// Integration test for dedup + the partial unique index (same env var).
func TestSaveEmailMetadataDedupAndIndexes(t *testing.T) {
	uri := os.Getenv("MONGO_TEST_URI")
	if uri == "" {
		t.Skip("MONGO_TEST_URI not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s, err := New(ctx, uri, "emailroom_test_dedup") // full options: builds indexes
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	col := s.db.Collection(constants.MongoCollectionEmails)
	_ = col.Drop(ctx)
	defer col.Drop(ctx)
	if err := s.ensureIndexes(ctx); err != nil {
		t.Fatalf("ensureIndexes: %v", err)
	}

	mk := func(uid, msgID, acct string) *models.EmailDocument {
		return &models.EmailDocument{MongoID: uid + msgID + acct, Email: models.EmailInfo{UID: uid, MessageID: msgID, Account: acct}}
	}
	save := func(d *models.EmailDocument) bool {
		ok, err := s.SaveEmailMetadata(ctx, d)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	if !save(mk("1", "<m1>", "a")) {
		t.Fatal("first insert should insert")
	}
	if save(mk("1", "<m1>", "a")) {
		t.Fatal("replay of the same UID must dedup")
	}
	if save(mk("99", "<m1>", "a")) {
		t.Fatal("same Message-ID under a new UID (forward/UID reassignment) must dedup")
	}
	if !save(mk("1", "<m1>", "b")) {
		t.Fatal("same message in a different mailbox is a different email")
	}
	// Documents without a Message-ID (Graph) must not collide on null.
	if !save(mk("g1", "", "a")) || !save(mk("g2", "", "a")) {
		t.Fatal("empty Message-ID must be excluded from the partial index")
	}
	if save(mk("g1", "", "a")) {
		t.Fatal("empty Message-ID falls back to uid+account dedup")
	}
}
