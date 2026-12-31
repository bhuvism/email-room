package api

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"

	"github.com/gin-gonic/gin"
)

type fake struct {
	storeErr, saveErr error
	saved             string
}

func (f *fake) Store(_ context.Context, msg *models.SQSEmailMessage) ([]models.AttachmentInfo, error) {
	if f.storeErr != nil || len(msg.Attachments) == 0 {
		return nil, f.storeErr
	}
	return []models.AttachmentInfo{{FileGUID: "g1", S3Bucket: "b", S3Key: "k"}}, nil
}
func (f *fake) SendsOn() bool { return true }
func (f *fake) SaveResult(_ context.Context, mongoID, file string, result []byte, failure string) error {
	f.saved = fmt.Sprintf("%s %s %s %s", mongoID, file, result, failure)
	return f.saveErr
}
func (f *fake) MarkProcessingFailed(_ context.Context, mongoID, reason string) error {
	f.saved = mongoID + " " + reason
	return nil
}

func TestEmailRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name, path, body string
		f                fake
		status           int
		answer, saved    string
	}{
		{"stored", "store", `{"mongo_id":"m1","attachments":[{"path":[2]}]}`, fake{}, 200, `{"files":[{"id":"g1","bucket":"b","key":"k"}],"send_on":true}`, ""},
		{"nothing to store", "store", `{"mongo_id":"m1"}`, fake{}, 200, `{"files":[],"send_on":true}`, ""},
		{"no email named", "store", `{}`, fake{}, 400, `{"error":"bad_request"}`, ""},
		{"email gone", "store", `{"mongo_id":"m1"}`, fake{storeErr: fmt.Errorf("get: %w", mongostore.ErrEmailDocumentNotFound)}, 404, `{"error":"email_not_found"}`, ""},
		{"mail server down", "store", `{"mongo_id":"m1"}`, fake{storeErr: errors.New("password is hunter2")}, 500, `{"error":"failed"}`, ""},
		{"result", "result", `{"mongo_id":"m1","file_id":"g1","result":{"pageCount":2}}`, fake{}, 204, "", `m1 g1 {"pageCount":2} `},
		{"unreadable file", "result", `{"mongo_id":"m1","file_id":"g1","error":"unreadable"}`, fake{}, 204, "", "m1 g1  unreadable"},
		{"neither", "result", `{"mongo_id":"m1","file_id":"g1"}`, fake{}, 400, `{"error":"bad_request"}`, ""},
		{"both", "result", `{"mongo_id":"m1","file_id":"g1","result":{},"error":"x"}`, fake{}, 400, `{"error":"bad_request"}`, ""},
		{"given up", "failed", `{"mongo_id":"m1","reason":"why"}`, fake{}, 204, "", "m1 why"},
	}
	for _, c := range cases {
		router := gin.New()
		emailRoutes(router.Group("/"), &c.f, &c.f)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("POST", "/emails/"+c.path, strings.NewReader(c.body)))
		if w.Code != c.status || w.Body.String() != c.answer || c.f.saved != c.saved {
			t.Errorf("%s: HTTP %d %s, saved %q", c.name, w.Code, w.Body, c.f.saved)
		}
	}
}
