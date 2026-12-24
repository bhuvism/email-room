// Package sqstest records what a Publisher sends, without a real queue.
package sqstest

import (
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"emailroom/internal/shared/sqspublisher"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// Queue is a stand-in for SQS that keeps the message bodies it receives.
type Queue struct {
	mu     sync.Mutex
	bodies []string
}

// New returns a Queue and a Publisher that sends to it.
func New(t *testing.T) (*Queue, *sqspublisher.Publisher) {
	t.Helper()
	q := &Queue{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct{ MessageBody string }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		q.mu.Lock()
		q.bodies = append(q.bodies, in.MessageBody)
		q.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		fmt.Fprintf(w, `{"MessageId":"1","MD5OfMessageBody":"%x"}`, md5.Sum([]byte(in.MessageBody)))
	}))
	t.Cleanup(srv.Close)
	client := sqs.New(sqs.Options{
		Region:       "ap-south-1",
		BaseEndpoint: aws.String(srv.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})
	return q, sqspublisher.New(client, srv.URL+"/000000000000/test")
}

// Bodies returns the messages received so far.
func (q *Queue) Bodies() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string(nil), q.bodies...)
}
