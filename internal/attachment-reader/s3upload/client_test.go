package s3upload

import (
	"bytes"
	"context"
	"crypto/md5"
	"io"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestObjectKey(t *testing.T) {
	got := objectKey("attachments/", "abc123", "guid-1", "Claim Form.pdf")
	if got != "attachments/abc123/guid-1/Claim Form.pdf" {
		t.Errorf("key = %q", got)
	}
	if objectKey("", "", "g", "a.txt") != "unknown/g/a.txt" {
		t.Error("empty mongo id must not produce an empty key segment")
	}
}

func TestSanitizeName(t *testing.T) {
	cases := map[string]string{
		"a/b\\c.pdf":       "a_b_c.pdf",
		"../../etc/passwd": "_.._etc_passwd",
		"":                 "unnamed_attachment",
		"   ":              "unnamed_attachment",
		"..":               "unnamed_attachment",
		"ok\x00\x1f.pdf":   "ok.pdf",
		"résumé 日本語.docx":  "résumé 日本語.docx",
	}
	for in, want := range cases {
		if got := sanitizeName(in); got != want {
			t.Errorf("sanitizeName(%q) = %q, want %q", in, got, want)
		}
	}
	long := strings.Repeat("日", 200) + ".pdf"
	got := sanitizeName(long)
	if len(got) > maxNameLen || !strings.HasSuffix(got, ".pdf") {
		t.Errorf("long name: len=%d suffix ok=%v", len(got), strings.HasSuffix(got, ".pdf"))
	}
	if !strings.Contains(got, "日") || strings.ContainsRune(got, '\uFFFD') {
		t.Errorf("multi-byte rune cut in half: %q", got)
	}
}

func TestNormalizePrefix(t *testing.T) {
	for in, want := range map[string]string{"": "", "attachments": "attachments/", "/a/b/": "a/b/", " x ": "x/"} {
		if got := normalizePrefix(in); got != want {
			t.Errorf("normalizePrefix(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFileGUID(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	id := fileGUID("m1", "2.1")
	if !re.MatchString(id) || id != fileGUID("m1", "2.1") {
		t.Errorf("id %q must be a UUID and stay the same", id)
	}
	if id == fileGUID("m1", "2.2") || id == fileGUID("m2", "2.1") {
		t.Error("another attachment or email needs another id")
	}
}

func TestContentType(t *testing.T) {
	if contentType("x.PDF") != "application/pdf" || contentType("noext") != "application/octet-stream" {
		t.Error("content types wrong")
	}
}

// Integration test against LocalStack (or real S3): set S3_TEST_ENDPOINT, e.g.
// http://localhost:4566, and S3_TEST_BUCKET.
func TestUploadIntegration(t *testing.T) {
	endpoint, bucket := os.Getenv("S3_TEST_ENDPOINT"), os.Getenv("S3_TEST_BUCKET")
	if endpoint == "" || bucket == "" {
		t.Skip("S3_TEST_ENDPOINT / S3_TEST_BUCKET not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	api := s3.New(s3.Options{
		Region:       "ap-south-1",
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})
	c := New(api, Config{Bucket: bucket, Prefix: "attachments"})
	if err := c.Check(ctx); err != nil {
		t.Fatalf("bucket check: %v", err)
	}

	// 20MiB of unknown length forces a multipart upload (3 parts at 8MiB).
	data := make([]byte, 20<<20)
	for i := range data {
		data[i] = byte(i * 7)
	}
	res, err := c.Upload(ctx, Request{MongoID: "m1", FileName: "big scan.pdf", Size: -1}, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if res.Bytes != int64(len(data)) {
		t.Errorf("bytes = %d", res.Bytes)
	}
	get, err := api.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(res.Key)})
	if err != nil {
		t.Fatal(err)
	}
	defer get.Body.Close()
	got, _ := io.ReadAll(get.Body)
	if md5.Sum(got) != md5.Sum(data) {
		t.Fatal("stored object differs from source")
	}
	if aws.ToString(get.ContentType) != "application/pdf" || get.Metadata["mongo-id"] != "m1" {
		t.Errorf("content-type=%q metadata=%v", aws.ToString(get.ContentType), get.Metadata)
	}

	// Small object: single PUT.
	small, err := c.Upload(ctx, Request{MongoID: "m1", FileName: "n.txt", Size: 5}, strings.NewReader("hello"))
	if err != nil || small.Bytes != 5 {
		t.Fatalf("small: %v %+v", err, small)
	}

	// A failing source must fail the upload and leave no object behind.
	_, err = c.Upload(ctx, Request{MongoID: "m2", FileName: "bad.bin", Size: -1}, io.MultiReader(strings.NewReader("abc"), errReader{}))
	if err == nil {
		t.Fatal("source error must fail the upload")
	}
	list, _ := api.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("attachments/m2/")})
	if len(list.Contents) != 0 {
		t.Errorf("failed upload left %d object(s)", len(list.Contents))
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
