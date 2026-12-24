package imap

import (
	"bytes"
	"context"
	"crypto/md5"
	"io"
	"testing"

	"emailroom/internal/shared/constants"
	"emailroom/internal/testutil/imaptest"

	goimap "github.com/emersion/go-imap"
)

// A 9MB attachment is ~12MB on the wire: three ranged fetches of 4MB. The
// stream must reassemble, decode and hash identically to the original bytes.
func TestPartReader_StreamsLargePartInChunks(t *testing.T) {
	srv := imaptest.Start(t)
	original := imaptest.RandomBytes(9 << 20)
	uid := srv.Append(t, imaptest.MultipartMessage("<a@x>", "hello", "<b>hi</b>", "scan.pdf", original))
	c := srv.Client(t)

	// Find the attachment's part path and wire size the way email-reader does.
	seq := new(goimap.SeqSet)
	seq.AddNum(uid)
	ch := make(chan *goimap.Message, 1)
	if err := c.UidFetch(seq, []goimap.FetchItem{goimap.FetchBodyStructure}, ch); err != nil {
		t.Fatal(err)
	}
	msg := <-ch
	var path []int
	var size int64
	msg.BodyStructure.Walk(func(p []int, bs *goimap.BodyStructure) bool {
		if bs.MIMEType == "application" {
			path, size = append([]int(nil), p...), int64(bs.Size)
		}
		return true
	})
	if path == nil {
		t.Fatal("attachment part not found")
	}
	if size <= 2*constants.FetchChunkBytes {
		t.Fatalf("fixture too small to exercise chunking: %d", size)
	}

	pr := &partReader{ctx: context.Background(), c: c, uid: uid, path: path, size: size}
	got, err := io.ReadAll(transferDecoder("base64", pr))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, original) {
		t.Fatalf("decoded stream differs from original (got %d bytes, want %d, md5 %x vs %x)",
			len(got), len(original), md5.Sum(got), md5.Sum(original))
	}
	if pr.err != nil {
		t.Fatalf("unexpected fetch error: %v", pr.err)
	}
}

func TestPartReader_ContextCancelledIsFetchError(t *testing.T) {
	srv := imaptest.Start(t)
	uid := srv.Append(t, imaptest.MultipartMessage("<a@x>", "p", "h", "a.pdf", imaptest.RandomBytes(1000)))
	c := srv.Client(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pr := &partReader{ctx: ctx, c: c, uid: uid, path: []int{2}, size: 1368}
	if _, err := io.ReadAll(pr); err == nil {
		t.Fatal("expected an error from a cancelled context")
	}
	if pr.err == nil {
		t.Fatal("cancellation must be recorded as a fetch error so StreamParts aborts and SQS retries")
	}
}

func TestFetchTimeout_ScalesWithSize(t *testing.T) {
	small := FetchTimeout(100 << 10)
	large := FetchTimeout(137 << 20)
	if small < 30*1e9 || small > 31*1e9 {
		t.Fatalf("small transfer should get ~the fixed allowance, got %v", small)
	}
	if large <= 90*1e9 {
		t.Fatalf("a 137MB transfer must outlast the old fixed 90s ceiling, got %v", large)
	}
}
