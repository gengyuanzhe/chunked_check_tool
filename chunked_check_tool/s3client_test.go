package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestFakeS3ListPage(t *testing.T) {
	f := &FakeS3{
		Objects: []ObjectInfo{
			{Key: "a", ETag: "0123456789abcdef0123456789abcdef"},
			{Key: "b", ETag: "0123456789abcdef0123456789abcdef-2"},
		},
		CommonPrefixes: []string{"sub/"},
		NextMarker:     "tok-b",
	}
	objs, prefixes, next, err := f.ListPage(context.Background(), "p", "", true, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 2 || objs[1].Key != "b" {
		t.Errorf("objs = %v", objs)
	}
	if len(prefixes) != 1 || prefixes[0] != "sub/" {
		t.Errorf("prefixes = %v", prefixes)
	}
	if next != "tok-b" {
		t.Errorf("next = %q", next)
	}
}

func TestFakeS3RangeGet(t *testing.T) {
	f := &FakeS3{Body: []byte("1000;chunk-signature=abcdef")}
	body, err := f.RangeGet(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "1000;chunk-signature=abcdef" {
		t.Errorf("body = %q", body)
	}
}

func TestFakeS3ListError(t *testing.T) {
	f := &FakeS3{Err: errors.New("boom")}
	_, _, _, err := f.ListPage(context.Background(), "", "", false, 100)
	if err == nil || err.Error() != "boom" {
		t.Errorf("err = %v", err)
	}
}

// TestFakeS3FailNextRetry exercises the FailNext hook: the first call
// returns an error and clears the hook; the second call succeeds. FailNext
// is just a switch that makes exactly the next call fail.
func TestFakeS3FailNextRetry(t *testing.T) {
	f := &FakeS3{
		Objects:    []ObjectInfo{{Key: "k", ETag: "0123456789abcdef0123456789abcdef"}},
		NextMarker: "tok",
		FailNext:   errors.New("connection refused"),
	}
	_, _, _, err := f.ListPage(context.Background(), "p", "", false, 100)
	if err == nil || err.Error() != "connection refused" {
		t.Errorf("first call err = %v", err)
	}
	objs, _, next, err := f.ListPage(context.Background(), "p", "", false, 100)
	if err != nil {
		t.Fatalf("second call err = %v", err)
	}
	if len(objs) != 1 || objs[0].Key != "k" {
		t.Errorf("objs = %v", objs)
	}
	if next != "tok" {
		t.Errorf("next = %q", next)
	}
	if f.Calls != 2 {
		t.Errorf("calls = %d want 2", f.Calls)
	}
}

func TestTrimETagQuotes(t *testing.T) {
	cases := []struct{ in, want string }{
		{`"0123456789abcdef0123456789abcdef"`, "0123456789abcdef0123456789abcdef"},
		{`"abc-2"`, "abc-2"},
		{`abc`, "abc"},
		{`""`, ""},
		{`"`, "\""},
		{`"abc`, `"abc`},
	}
	for _, c := range cases {
		if got := trimETagQuotes(c.in); got != c.want {
			t.Errorf("trimETagQuotes(%q)=%q want %q", c.in, got, c.want)
		}
	}
}

// TestListPagePopulatesOwnerID verifies S3Client.ListPage extracts Owner.ID
// from the LIST response's types.Object into ObjectInfo.
// OwnerID drives per-owner output partitioning, so a missing or wrong OwnerID
// would route writes to the wrong subfolder. A ListObjects (V1) response
// carries the owner on its own; there is no request switch to get it.
func TestListPagePopulatesOwnerID(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents: []types.Object{
				{Key: aws.String("a"), ETag: aws.String(`"0123456789abcdef0123456789abcdef"`), Owner: &types.Owner{ID: aws.String("owner-1234")}},
				{Key: aws.String("b"), ETag: aws.String(`"abc-2"`), Owner: &types.Owner{ID: aws.String("owner-5678")}},
				{Key: aws.String("c"), ETag: aws.String(`"def-3"`)}, // no owner → empty OwnerID
			},
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: &Config{}}
	objs, _, _, err := c.ListPage(context.Background(), "p", "", false, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 3 {
		t.Fatalf("got %d objs, want 3", len(objs))
	}
	want := []string{"owner-1234", "owner-5678", ""}
	for i, w := range want {
		if objs[i].OwnerID != w {
			t.Errorf("objs[%d].OwnerID = %q, want %q", i, objs[i].OwnerID, w)
		}
	}
}

// TestS3ClientReturnsAFailedRequestAsItCame — a worker stays on its node for
// the whole run, so a failed request is returned to the caller as it came
// instead of being retried. The first LIST answers 507 (a 5xx the aws SDK's
// standard retryer does not internally retry, so exactly one request reaches
// the node) and the ones after would succeed — they must never happen.
func TestS3ClientReturnsAFailedRequestAsItCame(t *testing.T) {
	var listCalls int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt64(&listCalls, 1) == 1 {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(507)
			w.Write([]byte(`<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`))
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>bkt</Name><Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>
<Contents><Key>k1</Key><LastModified>2026-09-13T00:00:00.000Z</LastModified><ETag>"0123456789abcdef0123456789abcdef"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>`))
	}))
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")
	client, err := NewAWSClient(host, "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "bkt", NewStats(), &Config{})
	_, _, _, err = c.ListPage(context.Background(), "p", "", false, 100)
	if err == nil {
		t.Fatal("a failed request was retried: the worker must stay on its node and return the error")
	}
	if got := atomic.LoadInt64(&listCalls); got != 1 {
		t.Errorf("the node saw %d LIST requests, want 1", got)
	}
}

// TestS3ClientReturnsAFailedUploadRequestAsItCame is the same pin for the
// functions that send the other kinds of request: the relay's ranged GET,
// the create of a multipart upload and the archive's PUT. Each sends its
// request once: when the node answers 507 the error is returned and nothing
// is retried, although a retry would have been served.
func TestS3ClientReturnsAFailedUploadRequestAsItCame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(path, []byte("mybucket|k|2|0|5242880\n"), 0644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		call   func(ctx context.Context, c *S3Client) error
		isMine func(r *http.Request) bool
	}{
		{"relay GET", func(ctx context.Context, c *S3Client) error {
			rc, err := c.DownloadRange(ctx, "k", 0, 4)
			if err == nil {
				rc.Close()
			}
			return err
		}, func(r *http.Request) bool { return r.Method == "GET" && r.URL.Path == "/bkt/k" }},
		{"create multipart upload", func(ctx context.Context, c *S3Client) error {
			_, err := c.CreateMultipart(ctx, "dst", "k", UploadMeta{})
			return err
		}, func(r *http.Request) bool { return r.Method == "POST" && r.URL.Query().Has("uploads") }},
		{"archive PUT", func(ctx context.Context, c *S3Client) error {
			_, err := c.PutObjectLocal(ctx, "dst", ".backup_lists/list.txt", path)
			return err
		}, func(r *http.Request) bool { return r.Method == "PUT" && !r.URL.Query().Has("partNumber") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mine int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// Drain the body, so that the client can finish writing its request.
				io.Copy(io.Discard, r.Body)
				if !tc.isMine(r) {
					w.WriteHeader(404)
					return
				}
				if atomic.AddInt64(&mine, 1) == 1 {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(507)
					w.Write([]byte(`<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`))
					return
				}
				w.Header().Set("ETag", `"0123456789abcdef0123456789abcdef"`)
				w.WriteHeader(200)
			}))
			t.Cleanup(srv.Close)
			client, err := NewAWSClient(strings.TrimPrefix(srv.URL, "http://"), "ak", "sk", false, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			c := NewS3Client(client, "bkt", NewStats(), &Config{})
			if err := tc.call(context.Background(), c); err == nil {
				t.Fatal("a failed request was retried: the worker must stay on its node and return the error")
			}
			if got := atomic.LoadInt64(&mine); got != 1 {
				t.Errorf("the node saw %d requests of this kind, want 1", got)
			}
		})
	}
}

// --- HeadObject / CopyObject / PutObject (backup-mode S3 ops) ---

// newOpsTestClient builds an S3Client bound to an httptest server that
// speaks just enough S3 for HeadObject/GetObject/PutObject. The aws client
// pins UsePathStyle, so the handler sees /<bucket>/<key> on the wire.
func newOpsTestClient(t *testing.T, h http.HandlerFunc) *S3Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")
	client, err := NewAWSClient(host, "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatalf("NewAWSClient: %v", err)
	}
	return NewS3Client(client, "srcbucket", NewStats(), &Config{SigV4SignContentHeaders: true})
}

func TestS3ClientHeadObject(t *testing.T) {
	var gotPath string
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("ETag", `"0123456789abcdef0123456789abcdef"`)
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", "1048576")
		w.WriteHeader(200)
	})
	head, err := c.HeadObject(context.Background(), "k1")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/srcbucket/k1" {
		t.Errorf("HEAD path = %q, want /srcbucket/k1", gotPath)
	}
	if head.ETag != "0123456789abcdef0123456789abcdef" {
		t.Errorf("etag = %q, want quotes stripped", head.ETag)
	}
	if head.Size != 1048576 {
		t.Errorf("size = %d, want 1048576", head.Size)
	}
}

func TestS3ClientHeadObjectMultipartETag(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"abc-3"`)
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", "9437184")
		w.WriteHeader(200)
	})
	head, err := c.HeadObject(context.Background(), "k1")
	if err != nil {
		t.Fatal(err)
	}
	if head.ETag != "abc-3" {
		t.Errorf("etag = %q, want abc-3", head.ETag)
	}
}

func TestS3ClientHeadObjectNotFound(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
	})
	_, err := c.HeadObject(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error for 404 HEAD")
	}
	if extractHTTPStatusCode(err) != 404 {
		t.Errorf("status = %d, want 404", extractHTTPStatusCode(err))
	}
}

// TestS3ClientHeadObjectReturnsTheContentHeaders — besides the ETag and the
// size, a HEAD answer carries the content headers, the user metadata and the
// tag count of the object. Expires is kept as the raw string.
func TestS3ClientHeadObjectReturnsTheContentHeaders(t *testing.T) {
	// answer returns a client whose node answers every HEAD with the
	// headers below, x-amz-tagging-count only when tagCount is set.
	answer := func(tagCount bool) *S3Client {
		return newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("ETag", `"0123456789abcdef0123456789abcdef"`)
			h.Set("Content-Length", "11")
			h.Set("Content-Type", "image/jpeg")
			h.Set("Cache-Control", "max-age=3600")
			h.Set("Content-Disposition", `attachment; filename="a.jpg"`)
			h.Set("Content-Encoding", "x-test")
			h.Set("Content-Language", "zh-CN")
			h.Set("Expires", "Wed, 21 Oct 2026 07:28:00 GMT")
			h.Set("x-amz-website-redirect-location", "/index.html")
			h.Set("x-amz-meta-batch", "20261220")
			if tagCount {
				h.Set("x-amz-tagging-count", "2")
			}
			w.WriteHeader(200)
		})
	}

	t.Run("all headers", func(t *testing.T) {
		head, err := answer(true).HeadObject(context.Background(), "k1")
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range []struct {
			name      string
			got, want string
		}{
			{"ETag", head.ETag, "0123456789abcdef0123456789abcdef"},
			{"ContentType", head.ContentType, "image/jpeg"},
			{"CacheControl", head.CacheControl, "max-age=3600"},
			{"ContentDisposition", head.ContentDisposition, `attachment; filename="a.jpg"`},
			{"ContentEncoding", head.ContentEncoding, "x-test"},
			{"ContentLanguage", head.ContentLanguage, "zh-CN"},
			{"Expires", head.Expires, "Wed, 21 Oct 2026 07:28:00 GMT"},
			{"WebsiteRedirectLocation", head.WebsiteRedirectLocation, "/index.html"},
		} {
			if f.got != f.want {
				t.Errorf("%s = %q, want %q", f.name, f.got, f.want)
			}
		}
		if head.Size != 11 {
			t.Errorf("Size = %d, want 11", head.Size)
		}
		if len(head.Metadata) != 1 || head.Metadata["batch"] != "20261220" {
			t.Errorf("Metadata = %v, want map[batch:20261220]", head.Metadata)
		}
		if head.TagCount == nil || *head.TagCount != 2 {
			t.Errorf("TagCount = %v, want 2", head.TagCount)
		}
	})

	t.Run("without x-amz-tagging-count", func(t *testing.T) {
		head, err := answer(false).HeadObject(context.Background(), "k1")
		if err != nil {
			t.Fatal(err)
		}
		if head.TagCount != nil {
			t.Errorf("TagCount = %d, want nil: the answer has no x-amz-tagging-count", *head.TagCount)
		}
	})

	t.Run("Expires is not an HTTP date", func(t *testing.T) {
		c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("ETag", `"0123456789abcdef0123456789abcdef"`)
			h.Set("Content-Length", "11")
			h.Set("Expires", "0")
			w.WriteHeader(200)
		})
		head, err := c.HeadObject(context.Background(), "k1")
		if err != nil {
			t.Fatal(err)
		}
		if head.Expires != "0" {
			t.Errorf("Expires = %q, want the header's value 0: it is kept as it is, not parsed as a date", head.Expires)
		}
	})
}

// TestS3ClientDownloadRange — a streaming ranged GET used by backup relay.
func TestS3ClientDownloadRange(t *testing.T) {
	var gotRange string
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotRange = r.Header.Get("Range")
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.WriteHeader(206)
		w.Write([]byte("0123456789abcdef"))
	})
	rc, err := c.DownloadRange(context.Background(), "k1", 5, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	body, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if gotRange != "bytes=5-20" {
		t.Errorf("Range header = %q, want bytes=5-20", gotRange)
	}
	if string(body) != "0123456789abcdef" {
		t.Errorf("body = %q", body)
	}
}

func TestS3ClientDownloadRangeError(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
	})
	_, err := c.DownloadRange(context.Background(), "missing", 0, 10)
	if err == nil {
		t.Fatal("expected error for 404 GET")
	}
}

// TestS3ClientDownloadRangeHeadRangeQuirk — regression for a self-built S3
// that answers HEAD+Range with Content-Length: 0. The old implementation
// forced minio-go's lazy GetObject to issue its request via Object.Stat(),
// which sends a HEAD carrying our Range header; such a server made Stat
// report Size=0 without an error, the first Read returned io.EOF, and every
// relay upload failed with "http: ContentLength=N with Body length 0".
// DownloadRange now uses the eager Core.GetObject (ranged GET only, no HEAD
// at all), so the quirk cannot bite.
func TestS3ClientDownloadRangeHeadRangeQuirk(t *testing.T) {
	headWithRange := 0
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "HEAD":
			if r.Header.Get("Range") != "" {
				headWithRange++
				w.Header().Set("Content-Range", "bytes 5-20/21")
				w.Header().Set("Content-Length", "0")
				w.WriteHeader(206)
				return
			}
			w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
			w.Header().Set("Content-Length", "21")
			w.WriteHeader(200)
		case "GET":
			w.Header().Set("Content-Range", "bytes 5-20/21")
			w.Header().Set("Content-Length", "16")
			w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
			w.WriteHeader(206)
			w.Write([]byte("0123456789abcdef"))
		default:
			w.WriteHeader(400)
		}
	})
	rc, err := c.DownloadRange(context.Background(), "k1", 5, 16)
	if err != nil {
		t.Fatalf("DownloadRange: %v", err)
	}
	defer rc.Close()
	body, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "0123456789abcdef" {
		t.Errorf("body = %q, want the full 16-byte range", body)
	}
	if headWithRange != 0 {
		t.Errorf("HEAD+Range requests sent = %d, want 0 (DownloadRange must not probe via HEAD)", headWithRange)
	}
}

// TestS3ClientDownloadRangeContentLengthMismatch — the 206 response's
// Content-Length must match the requested range length. A disagreement
// fails fast with an actionable error instead of surfacing later as the
// streaming signer's cryptic "http: ContentLength=N with Body length M".
func TestS3ClientDownloadRangeContentLengthMismatch(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 5-20/21")
		w.Header().Set("Content-Length", "8")
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.WriteHeader(206)
		w.Write([]byte("01234567"))
	})
	_, err := c.DownloadRange(context.Background(), "k1", 5, 16)
	if err == nil {
		t.Fatal("expected error for Content-Length mismatch")
	}
	msg := err.Error()
	if !strings.Contains(msg, "8") || !strings.Contains(msg, "16") {
		t.Errorf("error %q should report both the response Content-Length (8) and the requested length (16)", msg)
	}
}

func TestS3ClientPutObjectLocal(t *testing.T) {
	var gotPath string
	var gotContentEncoding string
	var gotBody bytes.Buffer
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotContentEncoding = r.Header.Get("Content-Encoding")
		io.Copy(&gotBody, r.Body)
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(200)
	})
	content := "mybucket|k1\nmybucket|k2|1|0\n"
	path := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	etag, err := c.PutObjectLocal(context.Background(), "dstbucket", ".backup_lists/list.txt", path)
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/dstbucket/.backup_lists/list.txt" {
		t.Errorf("path = %q, want /dstbucket/.backup_lists/list.txt", gotPath)
	}
	// A seekable file body is signed with a full payload hash and arrives
	// raw; only non-seekable streams go out aws-chunked framed. The stub
	// keeps the conditional so it stays correct under either wire form.
	var body string
	if gotContentEncoding == "aws-chunked" {
		body = decodeAwsChunked(gotBody.Bytes())
	} else {
		body = gotBody.String()
	}
	if body != content {
		t.Errorf("body = %q, want %q", body, content)
	}
	if etag != "d41d8cd98f00b204e9800998ecf8427e" {
		t.Errorf("etag = %q, want server-returned etag quotes stripped", etag)
	}
}

func TestS3ClientPutObjectLocalError(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(403)
	})
	path := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(path, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutObjectLocal(context.Background(), "dstbucket", "k", path); err == nil {
		t.Fatal("expected error for 403 put")
	}
}

// decodeAwsChunked strips the streaming-chunked framing that minio-go's
// SigV4 signer wraps around PUT bodies:
//
//	<hex-size>;chunk-signature=<64hex>\r\n<content>\r\n...0;chunk-signature=...\r\n\r\n
//
// A real S3 server decodes this transparently; the test fake must do it
// itself to see the plain content.
func decodeAwsChunked(b []byte) string {
	var out bytes.Buffer
	for len(b) > 0 {
		i := bytes.IndexByte(b, '\n')
		if i < 0 {
			break
		}
		header := string(b[:i])
		b = b[i+1:]
		semi := strings.IndexByte(header, ';')
		if semi < 0 {
			continue
		}
		n, err := strconv.ParseUint(header[:semi], 16, 64)
		if err != nil || n == 0 {
			break
		}
		if int64(len(b)) < int64(n)+2 {
			break // truncated
		}
		out.Write(b[:n])
		b = b[n+2:] // content + trailing \r\n
	}
	return out.String()
}

func TestS3ClientPutObjectError(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(403)
	})
	_, err := c.PutObjectStream(context.Background(), "dstbucket", "k", strings.NewReader("x"), 1, UploadMeta{})
	if err == nil {
		t.Fatal("expected error for 403 put")
	}
}

// TestS3ClientPutObjectStreamLargeBodySinglePUT — a body larger than
// 16MiB must still upload as a single PUT. minio-go auto-split PutObject
// into multipart past its 16MiB part size, making the destination ETag
// md5-of-part-md5s-N and failing the regular-object relay's ETag
// verification against the source's plain MD5 for every >16MiB object;
// the aws SDK's PutObject never auto-splits, and this test pins that so
// a future SDK change cannot silently reintroduce the relay breakage.
func TestS3ClientPutObjectStreamLargeBodySinglePUT(t *testing.T) {
	multipartRequests := 0
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Has("uploads") || q.Has("uploadId") || q.Has("partNumber") {
			multipartRequests++
		}
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(200)
	})
	// 17MiB: just over the 16MiB part size where minio-go used to split.
	body := make([]byte, 17*1024*1024)
	etag, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", bytes.NewReader(body), int64(len(body)), UploadMeta{})
	if err != nil {
		t.Fatalf("PutObjectStream: %v", err)
	}
	if etag != "d41d8cd98f00b204e9800998ecf8427e" {
		t.Errorf("etag = %q, want quotes stripped", etag)
	}
	if multipartRequests != 0 {
		t.Errorf("multipart requests = %d, want 0 (single PUT expected for a 17MiB regular relay)", multipartRequests)
	}
}

// testUploadMeta is the UploadMeta the two upload tests send: every field
// set, with an Expires that is not an HTTP date, a non-ASCII metadata value
// and an empty one.
func testUploadMeta() UploadMeta {
	return UploadMeta{
		ContentType:             "image/jpeg",
		CacheControl:            "max-age=3600",
		ContentDisposition:      `attachment; filename="a.jpg"`,
		ContentEncoding:         "x-test",
		ContentLanguage:         "zh-CN",
		Expires:                 "0",
		WebsiteRedirectLocation: "/index.html",
		Metadata:                map[string]string{"batch": "20261220", "note": "备份 2026", "empty": ""},
		Tagging:                 "env=prod&owner=team-a",
	}
}

// requireContentHeaders fails the test unless the request carries the content
// headers, the metadata and the tags of testUploadMeta as they are, and none
// of what an upload must not carry: access permissions, a checksum, a
// trailer, aws-chunked framing.
func requireContentHeaders(t *testing.T, got http.Header) {
	t.Helper()
	requireContentHeaderValues(t, got)
	if !signedHeader(got.Get("Authorization"), "expires") {
		t.Error("expires is not among the signed headers: it must be on the request before the request is signed")
	}
}

// requireContentHeaderValues is requireContentHeaders without the look at
// the signature.
func requireContentHeaderValues(t *testing.T, got http.Header) {
	t.Helper()
	for name, want := range map[string]string{
		"Content-Type":                    "image/jpeg",
		"Cache-Control":                   "max-age=3600",
		"Content-Disposition":             `attachment; filename="a.jpg"`,
		"Content-Encoding":                "x-test",
		"Content-Language":                "zh-CN",
		"Expires":                         "0",
		"X-Amz-Website-Redirect-Location": "/index.html",
		"X-Amz-Meta-Batch":                "20261220",
		"X-Amz-Meta-Note":                 "备份 2026",
		"X-Amz-Tagging":                   "env=prod&owner=team-a",
	} {
		if value := got.Get(name); value != want {
			t.Errorf("%s = %q, want %q", name, value, want)
		}
	}
	if _, ok := got["X-Amz-Meta-Empty"]; !ok {
		t.Error("the request has no x-amz-meta-empty header, want one with an empty value")
	}
	for _, name := range []string{"X-Amz-Acl", "X-Amz-Grant-Read", "X-Amz-Grant-Full-Control", "X-Amz-Checksum-Crc32", "X-Amz-Trailer"} {
		if _, ok := got[name]; ok {
			t.Errorf("the request carries %s: %q", name, got.Get(name))
		}
	}
	if got.Get("Content-Encoding") == "aws-chunked" {
		t.Error("the request is aws-chunked framed")
	}
}

// signedHeader reports whether the Authorization header of a SigV4 request
// names header among the headers it signed.
func signedHeader(authorization, header string) bool {
	_, rest, ok := strings.Cut(authorization, "SignedHeaders=")
	if !ok {
		return false
	}
	list, _, _ := strings.Cut(rest, ",")
	return slices.Contains(strings.Split(list, ";"), header)
}

// TestS3ClientPutObjectStreamSendsTheContentHeadersAndTags — the relay's PUT
// carries what UploadMeta holds, each as it is given; the body still goes out
// raw under UNSIGNED-PAYLOAD.
func TestS3ClientPutObjectStreamSendsTheContentHeadersAndTags(t *testing.T) {
	var got http.Header
	var gotBody []byte
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(200)
	})
	if _, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("raw bytes"), 9, testUploadMeta()); err != nil {
		t.Fatal(err)
	}
	requireContentHeaders(t, got)
	if got.Get("X-Amz-Content-Sha256") != "UNSIGNED-PAYLOAD" {
		t.Errorf("x-amz-content-sha256 = %q, want UNSIGNED-PAYLOAD", got.Get("X-Amz-Content-Sha256"))
	}
	if string(gotBody) != "raw bytes" {
		t.Errorf("body = %q, want the raw bytes", gotBody)
	}
}

// TestS3ClientCreateMultipartSendsTheContentHeadersAndTags — a multipart
// backup carries the same on the request that creates the upload.
func TestS3ClientCreateMultipartSendsTheContentHeadersAndTags(t *testing.T) {
	var got http.Header
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><UploadId>uid-1</UploadId></InitiateMultipartUploadResult>`)
	})
	if _, err := c.CreateMultipart(context.Background(), "dstbucket", "k1", testUploadMeta()); err != nil {
		t.Fatal(err)
	}
	requireContentHeaders(t, got)
}

// aclAnswer is an access-permissions answer as a storage writes it: an XML
// declaration, newlines and indentation, a comment and a namespace of its
// own. Everything in it has to survive the round trip through the client.
const aclAnswer = `<?xml version="1.0" encoding="UTF-8"?>
<!-- written by the storage -->
<AccessControlPolicy xmlns="http://obs.myclouds.com/doc/2015-06-30/">
  <Owner>
    <ID>owner-id</ID>
    <DisplayName>owner</DisplayName>
  </Owner>
  <AccessControlList>
    <Grant>
      <Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser">
        <ID>owner-id</ID>
      </Grantee>
      <Permission>FULL_CONTROL</Permission>
    </Grant>
  </AccessControlList>
</AccessControlPolicy>
`

// TestS3ClientGetObjectTaggingReturnsTheTagsInOrder — the tags come back in
// the order the answer lists them.
func TestS3ClientGetObjectTaggingReturnsTheTagsInOrder(t *testing.T) {
	var gotPath string
	var gotTagging bool
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotTagging = r.URL.Path, r.URL.Query().Has("tagging")
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag><Tag><Key>owner</Key><Value>team a</Value></Tag></TagSet></Tagging>`)
	})
	tags, err := c.GetObjectTagging(context.Background(), "k1")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/srcbucket/k1" || !gotTagging {
		t.Errorf("request = %s (tagging subresource: %v), want /srcbucket/k1?tagging", gotPath, gotTagging)
	}
	want := []Tag{{Key: "env", Value: "prod"}, {Key: "owner", Value: "team a"}}
	if !slices.Equal(tags, want) {
		t.Errorf("tags = %v, want %v", tags, want)
	}
}

// TestS3ClientGetObjectACLReturnsTheAnswerBytes — the access permissions come
// back as the answer's body, byte for byte, next to the policy the SDK parsed
// from it.
func TestS3ClientGetObjectACLReturnsTheAnswerBytes(t *testing.T) {
	var gotMethod, gotPath string
	var gotACL bool
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath, gotACL = r.Method, r.URL.Path, r.URL.Query().Has("acl")
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, aclAnswer)
	})
	acl, policy, err := c.GetObjectACL(context.Background(), "k1")
	if err != nil {
		t.Fatal(err)
	}
	if gotMethod != "GET" || gotPath != "/srcbucket/k1" || !gotACL {
		t.Errorf("request = %s %s (acl subresource: %v), want GET /srcbucket/k1?acl", gotMethod, gotPath, gotACL)
	}
	if !bytes.Equal(acl, []byte(aclAnswer)) {
		t.Errorf("acl = %q, want the answer's bytes %q", acl, aclAnswer)
	}
	// The parsed policy is what the read-back compares when two answers'
	// bytes differ.
	if policy == nil || policy.Owner == nil || aws.ToString(policy.Owner.ID) != "owner-id" {
		t.Fatalf("parsed owner = %+v, want the answer's owner-id", policy)
	}
	if len(policy.Grants) != 1 || policy.Grants[0].Grantee == nil || aws.ToString(policy.Grants[0].Grantee.ID) != "owner-id" || policy.Grants[0].Permission != types.PermissionFullControl {
		t.Errorf("parsed grants = %+v, want one FULL_CONTROL grant to owner-id", policy.Grants)
	}
}

// TestS3ClientGetObjectACLRejectedByTheParserKeepsTheStatus — a 2xx answer
// whose XML the SDK's parser rejects is an error that carries the answer's
// status: the node answered, so it must not read as a node fault, and no
// bytes come back.
func TestS3ClientGetObjectACLRejectedByTheParserKeepsTheStatus(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.Header().Set("x-amz-request-id", "req-1")
		w.WriteHeader(200)
		fmt.Fprint(w, `<AccessControlPolicy><Owner>`) // never closed
	})
	acl, _, err := c.GetObjectACL(context.Background(), "k1")
	if err == nil {
		t.Fatal("an answer the parser rejects must be an error")
	}
	if acl != nil {
		t.Errorf("acl = %q, want no bytes", acl)
	}
	if got := extractHTTPStatusCode(err); got != 200 {
		t.Errorf("status = %d, want 200: the node answered", got)
	}
	if got := extractRequestID(err); got != "req-1" {
		t.Errorf("request id = %q, want req-1", got)
	}
	if verdict, verr := verdictFromErr(err); verdict != nodeAnswered || verr != nil {
		t.Errorf("verdictFromErr = %v, %v, want nodeAnswered, nil", verdict, verr)
	}
}

// TestS3ClientPutObjectACLSendsTheGivenBytes — the request body is the bytes
// the caller gave, unchanged.
func TestS3ClientPutObjectACLSendsTheGivenBytes(t *testing.T) {
	var gotMethod, gotPath, gotContentType string
	var gotACL bool
	var gotBody []byte
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath, gotACL = r.Method, r.URL.Path, r.URL.Query().Has("acl")
		gotContentType = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(200)
	})
	if err := c.PutObjectACL(context.Background(), "dstbucket", "k1", []byte(aclAnswer)); err != nil {
		t.Fatal(err)
	}
	if gotMethod != "PUT" || gotPath != "/dstbucket/k1" || !gotACL {
		t.Errorf("request = %s %s (acl subresource: %v), want PUT /dstbucket/k1?acl", gotMethod, gotPath, gotACL)
	}
	if gotContentType != "application/xml" {
		t.Errorf("Content-Type = %q, want application/xml", gotContentType)
	}
	if !bytes.Equal(gotBody, []byte(aclAnswer)) {
		t.Errorf("body = %q, want the given bytes %q", gotBody, aclAnswer)
	}
}

// TestS3ClientUploadWithoutMetadataSendsWhatItSentBefore — UploadMeta{}
// leaves the relay's PUT as it was: besides the headers the SDK adds on its
// own, only content-length, the default content type, UNSIGNED-PAYLOAD and
// the date are on the wire.
func TestS3ClientUploadWithoutMetadataSendsWhatItSentBefore(t *testing.T) {
	var got http.Header
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(200)
	})
	if _, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("x"), 1, UploadMeta{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Accept-Encoding", "Amz-Sdk-Invocation-Id", "Amz-Sdk-Request", "Authorization", "User-Agent"} {
		got.Del(name)
	}
	for name, want := range map[string]string{
		"Content-Length":       "1",
		"Content-Type":         "application/octet-stream",
		"X-Amz-Content-Sha256": "UNSIGNED-PAYLOAD",
	} {
		if value := got.Get(name); value != want {
			t.Errorf("%s = %q, want %q", name, value, want)
		}
	}
	if got.Get("X-Amz-Date") == "" {
		t.Error("the request has no x-amz-date")
	}
	for name := range got {
		switch name {
		case "Content-Length", "Content-Type", "X-Amz-Content-Sha256", "X-Amz-Date":
		default:
			t.Errorf("the request carries %s: %q", name, got.Get(name))
		}
	}
}

// TestS3ClientMultipartFlow — Create/UploadPart/Complete/Abort against a
// scripted fake server, asserting the wire format of each call.
func TestS3ClientMultipartFlow(t *testing.T) {
	var gotCompleteBody string
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == "POST" && q.Has("uploads"):
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>dstbucket</Bucket><Key>k</Key><UploadId>uid-1</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == "PUT" && q.Get("uploadId") == "uid-1":
			io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"part-etag"`)
			w.WriteHeader(200)
		case r.Method == "POST" && q.Get("uploadId") == "uid-1":
			b, _ := io.ReadAll(r.Body)
			// POST bodies are signed (not streaming-chunked) — plain XML.
			gotCompleteBody = string(b)
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>dstbucket</Bucket><Key>k</Key><ETag>"mp-etag-2"</ETag></CompleteMultipartUploadResult>`)
		case r.Method == "DELETE" && q.Get("uploadId") != "":
			w.WriteHeader(204)
		default:
			w.WriteHeader(400)
		}
	})

	uploadID, err := c.CreateMultipart(context.Background(), "dstbucket", "k", UploadMeta{})
	if err != nil {
		t.Fatal(err)
	}
	if uploadID != "uid-1" {
		t.Fatalf("uploadID = %q, want uid-1", uploadID)
	}

	etag1, err := c.UploadPart(context.Background(), "dstbucket", "k", uploadID, 1, strings.NewReader("part-one"), 8)
	if err != nil {
		t.Fatal(err)
	}
	if etag1 != "part-etag" {
		t.Errorf("part etag = %q, want part-etag", etag1)
	}

	gotETag, err := c.CompleteMultipart(context.Background(), "dstbucket", "k", uploadID, []UploadedPart{{PartNumber: 1, ETag: etag1}})
	if err != nil {
		t.Fatal(err)
	}
	if gotETag != "mp-etag-2" {
		t.Errorf("complete etag = %q, want mp-etag-2", gotETag)
	}
	// The complete request body must list the uploaded parts.
	if !strings.Contains(gotCompleteBody, "<PartNumber>1</PartNumber>") || !strings.Contains(gotCompleteBody, "<ETag>part-etag</ETag>") {
		t.Errorf("complete body = %q, want part 1 with etag", gotCompleteBody)
	}

	if err := c.AbortMultipart(context.Background(), "dstbucket", "k", "uid-2"); err != nil {
		t.Fatalf("abort: %v", err)
	}
}

// TestListPageSendsOnlyTheV1Request — through the real aws client a LIST is
// a ListObjects (V1) request: nothing of the V2 API is on the wire (no
// list-type, continuation-token, fetch-owner or start-after); every LIST
// carries the prefix, the "/" delimiter and max_keys, which say what a page
// is; and the page after a truncated one asks for the NextMarker the one
// before returned.
func TestListPageSendsOnlyTheV1Request(t *testing.T) {
	var mu sync.Mutex
	var queries []url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.Query())
		first := len(queries) == 1
		mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		if first {
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>bkt</Name><Prefix>p/</Prefix><MaxKeys>1000</MaxKeys><Delimiter>/</Delimiter><IsTruncated>true</IsTruncated><NextMarker>dir/</NextMarker>
<Contents><Key>k1</Key><LastModified>2026-09-13T00:00:00.000Z</LastModified><ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>`)
			return
		}
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>bkt</Name><Prefix>p/</Prefix><MaxKeys>1000</MaxKeys><Delimiter>/</Delimiter><IsTruncated>false</IsTruncated>
</ListBucketResult>`)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	client, err := NewAWSClient(host, "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "bkt", NewStats(), &Config{})

	_, _, next, err := c.ListPage(context.Background(), "p/", "", true, 1000)
	if err != nil {
		t.Fatalf("ListPage: %v", err)
	}
	if next != "dir/" {
		t.Errorf("first page next = %q, want its NextMarker", next)
	}
	if _, _, next, err = c.ListPage(context.Background(), "p/", next, true, 1000); err != nil {
		t.Fatalf("ListPage second page: %v", err)
	}
	if next != "" {
		t.Errorf("second page next = %q, want empty (not truncated)", next)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(queries) != 2 {
		t.Fatalf("%d LIST requests reached the server, want 2", len(queries))
	}
	for i, q := range queries {
		for _, v2Param := range []string{"list-type", "continuation-token", "fetch-owner", "start-after"} {
			if q.Has(v2Param) {
				t.Errorf("a LIST request carries %s (the V2 API): %s", v2Param, q)
			}
		}
		for param, want := range map[string]string{"prefix": "p/", "delimiter": "/", "max-keys": "1000"} {
			if got := q.Get(param); got != want {
				t.Errorf("LIST request %d carries %s=%q, want %q: %s", i+1, param, got, want, q)
			}
		}
	}
	if got := queries[0].Get("marker"); got != "" {
		t.Errorf("first page marker = %q, want none", got)
	}
	if got := queries[1].Get("marker"); got != "dir/" {
		t.Errorf("second page marker = %q, want the first page's NextMarker", got)
	}
}

// TestListPageShortBucketName — minio-go rejected bucket names shorter than
// 3 chars client-side (the S3 3-63 rule) before any request left the process,
// so buckets the self-developed S3 happily serves were unreachable. The
// aws-sdk-go-v2 path-style client does no such validation: a 2-char bucket
// must reach the wire as a plain path segment.
func TestListPageShortBucketName(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>ab</Name><Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>
<Contents><Key>k1</Key><LastModified>2026-09-13T00:00:00.000Z</LastModified><ETag>"0123456789abcdef0123456789abcdef"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>`)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	client, err := NewAWSClient(host, "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "ab", NewStats(), &Config{})
	objs, _, _, err := c.ListPage(context.Background(), "", "", false, 1000)
	if err != nil {
		t.Fatalf("short bucket name must reach the wire instead of being rejected client-side: %v", err)
	}
	if gotPath != "/ab" {
		t.Errorf("request path = %q, want /ab", gotPath)
	}
	if len(objs) != 1 || objs[0].Key != "k1" {
		t.Errorf("objs = %v, want one object k1", objs)
	}
}

// TestHeadObjectShortBucketName — the same client-side rejection applied to
// every minio-go call; HEAD is the backup mode's type gate, so it gets its
// own pin.
func TestHeadObjectShortBucketName(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"0123456789abcdef0123456789abcdef"`)
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(200)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	client, err := NewAWSClient(host, "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "ab", NewStats(), &Config{})
	head, err := c.HeadObject(context.Background(), "k1")
	if err != nil {
		t.Fatalf("HEAD with 2-char bucket must reach the wire: %v", err)
	}
	if head.ETag != "0123456789abcdef0123456789abcdef" || head.Size != 1 {
		t.Errorf("HEAD result = %q/%d, want etag quotes stripped and size 1", head.ETag, head.Size)
	}
}

func TestS3ClientMultipartPartError(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method == "POST" && q.Has("uploads") {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><UploadId>uid-1</UploadId></InitiateMultipartUploadResult>`)
			return
		}
		w.WriteHeader(500)
	})
	uploadID, err := c.CreateMultipart(context.Background(), "dstbucket", "k", UploadMeta{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.UploadPart(context.Background(), "dstbucket", "k", uploadID, 1, strings.NewReader("x"), 1)
	if err == nil {
		t.Fatal("expected error for 500 part upload")
	}
}

// TestNewAWSClientCapsTheTLSHandshake — the tool builds its own transport
// instead of using the SDK's, so it has to set the limits itself. The SDK's
// default transport caps the TLS handshake at 10 seconds; without the cap a
// node that accepts the connection and never answers the handshake hangs
// the worker forever.
func TestNewAWSClientCapsTheTLSHandshake(t *testing.T) {
	client, err := NewAWSClient("127.0.0.1:1", "ak", "sk", true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	hc, ok := client.Options().HTTPClient.(*http.Client)
	if !ok {
		t.Fatalf("HTTPClient = %T, want *http.Client", client.Options().HTTPClient)
	}
	tr, ok := hc.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport = %T, want *http.Transport", hc.Transport)
	}
	if tr.TLSHandshakeTimeout != 10*time.Second {
		t.Errorf("TLSHandshakeTimeout = %v, want 10s", tr.TLSHandshakeTimeout)
	}
}

// TestListPageTimesOutOnANodeThatNeverAnswers — response_header_timeout is
// what bounds a LIST. A node that accepts the request and never answers is
// cut off once the timeout has passed, and the error is returned to the
// caller as it came.
func TestListPageTimesOutOnANodeThatNeverAnswers(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // never answer; return once the client gives up
	}))
	t.Cleanup(hung.Close)
	hungHost := strings.TrimPrefix(hung.URL, "http://")
	const timeout = 200 * time.Millisecond

	client, err := NewAWSClient(hungHost, "ak", "sk", false, 0, timeout)
	if err != nil {
		t.Fatal(err)
	}
	w := NewS3Client(client, "bkt", NewStats(), &Config{})
	// The deadline is only a backstop: it keeps a broken timeout from
	// hanging the test. The cut must come from response_header_timeout,
	// long before it.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	_, _, _, err = w.ListPage(ctx, "p", "", true, 10)
	if err == nil {
		t.Fatal("a node that never answers was waited on until it answered: the LIST must be cut off")
	}
	if d := time.Since(start); d > 8*time.Second {
		t.Errorf("the LIST took %v to fail: it was not cut off by response_header_timeout (%v), only by the test's backstop", d, timeout)
	}
}
