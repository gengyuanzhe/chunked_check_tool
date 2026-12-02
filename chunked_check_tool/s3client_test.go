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
// returns an error and clears the hook; the second call succeeds. This
// models the retry-once path a real S3Client takes on node faults.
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

func TestIsNodeFaultErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil error", nil, false},
		{"deadline exceeded", context.DeadlineExceeded, true},
		{"dial refused", errors.New(`Get "http://1.2.3.4:9000/bucket": dial tcp 1.2.3.4:9000: connect: connection refused`), true},
		{"io timeout", errors.New("read tcp 10.0.0.1:1->10.0.0.2:9000: i/o timeout"), true},
		{"no such host", errors.New("no such host"), true},
		{"conn reset", errors.New("read tcp 10.0.0.1:1->10.0.0.2:9000: connection reset by peer"), true},
		{"EOF", errors.New("unexpected EOF"), true},
		// The two timeouts the transport imposes itself. Their text alone
		// must be enough to make them node faults, so that the retry moves
		// to another node whatever the error type underneath.
		{"TLS handshake timeout", errors.New(`Get "https://10.0.0.2:9000/bkt": net/http: TLS handshake timeout`), true},
		{"response header timeout", errors.New(`Get "http://10.0.0.2:9000/bkt": net/http: timeout awaiting response headers`), true},
		{"5xx InternalError", fakeS3Err(500, "InternalError", "", ""), true},
		{"5xx SlowDown", fakeS3Err(503, "SlowDown", "", ""), true},
		{"4xx NoSuchKey", fakeS3Err(404, "NoSuchKey", "", ""), false},
		{"4xx AccessDenied", fakeS3Err(403, "AccessDenied", "", ""), false},
		// A 4xx whose server-written Message contains transport-flavored
		// words must stay a business error: the ResponseError type check
		// runs BEFORE the substring heuristics.
		{"4xx message says timeout", fakeS3Err(400, "BadRequest", "request body read timeout", ""), false},
		{"4xx message says EOF", fakeS3Err(404, "NoSuchKey", "unexpected EOF while reading", ""), false},
		{"4xx message says transport", fakeS3Err(400, "BadRequest", "transport layer rejected the request", ""), false},
		// 501/505 are capability/protocol gaps every node shares — never
		// isolate on them.
		{"501 NotImplemented", fakeS3Err(501, "NotImplemented", "", ""), false},
		{"505 VersionNotSupported", fakeS3Err(505, "HttpVersionNotSupported", "", ""), false},
		{"random business error", errors.New("random business error"), false},
	}
	for _, c := range cases {
		if got := isNodeFaultErr(c.err); got != c.want {
			t.Errorf("isNodeFaultErr(%s: %v)=%v want %v", c.name, c.err, got, c.want)
		}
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

// --- Node-fault failover (threshold isolation) ---

// failoverSrv is a one-page S3 LIST stub: serves one object per LIST.
// failList makes every (or the first N) LIST calls fail with HTTP 507 —
// a 5xx code the aws SDK's standard retryer does NOT internally retry
// (its retryable status set is 500/502/503/504), so each ListPage surfaces
// exactly one fault to S3Client's failover logic.
type failoverSrv struct {
	srv       *httptest.Server
	failFirst int64 // atomic: >0 → fail this many LIST calls, then serve
	failAll   bool
	listCalls int64
}

func newFailoverSrv(t *testing.T, failAll bool) *failoverSrv {
	f := &failoverSrv{failAll: failAll}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f.failAll || atomic.AddInt64(&f.failFirst, -1) >= 0 {
			atomic.AddInt64(&f.listCalls, 1)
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
	t.Cleanup(f.srv.Close)
	return f
}

func (f *failoverSrv) host() string {
	return strings.TrimPrefix(f.srv.URL, "http://")
}

// TestS3ClientFailoverIsolateAfterThreshold — node A hard-down, node B
// healthy. Every retry moves off A (even below the threshold), so NO call
// surfaces an error — no work item is lost to *_failed while the fault
// count accumulates. Isolation happens only when the count crosses the
// threshold.
func TestS3ClientFailoverIsolateAfterThreshold(t *testing.T) {
	nodeA := newFailoverSrv(t, true)
	nodeB := newFailoverSrv(t, false)
	pool := NewNodePool(&Config{Endpoints: []string{nodeA.host(), nodeB.host()}, Scheme: "http", NodeIsolateThreshold: 2})

	// Two workers, both initially bound to node A.
	mk := func() *S3Client {
		client, err := NewAWSClient(nodeA.host(), "ak", "sk", false, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return NewS3Client(client, "bkt", NewStats(), pool, 0, &Config{AK: "ak", SK: "sk"})
	}
	w1, w2 := mk(), mk()

	// Worker 1: fault on A (count 1, below threshold) → retry rebinds to B
	// and succeeds. No error, node A not isolated yet.
	if _, _, _, err := w1.ListPage(context.Background(), "p", "", false, 100); err != nil {
		t.Fatalf("below-threshold fault must retry on another node: %v", err)
	}
	if pool.IsFailed(0) {
		t.Error("node A must not be isolated below threshold")
	}
	if w1.nodeIdx != 1 {
		t.Errorf("worker 1 rebind = node %d, want 1", w1.nodeIdx)
	}

	// Worker 2 (still bound to A): fault crosses the threshold → A
	// isolated, retry succeeds on B. Still no error surfaced.
	if _, _, _, err := w2.ListPage(context.Background(), "p", "", false, 100); err != nil {
		t.Fatalf("threshold-crossing fault must fail over: %v", err)
	}
	if !pool.IsFailed(0) {
		t.Error("node A should be isolated at threshold")
	}
	if w2.nodeIdx != 1 {
		t.Errorf("worker 2 rebind = node %d, want 1", w2.nodeIdx)
	}
}

// TestS3ClientTransientFaultRetriesOnOtherNode — a single fault below the
// threshold rebinds the retry to a DIFFERENT node: the retry succeeds there
// while the flaky node keeps serving everyone else.
func TestS3ClientTransientFaultRetriesOnOtherNode(t *testing.T) {
	nodeA := newFailoverSrv(t, false)
	atomic.StoreInt64(&nodeA.failFirst, 1) // first LIST on A fails, then A is healthy
	nodeB := newFailoverSrv(t, false)
	pool := NewNodePool(&Config{Endpoints: []string{nodeA.host(), nodeB.host()}, Scheme: "http", NodeIsolateThreshold: 3})
	client, err := NewAWSClient(nodeA.host(), "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "bkt", NewStats(), pool, 0, &Config{AK: "ak", SK: "sk"})

	objs, _, _, err := c.ListPage(context.Background(), "p", "", false, 100)
	if err != nil {
		t.Fatalf("cross-node retry should absorb the transient fault: %v", err)
	}
	if len(objs) != 1 || objs[0].Key != "k1" {
		t.Errorf("objs = %v, want k1", objs)
	}
	if pool.IsFailed(0) {
		t.Error("one transient fault must not isolate the node")
	}
	if c.nodeIdx != 1 {
		t.Errorf("rebind = node %d, want 1 (retry moved off the faulting node)", c.nodeIdx)
	}
	if got := atomic.LoadInt64(&nodeA.listCalls); got != 1 {
		t.Errorf("node A failed LIST calls = %d, want 1", got)
	}
}

// TestS3ClientTransientFaultSingleNodeSameNode — with a single endpoint
// AssignOther degrades to the same node: the retry still runs.
func TestS3ClientTransientFaultSingleNodeSameNode(t *testing.T) {
	nodeA := newFailoverSrv(t, false)
	atomic.StoreInt64(&nodeA.failFirst, 1) // first LIST fails, then healthy
	pool := NewNodePool(&Config{Endpoints: []string{nodeA.host()}, Scheme: "http", NodeIsolateThreshold: 3})
	client, err := NewAWSClient(nodeA.host(), "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "bkt", NewStats(), pool, 0, &Config{AK: "ak", SK: "sk"})

	if _, _, _, err := c.ListPage(context.Background(), "p", "", false, 100); err != nil {
		t.Fatalf("sole-node fallback should retry on the same node: %v", err)
	}
	if pool.IsFailed(0) {
		t.Error("one transient fault must not isolate the node")
	}
	if c.nodeIdx != 0 {
		t.Errorf("binding = node %d, want 0 (only node)", c.nodeIdx)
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
	return NewS3Client(client, "srcbucket", NewStats(), nil, -1, &Config{})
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
	etag, size, err := c.HeadObject(context.Background(), "k1")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/srcbucket/k1" {
		t.Errorf("HEAD path = %q, want /srcbucket/k1", gotPath)
	}
	if etag != "0123456789abcdef0123456789abcdef" {
		t.Errorf("etag = %q, want quotes stripped", etag)
	}
	if size != 1048576 {
		t.Errorf("size = %d, want 1048576", size)
	}
}

func TestS3ClientHeadObjectMultipartETag(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"abc-3"`)
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", "9437184")
		w.WriteHeader(200)
	})
	etag, _, err := c.HeadObject(context.Background(), "k1")
	if err != nil {
		t.Fatal(err)
	}
	if etag != "abc-3" {
		t.Errorf("etag = %q, want abc-3", etag)
	}
}

func TestS3ClientHeadObjectNotFound(t *testing.T) {
	c := newOpsTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
	})
	_, _, err := c.HeadObject(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error for 404 HEAD")
	}
	if extractHTTPStatusCode(err) != 404 {
		t.Errorf("status = %d, want 404", extractHTTPStatusCode(err))
	}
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

// TestS3ClientPutObjectLocalNodeFaultReopen — a node fault on the archive
// PUT re-opens the file and retries: a local file is replayable from disk,
// no in-memory buffering needed. The retried PUT must carry the FULL body.
func TestS3ClientPutObjectLocalNodeFaultReopen(t *testing.T) {
	var mu sync.Mutex
	var putCalls int
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(404)
			return
		}
		b, _ := io.ReadAll(r.Body)
		// Decode by Content-Encoding: a non-seekable stream PUT over plain
		// HTTP arrives aws-chunked framed (the SDK's only streaming wire
		// form); a seekable file PUT arrives raw. The conditional keeps the
		// stub correct under either.
		var content string
		if r.Header.Get("Content-Encoding") == "aws-chunked" {
			content = decodeAwsChunked(b)
		} else {
			content = string(b)
		}
		mu.Lock()
		putCalls++
		n := putCalls
		bodies = append(bodies, content)
		mu.Unlock()
		if n == 1 {
			// 507: a 5xx outside the aws SDK's internally-retried status set
			// (500/502/503/504), so the fault surfaces to S3Client's
			// failover leg exactly once.
			w.WriteHeader(507)
			w.Write([]byte(`<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`))
			return
		}
		w.Header().Set("ETag", `"0123456789abcdef0123456789abcdef"`)
		w.WriteHeader(200)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")

	pool := NewNodePool(&Config{Endpoints: []string{host}, Scheme: "http", NodeIsolateThreshold: 3})
	client, err := NewAWSClient(host, "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := NewS3Client(client, "srcbucket", NewStats(), pool, 0, &Config{AK: "ak", SK: "sk"})

	content := strings.Repeat("mybucket|k|2|0|5242880\n", 1000)
	path := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	etag, err := c.PutObjectLocal(context.Background(), "dstbucket", ".backup_lists/list.txt", path)
	if err != nil {
		t.Fatalf("reopen retry should absorb the node fault: %v", err)
	}
	if etag != "0123456789abcdef0123456789abcdef" {
		t.Errorf("etag = %q", etag)
	}
	mu.Lock()
	defer mu.Unlock()
	if putCalls != 2 {
		t.Errorf("PUT calls = %d, want 2 (fault + reopened retry)", putCalls)
	}
	if len(bodies) != 2 || bodies[0] != content || bodies[1] != content {
		t.Errorf("reopened retry must carry the full body; got %d bodies, b0=%dB b1=%dB want %dB",
			len(bodies), len(bodies[0]), len(bodies[1]), len(content))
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
	_, err := c.PutObjectStream(context.Background(), "dstbucket", "k", strings.NewReader("x"), 1)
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
	etag, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", bytes.NewReader(body), int64(len(body)))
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

	uploadID, err := c.CreateMultipart(context.Background(), "dstbucket", "k")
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
	c := NewS3Client(client, "bkt", NewStats(), nil, -1, &Config{})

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
	c := NewS3Client(client, "ab", NewStats(), nil, -1, &Config{})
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
	c := NewS3Client(client, "ab", NewStats(), nil, -1, &Config{})
	etag, size, err := c.HeadObject(context.Background(), "k1")
	if err != nil {
		t.Fatalf("HEAD with 2-char bucket must reach the wire: %v", err)
	}
	if etag != "0123456789abcdef0123456789abcdef" || size != 1 {
		t.Errorf("HEAD result = %q/%d, want etag quotes stripped and size 1", etag, size)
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
	uploadID, err := c.CreateMultipart(context.Background(), "dstbucket", "k")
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
// cut off once the timeout has passed, the failure counts as a node fault,
// and the retry is served by another node.
func TestListPageTimesOutOnANodeThatNeverAnswers(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // never answer; return once the client gives up
	}))
	t.Cleanup(hung.Close)
	hungHost := strings.TrimPrefix(hung.URL, "http://")
	const timeout = 200 * time.Millisecond

	// Alone: the call fails once the timeout has passed, as a node fault.
	client, err := NewAWSClient(hungHost, "ak", "sk", false, 0, timeout)
	if err != nil {
		t.Fatal(err)
	}
	w := NewS3Client(client, "bkt", NewStats(), nil, -1, &Config{})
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
	if !isNodeFaultErr(err) {
		t.Errorf("a node that never answers is a node fault, so that the retry moves to another one; got: %v", err)
	}

	// With a healthy node next to it: the retry is served by that node.
	good := newFailoverSrv(t, false)
	pool := NewNodePool(&Config{Endpoints: []string{hungHost, good.host()}, Scheme: "http"})
	client, err = NewAWSClient(hungHost, "ak", "sk", false, 0, timeout)
	if err != nil {
		t.Fatal(err)
	}
	w = NewS3Client(client, "bkt", NewStats(), pool, 0, &Config{AK: "ak", SK: "sk"})
	objs, _, _, err := w.ListPage(ctx, "p", "", false, 100)
	if err != nil {
		t.Fatalf("the LIST was not retried on the healthy node: %v", err)
	}
	if w.nodeIdx != 1 {
		t.Errorf("the client stayed on the hung node: nodeIdx = %d", w.nodeIdx)
	}
	if len(objs) != 1 {
		t.Errorf("objs = %v, want the one key the healthy node lists", objs)
	}
}
