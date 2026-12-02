package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// fakeCore is a test double for the awsS3API interface. It records which
// list method was called and with what arguments, and returns canned
// results.
type fakeCore struct {
	v1Calls int

	lastV1Bucket   string
	lastV1Marker   string
	lastV1Encoding string

	v1Result *s3.ListObjectsOutput
	err      error
}

func (f *fakeCore) ListObjects(ctx context.Context, params *s3.ListObjectsInput, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error) {
	f.v1Calls++
	f.lastV1Bucket = aws.ToString(params.Bucket)
	f.lastV1Marker = aws.ToString(params.Marker)
	f.lastV1Encoding = string(params.EncodingType)
	return f.v1Result, f.err
}

// The non-list half of awsS3API is unused by the list tests; stubs keep
// fakeCore satisfying the interface.
func (f *fakeCore) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return nil, f.err
}
func (f *fakeCore) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return nil, f.err
}
func (f *fakeCore) PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return nil, f.err
}
func (f *fakeCore) CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return nil, f.err
}
func (f *fakeCore) UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	return nil, f.err
}
func (f *fakeCore) CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return nil, f.err
}
func (f *fakeCore) AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return nil, f.err
}

var v1Obj = func(key string) types.Object {
	return types.Object{Key: aws.String(key), ETag: aws.String(`"0123456789abcdef0123456789abcdef"`)}
}

// TestListPageV1_UsesMarkerAndNextMarker verifies that S3Client.ListPage
// calls ListObjects, passes the marker to the request as is, and returns
// NextMarker as the next cursor when the response is truncated.
func TestListPageV1_UsesMarkerAndNextMarker(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents:    []types.Object{v1Obj("a")},
			IsTruncated: aws.Bool(true),
			NextMarker:  aws.String("next-marker-from-s3"),
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: &Config{}}

	// First call: marker="seed-key" is what the request carries.
	objs, prefixes, next, err := c.ListPage(context.Background(), "pfx/", "seed-key", true, 1000)
	if err != nil {
		t.Fatalf("ListPage: %v", err)
	}
	if core.v1Calls != 1 {
		t.Errorf("V1 calls=%d, want 1", core.v1Calls)
	}
	if core.lastV1Marker != "seed-key" {
		t.Errorf("first-call marker=%q want %q", core.lastV1Marker, "seed-key")
	}
	if next != "next-marker-from-s3" {
		t.Errorf("next=%q want %q", next, "next-marker-from-s3")
	}
	if len(objs) != 1 || objs[0].Key != "a" {
		t.Errorf("objs=%v want [a]", objs)
	}
	if len(prefixes) != 0 {
		t.Errorf("prefixes=%v want []", prefixes)
	}

	// Second call: the marker is the one the page before returned.
	_, _, _, err = c.ListPage(context.Background(), "pfx/", "next-marker-from-s3", true, 1000)
	if err != nil {
		t.Fatalf("ListPage second: %v", err)
	}
	if core.lastV1Marker != "next-marker-from-s3" {
		t.Errorf("second-call marker=%q want %q", core.lastV1Marker, "next-marker-from-s3")
	}
}

// TestListPageV1_LastKeyFallback verifies that when V1 returns
// IsTruncated=true but NextMarker is empty (the no-delimiter case), the
// implementation falls back to the last Contents key as the next marker.
func TestListPageV1_LastKeyFallback(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents: []types.Object{
				v1Obj("k1"),
				v1Obj("k2"),
				v1Obj("lastkey"),
			},
			IsTruncated: aws.Bool(true),
			// NextMarker intentionally nil — no delimiter was used.
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: &Config{}}

	_, _, next, err := c.ListPage(context.Background(), "pfx/", "", false, 1000)
	if err != nil {
		t.Fatalf("ListPage: %v", err)
	}
	if next != "lastkey" {
		t.Errorf("next=%q want %q (last Contents key fallback)", next, "lastkey")
	}
}

// TestListPageV1_NotTruncated verifies that a non-truncated V1 response
// yields next="" so the caller stops paginating.
func TestListPageV1_NotTruncated(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents:    []types.Object{v1Obj("only")},
			IsTruncated: aws.Bool(false),
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: &Config{}}

	_, _, next, err := c.ListPage(context.Background(), "pfx/", "", true, 1000)
	if err != nil {
		t.Fatalf("ListPage: %v", err)
	}
	if next != "" {
		t.Errorf("next=%q want empty (not truncated)", next)
	}
}

// --- encoding_type_url wire layer (boundary A) ---

// captureLogger records slog output for assertions.
type captureLogger struct {
	buf    *bytesBufferLike
	logger *slog.Logger
}

// bytesBufferLike avoids importing bytes just for the test; a strings.Builder
// with a Write method is enough.
type bytesBufferLike struct {
	b strings.Builder
}

func (w *bytesBufferLike) Write(p []byte) (int, error) { return w.b.Write(p) }
func (w *bytesBufferLike) String() string              { return w.b.String() }

func newCaptureLogger() *captureLogger {
	w := &bytesBufferLike{}
	return &captureLogger{buf: w, logger: slog.New(slog.NewTextHandler(w, nil))}
}

func wireCfg(encoding bool) *Config {
	return &Config{EncodingTypeURL: encoding}
}

// TestListPage_EncodingTypeOnRequest — encoding_type_url=true must put
// EncodingType=url on the wire; the aws SDK does not set it on its own.
func TestListPage_EncodingTypeOnRequest(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{Contents: []types.Object{v1Obj("a")}},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: wireCfg(true)}
	if _, _, _, err := c.ListPage(context.Background(), "p/", "", true, 1000); err != nil {
		t.Fatal(err)
	}
	if core.lastV1Encoding != string(types.EncodingTypeUrl) {
		t.Errorf("V1 EncodingType = %q, want %q", core.lastV1Encoding, types.EncodingTypeUrl)
	}
}

// TestListPage_V1DecodesNextMarker — with encoding on, V1 NextMarker comes
// back URL-encoded on the wire; the egress must decode it before the caller
// feeds it back as the next request's marker (probe-verified minio
// semantics: an encoded marker round-trip skews pagination position).
func TestListPage_V1DecodesNextMarker(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents:    []types.Object{v1Obj("a")},
			IsTruncated: aws.Bool(true),
			NextMarker:  aws.String("prefix/obj%205%20key.txt"),
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: wireCfg(true)}
	_, _, next, err := c.ListPage(context.Background(), "p/", "", true, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if next != "prefix/obj 5 key.txt" {
		t.Errorf("next = %q, want decoded %q", next, "prefix/obj 5 key.txt")
	}
}

// TestListPage_V1FallbackKeyDecoded — V1 with no NextMarker falls back to the
// last Contents key, which is equally wire-encoded and must be decoded.
func TestListPage_V1FallbackKeyDecoded(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents:    []types.Object{v1Obj("last%7Ckey")},
			IsTruncated: aws.Bool(true),
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: wireCfg(true)}
	_, _, next, err := c.ListPage(context.Background(), "p/", "", false, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if next != "last|key" {
		t.Errorf("next = %q, want decoded %q", next, "last|key")
	}
}

// TestListPage_DecodesKeysAndPrefixes — keys and common prefixes are
// wire-encoded with encoding on; both come out decoded.
func TestListPage_DecodesKeysAndPrefixes(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents: []types.Object{v1Obj("space+key.txt")},
			CommonPrefixes: []types.CommonPrefix{
				{Prefix: aws.String("dir%7Csub/")},
			},
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: wireCfg(true)}
	objs, prefixes, _, err := c.ListPage(context.Background(), "p/", "", true, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 1 || objs[0].Key != "space key.txt" {
		t.Errorf("objs = %v, want decoded key %q", objs, "space key.txt")
	}
	if len(prefixes) != 1 || prefixes[0] != "dir|sub/" {
		t.Errorf("prefixes = %v, want decoded %q", prefixes, "dir|sub/")
	}
}

// TestListPage_NoDecodeWithoutEncoding — encoding off means the server did
// NOT encode: unescaping would corrupt keys containing literal %XX or +
// sequences. Raw values pass through untouched, the cursor included: with
// no NextMarker it is the last Contents key, just as raw.
func TestListPage_NoDecodeWithoutEncoding(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents:    []types.Object{v1Obj("literal%2Bplus.txt")},
			IsTruncated: aws.Bool(true),
		},
	}
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: wireCfg(false)}
	objs, prefixes, next, err := c.ListPage(context.Background(), "p/", "", true, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if objs[0].Key != "literal%2Bplus.txt" {
		t.Errorf("key = %q, want verbatim %q", objs[0].Key, "literal%2Bplus.txt")
	}
	if next != "literal%2Bplus.txt" || len(prefixes) != 0 {
		t.Errorf("next/prefixes mutated: %q %v", next, prefixes)
	}
}

// TestListPage_WireDecodeFailureWarns — an invalid %XX escape (server bug)
// keeps the raw value (best-effort) and Warns exactly once per page into the
// list logger (list_failed.log) — the production signal is not gated on
// debug_log.
func TestListPage_WireDecodeFailureWarns(t *testing.T) {
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents: []types.Object{v1Obj("bad%zz"), v1Obj("also%qq")},
		},
	}
	cap := newCaptureLogger()
	c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: wireCfg(true)}
	c.listLogger = cap.logger
	objs, _, _, err := c.ListPage(context.Background(), "p/", "", true, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if objs[0].Key != "bad%zz" || objs[1].Key != "also%qq" {
		t.Errorf("keys = %v, want raw passthrough on decode failure", objs)
	}
	out := cap.buf.String()
	if !strings.Contains(out, "wire url decode failed") {
		t.Errorf("no warn emitted: %q", out)
	}
	if got := strings.Count(out, "wire url decode failed"); got != 1 {
		t.Errorf("warn count = %d, want 1 (capped per page)", got)
	}
	if !strings.Contains(out, "bad%zz") {
		t.Errorf("warn does not carry the first raw field: %q", out)
	}
}

// TestListPage_DebugLogEmitsReqRespLines — when a debugLogger is wired,
// every successful LIST page emits exactly one `list-page req` and one
// `list-page resp` line, with the resp's `next` matching the DECODED cursor.
// Pins the debug-log contract.
func TestListPage_DebugLogEmitsReqRespLines(t *testing.T) {
	// NextMarker is a real key, decoded at egress. Set encoding_type_url
	// on so the decoder path runs and the resp log shows the raw key back.
	core := &fakeCore{
		v1Result: &s3.ListObjectsOutput{
			Contents:    []types.Object{v1Obj("path%2Fa")},
			NextMarker:  aws.String("path%2Fa"),
			IsTruncated: aws.Bool(true),
		},
	}
	w := &bytesBufferLike{}
	c := &S3Client{
		api:         core,
		bucket:      "bk",
		stats:       NewStats(),
		cfg:         wireCfg(true),
		debugLogger: slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if _, _, _, err := c.ListPage(context.Background(), "p/", "mk", true, 1000); err != nil {
		t.Fatal(err)
	}
	out := w.String()
	if !strings.Contains(out, "msg=\"list-page req\"") || !strings.Contains(out, "api=v1") || !strings.Contains(out, "marker=mk") {
		t.Errorf("req line missing/malformed: %q", out)
	}
	if !strings.Contains(out, "msg=\"list-page resp\"") || !strings.Contains(out, "next=path/a") {
		t.Errorf("resp line missing or next not decoded: %q", out)
	}
	if strings.Contains(out, "list-page err") {
		t.Errorf("err line should not fire on success: %q", out)
	}
}

// TestListPage_DebugLogEmitsErrLine — on a LIST error the err line fires
// with req_id (empty when the fake error carries no ResponseError) and the
// resp line does NOT fire.
func TestListPage_DebugLogEmitsErrLine(t *testing.T) {
	core := &fakeCore{err: context.Canceled}
	w := &bytesBufferLike{}
	c := &S3Client{
		api:         core,
		bucket:      "bk",
		stats:       NewStats(),
		cfg:         wireCfg(false),
		debugLogger: slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if _, _, _, err := c.ListPage(context.Background(), "p/", "mk", true, 1000); err == nil {
		t.Fatal("expected error, got nil")
	}
	out := w.String()
	if !strings.Contains(out, "msg=\"list-page err\"") || !strings.Contains(out, "api=v1") {
		t.Errorf("err line missing/malformed: %q", out)
	}
	if strings.Contains(out, "list-page resp") {
		t.Errorf("resp line should not fire on error: %q", out)
	}
}

// blockingCore holds whichever request it gets until release is closed, so
// a test can look at the worker slot while the request is open. Once
// released it answers with an error.
type blockingCore struct {
	fakeCore
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingCore) block() error {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return context.Canceled
}

func (b *blockingCore) ListObjects(ctx context.Context, params *s3.ListObjectsInput, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return nil, b.block()
}

func (b *blockingCore) AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return nil, b.block()
}

// TestS3ClientReportsEveryKindOfRequestOpenToTheWorkersSlot — while any
// request the client makes is open the worker's slot says since when it was
// sent, and it is cleared once the request comes back — with an error here,
// which counts as not open any more too.
func TestS3ClientReportsEveryKindOfRequestOpenToTheWorkersSlot(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		call func(c *S3Client)
	}{
		{"LIST", func(c *S3Client) { c.ListPage(ctx, "p/", "", true, 10) }},
		{"HEAD", func(c *S3Client) { c.HeadObject(ctx, "k") }},
		{"range GET", func(c *S3Client) { c.RangeGetAt(ctx, "k", 0, 128) }},
		{"relay GET", func(c *S3Client) { c.DownloadRange(ctx, "k", 0, 128) }},
		{"PUT", func(c *S3Client) { c.PutObjectStream(ctx, "b", "k", strings.NewReader("x"), 1) }},
		{"create multipart upload", func(c *S3Client) { c.CreateMultipart(ctx, "b", "k") }},
		{"upload part", func(c *S3Client) { c.UploadPart(ctx, "b", "k", "up", 1, strings.NewReader("x"), 1) }},
		{"complete multipart upload", func(c *S3Client) { c.CompleteMultipart(ctx, "b", "k", "up", nil) }},
		{"abort multipart upload", func(c *S3Client) { c.AbortMultipart(ctx, "b", "k", "up") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core := &blockingCore{entered: make(chan struct{}), release: make(chan struct{})}
			c := &S3Client{api: core, bucket: "bk", stats: NewStats(), cfg: &Config{}}
			slot := &workerSlot{}
			c.SetActivity(slot)

			done := make(chan struct{})
			go func() {
				tc.call(c)
				close(done)
			}()
			waitClosed(t, core.entered, "the request to be sent")
			if slot.req.Load() == 0 {
				t.Error("the request is open, the slot should say since when")
			}
			close(core.release)
			waitClosed(t, done, "the request to come back")
			if slot.req.Load() != 0 {
				t.Error("the request came back, the slot should be cleared")
			}
		})
	}
}

// TestS3ClientRequestTracingSurvivesRebind — a node fault moves a worker's
// client to another node, which is just when the worker needs to be seen.
// Node A answers every request with 507 (a node fault the SDK does not
// retry by itself); the retry goes to node B, which holds it: the request
// on the new node must still be reported open on the worker's slot.
func TestS3ClientRequestTracingSurvivesRebind(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	nodeB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(entered) })
		<-release
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bkt</Name><IsTruncated>false</IsTruncated></ListBucketResult>`)
	}))
	t.Cleanup(nodeB.Close)
	nodeA := newFailoverSrv(t, true)
	pool := NewNodePool(&Config{Endpoints: []string{nodeA.host(), strings.TrimPrefix(nodeB.URL, "http://")}, Scheme: "http"})
	client, err := NewAWSClient(nodeA.host(), "ak", "sk", false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	w := NewS3Client(client, "bkt", NewStats(), pool, 0, &Config{AK: "ak", SK: "sk"})
	slot := &workerSlot{}
	w.SetActivity(slot)

	done := make(chan struct{})
	go func() {
		w.ListPage(context.Background(), "p", "", true, 10)
		close(done)
	}()
	waitClosed(t, entered, "the retry to reach node B")
	if w.nodeIdx != 1 {
		t.Errorf("the client was not moved to node B: nodeIdx = %d", w.nodeIdx)
	}
	if slot.req.Load() == 0 {
		t.Error("the retried request is open on the new node, the slot should say so")
	}
	close(release)
	waitClosed(t, done, "ListPage to return")
	if slot.req.Load() != 0 {
		t.Error("the request returned, the slot should be cleared")
	}
}
