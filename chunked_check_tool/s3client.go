package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// ObjectInfo is the subset of S3 object metadata we care about.
//
// OwnerID drives per-owner output partitioning: each owner gets its own
// subfolder under output_dir, so result files (corrupted/ok/multipart) are
// sharded by owner. Populated from the LIST response's Owner.ID in ListPage.
// A ListObjects (V1) response carries the owner of every object; there is
// no switch for it.
// Empty when the LIST response omits owner (some S3 implementations) —
// writes then route to the "_unknown" subfolder.
type ObjectInfo struct {
	Key     string
	ETag    string
	Size    int64
	OwnerID string
}

// trimETagQuotes strips a single pair of surrounding double quotes that S3
// returns ETags wrapped in (e.g. `"abcdef..."`). The aws SDK does not strip
// them; without this, a normal 32-hex ETag fails isNormalETag and is
// misclassified as multipart.
func trimETagQuotes(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}

// S3API is the S3 surface area the checker depends on.
//
// ListPage performs a single ListObjects (V1) request for one page under
// prefix. marker is where the page starts: "" for the first page, and for
// any later page the value the call before returned. The returned string is
// the marker of the next page — the response's NextMarker, or the last
// Contents key when the response has no NextMarker; it is "" when the
// response was not truncated (final page).
//
// Using the server's marker instead of the last-key heuristic is
// required for correctness: S3 counts CommonPrefixes toward maxKeys, so
// a page may return Contents=[] + CommonPrefixes=[N] + IsTruncated=true.
// The last-key heuristic produces an empty cursor in that case and the
// remaining common prefixes are silently never fetched.
//
// RangeGet fetches the first 128 bytes of an object (for chunked-upload
// signature verification).
//
// RangeGetAt fetches `length` bytes starting at `offset` (for multipart
// part signature verification — each part's first 128 bytes are
// inspected in turn). offset is a byte offset into the object body.
//
// HeadObject returns the object's ETag (quotes stripped) and size via a
// HEAD request — backup mode's authoritative regular-vs-multipart check
// and the size source for relay part boundaries — along with the rest of
// the answer: the content headers, the user metadata and the tag count.
//
// DownloadRange opens a streaming ranged GET of `length` bytes starting at
// `start` — the backup relay pipes this reader straight into an upload
// without buffering. Once the reader is returned, a mid-read failure
// surfaces as a read error from the relay (the stream cannot be replayed).
//
// PutObjectLocal streams the local file at path into bucket/key and returns
// the destination ETag (quotes stripped) — the backup list archive. Nothing
// is buffered: the input list is the disaster-scenario artifact and can be
// gigabytes, so memory stays bounded by one multipart part regardless of
// file size. Files above putLocalPartSize are split into multipart parts
// (the archive's ETag has no verifier, so the single-PUT pinning
// PutObjectStream needs for ETag faithfulness does not apply). A failed
// request is returned to the caller as it came: the worker stays on its
// node for the whole run.
//
// PutObjectStream is the relay variant for large bodies: it never buffers
// r, so a failure mid-upload (a dead node among them) surfaces as an error
// to the caller — the live download stream cannot be replayed. A single PUT
// (the aws SDK's PutObject never auto-splits into multipart, which would
// break the plain-MD5 ETag verification: the md5-of-part-md5s-N ETag of a
// multipart upload could never match the source regular object's plain
// MD5).
//
// PutObjectStream and CreateMultipart carry meta on the request besides the
// bytes (see UploadMeta).
//
// CreateMultipart/UploadPart/CompleteMultipart/AbortMultipart are the
// multipart lifecycle used by the multipart relay: parts are re-uploaded
// at the input line's original offsets so that a byte-faithful relay
// reproduces the source ETag (md5-of-part-md5s-N).
//
// GetObjectTagging returns the object's tags in the order the answer lists
// them. GetObjectACL returns the answer's body of the object's access
// permissions byte for byte, next to the policy the SDK parsed from it, and
// PutObjectACL writes those bytes to bucket/key unchanged: the SDK's parsed
// ACL loses element order, unknown elements and attributes. An answer the
// SDK's own parser rejects is an error and its bytes are not returned.
type S3API interface {
	ListPage(ctx context.Context, prefix, marker string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error)
	RangeGet(ctx context.Context, key string) ([]byte, error)
	RangeGetAt(ctx context.Context, key string, offset, length int64) ([]byte, error)
	HeadObject(ctx context.Context, key string) (ObjectHead, error)
	DownloadRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, error)
	PutObjectLocal(ctx context.Context, bucket, key, path string) (string, error)
	PutObjectStream(ctx context.Context, bucket, key string, r io.Reader, size int64, meta UploadMeta) (string, error)
	CreateMultipart(ctx context.Context, bucket, key string, meta UploadMeta) (string, error)
	UploadPart(ctx context.Context, bucket, key, uploadID string, partNum int, r io.Reader, size int64) (string, error)
	CompleteMultipart(ctx context.Context, bucket, key, uploadID string, parts []UploadedPart) (string, error)
	AbortMultipart(ctx context.Context, bucket, key, uploadID string) error
	GetObjectTagging(ctx context.Context, key string) ([]Tag, error)
	GetObjectACL(ctx context.Context, key string) ([]byte, *types.AccessControlPolicy, error)
	PutObjectACL(ctx context.Context, bucket, key string, acl []byte) error
}

// UploadedPart identifies one uploaded part for CompleteMultipart.
type UploadedPart struct {
	PartNumber int
	ETag       string
}

// tlsHandshakeTimeout caps one TLS handshake. Fixed: it is the SDK's default
// for its own transport, and no run ever wants a different one.
const tlsHandshakeTimeout = 10 * time.Second

// NewAWSClient constructs an aws-sdk-go-v2 s3.Client bound to a single
// endpoint. minio-go rejected bucket names shorter than 3 chars client-side
// (the S3 3-63 naming rule) before any request left the process, which made
// short buckets the self-developed S3 serves unreachable; the aws client
// does no such validation with path-style addressing. endpoint must be
// host:port (no scheme) — the scheme comes from cfg.Scheme, single source;
// NewAWSClient builds scheme://endpoint itself. When secure is true the
// transport skips TLS verification (typical for internal nodes with
// self-signed certs). dialTimeout caps a single TCP dial attempt (0 =
// net/http default); headerTimeout caps waiting for response headers after
// the request is sent (0 = no bound). Both bound black-hole / hung-server
// scenarios that the OS default SYN retries would otherwise hang for
// ~75-127s. headerTimeout is the only bound LIST, HEAD and GET have: none
// of them carries a timeout of its own, so that this one setting decides
// for all of them (TestReadsCarryNoTimeoutOfTheirOwn).
// The TLS handshake is capped at a fixed 10 seconds
// (tlsHandshakeTimeout), the SDK's own default: this transport replaces the
// SDK's, so nothing else would set it, and a node that accepts the
// connection and never answers the handshake would hang the worker forever.
// It only comes into play with scheme https.
//
// The client is built via s3.New with fully explicit options (no
// LoadDefaultConfig): env vars and ~/.aws/config must never leak into a
// data-integrity tool's credentials or retry behavior. Request checksum
// calculation is left at its zero value (Unset), so the SDK adds no
// checksum header to PutObject and UploadPart and a relay body goes out
// raw; only PutObjectAcl, which requires a checksum, gets
// x-amz-checksum-crc32. Do not set RequestChecksumCalculation to
// WhenSupported: a non-seekable relay stream would then fail over plain
// HTTP ("request stream is not seekable") and go out aws-chunked with a
// trailer over HTTPS — the framing this tool exists to back up.
func NewAWSClient(endpoint, ak, sk string, secure bool, dialTimeout, headerTimeout time.Duration, apiOptions ...func(*middleware.Stack) error) (*s3.Client, error) {
	// endpoint must be host:port, no scheme — the scheme is a separate
	// config field and the single source for it.
	if strings.Contains(endpoint, "://") {
		return nil, fmt.Errorf("invalid endpoint %q: must be host:port without scheme (scheme comes from cfg.scheme)", endpoint)
	}
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil || host == "" || port == "" {
		return nil, fmt.Errorf("invalid endpoint %q: want host:port", endpoint)
	}

	tr := &http.Transport{
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: tlsHandshakeTimeout,
	}
	if dialTimeout > 0 {
		tr.DialContext = (&net.Dialer{Timeout: dialTimeout}).DialContext
	}
	if headerTimeout > 0 {
		tr.ResponseHeaderTimeout = headerTimeout
	}
	if secure {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}

	scheme := "http"
	if secure {
		scheme = "https"
	}
	return s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(scheme + "://" + endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(ak, sk, ""),
		HTTPClient:   &http.Client{Transport: tr},
		APIOptions:   apiOptions,
	}), nil
}

// awsS3API is the subset of *s3.Client that S3Client calls. Extracting it
// as an interface lets tests inject a fake to verify the cursor a request
// carries without a live endpoint. The variadic option functions are part
// of the shape (listPageOnce passes the mp-offset header option on LIST
// calls only).
type awsS3API interface {
	ListObjects(ctx context.Context, params *s3.ListObjectsInput, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
	GetObjectTagging(ctx context.Context, params *s3.GetObjectTaggingInput, optFns ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error)
	GetObjectAcl(ctx context.Context, params *s3.GetObjectAclInput, optFns ...func(*s3.Options)) (*s3.GetObjectAclOutput, error)
	PutObjectAcl(ctx context.Context, params *s3.PutObjectAclInput, optFns ...func(*s3.Options)) (*s3.PutObjectAclOutput, error)
}

// tracedAPI is an awsS3API that reports each request open to the owning
// worker's row while it runs (the progress line's inflight names, see
// workerSlot). Every method of awsS3API is listed here on purpose: one
// added to the interface and not to this type would go out unreported. A
// request counts as open from the call into the SDK until it returns, with
// an error included. A GetObject returns once its headers are back;
// reading its body is not part of it.
type tracedAPI struct {
	awsS3API
	req *atomic.Int64
}

func (t *tracedAPI) ListObjects(ctx context.Context, params *s3.ListObjectsInput, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.ListObjects(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.GetObject(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.HeadObject(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.PutObject(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.CreateMultipartUpload(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.UploadPart(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.CompleteMultipartUpload(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.AbortMultipartUpload(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) GetObjectTagging(ctx context.Context, params *s3.GetObjectTaggingInput, optFns ...func(*s3.Options)) (*s3.GetObjectTaggingOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.GetObjectTagging(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) GetObjectAcl(ctx context.Context, params *s3.GetObjectAclInput, optFns ...func(*s3.Options)) (*s3.GetObjectAclOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.GetObjectAcl(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

func (t *tracedAPI) PutObjectAcl(ctx context.Context, params *s3.PutObjectAclInput, optFns ...func(*s3.Options)) (*s3.PutObjectAclOutput, error) {
	t.req.Store(monoNow())
	out, err := t.awsS3API.PutObjectAcl(ctx, params, optFns...)
	t.req.Store(0)
	return out, err
}

// S3Client wraps one aws-sdk-go-v2 client for a single bucket.
//
// The client is bound to one node for the worker's whole run: a failed
// request is returned to the caller as it came (no retry, no moving to
// another node), so the caller records list_failed/check_failed. Each
// worker owns its own S3Client so no synchronization is needed on the
// mutable fields.
type S3Client struct {
	api    awsS3API
	bucket string
	stats  *Stats
	cfg    *Config
	// debugLogger receives per-LIST-request diagnostic lines (marker
	// req/resp/err) at Debug level when cfg.debug_log is on; nil = silent.
	debugLogger *slog.Logger
	// listLogger receives production Warn signals (wire decode failures,
	// short-response quirks) — it is the list_failed.log logger, NOT gated
	// on debug_log; nil = silent (tests).
	listLogger *slog.Logger
	// activity is the owning worker's row in the progress line's activity
	// table (see SetActivity); nil for a client without one, which reports
	// nothing.
	activity *workerSlot
}

// SetActivity attaches the worker slot that this client's open requests are
// reported to (see tracedAPI). nil reports to nobody. Call it before the
// worker starts using the client.
func (c *S3Client) SetActivity(s *workerSlot) {
	if s == nil {
		return
	}
	c.activity = s
	c.api = c.traced(c.api)
}

// traced wraps core so that its requests report themselves open to the
// worker's slot, or returns core as it is when the client has no slot.
func (c *S3Client) traced(core awsS3API) awsS3API {
	if c.activity == nil {
		return core
	}
	return &tracedAPI{awsS3API: core, req: &c.activity.req}
}

// SetLoggers wires the diagnostic loggers. debug receives per-request LIST
// diagnostics (run.log, cfg.debug_log gated); list receives the Warn-level
// production signals that belong in list_failed.log. Both are nil-safe.
func (c *S3Client) SetLoggers(debug, list *slog.Logger) {
	c.debugLogger = debug
	c.listLogger = list
}

// NewS3Client builds an S3Client from an existing s3.Client and a bucket.
// stats records each call (list_calls / get_calls and the latency of the
// current period on progress lines). cfg is the per-run settings the client
// consults (encoding_type_url, the mp-offset LIST header); nil is treated
// as all-off (used by tests that inject a pre-built client).
func NewS3Client(client *s3.Client, bucket string, stats *Stats, cfg *Config) *S3Client {
	return &S3Client{
		api:    client,
		bucket: bucket,
		stats:  stats,
		cfg:    cfg,
	}
}

// encodingTypeURL reports whether LIST requests carry EncodingType=url (and
// therefore whether the response's key/prefix/marker fields arrive
// URL-encoded on the wire).
func (c *S3Client) encodingTypeURL() bool {
	return c.cfg != nil && c.cfg.EncodingTypeURL
}

// wireDecoder is the "boundary A" egress decoder: when encoding_type_url is
// on, the server URL-encodes key/prefix/marker fields on the wire (probe-
// verified minio semantics: space→'+', '|'→%7C, literal '+'→%2B, '%'→%25,
// '/' literal) and the SDK does NOT decode them. Everything crossing this
// boundary is decoded to raw form exactly once, so the rest of the tool
// (BFS prefixes, pagination markers, per-object keys) only ever sees raw
// keys. With encoding off the decoder is a passthrough — unescaping raw
// values would corrupt keys containing literal %XX/'+' sequences.
//
// A decode failure (stray %XX — server bug) keeps the raw value
// (best-effort: the page request itself succeeded) and Warns exactly once
// per page into listLogger / list_failed.log. The warn is not gated on
// debug_log — production runs need the signal. A mis-decoded marker/prefix
// can skew pagination, so the warn is the operator's cue to stop and probe.
type wireDecoder struct {
	c      *S3Client
	bucket string
	prefix string
	warned bool
}

func (c *S3Client) newWireDecoder(prefix string) *wireDecoder {
	return &wireDecoder{c: c, bucket: c.bucket, prefix: prefix}
}

func (d *wireDecoder) decode(raw string) string {
	if !d.c.encodingTypeURL() || raw == "" {
		return raw
	}
	dec, err := url.QueryUnescape(raw)
	if err != nil {
		if !d.warned {
			d.warned = true
			if d.c.listLogger != nil {
				d.c.listLogger.Warn("wire url decode failed",
					slog.String("bucket", d.bucket),
					slog.String("prefix", d.prefix),
					slog.String("raw", raw),
					slog.Any("err", err))
			}
		}
		return raw
	}
	return dec
}

// ListPage lists one page of objects under prefix, starting at marker.
// A failed request is returned as it came: the worker stays on its node
// for the whole run.
func (c *S3Client) ListPage(ctx context.Context, prefix, marker string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	delimiter := ""
	if delim {
		delimiter = "/"
	}
	result, err := c.listPageOnce(ctx, prefix, marker, delimiter, maxKeys)
	if err != nil {
		return nil, nil, "", err
	}
	dec := c.newWireDecoder(prefix)
	objs := make([]ObjectInfo, 0, len(result.contents))
	for _, o := range result.contents {
		var ownerID string
		if o.Owner != nil {
			ownerID = aws.ToString(o.Owner.ID)
		}
		objs = append(objs, ObjectInfo{
			Key:     dec.decode(aws.ToString(o.Key)),
			ETag:    trimETagQuotes(aws.ToString(o.ETag)),
			Size:    aws.ToInt64(o.Size),
			OwnerID: ownerID,
		})
	}
	prefixes := make([]string, 0, len(result.commonPrefixes))
	for _, cp := range result.commonPrefixes {
		prefixes = append(prefixes, dec.decode(aws.ToString(cp.Prefix)))
	}
	return objs, prefixes, result.next, nil
}

// listResult is the output of one LIST call. `next` is the marker to feed
// back into the next call's marker parameter: the response's NextMarker, or
// the last Contents key when the response has no NextMarker ("" when it was
// not truncated).
type listResult struct {
	contents       []types.Object
	commonPrefixes []types.CommonPrefix
	next           string
}

// listPageOnce issues a single ListObjects (V1) request for one page and
// records its latency against stats. marker is where the page starts: ""
// for the first page, the previous call's `next` for any later one. The
// cursor comes back decoded (see below), so the caller feeds the raw key
// back as the next request's marker.
//
// In multipart_check_mode=offset + is_check the call carries
// withMpOffsetListHeader (see mpoffset.go) — LIST requests only, by
// construction: the option is passed here and nowhere else.
func (c *S3Client) listPageOnce(ctx context.Context, prefix, marker, delimiter string, maxKeys int) (listResult, error) {
	start := time.Now()
	var opts []func(*s3.Options)
	if c.mpOffsetList() {
		opts = append(opts, withMpOffsetListHeader)
	}
	if c.debugLogger != nil {
		c.debugLogger.Debug("list-page req",
			"api", "v1",
			"bucket", c.bucket, "prefix", prefix,
			"marker", marker, "delim", delimiter, "maxKeys", maxKeys)
	}
	input := &s3.ListObjectsInput{
		Bucket: aws.String(c.bucket),
		Prefix: aws.String(prefix),
	}
	if marker != "" {
		input.Marker = aws.String(marker)
	}
	if delimiter != "" {
		input.Delimiter = aws.String(delimiter)
	}
	if maxKeys > 0 {
		input.MaxKeys = aws.Int32(int32(maxKeys))
	}
	if c.encodingTypeURL() {
		input.EncodingType = types.EncodingTypeUrl
	}
	r, err := c.api.ListObjects(ctx, input, opts...)
	if c.stats != nil {
		c.stats.AddListCall(time.Since(start))
	}
	if err != nil {
		if c.debugLogger != nil {
			c.debugLogger.Debug("list-page err",
				"api", "v1",
				"bucket", c.bucket, "prefix", prefix,
				"marker", marker, "delim", delimiter, "maxKeys", maxKeys,
				"req_id", extractRequestID(err), "err", err)
		}
		return listResult{}, err
	}
	next := ""
	if aws.ToBool(r.IsTruncated) {
		// S3 populates NextMarker only when a delimiter is set. With no
		// delimiter the caller must use the last returned key as the
		// next marker. If Contents is empty and IsTruncated is true
		// (theoretically possible with delimiter-only pages), we fall
		// back to "" — the caller stops.
		switch {
		case aws.ToString(r.NextMarker) != "":
			next = aws.ToString(r.NextMarker)
		case len(r.Contents) > 0:
			next = aws.ToString(r.Contents[len(r.Contents)-1].Key)
		}
	}
	// Both next sources (NextMarker and the last Contents key) are real
	// keys and arrive wire-encoded when encoding_type_url is on. Decode
	// at this egress so the caller feeds the raw form back as the next
	// request's marker — an encoded marker round-trip skews the
	// pagination position (probe-verified minio semantics). The next
	// request then carries the raw marker, which the SDK query-encodes
	// per normal HTTP rules.
	next = c.newWireDecoder(prefix).decode(next)
	if c.debugLogger != nil {
		c.debugLogger.Debug("list-page resp",
			"api", "v1",
			"bucket", c.bucket, "prefix", prefix,
			"next", next, "truncated", aws.ToBool(r.IsTruncated),
			"nContents", len(r.Contents), "nCP", len(r.CommonPrefixes))
	}
	return listResult{
		contents:       r.Contents,
		commonPrefixes: r.CommonPrefixes,
		next:           next,
	}, nil
}

// mpOffsetList reports whether this client's LIST requests must carry the
// internal-list-mp-offset header (multipart_check_mode=offset in check
// mode). Backup/check-file modes never issue LISTs, so their calls carrying
// no option is harmless anyway.
func (c *S3Client) mpOffsetList() bool {
	return c.cfg != nil && c.cfg.IsCheck && c.cfg.MultipartCheckMode == MultipartCheckModeOffset
}

// RangeGet returns the first 128 bytes of an object, used to inspect the
// chunked-upload streaming signature header. A failed request is returned
// as it came: the worker stays on its node for the whole run. The call is
// timed once for stats.AddGetCall — one sample per public call.
func (c *S3Client) RangeGet(ctx context.Context, key string) ([]byte, error) {
	start := time.Now()
	defer func() {
		if c.stats != nil {
			c.stats.AddGetCall(time.Since(start))
		}
	}()
	return c.rangeGetAtOnce(ctx, key, 0, 128)
}

// RangeGetAt fetches `length` bytes starting at byte `offset` of an object,
// used by the multipart part check (each part's first 128 bytes are
// inspected for the chunked-upload signature). A failed request is returned
// as it came: the worker stays on its node for the whole run. AddGetCall is
// bumped once per public call.
func (c *S3Client) RangeGetAt(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	start := time.Now()
	defer func() {
		if c.stats != nil {
			c.stats.AddGetCall(time.Since(start))
		}
	}()
	return c.rangeGetAtOnce(ctx, key, offset, length)
}

// rangeGetAtOnce carries no timeout of its own: like every read it is
// bounded by response_header_timeout alone (TestReadsCarryNoTimeoutOfTheirOwn).
func (c *S3Client) rangeGetAtOnce(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	out, err := c.api.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)),
	})
	if err != nil {
		return nil, err
	}
	defer out.Body.Close()
	body, err := io.ReadAll(io.LimitReader(out.Body, length))
	if err != nil {
		return nil, err
	}
	return body, nil
}

// HeadObject returns the object's ETag (quotes stripped), its size and the
// rest of the HEAD answer (see ObjectHead). Used by backup mode:
// isNormalETag on the etag decides regular vs multipart, and the size
// bounds the relay's last part. A failed request is returned as it came:
// the worker stays on its node for the whole run.
func (c *S3Client) HeadObject(ctx context.Context, key string) (ObjectHead, error) {
	head, err := c.headObjectOnce(ctx, key)
	if err != nil {
		return ObjectHead{}, err
	}
	head.ETag = trimETagQuotes(head.ETag)
	return head, nil
}

// headObjectOnce carries no timeout of its own: like every read it is
// bounded by response_header_timeout alone (TestReadsCarryNoTimeoutOfTheirOwn).
func (c *S3Client) headObjectOnce(ctx context.Context, key string) (ObjectHead, error) {
	out, err := c.api.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return ObjectHead{}, err
	}
	// Expires stays the raw string: its value need not be an HTTP date.
	return ObjectHead{
		ETag:                    aws.ToString(out.ETag),
		Size:                    aws.ToInt64(out.ContentLength),
		ContentType:             aws.ToString(out.ContentType),
		CacheControl:            aws.ToString(out.CacheControl),
		ContentDisposition:      aws.ToString(out.ContentDisposition),
		ContentEncoding:         aws.ToString(out.ContentEncoding),
		ContentLanguage:         aws.ToString(out.ContentLanguage),
		Expires:                 aws.ToString(out.ExpiresString),
		WebsiteRedirectLocation: aws.ToString(out.WebsiteRedirectLocation),
		Metadata:                out.Metadata,
		TagCount:                out.TagCount,
	}, nil
}

// DownloadRange opens a streaming ranged GET of length bytes starting at
// start from the client's bound bucket. The caller must Close the reader.
// A 404/5xx surfaces at call time (the SDK issues the GET eagerly), so it
// does not hide inside the reader — mid-read failures after this point
// surface as read errors (the stream cannot be replayed). A failed request
// is returned as it came: the worker stays on its node for the whole run.
func (c *S3Client) DownloadRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, error) {
	if length <= 0 {
		return io.NopCloser(strings.NewReader("")), nil
	}
	return c.downloadRangeOnce(ctx, key, start, length)
}

func (c *S3Client) downloadRangeOnce(ctx context.Context, key string, start, length int64) (io.ReadCloser, error) {
	out, err := c.api.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", start, start+length-1)),
	})
	if err != nil {
		return nil, err
	}
	// ContentLength comes from the response Content-Length. For a 206 it
	// must equal the requested length; anything else would otherwise
	// surface later as a short/over-long part upload with no actionable
	// error.
	if aws.ToInt64(out.ContentLength) != length {
		out.Body.Close()
		return nil, fmt.Errorf("get %s/%s bytes=%d-%d: response Content-Length %d, want %d", c.bucket, key, start, start+length-1, aws.ToInt64(out.ContentLength), length)
	}
	return out.Body, nil
}

// withUnsignedPayload is the per-call option for PUTs whose body is a live
// download stream (the relay paths: PutObjectStream, relay UploadPart). The
// v2 SDK cannot sign a non-seekable body over plain HTTP — the payload-hash
// middleware needs to read and rewind the stream, and the aws-chunked
// trailer escape only engages under TLS — so the wire would fail with
// "request stream is not seekable" before any bytes leave. Swapping the
// payload hash for UNSIGNED-PAYLOAD (x-amz-content-sha256: UNSIGNED-PAYLOAD)
// sends the body raw with no framing and no buffering, which is exactly the
// relay's memory-bounded streaming requirement; the byte-faithfulness of
// the relay is already verified end-to-end by the ETag comparison, not by
// the transport signature.
func withUnsignedPayload(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		return v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware(stack)
	})
}

// withRawExpires is the per-call option for an upload that carries an
// Expires header: the given string goes into the header after the serializer
// ran and before the request is signed, so a value that is not an HTTP date
// goes out unchanged. The callers pass it whenever Expires is non-empty.
func withRawExpires(expires string) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Serialize.Add(middleware.SerializeMiddlewareFunc(
				"RawExpires",
				func(ctx context.Context, in middleware.SerializeInput, next middleware.SerializeHandler) (middleware.SerializeOutput, middleware.Metadata, error) {
					req, ok := in.Request.(*smithyhttp.Request)
					if !ok {
						return middleware.SerializeOutput{}, middleware.Metadata{}, fmt.Errorf("unexpected request type %T", in.Request)
					}
					req.Header.Set("Expires", expires)
					return next.HandleSerialize(ctx, in)
				},
			), middleware.After)
		})
	}
}

// withUnsignedContentHeaders is the per-call option for an upload whose six
// standard content headers go on the wire after the request was signed, so
// that they are not part of the signature. The SDK's default Content-Type
// is dropped before signing; a header the source object has no value for is
// not sent.
func withUnsignedContentHeaders(meta UploadMeta) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			if err := stack.Serialize.Add(middleware.SerializeMiddlewareFunc(
				"DropDefaultContentType",
				func(ctx context.Context, in middleware.SerializeInput, next middleware.SerializeHandler) (middleware.SerializeOutput, middleware.Metadata, error) {
					req, ok := in.Request.(*smithyhttp.Request)
					if !ok {
						return middleware.SerializeOutput{}, middleware.Metadata{}, fmt.Errorf("unexpected request type %T", in.Request)
					}
					req.Header.Del("Content-Type")
					return next.HandleSerialize(ctx, in)
				},
			), middleware.After); err != nil {
				return err
			}
			return stack.Finalize.Insert(middleware.FinalizeMiddlewareFunc(
				"UnsignedContentHeaders",
				func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
					req, ok := in.Request.(*smithyhttp.Request)
					if !ok {
						return middleware.FinalizeOutput{}, middleware.Metadata{}, fmt.Errorf("unexpected request type %T", in.Request)
					}
					for name, value := range map[string]string{
						"Content-Type":        meta.ContentType,
						"Cache-Control":       meta.CacheControl,
						"Content-Disposition": meta.ContentDisposition,
						"Content-Encoding":    meta.ContentEncoding,
						"Content-Language":    meta.ContentLanguage,
						"Expires":             meta.Expires,
					} {
						if value != "" {
							req.Header.Set(name, value)
						}
					}
					return next.HandleFinalize(ctx, in)
				},
			), "Signing", middleware.After)
		})
	}
}

// bytesReadCloser is a request body the SDK can read, rewind and close.
type bytesReadCloser struct{ *bytes.Reader }

func (bytesReadCloser) Close() error { return nil }

// withRawRequestBody is the per-call option that replaces the body the SDK
// serialized with the given bytes. It runs innermost in the Serialize step:
// after the SDK's serializer built a body, before the request is signed.
func withRawRequestBody(body []byte) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Serialize.Add(middleware.SerializeMiddlewareFunc(
				"RawRequestBody",
				func(ctx context.Context, in middleware.SerializeInput, next middleware.SerializeHandler) (middleware.SerializeOutput, middleware.Metadata, error) {
					req, ok := in.Request.(*smithyhttp.Request)
					if !ok {
						return middleware.SerializeOutput{}, middleware.Metadata{}, fmt.Errorf("unexpected request type %T", in.Request)
					}
					req, err := req.SetStream(bytesReadCloser{bytes.NewReader(body)})
					if err != nil {
						return middleware.SerializeOutput{}, middleware.Metadata{}, err
					}
					req.Header.Set("Content-Type", "application/xml")
					in.Request = req
					return next.HandleSerialize(ctx, in)
				},
			), middleware.After)
		})
	}
}

// withRawResponseBody is the per-call option that keeps an answer's body byte
// for byte in *raw. It runs innermost in the Deserialize step: right after
// the round trip, before the SDK's own parser, which gets a fresh reader over
// the same bytes.
func withRawResponseBody(raw *[]byte) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc(
				"RawResponseBody",
				func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
					out, metadata, err := next.HandleDeserialize(ctx, in)
					if err != nil {
						return out, metadata, err
					}
					resp, ok := out.RawResponse.(*smithyhttp.Response)
					if !ok || resp.Body == nil {
						return out, metadata, err
					}
					body, readErr := io.ReadAll(resp.Body)
					resp.Body.Close()
					if readErr != nil {
						return out, metadata, readErr
					}
					*raw = body
					resp.Body = io.NopCloser(bytes.NewReader(body))
					return out, metadata, err
				},
			), middleware.After)
		})
	}
}

// putLocalPartSize is the multipart part size (and the single-PUT
// threshold) for PutObjectLocal.
const putLocalPartSize = int64(16 << 20)

// PutObjectLocal streams the local file at path into bucket/key and returns
// the destination ETag (quotes stripped). Nothing is buffered: the backup
// list archive can be gigabytes (the corrupted-objects list IS the disaster
// artifact), so memory stays bounded by one multipart part regardless of
// file size. Files above putLocalPartSize are re-uploaded as multipart
// parts (bounded to 10000 parts by growing the part size for absurd
// archive sizes) — the archive's ETag has no verifier, so the single-PUT
// pinning PutObjectStream needs does not apply. A failed request is
// returned as it came: the worker stays on its node for the whole run, so
// the upload runs once.
func (c *S3Client) PutObjectLocal(ctx context.Context, bucket, key, path string) (string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	if fi.Size() <= putLocalPartSize {
		return c.putOnce(ctx, bucket, key, f, fi.Size())
	}
	return c.putLocalMultipart(ctx, bucket, key, f, fi.Size())
}

// putOnce streams one single PUT of the whole file. f is seekable, so the
// SDK signs it with a full payload hash (raw body, no chunked framing).
func (c *S3Client) putOnce(ctx context.Context, bucket, key string, f *os.File, size int64) (string, error) {
	out, err := c.api.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          f,
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return "", err
	}
	return trimETagQuotes(aws.ToString(out.ETag)), nil
}

// putLocalMultipart uploads the file as multipart parts read via
// SectionReader (seekable, streamed — never the whole file in memory).
// Any failure aborts the upload so no partial object lingers.
func (c *S3Client) putLocalMultipart(ctx context.Context, bucket, key string, f *os.File, size int64) (string, error) {
	uploadID, err := c.CreateMultipart(ctx, bucket, key, UploadMeta{})
	if err != nil {
		return "", err
	}
	partSize := putLocalPartSize
	if size/partSize > 10000 {
		partSize = (size + 9999) / 10000
	}
	nParts := (size + partSize - 1) / partSize
	parts := make([]UploadedPart, 0, nParts)
	for i := int64(0); i < nParts; i++ {
		off := i * partSize
		length := partSize
		if size-off < length {
			length = size - off
		}
		etag, err := c.UploadPart(ctx, bucket, key, uploadID, int(i)+1, io.NewSectionReader(f, off, length), length)
		if err != nil {
			c.AbortMultipart(ctx, bucket, key, uploadID)
			return "", err
		}
		parts = append(parts, UploadedPart{PartNumber: int(i) + 1, ETag: etag})
	}
	return c.CompleteMultipart(ctx, bucket, key, uploadID, parts)
}

// orNil returns a pointer to s, or nil when s is empty: the value that keeps
// a request header out of the SDK's input.
func orNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// orNilMap returns m, or nil when it has no entries.
func orNilMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return m
}

// signsContentHeaders reports whether an upload's six standard content
// headers take part in the signature (sigv4_sign_content_headers).
func (c *S3Client) signsContentHeaders() bool {
	return c.cfg != nil && c.cfg.SigV4SignContentHeaders
}

// PutObjectStream uploads r to bucket/key without buffering it in memory.
// The caller's reader is a live download stream that cannot be replayed, so
// any failure — a dead node among them — is returned to the caller as it
// came.
//
// The aws SDK's PutObject is always a single PUT (no auto multipart), which
// is exactly the relay's requirement: a multipart destination ETag
// (md5-of-part-md5s-N) could never match the source regular object's plain
// MD5, so every large regular relay would fail the ETag verification.
// Regular objects are single-PUT uploads by definition, so >5GiB cannot
// legitimately occur; if one somehow did, the server rejects the oversized
// single PUT at upload time instead of succeeding as multipart and failing
// ETag verification after the bytes were already transferred.
//
// meta is what the request carries besides the bytes (see UploadMeta); an
// empty field stays off the wire.
func (c *S3Client) PutObjectStream(ctx context.Context, bucket, key string, r io.Reader, size int64, meta UploadMeta) (string, error) {
	opts := []func(*s3.Options){withUnsignedPayload}
	input := &s3.PutObjectInput{
		Bucket:                  aws.String(bucket),
		Key:                     aws.String(key),
		Body:                    r,
		ContentLength:           aws.Int64(size),
		WebsiteRedirectLocation: orNil(meta.WebsiteRedirectLocation),
		Metadata:                orNilMap(meta.Metadata),
		Tagging:                 orNil(meta.Tagging),
	}
	if c.signsContentHeaders() {
		input.ContentType = orNil(meta.ContentType)
		input.CacheControl = orNil(meta.CacheControl)
		input.ContentDisposition = orNil(meta.ContentDisposition)
		input.ContentEncoding = orNil(meta.ContentEncoding)
		input.ContentLanguage = orNil(meta.ContentLanguage)
		if meta.Expires != "" {
			opts = append(opts, withRawExpires(meta.Expires))
		}
	} else {
		opts = append(opts, withUnsignedContentHeaders(meta))
	}
	out, err := c.api.PutObject(ctx, input, opts...)
	if err != nil {
		return "", err
	}
	return trimETagQuotes(aws.ToString(out.ETag)), nil
}

// CreateMultipart starts a multipart upload in bucket/key and returns the
// upload ID. meta is what the request carries besides the key (see
// UploadMeta); an empty field stays off the wire.
func (c *S3Client) CreateMultipart(ctx context.Context, bucket, key string, meta UploadMeta) (string, error) {
	input := &s3.CreateMultipartUploadInput{
		Bucket:                  aws.String(bucket),
		Key:                     aws.String(key),
		WebsiteRedirectLocation: orNil(meta.WebsiteRedirectLocation),
		Metadata:                orNilMap(meta.Metadata),
		Tagging:                 orNil(meta.Tagging),
	}
	var opts []func(*s3.Options)
	if c.signsContentHeaders() {
		input.ContentType = orNil(meta.ContentType)
		input.CacheControl = orNil(meta.CacheControl)
		input.ContentDisposition = orNil(meta.ContentDisposition)
		input.ContentEncoding = orNil(meta.ContentEncoding)
		input.ContentLanguage = orNil(meta.ContentLanguage)
		if meta.Expires != "" {
			opts = append(opts, withRawExpires(meta.Expires))
		}
	} else {
		opts = append(opts, withUnsignedContentHeaders(meta))
	}
	out, err := c.api.CreateMultipartUpload(ctx, input, opts...)
	if err != nil {
		return "", err
	}
	return aws.ToString(out.UploadId), nil
}

// UploadPart streams one part (partNum is 1-based) of a multipart upload
// and returns the part's ETag. The reader is NOT replayable: a request
// that fails is returned as it came and the caller aborts the upload.
func (c *S3Client) UploadPart(ctx context.Context, bucket, key, uploadID string, partNum int, r io.Reader, size int64) (string, error) {
	out, err := c.api.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(int32(partNum)),
		Body:          r,
		ContentLength: aws.Int64(size),
	}, withUnsignedPayload)
	if err != nil {
		return "", err
	}
	return trimETagQuotes(aws.ToString(out.ETag)), nil
}

// CompleteMultipart commits the multipart upload and returns the
// destination object's ETag.
func (c *S3Client) CompleteMultipart(ctx context.Context, bucket, key, uploadID string, parts []UploadedPart) (string, error) {
	cp := make([]types.CompletedPart, len(parts))
	for i, p := range parts {
		cp[i] = types.CompletedPart{
			PartNumber: aws.Int32(int32(p.PartNumber)),
			ETag:       aws.String(p.ETag),
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	out, err := c.api.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(bucket),
		Key:             aws.String(key),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: cp},
	})
	if err != nil {
		return "", err
	}
	return trimETagQuotes(aws.ToString(out.ETag)), nil
}

// AbortMultipart discards an in-progress multipart upload.
func (c *S3Client) AbortMultipart(ctx context.Context, bucket, key, uploadID string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err := c.api.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
	})
	return err
}

// GetObjectTagging returns the object's tags in the order the answer lists
// them. A failed request is returned as it came.
func (c *S3Client) GetObjectTagging(ctx context.Context, key string) ([]Tag, error) {
	out, err := c.api.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, err
	}
	tags := make([]Tag, 0, len(out.TagSet))
	for _, t := range out.TagSet {
		tags = append(tags, Tag{Key: aws.ToString(t.Key), Value: aws.ToString(t.Value)})
	}
	return tags, nil
}

// GetObjectACL returns the answer's body of the object's access permissions,
// byte for byte — what PutObjectACL writes back is what the storage gave —
// and the policy the SDK parsed from it, for comparing two answers whose
// bytes differ. An answer the SDK's own parser rejects is an error and its
// bytes are not returned.
func (c *S3Client) GetObjectACL(ctx context.Context, key string) ([]byte, *types.AccessControlPolicy, error) {
	var body []byte
	out, err := c.api.GetObjectAcl(ctx, &s3.GetObjectAclInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}, withRawResponseBody(&body))
	if err != nil {
		return nil, nil, err
	}
	return body, &types.AccessControlPolicy{Owner: out.Owner, Grants: out.Grants}, nil
}

// PutObjectACL writes acl as the access permissions of bucket/key, unchanged.
func (c *S3Client) PutObjectACL(ctx context.Context, bucket, key string, acl []byte) error {
	_, err := c.api.PutObjectAcl(ctx, &s3.PutObjectAclInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		// Only its presence matters: it makes the SDK serialize a body, which
		// withRawRequestBody then replaces with acl.
		AccessControlPolicy: &types.AccessControlPolicy{},
	}, withRawRequestBody(acl))
	return err
}

var _ S3API = (*S3Client)(nil)
