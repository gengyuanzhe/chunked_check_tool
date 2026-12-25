package main

// FakeS3 — the in-memory S3API test double (moved here from s3client.go so
// the production file carries no test scaffolding; scriptedS3 in
// lister_test.go and countingS3 in walker_test.go are its siblings).

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"sort"
	"strings"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// fakeS3Err builds an error shaped like the ones the aws SDK returns for a
// failed S3 call: a smithy.OperationError wrapping an *awshttp.ResponseError
// (carrying the HTTP response) wrapping the API error. Production code
// inspects it via errors.As on *awshttp.ResponseError (status, request id)
// and smithy.APIError (S3 error code) — both unwrap paths work on this
// builder, so tests exercise the real extraction logic.
func fakeS3Err(status int, code, msg, reqID string) error {
	h := http.Header{}
	h.Set("x-amz-request-id", reqID) // Set canonicalizes the key; a raw lowercase map key would be invisible to Header.Get
	return &smithy.OperationError{
		ServiceID:     "S3",
		OperationName: "HeadObject",
		Err: &awshttp.ResponseError{
			ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{
					StatusCode: status,
					Header:     h,
				}},
				Err: &smithy.GenericAPIError{Code: code, Message: msg},
			},
			RequestID: reqID,
		},
	}
}

// FakeS3 is an in-memory S3API for testing.
type FakeS3 struct {
	Objects        []ObjectInfo
	CommonPrefixes []string
	NextMarker     string
	Body           []byte
	Err            error
	// FailNext, when non-nil, causes the next ListPage call to return
	// this error and then clears it — a switch that makes exactly the
	// next call fail.
	FailNext error
	// Calls counts ListPage invocations.
	Calls int
	// RangeGetHandler, when non-nil, is invoked by RangeGetAt to return
	// per-offset bodies. Used by multipart-check tests to give each part
	// probe its own bytes.
	// When nil, RangeGetAt returns Body (same as RangeGet).
	RangeGetHandler func(offset, length int64) ([]byte, error)

	// Heads maps key → HEAD result. A missing key returns HeadErr (or a
	// default normal ETag with size 1 when HeadErr is nil) so tests only
	// set what they care about.
	Heads   map[string]HeadInfo
	HeadErr error

	// RelayBodies maps key → full object content served by DownloadRange
	// (ranged). Falls back to Body for unset keys. DownloadErr, when
	// non-nil, fails every DownloadRange call.
	RelayBodies map[string][]byte
	DownloadErr error

	// Multipart lifecycle knobs and state. CreateErr/UploadErr/CompleteErr
	// fail the respective call. Uploads tracks in-progress part content;
	// Completed/Aborted record outcomes for assertion; Creates records the
	// CreateMultipart calls.
	CreateErr   error
	UploadErr   error
	CompleteErr error
	Uploads     map[string]map[int][]byte
	nextUpload  int
	Completed   []FakeCompletedUpload
	Aborted     []string
	Creates     []FakeCreateCall

	// PutErr, when non-nil, makes PutObjectStream/PutObjectLocal fail.
	// Calls are recorded in Puts for assertion.
	PutErr error
	Puts   []PutCall

	// Tags maps key → the tags GetObjectTagging answers; TagErr fails every
	// call. ACLs maps key → the bytes GetObjectACL answers, a key it does not
	// hold answers defaultACL; ACLErr fails every call. ACLPolicies maps key →
	// the policy GetObjectACL answers next to the bytes; a key it does not
	// hold answers none. ACLPuts records the PutObjectACL calls, PutACLErr
	// fails them.
	Tags        map[string][]Tag
	TagErr      error
	ACLs        map[string][]byte
	ACLPolicies map[string]*types.AccessControlPolicy
	ACLErr      error
	ACLPuts     []FakeACLPut
	PutACLErr   error

	// Seq records, in order, the name of every request the fake answered:
	// "head", "tagging", "acl", "put", "create", "part", "complete",
	// "putacl". A request that fails is recorded too.
	Seq []string
}

// defaultACL is what FakeS3 answers for a key it has no ACLs entry for: the
// owner and one FULL_CONTROL grant.
var defaultACL = []byte(`<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>owner-id</ID><DisplayName>owner</DisplayName></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>owner-id</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>`)

// HeadInfo is the FakeS3 HEAD result.
type HeadInfo struct {
	ETag string
	Size int64
	Meta ObjectHead // the rest of the HEAD answer; ETag and Size come from the fields above
}

// FakeCompletedUpload records one completed multipart upload: the combined
// ETag and the per-part content keyed by part number.
type FakeCompletedUpload struct {
	Bucket string
	Key    string
	ETag   string
	Parts  map[int][]byte
}

// PutCall records one FakeS3 upload invocation (PutObjectStream or
// PutObjectLocal).
type PutCall struct {
	Bucket  string
	Key     string
	Content string
	Meta    UploadMeta // what PutObjectStream was given; zero for PutObjectLocal
}

// FakeCreateCall records one FakeS3 CreateMultipart invocation.
type FakeCreateCall struct {
	Bucket string
	Key    string
	Meta   UploadMeta
}

// FakeACLPut records one FakeS3 PutObjectACL invocation.
type FakeACLPut struct {
	Bucket string
	Key    string
	XML    []byte
}

func (f *FakeS3) ListPage(ctx context.Context, prefix, marker string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	f.Calls++
	if f.FailNext != nil {
		err := f.FailNext
		f.FailNext = nil
		return nil, nil, "", err
	}
	if f.Err != nil {
		return nil, nil, "", f.Err
	}
	return f.Objects, f.CommonPrefixes, f.NextMarker, nil
}

func (f *FakeS3) RangeGet(ctx context.Context, key string) ([]byte, error) {
	if f.Err != nil {
		return nil, f.Err
	}
	return f.Body, nil
}

func (f *FakeS3) RangeGetAt(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if f.Err != nil {
		return nil, f.Err
	}
	if f.RangeGetHandler != nil {
		return f.RangeGetHandler(offset, length)
	}
	return f.Body, nil
}

func (f *FakeS3) HeadObject(ctx context.Context, key string) (ObjectHead, error) {
	f.Seq = append(f.Seq, "head")
	if f.HeadErr != nil {
		return ObjectHead{}, f.HeadErr
	}
	if h, ok := f.Heads[key]; ok {
		h.Meta.ETag = h.ETag
		h.Meta.Size = h.Size
		return h.Meta, nil
	}
	// Default: a normal 32-hex ETag so unset keys behave as regular objects.
	return ObjectHead{ETag: "0123456789abcdef0123456789abcdef", Size: 1}, nil
}

func (f *FakeS3) DownloadRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, error) {
	if f.DownloadErr != nil {
		return nil, f.DownloadErr
	}
	body := f.Body
	if b, ok := f.RelayBodies[key]; ok {
		body = b
	}
	if start < 0 || start >= int64(len(body)) {
		return io.NopCloser(strings.NewReader("")), nil
	}
	end := start + length
	if end > int64(len(body)) {
		end = int64(len(body))
	}
	return io.NopCloser(bytes.NewReader(body[start:end])), nil
}

// recordPut drains r, records the call, and returns the MD5 etag (or the
// injected PutErr). Shared by PutObjectStream and PutObjectLocal.
func (f *FakeS3) recordPut(bucket, key string, r io.Reader, meta UploadMeta) (string, error) {
	body, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	f.Puts = append(f.Puts, PutCall{Bucket: bucket, Key: key, Content: string(body), Meta: meta})
	if f.PutErr != nil {
		return "", f.PutErr
	}
	return fmt.Sprintf("%x", md5.Sum(body)), nil
}

func (f *FakeS3) PutObjectStream(ctx context.Context, bucket, key string, r io.Reader, size int64, meta UploadMeta) (string, error) {
	f.Seq = append(f.Seq, "put")
	return f.recordPut(bucket, key, r, meta)
}

// PutObjectLocal reads the local file — a real disk read, matching what the
// production method streams — and records it like a streamed put.
func (f *FakeS3) PutObjectLocal(ctx context.Context, bucket, key, path string) (string, error) {
	fh, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer fh.Close()
	return f.recordPut(bucket, key, fh, UploadMeta{})
}

func (f *FakeS3) CreateMultipart(ctx context.Context, bucket, key string, meta UploadMeta) (string, error) {
	f.Seq = append(f.Seq, "create")
	f.Creates = append(f.Creates, FakeCreateCall{Bucket: bucket, Key: key, Meta: meta})
	if f.CreateErr != nil {
		return "", f.CreateErr
	}
	if f.Uploads == nil {
		f.Uploads = map[string]map[int][]byte{}
	}
	f.nextUpload++
	id := fmt.Sprintf("up-%d", f.nextUpload)
	f.Uploads[id] = map[int][]byte{}
	return id, nil
}

func (f *FakeS3) UploadPart(ctx context.Context, bucket, key, uploadID string, partNum int, r io.Reader, size int64) (string, error) {
	f.Seq = append(f.Seq, "part")
	if f.UploadErr != nil {
		return "", f.UploadErr
	}
	parts, ok := f.Uploads[uploadID]
	if !ok {
		return "", fmt.Errorf("unknown uploadID %q", uploadID)
	}
	body, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	parts[partNum] = body
	return fmt.Sprintf("%x", md5.Sum(body)), nil
}

func (f *FakeS3) CompleteMultipart(ctx context.Context, bucket, key, uploadID string, parts []UploadedPart) (string, error) {
	f.Seq = append(f.Seq, "complete")
	if f.CompleteErr != nil {
		return "", f.CompleteErr
	}
	stored, ok := f.Uploads[uploadID]
	if !ok {
		return "", fmt.Errorf("unknown uploadID %q", uploadID)
	}
	content := make(map[int][]byte, len(parts))
	for _, p := range parts {
		body, ok := stored[p.PartNumber]
		if !ok {
			return "", fmt.Errorf("part %d not uploaded", p.PartNumber)
		}
		content[p.PartNumber] = body
	}
	etag := multipartETag(content)
	delete(f.Uploads, uploadID)
	f.Completed = append(f.Completed, FakeCompletedUpload{Bucket: bucket, Key: key, ETag: etag, Parts: content})
	return etag, nil
}

func (f *FakeS3) AbortMultipart(ctx context.Context, bucket, key, uploadID string) error {
	delete(f.Uploads, uploadID)
	f.Aborted = append(f.Aborted, uploadID)
	return nil
}

func (f *FakeS3) GetObjectTagging(ctx context.Context, key string) ([]Tag, error) {
	f.Seq = append(f.Seq, "tagging")
	if f.TagErr != nil {
		return nil, f.TagErr
	}
	return f.Tags[key], nil
}

func (f *FakeS3) GetObjectACL(ctx context.Context, key string) ([]byte, *types.AccessControlPolicy, error) {
	f.Seq = append(f.Seq, "acl")
	if f.ACLErr != nil {
		return nil, nil, f.ACLErr
	}
	if acl, ok := f.ACLs[key]; ok {
		return acl, f.ACLPolicies[key], nil
	}
	return defaultACL, f.ACLPolicies[key], nil
}

func (f *FakeS3) PutObjectACL(ctx context.Context, bucket, key string, acl []byte) error {
	f.Seq = append(f.Seq, "putacl")
	f.ACLPuts = append(f.ACLPuts, FakeACLPut{Bucket: bucket, Key: key, XML: acl})
	return f.PutACLErr
}

// multipartETag computes the S3 multipart ETag over the parts: the MD5 of
// the concatenated per-part binary MD5s, suffixed with the part count.
func multipartETag(parts map[int][]byte) string {
	nums := make([]int, 0, len(parts))
	for n := range parts {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	h := md5.New()
	for _, n := range nums {
		sum := md5.Sum(parts[n])
		h.Write(sum[:])
	}
	return fmt.Sprintf("%x-%d", h.Sum(nil), len(nums))
}

var _ S3API = (*FakeS3)(nil)

// newBackupTwin returns the FakeS3 that stands for the backup bucket next to
// f: it answers the reads of the backup object with what f answers for the
// source object. A test that wants the backup bucket to hold something else
// changes the twin.
func newBackupTwin(f *FakeS3) *FakeS3 {
	return &FakeS3{
		Heads:       maps.Clone(f.Heads),
		Tags:        maps.Clone(f.Tags),
		ACLs:        maps.Clone(f.ACLs),
		ACLPolicies: maps.Clone(f.ACLPolicies),
	}
}
