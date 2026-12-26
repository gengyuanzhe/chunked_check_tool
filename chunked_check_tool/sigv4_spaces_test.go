// sigv4_spaces_test.go — the signature over header values with consecutive
// spaces, against a stub that verifies the way the storage does.
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// storageVerifies recomputes the signature of a received request the way the
// storage does and compares it with the one in the Authorization header:
// collapse says whether consecutive spaces in a header value are folded
// into one. Every value of a repeated header is cleaned on its own and the
// values are joined with a comma; the host loses spaces at its edges only.
// It shares no code with sigv4_spaces.go.
func storageVerifies(r *http.Request, sk string, collapse bool) bool {
	rest, ok := strings.CutPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ")
	if !ok {
		return false
	}
	var scope, signedHeaders, signature string
	for _, field := range strings.Split(rest, ", ") {
		switch {
		case strings.HasPrefix(field, "Credential="):
			cred := strings.TrimPrefix(field, "Credential=")
			scope = cred[strings.Index(cred, "/")+1:]
		case strings.HasPrefix(field, "SignedHeaders="):
			signedHeaders = strings.TrimPrefix(field, "SignedHeaders=")
		case strings.HasPrefix(field, "Signature="):
			signature = strings.TrimPrefix(field, "Signature=")
		}
	}
	if scope == "" || signedHeaders == "" || signature == "" {
		return false
	}
	space := func(r rune) bool { return r == ' ' }
	var canonicalHeaders strings.Builder
	for _, name := range strings.Split(signedHeaders, ";") {
		values := r.Header.Values(name)
		switch name {
		case "host":
			values = []string{r.Host}
		case "content-length":
			values = []string{strconv.FormatInt(r.ContentLength, 10)}
		}
		cleaned := make([]string, len(values))
		for i, value := range values {
			if collapse {
				value = strings.Join(strings.FieldsFunc(value, space), " ")
			}
			if name == "host" {
				value = strings.Trim(value, " ")
			} else {
				value = strings.TrimSpace(value)
			}
			cleaned[i] = value
		}
		canonicalHeaders.WriteString(name + ":" + strings.Join(cleaned, ",") + "\n")
	}
	encode := func(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }
	type pair struct{ k, v string }
	var pairs []pair
	for k, values := range r.URL.Query() {
		for _, v := range values {
			pairs = append(pairs, pair{encode(k), encode(v)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	query := make([]string, len(pairs))
	for i, p := range pairs {
		query[i] = p.k + "=" + p.v
	}
	canonical := strings.Join([]string{
		r.Method, r.URL.EscapedPath(), strings.Join(query, "&"),
		canonicalHeaders.String(), signedHeaders, r.Header.Get("X-Amz-Content-Sha256"),
	}, "\n")
	sum := sha256.Sum256([]byte(canonical))
	hmacOf := func(key []byte, data string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(data))
		return m.Sum(nil)
	}
	scopeParts := strings.Split(scope, "/") // date/region/service/aws4_request
	key := hmacOf([]byte("AWS4"+sk), r.Header.Get("X-Amz-Date")[:8])
	key = hmacOf(key, scopeParts[1])
	key = hmacOf(key, scopeParts[2])
	key = hmacOf(key, "aws4_request")
	toSign := strings.Join([]string{"AWS4-HMAC-SHA256", r.Header.Get("X-Amz-Date"), scope, hex.EncodeToString(sum[:])}, "\n")
	return hex.EncodeToString(hmacOf(key, toSign)) == signature
}

// verifyingServer is a stub S3 that answers 200 only when the request's
// signature verifies the way a storage with that switch does, and 403
// otherwise. seen, when given, receives the headers of the last request.
func verifyingServer(t *testing.T, collapse bool, seen *http.Header) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if seen != nil {
			*seen = r.Header.Clone()
		}
		hash := r.Header.Get("X-Amz-Content-Sha256")
		ok := storageVerifies(r, "sk", collapse)
		if ok && hash != "UNSIGNED-PAYLOAD" {
			sum := sha256.Sum256(body)
			ok = hex.EncodeToString(sum[:]) == hash
		}
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `<Error><Code>SignatureDoesNotMatch</Code></Error>`)
			return
		}
		q := r.URL.Query()
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.Header().Set("Content-Type", "application/xml")
		switch {
		case r.Method == "GET" && q.Has("tagging"):
			io.WriteString(w, `<Tagging><TagSet/></Tagging>`)
		case r.Method == "GET" && q.Has("acl"):
			io.WriteString(w, `<AccessControlPolicy><Owner><ID>o</ID></Owner><AccessControlList/></AccessControlPolicy>`)
		case r.Method == "POST" && q.Has("uploads"):
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == "GET":
			io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// spacesTestClient builds a client for srv; keep adds the option that signs
// header values without collapsing their consecutive spaces, and extra
// options are added to the client's own.
func spacesTestClient(t *testing.T, srv *httptest.Server, keep bool, extra ...func(*middleware.Stack) error) *s3.Client {
	t.Helper()
	var opts []func(*middleware.Stack) error
	if keep {
		opts = append(opts, withoutSpaceCollapsing("sk"))
	}
	opts = append(opts, extra...)
	c, err := NewAWSClient(strings.TrimPrefix(srv.URL, "http://"), "ak", "sk", false, 0, 0, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// repeatedHeader adds a header that carries each of the given values, as a
// client middleware can.
func repeatedHeader(values ...string) func(*middleware.Stack) error {
	return func(stack *middleware.Stack) error {
		return stack.Build.Add(middleware.BuildMiddlewareFunc("RepeatedHeader",
			func(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
				if req, ok := in.Request.(*smithyhttp.Request); ok {
					for _, v := range values {
						req.Header.Add("X-Amz-Meta-Multi", v)
					}
				}
				return next.HandleBuild(ctx, in)
			}), middleware.After)
	}
}

// TestSigV4SpacesLeavesTheSDKSignatureAlone — requests whose signed header
// values the SDK's cleaning does not change carry the SDK's signature: a
// storage verifies them whether it collapses consecutive spaces or not, with
// or without the option.
func TestSigV4SpacesLeavesTheSDKSignatureAlone(t *testing.T) {
	ctx := context.Background()
	bucket, key := aws.String("b"), aws.String("dir one/a  b.txt")
	meta := map[string]string{"note": "team a", "batch": "2026 12"}
	body := []byte("hello world")
	requests := []struct {
		name string
		do   func(*s3.Client) error
	}{
		{"HEAD", func(c *s3.Client) error {
			_, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
			return err
		}},
		{"LIST", func(c *s3.Client) error {
			_, err := c.ListObjects(ctx, &s3.ListObjectsInput{Bucket: bucket, Prefix: aws.String("dir one/"),
				Marker: key, Delimiter: aws.String("/"), MaxKeys: aws.Int32(10)})
			return err
		}},
		{"GET ?tagging", func(c *s3.Client) error {
			_, err := c.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: bucket, Key: key})
			return err
		}},
		{"GET ?acl", func(c *s3.Client) error {
			_, err := c.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: bucket, Key: key})
			return err
		}},
		{"PutObject", func(c *s3.Client) error {
			_, err := c.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: bytes.NewReader(body),
				ContentLength: aws.Int64(int64(len(body))), ContentType: aws.String("image/jpeg"),
				CacheControl: aws.String("max-age=3600, must-revalidate"), Metadata: meta})
			return err
		}},
		{"CreateMultipartUpload", func(c *s3.Client) error {
			_, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: bucket, Key: key,
				ContentType: aws.String("image/jpeg"), Metadata: meta})
			return err
		}},
		{"UploadPart", func(c *s3.Client) error {
			_, err := c.UploadPart(ctx, &s3.UploadPartInput{Bucket: bucket, Key: key, UploadId: aws.String("u1"),
				PartNumber: aws.Int32(1), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
			return err
		}},
		{"PutObjectAcl", func(c *s3.Client) error {
			_, err := c.PutObjectAcl(ctx, &s3.PutObjectAclInput{Bucket: bucket, Key: key, AccessControlPolicy: &types.AccessControlPolicy{
				Owner: &types.Owner{ID: aws.String("owner-id")},
				Grants: []types.Grant{{
					Grantee:    &types.Grantee{Type: types.Type("CanonicalUser"), ID: aws.String("other-id")},
					Permission: types.PermissionRead,
				}},
			}})
			return err
		}},
	}
	for _, storage := range []struct {
		name     string
		collapse bool
	}{{"a storage that collapses consecutive spaces", true}, {"a storage that keeps them", false}} {
		for _, keep := range []bool{false, true} {
			for _, rq := range requests {
				srv := verifyingServer(t, storage.collapse, nil)
				if err := rq.do(spacesTestClient(t, srv, keep)); err != nil {
					t.Errorf("%s, %s, option %t: %v", rq.name, storage.name, keep, err)
				}
			}
		}
	}
}

// TestSigV4SpacesResignsAValueWithConsecutiveSpaces — a value with two
// spaces in a row: the SDK's signature is refused by a storage that keeps
// the spaces, the option's signature is refused by a storage that collapses
// them, and either storage accepts the one that matches. The header on the
// wire keeps both spaces.
func TestSigV4SpacesResignsAValueWithConsecutiveSpaces(t *testing.T) {
	put := func(c *s3.Client) error {
		_, err := c.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String("b"), Key: aws.String("dir one/文件 a  b.txt"), Body: bytes.NewReader([]byte("hello")), ContentLength: aws.Int64(5),
			Metadata:     map[string]string{"note": "a  b"},
			CacheControl: aws.String("max-age=3600,  must-revalidate"),
		})
		return err
	}
	for _, tc := range []struct {
		name           string
		collapse, keep bool
		wantErr        bool
	}{
		{"the SDK's signature, a storage that collapses", true, false, false},
		{"the SDK's signature, a storage that keeps the spaces", false, false, true},
		{"the re-signed request, a storage that keeps the spaces", false, true, false},
		{"the re-signed request, a storage that collapses", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen http.Header
			srv := verifyingServer(t, tc.collapse, &seen)
			err := put(spacesTestClient(t, srv, tc.keep))
			if (err != nil) != tc.wantErr {
				t.Fatalf("PutObject error = %v, want an error: %t", err, tc.wantErr)
			}
			if got := seen.Get("X-Amz-Meta-Note"); got != "a  b" {
				t.Errorf("the header on the wire = %q, want both spaces kept", got)
			}
			if got := seen.Get("Cache-Control"); got != "max-age=3600,  must-revalidate" {
				t.Errorf("the header on the wire = %q, want both spaces kept", got)
			}
		})
	}
}

// TestSigV4SpacesSkipsUnsignedOrForeignAuthorization — a request the
// middleware cannot read a SigV4 signature from is left as it is.
func TestSigV4SpacesSkipsUnsignedOrForeignAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header http.Header
	}{
		{"no Authorization", http.Header{"X-Amz-Date": {"20261225T101112Z"}, "X-Amz-Content-Sha256": {"UNSIGNED-PAYLOAD"}, "X-Amz-Meta-Note": {"a  b"}}},
		{"another scheme", http.Header{"Authorization": {"Basic abc"}, "X-Amz-Date": {"20261225T101112Z"}, "X-Amz-Content-Sha256": {"UNSIGNED-PAYLOAD"}, "X-Amz-Meta-Note": {"a  b"}}},
		{"no date", http.Header{"Authorization": {"AWS4-HMAC-SHA256 Credential=ak/20261225/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-meta-note, Signature=00"}, "X-Amz-Content-Sha256": {"UNSIGNED-PAYLOAD"}, "X-Amz-Meta-Note": {"a  b"}}},
		{"no payload hash", http.Header{"Authorization": {"AWS4-HMAC-SHA256 Credential=ak/20261225/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-meta-note, Signature=00"}, "X-Amz-Date": {"20261225T101112Z"}, "X-Amz-Meta-Note": {"a  b"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := http.NewRequest("PUT", "http://127.0.0.1:9000/b/k", strings.NewReader("x"))
			r.Header = tc.header
			before := r.Header.Get("Authorization")
			resignWithoutCollapsing(r, "sk")
			if got := r.Header.Get("Authorization"); got != before {
				t.Errorf("Authorization = %q, want it untouched (%q)", got, before)
			}
		})
	}
}

// TestSigV4SpacesAppliesToTheBackupRelay — the production wiring: a worker
// built from a config with the switch off re-signs the relay's own upload (a
// body that cannot be rewound, UNSIGNED-PAYLOAD), and one built with the
// switch on sends the SDK's signature, which a storage that keeps the spaces
// refuses.
func TestSigV4SpacesAppliesToTheBackupRelay(t *testing.T) {
	for _, tc := range []struct {
		name     string
		collapse bool
		wantErr  bool
	}{
		{"the switch on", true, true},
		{"the switch off", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen http.Header
			srv := verifyingServer(t, false, &seen)
			cfg := &Config{
				Endpoints: []string{strings.TrimPrefix(srv.URL, "http://")}, Scheme: "http", AK: "ak", SK: "sk",
				SigV4CollapseSpaces: tc.collapse,
			}
			w := newWorker(cfg, 0, "src", NewStats(), nil, nil, nil)
			_, err := w.PutObjectStream(context.Background(), "dst", "k", io.NopCloser(strings.NewReader("hello")), 5,
				UploadMeta{Metadata: map[string]string{"note": "a  b"}})
			if (err != nil) != tc.wantErr {
				t.Fatalf("PutObjectStream error = %v, want an error: %t", err, tc.wantErr)
			}
			if got := seen.Get("X-Amz-Meta-Note"); got != "a  b" {
				t.Errorf("the header on the wire = %q, want both spaces kept", got)
			}
		})
	}
}

// TestSigV4SpacesResignsEveryValueOfARepeatedHeader — a header that carries
// two values: the SDK cleans each value on its own and signs them joined
// with a comma, and so does the option. A storage that keeps the spaces
// accepts the option's signature and refuses the SDK's; one that collapses
// them does the reverse. Both values reach the storage.
func TestSigV4SpacesResignsEveryValueOfARepeatedHeader(t *testing.T) {
	put := func(c *s3.Client) error {
		_, err := c.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String("b"), Key: aws.String("k"), Body: bytes.NewReader([]byte("hello")), ContentLength: aws.Int64(5),
		})
		return err
	}
	for _, tc := range []struct {
		name           string
		collapse, keep bool
		wantErr        bool
	}{
		{"the SDK's signature, a storage that collapses", true, false, false},
		{"the SDK's signature, a storage that keeps the spaces", false, false, true},
		{"the re-signed request, a storage that keeps the spaces", false, true, false},
		{"the re-signed request, a storage that collapses", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen http.Header
			srv := verifyingServer(t, tc.collapse, &seen)
			err := put(spacesTestClient(t, srv, tc.keep, repeatedHeader("a  b ", " c")))
			if (err != nil) != tc.wantErr {
				t.Fatalf("PutObject error = %v, want an error: %t", err, tc.wantErr)
			}
			if got := seen.Values("X-Amz-Meta-Multi"); len(got) != 2 || !strings.Contains(got[0], "a  b") {
				t.Errorf("the header on the wire = %q, want two values, the first with both spaces", got)
			}
		})
	}
}

// TestSigV4SpacesCleansEachValueTheWayTheSDKDoes — requests signed by the
// SDK's own signer: the option re-signs exactly when the SDK's cleaning
// would change a value, and what it signs verifies against a storage that
// keeps the spaces. The host is the one header whose edges lose spaces only.
func TestSigV4SpacesCleansEachValueTheWayTheSDKDoes(t *testing.T) {
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	creds := aws.Credentials{AccessKeyID: "ak", SecretAccessKey: "sk"}
	when := time.Date(2026, 12, 25, 10, 11, 12, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		host    string
		header  http.Header
		resigns bool
	}{
		{"two values that only lose their edge spaces, beside a value with two spaces", "", http.Header{"X-Amz-Meta-Multi": {"a ", " b"}, "X-Amz-Meta-Note": {"x  y"}}, true},
		{"two values, one with two spaces inside", "", http.Header{"X-Amz-Meta-Multi": {"a  b ", " c"}}, true},
		{"a value with tabs at its edges", "", http.Header{"X-Amz-Meta-Note": {"\ta  b\t"}}, true},
		{"a host with a tab at its edge", "127.0.0.1:9000\t", http.Header{"X-Amz-Meta-Note": {"a  b"}}, true},
		{"values the SDK leaves alone", "", http.Header{"X-Amz-Meta-Note": {"team a", "a\t\tb"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := http.NewRequest("PUT", "http://127.0.0.1:9000/b/k", strings.NewReader("x"))
			r.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
			for name, values := range tc.header {
				for _, v := range values {
					r.Header.Add(name, v)
				}
			}
			if tc.host != "" {
				r.Host = tc.host
			}
			if err := signer.SignHTTP(context.Background(), creds, r, "UNSIGNED-PAYLOAD", "s3", "us-east-1", when); err != nil {
				t.Fatal(err)
			}
			before := r.Header.Get("Authorization")
			resignWithoutCollapsing(r, "sk")
			if resigned := r.Header.Get("Authorization") != before; resigned != tc.resigns {
				t.Fatalf("re-signed = %t, want %t", resigned, tc.resigns)
			}
			if !storageVerifies(r, "sk", false) {
				t.Errorf("the signature does not verify against a storage that keeps the spaces")
			}
		})
	}
}
