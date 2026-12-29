// s3client_content_headers_test.go — the six standard content headers of a
// backup upload: signed, or on the wire without being part of the signature.
package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/smithy-go/middleware"
)

// contentHeadersTestClient builds a client for srv; sign says whether the
// six standard content headers of its uploads take part in the signature.
func contentHeadersTestClient(t *testing.T, srv *httptest.Server, sign bool, opts ...func(*middleware.Stack) error) *S3Client {
	t.Helper()
	client, err := NewAWSClient(strings.TrimPrefix(srv.URL, "http://"), "ak", "sk", false, 0, 0, opts...)
	if err != nil {
		t.Fatalf("NewAWSClient: %v", err)
	}
	return NewS3Client(client, "srcbucket", NewStats(), &Config{SigV4SignContentHeaders: sign})
}

// contentHeaderUploads are the two requests that carry the content headers.
var contentHeaderUploads = []struct {
	name          string
	do            func(*S3Client) error
	contentLength bool
}{
	{"PutObjectStream", func(c *S3Client) error {
		_, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("raw bytes"), 9, testUploadMeta())
		return err
	}, true},
	{"CreateMultipart", func(c *S3Client) error {
		_, err := c.CreateMultipart(context.Background(), "dstbucket", "k1", testUploadMeta())
		return err
	}, false},
}

var unsignedContentHeaders = []string{"content-type", "cache-control", "content-disposition", "content-encoding", "content-language", "expires"}

// TestS3ClientUploadLeavesTheContentHeadersOutOfTheSignature — with the
// switch off the upload carries the six content headers, the request
// verifies, and none of the six is among the signed headers; host,
// content-length and the x-amz-* headers still are.
func TestS3ClientUploadLeavesTheContentHeadersOutOfTheSignature(t *testing.T) {
	for _, upload := range contentHeaderUploads {
		t.Run(upload.name, func(t *testing.T) {
			var seen http.Header
			srv := verifyingServer(t, true, &seen)
			if err := upload.do(contentHeadersTestClient(t, srv, false)); err != nil {
				t.Fatalf("upload: %v", err)
			}
			requireContentHeaderValues(t, seen)
			auth := seen.Get("Authorization")
			for _, name := range unsignedContentHeaders {
				if signedHeader(auth, name) {
					t.Errorf("%s is among the signed headers, want it left out", name)
				}
			}
			for _, name := range []string{"host", "x-amz-date", "x-amz-content-sha256", "x-amz-meta-batch", "x-amz-tagging", "x-amz-website-redirect-location"} {
				if !signedHeader(auth, name) {
					t.Errorf("%s is not among the signed headers", name)
				}
			}
			if signed := signedHeader(auth, "content-length"); signed != upload.contentLength {
				t.Errorf("content-length among the signed headers = %t, want %t", signed, upload.contentLength)
			}
		})
	}
}

// TestS3ClientUploadSignsTheContentHeadersWhenTheSwitchIsOn — the default:
// the same two requests sign all six.
func TestS3ClientUploadSignsTheContentHeadersWhenTheSwitchIsOn(t *testing.T) {
	for _, upload := range contentHeaderUploads {
		t.Run(upload.name, func(t *testing.T) {
			var seen http.Header
			srv := verifyingServer(t, true, &seen)
			if err := upload.do(contentHeadersTestClient(t, srv, true)); err != nil {
				t.Fatalf("upload: %v", err)
			}
			requireContentHeaders(t, seen)
			for _, name := range unsignedContentHeaders {
				if !signedHeader(seen.Get("Authorization"), name) {
					t.Errorf("%s is not among the signed headers", name)
				}
			}
		})
	}
}

// TestS3ClientUploadWithoutContentHeadersSendsNoContentTypeWhenNotSigning —
// an upload without a content type carries none: the SDK's default is gone
// and nothing takes its place.
func TestS3ClientUploadWithoutContentHeadersSendsNoContentTypeWhenNotSigning(t *testing.T) {
	var seen http.Header
	srv := verifyingServer(t, true, &seen)
	c := contentHeadersTestClient(t, srv, false)
	if _, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("x"), 1, UploadMeta{}); err != nil {
		t.Fatalf("PutObjectStream: %v", err)
	}
	if value, ok := seen["Content-Type"]; ok {
		t.Errorf("Content-Type = %q, want no such header", value)
	}
	if signedHeader(seen.Get("Authorization"), "content-type") {
		t.Error("content-type is among the signed headers")
	}
}

// manglingServer answers 200 only when the signature verifies over header
// values the storage has transcoded: the value of every signed header is
// read as ISO-8859-1 and written back as UTF-8, which changes the bytes of
// a value that carries a non-ASCII one and leaves an ASCII value as it is.
// Content-Disposition, x-amz-meta-* and x-amz-website-redirect-location are
// the three headers the storage handles as they are. Spaces are left alone.
// The transcoding of Expires was checked against a 403 answer of the
// storage; the rest is the user's description.
func manglingServer(t *testing.T, seen *http.Header) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if seen != nil {
			*seen = r.Header.Clone()
		}
		c := r.Clone(r.Context())
		_, rest, _ := strings.Cut(c.Header.Get("Authorization"), "SignedHeaders=")
		list, _, _ := strings.Cut(rest, ",")
		for _, name := range strings.Split(list, ";") {
			if name == "content-disposition" || name == "x-amz-website-redirect-location" || strings.HasPrefix(name, "x-amz-meta-") {
				continue
			}
			values := c.Header[http.CanonicalHeaderKey(name)]
			for i, value := range values {
				var transcoded strings.Builder
				for _, b := range []byte(value) {
					transcoded.WriteRune(rune(b))
				}
				values[i] = transcoded.String()
			}
		}
		if !storageVerifies(c, "sk", true) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `<Error><Code>SignatureDoesNotMatch</Code></Error>`)
			return
		}
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(200)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestS3ClientUploadSurvivesAStorageThatManglesSignedHeaderValues — the
// failure this switch is for: a storage that transcodes the values of the
// signed headers refuses the upload whose content headers are signed and
// accepts the one whose content headers are not. Either way the values on
// the wire are the ones that were sent.
func TestS3ClientUploadSurvivesAStorageThatManglesSignedHeaderValues(t *testing.T) {
	meta := UploadMeta{
		ContentType:        "text/html; charset=utf-8",
		CacheControl:       "max-age=3600, must-revalidate",
		ContentDisposition: `attachment; filename="文件.jpg"`,
		ContentEncoding:    "gzip",
		ContentLanguage:    "zh-CN",
		Expires:            "Thu,\u00a001 Dec 2094 16:00:00 GMT", // a non-breaking space after the comma
		Metadata:           map[string]string{"batch": "20261220"},
		Tagging:            "env=prod",
	}
	want := map[string]string{
		"Content-Type":        meta.ContentType,
		"Cache-Control":       meta.CacheControl,
		"Content-Disposition": meta.ContentDisposition,
		"Content-Encoding":    meta.ContentEncoding,
		"Content-Language":    meta.ContentLanguage,
		"Expires":             meta.Expires,
	}
	for _, tc := range []struct {
		name    string
		sign    bool
		wantErr bool
	}{
		{"the content headers signed", true, true},
		{"the content headers left out", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen http.Header
			srv := manglingServer(t, &seen)
			c := contentHeadersTestClient(t, srv, tc.sign)
			_, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("raw bytes"), 9, meta)
			if (err != nil) != tc.wantErr {
				t.Fatalf("PutObjectStream error = %v, want an error: %t", err, tc.wantErr)
			}
			for name, value := range want {
				if got := seen.Get(name); got != value {
					t.Errorf("%s on the wire = %q, want %q", name, got, value)
				}
			}
		})
	}
}

// TestS3ClientSignedContentHeadersTheStorageHandles — the three headers the
// storage handles as they are: signed, with non-ASCII bytes in their values,
// an upload passes a storage that transcodes every other signed value.
func TestS3ClientSignedContentHeadersTheStorageHandles(t *testing.T) {
	var seen http.Header
	srv := manglingServer(t, &seen)
	c := contentHeadersTestClient(t, srv, true)
	meta := UploadMeta{
		ContentType:             "image/jpeg",
		ContentDisposition:      `attachment; filename="文件.jpg"`,
		WebsiteRedirectLocation: "/页面.html",
		Metadata:                map[string]string{"note": "备份 2026"},
	}
	if _, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("raw bytes"), 9, meta); err != nil {
		t.Fatalf("PutObjectStream: %v", err)
	}
	if got := seen.Get("Content-Disposition"); got != meta.ContentDisposition {
		t.Errorf("Content-Disposition on the wire = %q, want %q", got, meta.ContentDisposition)
	}
}

// TestS3ClientUploadWithoutSignedContentHeadersKeepsThemOnEveryAttempt —
// the SDK clones the request for every attempt: the headers set after the
// signature are on each of them, and each verifies.
func TestS3ClientUploadWithoutSignedContentHeadersKeepsThemOnEveryAttempt(t *testing.T) {
	var attempts []http.Header
	var verified []bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		attempts = append(attempts, r.Header.Clone())
		verified = append(verified, storageVerifies(r, "sk", true))
		if len(attempts) == 1 {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusInternalServerError)
			io.WriteString(w, `<Error><Code>InternalError</Code></Error>`)
			return
		}
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(200)
	}))
	t.Cleanup(srv.Close)
	c := contentHeadersTestClient(t, srv, false)
	if _, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", bytes.NewReader([]byte("raw bytes")), 9, testUploadMeta()); err != nil {
		t.Fatalf("PutObjectStream: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempts = %d, want 2", len(attempts))
	}
	for i, seen := range attempts {
		requireContentHeaderValues(t, seen)
		for _, name := range unsignedContentHeaders {
			if signedHeader(seen.Get("Authorization"), name) {
				t.Errorf("attempt %d: %s is among the signed headers", i+1, name)
			}
		}
		if !verified[i] {
			t.Errorf("attempt %d: the signature does not verify", i+1)
		}
	}
}

// TestS3ClientUnsignedContentHeadersLeaveOtherRequestsAlone — the switch
// changes the two uploads only: writing the access permissions still signs
// the content type and the length, and a read still verifies.
func TestS3ClientUnsignedContentHeadersLeaveOtherRequestsAlone(t *testing.T) {
	var seen http.Header
	srv := verifyingServer(t, true, &seen)
	c := contentHeadersTestClient(t, srv, false)
	if err := c.PutObjectACL(context.Background(), "dstbucket", "k1", []byte(aclAnswer)); err != nil {
		t.Fatalf("PutObjectACL: %v", err)
	}
	for _, name := range []string{"content-type", "content-length"} {
		if !signedHeader(seen.Get("Authorization"), name) {
			t.Errorf("PutObjectACL: %s is not among the signed headers", name)
		}
	}
	if _, err := c.HeadObject(context.Background(), "k1"); err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
}

// TestS3ClientUnsignedContentHeadersAndSpaceCollapsing — both switches at
// once: the content headers stay out of the signature, the metadata value
// with two spaces is signed as it is sent.
func TestS3ClientUnsignedContentHeadersAndSpaceCollapsing(t *testing.T) {
	var seen http.Header
	srv := verifyingServer(t, false, &seen)
	c := contentHeadersTestClient(t, srv, false, withoutSpaceCollapsing("sk"))
	meta := UploadMeta{Metadata: map[string]string{"note": "a  b"}, Expires: "Thu, 01 Dec 2094 16:00:00 GMT"}
	if _, err := c.PutObjectStream(context.Background(), "dstbucket", "k1", strings.NewReader("raw bytes"), 9, meta); err != nil {
		t.Fatalf("PutObjectStream: %v", err)
	}
	if got := seen.Get("X-Amz-Meta-Note"); got != "a  b" {
		t.Errorf("x-amz-meta-note on the wire = %q, want both spaces kept", got)
	}
	if signedHeader(seen.Get("Authorization"), "expires") {
		t.Error("expires is among the signed headers")
	}
}
