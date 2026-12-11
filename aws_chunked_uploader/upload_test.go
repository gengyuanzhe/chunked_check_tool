package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

// recordedRequest is what the test storage saw of one upload.
type recordedRequest struct {
	method          string
	path            string
	contentSHA256   string // x-amz-content-sha256
	contentEncoding string
	trailer         string // x-amz-trailer, naming the checksum that ends the body
	decodedLength   string // x-amz-decoded-content-length
	contentType     string
	body            []byte
}

// newTestStorage answers every request with 200 and keeps the last one.
// It speaks the scheme given.
func newTestStorage(t *testing.T, scheme string) (*httptest.Server, *recordedRequest) {
	t.Helper()
	rec := &recordedRequest{}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read the request body: %v", err)
		}
		*rec = recordedRequest{
			method:          r.Method,
			path:            r.URL.Path,
			contentSHA256:   r.Header.Get("x-amz-content-sha256"),
			contentEncoding: r.Header.Get("content-encoding"),
			trailer:         r.Header.Get("x-amz-trailer"),
			decodedLength:   r.Header.Get("x-amz-decoded-content-length"),
			contentType:     r.Header.Get("content-type"),
			body:            body,
		}
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(http.StatusOK)
	})
	var srv *httptest.Server
	if scheme == "https" {
		srv = httptest.NewTLSServer(handler)
	} else {
		srv = httptest.NewServer(handler)
	}
	t.Cleanup(srv.Close)
	return srv, rec
}

// decodeUpload takes the body of an upload apart: the content that was
// uploaded, the first line of the body, the number of its data chunks, and
// everything after the last chunk's line. It fails the test on a body that
// is not built as <line>\r\n<data>\r\n, chunk after chunk, ended by a
// chunk of zero bytes.
func decodeUpload(t *testing.T, body []byte) (content []byte, firstLine string, chunks int, afterLastChunk string) {
	t.Helper()
	rest := body
	for {
		lineEnd := bytes.Index(rest, []byte("\n"))
		if lineEnd < 0 || lineEnd < 1 || rest[lineEnd-1] != '\r' {
			t.Fatalf("the body has no chunk line where one should be, at %q", rest)
		}
		line := string(rest[:lineEnd-1])
		rest = rest[lineEnd+1:]
		sizeText := line
		if i := strings.IndexByte(line, ';'); i >= 0 {
			sizeText = line[:i]
		}
		size, err := strconv.ParseInt(sizeText, 16, 64)
		if err != nil {
			t.Fatalf("chunk line %q does not start with a size in hex: %v", line, err)
		}
		if chunks == 0 {
			firstLine = line
		}
		if size == 0 {
			return content, firstLine, chunks, string(rest)
		}
		chunks++
		if int64(len(rest)) < size+2 {
			t.Fatalf("the body ends inside a chunk of %d bytes", size)
		}
		content = append(content, rest[:size]...)
		if !bytes.HasPrefix(rest[size:], []byte("\r\n")) {
			t.Fatalf("a chunk of %d bytes is not followed by CRLF", size)
		}
		rest = rest[size+2:]
	}
}

// formParts takes apart the body of a POST upload: the form's fields by
// name, the content of its file field, and the names of the fields in the
// order they were sent. It fails the test unless the form's last field is
// file.
func formParts(t *testing.T, r recordedRequest) (fields map[string]string, file []byte, order []string) {
	t.Helper()
	mediaType, params, err := mime.ParseMediaType(r.contentType)
	if err != nil || mediaType != "multipart/form-data" {
		t.Fatalf("Content-Type = %q, want multipart/form-data with a boundary", r.contentType)
	}
	fields = map[string]string{}
	last := ""
	reader := multipart.NewReader(bytes.NewReader(r.body), params["boundary"])
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read the form: %v", err)
		}
		value, err := io.ReadAll(part)
		if err != nil {
			t.Fatalf("read the form's field %q: %v", part.FormName(), err)
		}
		last = part.FormName()
		order = append(order, last)
		if last == "file" {
			file = value
		} else {
			fields[last] = string(value)
		}
	}
	if last != "file" {
		t.Fatalf("the form's last field is %q, want file", last)
	}
	return fields, file, order
}

// fieldNamed is the value of the form's field of that name. The name of a
// form's field does not matter by case: the AWS SDK for Go writes
// X-Amz-Signature, minio-go writes x-amz-signature.
func fieldNamed(fields map[string]string, name string) string {
	for n, v := range fields {
		if strings.EqualFold(n, name) {
			return v
		}
	}
	return ""
}

var (
	signedLineRe   = regexp.MustCompile(`^[0-9a-f]+;chunk-signature=[0-9a-f]{64}$`)
	unsignedLineRe = regexp.MustCompile(`^[0-9a-f]+$`)
	// The checksum trailer of an unsigned upload, either as the AWS user
	// guide shows it in its examples or with the CRLF CRLF right after the
	// value.
	unsignedTrailerRe = regexp.MustCompile(`^x-amz-checksum-sha256:[A-Za-z0-9+/]+=*\n?\r\n\r\n$`)
	// The checksum and the signature that follows it, of a signed upload.
	signedTrailerRe = regexp.MustCompile(`^x-amz-checksum-sha256:[A-Za-z0-9+/]+=*\n?\r\nx-amz-trailer-signature:[0-9a-f]{64}\r\n\r\n$`)
)

// Every way the tool uploads goes out in the shape of its kind, and
// reaches the storage on the scheme it is reached by, whichever scheme
// the SDK needed to be told to choose that kind.
func TestEveryWayGoesOutInTheShapeOfItsKind(t *testing.T) {
	body := testContent(200 * 1024) // more than the 64 KiB chunks of minio-go
	for _, wireScheme := range []string{"http", "https"} {
		for _, w := range ways {
			t.Run(wireScheme+"/"+w.sdk+"/"+w.kind.name, func(t *testing.T) {
				srv, rec := newTestStorage(t, wireScheme)
				up, err := newUploader(w.sdk, wireScheme, "minioadmin", "minioadmin123")
				if err != nil {
					t.Fatalf("newUploader: %v", err)
				}
				etag, wentOutAs, err := up.upload(context.Background(), srv.Listener.Addr().String(),
					"testbucket", "some/key", body, w.kind, "")
				if err != nil {
					t.Fatalf("upload: %v", err)
				}
				if wentOutAs != w.kind.header {
					t.Errorf("the request went out as %s, the storage was told it would be %s",
						wentOutAs, w.kind.header)
				}
				if etag != "d41d8cd98f00b204e9800998ecf8427e" {
					t.Errorf("etag = %q", etag)
				}

				r := *rec
				if w.kind.post {
					// The upload is a form posted to the bucket's address. minio-go
					// writes the address with a slash at its end, the AWS SDK
					// for Go without one. The ETag above is the one the test
					// storage puts on every response.
					if r.method != "POST" || strings.TrimSuffix(r.path, "/") != "/testbucket" {
						t.Errorf("the upload went to %s %s, want POST /testbucket", r.method, r.path)
					}
					if !strings.HasPrefix(r.contentType, "multipart/form-data") {
						t.Errorf("Content-Type = %q, want multipart/form-data", r.contentType)
					}
					if r.contentSHA256 != "" {
						t.Errorf("a POST upload carries x-amz-content-sha256 %q", r.contentSHA256)
					}
					fields, file, order := formParts(t, r)
					// The same config makes the same request: the fields
					// before file are in the order of their names.
					if !slices.IsSorted(order[:len(order)-1]) {
						t.Errorf("the fields before file are not in the order of their names: %v", order)
					}
					if fields["key"] != "some/key" || fields["policy"] == "" {
						t.Errorf("the form names the key %q and the policy %q", fields["key"], fields["policy"])
					}
					if signature := fieldNamed(fields, "x-amz-signature"); signature == "" {
						t.Errorf("the form has no signature among its fields %v", fields)
					}
					if _, ok := fields["tagging"]; ok {
						t.Errorf("an upload without tags carries the tagging %q", fields["tagging"])
					}
					if !bytes.Equal(file, body) {
						t.Errorf("the file field carries %d bytes, want the object's %d", len(file), len(body))
					}
					return
				}
				if r.contentSHA256 != w.kind.header {
					t.Errorf("x-amz-content-sha256 on the wire = %q, want %q", r.contentSHA256, w.kind.header)
				}
				if r.contentEncoding != "aws-chunked" {
					t.Errorf("content-encoding = %q, want aws-chunked", r.contentEncoding)
				}
				if want := strconv.Itoa(len(body)); r.decodedLength != want {
					t.Errorf("x-amz-decoded-content-length = %q, want %s", r.decodedLength, want)
				}
				if w.kind.trailer && r.trailer != "x-amz-checksum-sha256" {
					t.Errorf("x-amz-trailer = %q, want x-amz-checksum-sha256", r.trailer)
				}
				if !w.kind.trailer && r.trailer != "" {
					t.Errorf("x-amz-trailer = %q on an upload without a trailer", r.trailer)
				}

				content, firstLine, chunks, tail := decodeUpload(t, r.body)
				if !bytes.Equal(content, body) {
					t.Errorf("the content that went out is not the object's: %d bytes sent, %d wanted", len(content), len(body))
				}
				switch w.kind.header {
				case kindSigned.header:
					if !signedLineRe.MatchString(firstLine) {
						t.Errorf("the body opens with %q, want a size and a chunk signature", firstLine)
					}
					if tail != "\r\n" {
						t.Errorf("the body ends with %q, want the CRLF minio-go puts after the last chunk", tail)
					}
				case kindSignedTrailer.header:
					if !signedLineRe.MatchString(firstLine) {
						t.Errorf("the body opens with %q, want a size and a chunk signature", firstLine)
					}
					if !signedTrailerRe.MatchString(tail) {
						t.Errorf("the body ends with %q, want the checksum and its signature", tail)
					}
				case kindUnsignedTrailer.header:
					if !unsignedLineRe.MatchString(firstLine) {
						t.Errorf("the body opens with %q, want a size and no signature", firstLine)
					}
					if !unsignedTrailerRe.MatchString(tail) {
						t.Errorf("the body ends with %q, want the checksum trailer", tail)
					}
				}
				t.Logf("chunks=%d, body of %d bytes carries %d bytes of content", chunks, len(r.body), len(body))
			})
		}
	}
}

// testContent is an object's content: size bytes, cycling through all
// byte values, so that nothing in it looks like the lines of an upload.
func testContent(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i * 7)
	}
	return b
}

// The content is the bytes given, repeated to the size asked for. With
// none given it is what it has always been: every byte value in turn.
func TestContentRepeatsTheBytes(t *testing.T) {
	cases := []struct {
		size  int64
		bytes []byte
		want  []byte
	}{
		{7, []byte("ab"), []byte("abababa")},
		{2, []byte("abc"), []byte("ab")}, // shorter than the list: cut short
		{3, nil, []byte{0, 7, 14}},
	}
	for _, c := range cases {
		if got := content(c.size, c.bytes); !bytes.Equal(got, c.want) {
			t.Errorf("content(%d, % x) = % x, want % x", c.size, c.bytes, got, c.want)
		}
	}
}

// Every object of a run carries the configured bytes, the same for all.
func TestRunUploadsTheConfiguredBytes(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "endpoints:\n  - 10.0.0.1:8080\nak: a\nsk: b\nobject_size: 6\ncount: 2\n"+
		"content_bytes: [a, b, \"0x0d\", \"0x0a\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	up := &fakeUploader{}
	var lines []string
	if failed := run(context.Background(), cfg, "bkt", up, logLines(&lines)); failed != 0 {
		t.Fatalf("run reports %d failed uploads:\n%s", failed, strings.Join(lines, "\n"))
	}
	want := []byte("ab\r\nab")
	if len(up.bodies) != 2*len(ways) {
		t.Fatalf("%d uploads were made, want %d", len(up.bodies), 2*len(ways))
	}
	for i, b := range up.bodies {
		if !bytes.Equal(b, want) {
			t.Errorf("upload %d carries % x, want % x", i, b, want)
		}
	}
}

func TestObjectKeyNamesTheSdkTheWayAndTheObject(t *testing.T) {
	if got, want := objectKey("p/", ways[0], 1), "p/aws_unsigned-trailer_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	if got, want := objectKey("", ways[3], 20), "minio_signed-trailer_000020"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	// A number wider than six digits is not cut, so that names stay apart.
	if got, want := objectKey("p/", ways[1], 1234567), "p/minio_unsigned-trailer_1234567"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	// The fourth combination, named as the README names it.
	if got, want := objectKey("aws-chunked/", ways[2], 1), "aws-chunked/minio_signed_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
}

// Two ways share the kind unsigned-trailer and differ by their SDK. The
// SDK is part of the name, so that no upload overwrites another.
func TestObjectNamesOfTheWaysAreAllDifferent(t *testing.T) {
	seen := map[string]bool{}
	for _, w := range ways {
		seen[objectKey("p/", w, 0)] = true
	}
	if len(seen) != len(ways) {
		t.Errorf("the ways name %d different objects for one number, want %d", len(seen), len(ways))
	}
}

// The AWS SDK is asked for the one kind it sends; any other is a mistake
// of the tool, refused before a request is made.
func TestTheAwsUploaderRefusesAKindItDoesNotSend(t *testing.T) {
	up, err := newUploader("aws", "http", "ak", "sk")
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = up.upload(context.Background(), "127.0.0.1:1", "bkt", "k", []byte("x"), kindSigned, "")
	if err == nil || !strings.Contains(err.Error(), "STREAMING-AWS4-HMAC-SHA256-PAYLOAD") {
		t.Errorf("upload of a signed object with the AWS SDK: error = %v, want one that names the kind", err)
	}
	if _, err := newUploader("other-sdk", "http", "ak", "sk"); err == nil {
		t.Error("newUploader of an SDK that is not built in returned no error")
	}
}

// fakeUploader stands in for the SDKs in the tests of run. With no
// header of its own, every upload goes out as its way's kind.
// Only the combinations named in the config are uploaded, in the order
// they are named there.
func TestRunUploadsOnlyTheNamedWaysInTheOrderNamed(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, ""+
		"endpoints:\n  - 10.0.0.1:8080\nak: a\nsk: b\ncount: 2\n"+
		"ways:\n  - minio/signed-trailer\n  - aws/unsigned-trailer\n"))
	if err != nil {
		t.Fatal(err)
	}
	up := &fakeUploader{}
	var lines []string
	if failed := run(context.Background(), cfg, "bkt", up, logLines(&lines)); failed != 0 {
		t.Fatalf("run reports %d failed uploads:\n%s", failed, strings.Join(lines, "\n"))
	}
	want := []string{
		"aws-chunked/minio_signed-trailer_000000", "aws-chunked/aws_unsigned-trailer_000000",
		"aws-chunked/minio_signed-trailer_000001", "aws-chunked/aws_unsigned-trailer_000001",
	}
	if strings.Join(up.keys, ",") != strings.Join(want, ",") {
		t.Errorf("the objects uploaded are %v, want %v", up.keys, want)
	}
	all := strings.Join(lines, "\n")
	if strings.Contains(all, "minio/signed uploaded") {
		t.Errorf("a combination that was not named has a summary line:\n%s", all)
	}
	if !strings.Contains(all, "summary: minio/signed-trailer uploaded=2 failed=0") ||
		!strings.Contains(all, "summary: aws/unsigned-trailer uploaded=2 failed=0") ||
		!strings.Contains(all, "summary: 4 uploaded, 0 failed") {
		t.Errorf("the summary lines are not what was uploaded:\n%s", all)
	}
}

// An upload the storage does not take is reported at once and is not
// tried again, so that a node that is down does not hold the run up. This
// holds for a PUT of a chunked body and for a POST of a form. The one
// request that reaches the storage is the upload itself: for a POST, no
// other request comes before it.
func TestAFailedUploadIsNotRetried(t *testing.T) {
	var attempts atomic.Int64
	var method atomic.Value // the method of the last request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		attempts.Add(1)
		method.Store(r.Method)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	for _, sdk := range []string{"aws", "minio"} {
		for _, k := range []kind{kindUnsignedTrailer, kindPost} {
			t.Run(sdk+"/"+k.name, func(t *testing.T) {
				attempts.Store(0)
				method.Store("")
				up, err := newUploader(sdk, "http", "ak", "sk")
				if err != nil {
					t.Fatal(err)
				}
				_, _, err = up.upload(context.Background(), srv.Listener.Addr().String(), "bkt", "k", []byte("x"), k, "")
				if err == nil {
					t.Fatal("an upload answered with 503 returned no error")
				}
				if !strings.Contains(err.Error(), "503") {
					t.Errorf("the error %q does not say that the storage answered 503", err)
				}
				if got := attempts.Load(); got != 1 {
					t.Errorf("the upload was tried %d times, want once", got)
				}
				want := http.MethodPut
				if k.post {
					want = http.MethodPost
				}
				if got := method.Load(); got != want {
					t.Errorf("the request that reached the storage was a %v, want a %s", got, want)
				}
			})
		}
	}
}

type fakeUploader struct {
	header    string // what each upload is reported to have gone out as, when set
	err       error  // what each upload fails with, when set
	noETagFor kind   // the kind whose uploads are reported without an ETag, when set
	keys      []string
	bodies    [][]byte
	taggings  []string // the tags each upload was given
}

func (f *fakeUploader) upload(_ context.Context, _, _, key string, body []byte, w way, tagging string) (string, string, error) {
	f.keys = append(f.keys, key)
	f.bodies = append(f.bodies, body)
	f.taggings = append(f.taggings, tagging)
	if f.err != nil {
		return "", "", f.err
	}
	if f.header != "" {
		return `"etag"`, f.header, nil
	}
	if f.noETagFor == w.kind {
		return "", w.kind.header, nil
	}
	return `"etag"`, w.kind.header, nil
}

func logLines(lines *[]string) func(string, ...any) {
	return func(format string, args ...any) {
		*lines = append(*lines, fmt.Sprintf(format, args...))
	}
}

// One object for each way of uploading; each object has its way in its
// name and is uploaded once.
func TestRunUploadsOneObjectForEachWay(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, Prefix: "p/", ObjectSize: 4096, Count: 1}
	up := &fakeUploader{}
	var lines []string
	failed := run(context.Background(), cfg, "bkt", up, logLines(&lines))
	if failed != 0 {
		t.Fatalf("run reports %d failed uploads:\n%s", failed, strings.Join(lines, "\n"))
	}
	if len(up.keys) != len(ways) {
		t.Fatalf("%d objects were uploaded, want %d", len(up.keys), len(ways))
	}
	for i, w := range ways {
		if want := objectKey("p/", w, 0); up.keys[i] != want {
			t.Errorf("object %d is %q, want %q", i, up.keys[i], want)
		}
		if !strings.Contains(strings.Join(lines, "\n"), fmt.Sprintf("summary: %s/%s uploaded=1 failed=0", w.sdk, w.kind.name)) {
			t.Errorf("no summary line for %s/%s:\n%s", w.sdk, w.kind.name, strings.Join(lines, "\n"))
		}
	}
}

// An upload that went out as something else than its kind is not what was
// asked for, so it counts as failed even though the storage took it.
func TestRunCountsAnUploadThatWentOutAsAnotherKindAsFailed(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, ObjectSize: 10, Count: 1}
	up := &fakeUploader{header: "UNSIGNED-PAYLOAD"}
	var lines []string
	failed := run(context.Background(), cfg, "bkt", up, logLines(&lines))
	if failed != len(ways) {
		t.Errorf("run reports %d failed, want %d", failed, len(ways))
	}
	if all := strings.Join(lines, "\n"); !strings.Contains(all, "UNSIGNED-PAYLOAD") {
		t.Errorf("the report does not say what the request went out as:\n%s", all)
	}
}

// A failed upload is reported with its object name and the storage's
// error, and the run goes on with the next object.
func TestRunReportsAFailedUploadAndGoesOn(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, ObjectSize: 10, Count: 2}
	up := &fakeUploader{header: kindUnsignedTrailer.header, err: errors.New("503 ServiceUnavailable")}
	var lines []string
	failed := run(context.Background(), cfg, "bkt", up, logLines(&lines))
	if failed != 2*len(ways) {
		t.Errorf("run reports %d failed, want %d", failed, 2*len(ways))
	}
	if len(up.keys) != 2*len(ways) {
		t.Errorf("%d uploads were tried, want %d", len(up.keys), 2*len(ways))
	}
	all := strings.Join(lines, "\n")
	if !strings.Contains(all, "503 ServiceUnavailable") || !strings.Contains(all, "aws_unsigned-trailer_000001") {
		t.Errorf("the report does not name the object and the error:\n%s", all)
	}
}

// With several nodes, the objects are spread over them in turn.
func TestRunSpreadsTheObjectsOverTheNodes(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080", "10.0.0.2:8080"}, ObjectSize: 10, Count: 1}
	seen := map[string]int{}
	up := &recordingUploader{seen: seen, header: kindUnsignedTrailer.header}
	run(context.Background(), cfg, "bkt", up, logLines(&[]string{}))
	for _, ep := range cfg.Endpoints {
		if seen[ep] != len(ways)/len(cfg.Endpoints) {
			t.Errorf("%d uploads went to %s, want %d", seen[ep], ep, len(ways)/len(cfg.Endpoints))
		}
	}
}

type recordingUploader struct {
	seen   map[string]int
	header string
}

func (r *recordingUploader) upload(_ context.Context, endpoint, _, _ string, _ []byte, _ way, _ string) (string, string, error) {
	r.seen[endpoint]++
	return "", r.header, nil
}
