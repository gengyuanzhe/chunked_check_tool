// main_backup_test.go
package main

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// aclXML is what the fake S3s answer for a source object's GET ?acl: a
// policy with an XML declaration, newlines and a comment, so a backup that
// writes the answer's bytes back unchanged can be told apart from one that
// rebuilds them.
const aclXML = `<?xml version="1.0" encoding="UTF-8"?>
<!-- the source object's grants -->
<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Owner><ID>owner-id</ID><DisplayName>owner</DisplayName></Owner>
  <AccessControlList>
    <Grant>
      <Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>other-id</ID></Grantee>
      <Permission>READ</Permission>
    </Grant>
  </AccessControlList>
</AccessControlPolicy>
`

// subresourceRequest reports whether the request asks for an object's access
// permissions or its tags instead of its bytes. Such a request is neither an
// object download nor something a test holds.
func subresourceRequest(r *http.Request) bool {
	q := r.URL.Query()
	return q.Has("acl") || q.Has("tagging")
}

// defaultACLXML is what the fake S3s answer for the access permissions of a
// backup object whose PUT ?acl they never received: the storage's default.
const defaultACLXML = `<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>owner-id</ID><DisplayName>owner</DisplayName></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>owner-id</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>`

// storedObject is what a fake S3 holds for an object of a backup bucket: the
// headers its upload carried and the access permissions written onto it.
type storedObject struct {
	headers http.Header
	acl     string
}

// storedObjects answers the read-back of a backup bucket's objects: the
// headers an upload carried come back on its HEAD, its x-amz-tagging as the
// TagSet, and the body PUT ?acl wrote as its access permissions (the
// storage's default when none was written). A fake keeps one, calls the
// record methods where it stores an upload, and answer for every request on
// the backup bucket — all under the fake's own lock. tamper, when set,
// changes the headers of a HEAD answer.
type storedObjects struct {
	objects map[string]*storedObject
	pending map[string]http.Header // uploadID → the headers of the create request
	reads   []string               // "<key> <head|tagging|acl>", in order
	tamper  func(http.Header)
}

func newStoredObjects() storedObjects {
	return storedObjects{objects: map[string]*storedObject{}, pending: map[string]http.Header{}}
}

// upload remembers the headers a single PUT carried.
func (s *storedObjects) upload(key string, h http.Header) {
	s.objects[key] = &storedObject{headers: h.Clone()}
}

// beginMultipart remembers the headers of the request that created the upload.
func (s *storedObjects) beginMultipart(uploadID string, h http.Header) {
	s.pending[uploadID] = h.Clone()
}

// completeMultipart makes the object of a completed upload: it carries what
// the create request carried.
func (s *storedObjects) completeMultipart(uploadID, key string) {
	s.objects[key] = &storedObject{headers: s.pending[uploadID]}
	delete(s.pending, uploadID)
}

func (s *storedObjects) putACL(key string, body []byte) {
	if obj, ok := s.objects[key]; ok {
		obj.acl = string(body)
	}
}

// answer writes the reply to a read of the backup bucket's object key — its
// HEAD, its tags or its access permissions — and reports whether the request
// was one of those.
func (s *storedObjects) answer(w http.ResponseWriter, r *http.Request, key string) bool {
	obj, ok := s.objects[key]
	q := r.URL.Query()
	switch {
	case r.Method == "HEAD":
		s.reads = append(s.reads, key+" head")
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return true
		}
		for name, values := range obj.headers {
			if storedHeadHeader(name) {
				for _, v := range values {
					w.Header().Add(name, v)
				}
			}
		}
		if n := tagCount(obj.headers.Get("X-Amz-Tagging")); n > 0 {
			w.Header().Set("x-amz-tagging-count", strconv.Itoa(n))
		}
		if s.tamper != nil {
			s.tamper(w.Header())
		}
		w.WriteHeader(http.StatusOK)
		return true
	case r.Method == "GET" && q.Has("tagging"):
		s.reads = append(s.reads, key+" tagging")
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return true
		}
		writeTagSet(w, obj.headers.Get("X-Amz-Tagging"))
		return true
	case r.Method == "GET" && q.Has("acl"):
		s.reads = append(s.reads, key+" acl")
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return true
		}
		acl := obj.acl
		if acl == "" {
			acl = defaultACLXML
		}
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, acl)
		return true
	}
	return false
}

// tagCount returns how many tags an x-amz-tagging header value carries.
func tagCount(tagging string) int {
	tags, _ := url.ParseQuery(tagging)
	return len(tags)
}

// writeTagSet answers with the TagSet of an x-amz-tagging header value.
func writeTagSet(w http.ResponseWriter, tagging string) {
	tags, _ := url.ParseQuery(tagging)
	var b strings.Builder
	b.WriteString(`<Tagging><TagSet>`)
	for name, values := range tags {
		for _, value := range values {
			b.WriteString(`<Tag><Key>`)
			xml.EscapeText(&b, []byte(name))
			b.WriteString(`</Key><Value>`)
			xml.EscapeText(&b, []byte(value))
			b.WriteString(`</Value></Tag>`)
		}
	}
	b.WriteString(`</TagSet></Tagging>`)
	w.Header().Set("Content-Type", "application/xml")
	io.WriteString(w, b.String())
}

// storedHeadHeader reports whether a header of the upload request is one the
// storage keeps with the object and a HEAD gives back.
func storedHeadHeader(name string) bool {
	name = http.CanonicalHeaderKey(name)
	switch name {
	case "Content-Type", "Cache-Control", "Content-Disposition", "Content-Encoding",
		"Content-Language", "Expires", "X-Amz-Website-Redirect-Location":
		return true
	}
	return strings.HasPrefix(name, "X-Amz-Meta-")
}

// fakeBackupObject is a source object in fakeBackupS3Server's srcbucket.
type fakeBackupObject struct {
	ETag    string // quotes stripped
	Content []byte
	Headers http.Header // what else its HEAD answers with
	Tags    string      // its x-amz-tagging value; "" for none
}

// fakeBackupS3Server is an httptest S3 server covering the full backup-mode
// relay surface: the ?location= region probe, HEAD (ETag/size), ranged GET
// (verification probes and relay downloads), the list-file archive PUT,
// the regular-relay PUT, and the multipart upload lifecycle
// (POST ?uploads / PUT ?partNumber&uploadId / POST ?uploadId=... complete /
// DELETE ?uploadId). Multipart ETags are computed the way S3 does, so a
// byte-faithful relay reproduces the source ETag.
type fakeBackupS3Server struct {
	mu        sync.Mutex
	srv       *httptest.Server
	objects   map[string]fakeBackupObject // srcbucket key → object
	uploads   map[string]map[int][]byte   // uploadID → part content
	nextUp    int
	listPuts  []string          // .backup_lists/ archive keys
	relayed   map[string][]byte // completed dst objects (regular + multipart)
	relayETag map[string]string
	aclPuts   map[string]string // dst object → the body of its PUT ?acl
	stored    storedObjects     // what the uploads into dstbucket carried; answers their read-back
	aborted   []string
	// heldKey/unblock: the GET of heldKey, if any, waits for unblock (see
	// holdGET); isHolding is true while it does.
	heldKey   string
	unblock   <-chan struct{}
	isHolding bool
	// headStatus, when non-zero, is the status code every object HEAD is
	// answered with (a failing node). The bucket HEAD of the preflight
	// probe stays 200.
	headStatus int
	// objectRequests counts the HEADs and GETs of objects so far. The
	// preflight's requests on the bucket itself are not counted.
	objectRequests int
	// bucketExists says whether the backup bucket is there; created holds
	// the buckets created, in order.
	bucketExists bool
	created      []string
}

func newFakeBackupS3Server(t *testing.T) *fakeBackupS3Server {
	t.Helper()
	f := &fakeBackupS3Server{
		objects:      map[string]fakeBackupObject{},
		uploads:      map[string]map[int][]byte{},
		relayed:      map[string][]byte{},
		relayETag:    map[string]string{},
		aclPuts:      map[string]string{},
		stored:       newStoredObjects(),
		bucketExists: true,
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

// holdGET makes the server hold the GET of key: the request returns only
// once unblock is closed. A test uses it to keep a run going while it looks
// at what the run prints.
func (f *fakeBackupS3Server) holdGET(key string, unblock <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heldKey, f.unblock = key, unblock
}

// holding reports whether a held GET is waiting right now.
func (f *fakeBackupS3Server) holding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.isHolding
}

// objectRequestsSoFar returns how many HEADs and GETs of objects the server
// has had.
func (f *fakeBackupS3Server) objectRequestsSoFar() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.objectRequests
}

func (f *fakeBackupS3Server) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery == "location=" {
		w.Header().Set("Content-Type", "application/xml")
		w.Write([]byte(`<LocationConstraint>us-east-1</LocationConstraint>`))
		return
	}
	// A held GET waits here, outside the lock, until the test releases it.
	f.mu.Lock()
	held, unblock := r.Method == "GET" && !subresourceRequest(r) && f.heldKey != "" && r.URL.Path == "/srcbucket/"+f.heldKey, f.unblock
	f.mu.Unlock()
	if held {
		f.mu.Lock()
		f.isHolding = true
		f.mu.Unlock()
		<-unblock
		f.mu.Lock()
		f.isHolding = false
		f.mu.Unlock()
	}
	// Drain request bodies BEFORE taking the lock: a relay pipes a GET
	// response straight into an upload body, so the client can only finish
	// writing the PUT/POST body while the GET handler is free to run.
	// Reading under the lock deadlocks that pipeline.
	var reqBody []byte
	if r.Method == "PUT" || r.Method == "POST" {
		reqBody, _ = io.ReadAll(r.Body)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	path := r.URL.Path
	q := r.URL.Query()
	if strings.HasPrefix(path, "/dstbucket/") && f.stored.answer(w, r, strings.TrimPrefix(path, "/dstbucket/")) {
		// The read-back of a backup object.
		return
	}
	switch {
	case r.Method == "HEAD" && path == "/dstbucket":
		// HEAD on the backup bucket: is it there?
		if f.bucketExists {
			w.WriteHeader(200)
			return
		}
		w.WriteHeader(404)
	case r.Method == "PUT" && path == "/dstbucket":
		// Creating the backup bucket.
		f.bucketExists = true
		f.created = append(f.created, "dstbucket")
		w.WriteHeader(200)
	case r.Method == "HEAD" && path == "/srcbucket":
		// HEAD on the bucket itself (preflight probe).
		w.WriteHeader(200)
	case r.Method == "HEAD":
		f.objectRequests++
		if f.headStatus != 0 {
			w.WriteHeader(f.headStatus)
			return
		}
		obj, ok := f.objects[strings.TrimPrefix(path, "/srcbucket/")]
		if !ok {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("ETag", `"`+obj.ETag+`"`)
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.Content)))
		for name, values := range obj.Headers {
			for _, v := range values {
				w.Header().Add(name, v)
			}
		}
		if n := tagCount(obj.Tags); n > 0 {
			w.Header().Set("x-amz-tagging-count", strconv.Itoa(n))
		}
		w.WriteHeader(200)

	case r.Method == "GET" && strings.HasPrefix(path, "/srcbucket/") && q.Has("acl"):
		// The source object's access permissions.
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, aclXML)

	case r.Method == "GET" && strings.HasPrefix(path, "/srcbucket/") && q.Has("tagging"):
		writeTagSet(w, f.objects[strings.TrimPrefix(path, "/srcbucket/")].Tags)

	case r.Method == "PUT" && strings.HasPrefix(path, "/dstbucket/") && q.Has("acl"):
		f.aclPuts[strings.TrimPrefix(path, "/dstbucket/")] = string(reqBody)
		f.stored.putACL(strings.TrimPrefix(path, "/dstbucket/"), reqBody)
		w.WriteHeader(200)

	case r.Method == "GET" && strings.HasPrefix(path, "/srcbucket/"):
		f.objectRequests++
		obj, ok := f.objects[strings.TrimPrefix(path, "/srcbucket/")]
		if !ok {
			w.WriteHeader(404)
			return
		}
		body := obj.Content
		if rng := r.Header.Get("Range"); rng != "" {
			start, end, err := parseRange(rng, len(body))
			if err != nil {
				w.WriteHeader(416)
				return
			}
			body = body[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.Content)))
		}
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(206)
		w.Write(body)

	case r.Method == "PUT" && q.Has("uploadId"):
		parts, ok := f.uploads[q.Get("uploadId")]
		if !ok {
			w.WriteHeader(404)
			return
		}
		content := decodePutBody(r, reqBody)
		partNum, _ := strconv.Atoi(q.Get("partNumber"))
		parts[partNum] = content
		w.Header().Set("ETag", `"`+md5Hex(content)+`"`)
		w.WriteHeader(200)

	case r.Method == "POST" && q.Has("uploads"):
		f.nextUp++
		id := fmt.Sprintf("up-%d", f.nextUp)
		f.uploads[id] = map[int][]byte{}
		f.stored.beginMultipart(id, r.Header)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>dstbucket</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`,
			strings.TrimPrefix(path, "/dstbucket/"), id)

	case r.Method == "POST" && q.Has("uploadId"):
		parts, ok := f.uploads[q.Get("uploadId")]
		if !ok {
			w.WriteHeader(404)
			return
		}
		var req struct {
			Parts []struct {
				PartNumber int    `xml:"PartNumber"`
				ETag       string `xml:"ETag"`
			} `xml:"Part"`
		}
		if err := xml.Unmarshal(reqBody, &req); err != nil {
			w.WriteHeader(400)
			return
		}
		content := map[int][]byte{}
		var assembled []byte
		for _, p := range req.Parts {
			c, ok := parts[p.PartNumber]
			if !ok {
				w.WriteHeader(400)
				return
			}
			content[p.PartNumber] = c
			assembled = append(assembled, c...)
		}
		etag := multipartETag(content)
		key := strings.TrimPrefix(path, "/dstbucket/")
		delete(f.uploads, q.Get("uploadId"))
		f.relayed[key] = assembled
		f.relayETag[key] = etag
		f.stored.completeMultipart(q.Get("uploadId"), key)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>dstbucket</Bucket><Key>%s</Key><ETag>"%s"</ETag></CompleteMultipartUploadResult>`, key, etag)

	case r.Method == "DELETE" && q.Has("uploadId"):
		delete(f.uploads, q.Get("uploadId"))
		f.aborted = append(f.aborted, q.Get("uploadId"))
		w.WriteHeader(204)

	case r.Method == "PUT":
		// Regular PUT: the list-file archive or a regular-object relay.
		if !f.bucketExists {
			w.WriteHeader(404)
			return
		}
		content := decodePutBody(r, reqBody)
		key := strings.TrimPrefix(path, "/dstbucket/")
		f.relayed[key] = content
		f.relayETag[key] = md5Hex(content)
		f.stored.upload(key, r.Header)
		if strings.HasPrefix(key, ".backup_lists/") {
			f.listPuts = append(f.listPuts, key)
		}
		w.Header().Set("ETag", `"`+md5Hex(content)+`"`)
		w.WriteHeader(200)

	default:
		w.WriteHeader(400)
	}
}

// parseRange parses "bytes=start-end" (inclusive end), clamping end to the
// last byte like S3 does (a Range whose end exceeds the object size returns
// the available bytes, not 416). start beyond the object is 416.
func parseRange(rng string, size int) (start, end int, err error) {
	if !strings.HasPrefix(rng, "bytes=") {
		return 0, 0, fmt.Errorf("bad range %q", rng)
	}
	parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("bad range %q", rng)
	}
	start, err = strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, err
	}
	end, err = strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, err
	}
	if start < 0 || start >= size || start > end {
		return 0, 0, fmt.Errorf("range %q out of bounds for size %d", rng, size)
	}
	if end >= size {
		end = size - 1
	}
	return start, end, nil
}

// decodeAwsChunkedBytes is decodeAwsChunked for []byte.
func decodeAwsChunkedBytes(b []byte) []byte {
	return []byte(decodeAwsChunked(b))
}

// decodePutBody decodes a PUT body by its Content-Encoding: an aws-chunked
// framed body (the SDK's non-seekable streaming form under TLS-trailer
// signing, or minio-go's signed chunks) needs the framing stripped; a raw
// body (seekable source signed with a full payload hash, or
// UNSIGNED-PAYLOAD relays) must pass through untouched. Decoding a raw body
// with decodeAwsChunked yields "" — every relayed byte would vanish.
func decodePutBody(r *http.Request, body []byte) []byte {
	if r.Header.Get("Content-Encoding") == "aws-chunked" {
		return decodeAwsChunkedBytes(body)
	}
	return body
}

var _ = bytes.MinRead // keep bytes import if unused elsewhere

// TestRunBackupFileEndToEnd drives the full -backup-file relay pipeline
// against a fake S3 server: list-file upload, HEAD typing, per-offset part
// re-upload, ETag verification, and the local result files + summary line.
// No corruption probing — the clean multipart is relayed like the corrupt
// one.
func TestRunBackupFileEndToEnd(t *testing.T) {
	f := newFakeBackupS3Server(t)

	regContent := []byte("plain regular object body")
	mpContent := append([]byte(corruptBody), []byte("BBBBB")...) // part1 corrupt, part2 clean
	mpCleanContent := []byte("all clean multipart content")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(regContent), Content: regContent}
	f.objects["mp1"] = fakeBackupObject{
		ETag:    multipartETag(map[int][]byte{1: mpContent[:len(corruptBody)], 2: mpContent[len(corruptBody):]}),
		Content: mpContent,
	}
	f.objects["mpclean"] = fakeBackupObject{
		ETag:    multipartETag(map[int][]byte{1: mpCleanContent}),
		Content: mpCleanContent,
	}
	f.objects["mm1"] = fakeBackupObject{ETag: "0123456789abcdef0123456789abcdef-2", Content: mpContent} // line says regular, HEAD says multipart

	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()

	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfgContent := "endpoints:\n  - " + host + "\n" +
		"scheme: http\naccounts:\n  - ak: test\n    sk: test\n    buckets: [srcbucket]\n" +
		"list_concurrency: 2\ncheck_concurrency: 2\n" +
		"output_dir: " + dir + "\nbackup_output_dir: " + dir + "\n" +
		"backup_buckets: {srcbucket: dstbucket}\nmax_keys: 1000\n"
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	// The keys are those of the account the bucket is listed in.
	cfg = cfg.forBucket("srcbucket")

	// The list holds the rows a check run writes: the object's ETag after
	// the key, <md5>-<partcnt> before the offsets of a multipart object.
	// mm1's row is a regular one, as if the object were regular when the row
	// was written; its HEAD says multipart.
	backupPath := filepath.Join(dir, "list.txt")
	reg1Row := "srcbucket\x1freg1\x1f" + f.objects["reg1"].ETag
	mp1Row := fmt.Sprintf("srcbucket\x1fmp1\x1f%s\x1f0\x1f%d", f.objects["mp1"].ETag, len(corruptBody))
	mpcleanRow := "srcbucket\x1fmpclean\x1f" + f.objects["mpclean"].ETag + "\x1f0"
	mm1Row := "srcbucket\x1fmm1\x1f" + md5Hex([]byte("the regular body this key had when the row was written"))
	badRow := fmt.Sprintf("srcbucket\x1fbad\x1f%s\x1f100", f.objects["mpclean"].ETag) // the first offset must be 0
	content := reg1Row + "\n" +
		mp1Row + "\n" +
		mpcleanRow + "\n" +
		mm1Row + "\n" +
		badRow + "\n"
	if err := os.WriteFile(backupPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "backup_ok: 3 backup_failed: 0 backup_mismatch: 1") {
		t.Errorf("stdout missing backup summary line\nfull:\n%s", out)
	}
	// Input consumption replaces the bucket modes' list_all line: 5 lines in
	// the backup list, all read (the malformed one included).
	if !strings.Contains(out, "read: 5") {
		t.Errorf("stdout missing read: 5 summary line\nfull:\n%s", out)
	}
	if strings.Contains(out, "list_all:") {
		t.Errorf("stdout should not contain list_all (all-zero noise in backup mode)\nfull:\n%s", out)
	}

	// Local result files: the backup .txt outputs carry the raw input lines
	// (shape-compatible with -backup-file input). cfg.OutputDir carries the
	// timestamp suffix (default-on output_dir_timestamp), which runBackup
	// created.
	assertFileContentUnordered(t, cfg.OutputDir, "backup_ok.txt",
		reg1Row+"\n"+mp1Row+"\n"+mpcleanRow+"\n")
	assertFileContent(t, cfg.OutputDir, "mismatch.txt", mm1Row+"\n")
	assertFileContent(t, cfg.OutputDir, "parse_failed.txt", badRow+"\n")

	// The run keeps its list and its last checkpoint in the result
	// directory: the input file, byte for byte, and a checkpoint past all
	// five rows — the malformed one counts, its result went to
	// parse_failed.txt as it was read.
	assertFileContent(t, cfg.BackupOutputDir, backupListName, content)
	assertFileContent(t, cfg.BackupOutputDir, backupCheckpointName, "5\n")

	// Remote side: the list archive landed under .backup_lists/ with a
	// timestamp suffix.
	if len(f.listPuts) != 1 {
		t.Fatalf("list puts = %v, want exactly 1", f.listPuts)
	}
	if !strings.HasPrefix(f.listPuts[0], ".backup_lists/list_") || !strings.HasSuffix(f.listPuts[0], ".txt") {
		t.Errorf("list put key = %q, want .backup_lists/list_<stamp>.txt", f.listPuts[0])
	}
	// The relays landed byte-identical (ETag equality is what gated
	// backup_ok, so reaching here already proves it).
	if got := f.relayed["reg1"]; !bytes.Equal(got, regContent) {
		t.Errorf("relayed reg1 = %q, want %q", got, regContent)
	}
	if got := f.relayed["mp1"]; !bytes.Equal(got, mpContent) {
		t.Errorf("relayed mp1 = %q, want %q", got, mpContent)
	}
	if got := f.relayed["mpclean"]; !bytes.Equal(got, mpCleanContent) {
		t.Errorf("relayed mpclean = %q, want %q (backup never probes — clean multipart is relayed too)", got, mpCleanContent)
	}
	if len(f.aborted) != 0 {
		t.Errorf("aborted = %v, want none on the happy path", f.aborted)
	}
}

// TestRunBackupFileWritesTheSourceACLOntoTheBackupObject — a backed-up object
// carries the source object's access permissions: the body the backup
// bucket's PUT ?acl receives is the answer the source bucket's GET ?acl gave,
// byte for byte.
func TestRunBackupFileWritesTheSourceACLOntoTheBackupObject(t *testing.T) {
	f := newFakeBackupS3Server(t)

	regContent := []byte("plain regular object body")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(regContent), Content: regContent}

	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()

	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfgContent := "endpoints:\n  - " + host + "\n" +
		"scheme: http\naccounts:\n  - ak: test\n    sk: test\n    buckets: [srcbucket]\n" +
		"list_concurrency: 2\ncheck_concurrency: 2\n" +
		"output_dir: " + dir + "\nbackup_output_dir: " + dir + "\n" +
		"backup_buckets: {srcbucket: dstbucket}\nmax_keys: 1000\n"
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg = cfg.forBucket("srcbucket")

	backupPath := filepath.Join(dir, "list.txt")
	reg1Row := "srcbucket\x1freg1\x1f" + f.objects["reg1"].ETag
	if err := os.WriteFile(backupPath, []byte(reg1Row+"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}

	assertFileContent(t, cfg.BackupOutputDir, "backup_ok.txt", reg1Row+"\n")
	if got := f.aclPuts["reg1"]; got != aclXML {
		t.Errorf("the access permissions put on the backup object = %q; want the source object's answer %q", got, aclXML)
	}
}

// TestRunBackupFileInputReadErrorFailsTheRun — a read error part-way through
// the backup list (here: a line over the 1 MiB limit) relays the lines
// before it and still fails the run, naming the line where it stopped. A
// list that cannot be opened at all already fails, because the archive
// upload opens it before anything is relayed.
func TestRunBackupFileInputReadErrorFailsTheRun(t *testing.T) {
	f := newFakeBackupS3Server(t)
	regContent := []byte("plain regular object body")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(regContent), Content: regContent}
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:        []string{host},
		Scheme:           "http",
		AK:               "test",
		SK:               "test",
		OutputDir:        dir,
		BackupOutputDir:  dir,
		BackupBucket:     "dstbucket",
		CheckConcurrency: 2,
		ListConcurrency:  2,
	}
	backupPath := filepath.Join(dir, "list.txt")
	reg1Row := "srcbucket\x1freg1\x1f" + md5Hex(regContent)
	content := reg1Row + "\n" +
		"srcbucket\x1f" + strings.Repeat("k", 1<<20) + "\n" // line 2: over the limit
	if err := os.WriteFile(backupPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf)
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("run error = %v, want a read error naming line 2", err)
	}
	// Line 1 was relayed and the summary was printed before the error.
	assertFileContent(t, dir, "backup_ok.txt", reg1Row+"\n")
	if !strings.Contains(buf.String(), "backup_ok: 1") {
		t.Errorf("summary missing backup_ok: 1\nfull:\n%s", buf.String())
	}
}

// TestRunBackupFileETagMismatchEndToEnd — a source ETag that disagrees
// with what the relay reproduces flags backup_failed (stage=etag) at the
// wire level.
func TestRunBackupFileETagMismatchEndToEnd(t *testing.T) {
	f := newFakeBackupS3Server(t)
	mpContent := append([]byte(corruptBody), []byte("BBBBB")...)
	// Source ETag is bogus (not what the parts reproduce).
	f.objects["mpbad"] = fakeBackupObject{ETag: "ffffffffffffffffffffffffffffffff-2", Content: mpContent}

	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:        []string{host},
		Scheme:           "http",
		AK:               "test",
		SK:               "test",
		OutputDir:        dir,
		BackupOutputDir:  dir,
		BackupBucket:     "dstbucket",
		CheckConcurrency: 2,
		ListConcurrency:  2,
	}
	backupPath := filepath.Join(dir, "list.txt")
	content := fmt.Sprintf("srcbucket\x1fmpbad\x1f%s\x1f0\x1f%d\n", f.objects["mpbad"].ETag, len(corruptBody))
	if err := os.WriteFile(backupPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}

	assertFileContent(t, dir, "backup_failed.txt", fmt.Sprintf("srcbucket\x1fmpbad\x1f%s\x1f0\x1f%d\n", f.objects["mpbad"].ETag, len(corruptBody)))
	logData, err := os.ReadFile(filepath.Join(dir, "backup_failed.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logData), "stage=etag") {
		t.Errorf("backup_failed.log missing stage=etag: %q", logData)
	}
	if !strings.Contains(buf.String(), "backup_failed: 1") {
		t.Errorf("summary missing backup_failed: 1\nfull:\n%s", buf.String())
	}
	// The bad copy is still in the destination bucket (evidence).
	if _, ok := f.relayed["mpbad"]; !ok {
		t.Errorf("relayed mpbad missing — bad copy should be kept")
	}
}

// TestRunBackupPreflightFailure — when the endpoint is unreachable, preflight
// aborts with a descriptive error before any object is processed.
func TestRunBackupPreflightFailure(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:       []string{"127.0.0.1:1"},
		Scheme:          "http",
		AK:              "test",
		SK:              "test",
		OutputDir:       dir,
		BackupOutputDir: dir,
		BackupBucket:    "dstbucket",
		DialTimeout:     2,
	}
	backupPath := filepath.Join(dir, "list.txt")
	if err := os.WriteFile(backupPath, []byte("srcbucket\x1fk1\x1f0123456789abcdef0123456789abcdef\n"), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf)
	if err == nil || !strings.Contains(err.Error(), "preflight") {
		t.Fatalf("run err = %v, want preflight failure", err)
	}
}

// TestRunBackupProgressLine — the backup progress line must fire through
// the full runBackup wiring, not just direct Print calls: the ticker prints
// while the run is going, with the backup fields, the rate and the backup
// workers' activity, and it is stopped before the summary. The relay GET of
// the second line's object is held until a line has been printed, so the
// run cannot finish before the ticker fires.
func TestRunBackupProgressLine(t *testing.T) {
	f := newFakeBackupS3Server(t)
	regContent := []byte("plain regular object body")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(regContent), Content: regContent}
	// reg2 is absent on purpose: HEAD 404 → backup_failed (stage=head).
	gate := newProgressGate(f.holding)
	gate.releaseOn("inflight: backup-", "backup_active=1/2")
	f.holdGET("reg1", gate.Released)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:            []string{host},
		Scheme:               "http",
		AK:                   "test",
		SK:                   "test",
		OutputDir:            dir,
		BackupOutputDir:      dir,
		ProgressIntervalSec:  0.01,
		InflightThresholdSec: 0.01,
		BackupBucket:         "dstbucket",
		CheckConcurrency:     2,
		ListConcurrency:      2,
	}
	backupPath := filepath.Join(dir, "list.txt")
	// reg1 is the second line: it is only handed to a worker once both
	// lines were read, so the progress line printed while its GET is held
	// shows read=2.
	input := "srcbucket\x1freg2\x1f0123456789abcdef0123456789abcdef\n" +
		"srcbucket\x1freg1\x1f" + md5Hex(regContent) + "\n"
	if err := os.WriteFile(backupPath, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}
	if err := run(cfg, "srcbucket", "", "", "", backupPath, "", gate); err != nil {
		t.Fatalf("run returned err: %v", err)
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no progress line while the run was held:\n%s", gate.String())
	}
	requireFields(t, gate.HeldLine(),
		[]string{"[progress] read=2 ", "list_failed=", "backup_ok=", "backup_failed=", "backup_mismatch=", "get_calls=", "(rate=", "backup_active=", " q=obj:0"},
		[]string{"list_all=", "corrupt_obj=", "pfx:", "(backed=", "check_active=", "bok:", "bfail:", "mm:"},
	)
	// One worker is held, the other finished its object and is waiting:
	// exactly one is active.
	if n := activeOf(t, gate.HeldLine(), "backup"); n != 1 {
		t.Errorf("one worker is held and the other is idle, backup_active counts %d, want 1:\n%s", n, gate.HeldLine())
	}
	// The worker held on its GET is named: either of the two may have taken
	// the second line.
	if !regexp.MustCompile(`\n  inflight: backup-[01] \(\d+s\)`).MatchString(gate.HeldLine()) {
		t.Errorf("the held backup worker is not named on an inflight line:\n%s", gate.HeldLine())
	}
	_, summary, ok := strings.Cut(gate.String(), "=== summary ===")
	if !ok {
		t.Fatalf("no summary in output:\n%s", gate.String())
	}
	if strings.Contains(summary, "[progress]") {
		t.Errorf("a progress line was printed after the summary began:\n%s", summary)
	}
	if !strings.Contains(summary, "backup_ok: 1 backup_failed: 1") {
		t.Errorf("summary missing backup_ok: 1 backup_failed: 1\n%s", summary)
	}
}

// TestRunBackupProgressLineNamesTheQueuedTasks — obj is how many tasks wait
// in the channel for a worker. With one worker, held on the first line's
// GET until a line has been printed, the two lines behind it are queued:
// the line says obj:2.
func TestRunBackupProgressLineNamesTheQueuedTasks(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	for _, k := range []string{"reg1", "reg3", "reg4"} {
		f.objects[k] = fakeBackupObject{ETag: md5Hex(content), Content: content}
	}
	gate := newProgressGate(f.holding)
	gate.releaseOn("inflight: backup-", "q=obj:2")
	f.holdGET("reg1", gate.Released)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:            []string{host},
		Scheme:               "http",
		AK:                   "test",
		SK:                   "test",
		OutputDir:            dir,
		BackupOutputDir:      dir,
		ProgressIntervalSec:  0.01,
		InflightThresholdSec: 0.01,
		BackupBucket:         "dstbucket",
		CheckConcurrency:     1,
		ListConcurrency:      2,
	}
	backupPath := filepath.Join(dir, "list.txt")
	row := "srcbucket\x1f%s\x1f" + md5Hex(content) + "\n"
	input := fmt.Sprintf(row, "reg1") + fmt.Sprintf(row, "reg3") + fmt.Sprintf(row, "reg4")
	if err := os.WriteFile(backupPath, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}
	if err := run(cfg, "srcbucket", "", "", "", backupPath, "", gate); err != nil {
		t.Fatalf("run returned err: %v", err)
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no progress line while the run was held:\n%s", gate.String())
	}
	requireFields(t, gate.HeldLine(),
		[]string{"[progress] read=3 ", "backup_active=1/1 ", " q=obj:2"},
		[]string{"pfx:", "check_active="},
	)
	_, summary, ok := strings.Cut(gate.String(), "=== summary ===")
	if !ok {
		t.Fatalf("no summary in output:\n%s", gate.String())
	}
	if !strings.Contains(summary, "backup_ok: 3 backup_failed: 0") {
		t.Errorf("summary missing backup_ok: 3 backup_failed: 0\n%s", summary)
	}
}

// backupRunConfig is a Config for a backup run against f that writes its
// result files into dir. A Config built this way leaves
// backup_checkpoint_interval_sec at 0, which takes the default.
func backupRunConfig(f *fakeBackupS3Server, dir string) *Config {
	return &Config{
		Endpoints:        []string{strings.TrimPrefix(f.srv.URL, "http://")},
		Scheme:           "http",
		AK:               "test",
		SK:               "test",
		OutputDir:        dir,
		BackupOutputDir:  dir,
		BackupBucket:     "dstbucket",
		CheckConcurrency: 2,
		ListConcurrency:  2,
	}
}

// TestRunBackupCreatesABackingBucketThatIsNotThere — with
// create_backup_bucket on, a backup bucket that is not there is created
// before the backup starts.
func TestRunBackupCreatesABackingBucketThatIsNotThere(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(content), Content: content}
	f.bucketExists = false
	dir := t.TempDir()
	cfg := backupRunConfig(f, dir)
	cfg.CreateBackupBucket = true
	backupPath := filepath.Join(dir, "list.txt")
	row := "srcbucket\x1freg1\x1f" + md5Hex(content)
	if err := os.WriteFile(backupPath, []byte(row+"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	if err := runBackup(cfg, "srcbucket", backupPath, "", &bytes.Buffer{}); err != nil {
		t.Fatalf("runBackup: %v", err)
	}
	if len(f.created) != 1 || f.created[0] != "dstbucket" {
		t.Errorf("the buckets created = %v, want dstbucket", f.created)
	}
	if _, ok := f.relayed["reg1"]; !ok {
		t.Errorf("reg1 was not relayed into dstbucket")
	}
}

// TestRunBackupLeavesABackingBucketThatIsNotThereAlone — by default the
// backup bucket is not created, and the backup fails as it did.
func TestRunBackupLeavesABackingBucketThatIsNotThereAlone(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(content), Content: content}
	f.bucketExists = false
	dir := t.TempDir()
	backupPath := filepath.Join(dir, "list.txt")
	row := "srcbucket\x1freg1\x1f" + md5Hex(content)
	if err := os.WriteFile(backupPath, []byte(row+"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	err := runBackup(backupRunConfig(f, dir), "srcbucket", backupPath, "", &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("runBackup error = %v, want the storage's 404 for the bucket that is not there", err)
	}
	if len(f.created) != 0 {
		t.Errorf("the buckets created = %v, want none: the switch is off", f.created)
	}
	if len(f.relayed) != 0 {
		t.Errorf("the objects relayed into dstbucket = %d, want none", len(f.relayed))
	}
}

// TestRunBackupResumeBacksUpOnlyTheRowsAfterTheCheckpoint — a resumed run
// takes the rows of the previous run's list after its checkpoint and leaves
// the ones before it alone. Its own directory then holds the shorter list
// and a checkpoint of its own.
func TestRunBackupResumeBacksUpOnlyTheRowsAfterTheCheckpoint(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	rows := make([]string, 0, 5)
	for i := 1; i <= 5; i++ {
		key := fmt.Sprintf("k%d", i)
		f.objects[key] = fakeBackupObject{ETag: md5Hex(content), Content: content}
		rows = append(rows, "srcbucket\x1f"+key+"\x1f"+md5Hex(content))
	}
	// The previous run was killed once its checkpoint passed row 2.
	prev := t.TempDir()
	writeFile(t, prev, backupListName, strings.Join(rows, "\n")+"\n")
	writeFile(t, prev, backupCheckpointName, "2\n")
	dir := t.TempDir()

	var buf bytes.Buffer
	if err := runBackup(backupRunConfig(f, dir), "srcbucket", "", prev, &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}
	for _, want := range []string{"read: 3", "backup_ok: 3"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("summary missing %s\nfull:\n%s", want, buf.String())
		}
	}
	for i := 3; i <= 5; i++ {
		if got := f.relayed[fmt.Sprintf("k%d", i)]; !bytes.Equal(got, content) {
			t.Errorf("k%d was not relayed after the checkpoint; got %q, want %q", i, got, content)
		}
	}
	for i := 1; i <= 2; i++ {
		if _, ok := f.relayed[fmt.Sprintf("k%d", i)]; ok {
			t.Errorf("k%d was relayed although its row is before the checkpoint", i)
		}
	}
	assertFileContent(t, dir, backupListName, strings.Join(rows[2:], "\n")+"\n")
	assertFileContent(t, dir, backupCheckpointName, "3\n")
}

// TestRunBackupResumeRefusesADirectoryWithoutAList — the directory named to
// -resume-backup holds no list, here because that run was killed while
// copying it. Nothing is backed up, and the run stops before it opens its
// result files, so the directory it would have written stays empty.
func TestRunBackupResumeRefusesADirectoryWithoutAList(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	f.objects["k1"] = fakeBackupObject{ETag: md5Hex(content), Content: content}
	prev := t.TempDir()
	writeFile(t, prev, backupListName+".tmp", "srcbucket\x1fk1\x1f"+md5Hex(content)+"\n")
	dir := t.TempDir()

	var buf bytes.Buffer
	err := runBackup(backupRunConfig(f, dir), "srcbucket", "", prev, &buf)
	if err == nil || !strings.Contains(err.Error(), backupListName) {
		t.Fatalf("run error = %v, want one naming the missing %s", err, backupListName)
	}
	if len(f.relayed) != 0 {
		t.Errorf("relayed %v although the run could not resume", f.relayed)
	}
	assertDirEmpty(t, dir)
}

// TestRunBackupWithAnEmptyList — a run with nothing to back up ends with a
// checkpoint at row 0, and resuming from it has nothing to do either.
func TestRunBackupWithAnEmptyList(t *testing.T) {
	f := newFakeBackupS3Server(t)
	dir := t.TempDir()
	cfg := backupRunConfig(f, dir)
	input := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(input, nil, 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := runBackup(cfg, "srcbucket", input, "", &buf); err != nil {
		t.Fatalf("first run returned err: %v", err)
	}
	if !strings.Contains(buf.String(), "read: 0") {
		t.Errorf("first run's summary is missing read: 0\nfull:\n%s", buf.String())
	}
	assertFileContent(t, dir, backupCheckpointName, "0\n")

	buf.Reset()
	if err := runBackup(cfg, "srcbucket", "", dir, &buf); err != nil {
		t.Fatalf("resumed run returned err: %v", err)
	}
	if !strings.Contains(buf.String(), "read: 0") {
		t.Errorf("resumed run's summary is missing read: 0\nfull:\n%s", buf.String())
	}
	assertFileContent(t, dir, backupListName, "")
	assertFileContent(t, dir, backupCheckpointName, "0\n")
}

// TestFileSourceReportsAMalformedRowAsHandled — a malformed row is over
// once its line is in parse_failed.txt: the list reader reports it at once,
// so a checkpoint is not held up by it.
func TestFileSourceReportsAMalformedRowAsHandled(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	f.objects["k1"] = fakeBackupObject{ETag: md5Hex(content), Content: content}
	dir := t.TempDir()
	cfg := backupRunConfig(f, dir)
	out, err := NewBackupOutput(cfg, "srcbucket")
	if err != nil {
		t.Fatal(err)
	}
	inputDir := t.TempDir()
	path := filepath.Join(inputDir, "list.txt")
	input := "not a row\n" + "srcbucket\x1fk1\x1f" + md5Hex(content) + "\n"
	if err := os.WriteFile(path, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}

	var reported []int64
	src := newFileSource[backupJob](path, "srcbucket", out, NewStats(), parseBackupJob)
	src.onMalformed = func(row int64) { reported = append(reported, row) }
	ch := make(chan backupJob, 4)
	if err := src.Run(ch); err != nil {
		t.Fatal(err)
	}
	close(ch)

	var jobs []backupJob
	for job := range ch {
		jobs = append(jobs, job)
	}
	if len(jobs) != 1 || jobs[0].task.Key != "k1" || jobs[0].row != 2 {
		t.Errorf("jobs = %+v; want one, the row 2 object k1", jobs)
	}
	if len(reported) != 1 || reported[0] != 1 {
		t.Errorf("malformed rows reported = %v; want [1]", reported)
	}
	// The result lines reach the file when the output is closed.
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "parse_failed.txt", "not a row\n")
}

// TestFileSourceSkipsTheRowsHandledBefore — a run that goes on with its
// list as it is starts at the row after its checkpoint: the rows before it
// are neither parsed nor counted as read, and the rows read keep the
// numbers they have in the list.
func TestFileSourceSkipsTheRowsHandledBefore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.txt")
	list := ""
	for _, key := range []string{"k1", "k2", "k3"} {
		list += "srcbucket\x1f" + key + "\x1f" + md5Hex([]byte(key)) + "\n"
	}
	if err := os.WriteFile(path, []byte(list), 0644); err != nil {
		t.Fatal(err)
	}
	stats := NewStats()
	src := newFileSource[backupJob](path, "srcbucket", &Output{}, stats, parseBackupJob)
	src.handledBefore = 2
	ch := make(chan backupJob, 4)
	if err := src.Run(ch); err != nil {
		t.Fatal(err)
	}
	close(ch)
	var jobs []backupJob
	for job := range ch {
		jobs = append(jobs, job)
	}
	if len(jobs) != 1 || jobs[0].task.Key != "k3" || jobs[0].row != 3 {
		t.Errorf("jobs = %+v; want one, the row 3 object k3", jobs)
	}
	if got := stats.Snapshot().ReadLines; got != 1 {
		t.Errorf("rows counted as read = %d; want 1: the two handled before are not read", got)
	}
}

// TestFileSourceReportsAMalformedRowOnlyOnceItsLineIsHandedOver — a
// malformed row counts as handled only once its line has been handed to the
// output. Before that the line is nowhere: a checkpoint that already passed
// the row would let a resume skip it without a trace. The output here takes
// the line only when the test reads it, so the source can be seen waiting.
func TestFileSourceReportsAMalformedRowOnlyOnceItsLineIsHandedOver(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(path, []byte("not a row\n"), 0644); err != nil {
		t.Fatal(err)
	}
	// An output whose parse_failed channel nobody drains but the test.
	out := &Output{parseFailedCh: make(chan string)}
	reported := make(chan int64, 1)
	src := newFileSource[backupJob](path, "srcbucket", out, NewStats(), parseBackupJob)
	src.onMalformed = func(row int64) { reported <- row }
	done := make(chan error, 1)
	go func() { done <- src.Run(make(chan backupJob, 1)) }()

	// The source is blocked on handing the line over; nothing is reported.
	select {
	case row := <-reported:
		t.Fatalf("row %d was reported handled before its line reached parse_failed", row)
	case <-time.After(50 * time.Millisecond):
	}
	if line := <-out.parseFailedCh; line != "not a row" {
		t.Errorf("the line handed to parse_failed = %q, want the malformed line", line)
	}
	select {
	case row := <-reported:
		if row != 1 {
			t.Errorf("the row reported handled = %d; want 1", row)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the malformed row was not reported handled once its line was handed over")
	}
	if err := <-done; err != nil {
		t.Fatalf("the source returned %v", err)
	}
}

// storedReads returns the reads of the backup bucket's objects so far.
func (f *fakeBackupS3Server) storedReads() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.stored.reads)
}

// TestRunBackupFileVerifiesTheBackupObject — after writing the access
// permissions, the run reads the backup object's content headers and access
// permissions back (its tags only when the source's HEAD counted any) and
// compares them with what it uploaded. A difference puts the row into
// backup_failed.txt with stage=verify and both values into the log.
func TestRunBackupFileVerifiesTheBackupObject(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tamper    func(http.Header)
		ok        bool
		wantReads []string
	}{
		{"the backup object carries what was uploaded", nil, true, []string{"reg1 head", "reg1 tagging", "reg1 acl"}},
		// The first difference ends the read-back: the access permissions
		// are not read.
		{"the backup object answers with another content type", func(h http.Header) { h.Set("Content-Type", "text/plain") }, false, []string{"reg1 head"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeBackupS3Server(t)
			f.stored.tamper = tc.tamper

			regContent := []byte("plain regular object body")
			f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(regContent), Content: regContent, Headers: http.Header{
				"Content-Type":     {"image/jpeg"},
				"X-Amz-Meta-Batch": {"20261220"},
			}, Tags: "env=team%20a"}

			host := strings.TrimPrefix(f.srv.URL, "http://")
			dir := t.TempDir()
			cfgPath := filepath.Join(dir, "cfg.yaml")
			cfgContent := "endpoints:\n  - " + host + "\n" +
				"scheme: http\naccounts:\n  - ak: test\n    sk: test\n    buckets: [srcbucket]\n" +
				"list_concurrency: 2\ncheck_concurrency: 2\n" +
				"output_dir: " + dir + "\nbackup_output_dir: " + dir + "\n" +
				"backup_buckets: {srcbucket: dstbucket}\nmax_keys: 1000\n"
			if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			cfg = cfg.forBucket("srcbucket")

			backupPath := filepath.Join(dir, "list.txt")
			reg1Row := "srcbucket\x1freg1\x1f" + f.objects["reg1"].ETag
			if err := os.WriteFile(backupPath, []byte(reg1Row+"\n"), 0644); err != nil {
				t.Fatal(err)
			}

			var buf bytes.Buffer
			if err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf); err != nil {
				t.Fatalf("run returned err: %v", err)
			}

			if want := tc.wantReads; !slices.Equal(f.storedReads(), want) {
				t.Errorf("reads of the backup object = %v, want %v", f.storedReads(), want)
			}
			if tc.ok {
				assertFileContent(t, cfg.BackupOutputDir, "backup_ok.txt", reg1Row+"\n")
				return
			}
			assertFileContent(t, cfg.BackupOutputDir, "backup_failed.txt", reg1Row+"\n")
			logContent, err := os.ReadFile(filepath.Join(cfg.BackupOutputDir, "backup_failed.log"))
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{"stage=verify", "content type", "image/jpeg", "text/plain"} {
				if !strings.Contains(string(logContent), want) {
					t.Errorf("backup_failed.log missing %q: %s", want, logContent)
				}
			}
			if data, err := os.ReadFile(filepath.Join(cfg.BackupOutputDir, "backup_ok.txt")); err == nil && len(data) > 0 {
				t.Errorf("backup_ok.txt = %q, want nothing", data)
			}
		})
	}
}

// TestRunBackupFileLeavesTheContentHeadersOutOfTheSignature — the switch
// reaches the uploads of a run: with sigv4_sign_content_headers off in the
// config file, the requests that upload a regular and a multipart object
// carry the six content headers without signing them, and the backup objects
// keep the source's values.
func TestRunBackupFileLeavesTheContentHeadersOutOfTheSignature(t *testing.T) {
	f := newFakeBackupS3Server(t)
	contentHeaders := http.Header{
		"Content-Type":        {"image/jpeg"},
		"Cache-Control":       {"max-age=3600, must-revalidate"},
		"Content-Disposition": {`attachment; filename="a.jpg"`},
		"Content-Encoding":    {"gzip"},
		"Content-Language":    {"zh-CN"},
		"Expires":             {"Thu, 01 Dec 2094 16:00:00 GMT"},
		"X-Amz-Meta-Batch":    {"20261220"},
	}
	regContent := []byte("plain regular object body")
	mpContent := []byte("multipart content, in two parts")
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex(regContent), Content: regContent, Headers: contentHeaders}
	f.objects["mp1"] = fakeBackupObject{
		ETag:    multipartETag(map[int][]byte{1: mpContent[:10], 2: mpContent[10:]}),
		Content: mpContent, Headers: contentHeaders,
	}

	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfgContent := "endpoints:\n  - " + host + "\n" +
		"scheme: http\naccounts:\n  - ak: test\n    sk: test\n    buckets: [srcbucket]\n" +
		"list_concurrency: 2\ncheck_concurrency: 2\n" +
		"output_dir: " + dir + "\nbackup_output_dir: " + dir + "\n" +
		"backup_buckets: {srcbucket: dstbucket}\nmax_keys: 1000\n" +
		"sigv4_sign_content_headers: false\n"
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg = cfg.forBucket("srcbucket")

	backupPath := filepath.Join(dir, "list.txt")
	reg1Row := "srcbucket\x1freg1\x1f" + f.objects["reg1"].ETag
	mp1Row := fmt.Sprintf("srcbucket\x1fmp1\x1f%s\x1f0\x1f%d", f.objects["mp1"].ETag, 10)
	if err := os.WriteFile(backupPath, []byte(reg1Row+"\n"+mp1Row+"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", "", backupPath, "", &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}
	assertFileContentUnordered(t, cfg.OutputDir, "backup_ok.txt", reg1Row+"\n"+mp1Row+"\n")

	for _, key := range []string{"reg1", "mp1"} {
		uploaded := f.stored.objects[key]
		if uploaded == nil {
			t.Fatalf("%s was not uploaded into the backup bucket", key)
		}
		auth := uploaded.headers.Get("Authorization")
		for name, values := range contentHeaders {
			if got := uploaded.headers.Get(name); got != values[0] {
				t.Errorf("%s of %s on the wire = %q, want %q", name, key, got, values[0])
			}
			if name == "X-Amz-Meta-Batch" {
				continue
			}
			if signedHeader(auth, strings.ToLower(name)) {
				t.Errorf("%s of %s is among the signed headers", name, key)
			}
		}
		for _, name := range []string{"host", "x-amz-date", "x-amz-content-sha256", "x-amz-meta-batch"} {
			if !signedHeader(auth, name) {
				t.Errorf("%s of %s is not among the signed headers", name, key)
			}
		}
	}
}
