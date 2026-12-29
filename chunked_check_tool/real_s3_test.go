// real_s3_test.go — what the smoke tests that run against a real S3 endpoint
// share, and the end-to-end test of the result rows on one.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// realS3 is a real S3 endpoint for the smoke tests that need one. They skip
// unless S3_ENDPOINT is set:
//
//	S3_ENDPOINT=127.0.0.1:9100 S3_AK=minioadmin S3_SK=minioadmin123 \
//	  go test . -run RealS3 -v
type realS3 struct {
	endpoint, ak, sk string
	client           *s3.Client
}

func realS3OrSkip(t *testing.T) realS3 {
	t.Helper()
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set S3_ENDPOINT to run the real-S3 smoke tests")
	}
	ak, sk := envOr("S3_AK", "testak"), envOr("S3_SK", "testsk123")
	client, err := NewAWSClient(endpoint, ak, sk, false, 0, 0)
	if err != nil {
		t.Fatalf("aws client: %v", err)
	}
	return realS3{endpoint: endpoint, ak: ak, sk: sk, client: client}
}

// config is a Config for run() against this endpoint. The caller sets what
// its mode needs: OutputDir, and BackupOutputDir and BackupBucket for
// -backup-file. Built by hand, it leaves the six standard content headers
// of an upload out of the signature (the zero value of
// sigv4_sign_content_headers), so the backup runs here relay with them
// unsigned.
func (e realS3) config() *Config {
	return &Config{
		Endpoints:        []string{e.endpoint},
		Scheme:           "http",
		AK:               e.ak,
		SK:               e.sk,
		CheckConcurrency: 4,
		ListConcurrency:  2,
		MaxKeys:          1000,
	}
}

// ensureBucket creates bucket, or accepts that it is there already.
func (e realS3) ensureBucket(t *testing.T, bucket string) {
	t.Helper()
	_, err := e.client.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	if err != nil {
		var ae smithy.APIError
		if !errors.As(err, &ae) || ae.ErrorCode() != "BucketAlreadyOwnedByYou" {
			t.Fatalf("make bucket %s: %v", bucket, err)
		}
	}
}

// putRegular seeds one object with a single PUT.
func (e realS3) putRegular(t *testing.T, bucket, key string, content []byte) {
	t.Helper()
	_, err := e.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(content),
		ContentLength: aws.Int64(int64(len(content))),
	})
	if err != nil {
		t.Fatalf("put %s/%s: %v", bucket, key, err)
	}
}

// putMultipart seeds one object uploaded in the given parts, so that its
// ETag is <md5>-<len(parts)>.
func (e realS3) putMultipart(t *testing.T, bucket, key string, parts ...[]byte) {
	t.Helper()
	ctx := context.Background()
	uploadID, err := e.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		t.Fatalf("initiate %s/%s: %v", bucket, key, err)
	}
	var completed []types.CompletedPart
	for i, p := range parts {
		op, err := e.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:        aws.String(bucket),
			Key:           aws.String(key),
			UploadId:      uploadID.UploadId,
			PartNumber:    aws.Int32(int32(i + 1)),
			Body:          bytes.NewReader(p),
			ContentLength: aws.Int64(int64(len(p))),
		})
		if err != nil {
			t.Fatalf("part %d of %s/%s: %v", i+1, bucket, key, err)
		}
		// Trim to mirror the tool's own CompleteMultipart path (it re-wraps
		// UploadPart's trimmed etag).
		completed = append(completed, types.CompletedPart{
			PartNumber: aws.Int32(int32(i + 1)),
			ETag:       aws.String(trimETagQuotes(aws.ToString(op.ETag))),
		})
	}
	if _, err := e.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(bucket),
		Key:             aws.String(key),
		UploadId:        uploadID.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	}); err != nil {
		t.Fatalf("complete %s/%s: %v", bucket, key, err)
	}
}

// headETag returns the object's ETag with the quotes stripped.
func (e realS3) headETag(t *testing.T, bucket, key string) string {
	t.Helper()
	out, err := e.client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		t.Fatalf("stat %s/%s: %v", bucket, key, err)
	}
	return trimETagQuotes(aws.ToString(out.ETag))
}

// getObject returns the object's whole body.
func (e realS3) getObject(t *testing.T, bucket, key string) []byte {
	t.Helper()
	out, err := e.client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		t.Fatalf("get %s/%s: %v", bucket, key, err)
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("read %s/%s: %v", bucket, key, err)
	}
	return b
}

// countObjects returns how many objects under prefix the bucket holds. It
// lists with ListObjects (V1), the way the tool does, and pages with the last
// key: no delimiter is set, so the response carries no NextMarker.
func (e realS3) countObjects(t *testing.T, bucket, prefix string) int {
	t.Helper()
	n := 0
	input := &s3.ListObjectsInput{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	for {
		out, err := e.client.ListObjects(context.Background(), input)
		if err != nil {
			t.Fatalf("list %s/%s: %v", bucket, prefix, err)
		}
		n += len(out.Contents)
		if !aws.ToBool(out.IsTruncated) {
			return n
		}
		if len(out.Contents) == 0 {
			t.Fatalf("list %s/%s: a truncated page with no contents; there is no key to page on", bucket, prefix)
		}
		input.Marker = out.Contents[len(out.Contents)-1].Key
	}
}

// wireKeys lists the whole bucket the way a client asks for encoding-type=url
// and maps each key to the name the endpoint put on the wire for it. It lists
// with ListObjects (V1) and pages with the last key, sent back decoded: a
// marker is a key, and the server takes a key in its raw form (measured on
// minio and AWS on 2026-11-30).
func (e realS3) wireKeys(t *testing.T, bucket string) map[string]string {
	t.Helper()
	names := map[string]string{}
	input := &s3.ListObjectsInput{Bucket: aws.String(bucket), EncodingType: types.EncodingTypeUrl}
	for {
		out, err := e.client.ListObjects(context.Background(), input)
		if err != nil {
			t.Fatalf("list %s with encoding-type=url: %v", bucket, err)
		}
		var last string
		for _, o := range out.Contents {
			raw, err := url.QueryUnescape(aws.ToString(o.Key))
			if err != nil {
				t.Fatalf("a wire name does not url-decode: %q: %v", aws.ToString(o.Key), err)
			}
			names[raw] = aws.ToString(o.Key)
			last = raw
		}
		if !aws.ToBool(out.IsTruncated) {
			return names
		}
		if last == "" {
			t.Fatalf("list %s with encoding-type=url: a truncated page with no contents; there is no key to page on", bucket)
		}
		input.Marker = aws.String(last)
	}
}

// chunkSigHeader opens the body of a corrupted regular object, or of a
// corrupted part: what a signed streaming upload leaves behind when the
// server stores the framing.
func chunkSigHeader() string {
	return "100000;chunk-signature=" + strings.Repeat("ab", 32) + "\r\n"
}

// filler is a deterministic body of n bytes.
func filler(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i)%251 + seed
	}
	return b
}

// rowsOf returns the rows of a result file a run wrote into dir. The file
// is at the root of dir (mp_check_failed.txt, ...) or in the owner directory
// the run created under it (<ownerID>/corrupted_objects.txt, ...).
func rowsOf(t *testing.T, dir, name string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if os.IsNotExist(err) {
		matches, globErr := filepath.Glob(filepath.Join(dir, "*", name))
		if globErr != nil || len(matches) != 1 {
			t.Fatalf("%d files named %s under %s (err %v), want exactly one", len(matches), name, dir, globErr)
		}
		data, err = os.ReadFile(matches[0])
	}
	if err != nil {
		t.Fatalf("read %s in %s: %v", name, dir, err)
	}
	if s := strings.TrimRight(string(data), "\n"); s != "" {
		return strings.Split(s, "\n")
	}
	return nil
}

// assertRows fails unless the rows of name in dir are exactly want, in any
// order: check workers finish concurrently.
func assertRows(t *testing.T, dir, name string, want ...string) {
	t.Helper()
	got := rowsOf(t, dir, name)
	sort.Strings(got)
	sort.Strings(want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%s = %q, want %q", name, got, want)
	}
}

// TestScanPagesWithV1RealS3 — against a real endpoint the scan pages a
// prefix with ListObjects (V1). It asks for one entry per page, so that
// every entry is a page boundary, and must list each object exactly once,
// with encoding_type_url off and on.
//
// The names are chosen for what a boundary can get wrong. The directory
// "pg/a one/" sorts first, and the object "pg/a two" sorts between that
// directory and the encoded form of its name ("pg/a+one/"): a marker sent
// back still encoded skips it (measured on minio and AWS on 2026-11-30).
// The other names hold the characters encoding-type=url escapes: + ~ %.
//
// TestRowsFeedBackRealS3 lists its five objects in one page. This is the
// test where the tool's own paging meets a real server.
func TestScanPagesWithV1RealS3(t *testing.T) {
	// The scan logs each journal snapshot; keep the test output clean.
	var logs bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	env := realS3OrSkip(t)
	bkt := envOr("S3_PAGING_BUCKET", "rows-paging")
	env.ensureBucket(t, bkt)

	body := filler(4096, 7)
	var want []string
	for _, key := range []string{
		"pg/a one/obj", // the directory pg/a one/
		"pg/a two",
		"pg/b",
		"pg/e+f.bin",
		"pg/g~h.bin",
		"pg/i%j.bin",
	} {
		env.putRegular(t, bkt, key, body)
		want = append(want, bkt+"\x1f"+escapeServerField(key)+"\x1f"+md5Hex(body))
	}

	for _, enc := range []bool{false, true} {
		dir := t.TempDir()
		cfg := env.config()
		cfg.OutputDir, cfg.MaxKeys = dir, 1
		cfg.IsCheck, cfg.IsSuccessLog, cfg.EncodingTypeURL = true, true, enc
		var buf bytes.Buffer
		// A marker that does not move the listing on makes the scan list one
		// page forever (that is what minio does when the marker goes back
		// still encoded): the test has to fail, not hang.
		done := make(chan error, 1)
		go func() { done <- run(cfg, bkt, "pg/", "", "", "", "", &buf) }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("scan (encoding_type_url=%t): %v\n%s", enc, err, buf.String())
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("scan (encoding_type_url=%t) did not finish in 30 s: a page is being listed over and over", enc)
		}
		// Six entries under pg/, the directory and five objects, one page each,
		// and one page inside the directory.
		out := buf.String()
		for _, have := range []string{"list_calls: 7\n", "ok_obj: 6 ", "list_failed: 0 ", "check_failed: 0 "} {
			if !strings.Contains(out, have) {
				t.Errorf("scan (encoding_type_url=%t): summary lacks %q:\n%s", enc, have, out)
			}
		}
		assertRows(t, dir, "ok_objects.txt", want...)
	}
}

// TestRowsFeedBackRealS3 — on a real endpoint the result rows a scan writes
// carry the objects' real ETags, and they are what the next steps read:
// -check-file takes the multipart rows (once their part offsets are added)
// and writes rows of its own, and -backup-file relays from the rows the two
// wrote before, each copy verified against the ETag on its row. Every row
// that goes from one step to the next is a row the previous step wrote,
// except two rows for objects that were "rewritten" — rows whose ETag is not
// the object's — which check how each mode treats an object that changed
// since its row was written: -check-file checks it as what it is now,
// -backup-file does not relay it.
//
// The key on a row is the name the endpoint itself puts on the wire for a
// listing that asks for encoding-type=url (escapeServerField). One object's
// key holds a space and each of / * ~ + %, the characters the tool's former
// escape (url.QueryEscape, until 2026-11-30) wrote differently; it goes
// through all three steps.
func TestRowsFeedBackRealS3(t *testing.T) {
	// The scan logs each journal snapshot; keep the test output clean.
	var logs bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	env := realS3OrSkip(t)
	srcBkt := envOr("S3_ROWS_BUCKET", "rows-src")
	dstBkt := envOr("S3_ROWS_BACKUP_BUCKET", "rows-dst")
	env.ensureBucket(t, srcBkt)
	env.ensureBucket(t, dstBkt)

	// Five objects. Two are multipart with two parts of 5 MiB and 1 MiB. One
	// is a corrupted regular object under a directory, with a space and each
	// of / * ~ + % in its key.
	const partSize = 5 << 20
	const oddKey = "dir one/two*three~four+fif%.bin"
	env.putRegular(t, srcBkt, "reg-corrupt", append([]byte(chunkSigHeader()), filler(1<<20, 1)...))
	env.putRegular(t, srcBkt, "reg-clean", filler(1<<20, 2))
	env.putMultipart(t, srcBkt, "mp-corrupt",
		append([]byte(chunkSigHeader()), filler(partSize-len(chunkSigHeader()), 3)...), filler(1<<20, 5))
	env.putMultipart(t, srcBkt, "mp-clean", filler(partSize, 4), filler(1<<20, 5))
	env.putRegular(t, srcBkt, oddKey, append([]byte(chunkSigHeader()), filler(1<<20, 6)...))

	// row is what every step writes for key: the bucket; the key as the
	// endpoint names it on the wire (wireKeys), which is the form the result
	// files hold; the object's ETag as the endpoint reports it; then the part
	// offsets.
	wire := env.wireKeys(t, srcBkt)
	const oddWire = "dir+one/two*three%7Efour%2Bfif%25.bin"
	if got := wire[oddKey]; got != oddWire {
		t.Errorf("the endpoint names %q %q on the wire, want %q", oddKey, got, oddWire)
	}
	row := func(key string, offsets ...int64) string {
		t.Helper()
		name, listed := wire[key]
		if !listed {
			t.Fatalf("%q is not in the listing of %s", key, srcBkt)
		}
		fields := []string{srcBkt, name, env.headETag(t, srcBkt, key)}
		for _, off := range offsets {
			fields = append(fields, strconv.FormatInt(off, 10))
		}
		return strings.Join(fields, rowSep)
	}
	writeList := func(rows ...string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "list.txt")
		if err := os.WriteFile(path, []byte(strings.Join(rows, "\n")+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	var buf bytes.Buffer

	// 1. The scan, multipart check off: the regular objects are probed, the
	// multipart ones are recorded unverified.
	scanDir := t.TempDir()
	cfg := env.config()
	cfg.OutputDir, cfg.IsCheck, cfg.IsSuccessLog = scanDir, true, true
	buf.Reset()
	if err := run(cfg, srcBkt, "", "", "", "", "", &buf); err != nil {
		t.Fatalf("scan: %v\n%s", err, buf.String())
	}
	if out := buf.String(); !strings.Contains(out, "list_mp: 2") || !strings.Contains(out, "ok_obj: 1 corrupt_obj: 2") ||
		!strings.Contains(out, "list_failed: 0") {
		t.Fatalf("the scan did not end as expected:\n%s", buf.String())
	}
	assertRows(t, scanDir, "corrupted_objects.txt", row("reg-corrupt"), row(oddKey))
	assertRows(t, scanDir, "ok_objects.txt", row("reg-clean"))
	assertRows(t, scanDir, "mp.txt", row("mp-corrupt"), row("mp-clean"))

	// The rows are the same when the scan's own LIST asks for
	// encoding-type=url: the wire names are decoded when the LIST comes back
	// and reach the files in that same form. (assertRows compares the rows
	// regardless of their order: check workers finish concurrently.)
	urlDir := t.TempDir()
	cfg = env.config()
	cfg.OutputDir, cfg.IsCheck, cfg.IsSuccessLog, cfg.EncodingTypeURL = urlDir, true, true, true
	buf.Reset()
	if err := run(cfg, srcBkt, "", "", "", "", "", &buf); err != nil {
		t.Fatalf("scan with encoding_type_url: %v\n%s", err, buf.String())
	}
	for _, name := range []string{"corrupted_objects.txt", "ok_objects.txt", "mp.txt"} {
		assertRows(t, urlDir, name, rowsOf(t, scanDir, name)...)
	}

	// 2. -check-file on the multipart objects and on the corrupted regular
	// ones. mp.txt rows carry no offsets, so the part offsets are added
	// here, as an operator would. The last row is for an object that was
	// rewritten since: reg-clean is a regular object, its row says multipart
	// with the ETag of an earlier version.
	const staleETag = "00000000000000000000000000000000-2"
	checkDir := t.TempDir()
	var input []string
	for _, r := range rowsOf(t, scanDir, "mp.txt") {
		input = append(input, r+"\x1f0\x1f"+strconv.Itoa(partSize))
	}
	input = append(input, rowsOf(t, scanDir, "corrupted_objects.txt")...)
	input = append(input, srcBkt+"\x1freg-clean\x1f"+staleETag+"\x1f0\x1f"+strconv.Itoa(partSize))
	cfg = env.config()
	cfg.OutputDir, cfg.IsCheck = checkDir, true
	buf.Reset()
	if err := run(cfg, srcBkt, "", "", writeList(input...), "", "", &buf); err != nil {
		t.Fatalf("-check-file: %v\n%s", err, buf.String())
	}
	if out := buf.String(); !strings.Contains(out, "ok_obj: 1 corrupt_obj: 2 ok_mp: 1 corrupt_mp: 1 check_failed: 0 mp_check_failed: 0 parse_failed: 0") {
		t.Fatalf("-check-file did not end as expected:\n%s", buf.String())
	}
	assertRows(t, checkDir, "corrupted_mp.txt", row("mp-corrupt", 0, partSize))
	assertRows(t, checkDir, "ok_mp.txt", row("mp-clean", 0, partSize))
	assertRows(t, checkDir, "corrupted_objects.txt", row("reg-corrupt"), row(oddKey))
	// The rewritten object was checked as the regular object it is, and
	// run.log says it was rewritten.
	assertRows(t, checkDir, "ok_objects.txt", row("reg-clean"))
	if line := logs.String(); !strings.Contains(line, "rewritten") || !strings.Contains(line, `key="reg-clean" row_etag="`+staleETag+`"`) {
		t.Errorf("run.log does not say that reg-clean was rewritten: %q", line)
	}

	// 3. -backup-file on the corrupt objects, from the rows steps 1 and 2
	// wrote, and on a row for mp-clean with a stale ETag: that object was
	// "rewritten", and what is there now is not what the check judged.
	backupDir := t.TempDir()
	staleRow := srcBkt + "\x1fmp-clean\x1f" + staleETag + "\x1f0\x1f" + strconv.Itoa(partSize)
	list := writeList(append(rowsOf(t, scanDir, "corrupted_objects.txt"), append(rowsOf(t, checkDir, "corrupted_mp.txt"), staleRow)...)...)
	cfg = env.config()
	cfg.OutputDir, cfg.BackupOutputDir, cfg.BackupBucket = backupDir, backupDir, dstBkt
	buf.Reset()
	if err := run(cfg, srcBkt, "", "", "", list, "", &buf); err != nil {
		t.Fatalf("-backup-file: %v\n%s", err, buf.String())
	}
	if out := buf.String(); !strings.Contains(out, "backup_ok: 3 backup_failed: 0 backup_mismatch: 1 parse_failed: 0") {
		t.Fatalf("-backup-file did not end as expected:\n%s", buf.String())
	}
	assertRows(t, backupDir, "backup_ok.txt", row("reg-corrupt"), row(oddKey), row("mp-corrupt", 0, partSize))
	assertRows(t, backupDir, "mismatch.txt", staleRow)
	mismatchLog, err := os.ReadFile(filepath.Join(backupDir, "mismatch.log"))
	if err != nil || !strings.Contains(string(mismatchLog), "line_etag="+staleETag) || !strings.Contains(string(mismatchLog), "head_etag="+env.headETag(t, srcBkt, "mp-clean")) {
		t.Errorf("mismatch.log does not carry both ETags of mp-clean (err=%v):\n%s", err, mismatchLog)
	}
	for _, key := range []string{"reg-corrupt", "mp-corrupt", oddKey} {
		if got := env.headETag(t, dstBkt, key); got != env.headETag(t, srcBkt, key) {
			t.Errorf("the backup of %s has etag %q, the source %q", key, got, env.headETag(t, srcBkt, key))
		}
	}
}

// TestLongChunkHeaderRealS3 — on a real endpoint a chunk header longer than
// 128 bytes is found wherever a corrupted upload puts one. The AWS SDK for
// .NET writes a 168-byte header for a chunk signed with SigV4a (the signature
// padded to 144 characters, sigV4aHead); the head probes read 256 bytes, so
// they hold it whole: at the head of an object read by head and tail probes,
// in an object small enough to be read at once, and at the head of a
// multipart part — also a last part shorter than the read itself. The tail
// probe goes on reading 128 bytes and still finds the trailer marker.
//
// TestRowsFeedBackRealS3 covers a SigV4 header (89 bytes) on a real endpoint
// through the scan, -check-file and -backup-file. What it does not cover is
// a header that does not fit in the 128 bytes the probes used to read.
func TestLongChunkHeaderRealS3(t *testing.T) {
	// The scan logs each journal snapshot; keep the test output clean.
	var logs bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	env := realS3OrSkip(t)
	bkt := envOr("S3_LONG_HEADER_BUCKET", "rows-long-header")
	env.ensureBucket(t, bkt)

	const partSize = 5 << 20
	// withHead is a body of size bytes that opens with head.
	withHead := func(size int, head string) []byte {
		b := filler(size, 1)
		copy(b, head)
		return b
	}
	// Six regular objects. reg-trailer is an unsigned-trailer upload: it
	// opens with a chunk-size line, so the head probe is followed by a tail
	// one, and ends with the marker.
	const trailerTail = "\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n"
	regTrailer := withHead(4096, "2000\r\n")
	copy(regTrailer[4096-len(trailerTail):], trailerTail)
	regular := []struct {
		key     string
		body    []byte
		corrupt bool
	}{
		{"reg-sigv4a-large", withHead(4096, sigV4aHead), true},
		{"reg-sigv4a-whole", withHead(1024, sigV4aHead), true}, // read at once: at most the threshold
		{"reg-sigv4a-1025", withHead(1025, sigV4aHead), true},  // one byte over: head and tail probes
		{"reg-uppercase", withHead(4096, "12C;chunk-signature="+strings.Repeat("ab", 32)+"\r\n"), true},
		{"reg-trailer", regTrailer, true},
		{"reg-clean", filler(4096, 1), false},
	}
	for _, o := range regular {
		env.putRegular(t, bkt, o.key, o.body)
	}
	// Three multipart objects of a 5 MiB part and a second one. The second
	// part of mp-sigv4a-short-last is 200 bytes, less than a head probe
	// reads, and holds the whole header.
	env.putMultipart(t, bkt, "mp-sigv4a-part", filler(partSize, 1), withHead(1<<20, sigV4aHead))
	env.putMultipart(t, bkt, "mp-sigv4a-short-last", filler(partSize, 1), withHead(200, sigV4aHead))
	env.putMultipart(t, bkt, "mp-clean", filler(partSize, 1), filler(1<<20, 1))

	row := func(key string, offsets ...int64) string {
		t.Helper()
		fields := []string{bkt, key, env.headETag(t, bkt, key)}
		for _, off := range offsets {
			fields = append(fields, strconv.FormatInt(off, 10))
		}
		return strings.Join(fields, rowSep)
	}
	var buf bytes.Buffer

	// 1. The scan, multipart check off: every regular object with a header
	// is corrupted, the clean one is not, and the multipart ones are
	// recorded unverified.
	scanDir := t.TempDir()
	cfg := env.config()
	cfg.OutputDir, cfg.IsCheck, cfg.IsSuccessLog = scanDir, true, true
	buf.Reset()
	if err := run(cfg, bkt, "", "", "", "", "", &buf); err != nil {
		t.Fatalf("scan: %v\n%s", err, buf.String())
	}
	if out := buf.String(); !strings.Contains(out, "list_all: 9 (list_obj: 6 list_mp: 3)") ||
		!strings.Contains(out, "ok_obj: 1 corrupt_obj: 5") || !strings.Contains(out, "check_failed: 0") {
		t.Fatalf("the scan did not end as expected:\n%s", buf.String())
	}
	var wantCorrupt []string
	for _, o := range regular {
		if o.corrupt {
			wantCorrupt = append(wantCorrupt, row(o.key))
		}
	}
	assertRows(t, scanDir, "corrupted_objects.txt", wantCorrupt...)
	assertRows(t, scanDir, "ok_objects.txt", row("reg-clean"))
	assertRows(t, scanDir, "mp.txt", row("mp-sigv4a-part"), row("mp-sigv4a-short-last"), row("mp-clean"))

	// 2. -check-file on the multipart objects, with their part offsets.
	checkDir := t.TempDir()
	list := filepath.Join(t.TempDir(), "list.txt")
	rows := []string{row("mp-sigv4a-part", 0, partSize), row("mp-sigv4a-short-last", 0, partSize), row("mp-clean", 0, partSize)}
	if err := os.WriteFile(list, []byte(strings.Join(rows, "\n")+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	cfg = env.config()
	cfg.OutputDir, cfg.IsCheck = checkDir, true
	buf.Reset()
	if err := run(cfg, bkt, "", "", list, "", "", &buf); err != nil {
		t.Fatalf("-check-file: %v\n%s", err, buf.String())
	}
	if out := buf.String(); !strings.Contains(out, "ok_mp: 1 corrupt_mp: 2 check_failed: 0 mp_check_failed: 0 parse_failed: 0") {
		t.Fatalf("-check-file did not end as expected:\n%s", buf.String())
	}
	assertRows(t, checkDir, "corrupted_mp.txt", row("mp-sigv4a-part", 0, partSize), row("mp-sigv4a-short-last", 0, partSize))
	assertRows(t, checkDir, "ok_mp.txt", row("mp-clean", 0, partSize))
}
