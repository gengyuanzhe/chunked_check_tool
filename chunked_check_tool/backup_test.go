// backup_test.go
package main

import (
	"bytes"
	"crypto/md5"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// corruptBody matches chunkSigRe (64-hex signature + CRLF), like the
// bodies in checker_test.go.
const corruptBody = "1000;chunk-signature=abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789\r\n"

func md5Hex(b []byte) string {
	return fmt.Sprintf("%x", md5.Sum(b))
}

// relayBody is a two-part multipart source body: offsets [0,5) and [5,10).
var relayBody = []byte("AAAAABBBBB")

func relayParts() map[int][]byte {
	return map[int][]byte{1: relayBody[0:5], 2: relayBody[5:]}
}

// newBackupTestEnv wires a BackupChecker against a FakeS3 for the source
// bucket and its twin for the backup bucket, with the read-back of the copy
// switched on. The returned flush func closes the output (flushing the
// async writer goroutines) exactly once — call it before reading result
// files; t.Cleanup also holds a reference so a forgotten call is harmless.
func newBackupTestEnv(t *testing.T, f *FakeS3) (*BackupChecker, string, func()) {
	t.Helper()
	return newBackupTestEnvWith(t, f, newBackupTwin(f), true)
}

// newBackupTestEnvWith is newBackupTestEnv with the backup bucket's fake and
// the read-back switch chosen by the caller.
func newBackupTestEnvWith(t *testing.T, f, b *FakeS3, verify bool) (*BackupChecker, string, func()) {
	t.Helper()
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, BackupOutputDir: dir, BackupBucket: "dstbucket", VerifyBackupMetadata: verify}
	out, err := NewBackupOutput(cfg, "mybucket")
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	flush := func() {
		once.Do(func() {
			if err := out.Close(); err != nil {
				t.Logf("output close: %v", err)
			}
		})
	}
	t.Cleanup(flush)
	stats := NewStats()
	return NewBackupChecker(f, b, out, stats, cfg), dir, flush
}

func readBackupFile(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(data)
}

// TestBackupCheckerRegularRelaysAndMatchesETag — a regular object is
// downloaded in one piece, streamed to the backup bucket, and the
// returned ETag must equal the HEAD ETag.
func TestBackupCheckerRegularRelaysAndMatchesETag(t *testing.T) {
	content := []byte("hello backup world")
	f := &FakeS3{
		Heads:       map[string]HeadInfo{"k1": {ETag: md5Hex(content), Size: int64(len(content))}},
		RelayBodies: map[string][]byte{"k1": content},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if len(f.Puts) != 1 || f.Puts[0].Bucket != "dstbucket" || f.Puts[0].Key != "k1" {
		t.Fatalf("puts = %+v, want one dstbucket/k1", f.Puts)
	}
	if f.Puts[0].Content != string(content) {
		t.Errorf("relayed content = %q, want %q", f.Puts[0].Content, content)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_ok.txt = %q, want %q", got, "mybucket|k1\n")
	}
	if len(f.Aborted) != 0 {
		t.Errorf("aborted = %v, want none for regular relay", f.Aborted)
	}
}

// TestBackupCheckerRegularETagMismatch — a faithful relay whose source
// ETag disagrees with the destination ETag flags backup_failed (stage=
// etag); the bad copy stays in the destination bucket as evidence.
func TestBackupCheckerRegularETagMismatch(t *testing.T) {
	content := []byte("hello backup world")
	f := &FakeS3{
		Heads:       map[string]HeadInfo{"k1": {ETag: "00000000000000000000000000000000", Size: int64(len(content))}},
		RelayBodies: map[string][]byte{"k1": content},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	// The row carries the bogus source ETag, so the object is relayed; what
	// the relay reproduces is then compared against it.
	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: "00000000000000000000000000000000"})
	flush()

	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	logContent := readBackupFile(t, dir, "backup_failed.log")
	if !strings.Contains(logContent, "stage=etag") {
		t.Errorf("backup_failed.log missing stage=etag: %q", logContent)
	}
	// The uploaded copy remains recorded (evidence).
	if len(f.Puts) != 1 {
		t.Errorf("puts = %d, want 1 (bad copy kept)", len(f.Puts))
	}
}

// TestBackupCheckerRegularZeroSize — empty regular objects skip the
// download entirely; the empty-object MD5 is a constant so the ETag check
// still applies.
func TestBackupCheckerRegularZeroSize(t *testing.T) {
	f := &FakeS3{
		Heads:       map[string]HeadInfo{"empty": {ETag: md5Hex(nil), Size: 0}},
		RelayBodies: map[string][]byte{"empty": nil},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "empty", RawLine: "mybucket|empty", ETag: md5Hex(nil)})
	flush()

	if len(f.Puts) != 1 || f.Puts[0].Content != "" {
		t.Fatalf("puts = %+v, want one empty upload", f.Puts)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|empty\n" {
		t.Errorf("backup_ok.txt = %q", got)
	}
}

// TestBackupCheckerMultipartCorruptRelaysByOffsets — a multipart object is
// re-uploaded as parts split exactly at the input line's offsets, and the
// resulting multipart ETag must equal the source ETag. Backup does not
// probe for corruption — the input list comes from a check run, so whatever
// the body looks like, the object is relayed.
func TestBackupCheckerMultipartCorruptRelaysByOffsets(t *testing.T) {
	srcETag := multipartETag(relayParts())
	f := &FakeS3{
		Heads:       map[string]HeadInfo{"mp1": {ETag: srcETag, Size: int64(len(relayBody))}},
		RelayBodies: map[string][]byte{"mp1": relayBody},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "mp1", RawLine: "mybucket|mp1|2|0|5", ETag: multipartETag(relayParts()), IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if len(f.Completed) != 1 {
		t.Fatalf("completed = %+v, want one multipart upload", f.Completed)
	}
	got := f.Completed[0]
	if got.Bucket != "dstbucket" || got.Key != "mp1" {
		t.Errorf("completed = %+v, want dstbucket/mp1", got)
	}
	if got.ETag != srcETag {
		t.Errorf("completed etag = %q, want src etag %q", got.ETag, srcETag)
	}
	if string(got.Parts[1]) != "AAAAA" || string(got.Parts[2]) != "BBBBB" {
		t.Errorf("parts = %v, want split at offsets [0,5)", got.Parts)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|mp1|2|0|5\n" {
		t.Errorf("backup_ok.txt = %q", got)
	}
	if len(f.Aborted) != 0 {
		t.Errorf("aborted = %v, want none on success", f.Aborted)
	}
}

// TestBackupCheckerMultipartRelaysWithoutProbing — backup must NOT probe the
// object body (no RangeGetAt at all): the corruption verdict was made by the
// check run that produced the input list. Guards against reintroducing the
// old verify step, which read every multipart before relaying it (and
// skipped the ones it judged clean — silently skipping objects the check
// stage had already flagged).
func TestBackupCheckerMultipartRelaysWithoutProbing(t *testing.T) {
	srcETag := multipartETag(relayParts())
	probes := 0
	f := &FakeS3{
		Heads: map[string]HeadInfo{"mp1": {ETag: srcETag, Size: int64(len(relayBody))}},
		RangeGetHandler: func(offset, length int64) ([]byte, error) {
			probes++
			return []byte("no signature in this body"), nil
		},
		RelayBodies: map[string][]byte{"mp1": relayBody},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "mp1", RawLine: "mybucket|mp1|2|0|5", ETag: multipartETag(relayParts()), IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if probes != 0 {
		t.Errorf("RangeGetAt called %d times, want 0 (backup never probes)", probes)
	}
	if len(f.Completed) != 1 {
		t.Fatalf("completed = %+v, want one (clean multipart is relayed regardless)", f.Completed)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|mp1|2|0|5\n" {
		t.Errorf("backup_ok.txt = %q", got)
	}
}

// TestBackupCheckerMultipartETagMismatch — the relay succeeded but the
// reassembled ETag differs from the source (e.g. offsets were not the
// original part boundaries) → backup_failed stage=etag, copy kept.
func TestBackupCheckerMultipartETagMismatch(t *testing.T) {
	f := &FakeS3{
		Heads:       map[string]HeadInfo{"mp1": {ETag: "0123456789abcdef0123456789abcdef-2", Size: int64(len(relayBody))}},
		RelayBodies: map[string][]byte{"mp1": relayBody},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "mp1", RawLine: "mybucket|mp1|2|0|5", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|mp1|2|0|5\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	logContent := readBackupFile(t, dir, "backup_failed.log")
	if !strings.Contains(logContent, "stage=etag") {
		t.Errorf("backup_failed.log missing stage=etag: %q", logContent)
	}
	if len(f.Completed) != 1 {
		t.Errorf("completed = %d, want 1 (copy kept as evidence)", len(f.Completed))
	}
}

// TestBackupCheckerMismatchLogsHeadETag — both mismatch directions land in
// mismatch.txt (raw line) AND mismatch.log, which must carry the line's
// declared type, the HEAD ETag/size, and an actionable reason. The log is
// what makes an all-mismatch run diagnosable: without it the raw line
// alone cannot tell whether the line shape or the server's ETag is at
// fault.
func TestBackupCheckerMismatchLogsHeadETag(t *testing.T) {
	f := &FakeS3{Heads: map[string]HeadInfo{
		// k1: line says regular, HEAD says multipart (the corrupted_mp.txt
		// direct-feed case).
		"k1": {ETag: "0123456789abcdef0123456789abcdef-2", Size: 10},
		// k2: line says multipart, HEAD says regular.
		"k2": {ETag: "0123456789abcdef0123456789abcdef", Size: 10},
	}}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: "0123456789abcdef0123456789abcdef"})
	c.Handle(BackupTask{Key: "k2", RawLine: "mybucket|k2|1|0", ETag: "0123456789abcdef0123456789abcdef-1", IsMultipart: true, Offsets: []int64{0}})
	flush()

	if got := readBackupFile(t, dir, "mismatch.txt"); got != "mybucket|k1\nmybucket|k2|1|0\n" {
		t.Errorf("mismatch.txt = %q, want both raw lines", got)
	}
	logContent := readBackupFile(t, dir, "mismatch.log")
	for _, want := range []string{
		"key=k1",
		"line_is_multipart=false",
		"head_etag=0123456789abcdef0123456789abcdef-2",
		"head_size=10",
		"line is regular (no offsets) but HEAD ETag is multipart-style",
		"key=k2",
		"line_is_multipart=true",
		"head_etag=0123456789abcdef0123456789abcdef",
		"line declares multipart (offsets present) but HEAD ETag is a plain MD5",
	} {
		if !strings.Contains(logContent, want) {
			t.Errorf("mismatch.log missing %q:\n%s", want, logContent)
		}
	}
	if got := c.stats.Snapshot().BackupMismatch; got != 2 {
		t.Errorf("BackupMismatch = %d, want 2", got)
	}
	if len(f.Puts) != 0 {
		t.Errorf("puts = %+v, want none (mismatch never relays)", f.Puts)
	}
	if want := []string{"head", "head"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v: a mismatch reads neither the tags nor the access permissions", f.Seq, want)
	}
}

func TestBackupCheckerHeadErrorFails(t *testing.T) {
	f := &FakeS3{HeadErr: fakeS3Err(404, "NoSuchKey", "", "")}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "gone", RawLine: "mybucket|gone"})
	flush()

	if len(f.Puts) != 0 && len(f.Completed) != 0 {
		t.Fatalf("no upload expected")
	}
	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|gone\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	if got := c.stats.Snapshot().BackupFailed; got != 1 {
		t.Errorf("BackupFailed = %d, want 1", got)
	}
	logContent := readBackupFile(t, dir, "backup_failed.log")
	if !strings.Contains(logContent, "stage=head") {
		t.Errorf("backup_failed.log missing stage=head: %q", logContent)
	}
}

// TestBackupCheckerUploadPartErrorAborts — a part-upload failure aborts
// the multipart upload and records backup_failed stage=upload.
func TestBackupCheckerUploadPartErrorAborts(t *testing.T) {
	f := &FakeS3{
		Heads:     map[string]HeadInfo{"mp1": {ETag: "0123456789abcdef0123456789abcdef-2", Size: int64(len(relayBody))}},
		UploadErr: errors.New("connection reset by peer"),
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "mp1", RawLine: "mybucket|mp1|2|0|5", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|mp1|2|0|5\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	logContent := readBackupFile(t, dir, "backup_failed.log")
	if !strings.Contains(logContent, "stage=upload") {
		t.Errorf("backup_failed.log missing stage=upload: %q", logContent)
	}
	if len(f.Aborted) != 1 {
		t.Errorf("aborted = %v, want the in-progress upload aborted", f.Aborted)
	}
	if len(f.Completed) != 0 {
		t.Errorf("completed = %d, want 0", len(f.Completed))
	}
}

// TestBackupCheckerDownloadErrorAborts — a part download failure aborts too.
func TestBackupCheckerDownloadErrorAborts(t *testing.T) {
	f := &FakeS3{
		Heads:       map[string]HeadInfo{"mp1": {ETag: "0123456789abcdef0123456789abcdef-2", Size: int64(len(relayBody))}},
		DownloadErr: errors.New("dial tcp: connection refused"),
	}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "mp1", RawLine: "mybucket|mp1|2|0|5", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|mp1|2|0|5\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	if len(f.Aborted) != 1 {
		t.Errorf("aborted = %v, want the in-progress upload aborted", f.Aborted)
	}
}

func TestBackupCheckerMismatchBothDirections(t *testing.T) {
	f := &FakeS3{Heads: map[string]HeadInfo{
		"reg-line-mp-head": {ETag: "0123456789abcdef0123456789abcdef-2", Size: 10}, // line says regular, HEAD says multipart
		"mp-line-reg-head": {ETag: "0123456789abcdef0123456789abcdef", Size: 10},   // line says multipart, HEAD says regular
	}}
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "reg-line-mp-head", RawLine: "mybucket|reg-line-mp-head", ETag: "0123456789abcdef0123456789abcdef"})
	c.Handle(BackupTask{Key: "mp-line-reg-head", RawLine: "mybucket|mp-line-reg-head|1|0", ETag: "0123456789abcdef0123456789abcdef-1", IsMultipart: true, Offsets: []int64{0}})
	flush()

	if len(f.Puts) != 0 || len(f.Completed) != 0 {
		t.Fatalf("no upload expected on mismatch")
	}
	want := "mybucket|reg-line-mp-head\nmybucket|mp-line-reg-head|1|0\n"
	if got := readBackupFile(t, dir, "mismatch.txt"); got != want {
		t.Errorf("mismatch.txt = %q, want %q", got, want)
	}
	if got := c.stats.Snapshot().BackupMismatch; got != 2 {
		t.Errorf("BackupMismatch = %d, want 2", got)
	}
}

// TestBackupCheckerStatsSnapshot — counters through one of each outcome.
func TestBackupCheckerStatsSnapshot(t *testing.T) {
	regContent := []byte("regular body")
	f := &FakeS3{
		Heads: map[string]HeadInfo{
			"ok-reg": {ETag: md5Hex(regContent), Size: int64(len(regContent))},
			"ok-mp":  {ETag: multipartETag(relayParts()), Size: int64(len(relayBody))},
			"mm":     {ETag: "0123456789abcdef0123456789abcdef-2", Size: 10},
		},
		RelayBodies: map[string][]byte{"ok-reg": regContent, "ok-mp": relayBody},
	}
	c, _, _ := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "ok-reg", RawLine: "mybucket|ok-reg", ETag: md5Hex(regContent)})
	c.Handle(BackupTask{Key: "ok-mp", RawLine: "mybucket|ok-mp|2|0|5", ETag: multipartETag(relayParts()), IsMultipart: true, Offsets: []int64{0, 5}})
	c.Handle(BackupTask{Key: "mm", RawLine: "mybucket|mm"})

	snap := c.stats.Snapshot()
	if snap.BackupOk != 2 || snap.BackupMismatch != 1 || snap.BackupFailed != 0 {
		t.Errorf("backup stats = ok:%d failed:%d mismatch:%d, want 2/0/1",
			snap.BackupOk, snap.BackupFailed, snap.BackupMismatch)
	}
}

// srcACL is the source object's access permissions as a storage writes
// them: an XML declaration, newlines and a comment.
var srcACL = []byte(`<?xml version="1.0" encoding="UTF-8"?>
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
`)

// srcTags are the source object's tags.
var srcTags = []Tag{{Key: "env", Value: "prod"}, {Key: "owner", Value: "team-a"}}

// metaHead is the HEAD answer of an object that carries content
// information, one user-metadata entry and tagCount tags (nil: the answer
// has no x-amz-tagging-count).
func metaHead(etag string, size int64, tagCount *int32) HeadInfo {
	return HeadInfo{ETag: etag, Size: size, Meta: ObjectHead{
		ContentType:             "image/jpeg",
		CacheControl:            "max-age=3600",
		ContentDisposition:      `attachment; filename="a.jpg"`,
		ContentEncoding:         "gzip",
		ContentLanguage:         "zh-CN",
		Expires:                 "Wed, 21 Oct 2026 07:28:00 GMT",
		WebsiteRedirectLocation: "/index.html",
		Metadata:                map[string]string{"batch": "20261220"},
		TagCount:                tagCount,
	}}
}

// metaFake is a FakeS3 whose object k1 has the HEAD answer head, the tags
// of srcTags and the access permissions of srcACL.
func metaFake(head HeadInfo, body []byte) *FakeS3 {
	return &FakeS3{
		Heads:       map[string]HeadInfo{"k1": head},
		RelayBodies: map[string][]byte{"k1": body},
		Tags:        map[string][]Tag{"k1": srcTags},
		ACLs:        map[string][]byte{"k1": srcACL},
	}
}

// TestBackupCheckerCarriesTheMetadataOntoTheBackupObject — a regular object
// is backed up with the content headers and tags of its HEAD answer and
// tags, and the source's access permissions are written onto the copy.
func TestBackupCheckerCarriesTheMetadataOntoTheBackupObject(t *testing.T) {
	content := []byte("hello backup world")
	head := metaHead(md5Hex(content), int64(len(content)), aws.Int32(2))
	f := metaFake(head, content)
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if want := []string{"head", "tagging", "acl", "put", "putacl"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v", f.Seq, want)
	}
	if want := uploadMeta(head.Meta, srcTags); !reflect.DeepEqual(f.Puts[0].Meta, want) {
		t.Errorf("the upload carried %+v, want %+v", f.Puts[0].Meta, want)
	}
	if len(f.ACLPuts) != 1 {
		t.Fatalf("acl puts = %+v, want exactly one", f.ACLPuts)
	}
	if got := f.ACLPuts[0]; got.Bucket != "dstbucket" || got.Key != "k1" || !bytes.Equal(got.XML, srcACL) {
		t.Errorf("acl put = %+v, want dstbucket/k1 with the source's bytes %q", got, srcACL)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_ok.txt = %q, want %q", got, "mybucket|k1\n")
	}
}

// TestBackupCheckerMultipartCarriesTheMetadataAndWritesTheACLAfterComplete —
// a multipart object carries the content headers and tags on the request
// that creates the upload, and its access permissions are written only once
// every part is uploaded and the upload is completed.
func TestBackupCheckerMultipartCarriesTheMetadataAndWritesTheACLAfterComplete(t *testing.T) {
	srcETag := multipartETag(relayParts())
	head := metaHead(srcETag, int64(len(relayBody)), aws.Int32(2))
	f := metaFake(head, relayBody)
	c, _, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1|2|0|5", ETag: srcETag, IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if want := []string{"head", "tagging", "acl", "create", "part", "part", "complete", "putacl"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v", f.Seq, want)
	}
	if want := uploadMeta(head.Meta, srcTags); !reflect.DeepEqual(f.Creates[0].Meta, want) {
		t.Errorf("the upload carried %+v, want %+v", f.Creates[0].Meta, want)
	}
	if len(f.ACLPuts) != 1 {
		t.Errorf("acl puts = %+v, want exactly one", f.ACLPuts)
	}
}

// TestBackupCheckerDoesNotReadTagsWithoutATagCount — a HEAD answer without
// x-amz-tagging-count means the object has no tags: they are not read.
func TestBackupCheckerDoesNotReadTagsWithoutATagCount(t *testing.T) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), nil), content)
	c, _, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if want := []string{"head", "acl", "put", "putacl"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v", f.Seq, want)
	}
}

// TestBackupCheckerReadsTagsWhenTheCountIsZero — a tag count of 0 is still a
// count: the tags are read, and an empty set leaves x-amz-tagging off.
func TestBackupCheckerReadsTagsWhenTheCountIsZero(t *testing.T) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), aws.Int32(0)), content)
	f.Tags = nil
	c, _, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if !slices.Contains(f.Seq, "tagging") {
		t.Errorf("requests = %v, want the tags to be read", f.Seq)
	}
	if got := f.Puts[0].Meta.Tagging; got != "" {
		t.Errorf("the upload carried x-amz-tagging %q, want none", got)
	}
}

// TestBackupCheckerTaggingFailureFailsBeforeAnyUpload — the tags of an
// object that cannot be read fail the row before a byte is uploaded.
func TestBackupCheckerTaggingFailureFailsBeforeAnyUpload(t *testing.T) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), aws.Int32(2)), content)
	f.TagErr = fakeS3Err(403, "AccessDenied", "", "")
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	if logContent := readBackupFile(t, dir, "backup_failed.log"); !strings.Contains(logContent, "stage=tags") {
		t.Errorf("backup_failed.log missing stage=tags: %q", logContent)
	}
	if want := []string{"head", "tagging"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v", f.Seq, want)
	}
}

// TestBackupCheckerACLFailureFailsBeforeAnyUpload — the access permissions
// of an object that cannot be read fail the row before a byte is uploaded.
func TestBackupCheckerACLFailureFailsBeforeAnyUpload(t *testing.T) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), nil), content)
	f.ACLErr = fakeS3Err(403, "AccessDenied", "", "")
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if logContent := readBackupFile(t, dir, "backup_failed.log"); !strings.Contains(logContent, "stage=acl") {
		t.Errorf("backup_failed.log missing stage=acl: %q", logContent)
	}
	if want := []string{"head", "acl"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v", f.Seq, want)
	}
}

// TestBackupCheckerEmptyACLBodyFailsBeforeAnyUpload — an empty
// access-permissions answer is not something to write back: the row fails
// before a byte is uploaded, and the node is not blamed for it.
func TestBackupCheckerEmptyACLBodyFailsBeforeAnyUpload(t *testing.T) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), nil), content)
	f.ACLs = map[string][]byte{"k1": {}}
	c, dir, flush := newBackupTestEnv(t, f)

	verdict, err := c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if verdict != nodeAnswered || err != nil {
		t.Errorf("Handle returned %v, %v, want nodeAnswered, nil", verdict, err)
	}
	if logContent := readBackupFile(t, dir, "backup_failed.log"); !strings.Contains(logContent, "stage=acl") {
		t.Errorf("backup_failed.log missing stage=acl: %q", logContent)
	}
	if want := []string{"head", "acl"}; !reflect.DeepEqual(f.Seq, want) {
		t.Errorf("requests = %v, want %v", f.Seq, want)
	}
}

// TestBackupCheckerPutACLFailureFailsTheRow — the bytes are in the backup
// bucket, but writing the access permissions onto them failed: the row is a
// failure.
func TestBackupCheckerPutACLFailureFailsTheRow(t *testing.T) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), aws.Int32(2)), content)
	f.PutACLErr = fakeS3Err(500, "InternalError", "", "")
	c, dir, flush := newBackupTestEnv(t, f)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_failed.txt = %q", got)
	}
	if logContent := readBackupFile(t, dir, "backup_failed.log"); !strings.Contains(logContent, "stage=acl_write") {
		t.Errorf("backup_failed.log missing stage=acl_write: %q", logContent)
	}
	if len(f.Seq) == 0 || f.Seq[len(f.Seq)-1] != "putacl" {
		t.Errorf("requests = %v, want the last one to be putacl", f.Seq)
	}
	if len(f.Puts) != 1 {
		t.Errorf("puts = %d, want 1 (the bytes are already in the backup bucket)", len(f.Puts))
	}
}

// TestBackupCheckerETagMismatchWritesNoACL — a copy whose ETag does not
// reproduce the source's is a failed row: no access permissions are written
// onto it.
func TestBackupCheckerETagMismatchWritesNoACL(t *testing.T) {
	content := []byte("hello backup world")
	const bogus = "00000000000000000000000000000000"
	f := metaFake(metaHead(bogus, int64(len(content)), aws.Int32(2)), content)
	c, dir, flush := newBackupTestEnv(t, f)

	// The row carries the bogus source ETag, so the object is relayed; what
	// the relay reproduces is then compared against it.
	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: bogus})
	flush()

	if slices.Contains(f.Seq, "putacl") {
		t.Errorf("requests = %v, want no putacl", f.Seq)
	}
	if logContent := readBackupFile(t, dir, "backup_failed.log"); !strings.Contains(logContent, "stage=etag") {
		t.Errorf("backup_failed.log missing stage=etag: %q", logContent)
	}
}

// verifyEnv is a source fake with content information, tags and access
// permissions on k1, and the fake that answers for the backup bucket.
func verifyEnv(tagCount *int32) (*FakeS3, *FakeS3, []byte) {
	content := []byte("hello backup world")
	f := metaFake(metaHead(md5Hex(content), int64(len(content)), tagCount), content)
	return f, newBackupTwin(f), content
}

// assertVerifiedRowFailed checks what every failed read-back leaves behind:
// the row in backup_failed.txt, its stage in the log and no ok row.
func assertVerifiedRowFailed(t *testing.T, dir string, wantInLog ...string) {
	t.Helper()
	if got := readBackupFile(t, dir, "backup_failed.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_failed.txt = %q, want the raw line", got)
	}
	logContent := readBackupFile(t, dir, "backup_failed.log")
	for _, want := range append([]string{"stage=verify"}, wantInLog...) {
		if !strings.Contains(logContent, want) {
			t.Errorf("backup_failed.log missing %q: %s", want, logContent)
		}
	}
	if data, err := os.ReadFile(filepath.Join(dir, "backup_ok.txt")); err == nil && len(data) > 0 {
		t.Errorf("backup_ok.txt = %q, want nothing", data)
	}
}

// TestBackupCheckerVerifiesTheBackupObject — after the access permissions
// are written, the backup object's content headers, its tags (only when the
// source's HEAD counted any) and its access permissions are read back; they
// match what was uploaded, so the row is backed up.
func TestBackupCheckerVerifiesTheBackupObject(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tagCount *int32
		want     []string
	}{
		{"with tags", aws.Int32(2), []string{"head", "tagging", "acl"}},
		{"without tags", nil, []string{"head", "acl"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, b, content := verifyEnv(tc.tagCount)
			c, dir, flush := newBackupTestEnvWith(t, f, b, true)

			c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
			flush()

			if !reflect.DeepEqual(b.Seq, tc.want) {
				t.Errorf("requests to the backup bucket = %v, want %v", b.Seq, tc.want)
			}
			if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|k1\n" {
				t.Errorf("backup_ok.txt = %q, want the raw line", got)
			}
		})
	}
}

// TestBackupCheckerVerifyFindsADifferentContentHeader — the backup object
// answers with another content type than the one uploaded: the row fails
// with stage=verify and both values in the log, and the node answered.
func TestBackupCheckerVerifyFindsADifferentContentHeader(t *testing.T) {
	f, b, content := verifyEnv(aws.Int32(2))
	stored := b.Heads["k1"]
	stored.Meta.ContentType = "text/plain"
	b.Heads["k1"] = stored
	c, dir, flush := newBackupTestEnvWith(t, f, b, true)

	verdict, err := c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if verdict != nodeAnswered || err != nil {
		t.Errorf("Handle = %v, %v, want nodeAnswered, nil: a difference is not a node fault", verdict, err)
	}
	assertVerifiedRowFailed(t, dir, "content type", "image/jpeg", "text/plain")
}

// TestBackupCheckerVerifyFindsDifferentTags — the backup object lacks the
// value the source has for one tag.
func TestBackupCheckerVerifyFindsDifferentTags(t *testing.T) {
	f, b, content := verifyEnv(aws.Int32(2))
	b.Tags["k1"] = []Tag{{Key: "env", Value: "staging"}, {Key: "owner", Value: "team-a"}}
	c, dir, flush := newBackupTestEnvWith(t, f, b, true)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	assertVerifiedRowFailed(t, dir, "tags", "prod", "staging")
}

// aclPolicy is what the SDK parses from srcACL with the grant given to
// granteeID.
func aclPolicy(granteeID string) *types.AccessControlPolicy {
	return &types.AccessControlPolicy{
		Owner: &types.Owner{ID: aws.String("owner-id"), DisplayName: aws.String("owner")},
		Grants: []types.Grant{{
			Grantee:    &types.Grantee{Type: types.Type("CanonicalUser"), ID: aws.String(granteeID)},
			Permission: types.PermissionRead,
		}},
	}
}

// TestBackupCheckerVerifyFindsDifferentAccessPermissions — the backup object
// answers with other bytes and another grantee than the ones written: the
// structures differ, so the row fails.
func TestBackupCheckerVerifyFindsDifferentAccessPermissions(t *testing.T) {
	f, b, content := verifyEnv(aws.Int32(2))
	f.ACLPolicies = map[string]*types.AccessControlPolicy{"k1": aclPolicy("other-id")}
	b.ACLPolicies = map[string]*types.AccessControlPolicy{"k1": aclPolicy("third-id")}
	b.ACLs["k1"] = bytes.Replace(srcACL, []byte("other-id"), []byte("third-id"), 1)
	c, dir, flush := newBackupTestEnvWith(t, f, b, true)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	assertVerifiedRowFailed(t, dir, "access permissions", "other-id", "third-id")
}

// TestBackupCheckerVerifyAcceptsOtherBytesWithTheSamePermissions — the
// backup object answers with its access permissions in other bytes (another
// display name) and the same structure: the row is backed up.
func TestBackupCheckerVerifyAcceptsOtherBytesWithTheSamePermissions(t *testing.T) {
	f, b, content := verifyEnv(aws.Int32(2))
	f.ACLPolicies = map[string]*types.AccessControlPolicy{"k1": aclPolicy("other-id")}
	b.ACLPolicies = map[string]*types.AccessControlPolicy{"k1": aclPolicy("other-id")}
	b.ACLs["k1"] = bytes.Replace(srcACL, []byte("<DisplayName>owner</DisplayName>"), []byte("<DisplayName>the backup bucket's owner</DisplayName>"), 1)
	c, dir, flush := newBackupTestEnvWith(t, f, b, true)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_ok.txt = %q, want the raw line", got)
	}
}

// TestBackupCheckerVerifyReadFailureFailsTheRow — a read of the backup
// object that fails is a request error: the row fails with stage=verify and
// the worker counts it as a node failure.
func TestBackupCheckerVerifyReadFailureFailsTheRow(t *testing.T) {
	f, b, content := verifyEnv(aws.Int32(2))
	b.HeadErr = fakeS3Err(503, "SlowDown", "", "")
	c, dir, flush := newBackupTestEnvWith(t, f, b, true)

	verdict, err := c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if verdict != nodeFailed || err == nil {
		t.Errorf("Handle = %v, %v, want nodeFailed with the request's error", verdict, err)
	}
	assertVerifiedRowFailed(t, dir)
}

// TestBackupCheckerWithoutVerifyReadsNothing — with the switch off the
// backup object is not read back at all.
func TestBackupCheckerWithoutVerifyReadsNothing(t *testing.T) {
	f, b, content := verifyEnv(aws.Int32(2))
	c, dir, flush := newBackupTestEnvWith(t, f, b, false)

	c.Handle(BackupTask{Key: "k1", RawLine: "mybucket|k1", ETag: md5Hex(content)})
	flush()

	if len(b.Seq) != 0 {
		t.Errorf("requests to the backup bucket = %v, want none", b.Seq)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "mybucket|k1\n" {
		t.Errorf("backup_ok.txt = %q, want the raw line", got)
	}
}
