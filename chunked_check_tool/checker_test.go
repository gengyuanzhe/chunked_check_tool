package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIsNormalETag(t *testing.T) {
	cases := []struct {
		etag   string
		normal bool
	}{
		{"0123456789abcdef0123456789abcdef", true},
		{"0123456789abcdef0123456789abcdef-2", false},
		{"ABCDEF0123456789abcdef0123456789abcdef", false}, // uppercase + too long
		{"", false},
		{"short", false},
		{"0123456789ABCDEF0123456789ABCDEF", false}, // uppercase
	}
	for _, c := range cases {
		got := isNormalETag(c.etag)
		if got != c.normal {
			t.Errorf("isNormalETag(%q)=%v want %v", c.etag, got, c.normal)
		}
	}
}

func TestChunkSigRegex(t *testing.T) {
	// The chunk-signature pattern a run uses when the config names none.
	re := (&Config{}).patterns().chunkSigRe
	// sig is a 64-character signature: the HMAC-SHA256 that SigV4 produces.
	const sig = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	cases := []struct {
		body  string
		match bool
	}{
		{"1000;chunk-signature=" + sig + "\r\n", true},
		{"ff;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\n", true},
		{"hello world", false},
		{"1000;chunk-signature=short\r\n", false}, // not hexadecimal characters
		{";chunk-signature=abcdef\r\n", false},    // empty chunk size
		{"1000;notchunk-signature=abc\r\n", false},
		{"ff;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\n", false}, // bare \n not CRLF — protocol mandates CRLF
		// Anchored: the header must be the first bytes of the probe. Every
		// probe starts at the object or at a part, where a corrupted body
		// puts it; the same text inside a probe is object data.
		{"garbage prefix 1000;chunk-signature=" + sig + "\r\n", false},
		// The chunk size is hexadecimal in either case: the AWS SDK for .NET
		// writes it in uppercase (300 bytes is "12C").
		{"12C;chunk-signature=" + sig + "\r\n", true},
		// The signature is not always 64 characters. A chunk can also be
		// signed with SigV4a (AWS4-ECDSA-P256-SHA256): the AWS SDK for .NET
		// writes that signature in hex, padded with '*' to 144 characters.
		{"14000;chunk-signature=" + strings.Repeat("ab", 70) + "****\r\n", true},
		{"14000;chunk-signature=" + strings.Repeat("a", 142) + "\r\n", true}, // the same without padding
		// The bounds of the signature field: 32 to 256 characters.
		{"1000;chunk-signature=" + strings.Repeat("a", 32) + "\r\n", true},
		{"1000;chunk-signature=" + strings.Repeat("a", 31) + "\r\n", false},
		{"1000;chunk-signature=" + strings.Repeat("a", 256) + "\r\n", true},
		{"1000;chunk-signature=" + strings.Repeat("a", 257) + "\r\n", false},
		// A chunk is smaller than one upload (5 GB, 9 hex digits), so the
		// chunk size has at most 10 digits here.
		{"5000000000;chunk-signature=" + sig + "\r\n", true},
		{"50000000000;chunk-signature=" + sig + "\r\n", false},
	}
	for _, c := range cases {
		got := re.Match([]byte(c.body))
		if got != c.match {
			t.Errorf("Match(%q)=%v want %v", c.body, got, c.match)
		}
	}
}

// TestTrailerRegexMatchesEveryDocumentedEnding — the three endings of an
// unsigned-trailer body that the AWS user guide and the SDKs give: the
// value followed by CRLF CRLF (aws-sdk-go-v2, botocore), the value followed
// by a line feed and CRLF CRLF (minio-go, the guide's "optional \n"), and
// the guide's Example 1, which lists one more CRLF after the trailer chunk.
func TestTrailerRegexMatchesEveryDocumentedEnding(t *testing.T) {
	// The trailer pattern a run uses when the config names none.
	re := (&Config{}).patterns().trailerRe
	const head = "2000\r\n<object bytes>\r\n0\r\n"
	for name, body := range map[string]string{
		"aws-sdk-go-v2 and botocore": head + "x-amz-checksum-sha256:abc=\r\n\r\n",
		"minio-go":                   head + "x-amz-checksum-sha256:abc=\n\r\n\r\n",
		"AWS user guide example 1":   head + "x-amz-checksum-crc32:YABb/g==\n\r\n\r\n\r\n",
	} {
		if !re.Match([]byte(body)) {
			t.Errorf("trailerRe does not match the %s ending %q", name, body)
		}
	}
}

func TestCheckerHandleNormal(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	worker := &FakeS3{Body: []byte("normal object content here")}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "", ETag: "0123456789abcdef0123456789abcdef", Size: 1, IsMultipart: false, Offsets: nil})
	// success not enabled, no files written yet (deferred to Close)
}

func TestCheckerHandleCorrupted(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	body := []byte("1000;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\n")
	worker := &FakeS3{Body: body}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", Size: 1, IsMultipart: false, Offsets: nil})
	if s.Snapshot().CorruptedObjects != 1 {
		t.Errorf("corrupted=%d want 1", s.Snapshot().CorruptedObjects)
	}
}

func TestCheckerHandleMultipartSkipsRangeGet(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	called := false
	worker := &FakeS3{
		Body: nil,
		Err:  nil,
	}
	// 用一个 wrap 检测是否调用 RangeGet
	c := NewChecker(&callTrackingS3{FakeS3: worker, called: &called}, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", IsMultipart: true, Offsets: nil})
	if called {
		t.Error("RangeGet should not be called for multipart")
	}
	if got := s.Snapshot().OkMp; got != 0 {
		t.Errorf("ok_mp=%d want 0 (check off — not verified, must not claim clean)", got)
	}
}

func TestCheckerHandleRangeGetError(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	worker := &FakeS3{Err: context.DeadlineExceeded}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", Size: 1, IsMultipart: false, Offsets: nil})
	if s.Snapshot().CheckFailed != 1 {
		t.Errorf("checkfailed=%d want 1", s.Snapshot().CheckFailed)
	}
}

func TestCheckerHandleEmptyObjectSkipsRangeGet(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	called := false
	worker := &FakeS3{Err: errFake416}
	c := NewChecker(&callTrackingS3{FakeS3: worker, called: &called}, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", Size: 0, IsMultipart: false, Offsets: nil})
	if called {
		t.Error("RangeGet should not be called for size=0 object")
	}
	if got := s.Snapshot().CheckFailed; got != 0 {
		t.Errorf("checkfailed=%d want 0 (empty object should not be check-failed)", got)
	}
}

var errFake416 = errors.New("416 Range Not Satisfiable")

func TestCheckerHandleCheckFailedLogsStructured(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	s := NewStats()
	worker := &FakeS3{Err: fakeS3Err(416, "InvalidRange", "The requested range is not satisfiable", "REQ-1234-ABCD")}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef", Size: 1, IsMultipart: false, Offsets: nil})
	if err := out.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// check_failed.txt carries the key, the ETag and the owner (_unknown: the
	// object was not given one) — the .log next to it carries the structured
	// error info.
	cfBytes, err := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
	if err != nil {
		t.Fatalf("read check_failed.txt: %v", err)
	}
	if line := strings.TrimSpace(string(cfBytes)); line != "test-bkt\x1fpath/obj\x1f0123456789abcdef0123456789abcdef\x1f_unknown" {
		t.Errorf("check_failed.txt = %q, want %q", line, "test-bkt\x1fpath/obj\x1f0123456789abcdef0123456789abcdef\x1f_unknown")
	}

	// check_failed.log is slog text-handler output. req_id must appear
	// right after msg (before key).
	logBytes, err := os.ReadFile(filepath.Join(dir, "check_failed.log"))
	if err != nil {
		t.Fatalf("read check_failed.log: %v", err)
	}
	log := string(logBytes)
	for _, want := range []string{
		`level=ERROR`,
		`msg="check failed"`,
		`req_id=REQ-1234-ABCD`,
		`bucket=test-bkt`,
		`key=path/obj`,
		`http_code=416`,
		`s3_code=InvalidRange`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("check_failed.log missing %q\nfull log:\n%s", want, log)
		}
	}
	// Field order: msg must come before req_id, which must come before key.
	msgIdx := strings.Index(log, `msg="check failed"`)
	reqIdx := strings.Index(log, `req_id=REQ-1234-ABCD`)
	keyIdx := strings.Index(log, `key=path/obj`)
	if !(msgIdx < reqIdx && reqIdx < keyIdx) {
		t.Errorf("field order wrong: msg@%d req_id@%d key@%d\n%s", msgIdx, reqIdx, keyIdx, log)
	}
}

// chunkSigBody is a 128-byte body that matches chunkSigRe (the streaming
// chunked-upload signature header). Used to simulate a corrupted multipart
// part. The trailing bytes after the regex match are filler.
var chunkSigBody = []byte("1000;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\n" + strings.Repeat("x", 128-72-2))

// TestCheckerOffsetModeCleanMultipartWritesOkMp — offset mode: a multipart
// object whose parts all probe clean is counted ok_mp and written to
// <owner>/ok_mp.txt with its real part boundaries.
func TestCheckerOffsetModeCleanMultipartWritesOkMp(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, IsMultipartSuccessLog: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	s := NewStats()
	// 2 parts of 5MiB, both clean.
	worker := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		return []byte("clean part body, no signature"), nil
	}}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Size: 10 * 1024 * 1024, Offsets: []int64{0, 5242880}})
	if got := s.Snapshot().CorruptedMp; got != 0 {
		t.Errorf("corrupted_mp=%d want 0", got)
	}
	if got := s.Snapshot().OkMp; got != 1 {
		t.Errorf("ok_mp=%d want 1 (clean multipart passed the part check)", got)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "owner-A", "ok_mp.txt"))
	if err != nil {
		t.Fatalf("read ok_mp: %v", err)
	}
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f5242880" {
		t.Errorf("ok_mp.txt = %q, want %q (bucket\x1fkey\x1f<md5>-<partcnt>\x1foffsets)", line, "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f5242880")
	}
}

// range416S3 answers every range read with the 416 a real server gives for
// an empty object, and counts the calls.
type range416S3 struct {
	*FakeS3
	calls *int
}

func (c *range416S3) RangeGetAt(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	*c.calls++
	return nil, fakeS3Err(416, "InvalidRange", "The requested range is not satisfiable", "REQ-416")
}

// TestCheckerOffsetModeZeroSizeMultipartIsCleanWithoutProbe — offset mode:
// an empty multipart object (Size 0, ETag <md5>-1-0) parses to one part at
// offset 0. Probing it reads a range from an empty body, which the server
// answers with 416, so the object landed in mp_check_failed on every run and
// never cleared on retry. An empty object cannot hold leftover upload
// framing: it is clean, with no request at all.
func TestCheckerOffsetModeZeroSizeMultipartIsCleanWithoutProbe(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, IsMultipartSuccessLog: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	calls := 0
	s := NewStats()
	c := NewChecker(&range416S3{FakeS3: &FakeS3{}, calls: &calls}, out, s, cfg)
	// The task comes from the real resolveOffsets, as in the lister.
	task := resolveOffsets(ObjectInfo{Key: "empty", ETag: "0123456789abcdef0123456789abcdef-1-0", Size: 0, OwnerID: "owner-A"}, cfg)
	if len(task.Offsets) != 1 {
		t.Fatalf("ETag <md5>-1-0 with Size 0 should parse to one part, got offsets %v", task.Offsets)
	}
	c.Handle(task)
	if calls != 0 {
		t.Errorf("range requests = %d, want 0 (an empty object is not probed)", calls)
	}
	if snap := s.Snapshot(); snap.OkMp != 1 || snap.MpCheckFailed != 0 || snap.CorruptedMp != 0 {
		t.Errorf("ok_mp=%d mp_check_failed=%d corrupt_mp=%d, want 1/0/0",
			snap.OkMp, snap.MpCheckFailed, snap.CorruptedMp)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "owner-A", "ok_mp.txt"))
	if err != nil {
		t.Fatalf("read ok_mp.txt: %v", err)
	}
	if got, want := string(data), "test-bkt\x1fempty\x1f0123456789abcdef0123456789abcdef-1\x1f0\n"; got != want {
		t.Errorf("ok_mp.txt = %q, want %q", got, want)
	}
}

// TestCheckerCheckFileZeroSizeMultipartIsCleanWithoutProbe — the same object
// through a -check-file line: HEAD reports Size 0 and a multipart ETag, and
// the line carries [0]. This is the path a retry of the old mp_check_failed
// line took, so the line could never be cleared.
func TestCheckerCheckFileZeroSizeMultipartIsCleanWithoutProbe(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "mybucket", FileInputCheckFile)
	calls := 0
	s := NewStats()
	worker := &range416S3{
		FakeS3: &FakeS3{Heads: map[string]HeadInfo{"k": {ETag: "0123456789abcdef0123456789abcdef-1", Size: 0}}},
		calls:  &calls,
	}
	NewChecker(worker, out, s, cfg).Handle(VerifyTask{Key: "k", LineETag: "0123456789abcdef0123456789abcdef-1", IsMultipart: true, Offsets: []int64{0}, HeadFirst: true})
	if calls != 0 {
		t.Errorf("range requests = %d, want 0 (an empty object is not probed)", calls)
	}
	if snap := s.Snapshot(); snap.OkMp != 1 || snap.MpCheckFailed != 0 {
		t.Errorf("ok_mp=%d mp_check_failed=%d, want 1/0", snap.OkMp, snap.MpCheckFailed)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "_unknown", "ok_mp.txt"))
	if err != nil {
		t.Fatalf("read ok_mp.txt: %v", err)
	}
	if got, want := string(data), "mybucket\x1fk\x1f0123456789abcdef0123456789abcdef-1\x1f0\n"; got != want {
		t.Errorf("ok_mp.txt = %q, want %q", got, want)
	}
}

// TestCheckerOffsetModeRangeErrorRoutesToMpCheckFailed — offset mode: a part
// RangeGet error is written to mp_check_failed.txt at the root (NOT
// check_failed), with the part boundaries kept for the -check-file retry,
// and bumps MpCheckFailed (not CheckFailed).
func TestCheckerOffsetModeRangeErrorRoutesToMpCheckFailed(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	s := NewStats()
	worker := &FakeS3{Err: context.DeadlineExceeded}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Size: 10 * 1024 * 1024, Offsets: []int64{0, 5242880}})
	if got := s.Snapshot().MpCheckFailed; got != 1 {
		t.Errorf("mp_check_failed=%d want 1 (part RangeGet error should bump MpCheckFailed)", got)
	}
	if got := s.Snapshot().CheckFailed; got != 0 {
		t.Errorf("check_failed=%d want 0 (part errors go to mp_check_failed, not check_failed)", got)
	}
	if got := s.Snapshot().CorruptedMp; got != 0 {
		t.Errorf("corrupted_mp=%d want 0", got)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	// File at root (not per-owner).
	data, err := os.ReadFile(filepath.Join(dir, "mp_check_failed.txt"))
	if err != nil {
		t.Fatalf("read mp_check_failed: %v", err)
	}
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1fowner-A\x1f0\x1f5242880" {
		t.Errorf("mp_check_failed.txt = %q, want %q", line, "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1fowner-A\x1f0\x1f5242880")
	}
}

// TestCheckerOffsetModeCorruptedCarriesOffsets — offset mode: a corrupt
// multipart lands in corrupted_mp.txt with the etag-derived partcnt+offsets
// appended (bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1\x1f...), ready to feed -backup-file.
// The boundary probe at [off-128, off+128] straddles part 0's tail and
// part 1's head; the handler returns a chunkSig body for that boundary
// window and clean bytes otherwise.
func TestCheckerOffsetModeCorruptedCarriesOffsets(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, IsMultipartSuccessLog: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	s := NewStats()
	partBoundary := int64(5242880)
	worker := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		// Boundary probe centered on partBoundary: start = partBoundary-128.
		if offset <= partBoundary && offset+length > partBoundary {
			return chunkSigBody, nil
		}
		return []byte("clean part body, no signature"), nil
	}}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Size: 10 * 1024 * 1024, Offsets: []int64{0, 5242880}})
	if got := s.Snapshot().CorruptedMp; got != 1 {
		t.Errorf("corrupted_mp=%d want 1", got)
	}
	if got := s.Snapshot().OkMp; got != 0 {
		t.Errorf("ok_mp=%d want 0", got)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "owner-A", "corrupted_mp.txt"))
	if err != nil {
		t.Fatalf("read corrupted_mp: %v", err)
	}
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f5242880" {
		t.Errorf("corrupted_mp.txt = %q, want %q", line, "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f5242880")
	}
}

// TestCheckerOffsetModeFallbackWritesListParseFailed — offset mode with nil
// offsets (ETag did not parse): the object lands in list_parse_failed.txt
// (NOT mp.txt), with a structured log entry in list_parse_failed.log.
func TestCheckerOffsetModeFallbackWritesListParseFailed(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	s := NewStats()
	worker := &FakeS3{Body: chunkSigBody} // would match — but nothing is probed
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", ETag: "abc-def-ghi", IsMultipart: true, Offsets: nil})
	if got := s.Snapshot().CorruptedMp; got != 0 {
		t.Errorf("corrupted_mp=%d want 0 (unverified, not probed)", got)
	}
	if got := s.Snapshot().OkMp; got != 0 {
		t.Errorf("ok_mp=%d want 0 (unverified must not claim clean)", got)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	// Object must land in root-level list_parse_failed.txt, NOT mp.txt.
	data, err := os.ReadFile(filepath.Join(dir, "list_parse_failed.txt"))
	if err != nil {
		t.Fatalf("read list_parse_failed.txt: %v", err)
	}
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fk\x1fabc-def-ghi" {
		t.Errorf("list_parse_failed.txt = %q, want %q (key, then the ETag that did not parse)", line, "test-bkt\x1fk\x1fabc-def-ghi")
	}
	if _, err := os.Stat(filepath.Join(dir, "owner-A", "mp.txt")); !os.IsNotExist(err) {
		t.Errorf("mp.txt should not exist in mode=offset; stat err=%v", err)
	}
	// list_parse_failed.log must record the unparseable ETag for diagnosis.
	logData, err := os.ReadFile(filepath.Join(dir, "list_parse_failed.log"))
	if err != nil {
		t.Fatalf("read list_parse_failed.log: %v", err)
	}
	logLine := string(logData)
	if !strings.Contains(logLine, "multipart etag parse failed") {
		t.Errorf("list_parse_failed.log missing message: %q", logLine)
	}
	if !strings.Contains(logLine, `key=k`) {
		t.Errorf("list_parse_failed.log missing key: %q", logLine)
	}
	if !strings.Contains(logLine, `etag=abc-def-ghi`) {
		t.Errorf("list_parse_failed.log missing etag: %q", logLine)
	}
}

// TestCheckerMultipartCheckOffWritesMpTxt: multipart check off → all
// multipart objects go to <owner>/mp.txt (key and ETag, no offsets),
// unverified.
func TestCheckerMultipartCheckOffWritesMpTxt(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOff}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	s := NewStats()
	worker := &FakeS3{Body: chunkSigBody} // would match if we checked — but we don't
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Offsets: nil})
	if got := s.Snapshot().CorruptedMp; got != 0 {
		t.Errorf("corrupt_mp=%d want 0 (switch off)", got)
	}
	if got := s.Snapshot().OkMp; got != 0 {
		t.Errorf("ok_mp=%d want 0 (switch off — not verified, must not claim clean)", got)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "owner-A", "mp.txt"))
	if err != nil {
		t.Fatalf("read mp: %v", err)
	}
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2" {
		t.Errorf("mp.txt = %q, want %q (bucket\x1fkey\x1f<md5>-<partcnt>)", line, "test-bkt\x1fk\x1f0123456789abcdef0123456789abcdef-2")
	}
}

// helper: track RangeGet calls
type callTrackingS3 struct {
	*FakeS3
	called *bool
}

func (c *callTrackingS3) RangeGet(ctx context.Context, key string) ([]byte, error) {
	*c.called = true
	return c.FakeS3.RangeGet(ctx, key)
}

// rangeGetCountingS3 wraps FakeS3 and counts RangeGetAt calls. Used to
// assert the small-object fast-path issues exactly 1 probe and the
// large-normal head+tail path issues exactly 2.
type rangeGetCountingS3 struct {
	*FakeS3
	count *int
}

func (c *rangeGetCountingS3) RangeGetAt(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	*c.count++
	return c.FakeS3.RangeGetAt(ctx, key, offset, length)
}

// trailerBody matches trailerRe but NOT chunkSigRe (unsigned-payload-trailer
// variant). Only single-PUT trailer uploads land on private storage.
var trailerBody = []byte("b\r\nhello world\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n")

func TestTrailerRegex(t *testing.T) {
	// The trailer pattern a run uses when the config names none.
	re := (&Config{}).patterns().trailerRe
	cases := []struct {
		body  string
		match bool
	}{
		// Full unsigned-trailer end-structure (the exact wire form on disk).
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n", true},  // non-empty payload
		{"0\r\nx-amz-checksum-sha256:abc=\r\n\r\n", true},     // empty payload: NO leading \r\n (payloadSize==0 → only finalChunkBytes) — must still match
		{"\r\n0\r\nx-amz-checksum-crc32c:abc=\r\n\r\n", true},
		{"\r\n0\r\nx-amz-checksum-crc64:abc=\r\n\r\n", true},
		{"\r\n0\r\nx-amz-checksum-sha1:abc=\r\n\r\n", true},
		{"\r\n0\r\nx-amz-checksum-crc32:abc=\r\n\r\n", true},
		{"\r\n0\r\nx-amz-checksum-crc64nvme:abc=\r\n\r\n", true}, // future AWS algo — widened set must not miss it
		{"\r\n0\r\nx-amz-checksum-foo:abc=\r\n\r\n", true},       // algo [a-z0-9]+: framing is the anchor, not the algo list
		{"data here\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n", true}, // mid-body with preceding data
		{"\r\n0\r\nx-amz-checksum-sha256:\r\n\r\n", true},              // empty value still matches (framing is the signal)
		// Signed -TRAILER variant: base64 is followed by \r\nx-amz-trailer-signature,
		// not \r\n\r\n — this pattern must NOT match it (chunkSigRe catches it instead).
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\nx-amz-trailer-signature:deadbeef\r\n\r\n", false},
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\n\r\nx-amz-trailer-signature:deadbeef\r\n\r\n", false}, // the same with the line feed
		// The checksum value may end with a line feed before the CRLF CRLF —
		// the form the AWS user guide shows for an unsigned-trailer upload
		// and the one minio-go writes — or be followed by the CRLF CRLF
		// directly (aws-sdk-go-v2, botocore). Both end a corrupted upload.
		{"\r\n0\r\nx-amz-checksum-crc32:YABb/g==\n\r\n\r\n", true},
		{"0\r\nx-amz-checksum-crc32:YABb/g==\n\r\n\r\n", true}, // empty payload: no leading \r\n
		// The marker ends the upload, so it ends the body. The AWS user
		// guide's Example 1 lists one more CRLF after the trailer chunk
		// ("Every chunked upload must end with a final CRLF"); any number
		// of those is still the end of the body.
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n\r\n", true},
		{"\r\n0\r\nx-amz-checksum-crc32:YABb/g==\n\r\n\r\n\r\n", true},
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n\r\n\r\n\r\n", true},
		// Anything but CRLFs after the marker is object data, not the end
		// of an upload: the same text inside a body is not corruption.
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\nxyz", false},
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n\r\nx", false},
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n\n", false}, // a bare line feed is not a CRLF
		// One line feed after the value is the documented form; two are
		// not (no client writes them).
		{"\r\n0\r\nx-amz-checksum-sha256:abc=\n\n\r\n\r\n", false},
		// Line endings that are line feeds only are not the framing.
		{"\n0\nx-amz-checksum-sha256:abc=\n\n", false},
		// Missing the full framing — must not match.
		{"x-amz-checksum-sha256:abc=", false},  // no 0\r\n prefix, no \r\n\r\n suffix
		{"\r\n0\r\nx-amz-checksum-sha256:abc=", false}, // no trailing \r\n\r\n
		{"not-a-checksum:abc", false},
		{"hello world", false},
	}
	for _, c := range cases {
		got := re.Match([]byte(c.body))
		if got != c.match {
			t.Errorf("trailerRe.Match(%q)=%v want %v", c.body, got, c.match)
		}
	}
}

func TestCheckerSmallObjectFastPathClean(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, IsSuccessLog: true, WholeObjectProbeThreshold: 1024}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	count := 0
	worker := &rangeGetCountingS3{FakeS3: &FakeS3{Body: []byte("normal small object content")}, count: &count}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", Size: 50, IsMultipart: false, Offsets: nil})
	if got := s.Snapshot().CorruptedObjects; got != 0 {
		t.Errorf("corrupted=%d want 0", got)
	}
	if got := s.Snapshot().OkObjects; got != 1 {
		t.Errorf("ok_obj=%d want 1", got)
	}
	if count != 1 {
		t.Errorf("RangeGetAt calls=%d want 1 (small-object fast-path)", count)
	}
}

func TestCheckerSmallObjectFastPathCorruptedChunkSig(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: 1024}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	count := 0
	worker := &rangeGetCountingS3{FakeS3: &FakeS3{Body: chunkSigBody}, count: &count}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", Size: 50, IsMultipart: false, Offsets: nil})
	if got := s.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupted=%d want 1", got)
	}
	if count != 1 {
		t.Errorf("RangeGetAt calls=%d want 1 (small-object fast-path)", count)
	}
}

func TestCheckerSmallObjectFastPathCorruptedTrailer(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: 1024}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	count := 0
	// trailerBody has no ;chunk-signature= — previously MISSED by the
	// head-only probe. The fast-path reads the whole body and trailerRe
	// now catches it.
	worker := &rangeGetCountingS3{FakeS3: &FakeS3{Body: trailerBody}, count: &count}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", Size: int64(len(trailerBody)), IsMultipart: false, Offsets: nil})
	if got := s.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupted=%d want 1 (trailer marker should be caught)", got)
	}
	if count != 1 {
		t.Errorf("RangeGetAt calls=%d want 1 (small-object fast-path)", count)
	}
}

// trailerTail is the unsigned-trailer end-structure as it sits in the last
// bytes of a body: the closing CRLF of the last data chunk, then the marker
// (the bytes trailerBody ends with).
var trailerTail = []byte("\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n")

// bodyWithTail builds a size-byte object body: head at byte 0, 'x' filler,
// and tail occupying the last len(tail) bytes when tail is non-nil.
func bodyWithTail(size int64, head string, tail []byte) []byte {
	body := make([]byte, size)
	for i := range body {
		body[i] = 'x'
	}
	copy(body, head)
	if tail != nil {
		copy(body[size-int64(len(tail)):], tail)
	}
	return body
}

// TestCheckerSinglePutTrailerMarkerNeedsChunkSizeHead — for a single-PUT
// object, whatever the plan, the trailer marker is a verdict only when the
// object opens with a chunk-size line. The marker belongs to an
// unsigned-trailer body, and such a body always opens with that line; any
// other head rules the marker out.
//
// The plan follows the size and the threshold: one read of the whole object
// (Size <= threshold), or head@0 plus a tail probe that is only read when
// the head opens with a chunk-size line (Size > threshold, or threshold 0).
func TestCheckerSinglePutTrailerMarkerNeedsChunkSizeHead(t *testing.T) {
	plans := []struct {
		name     string
		size     int64
		thr      int
		headTail bool // a head probe, then a tail probe on demand
	}{
		{"one read", 900, 1024, false},
		{"head+tail", 4096, 1024, true},
		{"head+tail, fast path off", 4096, 0, true},
	}
	cases := []struct {
		name          string
		head          string
		chunkSizeHead bool // the head is a chunk-size line, so a tail read has something to find
		tail          bool // put the trailer marker in the last 128 bytes
		wantCorrupted bool
	}{
		{"plain head, trailer marker at the tail", "plain text\r\n", false, true, false},
		{"plain head, plain tail", "plain text\r\n", false, false, false},
		{"chunk-size head, trailer marker at the tail", "1000\r\n", true, true, true},
		{"chunk-size head, plain tail", "1000\r\n", true, false, false},
	}
	for _, pl := range plans {
		for _, tc := range cases {
			t.Run(pl.name+"/"+tc.name, func(t *testing.T) {
				size := pl.size
				var tail []byte
				if tc.tail {
					tail = trailerTail
				}
				body := bodyWithTail(size, tc.head, tail)
				count := 0
				// RangeGetAt slices the body by [offset, offset+length): the
				// one read gets the whole object, the head probe its first
				// 256 bytes and the tail probe its last 128.
				worker := &rangeGetCountingS3{
					FakeS3: &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
						end := offset + length
						if end > size {
							end = size
						}
						if offset >= size {
							return nil, nil
						}
						return body[offset:end], nil
					}},
					count: &count,
				}
				dir := t.TempDir()
				cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: pl.thr}
				out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
				defer out.Close()
				s := NewStats()
				NewChecker(worker, out, s, cfg).Handle(VerifyTask{Key: "k", Size: size})
				if got := s.Snapshot().CorruptedObjects; (got == 1) != tc.wantCorrupted {
					t.Errorf("corrupted=%d, want corrupted=%v", got, tc.wantCorrupted)
				}
				wantCalls := 1
				if pl.headTail && tc.chunkSizeHead {
					wantCalls = 2
				}
				if count != wantCalls {
					t.Errorf("RangeGetAt calls=%d want %d", count, wantCalls)
				}
			})
		}
	}
}

// trailerTailWithLF is the unsigned-trailer end-structure with a line feed
// after the checksum value: the form the AWS user guide shows in its
// examples and minio-go writes. trailerTail is the other form, the CRLF CRLF
// directly after the value (aws-sdk-go-v2, botocore).
var trailerTailWithLF = []byte("\r\n0\r\nx-amz-checksum-crc32:YABb/g==\n\r\n\r\n")

// TestCheckerSinglePutTrailerEndedByALineFeed — an unsigned-trailer upload
// whose checksum value ends with a line feed is corrupted on every plan,
// like one whose value is followed by the CRLF CRLF directly; and its marker
// is still no verdict without a chunk-size head.
func TestCheckerSinglePutTrailerEndedByALineFeed(t *testing.T) {
	plans := []struct {
		name     string
		size     int64
		thr      int
		headTail bool // a head probe, then a tail probe on demand
	}{
		{"one read", 900, 1024, false},
		{"head+tail", 4096, 1024, true},
		{"head+tail, fast path off", 4096, 0, true},
	}
	cases := []struct {
		name          string
		head          string
		chunkSizeHead bool // the head is a chunk-size line, so a tail read has something to find
		wantCorrupted bool
	}{
		{"chunk-size head", "2000\r\n", true, true},
		{"plain head", "plain text\r\n", false, false},
	}
	for _, pl := range plans {
		for _, tc := range cases {
			t.Run(pl.name+"/"+tc.name, func(t *testing.T) {
				body := bodyWithTail(pl.size, tc.head, trailerTailWithLF)
				count := 0
				worker := &rangeGetCountingS3{
					FakeS3: &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
						end := offset + length
						if end > pl.size {
							end = pl.size
						}
						if offset >= pl.size {
							return nil, nil
						}
						return body[offset:end], nil
					}},
					count: &count,
				}
				dir := t.TempDir()
				cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: pl.thr}
				out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
				defer out.Close()
				s := NewStats()
				NewChecker(worker, out, s, cfg).Handle(VerifyTask{Key: "k", Size: pl.size})
				if got := s.Snapshot().CorruptedObjects; (got == 1) != tc.wantCorrupted {
					t.Errorf("corrupted=%d, want corrupted=%v", got, tc.wantCorrupted)
				}
				wantCalls := 1
				if pl.headTail && tc.chunkSizeHead {
					wantCalls = 2
				}
				if count != wantCalls {
					t.Errorf("RangeGetAt calls=%d want %d", count, wantCalls)
				}
			})
		}
	}
}

func TestCheckerMultipartProbeCatchesChunkSigInPartHead(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	// 2 parts, part 1 starts at 5MiB. Its probe reads [5242880, 5243008)
	// where the part head sits at byte 0 of the slice: the anchored
	// chunkSigRe must match there.
	boundary := int64(5242880)
	worker := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		if offset == boundary {
			return chunkSigBody, nil
		}
		return []byte("clean part body, no signature"), nil
	}}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", IsMultipart: true, Size: 10 * 1024 * 1024, Offsets: []int64{0, 5242880}})
	if got := s.Snapshot().CorruptedMp; got != 1 {
		t.Errorf("corrupted_mp=%d want 1 (chunkSigRe should match part head)", got)
	}
}

// TestCheckerChunkSignatureCountsOnlyAtPartStart — the chunk-signature
// header is a verdict only at the first byte of the object (single PUT) or
// of a part (multipart). The one-read plan covers a whole small object in a
// single body, so a part head sits past byte 0 there: each is matched where
// it starts, and the same header text inside a part is not a match.
func TestCheckerChunkSignatureCountsOnlyAtPartStart(t *testing.T) {
	const size int64 = 900
	offs := []int64{0, 300, 600} // three equal parts, all inside one read
	cases := []struct {
		name    string
		multi   bool
		at      int64 // byte offset of the header text in the body
		corrupt bool
	}{
		{"single PUT, header at byte 0", false, 0, true},
		{"single PUT, header inside the body", false, 100, false},
		{"multipart, header at a part head", true, 300, true},
		{"multipart, header inside a part", true, 100, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, WholeObjectProbeThreshold: 1024}
			out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
			defer out.Close()
			s := NewStats()
			body := make([]byte, size)
			for i := range body {
				body[i] = 'x'
			}
			copy(body[tc.at:], chunkSigBody)
			count := 0
			worker := &rangeGetCountingS3{FakeS3: &FakeS3{Body: body}, count: &count}
			c := NewChecker(worker, out, s, cfg)
			task := VerifyTask{Key: "k", Size: size}
			if tc.multi {
				task.IsMultipart, task.Offsets, task.OwnerID = true, offs, "owner-A"
			}
			c.Handle(task)

			snap := s.Snapshot()
			var want int64
			if tc.corrupt {
				want = 1
			}
			if got := snap.CorruptedObjects + snap.CorruptedMp; got != want {
				t.Errorf("corrupted=%d want %d", got, want)
			}
			if count != 1 {
				t.Errorf("RangeGetAt calls=%d want 1 (one read for the whole object)", count)
			}
		})
	}
}

// TestCheckerMultipartDoesNotRunTrailerRe — multipart probes run chunkSigRe
// only, so a trailer marker in a multipart probe window reads clean.
func TestCheckerMultipartDoesNotRunTrailerRe(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: 0}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	const size int64 = 4096
	tail := []byte("\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n")
	body := make([]byte, size)
	for i := range body {
		body[i] = 'x'
	}
	copy(body[size-int64(len(tail)):], tail)
	worker := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		end := offset + length
		if end > size {
			end = size
		}
		if offset >= size {
			return nil, nil
		}
		return body[offset:end], nil
	}}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", IsMultipart: true, Size: size, Offsets: []int64{0, size / 2}})
	if got := s.Snapshot().CorruptedMp; got != 0 {
		t.Errorf("corrupted_mp=%d want 0 (multipart does not run trailerRe)", got)
	}
}

// TestCheckerSinglePutRunsTrailerRe — single-PUT probes run trailerRe, so a
// trailer marker in the tail is flagged. Positive counterpart to the above.
// The body is an unsigned-trailer body: its head opens with a chunk-size
// line, which is what makes the tail probe run.
func TestCheckerSinglePutRunsTrailerRe(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: 0}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	const size int64 = 4096
	tail := []byte("\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n")
	body := make([]byte, size)
	for i := range body {
		body[i] = 'x'
	}
	copy(body, "1000\r\n")
	copy(body[size-int64(len(tail)):], tail)
	worker := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		end := offset + length
		if end > size {
			end = size
		}
		if offset >= size {
			return nil, nil
		}
		return body[offset:end], nil
	}}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", IsMultipart: false, Size: size, Offsets: nil})
	if got := s.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupted=%d want 1 (single-PUT probes must run trailerRe)", got)
	}
}

// TestCheckerSinglePutMarkerNotAtTheEndIsClean — the trailer marker ends an
// upload, so it ends the body. A body that opens with a chunk-size line and
// carries the marker text with object bytes after it is object data, not a
// truncated upload.
func TestCheckerSinglePutMarkerNotAtTheEndIsClean(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: 0}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	const size int64 = 4096
	tail := []byte("\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\nand more object bytes")
	body := make([]byte, size)
	for i := range body {
		body[i] = 'x'
	}
	copy(body, "1000\r\n")
	copy(body[size-int64(len(tail)):], tail)
	worker := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		end := offset + length
		if end > size {
			end = size
		}
		if offset >= size {
			return nil, nil
		}
		return body[offset:end], nil
	}}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", IsMultipart: false, Size: size, Offsets: nil})
	if got := s.Snapshot().CorruptedObjects; got != 0 {
		t.Errorf("corrupted=%d want 0 (the marker does not end the body)", got)
	}
}

// TestCheckerUsesTheConfiguredRegexes — the regexes a run decides with are
// the ones the config names, not the built-in ones. Each case gives a body
// the defaults read as clean and a config whose regexes read it as corrupted.
func TestCheckerUsesTheConfiguredRegexes(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		cfg  Config
	}{
		{
			name: "chunk_sig_regex",
			body: "CORRUPT object bytes",
			cfg:  Config{ChunkSigRegex: `^CORRUPT`},
		},
		{
			name: "trailer_regex",
			body: "HDR\r\nobject bytes\r\nTAIL",
			cfg:  Config{ChunkSizeLineRegex: `^HDR\r\n`, TrailerRegex: `TAIL$`},
		},
		{
			name: "chunk_size_line_regex gates the default trailer_regex",
			body: "HDR\r\nobject bytes\r\n0\r\nx-amz-checksum-sha256:abc=\r\n\r\n",
			cfg:  Config{ChunkSizeLineRegex: `^HDR\r\n`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, want := range []int64{0, 1} {
				dir := t.TempDir()
				cfg := tc.cfg
				cfg.OutputDir = dir
				cfg.IsCheck = true
				cfg.WholeObjectProbeThreshold = 1024
				if want == 0 {
					// the same body under the defaults
					cfg.ChunkSigRegex, cfg.TrailerRegex, cfg.ChunkSizeLineRegex = "", "", ""
				}
				out, _ := NewOutput(&cfg, "test-bkt", FileInputNone)
				s := NewStats()
				NewChecker(&FakeS3{Body: []byte(tc.body)}, out, s, &cfg).Handle(
					VerifyTask{Key: "k", Size: int64(len(tc.body))})
				if got := s.Snapshot().CorruptedObjects; got != want {
					t.Errorf("corrupted=%d want %d (configured regexes in effect: %v)", got, want, want == 1)
				}
				out.Close()
			}
		})
	}
}

// sigV4aHead is the chunk header the AWS SDK for .NET writes for a chunk
// signed with SigV4a: the chunk size in uppercase hex, ";chunk-signature=",
// and the signature in hex padded with '*' to 144 characters. It is 168
// bytes, where a SigV4 header is 88 — more than a 128-byte read can hold.
var sigV4aHead = "14000;chunk-signature=" + strings.Repeat("ab", 70) + strings.Repeat("*", 4) + "\r\n"

// recordingS3 serves body by [offset, offset+length) and records every read
// as its offset and length.
type recordingS3 struct {
	*FakeS3
	reads [][2]int64
}

func newRecordingS3(body []byte) *recordingS3 {
	r := &recordingS3{}
	size := int64(len(body))
	r.FakeS3 = &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		r.reads = append(r.reads, [2]int64{offset, length})
		end := offset + length
		if end > size {
			end = size
		}
		return body[offset:end], nil
	}}
	return r
}

// TestCheckerHeadProbeHoldsALongChunkHeader — the head probe reads enough
// bytes to hold a whole chunk-signature header. A SigV4a header is 168
// bytes (the AWS SDK for .NET), 173 with a 10-digit chunk size; a 128-byte
// read cut it off before its CRLF and the object read clean.
func TestCheckerHeadProbeHoldsALongChunkHeader(t *testing.T) {
	heads := []struct {
		name string
		head string
	}{
		{"SigV4a header, 168 bytes", sigV4aHead},
		{"longest header, 173 bytes", "5000000000;chunk-signature=" + strings.Repeat("a", 144) + "\r\n"},
	}
	plans := []struct {
		name string
		size int64
		thr  int
	}{
		{"head and tail", 4096, 1024},
		{"head and tail, fast path off", 4096, 0},
	}
	for _, h := range heads {
		for _, pl := range plans {
			t.Run(pl.name+"/"+h.name, func(t *testing.T) {
				worker := newRecordingS3(bodyWithTail(pl.size, h.head, nil))
				dir := t.TempDir()
				cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: pl.thr}
				out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
				defer out.Close()
				s := NewStats()
				NewChecker(worker, out, s, cfg).Handle(VerifyTask{Key: "k", Size: pl.size})
				if got := s.Snapshot().CorruptedObjects; got != 1 {
					t.Errorf("corrupted=%d want 1", got)
				}
				// The head probe reads the whole header and settles the
				// object, so no tail read follows.
				if len(worker.reads) != 1 || worker.reads[0] != [2]int64{0, 256} {
					t.Errorf("reads=%v want one read of [0, 256)", worker.reads)
				}
			})
		}
	}
}

// TestCheckerTailProbeReads128Bytes — the tail probe looks for the
// unsigned-trailer marker, which is 76 bytes at most for the checksum
// algorithms the AWS user guide lists, so it goes on reading 128 bytes while
// the head probe reads 256.
func TestCheckerTailProbeReads128Bytes(t *testing.T) {
	const size int64 = 4096
	worker := newRecordingS3(bodyWithTail(size, "2000\r\n", trailerTail))
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	NewChecker(worker, out, s, cfg).Handle(VerifyTask{Key: "k", Size: size})
	if got := s.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupted=%d want 1", got)
	}
	want := [][2]int64{{0, 256}, {size - 128, 128}}
	if len(worker.reads) != len(want) {
		t.Errorf("reads=%v want %v", worker.reads, want)
	}
	for i := range want {
		if i < len(worker.reads) && worker.reads[i] != want[i] {
			t.Errorf("reads=%v want %v", worker.reads, want)
		}
	}
}

// TestCheckerMultipartPartHeadHoldsALongChunkHeader — every part's head
// probe reads as much as a single-PUT object's, so a part uploaded with a
// SigV4a header is corrupted as well.
func TestCheckerMultipartPartHeadHoldsALongChunkHeader(t *testing.T) {
	const size, second = int64(4096), int64(2048)
	body := bodyWithTail(size, "", nil)
	copy(body[second:], sigV4aHead)
	worker := newRecordingS3(body)
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	NewChecker(worker, out, s, cfg).Handle(VerifyTask{Key: "k", IsMultipart: true, Size: size, Offsets: []int64{0, second}})
	if got := s.Snapshot().CorruptedMp; got != 1 {
		t.Errorf("corrupted_mp=%d want 1", got)
	}
	want := [][2]int64{{0, 256}, {second, 256}}
	if len(worker.reads) != len(want) {
		t.Errorf("reads=%v want %v", worker.reads, want)
	}
	for i := range want {
		if i < len(worker.reads) && worker.reads[i] != want[i] {
			t.Errorf("reads=%v want %v", worker.reads, want)
		}
	}
}

// TestRunProbesThreeStates — runProbes returns probeClean / probeCorrupted
// / probeFailed directly so list-check and -check-file share the same
// detection. This test pins the three return paths independently of any
// routing.
func TestRunProbesThreeStates(t *testing.T) {
	t.Run("clean", func(t *testing.T) {
		f := &FakeS3{Body: []byte("nothing signature-like in here")}
		task := VerifyTask{Key: "k", Size: 40, IsMultipart: false}
		result, err := runProbes(context.Background(), f, task, 1024, (&Config{}).patterns())
		if err != nil {
			t.Errorf("err = %v, want nil", err)
		}
		if result != probeClean {
			t.Errorf("result = %v, want probeClean", result)
		}
	})
	t.Run("corrupted by chunkSigRe", func(t *testing.T) {
		f := &FakeS3{Body: []byte(corruptBody)}
		task := VerifyTask{Key: "k", Size: int64(len(corruptBody)), IsMultipart: false}
		result, _ := runProbes(context.Background(), f, task, 1024, (&Config{}).patterns())
		if result != probeCorrupted {
			t.Errorf("result = %v, want probeCorrupted", result)
		}
	})
	t.Run("corrupted by trailerRe", func(t *testing.T) {
		f := &FakeS3{Body: trailerBody}
		task := VerifyTask{Key: "k", Size: int64(len(trailerBody)), IsMultipart: false}
		result, _ := runProbes(context.Background(), f, task, 1024, (&Config{}).patterns())
		if result != probeCorrupted {
			t.Errorf("result = %v, want probeCorrupted (unsigned-trailer has no chunk-signature, only trailer marker)", result)
		}
	})
	t.Run("failed on GET error", func(t *testing.T) {
		f := &FakeS3{Err: context.DeadlineExceeded}
		task := VerifyTask{Key: "k", Size: 40, IsMultipart: false}
		result, err := runProbes(context.Background(), f, task, 1024, (&Config{}).patterns())
		if result != probeFailed {
			t.Errorf("result = %v, want probeFailed", result)
		}
		if err == nil {
			t.Errorf("err = nil, want the RangeGet error")
		}
	})
}

// corruptBody matches chunkSigRe (64-hex signature + CRLF). Defined in
// backup_test.go but referenced here so runProbes tests cover the signed
// variant without duplicating the constant.
var _ = corruptBody

// TestCheckerMultipartProbeCountIsN — N parts get exactly N probes
// (head@0 + (N-1) boundary; no tail). Pins the count against a past bug that
// duplicated the head probe (N+2) and against the now-removed tail probe (N+1).
func TestCheckerMultipartProbeCountIsN(t *testing.T) {
	dir := t.TempDir()
	// threshold=0 disables small-object fast-path so we exercise the
	// head+boundary matrix directly.
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, WholeObjectProbeThreshold: 0}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()

	const size int64 = 10 * 1024 * 1024 // 10 MiB, 2 parts at [0, 5MiB)
	offs := []int64{0, 5 * 1024 * 1024}
	count := 0
	worker := &rangeGetCountingS3{
		FakeS3: &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
			return []byte("clean part body, no signature"), nil
		}},
		count: &count,
	}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "owner-A", IsMultipart: true, Size: size, Offsets: offs})

	// N=2 parts → expect N = 2 probes (head@0 + 1 boundary, no tail).
	if count != 2 {
		t.Errorf("RangeGetAt calls = %d, want 2", count)
	}
}

// TestCheckerHeadFirstFillsSizeEnablesTailProbe — HeadFirst fills Size via
// HEAD so the tail probe is built (Size==0 would skip it). Single-PUT only;
// multipart has no tail probe. The head opens with a chunk-size line (an
// unsigned-trailer body), so the tail probe is what needs Size.
func TestCheckerHeadFirstFillsSizeEnablesTailProbe(t *testing.T) {
	_ = silenceLog(t) // the object was rewritten since its row: the run logs a line
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, WholeObjectProbeThreshold: 0}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()

	const size int64 = 4096
	tail := []byte("\r\n0\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n")
	body := make([]byte, size)
	for i := range body {
		body[i] = 'x'
	}
	copy(body, "1000\r\n")
	copy(body[size-int64(len(tail)):], tail)

	worker := &FakeS3{
		Heads: map[string]HeadInfo{"k": {ETag: "0123456789abcdef0123456789abcdef", Size: size}},
		RangeGetHandler: func(offset, length int64) ([]byte, error) {
			end := offset + length
			if end > size {
				end = size
			}
			if offset >= size {
				return nil, nil
			}
			return body[offset:end], nil
		},
	}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", IsMultipart: false, HeadFirst: true})

	if got := s.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupted=%d want 1", got)
	}
}

// TestCheckerHeadFirstHeadFailureRoutesToMpCheckFailed — when HEAD fails for
// a multipart HeadFirst task, the task routes to mp_check_failed.txt +
// mp_check_failed.log with the line's offsets preserved (so the file is
// feedable back into -check-file for retry), mirroring backup mode's
// backup_failed stage=head.
func TestCheckerHeadFirstHeadFailureRoutesToMpCheckFailed(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "mybucket", FileInputCheckFile) // file input → mp_check_failed enabled
	s := NewStats()

	worker := &FakeS3{HeadErr: fakeS3Err(404, "NoSuchKey", "", "")}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", LineETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Offsets: []int64{0, 5242880}, HeadFirst: true})

	if got := s.Snapshot().MpCheckFailed; got != 1 {
		t.Errorf("MpCheckFailed=%d want 1", got)
	}
	// Close flushes the mp_check_failed writer goroutine before we read.
	if err := out.Close(); err != nil {
		t.Fatalf("output close: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "mp_check_failed.txt"))
	if err != nil {
		t.Fatalf("read mp_check_failed.txt: %v", err)
	}
	// Line shape = bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foff0\x1foff1, feedable back
	// into -check-file. The ETag is the input row's: the HEAD that would give
	// the object's current one is what failed. The row named no owner.
	wantLine := "mybucket\x1fk\x1f0123456789abcdef0123456789abcdef-2\x1f_unknown\x1f0\x1f5242880"
	if !strings.Contains(string(data), wantLine) {
		t.Errorf("mp_check_failed.txt = %q, want substring %q", string(data), wantLine)
	}
	logData, err := os.ReadFile(filepath.Join(dir, "mp_check_failed.log"))
	if err != nil {
		t.Fatalf("read mp_check_failed.log: %v", err)
	}
	if !strings.Contains(string(logData), "key=k") {
		t.Errorf("mp_check_failed.log missing key=k: %q", string(logData))
	}
}

// TestCheckerHeadFirstHeadFailureRegularRoutesToCheckFailed — the same HEAD
// failure for a regular -check-file line (bkt\x1fkey\x1f<etag>, no offsets)
// routes to check_failed.txt in the regular-row shape, not mp_check_failed.
func TestCheckerHeadFirstHeadFailureRegularRoutesToCheckFailed(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	out, _ := NewOutput(cfg, "mybucket", FileInputCheckFile)
	s := NewStats()

	worker := &FakeS3{HeadErr: fakeS3Err(404, "NoSuchKey", "", "")}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", OwnerID: "alice", LineETag: "0123456789abcdef0123456789abcdef", HeadFirst: true})

	if got := s.Snapshot().CheckFailed; got != 1 {
		t.Errorf("CheckFailed=%d want 1", got)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("output close: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
	if err != nil {
		t.Fatalf("read check_failed.txt: %v", err)
	}
	// The row carries the ETag of the input row (the HEAD failed) and the
	// owner the input row named, so it stays in the shape -check-file reads
	// and the next recheck knows the owner as this one did.
	if got, want := string(data), "mybucket\x1fk\x1f0123456789abcdef0123456789abcdef\x1falice\n"; got != want {
		t.Errorf("check_failed.txt = %q, want %q", got, want)
	}
}

// TestCheckerHeadFirstDriftToRegularProbesHeadTail — type drift: the input
// line declares multipart with offsets, but the HEAD ETag says the object
// was overwritten as a regular single-PUT object. The HEAD is authoritative:
// the stale offsets are dropped and the object is probed head+tail as
// regular, so corruption lands in corrupted_objects.txt (not corrupted_mp).
func TestCheckerHeadFirstDriftToRegularProbesHeadTail(t *testing.T) {
	_ = silenceLog(t) // the object was rewritten since its row: the run logs a line
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, WholeObjectProbeThreshold: 0}
	out, _ := NewOutput(cfg, "mybucket", FileInputCheckFile)
	s := NewStats()

	corrupt := []byte(corruptBody + "rest of a now-regular object")
	worker := &FakeS3{
		Heads: map[string]HeadInfo{"k": {ETag: md5Hex(corrupt), Size: int64(len(corrupt))}},
		Body:  corrupt,
	}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", IsMultipart: true, Offsets: []int64{0, 5}, HeadFirst: true})

	snap := s.Snapshot()
	if snap.CorruptedObjects != 1 || snap.CorruptedMp != 0 {
		t.Errorf("corrupt_obj=%d corrupt_mp=%d, want 1/0 (drifted object probes as regular)", snap.CorruptedObjects, snap.CorruptedMp)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("output close: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "_unknown", "corrupted_objects.txt"))
	if err != nil {
		t.Fatalf("read corrupted_objects.txt: %v", err)
	}
	if got, want := string(data), "mybucket\x1fk\x1f"+md5Hex(corrupt)+"\n"; got != want {
		t.Errorf("corrupted_objects.txt = %q, want %q (the ETag is the HEAD's)", got, want)
	}
}

// TestCheckerHeadFirstDriftToMultipartWritesMpTxt — the reverse drift: a
// regular line (bkt\x1fkey\x1f<etag>, no offsets) whose HEAD reveals a multipart object.
// No offsets are available, so the object lands unverified in mp.txt —
// never ok_mp ("unverified must not be claimed clean"). This is the path
// that keeps mp.txt open in -check-file mode even with
// multipart_check_mode=0.
func TestCheckerHeadFirstDriftToMultipartWritesMpTxt(t *testing.T) {
	_ = silenceLog(t) // the object was rewritten since its row: the run logs a line
	dir := t.TempDir()
	// mode=0: without FileInputCheckFile the mp.txt writer would be disabled
	// and the drifted object would vanish silently.
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOff}
	out, _ := NewOutput(cfg, "mybucket", FileInputCheckFile)
	s := NewStats()

	worker := &FakeS3{
		Heads: map[string]HeadInfo{"k": {ETag: "0123456789abcdef0123456789abcdef-2", Size: 10}},
		Body:  []byte("clean body"),
	}
	c := NewChecker(worker, out, s, cfg)
	c.Handle(VerifyTask{Key: "k", HeadFirst: true})

	snap := s.Snapshot()
	if snap.OkMp != 0 {
		t.Errorf("ok_mp=%d, want 0 (no offsets — must not claim clean)", snap.OkMp)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("output close: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "_unknown", "mp.txt"))
	if err != nil {
		t.Fatalf("read mp.txt: %v", err)
	}
	if got, want := string(data), "mybucket\x1fk\x1f0123456789abcdef0123456789abcdef-2\n"; got != want {
		t.Errorf("mp.txt = %q, want %q", got, want)
	}
}

// TestCheckerCheckFileMultipartWithoutOffsetsAlwaysWritesMpTxt — the same
// drift for every multipart_check_mode. In offset mode the checker used to
// route "multipart without offsets" to list_parse_failed.txt, which
// -check-file mode never opens: the line then reached no .txt file at all.
// HEAD carries no part offsets, so under -check-file the object is unverified
// whatever the mode and must land in mp.txt.
func TestCheckerCheckFileMultipartWithoutOffsetsAlwaysWritesMpTxt(t *testing.T) {
	_ = silenceLog(t) // the object was rewritten since its row: the run logs a line
	for _, mode := range []int{MultipartCheckModeOff, MultipartCheckModeOffset} {
		dir := t.TempDir()
		cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: mode}
		out, _ := NewOutput(cfg, "mybucket", FileInputCheckFile)
		worker := &FakeS3{Heads: map[string]HeadInfo{"k": {ETag: "0123456789abcdef0123456789abcdef-2", Size: 10}}}
		NewChecker(worker, out, NewStats(), cfg).Handle(VerifyTask{Key: "k", HeadFirst: true})
		if err := out.Close(); err != nil {
			t.Fatalf("mode=%d: output close: %v", mode, err)
		}
		data, err := os.ReadFile(filepath.Join(dir, "_unknown", "mp.txt"))
		if err != nil {
			t.Errorf("mode=%d: the line is in no result file (mp.txt missing): %v", mode, err)
			continue
		}
		if got, want := strings.TrimSpace(string(data)), "mybucket\x1fk\x1f0123456789abcdef0123456789abcdef-2"; got != want {
			t.Errorf("mode=%d: mp.txt = %q, want %q", mode, got, want)
		}
		// Nothing failed to parse here (a manifest line simply has no
		// offsets), so the parse-failure log must stay empty.
		logData, _ := os.ReadFile(filepath.Join(dir, "list_parse_failed.log"))
		if len(logData) != 0 {
			t.Errorf("mode=%d: list_parse_failed.log should be empty, got %q", mode, logData)
		}
	}
}

// TestCheckerWithRegexesFromAConfigFile — the regexes a run decides with
// come from the config file: LoadConfig compiles them and the Checker uses
// what it compiled. TestCheckerUsesTheConfiguredRegexes builds the Config
// by hand; this one goes through the file.
func TestCheckerWithRegexesFromAConfigFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\n" +
		"output_dir: " + dir + "\noutput_dir_timestamp: false\n" +
		"chunk_sig_regex: '^MYMARKER'\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	s := NewStats()
	body := "MYMARKER and some bytes"
	NewChecker(&FakeS3{Body: []byte(body)}, out, s, cfg).Handle(VerifyTask{Key: "k", Size: int64(len(body))})
	if got := s.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupted=%d want 1 (the config file's chunk_sig_regex)", got)
	}
}
