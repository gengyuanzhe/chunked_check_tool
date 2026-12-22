package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// ownerSub returns the path to a per-owner file: <dir>/<ownerID>/<name>.
func ownerSub(dir, ownerID, name string) string {
	return filepath.Join(dir, ownerID, name)
}

// ETags of the objects the output tests write: a regular object's MD5, and
// the <md5>-<partcnt> of multipart objects. offsets2/offsets3 are the offset
// fields of a 2- and a 3-part row; rowSuffix is the ETag field of a regular
// row.
const (
	regETag   = "0123456789abcdef0123456789abcdef"
	mp1ETag   = regETag + "-1"
	mp2ETag   = regETag + "-2"
	mp3ETag   = regETag + "-3"
	offsets2  = "\x1f0\x1f5242880"
	offsets3  = "\x1f0\x1f5242880\x1f10485760"
	rowSuffix = "\x1f" + regETag
	// ownerUnknown is the owner field of a failure row for an object without
	// an owner.
	ownerUnknown = "\x1f_unknown"
)

// TestOutputPerOwnerRouting verifies that writes for two different owners
// land in their respective per-owner subfolders, not at the root.
func TestOutputPerOwnerRouting(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, IsSuccessLog: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCorrupted("owner-A", "obj/a1", regETag)
	o.WriteCorrupted("owner-B", "obj/b1", regETag)
	o.WriteSuccess("owner-A", "obj/a-ok", regETag)
	o.WriteMultipartAll("owner-B", "obj/b-mp", mp2ETag)
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		path string
		want string
	}{
		{ownerSub(dir, "owner-A", "corrupted_objects.txt"), "test-bkt\x1fobj/a1" + rowSuffix},
		{ownerSub(dir, "owner-B", "corrupted_objects.txt"), "test-bkt\x1fobj/b1" + rowSuffix},
		{ownerSub(dir, "owner-A", "ok_objects.txt"), "test-bkt\x1fobj/a-ok" + rowSuffix},
		{ownerSub(dir, "owner-B", "mp.txt"), "test-bkt\x1fobj/b-mp\x1f" + mp2ETag},
	} {
		data, err := os.ReadFile(c.path)
		if err != nil {
			t.Fatalf("read %s: %v", c.path, err)
		}
		if line := strings.TrimSpace(string(data)); line != c.want {
			t.Errorf("%s = %q, want %q", c.path, line, c.want)
		}
	}
	// Root must NOT have these files — they live per-owner.
	for _, name := range []string{"corrupted_objects.txt", "ok_objects.txt", "mp.txt"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s should not exist at root, got %v", name, err)
		}
	}
}

// TestOutputMultipartAllCarriesETag — the switch-off multipart file carries
// no offsets (the object is not probed), and its last field is the object's
// ETag, <md5>-<partcnt>: bkt\x1fkey\x1f<md5>-<partcnt>. The key is escaped.
func TestOutputMultipartAllCarriesETag(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMultipartAll("owner-A", "key/with|pipe", mp1ETag)
	o.Close()
	data, _ := os.ReadFile(ownerSub(dir, "owner-A", "mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fkey/with%7Cpipe\x1f"+mp1ETag {
		t.Errorf("multipart line = %q, want %q (bucket\x1fkey\x1f<md5>-<partcnt>, values escaped)", line, "test-bkt\x1fkey/with%7Cpipe\x1f"+mp1ETag)
	}
}

// TestOutputCorruptedMultipartPerOwner — multipart check on: corrupted
// multipart writes to <owner>/corrupted_mp.txt.
func TestOutputCorruptedMultipartPerOwner(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCorruptedMultipart("owner-A", "mp/k1", mp1ETag, []int64{0})
	o.Close()
	data, _ := os.ReadFile(ownerSub(dir, "owner-A", "corrupted_mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/k1\x1f"+mp1ETag+"\x1f0" {
		t.Errorf("corrupted_mp = %q, want %q", line, "test-bkt\x1fmp/k1\x1f"+mp1ETag+"\x1f0")
	}
}

// TestOutputOffsetModeCorruptedMultipartCarriesOffsets — offset mode:
// corrupted_mp.txt lines carry the ETag followed by the part offsets in the
// -backup-file input shape (bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1\x1f...)
// so the file can be fed straight back into -backup-file.
func TestOutputOffsetModeCorruptedMultipartCarriesOffsets(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCorruptedMultipart("owner-A", "mp/k1", mp3ETag, []int64{0, 5242880, 10485760})
	o.Close()
	data, _ := os.ReadFile(ownerSub(dir, "owner-A", "corrupted_mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/k1\x1f"+mp3ETag+offsets3 {
		t.Errorf("corrupted_mp = %q, want %q", line, "test-bkt\x1fmp/k1\x1f"+mp3ETag+offsets3)
	}
}

// TestOutputOffsetModeListParseFailedFallback — offset mode: mp.txt is
// disabled; multipart objects whose ETag did not parse (server without the
// feature) land in root-level list_parse_failed.txt instead. Line format
// `bkt\x1fkey\x1f<etag>`, the ETag exactly as the server returned it, aligned
// with check_failed.txt for -check-file retry.
func TestOutputOffsetModeListParseFailedFallback(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteListParseFailed("mp/nosupport", "abc-def-ghi")
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "list_parse_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/nosupport\x1fabc-def-ghi" {
		t.Errorf("list_parse_failed.txt = %q, want %q", line, "test-bkt\x1fmp/nosupport\x1fabc-def-ghi")
	}
	if _, err := os.Stat(ownerSub(dir, "owner-A", "mp.txt")); !os.IsNotExist(err) {
		t.Errorf("mp.txt should not exist in mode=offset; stat err=%v", err)
	}
}

// TestOutputOffsetModeMpCheckFailedEnabled — offset mode: mp_check_failed
// stays enabled (part probes can fail).
func TestOutputOffsetModeMpCheckFailedEnabled(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMpCheckFailed("", "mp/k1", mp2ETag, []int64{0, 5242880})
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "mp_check_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/k1\x1f"+mp2ETag+ownerUnknown+offsets2 {
		t.Errorf("mp_check_failed.txt = %q, want %q", line, "test-bkt\x1fmp/k1\x1f"+mp2ETag+ownerUnknown+offsets2)
	}
}

// TestOutputCheckFileModeCorruptedMultipartCarriesOffsets — check-file mode
// with multipart_check_mode=0: input lines carry real part boundaries, so
// corrupted_mp.txt preserves them (check-file → backup-file loop without
// re-deriving offsets).
func TestOutputCheckFileModeCorruptedMultipartCarriesOffsets(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOff}
	o, _ := NewOutput(cfg, "test-bkt", FileInputCheckFile)
	o.WriteCorruptedMultipart("owner-A", "mp/k1", mp2ETag, []int64{0, 5242880})
	o.Close()
	data, _ := os.ReadFile(ownerSub(dir, "owner-A", "corrupted_mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/k1\x1f"+mp2ETag+offsets2 {
		t.Errorf("corrupted_mp = %q, want %q", line, "test-bkt\x1fmp/k1\x1f"+mp2ETag+offsets2)
	}
}

// TestOutputMultipartOkPerOwner — multipart check on + is_multipart_success_log:
// clean multipart writes to <owner>/ok_mp.txt.
func TestOutputMultipartOkPerOwner(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, IsSuccessLog: true, IsMultipartSuccessLog: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMultipartOk("owner-A", "mp/clean", mp2ETag, []int64{0, 5 * 1024 * 1024})
	o.Close()
	data, _ := os.ReadFile(ownerSub(dir, "owner-A", "ok_mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/clean\x1f"+mp2ETag+offsets2 {
		t.Errorf("ok_mp = %q, want %q", line, "test-bkt\x1fmp/clean\x1f"+mp2ETag+offsets2)
	}
}

// TestOutputOffsetModeOkMpCarriesOffsets — offset mode: ok_mp.txt lines carry
// the ETag followed by the part offsets (real part boundaries), the same
// shape corrupted_mp.txt writes.
func TestOutputOffsetModeOkMpCarriesOffsets(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, IsMultipartSuccessLog: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMultipartOk("owner-A", "mp/k1", mp3ETag, []int64{0, 5242880, 10485760})
	o.Close()
	data, _ := os.ReadFile(ownerSub(dir, "owner-A", "ok_mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/k1\x1f"+mp3ETag+offsets3 {
		t.Errorf("ok_mp = %q, want %q", line, "test-bkt\x1fmp/k1\x1f"+mp3ETag+offsets3)
	}
}

// TestOutputMultipartOkSkippedWhenSuccessLogOff — switch on but
// is_multipart_success_log off: ok_multipart file must not be created.
func TestOutputMultipartOkSkippedWhenSuccessLogOff(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset, IsSuccessLog: true, IsMultipartSuccessLog: false}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMultipartOk("owner-A", "mp/clean", mp2ETag, []int64{0, 1024}) // no-op
	o.Close()
	if _, err := os.Stat(ownerSub(dir, "owner-A", "ok_mp.txt")); !os.IsNotExist(err) {
		t.Errorf("ok_mp.txt should not exist when is_multipart_success_log off, got %v", err)
	}
}

// TestOutputCheckFailedAtRoot — check_failed.txt/.log stay at the output_dir
// root (global), not per-owner.
func TestOutputCheckFailedAtRoot(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCheckFailed("", "obj/c", regETag)
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fobj/c"+rowSuffix+ownerUnknown {
		t.Errorf("check_failed.txt = %q, want %q", line, "test-bkt\x1fobj/c"+rowSuffix+ownerUnknown)
	}
	// Per-owner folder should NOT have been created just from a check_failed.
	if _, err := os.Stat(filepath.Join(dir, "owner-A")); !os.IsNotExist(err) {
		t.Errorf("owner folder should not exist for check_failed-only write, got %v", err)
	}
}

// TestOutputMpCheckFailedAtRoot — mp_check_failed.txt/.log stay
// at root (the process file for part-probe RangeGet errors).
func TestOutputMpCheckFailedAtRoot(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMpCheckFailed("", "mp/k1", mp2ETag, []int64{0, 5242880})
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "mp_check_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp/k1\x1f"+mp2ETag+ownerUnknown+offsets2 {
		t.Errorf("mp_check_failed.txt = %q, want %q", line, "test-bkt\x1fmp/k1\x1f"+mp2ETag+ownerUnknown+offsets2)
	}
}

// TestOutputMpCheckFailedSkippedWhenSwitchOff — switch off: the file
// is never created (multipart check doesn't run, no one writes here).
func TestOutputMpCheckFailedSkippedWhenSwitchOff(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOff}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteMpCheckFailed("", "mp/k1", mp2ETag, []int64{0, 5242880}) // no-op
	o.Close()
	if _, err := os.Stat(filepath.Join(dir, "mp_check_failed.txt")); !os.IsNotExist(err) {
		t.Errorf("mp_check_failed.txt should not exist when switch off, got %v", err)
	}
}

// TestOutputListFailedLogStructured verifies list_failed.log carries the
// structured error info (slog text format) with req_id positioned after msg
// and before the key field. The .txt next to it carries only the prefix.
// list_failed is global (root), not per-owner.
func TestOutputListFailedLogStructured(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: false}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	er := fakeS3Err(500, "InternalError", "we crashed", "REQ-LF-1")
	o.WriteListFailed("prefix/x", "")
	o.WriteListFailedLog("prefix/x", extractHTTPStatusCode(er), extractS3Code(er), extractRequestID(er), er)
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}

	txtBytes, err := os.ReadFile(filepath.Join(dir, "list_failed.txt"))
	if err != nil {
		t.Fatalf("read list_failed.txt: %v", err)
	}
	if line := strings.TrimSpace(string(txtBytes)); line != "prefix/x" {
		t.Errorf("list_failed.txt = %q, want %q", line, "prefix/x")
	}

	logBytes, err := os.ReadFile(filepath.Join(dir, "list_failed.log"))
	if err != nil {
		t.Fatalf("read list_failed.log: %v", err)
	}
	log := string(logBytes)
	for _, want := range []string{
		`level=ERROR`,
		`msg="list failed"`,
		`req_id=REQ-LF-1`,
		`bucket=test-bkt`,
		`prefix=prefix/x`,
		`http_code=500`,
		`s3_code=InternalError`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("list_failed.log missing %q\nfull log:\n%s", want, log)
		}
	}
}

// TestOutputListOnlySkipsPerOwnerFiles — list-only mode (is_check=false):
// list_failed still opens at root, but the per-object channels/files are
// never created (no per-owner dirs).
func TestOutputListOnlySkipsPerOwnerFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: false, IsSuccessLog: false}
	o, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	// Defensive: even if someone calls these, they should be no-ops.
	o.WriteCorrupted("owner-A", "k1", regETag)
	o.WriteMultipartAll("owner-A", "k2", mp2ETag)
	o.WriteCheckFailed("", "k3", regETag)
	o.WriteSuccess("owner-A", "k4", regETag)
	o.WriteListFailed("prefix/", "")
	o.WriteMpCheckFailed("", "k5", mp2ETag, []int64{0, 5242880})
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	// list_failed must exist (lister writes to it in both modes).
	if _, err := os.Stat(filepath.Join(dir, "list_failed.txt")); err != nil {
		t.Errorf("list_failed.txt should exist: %v", err)
	}
	// Per-owner and other root process files must NOT exist.
	for _, name := range []string{
		"corrupted_objects.txt",
		"mp.txt",
		"corrupted_mp.txt",
		"ok_mp.txt",
		"check_failed.txt",
		"mp_check_failed.txt",
		"ok_objects.txt",
	} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s should not exist at root in list-only mode, got %v", name, err)
		}
	}
	// No owner subdirectory should exist.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.IsDir() {
			t.Errorf("unexpected owner subdirectory %q in list-only mode", e.Name())
		}
	}
}

func TestBackupOutputWritesThreeFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, BackupOutputDir: dir, IsCheck: true}
	out, err := NewBackupOutput(cfg, "mybucket")
	if err != nil {
		t.Fatal(err)
	}
	out.WriteBackupOk("k1")
	out.WriteBackupOk("k2")
	out.WriteBackupFailed("k3")
	out.WriteMismatch("mybucket|k4|1|0")
	out.WriteParseFailed("mybucket|bad")
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "backup_ok.txt", "k1\nk2\n")
	assertFileContent(t, dir, "backup_failed.txt", "k3\n")
	assertFileContent(t, dir, "mismatch.txt", "mybucket|k4|1|0\n")
	assertFileContent(t, dir, "parse_failed.txt", "mybucket|bad\n")
	// backup_skipped_clean.txt is gone: backup relays every object the input
	// list names — the corruption verdict was made by the check run.
	if _, err := os.Stat(filepath.Join(dir, "backup_skipped_clean.txt")); !os.IsNotExist(err) {
		t.Errorf("backup_skipped_clean.txt should not exist (backup never probes): %v", err)
	}
}

// TestBackupOutputNoCheckModeFiles — backup output must not create the
// per-owner check-mode files; only the backup files + list_failed exist.
func TestBackupOutputNoCheckModeFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, BackupOutputDir: dir, IsCheck: true, IsSuccessLog: true, MultipartCheckMode: MultipartCheckModeOffset, IsMultipartSuccessLog: true}
	out, err := NewBackupOutput(cfg, "mybucket")
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"corrupted_objects.txt", "mp.txt", "corrupted_mp.txt", "ok_mp.txt", "ok_objects.txt", "check_failed.txt", "mp_check_failed.txt"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			t.Errorf("backup output created check-mode file %s", name)
		}
	}
}

// TestBackupOutputStartsANewLineBehindAHalfRow — a result file that a
// stopped process left ending in half a row: the row written behind it is
// a row of its own.
func TestBackupOutputStartsANewLineBehindAHalfRow(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "backup_failed.txt", "ab\x1fha")
	out, err := NewBackupOutput(&Config{OutputDir: dir, BackupOutputDir: dir}, "ab")
	if err != nil {
		t.Fatal(err)
	}
	out.WriteBackupFailed("row")
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "backup_failed.txt", "ab\x1fha\nrow\n")
}

// TestBackupOutputAddsNoNewLineWhereNoneIsNeeded — a new file, an empty
// one and one that ends with a newline get no newline in front of the row.
func TestBackupOutputAddsNoNewLineWhereNoneIsNeeded(t *testing.T) {
	for _, tc := range []struct {
		name   string
		exists bool
		before string
		want   string
	}{
		{"a file that is not there", false, "", "row\n"},
		{"an empty file", true, "", "row\n"},
		{"a file that ends with a newline", true, "old\n", "old\nrow\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.exists {
				writeFile(t, dir, "backup_failed.txt", tc.before)
			}
			out, err := NewBackupOutput(&Config{OutputDir: dir, BackupOutputDir: dir}, "ab")
			if err != nil {
				t.Fatal(err)
			}
			out.WriteBackupFailed("row")
			if err := out.Close(); err != nil {
				t.Fatal(err)
			}
			assertFileContent(t, dir, "backup_failed.txt", tc.want)
		})
	}
}

// TestOutputStartsANewLineBehindAHalfRowOfAnOwnerFile — the same for a
// result file under an owner's directory.
func TestOutputStartsANewLineBehindAHalfRowOfAnOwnerFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "alice"), 0755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, filepath.Join("alice", "corrupted_objects.txt"), "ab\x1fali")
	out, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "ab", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	out.WriteCorrupted("alice", "k1", regETag)
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, filepath.Join(dir, "alice"), "corrupted_objects.txt", "ab\x1fali\nab\x1fk1\x1f"+regETag+"\n")
}

func assertFileContent(t *testing.T, dir, name, want string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if string(data) != want {
		t.Errorf("%s = %q, want %q", name, string(data), want)
	}
}

// assertFileContentUnordered compares file content line-by-line after
// sorting both sides. Use it for files written by concurrent workers
// (backup_ok.txt etc.): the landing order of lines from parallel workers
// is nondeterministic, so an exact-string assert flakes by design.
func assertFileContentUnordered(t *testing.T, dir, name, want string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	gotLines := strings.Split(string(data), "\n")
	wantLines := strings.Split(want, "\n")
	sort.Strings(gotLines)
	sort.Strings(wantLines)
	if strings.Join(gotLines, "\n") != strings.Join(wantLines, "\n") {
		t.Errorf("%s = %q, want %q (line set)", name, string(data), want)
	}
}

// TestNewOutputCheckFileModeEnablesMultipartResults — check-file lines carry
// explicit offsets, so verification results must route to the multipart
// result files even when multipart_check_mode=0 (that mode only governs
// offset synthesis in bucket mode). mp.txt stays on: a regular line whose
// HEAD reveals a multipart object has no offsets and lands there unverified.
func TestNewOutputCheckFileModeEnablesMultipartResults(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, IsMultipartSuccessLog: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	o.WriteCorruptedMultipart("", "mp-bad", mp2ETag, []int64{0, 1024})
	o.WriteMultipartOk("", "mp-ok", mp2ETag, []int64{0, 1024})
	o.WriteMpCheckFailed("", "mp-err", mp2ETag, []int64{0, 1024})
	o.WriteMultipartAll("", "mp-drift", mp2ETag) // type-drift fallback — enabled here
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, filepath.Join("_unknown", "corrupted_mp.txt"), "test-bkt\x1fmp-bad\x1f"+mp2ETag+"\x1f0\x1f1024\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_mp.txt"), "test-bkt\x1fmp-ok\x1f"+mp2ETag+"\x1f0\x1f1024\n")
	assertFileContent(t, dir, "mp_check_failed.txt", "test-bkt\x1fmp-err\x1f"+mp2ETag+ownerUnknown+"\x1f0\x1f1024\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "mp.txt"), "test-bkt\x1fmp-drift\x1f"+mp2ETag+"\n")
}

// TestNewOutputCheckFileModeAlwaysLogsSuccess — check-file records clean
// objects unconditionally, like its failure results and like backup mode:
// neither is_success_log nor is_multipart_success_log gates ok_objects.txt /
// ok_mp.txt here (both are left at their default, false).
func TestNewOutputCheckFileModeAlwaysLogsSuccess(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	o.WriteSuccess("", "reg-ok", regETag)
	o.WriteMultipartOk("", "mp-ok", mp2ETag, []int64{0, 1024})
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_objects.txt"), "test-bkt\x1freg-ok"+rowSuffix+"\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_mp.txt"), "test-bkt\x1fmp-ok\x1f"+mp2ETag+"\x1f0\x1f1024\n")
}

// TestOutputPeriodicFlushRoot — kill -9 safety of the resume inputs: a line
// pushed to a root writer channel must reach the file WITHOUT Close(),
// within outputFlushInterval. Before periodic flush, lines sat in the 64KB
// bufio buffer until channel close at run end — a SIGKILL then lost the
// tail of check_failed.txt (a -check-file retry input) even though the
// lines had already been "written".
func TestOutputPeriodicFlushRoot(t *testing.T) {
	orig := outputFlushInterval
	outputFlushInterval = 10 * time.Millisecond
	defer func() { outputFlushInterval = orig }()

	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	o.WriteCheckFailed("", "obj/k1", regETag)

	path := filepath.Join(dir, "check_failed.txt")
	deadline := time.Now().Add(2 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err == nil && strings.TrimSpace(string(data)) == "test-bkt\x1fobj/k1"+rowSuffix+ownerUnknown {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("line not flushed to %s without Close within deadline (kill -9 would lose it): content=%q err=%v", path, data, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestOutputPeriodicFlushOwner — same kill -9 bound for per-owner files: the
// single fan-out goroutine must flush EVERY opened owner's writer on the
// interval, not only on channel close.
func TestOutputPeriodicFlushOwner(t *testing.T) {
	orig := outputFlushInterval
	outputFlushInterval = 10 * time.Millisecond
	defer func() { outputFlushInterval = orig }()

	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	o.WriteCorrupted("owner-A", "obj/a1", regETag)
	o.WriteCorrupted("owner-B", "obj/b1", regETag)

	for _, c := range []struct{ ownerID, key string }{
		{"owner-A", "obj/a1"},
		{"owner-B", "obj/b1"},
	} {
		path := ownerSub(dir, c.ownerID, "corrupted_objects.txt")
		deadline := time.Now().Add(2 * time.Second)
		for {
			data, err := os.ReadFile(path)
			// obj/a1 is its own S3 form: letters and '/' are not escaped.
			if err == nil && strings.TrimSpace(string(data)) == "test-bkt\x1f"+c.key+rowSuffix {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("line not flushed to %s without Close within deadline (kill -9 would lose it): content=%q err=%v", path, data, err)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
}

// TestOutputFlushAndSyncRoot — FlushAndSync must put every previously
// pushed line into the file WITHOUT Close: the writer drains the channel
// backlog (up to 1024 lines never touched by the bufio ticker) and only
// then flushes. Without the drain, lines sitting in the channel buffer
// would be invisible to the flush and the journal's ordering guarantee
// (spec §5) would have a hole.
func TestOutputFlushAndSyncRoot(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	for i := 0; i < 1500; i++ { // more than the 1024 channel capacity
		o.WriteCheckFailed("", fmt.Sprintf("obj/k%04d", i), regETag)
	}
	if err := o.FlushAndSync(); err != nil {
		t.Fatalf("FlushAndSync: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(data), "\n"); got != 1500 {
		t.Errorf("lines on disk without Close = %d, want 1500 (drain + flush)", got)
	}
}

// TestOutputFlushAndSyncOwner — the per-owner fan-out goroutine drains and
// flushes EVERY opened owner's writer, not just the most recent one.
func TestOutputFlushAndSyncOwner(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	for i := 0; i < 300; i++ {
		o.WriteCorrupted("owner-A", fmt.Sprintf("obj/a%04d", i), regETag)
		o.WriteCorrupted("owner-B", fmt.Sprintf("obj/b%04d", i), regETag)
	}
	if err := o.FlushAndSync(); err != nil {
		t.Fatalf("FlushAndSync: %v", err)
	}
	for _, owner := range []string{"owner-A", "owner-B"} {
		data, err := os.ReadFile(ownerSub(dir, owner, "corrupted_objects.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Count(string(data), "\n"); got != 300 {
			t.Errorf("%s lines on disk without Close = %d, want 300", owner, got)
		}
	}
}

// TestOutputFlushAndSyncLiveProducer — FlushAndSync while a producer is
// still pushing must not deadlock, and once the producer finishes and one
// more FlushAndSync runs, every line is durable. Run with -race.
func TestOutputFlushAndSyncLiveProducer(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	const N = 2000
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < N; i++ {
			o.WriteCheckFailed("", fmt.Sprintf("obj/k%04d", i), regETag)
			if i%100 == 0 {
				if err := o.FlushAndSync(); err != nil { // concurrent flusher vs producer
					t.Errorf("FlushAndSync (concurrent with the producer): %v", err)
				}
			}
		}
	}()
	if err := o.FlushAndSync(); err != nil { // races the producer on purpose
		t.Errorf("FlushAndSync (racing the producer): %v", err)
	}
	<-done
	if err := o.FlushAndSync(); err != nil {
		t.Fatalf("FlushAndSync: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(data), "\n"); got != N {
		t.Errorf("lines on disk after producer done + FlushAndSync = %d, want %d", got, N)
	}
}

// TestOutputFlushAndSyncWritesAndSyncsResultFiles — every result file that
// has been written to is on disk, not just in a bufio buffer or the page
// cache, by the time FlushAndSync returns. The journal snapshot relies on it.
func TestOutputFlushAndSyncWritesAndSyncsResultFiles(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true, IsSuccessLog: true}, "bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	var mu sync.Mutex
	var synced []string
	o.syncFile = func(f *os.File) error {
		mu.Lock()
		defer mu.Unlock()
		synced = append(synced, f.Name())
		return nil
	}
	o.WriteCheckFailed("", "k1", regETag)
	o.WriteSuccess("", "k2", regETag)
	if err := o.FlushAndSync(); err != nil {
		t.Fatalf("FlushAndSync: %v", err)
	}
	assertFileContent(t, dir, "check_failed.txt", "bkt\x1fk1"+rowSuffix+ownerUnknown+"\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_objects.txt"), "bkt\x1fk2"+rowSuffix+"\n")
	for _, want := range []string{"list_failed.txt", "parse_failed.txt", "check_failed.txt", filepath.Join("_unknown", "ok_objects.txt")} {
		if !containsString(synced, filepath.Join(dir, want)) {
			t.Errorf("%s was not fsynced; synced = %v", want, synced)
		}
	}
}

// TestOutputFlushAndSyncReturnsSyncError — a failed fsync must reach the
// caller: the journal treats it as a failed snapshot and keeps the old one.
func TestOutputFlushAndSyncReturnsSyncError(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	o.syncFile = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), "check_failed.txt") {
			return errors.New("disk on fire")
		}
		return nil
	}
	o.WriteCheckFailed("", "k1", regETag)
	if err := o.FlushAndSync(); err == nil || !strings.Contains(err.Error(), "disk on fire") {
		t.Errorf("FlushAndSync error = %v, want one containing %q", err, "disk on fire")
	}
}

// TestOutputFlushAndSyncErrorNamesFile — the returned error names the file
// that failed and wraps its cause, so the journal log says which result
// file could not be synced and callers can still inspect the cause.
func TestOutputFlushAndSyncErrorNamesFile(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	cause := errors.New("disk on fire")
	o.syncFile = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), "check_failed.txt") {
			return cause
		}
		return nil
	}
	o.WriteCheckFailed("", "k1", regETag)
	err = o.FlushAndSync()
	if !errors.Is(err, cause) {
		t.Errorf("FlushAndSync error = %v, want one wrapping the fsync error", err)
	}
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "check_failed.txt")) {
		t.Errorf("FlushAndSync error = %v, want it to name %s", err, filepath.Join(dir, "check_failed.txt"))
	}
}

// TestOutputRecordFileSeparatorAndEscape — all record files use \x1f (ASCII
// Unit Separator) as the field separator and escapeServerField for every
// server field (key/prefix/marker/ETag) at the write boundary. A key
// containing '|', newline, or \x1f can therefore never tear the line
// structure. Bucket is
// CLI-provided (not a server field) and stays raw; tool-generated numbers
// stay raw. This is boundary B: unconditional, independent of
// encoding_type_url.
func TestOutputRecordFileSeparatorAndEscape(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)

	o.WriteCheckFailed("", "weird|key\nnext", regETag)
	o.WriteListFailed("pfx|with|pipe", "tok\x1fbad")
	o.WriteMpCheckFailed("", "mp|k", mp2ETag, []int64{0, 100})
	o.WriteListParseFailed("k", "a|b\x1fc") // a raw server ETag with separators in it
	o.Close()

	data, _ := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fweird%7Ckey%0Anext"+rowSuffix+ownerUnknown {
		t.Errorf("check_failed.txt = %q, want %q", line, "test-bkt\x1fweird%7Ckey%0Anext"+rowSuffix+ownerUnknown)
	}
	data, _ = os.ReadFile(filepath.Join(dir, "list_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "pfx%7Cwith%7Cpipe\x1ftok%1Fbad" {
		t.Errorf("list_failed.txt = %q, want %q", line, "pfx%7Cwith%7Cpipe\x1ftok%1Fbad")
	}
	data, _ = os.ReadFile(filepath.Join(dir, "mp_check_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fmp%7Ck\x1f"+mp2ETag+ownerUnknown+"\x1f0\x1f100" {
		t.Errorf("mp_check_failed.txt = %q, want %q", line, "test-bkt\x1fmp%7Ck\x1f"+mp2ETag+ownerUnknown+"\x1f0\x1f100")
	}
	data, _ = os.ReadFile(filepath.Join(dir, "list_parse_failed.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fk\x1fa%7Cb%1Fc" {
		t.Errorf("list_parse_failed.txt = %q, want %q (the ETag is a server field and is escaped too)", line, "test-bkt\x1fk\x1fa%7Cb%1Fc")
	}
}

// TestOutputListFailedSingleFieldAndEmpty — a failed first page writes the
// bare prefix (no trailing separator); the root prefix failure writes an
// empty line (the -list-file legal entry). An empty marker with an empty
// prefix stays empty.
func TestOutputListFailedSingleFieldAndEmpty(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteListFailed("data/2026/", "")
	o.WriteListFailed("", "")
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "list_failed.txt"))
	// split on the raw content; the final "" element is the file's trailing
	// newline, not a third entry.
	lines := strings.Split(string(data[:len(data)-1]), "\n")
	if len(lines) != 2 || lines[0] != "data/2026/" || lines[1] != "" {
		t.Errorf("list_failed.txt lines = %#v, want [data/2026/, \"\"]", lines)
	}
}

// TestOutputOffsetLineEscapesKey — corrupted_mp.txt in offset mode writes
// bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1 with the key escaped (bucket
// and offsets raw).
func TestOutputOffsetLineEscapesKey(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCorruptedMultipart("owner", "corrupt|ed.bin", mp2ETag, []int64{0, 5242880})
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "owner", "corrupted_mp.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fcorrupt%7Ced.bin\x1f"+mp2ETag+offsets2 {
		t.Errorf("corrupted_mp.txt = %q, want %q", line, "test-bkt\x1fcorrupt%7Ced.bin\x1f"+mp2ETag+offsets2)
	}
}

// TestOutputPerOwnerLineEscapesKey — per-owner result files use
// bucket\x1f<escaped-key>\x1f<etag>: the key is escaped so its \x1f, |, \n
// become %1F, %7C, %0A and cannot tear the line structure; bucket comes
// from the CLI and stays raw.
func TestOutputPerOwnerLineEscapesKey(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCorrupted("abc123", "a|b\nc\x1f", regETag)
	o.Close()
	data, _ := os.ReadFile(filepath.Join(dir, "abc123", "corrupted_objects.txt"))
	if line := strings.TrimSpace(string(data)); line != "test-bkt\x1fa%7Cb%0Ac%1F"+rowSuffix {
		t.Errorf("corrupted_objects.txt = %q, want %q", line, "test-bkt\x1fa%7Cb%0Ac%1F"+rowSuffix)
	}
}

// TestOutputFailureRowsNameTheOwner — a failure row names the object's
// owner after the ETag, _unknown for an object without a usable one.
func TestOutputFailureRowsNameTheOwner(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	o.WriteCheckFailed("alice", "k1", regETag)
	o.WriteCheckFailed("", "k2", regETag)
	o.WriteCheckFailed("a/b", "k3", regETag)
	o.WriteMpCheckFailed("alice", "mp1", mp1ETag, []int64{0})
	o.WriteMpCheckFailed("", "mp2", mp2ETag, []int64{0, 5242880})
	o.Close()

	assertFileContent(t, dir, "check_failed.txt",
		"test-bkt\x1fk1"+rowSuffix+"\x1falice\n"+
			"test-bkt\x1fk2"+rowSuffix+ownerUnknown+"\n"+
			"test-bkt\x1fk3"+rowSuffix+ownerUnknown+"\n")
	assertFileContent(t, dir, "mp_check_failed.txt",
		"test-bkt\x1fmp1\x1f"+mp1ETag+"\x1falice\x1f0\n"+
			"test-bkt\x1fmp2\x1f"+mp2ETag+ownerUnknown+offsets2+"\n")
	// The rows read back as they were written.
	task, err := parseMixedLine("test-bkt\x1fmp1\x1f"+mp1ETag+"\x1falice\x1f0", "test-bkt", 1)
	if err != nil || task.Key != "mp1" || task.OwnerID != "alice" || len(task.Offsets) != 1 || task.Offsets[0] != 0 {
		t.Errorf("the row of the one-part object reads back as %+v (err %v), want key mp1, owner alice, offsets [0]", task, err)
	}
}
