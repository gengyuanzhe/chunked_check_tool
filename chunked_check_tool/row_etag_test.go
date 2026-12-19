package main

import (
	"bytes"
	"errors"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// TestCheckerRowsParseBack — every object row the checker writes in offset
// mode is a row its readers (-check-file, -backup-file) accept, and it reads
// back as the object it was written for: same key, same ETag (<md5> or
// <md5>-<partcnt>, never with the part offsets the offset mode's LIST
// appends to it), same part offsets. The result files are the retry and the
// backup input; a row the tool could not read back would take its object out
// of every later round.
func TestCheckerRowsParseBack(t *testing.T) {
	const (
		bkt        = "bkt"
		md5Reg     = "00000000000000000000000000000000"
		md5Mp      = "11111111111111111111111111111111"
		md5RegFail = "22222222222222222222222222222222"
		md5MpFail  = "33333333333333333333333333333333"
	)
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset,
		IsSuccessLog: true, IsMultipartSuccessLog: true}
	out, err := NewOutput(cfg, bkt, FileInputNone)
	if err != nil {
		t.Fatal(err)
	}

	// resolveOffsets builds the tasks the way the lister does, from the
	// ETags the offset mode's LIST returns.
	const size = 10 << 20
	task := func(key, etag string) VerifyTask {
		return resolveOffsets(ObjectInfo{Key: key, ETag: etag, Size: size, OwnerID: "o"}, cfg)
	}
	twoParts := "11111111111111111111111111111111-2-0|5242880"

	// A part is corrupted when its head opens with the chunk-signature
	// header (corruptBody); the clean worker answers every read with a clean
	// head, the failing one fails every read.
	corruptAtHead := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		if offset == 0 {
			return []byte(corruptBody), nil
		}
		return []byte("clean part head, no signature at all"), nil
	}}
	clean := &FakeS3{RangeGetHandler: func(offset, length int64) ([]byte, error) {
		return []byte("clean part head, no signature at all"), nil
	}}
	failing := &FakeS3{Err: errors.New("range read failed")}
	stats := NewStats()

	NewChecker(corruptAtHead, out, stats, cfg).Handle(task("reg", md5Reg))
	NewChecker(corruptAtHead, out, stats, cfg).Handle(task("mpbad", twoParts))
	NewChecker(clean, out, stats, cfg).Handle(task("mpclean", twoParts))
	NewChecker(failing, out, stats, cfg).Handle(task("regfail", md5RegFail))
	NewChecker(failing, out, stats, cfg).Handle(task("mpfail", md5MpFail+"-2-0|5242880"))
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}

	rows := []struct {
		file string
		key  string
		etag string
		offs []int64 // nil for a regular object
	}{
		{filepath.Join("o", "corrupted_objects.txt"), "reg", md5Reg, nil},
		{filepath.Join("o", "corrupted_mp.txt"), "mpbad", md5Mp + "-2", []int64{0, 5242880}},
		{filepath.Join("o", "ok_mp.txt"), "mpclean", md5Mp + "-2", []int64{0, 5242880}},
		{"check_failed.txt", "regfail", md5RegFail, nil},
		{"mp_check_failed.txt", "mpfail", md5MpFail + "-2", []int64{0, 5242880}},
	}
	for _, r := range rows {
		data, err := os.ReadFile(filepath.Join(dir, r.file))
		if err != nil {
			t.Errorf("%s: %v", r.file, err)
			continue
		}
		lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
		if len(lines) != 1 {
			t.Errorf("%s holds %d rows, want exactly 1: %q", r.file, len(lines), data)
			continue
		}
		task, err := parseMixedLine(lines[0], bkt, 1)
		if err != nil {
			t.Errorf("%s: the tool cannot read back the row it wrote, %q: %v", r.file, lines[0], err)
			continue
		}
		wantMultipart := r.offs != nil
		if task.Key != r.key || task.ETag != r.etag || task.IsMultipart != wantMultipart ||
			!reflect.DeepEqual(task.Offsets, r.offs) {
			t.Errorf("%s row %q reads back as key %q etag %q multipart %v offsets %v; want key %q etag %q offsets %v",
				r.file, lines[0], task.Key, task.ETag, task.IsMultipart, task.Offsets, r.key, r.etag, r.offs)
		}
	}
}

// silenceLog keeps what the code under test logs out of the test output and
// hands it back for assertions.
func silenceLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })
	return &buf
}

// The ETag on an input row is that of the object the row was written for. A
// -check-file run HEADs the object first: the same ETag means it is still
// that object and the row's offsets are its part boundaries; another ETag
// means it was rewritten since, and then all that is known about it is what
// the HEAD says.

// TestCheckerCheckFileUnchangedObjectUsesTheRowOffsets — the HEAD gives the
// ETag the row carries: the object is the one the row was written for, so
// each part is probed at the row's offsets, and nothing is logged.
func TestCheckerCheckFileUnchangedObjectUsesTheRowOffsets(t *testing.T) {
	logs := silenceLog(t)
	const etag = regETag + "-2"
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, err := NewOutput(cfg, "bkt", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	var probed []int64
	worker := &FakeS3{
		Heads: map[string]HeadInfo{"k": {ETag: etag, Size: 10 << 20}},
		RangeGetHandler: func(offset, length int64) ([]byte, error) {
			probed = append(probed, offset)
			return []byte("clean part head, no signature at all"), nil
		},
	}
	stats := NewStats()
	NewChecker(worker, out, stats, cfg).Handle(VerifyTask{
		Key: "k", LineETag: etag, IsMultipart: true, Offsets: []int64{0, 5 << 20}, HeadFirst: true})
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(probed, []int64{0, 5 << 20}) {
		t.Errorf("range reads at %v, want one per offset of the row [0 %d]", probed, 5<<20)
	}
	if got := stats.Snapshot().OkMp; got != 1 {
		t.Errorf("ok_mp = %d, want 1", got)
	}
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_mp.txt"), "bkt\x1fk\x1f"+etag+"\x1f0\x1f"+strconv.Itoa(5<<20)+"\n")
	if strings.Contains(logs.String(), "rewritten") {
		t.Errorf("an object whose ETag did not change is logged as rewritten: %q", logs.String())
	}
}

// TestCheckerCheckFileRewrittenMultipartGoesToMpTxt — the HEAD gives another
// ETag: the object was rewritten since the row was written, and the row's
// offsets describe the earlier version. They are not probed; the object is
// recorded unverified, with the ETag it has now, and run.log says why.
func TestCheckerCheckFileRewrittenMultipartGoesToMpTxt(t *testing.T) {
	logs := silenceLog(t)
	const rowETag, headETag = regETag + "-2", regETag + "-3"
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, err := NewOutput(cfg, "bkt", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	reads := 0
	worker := &FakeS3{
		Heads: map[string]HeadInfo{"k": {ETag: headETag, Size: 10 << 20}},
		RangeGetHandler: func(offset, length int64) ([]byte, error) {
			reads++
			return []byte(corruptBody), nil // a probe at the old offsets would call this corrupted
		},
	}
	stats := NewStats()
	NewChecker(worker, out, stats, cfg).Handle(VerifyTask{
		Key: "k", LineETag: rowETag, IsMultipart: true, Offsets: []int64{0, 5 << 20}, HeadFirst: true})
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if reads != 0 {
		t.Errorf("range reads = %d, want 0: the offsets of the earlier version must not be probed", reads)
	}
	if snap := stats.Snapshot(); snap.OkMp != 0 || snap.CorruptedMp != 0 || snap.MpCheckFailed != 0 {
		t.Errorf("ok_mp = %d corrupt_mp = %d mp_check_failed = %d, want 0/0/0: nothing was checked", snap.OkMp, snap.CorruptedMp, snap.MpCheckFailed)
	}
	assertFileContent(t, dir, filepath.Join("_unknown", "mp.txt"), "bkt\x1fk\x1f"+headETag+"\n")
	for _, name := range []string{"ok_mp.txt", "corrupted_mp.txt"} {
		if _, err := os.Stat(filepath.Join(dir, "_unknown", name)); !os.IsNotExist(err) {
			t.Errorf("%s exists (err=%v), want none: a rewritten object is neither clean nor corrupt as far as this run knows", name, err)
		}
	}
	for _, want := range []string{"rewritten", rowETag, headETag} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("run.log line missing %q: %q", want, logs.String())
		}
	}
}

// TestCheckerCheckFileRewrittenRegularIsChecked — the object is a regular
// one now: it is checked as one, whatever the row said, and its result row
// carries the ETag the HEAD gave.
func TestCheckerCheckFileRewrittenRegularIsChecked(t *testing.T) {
	logs := silenceLog(t)
	body := []byte(corruptBody + "rest of the object")
	headETag := md5Hex(body)
	const rowETag = regETag + "-2"
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true, WholeObjectProbeThreshold: 0}
	out, err := NewOutput(cfg, "bkt", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	worker := &FakeS3{Heads: map[string]HeadInfo{"k": {ETag: headETag, Size: int64(len(body))}}, Body: body}
	stats := NewStats()
	NewChecker(worker, out, stats, cfg).Handle(VerifyTask{
		Key: "k", LineETag: rowETag, IsMultipart: true, Offsets: []int64{0, 5}, HeadFirst: true})
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if got := stats.Snapshot().CorruptedObjects; got != 1 {
		t.Errorf("corrupt_obj = %d, want 1 (checked as the regular object it is now)", got)
	}
	assertFileContent(t, dir, filepath.Join("_unknown", "corrupted_objects.txt"), "bkt\x1fk\x1f"+headETag+"\n")
	for _, want := range []string{"rewritten", rowETag, headETag} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("run.log line missing %q: %q", want, logs.String())
		}
	}
}

// TestCheckerCheckFileRowNamesTheOwner — the result of a row goes under the
// owner the row names, under _unknown when it names none.
func TestCheckerCheckFileRowNamesTheOwner(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, err := NewOutput(cfg, "bkt", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("a clean object")
	worker := &FakeS3{Heads: map[string]HeadInfo{"k": {ETag: md5Hex(body), Size: int64(len(body))}}, Body: body}
	stats := NewStats()
	for _, owner := range []string{"alice", ""} {
		line := "bkt\x1fk\x1f" + md5Hex(body)
		if owner != "" {
			line += "\x1f" + owner
		}
		task, err := parseCheckFileLine(line, "bkt", 1)
		if err != nil {
			t.Fatalf("parseCheckFileLine(%q): %v", line, err)
		}
		NewChecker(worker, out, stats, cfg).Handle(task)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	want := "bkt\x1fk\x1f" + md5Hex(body) + "\n"
	assertFileContent(t, dir, filepath.Join("alice", "ok_objects.txt"), want)
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_objects.txt"), want)
}

// TestBackupCheckerUnchangedObjectIsRelayed — the HEAD gives the ETag the
// row carries: the object is the one the check judged corrupt, and it is
// relayed.
func TestBackupCheckerUnchangedObjectIsRelayed(t *testing.T) {
	regContent, mpContent := []byte("regular body"), relayBody
	regETag, mpETag := md5Hex(regContent), multipartETag(relayParts())
	f := &FakeS3{
		Heads: map[string]HeadInfo{
			"reg": {ETag: regETag, Size: int64(len(regContent))},
			"mp":  {ETag: mpETag, Size: int64(len(mpContent))},
		},
		RelayBodies: map[string][]byte{"reg": regContent, "mp": mpContent},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	regRow := "mybucket\x1freg\x1f" + regETag
	mpRow := "mybucket\x1fmp\x1f" + mpETag + "\x1f0\x1f5"
	c.Handle(BackupTask{Key: "reg", RawLine: regRow, ETag: regETag})
	c.Handle(BackupTask{Key: "mp", RawLine: mpRow, ETag: mpETag, IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if got := readBackupFile(t, dir, "backup_ok.txt"); got != regRow+"\n"+mpRow+"\n" {
		t.Errorf("backup_ok.txt = %q, want both rows", got)
	}
	if got := readBackupFile(t, dir, "mismatch.txt"); got != "" {
		t.Errorf("mismatch.txt = %q, want empty: neither object changed", got)
	}
	if snap := c.stats.Snapshot(); snap.BackupOk != 2 || snap.BackupMismatch != 0 {
		t.Errorf("backup_ok = %d backup_mismatch = %d, want 2/0", snap.BackupOk, snap.BackupMismatch)
	}
}

// TestBackupCheckerRewrittenObjectIsMismatch — the HEAD gives another ETag
// than the row: the object was rewritten since the row was written and is no
// longer the one the check judged corrupt. Nothing is relayed. The row goes
// to mismatch.txt, and mismatch.log carries both ETags.
func TestBackupCheckerRewrittenObjectIsMismatch(t *testing.T) {
	regContent, mpContent := []byte("regular body"), relayBody
	headRegETag, headMpETag := md5Hex(regContent), multipartETag(relayParts())
	const rowRegETag, rowMpETag = "00000000000000000000000000000000", "00000000000000000000000000000000-2"
	f := &FakeS3{
		Heads: map[string]HeadInfo{
			"reg": {ETag: headRegETag, Size: int64(len(regContent))},
			"mp":  {ETag: headMpETag, Size: int64(len(mpContent))},
		},
		RelayBodies: map[string][]byte{"reg": regContent, "mp": mpContent},
	}
	c, dir, flush := newBackupTestEnv(t, f)

	regRow := "mybucket\x1freg\x1f" + rowRegETag
	mpRow := "mybucket\x1fmp\x1f" + rowMpETag + "\x1f0\x1f5"
	c.Handle(BackupTask{Key: "reg", RawLine: regRow, ETag: rowRegETag})
	c.Handle(BackupTask{Key: "mp", RawLine: mpRow, ETag: rowMpETag, IsMultipart: true, Offsets: []int64{0, 5}})
	flush()

	if got := readBackupFile(t, dir, "mismatch.txt"); got != regRow+"\n"+mpRow+"\n" {
		t.Errorf("mismatch.txt = %q, want both raw rows", got)
	}
	if got := readBackupFile(t, dir, "backup_ok.txt"); got != "" {
		t.Errorf("backup_ok.txt = %q, want empty: a rewritten object is not the one the row names", got)
	}
	if len(f.Puts) != 0 || len(f.Completed) != 0 {
		t.Errorf("relayed: puts = %+v completed = %+v, want nothing", f.Puts, f.Completed)
	}
	logContent := readBackupFile(t, dir, "mismatch.log")
	for _, want := range []string{
		"line_etag=" + rowRegETag, "head_etag=" + headRegETag,
		"line_etag=" + rowMpETag, "head_etag=" + headMpETag,
		"rewritten",
	} {
		if !strings.Contains(logContent, want) {
			t.Errorf("mismatch.log missing %q:\n%s", want, logContent)
		}
	}
	if got := c.stats.Snapshot().BackupMismatch; got != 2 {
		t.Errorf("backup_mismatch = %d, want 2", got)
	}
}
