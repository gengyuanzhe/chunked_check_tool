package main

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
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
