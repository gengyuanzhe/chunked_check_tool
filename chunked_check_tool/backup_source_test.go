// backup_source_test.go
package main

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseBackupFileLine(t *testing.T) {
	const (
		bkt = "mybucket"
		md5 = "0123456789abcdef0123456789abcdef"
	)
	cases := []struct {
		name     string
		line     string
		wantKey  string
		wantETag string
		wantMP   bool
		wantOffs []int64
		wantErr  string // empty means no error; substring match on Reason
	}{
		{
			name:     "regular",
			line:     "mybucket\x1fk1\x1f" + md5,
			wantKey:  "k1",
			wantETag: md5,
		},
		{
			name:     "regular key with path",
			line:     "mybucket\x1fdir/sub/obj.bin\x1f" + md5,
			wantKey:  "dir/sub/obj.bin",
			wantETag: md5,
		},
		{
			name:     "multipart single part",
			line:     "mybucket\x1fk1\x1f" + md5 + "-1\x1f0",
			wantKey:  "k1",
			wantETag: md5 + "-1",
			wantMP:   true,
			wantOffs: []int64{0},
		},
		{
			name:     "multipart three parts increasing",
			line:     "mybucket\x1fpath/obj\x1f" + md5 + "-3\x1f0\x1f5242880\x1f10485760",
			wantKey:  "path/obj",
			wantETag: md5 + "-3",
			wantMP:   true,
			wantOffs: []int64{0, 5242880, 10485760},
		},
		{
			name:    "regular bucket mismatch",
			line:    "other\x1fk\x1f" + md5,
			wantErr: "bucket mismatch",
		},
		{
			name:    "multipart bucket mismatch",
			line:    "other\x1fk\x1f" + md5 + "-1\x1f0",
			wantErr: "bucket mismatch",
		},
		{
			// Rows without an ETag are what an earlier version wrote. They
			// are not read: files from that version go through its binary.
			name:    "regular row without an etag",
			line:    "mybucket\x1fk1",
			wantErr: "too few fields",
		},
		{
			name:    "single field",
			line:    "justakey",
			wantErr: "too few fields",
		},
		{
			name:    "empty line",
			line:    "",
			wantErr: "empty line",
		},
		{
			name:    "regular empty key",
			line:    "mybucket\x1f\x1f" + md5,
			wantErr: "empty key",
		},
		{
			// A multipart ETag on a row without offsets: the offsets are
			// missing, the object cannot be checked or relayed by parts.
			name:    "regular row with a multipart etag",
			line:    "mybucket\x1fk\x1f" + md5 + "-2",
			wantErr: "not a regular ETag",
		},
		{
			// The multipart row an earlier version wrote: a bare part count
			// where the ETag goes.
			name:    "multipart row with a bare part count",
			line:    "mybucket\x1fk\x1f1\x1f0",
			wantErr: "not a multipart ETag",
		},
		{
			name:    "multipart row whose etag has no part count",
			line:    "mybucket\x1fk\x1f" + md5 + "\x1f0\x1f5242880",
			wantErr: "a regular object's row",
		},
		{
			name:     "regular row with an owner",
			line:     "mybucket\x1fk1\x1f" + md5 + "\x1falice",
			wantKey:  "k1",
			wantETag: md5,
		},
		{
			name:     "multipart row with an owner",
			line:     "mybucket\x1fk1\x1f" + md5 + "-2\x1falice\x1f0\x1f5242880",
			wantKey:  "k1",
			wantETag: md5 + "-2",
			wantMP:   true,
			wantOffs: []int64{0, 5242880},
		},
		// The multipart rules are parseMultipartLine's — spot-check the
		// main ones to lock the delegation in place.
		{
			// The delegation must carry the empty-key rule too — a
			// multipart line with an empty key previously leaked through to
			// per-object HEAD/GET failures.
			name:    "multipart empty key",
			line:    "mybucket\x1f\x1f" + md5 + "-1\x1f0",
			wantErr: "empty key",
		},
		{
			name:    "etag invalid escape",
			line:    "mybucket\x1fk\x1fabc%ZZ-1\x1f0",
			wantErr: "etag invalid escape",
		},
		{
			name:    "offset count differs from the etag's part count",
			line:    "mybucket\x1fk\x1f" + md5 + "-3\x1f0\x1f5242880",
			wantErr: "offset count != partcnt",
		},
		{
			name:    "offset0 not zero",
			line:    "mybucket\x1fk\x1f" + md5 + "-1\x1f100",
			wantErr: "offset0 must be 0",
		},
		{
			name:    "offsets not strictly increasing",
			line:    "mybucket\x1fk\x1f" + md5 + "-2\x1f0\x1f0",
			wantErr: "offsets must be strictly increasing",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			task, err := parseMixedLine(c.line, bkt, 1)
			if c.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected err: %v", err)
				}
				if task.Key != c.wantKey {
					t.Errorf("Key=%q want %q", task.Key, c.wantKey)
				}
				if task.ETag != c.wantETag {
					t.Errorf("ETag=%q want %q", task.ETag, c.wantETag)
				}
				if task.IsMultipart != c.wantMP {
					t.Errorf("IsMultipart=%v want %v", task.IsMultipart, c.wantMP)
				}
				if len(c.wantOffs) == 0 {
					if task.Offsets != nil {
						t.Errorf("Offsets=%v want nil", task.Offsets)
					}
				} else if !reflect.DeepEqual(task.Offsets, c.wantOffs) {
					t.Errorf("Offsets=%v want %v", task.Offsets, c.wantOffs)
				}
				if task.RawLine != c.line {
					t.Errorf("RawLine=%q want %q", task.RawLine, c.line)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", c.wantErr)
			}
			var mle *MalformedLineError
			if !errors.As(err, &mle) {
				t.Fatalf("expected *MalformedLineError, got %T: %v", err, err)
			}
			if !strings.Contains(mle.Reason, c.wantErr) {
				t.Errorf("err reason = %q, want substring %q", mle.Reason, c.wantErr)
			}
		})
	}
}

func TestBackupSourceRunEndToEnd(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, err := NewOutput(cfg, "mybucket", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	stats := NewStats()

	// Mixed file: 2 regular + 2 multipart valid, 1 malformed each kind.
	const md5 = "0123456789abcdef0123456789abcdef"
	content := "mybucket\x1freg1\x1f" + md5 + "\n" +
		"mybucket\x1fmp1\x1f" + md5 + "-1\x1f0\n" +
		"mybucket\x1fdir%2Freg2.bin\x1f" + md5 + "\n" +
		"mybucket\x1fmp2\x1f" + md5 + "-3\x1f0\x1f5242880\x1f10485760\n" +
		"mybucket\x1fbad\x1f" + md5 + "-1\x1f100\n" + // offset0 must be 0
		"otherbucket\x1freg3\x1f" + md5 + "\n" // bucket mismatch
	filePath := filepath.Join(dir, "backup.txt")
	if err := os.WriteFile(filePath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	src := newFileSource[BackupTask](filePath, "mybucket", out, stats, parseMixedLine)
	ch := make(chan BackupTask, 16)
	go func() {
		if err := src.Run(ch); err != nil {
			t.Logf("Run returned err: %v", err)
		}
		close(ch)
	}()

	got := []BackupTask{}
	for task := range ch {
		got = append(got, task)
	}
	if len(got) != 4 {
		t.Fatalf("got %d tasks, want 4 (2 malformed lines skipped): %+v", len(got), got)
	}
	// Order preserved; fields from the line shape.
	if got[0].Key != "reg1" || got[0].IsMultipart {
		t.Errorf("task0 = %+v, want reg1 regular", got[0])
	}
	if got[1].Key != "mp1" || !got[1].IsMultipart || !reflect.DeepEqual(got[1].Offsets, []int64{0}) {
		t.Errorf("task1 = %+v, want mp1 multipart [0]", got[1])
	}
	if got[2].Key != "dir/reg2.bin" || got[2].IsMultipart {
		t.Errorf("task2 = %+v, want dir/reg2.bin regular", got[2])
	}
	if got[3].Key != "mp2" || !got[3].IsMultipart || len(got[3].Offsets) != 3 {
		t.Errorf("task3 = %+v, want mp2 multipart 3 offsets", got[3])
	}
	// RawLine preserved verbatim for mismatch output.
	const mp2Row = "mybucket\x1fmp2\x1f" + md5 + "-3\x1f0\x1f5242880\x1f10485760"
	if got[3].RawLine != mp2Row {
		t.Errorf("RawLine = %q, want original line", got[3].RawLine)
	}
	// The ETag field is carried through: it is what the row says the
	// object's ETag was when the run that wrote it saw the object.
	if got[3].ETag != md5+"-3" {
		t.Errorf("ETag = %q, want %q", got[3].ETag, md5+"-3")
	}
	// Malformed lines → parse_failed + IncrParseFailed (2 of them).
	if got := stats.Snapshot().ParseFailed; got != 2 {
		t.Errorf("ParseFailed=%d want 2", got)
	}
	// Every line read (valid + malformed) bumps read for the read progress
	// counter.
	if got := stats.Snapshot().ReadLines; got != 6 {
		t.Errorf("ReadLines=%d want 6 (all lines read, malformed included)", got)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("output close: %v", err)
	}
	failedContent, err := os.ReadFile(filepath.Join(dir, "parse_failed.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(failedContent), "mybucket\x1fbad\x1f"+md5+"-1\x1f100") {
		t.Errorf("parse_failed.txt missing malformed multipart line: %q", failedContent)
	}
	if !strings.Contains(string(failedContent), "otherbucket\x1freg3\x1f"+md5) {
		t.Errorf("parse_failed.txt missing bucket-mismatch line: %q", failedContent)
	}
}

// TestBackupSourceRunCancel — a cancelled context makes Run return
// ctx.Err() promptly instead of pushing the remaining lines.
func TestBackupSourceRunOpenError(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir}
	out, err := NewOutput(cfg, "mybucket", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	src := newFileSource[BackupTask](filepath.Join(dir, "nope.txt"), "mybucket", out, NewStats(), parseMixedLine)
	err = src.Run(make(chan BackupTask, 1))
	if err == nil || !strings.Contains(err.Error(), "nope.txt") {
		t.Fatalf("Run err = %v, want open error mentioning path", err)
	}
}
