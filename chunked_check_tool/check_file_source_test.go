// check_file_source_test.go
package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestParseCheckFileLine — the mixed format shared with -backup-file: 2
// fields → regular task (no offsets, HEAD decides), ≥3 fields → multipart
// task with the line's offsets. A row may name the object's owner after the
// ETag. Malformed cases are inherited from parseMixedLine/parseMultipartLine
// via delegation.
func TestParseCheckFileLine(t *testing.T) {
	const (
		bkt = "mybucket"
		md5 = "0123456789abcdef0123456789abcdef"
	)
	cases := []struct {
		name      string
		line      string
		wantKey   string
		wantETag  string
		wantOwner string
		wantMp    bool
		wantOffs  []int64
		wantErr   string
	}{
		{
			name:     "regular line",
			line:     "mybucket\x1fk1\x1f" + md5,
			wantKey:  "k1",
			wantETag: md5,
		},
		{
			name:     "multipart line",
			line:     "mybucket\x1fmp1\x1f" + md5 + "-2\x1f0\x1f5242880",
			wantKey:  "mp1",
			wantETag: md5 + "-2",
			wantMp:   true,
			wantOffs: []int64{0, 5242880},
		},
		{
			name:      "regular line with an owner",
			line:      "mybucket\x1fk1\x1f" + md5 + "\x1falice",
			wantKey:   "k1",
			wantETag:  md5,
			wantOwner: "alice",
		},
		{
			name:      "multipart line with an owner",
			line:      "mybucket\x1fmp1\x1f" + md5 + "-2\x1falice\x1f0\x1f5242880",
			wantKey:   "mp1",
			wantETag:  md5 + "-2",
			wantOwner: "alice",
			wantMp:    true,
			wantOffs:  []int64{0, 5242880},
		},
		{
			name:      "multipart line of one part with an owner",
			line:      "mybucket\x1fmp1\x1f" + md5 + "-1\x1falice\x1f0",
			wantKey:   "mp1",
			wantETag:  md5 + "-1",
			wantOwner: "alice",
			wantMp:    true,
			wantOffs:  []int64{0},
		},
		{
			name:     "multipart line of one part without an owner",
			line:     "mybucket\x1fmp1\x1f" + md5 + "-1\x1f0",
			wantKey:  "mp1",
			wantETag: md5 + "-1",
			wantMp:   true,
			wantOffs: []int64{0},
		},
		{
			// An owner ID is not unescaped.
			name:      "an owner is not unescaped",
			line:      "mybucket\x1fk1\x1f" + md5 + "\x1fa+b",
			wantKey:   "k1",
			wantETag:  md5,
			wantOwner: "a+b",
		},
		{
			name:    "bucket mismatch regular",
			line:    "other\x1fk1\x1f" + md5,
			wantErr: "bucket mismatch",
		},
		{
			name:    "bucket mismatch multipart",
			line:    "other\x1fk\x1f" + md5 + "-1\x1f0",
			wantErr: "bucket mismatch",
		},
		{
			name:    "empty key regular",
			line:    "mybucket\x1f\x1f" + md5,
			wantErr: "empty key",
		},
		{
			name:    "single field",
			line:    "mybucket",
			wantErr: "too few fields",
		},
		{
			// A row without an ETag is what an earlier version wrote.
			name:    "regular line without an etag",
			line:    "mybucket\x1fk1",
			wantErr: "too few fields",
		},
		{
			// Delegated multipart validation.
			name:    "offset0 not zero",
			line:    "mybucket\x1fk\x1f" + md5 + "-1\x1f100",
			wantErr: "offset0 must be 0",
		},
		{
			name:    "offset count differs from the etag's part count",
			line:    "mybucket\x1fk\x1f" + md5 + "-3\x1f0\x1f5",
			wantErr: "offset count != partcnt",
		},
		{
			name:    "one offset too many",
			line:    "mybucket\x1fk\x1f" + md5 + "-3\x1f0\x1f5\x1f9\x1f12",
			wantErr: "offset0 must be 0",
		},
		{
			name:    "regular line with an empty owner",
			line:    "mybucket\x1fk1\x1f" + md5 + "\x1f",
			wantErr: "empty owner",
		},
		{
			name:    "multipart line with an empty owner",
			line:    "mybucket\x1fk\x1f" + md5 + "-2\x1f\x1f0\x1f5",
			wantErr: "empty owner",
		},
		{
			name:    "regular line with more than an owner after the etag",
			line:    "mybucket\x1fk\x1f" + md5 + "\x1falice\x1f5",
			wantErr: "a regular object's row",
		},
		{
			name:    "empty line",
			line:    "",
			wantErr: "empty line",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			task, err := parseCheckFileLine(c.line, bkt, 1)
			if c.wantErr != "" {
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
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if task.Key != c.wantKey {
				t.Errorf("Key=%q want %q", task.Key, c.wantKey)
			}
			if task.LineETag != c.wantETag {
				t.Errorf("LineETag=%q want %q", task.LineETag, c.wantETag)
			}
			if task.IsMultipart != c.wantMp {
				t.Errorf("IsMultipart=%v want %v", task.IsMultipart, c.wantMp)
			}
			if task.OwnerID != c.wantOwner {
				t.Errorf("OwnerID=%q want %q", task.OwnerID, c.wantOwner)
			}
			if len(task.Offsets) != len(c.wantOffs) {
				t.Fatalf("Offsets=%v want %v", task.Offsets, c.wantOffs)
			}
			for i := range c.wantOffs {
				if task.Offsets[i] != c.wantOffs[i] {
					t.Errorf("Offsets[%d]=%d want %d", i, task.Offsets[i], c.wantOffs[i])
				}
			}
			// File-input tasks always HEAD first: ETag/Size come from the
			// HEAD, and the HEAD ETag re-validates the object type.
			if !task.HeadFirst {
				t.Errorf("HeadFirst=false, want true")
			}
			if task.ETag != "" || task.Size != 0 {
				t.Errorf("ETag=%q Size=%d, want empty/0 (filled by HEAD)", task.ETag, task.Size)
			}
		})
	}
}

// TestCheckFileSourceRunEndToEnd — mixed regular/multipart input through the
// generic fileSource: valid lines of both shapes push, malformed lines land
// in parse_failed, all read lines count.
func TestCheckFileSourceRunEndToEnd(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, err := NewOutput(cfg, "mybucket", FileInputCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	stats := NewStats()

	const md5 = "0123456789abcdef0123456789abcdef"
	content := "mybucket\x1freg1\x1f" + md5 + "\n" +
		"mybucket\x1fmp1\x1f" + md5 + "-2\x1f0\x1f5242880\n" +
		"mybucket\x1fbad\x1f" + md5 + "-1\x1f100\n" + // offset0 must be 0
		"mybucket\x1freg2\x1f" + md5 + "\n"
	filePath := filepath.Join(dir, "check.txt")
	if err := os.WriteFile(filePath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	src := newFileSource[VerifyTask](filePath, "mybucket", out, stats, parseCheckFileLine)
	objCh := make(chan VerifyTask, 16)
	go func() {
		if err := src.Run(objCh); err != nil {
			t.Logf("Run returned err: %v", err)
		}
		close(objCh)
	}()

	got := []VerifyTask{}
	for task := range objCh {
		got = append(got, task)
	}
	if len(got) != 3 {
		t.Fatalf("got %d tasks, want 3 (malformed line skipped): %+v", len(got), got)
	}
	if got[0].Key != "reg1" || got[0].IsMultipart {
		t.Errorf("task0 = %+v, want regular reg1", got[0])
	}
	if got[1].Key != "mp1" || !got[1].IsMultipart || len(got[1].Offsets) != 2 {
		t.Errorf("task1 = %+v, want multipart mp1 with 2 offsets", got[1])
	}
	if got[2].Key != "reg2" || got[2].IsMultipart {
		t.Errorf("task2 = %+v, want regular reg2", got[2])
	}
	if got := stats.Snapshot().ReadLines; got != 4 {
		t.Errorf("ReadLines=%d want 4 (all lines read, malformed included)", got)
	}
	if got := stats.Snapshot().ParseFailed; got != 1 {
		t.Errorf("ParseFailed=%d want 1", got)
	}
	// A file source performs no S3 LIST — it must not bump the listed
	// counters (the summary reports read instead of list_all).
	snap := stats.Snapshot()
	if snap.ListedMp != 0 || snap.ListedObjects != 0 {
		t.Errorf("ListedMp=%d ListedObjects=%d, want 0/0 (file source does not bump listed)", snap.ListedMp, snap.ListedObjects)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("output close: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "parse_failed.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "mybucket\x1fbad\x1f"+md5+"-1\x1f100") {
		t.Errorf("parse_failed.txt = %q, want the malformed line", string(data))
	}
}
