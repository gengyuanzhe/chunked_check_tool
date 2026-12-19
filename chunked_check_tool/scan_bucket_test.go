package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestScanBucketReturnsItsSummaryNumbers — scanBucket hands back the
// numbers of the scan it ran, the same ones it prints in its summary. A
// scan run that processes several buckets writes them into the run's
// own log.
func TestScanBucketReturnsItsSummaryNumbers(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{"top": "top body"}, "a/")
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.objs["top"], f.objs["a/x"] = "top body", "x body"
	var buf bytes.Buffer
	snap, err := scanBucket(listingConfig(f, t.TempDir()), "srcbucket", "", "", "", &buf, true)
	if err != nil {
		t.Fatalf("scanBucket: %v", err)
	}
	for _, want := range []string{"list_all: 2 (list_obj: 2 list_mp: 0)", "ok_obj: 2 corrupt_obj: 0"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("the summary does not say %q:\n%s", want, buf.String())
		}
	}
	if snap.ListedAll != 2 || snap.ListedObjects != 2 || snap.OkObjects != 2 || snap.CorruptedObjects != 0 {
		t.Errorf("the returned numbers are %+v, want list_all 2 and ok_obj 2", snap)
	}
	if snap.TotalSec <= 0 {
		t.Errorf("TotalSec = %v, want the time the scan took", snap.TotalSec)
	}
}

// TestScanBucketReturnsNoNumbersWhenItCannotStart — a scan that stops
// before it starts (here at the startup check) returns its error and no
// numbers: nothing of the bucket was counted.
func TestScanBucketReturnsNoNumbersWhenItCannotStart(t *testing.T) {
	cfg := &Config{
		Endpoints: []string{"127.0.0.1:1"}, Scheme: "http", AK: "t", SK: "t",
		OutputDir: t.TempDir(), ListConcurrency: 1, CheckConcurrency: 1,
		IsCheck: true, MultipartCheckMode: MultipartCheckModeOff,
	}
	var buf bytes.Buffer
	snap, err := scanBucket(cfg, "srcbucket", "", "", "", &buf, true)
	if err == nil {
		t.Fatal("scanBucket returned no error although nothing listens on the endpoint")
	}
	if snap != (StatsSnapshot{}) {
		t.Errorf("the returned numbers are %+v, want none", snap)
	}
}

// TestCheckFileBucketReturnsItsSummaryNumbers — the recheck of a bucket
// hands back the numbers of the recheck, the ones in its summary.
func TestCheckFileBucketReturnsItsSummaryNumbers(t *testing.T) {
	f := newFakeBackupS3Server(t)
	f.objects["regclean"] = fakeBackupObject{ETag: md5Hex([]byte("clean")), Content: []byte("clean")}
	f.objects["regcorrupt"] = fakeBackupObject{ETag: md5Hex([]byte(corruptBody)), Content: []byte(corruptBody)}
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir,
		IsCheck: true, MultipartCheckMode: MultipartCheckModeOff, CheckConcurrency: 2, ListConcurrency: 2,
	}
	checkPath := filepath.Join(dir, "check.txt")
	content := "srcbucket\x1fregclean\x1f" + md5Hex([]byte("clean")) + "\n" +
		"srcbucket\x1fregcorrupt\x1f" + md5Hex([]byte(corruptBody)) + "\n"
	if err := os.WriteFile(checkPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	snap, err := checkFileBucket(cfg, "srcbucket", checkPath, "", FileInputCheckFile, &buf, true)
	if err != nil {
		t.Fatalf("checkFileBucket: %v", err)
	}
	if want := "ok_obj: 1 corrupt_obj: 1"; !strings.Contains(buf.String(), want) {
		t.Errorf("the summary does not say %q:\n%s", want, buf.String())
	}
	if snap.ReadLines != 2 || snap.OkObjects != 1 || snap.CorruptedObjects != 1 {
		t.Errorf("the returned numbers are %+v, want read 2, ok_obj 1 and corrupt_obj 1", snap)
	}
	if snap.TotalSec <= 0 {
		t.Errorf("TotalSec = %v, want the time the recheck took", snap.TotalSec)
	}
}

// TestSnapshotValuesMatchTheSummary — snapshotValues writes a snapshot's
// numbers as name=value on one line, for the log of a run over several
// buckets. Every number on that line is one the bucket's own summary
// prints, with the same name and the same value.
func TestSnapshotValuesMatchTheSummary(t *testing.T) {
	for _, mode := range []RunMode{ModeListCheck, ModeListOnly, ModeCheckFile} {
		stats := NewStats()
		stats.IncrListedObject()
		stats.IncrListedObject()
		stats.IncrListedMp()
		stats.IncrOkObjects()
		stats.IncrCorruptedObjects()
		stats.IncrOkMp()
		stats.IncrCorruptedMp()
		stats.IncrListFailed()
		stats.IncrCheckFailed()
		stats.IncrMpCheckFailed()
		stats.IncrListParseFailed()
		stats.IncrJournalSnapshotFailed()
		stats.IncrReadLine()
		stats.AddListCall(time.Millisecond)
		stats.AddGetCall(time.Millisecond)
		stats.SetTotalDuration(3 * time.Second)
		var summary bytes.Buffer
		stats.PrintSummary(&summary, mode)
		values := snapshotValues(stats.Snapshot(), mode)
		if values == "" {
			t.Errorf("mode %v: snapshotValues gave nothing", mode)
			continue
		}
		for _, token := range strings.Fields(values) {
			name, value, _ := strings.Cut(token, "=")
			if !strings.Contains(summary.String(), name+": "+value) {
				t.Errorf("mode %v: %s is not a number of the summary:\n%s", mode, token, summary.String())
			}
		}
	}
}
