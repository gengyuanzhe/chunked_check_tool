package main

import (
	"strings"
	"testing"
	"time"
)

func TestStatsIncrAndSnapshot(t *testing.T) {
	s := NewStats()
	s.IncrListedObject()
	s.IncrListedObject()
	s.IncrListedMp()
	s.IncrListedMp()
	s.IncrListedMp()
	s.IncrOkObjects()
	s.IncrOkMp()
	s.IncrCorruptedObjects()
	s.IncrCorruptedMp()
	s.IncrListFailed()
	s.IncrCheckFailed()
	s.IncrMpCheckFailed()
	s.AddListCall(2 * time.Millisecond)
	s.AddListCall(4 * time.Millisecond)
	s.AddGetCall(10 * time.Millisecond)
	s.AddGetCall(20 * time.Millisecond)
	s.SetTotalDuration(15 * time.Second)

	snap := s.Snapshot()
	if snap.ListedObjects != 2 {
		t.Errorf("list_obj=%d want 2", snap.ListedObjects)
	}
	if snap.ListedMp != 3 {
		t.Errorf("list_mp=%d want 3", snap.ListedMp)
	}
	if snap.ListedAll != 5 {
		t.Errorf("list_all=%d want 5 (list_obj+list_mp)", snap.ListedAll)
	}
	if snap.OkObjects != 1 || snap.CorruptedObjects != 1 || snap.ListFailed != 1 || snap.CheckFailed != 1 {
		t.Errorf("counts wrong: %+v", snap)
	}
	if snap.CorruptedMp != 1 {
		t.Errorf("corrupt_mp=%d want 1", snap.CorruptedMp)
	}
	if snap.OkMp != 1 {
		t.Errorf("ok_mp=%d want 1", snap.OkMp)
	}
	if snap.MpCheckFailed != 1 {
		t.Errorf("mp_check_failed=%d want 1", snap.MpCheckFailed)
	}
	if snap.ListCalls != 2 {
		t.Errorf("listcalls=%d want 2", snap.ListCalls)
	}
	// LIST latency is kept for the current period only.
	if snap.ListLatencyAvgMs != 3 || snap.ListLatencyMaxMs != 4 {
		t.Errorf("in-period list latency = avg %v max %v, want 3 / 4", snap.ListLatencyAvgMs, snap.ListLatencyMaxMs)
	}
	if snap.GetCalls != 2 {
		t.Errorf("getcalls=%d want 2", snap.GetCalls)
	}
	// GET latency is kept for the current period only, as is LIST's.
	if snap.GetLatencyAvgMs != 15 || snap.GetLatencyMaxMs != 20 {
		t.Errorf("in-period get latency = avg %v max %v, want 15 / 20", snap.GetLatencyAvgMs, snap.GetLatencyMaxMs)
	}
}

// TestSummaryOpensWithTheTime — the summary opens with the time it was
// printed, like a progress line: run.log is appended to across runs, and
// the time says which run each summary belongs to. The lines after it are
// the same moment.
func TestSummaryOpensWithTheTime(t *testing.T) {
	for i, mode := range []RunMode{ModeListCheck, ModeListOnly, ModeCheckFile, ModeBackup} {
		var buf strings.Builder
		before := time.Now()
		NewStats().PrintSummary(&buf, mode)
		after := time.Now()
		line, _, _ := strings.Cut(buf.String(), "\n")
		if rest := requireLogTime(t, line, before, after); rest != "=== summary ===" {
			t.Errorf("mode %d: first line = %q, want the time followed by === summary ===", i, line)
		}
	}
}

func TestStatsPrintSummaryCheckMode(t *testing.T) {
	s := NewStats()
	s.IncrListedObject()
	s.IncrListedObject()
	s.IncrListedMp()
	s.IncrOkObjects()
	s.IncrCorruptedObjects()
	s.IncrOkMp()
	s.IncrCorruptedMp()
	s.IncrListFailed()
	s.IncrCheckFailed()
	s.IncrMpCheckFailed()
	s.AddListCall(2 * time.Millisecond)
	s.AddGetCall(10 * time.Millisecond)
	s.SetTotalDuration(15 * time.Second)
	var buf strings.Builder
	s.PrintSummary(&buf, ModeListCheck)
	out := buf.String()
	for _, want := range []string{
		"=== summary ===",
		"list_all: 3",
		"list_obj: 2",
		"list_mp: 1",
		"ok_obj: 1",
		"corrupt_obj: 1",
		"ok_mp: 1",
		"corrupt_mp: 1",
		"list_failed: 1",
		"check_failed: 1",
		"mp_check_failed: 1",
		// How many requests were made, and nothing else about them.
		"\nlist_calls: 1\n",
		"\nget_calls: 1\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("summary missing %q\nfull:\n%s", want, out)
		}
	}
	// A whole-run latency says nothing about how the storage behaves now
	// (an early spike is diluted until it disappears), so the scan modes
	// record none: no whole-run average, no time spent in total.
	for _, notWant := range []string{"avg_latency_ms:", "list_total_sec:", "get_total_sec:"} {
		if strings.Contains(out, notWant) {
			t.Errorf("scan summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
}

func TestStatsPrintSummaryListOnlyMode(t *testing.T) {
	s := NewStats()
	s.IncrListedObject()
	s.IncrListedMp()
	s.IncrListFailed()
	s.AddListCall(2 * time.Millisecond)
	s.SetTotalDuration(2 * time.Second)
	var buf strings.Builder
	s.PrintSummary(&buf, ModeListOnly)
	out := buf.String()
	for _, want := range []string{
		"=== summary ===",
		"list_all: 2",
		"list_obj: 1",
		"list_mp: 1",
		"list_failed: 1",
		"\nlist_calls: 1\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("list-only summary missing %q\nfull:\n%s", want, out)
		}
	}
	for _, notWant := range []string{
		"ok_obj:",
		"corrupt_obj:",
		"ok_mp:",
		"corrupt_mp:",
		"check_failed:",
		"mp_check_failed:",
		"get_calls:",
		// List-only records no whole-run latency either.
		"avg_latency_ms:",
		"list_total_sec:",
	} {
		if strings.Contains(out, notWant) {
			t.Errorf("list-only summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
}

// TestStatsJournalSnapshotFailed — the counter behind journal_snapshot_failed:
// zero on a new Stats, then one per failed snapshot.
func TestStatsJournalSnapshotFailed(t *testing.T) {
	s := NewStats()
	if got := s.Snapshot().JournalSnapshotFailed; got != 0 {
		t.Errorf("journal_snapshot_failed = %d on a new Stats, want 0", got)
	}
	s.IncrJournalSnapshotFailed()
	s.IncrJournalSnapshotFailed()
	if got := s.Snapshot().JournalSnapshotFailed; got != 2 {
		t.Errorf("journal_snapshot_failed = %d after two failed snapshots, want 2", got)
	}
}

// TestStatsPrintSummaryJournalSnapshotFailed — the two bucket modes write
// journal snapshots and their summary says how many failed, 0 included: the
// summary is where a finished run is judged, and a failed snapshot is
// otherwise only a line in run.log. The file-input modes write no snapshots
// and print nothing about them.
func TestStatsPrintSummaryJournalSnapshotFailed(t *testing.T) {
	s := NewStats()
	s.IncrJournalSnapshotFailed()
	s.IncrJournalSnapshotFailed()
	s.IncrJournalSnapshotFailed()
	for _, mode := range []RunMode{ModeListCheck, ModeListOnly} {
		var buf strings.Builder
		s.PrintSummary(&buf, mode)
		if !strings.Contains(buf.String(), "\njournal_snapshot_failed: 3\n") {
			t.Errorf("mode %d: summary has no journal_snapshot_failed: 3 line\nfull:\n%s", mode, buf.String())
		}
	}
	for _, mode := range []RunMode{ModeCheckFile, ModeBackup} {
		var buf strings.Builder
		s.PrintSummary(&buf, mode)
		if strings.Contains(buf.String(), "journal_snapshot_failed") {
			t.Errorf("mode %d: summary mentions journal snapshots, but this mode writes none\nfull:\n%s", mode, buf.String())
		}
	}
	var buf strings.Builder
	NewStats().PrintSummary(&buf, ModeListCheck)
	if !strings.Contains(buf.String(), "\njournal_snapshot_failed: 0\n") {
		t.Errorf("summary of a run without a failed snapshot has no journal_snapshot_failed: 0 line\nfull:\n%s", buf.String())
	}
}

func TestStatsPrintSummaryCheckFileMode(t *testing.T) {
	s := NewStats()
	for i := 0; i < 4; i++ {
		s.IncrReadLine()
	}
	s.IncrOkObjects()
	s.IncrCorruptedObjects()
	s.IncrOkMp()
	s.IncrOkMp()
	s.IncrCorruptedMp()
	s.IncrMpCheckFailed()
	s.IncrCheckFailed()
	s.IncrParseFailed()
	s.IncrListFailed()
	s.AddGetCall(10 * time.Millisecond)
	s.SetTotalDuration(20 * time.Second)
	var buf strings.Builder
	s.PrintSummary(&buf, ModeCheckFile)
	out := buf.String()
	for _, want := range []string{
		"=== summary ===",
		"read: 4 total_sec: 20.00",
		"list_failed: 1",
		// How many GETs were made, and nothing about how long they took:
		// no whole-run latency in the file-input modes either.
		"\nget_calls: 1\n",
		"ok_obj: 1 corrupt_obj: 1 ok_mp: 2 corrupt_mp: 1 check_failed: 1 mp_check_failed: 1",
		"parse_failed: 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("check-file summary missing %q\nfull:\n%s", want, out)
		}
	}
	for _, notWant := range []string{"avg_latency_ms:", "get_total_sec:"} {
		if strings.Contains(out, notWant) {
			t.Errorf("check-file summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
	// No S3 LIST happens in check-file mode — list_* lines are all-zero
	// noise. (ok_obj:/corrupt_obj: are check outcomes, not list_*.)
	for _, notWant := range []string{"list_all:", "list_obj:", "list_mp:", "list_calls:", "backup_ok:"} {
		if strings.Contains(out, notWant) {
			t.Errorf("check-file summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
}

func TestStatsBackupCounters(t *testing.T) {
	s := NewStats()
	s.IncrBackupOk()
	s.IncrBackupOk()
	s.IncrBackupFailed()
	s.IncrBackupMismatch()
	snap := s.Snapshot()
	if snap.BackupOk != 2 || snap.BackupFailed != 1 || snap.BackupMismatch != 1 {
		t.Errorf("backup counters = %+v", snap)
	}
}

func TestStatsPrintSummaryBackupMode(t *testing.T) {
	s := NewStats()
	for i := 0; i < 5; i++ {
		s.IncrReadLine()
	}
	s.IncrBackupOk()
	s.IncrBackupFailed()
	s.IncrBackupMismatch()
	s.AddGetCall(5 * time.Millisecond)
	s.SetTotalDuration(3 * time.Second)
	var buf strings.Builder
	s.PrintSummary(&buf, ModeBackup)
	out := buf.String()
	if !strings.Contains(out, "read: 5 total_sec: 3.00") {
		t.Errorf("backup summary missing read line\nfull:\n%s", out)
	}
	if !strings.Contains(out, "backup_ok: 1 backup_failed: 1 backup_mismatch: 1") {
		t.Errorf("backup summary line missing\nfull:\n%s", out)
	}
	// get_calls stays (HEAD + relay downloads go through the S3 client).
	if !strings.Contains(out, "get_calls: 1") {
		t.Errorf("backup summary missing get_calls\nfull:\n%s", out)
	}
	// No whole-run latency here either.
	for _, notWant := range []string{"avg_latency_ms:", "get_total_sec:"} {
		if strings.Contains(out, notWant) {
			t.Errorf("backup summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
	// Check-mode counters are not bumped in backup mode — don't print them.
	for _, notWant := range []string{"ok_obj:", "corrupt_obj:", "ok_mp:", "corrupt_mp:", "mp_check_failed:"} {
		if strings.Contains(out, notWant) {
			t.Errorf("backup summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
	// check_failed appears only in the list_failed form on line 1? No —
	// check_failed: must be absent too.
	if strings.Contains(out, "check_failed:") {
		t.Errorf("backup summary should not contain check_failed\nfull:\n%s", out)
	}
	// No S3 LIST happens in backup mode — list_* lines are all-zero noise.
	for _, notWant := range []string{"list_all:", "list_obj:", "list_calls:"} {
		if strings.Contains(out, notWant) {
			t.Errorf("backup summary should not contain %q\nfull:\n%s", notWant, out)
		}
	}
}
