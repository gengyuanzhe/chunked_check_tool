//go:build unix

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// check_file_kill_test.go — the checkpoint of the check-file mode against a
// process that is killed for real.
//
// It does for -check-file and -resume-check what
// TestBackupRunSurvivesKillAndResumesToEnd does for the backup mode, with the
// same fake S3, the same list of 60 rows and the same hold on row 31: a
// check-file run is SIGKILLed with the GET of row 31 still open, then
// resumed with -resume-check into the same result directory.

func writeCheckKillConfig(t *testing.T, path, endpoint, outDir string) {
	t.Helper()
	cfg := fmt.Sprintf(`endpoints:
  - %s
scheme: http
ak: t
sk: t
list_concurrency: 2
check_concurrency: 2
output_dir: %s
output_dir_timestamp: false
check_checkpoint_interval_sec: 1
progress_interval_sec: 1000000
`, endpoint, outDir)
	if err := os.WriteFile(path, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
}

// TestCheckFileRunSurvivesKillAndResumesToEnd — the tool runs as a real
// process: a -check-file run is SIGKILLed with row 31 of 60 still being read,
// then resumed into the same result directory. The killed run's checkpoint
// names row 30, and every row up to it has its result on disk — the failed
// one, whose object the source bucket does not have, included. The resumed
// run checks the 30 rows after the checkpoint and does not touch the rows
// before it. Together the two runs give every row of the list its verdict.
// Every row names its owner, and both runs write their results under that
// owner, as they do for a row of check_failed.txt.
func TestCheckFileRunSurvivesKillAndResumesToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills a real process; run without -short")
	}
	work := t.TempDir()
	outDir := filepath.Join(work, "out")
	f := newBackupKillS3(t)
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeCheckKillConfig(t, cfgPath, f.host(), outDir)

	// A check-file row names the object, its ETag and its owner; every object
	// of the fake is clean.
	const owner = "owner-a"
	result := func(n int) string { return "srcbucket\x1f" + backupKillKey(n) + "\x1f" + f.etag }
	row := func(n int) string { return result(n) + "\x1f" + owner }
	var list strings.Builder
	for n := 1; n <= backupKillRows; n++ {
		list.WriteString(row(n))
		list.WriteByte('\n')
	}
	input := filepath.Join(work, "list.txt")
	if err := os.WriteFile(input, []byte(list.String()), 0644); err != nil {
		t.Fatal(err)
	}
	okObjects := filepath.Join(outDir, owner, "ok_objects.txt")
	checked := func(n int) bool { return fileHasLine(t, okObjects, result(n)) }

	// 1. A fresh check-file run, killed once its checkpoint has passed row 30
	// while the GET of row 31 is still held.
	const done = backupKillHeldRow - 1 // the row the checkpoint has reached when the kill lands
	// Every checkpoint written says so in the log, naming its row. The line
	// comes after the file, so waiting for it waits for both.
	checkpointLine := "check: checkpoint " + filepath.Join(outDir, checkRunFiles.checkpoint) + ": row "
	f.setHold(true)
	first := startBackupRound(t, work, "first", "-c", cfgPath, "-bkt", "srcbucket", "-check-file", input)
	waitUntil(t, first, "the fake to hold row 31 and the checkpoint line for row 30", func() bool {
		return heldAndCheckpointed(t, f, first, checkpointLine, done)
	})
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill the first run: %v", err)
	}
	<-first.done
	if ws, ok := first.state.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Errorf("the first run ended with %s; want death by SIGKILL", first.exitDescription())
	}
	if strings.Contains(first.output(), "=== summary ===") {
		t.Errorf("the first run printed a summary although it was killed:\n%s", first.output())
	}

	// What the killed run left behind. The list is whole, and every row up to
	// the checkpoint has its result on disk: the failed row too, a result
	// still in memory here would be lost without a trace.
	assertFileContent(t, outDir, checkRunFiles.list, list.String())
	assertFileContent(t, outDir, checkRunFiles.checkpoint, "30\n")
	for n := 1; n <= done; n++ {
		if n != backupKillMissingRow && !checked(n) {
			t.Errorf("ok_objects.txt has no line for row %d, which the checkpoint says is over", n)
		}
	}
	// The failure row is the input row, the owner it named included.
	if !fileHasLine(t, filepath.Join(outDir, "check_failed.txt"), row(backupKillMissingRow)) {
		t.Errorf("check_failed.txt has no line for row %d, which the checkpoint says is over", backupKillMissingRow)
	}

	// 2. The resumed run: the rows after the checkpoint, into the same
	// directory, to the end.
	f.setHold(false)
	second := startBackupRound(t, work, "second", "-c", cfgPath, "-bkt", "srcbucket", "-resume-check", outDir)
	waitExit(t, second)
	if second.waitErr != nil {
		t.Fatalf("the resumed run ended with %s. Its output:\n%s", second.exitDescription(), second.output())
	}
	if out := second.output(); !strings.Contains(out, "read: 30") || !strings.Contains(out, "ok_obj: 30") {
		t.Errorf("the resumed run's output lacks read: 30 and ok_obj: 30:\n%s", out)
	}

	// Every row of the list has its verdict: all but row 29 in the two runs'
	// ok_objects.txt (they share the directory), row 29 in check_failed.txt.
	// No row is recorded as ok although its object is missing.
	for n := 1; n <= backupKillRows; n++ {
		if want := n != backupKillMissingRow; checked(n) != want {
			t.Errorf("row %d is in ok_objects.txt: %v; want %v", n, checked(n), want)
		}
	}
	// Nothing went under _unknown: every row named its owner.
	if _, err := os.Stat(filepath.Join(outDir, "_unknown")); !os.IsNotExist(err) {
		t.Errorf("_unknown exists (err=%v); want none, every row named its owner", err)
	}
	// The rows up to the checkpoint were each read once, by the killed run,
	// and not again. Row 31 was asked for by the killed run and once more by
	// the resumed one. Every row after the checkpoint was reached by the
	// killed run's other worker or not — it kept working while its colleague
	// was held — and the resumed run reads each of them anyway.
	downloads := f.downloads()
	for n := 1; n <= backupKillRows; n++ {
		lo, hi := 1, 1
		switch {
		case n == backupKillMissingRow:
			lo, hi = 0, 0 // its HEAD is a 404: there is nothing to read
		case n == backupKillHeldRow:
			lo, hi = 2, 2
		case n > done:
			lo, hi = 1, 2
		}
		if got := downloads[backupKillKey(n)]; got < lo || got > hi {
			t.Errorf("%s was read %d times; want between %d and %d", backupKillKey(n), got, lo, hi)
		}
	}

	// The directory now describes the resumed run: its list and its last
	// checkpoint. No temporary file is left behind.
	var resumed strings.Builder
	for n := backupKillHeldRow; n <= backupKillRows; n++ {
		resumed.WriteString(row(n))
		resumed.WriteByte('\n')
	}
	assertFileContent(t, outDir, checkRunFiles.list, resumed.String())
	assertFileContent(t, outDir, checkRunFiles.checkpoint, "30\n")
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("%s is left behind; a finished run leaves no temporary file", e.Name())
		}
	}
}
