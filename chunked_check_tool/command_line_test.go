//go:build unix

package main

// command_line_test.go — the tool's flags as a real process sees them. They
// are defined in main, which parses os.Args and exits on a bad command line,
// so nothing inside the test process can reach them: these tests start the
// tool the way journal_kill_test.go does.

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// exclusiveUsage is the usage error for two flags that each name an input or
// a directory.
const exclusiveUsage = "-list-file / -check-file / -backup-file / -backup-dir / -resume-list / -resume-dir / -resume-check / -resume-backup are mutually exclusive"

// TestCommandLineNamesTheRetryAndResumeFlags — the flags come in two shapes.
// The ones that retry a stage's failed work are named after the file each
// takes: -list-file, -check-file and -backup-file. The ones that go on from
// a killed run's checkpoint are -resume-list, for a scan, -resume-check, for
// a check-file run, and -resume-backup; each is given the result directory
// of the run it goes on from. Until 2026-12-03 the list retry was called
// -resume-list and the scan's resume -resume-journal. The old
// -resume-journal must be refused, not ignored: ignored, an old command line
// would start a full scan where the operator meant to go on from the
// checkpoint.
func TestCommandLineNamesTheRetryAndResumeFlags(t *testing.T) {
	work := t.TempDir()
	// Nothing listens on 127.0.0.1:1, so the preflight refuses the endpoint
	// and a run that gets its flags parsed ends there at once, with exit
	// code 1.
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeKillConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "out"), 1000)

	// -list-file names a file; the resume flags name the result directory of
	// the run they go on from.
	for _, tc := range []struct{ flag, arg, setting string }{
		{"-list-file", filepath.Join(work, "list_failed.txt"), "list_file"},
		{"-resume-list", work, "resume_list"},
		{"-resume-check", work, "resume_check"},
	} {
		r := startKillRound(t, work, tc.flag, "-c", cfgPath, "-bkt", "bkt", tc.flag, tc.arg)
		waitExit(t, r)
		out := r.output()
		if code := r.state.ExitCode(); code != 1 {
			t.Errorf("%s: exit code %d, want 1 (the run starts and stops at the preflight). Output:\n%s", tc.flag, code, out)
		}
		for _, want := range []string{"\n    " + tc.setting + ": " + tc.arg + "\n", "run: preflight: endpoint "} {
			if !strings.Contains(out, want) {
				t.Errorf("%s: output missing %q\nfull:\n%s", tc.flag, want, out)
			}
		}
	}

	old := startKillRound(t, work, "resume-journal", "-c", cfgPath, "-bkt", "bkt",
		"-resume-journal", filepath.Join(work, "list_checkpoint.txt"))
	waitExit(t, old)
	if code := old.state.ExitCode(); code != 2 {
		t.Errorf("-resume-journal: exit code %d, want 2 (an unknown flag). Output:\n%s", code, old.output())
	}
	if out := old.output(); !strings.Contains(out, "flag provided but not defined: -resume-journal") || strings.Contains(out, "=== config ===") {
		t.Errorf("-resume-journal: want the unknown-flag error and no config snapshot\nfull:\n%s", out)
	}

	// Two file flags name two inputs; the run does not start.
	both := startKillRound(t, work, "both", "-c", cfgPath, "-bkt", "bkt", "-check-file", "a", "-resume-check", "b")
	waitExit(t, both)
	if code := both.state.ExitCode(); code != 2 {
		t.Errorf("-check-file with -resume-check: exit code %d, want 2 (they are mutually exclusive). Output:\n%s", code, both.output())
	}
	if out := both.output(); !strings.Contains(out, exclusiveUsage) || strings.Contains(out, "=== config ===") {
		t.Errorf("-check-file with -resume-check: want the mutual-exclusion usage and no config snapshot\nfull:\n%s", out)
	}
}

// TestCommandLineUsageListsTheModesInOrder — when the arguments are wrong the
// usage lists the modes in the order of the work (the user's order of
// 2026-12-04): the three that retry a stage's failed work — list, check,
// backup — then the backup run that starts from a scan run's directory, then
// the three that go on from a killed run, in the same order.
func TestCommandLineUsageListsTheModesInOrder(t *testing.T) {
	work := t.TempDir()
	r := startKillRound(t, work, "usage")
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 2 {
		t.Fatalf("exit code %d without -c and -bkt, want 2. Output:\n%s", code, out)
	}
	// Each entry must come after the one before it.
	last := -1
	for _, want := range []string{
		"-c config.yaml [-bkt <bucket>] [-prefix p]",
		"-list-file <path>", "-check-file <path>", "-backup-file <path>",
		"-backup-dir <dir>",
		"-resume-list <dir>", "-resume-dir <dir>", "-resume-check <dir>", "-resume-backup <dir>",
	} {
		i := strings.Index(out[last+1:], want)
		if i < 0 {
			t.Fatalf("the usage has no %s after the entry before it:\n%s", want, out)
		}
		last += 1 + i
	}
}

// TestCommandLineNeedsBktForTheSingleBucketFlags — each of the six flags
// that take a file or the directory of one bucket's run processes one
// bucket, so -bkt has to name it. Without it the run does not start.
func TestCommandLineNeedsBktForTheSingleBucketFlags(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeKillConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "out"), 1000)
	for _, flag := range []string{"-list-file", "-check-file", "-backup-file", "-resume-list", "-resume-check", "-resume-backup"} {
		r := startKillRound(t, work, flag, "-c", cfgPath, flag, filepath.Join(work, "input"))
		waitExit(t, r)
		out := r.output()
		if code := r.state.ExitCode(); code != 2 {
			t.Errorf("%s without -bkt: exit code %d, want 2. Output:\n%s", flag, code, out)
		}
		if !strings.Contains(out, "need -bkt") || strings.Contains(out, "=== config ===") {
			t.Errorf("%s without -bkt: want the usage that asks for -bkt, and no config snapshot. Output:\n%s", flag, out)
		}
	}
}

// TestCommandLineRefusesABucketNotInAccounts — -bkt has to name a bucket
// of the config: its keys come from the account it is listed in.
func TestCommandLineRefusesABucketNotInAccounts(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeKillConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "out"), 1000)
	r := startKillRound(t, work, "bucket", "-c", cfgPath, "-bkt", "elsewhere", "-list-file", filepath.Join(work, "input"))
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 2 {
		t.Errorf("-bkt elsewhere: exit code %d, want 2. Output:\n%s", code, out)
	}
	if !strings.Contains(out, `bucket "elsewhere" is not listed in accounts`) || strings.Contains(out, "=== config ===") {
		t.Errorf("-bkt elsewhere: want the error naming the bucket, and no config snapshot. Output:\n%s", out)
	}
}

// TestCommandLineRefusesResumeDirWithPrefix — the prefix of a run that is
// finished is the one its directory holds; -prefix next to -resume-dir
// would be ignored or silently disagree with it.
func TestCommandLineRefusesResumeDirWithPrefix(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeKillConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "out"), 1000)
	r := startKillRound(t, work, "resume-dir-prefix", "-c", cfgPath, "-resume-dir", work, "-prefix", "p/")
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 2 {
		t.Errorf("-resume-dir with -prefix: exit code %d, want 2. Output:\n%s", code, out)
	}
	if !strings.Contains(out, "-resume-dir cannot be combined with -prefix") || strings.Contains(out, "=== config ===") {
		t.Errorf("-resume-dir with -prefix: want the usage that refuses the two together, and no config snapshot. Output:\n%s", out)
	}
}

// TestCommandLineChecksTheMappingForASingleBucketBackup — -backup-file and
// -resume-backup check the whole backup_buckets before anything is written:
// here ab's backup bucket is cd, one of the accounts' buckets, so the run
// does not start.
func TestCommandLineChecksTheMappingForASingleBucketBackup(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	cfg := fmt.Sprintf(`endpoints:
  - 127.0.0.1:1
scheme: http
accounts:
  - ak: t
    sk: t
    buckets: [ab, cd]
backup_buckets:
  ab: cd
backup_output_dir: %s
`, filepath.Join(work, "out"))
	if err := os.WriteFile(cfgPath, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"-backup-file", "-resume-backup"} {
		r := startKillRound(t, work, flag, "-c", cfgPath, "-bkt", "ab", flag, filepath.Join(work, "input"))
		waitExit(t, r)
		out := r.output()
		if code := r.state.ExitCode(); code != 2 {
			t.Errorf("%s: exit code %d, want 2 (a backup bucket that is a bucket of accounts). Output:\n%s", flag, code, out)
		}
		if !strings.Contains(out, `"cd"`) || !strings.Contains(out, "backup_buckets") || strings.Contains(out, "=== config ===") {
			t.Errorf("%s: want a usage error naming cd and backup_buckets, and no config snapshot. Output:\n%s", flag, out)
		}
	}
}

// writeBackupDirConfig writes a config with the buckets ab and cd in one
// account, each with its backup bucket in backup_buckets. The directory of a
// backup run is outDir, which is left out of the file when withOutputDir is
// false.
func writeBackupDirConfig(t *testing.T, path, endpoint, outDir string, withOutputDir bool) {
	t.Helper()
	backupOutputDir := ""
	if withOutputDir {
		backupOutputDir = "backup_output_dir: " + outDir + "\n"
	}
	cfg := fmt.Sprintf(`endpoints:
  - %s
scheme: http
accounts:
  - ak: t
    sk: t
    buckets: [ab, cd]
backup_buckets:
  ab: ab_backup
  cd: cd_backup
output_dir: %s
output_dir_timestamp: false
%s`, endpoint, filepath.Join(filepath.Dir(path), "scan_out"), backupOutputDir)
	if err := os.WriteFile(path, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
}

// scannedBackupDir makes the directory of a scan run under work whose
// buckets hold one corrupted object each, and returns it.
func scannedBackupDir(t *testing.T, work string, buckets ...string) string {
	t.Helper()
	scanDir := filepath.Join(work, "scan")
	startRun(t, scanDir, "")
	for _, bkt := range buckets {
		scanRows(t, scanDir, bkt, "_unknown", row(bkt, "k1", "one"))
		scanDone(t, scanDir, bkt)
	}
	return scanDir
}

// TestCommandLineAcceptsBackupDirWithoutBkt — -backup-dir starts a backup run
// over every bucket of the config from the directory of a scan run; -bkt is
// not needed. The run starts, saying so on the terminal, and stops at the
// check of its first bucket: nothing listens on the endpoint.
func TestCommandLineAcceptsBackupDirWithoutBkt(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	backupDir := filepath.Join(work, "backup")
	writeBackupDirConfig(t, cfgPath, "127.0.0.1:1", backupDir, true)
	scanDir := scannedBackupDir(t, work, "ab")

	r := startKillRound(t, work, "backup-dir", "-c", cfgPath, "-backup-dir", scanDir)
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 1 {
		t.Errorf("-backup-dir: exit code %d, want 1 (the run starts and stops at the check of the first bucket). Output:\n%s", code, out)
	}
	for _, want := range []string{"=== backup accounts ===", "run=new dir=" + backupDir + " ", "preflight: endpoint "} {
		if !strings.Contains(out, want) {
			t.Errorf("-backup-dir: output missing %q\nfull:\n%s", want, out)
		}
	}
}

// TestCommandLineBacksUpOnlyBktWithBackupDir — with -bkt, -backup-dir backs
// up that bucket only: the run starts with it, not with the first bucket of
// the config.
func TestCommandLineBacksUpOnlyBktWithBackupDir(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeBackupDirConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "backup"), true)
	scanDir := scannedBackupDir(t, work, "ab", "cd")

	r := startKillRound(t, work, "bkt-backup-dir", "-c", cfgPath, "-bkt", "cd", "-backup-dir", scanDir)
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 1 {
		t.Errorf("-bkt cd -backup-dir: exit code %d, want 1 (the run starts and stops at the check of cd). Output:\n%s", code, out)
	}
	if !strings.Contains(out, "run=new dir=") || !strings.Contains(out, "bucket=cd start") || strings.Contains(out, "bucket=ab start") {
		t.Errorf("-bkt cd -backup-dir: want a run that starts with cd and never with ab. Output:\n%s", out)
	}
}

// TestCommandLineRefusesBackupDirNextToAnotherInput — -backup-dir names a
// directory of its own, like the other file flags: next to another of them,
// or next to -prefix, the run does not start.
func TestCommandLineRefusesBackupDirNextToAnotherInput(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeBackupDirConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "backup"), true)
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"backup-file", []string{"-backup-dir", "X", "-backup-file", "Y"}, exclusiveUsage},
		{"resume-dir", []string{"-backup-dir", "X", "-resume-dir", "Y"}, exclusiveUsage},
		{"prefix", []string{"-backup-dir", "X", "-prefix", "p"}, "-backup-dir cannot be combined with -prefix"},
	} {
		r := startKillRound(t, work, tc.name, append([]string{"-c", cfgPath}, tc.args...)...)
		waitExit(t, r)
		out := r.output()
		if code := r.state.ExitCode(); code != 2 {
			t.Errorf("%v: exit code %d, want 2. Output:\n%s", tc.args, code, out)
		}
		if !strings.Contains(out, tc.want) || strings.Contains(out, "=== backup accounts ===") {
			t.Errorf("%v: want the usage error %q and no backup run. Output:\n%s", tc.args, tc.want, out)
		}
	}
}

// TestCommandLineNeedsBackupOutputDirForBackupDir — a backup run has to have
// somewhere to write, like a backup of one bucket on its own: without
// backup_output_dir in the config the run does not start.
func TestCommandLineNeedsBackupOutputDirForBackupDir(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeBackupDirConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "backup"), false)
	scanDir := scannedBackupDir(t, work, "ab")

	r := startKillRound(t, work, "backup-dir", "-c", cfgPath, "-backup-dir", scanDir)
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 2 {
		t.Errorf("-backup-dir without backup_output_dir: exit code %d, want 2. Output:\n%s", code, out)
	}
	if !strings.Contains(out, "usage: -backup-file / -backup-dir / -resume-backup require -c config with backup_output_dir=<path>") || strings.Contains(out, "=== backup accounts ===") {
		t.Errorf("-backup-dir without backup_output_dir: want the usage error naming backup_output_dir and no backup run. Output:\n%s", out)
	}
}

// TestCommandLineNamesTheBucketWithoutABackupBucket — a backup of one bucket
// on its own needs a backup bucket for -bkt's bucket in backup_buckets. Here
// ef has none: the run does not start, and the usage error names the bucket.
func TestCommandLineNamesTheBucketWithoutABackupBucket(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	cfg := fmt.Sprintf(`endpoints:
  - 127.0.0.1:1
scheme: http
accounts:
  - ak: t
    sk: t
    buckets: [ab, cd, ef]
backup_buckets:
  ab: ab_backup
  cd: cd_backup
backup_output_dir: %s
output_dir_timestamp: false
`, filepath.Join(work, "out"))
	if err := os.WriteFile(cfgPath, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
	r := startKillRound(t, work, "no-backup-bucket", "-c", cfgPath, "-bkt", "ef", "-backup-file", filepath.Join(work, "input"))
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 2 {
		t.Errorf("-bkt ef -backup-file: exit code %d, want 2 (ef has no backup bucket). Output:\n%s", code, out)
	}
	if !strings.Contains(out, `bucket "ef"`) || !strings.Contains(out, "backup_buckets") || strings.Contains(out, "=== config ===") {
		t.Errorf("-bkt ef -backup-file: want a usage error naming ef and backup_buckets, and no config snapshot. Output:\n%s", out)
	}
}

// TestCommandLineResumeDirFinishesABackupRun — -resume-dir given the
// directory of a backup run finishes that run, not a scan run's. The
// execution skips ab and cd, whose lists are empty, and goes on with ef,
// whose list has a row; it stops at the check of ef: nothing listens on the
// endpoint.
func TestCommandLineResumeDirFinishesABackupRun(t *testing.T) {
	work := t.TempDir()
	cfgPath := filepath.Join(work, "cfg.yaml")
	cfg := fmt.Sprintf(`endpoints:
  - 127.0.0.1:1
scheme: http
accounts:
  - ak: t
    sk: t
    buckets: [ab, cd, ef]
backup_buckets:
  ab: ab_backup
  cd: cd_backup
  ef: ef_backup
`)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(work, "backup")
	startBackupRun(t, dir, filepath.Join(work, "scan"))
	backupDone(t, dir, "ab", "")
	backupDone(t, dir, "cd", "")
	put(t, filepath.Join(dir, "ef", backupListName), row("ef", "k1", "one"))

	r := startKillRound(t, work, "resume-dir-backup", "-c", cfgPath, "-resume-dir", dir)
	waitExit(t, r)
	out := r.output()
	if code := r.state.ExitCode(); code != 1 {
		t.Errorf("-resume-dir on a backup run: exit code %d, want 1 (the run starts and stops at the check of ef). Output:\n%s", code, out)
	}
	for _, want := range []string{
		"=== backup accounts ===", "run=resume dir=" + dir + " ",
		"bucket=ab skipped", "bucket=ef backup: go on from row 1", "preflight: endpoint ",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("-resume-dir on a backup run: output missing %q\nfull:\n%s", want, out)
		}
	}
}
