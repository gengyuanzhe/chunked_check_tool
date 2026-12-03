//go:build unix

package main

// command_line_test.go — the tool's flags as a real process sees them. They
// are defined in main, which parses os.Args and exits on a bad command line,
// so nothing inside the test process can reach them: these tests start the
// tool the way journal_kill_test.go does.

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestCommandLineNamesTheListRetryFlagListFile — the flags that retry a
// stage's failed work are named after the stage: -list-file takes a prior
// run's list_failed.txt, beside -check-file and -backup-file. The flag was
// -resume-list until 2026-12-03. The old name must be refused, not ignored:
// ignored, an old command line would start a full scan of the bucket where
// the operator meant to list only the failed pages again.
func TestCommandLineNamesTheListRetryFlagListFile(t *testing.T) {
	work := t.TempDir()
	// Nothing listens on 127.0.0.1:1, so the preflight refuses the endpoint
	// and a run that gets its flags parsed ends there at once, with exit
	// code 1.
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeKillConfig(t, cfgPath, "127.0.0.1:1", filepath.Join(work, "out"), 1000)
	listFile := filepath.Join(work, "list_failed.txt")

	asListFile := startKillRound(t, work, "list-file", "-c", cfgPath, "-bkt", "bkt", "-list-file", listFile)
	waitExit(t, asListFile)
	if code := asListFile.state.ExitCode(); code != 1 {
		t.Errorf("-list-file: exit code %d, want 1 (the run starts and stops at the preflight). Output:\n%s", code, asListFile.output())
	}
	for _, want := range []string{"\n    list_file: " + listFile + "\n", "run: preflight: endpoint "} {
		if !strings.Contains(asListFile.output(), want) {
			t.Errorf("-list-file: output missing %q\nfull:\n%s", want, asListFile.output())
		}
	}

	asResumeList := startKillRound(t, work, "resume-list", "-c", cfgPath, "-bkt", "bkt", "-resume-list", listFile)
	waitExit(t, asResumeList)
	if code := asResumeList.state.ExitCode(); code != 2 {
		t.Errorf("-resume-list: exit code %d, want 2 (an unknown flag). Output:\n%s", code, asResumeList.output())
	}
	if out := asResumeList.output(); !strings.Contains(out, "flag provided but not defined: -resume-list") || strings.Contains(out, "=== config ===") {
		t.Errorf("-resume-list: want the unknown-flag error and no config snapshot\nfull:\n%s", out)
	}
}
