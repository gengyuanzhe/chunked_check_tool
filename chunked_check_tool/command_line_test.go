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
	if out := both.output(); !strings.Contains(out, "-check-file / -resume-check / -backup-file / -resume-backup / -list-file / -resume-list are mutually exclusive") || strings.Contains(out, "=== config ===") {
		t.Errorf("-check-file with -resume-check: want the mutual-exclusion usage and no config snapshot\nfull:\n%s", out)
	}
}
