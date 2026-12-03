package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// backupRetryRun is what one run of scripts/backup-retry.sh left behind.
type backupRetryRun struct {
	code   int // the script's exit code
	stderr string
	retry  string // the path the script was told to write the retry input to
}

// runBackupRetryScript runs scripts/backup-retry.sh — the tool that turns a
// killed -backup-file run into a retry input — on a run directory the test
// prepared, with input as the original input file. It runs the real script:
// bash, sort, join and awk.
func runBackupRetryScript(t *testing.T, runDir, input string) backupRetryRun {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the script needs bash and the Unix tools")
	}
	inPath := filepath.Join(t.TempDir(), "input.txt")
	if err := os.WriteFile(inPath, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}
	retryPath := filepath.Join(t.TempDir(), "retry.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join("scripts", "backup-retry.sh"), runDir, inPath, retryPath)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return backupRetryRun{code: 0, stderr: stderr.String(), retry: retryPath}
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("run the script: %v", err)
	}
	return backupRetryRun{code: exitErr.ExitCode(), stderr: stderr.String(), retry: retryPath}
}

func TestBackupRetryScript(t *testing.T) {
	// Five input rows: four regular objects and one multipart object (its
	// row carries the part offsets).
	rows := []string{
		"bkt" + rowSep + "a" + rowSep + "etag-a",
		"bkt" + rowSep + "b" + rowSep + "etag-b",
		"bkt" + rowSep + "c" + rowSep + "etag-c-2" + rowSep + "0" + rowSep + "5242880",
		"bkt" + rowSep + "d" + rowSep + "etag-d",
		"bkt" + rowSep + "e" + rowSep + "etag-e",
	}
	input := strings.Join(rows, "\n") + "\n"

	t.Run("refuses a run directory that has no backup_ok.txt", func(t *testing.T) {
		// A -backup-file run creates backup_ok.txt before it touches the
		// first object, so a run directory without it is the wrong directory,
		// or a run that stopped before creating its files.
		run := runBackupRetryScript(t, t.TempDir(), input)
		if run.code == 0 {
			t.Errorf("exit code is 0, want a failure")
		}
		if !strings.Contains(run.stderr, "backup_ok.txt") {
			t.Errorf("stderr does not say which file is missing:\n%s", run.stderr)
		}
		if _, err := os.Stat(run.retry); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("a retry input was written although the run directory has no backup_ok.txt")
		}
	})

	for _, tc := range []struct {
		name      string
		backupOk  string // what the killed run put in backup_ok.txt
		wantRetry string
	}{
		{
			name:      "keeps the rows that are not in backup_ok.txt",
			backupOk:  rows[0] + "\n" + rows[1] + "\n",
			wantRetry: rows[2] + "\n" + rows[3] + "\n" + rows[4] + "\n",
		},
		{
			// The kill can stop the writer in the middle of a row, which then
			// has no trailing newline. That row is not trusted: its object is
			// backed up once more.
			name:      "does not count a last row that was cut off",
			backupOk:  rows[0] + "\n" + "bkt" + rowSep + "b" + rowSep + "eta",
			wantRetry: rows[1] + "\n" + rows[2] + "\n" + rows[3] + "\n" + rows[4] + "\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runDir := t.TempDir()
			write := func(name, content string) {
				if err := os.WriteFile(filepath.Join(runDir, name), []byte(content), 0644); err != nil {
					t.Fatal(err)
				}
			}
			write("backup_ok.txt", tc.backupOk)
			// A failed row is not done either: it stays in the retry input.
			write("backup_failed.txt", rows[2]+"\n")

			run := runBackupRetryScript(t, runDir, input)
			if run.code != 0 {
				t.Fatalf("the script exited %d:\n%s", run.code, run.stderr)
			}
			got, err := os.ReadFile(run.retry)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.wantRetry {
				t.Errorf("retry input:\n got %q\nwant %q", got, tc.wantRetry)
			}
		})
	}
}
