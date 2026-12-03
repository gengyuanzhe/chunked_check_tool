package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestRowTrackerAdvancesOnlyPastHandledRows(t *testing.T) {
	rows := newRowTracker()
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d before any row is handled; want 0", got)
	}
	rows.handled(2) // finished before row 1
	rows.handled(3)
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d with row 1 not handled; want 0", got)
	}
	rows.handled(1)
	if got := rows.safeRow(); got != 3 {
		t.Fatalf("safe row = %d once rows 1, 2 and 3 are handled; want 3", got)
	}
}

// TestRowTrackerConcurrentHandled — the workers report their rows from
// their own goroutines. Once every row is reported, whatever the order,
// the safe row is the last row.
func TestRowTrackerConcurrentHandled(t *testing.T) {
	const last = 4000
	const workers = 8
	rows := newRowTracker()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			// Each worker takes every workers-th row, so the reports
			// interleave and arrive out of order.
			for row := int64(w + 1); row <= last; row += workers {
				rows.handled(row)
				if got := rows.safeRow(); got < 0 || got > last {
					panic(fmt.Sprintf("safe row %d outside 0..%d", got, last))
				}
			}
		}(w)
	}
	wg.Wait()
	if got := rows.safeRow(); got != last {
		t.Fatalf("safe row = %d once every row is handled; want %d", got, last)
	}
}

// flushSpy stands in for the output of a run: it counts how often it is
// asked to flush and notes what the checkpoint said at that moment, and it
// can fail the way a full disk would.
type flushSpy struct {
	dir        string
	flushes    int
	rowAtFlush int64
	err        error
}

func (s *flushSpy) FlushAndSync() error {
	s.flushes++
	s.rowAtFlush, _ = readBackupCheckpoint(s.dir)
	return s.err
}

// trackerHandledThrough returns a tracker with every row up to last handled.
func trackerHandledThrough(last int64) *rowTracker {
	rows := newRowTracker()
	for row := int64(1); row <= last; row++ {
		rows.handled(row)
	}
	return rows
}

// waitCheckpoint polls until the checkpoint of dir names row.
func waitCheckpoint(t *testing.T, dir string, row int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := readBackupCheckpoint(dir)
		if err != nil {
			t.Fatal(err)
		}
		if got == row {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint of %s still says %d after 5 s; want %d", dir, got, row)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestBackupCheckpointWriteFlushesResultsBeforeMovingTheRow(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, backupCheckpointName)
	if err := writeCheckpoint(path, 5); err != nil {
		t.Fatal(err)
	}
	spy := &flushSpy{dir: dir}
	c := newBackupCheckpoints(path, time.Second, trackerHandledThrough(8), spy)
	if err := c.write(); err != nil {
		t.Fatal(err)
	}
	if spy.flushes != 1 || spy.rowAtFlush != 5 {
		t.Fatalf("results flushed %d times with the checkpoint at row %d; want once, while it still said 5", spy.flushes, spy.rowAtFlush)
	}
	if got, err := readBackupCheckpoint(dir); err != nil || got != 8 {
		t.Fatalf("checkpoint = %d, %v after the write; want 8", got, err)
	}
}

// TestBackupCheckpointWriteKeepsTheOldRowWhenResultsCannotBeFlushed — a
// checkpoint may not name rows whose results are not on disk.
func TestBackupCheckpointWriteKeepsTheOldRowWhenResultsCannotBeFlushed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, backupCheckpointName)
	if err := writeCheckpoint(path, 5); err != nil {
		t.Fatal(err)
	}
	spy := &flushSpy{dir: dir, err: errors.New("disk full")}
	c := newBackupCheckpoints(path, time.Second, trackerHandledThrough(8), spy)
	if err := c.write(); err == nil {
		t.Fatal("write succeeded although the result files could not be flushed")
	}
	if got, err := readBackupCheckpoint(dir); err != nil || got != 5 {
		t.Fatalf("checkpoint = %d, %v after a failed write; want 5", got, err)
	}
}

func TestBackupCheckpointsWriteWhileRunningAndOnceAtStop(t *testing.T) {
	dir := t.TempDir()
	rows := newRowTracker()
	spy := &flushSpy{dir: dir}
	c := newBackupCheckpoints(filepath.Join(dir, backupCheckpointName), 5*time.Millisecond, rows, spy)
	c.Start()
	for row := int64(1); row <= 20; row++ {
		rows.handled(row)
	}
	waitCheckpoint(t, dir, 20)
	flushesWhileRunning := spy.flushes
	c.Stop()

	rows.handled(21)
	time.Sleep(30 * time.Millisecond)
	if got, err := readBackupCheckpoint(dir); err != nil || got != 20 {
		t.Fatalf("checkpoint = %d, %v after Stop; want 20: nothing is written once the run has stopped", got, err)
	}
	if spy.flushes != flushesWhileRunning+1 {
		t.Fatalf("results flushed %d times in all, %d of them while running; want one more for the last checkpoint", spy.flushes, flushesWhileRunning)
	}
}

// TestBackupCheckpointsKeepRunningWhenResultsCannotBeFlushed — a failed
// checkpoint costs work after a kill, not the run.
func TestBackupCheckpointsKeepRunningWhenResultsCannotBeFlushed(t *testing.T) {
	dir := t.TempDir()
	rows := newRowTracker()
	spy := &flushSpy{dir: dir, err: errors.New("disk full")}
	c := newBackupCheckpoints(filepath.Join(dir, backupCheckpointName), 5*time.Millisecond, rows, spy)
	c.Start()
	for row := int64(1); row <= 20; row++ {
		rows.handled(row)
	}
	stopped := make(chan struct{})
	go func() {
		c.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
	if _, err := os.Stat(filepath.Join(dir, backupCheckpointName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a checkpoint was written although the result files could not be flushed (stat error: %v)", err)
	}
}

func TestReadBackupCheckpoint(t *testing.T) {
	dir := t.TempDir()
	if got, err := readBackupCheckpoint(dir); err != nil || got != 0 {
		t.Fatalf("checkpoint of a directory without one = %d, %v; want 0, nil", got, err)
	}
	for content, want := range map[string]int64{"12\n": 12, "12": 12, " 12 \n": 12} {
		if err := os.WriteFile(filepath.Join(dir, backupCheckpointName), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		if got, err := readBackupCheckpoint(dir); err != nil || got != want {
			t.Errorf("checkpoint %q read as %d, %v; want %d, nil", content, got, err, want)
		}
	}
	for _, content := range []string{"abc\n", "-1\n", ""} {
		if err := os.WriteFile(filepath.Join(dir, backupCheckpointName), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := readBackupCheckpoint(dir); err == nil {
			t.Errorf("checkpoint %q was accepted; want an error", content)
		}
	}
}

// TestWriteCheckpointReplacesALeftoverTempFile — a process killed while
// writing a checkpoint leaves half of one under the temporary name.
func TestWriteCheckpointReplacesALeftoverTempFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, backupCheckpointName)
	if err := os.WriteFile(path+".tmp", []byte("half of a nu"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := writeCheckpoint(path, 3); err != nil {
		t.Fatal(err)
	}
	if got, err := readBackupCheckpoint(dir); err != nil || got != 3 {
		t.Fatalf("checkpoint = %d, %v; want 3", got, err)
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the leftover .tmp file is still there (stat error: %v)", err)
	}
}
