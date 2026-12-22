package main

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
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

// TestRowTrackerStartsAfterTheRowsHandledBefore — a run that goes on with
// its list as it is counts from the rows an earlier run handled: the safe
// row starts there and moves on only past rows handled now.
func TestRowTrackerStartsAfterTheRowsHandledBefore(t *testing.T) {
	rows := newRowTrackerAfter(3)
	rows.handled(5) // finished before row 4
	rows.handled(2) // handled by the earlier run already
	if got := rows.safeRow(); got != 3 {
		t.Fatalf("safe row = %d with row 4 not handled; want 3", got)
	}
	rows.handled(4)
	if got := rows.safeRow(); got != 5 {
		t.Fatalf("safe row = %d once rows 4 and 5 are handled; want 5", got)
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

// TestRowTrackerStaysSmallWhileARowIsStuck — a worker held on one row, a
// large object or a node that stopped answering, must not cost memory with
// every row the other workers finish after it: on a long list that would
// grow with the list.
func TestRowTrackerStaysSmallWhileARowIsStuck(t *testing.T) {
	rows := newRowTracker()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for row := int64(2); row <= 2_000_000; row++ { // row 1 is never handled
		rows.handled(row)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d with row 1 not handled; want 0", got)
	}
	if grew := int64(after.HeapAlloc) - int64(before.HeapAlloc); grew > 4<<20 {
		t.Errorf("the tracker grew by %.1f MB over 2,000,000 handled rows; want under 4 MB", float64(grew)/1e6)
	}
}

// TestRowTrackerMatchesASimpleTracker — whatever order the rows are
// reported in, the safe row is what a plain set of the handled rows says:
// the row before the smallest one missing.
func TestRowTrackerMatchesASimpleTracker(t *testing.T) {
	const last = 400
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 50; round++ {
		rows := newRowTracker()
		handled := map[int64]bool{}
		order := rng.Perm(last)
		for _, r := range order[:rng.Intn(last)+1] {
			row := int64(r + 1)
			rows.handled(row)
			handled[row] = true
			want := int64(0)
			for handled[want+1] {
				want++
			}
			if got := rows.safeRow(); got != want {
				t.Fatalf("round %d: after row %d the safe row is %d; a plain set of the handled rows says %d", round, row, got, want)
			}
		}
	}
}

// TestRowTrackerJoinsTheRangesAroundARow — a row that closes the gap between
// two ranges of handled rows makes one range of the three.
func TestRowTrackerJoinsTheRangesAroundARow(t *testing.T) {
	rows := newRowTracker()
	for _, row := range []int64{3, 5, 4} { // 4 closes the gap between 3 and 5
		rows.handled(row)
	}
	rows.handled(1)
	if got := rows.safeRow(); got != 1 {
		t.Fatalf("safe row = %d with row 2 not handled; want 1", got)
	}
	rows.handled(2) // closes the last gap: rows 1 to 5 are handled
	if got := rows.safeRow(); got != 5 {
		t.Fatalf("safe row = %d once rows 1 to 5 are handled; want 5", got)
	}
}

// flushSpy stands in for the output of a run: it counts how often it is
// asked to flush and notes what the checkpoint said at that moment, and it
// can fail the way a full disk would. Its counters are written from the
// checkpoint goroutine, so a test reads them only once the checkpoints
// have been stopped.
type flushSpy struct {
	dir        string
	flushes    int
	rowAtFlush int64
	err        error
}

func (s *flushSpy) FlushAndSync() error {
	s.flushes++
	s.rowAtFlush, _ = readCheckpoint(s.dir, backupRunFiles)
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
		got, err := readCheckpoint(dir, backupRunFiles)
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
	c := newCheckpoints(path, time.Second, trackerHandledThrough(8), spy, "backup")
	if err := c.write(); err != nil {
		t.Fatal(err)
	}
	if spy.flushes != 1 || spy.rowAtFlush != 5 {
		t.Fatalf("results flushed %d times with the checkpoint at row %d; want once, while it still said 5", spy.flushes, spy.rowAtFlush)
	}
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 8 {
		t.Fatalf("checkpoint = %d, %v after the write; want 8", got, err)
	}
}

// flushAdvancingRows stands in for the output of a run and, while it is
// flushed, reports one more row handled: a worker that finished a row after
// the checkpoint began to be written. That row's result was handed to the
// output after the flush began, so it is not necessarily on disk.
type flushAdvancingRows struct {
	rows    *rowTracker
	flushes int
}

func (f *flushAdvancingRows) FlushAndSync() error {
	f.flushes++
	f.rows.handled(6)
	return nil
}

// TestCheckpointWriteNamesTheRowTakenBeforeTheFlush — the row a checkpoint
// names is taken before the result files are flushed, not after. A row that
// is reported handled during the flush has its result in the output, but
// that result reached the output after the flush began and may not be on
// disk. A checkpoint naming it would let a resume skip a row whose result
// was lost.
func TestCheckpointWriteNamesTheRowTakenBeforeTheFlush(t *testing.T) {
	dir := t.TempDir()
	rows := trackerHandledThrough(5)
	spy := &flushAdvancingRows{rows: rows}
	c := newCheckpoints(filepath.Join(dir, backupCheckpointName), time.Second, rows, spy, "backup")
	if err := c.write(); err != nil {
		t.Fatal(err)
	}
	if spy.flushes != 1 {
		t.Fatalf("results flushed %d times; want once", spy.flushes)
	}
	if got := rows.safeRow(); got != 6 {
		t.Fatalf("safe row = %d after the flush; want 6: the flush reported row 6 handled", got)
	}
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 5 {
		t.Errorf("checkpoint = %d, %v; want 5, the row taken before the flush: row 6 was reported handled only during it", got, err)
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
	c := newCheckpoints(path, time.Second, trackerHandledThrough(8), spy, "backup")
	if err := c.write(); err == nil {
		t.Fatal("write succeeded although the result files could not be flushed")
	}
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 5 {
		t.Fatalf("checkpoint = %d, %v after a failed write; want 5", got, err)
	}
}

// TestBackupCheckpointsWriteWhileRunning — checkpoints are written while
// the run goes, and none once it has stopped.
func TestBackupCheckpointsWriteWhileRunning(t *testing.T) {
	dir := t.TempDir()
	rows := newRowTracker()
	spy := &flushSpy{dir: dir}
	c := newCheckpoints(filepath.Join(dir, backupCheckpointName), 5*time.Millisecond, rows, spy, "backup")
	c.Start()
	for row := int64(1); row <= 20; row++ {
		rows.handled(row)
	}
	waitCheckpoint(t, dir, 20)
	c.Stop()

	rows.handled(21)
	time.Sleep(30 * time.Millisecond)
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 20 {
		t.Fatalf("checkpoint = %d, %v after Stop; want 20: nothing is written once the run has stopped", got, err)
	}
}

// TestBackupCheckpointsStopWritesTheLastCheckpoint — the interval is longer
// than any run, so the checkpoint on disk after Stop can only be Stop's own.
func TestBackupCheckpointsStopWritesTheLastCheckpoint(t *testing.T) {
	dir := t.TempDir()
	spy := &flushSpy{dir: dir}
	c := newCheckpoints(filepath.Join(dir, backupCheckpointName), time.Hour, trackerHandledThrough(5), spy, "backup")
	c.Start()
	c.Stop()
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 5 {
		t.Fatalf("checkpoint = %d, %v after Stop; want 5", got, err)
	}
	if spy.flushes != 1 {
		t.Fatalf("results flushed %d times; want once, for the last checkpoint", spy.flushes)
	}
}

// TestBackupCheckpointWriteLogsTheRow — every checkpoint written says in
// run.log which row it names, as a journal snapshot has its line: short of
// opening the file, a backup gives no sign of how far its checkpoint is. A
// checkpoint that could not be written logs no such line; its caller logs
// that it was not written.
func TestBackupCheckpointWriteLogsTheRow(t *testing.T) {
	var logs bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	dir := t.TempDir()
	path := filepath.Join(dir, backupCheckpointName)
	c := newCheckpoints(path, time.Second, trackerHandledThrough(8), &flushSpy{dir: dir}, "backup")
	if err := c.write(); err != nil {
		t.Fatal(err)
	}
	if want := "backup: checkpoint " + path + ": row 8\n"; logs.String() != want {
		t.Errorf("log = %q, want exactly %q", logs.String(), want)
	}

	logs.Reset()
	c = newCheckpoints(path, time.Second, trackerHandledThrough(12), &flushSpy{dir: dir, err: errors.New("disk full")}, "backup")
	if err := c.write(); err == nil {
		t.Fatal("write succeeded although the result files could not be flushed")
	}
	if logs.Len() != 0 {
		t.Errorf("a checkpoint that was not written logged %q", logs.String())
	}
}

// TestBackupCheckpointsKeepRunningWhenResultsCannotBeFlushed — a failed
// checkpoint costs work after a kill, not the run.
func TestBackupCheckpointsKeepRunningWhenResultsCannotBeFlushed(t *testing.T) {
	dir := t.TempDir()
	rows := newRowTracker()
	spy := &flushSpy{dir: dir, err: errors.New("disk full")}
	c := newCheckpoints(filepath.Join(dir, backupCheckpointName), 5*time.Millisecond, rows, spy, "backup")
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
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 0 {
		t.Fatalf("checkpoint of a directory without one = %d, %v; want 0, nil", got, err)
	}
	for content, want := range map[string]int64{"12\n": 12, "12": 12, " 12 \n": 12} {
		if err := os.WriteFile(filepath.Join(dir, backupCheckpointName), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != want {
			t.Errorf("checkpoint %q read as %d, %v; want %d, nil", content, got, err, want)
		}
	}
	for _, content := range []string{"abc\n", "-1\n", ""} {
		if err := os.WriteFile(filepath.Join(dir, backupCheckpointName), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := readCheckpoint(dir, backupRunFiles); err == nil {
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
	if got, err := readCheckpoint(dir, backupRunFiles); err != nil || got != 3 {
		t.Fatalf("checkpoint = %d, %v; want 3", got, err)
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the leftover .tmp file is still there (stat error: %v)", err)
	}
}
