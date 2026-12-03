package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// startJournalLoop runs the checkpoint loop for q and tr in dir, ticking
// every interval. Call stop before the test ends; the Output it builds is
// closed by t.Cleanup afterwards.
func startJournalLoop(t *testing.T, dir string, q *Queue, tr *JournalTracker, interval time.Duration) (path string, o *Output, stop func()) {
	t.Helper()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	path = filepath.Join(dir, "check_checkpoint.txt")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runJournalCheckpoints(ctx, q, tr, o, NewStats(), path, interval)
		close(done)
	}()
	return path, o, func() {
		cancel()
		<-done
	}
}

// noopFlusher stands in for the result files when only the journal file is
// under test.
type noopFlusher struct{}

func (noopFlusher) FlushAndSync() error { return nil }

// waitJournalContent polls until the journal file contains want.
func waitJournalContent(t *testing.T, path, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(data), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("journal %s never contained %q: %q (err=%v)", path, want, data, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// flushOrderSpy stands in for the result files and remembers whether the
// journal still held its previous content when it was asked to flush.
type flushOrderSpy struct {
	journalPath string
	oldIntact   bool
	err         error
}

func (s *flushOrderSpy) FlushAndSync() error {
	data, err := os.ReadFile(s.journalPath)
	s.oldIntact = err == nil && string(data) == "discovered\x1fold%2F\n"
	return s.err
}

// terminalMidFlush stands in for the result files and reports one terminal
// once its work is done: a check that finishes while the flush is in
// progress, its result row pushed just before the report.
type terminalMidFlush struct {
	tr      *JournalTracker
	prefix  string
	pageSeq int32
}

func (f terminalMidFlush) FlushAndSync() error {
	f.tr.Terminal(f.prefix, f.pageSeq)
	return nil
}

func TestWriteJournalSnapshotWritesQueueRows(t *testing.T) {
	dir := t.TempDir()
	q := NewQueue()
	for _, s := range []string{"a/", "b/", "c/\x00tok"} {
		q.Push(s)
	}
	if err := writeJournalSnapshot(filepath.Join(dir, "check_checkpoint.txt"), q, NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "check_checkpoint.txt", "discovered\x1fa/\ndiscovered\x1fb/\ncursor\x1fc/\x1ftok\n")
}

// TestWriteJournalSnapshotWritesInFlightRows — each taken, unfinished prefix
// gets one row saying where listing resumes, followed by one listed row per
// page that was listed but is not complete, with the marker that page
// returned.
func TestWriteJournalSnapshotWritesInFlightRows(t *testing.T) {
	dir := t.TempDir()
	tr := NewJournalTracker()
	tr.StartPrefix("a/", "S") // taken, no page complete
	tr.StartPrefix("c/", "")
	tr.RegisterPage("c/", "", 0, "T1")
	tr.RegisterPage("c/", "T1", 1, "T2")
	tr.RegisterPage("c/", "T2", 1, "T3")
	if err := writeJournalSnapshot(filepath.Join(dir, "check_checkpoint.txt"), NewQueue(), tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "check_checkpoint.txt",
		"cursor\x1fa/\x1fS\ncursor\x1fc/\x1fT1\nlisted\x1fc/\x1fT1\x1fT2\nlisted\x1fc/\x1fT2\x1fT3\n")
}

// TestWriteJournalSnapshotReplacesPreviousFile — the new snapshot replaces
// the old one as a whole and no temp file is left behind. A scan with
// nothing pending writes an empty file.
func TestWriteJournalSnapshotReplacesPreviousFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "check_checkpoint.txt")
	for name, content := range map[string]string{
		"check_checkpoint.txt":     "discovered\x1fold%2F\n",
		"check_checkpoint.txt.tmp": "half written by a killed process",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeJournalSnapshot(path, NewQueue(), NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || len(data) != 0 {
		t.Errorf("journal with nothing pending = %q (err=%v), want empty", data, err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("check_checkpoint.txt.tmp is still there (err=%v), want removed", err)
	}
}

// TestWriteJournalSnapshotFlushesResultsBeforeReplacing — the result rows a
// snapshot relies on are on disk before the file that claims them appears.
func TestWriteJournalSnapshotFlushesResultsBeforeReplacing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "check_checkpoint.txt")
	if err := os.WriteFile(path, []byte("discovered\x1fold%2F\n"), 0644); err != nil {
		t.Fatal(err)
	}
	spy := &flushOrderSpy{journalPath: path}
	if err := writeJournalSnapshot(path, NewQueue(), NewJournalTracker(), spy); err != nil {
		t.Fatal(err)
	}
	if !spy.oldIntact {
		t.Error("check_checkpoint.txt was already replaced when the result files were flushed")
	}
}

// TestWriteJournalSnapshotCopiesTheTrackerBeforeFlushing — the progress table
// is copied BEFORE the result files are flushed. A terminal that lands during
// the flush belongs to the next snapshot: this one must still show the page
// as listed and not complete, because that object's result row was not on
// disk when the table was read. Written the other way round, the file would
// claim the page complete and a resume could skip an unchecked page.
func TestWriteJournalSnapshotCopiesTheTrackerBeforeFlushing(t *testing.T) {
	dir := t.TempDir()
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", "", 1, "T1") // page 0 listed, its object not checked
	flusher := terminalMidFlush{tr: tr, prefix: "p", pageSeq: 0}
	if err := writeJournalSnapshot(filepath.Join(dir, "check_checkpoint.txt"), NewQueue(), tr, flusher); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "check_checkpoint.txt", "discovered\x1fp\nlisted\x1fp\x1f\x1fT1\n")
}

// TestWriteJournalSnapshotSyncsTempFileBeforeRename — the temp file reaches
// the disk before it replaces check_checkpoint.txt, so after a power loss the file is
// either the whole old snapshot or the whole new one.
func TestWriteJournalSnapshotSyncsTempFileBeforeRename(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "check_checkpoint.txt")
	if err := os.WriteFile(path, []byte("discovered\x1fold%2F\n"), 0644); err != nil {
		t.Fatal(err)
	}
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	var synced []string
	journalFileSync = func(f *os.File) error {
		synced = append(synced, f.Name())
		if data, err := os.ReadFile(path); err != nil || string(data) != "discovered\x1fold%2F\n" {
			t.Errorf("check_checkpoint.txt was already replaced when the temp file was fsynced: %q (err=%v)", data, err)
		}
		return nil
	}
	journalDirSync = func(string) error { return nil }
	q := NewQueue()
	q.Push("new/")
	if err := writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	if len(synced) != 1 || synced[0] != path+".tmp" {
		t.Errorf("fsynced %v, want exactly [%s]", synced, path+".tmp")
	}
	assertFileContent(t, dir, "check_checkpoint.txt", "discovered\x1fnew/\n")
}

// TestWriteJournalSnapshotFailureKeepsOldFile — any failure before the
// rename leaves the previous snapshot untouched and removes the temp file.
func TestWriteJournalSnapshotFailureKeepsOldFile(t *testing.T) {
	const old = "discovered\x1fold%2F\n"
	setup := func(t *testing.T) (path string, q *Queue) {
		t.Helper()
		path = filepath.Join(t.TempDir(), "check_checkpoint.txt")
		if err := os.WriteFile(path, []byte(old), 0644); err != nil {
			t.Fatal(err)
		}
		q = NewQueue()
		q.Push("new/")
		return path, q
	}
	checkKept := func(t *testing.T, path string, err error, want string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want one containing %q", err, want)
		}
		if data, readErr := os.ReadFile(path); readErr != nil || string(data) != old {
			t.Errorf("journal = %q (err=%v) after a failed snapshot, want the old content", data, readErr)
		}
	}

	t.Run("result flush fails", func(t *testing.T) {
		path, q := setup(t)
		spy := &flushOrderSpy{journalPath: path, err: errors.New("disk on fire")}
		checkKept(t, path, writeJournalSnapshot(path, q, NewJournalTracker(), spy), "disk on fire")
	})
	t.Run("temp file cannot be opened", func(t *testing.T) {
		path, q := setup(t)
		if err := os.Mkdir(path+".tmp", 0755); err != nil { // a directory in the way
			t.Fatal(err)
		}
		checkKept(t, path, writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}), "check_checkpoint.txt.tmp")
	})
	t.Run("temp file fsync fails", func(t *testing.T) {
		path, q := setup(t)
		oldSync, oldDirSync := journalFileSync, journalDirSync
		t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
		journalFileSync = func(*os.File) error { return errors.New("io error") }
		journalDirSync = func(string) error { return nil }
		checkKept(t, path, writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}), "io error")
		if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
			t.Errorf("check_checkpoint.txt.tmp left behind (err=%v)", err)
		}
	})
}

// TestWriteJournalSnapshotWritesStraightFromTheQueue — no copy is made:
// 200,000 queued prefixes are 22 bytes each (discovered\x1fd00000001/\n —
// the '/' of a plain directory name is not escaped) and take well under a
// second.
func TestWriteJournalSnapshotWritesStraightFromTheQueue(t *testing.T) {
	dir := t.TempDir()
	q := NewQueue()
	for i := 0; i < 200_000; i++ {
		q.Push(fmt.Sprintf("d%08d/", i))
	}
	path := filepath.Join(dir, "check_checkpoint.txt")
	start := time.Now()
	if err := writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("200,000 queued prefixes: %d bytes in %v", fi.Size(), took)
	if fi.Size() != 200_000*22 {
		t.Errorf("journal size = %d bytes, want %d (22 bytes per row)", fi.Size(), 200_000*22)
	}
	if took > 10*time.Second {
		t.Errorf("snapshot took %v, want far less (a copy or a per-row syscall would show here)", took)
	}
}

// TestStartJournalCheckpointsWritesFirstSnapshotSynchronously — the seeds are
// on disk before the scan starts, not one interval later.
func TestStartJournalCheckpointsWritesFirstSnapshotSynchronously(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	q := NewQueue()
	q.Push("root/")
	path := filepath.Join(dir, "check_checkpoint.txt")
	r := StartJournalCheckpoints(q, NewJournalTracker(), o, NewStats(), path, time.Hour)
	defer r.Stop()
	data, err := os.ReadFile(path) // no waiting: it has to be there already
	if err != nil || string(data) != "discovered\x1froot/\n" {
		t.Errorf("journal right after Start = %q (err=%v), want the seed", data, err)
	}
}

// TestRunJournalCheckpointsTicksAndWritesFinalSnapshot — every tick rewrites
// the file as it is now; a failed snapshot keeps the previous one and the
// loop goes on; stopping writes one last snapshot.
func TestRunJournalCheckpointsTicksAndWritesFinalSnapshot(t *testing.T) {
	var failSync atomic.Int32
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	journalFileSync = func(*os.File) error {
		if failSync.Load() == 1 {
			return errors.New("disk full")
		}
		return nil
	}
	journalDirSync = func(string) error { return nil }

	dir := t.TempDir()
	q := NewQueue()
	q.Push("a/")
	path, _, stop := startJournalLoop(t, dir, q, NewJournalTracker(), 10*time.Millisecond)
	defer stop()
	waitJournalContent(t, path, "discovered\x1fa/\n")

	q.Push("b/")
	waitJournalContent(t, path, "discovered\x1fb/\n")

	failSync.Store(1)
	q.Push("c/")
	time.Sleep(50 * time.Millisecond) // several ticks fail
	if data, _ := os.ReadFile(path); strings.Contains(string(data), "discovered\x1fc/\n") {
		t.Errorf("a failed snapshot replaced the file: %q", data)
	}
	failSync.Store(0)
	waitJournalContent(t, path, "discovered\x1fc/\n")

	q.Push("d/")
	stop()
	if data, err := os.ReadFile(path); err != nil || !strings.Contains(string(data), "discovered\x1fd/\n") {
		t.Errorf("final snapshot = %q (err=%v), want it to contain d/", data, err)
	}
}

// TestJournalCheckpointsCountFailedSnapshots — every snapshot that fails is
// counted, whichever of the three timings it had: the first one, a periodic
// one, the last one. One that succeeds is not. The count is what the summary
// prints as journal_snapshot_failed, the only trace of the failures outside
// run.log.
func TestJournalCheckpointsCountFailedSnapshots(t *testing.T) {
	var logs bytes.Buffer // every failed tick logs a line; keep the test output clean
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })
	var failSync atomic.Int32
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	journalFileSync = func(*os.File) error {
		if failSync.Load() == 1 {
			return errors.New("disk full")
		}
		return nil
	}
	journalDirSync = func(string) error { return nil }

	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	q := NewQueue()
	q.Push("a/")
	stats := NewStats()
	path := filepath.Join(dir, "check_checkpoint.txt")
	failSync.Store(1)
	r := StartJournalCheckpoints(q, NewJournalTracker(), o, stats, path, 5*time.Millisecond)
	if got := stats.Snapshot().JournalSnapshotFailed; got != 1 {
		t.Errorf("failed snapshots = %d right after the first one failed, want 1", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	for stats.Snapshot().JournalSnapshotFailed < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("failed snapshots = %d after 2s of 5ms ticks, want at least 3", stats.Snapshot().JournalSnapshotFailed)
		}
		time.Sleep(2 * time.Millisecond)
	}

	failSync.Store(0)
	q.Push("b/")
	waitJournalContent(t, path, "discovered\x1fb/\n") // so a snapshot has succeeded
	failed := stats.Snapshot().JournalSnapshotFailed
	r.Stop() // writes the last one, which succeeds too
	if got := stats.Snapshot().JournalSnapshotFailed; got != failed {
		t.Errorf("failed snapshots = %d after successful ones, want %d: a success is not a failure", got, failed)
	}
}

// TestRunJournalCheckpointsLogsEachSnapshot — one line per snapshot with the
// numbers an operator needs on a 100M-directory bucket.
func TestRunJournalCheckpointsLogsEachSnapshot(t *testing.T) {
	var buf bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	dir := t.TempDir()
	q := NewQueue()
	q.Push("a/")
	tr := NewJournalTracker()
	tr.StartPrefix("c/", "")
	_, _, stop := startJournalLoop(t, dir, q, tr, time.Hour)
	stop()
	for _, want := range []string{"journal: snapshot", "queued=1", "in_flight=1", "bytes="} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log line missing %q; got: %q", want, buf.String())
		}
	}
}

// TestSnapshotNowFailureLogNamesWhatIsKept — the note on a failed snapshot
// says what the operator still has. When the very first snapshot of a run
// fails there is no previous file, and the log must not point at one.
func TestSnapshotNowFailureLogNamesWhatIsKept(t *testing.T) {
	var buf bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	journalFileSync = func(*os.File) error { return errors.New("disk full") }

	path := filepath.Join(t.TempDir(), "check_checkpoint.txt")
	snapshotNow(path, NewQueue(), NewJournalTracker(), noopFlusher{}, NewStats())
	if got := buf.String(); !strings.Contains(got, "no snapshot exists yet") || strings.Contains(got, "the previous snapshot is kept") {
		t.Errorf("log for a failed first snapshot = %q, want it to say that no snapshot exists yet", got)
	}

	buf.Reset()
	if err := os.WriteFile(path, []byte("discovered\x1fold%2F\n"), 0644); err != nil {
		t.Fatal(err)
	}
	snapshotNow(path, NewQueue(), NewJournalTracker(), noopFlusher{}, NewStats())
	if got := buf.String(); !strings.Contains(got, "the previous snapshot is kept") || strings.Contains(got, "no snapshot exists yet") {
		t.Errorf("log for a failed later snapshot = %q, want it to say the previous snapshot is kept", got)
	}
}

// TestCheckpointOrderAndDurability — the functional form of the ordering
// invariant: once the journal says a page is complete, the result line of
// its object is in the file, without Close.
func TestCheckpointOrderAndDurability(t *testing.T) {
	dir := t.TempDir()
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", "", 1, "T1")
	q := NewQueue()
	path, o, stop := startJournalLoop(t, dir, q, tr, 10*time.Millisecond)
	defer stop()

	o.WriteCheckFailed("obj/k1", md5Hex([]byte("obj/k1"))) // the result row goes out before the terminal report
	tr.Terminal("p", 0)

	deadline := time.Now().Add(2 * time.Second)
	for {
		jdata, _ := os.ReadFile(path)
		fdata, ferr := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
		if strings.Contains(string(jdata), "cursor\x1fp\x1fT1") &&
			ferr == nil && strings.Contains(string(fdata), "test-bkt\x1fobj/k1") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("invariant broken: journal=%q, check_failed=%q (err=%v)", jdata, fdata, ferr)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
