package main

import (
	"bytes"
	"context"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a bytes.Buffer that the progress ticker can write to while
// the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// eventually fails the test when cond is not true within d.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitClosed fails the test when ch is not closed within the deadline: a
// test that waits for something which never comes fails instead of hanging
// until the whole run times out.
func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func requireFields(t *testing.T, out string, wants, notWants []string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(out, want) {
			t.Errorf("progress output missing %q\nfull:\n%s", want, out)
		}
	}
	for _, notWant := range notWants {
		if strings.Contains(out, notWant) {
			t.Errorf("progress output should not contain %q\nfull:\n%s", notWant, out)
		}
	}
}

// activeOf returns how many of a pool's workers a progress line counts as
// active.
func activeOf(t *testing.T, line, pool string) int {
	t.Helper()
	m := regexp.MustCompile(`\b` + pool + `_active=(\d+)/`).FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("no %s_active on line %q", pool, line)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// requireLogTime fails the test unless line opens with a time in the form
// the log package gives the other lines of run.log (2026/12/02 14:29:12)
// that lies between before and after, and returns what follows the time.
func requireLogTime(t *testing.T, line string, before, after time.Time) string {
	t.Helper()
	words := strings.SplitN(line, " ", 3)
	if len(words) != 3 {
		t.Fatalf("line does not open with a date and a time: %q", line)
	}
	stamp, err := time.ParseInLocation("2006/01/02 15:04:05", words[0]+" "+words[1], time.Local)
	if err != nil {
		t.Fatalf("time at the start of the line is not in the log package's form: %q", words[0]+" "+words[1])
	}
	// The stamp has no fractions of a second, so it can be up to just under
	// a second before the print; it is not from any other moment.
	if stamp.Before(before.Add(-time.Second)) || stamp.After(after) {
		t.Errorf("time on the line = %s, want between %s and %s", stamp.Format(time.RFC3339Nano), before.Format(time.RFC3339Nano), after.Format(time.RFC3339Nano))
	}
	return words[2]
}

// TestProgressLineStartsWithTheTime — a progress line opens with the time
// it was printed, so that a line can be matched to a moment.
func TestProgressLineStartsWithTheTime(t *testing.T) {
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeListCheck)
	before := time.Now()
	pp.Print(NewStats().Snapshot(), 0)
	after := time.Now()
	line, _, _ := strings.Cut(buf.String(), "\n")
	if rest := requireLogTime(t, line, before, after); !strings.HasPrefix(rest, "[progress] ") {
		t.Errorf("line = %q, want the time followed by [progress]", line)
	}
}

func TestProgressLineBucketMode(t *testing.T) {
	s := NewStats()
	// Two of each, so that the average and the maximum differ.
	s.AddListCall(1_000_000)
	s.AddListCall(3_000_000)
	s.AddGetCall(2_000_000)
	s.AddGetCall(6_000_000)
	s.IncrListedObject()
	s.IncrListedObject()
	s.IncrListedMp()
	s.IncrCorruptedMp()
	s.IncrMpCheckFailed()
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeListCheck)
	pp.Print(s.Snapshot(), 98765, newWorkerPool("check", 16), newWorkerPool("list", 8))
	out := buf.String()
	requireFields(t, out,
		[]string{
			"[progress] list_all=3 ", "list_obj=2 ", "list_mp=1 ",
			"ok_obj=0 ", "corrupt_obj=0 ", "ok_mp=0 ", "corrupt_mp=1 ",
			"list_failed=0 ", "list_parse_failed=0 ", "check_failed=0 ", "mp_check_failed=1 ",
			// Latency is in-period only, for LIST and GET alike, and named
			// after the kind of request: list_avg_ms/list_max_ms,
			// get_avg_ms/get_max_ms.
			"list_calls=2 ", "list_avg_ms=2.00 ", "list_max_ms=3.00 ",
			"get_calls=2 ", "get_avg_ms=4.00 ", "get_max_ms=6.00 ",
			"(rate=98765/s) ", "check_active=0/16 ", "list_active=0/8",
		},
		// The names without a list_/get_ prefix are gone (each also covers
		// its get_latency_* form, which contains it).
		[]string{"q=", "(checked=", "(listed=", "worker=", "-id=", "inflight:", "latency_avg_ms=", "latency_max_ms="},
	)
	if strings.Count(out, "\n") != 1 {
		t.Errorf("want exactly one line, got:\n%s", out)
	}
}

func TestProgressLineCheckFileMode(t *testing.T) {
	s := NewStats()
	s.IncrReadLine()
	s.IncrReadLine()
	s.IncrOkMp()
	// Two GETs, so that the average and the maximum differ.
	s.AddGetCall(1_000_000)
	s.AddGetCall(3_000_000)
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeCheckFile)
	pp.Print(s.Snapshot(), 50, newWorkerPool("check", 4))
	out := buf.String()
	requireFields(t, out,
		[]string{
			"[progress] read=2 ", "ok_obj=0 ", "corrupt_obj=0 ", "ok_mp=1 ", "corrupt_mp=0 ",
			"check_failed=0 ", "mp_check_failed=0 ",
			// The latency of the current period, as on the scan modes' line.
			"get_calls=2 get_avg_ms=2.00 get_max_ms=3.00 ",
			"(rate=50/s) ", "check_active=0/4",
		},
		[]string{"list_all=", "list_calls=", "list_active=", "q=", "(checked=", "inflight:"},
	)
	if strings.Count(out, "\n") != 1 {
		t.Errorf("want exactly one line, got:\n%s", out)
	}
}

func TestProgressLineBackupMode(t *testing.T) {
	s := NewStats()
	s.IncrReadLine()
	s.IncrReadLine()
	s.IncrReadLine()
	s.IncrBackupOk()
	s.IncrBackupMismatch()
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeBackup)
	pp.Print(s.Snapshot(), 50, newWorkerPool("backup", 4))
	out := buf.String()
	requireFields(t, out,
		[]string{
			"[progress] read=3 ", "list_failed=0 ", "backup_ok=1 ", "backup_failed=0 ", "backup_mismatch=1 ",
			"get_calls=0 ",
			"(rate=50/s) ", "backup_active=0/4",
		},
		[]string{"list_all=", "ok_obj=", "check_active=", "q=", "(backed=", "inflight:"},
	)
	if strings.Count(out, "\n") != 1 {
		t.Errorf("want exactly one line, got:\n%s", out)
	}
}

// TestProgressLineSkipsPoolsTheRunDoesNotHave — list-only mode has no check
// workers, so the line names no check pool.
func TestProgressLineSkipsPoolsTheRunDoesNotHave(t *testing.T) {
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeListOnly)
	pp.Print(NewStats().Snapshot(), 0, nil, newWorkerPool("list", 8))
	out := buf.String()
	requireFields(t, out, []string{"(rate=0/s) list_active=0/8"}, []string{"check_active=", "inflight:"})
}

// ago is a request time on the progress clock: as if a request had been
// sent that long ago.
func ago(d time.Duration) int64 { return monoNow() - int64(d) }

func TestWorkerPoolReportsBusyWorkersAndRequestsOpenTooLong(t *testing.T) {
	p := newWorkerPool("check", 3)
	active, inflight := p.activity(10 * time.Second)
	if active != 0 || len(inflight) != 0 {
		t.Fatalf("idle pool: active=%d inflight=%v, want 0 and none", active, inflight)
	}

	p.begin(0)
	p.begin(2)
	p.slot(1).req.Store(ago(30 * time.Second))
	// Worker 2's request is open for a moment only: not reported.
	p.slot(2).req.Store(ago(2 * time.Second))
	active, inflight = p.activity(10 * time.Second)
	if active != 2 {
		t.Errorf("active = %d, want 2", active)
	}
	if len(inflight) != 1 || inflight[0] != "check-1 (30s)" {
		t.Errorf("inflight = %v, want [check-1 (30s)]", inflight)
	}

	p.end(0)
	p.end(2)
	p.slot(1).req.Store(0)
	p.slot(2).req.Store(0)
	if active, inflight = p.activity(10 * time.Second); active != 0 || len(inflight) != 0 {
		t.Errorf("after end: active=%d inflight=%v, want 0 and none", active, inflight)
	}
}

// TestProgressNamesWorkersWithARequestOpenTooLong — busy workers only move
// the active counts; a worker whose request has been open past the
// printer's inflight threshold is named on a second line.
func TestProgressNamesWorkersWithARequestOpenTooLong(t *testing.T) {
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeListCheck)
	check := newWorkerPool("check", 3)
	list := newWorkerPool("list", 2)
	check.begin(1)
	check.slot(1).req.Store(ago(28 * time.Second))
	list.begin(0)
	list.slot(0).req.Store(ago(95 * time.Second))
	pp.SetQueueSnapshotProvider(func() QueueSnapshot { return QueueSnapshot{Prefix: 7, ObjCh: 3} })
	pp.Print(NewStats().Snapshot(), 0, check, list)
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("want a progress line and one inflight line, got %d:\n%s", len(lines), buf.String())
	}
	if !strings.HasSuffix(lines[0], " check_active=1/3 list_active=1/2 q=pfx:7 obj:3") {
		t.Errorf("progress line = %q", lines[0])
	}
	if lines[1] != "  inflight: check-1 (28s) list-0 (1m35s)" {
		t.Errorf("inflight line = %q", lines[1])
	}
}

// TestProgressPrinterNamesTheQueuesWorkWaitsIn — the line ends with how
// much work is waiting: directories to list (pfx) and objects waiting for a
// worker (obj). The file-input modes have no directory queue. The buffered
// channels of the result files are not reported.
func TestProgressPrinterNamesTheQueuesWorkWaitsIn(t *testing.T) {
	queues := func() QueueSnapshot { return QueueSnapshot{Prefix: 42, ObjCh: 128} }
	for _, tc := range []struct {
		name string
		mode RunMode
		want string
	}{
		{"scan", ModeListCheck, " q=pfx:42 obj:128"},
		{"list-only", ModeListOnly, " q=pfx:42 obj:128"},
		{"check-file", ModeCheckFile, " q=obj:128"},
		{"backup", ModeBackup, " q=obj:128"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			pp := NewProgressPrinter(&buf, tc.mode)
			pp.SetQueueSnapshotProvider(queues)
			pp.Print(NewStats().Snapshot(), 0, newWorkerPool("check", 2))
			if !strings.HasSuffix(buf.String(), tc.want+"\n") {
				t.Errorf("line = %q, want it to end with %q", buf.String(), tc.want)
			}
			requireFields(t, buf.String(), nil,
				[]string{"cor_obj:", "ok_o:", "ok_mp:", "cor_mp:", "cf:", "mcf:", "lf:", "bok:", "bfail:", "mm:"})
		})
	}
}

// TestProgressLineNamesTheNodesThatAreNotIsolated — with a node status
// provider installed, every mode's line carries nodes_ok=<not isolated>/
// <total> between the pools' activity counts and the queue field. Without a
// provider the line has no nodes_ok at all.
func TestProgressLineNamesTheNodesThatAreNotIsolated(t *testing.T) {
	print := func(mode RunMode) string {
		var buf bytes.Buffer
		pp := NewProgressPrinter(&buf, mode)
		pp.SetNodeStatusProvider(func() NodeStatus { return NodeStatus{OK: 2, Total: 3} })
		pp.SetQueueSnapshotProvider(func() QueueSnapshot { return QueueSnapshot{} })
		pp.Print(NewStats().Snapshot(), 0, newWorkerPool("check", 2))
		return buf.String()
	}
	t.Run("scan", func(t *testing.T) {
		// The field sits after the _active= counts and before q=.
		requireFields(t, print(ModeListCheck),
			[]string{" check_active=0/2 nodes_ok=2/3 q=pfx:0 obj:0"}, nil)
	})
	t.Run("check-file", func(t *testing.T) {
		requireFields(t, print(ModeCheckFile),
			[]string{" check_active=0/2 nodes_ok=2/3 q=obj:0"}, nil)
	})
	t.Run("no provider", func(t *testing.T) {
		var buf bytes.Buffer
		pp := NewProgressPrinter(&buf, ModeListCheck)
		pp.SetQueueSnapshotProvider(func() QueueSnapshot { return QueueSnapshot{} })
		pp.Print(NewStats().Snapshot(), 0, newWorkerPool("check", 2))
		requireFields(t, buf.String(), nil, []string{"nodes_ok="})
	})
}

// TestProgressPrinterInflightThreshold — a request is named once it has
// been open for the printer's threshold: 10 seconds unless the run's config
// says otherwise.
func TestProgressPrinterInflightThreshold(t *testing.T) {
	pool := newWorkerPool("list", 2)
	pool.slot(1).req.Store(ago(5 * time.Second))
	var buf bytes.Buffer
	pp := NewProgressPrinter(&buf, ModeListCheck)

	pp.Print(NewStats().Snapshot(), 0, pool)
	if strings.Contains(buf.String(), "inflight:") {
		t.Errorf("5 seconds is under the default of 10, the request should not be named:\n%s", buf.String())
	}

	buf.Reset()
	pp.SetInflightAfter(2 * time.Second)
	pp.Print(NewStats().Snapshot(), 0, pool)
	if !strings.HasSuffix(buf.String(), "\n  inflight: list-1 (5s)\n") {
		t.Errorf("with a threshold of 2s the 5-second request should be named:\n%s", buf.String())
	}
}

// TestProgressCounterPerMode — the rate follows the counter that moves in
// each mode: the objects listed in the bucket modes, the input lines read
// in the file modes.
func TestProgressCounterPerMode(t *testing.T) {
	snap := StatsSnapshot{ReadLines: 7, ListedObjects: 5, ListedMp: 4, ListedAll: 9}
	for mode, want := range map[RunMode]int64{
		ModeListCheck: 9, ModeListOnly: 9, ModeCheckFile: 7, ModeBackup: 7,
	} {
		if got := progressCounter(mode, snap); got != want {
			t.Errorf("mode %v: progressCounter = %d, want %d", mode, got, want)
		}
	}
}

func TestPerSecond(t *testing.T) {
	for _, tc := range []struct {
		cur, prev int64
		elapsed   time.Duration
		want      float64
	}{
		{100, 0, 2 * time.Second, 50},
		{100, 40, 500 * time.Millisecond, 120},
		{100, 100, time.Second, 0},
		{5, 0, 0, 0},
	} {
		if got := perSecond(tc.cur, tc.prev, tc.elapsed); got != tc.want {
			t.Errorf("perSecond(%d, %d, %v) = %v, want %v", tc.cur, tc.prev, tc.elapsed, got, tc.want)
		}
	}
}

// rateOf returns the rate printed on one progress line.
func rateOf(t *testing.T, line string) float64 {
	t.Helper()
	i := strings.Index(line, "(rate=")
	if i < 0 {
		t.Fatalf("no rate on line %q", line)
	}
	rest := line[i+len("(rate="):]
	field, _, _ := strings.Cut(rest, "/s)")
	rate, err := strconv.ParseFloat(field, 64)
	if err != nil {
		t.Fatalf("rate on line %q: %v", line, err)
	}
	return rate
}

// linesOf returns the complete lines written so far.
func linesOf(b *syncBuffer) []string {
	out := b.String()
	if out == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(out, "\n"), "\n")
}

// TestRunProgressTicksRatesTheProgressSinceThePreviousLine — rate is what
// changed since the previous line, not since the ticker started: an idle
// run rates 0, the first line after progress rates that progress, and the
// line after that rates 0 again.
func TestRunProgressTicksRatesTheProgressSinceThePreviousLine(t *testing.T) {
	var buf syncBuffer
	pp := NewProgressPrinter(&buf, ModeListCheck)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stats := NewStats()
	done := make(chan struct{})
	go func() {
		defer close(done)
		runProgressTicks(ctx, 5*time.Millisecond, stats, pp, nil)
	}()

	eventually(t, 2*time.Second, "the first progress line", func() bool { return len(linesOf(&buf)) >= 1 })
	if first := linesOf(&buf)[0]; rateOf(t, first) != 0 {
		t.Errorf("an idle run rates %v/s:\n%s", rateOf(t, first), first)
	}
	for i := 0; i < 100; i++ {
		stats.IncrListedObject()
	}

	// Lines printed before the increments were counted rate 0 and are
	// passed over: rated is the first line that rates the 100 objects.
	rated := -1
	eventually(t, 2*time.Second, "a line that rates the progress", func() bool {
		for i, l := range linesOf(&buf) {
			if rateOf(t, l) > 0 {
				rated = i
				return true
			}
		}
		return false
	})
	eventually(t, 2*time.Second, "the line after it", func() bool { return len(linesOf(&buf)) > rated+1 })
	cancel()
	waitClosed(t, done, "the ticker to stop")
	lines := linesOf(&buf)
	if got := rateOf(t, lines[rated+1]); got != 0 {
		t.Errorf("no progress since the previous line, so the next line must rate 0/s, got %v/s:\n%s", got, lines[rated+1])
	}
}

// TestProgressRunnerStopEndsTheTicker — Stop returns only once the ticker
// has exited: nothing is printed after it, so the summary cannot be
// interrupted by a late progress line.
func TestProgressRunnerStopEndsTheTicker(t *testing.T) {
	var buf syncBuffer
	pp := NewProgressPrinter(&buf, ModeBackup)
	r := StartProgress(2*time.Millisecond, NewStats(), pp, newWorkerPool("backup", 2))
	eventually(t, 2*time.Second, "a progress line", func() bool {
		return strings.Contains(buf.String(), "[progress]")
	})
	r.Stop()
	n := strings.Count(buf.String(), "\n")
	time.Sleep(20 * time.Millisecond)
	if got := strings.Count(buf.String(), "\n"); got != n {
		t.Errorf("progress lines were written after Stop: %d before, %d after", n, got)
	}
}

// gateWriter lets a test hold a write in progress: Write signals entered,
// then returns once release is closed.
type gateWriter struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *gateWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

// TestProgressRunnerStopWaitsForTheLineBeingWritten — Stop returns only
// once a progress line that is being written has been written, so what
// follows Stop (the summary) cannot be overtaken by it.
func TestProgressRunnerStopWaitsForTheLineBeingWritten(t *testing.T) {
	w := &gateWriter{entered: make(chan struct{}), release: make(chan struct{})}
	r := StartProgress(time.Millisecond, NewStats(), NewProgressPrinter(w, ModeBackup), newWorkerPool("backup", 1))
	waitClosed(t, w.entered, "a progress line to start being written")

	stopped := make(chan struct{})
	go func() {
		r.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while a progress line was still being written")
	case <-time.After(20 * time.Millisecond):
	}
	close(w.release)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return once the line was written")
	}
}
