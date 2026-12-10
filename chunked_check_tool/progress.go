package main

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"
)

// clockOrigin is the zero of the clock the request times are taken on.
// Durations come from time.Since on it, which uses the monotonic reading of
// time.Now: a step of the wall clock (an NTP correction, say) does not
// stretch or shrink how long a request is taken to have been open.
var clockOrigin = time.Now()

// monoNow is the time on that clock, in nanoseconds since the process
// started.
func monoNow() int64 { return int64(time.Since(clockOrigin)) }

// monoSince is how long ago a monoNow value was taken.
func monoSince(t int64) time.Duration { return time.Duration(monoNow() - t) }

// workerSlot is one worker's row in a workerPool. Only the worker that owns
// it writes to it — its loop for busy, its S3Client for req — and only the
// progress ticker reads it.
type workerSlot struct {
	// busy is 1 while the worker has a unit of work in hand (an object, a
	// directory) and 0 while it waits for the next one.
	busy atomic.Int64
	// req is when, on the monotonic clock (monoNow), the worker's client
	// sent the request that is still open; 0 when none is.
	req atomic.Int64
}

// workerPool is the activity table of one kind of worker (list, check or
// backup): one row per worker.
type workerPool struct {
	name  string
	slots []workerSlot
}

func newWorkerPool(name string, n int) *workerPool {
	return &workerPool{name: name, slots: make([]workerSlot, n)}
}

// begin marks worker i busy on a unit of work; end marks it waiting again.
func (p *workerPool) begin(i int) { p.slots[i].busy.Store(1) }
func (p *workerPool) end(i int)   { p.slots[i].busy.Store(0) }

// slot is worker i's row, for its S3Client to report open requests to.
func (p *workerPool) slot(i int) *workerSlot { return &p.slots[i] }

// activity reports how many of the pool's workers are busy and names those
// with a request open for inflightAfter or longer, as "check-3 (28s)".
func (p *workerPool) activity(inflightAfter time.Duration) (active int, inflight []string) {
	for i := range p.slots {
		s := &p.slots[i]
		if s.busy.Load() != 0 {
			active++
		}
		if since := s.req.Load(); since != 0 {
			if open := monoSince(since); open >= inflightAfter {
				inflight = append(inflight, fmt.Sprintf("%s-%d (%s)", p.name, i, open.Truncate(time.Second)))
			}
		}
	}
	return active, inflight
}

// QueueSnapshot is how much work is waiting in the two places work queues
// up: directories waiting to be listed, and objects (or backup tasks)
// waiting for a worker. The buffered channels of the result files are not
// part of it.
type QueueSnapshot struct {
	Prefix int // directories in the BFS queue (Queue.Len)
	ObjCh  int // tasks in the channel from the source to the workers (len(objCh))
}

// ProgressPrinter writes the progress line of a run. Only the progress
// ticker calls Print, one goroutine, so Print takes no lock of its own; it
// is not for concurrent callers. Other writers to w (the debug log) cannot
// land inside a line, because each Print is a single Write.
type ProgressPrinter struct {
	w     io.Writer
	mode  RunMode
	queue func() QueueSnapshot
	nodes func() NodeStatus
	// inflightAfter is how long a worker's request must be open before the
	// line names the worker.
	inflightAfter time.Duration
}

// NewProgressPrinter returns a printer that names a worker whose request
// has been open for defaultInflightThresholdSec; SetInflightAfter changes
// that.
func NewProgressPrinter(w io.Writer, mode RunMode) *ProgressPrinter {
	return &ProgressPrinter{w: w, mode: mode, inflightAfter: defaultInflightThresholdSec * time.Second}
}

// SetInflightAfter sets how long a worker's request must be open before the
// progress line names the worker (the inflight line). It is
// inflight_threshold_sec. Call it before the ticker starts.
//
// Requests normally take milliseconds — a LIST page, a range GET of at most 256 bytes,
// one part of a relayed multipart object — so one open this long is usually
// a worker not getting an answer. Each request counts on its own: a relayed
// multipart object is one PUT per part, so a long object made of short
// parts is never named. One case is named without anything being wrong: in
// backup mode a regular object is relayed as a single PUT for the whole
// upload, and that request is open for as long as the upload takes.
func (p *ProgressPrinter) SetInflightAfter(d time.Duration) {
	p.inflightAfter = d
}

// SetQueueSnapshotProvider injects a callback returning the current
// QueueSnapshot; the progress line calls it once per line. nil = the line
// does not name the queues. Set it before the ticker starts: the callback
// must not block (Queue.Len reads a counter and takes no lock, so a journal
// snapshot holding the queue lock does not hold up the progress line).
func (p *ProgressPrinter) SetQueueSnapshotProvider(fn func() QueueSnapshot) {
	p.queue = fn
}

// SetNodeStatusProvider injects a callback returning the current NodeStatus;
// the progress line calls it once per line and prints it as
// nodes_ok=<not isolated>/<total>. nil = the line has no nodes_ok. Set it
// before the ticker starts: the callback must not block (it reads a table
// of atomic counters). The answer is counts only — the line never names a
// node's address.
func (p *ProgressPrinter) SetNodeStatusProvider(fn func() NodeStatus) {
	p.nodes = fn
}

// Print writes one progress line: the run's counters, the rate since the
// previous line, each pool's share of busy workers (`check_active=14/16`:
// 14 of 16 check workers have an object in hand, the rest wait for one),
// how many nodes are not isolated (`nodes_ok=2/3`: 2 of the 3 endpoints
// have no worker in slow mode on them; counts only, never a node address;
// printed in every mode, and only when a node status provider is
// installed), and how much work waits in the queues (`q=pfx:42 obj:128`:
// directories to list, objects to check; the file-input modes have no
// directory queue and print `obj` alone). A worker whose request has been
// open for the printer's inflight threshold is named on a second line. The
// output is one Write, so nothing else writing to w can land in the middle
// of it.
//
// The line opens with the time it is printed (`2026/12/02 14:29:12
// [progress] …`), in the form the log package gives the other lines of
// run.log; the inflight line after it belongs to the same moment.
//
// The field set is mode-specific: the bucket modes print the list/check
// metrics, -check-file prints input consumption plus the check outcomes,
// -backup-file input consumption plus the relay outcomes. A nil pool is one
// the run does not have (no checkers in list-only mode); no queue provider
// means no `q=`, and no node status provider means no `nodes_ok`.
//
// The latency figures — list_avg_ms/list_max_ms, get_avg_ms/get_max_ms —
// are those of the current period (latency_window_sec, 60s by default) in
// every mode that prints them. Nothing is averaged over the whole run,
// where an early spike fades until it says nothing about how the storage
// behaves now.
func (p *ProgressPrinter) Print(snap StatsSnapshot, rate float64, pools ...*workerPool) {
	var b strings.Builder
	// It opens with the time it is printed, like its neighbours in run.log.
	b.WriteString(logTime())
	b.WriteByte(' ')
	switch p.mode {
	case ModeCheckFile:
		fmt.Fprintf(&b,
			"[progress] read=%d ok_obj=%d corrupt_obj=%d ok_mp=%d corrupt_mp=%d check_failed=%d mp_check_failed=%d get_calls=%d get_avg_ms=%.2f get_max_ms=%.2f",
			snap.ReadLines,
			snap.OkObjects, snap.CorruptedObjects,
			snap.OkMp, snap.CorruptedMp,
			snap.CheckFailed, snap.MpCheckFailed,
			snap.GetCalls, snap.GetLatencyAvgMs, snap.GetLatencyMaxMs)
	case ModeBackup:
		fmt.Fprintf(&b,
			"[progress] read=%d list_failed=%d backup_ok=%d backup_failed=%d backup_mismatch=%d get_calls=%d get_avg_ms=%.2f",
			snap.ReadLines,
			snap.ListFailed, snap.BackupOk, snap.BackupFailed,
			snap.BackupMismatch,
			snap.GetCalls, snap.GetLatencyAvgMs)
	default:
		fmt.Fprintf(&b,
			"[progress] list_all=%d list_obj=%d list_mp=%d ok_obj=%d corrupt_obj=%d ok_mp=%d corrupt_mp=%d list_failed=%d list_parse_failed=%d check_failed=%d mp_check_failed=%d list_calls=%d list_avg_ms=%.2f list_max_ms=%.2f get_calls=%d get_avg_ms=%.2f get_max_ms=%.2f",
			snap.ListedAll, snap.ListedObjects, snap.ListedMp,
			snap.OkObjects, snap.CorruptedObjects,
			snap.OkMp, snap.CorruptedMp,
			snap.ListFailed, snap.ListParseFailed, snap.CheckFailed,
			snap.MpCheckFailed,
			snap.ListCalls, snap.ListLatencyAvgMs, snap.ListLatencyMaxMs,
			snap.GetCalls, snap.GetLatencyAvgMs, snap.GetLatencyMaxMs)
	}
	fmt.Fprintf(&b, " (rate=%.0f/s)", rate)
	var inflight []string
	for _, pool := range pools {
		if pool == nil {
			continue
		}
		active, names := pool.activity(p.inflightAfter)
		fmt.Fprintf(&b, " %s_active=%d/%d", pool.name, active, len(pool.slots))
		inflight = append(inflight, names...)
	}
	if p.nodes != nil {
		st := p.nodes()
		fmt.Fprintf(&b, " nodes_ok=%d/%d", st.OK, st.Total)
	}
	if p.queue != nil {
		q := p.queue()
		if p.mode == ModeCheckFile || p.mode == ModeBackup {
			fmt.Fprintf(&b, " q=obj:%d", q.ObjCh)
		} else {
			fmt.Fprintf(&b, " q=pfx:%d obj:%d", q.Prefix, q.ObjCh)
		}
	}
	if len(inflight) > 0 {
		fmt.Fprintf(&b, "\n  inflight: %s", strings.Join(inflight, " "))
	}
	b.WriteByte('\n')

	io.WriteString(p.w, b.String())
}

// perSecond is how much a counter changed per second over elapsed. No time
// elapsed is no rate, not a division by zero.
func perSecond(cur, prev int64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(cur-prev) / elapsed.Seconds()
}

// progressCounter is the counter a mode's rate is taken from: the objects
// listed in the bucket modes, the input lines read in the file modes.
func progressCounter(mode RunMode, snap StatsSnapshot) int64 {
	switch mode {
	case ModeCheckFile, ModeBackup:
		return snap.ReadLines
	default:
		return snap.ListedAll
	}
}

// runProgressTicks prints one progress line every interval until ctx is
// cancelled. rate is the progress since the previous line, so the first line
// covers the time since the ticker started.
func runProgressTicks(ctx context.Context, interval time.Duration, stats *Stats, printer *ProgressPrinter, pools []*workerPool) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	prev, prevAt := stats.Snapshot(), time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			snap := stats.Snapshot()
			printer.Print(snap, perSecond(progressCounter(printer.mode, snap), progressCounter(printer.mode, prev), now.Sub(prevAt)), pools...)
			prev, prevAt = snap, now
		}
	}
}

// ProgressRunner owns the progress ticker's lifecycle.
type ProgressRunner struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// StartProgress prints a progress line every interval, which must be
// positive (secondsFromConfig sees to that for the config value).
//
// Stop it before the summary is written and before the run returns.
func StartProgress(interval time.Duration, stats *Stats, printer *ProgressPrinter, pools ...*workerPool) *ProgressRunner {
	ctx, cancel := context.WithCancel(context.Background())
	r := &ProgressRunner{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		runProgressTicks(ctx, interval, stats, printer, pools)
	}()
	return r
}

// Stop ends the ticker and returns once it has exited, so that no progress
// line follows: the summary is not interrupted by one, and whoever reads the
// output once the run has returned sees all of it. Calling it again is a
// no-op.
func (r *ProgressRunner) Stop() {
	r.cancel()
	<-r.done
}
