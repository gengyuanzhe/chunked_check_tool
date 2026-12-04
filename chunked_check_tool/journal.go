package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// journal.go — kill -9 resumable scan progress of an S3 listing: the progress
// table, the file format and the snapshot loop.
//
// list_checkpoint.txt is a full snapshot of what is not finished yet: every
// directory still in the queue, and every directory a worker has taken but
// not finished, with the pages it listed that the cursor has not passed
// yet: their objects are not all checked, or a page before them is not.
// Every checkpoint overwrites the file with the state as it is
// now (see writeJournalSnapshot). Nothing accumulates: a finished directory
// leaves the progress table at once and is simply absent from the next
// snapshot. After a kill -9 the next run reads the file back and goes on
// from there; that reading is the resume, in journal_resume.go: directory
// rows go straight into the queue, listed rows into the lister's table of
// listed pages.
//
// Every error direction is "recovery redoes work" — never "objects silently
// skipped". The design is
// docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md
// (§2 lists what counts as failure, §5.6 the three orderings that prevent
// it).

// listCheckpointName is the file a scan keeps in its result directory: the
// snapshot of what is not finished yet. A -resume-list run reads it from the
// result directory of the scan it goes on from.
const listCheckpointName = "list_checkpoint.txt"

type journalEventKind int

const (
	journalEventDiscovered journalEventKind = iota
	journalEventCursor
	// journalEventListed is a page that was listed and that the cursor has
	// not passed yet: its objects are not all checked, or a page before it
	// is not complete. Its row is
	// listed<prefix><start marker><end marker>: the page was requested from the
	// start marker, and the end marker is the one it returned (empty when it
	// was the last page). A resume skips the page's sub-prefixes only when it
	// lists a page with both markers the same (see Lister.AddListedPage).
	//
	// "done", the verb of the append-only format this replaces, is not a
	// verb here: a finished directory is absent from a snapshot, never
	// announced. A file that carries a done row is not a snapshot, and
	// parsing it fails rather than resuming some unknown part of the bucket.
	journalEventListed
)

// journalEvent is one parsed journal line. Prefix, Marker and Next are the raw
// (unescaped) forms: the line format escapes them (boundary B — they
// are server fields: prefix comes from LIST CommonPrefixes, V1 markers are
// real keys), so the \x1f split is unambiguous for ANY prefix/marker,
// including ones containing '|', '\n' or \x1f itself.
type journalEvent struct {
	Kind   journalEventKind
	Prefix string
	// Marker is where a cursor row resumes listing, and the start marker of a
	// listed row's page. Next is a listed row's end marker only.
	Marker string
	Next   string
}

// unescapeJournalField decodes one escaped field of a row. verb and name
// only say which field an invalid escape is in. The error does not name the
// journal: its only caller's error is wrapped as "journal <path> line <n>".
func unescapeJournalField(verb, name, esc string) (string, error) {
	s, err := url.QueryUnescape(esc)
	if err != nil {
		return "", fmt.Errorf("%s %s invalid escape %q: %w", verb, name, esc, err)
	}
	return s, nil
}

func parseJournalLine(line string) (journalEvent, error) {
	verb, rest, ok := strings.Cut(line, rowSep)
	if !ok {
		return journalEvent{}, fmt.Errorf("journal line has no verb separator: %q", line)
	}
	switch verb {
	case "discovered":
		// Exactly one field, like a cursor row's two: an escaped field never
		// contains \x1f, so a second one is damage, not a longer prefix.
		if strings.Contains(rest, rowSep) {
			return journalEvent{}, fmt.Errorf("%s line wants only a prefix: %q", verb, line)
		}
		prefix, err := unescapeJournalField(verb, "prefix", rest)
		if err != nil {
			return journalEvent{}, err
		}
		return journalEvent{Kind: journalEventDiscovered, Prefix: prefix}, nil
	case "cursor":
		// Exactly two fields, like a listed row's three: an escaped field
		// never contains \x1f, so a third one is damage, not a longer marker.
		fields := strings.Split(rest, rowSep)
		if len(fields) != 2 {
			return journalEvent{}, fmt.Errorf("%s line wants a prefix and a marker: %q", verb, line)
		}
		prefix, err := unescapeJournalField(verb, "prefix", fields[0])
		if err != nil {
			return journalEvent{}, err
		}
		marker, err := unescapeJournalField(verb, "marker", fields[1])
		if err != nil {
			return journalEvent{}, err
		}
		return journalEvent{Kind: journalEventCursor, Prefix: prefix, Marker: marker}, nil
	case "listed":
		// Exactly three fields, the last one empty for a last page. An
		// escaped field never contains \x1f, so any other count is damage.
		fields := strings.Split(rest, rowSep)
		if len(fields) != 3 {
			return journalEvent{}, fmt.Errorf("%s line wants a prefix, a start marker and an end marker: %q", verb, line)
		}
		prefix, err := unescapeJournalField(verb, "prefix", fields[0])
		if err != nil {
			return journalEvent{}, err
		}
		start, err := unescapeJournalField(verb, "start marker", fields[1])
		if err != nil {
			return journalEvent{}, err
		}
		next, err := unescapeJournalField(verb, "end marker", fields[2])
		if err != nil {
			return journalEvent{}, err
		}
		return journalEvent{Kind: journalEventListed, Prefix: prefix, Marker: start, Next: next}, nil
	default:
		return journalEvent{}, fmt.Errorf("unknown journal verb %q", verb)
	}
}

// formatJournalEvent renders one row. marker is the marker of a cursor row and
// the start marker of a listed row; next is a listed row's end marker and is
// ignored by the other kinds.
func formatJournalEvent(prefix, marker, next string, kind journalEventKind) string {
	esc := escapeServerField(prefix)
	switch kind {
	case journalEventDiscovered:
		return "discovered" + rowSep + esc
	case journalEventCursor:
		return "cursor" + rowSep + esc + rowSep + escapeServerField(marker)
	default:
		return "listed" + rowSep + esc + rowSep + escapeServerField(marker) + rowSep + escapeServerField(next)
	}
}

// JournalTracker is the progress table: the directories a worker has taken
// out of the queue and not finished yet. It is a pure accounting
// side-channel: nothing in the scan pipeline blocks on it.
//
// The completion position of a prefix is the highest page seq whose objects
// have ALL reported terminal (checker Handle returned, result line pushed
// into an output channel) — consecutive from page 0. The marker the journal
// persists is the one listing resumes from: the next marker AT that position,
// or the marker the prefix was started with when no page has completed yet.
// Because the position never crosses a page with unreported objects, that
// marker always sits before the first page whose results may not be on disk
// yet, so recovery re-lists from there at worst. That is the load-bearing
// safety property — see TestTrackerFrozenOnPartialPage.
//
// A prefix can be taken twice in one run (see RegisterPage). Both listings'
// pages share the one seq line, each starting where its own request started.
// The position still yields a safe marker: the pages of one listing are
// registered in order and the position cannot pass a page that is not
// complete, so every page before the position's page in that same listing is
// complete. If that page belongs to the listing taken with a cursor, the
// pages before the cursor were finished by the run that wrote it; if it
// belongs to the one taken from the top, they were finished in this run.
// The listed rows keep the two listings apart (see Snapshot).
//
// Memory: the table holds only taken, unfinished prefixes. A prefix leaves
// it the moment it is finished (see isDone), so the table does not grow
// with the scan — it is as large as the listing concurrency, plus the
// prefixes whose listing failed. The journal file carries the rest of the
// unfinished work (the queue).
type JournalTracker struct {
	mu sync.Mutex
	// states holds the prefixes a worker has taken out of the queue and
	// not finished.
	states map[string]*journalPrefixState
}

type journalPrefixState struct {
	// baseMarker is where the listing taken last starts; it is the
	// resumeMarker only while no page has completed (see resumeMarker).
	baseMarker     string
	paginationDone bool
	maxSeq         int32            // highest registered page seq
	position       int32            // highest page seq fully terminal, consecutive from 0; -1 = none
	outstanding    map[int32]int    // pageSeq -> terminals still expected
	nextMarkers    map[int32]string // pageSeq -> the page's returned next marker; kept for seq >= position
	startMarkers   map[int32]string // pageSeq -> the marker the page's request started from; kept for seq > position
}

func NewJournalTracker() *JournalTracker {
	return &JournalTracker{states: make(map[string]*journalPrefixState)}
}

func (t *JournalTracker) stateFor(prefix string) *journalPrefixState {
	st, ok := t.states[prefix]
	if !ok {
		st = &journalPrefixState{
			maxSeq:       -1,
			position:     -1,
			outstanding:  make(map[int32]int),
			nextMarkers:  make(map[int32]string),
			startMarkers: make(map[int32]string),
		}
		t.states[prefix] = st
	}
	return st
}

// StartPrefix records that a worker took prefix out of the queue and lists
// it from marker ("" = from the top). Called under the queue lock, in the
// same step that removes the prefix from the queue: the prefix goes from
// the queue straight into the table, and is never in neither place. A
// snapshot taken in that gap would lose the prefix and everything under it.
// marker is where this listing starts and the resumeMarker while no page of
// the prefix has completed (see resumeMarker). The prefix can already be in
// the table, taken a second time (see RegisterPage); marker is then replaced,
// so a prefix with no complete page resumes from the listing taken last:
// from the top, or from a cursor whose earlier pages the run that wrote it
// finished. Either repeats at most.
func (t *JournalTracker) StartPrefix(prefix, marker string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stateFor(prefix).baseMarker = marker
}

// RegisterPage records a successfully listed page: requested from
// startMarker ("" = the top), it returned nextMarker, and its objCount objects
// will report terminal states. The count is the FULL page length, registered
// once: the page is complete only when every one of them has reported.
// Returns the page seq tasks must carry for their Terminal reports.
//
// The start marker is recorded per page rather than taken as the previous
// page's end because the prefix can be listed twice in one run: the server's
// paging bug returns the same common prefix on a later page, and a resume
// queues the sub-directories of a page whose boundary moved, some of which
// already have a row of their own. The queue then holds the prefix twice and
// two workers list it, one from the cursor and one from the top. Their pages
// share this seq line, interleaved, so the previous page's end marker can be
// the other listing's. A listed row with such a start names a page that was
// never listed, and a resume whose page boundary moved could match it and
// skip sub-directories it never saw
// (TestTrackerKeepsTwoListingsOfOnePrefixApart).
func (t *JournalTracker) RegisterPage(prefix, startMarker string, objCount int, nextMarker string) int32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.stateFor(prefix)
	st.maxSeq++
	seq := st.maxSeq
	st.outstanding[seq] = objCount
	st.startMarkers[seq] = startMarker
	st.nextMarkers[seq] = nextMarker
	st.advance()
	return seq
}

// Terminal reports one object finished processing. Late or duplicate
// reports are ignored (safe direction: at most they delay the position).
// The report that completes the prefix's last page removes the prefix from
// the table.
func (t *JournalTracker) Terminal(prefix string, seq int32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.states[prefix]
	if !ok {
		return
	}
	if n, ok := st.outstanding[seq]; ok && n > 0 {
		st.outstanding[seq] = n - 1
	}
	st.advance()
	if st.isDone() {
		delete(t.states, prefix)
	}
}

// MarkPaginationDone records that the prefix's listing returned next=="".
// It removes the prefix from the table when every page is already complete.
// A prefix whose listing failed never gets here and stays: it is not
// finished, so every snapshot keeps it and a resume lists it again.
func (t *JournalTracker) MarkPaginationDone(prefix string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if st, ok := t.states[prefix]; ok {
		st.paginationDone = true
		if st.isDone() {
			delete(t.states, prefix)
		}
	}
}

// advance moves the completion position forward while consecutive pages
// are fully terminal, discarding the bookkeeping it passes (bounded memory).
// What it keeps is exactly what resumeMarker and Snapshot read: the next
// marker of the page at the position, and both markers of the pages after it.
func (st *journalPrefixState) advance() {
	for st.position < st.maxSeq && st.outstanding[st.position+1] == 0 {
		st.position++
		delete(st.outstanding, st.position)
		delete(st.nextMarkers, st.position-1)
		delete(st.startMarkers, st.position)
	}
}

// resumeMarker returns the marker listing should resume from: the next marker
// of the last fully-terminal page, or the marker of the listing taken last
// (StartPrefix) when no page has completed. "" means "from the top".
func (st *journalPrefixState) resumeMarker() string {
	if st.position >= 0 {
		return st.nextMarkers[st.position]
	}
	return st.baseMarker
}

// isDone reports pagination ended with every page terminal. It is what
// takes a prefix out of the table, so it is checked wherever either of the
// two conditions can become true last: Terminal and MarkPaginationDone.
func (st *journalPrefixState) isDone() bool {
	return st.paginationDone && st.maxSeq >= 0 && st.position == st.maxSeq
}

// journalListedPage is one page that was listed and that the cursor has not
// passed yet (see journalInFlight.Listed): the marker its request started
// from and the marker it returned ("" when it was the last page). A resume
// skips the page's sub-prefixes only when it lists a page with both the
// same (see Lister.AddListedPage).
type journalListedPage struct {
	Start string
	Next  string
}

type journalInFlight struct {
	Prefix string
	Marker string // where listing resumes; "" = from the top
	// Listed holds the pages the cursor has not passed yet, in page order:
	// listed, and either incomplete or waiting behind an incomplete page. nil
	// when there are none.
	Listed []journalListedPage
}

// journalSnapshot is the progress table's part of a journal file: one row
// per taken, unfinished prefix. The queue is the other part (see
// writeJournalSnapshot).
type journalSnapshot struct {
	InFlight []journalInFlight // sorted by Prefix
}

// Snapshot takes the progress table as it is now. Call before flushing the
// result files, write the file after (see writeJournalSnapshot): a terminal
// is counted after its result line was pushed, so everything counted here
// was pushed before the flush started and is on disk by the time the file
// appears.
//
// Marker is where the prefix's listing resumes. Listed holds the pages the
// cursor has not passed yet — the pages a resume lists again: listed, and
// either incomplete or waiting behind an incomplete page — each with the
// marker its own request started from and the marker it returned, in the order
// they were registered. The start is the recorded one, never the previous
// page's end: when the prefix is listed twice in one run the two listings'
// pages interleave here, and the previous page's end marker belongs to the
// other listing (see RegisterPage).
func (t *JournalTracker) Snapshot() journalSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	var snap journalSnapshot
	for prefix, st := range t.states {
		e := journalInFlight{Prefix: prefix, Marker: st.resumeMarker()}
		for seq := st.position + 1; seq <= st.maxSeq; seq++ {
			e.Listed = append(e.Listed, journalListedPage{Start: st.startMarkers[seq], Next: st.nextMarkers[seq]})
		}
		snap.InFlight = append(snap.InFlight, e)
	}
	sort.Slice(snap.InFlight, func(i, j int) bool {
		return snap.InFlight[i].Prefix < snap.InFlight[j].Prefix
	})
	return snap
}

// trackedPrefixes reports how many prefixes the table holds (test hook).
func (t *JournalTracker) trackedPrefixes() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.states)
}

// resultFlusher is what a checkpoint needs from the result files: every
// result line handed over so far is written to the disk. The scan's
// snapshot here and the row checkpoints of the two list modes
// (backup_checkpoint.go) both ask for it before they record progress.
// *Output in production, a stand-in in tests of the checkpoint files alone.
type resultFlusher interface{ FlushAndSync() error }

// journalFileSync fsyncs the temp file that is about to become list_checkpoint.txt.
// journalDirSync fsyncs the directory after the rename, so that the new
// file is what the name points to after a power loss too. Both are vars so
// tests can observe the calls and fail them (the outputFlushInterval
// precedent).
//
// Not every filesystem lets a directory be fsynced. That is why
// journalDirSync failing is only logged: the rename has already put the
// snapshot in place, and a rename lost to a power loss leaves the previous
// snapshot, which is whole and behind the result files, never ahead.
var journalFileSync = func(f *os.File) error { return f.Sync() }

var journalDirSync = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return err
	}
	return d.Close()
}

// writeSnapshotLines writes the rows of one snapshot to w: one row per
// queued item, in queue order, then each in-flight prefix's row followed by
// its listed rows. A queued item with no marker, and an in-flight prefix
// with nothing to resume from, are discovered rows; otherwise cursor rows.
// Returns the number of bytes written.
func writeSnapshotLines(w io.Writer, items []string, snap journalSnapshot) (int64, error) {
	var n int64
	writeRow := func(row string) error {
		written, err := io.WriteString(w, row+"\n")
		n += int64(written)
		return err
	}
	for _, item := range items {
		prefix, marker := splitQueueItem(item)
		kind := journalEventDiscovered
		if marker != "" {
			kind = journalEventCursor
		}
		if err := writeRow(formatJournalEvent(prefix, marker, "", kind)); err != nil {
			return n, err
		}
	}
	for _, e := range snap.InFlight {
		kind := journalEventDiscovered
		if e.Marker != "" {
			kind = journalEventCursor
		}
		if err := writeRow(formatJournalEvent(e.Prefix, e.Marker, "", kind)); err != nil {
			return n, err
		}
		for _, p := range e.Listed {
			if err := writeRow(formatJournalEvent(e.Prefix, p.Start, p.Next, journalEventListed)); err != nil {
				return n, err
			}
		}
	}
	return n, nil
}

// writeJournalSnapshot replaces journalPath with a snapshot of the scan as
// it is now, in this order:
//
//  1. Open journalPath+".tmp" (outside the queue lock).
//  2. Under the queue lock, so that the queue and the progress table
//     describe one instant (a prefix leaves the queue and enters the table
//     under that same lock, see JournalTracker.StartPrefix):
//     take the table's snapshot, flush and fsync the result files, write
//     the rows to the temp file, fsync it, rename it over journalPath.
//  3. Close the temp file, then fsync the directory.
//
// The table is read before the result files are flushed and the file is
// renamed after: a page the snapshot shows as complete has its results on
// disk by the time the file appears. The rename is the last step, so the
// file is always one whole snapshot — a reader, and a resume, never sees a
// half-written one.
//
// Any error before the rename leaves the previous snapshot untouched. The
// temp file is removed and the error returned with its cause; the caller
// logs it. journalDirSync failing is not one: the snapshot is in place, so
// it is logged here and nil is returned. A success is logged here too, with
// the numbers an operator wants on a 100M-directory bucket.
func writeJournalSnapshot(journalPath string, q *Queue, tr *JournalTracker, out resultFlusher) error {
	tmpPath := journalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("open %s: %w", tmpPath, err)
	}
	start := time.Now()
	var queued, inFlight, written int64
	err = q.snapshot(func(items []string) error {
		snap := tr.Snapshot()
		if err := out.FlushAndSync(); err != nil {
			return fmt.Errorf("flush results: %w", err)
		}
		w := bufio.NewWriterSize(f, 64*1024)
		n, err := writeSnapshotLines(w, items, snap)
		if err != nil {
			return fmt.Errorf("write %s: %w", tmpPath, err)
		}
		if err := w.Flush(); err != nil {
			return fmt.Errorf("write %s: %w", tmpPath, err)
		}
		if err := journalFileSync(f); err != nil {
			return fmt.Errorf("fsync %s: %w", tmpPath, err)
		}
		if err := os.Rename(tmpPath, journalPath); err != nil {
			return fmt.Errorf("rename %s to %s: %w", tmpPath, journalPath, err)
		}
		queued, inFlight, written = int64(len(items)), int64(len(snap.InFlight)), n
		return nil
	})
	closeErr := f.Close()
	if err != nil {
		if rmErr := os.Remove(tmpPath); rmErr != nil {
			log.Printf("journal: remove %s after a failed snapshot: %v", tmpPath, rmErr)
		}
		return err
	}
	if closeErr != nil {
		// The rename already published the snapshot; the close came after.
		log.Printf("journal: close %s: %v (the snapshot is in place)", tmpPath, closeErr)
	}
	log.Printf("journal: snapshot %s: queued=%d in_flight=%d bytes=%d took=%s",
		journalPath, queued, inFlight, written, time.Since(start).Round(time.Millisecond))
	dir := filepath.Dir(journalPath)
	if err := journalDirSync(dir); err != nil {
		log.Printf("journal: fsync directory %s: %v (the snapshot is in place)", dir, err)
	}
	return nil
}

// snapshotNow writes one snapshot and logs the outcome. A failed snapshot
// keeps the previous file, so the scan is exactly as resumable as it was —
// unless there is no previous file yet: when the first snapshot of a run
// fails there is nothing to keep, and the log says so instead of pointing
// at a file that does not exist.
//
// Each failure is also counted in stats, which prints the count in the
// summary as journal_snapshot_failed. That line is the only trace of the
// failures outside run.log: the scan itself is not affected and ends with
// ordinary numbers, so a run whose every snapshot failed — a disk that
// filled up, say — looks like any other.
func snapshotNow(journalPath string, q *Queue, tr *JournalTracker, out resultFlusher, stats *Stats) {
	if err := writeJournalSnapshot(journalPath, q, tr, out); err != nil {
		stats.IncrJournalSnapshotFailed()
		note := "the previous snapshot is kept"
		if _, statErr := os.Stat(journalPath); os.IsNotExist(statErr) {
			note = "no snapshot exists yet"
		}
		log.Printf("journal: snapshot %s: %v (%s)", journalPath, err, note)
	}
}

// runJournalCheckpoints writes one snapshot at once, then one every
// interval, and one last one when ctx is cancelled.
//
// Lifecycle: cancel ctx after listing and checking have fully finished and
// BEFORE out.Close() — FlushAndSync must never meet closed channels.
//
// interval is the time between two ticks: list_checkpoint_interval_sec.
func runJournalCheckpoints(ctx context.Context, q *Queue, tr *JournalTracker, out resultFlusher, stats *Stats, journalPath string, interval time.Duration) {
	snapshotNow(journalPath, q, tr, out, stats)
	snapshotLoop(ctx, q, tr, out, stats, journalPath, interval)
}

// snapshotLoop writes a snapshot every interval until ctx is cancelled,
// then one last one and returns.
func snapshotLoop(ctx context.Context, q *Queue, tr *JournalTracker, out resultFlusher, stats *Stats, journalPath string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			snapshotNow(journalPath, q, tr, out, stats)
			return
		case <-ticker.C:
			snapshotNow(journalPath, q, tr, out, stats)
		}
	}
}

// JournalRunner owns the checkpoint loop's lifecycle.
type JournalRunner struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// StartJournalCheckpoints writes the first snapshot in the calling
// goroutine and returns once it is done, so the seeds are on disk before
// the scan goes on rather than at the first tick. It then runs the loop: a
// snapshot every interval, and a last one when Stop is called.
//
// Call it after seeding. A -resume-list run reads its seeds from the
// killed run's journal file, which is this run's journal path whenever both
// runs share an output dir; the loop's first snapshot must not overwrite
// that file while it is still being read.
func StartJournalCheckpoints(q *Queue, tr *JournalTracker, out *Output, stats *Stats, journalPath string, interval time.Duration) *JournalRunner {
	ctx, cancel := context.WithCancel(context.Background())
	r := &JournalRunner{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	snapshotNow(journalPath, q, tr, out, stats)
	go func() {
		defer close(r.done)
		snapshotLoop(ctx, q, tr, out, stats, journalPath, interval)
	}()
	return r
}

// Stop cancels the loop and waits for its final snapshot to finish. Call
// after listing/checking are fully done and BEFORE out.Close().
func (r *JournalRunner) Stop() {
	r.cancel()
	<-r.done
}
