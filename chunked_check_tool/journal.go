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

// journal.go — kill-9 resumable scan progress for Mode 2.
//
// The journal is a full snapshot of what is not finished yet: every
// directory still in the queue, and every directory a worker has taken but
// not finished, with the pages that were listed but whose objects are not
// all checked. Every checkpoint overwrites journal.txt with the state as it
// is now (see writeJournalSnapshot); on a kill -9, replaying the file
// rebuilds the queue and the scan resumes from it. Nothing accumulates: a
// finished directory leaves the progress table at once and is simply absent
// from the next snapshot. Every error direction is "recovery redoes work" —
// never "objects silently skipped" (spec §6).

type journalEventKind int

const (
	journalEventDiscovered journalEventKind = iota
	journalEventCursor
	// journalEventListed is a page that was listed but is not complete. Its
	// row has the same field shape as a cursor row; the token is the page's
	// start token.
	//
	// "done", the verb of the append-only format this replaces, is not a
	// verb here: a finished directory is absent from a snapshot, never
	// announced. A file that carries a done row is not a snapshot, and
	// parsing it fails rather than resuming some unknown part of the bucket.
	journalEventListed
)

// journalEvent is one parsed journal line. Prefix and token are the raw
// (unescaped) forms: the line format QueryEscapes both (boundary B — they
// are server fields: prefix comes from LIST CommonPrefixes, V1 tokens are
// real keys), so the \x1f split is unambiguous for ANY prefix/token,
// including ones containing '|', '\n' or \x1f itself.
type journalEvent struct {
	Kind   journalEventKind
	Prefix string
	Token  string
}

// journalState is the replayed state of one prefix: whether it is in the
// journal at all, and the token its listing resumes from ("" = from the
// top).
type journalState struct {
	Discovered bool
	Token      string
}

func parseJournalLine(line string) (journalEvent, error) {
	verb, rest, ok := strings.Cut(line, rowSep)
	if !ok {
		return journalEvent{}, fmt.Errorf("journal line has no verb separator: %q", line)
	}
	var kind journalEventKind
	switch verb {
	case "discovered":
		prefix, err := url.QueryUnescape(rest)
		if err != nil {
			return journalEvent{}, fmt.Errorf("journal %s prefix invalid escape %q: %w", verb, rest, err)
		}
		return journalEvent{Kind: journalEventDiscovered, Prefix: prefix}, nil
	case "cursor":
		kind = journalEventCursor
	case "listed":
		kind = journalEventListed
	default:
		return journalEvent{}, fmt.Errorf("unknown journal verb %q", verb)
	}
	prefixEsc, tokenEsc, hasTok := strings.Cut(rest, rowSep)
	if !hasTok {
		return journalEvent{}, fmt.Errorf("%s line has no token separator: %q", verb, line)
	}
	prefix, err := url.QueryUnescape(prefixEsc)
	if err != nil {
		return journalEvent{}, fmt.Errorf("%s prefix invalid escape %q: %w", verb, prefixEsc, err)
	}
	token, err := url.QueryUnescape(tokenEsc)
	if err != nil {
		return journalEvent{}, fmt.Errorf("%s token invalid escape %q: %w", verb, tokenEsc, err)
	}
	return journalEvent{Kind: kind, Prefix: prefix, Token: token}, nil
}

func formatJournalEvent(prefix, token string, kind journalEventKind) string {
	esc := url.QueryEscape(prefix)
	switch kind {
	case journalEventDiscovered:
		return "discovered" + rowSep + esc
	case journalEventCursor:
		return "cursor" + rowSep + esc + rowSep + url.QueryEscape(token)
	default:
		return "listed" + rowSep + esc + rowSep + url.QueryEscape(token)
	}
}

// ReplayJournal reads a journal file into the per-prefix state table. A
// file that does not end with a newline is not a snapshot this tool wrote —
// rows are written to a temp file that is fsynced and renamed whole — so
// something else damaged it, and replay fails: it cannot tell which rows
// are missing. A structurally malformed line anywhere fails loudly for the
// same reason: the journal is machine-written, so a bad line means real
// damage.
func ReplayJournal(path string) (map[string]journalState, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open journal %q: %w", path, err)
	}
	defer f.Close()
	if fi, statErr := f.Stat(); statErr == nil && fi.Size() > 0 {
		b := make([]byte, 1)
		if _, readErr := f.ReadAt(b, fi.Size()-1); readErr == nil && b[0] != '\n' {
			return nil, fmt.Errorf("journal %q ends with a torn line", path)
		}
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	states := make(map[string]journalState)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		if err := applyJournalEvent(states, scanner.Text()); err != nil {
			return nil, fmt.Errorf("journal line %d: %w", lineNum, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan journal %q: %w", path, err)
	}
	return states, nil
}

// applyJournalEvent folds one journal row into the state table. Only a
// cursor row carries a token: a listed row says a page was listed, which the
// resume does not act on — it lists every unfinished page again.
func applyJournalEvent(states map[string]journalState, line string) error {
	ev, err := parseJournalLine(line)
	if err != nil {
		return err
	}
	st := states[ev.Prefix]
	st.Discovered = true
	if ev.Kind == journalEventCursor {
		st.Token = ev.Token
	}
	states[ev.Prefix] = st
	return nil
}

// JournalTracker is the progress table: the directories a worker has taken
// out of the queue and not finished yet. It is a pure accounting
// side-channel: nothing in the scan pipeline blocks on it.
//
// The completion position of a prefix is the highest page seq whose objects
// have ALL reported terminal (checker Handle returned, result line pushed
// into an output channel) — consecutive from page 0. The token the journal
// persists is the one listing resumes from: the next token AT that position
// (the start of the first page that is not complete), or the token the
// prefix was started with when no page has completed yet. Because the
// position never crosses a page with unreported objects, that token always
// sits before the first page whose results may not be on disk yet, so
// recovery re-lists from there at worst. That is the load-bearing safety
// property — see TestTrackerFrozenOnPartialPage.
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
	baseToken      string
	paginationDone bool
	maxSeq         int32            // highest registered page seq
	position       int32            // highest page seq fully terminal, consecutive from 0; -1 = none
	outstanding    map[int32]int    // pageSeq -> terminals still expected
	nextTokens     map[int32]string // pageSeq -> the page's returned next token; kept for seq >= position
}

func NewJournalTracker() *JournalTracker {
	return &JournalTracker{states: make(map[string]*journalPrefixState)}
}

func (t *JournalTracker) stateFor(prefix string) *journalPrefixState {
	st, ok := t.states[prefix]
	if !ok {
		st = &journalPrefixState{
			maxSeq:      -1,
			position:    -1,
			outstanding: make(map[int32]int),
			nextTokens:  make(map[int32]string),
		}
		t.states[prefix] = st
	}
	return st
}

// StartPrefix records that a worker took prefix out of the queue and lists
// it from token ("" = from the top). Called under the queue lock, in the
// same step that removes the prefix from the queue: the prefix goes from
// the queue straight into the table, and is never in neither place. A
// snapshot taken in that gap would lose the prefix and everything under it.
// token is the start token of the prefix's first page.
func (t *JournalTracker) StartPrefix(prefix, token string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stateFor(prefix).baseToken = token
}

// RegisterPage records a successfully listed page: objCount objects will
// report terminal states, nextToken is the page's returned continuation.
// The count is the FULL page length, registered once: the page is complete
// only when every one of them has reported.
// Returns the page seq tasks must carry for their Terminal reports.
func (t *JournalTracker) RegisterPage(prefix string, objCount int, nextToken string) int32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.stateFor(prefix)
	st.maxSeq++
	seq := st.maxSeq
	st.outstanding[seq] = objCount
	st.nextTokens[seq] = nextToken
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
// What it keeps is exactly what Snapshot reads: the next tokens of the
// pages from position on.
func (st *journalPrefixState) advance() {
	for st.position < st.maxSeq && st.outstanding[st.position+1] == 0 {
		st.position++
		delete(st.outstanding, st.position)
		delete(st.nextTokens, st.position-1)
	}
}

// continuation returns the token listing should resume from: the next token
// of the last fully-terminal page, or the start token when no page has
// completed. "" means "from the top".
func (st *journalPrefixState) continuation() string {
	if st.position >= 0 {
		return st.nextTokens[st.position]
	}
	return st.baseToken
}

// isDone reports pagination ended with every page terminal. It is what
// takes a prefix out of the table, so it is checked wherever either of the
// two conditions can become true last: Terminal and MarkPaginationDone.
func (st *journalPrefixState) isDone() bool {
	return st.paginationDone && st.maxSeq >= 0 && st.position == st.maxSeq
}

type journalInFlight struct {
	Prefix string
	Token  string   // where listing resumes; "" = from the top
	Listed []string // start tokens of the listed pages that are not complete, in page order; nil when none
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
// Token is where the prefix's listing resumes. Listed holds the start
// token of every page from there on that was listed already — the pages a
// resume lists again. Page 0 starts at the token StartPrefix was given,
// page n at the next token page n-1 returned.
func (t *JournalTracker) Snapshot() journalSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	var snap journalSnapshot
	for prefix, st := range t.states {
		e := journalInFlight{Prefix: prefix, Token: st.continuation()}
		for seq := st.position + 1; seq <= st.maxSeq; seq++ {
			tok := st.baseToken
			if seq > 0 {
				tok = st.nextTokens[seq-1]
			}
			e.Listed = append(e.Listed, tok)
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

// resultFlusher is what a snapshot needs from the result files: *Output in
// production, a stand-in in tests of the journal file alone.
type resultFlusher interface{ FlushAndSync() error }

// journalFileSync fsyncs the temp file that is about to become journal.txt.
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
// its listed rows. A queued item with no token, and an in-flight prefix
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
		prefix, token := splitQueueItem(item)
		kind := journalEventDiscovered
		if token != "" {
			kind = journalEventCursor
		}
		if err := writeRow(formatJournalEvent(prefix, token, kind)); err != nil {
			return n, err
		}
	}
	for _, e := range snap.InFlight {
		kind := journalEventDiscovered
		if e.Token != "" {
			kind = journalEventCursor
		}
		if err := writeRow(formatJournalEvent(e.Prefix, e.Token, kind)); err != nil {
			return n, err
		}
		for _, tok := range e.Listed {
			if err := writeRow(formatJournalEvent(e.Prefix, tok, journalEventListed)); err != nil {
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
		os.Remove(tmpPath)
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
// keeps the previous file, so the scan is exactly as resumable as it was.
func snapshotNow(journalPath string, q *Queue, tr *JournalTracker, out resultFlusher) {
	if err := writeJournalSnapshot(journalPath, q, tr, out); err != nil {
		log.Printf("journal: snapshot %s: %v (the previous snapshot is kept)", journalPath, err)
	}
}

// runJournalCheckpoints writes one snapshot at once, then one every
// interval, and one last one when ctx is cancelled.
//
// Lifecycle: cancel ctx after listing and checking have fully finished and
// BEFORE out.Close() — FlushAndSync must never meet closed channels.
//
// interval is the time between two ticks: journal_checkpoint_interval_sec.
func runJournalCheckpoints(ctx context.Context, q *Queue, tr *JournalTracker, out resultFlusher, journalPath string, interval time.Duration) {
	snapshotNow(journalPath, q, tr, out)
	snapshotLoop(ctx, q, tr, out, journalPath, interval)
}

// snapshotLoop writes a snapshot every interval until ctx is cancelled,
// then one last one and returns.
func snapshotLoop(ctx context.Context, q *Queue, tr *JournalTracker, out resultFlusher, journalPath string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			snapshotNow(journalPath, q, tr, out)
			return
		case <-ticker.C:
			snapshotNow(journalPath, q, tr, out)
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
// Call it after seeding. A -resume-journal run reads its seeds from the
// killed run's journal file, which is this run's journal path whenever both
// runs share an output dir; the loop's first snapshot must not overwrite
// that file while it is still being read.
func StartJournalCheckpoints(q *Queue, tr *JournalTracker, out *Output, journalPath string, interval time.Duration) *JournalRunner {
	ctx, cancel := context.WithCancel(context.Background())
	r := &JournalRunner{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	snapshotNow(journalPath, q, tr, out)
	go func() {
		defer close(r.done)
		snapshotLoop(ctx, q, tr, out, journalPath, interval)
	}()
	return r
}

// Stop cancels the loop and waits for its final snapshot to finish. Call
// after listing/checking are fully done and BEFORE out.Close().
func (r *JournalRunner) Stop() {
	r.cancel()
	<-r.done
}

// loadJournalForResume reads and sanity-checks a journal for resuming. An
// empty journal means the run died before its first checkpoint (with the
// loop's immediate startup checkpoint, that takes a kill within the very
// first moments) or the path is wrong: silently scanning nothing would look
// like a completed scan, so fail with guidance to re-run the original
// command instead.
func loadJournalForResume(path string) (map[string]journalState, error) {
	states, err := ReplayJournal(path)
	if err != nil {
		return nil, err
	}
	if len(states) == 0 {
		return nil, fmt.Errorf("journal %q has no entries: the run died before its first checkpoint or the path is wrong — re-run the original scan command", path)
	}
	return states, nil
}

// seedFromJournal seeds the BFS from a replayed journal state table: cursor
// entries continue from their token, anything else lists from the top.
// Returns whether anything was seeded (drives the empty-queue close, same
// as the other seed paths).
//
// The table stays with the lister for the rest of the round (Lister.resumed).
// It is the replay table itself, which this function already needs in
// memory; nothing is built for it. Every prefix of the table was seeded
// here, so the lister leaves it alone when a resumed prefix re-lists the
// page its cursor points at.
func seedFromJournal(states map[string]journalState, lister *Lister) bool {
	lister.SetResumed(states)
	seeded := false
	for prefix, st := range states {
		if st.Token != "" {
			lister.SeedWithToken(prefix, st.Token)
		} else {
			lister.Seed(prefix)
		}
		seeded = true
	}
	return seeded
}
