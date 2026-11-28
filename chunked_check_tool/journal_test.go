package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestParseJournalLineDiscoveredPrefix — discovered lines carry the escaped
// prefix after the verb separator; unescaping restores pipes and any other
// server-legal bytes.
func TestParseJournalLineDiscoveredPrefix(t *testing.T) {
	ev, err := parseJournalLine("discovered\x1fdata%7C2026")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Kind != journalEventDiscovered {
		t.Errorf("kind = %v, want journalEventDiscovered", ev.Kind)
	}
	if ev.Prefix != "data|2026" {
		t.Errorf("prefix = %q, want %q (pipe must stay in the prefix)", ev.Prefix, "data|2026")
	}
	if ev.Token != "" {
		t.Errorf("token = %q, want empty", ev.Token)
	}
}

// TestParseJournalLineCursorSplitsOnSeparator — escaped fields can never
// contain \x1f, so the split is unambiguous for any prefix/token.
func TestParseJournalLineCursorSplitsOnSeparator(t *testing.T) {
	ev, err := parseJournalLine("cursor\x1fa%7Cb\x1fTOKEN")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Kind != journalEventCursor {
		t.Errorf("kind = %v, want journalEventCursor", ev.Kind)
	}
	if ev.Prefix != "a|b" {
		t.Errorf("prefix = %q, want %q", ev.Prefix, "a|b")
	}
	if ev.Token != "TOKEN" {
		t.Errorf("token = %q, want %q", ev.Token, "TOKEN")
	}
}

// TestParseJournalLineEmptyPrefix — the root prefix renders as an empty
// field; cursor with empty prefix + token stays parseable.
func TestParseJournalLineEmptyPrefix(t *testing.T) {
	ev, err := parseJournalLine("discovered\x1f")
	if err != nil {
		t.Fatalf("parse discovered|: %v", err)
	}
	if ev.Prefix != "" {
		t.Errorf("prefix = %q, want empty (root)", ev.Prefix)
	}
	ev, err = parseJournalLine("cursor\x1f\x1fT")
	if err != nil {
		t.Fatalf("parse cursor||T: %v", err)
	}
	if ev.Prefix != "" || ev.Token != "T" {
		t.Errorf("cursor empty-prefix = (%q, %q), want (%q, %q)", ev.Prefix, ev.Token, "", "T")
	}
}

// TestParseJournalLineMalformed — unknown verbs, a discovered row with a
// second field, a cursor without its token or with a third field, listed
// without its end token or with a fourth field, and lines without any
// separator are all rejected.
func TestParseJournalLineMalformed(t *testing.T) {
	for _, line := range []string{
		"unknown|x",
		"discovered\x1fa\x1fb", // a second field
		"cursor\x1fonlytoken",
		"cursor\x1fp\x1fT\x1fU", // a third field
		"listed\x1fonlytoken",
		"listed\x1fa\x1fT",           // no end token
		"listed\x1fa\x1fT\x1fU\x1fV", // a fourth field
		"done\x1fp",
		"discovered", // no verb separator
		"",           // empty line
	} {
		if _, err := parseJournalLine(line); err == nil {
			t.Errorf("parseJournalLine(%q) = nil error, want error", line)
		}
	}
}

// TestParseJournalLineListed — a listed row carries three fields after the
// verb, each unescaped: the prefix, the token the page started from and the
// token it returned.
func TestParseJournalLineListed(t *testing.T) {
	ev, err := parseJournalLine("listed\x1fa%7Cb%1FB%7Cc\x1fSTART%7Cx\x1fEND%0Anl")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Kind != journalEventListed || ev.Prefix != "a|b\x1fB|c" || ev.Token != "START|x" || ev.Next != "END\nnl" {
		t.Errorf("listed line = (%v, %q, %q, %q), want (listed, 'a|b\\x1fB|c', 'START|x', 'END\\nnl')", ev.Kind, ev.Prefix, ev.Token, ev.Next)
	}
	// The last page returns no token: its end field is empty, but present.
	ev, err = parseJournalLine("listed\x1fp\x1fSTART\x1f")
	if err != nil || ev.Prefix != "p" || ev.Token != "START" || ev.Next != "" {
		t.Errorf("last page = (%q, %q, %q, %v), want (p, START, '', nil)", ev.Prefix, ev.Token, ev.Next, err)
	}
	// All fields empty: the root prefix's only page, listed from the top.
	ev, err = parseJournalLine("listed\x1f\x1f\x1f")
	if err != nil || ev.Prefix != "" || ev.Token != "" || ev.Next != "" {
		t.Errorf("listed with empty fields = (%q, %q, %q, %v), want all empty", ev.Prefix, ev.Token, ev.Next, err)
	}
}

// TestParseJournalLineRejectsDone — "done" belongs to the old append-only
// format. A file that carries it is not a snapshot: resuming it must fail
// instead of scanning some unknown part of the bucket.
func TestParseJournalLineRejectsDone(t *testing.T) {
	if _, err := parseJournalLine("done\x1fp"); err == nil {
		t.Error("parsing a done line returned nil error, want an error")
	}
}

// TestFormatJournalEvent — rendering is the inverse of parsing for all
// three event kinds, including pipe-containing prefixes and the two tokens
// of a listed row.
func TestFormatJournalEvent(t *testing.T) {
	cases := []struct {
		kind   journalEventKind
		prefix string
		token  string
		next   string
		want   string
	}{
		{journalEventDiscovered, "data|2026", "", "", "discovered\x1fdata%7C2026"},
		{journalEventCursor, "a|b", "TOKEN", "", "cursor\x1fa%7Cb\x1fTOKEN"},
		{journalEventCursor, "", "T", "", "cursor\x1f\x1fT"},
		{journalEventListed, "p", "T", "U|v", "listed\x1fp\x1fT\x1fU%7Cv"},
		{journalEventListed, "", "", "", "listed\x1f\x1f\x1f"},
	}
	for _, c := range cases {
		got := formatJournalEvent(c.prefix, c.token, c.next, c.kind)
		if got != c.want {
			t.Errorf("formatJournalEvent(%v, %q, %q, %q) = %q, want %q", c.kind, c.prefix, c.token, c.next, got, c.want)
		}
		back, err := parseJournalLine(got)
		if err != nil || back.Kind != c.kind || back.Prefix != c.prefix || back.Token != c.token || back.Next != c.next {
			t.Errorf("round-trip %q = (%v, %q, %q, %q, err=%v), want (%v, %q, %q, %q)", got, back.Kind, back.Prefix, back.Token, back.Next, err, c.kind, c.prefix, c.token, c.next)
		}
	}
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// findInFlight returns the snapshot's row for prefix, or nil.
func findInFlight(snap journalSnapshot, prefix string) *journalInFlight {
	for i := range snap.InFlight {
		if snap.InFlight[i].Prefix == prefix {
			return &snap.InFlight[i]
		}
	}
	return nil
}

// TestTrackerHoldsOnlyTakenUnfinishedPrefixes — a finished prefix leaves the
// tracker at once; nothing is kept until some later commit.
func TestTrackerHoldsOnlyTakenUnfinishedPrefixes(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", "", 1, "")
	if n := tr.trackedPrefixes(); n != 1 {
		t.Fatalf("tracked = %d, want 1", n)
	}
	tr.Terminal("p", 0)
	if n := tr.trackedPrefixes(); n != 1 {
		t.Errorf("tracked = %d after the page completed, want 1 (the listing has not ended)", n)
	}
	tr.MarkPaginationDone("p")
	if n := tr.trackedPrefixes(); n != 0 {
		t.Errorf("tracked = %d after the prefix finished, want 0", n)
	}
	if n := len(tr.Snapshot().InFlight); n != 0 {
		t.Errorf("a finished prefix is still in the snapshot: %+v", tr.Snapshot().InFlight)
	}
}

// TestTrackerKeepsPrefixWhoseListingFailed — a LIST error ends the worker's
// listing before MarkPaginationDone. The prefix is not finished, so every
// snapshot keeps it and a resume lists it again.
func TestTrackerKeepsPrefixWhoseListingFailed(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", "", 1, "T1")
	tr.Terminal("p", 0)
	e := findInFlight(tr.Snapshot(), "p")
	want := journalInFlight{Prefix: "p", Token: "T1"}
	if e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestTrackerListedPagesFollowTheCursor — the row carries every listed page
// that is not complete, in page order, each with the token it returned.
// Pages the cursor has passed are complete and left out.
func TestTrackerListedPagesFollowTheCursor(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("c/", "")
	tr.RegisterPage("c/", "", 0, "T1")   // page 0 has no objects: complete at once
	tr.RegisterPage("c/", "T1", 1, "T2") // page 1 starts at T1
	tr.RegisterPage("c/", "T2", 1, "T3") // page 2 starts at T2
	want := journalInFlight{Prefix: "c/", Token: "T1", Listed: []journalListedPage{{Start: "T1", Next: "T2"}, {Start: "T2", Next: "T3"}}}
	if e := findInFlight(tr.Snapshot(), "c/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
	tr.Terminal("c/", 1) // page 1 completes
	want = journalInFlight{Prefix: "c/", Token: "T2", Listed: []journalListedPage{{Start: "T2", Next: "T3"}}}
	if e := findInFlight(tr.Snapshot(), "c/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row after page 1 completed = %+v, want %+v", e, want)
	}
}

// TestTrackerPageStartsWithTheStartToken — a prefix taken with a token
// lists its first page from that token.
func TestTrackerPageStartsWithTheStartToken(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "S")
	tr.RegisterPage("p", "S", 1, "T1")
	want := journalInFlight{Prefix: "p", Token: "S", Listed: []journalListedPage{{Start: "S", Next: "T1"}}}
	if e := findInFlight(tr.Snapshot(), "p"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestTrackerKeepsTwoListingsOfOnePrefixApart — one prefix can be listed
// twice in one run: the server's paging bug returns the same common prefix
// on a later page, or a resume queues the sub-directories of a page whose
// boundary moved and some of them already have a row of their own. The queue
// then holds "s\x00U1" and plain "s", two workers list s, and their pages
// land on one seq line, interleaved. Each page must keep the start token it
// was requested with: a listed row whose start is derived from the previous
// page's end would name a page that was never listed, and a later resume
// could skip sub-directories it never saw.
func TestTrackerKeepsTwoListingsOfOnePrefixApart(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("s", "U1")                   // the listing from the cursor
	seq0 := tr.RegisterPage("s", "U1", 1, "U2") // its page [U1, U2)
	tr.StartPrefix("s", "")                     // the listing from the top, taken after it
	tr.RegisterPage("s", "", 1, "E1")           // its page ["", E1)
	tr.RegisterPage("s", "E1", 1, "E2")         // its page [E1, E2)
	// Nothing is complete. Each page carries its own start, and the
	// continuation is the top: that is where the listing taken last starts.
	want := journalInFlight{Prefix: "s", Token: "", Listed: []journalListedPage{
		{Start: "U1", Next: "U2"}, {Start: "", Next: "E1"}, {Start: "E1", Next: "E2"},
	}}
	if e := findInFlight(tr.Snapshot(), "s"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
	// The cursor listing's page completes: the continuation is its end token,
	// and only the from-the-top pages are still listed.
	tr.Terminal("s", seq0)
	want = journalInFlight{Prefix: "s", Token: "U2", Listed: []journalListedPage{
		{Start: "", Next: "E1"}, {Start: "E1", Next: "E2"},
	}}
	if e := findInFlight(tr.Snapshot(), "s"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row after the cursor page completed = %+v, want %+v", e, want)
	}
}

// TestTrackerPageCompletesWhenAllTerminals — a page's completion requires
// every object's terminal event; the cursor then points past it. A tracked
// prefix always has a row: an empty Token means "resume from the top", i.e.
// the cursor has not passed the page.
func TestTrackerPageCompletesWhenAllTerminals(t *testing.T) {
	tr := NewJournalTracker()
	tr.RegisterPage("p", "", 3, "T1")
	snap := tr.Snapshot()
	if c := findInFlight(snap, "p"); c == nil || c.Token != "" {
		t.Errorf("row before any terminal = %+v, want an empty token", c)
	}
	tr.Terminal("p", 0)
	tr.Terminal("p", 0)
	snap = tr.Snapshot()
	if c := findInFlight(snap, "p"); c == nil || c.Token != "" {
		t.Errorf("row at 2/3 terminals = %+v, want an empty token", c)
	}
	tr.Terminal("p", 0)
	snap = tr.Snapshot()
	if c := findInFlight(snap, "p"); c == nil || c.Token != "T1" {
		t.Errorf("cursor at 3/3 terminals = %+v, want {p, T1}", c)
	}
}

// TestTrackerConsecutivePagesRequired — the completion position only moves
// across fully completed pages: page 2 half-done pins the cursor at page 1.
func TestTrackerConsecutivePagesRequired(t *testing.T) {
	tr := NewJournalTracker()
	tr.RegisterPage("p", "", 2, "T1")   // page 0
	tr.RegisterPage("p", "T1", 2, "T2") // page 1
	tr.Terminal("p", 0)
	tr.Terminal("p", 0)
	tr.Terminal("p", 1) // page 1: 1/2 done
	snap := tr.Snapshot()
	if c := findInFlight(snap, "p"); c == nil || c.Token != "T1" {
		t.Errorf("cursor = %+v, want {p, T1} (page 1 incomplete pins position at page 0)", c)
	}
}

// TestTrackerFrozenOnPartialPage — the core journal invariant: a page whose
// objects have only partly reported never counts as complete, so the cursor
// stays BEFORE it. Registering the full page count up front is what makes
// this hold.
func TestTrackerFrozenOnPartialPage(t *testing.T) {
	tr := NewJournalTracker()
	tr.RegisterPage("p", "", 1, "T1") // page 0 completes fully
	tr.Terminal("p", 0)
	seq := tr.RegisterPage("p", "T1", 1000, "T2") // page 1: only 400 of 1000 report
	for i := 0; i < 400; i++ {
		tr.Terminal("p", seq)
	}
	snap := tr.Snapshot()
	if c := findInFlight(snap, "p"); c == nil || c.Token != "T1" {
		t.Errorf("cursor at 400/1000 = %+v, want {p, T1} (frozen before the partial page)", c)
	}
	for i := 0; i < 600; i++ {
		tr.Terminal("p", seq)
	}
	snap = tr.Snapshot()
	if c := findInFlight(snap, "p"); c == nil || c.Token != "T2" {
		t.Errorf("cursor at 1000/1000 = %+v, want {p, T2}", c)
	}
}

// TestTrackerLateTerminalIgnored — terminals for unknown/dropped prefixes
// are ignored (safe direction: at most delays the position).
func TestTrackerLateTerminalIgnored(t *testing.T) {
	tr := NewJournalTracker()
	tr.Terminal("ghost", 0) // must not panic
	tr.RegisterPage("p", "", 1, "")
	tr.Terminal("p", 0)
	tr.Terminal("p", 0) // duplicate terminal must not push outstanding negative
	tr.Terminal("p", 5) // unknown page must not panic
	tr.MarkPaginationDone("p")
	if n := tr.trackedPrefixes(); n != 0 {
		t.Errorf("tracked = %d after the prefix finished, want 0", n)
	}
}

// TestListerJournalRegistersPages — the lister registers every page with
// its FULL object count, tasks carry (prefix, pageSeq), and a fully
// processed prefix reaches done.
func TestListerJournalRegistersPages(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, ListType: 2, IsCheck: true}
	out, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	tr := NewJournalTracker()
	l.SetJournal(tr)

	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {
			{objs: []ObjectInfo{{Key: "root/a", ETag: normal}, {Key: "root/b", ETag: normal}}, nextToken: "tok2"},
			{objs: []ObjectInfo{{Key: "root/c", ETag: normal}, {Key: "root/d", ETag: normal}}, nextToken: ""},
		},
	}}
	objCh := make(chan VerifyTask, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.processPrefix("root/", "", objCh, fake, nil)
	}()
	var tasks []VerifyTask
	for len(tasks) < 4 {
		select {
		case task := <-objCh:
			tasks = append(tasks, task)
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d tasks arrived, want 4", len(tasks))
		}
	}
	<-done

	for i, task := range tasks {
		if task.JournalPrefix != "root/" {
			t.Errorf("task %d JournalPrefix = %q, want root/", i, task.JournalPrefix)
		}
		wantSeq := int32(0)
		if i >= 2 {
			wantSeq = 1
		}
		if task.PageSeq != wantSeq {
			t.Errorf("task %d PageSeq = %d, want %d", i, task.PageSeq, wantSeq)
		}
	}
	for _, task := range tasks {
		tr.Terminal(task.JournalPrefix, task.PageSeq)
	}
	if tr.trackedPrefixes() != 0 {
		t.Errorf("done = false after all terminals + pagination end; snapshot: %+v", tr.Snapshot())
	}
}

// TestListerJournalPipeKeyFlowsNormally — a key containing "|" is a normal
// object now that every output path escapes server fields: it becomes a
// task like any other key, and the page completes through the checker's
// terminal reports (no lister-side short-circuit).
func TestListerJournalPipeKeyFlowsNormally(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, ListType: 2, IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	tr := NewJournalTracker()
	l.SetJournal(tr)

	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {
			{objs: []ObjectInfo{{Key: "root/ok", ETag: normal}, {Key: "root/ba|d", ETag: normal}}, nextToken: ""},
		},
	}}
	objCh := make(chan VerifyTask, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.processPrefix("root/", "", objCh, fake, nil)
	}()
	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case task := <-objCh:
			got[task.Key] = true
			tr.Terminal(task.JournalPrefix, task.PageSeq)
		case <-time.After(2 * time.Second):
			t.Fatal("task never arrived")
		}
	}
	<-done
	if !got["root/ok"] || !got["root/ba|d"] {
		t.Errorf("objCh keys = %v, want both root/ok and root/ba|d as tasks", got)
	}
	if tr.trackedPrefixes() != 0 {
		t.Errorf("done = false with both keys terminal; snapshot: %+v", tr.Snapshot())
	}
}

// newJournaledLister returns a Mode 2 lister wired to a fresh tracker.
func newJournaledLister(t *testing.T) (*Lister, *JournalTracker) {
	t.Helper()
	cfg := &Config{OutputDir: t.TempDir(), ListType: 2, IsCheck: true}
	out, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { out.Close() })
	tr := NewJournalTracker()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	l.SetJournal(tr)
	return l, tr
}

// blockingListS3 signals when ListPage is entered and holds the call until
// release is closed, then answers from the wrapped scriptedS3.
type blockingListS3 struct {
	*scriptedS3
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingListS3) ListPage(ctx context.Context, prefix, startAfter, continuationToken string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return b.scriptedS3.ListPage(ctx, prefix, startAfter, continuationToken, delim, maxKeys)
}

// TestListerRegistersPrefixWhenPopped — the prefix is in the tracker from the
// moment it leaves the queue, before its first LIST returns. Until then it is
// in neither place, and a snapshot taken in that gap would lose it.
func TestListerRegistersPrefixWhenPopped(t *testing.T) {
	l, tr := newJournaledLister(t)
	fake := &blockingListS3{
		scriptedS3: &scriptedS3{pages: map[string][]pageResult{"root/": {{nextToken: ""}}}},
		entered:    make(chan struct{}),
		release:    make(chan struct{}),
	}
	l.queue.Push("root/\x00tok0")
	l.inflight.Add(1)
	objCh := make(chan VerifyTask, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go l.Run(&wg, objCh, 0, fake, nil)
	select {
	case <-fake.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("ListPage was never called")
	}
	if c := findInFlight(tr.Snapshot(), "root/"); c == nil || c.Token != "tok0" {
		t.Errorf("root/ is not in the tracker while its first LIST is in flight (snapshot: %+v)", tr.Snapshot())
	}
	close(fake.release)
	wg.Wait()
	close(objCh)
}

// slowEmptyPageS3 answers every prefix with one empty page, after a short
// pause, and remembers the prefixes it has answered. The pause keeps each
// directory in the taken-but-not-finished state long enough for snapshots to
// land there. Like perPrefixCountingS3 it wraps scriptedS3 for the rest of
// the S3API.
type slowEmptyPageS3 struct {
	*scriptedS3
	pause time.Duration
	mu    sync.Mutex
	// answered holds the prefixes whose single page has been returned. A
	// prefix is marked after the pause, so a marked prefix is one whose
	// listing has returned.
	answered map[string]struct{}
}

func (s *slowEmptyPageS3) ListPage(ctx context.Context, prefix, startAfter, continuationToken string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	time.Sleep(s.pause)
	s.mu.Lock()
	s.answered[prefix] = struct{}{}
	s.mu.Unlock()
	return nil, nil, "", nil
}

// answeredPrefixes returns a copy of the prefixes answered so far.
func (s *slowEmptyPageS3) answeredPrefixes() map[string]struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := make(map[string]struct{}, len(s.answered))
	for p := range s.answered {
		m[p] = struct{}{}
	}
	return m
}

// snapshotDirectories parses a journal file and returns the distinct prefixes
// its rows name. Every row kind names its prefix in the field after the verb,
// so a listed row's prefix is found like any other's.
func snapshotDirectories(t *testing.T, path string) map[string]struct{} {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	m := map[string]struct{}{}
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		if line == "" {
			continue // the empty snapshot
		}
		ev, err := parseJournalLine(line)
		if err != nil {
			t.Fatalf("journal %s, line %q: %v", path, line, err)
		}
		m[ev.Prefix] = struct{}{}
	}
	return m
}

// copyTimeFlusher stands in for the result files and reads, at the moment it
// is called, which prefixes the fake has answered. writeJournalSnapshot calls
// FlushAndSync right after copying the progress table, under the queue lock,
// so that is the instant the file describes: the directories finished then
// are the ones the file may leave out. A directory is taken out of the table
// only after its listing returned, so every directory absent from the file
// and from this set was in neither place at the copy — lost.
type copyTimeFlusher struct {
	fake     *slowEmptyPageS3
	answered map[string]struct{}
}

func (f *copyTimeFlusher) FlushAndSync() error {
	f.answered = f.fake.answeredPrefixes()
	return nil
}

// TestSnapshotAlwaysHoldsEveryUnfinishedDirectory — workers take directories
// out of the queue without pause while snapshots are written one after the
// other. Every directory that is not finished must be in every snapshot:
// either still queued or in the progress table, never in the gap between the
// two. TestListerRegistersPrefixWhenPopped holds the first LIST of one
// prefix open and looks at the table; this one snapshots while the workers
// run, so a gap the callback leaves open is caught when a snapshot's copy
// falls in it.
//
// The finished set has to be read at the copy, not before or after the
// snapshot. Read before, a directory whose listing returns before the copy
// is finished and may be absent, but would be reported lost. Read after, a
// directory lost at the copy has finished its listing well inside the
// milliseconds the snapshot takes to write and fsync, and would be excused:
// a 1 ms gap passes the test that way.
func TestSnapshotAlwaysHoldsEveryUnfinishedDirectory(t *testing.T) {
	const n = 2000
	l, tr := newJournaledLister(t)
	name := func(i int) string { return fmt.Sprintf("p%04d/", i) }
	for i := 0; i < n; i++ {
		l.queue.Push(name(i))
	}
	l.inflight.Add(n)
	fake := &slowEmptyPageS3{scriptedS3: &scriptedS3{}, pause: 300 * time.Microsecond, answered: map[string]struct{}{}}
	path := filepath.Join(t.TempDir(), "journal.txt")

	// writeJournalSnapshot logs one line per snapshot; keep them out of the
	// test output.
	var logBuf bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logBuf)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	objCh := make(chan VerifyTask) // the pages are empty: nothing is ever sent
	workersDone := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go l.Run(&wg, objCh, i, fake, nil)
	}
	go func() {
		wg.Wait()
		close(objCh)
		close(workersDone)
	}()

	deadline := time.Now().Add(10 * time.Second)
	snapshots, fewest := 0, n
	for l.inflight.Load() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d directories were not all taken and listed within 10s (%d answered)", n, len(fake.answeredPrefixes()))
		}
		// Wait a random while first. Every snapshot holds the queue lock
		// while it writes, so by the time it unlocks all workers are blocked
		// in Pop, and they take their next directories at the same instant, in
		// step. A loop that snapshots again after a fixed delay can land in
		// the same phase of their cycle every time, and a gap that phase never
		// overlaps would not be seen. The wait spreads the lock-taking over
		// the whole cycle.
		time.Sleep(time.Duration(rand.Int64N(int64(2 * time.Millisecond))))
		flusher := &copyTimeFlusher{fake: fake}
		if err := writeJournalSnapshot(path, l.queue, tr, flusher); err != nil {
			t.Fatalf("writeJournalSnapshot: %v", err)
		}
		snapshots++
		answered := flusher.answered
		inFile := snapshotDirectories(t, path)
		if len(inFile) > n {
			t.Fatalf("snapshot %d holds %d distinct directories, more than the %d pushed", snapshots, len(inFile), n)
		}
		var missing []string
		for i := 0; i < n; i++ {
			if _, done := answered[name(i)]; done {
				continue
			}
			if _, ok := inFile[name(i)]; !ok {
				missing = append(missing, name(i))
			}
		}
		if len(missing) > 0 {
			t.Fatalf("snapshot %d lost %d unfinished directories (neither finished at the copy nor in the file), e.g. %q; the file holds %d directories, %d were finished",
				snapshots, len(missing), missing[:min(len(missing), 5)], len(inFile), len(answered))
		}
		if want := n - len(answered); len(inFile) < want {
			t.Fatalf("snapshot %d holds %d directories, fewer than the %d not finished", snapshots, len(inFile), want)
		}
		fewest = min(fewest, len(inFile))
	}
	<-workersDone
	t.Logf("%d snapshots while %d directories were taken and listed; the smallest held %d directories", snapshots, n, fewest)
}

// TestListerEnqueuesSubPrefixesBeforeRegisteringPage — the objects' channel
// is never read, so the page's object push blocks. By then the page is
// registered, so its sub-prefixes must already be queued: a snapshot records
// a registered page as listed, and resume then skips those sub-prefixes.
func TestListerEnqueuesSubPrefixesBeforeRegisteringPage(t *testing.T) {
	l, tr := newJournaledLister(t)
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: "tok2"}},
	}}
	objCh := make(chan VerifyTask) // unbuffered, never read: the object push blocks
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.processPrefix("root/", "", objCh, fake, nil)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for tr.trackedPrefixes() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the page was never registered")
		}
		time.Sleep(time.Millisecond)
	}
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("the page is registered but its sub-prefix is not queued; queue = %v", items)
	}
	<-objCh
	<-done
}

// TestCheckerJournalTerminalAfterHandle — Checker.Handle reports the
// terminal AFTER the body pushed the result line (deferred), so the page
// completes through the real checker path.
func TestCheckerJournalTerminalAfterHandle(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	c := NewChecker(&scriptedS3{}, out, NewStats(), cfg)
	tr := NewJournalTracker()
	c.SetJournal(tr)
	tr.RegisterPage("root/", "", 1, "T1")

	const normal = "0123456789abcdef0123456789abcdef"
	c.Handle(VerifyTask{Key: "root/a", ETag: normal, Size: 16, JournalPrefix: "root/", PageSeq: 0})

	snap := tr.Snapshot()
	if c := findInFlight(snap, "root/"); c == nil || c.Token != "T1" {
		t.Errorf("cursor after Handle = %+v, want {root/, T1} (terminal deferred to after the result push)", c)
	}
}

// TestListerJournalListOnlyTerminals — list-only mode has no checkers; the
// lister's local classification is the terminal event, so pages complete.
func TestListerJournalListOnlyTerminals(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, ListType: 2, IsCheck: false}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	tr := NewJournalTracker()
	l.SetJournal(tr)

	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {
			{objs: []ObjectInfo{{Key: "root/a", ETag: normal}, {Key: "root/b", ETag: normal}}, nextToken: ""},
		},
	}}
	objCh := make(chan VerifyTask, 8)
	l.processPrefix("root/", "", objCh, fake, nil)

	if tr.trackedPrefixes() != 0 {
		t.Errorf("done = false in list-only mode; snapshot: %+v", tr.Snapshot())
	}
}

// queueItems returns a copy of what is still queued, for inspecting seeds.
func queueItems(q *Queue) []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string(nil), q.items...)
}

// perPrefixCountingS3 wraps scriptedS3 and counts LIST calls per prefix.
type perPrefixCountingS3 struct {
	*scriptedS3
	mu    sync.Mutex
	calls map[string]int
}

func (c *perPrefixCountingS3) ListPage(ctx context.Context, prefix, startAfter, continuationToken string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	c.mu.Lock()
	c.calls[prefix]++
	c.mu.Unlock()
	return c.scriptedS3.ListPage(ctx, prefix, startAfter, continuationToken, delim, maxKeys)
}

// TestJournalEnabledOnlyMode2S3List — the journal only exists for Mode 2
// S3-listing runs: Mode 1 and file-input modes must not create journal.txt.
func TestJournalEnabledOnlyMode2S3List(t *testing.T) {
	runWithCfg := func(t *testing.T, cfgYAML string, args string) string {
		t.Helper()
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "cfg.yaml")
		if err := os.WriteFile(cfgPath, []byte(cfgYAML+"max_keys: 1000\noutput_dir: "+dir+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		// args carries the mode-specific flag payload; unused here for Mode 1.
		_ = args
		// The endpoint refuses connections, so the listing fails fast and
		// the run returns on its own.
		_ = run(cfg, "mybucket", "", "", "", "", "", "", &buf)
		return cfg.OutputDir
	}

	base := "endpoints:\n  - 127.0.0.1:1\nscheme: http\nak: test\nsk: test\n" +
		"list_concurrency: 2\ncheck_concurrency: 2\nis_check: true\nprogress_interval: 1000\n"

	outDir := runWithCfg(t, base+"list_type: 1\n", "")
	if _, err := os.Stat(filepath.Join(outDir, "journal.txt")); !os.IsNotExist(err) {
		t.Errorf("Mode 1 created journal.txt (err=%v), want none", err)
	}

	// -check-file: file input, no journal even though list_type=2.
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfgContent := "endpoints:\n  - 127.0.0.1:1\nscheme: http\nak: test\nsk: test\nmax_keys: 1000\n" +
		"list_type: 2\nlist_concurrency: 2\ncheck_concurrency: 2\noutput_dir: " + dir + "\n" +
		"is_check: true\nprogress_interval: 1000\n"
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	checkPath := filepath.Join(dir, "check.txt")
	if err := os.WriteFile(checkPath, []byte("wrongbucket|k\n"), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(cfg, "mybucket", "", "", checkPath, "", "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cfg.OutputDir, "journal.txt")); !os.IsNotExist(err) {
		t.Errorf("check-file mode created journal.txt (err=%v), want none", err)
	}
}

// TestSnapshotEmitsCursorWithPipeOrNewlineToken — the \x1f+escape grammar
// round-trips any token: as a resume token, and as both tokens of a listed
// page. V1 NextMarker is a real key and may contain "|" or "\n".
func TestSnapshotEmitsCursorWithPipeOrNewlineToken(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p1", "")
	tr.RegisterPage("p1", "", 1, "tok|pipe")
	tr.Terminal("p1", 0)
	tr.RegisterPage("p1", "tok|pipe", 1, "next\nnl") // listed, not complete
	tr.StartPrefix("p2", "")
	tr.RegisterPage("p2", "", 1, "tok\nnl")
	tr.Terminal("p2", 0)
	want := map[string]journalInFlight{
		"p1": {Prefix: "p1", Token: "tok|pipe", Listed: []journalListedPage{{Start: "tok|pipe", Next: "next\nnl"}}},
		"p2": {Prefix: "p2", Token: "tok\nnl"},
	}
	snap := tr.Snapshot()
	if len(snap.InFlight) != len(want) {
		t.Fatalf("snapshot has %d rows, want %d: %+v", len(snap.InFlight), len(want), snap.InFlight)
	}
	for _, e := range snap.InFlight {
		if !reflect.DeepEqual(e, want[e.Prefix]) {
			t.Errorf("row = %+v, want %+v", e, want[e.Prefix])
		}
		ev, err := parseJournalLine(formatJournalEvent(e.Prefix, e.Token, "", journalEventCursor))
		if err != nil || ev.Token != e.Token {
			t.Errorf("cursor token round-trip = (%q, %v), want %q", ev.Token, err, e.Token)
		}
		for _, p := range e.Listed {
			ev, err := parseJournalLine(formatJournalEvent(e.Prefix, p.Start, p.Next, journalEventListed))
			if err != nil || ev.Token != p.Start || ev.Next != p.Next {
				t.Errorf("listed page round-trip = (%q, %q, %v), want (%q, %q)", ev.Token, ev.Next, err, p.Start, p.Next)
			}
		}
	}
}

// TestRunJournalZeroIntervalUsesDefault — a Config built without LoadConfig
// (as tests do) leaves journal_checkpoint_interval_sec at zero. A zero
// interval would panic the ticker and take the process down, so run() falls
// back to the default and the run completes.
func TestRunJournalZeroIntervalUsesDefault(t *testing.T) {
	dir := t.TempDir()
	// The endpoint refuses connections, so the listing fails fast and the
	// run returns on its own.
	cfg := &Config{
		Endpoints: []string{"127.0.0.1:1"},
		Scheme:    "http",
		AK:        "test",
		SK:        "test",
		ListType:  2,
		OutputDir: dir,
		IsCheck:   true,
	}
	var buf bytes.Buffer
	if err := run(cfg, "mybucket", "", "", "", "", "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "journal.txt")); err != nil {
		t.Errorf("journal.txt missing after the run: %v", err)
	}
}

// TestListerResumeSkipsSubPrefixesOfAListedPage — the page was listed by
// the killed run and its sub-prefixes are queued from the snapshot. Listing
// it again checks its objects again but must not queue the sub-prefixes
// again. The page is still registered, so this round's snapshot knows it
// was listed.
func TestListerResumeSkipsSubPrefixesOfAListedPage(t *testing.T) {
	l, tr := newJournaledLister(t)
	l.AddListedPage("root/", "T2", "")
	tr.StartPrefix("root/", "T2")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); containsString(items, "root/sub/") {
		t.Errorf("a sub-prefix of a listed page was queued again: %v", items)
	}
	want := journalInFlight{Prefix: "root/", Token: "T2", Listed: []journalListedPage{{Start: "T2", Next: ""}}}
	if e := findInFlight(tr.Snapshot(), "root/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestListerEnqueuesSubPrefixesOfAnUnlistedPage — the page at the cursor was
// not listed before the kill (the worker had not got that far), so the
// snapshot has no listed row for it and its sub-prefixes are not queued.
// Skipping them would lose them.
func TestListerEnqueuesSubPrefixesOfAnUnlistedPage(t *testing.T) {
	l, _ := newJournaledLister(t)
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("sub-prefixes of a page that was never listed were not queued: %v", items)
	}
}

// TestListerListedPageNeedsTheExactToken — listed pages are told apart by
// their start token: a page reached through another token is another page.
func TestListerListedPageNeedsTheExactToken(t *testing.T) {
	l, _ := newJournaledLister(t)
	l.AddListedPage("root/", "T1", "")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("the sub-prefix of a page with another start token was skipped: %v", items)
	}
}

// TestListerListedPageNeedsTheSameEnd — a page that starts where the killed
// run's page started but ends somewhere else is not that page: its boundary
// moved (a larger max_keys, deletions since, the paging bug coming and
// going), and its tail may hold sub-directories the killed run never listed,
// so they are not in the queue. They must be queued.
func TestListerListedPageNeedsTheSameEnd(t *testing.T) {
	l, _ := newJournaledLister(t)
	l.AddListedPage("root/", "T2", "END")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: "OTHER"}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("the sub-prefix of a page that ends elsewhere was skipped: %v", items)
	}
}
