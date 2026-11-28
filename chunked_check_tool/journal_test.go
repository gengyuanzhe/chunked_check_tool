package main

import (
	"bytes"
	"context"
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

// TestParseJournalLineMalformed — unknown verbs, cursor without a token
// separator, and lines without any separator are all rejected.
func TestParseJournalLineMalformed(t *testing.T) {
	for _, line := range []string{
		"unknown|x",
		"cursor\x1fonlytoken",
		"listed\x1fonlytoken",
		"done\x1fp",
		"discovered", // no verb separator
		"",           // empty line
	} {
		if _, err := parseJournalLine(line); err == nil {
			t.Errorf("parseJournalLine(%q) = nil error, want error", line)
		}
	}
}

func TestParseJournalLineListed(t *testing.T) {
	ev, err := parseJournalLine("listed\x1fa%7Cb\x1fTOKEN")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Kind != journalEventListed || ev.Prefix != "a|b" || ev.Token != "TOKEN" {
		t.Errorf("listed line = (%v, %q, %q), want (listed, 'a|b', 'TOKEN')", ev.Kind, ev.Prefix, ev.Token)
	}
	ev, err = parseJournalLine("listed\x1f\x1f") // the root prefix, page 1: no start token
	if err != nil || ev.Prefix != "" || ev.Token != "" {
		t.Errorf("listed with empty fields = (%q, %q, %v), want both empty", ev.Prefix, ev.Token, err)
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
// three event kinds, including pipe-containing prefixes.
func TestFormatJournalEvent(t *testing.T) {
	cases := []struct {
		kind   journalEventKind
		prefix string
		token  string
		want   string
	}{
		{journalEventDiscovered, "data|2026", "", "discovered\x1fdata%7C2026"},
		{journalEventCursor, "a|b", "TOKEN", "cursor\x1fa%7Cb\x1fTOKEN"},
		{journalEventCursor, "", "T", "cursor\x1f\x1fT"},
		{journalEventListed, "p", "T", "listed\x1fp\x1fT"},
		{journalEventListed, "", "", "listed\x1f\x1f"},
	}
	for _, c := range cases {
		got := formatJournalEvent(c.prefix, c.token, c.kind)
		if got != c.want {
			t.Errorf("formatJournalEvent(%v, %q, %q) = %q, want %q", c.kind, c.prefix, c.token, got, c.want)
		}
		back, err := parseJournalLine(got)
		if err != nil || back.Kind != c.kind || back.Prefix != c.prefix || back.Token != c.token {
			t.Errorf("round-trip %q = (%v, %q, %q, err=%v), want (%v, %q, %q)", got, back.Kind, back.Prefix, back.Token, err, c.kind, c.prefix, c.token)
		}
	}
}

// TestReplayJournalReadsAFullSnapshot — every row of the snapshot reaches
// the replayed table: a discovered row marks its prefix known, a cursor row
// also carries the token.
func TestReplayJournalReadsAFullSnapshot(t *testing.T) {
	path := writeJournal(t, "discovered\x1fp\ncursor\x1fq\x1fT2\n")
	states, err := ReplayJournal(path)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	p := states["p"]
	if !p.Discovered || p.Token != "" {
		t.Errorf("p = %+v, want {Discovered, no token}", p)
	}
	q := states["q"]
	if !q.Discovered || q.Token != "T2" {
		t.Errorf("q = %+v, want {Discovered, Token: T2}", q)
	}
}

// TestReplayJournalRejectsTornTail — a file that does not end with a
// newline is not a snapshot this tool wrote, so replay refuses it instead of
// guessing which rows are missing.
func TestReplayJournalRejectsTornTail(t *testing.T) {
	path := writeJournal(t, "discovered\x1fp\ncursor\x1fp\x1fT")
	if _, err := ReplayJournal(path); err == nil {
		t.Errorf("replay of a torn file = nil error, want error")
	}
}

// TestReplayJournalMalformedLine — a structurally broken line in the middle
// of the journal is a real corruption, not a torn tail: replay fails loudly.
func TestReplayJournalMalformedLine(t *testing.T) {
	path := writeJournal(t, "discovered\x1fp\nnonsense\n")
	if _, err := ReplayJournal(path); err == nil {
		t.Errorf("replay with malformed middle line = nil error, want error")
	}
}

// TestReplayJournalMissingFile — a journal path that does not exist is an
// operator error (replay must not silently produce an empty scan).
func TestReplayJournalMissingFile(t *testing.T) {
	if _, err := ReplayJournal(filepath.Join(t.TempDir(), "no-such-journal.txt")); err == nil {
		t.Errorf("missing journal = nil error, want error")
	}
}

// TestReplayJournalEmptyFile — an existing but empty journal replays to an
// empty state table (the "empty journal" guard lives in the resume loader,
// not here).
func TestReplayJournalEmptyFile(t *testing.T) {
	path := writeJournal(t, "")
	states, err := ReplayJournal(path)
	if err != nil {
		t.Fatalf("replay empty journal: %v", err)
	}
	if len(states) != 0 {
		t.Errorf("states = %d entries, want 0", len(states))
	}
}

// writeJournal writes content verbatim to a journal.txt in a temp dir.
func writeJournal(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.txt")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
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
	tr.RegisterPage("p", 1, "")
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
	tr.RegisterPage("p", 1, "T1")
	tr.Terminal("p", 0)
	e := findInFlight(tr.Snapshot(), "p")
	want := journalInFlight{Prefix: "p", Token: "T1"}
	if e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestTrackerListedPagesFollowTheCursor — the row carries the start token of
// every listed page that is not complete, in page order. Pages the cursor
// has passed are complete and left out.
func TestTrackerListedPagesFollowTheCursor(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("c/", "")
	tr.RegisterPage("c/", 0, "T1") // page 0 has no objects: complete at once
	tr.RegisterPage("c/", 1, "T2") // page 1 starts at T1
	tr.RegisterPage("c/", 1, "T3") // page 2 starts at T2
	want := journalInFlight{Prefix: "c/", Token: "T1", Listed: []string{"T1", "T2"}}
	if e := findInFlight(tr.Snapshot(), "c/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
	tr.Terminal("c/", 1) // page 1 completes
	want = journalInFlight{Prefix: "c/", Token: "T2", Listed: []string{"T2"}}
	if e := findInFlight(tr.Snapshot(), "c/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row after page 1 completed = %+v, want %+v", e, want)
	}
}

// TestTrackerPageStartsWithTheStartToken — a prefix taken with a token
// lists its first page from that token.
func TestTrackerPageStartsWithTheStartToken(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "S")
	tr.RegisterPage("p", 1, "T1")
	want := journalInFlight{Prefix: "p", Token: "S", Listed: []string{"S"}}
	if e := findInFlight(tr.Snapshot(), "p"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestTrackerPageCompletesWhenAllTerminals — a page's completion requires
// every object's terminal event; the cursor then points past it. A tracked
// prefix always has a row: an empty Token means "resume from the top", i.e.
// the cursor has not passed the page.
func TestTrackerPageCompletesWhenAllTerminals(t *testing.T) {
	tr := NewJournalTracker()
	tr.RegisterPage("p", 3, "T1")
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
	tr.RegisterPage("p", 2, "T1") // page 0
	tr.RegisterPage("p", 2, "T2") // page 1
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
	tr.RegisterPage("p", 1, "T1") // page 0 completes fully
	tr.Terminal("p", 0)
	seq := tr.RegisterPage("p", 1000, "T2") // page 1: only 400 of 1000 report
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
	tr.RegisterPage("p", 1, "")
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
	tr.RegisterPage("root/", 1, "T1")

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

// TestSeedFromJournal — replayed states seed the BFS: cursor entries
// continue from their token, discovered-only prefixes list from the top.
func TestSeedFromJournal(t *testing.T) {
	l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
	states := map[string]journalState{
		"p2": {Discovered: true, Token: "T"},
		"p3": {Discovered: true},
	}
	if !seedFromJournal(states, l) {
		t.Fatal("seedFromJournal = false, want true (something to seed)")
	}
	seeds := queueItems(l.queue)
	if len(seeds) != 2 {
		t.Fatalf("queue = %v, want 2 seeds", seeds)
	}
	got := map[string]bool{}
	for _, s := range seeds {
		got[s] = true
	}
	if !got["p2\x00T"] || !got["p3"] {
		t.Errorf("seeds = %v, want {p2\\x00T, p3}", seeds)
	}
}

// TestLoadJournalForResumeEmpty — an empty journal cannot be resumed: the
// run died before its first checkpoint (or the path is wrong). Scanning
// nothing silently would look like a completed scan.
func TestLoadJournalForResumeEmpty(t *testing.T) {
	if _, err := loadJournalForResume(writeJournal(t, "")); err == nil {
		t.Errorf("empty journal = nil error, want error")
	}
}

// TestLoadJournalForResumeMissing — a missing journal file is an operator
// error, surfaced before any scan work.
func TestLoadJournalForResumeMissing(t *testing.T) {
	if _, err := loadJournalForResume(filepath.Join(t.TempDir(), "nope.txt")); err == nil {
		t.Errorf("missing journal = nil error, want error")
	}
}

// TestJournalResumeRoundTrip — the kill -9 recovery loop end to end: a
// pipeline killed with pages emitted-but-unprobed leaves a journal whose
// replayed frontier seeds EXACTLY the un-done remainder.
func TestJournalResumeRoundTrip(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, ListType: 2, IsCheck: true}
	out, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	tr := NewJournalTracker()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	l.SetJournal(tr)
	c := NewChecker(&scriptedS3{}, out, NewStats(), cfg)
	c.SetJournal(tr)

	// Checkpoint loop mirrors run()'s wiring; registered cleanups replicate
	// run()'s shutdown order (stop the loop, then close the output).
	journalPath := filepath.Join(dir, "journal.txt")
	jCtx, jCancel := context.WithCancel(context.Background())
	jDone := make(chan struct{})
	t.Cleanup(func() { out.Close() })
	go func() {
		runJournalCheckpoints(jCtx, l.queue, tr, out, journalPath, 5*time.Millisecond)
		close(jDone)
	}()
	t.Cleanup(func() { jCancel(); <-jDone })

	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {
			{objs: []ObjectInfo{{Key: "root/a", ETag: normal}, {Key: "root/b", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: "tok2"},
			{objs: []ObjectInfo{{Key: "root/c", ETag: normal}, {Key: "root/d", ETag: normal}}, nextToken: "tok3"},
			{objs: []ObjectInfo{{Key: "root/e", ETag: normal}, {Key: "root/f", ETag: normal}}, nextToken: ""},
		},
	}}

	l.Seed("root/")
	objCh := make(chan VerifyTask, 8)
	prefixDone := make(chan struct{})
	go func() {
		defer close(prefixDone)
		l.processPrefix("root/", "", objCh, fake, nil)
	}()
	// Checkers probe the first page's objects (terminals flow, page 0
	// completes). The rest are emitted but never probed — the kill window.
	for i := 0; i < 2; i++ {
		select {
		case task := <-objCh:
			c.Handle(task)
		case <-time.After(2 * time.Second):
			t.Fatal("page 0 task never arrived")
		}
	}
	<-prefixDone
	time.Sleep(50 * time.Millisecond) // let ticks commit the quiesced state

	// The "killed process's" journal, replayed cold.
	states, err := ReplayJournal(journalPath)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	root := states["root/"]
	if !root.Discovered || root.Token != "tok2" {
		t.Errorf("root/ = %+v, want {Discovered, Token: tok2} (cursor frozen at the last fully-probed page)", root)
	}
	sub := states["root/sub/"]
	if !sub.Discovered || sub.Token != "" {
		t.Errorf("root/sub/ = %+v, want {Discovered only}", sub)
	}

	// Seed the next run from the replayed frontier.
	l2 := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
	seedFromJournal(states, l2)
	seeds := map[string]bool{}
	for _, s := range queueItems(l2.queue) {
		seeds[s] = true
	}
	if !seeds["root/\x00tok2"] || !seeds["root/sub/"] || len(seeds) != 2 {
		t.Errorf("resume seeds = %v, want {root/\\x00tok2, root/sub/} — exactly the un-done remainder", seeds)
	}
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

// TestJournalResumeDoesNotEnqueueAJournaledSubprefixTwice — a resumed prefix
// re-lists the page its cursor points at. That page's sub-prefixes were
// written to the journal before the cursor could reach them, so the resume
// round has already seeded each of them. Handing them to the queue a second
// time listed them twice in one round — with everything under them.
func TestJournalResumeDoesNotEnqueueAJournaledSubprefixTwice(t *testing.T) {
	// The killed run's last snapshot: root/ has page 1 complete and page 2
	// in flight; page 2 holds one sub-prefix, queued and never started.
	journal := writeJournal(t, strings.Join([]string{
		"discovered\x1froot%2F",
		"cursor\x1froot%2F\x1froottok2",
		"discovered\x1froot%2Fsub-new%2F",
	}, "\n")+"\n")
	states, err := loadJournalForResume(journal)
	if err != nil {
		t.Fatal(err)
	}
	fake := &perPrefixCountingS3{scriptedS3: &scriptedS3{pages: map[string][]pageResult{
		// scriptedS3 serves a prefix's pages in request order. root/ is first
		// requested with roottok2, so its first page here is page 2.
		"root/": {
			{prefixes: []string{"root/sub-new/"}, nextToken: "roottok3"},
			{prefixes: []string{"root/sub-late/"}, nextToken: ""},
		},
		"root/sub-new/":  {{nextToken: ""}},
		"root/sub-late/": {{nextToken: ""}},
	}}, calls: map[string]int{}}
	cfg := &Config{OutputDir: t.TempDir(), ListType: 2, IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	if !seedFromJournal(states, l) {
		t.Fatal("seedFromJournal = false, want true")
	}
	objCh := make(chan VerifyTask, 16)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go l.Run(&wg, objCh, i, fake, nil)
	}
	wg.Wait()
	close(objCh)

	// root/ is listed from its cursor (2 pages). sub-new/ was seeded from the
	// journal, so it is not listed again when root/ re-lists page 2.
	// sub-late/ is on page 3, which the journal never saw: listed once.
	want := map[string]int{"root/": 2, "root/sub-new/": 1, "root/sub-late/": 1}
	for prefix, n := range want {
		if got := fake.calls[prefix]; got != n {
			t.Errorf("LIST calls for %q = %d, want %d", prefix, got, n)
		}
	}
	if len(fake.calls) != len(want) {
		t.Errorf("listed prefixes = %v, want exactly %v", fake.calls, want)
	}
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
// round-trips any token, as a resume token and as a listed page token. V1
// NextMarker is a real key and may contain "|" or "\n".
func TestSnapshotEmitsCursorWithPipeOrNewlineToken(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p1", "")
	tr.RegisterPage("p1", 1, "tok|pipe")
	tr.Terminal("p1", 0)
	tr.RegisterPage("p1", 1, "next") // listed, not complete
	tr.StartPrefix("p2", "")
	tr.RegisterPage("p2", 1, "tok\nnl")
	tr.Terminal("p2", 0)
	want := map[string]journalInFlight{
		"p1": {Prefix: "p1", Token: "tok|pipe", Listed: []string{"tok|pipe"}},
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
		for _, tok := range append([]string{e.Token}, e.Listed...) {
			ev, err := parseJournalLine(formatJournalEvent(e.Prefix, tok, journalEventCursor))
			if err != nil || ev.Token != tok {
				t.Errorf("token round-trip = (%q, %v), want %q", ev.Token, err, tok)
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
