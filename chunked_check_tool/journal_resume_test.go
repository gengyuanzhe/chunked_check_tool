package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// writeJournal writes content verbatim to a list_checkpoint.txt in a temp dir.
func writeJournal(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "list_checkpoint.txt")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

// journalDir leaves content as the list_checkpoint.txt of a temp directory,
// the result directory of a killed scan, and returns the directory: that is
// what a -resume-list run is given.
func journalDir(t *testing.T, content string) string {
	t.Helper()
	return filepath.Dir(writeJournal(t, content))
}

func TestSeedFromJournalSeedsRowsInFileOrder(t *testing.T) {
	journal := writeJournal(t, "discovered\x1fa%2F\ncursor\x1fb%2F\x1fT\nlisted\x1fb%2F\x1fT\x1fU\n")
	l := NewLister(NewQueue(), nil, NewStats(), &Config{IsCheck: true})
	seeded, err := seedFromJournal(journal, l)
	if err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	items := queueItems(l.queue)
	if len(items) != 2 || items[0] != "a/" || items[1] != "b/\x00T" {
		t.Errorf("queue = %q, want [a/ b/ from T]", items)
	}
	if _, ok := l.listedPages[journalPageID{"b/", "T", "U"}]; !ok {
		t.Errorf("the listed page (b/ from T to U) is not in the table: %v", l.listedPages)
	}
	if _, ok := l.listedPages[journalPageID{"a/", "", ""}]; ok {
		t.Errorf("a/ has no listed row but is in the table: %v", l.listedPages)
	}
	if _, ok := l.listedPages[journalPageID{"b/", "T", ""}]; ok {
		t.Errorf("a page of b/ from T that ends elsewhere is in the table: %v", l.listedPages)
	}
}

// TestSeedFromJournalRejectsUnusableFiles — every way a snapshot can be
// unusable is an error. None of them may turn into a partial scan.
func TestSeedFromJournalRejectsUnusableFiles(t *testing.T) {
	cases := []struct{ name, content, wantErr string }{
		{"empty file", "", "no pending directories"},
		{"only listed rows", "listed\x1fb%2F\x1fT\x1fU\n", "no pending directories"},
		{"torn last line", "discovered\x1fa%2F\ncursor\x1fb%2F\x1fT", "torn"},
		{"old done row", "discovered\x1fa%2F\ndone\x1fb%2F\n", `line 2: unknown journal verb "done"`},
		{"listed row without end marker", "discovered\x1fa%2F\nlisted\x1fb%2F\x1fT\n", "line 2"},
		{"cursor marker with a bad escape", "cursor\x1fp\x1fT%zz\n", `line 1: cursor marker invalid escape`},
		{"nonsense row", "discovered\x1fa%2F\nnonsense\n", "line 2"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l := NewLister(NewQueue(), nil, NewStats(), &Config{IsCheck: true})
			_, err := seedFromJournal(writeJournal(t, c.content), l)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("error = %v, want one containing %q", err, c.wantErr)
			}
		})
	}
	t.Run("missing file", func(t *testing.T) {
		l := NewLister(NewQueue(), nil, NewStats(), &Config{IsCheck: true})
		_, err := seedFromJournal(filepath.Join(t.TempDir(), "nope.txt"), l)
		if err == nil || !strings.Contains(err.Error(), "journal") {
			t.Errorf("error = %v, want one that names the journal", err)
		}
	})
}

// TestJournalResumeRoundTrip — a snapshot taken mid-scan seeds the next run
// with exactly what was not finished: queued directories from their rows,
// taken directories from their cursor, listed pages in the small table.
func TestJournalResumeRoundTrip(t *testing.T) {
	q := NewQueue()
	q.Push("root/sub/")
	tr := NewJournalTracker()
	tr.StartPrefix("root/", "")
	tr.RegisterPage("root/", "", 1, "tok2")     // page 0
	tr.Terminal("root/", 0)                     // page 0 complete
	tr.RegisterPage("root/", "tok2", 2, "tok3") // page 1: listed, objects not checked
	path := filepath.Join(t.TempDir(), "list_checkpoint.txt")
	if err := writeJournalSnapshot(path, q, tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	// Page 1 starts at page 0's marker and returned tok3: both are in its row.
	if data, err := os.ReadFile(path); err != nil || !strings.Contains(string(data), "listed\x1froot/\x1ftok2\x1ftok3\n") {
		t.Errorf("the listed row does not carry the page's end marker: %q (err=%v)", data, err)
	}
	l2 := NewLister(NewQueue(), nil, NewStats(), &Config{IsCheck: true})
	if seeded, err := seedFromJournal(path, l2); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	items := queueItems(l2.queue)
	if len(items) != 2 || items[0] != "root/sub/" || items[1] != "root/\x00tok2" {
		t.Errorf("resume seeds = %q, want [root/sub/ root/ from tok2]", items)
	}
	if _, ok := l2.listedPages[journalPageID{"root/", "tok2", "tok3"}]; !ok {
		t.Errorf("the listed page is missing from the table: %v", l2.listedPages)
	}
}

// TestJournalResumeDoesNotEnqueueAListedSubprefixTwice — a resumed prefix
// re-lists the page its cursor points at. That page's sub-prefixes are rows
// of the same snapshot, so they are already queued; the listed row is what
// keeps the lister from queueing them a second time.
func TestJournalResumeDoesNotEnqueueAListedSubprefixTwice(t *testing.T) {
	journal := writeJournal(t, strings.Join([]string{
		"discovered\x1froot%2Fsub-new%2F",
		"cursor\x1froot%2F\x1froottok2",
		"listed\x1froot%2F\x1froottok2\x1froottok3",
	}, "\n")+"\n")
	fake := &perPrefixCountingS3{scriptedS3: &scriptedS3{pages: map[string][]pageResult{
		// scriptedS3 serves a prefix's pages in request order: root/ is first
		// requested from roottok2, so its first page here is the listed one,
		// from roottok2 to roottok3 like its row says.
		"root/": {
			{prefixes: []string{"root/sub-new/"}, nextMarker: "roottok3"},
			{prefixes: []string{"root/sub-late/"}, nextMarker: ""},
		},
		"root/sub-new/":  {{nextMarker: ""}},
		"root/sub-late/": {{nextMarker: ""}},
	}}, calls: map[string]int{}}
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	if seeded, err := seedFromJournal(journal, l); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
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
	// snapshot and is on the listed page, so it is not queued again.
	// sub-late/ is on the next page, which the snapshot never saw: listed once.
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

// TestJournalResumeSecondKillStillSkips — the resume round registers the
// re-listed page again, so its own snapshot carries the same listed row, end
// marker included: a second kill and resume skips the sub-prefixes again.
func TestJournalResumeSecondKillStillSkips(t *testing.T) {
	journal := writeJournal(t, "discovered\x1froot%2Fsub%2F\ncursor\x1froot%2F\x1froottok2\nlisted\x1froot%2F\x1froottok2\x1froottok3\n")
	const normal = "0123456789abcdef0123456789abcdef"
	// What root/ lists from its cursor, the same in every round: the listed
	// page, from roottok2 to roottok3, with an object that is never checked
	// and a sub-prefix; then an empty last page.
	newFake := func() *scriptedS3 {
		return &scriptedS3{pages: map[string][]pageResult{
			"root/": {
				{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextMarker: "roottok3"},
				{nextMarker: ""},
			},
		}}
	}
	// resumeAndKill runs one resume round from the snapshot at path and stops
	// where a kill finds it: a worker took every seeded directory and listed
	// root/'s pages, the object is not checked yet.
	resumeAndKill := func(t *testing.T, path string) (*Lister, *JournalTracker) {
		t.Helper()
		l, tr := newJournaledLister(t)
		if seeded, err := seedFromJournal(path, l); err != nil || !seeded {
			t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
		}
		// Take every seeded directory out of the queue the way Run does, so
		// that whatever is in the queue afterwards was put there by the page.
		// The queue stays open for that page; the count is what ends the loop.
		var tookRoot bool
		for n := l.queue.Len(); n > 0; n-- {
			item, ok := l.queue.Pop(l.onStart)
			if !ok {
				t.Fatal("the queue closed under a seeded directory")
			}
			tookRoot = tookRoot || strings.HasPrefix(item, "root/\x00")
		}
		if !tookRoot {
			t.Fatal("root/ was not seeded")
		}
		objCh := make(chan VerifyTask, 1)
		l.processPrefix("root/", "roottok2", objCh, newFake())
		if items := queueItems(l.queue); containsString(items, "root/sub/") {
			t.Errorf("root/sub/ was queued a second time; queue = %v", items)
		}
		return l, tr
	}
	l, tr := resumeAndKill(t, journal)
	path := filepath.Join(t.TempDir(), "list_checkpoint.txt")
	if err := writeJournalSnapshot(path, l.queue, tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), "listed\x1froot/\x1froottok2\x1froottok3\n") {
		t.Errorf("this round's snapshot lost the listed row: %q (err=%v)", data, err)
	}
	// The second kill, the second resume: the same page, from the new snapshot.
	resumeAndKill(t, path)
}
