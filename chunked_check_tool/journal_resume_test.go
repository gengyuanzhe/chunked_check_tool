package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// writeJournal writes content verbatim to a journal.txt in a temp dir.
func writeJournal(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.txt")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSeedFromJournalSeedsRowsInFileOrder(t *testing.T) {
	journal := writeJournal(t, "discovered\x1fa%2F\ncursor\x1fb%2F\x1fT\nlisted\x1fb%2F\x1fT\n")
	l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
	seeded, err := seedFromJournal(journal, l)
	if err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	items := queueItems(l.queue)
	if len(items) != 2 || items[0] != "a/" || items[1] != "b/\x00T" {
		t.Errorf("queue = %q, want [a/ b/ from T]", items)
	}
	if _, ok := l.listedPages[journalPageID{"b/", "T"}]; !ok {
		t.Errorf("the listed page (b/ from T) is not in the table: %v", l.listedPages)
	}
	if _, ok := l.listedPages[journalPageID{"a/", ""}]; ok {
		t.Errorf("a/ has no listed row but is in the table: %v", l.listedPages)
	}
}

// TestSeedFromJournalRejectsUnusableFiles — every way a snapshot can be
// unusable is an error. None of them may turn into a partial scan.
func TestSeedFromJournalRejectsUnusableFiles(t *testing.T) {
	cases := []struct{ name, content, wantErr string }{
		{"empty file", "", "no pending directories"},
		{"only listed rows", "listed\x1fb%2F\x1fT\n", "no pending directories"},
		{"torn last line", "discovered\x1fa%2F\ncursor\x1fb%2F\x1fT", "torn"},
		{"old done row", "discovered\x1fa%2F\ndone\x1fb%2F\n", `line 2: unknown journal verb "done"`},
		{"nonsense row", "discovered\x1fa%2F\nnonsense\n", "line 2"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
			_, err := seedFromJournal(writeJournal(t, c.content), l)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("error = %v, want one containing %q", err, c.wantErr)
			}
		})
	}
	t.Run("missing file", func(t *testing.T) {
		l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
		if _, err := seedFromJournal(filepath.Join(t.TempDir(), "nope.txt"), l); err == nil {
			t.Error("a missing journal returned nil error")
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
	tr.RegisterPage("root/", 1, "tok2") // page 0
	tr.Terminal("root/", 0)             // page 0 complete
	tr.RegisterPage("root/", 2, "tok3") // page 1: listed, objects not checked
	path := filepath.Join(t.TempDir(), "journal.txt")
	if err := writeJournalSnapshot(path, q, tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	l2 := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
	if seeded, err := seedFromJournal(path, l2); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	items := queueItems(l2.queue)
	if len(items) != 2 || items[0] != "root/sub/" || items[1] != "root/\x00tok2" {
		t.Errorf("resume seeds = %q, want [root/sub/ root/ from tok2]", items)
	}
	if _, ok := l2.listedPages[journalPageID{"root/", "tok2"}]; !ok {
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
		"listed\x1froot%2F\x1froottok2",
	}, "\n")+"\n")
	fake := &perPrefixCountingS3{scriptedS3: &scriptedS3{pages: map[string][]pageResult{
		// scriptedS3 serves a prefix's pages in request order: root/ is first
		// requested from roottok2, so its first page here is the listed one.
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
// re-listed page again, so its own snapshot carries the same listed row: a
// second kill and resume skips the sub-prefixes again.
func TestJournalResumeSecondKillStillSkips(t *testing.T) {
	journal := writeJournal(t, "discovered\x1froot%2Fsub%2F\ncursor\x1froot%2F\x1froottok2\nlisted\x1froot%2F\x1froottok2\n")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	l, tr := newJournaledLister(t)
	if seeded, err := seedFromJournal(journal, l); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	// Take root/ out of the queue the way Run does.
	for {
		item, ok := l.queue.Pop(l.onStart)
		if !ok {
			t.Fatal("root/ was not seeded")
		}
		if strings.HasPrefix(item, "root/\x00") {
			break
		}
	}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "roottok2", objCh, fake, nil)
	if items := queueItems(l.queue); containsString(items, "root/sub/") {
		t.Errorf("root/sub/ was queued a second time; queue = %v", items)
	}
	path := filepath.Join(t.TempDir(), "journal.txt")
	if err := writeJournalSnapshot(path, l.queue, tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), "listed\x1froot%2F\x1froottok2\n") {
		t.Errorf("this round's snapshot lost the listed row: %q (err=%v)", data, err)
	}
}
