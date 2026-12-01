package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// fakeListS3 is an httptest S3 server for S3-listing runs through run(). A GET on
// the bucket path is a LIST (V1, delimiter "/"), answered the way a ListObjects
// server answers a page asked for with a marker; anything under it is an
// object GET. The SDK adds a query string to every request, so LIST is told
// apart by the path, never by the presence of query parameters.
type fakeListS3 struct {
	*httptest.Server
	pages map[string]string // "prefix|marker" → ListBucketResult XML
	objs  map[string]string // key → body
	mu    sync.Mutex
	lists []string // "prefix|marker" of every LIST request
	gets  int
}

func newFakeListS3() *fakeListS3 {
	f := &fakeListS3{pages: map[string]string{}, objs: map[string]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "location=" {
			io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.Method == "HEAD" && r.URL.Path == "/srcbucket" {
			// HEAD bucket (preflight probe).
			w.WriteHeader(200)
			return
		}
		if r.URL.Path == "/srcbucket" {
			q := r.URL.Query()
			key := q.Get("prefix") + "|" + q.Get("marker")
			f.lists = append(f.lists, key)
			w.Header().Set("Content-Type", "application/xml")
			io.WriteString(w, f.pages[key])
			return
		}
		f.gets++
		io.WriteString(w, f.objs[strings.TrimPrefix(r.URL.Path, "/srcbucket/")])
	}))
	return f
}

// pageXML renders one complete (not truncated) page.
func pageXML(objs map[string]string, prefixes ...string) string {
	var b strings.Builder
	b.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>srcbucket</Name><IsTruncated>false</IsTruncated>`)
	for _, k := range slices.Sorted(maps.Keys(objs)) {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>&#34;%s&#34;</ETag><Size>%d</Size></Contents>`, k, md5Hex([]byte(objs[k])), len(objs[k]))
	}
	for _, p := range prefixes {
		fmt.Fprintf(&b, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, p)
	}
	b.WriteString(`</ListBucketResult>`)
	return b.String()
}

func host(f *fakeListS3) string { return strings.TrimPrefix(f.URL, "http://") }

func listingConfig(f *fakeListS3, dir string) *Config {
	return &Config{
		Endpoints: []string{host(f)}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir,
		ListConcurrency: 2, CheckConcurrency: 2, MaxKeys: 1000,
		IsCheck: true, IsSuccessLog: true, MultipartCheckMode: MultipartCheckModeOff,
		ProgressInterval: 1000,
	}
}

// TestRunMode2CompletedScanLeavesAnEmptyJournal — a scan that finishes has
// nothing pending: the final snapshot is an empty file and no temp file is
// left behind.
func TestRunMode2CompletedScanLeavesAnEmptyJournal(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{"top": "top body"}, "a/")
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.objs["top"], f.objs["a/x"] = "top body", "x body"
	dir := t.TempDir()
	var buf bytes.Buffer
	if err := run(listingConfig(f, dir), "srcbucket", "", "", "", "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "journal.txt")); err != nil || len(data) != 0 {
		t.Errorf("journal after a completed scan = %q (err=%v), want empty", data, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "journal.txt.tmp")); !os.IsNotExist(err) {
		t.Errorf("journal.txt.tmp left behind (err=%v)", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "_unknown", "ok_objects.txt")); err != nil || strings.Count(string(data), "\n") != 2 {
		t.Errorf("ok_objects.txt = %q (err=%v), want 2 rows", data, err)
	}
}

// TestRunSummaryCountsFailedSnapshots — a run whose snapshots fail ends with
// the count in its summary. The scan itself is unaffected and ends normally,
// so nothing else in the output says that this run wrote no usable
// journal.txt: without the line a disk that filled up hours ago looks like a
// clean run.
func TestRunSummaryCountsFailedSnapshots(t *testing.T) {
	var logs bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	journalFileSync = func(*os.File) error { return errors.New("disk full") }
	journalDirSync = func(string) error { return nil }

	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{"top": "top body"})
	f.objs["top"] = "top body"
	var buf bytes.Buffer
	if err := run(listingConfig(f, t.TempDir()), "srcbucket", "", "", "", "", "", &buf); err != nil {
		t.Fatalf("run: %v (a failed snapshot does not fail the scan)", err)
	}
	// The first snapshot carries the seeds and the last one the empty end
	// state; with the default 1-hour interval no periodic one comes between.
	if !strings.Contains(buf.String(), "\njournal_snapshot_failed: 2\n") {
		t.Errorf("summary does not say journal_snapshot_failed: 2\nfull:\n%s", buf.String())
	}
}

// TestRunResumeJournalBadFileScansNothingAndKeepsTheFile — the output dir is
// the killed run's directory, so the file being resumed is the file this run
// would overwrite. When it cannot be read the run must scan nothing, leave
// the file alone and fail: scanning part of it, or overwriting it, loses
// directories for good.
func TestRunResumeJournalBadFileScansNothingAndKeepsTheFile(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.objs["a/x"] = "x body"
	dir := t.TempDir()
	const bad = "discovered\x1fa%2F\ndone\x1fb%2F\n" // the old append-only format
	journal := filepath.Join(dir, "journal.txt")
	if err := os.WriteFile(journal, []byte(bad), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err := run(listingConfig(f, dir), "srcbucket", "", "", "", "", journal, &buf)
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("run error = %v, want one naming line 2", err)
	}
	if data, readErr := os.ReadFile(journal); readErr != nil || string(data) != bad {
		t.Errorf("journal.txt = %q (err=%v), want it untouched", data, readErr)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.lists) != 0 || f.gets != 0 {
		t.Errorf("the run talked to S3 (%d LIST, %d GET); want no requests", len(f.lists), f.gets)
	}
}

// TestRunResumeJournalListsOnlyWhatTheSnapshotSays — directories named in
// the snapshot are listed, the rest of the bucket is not, and a listed page's
// sub-prefixes are not queued again by the re-listed page.
//
// The snapshot is one the tool could have written: when the run was killed,
// b/'s page from B1 had been listed, so its sub-prefix b/sub/ had been queued
// before the page was registered and has a row of its own, ahead of b/'s
// in-flight rows. Resuming, b/ re-lists that page from its cursor; the
// listed row keeps the page from queueing b/sub/ a second time, and b/sub/
// is still listed exactly once, from its own row — neither twice nor never.
//
// That the listing workers start only after seeding is pinned
// deterministically by TestRunResumeJournalBadFileScansNothingAndKeepsTheFile;
// the listed-row race this test also covers (a worker taking b/ before the
// reader reached its listed row would queue b/sub/ twice) is timing-dependent.
func TestRunResumeJournalListsOnlyWhatTheSnapshotSays(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.pages["b/|B1"] = pageXML(map[string]string{"b/y": "y body"}, "b/sub/")
	f.pages["b/sub/|"] = pageXML(map[string]string{"b/sub/z": "z body"})
	f.objs["a/x"], f.objs["b/y"], f.objs["b/sub/z"] = "x body", "y body", "z body"
	dir := t.TempDir()
	journal := writeJournal(t, "discovered\x1fa/\ndiscovered\x1fb/sub/\ncursor\x1fb/\x1fB1\nlisted\x1fb/\x1fB1\x1f\n")
	var buf bytes.Buffer
	if err := run(listingConfig(f, dir), "srcbucket", "", "", "", "", journal, &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	// A result row is the bucket, the escaped key, and the object's ETag.
	row := func(key, body string) string {
		// a/x and b/sub/z are their own S3 form: letters and '/' are not escaped
		return "srcbucket\x1f" + key + "\x1f" + md5Hex([]byte(body)) + "\n"
	}
	if data, err := os.ReadFile(filepath.Join(dir, "_unknown", "ok_objects.txt")); err != nil ||
		!strings.Contains(string(data), row("a/x", "x body")) ||
		!strings.Contains(string(data), row("b/y", "y body")) ||
		!strings.Contains(string(data), row("b/sub/z", "z body")) ||
		strings.Count(string(data), "\n") != 3 {
		t.Errorf("ok_objects.txt = %q (err=%v), want exactly a/x, b/y and b/sub/z", data, err)
	}
	f.mu.Lock()
	got := map[string]int{}
	for _, k := range f.lists {
		got[k]++
	}
	f.mu.Unlock()
	if want := map[string]int{"a/|": 1, "b/|B1": 1, "b/sub/|": 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("LIST requests = %v, want %v (b/sub/ exactly once)", got, want)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "journal.txt")); err != nil || len(data) != 0 {
		t.Errorf("journal after the resumed scan finished = %q (err=%v), want empty", data, err)
	}
}
