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
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
	// hold is what a test asked the server to hold until unblock is closed
	// (see holdGET / holdLIST); isHolding is true while it waits.
	hold      func(r *http.Request) bool
	unblock   <-chan struct{}
	isHolding bool
	// failList, when set, makes the server answer the LIST of any prefix it
	// returns true for with 507 InsufficientStorage instead of a page.
	failList func(prefix string) bool
}

func newFakeListS3() *fakeListS3 {
	f := &fakeListS3{pages: map[string]string{}, objs: map[string]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "location=" {
			io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
			return
		}
		// A held request waits here, outside the lock, until the test
		// releases it.
		f.mu.Lock()
		held, unblock := f.hold != nil && f.hold(r), f.unblock
		f.mu.Unlock()
		if held {
			f.mu.Lock()
			f.isHolding = true
			f.mu.Unlock()
			<-unblock
			f.mu.Lock()
			f.isHolding = false
			f.mu.Unlock()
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
			// A failing node answers 507 — not one of the status codes the
			// aws SDK retries on its own, so one request here is one LIST
			// call by the tool's count.
			if f.failList != nil && f.failList(q.Get("prefix")) {
				w.WriteHeader(http.StatusInsufficientStorage)
				io.WriteString(w, `<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`)
				return
			}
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

// holdGET makes the server hold the GET of key: the request returns only
// once unblock is closed. A test uses it to keep a run going while it looks
// at what the run prints.
func (f *fakeListS3) holdGET(key string, unblock <-chan struct{}) {
	f.holdRequest(func(r *http.Request) bool {
		return r.Method == "GET" && r.URL.Path == "/srcbucket/"+key
	}, unblock)
}

// holdLIST is holdGET for the LIST of one prefix, the page asked for with
// marker "".
func (f *fakeListS3) holdLIST(prefix string, unblock <-chan struct{}) {
	f.holdRequest(func(r *http.Request) bool {
		return r.Method == "GET" && r.URL.Path == "/srcbucket" &&
			r.URL.Query().Get("prefix") == prefix && r.URL.Query().Get("marker") == ""
	}, unblock)
}

func (f *fakeListS3) holdRequest(hold func(*http.Request) bool, unblock <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold, f.unblock = hold, unblock
}

// holding reports whether a held request is waiting right now.
func (f *fakeListS3) holding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.isHolding
}

// progressGate is run()'s stdout for the tests that need to see the run's
// progress output while the run is held on a request. It closes Released —
// which lets the held request return — on the first progress output that
// satisfies releaseOn (by default any progress output), provided held is
// true at the time, and keeps that output (HeldLine). Output printed before
// the run reaches the hold does not count. If nothing qualifies within 5
// seconds it releases anyway, so a run that never prints what the test
// waits for fails its test instead of hanging it.
//
// It also watches the order of the shutdown: when the summary starts being
// written it holds the writer for a few progress intervals and notes whether
// a progress line is printed meanwhile (see assertProgressEnded).
type progressGate struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	held     func() bool
	want     []string // every substring a progress output must contain to release; none = any
	heldLine string
	once     sync.Once
	Released chan struct{}
	// progress counts progress outputs written so far; interrupted is set
	// when one arrives while the summary is being started.
	progress    atomic.Int64
	interrupted atomic.Bool
}

func newProgressGate(held func() bool) *progressGate {
	g := &progressGate{held: held, Released: make(chan struct{})}
	time.AfterFunc(5*time.Second, g.release)
	return g
}

func (g *progressGate) release() { g.once.Do(func() { close(g.Released) }) }

func (g *progressGate) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("[progress]")) {
		g.progress.Add(1)
	}
	if bytes.Contains(p, []byte("=== summary ===")) {
		n := g.progress.Load()
		time.Sleep(30 * time.Millisecond) // three intervals of the tests' 10ms
		if g.progress.Load() != n {
			g.interrupted.Store(true)
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.heldLine == "" && g.held() && bytes.Contains(p, []byte("[progress]")) && g.hasAll(p) {
		g.heldLine = string(bytes.TrimSuffix(p, []byte("\n")))
		g.release()
	}
	return g.buf.Write(p)
}

func (g *progressGate) hasAll(p []byte) bool {
	for _, w := range g.want {
		if !bytes.Contains(p, []byte(w)) {
			return false
		}
	}
	return true
}

// releaseOn makes the gate wait for progress output that contains every
// one of the given substrings instead of the first progress output. A test
// uses it to hold the run until the output it is interested in has been
// printed. Call it before the run starts.
func (g *progressGate) releaseOn(all ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.want = all
}

// HeldLine is the progress output that released the gate: what the run
// printed while it was held.
func (g *progressGate) HeldLine() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.heldLine
}

// assertProgressEnded fails when the run printed a progress line after its
// summary began or after it returned: a run stops its ticker before it
// prints the summary, not after.
func assertProgressEnded(t *testing.T, gate *progressGate) {
	t.Helper()
	if gate.interrupted.Load() {
		t.Errorf("a progress line was printed while the summary was being written: the ticker was not stopped before the summary")
	}
	before := gate.progress.Load()
	time.Sleep(30 * time.Millisecond) // three intervals of the tests' 10ms
	if after := gate.progress.Load(); after != before {
		t.Errorf("%d progress lines were printed after the run returned", after-before)
	}
}

func (g *progressGate) String() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.String()
}

func listingConfig(f *fakeListS3, dir string) *Config {
	return &Config{
		Endpoints: []string{host(f)}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir,
		ListConcurrency: 2, CheckConcurrency: 2, MaxKeys: 1000,
		IsCheck: true, IsSuccessLog: true, MultipartCheckMode: MultipartCheckModeOff,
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
	if data, err := os.ReadFile(filepath.Join(dir, "list_checkpoint.txt")); err != nil || len(data) != 0 {
		t.Errorf("journal after a completed scan = %q (err=%v), want empty", data, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "list_checkpoint.txt.tmp")); !os.IsNotExist(err) {
		t.Errorf("list_checkpoint.txt.tmp left behind (err=%v)", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "_unknown", "ok_objects.txt")); err != nil || strings.Count(string(data), "\n") != 2 {
		t.Errorf("ok_objects.txt = %q (err=%v), want 2 rows", data, err)
	}
}

// TestRunScanProgressLine — the scan's progress line must fire through the
// full run() wiring: the ticker prints while the scan is going, with both
// worker pools and the two queues named, and it is stopped before the
// summary. The one checker is held on the first object's GET until a line
// has been printed, so the scan cannot finish before the ticker fires.
// While it is held: the only checker has that object in hand, the other
// four wait in the object channel, and no directory waits to be listed.
func TestRunScanProgressLine(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	page := map[string]string{}
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		page[k] = k + " body"
		f.objs[k] = k + " body"
	}
	f.pages["|"] = pageXML(page)
	gate := newProgressGate(f.holding)
	f.holdGET("a", gate.Released)
	cfg := listingConfig(f, t.TempDir())
	cfg.CheckConcurrency = 1
	cfg.ProgressIntervalSec = 0.01
	if err := run(cfg, "srcbucket", "", "", "", "", "", gate); err != nil {
		t.Fatalf("run: %v\n%s", err, gate.String())
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no progress line while the scan was held:\n%s", gate.String())
	}
	requireFields(t, gate.HeldLine(),
		[]string{"[progress] list_all=5 ", "(rate=", "check_active=1/1 list_active=", " q=pfx:0 obj:4"},
		[]string{"(checked=", "(listed=", "cor_obj:", "ok_o:", "cf:", "mcf:", "lf:"},
	)
	_, summary, ok := strings.Cut(gate.String(), "=== summary ===")
	if !ok {
		t.Fatalf("no summary in output:\n%s", gate.String())
	}
	if strings.Contains(summary, "[progress]") {
		t.Errorf("a progress line was printed after the summary began:\n%s", summary)
	}
	if !strings.Contains(summary, "ok_obj: 5 ") {
		t.Errorf("summary missing ok_obj: 5\n%s", summary)
	}
}

// TestRunScanProgressLineCountsAListerHeldOnAList — a lister waiting for a
// LIST page has work in hand and counts as active. A LIST has no timeout of
// its own, so a node that stops answering them leaves the scan looking like
// this: nothing moves, and the line says which kind of worker is holding
// it, and how much is piling up behind it. The one lister listed the root,
// which holds three directories, took the first and is held on its LIST:
// the other two wait in the directory queue.
func TestRunScanProgressLineCountsAListerHeldOnAList(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{}, "d1/", "d2/", "d3/")
	f.pages["d1/|"] = pageXML(map[string]string{"d1/x": "x body"})
	f.objs["d1/x"] = "x body"
	gate := newProgressGate(f.holding)
	f.holdLIST("d1/", gate.Released)
	cfg := listingConfig(f, t.TempDir())
	cfg.ListConcurrency = 1
	cfg.ProgressIntervalSec = 0.01
	gate.releaseOn("inflight: list-0")
	cfg.InflightThresholdSec = 0.01
	if err := run(cfg, "srcbucket", "", "", "", "", "", gate); err != nil {
		t.Fatalf("run: %v\n%s", err, gate.String())
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no progress line while the scan was held:\n%s", gate.String())
	}
	requireFields(t, gate.HeldLine(),
		[]string{"list_active=1/1 ", " q=pfx:2 obj:0", "\n  inflight: list-0 ("},
		[]string{"cor_obj:", "ok_o:", "cf:", "mcf:", "lf:"},
	)
	if !strings.Contains(gate.String(), "ok_obj: 1 ") {
		t.Errorf("summary missing ok_obj: 1\n%s", gate.String())
	}
}

// TestRunListOnlyProgressLineHasNoCheckPool — a list-only scan has no
// checkers, so its progress line names the listers alone, however many
// check_concurrency asks for. The one lister is held on a LIST until such a
// line has been printed.
func TestRunListOnlyProgressLineHasNoCheckPool(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{}, "d1/", "d2/", "d3/")
	f.pages["d1/|"] = pageXML(map[string]string{"d1/x": "x body"})
	gate := newProgressGate(f.holding)
	gate.releaseOn("list_active=1/1")
	f.holdLIST("d1/", gate.Released)
	cfg := listingConfig(f, t.TempDir())
	cfg.ListConcurrency = 1
	cfg.IsCheck = false
	cfg.ProgressIntervalSec = 0.01
	if err := run(cfg, "srcbucket", "", "", "", "", "", gate); err != nil {
		t.Fatalf("run: %v\n%s", err, gate.String())
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no progress line while the scan was held:\n%s", gate.String())
	}
	requireFields(t, gate.HeldLine(),
		[]string{"[progress] list_all=", "list_active=1/1 ", " q=pfx:2 obj:0"},
		[]string{"check_active="},
	)
	if !strings.Contains(gate.String(), "list_all: 1 (list_obj: 1 ") {
		t.Errorf("summary missing list_all: 1\n%s", gate.String())
	}
}

// TestRunScanProgressLineNamesACheckerHeldOnARequest — a worker whose
// request stays open past inflight_threshold_sec is named on the line after
// the progress line, with how long the request has been open. The threshold
// is 10ms here so the test need not wait. The one checker is held on the
// first object's GET until the line that names it has been printed.
func TestRunScanProgressLineNamesACheckerHeldOnARequest(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	page := map[string]string{}
	for _, k := range []string{"a", "b", "c"} {
		page[k] = k + " body"
		f.objs[k] = k + " body"
	}
	f.pages["|"] = pageXML(page)
	gate := newProgressGate(f.holding)
	gate.releaseOn("inflight: check-0")
	f.holdGET("a", gate.Released)
	cfg := listingConfig(f, t.TempDir())
	cfg.CheckConcurrency = 1
	cfg.ProgressIntervalSec = 0.01
	cfg.InflightThresholdSec = 0.01
	if err := run(cfg, "srcbucket", "", "", "", "", "", gate); err != nil {
		t.Fatalf("run: %v\n%s", err, gate.String())
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no line named the held checker:\n%s", gate.String())
	}
	lines := strings.Split(gate.HeldLine(), "\n")
	// The progress line opens with the time it was printed.
	if len(lines) != 2 || !strings.Contains(lines[0], " [progress] ") {
		t.Fatalf("want a progress line with the inflight line right after it, got %q", gate.HeldLine())
	}
	if !regexp.MustCompile(`^  inflight: check-0 \(\d+s\)$`).MatchString(lines[1]) {
		t.Errorf("inflight line = %q", lines[1])
	}
	if !strings.Contains(gate.String(), "ok_obj: 3 ") {
		t.Errorf("summary missing ok_obj: 3\n%s", gate.String())
	}
}

// TestRunSummaryCountsFailedSnapshots — a run whose snapshots fail ends with
// the count in its summary. The scan itself is unaffected and ends normally,
// so nothing else in the output says that this run wrote no usable
// list_checkpoint.txt: without the line a disk that filled up hours ago looks like a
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
	journal := filepath.Join(dir, "list_checkpoint.txt")
	if err := os.WriteFile(journal, []byte(bad), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	// The directory, not its snapshot file: this run's output dir is the same
	// directory, so the file it reads is the one it would overwrite.
	err := run(listingConfig(f, dir), "srcbucket", "", "", "", "", dir, &buf)
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("run error = %v, want one naming line 2", err)
	}
	if data, readErr := os.ReadFile(journal); readErr != nil || string(data) != bad {
		t.Errorf("list_checkpoint.txt = %q (err=%v), want it untouched", data, readErr)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.lists) != 0 || f.gets != 0 {
		t.Errorf("the run talked to S3 (%d LIST, %d GET); want no requests", len(f.lists), f.gets)
	}
}

// TestRunResumeListRefusesAFilePath — -resume-list takes the result directory
// of the killed scan and reads the list_checkpoint.txt in it; until
// 2026-12-04 it took that file's path. A command line that still names a
// file names a directory that has no snapshot: the run fails, lists nothing,
// writes no snapshot and leaves the file alone.
func TestRunResumeListRefusesAFilePath(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{"top": "top body"})
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.pages["b/|m"] = pageXML(map[string]string{"b/y": "y body"})
	f.objs["top"], f.objs["a/x"], f.objs["b/y"] = "top body", "x body", "y body"
	dir := t.TempDir()
	// An old command line may name any file; a list_failed.txt is the one
	// the flag took until 2026-12-03.
	const rows = "a/\nb/\x1fm\n"
	listFailed := filepath.Join(dir, "list_failed.txt")
	if err := os.WriteFile(listFailed, []byte(rows), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err := run(listingConfig(f, dir), "srcbucket", "", "", "", "", listFailed, &buf)
	if err == nil {
		t.Fatal("run returned nil for a file given where -resume-list wants a directory, want an error")
	}
	if want := filepath.Join(listFailed, listCheckpointName); !strings.Contains(err.Error(), want) {
		t.Errorf("run error = %v, want it to name the snapshot it looked for, %s", err, want)
	}
	f.mu.Lock()
	lists := len(f.lists)
	f.mu.Unlock()
	if lists != 0 {
		t.Errorf("the run made %d LIST requests (%v); want none", lists, f.lists)
	}
	if data, readErr := os.ReadFile(listFailed); readErr != nil || string(data) != rows {
		t.Errorf("list_failed.txt = %q (err=%v), want it untouched", data, readErr)
	}
	// No snapshot was written over anything: this run did not start.
	if _, err := os.Stat(filepath.Join(dir, listCheckpointName)); !os.IsNotExist(err) {
		t.Errorf("the run wrote a list_checkpoint.txt (err=%v); a run that scanned nothing writes none", err)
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
	journal := journalDir(t, "discovered\x1fa/\ndiscovered\x1fb/sub/\ncursor\x1fb/\x1fB1\nlisted\x1fb/\x1fB1\x1f\n")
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
	if data, err := os.ReadFile(filepath.Join(dir, "list_checkpoint.txt")); err != nil || len(data) != 0 {
		t.Errorf("journal after the resumed scan finished = %q (err=%v), want empty", data, err)
	}
}
