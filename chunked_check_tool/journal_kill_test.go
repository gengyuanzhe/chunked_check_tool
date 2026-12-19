//go:build unix

package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// journal_kill_test.go — the journal against a process that is killed for
// real.
//
// Every other journal test calls run() inside the test process. This one
// starts the tool as a child process (the test binary itself, re-executed
// with an environment marker; see TestJournalKillHelperProcess), SIGKILLs it
// twice in the middle of a scan, resumes it twice with -resume-list, and
// checks what only a real kill can show. It keeps in the repository the run
// AGENTS §7.4 records: what the kill leaves on disk is a whole snapshot that
// says exactly what was not finished, a resume goes on from it without
// listing a finished directory again, and the rounds together check every
// object of the bucket.
//
// Where the kill lands does not depend on the machine's speed. The fake S3
// holds every LIST once the root listing asks for a chosen page, and holds
// the GETs of the objects on the heldPages root pages before it. Listing
// stops there. The four checkers end up blocked on held objects, so the
// objects listed after those stay unchecked; the periodic snapshots settle;
// and the test kills the process after the second snapshot taken while held.
// So a killed run always leaves the same journal where it matters: the root's
// cursor at the first page whose objects are held, a listed row for each of
// the heldPages pages from the cursor on, and a row for every sub-directory
// that was not finished. Which sub-directories have their object still
// unchecked depends on timing; each of them has a listed row of its own.

// heldPages is how many root pages before the held one have their objects'
// GETs held. They are listed but their pages cannot complete, so the journal
// carries the root's cursor at the first of them and a listed row per page.
const heldPages = 3

// killBucket is the bucket the fake serves: `pairs` objects e00000-a… and
// `pairs` directories e00000-b/… with one object each, interleaved in key
// order, so that every root page but the last mixes objects and directories.
type killBucket struct {
	pairs   int
	maxKeys int
	body    string
	objects map[string]string // key → body
}

func newKillBucket(pairs, maxKeys int) *killBucket {
	b := &killBucket{pairs: pairs, maxKeys: maxKeys, body: strings.Repeat("x", 100), objects: map[string]string{}}
	for i := 0; i < pairs; i++ {
		b.objects[fmt.Sprintf("e%05d-a", i)] = b.body
		b.objects[fmt.Sprintf("e%05d-b/obj", i)] = b.body
	}
	return b
}

// pageOf returns the root page the object sits on: object i is entry 2i and
// the object of directory i is entry 2i+1.
func (b *killBucket) pageOf(key string) int {
	i, err := strconv.Atoi(key[1:6])
	if err != nil {
		return -1
	}
	entry := 2 * i
	if strings.HasSuffix(key, "-b/obj") {
		entry++
	}
	return entry / b.maxKeys
}

func (b *killBucket) pages() int { return (2*b.pairs + b.maxKeys - 1) / b.maxKeys }

// entryName is the name of root entry e: the object e/2 for an even e, the
// directory e/2 for an odd one. In key order the entries are e00000-a,
// e00000-b/, e00001-a, e00001-b/, …
func (b *killBucket) entryName(e int) string {
	if e%2 == 0 {
		return fmt.Sprintf("e%05d-a", e/2)
	}
	return fmt.Sprintf("e%05d-b/", e/2)
}

// markerOfPage is the marker the root's page is asked with: "" for the first
// page, the name of the entry before it for any other. pageOfMarker is its
// inverse.
func (b *killBucket) markerOfPage(page int) string {
	if page == 0 {
		return ""
	}
	return b.entryName(page*b.maxKeys - 1)
}

// pageOfMarker is the page a root listing that asks for marker starts at.
func (b *killBucket) pageOfMarker(marker string) int {
	return b.startEntry(marker) / b.maxKeys
}

// startEntry is the first root entry after marker: 0 for "", which is where
// a listing without a marker starts. A marker that names no entry of the
// bucket sorts after all of them, so it starts an empty page.
func (b *killBucket) startEntry(marker string) int {
	if marker == "" {
		return 0
	}
	if len(marker) < 7 || marker[0] != 'e' {
		return 2 * b.pairs
	}
	i, err := strconv.Atoi(marker[1:6])
	if err != nil || i < 0 || i >= b.pairs {
		return 2 * b.pairs
	}
	switch marker[6:] {
	case "-a": // entry 2i
		return 2*i + 1
	case "-b/": // entry 2i+1
		return 2*i + 2
	}
	return 2 * b.pairs
}

// listXML is the page a LIST of prefix asking for marker returns. The fake
// pages the way a ListObjects (V1) server does: a truncated page ends with
// NextMarker, the name of its last entry, and the next page starts after it.
func (b *killBucket) listXML(prefix, marker string) string {
	var sb strings.Builder
	sb.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bkt</Name><Prefix>`)
	sb.WriteString(prefix)
	sb.WriteString(`</Prefix><IsTruncated>`)
	if prefix != "" { // a directory is one page with its one object
		fmt.Fprintf(&sb, `false</IsTruncated><Contents><Key>%sobj</Key><ETag>&#34;%s&#34;</ETag><Size>100</Size></Contents></ListBucketResult>`,
			prefix, md5Hex([]byte(b.body)))
		return sb.String()
	}
	entries := 2 * b.pairs
	start := b.startEntry(marker)
	end := min(start+b.maxKeys, entries)
	if end < entries {
		sb.WriteString(`true</IsTruncated><NextMarker>` + b.entryName(end-1) + `</NextMarker>`)
	} else {
		sb.WriteString(`false</IsTruncated>`)
	}
	for e := start; e < end; e++ {
		if e%2 == 0 {
			fmt.Fprintf(&sb, `<Contents><Key>e%05d-a</Key><ETag>&#34;%s&#34;</ETag><Size>100</Size></Contents>`, e/2, md5Hex([]byte(b.body)))
		} else {
			fmt.Fprintf(&sb, `<CommonPrefixes><Prefix>e%05d-b/</Prefix></CommonPrefixes>`, e/2)
		}
	}
	sb.WriteString(`</ListBucketResult>`)
	return sb.String()
}

type killRequest struct {
	kind string // "list", "get" or "location"

	prefix, marker               string
	listType, delimiter, maxKeys string
	key                          string
}

// killS3 is the fake S3: it serves killBucket and remembers every request,
// the held ones too — the scan did ask for them.
type killS3 struct {
	srv    *httptest.Server
	bucket *killBucket

	mu            sync.Mutex
	log           []killRequest
	holdListAt    int // every LIST is held once the root listing asks for this entry; -1 = never
	holdGetAtPage int // the GETs of the objects on root pages from this one on are held; -1 = never
	holding       bool
	release       chan struct{} // closed by endRound
}

func newKillS3(t *testing.T, b *killBucket) *killS3 {
	t.Helper()
	f := &killS3{bucket: b, holdListAt: -1, holdGetAtPage: -1, release: make(chan struct{})}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *killS3) host() string { return strings.TrimPrefix(f.srv.URL, "http://") }

func (f *killS3) handle(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f.mu.Lock()
	if q.Has("location") {
		f.log = append(f.log, killRequest{kind: "location"})
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
		return
	}
	release := f.release
	if r.Method == "HEAD" && r.URL.Path == "/bkt" {
		// HEAD bucket (preflight probe). Not a LIST.
		f.mu.Unlock()
		w.WriteHeader(200)
		return
	}
	if r.URL.Path == "/bkt" {
		req := killRequest{kind: "list", prefix: q.Get("prefix"), marker: q.Get("marker"),
			listType: q.Get("list-type"), delimiter: q.Get("delimiter"), maxKeys: q.Get("max-keys")}
		f.log = append(f.log, req)
		start := f.bucket.startEntry(req.marker)
		if req.prefix == "" && f.holdListAt >= 0 && start >= f.holdListAt {
			f.holding = true
		}
		hold := f.holding
		f.mu.Unlock()
		if hold {
			f.untilReleased(r, release)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, f.bucket.listXML(req.prefix, req.marker))
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/bkt/")
	f.log = append(f.log, killRequest{kind: "get", key: key})
	hold := f.holdGetAtPage >= 0 && f.bucket.pageOf(key) >= f.holdGetAtPage
	body, known := f.bucket.objects[key]
	f.mu.Unlock()
	if !known {
		w.WriteHeader(404)
		return
	}
	if hold {
		f.untilReleased(r, release)
		return
	}
	io.WriteString(w, body)
}

// untilReleased returns when the round is over, or when the client went
// away: the process that asked is killed while held.
func (f *killS3) untilReleased(r *http.Request, release <-chan struct{}) {
	select {
	case <-release:
	case <-r.Context().Done():
	}
}

// startRound forgets the requests of the round before and chooses what to
// hold: every LIST once the root listing asks for page holdAtPage, and the
// GETs of the objects on the heldPages root pages before it. holdAtPage < 0
// holds nothing.
func (f *killS3) startRound(holdAtPage int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = nil
	f.release = make(chan struct{})
	f.holding = false
	f.holdListAt, f.holdGetAtPage = -1, -1
	if holdAtPage >= 0 {
		f.holdListAt = holdAtPage * f.bucket.maxKeys
		f.holdGetAtPage = holdAtPage - heldPages
	}
}

// endRound lets the held requests go and returns what the round asked for.
func (f *killS3) endRound() []killRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	close(f.release)
	f.holdListAt, f.holdGetAtPage, f.holding = -1, -1, false
	return append([]killRequest(nil), f.log...)
}

func (f *killS3) isHolding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

// TestJournalKillHelperProcess is not a test: it is what the child process
// runs. startKillRound re-executes the test binary with -test.run naming this
// function and CCT_JOURNAL_KILL_HELPER=1 in the environment. The child then
// runs the tool's real main with the flags given after "--", so the scan
// goes through the real flag parsing, config file and run.log.
func TestJournalKillHelperProcess(t *testing.T) {
	if os.Getenv("CCT_JOURNAL_KILL_HELPER") == "" {
		return
	}
	os.Args = append([]string{"chunked_check_tool"}, flag.Args()...)
	main()
	os.Exit(0)
}

// killRound is one run of the tool as a child process.
type killRound struct {
	name    string
	outPath string // stdout + stderr of the process
	cmd     *exec.Cmd
	done    chan struct{} // closed once the process has exited
	waitErr error         // set before done is closed
	state   *os.ProcessState
}

func startKillRound(t *testing.T, work, name string, toolArgs ...string) *killRound {
	t.Helper()
	outPath := filepath.Join(work, name+".out")
	out, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestJournalKillHelperProcess$", "--"}, toolArgs...)...)
	cmd.Env = append(os.Environ(), "CCT_JOURNAL_KILL_HELPER=1")
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	r := &killRound{name: name, outPath: outPath, cmd: cmd, done: make(chan struct{})}
	go func() {
		r.waitErr = cmd.Wait()
		r.state = cmd.ProcessState
		out.Close()
		close(r.done)
	}()
	t.Cleanup(func() {
		select {
		case <-r.done: // it exited on its own
		default:
			cmd.Process.Kill()
		}
	})
	return r
}

// output returns what the process wrote to stdout and stderr so far.
func (r *killRound) output() string {
	data, _ := os.ReadFile(r.outPath)
	return string(data)
}

func (r *killRound) exitDescription() string {
	if r.waitErr == nil {
		return "exit code 0"
	}
	return r.waitErr.Error()
}

func waitUntil(t *testing.T, r *killRound, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		select {
		case <-r.done:
			t.Fatalf("%s ended (%s) while the test waited for %s. Its output:\n%s", r.name, r.exitDescription(), what, r.output())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s. Output of %s so far:\n%s", what, r.name, r.output())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitExit waits for the process to exit by itself.
func waitExit(t *testing.T, r *killRound) {
	t.Helper()
	select {
	case <-r.done:
	case <-time.After(60 * time.Second):
		t.Fatalf("%s did not finish in 60 s. Its output so far:\n%s", r.name, r.output())
	}
}

// killWhenSettled kills the process once its state is stable: the fake holds
// the listing, and two snapshots have been written since. By the second one
// the journal on disk no longer changes.
func killWhenSettled(t *testing.T, f *killS3, r *killRound, runLog string) {
	t.Helper()
	waitUntil(t, r, "the fake to hold the listing", f.isHolding)
	settled := countSnapshotLines(t, runLog) + 2
	waitUntil(t, r, "the snapshots taken while held", func() bool {
		return countSnapshotLines(t, runLog) >= settled
	})
	if err := r.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill %s: %v", r.name, err)
	}
	<-r.done
}

// killSnapshotLine is the line the tool logs for a snapshot it wrote.
var killSnapshotLine = regexp.MustCompile(`journal: snapshot \S+: queued=(\d+) in_flight=(\d+) bytes=(\d+) took=\S+`)

func readRunLog(t *testing.T, runLog string) string {
	t.Helper()
	data, err := os.ReadFile(runLog)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return string(data)
}

// countSnapshotLines counts the snapshot lines of runLog, failed snapshots
// included: they start the same way.
func countSnapshotLines(t *testing.T, runLog string) int {
	t.Helper()
	return strings.Count(readRunLog(t, runLog), "journal: snapshot ")
}

// lastSnapshot returns the numbers of the last snapshot line of runLog, and
// fails on any journal line that reports an error — from any round, since
// every round appends to the same run.log.
func lastSnapshot(t *testing.T, runLog string) (queued, inFlight, bytes int) {
	t.Helper()
	for _, line := range strings.Split(readRunLog(t, runLog), "\n") {
		// " journal: " with a space before it: the tool's own lines. The
		// config dump's "resume_list: (none)" is not one of them.
		if !strings.Contains(line, " journal: ") {
			continue
		}
		if m := killSnapshotLine.FindStringSubmatch(line); m != nil {
			queued, _ = strconv.Atoi(m[1])
			inFlight, _ = strconv.Atoi(m[2])
			bytes, _ = strconv.Atoi(m[3])
		} else {
			t.Errorf("run.log has a journal line that reports an error: %s", strings.TrimSpace(line))
		}
	}
	return queued, inFlight, bytes
}

// readJournalRows reads list_checkpoint.txt as the last snapshot left it and checks
// that it is one whole snapshot.
func readJournalRows(t *testing.T, path string) []journalEvent {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if len(data) == 0 || data[len(data)-1] != '\n' {
		last := byte(0)
		if len(data) > 0 {
			last = data[len(data)-1]
		}
		t.Fatalf("%s is %d bytes and its last byte is %#02x; want a whole snapshot: not empty, ending with a newline", path, len(data), last)
	}
	var rows []journalEvent
	for _, line := range strings.Split(string(data[:len(data)-1]), "\n") {
		ev, err := parseJournalLine(line)
		if err != nil {
			t.Errorf("a row of %s does not parse: %q: %v", path, line, err)
			continue
		}
		rows = append(rows, ev)
	}
	return rows
}

// killSnapshot is a journal grouped by row kind.
type killSnapshot struct {
	rows       []journalEvent // as the file holds them, in order
	dirRows    []journalEvent // the discovered and cursor rows, in file order
	listedRows []journalEvent
}

func newKillSnapshot(rows []journalEvent) killSnapshot {
	s := killSnapshot{rows: rows}
	for _, ev := range rows {
		if ev.Kind == journalEventListed {
			s.listedRows = append(s.listedRows, ev)
		} else {
			s.dirRows = append(s.dirRows, ev)
		}
	}
	return s
}

// rootCursorPage is the page the root's cursor row resumes from.
func rootCursorPage(t *testing.T, b *killBucket, s killSnapshot) int {
	t.Helper()
	for _, ev := range s.rows {
		if ev.Prefix == "" && ev.Kind == journalEventCursor {
			return b.pageOfMarker(ev.Marker)
		}
	}
	t.Fatalf("the journal has no cursor row for the root. Its rows:\n%s", describeRows(s.rows))
	return -1
}

func describeRows(rows []journalEvent) string {
	var sb strings.Builder
	for _, ev := range rows[:min(len(rows), 40)] {
		fmt.Fprintf(&sb, "  %s\n", formatJournalEvent(ev.Prefix, ev.Marker, ev.Next, ev.Kind))
	}
	if len(rows) > 40 {
		fmt.Fprintf(&sb, "  … %d more rows\n", len(rows)-40)
	}
	return sb.String()
}

// killFacts is what a round did and left: its journal, the root pages it
// asked for, and how often it listed each sub-directory.
type killFacts struct {
	snap      killSnapshot
	rootPages []int
	dirs      map[string]int
}

// checkRequests checks every request the round made and returns the root
// pages it asked for, in order, and how often it listed each sub-directory.
func checkRequests(t *testing.T, b *killBucket, reqs []killRequest) (rootPages []int, dirs map[string]int) {
	t.Helper()
	dirs = map[string]int{}
	for _, req := range reqs {
		switch req.kind {
		case "location":
		case "list":
			if req.listType != "" || req.delimiter != "/" || req.maxKeys != strconv.Itoa(b.maxKeys) {
				t.Errorf("a LIST asked for list-type=%q delimiter=%q max-keys=%q; want no list-type (V1), / and %d", req.listType, req.delimiter, req.maxKeys, b.maxKeys)
			}
			if req.prefix == "" {
				if page := b.pageOfMarker(req.marker); b.markerOfPage(page) == req.marker {
					rootPages = append(rootPages, page)
				} else {
					t.Errorf("the root was listed from marker %q, which is not the start of a page", req.marker)
				}
			} else if _, known := b.objects[req.prefix+"obj"]; known {
				dirs[req.prefix]++
			} else {
				t.Errorf("a LIST asked for a prefix the bucket does not have: %q", req.prefix)
			}
		case "get":
			if _, known := b.objects[req.key]; !known {
				t.Errorf("a GET asked for a key the bucket does not have: %q", req.key)
			}
		}
	}
	// One worker lists the root page by page: every page is asked for once,
	// each one page after the last.
	for i := 1; i < len(rootPages); i++ {
		if rootPages[i] != rootPages[i-1]+1 {
			t.Errorf("the root's page %d was asked for right after page %d; the pages are not asked for once each, in order", rootPages[i], rootPages[i-1])
			break
		}
	}
	for prefix, n := range dirs {
		if n > 1 {
			t.Errorf("the directory %q was listed %d times; a round lists a directory once", prefix, n)
		}
	}
	return rootPages, dirs
}

// checkKilledRound checks a round that was SIGKILLed while the fake held the
// listing at root page holdAtPage, and returns what the round did and left.
// fromPage is the page the round was to start the root from: 0 for a fresh
// scan, the page its journal's cursor named for a resume.
//
//   - It died by SIGKILL, with the scan not finished.
//   - Its journal is the one the design promises for that moment: the root's
//     cursor at the first page whose objects are held and a listed row for
//     each of the heldPages pages from the cursor on; one row for every
//     sub-directory that was not finished, and a listed row for each of
//     those whose object was not checked yet.
//   - The journal on disk is the one the last snapshot line says was written.
//   - The round asked for the root from fromPage on.
func checkKilledRound(t *testing.T, b *killBucket, r *killRound, reqs []killRequest, journalPath, runLog string, holdAtPage, fromPage int) killFacts {
	t.Helper()
	ws, ok := r.state.Sys().(syscall.WaitStatus)
	if r.waitErr == nil || !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Errorf("%s ended with %s; want death by SIGKILL", r.name, r.exitDescription())
	}
	if out := r.output(); strings.Contains(out, "=== summary ===") {
		t.Errorf("%s printed a summary; its scan had not finished when it was killed", r.name)
	}
	heldFrom := holdAtPage - heldPages

	snap := newKillSnapshot(readJournalRows(t, journalPath))

	// One row per directory: the root's a cursor at the first held page.
	rowsPerDir := map[string]int{}
	var rootCursor []int
	for _, ev := range snap.dirRows {
		rowsPerDir[ev.Prefix]++
		if ev.Prefix == "" && ev.Kind == journalEventCursor {
			rootCursor = append(rootCursor, b.pageOfMarker(ev.Marker))
		}
	}
	if want := []int{heldFrom}; !reflect.DeepEqual(rootCursor, want) {
		t.Errorf("the root's cursor row names page %v; want %v, the first page whose objects are held. The journal:\n%s", rootCursor, want, describeRows(snap.rows))
	}
	for prefix, n := range rowsPerDir {
		if prefix != "" && n != 1 {
			t.Errorf("the directory %q has %d rows; want 1. The journal:\n%s", prefix, n, describeRows(snap.rows))
		}
	}

	// The listed rows: the root's are the held pages from the cursor on. A
	// sub-directory's is for its one page, which starts and ends at "".
	var rootListed []int
	for _, ev := range snap.listedRows {
		if ev.Prefix != "" {
			if ev.Marker != "" || ev.Next != "" {
				t.Errorf("a listed row for %q says its page starts at %q and ends at %q; the directory is one page, which starts and ends at %q", ev.Prefix, ev.Marker, ev.Next, "")
			}
			if rowsPerDir[ev.Prefix] != 1 {
				t.Errorf("a listed row for %q, which has %d rows of its own; want exactly 1. The journal:\n%s", ev.Prefix, rowsPerDir[ev.Prefix], describeRows(snap.rows))
			}
			continue
		}
		page := b.pageOfMarker(ev.Marker)
		if b.markerOfPage(page+1) != ev.Next {
			t.Errorf("a listed row says the root page starting at %q ends at %q; the fake ends it at %q", ev.Marker, ev.Next, b.markerOfPage(page+1))
		}
		rootListed = append(rootListed, page)
	}
	wantListed := []int{heldFrom, heldFrom + 1, heldFrom + 2}
	if !reflect.DeepEqual(rootListed, wantListed) {
		t.Errorf("the root's listed rows name pages %v; want %v, the held pages from the cursor on. The journal:\n%s", rootListed, wantListed, describeRows(snap.rows))
	}
	t.Logf("%s: %d directory rows, %d listed rows (%d of them the root's, %d of sub-directories)",
		r.name, len(snap.dirRows), len(snap.listedRows), len(rootListed), len(snap.listedRows)-len(rootListed))

	// What is on disk is what the last snapshot line says was written.
	queued, inFlight, bytes := lastSnapshot(t, runLog)
	if n := len(snap.dirRows); n != queued+inFlight {
		t.Errorf("list_checkpoint.txt holds %d directory rows; the last snapshot line says queued=%d in_flight=%d", n, queued, inFlight)
	}
	if size := fileSize(t, journalPath); size != bytes {
		t.Errorf("list_checkpoint.txt is %d bytes; the last snapshot line says %d", size, bytes)
	}
	if _, err := os.Stat(journalPath + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("list_checkpoint.txt.tmp is there after the kill (err=%v); the kill does not land in a snapshot", err)
	}

	rootPages, dirs := checkRequests(t, b, reqs)
	if len(rootPages) == 0 || rootPages[0] != fromPage {
		t.Errorf("%s asked for the root pages from %v on; the first is not page %d, where it was to start", r.name, firstPages(rootPages, 4), fromPage)
	}
	return killFacts{snap: snap, rootPages: rootPages, dirs: dirs}
}

func firstPages(pages []int, n int) []int {
	return pages[:min(n, len(pages))]
}

// checkSeedSnapshot checks the first snapshot a resume round writes, before
// it lists anything: the directory rows of the journal it resumes from, and
// nothing else. snapshotsBefore is how many snapshots run.log held when the
// round started.
func checkSeedSnapshot(t *testing.T, r *killRound, journalPath, runLog string, snapshotsBefore int, from killSnapshot) {
	t.Helper()
	waitUntil(t, r, "the resume round's first snapshot", func() bool {
		return countSnapshotLines(t, runLog) > snapshotsBefore
	})
	seed := newKillSnapshot(readJournalRows(t, journalPath))
	if len(seed.listedRows) != 0 {
		t.Errorf("the resume round's first snapshot has %d listed rows; nothing is listed before it", len(seed.listedRows))
	}
	if !reflect.DeepEqual(seed.rows, from.dirRows) {
		t.Errorf("the resume round's first snapshot is not exactly the directory rows of the journal it resumes from.\n got %d rows, the first ones:\n%s want %d rows, the first ones:\n%s",
			len(seed.rows), describeRows(seed.rows), len(from.dirRows), describeRows(from.dirRows))
	}
}

// checkResumedFrom checks that a resume round went on from the journal of
// the round before, and only from there:
//
//   - its first page of the root is the page the cursor names;
//   - every page and directory the journal holds a listed row for is listed
//     again;
//   - a sub-directory the round lists that the round before listed too is a
//     row of that journal: a directory the round before finished is not
//     listed again.
func checkResumedFrom(t *testing.T, b *killBucket, resumed, before killFacts) {
	t.Helper()
	cursor := rootCursorPage(t, b, before.snap)
	if len(resumed.rootPages) == 0 || resumed.rootPages[0] != cursor {
		t.Errorf("the resume asked for the root pages from %v on; the first is not page %d, the page the journal's cursor names", firstPages(resumed.rootPages, 4), cursor)
	}
	for _, ev := range before.snap.listedRows {
		if ev.Prefix == "" {
			if page := b.pageOfMarker(ev.Marker); !slices.Contains(resumed.rootPages, page) {
				t.Errorf("the journal holds a listed row for the root page %d; the resume did not list that page again", page)
			}
		} else if resumed.dirs[ev.Prefix] == 0 {
			t.Errorf("the journal holds a listed row for %q; the resume did not list that directory again", ev.Prefix)
		}
	}
	rowsOfBefore := map[string]bool{}
	for _, ev := range before.snap.dirRows {
		rowsOfBefore[ev.Prefix] = true
	}
	var relisted []string
	for prefix := range resumed.dirs {
		if before.dirs[prefix] > 0 && !rowsOfBefore[prefix] {
			relisted = append(relisted, prefix)
		}
	}
	if len(relisted) != 0 {
		sort.Strings(relisted)
		t.Errorf("%d sub-directories were listed by the round before and listed again by the resume, although that round had finished them, so they are not rows of its journal. The first few: %v",
			len(relisted), relisted[:min(5, len(relisted))])
	}
}

// checkFinalRound checks a resume round that ran to the end, started from
// page fromPage of the root: it exits 0, leaves an empty journal and no
// temp file, reports no failure, and lists the rest of the bucket — exactly
// the root's pages from its cursor to the end.
func checkFinalRound(t *testing.T, b *killBucket, r *killRound, reqs []killRequest, journalPath, runLog string, fromPage int) {
	t.Helper()
	if r.waitErr != nil {
		t.Errorf("%s ended with %s; want exit code 0. Its output:\n%s", r.name, r.exitDescription(), r.output())
	}
	if size := fileSize(t, journalPath); size != 0 {
		t.Errorf("list_checkpoint.txt is %d bytes after a finished scan; want 0", size)
	}
	if _, err := os.Stat(journalPath + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("list_checkpoint.txt.tmp is there after a finished scan (err=%v)", err)
	}
	out := r.output()
	if !strings.Contains(out, "=== summary ===") {
		t.Errorf("%s printed no summary. Its output:\n%s", r.name, out)
	} else if !strings.Contains(out, "list_failed: 0 list_parse_failed: 0 check_failed: 0 mp_check_failed: 0") {
		t.Errorf("%s reported a failure or a corrupted object. Its output:\n%s", r.name, out)
	}
	if queued, inFlight, bytes := lastSnapshot(t, runLog); queued != 0 || inFlight != 0 || bytes != 0 {
		t.Errorf("the last snapshot line says queued=%d in_flight=%d bytes=%d; a finished scan has nothing left", queued, inFlight, bytes)
	}

	rootPages, _ := checkRequests(t, b, reqs)
	var want []int
	for p := fromPage; p < b.pages(); p++ {
		want = append(want, p)
	}
	if !reflect.DeepEqual(rootPages, want) {
		t.Errorf("%s asked for the root pages %v…; want every page from %d to the end, %d pages", r.name, firstPages(rootPages, 4), fromPage, len(want))
	}
}

func fileSize(t *testing.T, path string) int {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return int(info.Size())
}

// checkWholeBucket checks the three rounds together: the objects they
// checked are the bucket, and none of them reported a failure.
func checkWholeBucket(t *testing.T, b *killBucket, outDir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(outDir, "_unknown", "ok_objects.txt"))
	if err != nil {
		t.Fatalf("reading ok_objects.txt: %v", err)
	}
	// A row the kill caught half-written has no newline; it is not a result.
	text := string(data)
	if i := strings.LastIndexByte(text, '\n'); i != len(text)-1 {
		text = text[:i+1]
	}
	checked := map[string]bool{}
	rows := 0
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if line == "" {
			continue
		}
		rows++
		task, err := parseMixedLine(line, "bkt", rows)
		if err != nil {
			t.Errorf("a row of ok_objects.txt does not parse: %q: %v", line, err)
			continue
		}
		checked[task.Key] = true
	}
	var missing, extra []string
	for key := range b.objects {
		if !checked[key] {
			missing = append(missing, key)
		}
	}
	for key := range checked {
		if _, known := b.objects[key]; !known {
			extra = append(extra, key)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) != 0 || len(extra) != 0 {
		t.Errorf("the objects the three rounds checked are not the bucket: %d of %d keys were never checked (the first few: %v); %d checked keys are not in the bucket (%v)",
			len(missing), len(b.objects), missing[:min(5, len(missing))], len(extra), extra[:min(5, len(extra))])
	}
	t.Logf("%d result rows, %d distinct objects checked; the bucket holds %d", rows, len(checked), len(b.objects))

	for _, name := range []string{
		"check_failed.txt", "check_failed.log", "list_failed.txt", "list_failed.log", "parse_failed.txt",
		"list_parse_failed.txt", "mp_check_failed.txt",
		filepath.Join("_unknown", "corrupted_objects.txt"), filepath.Join("_unknown", "mp.txt"),
	} {
		if info, err := os.Stat(filepath.Join(outDir, name)); err == nil && info.Size() > 0 {
			t.Errorf("%s is not empty after three rounds (%d bytes); nothing in the bucket is corrupt and nothing fails", name, info.Size())
		}
	}
}

func writeKillConfig(t *testing.T, path, endpoint, outDir string, maxKeys int) {
	t.Helper()
	cfg := fmt.Sprintf(`endpoints:
  - %s
scheme: http
accounts:
  - ak: t
    sk: t
    buckets: [bkt]
list_concurrency: 2
check_concurrency: 4
output_dir: %s
output_dir_timestamp: false
is_success_log: true
multipart_check_mode: 0
max_keys: %d
list_checkpoint_interval_sec: 1
progress_interval_sec: 1000000
`, endpoint, outDir, maxKeys)
	if err := os.WriteFile(path, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
}

// TestJournalScanSurvivesKillAndResumesToEnd — the tool runs as a real
// process: a scan is SIGKILLed mid-way, resumed, SIGKILLed again and resumed
// to the end. Each kill leaves a whole journal that says exactly what was not
// finished; each resume goes on from it and only from it; the three rounds
// together check every object of the bucket, and nothing is reported failed
// or corrupt on the way.
func TestJournalScanSurvivesKillAndResumesToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills real processes and waits for periodic snapshots; run without -short")
	}

	work := t.TempDir()
	outDir := filepath.Join(work, "out")
	// A scan with -bkt is a scan run over one bucket: the bucket's results
	// are in the directory named after it, under the run's directory.
	bucketDir := filepath.Join(outDir, "bkt")
	journalPath, runLog := filepath.Join(bucketDir, "list_checkpoint.txt"), filepath.Join(bucketDir, "run.log")

	const maxKeys = 7
	b := newKillBucket(500, maxKeys)
	f := newKillS3(t, b)
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeKillConfig(t, cfgPath, f.host(), outDir, maxKeys)
	fresh := []string{"-c", cfgPath, "-bkt", "bkt"}
	// The run is finished with -resume-dir, which continues the bucket from
	// the checkpoint in its directory.
	resume := []string{"-c", cfgPath, "-bkt", "bkt", "-resume-dir", outDir}

	// 1. A fresh scan, killed once the root listing has got to 40 % of the
	// bucket.
	holdAt := b.pages() * 2 / 5
	f.startRound(holdAt)
	round1 := startKillRound(t, work, "round1", fresh...)
	killWhenSettled(t, f, round1, runLog)
	first := checkKilledRound(t, b, round1, f.endRound(), journalPath, runLog, holdAt, 0)

	// 2. A resume, killed at 75 %.
	holdAt = b.pages() * 3 / 4
	snapshotsBefore := countSnapshotLines(t, runLog)
	f.startRound(holdAt)
	round2 := startKillRound(t, work, "round2", resume...)
	checkSeedSnapshot(t, round2, journalPath, runLog, snapshotsBefore, first.snap)
	killWhenSettled(t, f, round2, runLog)
	second := checkKilledRound(t, b, round2, f.endRound(), journalPath, runLog, holdAt, rootCursorPage(t, b, first.snap))
	checkResumedFrom(t, b, second, first)

	// 3. A resume that finishes: the rest of the bucket, and nothing else.
	f.startRound(-1)
	round3 := startKillRound(t, work, "round3", resume...)
	waitExit(t, round3)
	checkFinalRound(t, b, round3, f.endRound(), journalPath, runLog, rootCursorPage(t, b, second.snap))

	// The three rounds together are the bucket.
	checkWholeBucket(t, b, bucketDir)
}
