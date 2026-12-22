package main

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// batchS3 serves several buckets for the tests of a scan run: each bucket
// has its objects on one page. It refuses the HEAD of the buckets in
// refuse (a 404, as for a bucket that does not exist) and answers 404 to
// the GET of the keys listed in missing. It records, per bucket, the
// access key each request was signed with.
type batchS3 struct {
	*httptest.Server
	mu      sync.Mutex
	buckets map[string]map[string]string
	refuse  map[string]bool
	missing map[string]bool // "<bucket>/<key>"
	aks     map[string][]string
	lists   []string // "<bucket> prefix=<prefix>", in the order asked
	// owners names the owner of a bucket's objects: a bucket in it is
	// listed with an Owner of that ID.
	owners map[string]string
	// failList makes the LIST of "<bucket>/<prefix>" answer 507; failHEAD
	// makes the HEAD of a bucket answer 500.
	failList map[string]bool
	failHEAD map[string]bool
	// held is the "<bucket>/<key>" whose GET, or the "<bucket>/" whose
	// LIST, waits for unblock; holding is true while it does.
	held    string
	unblock chan struct{}
	holding bool
}

func newBatchS3(t *testing.T, buckets map[string]map[string]string) *batchS3 {
	t.Helper()
	f := &batchS3{buckets: buckets, refuse: map[string]bool{}, missing: map[string]bool{}, aks: map[string][]string{},
		failList: map[string]bool{}, failHEAD: map[string]bool{}, unblock: make(chan struct{})}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "location=" {
			io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
			return
		}
		bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		// A held request waits here, outside the lock, until the test lets it go.
		f.mu.Lock()
		held := f.held != "" && f.held == bucket+"/"+key && r.Method == "GET"
		if held {
			f.holding = true
		}
		f.mu.Unlock()
		if held {
			<-f.unblock
			f.mu.Lock()
			f.holding = false
			f.mu.Unlock()
		}
		if ak := signedWith(r); ak != "" {
			f.mu.Lock()
			f.aks[bucket] = append(f.aks[bucket], ak)
			f.mu.Unlock()
		}
		if key == "" {
			if r.Method == "HEAD" {
				if f.refuse[bucket] {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if f.failHEAD[bucket] {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusOK)
				return
			}
			if f.failList[bucket+"/"+r.URL.Query().Get("prefix")] {
				w.WriteHeader(http.StatusInsufficientStorage)
				io.WriteString(w, `<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`)
				return
			}
			f.mu.Lock()
			f.lists = append(f.lists, bucket+" prefix="+r.URL.Query().Get("prefix"))
			f.mu.Unlock()
			var b strings.Builder
			b.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>`)
			for _, k := range sortedKeys(f.buckets[bucket]) {
				if !strings.HasPrefix(k, r.URL.Query().Get("prefix")) {
					continue
				}
				body := f.buckets[bucket][k]
				owner := ""
				if o := f.owners[bucket]; o != "" {
					owner = "<Owner><ID>" + o + "</ID></Owner>"
				}
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>&#34;%s&#34;</ETag><Size>%d</Size>%s</Contents>`, k, md5Hex([]byte(body)), len(body), owner)
			}
			b.WriteString(`</ListBucketResult>`)
			w.Header().Set("Content-Type", "application/xml")
			io.WriteString(w, b.String())
			return
		}
		if f.missing[bucket+"/"+key] {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == "HEAD" {
			// HEAD object: the ETag and the size of the object.
			w.Header().Set("ETag", "\""+md5Hex([]byte(f.buckets[bucket][key]))+"\"")
			w.Header().Set("Content-Length", fmt.Sprint(len(f.buckets[bucket][key])))
			return
		}
		io.WriteString(w, f.buckets[bucket][key])
	}))
	t.Cleanup(f.Close)
	return f
}

// signedWith returns the access key of the request's SigV4 signature.
func signedWith(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	_, rest, ok := strings.Cut(auth, "Credential=")
	if !ok {
		return ""
	}
	ak, _, _ := strings.Cut(rest, "/")
	return ak
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func (f *batchS3) host() string { return strings.TrimPrefix(f.URL, "http://") }

func (f *batchS3) keysOf(bucket string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.aks[bucket]...)
}

func twoAccounts() []Account {
	return []Account{
		{AK: "A1", SK: "S1", Buckets: []string{"ab", "cd"}},
		{AK: "A2", SK: "S2", Buckets: []string{"ef"}},
	}
}

// batchConfig is a Config over two accounts (ab and cd under A1, ef under
// A2) whose results go straight into dir.
func batchConfig(f *batchS3, dir string) *Config {
	return &Config{
		Endpoints: []string{f.host()}, Scheme: "http", Accounts: twoAccounts(),
		OutputDir: dir, ListConcurrency: 2, CheckConcurrency: 2, MaxKeys: 1000,
		IsCheck: true, IsSuccessLog: true, MultipartCheckMode: MultipartCheckModeOff,
	}
}

func threeBuckets() map[string]map[string]string {
	return map[string]map[string]string{
		"ab": {"k1": "ab body"},
		"cd": {"k1": "cd body"},
		"ef": {"k1": "ef body"},
	}
}

func runBatch(t *testing.T, cfg *Config, onlyBucket, prefix, resumeDir string) (string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := runScanBatch(cfg, onlyBucket, prefix, resumeDir, "", &out, &errOut)
	if err != nil {
		t.Fatalf("runScanBatch: %v\noutput:\n%s", err, out.String())
	}
	return out.String(), errOut.String()
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestScanBatchScansEveryBucketWithItsOwnKeys — a scan run processes the
// configured buckets in the order of the config, each with the keys of
// its own account, and writes each bucket's results into a directory
// named after it.
func TestScanBatchScansEveryBucketWithItsOwnKeys(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	runBatch(t, batchConfig(f, dir), "", "", "")

	for bucket, body := range map[string]string{"ab": "ab body", "cd": "cd body", "ef": "ef body"} {
		want := bucket + "\x1fk1\x1f" + md5Hex([]byte(body)) + "\n"
		if got := readFile(t, filepath.Join(dir, bucket, "_unknown", "ok_objects.txt")); got != want {
			t.Errorf("%s: ok_objects.txt = %q, want %q", bucket, got, want)
		}
	}
	for bucket, want := range map[string]string{"ab": "A1", "cd": "A1", "ef": "A2"} {
		keys := f.keysOf(bucket)
		if len(keys) == 0 {
			t.Errorf("%s: no request reached the fake", bucket)
			continue
		}
		for _, ak := range keys {
			if ak != want {
				t.Errorf("%s was accessed with key %q, want %q (all of its keys: %v)", bucket, ak, want, keys)
			}
		}
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	after(t, log, "=== accounts ===", "account=0 ak=A1 sk=*** buckets=[ab, cd]")
	after(t, log, "account=0 ak=A1 sk=*** buckets=[ab, cd]", "account=1 ak=A2 sk=*** buckets=[ef]")
	after(t, log, "bucket=ab start", " bucket=ab listing: from the beginning\n")
	after(t, log, " bucket=ab listing: from the beginning\n", "bucket=ab scan ok")
	after(t, log, "bucket=cd start", "bucket=ef start")
	for _, want := range []string{
		" bucket=ab scan ok list_all=1 list_obj=1 list_mp=0 list_calls=1 get_calls=1 ok_obj=1 corrupt_obj=0 ok_mp=0 corrupt_mp=0 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 journal_snapshot_failed=0 total_sec=",
		" bucket=ef scan ok list_all=1 ",
		"=== batch summary ===",
		" buckets=3 ok=3 not_ok=0\n",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run's log does not contain %q:\n%s", want, log)
		}
	}
	// The summary names each bucket again, under its account.
	summary := log[strings.Index(log, "=== batch summary ==="):]
	after(t, summary, "account=0 ak=A1 sk=*** buckets=[ab, cd]", "bucket=ab scan ok")
	after(t, summary, "bucket=ab scan ok", "bucket=cd scan ok")
	after(t, summary, "account=1 ak=A2 sk=*** buckets=[ef]", "bucket=ef scan ok")
	// Each bucket keeps its own log, with the summary of its scan.
	if bl := readFile(t, filepath.Join(dir, "ab", "run.log")); !strings.Contains(bl, "=== summary ===") {
		t.Errorf("the bucket's own run.log has no summary:\n%s", bl)
	}
	if p := readFile(t, filepath.Join(dir, "prefix.txt")); p != "" {
		t.Errorf("prefix.txt = %q, want an empty file (no -prefix)", p)
	}
}

// after fails when next does not come after first in s.
func after(t *testing.T, s, first, next string) {
	t.Helper()
	i := strings.Index(s, first)
	if i < 0 {
		t.Errorf("the text has no %q", first)
		return
	}
	if !strings.Contains(s[i+len(first):], next) {
		t.Errorf("%q does not come after %q in:\n%s", next, first, s)
	}
}

// secondAddress starts another listener on the storage of a fake: the same
// storage, reached through a second address.
func secondAddress(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func addressOf(srv *httptest.Server) string { return strings.TrimPrefix(srv.URL, "http://") }

// hold makes the GET of the object key of bucket, or the LIST of bucket
// when key is empty, wait until unblock is closed.
func (f *batchS3) hold(bucket, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held = bucket + "/" + key
}

func (f *batchS3) holdingNow() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

// waitHeld waits until a fake holds a request.
func waitHeld(t *testing.T, holding func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !holding() {
		if time.Now().After(deadline) {
			t.Fatal("no request was held")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestScanBatchStopsWhenAnEndpointIsDownAtTheStart — the first bucket an
// execution works on asks every endpoint: one that does not answer stops
// the run although the others answer.
func TestScanBatchStopsWhenAnEndpointIsDownAtTheStart(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	cfg.Endpoints = []string{f.host(), "127.0.0.1:1"}
	err := runScanBatch(cfg, "", "", "", "", io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "preflight: endpoint 127.0.0.1:1 failed") {
		t.Fatalf("runScanBatch error = %v, want the endpoint that does not answer to stop the run", err)
	}
	if line := logLine(t, dir, "bucket=ab stopped err="); !strings.Contains(line, "preflight: endpoint 127.0.0.1:1 failed") {
		t.Errorf("the run's log does not say that the run stopped on the endpoint that does not answer:\n%s", line)
	}
}

// TestScanBatchGoesOnWhenAnEndpointStopsAnsweringLater — once the first
// bucket is behind it, the run goes on when an endpoint stops answering:
// the bucket says so in its own log and is worked on through the other
// endpoints.
func TestScanBatchGoesOnWhenAnEndpointStopsAnsweringLater(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {}, "cd": {}, "ef": {"k1": "e1"}})
	second := secondAddress(t, f.Config.Handler)
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	// One lister, on the first address, and one checker, on the second.
	cfg.Endpoints = []string{f.host(), addressOf(second)}
	cfg.ListConcurrency, cfg.CheckConcurrency = 1, 1
	// The second address stops answering while the first bucket is listed;
	// ab and cd hold no object, so only the check of ef's object needs it.
	f.hold("ab", "")
	done := make(chan error, 1)
	go func() { done <- runScanBatch(cfg, "", "", "", "", io.Discard, io.Discard) }()
	waitHeld(t, f.holdingNow)
	second.Close()
	close(f.unblock)
	if err := <-done; err == nil || !strings.Contains(err.Error(), "1 of 3 buckets are not ok") {
		t.Fatalf("runScanBatch error = %v, want ef alone, whose object is checked through the address that stopped answering, to be not ok", err)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=ab scan ok", "bucket=cd scan ok")
	abLog, cdLog := readFile(t, filepath.Join(dir, "ab", runLogName)), readFile(t, filepath.Join(dir, "cd", runLogName))
	if strings.Contains(abLog, "preflight: endpoint") || !strings.Contains(cdLog, "preflight: endpoint "+addressOf(second)+" failed") {
		t.Errorf("the note about the address that stopped answering does not belong to cd alone:\nab's run.log:\n%s\ncd's run.log:\n%s", abLog, cdLog)
	}
}

// TestScanBatchReportsABucketWithFailures — a bucket whose scan ends with
// a failed check is reported as failed with its numbers, the run goes on
// to the next bucket, and the run ends with an error that names how to
// finish the buckets.
func TestScanBatchReportsABucketWithFailures(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	f.missing["cd/k1"] = true
	dir := t.TempDir()
	var out, errOut bytes.Buffer
	err := runScanBatch(batchConfig(f, dir), "", "", "", "", &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "1 of 3 buckets are not ok; to finish them run again with -resume-dir "+dir) {
		t.Fatalf("runScanBatch error = %v, want one naming the count and the resume command", err)
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	for _, want := range []string{" bucket=cd scan failed ", " check_failed=1 mp_check_failed=0 ", " buckets=3 ok=2 not_ok=1\n"} {
		if !strings.Contains(log, want) {
			t.Errorf("the run's log does not contain %q:\n%s", want, log)
		}
	}
	after(t, log, "bucket=cd start", "bucket=ef start")
	// The owner list is written all the same: the run went to its end.
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "_unknown\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q although a bucket is not ok", got, want)
	}
}

// TestScanBatchGoesOnPastABucketTheStorageRefuses — when the storage
// answers the check of a bucket with a refusal (here 404), that bucket is
// reported as not scanned with the reason and the run goes on with the
// next bucket.
func TestScanBatchGoesOnPastABucketTheStorageRefuses(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	f.refuse["cd"] = true
	dir := t.TempDir()
	var out, errOut bytes.Buffer
	err := runScanBatch(batchConfig(f, dir), "", "", "", "", &out, &errOut)
	if err == nil {
		t.Fatal("runScanBatch returned no error although a bucket was not scanned")
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	if !strings.Contains(log, " bucket=cd not_scanned err=") || strings.Contains(log, " bucket=cd scan ") {
		t.Errorf("the refused bucket is not reported as not_scanned:\n%s", log)
	}
	after(t, log, "bucket=cd not_scanned err=", "bucket=ef start")
	if !strings.Contains(log, " bucket=ef scan ok ") {
		t.Errorf("the bucket after the refused one was not scanned:\n%s", log)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "cd", "list_checkpoint.txt")); statErr == nil {
		t.Error("the refused bucket has a scan checkpoint although nothing was scanned")
	}
}

// TestScanBatchStopsWhenTheStorageDoesNotAnswer — when the storage gives
// no answer at all to the check of a bucket, every bucket would meet the
// same; the run stops at once with that error and does not go on to the
// next bucket.
func TestScanBatchStopsWhenTheStorageDoesNotAnswer(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	cfg := batchConfig(f, t.TempDir())
	cfg.Endpoints = []string{"127.0.0.1:1"}
	var out, errOut bytes.Buffer
	err := runScanBatch(cfg, "", "", "", "", &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "preflight") {
		t.Fatalf("runScanBatch error = %v, want the startup check's error", err)
	}
	log := readFile(t, filepath.Join(cfg.OutputDir, "run.log"))
	if !strings.Contains(log, "bucket=ab start") || strings.Contains(log, "bucket=cd start") || strings.Contains(log, "=== batch summary ===") {
		t.Errorf("the run did not stop at the first bucket:\n%s", log)
	}
	// The run stopped before its end: no owner list is written.
	if _, statErr := os.Stat(filepath.Join(cfg.OutputDir, "ownerIds.txt")); statErr == nil {
		t.Error("ownerIds.txt was written although the run stopped before its end")
	}
}

// TestScanBatchOnlyBucket — with a bucket named, only that one is
// processed.
func TestScanBatchOnlyBucket(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	if err := runScanBatch(batchConfig(f, dir), "ef", "", "", "", io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	if strings.Contains(log, "bucket=ab start") || !strings.Contains(log, "bucket=ef start") || !strings.Contains(log, "buckets=1 ok=1 not_ok=0") {
		t.Errorf("only ef should be processed:\n%s", log)
	}
}

// TestScanBatchKeepsThePrefixInTheRunDirectory — the prefix a run scans
// is written into the run's directory, for the executions that finish the
// run.
func TestScanBatchKeepsThePrefixInTheRunDirectory(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"p/k1": "body", "q/k2": "other"}, "cd": {}})
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	cfg.Accounts = []Account{{AK: "A1", SK: "S1", Buckets: []string{"ab", "cd"}}}
	runBatch(t, cfg, "", "p/", "")
	if got := readFile(t, filepath.Join(dir, "prefix.txt")); got != "p/" {
		t.Errorf("prefix.txt = %q, want %q", got, "p/")
	}
	if got := readFile(t, filepath.Join(dir, "ab", "_unknown", "ok_objects.txt")); got != "ab\x1fp/k1\x1f"+md5Hex([]byte("body"))+"\n" {
		t.Errorf("ok_objects.txt = %q, want only the object under p/", got)
	}
}

// TestScanBatchClearsTheOldResultsOfABucket — before a bucket is scanned
// from the beginning, the results an earlier run left in its directory
// are removed, so that they do not mix with the new ones. The bucket's
// own run.log stays.
func TestScanBatchClearsTheOldResultsOfABucket(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	old := map[string]string{
		"ab/list_failed.txt":                "stale\x1fstale\n",
		"ab/list_checkpoint.txt":            "cursor\x1fab/\x1fstale\n",
		"ab/check_failed.txt":               "ab\x1fnope\x1f" + md5Hex([]byte("x")) + "\n",
		"ab/_unknown/ok_objects.txt":        "ab\x1fnope\x1f" + md5Hex([]byte("x")) + "\n",
		"ab/_unknown/corrupted_objects.txt": "ab\x1fnope\x1f" + md5Hex([]byte("x")) + "\n",
		"ab/run.log":                        "kept from the earlier run\n",
		"ab/list_failed.log":                "kept from the earlier run\n",
	}
	for name, content := range old {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	runBatch(t, batchConfig(f, dir), "", "", "")
	ab := filepath.Join(dir, "ab")
	if data, err := os.ReadFile(filepath.Join(ab, "list_failed.txt")); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	} else if strings.Contains(string(data), "stale") {
		t.Errorf("the old list_failed.txt is still there: %q", data)
	}
	if got, want := readFile(t, filepath.Join(ab, "_unknown", "ok_objects.txt")), "ab\x1fk1\x1f"+md5Hex([]byte("ab body"))+"\n"; got != want {
		t.Errorf("ok_objects.txt = %q, want %q", got, want)
	}
	// No object is corrupt, so nothing is written to corrupted_objects.txt:
	// the old row must not survive there (the file may not be opened at all).
	if data, err := os.ReadFile(filepath.Join(ab, "_unknown", "corrupted_objects.txt")); err == nil && len(data) != 0 {
		t.Errorf("corrupted_objects.txt = %q, want it empty or absent", data)
	} else if err != nil && !os.IsNotExist(err) {
		t.Error(err)
	}
	for name := range old {
		if strings.HasSuffix(name, ".log") && !strings.Contains(readFile(t, filepath.Join(dir, filepath.FromSlash(name))), "kept from the earlier run") {
			t.Errorf("%s was removed; logs are kept", name)
		}
	}
	if cp := readFile(t, filepath.Join(ab, "list_checkpoint.txt")); strings.Contains(cp, "stale") {
		t.Errorf("the old checkpoint is still there: %q", cp)
	}
}

// failedRow is the check_failed.txt row of an object without an owner.
func failedRow(bucket, key, body string) string {
	return strings.TrimSuffix(row(bucket, key, body), "\n") + "\x1f_unknown\n"
}

// startRun makes dir the directory of a scan run: its run.log holds the
// account list, and prefix.txt the given prefix.
func startRun(t *testing.T, dir, prefix string) {
	t.Helper()
	put(t, filepath.Join(dir, "run.log"), "2026/12/19 10:30:00 === accounts ===\n")
	put(t, filepath.Join(dir, prefixName), escapeServerField(prefix))
}

// put writes content to path, creating the directories on the way.
func put(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

// row is the result row of a regular object: bucket, key, the MD5 of body.
func row(bucket, key, body string) string {
	return bucket + "\x1f" + key + "\x1f" + md5Hex([]byte(body)) + "\n"
}

// resumeBatch finishes the scan run in dir and returns the run's error
// (nil when every bucket ended ok or was skipped).
func resumeBatch(t *testing.T, cfg *Config, dir string) error {
	t.Helper()
	return runScanBatch(cfg, "", "", dir, "", io.Discard, io.Discard)
}

// TestResumeSkipsABucketThatIsFinished — a bucket whose listing is done
// and that has nothing failed is not touched: no request is made for it.
func TestResumeSkipsABucketThatIsFinished(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	put(t, filepath.Join(dir, "ab", listCheckpointName), "")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("the finished bucket was asked for %d requests; it should be left alone", len(keys))
	}
	if log := readFile(t, filepath.Join(dir, "run.log")); !strings.Contains(log, " bucket=ab skipped\n") || strings.Contains(log, "bucket=ab scan") {
		t.Errorf("the finished bucket is not reported as skipped:\n%s", log)
	}
}

// TestResumeContinuesABucketFromItsCheckpoint — a bucket that was killed
// while being listed goes on from its checkpoint: only the directories the
// checkpoint still holds are listed, and what was scanned before the kill
// stays where it is.
func TestResumeContinuesABucketFromItsCheckpoint(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"a/k": "a body", "b/k": "b body"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	// Before the kill: b/ was scanned and is finished; a/ was found but
	// not listed yet.
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1fa/\n")
	put(t, filepath.Join(ab, "_unknown", "ok_objects.txt"), row("ab", "b/k", "b body"))
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if got, want := readFile(t, filepath.Join(ab, "_unknown", "ok_objects.txt")), row("ab", "b/k", "b body")+row("ab", "a/k", "a body"); got != want {
		t.Errorf("ok_objects.txt = %q, want %q: b/ once (it was done before the kill) and a/ once", got, want)
	}
	if cp := readFile(t, filepath.Join(ab, listCheckpointName)); cp != "" {
		t.Errorf("list_checkpoint.txt = %q, want an empty file once the listing is done", cp)
	}
	if !strings.Contains(logLine(t, dir, "bucket=ab scan ok"), " list_all=1 ") {
		t.Errorf("the scan line of the continued bucket does not count the one object it listed:\n%s", logLine(t, dir, "bucket=ab scan"))
	}
}

// logLine returns the first line of the run's log that contains part.
func logLine(t *testing.T, dir, part string) string {
	t.Helper()
	for _, line := range strings.Split(readFile(t, filepath.Join(dir, "run.log")), "\n") {
		if strings.Contains(line, part) {
			return line
		}
	}
	t.Fatalf("the run's log has no line with %q", part)
	return ""
}

// TestResumeDropsTheOldListFailuresBeforeContinuing — the rows an earlier
// execution wrote into list_failed.txt name directories the checkpoint
// lists again anyway. They are removed before the bucket goes on, so that
// the file holds only the failures of this execution.
func TestResumeDropsTheOldListFailuresBeforeContinuing(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1f\n")
	put(t, filepath.Join(ab, listFailedName), "old\x1fmarker\n")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(ab, listFailedName)); err == nil && strings.Contains(string(data), "old") {
		t.Errorf("list_failed.txt still holds the row of the earlier execution: %q", data)
	}
}

// TestResumeScansFromTheBeginningWhenTheCheckpointCannotBeUsed — a bucket
// that has no checkpoint (it was not reached, or killed before its first
// one) or whose checkpoint cannot be read (a torn last line) is scanned
// from the beginning. The results of the earlier attempt are removed
// first, so that nothing is mixed with the new scan's.
func TestResumeScansFromTheBeginningWhenTheCheckpointCannotBeUsed(t *testing.T) {
	for _, tc := range []struct{ name, checkpoint string }{
		{"no checkpoint", "\x00absent"},
		{"torn checkpoint", "discovered\x1fab/\ndiscovered\x1fcd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBatchS3(t, threeBuckets())
			dir := t.TempDir()
			startRun(t, dir, "")
			ab := filepath.Join(dir, "ab")
			put(t, filepath.Join(ab, "_unknown", "ok_objects.txt"), "ab\x1fhalf\x1f"+md5Hex([]byte("half"))+"\n")
			put(t, filepath.Join(ab, listFailedName), "ab\x1fnever finished\n")
			if tc.checkpoint != "\x00absent" {
				put(t, filepath.Join(ab, listCheckpointName), tc.checkpoint)
			}
			if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
				t.Fatalf("resumeBatch: %v", err)
			}
			// The run's log says that the bucket is scanned from the
			// beginning, before the scan's line.
			after(t, readFile(t, filepath.Join(dir, "run.log")), " bucket=ab listing: from the beginning\n", "bucket=ab scan ok")
			if got, want := readFile(t, filepath.Join(ab, "_unknown", "ok_objects.txt")), row("ab", "k1", "ab body"); got != want {
				t.Errorf("ok_objects.txt = %q, want only the new scan's row %q", got, want)
			}
			if data, err := os.ReadFile(filepath.Join(ab, listFailedName)); err == nil && strings.Contains(string(data), "never finished") {
				t.Errorf("list_failed.txt still holds a row of the earlier attempt: %q", data)
			}
		})
	}
}

// TestResumeChecksTheFailedObjectsOnceAndLeavesNewFailures — the objects
// whose check failed before this execution are checked again in it. An
// object that fails while this execution lists is left for the next one.
func TestResumeChecksTheFailedObjectsOnceAndLeavesNewFailures(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{
		"ab": {"a/k1": "one", "b/k2": "two", "b/k3": "three"}, "cd": {}, "ef": {},
	})
	f.missing["ab/a/k1"] = true
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1fa/\n")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "b/k2", "two"))
	put(t, filepath.Join(ab, "_unknown", "ok_objects.txt"), row("ab", "b/k3", "three"))
	if err := resumeBatch(t, batchConfig(f, dir), dir); err == nil {
		t.Fatal("resumeBatch returned no error although an object is still failed")
	}
	// k2 was checked again and passed; k3 was not touched.
	ok := readFile(t, filepath.Join(ab, "_unknown", "ok_objects.txt"))
	if !strings.Contains(ok, row("ab", "b/k2", "two")) || strings.Count(ok, "b/k3") != 1 {
		t.Errorf("ok_objects.txt = %q, want b/k2 once more and b/k3 not again", ok)
	}
	// k1 failed while listing; it is still in check_failed.txt: this
	// execution does not check it again.
	if got := readFile(t, filepath.Join(ab, checkFailedName)); got != failedRow("ab", "a/k1", "one") {
		t.Errorf("check_failed.txt = %q, want only the row of the object that failed in this execution", got)
	}
	if line := logLine(t, dir, "bucket=ab recheck failed"); !strings.Contains(line, " read=1 ") {
		t.Errorf("the recheck line does not say that one object was checked again:\n%s", line)
	}
	after(t, readFile(t, filepath.Join(dir, "run.log")), "bucket=ab scan failed", "bucket=ab recheck failed")
}

// TestResumeSaysWhatItDoesBeforeItDoesIt — before a resume goes on with a
// bucket's listing, and before it rechecks the failed objects, the run's log
// and the terminal say so.
func TestResumeSaysWhatItDoesBeforeItDoesIt(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"a/k": "a body", "b/k": "b body"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1fa/\n")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "b/k", "b body"))
	var out bytes.Buffer
	if err := runScanBatch(batchConfig(f, dir), "", "", dir, "", &out, io.Discard); err != nil {
		t.Fatalf("runScanBatch: %v", err)
	}
	const listLine = " bucket=ab listing: go on from list_checkpoint.txt\n"
	const recheckLine = " bucket=ab checking: new round from check_failed.txt and mp_check_failed.txt\n"
	log := readFile(t, filepath.Join(dir, "run.log"))
	after(t, log, "bucket=ab start", listLine)
	after(t, log, listLine, recheckLine)
	after(t, log, recheckLine, "bucket=ab recheck ok")
	if !strings.Contains(out.String(), listLine) || !strings.Contains(out.String(), recheckLine) {
		t.Errorf("the terminal does not get the two lines:\n%s", out.String())
	}
}

// TestResumeListsABucketAddedToTheAccountsFromTheBeginning — a bucket of
// the config that has no directory in the run's directory yet, as one
// added to accounts after the run started, is listed from the beginning
// with the run's prefix; a bucket that has a checkpoint goes on from it,
// and a bucket that is no longer in the config is not touched.
func TestResumeListsABucketAddedToTheAccountsFromTheBeginning(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{
		"ab": {"p/a/k": "ab body"}, "cd": {}, "ef": {"p/k": "ef body"},
	})
	dir := t.TempDir()
	startRun(t, dir, "p/")
	// ab was being listed, cd is finished. ef has no directory, as one
	// added to the accounts after the run started; gh was removed from
	// them.
	put(t, filepath.Join(dir, "ab", listCheckpointName), "discovered\x1fp/a/\n")
	put(t, filepath.Join(dir, "cd", listCheckpointName), "")
	put(t, filepath.Join(dir, "gh", listCheckpointName), "discovered\x1f\n")
	if err := runScanBatch(batchConfig(f, dir), "", "", dir, "", io.Discard, io.Discard); err != nil {
		t.Fatalf("runScanBatch: %v", err)
	}
	f.mu.Lock()
	lists := append([]string(nil), f.lists...)
	f.mu.Unlock()
	// Every bucket's objects are on one page, so each listing is one request.
	want := []string{"ab prefix=p/a/", "ef prefix=p/"}
	if strings.Join(lists, "\n") != strings.Join(want, "\n") {
		t.Errorf("the listings asked of the storage:\n%s\nwant:\n%s", strings.Join(lists, "\n"), strings.Join(want, "\n"))
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	after(t, log, "bucket=ab start", " bucket=ab listing: go on from list_checkpoint.txt\n")
	after(t, log, "bucket=ef start", " bucket=ef listing: from the beginning\n")
	if !strings.Contains(log, " bucket=cd skipped\n") || strings.Contains(log, "bucket=gh") {
		t.Errorf("cd, which is finished, is not skipped or gh, which left the config, is worked on:\n%s", log)
	}
	if got := readFile(t, filepath.Join(dir, "ef", listCheckpointName)); got != "" {
		t.Errorf("the checkpoint of ef is %q, want an empty file: its listing is finished and the file was not there before", got)
	}
}

// TestScanBatchWritesOneConfigAndOneSummaryForABucket — an execution that
// lists a bucket and then rechecks its failed objects writes the bucket's
// config once and one summary, with a part for each of the two. A bucket
// with one step has a summary without parts, as before.
func TestScanBatchWritesOneConfigAndOneSummaryForABucket(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"a/k": "a body", "b/k": "b body"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1fa/\n")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "b/k", "b body"))
	var out bytes.Buffer
	if err := runScanBatch(batchConfig(f, dir), "", "", dir, "", &out, io.Discard); err != nil {
		t.Fatalf("runScanBatch: %v", err)
	}
	for _, w := range []struct{ name, text string }{
		{"the bucket's run.log", readFile(t, filepath.Join(ab, "run.log"))},
		{"the terminal", strings.SplitN(out.String(), "bucket=cd start", 2)[0]},
	} {
		if got := strings.Count(w.text, "=== config ==="); got != 1 {
			t.Errorf("%s has %d config blocks for bucket ab, want 1", w.name, got)
		}
		if got := strings.Count(w.text, "=== summary ==="); got != 1 {
			t.Errorf("%s has %d summaries for bucket ab, want 1", w.name, got)
		}
		after(t, w.text, "listing and checking:", "list_all: 1 ")
		after(t, w.text, "recheck:", "read: 1 ")
	}
	// A bucket that is only listed keeps one config and one plain summary.
	cdLog := readFile(t, filepath.Join(dir, "cd", "run.log"))
	if strings.Count(cdLog, "=== config ===") != 1 || strings.Count(cdLog, "=== summary ===") != 1 || strings.Contains(cdLog, "listing and checking:") {
		t.Errorf("the run.log of cd, which is only listed, is not one config and one plain summary:\n%s", cdLog)
	}
}

// TestResumeFinishesAnInterruptedRecheckAndStartsNoOther — a recheck that
// was killed goes on from its checkpoint, and this execution starts no
// other recheck for the same bucket: the objects that failed before the
// kill wait for the next execution.
func TestResumeFinishesAnInterruptedRecheckAndStartsNoOther(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one", "k2": "two", "k3": "three"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "")
	put(t, filepath.Join(ab, checkListName), row("ab", "k1", "one")+row("ab", "k2", "two"))
	put(t, filepath.Join(ab, checkCheckpointName), "1\n")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "k3", "three"))
	listPath := filepath.Join(ab, checkListName)
	listBefore, err := os.Stat(listPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := resumeBatch(t, batchConfig(f, dir), dir); err == nil {
		t.Fatal("resumeBatch returned no error although an object is still failed")
	}
	if line := logLine(t, dir, "bucket=ab recheck"); !strings.Contains(line, " read=1 ") {
		t.Errorf("only the second row of the interrupted recheck should be checked:\n%s", line)
	}
	if strings.Contains(logLine(t, dir, " bucket=ab "), "bucket=ab scan") {
		t.Errorf("the listing is done; this execution must not list again:\n%s", logLine(t, dir, " bucket=ab "))
	}
	// The row is the one that was there before this execution: the object
	// is not checked again here, so the row is not written again.
	if got := readFile(t, filepath.Join(ab, checkFailedName)); got != row("ab", "k3", "three") {
		t.Errorf("check_failed.txt = %q, want the row that failed before the kill, left for the next execution", got)
	}
	// The recheck that goes on keeps the list it was interrupted on, and its
	// checkpoint still counts the rows of that list: both are done.
	if got, want := readFile(t, listPath), row("ab", "k1", "one")+row("ab", "k2", "two"); got != want {
		t.Errorf("check_list.txt = %q, want the list as the interrupted recheck left it: %q", got, want)
	}
	if listAfter, err := os.Stat(listPath); err != nil || !os.SameFile(listBefore, listAfter) {
		t.Errorf("check_list.txt is another file after the execution (stat error %v): the list was replaced", err)
	}
	if got := readFile(t, filepath.Join(ab, checkCheckpointName)); got != "2\n" {
		t.Errorf("check_checkpoint.txt = %q, want 2: both rows of the list are done", got)
	}
	// The listing is done: the run's log says that the recheck in progress
	// goes on, and says nothing about listing.
	if log := readFile(t, filepath.Join(dir, "run.log")); !strings.Contains(log, " bucket=ab checking: go on with the round in progress\n") || strings.Contains(log, " bucket=ab listing: ") {
		t.Errorf("the run's log does not say that the recheck in progress goes on:\n%s", log)
	}
}

// TestResumeChecksTheFailedObjectsAgainOnTheNextExecution — a bucket can
// be finished over three executions. The second finds the objects that
// failed again; the third checks them again, from the first row of the new
// list, although the checkpoint of the recheck before says every row of
// its longer list was done.
func TestResumeChecksTheFailedObjectsAgainOnTheNextExecution(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one", "k2": "two"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	cfg := batchConfig(f, dir)
	put(t, filepath.Join(ab, listCheckpointName), "")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "k1", "one")+row("ab", "k2", "two"))
	f.missing["ab/k2"] = true
	// First execution: k1 passes, k2 fails again.
	if err := resumeBatch(t, cfg, dir); err == nil {
		t.Fatal("first execution: no error although k2 is still failed")
	}
	if got := readFile(t, filepath.Join(ab, checkFailedName)); got != failedRow("ab", "k2", "two") {
		t.Fatalf("after the first execution check_failed.txt = %q, want only k2", got)
	}
	// The listing is done: the run's log says that a new recheck round
	// starts, and says nothing about listing.
	if log := readFile(t, filepath.Join(dir, "run.log")); !strings.Contains(log, " bucket=ab checking: new round from check_failed.txt and mp_check_failed.txt\n") || strings.Contains(log, " bucket=ab listing: ") {
		t.Errorf("the run's log does not say that a new recheck round starts:\n%s", log)
	}
	// The recheck is the bucket's only step: one config and one summary.
	if log := readFile(t, filepath.Join(ab, "run.log")); strings.Count(log, "=== config ===") != 1 || strings.Count(log, "=== summary ===") != 1 {
		t.Errorf("the run.log of a bucket that is only rechecked does not have one config and one summary:\n%s", log)
	}
	// Second execution: k2 is back; it is checked again, from row 1.
	delete(f.missing, "ab/k2")
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("second execution: %v (the checkpoint of the recheck before must not be used for the new list)", err)
	}
	ok := readFile(t, filepath.Join(ab, "_unknown", "ok_objects.txt"))
	for _, key := range []string{"k1", "k2"} {
		if !strings.Contains(ok, "\x1f"+key+"\x1f") {
			t.Errorf("after the second execution ok_objects.txt has no row for %s:\n%s", key, ok)
		}
	}
	// Third execution: nothing is left to do.
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("third execution: %v, want nothing left to do", err)
	}
	if log := readFile(t, filepath.Join(dir, "run.log")); !strings.Contains(log, " bucket=ab skipped\n") {
		t.Errorf("the third execution does not skip the finished bucket:\n%s", log)
	}
}

// TestResumeScansABucketNotReachedYetWithTheRunsPrefix — a bucket the
// first execution did not reach is scanned from the beginning when the
// run is finished, with the prefix the run started with.
func TestResumeScansABucketNotReachedYetWithTheRunsPrefix(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {}, "cd": {"p/k1": "under p", "q/k2": "under q"}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "p/")
	put(t, filepath.Join(dir, "ab", listCheckpointName), "")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if got, want := readFile(t, filepath.Join(dir, "cd", "_unknown", "ok_objects.txt")), row("cd", "p/k1", "under p"); got != want {
		t.Errorf("ok_objects.txt = %q, want only the object under p/: %q", got, want)
	}
}

// TestResumeRefusesADirectoryThatIsNotAScanRun — -resume-dir is given a
// directory that is not one of a scan run: the error says so and nothing
// in the directory is touched.
func TestResumeRefusesADirectoryThatIsNotAScanRun(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	put(t, filepath.Join(dir, "list_checkpoint.txt"), "discovered\x1f\n")
	err := runScanBatch(batchConfig(f, t.TempDir()), "", "", dir, "", io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "not the output directory of a scan run") {
		t.Fatalf("runScanBatch error = %v, want one that says the directory is not a scan run's", err)
	}
	// The directory of one bucket has a run.log too, without the accounts.
	bucketDir := t.TempDir()
	put(t, filepath.Join(bucketDir, "run.log"), "2026/12/19 10:30:00 === config ===\n")
	put(t, filepath.Join(bucketDir, listCheckpointName), "discovered\x1f\n")
	if err := runScanBatch(batchConfig(f, t.TempDir()), "", "", bucketDir, "", io.Discard, io.Discard); err == nil ||
		!strings.Contains(err.Error(), "not the output directory of a scan run") {
		t.Fatalf("runScanBatch on a bucket's directory: error = %v, want one that says it is not a scan run's", err)
	}
	if got := readFile(t, filepath.Join(bucketDir, listCheckpointName)); got != "discovered\x1f\n" {
		t.Errorf("the refused directory was changed: list_checkpoint.txt = %q", got)
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("a refused directory made the tool send %d requests", len(keys))
	}
}

// TestResumeReportsABucketRefusedWith500AndGoesOn — a 500 on the check of
// a bucket is an answer: the bucket is reported as not scanned and the run
// goes on with the next bucket.
func TestResumeReportsABucketRefusedWith500AndGoesOn(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	f.failHEAD["cd"] = true
	dir := t.TempDir()
	startRun(t, dir, "")
	put(t, filepath.Join(dir, "ab", listCheckpointName), "")
	put(t, filepath.Join(dir, "ef", listCheckpointName), "")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err == nil {
		t.Fatal("resumeBatch returned no error although a bucket was not scanned")
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	if !strings.Contains(log, " bucket=cd not_scanned err=") || !strings.Contains(log, " buckets=3 ok=2 not_ok=1\n") {
		t.Errorf("the bucket refused with 500 is not reported as not scanned:\n%s", log)
	}
}

// TestResumeDropsATornRowOfTheFailuresFile — the last row of a failures
// file may be half-written when the process was killed: it has no
// newline. It is left out of the recheck's list, and the bucket's log
// says so.
func TestResumeDropsATornRowOfTheFailuresFile(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "k1", "one")+"ab\x1fk2\x1f0123")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if got, want := readFile(t, filepath.Join(ab, checkListName)), row("ab", "k1", "one"); got != want {
		t.Errorf("check_list.txt = %q, want only the whole row: %q", got, want)
	}
	if !strings.Contains(readFile(t, filepath.Join(ab, "run.log")), "torn row") {
		t.Errorf("the bucket's run.log does not say that a torn row was dropped:\n%s", readFile(t, filepath.Join(ab, "run.log")))
	}
}

// TestResumeTreatsARecheckCheckpointWithoutAListAsNoRecheck — a
// check_checkpoint.txt whose list is gone says nothing about a recheck in
// progress; a bucket that holds only that is finished.
func TestResumeTreatsARecheckCheckpointWithoutAListAsNoRecheck(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "")
	put(t, filepath.Join(ab, checkCheckpointName), "3\n")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("the bucket was asked for %d requests; it should be left alone", len(keys))
	}
}

// TestResumeSaysWhyTheProgressFileIsNotUsed — when a bucket's checkpoint
// cannot be read, hours of listing are given up and the bucket is scanned
// from the beginning. The bucket's log says so, with the reason.
func TestResumeSaysWhyTheProgressFileIsNotUsed(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1fab/\ndiscovered\x1fcd")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	bucketLog := readFile(t, filepath.Join(ab, "run.log"))
	if !strings.Contains(bucketLog, "scanned from the beginning") || !strings.Contains(bucketLog, "torn line") {
		t.Errorf("the bucket's run.log does not say that its checkpoint was left unused and why:\n%s", bucketLog)
	}
}

// TestScanBatchGivesTheLogPackageToTheBucketOnlyWhileItRuns — while a
// bucket is scanned, a line of the log package reaches the error stream and
// the bucket's own run.log, not the standard output. A line written once
// the run is over reaches none of the buckets' logs: the log package writes
// to os.Stderr again.
func TestScanBatchGivesTheLogPackageToTheBucketOnlyWhileItRuns(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	var out, errs bytes.Buffer
	// The run hands the log package to os.Stderr once a bucket is done:
	// a pipe stands in for it, so that a later line can be seen.
	pipeRead, pipeWrite, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, logWriter := os.Stderr, log.Writer()
	os.Stderr = pipeWrite
	t.Cleanup(func() {
		os.Stderr = stderr
		log.SetOutput(logWriter)
		pipeWrite.Close()
		pipeRead.Close()
	})
	if err := runScanBatch(batchConfig(f, dir), "", "", dir, "", &out, &errs); err != nil {
		t.Fatalf("runScanBatch: %v", err)
	}
	const while = "journal: snapshot "
	if bucketLog := readFile(t, filepath.Join(dir, "ab", "run.log")); !strings.Contains(bucketLog, while) {
		t.Errorf("the run.log of ab does not hold the line the log package wrote while ab was scanned:\n%s", bucketLog)
	}
	if !strings.Contains(errs.String(), while) {
		t.Errorf("the error stream does not hold the line the log package wrote while a bucket was scanned:\n%s", errs.String())
	}
	if strings.Contains(out.String(), while) {
		t.Errorf("the standard output holds a line of the log package:\n%s", out.String())
	}
	const after = "a line of the log package written after the run"
	log.Print(after)
	pipeWrite.Close()
	later, _ := io.ReadAll(pipeRead)
	if !strings.Contains(string(later), after) {
		t.Errorf("after the run the log package does not write to the error stream, which holds %q", later)
	}
	for _, bkt := range []string{"ab", "cd", "ef"} {
		if bucketLog := readFile(t, filepath.Join(dir, bkt, "run.log")); strings.Contains(bucketLog, after) {
			t.Errorf("the run.log of %s holds a line written after the run:\n%s", bkt, bucketLog)
		}
	}
	if strings.Contains(errs.String(), after) || strings.Contains(out.String(), after) {
		t.Error("a line of the log package written after the run reached one of the two writers of the run")
	}
}

// TestScanBatchWritesWhyItStopped — a run that stops before its end (here
// because the storage gives no answer) leaves the reason in the run's
// log, after the line that says which bucket it was working on.
func TestScanBatchWritesWhyItStopped(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	put(t, filepath.Join(dir, "ab", listCheckpointName), "discovered\x1f\n")
	cfg := batchConfig(f, dir)
	cfg.Endpoints = []string{"127.0.0.1:1"}
	err := runScanBatch(cfg, "", "", dir, "", io.Discard, io.Discard)
	if err == nil {
		t.Fatal("runScanBatch returned no error although the storage gave no answer")
	}
	if log := readFile(t, filepath.Join(dir, "run.log")); !strings.Contains(log, " bucket=ab stopped err=") {
		t.Errorf("the run's log does not say why the run stopped:\n%s", log)
	}
}

// TestCheckpointUsableReadsWithoutQueuing — whether a checkpoint can
// seed a scan is found out by reading it only. Nothing is put in a queue
// that is thrown away: for a bucket with millions of directories to do
// that would take the memory of the listing a second time.
func TestCheckpointUsableReadsWithoutQueuing(t *testing.T) {
	dir := t.TempDir()
	put(t, filepath.Join(dir, listCheckpointName), "discovered\x1fa/\ncursor\x1fb/\x1fm\n")
	if err := checkpointUsable(dir); err != nil {
		t.Errorf("checkpointUsable on a readable checkpoint: %v, want nil", err)
	}
	put(t, filepath.Join(dir, listCheckpointName), "discovered\x1fa/\ncursor\x1fb/\x1fm")
	err := checkpointUsable(dir)
	if err == nil || !strings.Contains(err.Error(), "torn line") {
		t.Errorf("checkpointUsable on a torn checkpoint: %v, want the error that says so", err)
	}
	put(t, filepath.Join(dir, listCheckpointName), "listed\x1fa/\x1f\x1f\x1fm\n")
	if err := checkpointUsable(dir); err == nil {
		t.Error("checkpointUsable on a checkpoint with no directory row: no error, want one")
	}
}

// TestResumeStopsWhenTheStorageDoesNotAnswer — a run that is finished
// stops when the storage gives no answer, like a fresh one. What it did
// to the bucket before that leaves the bucket ready to be finished by the
// next execution.
func TestResumeStopsWhenTheStorageDoesNotAnswer(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one", "k2": "two"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	// The owner list an execution before wrote. The execution that stops
	// here removes it when it starts and does not get to writing a new one.
	put(t, filepath.Join(dir, "ownerIds.txt"), "_unknown\nalice\n")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1f\n")
	put(t, filepath.Join(ab, checkFailedName), row("ab", "k1", "one"))
	// The buckets after it have their directories: an execution before
	// finished them.
	put(t, filepath.Join(dir, "cd", listCheckpointName), "")
	put(t, filepath.Join(dir, "ef", listCheckpointName), "")
	cfg := batchConfig(f, dir)
	down := batchConfig(f, dir)
	down.Endpoints = []string{"127.0.0.1:1"}
	if err := resumeBatch(t, down, dir); err == nil || !strings.Contains(err.Error(), "preflight") {
		t.Fatalf("resumeBatch with the storage down: error = %v, want the startup check's", err)
	}
	// A list written before is not the state of the directories now: none
	// is left behind by an execution that stops.
	if _, statErr := os.Stat(filepath.Join(dir, "ownerIds.txt")); statErr == nil {
		t.Error("ownerIds.txt is still there after the execution that stopped")
	}
	if !hasRows(t, filepath.Join(ab, listCheckpointName)) {
		t.Error("the bucket's checkpoint is gone after the stopped execution; the listing could not be continued")
	}
	if !hasRows(t, filepath.Join(ab, checkListName)) {
		t.Error("the recheck's list is gone after the stopped execution; the failed object would not be checked again")
	}
	// The next execution, with the storage back, finishes the bucket.
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("resumeBatch with the storage back: %v", err)
	}
	if !strings.Contains(logLine(t, dir, " bucket=ab "), "skipped") && !hasRows(t, filepath.Join(ab, checkListName)) {
		t.Errorf("the bucket was not finished:\n%s", logLine(t, dir, " bucket=ab "))
	}
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("a further execution: %v, want nothing left to do", err)
	}
	// Each execution that reaches its end writes the list of that moment.
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "_unknown\n"; got != want {
		t.Errorf("ownerIds.txt = %q once the run is finished, want %q", got, want)
	}
}

// TestResumeKeepsTheCheckpointOfABucketTheStorageRefuses — a bucket the
// storage refuses keeps what its directory says about its progress: the
// next execution goes on from there.
func TestResumeKeepsTheCheckpointOfABucketTheStorageRefuses(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"a/k": "a body", "b/k": "b body"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "discovered\x1fa/\n")
	cfg := batchConfig(f, dir)
	f.refuse["ab"] = true
	if err := resumeBatch(t, cfg, dir); err == nil {
		t.Fatal("resumeBatch returned no error although a bucket was refused")
	}
	if got := readFile(t, filepath.Join(ab, listCheckpointName)); got != "discovered\x1fa/\n" {
		t.Errorf("the refused bucket's checkpoint changed: %q", got)
	}
	f.refuse["ab"] = false
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("resumeBatch with the storage answering: %v", err)
	}
	if got, want := readFile(t, filepath.Join(ab, "_unknown", "ok_objects.txt")), row("ab", "a/k", "a body"); got != want {
		t.Errorf("ok_objects.txt = %q, want only a/, which the checkpoint listed: %q", got, want)
	}
}

// TestResumeOnlyBucket — with a bucket named, -resume-dir finishes only
// that bucket; the others are left as they are.
func TestResumeOnlyBucket(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	startRun(t, dir, "")
	if err := runScanBatch(batchConfig(f, dir), "ef", "", dir, "", io.Discard, io.Discard); err != nil {
		t.Fatalf("runScanBatch: %v", err)
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("a bucket that was not named was asked for %d requests", len(keys))
	}
	if !strings.Contains(logLine(t, dir, " bucket=ef scan ok "), "list_all=1") {
		t.Errorf("the named bucket was not scanned:\n%s", logLine(t, dir, " bucket=ef "))
	}
}

// TestScanPrefixRoundTrips — the prefix of a run is written to its
// directory in the escaped form the record files use and read back as it
// was, whatever characters it holds.
func TestScanPrefixRoundTrips(t *testing.T) {
	for _, prefix := range []string{"", "p/", "a b+c%/d", "x~y*z", "目录/"} {
		dir := t.TempDir()
		if err := writeScanPrefix(dir, prefix); err != nil {
			t.Fatalf("writeScanPrefix(%q): %v", prefix, err)
		}
		if got, err := readScanPrefix(dir); err != nil || got != prefix {
			t.Errorf("readScanPrefix after writing %q: %q, %v", prefix, got, err)
		}
	}
}

// TestScanPrefixIsReadBackOrRefused — the prefix of a run is read back as
// it was written, whatever characters it holds. A run directory whose
// prefix.txt is missing, cannot be read, or does not hold an escaped
// prefix is refused: finishing the run without knowing its prefix could
// scan whole buckets where the run scanned one prefix.
func TestScanPrefixIsReadBackOrRefused(t *testing.T) {
	if _, err := readScanPrefix(t.TempDir()); err == nil || !strings.Contains(err.Error(), "prefix.txt is missing") {
		t.Errorf("readScanPrefix without the file: error = %v, want one that says the file is missing", err)
	}
	broken := t.TempDir()
	put(t, filepath.Join(broken, prefixName), "p%ZZ/")
	if _, err := readScanPrefix(broken); err == nil || !strings.Contains(err.Error(), "prefix.txt") {
		t.Errorf("readScanPrefix on a file that is not an escaped prefix: error = %v, want one naming the file", err)
	}
	aDir := t.TempDir()
	put(t, filepath.Join(aDir, prefixName, "x"), "")
	if _, err := readScanPrefix(aDir); err == nil {
		t.Error("readScanPrefix on a directory in place of the file: no error, want one")
	}
}

// TestStartRecheckRoundTakesTheRowsOfBothFailuresFiles — the objects to
// check again are the rows of check_failed.txt and of mp_check_failed.txt
// together, in that order; both files are then removed, and so is the
// checkpoint of the recheck before.
func TestStartRecheckRoundTakesTheRowsOfBothFailuresFiles(t *testing.T) {
	dir := t.TempDir()
	regular := row("ab", "k1", "one")
	multipart := "ab\x1fmp\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f1048576\n"
	put(t, filepath.Join(dir, checkFailedName), regular)
	put(t, filepath.Join(dir, mpCheckFailedName), multipart)
	put(t, filepath.Join(dir, checkCheckpointName), "7\n")
	if started, err := startRecheckRound(dir); err != nil || !started {
		t.Fatalf("startRecheckRound: started %v, %v; want a round started and no error", started, err)
	}
	if got, want := readFile(t, filepath.Join(dir, checkListName)), regular+multipart; got != want {
		t.Errorf("check_list.txt = %q, want the rows of both files: %q", got, want)
	}
	for _, name := range []string{checkFailedName, mpCheckFailedName, checkCheckpointName} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s is still there after the round was started (err=%v)", name, err)
		}
	}
	// Nothing to check again: nothing is written.
	empty := t.TempDir()
	if started, err := startRecheckRound(empty); err != nil || started {
		t.Fatalf("startRecheckRound with no failures: started %v, %v; want no round and no error", started, err)
	}
	if _, err := os.Stat(filepath.Join(empty, checkListName)); !os.IsNotExist(err) {
		t.Errorf("startRecheckRound with no failures wrote a list (err=%v)", err)
	}
}

// TestResumeRecheckWritesUnderTheObjectsOwner — the recheck of a resume
// writes the result of an object under the owner its failure row named,
// next to the results of the scan, not under _unknown.
func TestResumeRecheckWritesUnderTheObjectsOwner(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one", "k2": "two"}, "cd": {}, "ef": {}})
	f.owners = map[string]string{"ab": "alice"}
	f.missing["ab/k1"] = true
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	if err := runScanBatch(cfg, "", "", "", "", io.Discard, io.Discard); err == nil {
		t.Fatal("the first execution returned no error although a check failed")
	}
	// The row of the failed check names the owner of the object.
	if got, want := readFile(t, filepath.Join(dir, "ab", checkFailedName)), "ab\x1fk1\x1f"+md5Hex([]byte("one"))+"\x1falice\n"; got != want {
		t.Fatalf("check_failed.txt = %q, want %q", got, want)
	}

	// The object can be read again: the recheck of the next execution passes.
	f.missing["ab/k1"] = false
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if got, want := readFile(t, filepath.Join(dir, "ab", "alice", "ok_objects.txt")), row("ab", "k2", "two")+row("ab", "k1", "one"); got != want {
		t.Errorf("alice/ok_objects.txt = %q, want %q: the object of the recheck next to the one of the scan", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "ab", "_unknown")); !os.IsNotExist(err) {
		t.Errorf("the bucket has an _unknown directory (err=%v): a result went to an owner the listing did not name", err)
	}
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "alice\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q", got, want)
	}
}

// TestResumeRecheckThatFailsAgainKeepsTheOwnerInTheRow — a row that fails
// its recheck is written back with the owner its row named.
func TestResumeRecheckThatFailsAgainKeepsTheOwnerInTheRow(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one", "k2": "two"}, "cd": {}, "ef": {}})
	f.owners = map[string]string{"ab": "alice"}
	f.missing["ab/k1"] = true
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	if err := runScanBatch(cfg, "", "", "", "", io.Discard, io.Discard); err == nil {
		t.Fatal("the first execution returned no error although a check failed")
	}
	// The object is still missing: the recheck fails again.
	if err := resumeBatch(t, cfg, dir); err == nil {
		t.Fatal("the resume returned no error although the object is still missing")
	}
	if got, want := readFile(t, filepath.Join(dir, "ab", checkFailedName)), "ab\x1fk1\x1f"+md5Hex([]byte("one"))+"\x1falice\n"; got != want {
		t.Errorf("check_failed.txt = %q, want %q: the row of the failed recheck names the owner", got, want)
	}
}

// TestResumeRecheckFollowsTheSuccessLogSwitches — the recheck of a scan run
// writes ok rows only when the scan does: is_success_log and
// is_multipart_success_log apply to it as they do to the scan.
func TestResumeRecheckFollowsTheSuccessLogSwitches(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one", "k2": "two"}, "cd": {}, "ef": {}})
	f.owners = map[string]string{"ab": "alice"}
	f.missing["ab/k1"] = true
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	cfg.IsSuccessLog = false
	if err := runScanBatch(cfg, "", "", "", "", io.Discard, io.Discard); err == nil {
		t.Fatal("the first execution returned no error although a check failed")
	}
	f.missing["ab/k1"] = false
	// What an earlier version left: its recheck wrote ok rows under _unknown
	// whatever the switches said.
	for _, name := range []string{"ok_objects.txt", "ok_mp.txt"} {
		put(t, filepath.Join(dir, "ab", "_unknown", name), "a row of an earlier execution\n")
	}
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if line := logLine(t, dir, "bucket=ab recheck ok"); !strings.Contains(line, " ok_obj=1 ") {
		t.Errorf("the recheck line does not count the object it checked:\n%s", line)
	}
	// The scan wrote no ok row, so the recheck writes none either: nothing
	// new under the owner, and the files that were there are as they were.
	if _, err := os.Stat(filepath.Join(dir, "ab", "alice")); !os.IsNotExist(err) {
		t.Errorf("ab/alice exists after the resume (err=%v), although is_success_log is false", err)
	}
	for _, name := range []string{"ok_objects.txt", "ok_mp.txt"} {
		if got, want := readFile(t, filepath.Join(dir, "ab", "_unknown", name)), "a row of an earlier execution\n"; got != want {
			t.Errorf("_unknown/%s = %q after the resume, want %q: the recheck added a row although is_success_log is false", name, got, want)
		}
	}
}

// TestResumeFinishesARecheckWhoseFailuresWereNotYetRemoved — killed right
// after the recheck's list was written and before the failures files were
// removed, the directory holds the same rows twice. The next execution
// checks them once (the recheck is in progress) and the rows left in
// check_failed.txt are checked once more by the execution after that:
// nothing is lost, and at most one row is checked twice.
func TestResumeFinishesARecheckWhoseFailuresWereNotYetRemoved(t *testing.T) {
	f := newBatchS3(t, map[string]map[string]string{"ab": {"k1": "one"}, "cd": {}, "ef": {}})
	dir := t.TempDir()
	startRun(t, dir, "")
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, listCheckpointName), "")
	put(t, filepath.Join(ab, checkListName), row("ab", "k1", "one"))
	put(t, filepath.Join(ab, checkFailedName), row("ab", "k1", "one"))
	cfg := batchConfig(f, dir)
	if err := runScanBatch(cfg, "", "", dir, "", io.Discard, io.Discard); err == nil {
		t.Fatal("first execution: no error, although the row is still in check_failed.txt")
	}
	if line := logLine(t, dir, "bucket=ab recheck"); !strings.Contains(line, " read=1 ") {
		t.Errorf("the first execution should check the one row of the list:\n%s", line)
	}
	// The row is the one that was there before this execution.
	if got := readFile(t, filepath.Join(ab, checkFailedName)); got != row("ab", "k1", "one") {
		t.Errorf("check_failed.txt = %q, want the row the kill left behind", got)
	}
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("second execution: %v, want the bucket to be finished", err)
	}
	if hasRows(t, filepath.Join(ab, checkFailedName)) {
		t.Errorf("check_failed.txt still has rows after the second execution:\n%s", readFile(t, filepath.Join(ab, checkFailedName)))
	}
}

// TestScanBatchSaysWhetherItIsANewRunOrAResume — every execution writes
// into the run's log whether it starts the run or finishes it, and which
// prefix it scans with. The executions' records follow each other in one
// file; this line tells them apart.
func TestScanBatchSaysWhetherItIsANewRunOrAResume(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	runBatch(t, cfg, "", "", "")
	if line := logLine(t, dir, " run=new "); !strings.Contains(line, " dir="+dir+" ") || !strings.HasSuffix(line, " prefix=") {
		t.Errorf("a new run's line does not name the directory and the (empty) prefix:\n%s", line)
	}
	put(t, filepath.Join(dir, "cd", checkFailedName), row("cd", "k1", "cd body"))
	f.missing["cd/k1"] = true
	if err := runScanBatch(cfg, "", "", dir, "", io.Discard, io.Discard); err == nil {
		t.Fatal("the resume returned no error although an object is still failed")
	}
	if line := logLine(t, dir, " run=resume "); !strings.Contains(line, " dir="+dir+" ") || !strings.HasSuffix(line, " prefix=") {
		t.Errorf("the resume's line does not name the directory and the (empty) prefix:\n%s", line)
	}
	// The prefix is in the line as the run scans with it.
	withPrefix := batchConfig(f, t.TempDir())
	runBatch(t, withPrefix, "", "p/q/", "")
	if line := logLine(t, withPrefix.OutputDir, " run=new "); !strings.HasSuffix(line, " prefix=p/q/") {
		t.Errorf("a run started with -prefix p/q/ does not say so:\n%s", line)
	}
}

// TestScanBatchRefusesABucketNamedLikeTheRunsOwnFiles — a bucket's results
// go into a directory named after the bucket, under the run's directory.
// A bucket named run.log, prefix.txt or ownerIds.txt would need a directory
// where the run keeps one of its own files. Such a bucket is refused before
// any bucket is scanned, with a reason; it can still be processed one
// bucket at a time with the flags that take -bkt.
func TestScanBatchRefusesABucketNamedLikeTheRunsOwnFiles(t *testing.T) {
	for _, name := range []string{"run.log", "prefix.txt", "ownerIds.txt"} {
		f := newBatchS3(t, map[string]map[string]string{name: {"k1": "one"}})
		dir := t.TempDir()
		cfg := batchConfig(f, dir)
		cfg.Accounts = []Account{{AK: "A1", SK: "S1", Buckets: []string{name}}}
		err := runScanBatch(cfg, "", "", "", "", io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("bucket %q", name)) || !strings.Contains(err.Error(), "the run's own") {
			t.Errorf("bucket %q: runScanBatch error = %v, want one that names the bucket and the run's own file", name, err)
		}
		if keys := f.keysOf(name); len(keys) != 0 {
			t.Errorf("bucket %q: %d requests were sent before the run was refused", name, len(keys))
		}
		startRun(t, dir, "")
		if err := runScanBatch(cfg, "", "", dir, "", io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("bucket %q", name)) {
			t.Errorf("bucket %q on resume: runScanBatch error = %v, want the same refusal", name, err)
		}
	}
}

// TestResumeRefusesARunDirectoryWithoutItsPrefix — a run's directory is
// finished with the prefix the run was started with, which prefix.txt
// holds. Without that file the run is not finished: going on with an
// empty prefix could scan whole buckets where the run scanned one prefix.
func TestResumeRefusesARunDirectoryWithoutItsPrefix(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	put(t, filepath.Join(dir, "run.log"), "2026/12/19 10:30:00 === accounts ===\n")
	err := runScanBatch(batchConfig(f, dir), "", "", dir, "", io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "prefix.txt is missing") {
		t.Fatalf("runScanBatch error = %v, want one that says prefix.txt is missing", err)
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("%d requests were sent although the run's prefix is unknown", len(keys))
	}
	// A file that does not hold an escaped prefix is refused the same way.
	put(t, filepath.Join(dir, prefixName), "p%ZZ/")
	err = runScanBatch(batchConfig(f, dir), "", "", dir, "", io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "prefix.txt") {
		t.Fatalf("runScanBatch error = %v, want one that names prefix.txt", err)
	}
}

// TestScanBatchWritesThePrefixBeforeTheRunIsKnown — the prefix file is
// the first thing a new run writes into its directory, before the run's
// log opens. A process stopped in between leaves a directory that is not
// one of a run (its log does not say so yet), which -resume-dir refuses,
// instead of a run whose prefix is unknown and that would be finished by
// scanning whole buckets.
func TestScanBatchWritesThePrefixBeforeTheRunIsKnown(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	// A directory stands where the run's log would be opened: the run
	// stops right before that step.
	put(t, filepath.Join(dir, "run.log", "in-the-way"), "")
	if err := runScanBatch(batchConfig(f, dir), "", "p/", "", "", io.Discard, io.Discard); err == nil {
		t.Fatal("runScanBatch did not fail although its log cannot be opened")
	}
	if got := readFile(t, filepath.Join(dir, prefixName)); got != "p/" {
		t.Errorf("prefix.txt = %q, want p/: the run's prefix is written before the run's log is opened", got)
	}
	if isScanRunDir(dir) {
		t.Error("a directory with the prefix but without the run's log counts as the directory of a scan run")
	}
}

// TestScanBatchListsTheOwnersOfItsBuckets — a scan run ends by writing the
// owners under its buckets' directories into ownerIds.txt in the run's
// directory, and its log says how many there are.
func TestScanBatchListsTheOwnersOfItsBuckets(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	runBatch(t, batchConfig(f, dir), "", "", "")
	// The fake's listing names no owner, so every object is under _unknown.
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "_unknown\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q", got, want)
	}
	after(t, readFile(t, filepath.Join(dir, "run.log")), " ownerIds.txt: 1 owners\n", "=== batch summary ===")
}

// TestScanBatchOwnerIDsListOnlyTheBucketsOfTheExecution — the list holds
// the owner directories of the buckets the execution processed. With -bkt
// that is the one bucket named; directories under the other buckets' are
// not read.
func TestScanBatchOwnerIDsListOnlyTheBucketsOfTheExecution(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	put(t, filepath.Join(dir, "ab", "alice", "ok_objects.txt"), "a row")
	put(t, filepath.Join(dir, "ef", "bob", "ok_objects.txt"), "a row")
	runBatch(t, batchConfig(f, dir), "ef", "", "")
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "_unknown\nbob\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q: the directories under ef only", got, want)
	}
}

// TestResumeOwnerIDsIncludeTheDirectoriesOfEarlierExecutions — the list of
// a run that is finished is read from the directories on disk, so it also
// holds the owner directories the executions before left, for buckets this
// execution skipped.
func TestResumeOwnerIDsIncludeTheDirectoriesOfEarlierExecutions(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	cfg := batchConfig(f, dir)
	runBatch(t, cfg, "", "", "")
	// Left by an execution of the run before this one, under the last
	// bucket of the config.
	put(t, filepath.Join(dir, "ef", "alice", "corrupted_objects.txt"), "a row")
	if err := resumeBatch(t, cfg, dir); err != nil {
		t.Fatalf("resumeBatch: %v", err)
	}
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "_unknown\nalice\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q", got, want)
	}
}

// TestScanBatchStopsWhenTheOwnerListCannotBeWritten — a run whose owner
// list cannot be written ends with an error that names the list. Its log
// says why after the lines of the buckets, and it has no summary.
func TestScanBatchStopsWhenTheOwnerListCannotBeWritten(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("it needs a directory the user may not create a file in; file permissions give that only to a user other than root, and not on Windows")
	}
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	// A run whose buckets were not scanned yet. The buckets have their
	// directories already, so the scan writes into them; nothing can be
	// created in the run's directory itself, so the list cannot be written
	// at the end of the execution.
	startRun(t, dir, "")
	for _, bucket := range []string{"ab", "cd", "ef"} {
		if err := os.Mkdir(filepath.Join(dir, bucket), 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(dir, 0555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0755) })
	err := resumeBatch(t, batchConfig(f, dir), dir)
	if err == nil || !strings.Contains(err.Error(), "ownerIds.txt") {
		t.Fatalf("resumeBatch error = %v, want one that names ownerIds.txt", err)
	}
	log := readFile(t, filepath.Join(dir, "run.log"))
	if !strings.Contains(log, " bucket=ef scan ok ") {
		t.Errorf("the buckets were not all scanned before the run stopped:\n%s", log)
	}
	after(t, log, "bucket=ef scan ok", "ownerIds.txt: not written err=")
	if line := logLine(t, dir, " ownerIds.txt: not written err="); !strings.Contains(line, "cannot be written") {
		t.Errorf("the line about the list that was not written does not say why:\n%s", line)
	}
	if strings.Contains(log, "=== batch summary ===") {
		t.Errorf("the run wrote a summary although it stopped at the owner list:\n%s", log)
	}
}

// TestScanBatchStopsWhenTheOwnerListCannotBeRemoved — an execution removes
// the owner list of the execution before it starts, so that no list stays
// behind that does not describe the directories. When the list cannot be
// removed (here a directory stands where the list is), the run stops before
// any bucket is scanned with an error that names the list, on a new run and
// on a resume.
func TestScanBatchStopsWhenTheOwnerListCannotBeRemoved(t *testing.T) {
	f := newBatchS3(t, threeBuckets())
	dir := t.TempDir()
	put(t, filepath.Join(dir, "ownerIds.txt", "in-the-way"), "")
	err := runScanBatch(batchConfig(f, dir), "", "", "", "", io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "ownerIds.txt") {
		t.Fatalf("runScanBatch error = %v, want one that names ownerIds.txt", err)
	}
	startRun(t, dir, "")
	if err := resumeBatch(t, batchConfig(f, dir), dir); err == nil || !strings.Contains(err.Error(), "ownerIds.txt") {
		t.Fatalf("resumeBatch error = %v, want one that names ownerIds.txt", err)
	}
	for _, bucket := range []string{"ab", "cd", "ef"} {
		if keys := f.keysOf(bucket); len(keys) != 0 {
			t.Errorf("%s: %d requests were sent, although the run has to stop before any bucket is scanned", bucket, len(keys))
		}
	}
}

// TestWriteOwnerIDsListsEveryDirectoryOnce — the owner list of a scan run
// holds the name of every directory under the directory of each bucket the
// execution processed, whether or not the directory holds result files.
// _unknown is one of them. A name that is under several buckets is written
// once, and files under a bucket's directory are not owners.
func TestWriteOwnerIDsListsEveryDirectoryOnce(t *testing.T) {
	dir := t.TempDir()
	// ab has a file next to its owner directories. cd comes second and
	// has the owner that sorts first (alice), one that ab has too (carol),
	// and one without a file in it (dave). ef has no owner directory.
	put(t, filepath.Join(dir, "ab", "list_checkpoint.txt"), "")
	put(t, filepath.Join(dir, "ab", "carol", "mp.txt"), "a row")
	put(t, filepath.Join(dir, "ab", "_unknown", "ok_objects.txt"), "a row")
	put(t, filepath.Join(dir, "cd", "run.log"), "")
	put(t, filepath.Join(dir, "cd", "alice", "ok_objects.txt"), "a row")
	put(t, filepath.Join(dir, "cd", "carol", "ok_objects.txt"), "a row")
	put(t, filepath.Join(dir, "ef", "list_checkpoint.txt"), "")
	if err := os.MkdirAll(filepath.Join(dir, "cd", "dave"), 0755); err != nil {
		t.Fatal(err)
	}

	n, err := writeOwnerIDs(dir, []string{"ab", "cd", "ef"})
	if err != nil {
		t.Fatalf("writeOwnerIDs: %v", err)
	}
	if n != 4 {
		t.Errorf("writeOwnerIDs returned %d owners, want 4", n)
	}
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "_unknown\nalice\ncarol\ndave\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q", got, want)
	}
}

// TestWriteOwnerIDsWritesAnEmptyFileWithoutDirectories — a run whose
// buckets have no owner directory gets an empty owner list, and the file
// exists all the same.
func TestWriteOwnerIDsWritesAnEmptyFileWithoutDirectories(t *testing.T) {
	dir := t.TempDir()
	put(t, filepath.Join(dir, "ab", "list_checkpoint.txt"), "")

	n, err := writeOwnerIDs(dir, []string{"ab"})
	if err != nil {
		t.Fatalf("writeOwnerIDs: %v", err)
	}
	if n != 0 {
		t.Errorf("writeOwnerIDs returned %d owners, want 0", n)
	}
	if got := readFile(t, filepath.Join(dir, "ownerIds.txt")); got != "" {
		t.Errorf("ownerIds.txt = %q, want an empty file", got)
	}
}

// TestWriteOwnerIDsReplacesTheFileOfTheExecutionBefore — each execution
// writes the list anew, so an owner of the execution before that has no
// directory now is not left in the file.
func TestWriteOwnerIDsReplacesTheFileOfTheExecutionBefore(t *testing.T) {
	dir := t.TempDir()
	put(t, filepath.Join(dir, "ownerIds.txt"), "gone\n")
	put(t, filepath.Join(dir, "ab", "alice", "ok_objects.txt"), "a row")

	n, err := writeOwnerIDs(dir, []string{"ab"})
	if err != nil {
		t.Fatalf("writeOwnerIDs: %v", err)
	}
	if n != 1 {
		t.Errorf("writeOwnerIDs returned %d owners, want 1", n)
	}
	if got, want := readFile(t, filepath.Join(dir, "ownerIds.txt")), "alice\n"; got != want {
		t.Errorf("ownerIds.txt = %q, want %q: the list of the execution before is replaced", got, want)
	}
}

// TestWriteOwnerIDsFailsWhenABucketDirectoryCannotBeRead — the owners are
// read from the directories on disk. A bucket's directory that cannot be
// read is an error, not an empty list.
func TestWriteOwnerIDsFailsWhenABucketDirectoryCannotBeRead(t *testing.T) {
	dir := t.TempDir()
	put(t, filepath.Join(dir, "ab", "alice", "ok_objects.txt"), "a row")
	// cd has no directory.

	if _, err := writeOwnerIDs(dir, []string{"ab", "cd"}); err == nil {
		t.Fatal("writeOwnerIDs returned no error although the directory of cd cannot be read")
	}
}

// TestWriteOwnerIDsFailsWhenTheFileCannotBeWritten — when the list cannot
// be written, the error reaches the caller.
func TestWriteOwnerIDsFailsWhenTheFileCannotBeWritten(t *testing.T) {
	dir := t.TempDir()
	put(t, filepath.Join(dir, "ab", "alice", "ok_objects.txt"), "a row")
	// A directory stands where the list is written.
	put(t, filepath.Join(dir, "ownerIds.txt", "in-the-way"), "")

	if _, err := writeOwnerIDs(dir, []string{"ab"}); err == nil {
		t.Fatal("writeOwnerIDs returned no error although the list cannot be written")
	}
}
