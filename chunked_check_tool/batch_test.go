package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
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
}

func newBatchS3(t *testing.T, buckets map[string]map[string]string) *batchS3 {
	t.Helper()
	f := &batchS3{buckets: buckets, refuse: map[string]bool{}, missing: map[string]bool{}, aks: map[string][]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "location=" {
			io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
			return
		}
		bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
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
				w.WriteHeader(http.StatusOK)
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
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>&#34;%s&#34;</ETag><Size>%d</Size></Contents>`, k, md5Hex([]byte(body)), len(body))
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
	after(t, log, "bucket=ab start", "bucket=cd start")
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
