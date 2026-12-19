//go:build unix

package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// batchKillS3 serves the two buckets of TestBatchScanRunSurvivesKillAndResumesToEnd.
// Each bucket holds its objects, in key order, on pages of maxKeys. The
// listing of one bucket can be held from a page on: every LIST the tool
// asks for from that page waits until the hold ends, which keeps the scan
// of that bucket still while the test looks at its files and kills the
// process.
type batchKillS3 struct {
	*httptest.Server
	maxKeys int

	mu        sync.Mutex
	keys      map[string][]string // bucket → its keys, in order
	holdFrom  map[string]int      // bucket → the first page held; none when absent
	holding   bool
	release   chan struct{}
	listCalls map[string]int
}

func newBatchKillS3(t *testing.T, keys map[string][]string, maxKeys int) *batchKillS3 {
	t.Helper()
	f := &batchKillS3{maxKeys: maxKeys, keys: keys, holdFrom: map[string]int{}, release: make(chan struct{}), listCalls: map[string]int{}}
	f.Server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.Close)
	return f
}

func (f *batchKillS3) host() string { return strings.TrimPrefix(f.URL, "http://") }

// hold makes every LIST of bucket wait, from the page that starts at or
// after page on, until endHold.
func (f *batchKillS3) hold(bucket string, page int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holdFrom[bucket] = page
	f.release = make(chan struct{})
}

// endHold lets a held LIST go and ends the hold.
func (f *batchKillS3) endHold() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holdFrom = map[string]int{}
	f.holding = false
	close(f.release)
}

func (f *batchKillS3) isHolding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

func (f *batchKillS3) listsOf(bucket string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCalls[bucket]
}

func (f *batchKillS3) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Has("location") {
		io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
		return
	}
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if key != "" {
		io.WriteString(w, batchBody(bucket, key))
		return
	}
	f.mu.Lock()
	f.listCalls[bucket]++
	keys := f.keys[bucket]
	start := 0
	if marker := r.URL.Query().Get("marker"); marker != "" {
		start = sort.SearchStrings(keys, marker) + 1
	}
	hold := false
	if from, held := f.holdFrom[bucket]; held && start/f.maxKeys >= from {
		f.holding, hold = true, true
	}
	release := f.release
	f.mu.Unlock()
	if hold {
		// Held: the answer waits here, outside the lock, until endHold.
		<-release
	}
	end := start + f.maxKeys
	if end > len(keys) {
		end = len(keys)
	}
	var b strings.Builder
	fmt.Fprintf(&b, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name>`, bucket)
	if end < len(keys) {
		fmt.Fprintf(&b, `<IsTruncated>true</IsTruncated><NextMarker>%s</NextMarker>`, keys[end-1])
	} else {
		b.WriteString(`<IsTruncated>false</IsTruncated>`)
	}
	for _, k := range keys[start:end] {
		body := batchBody(bucket, k)
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>&#34;%s&#34;</ETag><Size>%d</Size></Contents>`, k, md5Hex([]byte(body)), len(body))
	}
	b.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	io.WriteString(w, b.String())
}

func batchBody(bucket, key string) string { return "the body of " + key + " in " + bucket }

// killNow kills the tool's process with SIGKILL and waits for it.
func killNow(t *testing.T, r *killRound) {
	t.Helper()
	if err := r.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill %s: %v", r.name, err)
	}
	<-r.done
	ws, ok := r.state.Sys().(syscall.WaitStatus)
	if r.waitErr == nil || !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("%s ended with %s; want death by SIGKILL", r.name, r.exitDescription())
	}
}

// killAfterSnapshots kills the process once the bucket's log shows two
// snapshots taken while the listing is held: the checkpoint on disk then
// describes the held state.
func killAfterSnapshots(t *testing.T, r *killRound, f *batchKillS3, bucketLog string) {
	t.Helper()
	waitUntil(t, r, "the fake to hold the listing", f.isHolding)
	settled := countSnapshotLines(t, bucketLog) + 2
	waitUntil(t, r, "the snapshots taken while held", func() bool {
		return countSnapshotLines(t, bucketLog) >= settled
	})
	killNow(t, r)
}

// keysInFile returns the second field of every row of the file at path.
func keysInFile(t *testing.T, path string) map[string]bool {
	t.Helper()
	keys := map[string]bool{}
	for _, line := range strings.Split(readFile(t, path), "\n") {
		if fields := strings.Split(line, "\x1f"); len(fields) >= 2 {
			keys[fields[1]] = true
		}
	}
	return keys
}

func hasRows(t *testing.T, path string) bool {
	t.Helper()
	data, err := os.ReadFile(path)
	return err == nil && len(data) > 0
}

// TestBatchScanRunSurvivesKillAndResumesToEnd — a scan run over two
// buckets runs as a real process. It is SIGKILLed while it lists the first
// bucket and again, after -resume-dir, while it lists the second; a third
// execution finishes it. Each bucket goes on from its own checkpoint: the
// first is not listed again from the beginning, and in the end the two
// buckets' results together are every object of the two buckets, with
// nothing reported failed.
func TestBatchScanRunSurvivesKillAndResumesToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills real processes and waits for periodic snapshots; run without -short")
	}

	work := t.TempDir()
	outDir := filepath.Join(work, "out")
	keys := map[string][]string{"first": {}, "second": {}}
	for i := 0; i < 23; i++ {
		keys["first"] = append(keys["first"], fmt.Sprintf("k%03d", i))
	}
	for i := 0; i < 31; i++ {
		keys["second"] = append(keys["second"], fmt.Sprintf("k%03d", i))
	}
	f := newBatchKillS3(t, keys, 5)
	cfgPath := filepath.Join(work, "cfg.yaml")
	cfg := fmt.Sprintf(`endpoints:
  - %s
scheme: http
accounts:
  - ak: A1
    sk: S1
    buckets: [first]
  - ak: A2
    sk: S2
    buckets: [second]
list_concurrency: 2
check_concurrency: 4
output_dir: %s
output_dir_timestamp: false
is_success_log: true
multipart_check_mode: 0
max_keys: 5
list_checkpoint_interval_sec: 1
progress_interval_sec: 1000000
`, f.host(), outDir)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
	fresh := []string{"-c", cfgPath}
	resume := []string{"-c", cfgPath, "-resume-dir", outDir}
	checkpoint := func(bucket string) string { return filepath.Join(outDir, bucket, listCheckpointName) }
	logOf := func(bucket string) string { return filepath.Join(outDir, bucket, "run.log") }

	// 1. A fresh run, killed while it lists the first bucket.
	f.hold("first", 2)
	round1 := startKillRound(t, work, "round1", fresh...)
	killAfterSnapshots(t, round1, f, logOf("first"))
	if !hasRows(t, checkpoint("first")) {
		t.Error("after the first kill the first bucket's checkpoint is empty: the listing would not be continued")
	}
	if _, err := os.Stat(checkpoint("second")); !os.IsNotExist(err) {
		t.Errorf("after the first kill the second bucket has a checkpoint already (err=%v); it was not reached", err)
	}

	// 2. A resume: the first bucket goes on from its checkpoint and ends;
	// the second is started and the run is killed while it is listed.
	f.endHold()
	f.hold("second", 3)
	round2 := startKillRound(t, work, "round2", resume...)
	killAfterSnapshots(t, round2, f, logOf("second"))
	if !strings.Contains(round2.output(), " bucket=first scan ok ") {
		t.Errorf("the second execution does not report the first bucket as scanned and ok:\n%s", round2.output())
	}
	if size := fileSize(t, checkpoint("first")); size != 0 {
		t.Errorf("after the second execution the first bucket's checkpoint is %d bytes; want an empty file", size)
	}
	if !hasRows(t, checkpoint("second")) {
		t.Error("after the second kill the second bucket's checkpoint is empty: the listing would not be continued")
	}

	// 3. A resume that finishes: the first bucket is skipped, the second
	// goes on from its checkpoint.
	f.endHold()
	round3 := startKillRound(t, work, "round3", resume...)
	waitExit(t, round3)
	if code := round3.state.ExitCode(); code != 0 {
		t.Fatalf("round3: exit code %d, want 0. Output:\n%s", code, round3.output())
	}
	if out := round3.output(); !strings.Contains(out, " bucket=first skipped\n") || !strings.Contains(out, " bucket=second scan ok ") || !strings.Contains(out, " buckets=2 ok=2 not_ok=0\n") {
		t.Errorf("the last execution's log does not say that the first bucket was skipped and the second ended ok:\n%s", out)
	}

	// The executions together are the two buckets.
	for bucket, want := range keys {
		got := keysInFile(t, filepath.Join(outDir, bucket, "_unknown", "ok_objects.txt"))
		for _, k := range want {
			if !got[k] {
				t.Errorf("%s: no result row for %s", bucket, k)
			}
		}
		if len(got) != len(want) {
			t.Errorf("%s: %d objects have a result row, want %d", bucket, len(got), len(want))
		}
		for _, name := range []string{checkFailedName, mpCheckFailedName, listFailedName} {
			if hasRows(t, filepath.Join(outDir, bucket, name)) {
				t.Errorf("%s: %s has rows; nothing was to fail:\n%s", bucket, name, readFile(t, filepath.Join(outDir, bucket, name)))
			}
		}
	}
	if !isScanRunDir(outDir) {
		t.Error("the run's directory is not recognised as one of a scan run")
	}
}
