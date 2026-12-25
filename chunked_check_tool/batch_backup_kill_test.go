//go:build unix

package main

import (
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// batch_backup_kill_test.go — a backup run over several buckets against a
// process that is killed for real.
//
// The other tests of a backup run call it inside the test process. This one
// starts the tool as a child process (the test binary itself, see
// TestJournalKillHelperProcess), SIGKILLs it while it backs up the first
// bucket and again, after -resume-dir, while it backs up the second, and
// finishes the run with a third execution.
//
// Where the kill lands does not depend on the machine's speed: the fake holds
// the GET of one object, and the process is killed once its bucket's run.log
// names a checkpoint past row 0.

// batchBackupKillObjects is how many objects each source bucket of the test
// holds: k01 … k10.
const batchBackupKillObjects = 10

// batchBackupKillRows are the rows of a scan that found every object of the
// source bucket bucket corrupted, in key order.
func batchBackupKillRows(bucket string) string {
	var rows strings.Builder
	for i := 1; i <= batchBackupKillObjects; i++ {
		key := fmt.Sprintf("k%02d", i)
		fmt.Fprint(&rows, row(bucket, key, batchBody(bucket, key)))
	}
	return rows.String()
}

// batchBackupKillS3 serves the source buckets ab and cd of the test and their
// backup buckets ab_backup and cd_backup: the ?location= probe, HEAD of a
// bucket and of an object, ranged GET and PUT. The GET of the held object
// waits for endHold (see hold), which keeps the backup of its bucket still
// while the test looks at the bucket's files and kills the process.
type batchBackupKillS3 struct {
	*httptest.Server
	objects map[string]map[string]string // source bucket → key → content

	mu      sync.Mutex
	relayed map[string]map[string]string // backup bucket → relayed object → content
	gets    map[string]int               // "<bucket>/<key>" → GETs of the source object
	aclPuts map[string]string            // "<bucket>/<key>" → the body of its PUT ?acl
	stored  storedObjects                // what the uploads into the backup buckets carried; answers their read-back
	held    string                       // the "<bucket>/<key>" whose GET waits; "" holds nothing
	holding bool
	unblock chan struct{} // closed by endHold; hold makes a new one
}

func newBatchBackupKillS3(t *testing.T) *batchBackupKillS3 {
	t.Helper()
	f := &batchBackupKillS3{
		objects: map[string]map[string]string{}, relayed: map[string]map[string]string{},
		gets: map[string]int{}, aclPuts: map[string]string{},
		stored:  newStoredObjects(),
		unblock: make(chan struct{}),
	}
	for _, bucket := range []string{"ab", "cd"} {
		f.objects[bucket] = map[string]string{}
		for i := 1; i <= batchBackupKillObjects; i++ {
			key := fmt.Sprintf("k%02d", i)
			f.objects[bucket][key] = batchBody(bucket, key)
		}
		f.relayed[bucket+"_backup"] = map[string]string{}
	}
	f.Server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.Close)
	t.Cleanup(f.endHold)
	return f
}

func (f *batchBackupKillS3) host() string { return strings.TrimPrefix(f.URL, "http://") }

func (f *batchBackupKillS3) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery == "location=" {
		io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
		return
	}
	// A relay pipes a GET response into its PUT body, so the body is read
	// before the lock is taken: under it, the GET it waits for could not run.
	var body []byte
	if r.Method == "PUT" {
		body, _ = io.ReadAll(r.Body)
	}
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	// The access permissions and the tags of an object are not its bytes:
	// such a request is neither counted as a download nor held.
	sub := subresourceRequest(r)
	f.mu.Lock()
	if r.Method == "GET" && !sub {
		f.gets[bucket+"/"+key]++
	}
	held := r.Method == "GET" && !sub && f.held == bucket+"/"+key
	unblock := f.unblock
	if held {
		f.holding = true
	}
	f.mu.Unlock()
	if held {
		select {
		case <-unblock:
		case <-r.Context().Done(): // the process that asked was killed
		}
		f.mu.Lock()
		f.holding = false
		f.mu.Unlock()
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.relayed[bucket] != nil && f.stored.answer(w, r, bucket+"/"+key) {
		// The read-back of a backup object.
		return
	}
	switch {
	case r.Method == "GET" && sub:
		// A source object's access permissions or its tags.
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Has("acl") {
			io.WriteString(w, aclXML)
		} else {
			io.WriteString(w, `<Tagging><TagSet/></Tagging>`)
		}
	case r.Method == "PUT" && r.URL.Query().Has("acl"):
		f.aclPuts[bucket+"/"+key] = string(body)
		f.stored.putACL(bucket+"/"+key, body)
		w.WriteHeader(http.StatusOK)
	case f.relayed[bucket] != nil && r.Method == "PUT":
		content := string(decodePutBody(r, body))
		if !strings.HasPrefix(key, ".backup_lists/") {
			f.relayed[bucket][key] = content
		}
		f.stored.upload(bucket+"/"+key, r.Header)
		w.Header().Set("ETag", `"`+md5Hex([]byte(content))+`"`)
		w.WriteHeader(http.StatusOK)
	case key == "":
		// The HEAD of the bucket: the startup check's request.
		w.WriteHeader(http.StatusOK)
	default:
		content, ok := f.objects[bucket][key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"`+md5Hex([]byte(content))+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(content)))
		if r.Method == "HEAD" {
			w.WriteHeader(http.StatusOK)
			return
		}
		status := http.StatusOK
		if rng := r.Header.Get("Range"); rng != "" {
			start, end, err := parseRange(rng, len(content))
			if err != nil {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(content)))
			w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
			content, status = content[start:end+1], http.StatusPartialContent
		}
		w.WriteHeader(status)
		io.WriteString(w, content)
	}
}

// hold makes the GET of the object key of the source bucket bucket wait
// until endHold.
func (f *batchBackupKillS3) hold(bucket, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held = bucket + "/" + key
	f.unblock = make(chan struct{})
}

// endHold lets a held GET go; the object's later GETs are not held.
func (f *batchBackupKillS3) endHold() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held, f.holding = "", false
	select {
	case <-f.unblock:
	default:
		close(f.unblock)
	}
}

func (f *batchBackupKillS3) isHolding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

// backups returns what each backup bucket holds: the objects relayed into it
// and their content.
func (f *batchBackupKillS3) backups() map[string]map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	backups := make(map[string]map[string]string, len(f.relayed))
	for bucket, objects := range f.relayed {
		backups[bucket] = maps.Clone(objects)
	}
	return backups
}

// downloads returns how often each source object was GET so far:
// "<bucket>/<key>" → GETs.
func (f *batchBackupKillS3) downloads() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.gets)
}

func writeBatchBackupKillConfig(t *testing.T, path, endpoint, dir string) {
	t.Helper()
	cfg := fmt.Sprintf(`endpoints:
  - %s
scheme: http
accounts:
  - ak: A1
    sk: S1
    buckets: [ab, cd]
output_dir_timestamp: false
backup_output_dir: %s
backup_buckets: {ab: ab_backup, cd: cd_backup}
check_concurrency: 2
backup_checkpoint_interval_sec: 1
progress_interval_sec: 1000000
`, endpoint, dir)
	if err := os.WriteFile(path, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
}

// killOnceCheckpointed kills the execution r while the fake holds its GET and
// the run.log in bucketDir names a checkpoint past row 0. The first
// checkpoint can still say row 0, and a kill there would leave the bucket
// with no row known to be done.
func killOnceCheckpointed(t *testing.T, r *killRound, f *batchBackupKillS3, bucketDir string) {
	t.Helper()
	// Every checkpoint written says so in the bucket's run.log, naming its
	// row; the line comes after the file, so waiting for it waits for both.
	checkpointLine := "backup: checkpoint " + filepath.Join(bucketDir, backupCheckpointName) + ": row "
	waitUntil(t, r, "the fake to hold the GET and a checkpoint past row 0 in "+filepath.Join(bucketDir, runLogName), func() bool {
		return f.isHolding() && checkpointRowAbove(readRunLog(t, filepath.Join(bucketDir, runLogName)), checkpointLine, 0) > 0
	})
	killNow(t, r)
}

// TestBatchBackupRunSurvivesKillAndResumesToEnd — a backup run over two
// buckets runs as a real process. It is SIGKILLed while it backs up the first
// bucket and again, after -resume-dir, while it backs up the second; a third
// execution finishes it. Both lists are whole from the first kill on, the
// first bucket goes on from its checkpoint and only from it, the second is
// finished by the third execution, and in the end the two backup buckets hold
// every object with the bytes of its source.
func TestBatchBackupRunSurvivesKillAndResumesToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills real processes and waits for periodic checkpoints; run without -short")
	}

	work := t.TempDir()
	scanDir, dir := filepath.Join(work, "scan"), filepath.Join(work, "backup")
	startRun(t, scanDir, "")
	for _, bucket := range []string{"ab", "cd"} {
		scanRows(t, scanDir, bucket, "_unknown", batchBackupKillRows(bucket))
	}
	f := newBatchBackupKillS3(t)
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeBatchBackupKillConfig(t, cfgPath, f.host(), dir)
	bucketDir := func(bucket string) string { return filepath.Join(dir, bucket) }

	// 1. A new run, killed while it backs up ab. Both lists are whole by
	// then: every list was merged before the first bucket was started.
	f.hold("ab", "k05")
	round1 := startKillRound(t, work, "round1", "-c", cfgPath, "-backup-dir", scanDir)
	killOnceCheckpointed(t, round1, f, bucketDir("ab"))
	f.endHold()
	for _, bucket := range []string{"ab", "cd"} {
		if got := readFile(t, filepath.Join(bucketDir(bucket), backupListName)); got != batchBackupKillRows(bucket) {
			t.Errorf("after the first kill %s/backup_list.txt = %q, want all %d rows: %q", bucket, got, batchBackupKillObjects, batchBackupKillRows(bucket))
		}
	}
	if got := strings.TrimSuffix(readFile(t, filepath.Join(dir, scanDirName)), "\n"); got != scanDir {
		t.Errorf("scan_dir.txt holds %q, want the scan run's directory %q", got, scanDir)
	}

	// 2. A resume: ab goes on from its checkpoint and is finished; cd is
	// started, and the run is killed while it is backed up.
	f.hold("cd", "k05")
	round2 := startKillRound(t, work, "round2", "-c", cfgPath, "-resume-dir", dir)
	killOnceCheckpointed(t, round2, f, bucketDir("cd"))
	f.endHold()
	abList := readFile(t, filepath.Join(bucketDir("ab"), backupListName))
	checkpoint, err := strconv.Atoi(strings.TrimSpace(readFile(t, filepath.Join(bucketDir("ab"), backupCheckpointName))))
	if err != nil {
		t.Fatalf("ab/backup_checkpoint.txt after the second kill holds no row number: %v", err)
	}
	rows := strings.Count(abList, "\n")
	if checkpoint != rows {
		t.Errorf("after the second kill ab's checkpoint names row %d and its list has %d rows; want the same two: every row is done", checkpoint, rows)
	}
	// k01 is the first row, before the checkpoint of either kill: the second
	// execution does not back it up again.
	k01 := f.downloads()["ab/k01"]
	if k01 != 1 {
		t.Errorf("ab/k01 was downloaded %d times by the two executions; want 1: its row is before the checkpoint, so the execution that goes on does not back it up again", k01)
	}
	t.Logf("after the second kill: ab's checkpoint is at row %d of %d, and ab/k01 was downloaded %d times", checkpoint, rows, k01)

	// 3. A resume that finishes: ab is skipped, cd goes on from its
	// checkpoint.
	round3 := startKillRound(t, work, "round3", "-c", cfgPath, "-resume-dir", dir)
	waitExit(t, round3)
	if code := round3.state.ExitCode(); code != 0 {
		t.Fatalf("round3: exit code %d, want 0. Output:\n%s", code, round3.output())
	}
	out := round3.output()
	// cd was killed half-way by the execution before, so this one finishes
	// it; ab was finished there and is skipped.
	if !strings.Contains(out, " bucket=ab skipped\n") || !strings.Contains(out, " bucket=cd backup ok read=") {
		t.Errorf("the last execution's output does not report ab as skipped and cd as backed up and ok:\n%s", out)
	}
	last := strings.Split(strings.TrimSpace(out), "\n")
	if !strings.HasSuffix(last[len(last)-1], " buckets=2 ok=2 not_ok=0 scan_unfinished=0") {
		t.Errorf("the last line of the last execution's output is %q, want buckets=2 ok=2 not_ok=0 scan_unfinished=0", last[len(last)-1])
	}

	// The executions together are the two buckets.
	backups := f.backups()
	for bucket, backupBucket := range map[string]string{"ab": "ab_backup", "cd": "cd_backup"} {
		if got := backups[backupBucket]; !maps.Equal(got, f.objects[bucket]) {
			t.Errorf("%s holds %d objects (%v); want the %d objects of %s with the bytes of their sources", backupBucket, len(got), sortedKeys(got), len(f.objects[bucket]), bucket)
		}
	}
	// No temporary file is left behind.
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(path, ".tmp") {
			t.Errorf("%s is left in the run's directory", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
