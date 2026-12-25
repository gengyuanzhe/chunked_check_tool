//go:build unix

package main

import (
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// backup_resume_kill_test.go — the backup checkpoint against a process
// that is killed for real.
//
// The other backup tests call runBackup() inside the test process. This one
// starts the tool as a child process (the test binary re-executed with an
// environment marker; see TestBackupKillHelperProcess), SIGKILLs it in the
// middle of a backup, resumes it with -resume-backup writing into the same
// directory, and checks what only a real kill can show: the checkpoint the
// killed run leaves agrees with the results on disk, the resumed run goes on
// from it and only from it, and every object of the list ends up in the
// backup bucket.
//
// Where the kill lands does not depend on the machine's speed. The fake S3
// never answers the GET of one chosen row. The run reaches that row, the
// worker holding it is stuck, and every row before it is over. The test
// kills the process once the checkpoint names the row before the held one.

const (
	backupKillRows       = 60 // rows in the list
	backupKillHeldRow    = 31 // while the run is held, its GET (or, in the ACL test, its permission write) is never answered
	backupKillMissingRow = 29 // not in the source bucket: its row fails with HEAD 404
)

func backupKillKey(row int) string { return fmt.Sprintf("k%02d", row) }

// backupKillS3 is the fake S3 of the test. The source bucket holds every
// object of the list but one; the backup bucket receives the relays and the
// list archives. It counts the GETs of every object and keeps what was put
// into the backup bucket.
type backupKillS3 struct {
	srv  *httptest.Server
	body string
	etag string

	mu         sync.Mutex
	hold       bool              // while set, the GET of the held row never answers
	holding    bool              // a GET of the held row is being held right now
	holdACL    bool              // while set, the PUT ?acl of the held row never answers
	aclHolding bool              // the PUT ?acl of the held row is being held right now
	gets       map[string]int    // source object → GETs so far
	puts       map[string]string // backup object → content (the list archives are not objects)
	aclPuts    map[string]string // backup object → the body of its PUT ?acl
	stored     storedObjects     // what the uploads into the backup bucket carried; answers their read-back
}

func newBackupKillS3(t *testing.T) *backupKillS3 {
	t.Helper()
	body := strings.Repeat("backup kill test body ", 32)
	f := &backupKillS3{
		body:    body,
		etag:    md5Hex([]byte(body)),
		gets:    map[string]int{},
		puts:    map[string]string{},
		aclPuts: map[string]string{},
		stored:  newStoredObjects(),
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *backupKillS3) host() string { return strings.TrimPrefix(f.srv.URL, "http://") }

func (f *backupKillS3) setHold(hold bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold = hold
}

func (f *backupKillS3) isHolding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

// setHoldACL makes the fake hold the PUT ?acl of the held row, the way
// setHold holds its GET.
func (f *backupKillS3) setHoldACL(hold bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holdACL = hold
}

func (f *backupKillS3) isHoldingACL() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.aclHolding
}

// downloads returns how often each source object was downloaded so far.
func (f *backupKillS3) downloads() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	counts := make(map[string]int, len(f.gets))
	for key, n := range f.gets {
		counts[key] = n
	}
	return counts
}

// backups returns what the backup bucket holds, by object.
func (f *backupKillS3) backups() map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	objects := make(map[string]string, len(f.puts))
	for key, content := range f.puts {
		objects[key] = content
	}
	return objects
}

// aclPutsOf returns the body of every PUT ?acl the backup bucket received,
// by object.
func (f *backupKillS3) aclPutsOf() map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.aclPuts)
}

func (f *backupKillS3) handle(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.RawQuery == "location=":
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)

	case r.Method == "HEAD" && r.URL.Path == "/srcbucket":
		// HEAD on the bucket itself (the preflight probe).
		w.WriteHeader(200)

	case (r.Method == "HEAD" || r.Method == "GET") && strings.HasPrefix(r.URL.Path, "/dstbucket/"):
		// The read-back of a backup object.
		f.mu.Lock()
		f.stored.answer(w, r, strings.TrimPrefix(r.URL.Path, "/dstbucket/"))
		f.mu.Unlock()

	case r.Method == "HEAD" && strings.HasPrefix(r.URL.Path, "/srcbucket/"):
		if strings.TrimPrefix(r.URL.Path, "/srcbucket/") == backupKillKey(backupKillMissingRow) {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("ETag", `"`+f.etag+`"`)
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", strconv.Itoa(len(f.body)))
		w.WriteHeader(200)

	case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/srcbucket/") && r.URL.Query().Has("acl"):
		// The source object's access permissions: not a download, so it is
		// neither counted nor held.
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, aclXML)

	case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/srcbucket/") && r.URL.Query().Has("tagging"):
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, `<Tagging><TagSet/></Tagging>`)

	case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/dstbucket/") && r.URL.Query().Has("acl"):
		reqBody, _ := io.ReadAll(r.Body)
		key := strings.TrimPrefix(r.URL.Path, "/dstbucket/")
		f.mu.Lock()
		hold := f.holdACL && key == backupKillKey(backupKillHeldRow)
		if hold {
			f.aclHolding = true
		}
		f.mu.Unlock()
		if hold {
			// Held until the process that asked for it is killed; nothing is
			// recorded, the backup bucket never got the permissions.
			<-r.Context().Done()
			return
		}
		f.mu.Lock()
		f.aclPuts[key] = string(reqBody)
		f.stored.putACL(key, reqBody)
		f.mu.Unlock()
		w.WriteHeader(200)

	case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/srcbucket/"):
		key := strings.TrimPrefix(r.URL.Path, "/srcbucket/")
		f.mu.Lock()
		f.gets[key]++
		hold := f.hold && key == backupKillKey(backupKillHeldRow)
		if hold {
			f.holding = true
		}
		f.mu.Unlock()
		if hold {
			// Held until the process that asked for it is killed.
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(f.body)-1, len(f.body)))
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("Content-Length", strconv.Itoa(len(f.body)))
		w.WriteHeader(206)
		io.WriteString(w, f.body)

	case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/dstbucket/"):
		reqBody, _ := io.ReadAll(r.Body)
		content := decodePutBody(r, reqBody)
		key := strings.TrimPrefix(r.URL.Path, "/dstbucket/")
		f.mu.Lock()
		if !strings.HasPrefix(key, ".backup_lists/") {
			f.puts[key] = string(content)
		}
		f.stored.upload(key, r.Header)
		f.mu.Unlock()
		w.Header().Set("ETag", `"`+md5Hex(content)+`"`)
		w.WriteHeader(200)

	default:
		w.WriteHeader(400)
	}
}

// TestBackupKillHelperProcess is not a test: it is what the child process
// runs. startBackupRound re-executes the test binary with -test.run naming
// this function and CCT_BACKUP_KILL_HELPER=1 in the environment. The child
// then runs the tool's real main with the flags given after "--".
func TestBackupKillHelperProcess(t *testing.T) {
	if os.Getenv("CCT_BACKUP_KILL_HELPER") == "" {
		return
	}
	os.Args = append([]string{"chunked_check_tool"}, flag.Args()...)
	main()
	os.Exit(0)
}

// startBackupRound starts one run of the tool as a child process: the
// startKillRound of journal_kill_test.go, with this test's helper process.
func startBackupRound(t *testing.T, work, name string, toolArgs ...string) *killRound {
	t.Helper()
	outPath := filepath.Join(work, name+".out")
	out, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestBackupKillHelperProcess$", "--"}, toolArgs...)...)
	cmd.Env = append(os.Environ(), "CCT_BACKUP_KILL_HELPER=1")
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

func writeBackupKillConfig(t *testing.T, path, endpoint, outDir string) {
	t.Helper()
	cfg := fmt.Sprintf(`endpoints:
  - %s
scheme: http
accounts:
  - ak: t
    sk: t
    buckets: [srcbucket]
list_concurrency: 2
check_concurrency: 2
output_dir: %s
output_dir_timestamp: false
backup_output_dir: %s
backup_buckets: {srcbucket: dstbucket}
backup_checkpoint_interval_sec: 1
progress_interval_sec: 1000000
`, endpoint, outDir, outDir)
	if err := os.WriteFile(path, []byte(cfg), 0644); err != nil {
		t.Fatal(err)
	}
}

// fileHasLine reports whether path has line among its lines.
func fileHasLine(t *testing.T, path, line string) bool {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for l := range strings.SplitSeq(string(data), "\n") {
		if l == line {
			return true
		}
	}
	return false
}

// checkpointRowAbove returns the first row that a checkpoint line of out
// names above limit, or 0 when there is none.
func checkpointRowAbove(out, checkpointLine string, limit int) int {
	for line := range strings.SplitSeq(out, "\n") {
		_, rest, found := strings.Cut(line, checkpointLine)
		if !found {
			continue
		}
		if row, err := strconv.Atoi(rest); err == nil && row > limit {
			return row
		}
	}
	return 0
}

// heldAndCheckpointed reports whether the fake holds its row and the run's
// log names the checkpoint at done. A checkpoint that names a row past done
// while the read of the held row is still open cannot be right — every row up
// to it would have to be over — so it fails the test at once instead of
// letting the wait run into its timeout.
func heldAndCheckpointed(t *testing.T, f *backupKillS3, r *killRound, checkpointLine string, done int) bool {
	if row := checkpointRowAbove(r.output(), checkpointLine, done); row > 0 {
		t.Errorf("a checkpoint names row %d while the read of row %d is still open: a row was reported handled before its result was on disk", row, backupKillHeldRow)
		return true
	}
	return f.isHolding() && strings.Contains(r.output(), checkpointLine+strconv.Itoa(done)+"\n")
}

// aclHeldAndCheckpointed is heldAndCheckpointed for a run held on the
// PUT ?acl of the held row: its bytes are in the backup bucket, its access
// permissions are not.
func aclHeldAndCheckpointed(t *testing.T, f *backupKillS3, r *killRound, checkpointLine string, done int) bool {
	if row := checkpointRowAbove(r.output(), checkpointLine, done); row > 0 {
		t.Errorf("a checkpoint names row %d while the access permissions of row %d are still being written: a row was reported handled before its result was on disk", row, backupKillHeldRow)
		return true
	}
	return f.isHoldingACL() && strings.Contains(r.output(), checkpointLine+strconv.Itoa(done)+"\n")
}

// TestBackupRunKilledBeforeTheACLIsWrittenResumesAndWritesIt — the tool runs
// as a real process: a backup is SIGKILLed while the access permissions of
// row 31 are being written, after its bytes reached the backup bucket. The
// killed run's checkpoint names row 30; the resumed run writes those access
// permissions and records the row.
func TestBackupRunKilledBeforeTheACLIsWrittenResumesAndWritesIt(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills a real process; run without -short")
	}
	work := t.TempDir()
	outDir := filepath.Join(work, "out")
	f := newBackupKillS3(t)
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeBackupKillConfig(t, cfgPath, f.host(), outDir)

	row := func(n int) string { return "srcbucket\x1f" + backupKillKey(n) + "\x1f" + f.etag }
	var list strings.Builder
	for n := 1; n <= backupKillRows; n++ {
		list.WriteString(row(n))
		list.WriteByte('\n')
	}
	input := filepath.Join(work, "list.txt")
	if err := os.WriteFile(input, []byte(list.String()), 0644); err != nil {
		t.Fatal(err)
	}

	// 1. A fresh backup, killed once its checkpoint has passed row 30 while
	// the PUT ?acl of row 31 is still held.
	const done = backupKillHeldRow - 1
	checkpointLine := "backup: checkpoint " + filepath.Join(outDir, backupCheckpointName) + ": row "
	f.setHoldACL(true)
	first := startBackupRound(t, work, "first", "-c", cfgPath, "-bkt", "srcbucket", "-backup-file", input)
	waitUntil(t, first, "the fake to hold the access permissions of row 31 and the checkpoint line for row 30", func() bool {
		return aclHeldAndCheckpointed(t, f, first, checkpointLine, done)
	})
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill the first run: %v", err)
	}
	<-first.done
	if ws, ok := first.state.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Errorf("the first run ended with %s; want death by SIGKILL", first.exitDescription())
	}
	if strings.Contains(first.output(), "=== summary ===") {
		t.Errorf("the first run printed a summary although it was killed:\n%s", first.output())
	}

	// What the killed run left behind: the bytes of row 31 are in the backup
	// bucket, its access permissions were never written, and its row is not
	// recorded as backed up.
	heldKey := backupKillKey(backupKillHeldRow)
	if got := f.backups()[heldKey]; got != f.body {
		t.Errorf("the backup bucket holds %d bytes of %s; want the %d bytes of the source object", len(got), heldKey, len(f.body))
	}
	if _, ok := f.aclPutsOf()[heldKey]; ok {
		t.Errorf("the backup bucket received access permissions for %s, which the killed run never wrote", heldKey)
	}
	if fileHasLine(t, filepath.Join(outDir, "backup_ok.txt"), row(backupKillHeldRow)) {
		t.Errorf("backup_ok.txt has a line for row %d, whose access permissions were never written", backupKillHeldRow)
	}
	assertFileContent(t, outDir, backupCheckpointName, "30\n")

	// 2. The resumed run goes on from row 31 and finishes it.
	f.setHoldACL(false)
	second := startBackupRound(t, work, "second", "-c", cfgPath, "-bkt", "srcbucket", "-resume-backup", outDir)
	waitExit(t, second)
	if second.waitErr != nil {
		t.Fatalf("the resumed run ended with %s. Its output:\n%s", second.exitDescription(), second.output())
	}
	if got := f.aclPutsOf()[heldKey]; got != aclXML {
		t.Errorf("the access permissions put on %s = %q; want the source object's answer %q", heldKey, got, aclXML)
	}
	if !fileHasLine(t, filepath.Join(outDir, "backup_ok.txt"), row(backupKillHeldRow)) {
		t.Errorf("backup_ok.txt has no line for row %d after the resumed run", backupKillHeldRow)
	}
}

// TestBackupRunSurvivesKillAndResumesToEnd — the tool runs as a real
// process: a backup is SIGKILLed with row 31 of 60 still downloading, then
// resumed into the same result directory. The killed run's checkpoint names
// row 30, and the results of every row up to it are on disk, the failed
// one included. The resumed run backs up the 30 rows after the checkpoint
// and does not touch the rows before it. Together they back up every
// object of the list but the one the source bucket does not have.
func TestBackupRunSurvivesKillAndResumesToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills a real process; run without -short")
	}
	work := t.TempDir()
	outDir := filepath.Join(work, "out")
	f := newBackupKillS3(t)
	cfgPath := filepath.Join(work, "cfg.yaml")
	writeBackupKillConfig(t, cfgPath, f.host(), outDir)

	row := func(n int) string { return "srcbucket\x1f" + backupKillKey(n) + "\x1f" + f.etag }
	var list strings.Builder
	for n := 1; n <= backupKillRows; n++ {
		list.WriteString(row(n))
		list.WriteByte('\n')
	}
	input := filepath.Join(work, "list.txt")
	if err := os.WriteFile(input, []byte(list.String()), 0644); err != nil {
		t.Fatal(err)
	}

	// 1. A fresh backup, killed once its checkpoint has passed row 30 while
	// the GET of row 31 is still held.
	const done = backupKillHeldRow - 1 // the row the checkpoint has reached when the kill lands
	// Every checkpoint written says so in the log, naming its row. The line
	// comes after the file, so waiting for it waits for both.
	checkpointLine := "backup: checkpoint " + filepath.Join(outDir, backupCheckpointName) + ": row "
	f.setHold(true)
	first := startBackupRound(t, work, "first", "-c", cfgPath, "-bkt", "srcbucket", "-backup-file", input)
	waitUntil(t, first, "the fake to hold row 31 and the checkpoint line for row 30", func() bool {
		return heldAndCheckpointed(t, f, first, checkpointLine, done)
	})
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill the first run: %v", err)
	}
	<-first.done
	if ws, ok := first.state.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Errorf("the first run ended with %s; want death by SIGKILL", first.exitDescription())
	}
	if strings.Contains(first.output(), "=== summary ===") {
		t.Errorf("the first run printed a summary although it was killed:\n%s", first.output())
	}

	// What the killed run left behind. The list is whole, and every row up
	// to the checkpoint has its result on disk — the failed row too: a
	// result still in memory here would be lost without a trace.
	assertFileContent(t, outDir, backupListName, list.String())
	assertFileContent(t, outDir, backupCheckpointName, "30\n")
	for n := 1; n <= done; n++ {
		if n == backupKillMissingRow {
			continue
		}
		if !fileHasLine(t, filepath.Join(outDir, "backup_ok.txt"), row(n)) {
			t.Errorf("backup_ok.txt has no line for row %d, which the checkpoint says is over", n)
		}
	}
	if !fileHasLine(t, filepath.Join(outDir, "backup_failed.txt"), row(backupKillMissingRow)) {
		t.Errorf("backup_failed.txt has no line for row %d, which the checkpoint says is over", backupKillMissingRow)
	}

	// 2. The resumed run: the rows after the checkpoint, into the same
	// directory, to the end.
	f.setHold(false)
	second := startBackupRound(t, work, "second", "-c", cfgPath, "-bkt", "srcbucket", "-resume-backup", outDir)
	waitExit(t, second)
	if second.waitErr != nil {
		t.Fatalf("the resumed run ended with %s. Its output:\n%s", second.exitDescription(), second.output())
	}
	if out := second.output(); !strings.Contains(out, "read: 30") || !strings.Contains(out, "backup_ok: 30") {
		t.Errorf("the resumed run's output lacks read: 30 and backup_ok: 30:\n%s", out)
	}
	// Its last checkpoint, written once every row of its list is handled,
	// is row 30 of that list; the log says so.
	if out := second.output(); !strings.Contains(out, checkpointLine+"30\n") {
		t.Errorf("the resumed run's output has no checkpoint line for row 30, its last checkpoint:\n%s", out)
	}

	// Every object of the list is in the backup bucket, but the one the
	// source bucket does not have.
	for key, content := range f.backups() {
		if content != f.body {
			t.Errorf("%s in the backup bucket has %d bytes; want the %d bytes of the source object", key, len(content), len(f.body))
		}
	}
	for n := 1; n <= backupKillRows; n++ {
		if n == backupKillMissingRow {
			continue
		}
		if _, ok := f.backups()[backupKillKey(n)]; !ok {
			t.Errorf("%s is not in the backup bucket", backupKillKey(n))
		}
	}
	// The rows up to the checkpoint were each done once, by the killed run,
	// and not again. Row 31 was asked for by the killed run and once more
	// by the resumed one. Every row after the checkpoint was reached by the
	// killed run's other worker or not — it kept working while its
	// colleague was held — and the resumed run does each of them anyway.
	downloads := f.downloads()
	for n := 1; n <= backupKillRows; n++ {
		min, max := 1, 1
		switch {
		case n == backupKillMissingRow:
			min, max = 0, 0 // its HEAD is a 404: there is nothing to download
		case n == backupKillHeldRow:
			min, max = 2, 2
		case n > done:
			min, max = 1, 2
		}
		if got := downloads[backupKillKey(n)]; got < min || got > max {
			t.Errorf("%s was downloaded %d times; want between %d and %d", backupKillKey(n), got, min, max)
		}
	}

	// The directory now describes the resumed run: its list and its last
	// checkpoint. No temporary file is left behind.
	var resumed strings.Builder
	for n := backupKillHeldRow; n <= backupKillRows; n++ {
		resumed.WriteString(row(n))
		resumed.WriteByte('\n')
	}
	assertFileContent(t, outDir, backupListName, resumed.String())
	assertFileContent(t, outDir, backupCheckpointName, "30\n")
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("%s is left in the result directory", e.Name())
		}
	}
}
