package main

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMergeScanRowsJoinsTheCorruptedFilesOfEveryOwner(t *testing.T) {
	scanBucketDir := t.TempDir()
	unknown := row("ab", "k1", "one")
	alice := row("ab", "k2", "two") + row("ab", "k3", "three")
	aliceMp := "ab\x1fk4\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f1048576\n"
	put(t, filepath.Join(scanBucketDir, "_unknown", corruptedObjectsName), unknown)
	put(t, filepath.Join(scanBucketDir, "alice", corruptedObjectsName), alice)
	put(t, filepath.Join(scanBucketDir, "alice", corruptedMpName), aliceMp)
	// Files at the root of the bucket's directory are not rows.
	put(t, filepath.Join(scanBucketDir, runLogName), "2026/12/19 10:30:00 === config ===\n")
	put(t, filepath.Join(scanBucketDir, listCheckpointName), "")
	dir := filepath.Join(t.TempDir(), "ab")
	put(t, filepath.Join(dir, runLogName), "")

	if err := mergeScanRows(dir, scanBucketDir); err != nil {
		t.Fatalf("mergeScanRows: %v", err)
	}
	if got, want := readFile(t, filepath.Join(dir, backupListName)), unknown+alice+aliceMp; got != want {
		t.Errorf("backup_list.txt = %q, want %q", got, want)
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

// TestTheScanWritesTheFilesTheMergeReads — the scan names its two files of
// corrupted rows as the merge reads them. The other tests lay the scan's
// files out with the merge's constants, so a rename on the scan's side alone
// would empty every list, every bucket would be ok with read=0, and no test
// would notice.
func TestTheScanWritesTheFilesTheMergeReads(t *testing.T) {
	scanBucketDir := t.TempDir()
	out, err := NewOutput(&Config{OutputDir: scanBucketDir, IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}, "ab", FileInputNone)
	if err != nil {
		t.Fatalf("NewOutput: %v", err)
	}
	out.WriteCorrupted("alice", "k1", md5Hex([]byte("one")))
	out.WriteCorruptedMultipart("alice", "k2", md5Hex([]byte("two"))+"-2", []int64{0, 1048576})
	if err := out.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, name := range []string{corruptedObjectsName, corruptedMpName} {
		if _, err := os.Stat(filepath.Join(scanBucketDir, "alice", name)); err != nil {
			t.Errorf("the scan did not write alice/%s, the name the merge reads: %v", name, err)
		}
	}

	dir := filepath.Join(t.TempDir(), "ab")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := mergeScanRows(dir, scanBucketDir); err != nil {
		t.Fatalf("mergeScanRows: %v", err)
	}
	want := row("ab", "k1", "one") + "ab\x1fk2\x1f" + md5Hex([]byte("two")) + "-2\x1f0\x1f1048576\n"
	if got := readFile(t, filepath.Join(dir, backupListName)); got != want {
		t.Errorf("backup_list.txt = %q, want both rows the scan wrote: %q", got, want)
	}
}

// TestMergeScanRowsKeepsTheRowsAsTheyLie — the merge copies the rows in
// the order it meets them: owner directories by name, and inside a file as
// the scan wrote them, repeats included. It neither sorts nor drops a row:
// a scan that was killed and finished names a rechecked object twice, and
// both rows are backed up (by the same bytes).
func TestMergeScanRowsKeepsTheRowsAsTheyLie(t *testing.T) {
	scanBucketDir := t.TempDir()
	// amy is read before zoe whatever keys they hold; amy's keys are not in
	// order, and k1 is in both owners' files and twice in zoe's.
	amy := row("ab", "k3", "three") + row("ab", "k1", "one")
	amyMp := "ab\x1fk9\x1f0123456789abcdef0123456789abcdef-2\x1f0\x1f1048576\n"
	zoe := row("ab", "k1", "one") + row("ab", "k1", "one")
	put(t, filepath.Join(scanBucketDir, "amy", corruptedObjectsName), amy)
	put(t, filepath.Join(scanBucketDir, "amy", corruptedMpName), amyMp)
	put(t, filepath.Join(scanBucketDir, "zoe", corruptedObjectsName), zoe)
	dir := filepath.Join(t.TempDir(), "ab")
	put(t, filepath.Join(dir, runLogName), "")

	if err := mergeScanRows(dir, scanBucketDir); err != nil {
		t.Fatalf("mergeScanRows: %v", err)
	}
	if got, want := readFile(t, filepath.Join(dir, backupListName)), amy+amyMp+zoe; got != want {
		t.Errorf("backup_list.txt = %q, want the rows as they lie, in no order and with the repeats: %q", got, want)
	}
}

func TestMergeScanRowsMakesAnEmptyListWithoutRows(t *testing.T) {
	scanDir := t.TempDir()
	withEmptyOwner := filepath.Join(scanDir, "ab")
	put(t, filepath.Join(withEmptyOwner, runLogName), "")
	if err := os.Mkdir(filepath.Join(withEmptyOwner, "_unknown"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, scanBucketDir string }{
		{"only an empty owner directory", withEmptyOwner},
		{"no bucket directory", filepath.Join(scanDir, "cd")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "ab")
			put(t, filepath.Join(dir, runLogName), "")
			if err := mergeScanRows(dir, tc.scanBucketDir); err != nil {
				t.Fatalf("mergeScanRows: %v", err)
			}
			if got := readFile(t, filepath.Join(dir, backupListName)); got != "" {
				t.Errorf("backup_list.txt = %q, want an empty file", got)
			}
		})
	}
}

func TestMergeScanRowsDropsATornLastRow(t *testing.T) {
	scanBucketDir := t.TempDir()
	whole := row("ab", "k1", "one") + row("ab", "k2", "two")
	put(t, filepath.Join(scanBucketDir, "alice", corruptedObjectsName), whole+"ab\x1fk3\x1f0123")
	dir := filepath.Join(t.TempDir(), "ab")
	put(t, filepath.Join(dir, runLogName), "")

	if err := mergeScanRows(dir, scanBucketDir); err != nil {
		t.Fatalf("mergeScanRows: %v", err)
	}
	if got := readFile(t, filepath.Join(dir, backupListName)); got != whole {
		t.Errorf("backup_list.txt = %q, want only the whole rows: %q", got, whole)
	}
	log := readFile(t, filepath.Join(dir, runLogName))
	if !strings.Contains(log, "torn row") || !strings.Contains(log, "the retry") || strings.Contains(log, "recheck") {
		t.Errorf("the bucket's run.log does not say, for the retry alone, that a torn row was dropped:\n%s", log)
	}
}

// TestBackupBatchBacksUpTheRowBehindAHalfRowOfTheScan — the scan was
// stopped while it wrote a row of ab's corrupted_objects.txt and went on
// behind that half row, which is a row of its own: the row behind it is
// backed up, and the half row goes to parse_failed.
func TestBackupBatchBacksUpTheRowBehindAHalfRowOfTheScan(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	startRun(t, scanDir, "")
	half := "ab\x1fk3\x1f0123\n"
	put(t, filepath.Join(scanDir, "ab", "alice", corruptedObjectsName), abAliceRows()+half+abUnknownRows())
	for _, bkt := range []string{"ab", "cd", "ef"} {
		scanDone(t, scanDir, bkt)
	}

	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	if got, want := f.relayedOf("ab_backup"), abInBackup(); !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
	assertFileContent(t, filepath.Join(dir, "ab"), "parse_failed.txt", half)
}

func TestMergeScanRowsLeavesNoListWhenAFileCannotBeRead(t *testing.T) {
	scanBucketDir := t.TempDir()
	put(t, filepath.Join(scanBucketDir, "_unknown", corruptedObjectsName), row("ab", "k1", "one"))
	// A directory stands where alice's corrupted_objects.txt should be.
	put(t, filepath.Join(scanBucketDir, "alice", corruptedObjectsName, "in-the-way"), "")
	dir := filepath.Join(t.TempDir(), "ab")
	put(t, filepath.Join(dir, runLogName), "")

	err := mergeScanRows(dir, scanBucketDir)
	if err == nil || !strings.Contains(err.Error(), corruptedObjectsName) {
		t.Fatalf("mergeScanRows error = %v, want one naming the file that cannot be read", err)
	}
	assertFileAbsent(t, dir, backupListName)
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestScanNotFinishedReason(t *testing.T) {
	noBucketDir := filepath.Join(t.TempDir(), "ab")
	noCheckpoint := t.TempDir()
	listing := t.TempDir()
	put(t, filepath.Join(listing, listCheckpointName), "discovered\x1fab/\n")
	failed := t.TempDir()
	put(t, filepath.Join(failed, listCheckpointName), "")
	put(t, filepath.Join(failed, checkFailedName), failedRow("ab", "k1", "one"))
	mpFailed := t.TempDir()
	put(t, filepath.Join(mpFailed, listCheckpointName), "")
	put(t, filepath.Join(mpFailed, mpCheckFailedName), "ab\x1fk1\x1f0123456789abcdef0123456789abcdef-2\x1f_unknown\x1f0\x1f1048576\n")
	rechecking := t.TempDir()
	put(t, filepath.Join(rechecking, listCheckpointName), "")
	put(t, filepath.Join(rechecking, checkListName), row("ab", "k1", "one")+row("ab", "k2", "two"))
	put(t, filepath.Join(rechecking, checkCheckpointName), "1\n")
	// Nothing is done here but the listing: the reason names the listing first.
	allUndone := t.TempDir()
	put(t, filepath.Join(allUndone, checkFailedName), failedRow("ab", "k1", "one"))
	put(t, filepath.Join(allUndone, checkListName), row("ab", "k1", "one"))
	put(t, filepath.Join(allUndone, checkCheckpointName), "0\n")
	done := t.TempDir()
	put(t, filepath.Join(done, listCheckpointName), "")

	for _, tc := range []struct{ name, dir, want string }{
		{"no bucket directory", noBucketDir, "no results of a scan in " + noBucketDir},
		{"no checkpoint", noCheckpoint, "the listing of its scan is not done"},
		{"checkpoint not empty", listing, "the listing of its scan is not done"},
		{"a failed check not rechecked", failed, "objects whose check failed are not rechecked"},
		{"a failed multipart check not rechecked", mpFailed, "objects whose check failed are not rechecked"},
		{"a recheck in progress", rechecking, "a recheck of its scan is in progress"},
		{"nothing done, the listing named first", allUndone, "the listing of its scan is not done"},
		{"finished", done, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := scanNotFinishedReason(tc.dir); got != tc.want {
				t.Errorf("scanNotFinishedReason = %q, want %q", got, tc.want)
			}
		})
	}
}

// batchBackupS3 serves the source buckets of a backup run and their backup
// buckets: the ?location= probe, HEAD of a bucket and of an object, ranged
// GET, and PUT into a backup bucket (the list archive and a regular relay).
// Multipart uploads are not served: these tests use regular objects only.
// It records the access key of each request per bucket, what was put into
// each backup bucket, the list archives, and the GETs of each object. The
// GET of one chosen object can be held (see hold).
type batchBackupS3 struct {
	*httptest.Server
	mu        sync.Mutex
	objects   map[string]map[string]string // source bucket → key → content
	backups   map[string]bool              // the backup buckets
	refuse    map[string]bool              // the HEAD of the bucket answers 404
	failHEAD  map[string]bool              // the HEAD of the bucket answers 500
	refusePut map[string]bool              // a write into the backup bucket answers 403
	// absent is a backup bucket that is not there: its HEAD and a write
	// into it answer 404, until the bucket is created. refuseCreate makes
	// creating the bucket answer 403; created holds the buckets created, in
	// order.
	absent       map[string]bool
	refuseCreate map[string]bool
	created      []string
	missing      map[string]bool              // "<bucket>/<key>": the object is not there
	aks          map[string][]string          // bucket → the access key of each request
	relayed      map[string]map[string]string // backup bucket → the objects relayed into it, key → content
	listPuts     map[string][]string          // backup bucket → the archive keys
	downloads    map[string]int               // "<bucket>/<key>" → GETs
	aclPuts      map[string]string            // "<bucket>/<key>" → the body of its PUT ?acl
	stored       storedObjects                // what the uploads into the backup buckets carried; answers their read-back
	requests     int                          // every request but the ?location= probe
	// held is the "<bucket>/<key>" whose GET waits for endHold; holding is
	// true while it does.
	held    string
	unblock chan struct{}
	holding bool
}

func newBatchBackupS3(t *testing.T, objects map[string]map[string]string, backups []string) *batchBackupS3 {
	t.Helper()
	f := &batchBackupS3{
		objects: objects, backups: map[string]bool{}, refuse: map[string]bool{}, failHEAD: map[string]bool{},
		refusePut: map[string]bool{}, missing: map[string]bool{}, aks: map[string][]string{},
		absent: map[string]bool{}, refuseCreate: map[string]bool{},
		relayed: map[string]map[string]string{}, listPuts: map[string][]string{}, downloads: map[string]int{},
		aclPuts: map[string]string{},
		stored:  newStoredObjects(),
		unblock: make(chan struct{}),
	}
	for _, b := range backups {
		f.backups[b] = true
	}
	f.Server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.Close)
	return f
}

// newBackupS3 is newBatchBackupS3 with ab_backup, cd_backup and ef_backup as
// the backup buckets.
func newBackupS3(t *testing.T, objects map[string]map[string]string) *batchBackupS3 {
	t.Helper()
	return newBatchBackupS3(t, objects, []string{"ab_backup", "cd_backup", "ef_backup"})
}

func (f *batchBackupS3) handle(w http.ResponseWriter, r *http.Request) {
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
	// such a request is not a download and is never held.
	sub := subresourceRequest(r)
	f.mu.Lock()
	f.requests++
	if ak := signedWith(r); ak != "" {
		f.aks[bucket] = append(f.aks[bucket], ak)
	}
	held := r.Method == "GET" && !sub && f.held != "" && f.held == bucket+"/"+key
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

	f.mu.Lock()
	defer f.mu.Unlock()
	if key != "" && f.backups[bucket] && f.stored.answer(w, r, bucket+"/"+key) {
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
	case r.Method == "PUT" && key == "":
		// Creating the bucket.
		if f.refuseCreate[bucket] {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>no bucket</Message></Error>`)
			return
		}
		delete(f.absent, bucket)
		f.created = append(f.created, bucket)
		w.WriteHeader(http.StatusOK)
	case f.backups[bucket] && r.Method == "PUT":
		if f.absent[bucket] {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `<Error><Code>NoSuchBucket</Code><Message>no such bucket</Message></Error>`)
			return
		}
		if f.refusePut[bucket] {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>no write</Message></Error>`)
			return
		}
		content := string(decodePutBody(r, body))
		if strings.HasPrefix(key, ".backup_lists/") {
			f.listPuts[bucket] = append(f.listPuts[bucket], key)
		} else {
			if f.relayed[bucket] == nil {
				f.relayed[bucket] = map[string]string{}
			}
			f.relayed[bucket][key] = content
		}
		f.stored.upload(bucket+"/"+key, r.Header)
		w.Header().Set("ETag", `"`+md5Hex([]byte(content))+`"`)
		w.WriteHeader(http.StatusOK)
	case key == "":
		// The HEAD of the bucket: the startup check's request.
		switch {
		case f.absent[bucket], f.refuse[bucket]:
			w.WriteHeader(http.StatusNotFound)
		case f.failHEAD[bucket]:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusOK)
		}
	default:
		content, ok := f.objects[bucket][key]
		if !ok || f.missing[bucket+"/"+key] {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"`+md5Hex([]byte(content))+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(content)))
		if r.Method == "HEAD" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method != "GET" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.downloads[bucket+"/"+key]++
		if rng := r.Header.Get("Range"); rng != "" {
			start, end, err := parseRange(rng, len(content))
			if err != nil {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			content = content[start : end+1]
			w.Header().Set("Content-Length", strconv.Itoa(len(content)))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(f.objects[bucket][key])))
			w.WriteHeader(http.StatusPartialContent)
			io.WriteString(w, content)
			return
		}
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, content)
	}
}

func (f *batchBackupS3) host() string { return strings.TrimPrefix(f.URL, "http://") }

func (f *batchBackupS3) keysOf(bucket string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.aks[bucket]...)
}

// downloadsOf returns how many times the object key of the source bucket
// bucket was downloaded.
func (f *batchBackupS3) downloadsOf(bucket, key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.downloads[bucket+"/"+key]
}

// holdingNow reports whether a held request is waiting right now.
func (f *batchBackupS3) holdingNow() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

// createdBuckets returns the buckets created so far, in order.
func (f *batchBackupS3) createdBuckets() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.created...)
}

func (f *batchBackupS3) relayedOf(bucket string) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	relayed := map[string]string{}
	for k, v := range f.relayed[bucket] {
		relayed[k] = v
	}
	return relayed
}

// alreadyBackedUp makes the fake hold content as the object key of the
// backup bucket: what an execution before the test's left there.
func (f *batchBackupS3) alreadyBackedUp(backupBucket, key, content string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.relayed[backupBucket] == nil {
		f.relayed[backupBucket] = map[string]string{}
	}
	f.relayed[backupBucket][key] = content
}

func (f *batchBackupS3) listArchivesOf(bucket string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.listPuts[bucket]...)
}

func (f *batchBackupS3) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

// hold makes the GET of the object key of the source bucket bucket wait
// until endHold.
func (f *batchBackupS3) hold(bucket, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held = bucket + "/" + key
}

// endHold lets a held GET go, and the object's later GETs are not held. A
// second call does nothing, so a test can register it as a cleanup.
func (f *batchBackupS3) endHold() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held = ""
	select {
	case <-f.unblock:
	default:
		close(f.unblock)
	}
}

func (f *batchBackupS3) isHolding() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holding
}

// backupBatchConfig is a Config over the accounts of twoAccounts() (ab and
// cd under A1, ef under A2), ab_backup/cd_backup/ef_backup as the backup
// buckets, whose backup run goes into dir.
func backupBatchConfig(f *batchBackupS3, dir string) *Config {
	return &Config{
		Endpoints: []string{f.host()}, Scheme: "http", Accounts: twoAccounts(),
		BackupOutputDir: dir, ListConcurrency: 2, CheckConcurrency: 2,
		BackupBuckets: map[string]string{"ab": "ab_backup", "cd": "cd_backup", "ef": "ef_backup"},
	}
}

// backupBody is the content of the object key of the source bucket bucket.
func backupBody(bucket, key string) string { return bucket + " body " + key }

// threeBackupBuckets are the source objects of the backup tests: ab has k1,
// k2 and k3, cd none, ef k1 and k2.
func threeBackupBuckets() map[string]map[string]string {
	return map[string]map[string]string{
		"ab": {"k1": backupBody("ab", "k1"), "k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3")},
		"cd": {},
		"ef": {"k1": backupBody("ef", "k1"), "k2": backupBody("ef", "k2")},
	}
}

// The rows of the scan the backup tests read: ab's k1 and k2 are alice's,
// its k3 has no owner, ef's k1 and k2 are bob's.
func abAliceRows() string {
	return row("ab", "k1", backupBody("ab", "k1")) + row("ab", "k2", backupBody("ab", "k2"))
}

func abUnknownRows() string { return row("ab", "k3", backupBody("ab", "k3")) }

// abRows is ab's list: _unknown is read before alice.
func abRows() string { return abUnknownRows() + abAliceRows() }

func efRows() string {
	return row("ef", "k1", backupBody("ef", "k1")) + row("ef", "k2", backupBody("ef", "k2"))
}

// scannedRun makes scanDir the directory of a scan run that is finished and
// found ab's k3 (no owner), ab's k1 and k2 (alice's) and ef's k1 and k2
// (bob's) corrupted.
func scannedRun(t *testing.T, scanDir string) {
	t.Helper()
	startRun(t, scanDir, "")
	scanRows(t, scanDir, "ab", "_unknown", abUnknownRows())
	scanRows(t, scanDir, "ab", "alice", abAliceRows())
	scanRows(t, scanDir, "ef", "bob", efRows())
	for _, bkt := range []string{"ab", "cd", "ef"} {
		scanDone(t, scanDir, bkt)
	}
}

// scanRows puts rows into the scan run's directory the way the scan wrote
// them: under <scanDir>/<bucket>/<owner>/corrupted_objects.txt.
func scanRows(t *testing.T, scanDir, bucket, owner string, rows string) {
	t.Helper()
	put(t, filepath.Join(scanDir, bucket, owner, corruptedObjectsName), rows)
}

// scanDone marks the bucket's listing as finished with an empty
// list_checkpoint.txt.
func scanDone(t *testing.T, scanDir, bucket string) {
	t.Helper()
	put(t, filepath.Join(scanDir, bucket, listCheckpointName), "")
}

// startBackupBatchRun starts a backup run and returns the text of the run's
// run.log and its error.
func startBackupBatchRun(t *testing.T, cfg *Config, onlyBucket, backupDir string) (string, error) {
	t.Helper()
	err := startBackupBatch(cfg, onlyBucket, backupDir, "", io.Discard, io.Discard)
	return readFile(t, filepath.Join(cfg.BackupOutputDir, runLogName)), err
}

// runLogText returns the lines of the run.log in dir, each without the time
// in front of it.
func runLogText(t *testing.T, dir string) []string {
	t.Helper()
	var lines []string
	for _, line := range strings.Split(readFile(t, filepath.Join(dir, runLogName)), "\n") {
		if line != "" {
			lines = append(lines, line[len(logTimeFormat)+1:])
		}
	}
	return lines
}

// scanNotFinishedNote is the line of the run's log for a bucket whose scan
// was not finished when its list was read.
func scanNotFinishedNote(bucket, reason, scanDir string) string {
	return "bucket=" + bucket + " scan not finished: " + reason +
		"; the rows read are those the scan had written so far — back the bucket up again with -bkt " + bucket +
		" -backup-dir " + scanDir + " once its scan is finished"
}

func TestBackupBatchBacksUpEveryBucketFromTheScanRun(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	for bkt, want := range map[string]string{"ab": abRows(), "cd": "", "ef": efRows()} {
		if got := readFile(t, filepath.Join(dir, bkt, backupListName)); got != want {
			t.Errorf("%s/backup_list.txt = %q, want %q", bkt, got, want)
		}
	}
	for bkt, want := range map[string]map[string]string{
		"ab_backup": {"k1": backupBody("ab", "k1"), "k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3")},
		"cd_backup": {},
		"ef_backup": {"k1": backupBody("ef", "k1"), "k2": backupBody("ef", "k2")},
	} {
		if got := f.relayedOf(bkt); !maps.Equal(got, want) {
			t.Errorf("the objects in %s = %v, want %v", bkt, got, want)
		}
	}
	// Each bucket is read, and its backup bucket written, with the keys of
	// its own account. cd has nothing to back up, so it is not asked at all.
	for bkt, want := range map[string]string{"ab": "A1", "ab_backup": "A1", "ef": "A2", "ef_backup": "A2"} {
		keys := f.keysOf(bkt)
		if len(keys) == 0 {
			t.Errorf("%s: no request reached the fake", bkt)
			continue
		}
		for _, ak := range keys {
			if ak != want {
				t.Errorf("%s was asked with key %q, want %q (all of its keys: %v)", bkt, ak, want, keys)
			}
		}
	}
	for _, bkt := range []string{"cd", "cd_backup"} {
		if keys := f.keysOf(bkt); len(keys) != 0 {
			t.Errorf("%s was asked %d requests; cd's list is empty and needs no backup", bkt, len(keys))
		}
	}
	// Each list is archived in the bucket's own backup bucket.
	for bkt, want := range map[string]int{"ab_backup": 1, "cd_backup": 0, "ef_backup": 1} {
		archives := f.listArchivesOf(bkt)
		if len(archives) != want {
			t.Errorf("%s holds %d list archives (%v), want %d", bkt, len(archives), archives, want)
		}
		for _, key := range archives {
			if !strings.HasPrefix(key, ".backup_lists/backup_list_") {
				t.Errorf("the list archive in %s is %q, want a key under .backup_lists/ named backup_list_", bkt, key)
			}
		}
	}
}

func TestBackupBatchBuildsEveryListBeforeItBacksUpTheFirstBucket(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	f.hold("ab", "k1")
	t.Cleanup(f.endHold)
	done := make(chan error, 1)
	go func() {
		done <- startBackupBatch(backupBatchConfig(f, dir), "", scanDir, "", io.Discard, io.Discard)
	}()
	eventually(t, 10*time.Second, "the backup of ab to reach the GET of k1", f.isHolding)
	for bkt, want := range map[string]string{"ab": abRows(), "cd": "", "ef": efRows()} {
		if got := readFile(t, filepath.Join(dir, bkt, backupListName)); got != want {
			t.Errorf("while ab is backed up, %s/backup_list.txt = %q, want %q", bkt, got, want)
		}
	}
	log := readFile(t, filepath.Join(dir, runLogName))
	if !strings.Contains(log, " bucket=ab start\n") || strings.Contains(log, "bucket=cd start") {
		t.Errorf("while ab is backed up, the run's log should be at bucket=ab start and no further:\n%s", log)
	}
	f.endHold()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("startBackupBatch: %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the backup run did not end within 60 s of the held GET being let go")
	}
}

func TestBackupBatchWritesTheRunLog(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	log, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	if err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	const abLine = "bucket=ab backup ok read=3 backup_ok=3 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec="
	const cdLine = "bucket=cd backup ok read=0 backup_ok=0 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=0.00"
	const efLine = "bucket=ef backup ok read=2 backup_ok=2 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec="
	want := []string{
		"=== backup accounts ===",
		"account=0 ak=A1 sk=*** buckets=[ab, cd]",
		"account=1 ak=A2 sk=*** buckets=[ef]",
		"run=new dir=" + dir + " scan_dir=" + scanDir,
		"bucket=ab start",
		abLine,
		"bucket=cd start",
		cdLine,
		"bucket=ef start",
		efLine,
		"=== batch summary ===",
		"account=0 ak=A1 sk=*** buckets=[ab, cd]",
		abLine,
		cdLine,
		"account=1 ak=A2 sk=*** buckets=[ef]",
		efLine,
		"buckets=3 ok=3 not_ok=0 scan_unfinished=0",
	}
	lines := runLogText(t, dir)
	for i, w := range want {
		if i >= len(lines) {
			t.Errorf("the run's log has %d lines; line %d is missing: %s", len(lines), i+1, w)
			break
		}
		if lines[i] != w && !(strings.HasSuffix(w, "total_sec=") && strings.HasPrefix(lines[i], w)) {
			t.Errorf("line %d of the run's log is %q, want %q", i+1, lines[i], w)
		}
	}
	if len(lines) > len(want) {
		t.Errorf("the run's log has more lines than wanted; these are extra: %q", lines[len(want):])
	}
	if strings.Contains(log, "[progress]") {
		t.Errorf("a progress line is in the run's log:\n%s", log)
	}
}

func TestBackupBatchBucketDirectoryHoldsWhatASingleBucketBackupWrites(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	ab := filepath.Join(dir, "ab")
	blog := readFile(t, filepath.Join(ab, runLogName))
	if !strings.Contains(blog, "=== config ===") || !strings.Contains(blog, "=== summary ===") {
		t.Errorf("the bucket's run.log has no config or no summary:\n%s", blog)
	}
	// The config is the one of a backup of that bucket alone that goes on from this directory.
	if !strings.Contains(blog, "    resume_backup: "+ab+"\n") || !strings.Contains(blog, "    resume_check: (none)\n") ||
		!strings.Contains(blog, "    backup_bucket: ab_backup\n") || !strings.Contains(blog, "    ak: A1\n") {
		t.Errorf("the bucket's config does not name the directory as what it goes on from, with the bucket's backup bucket and keys:\n%s", blog)
	}
	if got := readFile(t, filepath.Join(ab, backupListName)); got != abRows() {
		t.Errorf("ab/backup_list.txt = %q, want %q", got, abRows())
	}
	if got := readFile(t, filepath.Join(ab, backupCheckpointName)); got != "3\n" {
		t.Errorf("ab/backup_checkpoint.txt = %q, want \"3\\n\": every row is done", got)
	}
	assertFileContentUnordered(t, ab, "backup_ok.txt", abRows())
	assertFileAbsent(t, ab, backupListName+".tmp")
}

func TestBackupBatchOnlyBucket(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	log, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "ef", scanDir)
	if err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "ab")); !os.IsNotExist(statErr) {
		t.Errorf("ab has a directory in the run's directory although only ef was named (stat error: %v)", statErr)
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("ab was asked %d requests although only ef was named", len(keys))
	}
	if strings.Contains(log, "bucket=ab") {
		t.Errorf("the run's log names ab although only ef was named:\n%s", log)
	}
	if lines := runLogText(t, dir); lines[len(lines)-1] != "buckets=1 ok=1 not_ok=0 scan_unfinished=0" {
		t.Errorf("the last line of the run's log is %q, want buckets=1 ok=1 not_ok=0 scan_unfinished=0", lines[len(lines)-1])
	}
}

func TestBackupBatchNotesABucketWhoseScanIsNotFinished(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	startRun(t, scanDir, "")
	scanRows(t, scanDir, "ab", "_unknown", abUnknownRows())
	scanRows(t, scanDir, "ab", "alice", abAliceRows())
	scanRows(t, scanDir, "ef", "bob", efRows())
	scanDone(t, scanDir, "cd")
	scanDone(t, scanDir, "ef")
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	if err != nil {
		t.Fatalf("startBackupBatch: %v; a bucket whose scan is not finished is backed up all the same", err)
	}
	note := scanNotFinishedNote("ab", "the listing of its scan is not done", scanDir)
	lines := runLogText(t, dir)
	started, summary := slices.Index(lines, "bucket=ab start"), slices.Index(lines, "=== batch summary ===")
	if started < 0 || summary < started {
		t.Fatalf("the run's log has no bucket=ab start before its summary:\n%s", strings.Join(lines, "\n"))
	}
	noteAt, runLine := slices.Index(lines, note), slices.Index(lines, "run=new dir="+dir+" scan_dir="+scanDir)
	if !(0 <= runLine && runLine < noteAt && noteAt < started) {
		t.Errorf("the note on ab's scan does not come between the run=new line and the first bucket=ab start:\n%s", strings.Join(lines, "\n"))
	}
	for _, line := range lines[started:summary] {
		if strings.Contains(line, "scan not finished") {
			t.Errorf("the note is repeated between bucket=ab start and the summary: %q", line)
		}
	}
	inSummary := lines[summary:]
	abLine := slices.IndexFunc(inSummary, func(line string) bool {
		return strings.HasPrefix(line, "bucket=ab backup ok read=3 backup_ok=3 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=")
	})
	if abLine < 1 || inSummary[abLine-1] != note {
		t.Errorf("the summary does not have the note in front of ab's result line:\n%s", strings.Join(inSummary, "\n"))
	}
	if last := lines[len(lines)-1]; last != "buckets=3 ok=3 not_ok=0 scan_unfinished=1" {
		t.Errorf("the last line is %q, want buckets=3 ok=3 not_ok=0 scan_unfinished=1", last)
	}
	blog := readFile(t, filepath.Join(dir, "ab", runLogName))
	if !strings.Contains(blog, "not finished") || !strings.Contains(blog, "-bkt ab -backup-dir "+scanDir) {
		t.Errorf("the bucket's own run.log does not say that its scan is not finished and how to back it up again:\n%s", blog)
	}
	if got, want := f.relayedOf("ab_backup"), map[string]string{
		"k1": backupBody("ab", "k1"), "k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3"),
	}; !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
}

func TestBackupBatchReportsABucketWithoutABackupBucket(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, dir)
	cfg.BackupBuckets = map[string]string{"ab": "ab_backup"}
	_, err := startBackupBatchRun(t, cfg, "", scanDir)
	want := "1 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir
	if err == nil || err.Error() != want {
		t.Fatalf("startBackupBatch error = %v, want %q", err, want)
	}
	lines := runLogText(t, dir)
	if !slices.Contains(lines, "bucket=ef not_backed_up err=backup_buckets has no backup bucket for bucket ef, which has 2 rows to back up") {
		t.Errorf("the run's log does not report ef as not backed up, with the reason:\n%s", strings.Join(lines, "\n"))
	}
	if !slices.Contains(lines, "bucket=cd backup ok read=0 backup_ok=0 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=0.00") {
		t.Errorf("cd, whose list is empty, is not ok with zeros although it has no backup bucket either:\n%s", strings.Join(lines, "\n"))
	}
	if got := readFile(t, filepath.Join(dir, "ef", backupListName)); got != efRows() {
		t.Errorf("ef/backup_list.txt = %q, want its rows kept for a later execution: %q", got, efRows())
	}
	if keys := f.keysOf("ef"); len(keys) != 0 {
		t.Errorf("ef was asked %d requests although it has no backup bucket", len(keys))
	}
}

// TestBackupBatchCreatesABackingBucketThatIsNotThere — with
// create_backup_bucket on, a backup bucket that is not there is created
// before the run does anything else, and the backup goes on into it.
func TestBackupBatchCreatesABackingBucketThatIsNotThere(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.absent["ab_backup"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, dir)
	cfg.CreateBackupBucket = true

	if _, err := startBackupBatchRun(t, cfg, "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	if got := f.createdBuckets(); !slices.Equal(got, []string{"ab_backup"}) {
		t.Errorf("the buckets created = %v, want only ab_backup", got)
	}
	if got, want := f.relayedOf("ab_backup"), abInBackup(); !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)),
		"bucket=ab backup bucket ab_backup was not there and was created", "bucket=ab start")
}

// TestBackupBatchLeavesABackingBucketThatIsNotThereAlone — by default a
// backup bucket that is not there is not created: the bucket is reported
// as not backed up, as before.
func TestBackupBatchLeavesABackingBucketThatIsNotThereAlone(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.absent["ab_backup"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err == nil {
		t.Fatal("startBackupBatch returned no error although ab_backup is not there")
	}
	if got := f.createdBuckets(); len(got) != 0 {
		t.Errorf("the buckets created = %v, want none: the switch is off", got)
	}
	if line := logLine(t, dir, "bucket=ab not_backed_up"); !strings.Contains(line, "404") {
		t.Errorf("ab is not reported as refused by a bucket that is not there:\n%s", line)
	}
	if got := f.relayedOf("ab_backup"); len(got) != 0 {
		t.Errorf("the objects in ab_backup = %v, want none", got)
	}
}

// TestBackupBatchStopsWhenABackingBucketCannotBeCreated — the storage
// refuses to create the bucket: the run stops before it writes anything,
// and its log names the bucket it stopped on.
func TestBackupBatchStopsWhenABackingBucketCannotBeCreated(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.absent["ab_backup"] = true
	f.refuseCreate["ab_backup"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, dir)
	cfg.CreateBackupBucket = true

	_, err := startBackupBatchRun(t, cfg, "", scanDir)
	if err == nil || !strings.Contains(err.Error(), "ab_backup") || !strings.Contains(err.Error(), "403") {
		t.Fatalf("startBackupBatch error = %v, want one naming ab_backup and the refusal", err)
	}
	if line := logLine(t, dir, "bucket=ab stopped err="); !strings.Contains(line, "ab_backup") {
		t.Errorf("the run's log does not say that the run stopped on ab's backup bucket:\n%s", line)
	}
	assertFileAbsent(t, filepath.Join(dir, "ab"), backupListName)
	for _, backup := range []string{"ab_backup", "cd_backup", "ef_backup"} {
		if got := f.relayedOf(backup); len(got) != 0 {
			t.Errorf("the objects in %s = %v, want none: nothing was backed up", backup, got)
		}
	}
}

// TestResumeBackupCreatesABackingBucketThatIsNotThere — a backup that is
// resumed creates a backup bucket that is not there too, before it goes on.
func TestResumeBackupCreatesABackingBucketThatIsNotThere(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	f.alreadyBackedUp("ab_backup", "k1", backupBody("ab", "k1"))
	cdAndEfDone(t, dir)
	f.absent["ab_backup"] = true
	cfg := backupBatchConfig(f, dir)
	cfg.CreateBackupBucket = true

	if err := finishBackupRun(t, cfg, dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	if got := f.createdBuckets(); !slices.Equal(got, []string{"ab_backup"}) {
		t.Errorf("the buckets created = %v, want only ab_backup", got)
	}
	if got, want := f.relayedOf("ab_backup"), abInBackup(); !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
}

// TestBackupBatchCreatesNoBucketForABucketWithoutOne — a bucket that has
// no entry in backup_buckets is reported as before; no bucket is made up
// for it.
func TestBackupBatchCreatesNoBucketForABucketWithoutOne(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	// Neither cd's nor ef's would-be backup bucket is there; neither bucket
	// has one in backup_buckets.
	f.absent["cd_backup"] = true
	f.absent["ef_backup"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, dir)
	cfg.BackupBuckets = map[string]string{"ab": "ab_backup"}
	cfg.CreateBackupBucket = true

	if _, err := startBackupBatchRun(t, cfg, "", scanDir); err == nil {
		t.Fatal("startBackupBatch returned no error although ef has no backup bucket")
	}
	if got := f.createdBuckets(); len(got) != 0 {
		t.Errorf("the buckets created = %v, want none: ab_backup is there and the others have no entry", got)
	}
	if line := logLine(t, dir, "bucket=ef not_backed_up"); !strings.Contains(line, "backup_buckets has no backup bucket for bucket ef") {
		t.Errorf("ef is not reported as a bucket without a backup bucket:\n%s", line)
	}
}

// TestBackupBatchStopsWhenAnEndpointIsDownAtTheStart — the first bucket an
// execution works on asks every endpoint: one that does not answer stops
// the run although the others answer.
func TestBackupBatchStopsWhenAnEndpointIsDownAtTheStart(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, dir)
	cfg.Endpoints = []string{f.host(), "127.0.0.1:1"}
	_, err := startBackupBatchRun(t, cfg, "", scanDir)
	if err == nil || !strings.Contains(err.Error(), "preflight: endpoint 127.0.0.1:1 failed") {
		t.Fatalf("startBackupBatch error = %v, want the endpoint that does not answer to stop the run", err)
	}
	if line := logLine(t, dir, "bucket=ab stopped err="); !strings.Contains(line, "preflight: endpoint 127.0.0.1:1 failed") {
		t.Errorf("the run's log does not say that the run stopped on the endpoint that does not answer:\n%s", line)
	}
	if got := f.relayedOf("ab_backup"); len(got) != 0 {
		t.Errorf("the objects in ab_backup = %v, want none", got)
	}
}

// TestBackupBatchGoesOnWhenAnEndpointStopsAnsweringLater — once the first
// bucket is behind it, the run goes on when an endpoint stops answering:
// the bucket says so in its own log and is backed up through the other
// endpoints.
func TestBackupBatchGoesOnWhenAnEndpointStopsAnsweringLater(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	second := secondAddress(t, f.Config.Handler)
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, dir)
	// One backup worker, on the first address.
	cfg.Endpoints = []string{f.host(), addressOf(second)}
	cfg.CheckConcurrency = 1
	// The second address stops answering while ab is backed up.
	f.hold("ab", "k1")
	done := make(chan error, 1)
	go func() {
		done <- startBackupBatch(cfg, "", scanDir, "", io.Discard, io.Discard)
	}()
	waitHeld(t, f.holdingNow)
	second.Close()
	close(f.unblock)
	if err := <-done; err != nil {
		t.Fatalf("startBackupBatch: %v; the run was to go on through the endpoint that still answers", err)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=cd backup ok", "bucket=ef backup ok")
	// cd's list is empty, so it is done without a request; ef is the bucket
	// whose check meets the address that stopped answering.
	abLog, efLog := readFile(t, filepath.Join(dir, "ab", runLogName)), readFile(t, filepath.Join(dir, "ef", runLogName))
	if strings.Contains(abLog, "preflight: endpoint") || !strings.Contains(efLog, "preflight: endpoint "+addressOf(second)+" failed") {
		t.Errorf("the note about the address that stopped answering does not belong to ef alone:\nab's run.log:\n%s\nef's run.log:\n%s", abLog, efLog)
	}
	if got, want := f.relayedOf("ef_backup"), map[string]string{"k1": backupBody("ef", "k1"), "k2": backupBody("ef", "k2")}; !maps.Equal(got, want) {
		t.Errorf("the objects in ef_backup = %v, want all of ef's: %v", got, want)
	}
}

// cdAndEfObjects are three source buckets of which cd and ef hold two
// objects each.
func cdAndEfObjects() map[string]map[string]string {
	return map[string]map[string]string{
		"ab": {"k1": backupBody("ab", "k1")}, "cd": {"k1": backupBody("cd", "k1"), "k2": backupBody("cd", "k2")}, "ef": {"k1": backupBody("ef", "k1"), "k2": backupBody("ef", "k2")},
	}
}

// abDoneCdAndEfToBackUp makes dir the directory of a backup run in which ab
// is done and cd and ef are still to be backed up.
func abDoneCdAndEfToBackUp(t *testing.T, dir string) {
	t.Helper()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	backupDone(t, dir, "ab", abRow("k1"))
	for _, bkt := range []string{"cd", "ef"} {
		put(t, filepath.Join(dir, bkt, backupListName), row(bkt, "k1", backupBody(bkt, "k1"))+"\n"+row(bkt, "k2", backupBody(bkt, "k2"))+"\n")
	}
}

// TestResumeBackupIsStrictForTheFirstBucketItWorksOn — a bucket that is
// skipped is not the first one: the first bucket the execution works on
// asks every endpoint, and an endpoint that does not answer stops the run.
func TestResumeBackupIsStrictForTheFirstBucketItWorksOn(t *testing.T) {
	f := newBackupS3(t, cdAndEfObjects())
	dir := t.TempDir()
	abDoneCdAndEfToBackUp(t, dir)
	cfg := backupBatchConfig(f, dir)
	cfg.Endpoints = []string{f.host(), "127.0.0.1:1"}
	err := finishBackupRun(t, cfg, dir)
	if err == nil || !strings.Contains(err.Error(), "preflight: endpoint 127.0.0.1:1 failed") {
		t.Fatalf("finishBackupBatch error = %v, want the endpoint that does not answer to stop the run", err)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=ab skipped", "bucket=cd stopped err=preflight: endpoint 127.0.0.1:1 failed")
}

// TestResumeBackupGoesOnWhenAnEndpointStopsAnsweringLater — the same as
// for a new run: after the first bucket it works on, a resumed run goes on
// when an endpoint stops answering.
func TestResumeBackupGoesOnWhenAnEndpointStopsAnsweringLater(t *testing.T) {
	f := newBackupS3(t, cdAndEfObjects())
	second := secondAddress(t, f.Config.Handler)
	dir := t.TempDir()
	abDoneCdAndEfToBackUp(t, dir)
	cfg := backupBatchConfig(f, dir)
	cfg.Endpoints = []string{f.host(), addressOf(second)}
	cfg.CheckConcurrency = 1
	f.hold("cd", "k1")
	done := make(chan error, 1)
	go func() { done <- finishBackupRun(t, cfg, dir) }()
	waitHeld(t, f.holdingNow)
	second.Close()
	close(f.unblock)
	if err := <-done; err != nil {
		t.Fatalf("finishBackupBatch: %v; the run was to go on through the endpoint that still answers", err)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=ab skipped", "bucket=cd backup ok")
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=cd backup ok", "bucket=ef backup ok")
	cdLog, efLog := readFile(t, filepath.Join(dir, "cd", runLogName)), readFile(t, filepath.Join(dir, "ef", runLogName))
	if strings.Contains(cdLog, "preflight: endpoint") || !strings.Contains(efLog, "preflight: endpoint "+addressOf(second)+" failed") {
		t.Errorf("the note about the address that stopped answering does not belong to ef alone:\ncd's run.log:\n%s\nef's run.log:\n%s", cdLog, efLog)
	}
}

func TestBackupBatchGoesOnPastABucketTheStorageRefuses(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	// The startup check of ab gets a 404 and that of ef a 500. cd's list is
	// empty, so nothing asks the storage about cd at all.
	f.refuse["ab"] = true
	f.failHEAD["ef"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	want := "2 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir
	if err == nil || err.Error() != want {
		t.Fatalf("startBackupBatch error = %v, want %q", err, want)
	}
	lines := runLogText(t, dir)
	for _, prefix := range []string{"bucket=ab not_backed_up err=", "bucket=ef not_backed_up err="} {
		if !slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, prefix) }) {
			t.Errorf("the run's log has no line starting with %q:\n%s", prefix, strings.Join(lines, "\n"))
		}
	}
	if !slices.ContainsFunc(lines, func(line string) bool {
		return strings.HasPrefix(line, "bucket=cd backup ok read=0 backup_ok=0 ")
	}) {
		t.Errorf("cd is not ok between the two refused buckets:\n%s", strings.Join(lines, "\n"))
	}
	if last := lines[len(lines)-1]; last != "buckets=3 ok=1 not_ok=2 scan_unfinished=0" {
		t.Errorf("the last line is %q, want buckets=3 ok=1 not_ok=2 scan_unfinished=0", last)
	}
	// The refused bucket's list stays: the next execution goes on from it.
	if got := readFile(t, filepath.Join(dir, "ab", backupListName)); got != abRows() {
		t.Errorf("ab/backup_list.txt = %q, want the merged rows kept: %q", got, abRows())
	}
}

func TestBackupBatchReportsABucketWhoseBackupBucketRefusesWrites(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.refusePut["ab_backup"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	want := "1 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir
	if err == nil || err.Error() != want {
		t.Fatalf("startBackupBatch error = %v, want %q", err, want)
	}
	lines := runLogText(t, dir)
	i := slices.IndexFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab not_backed_up err=") })
	if i < 0 || !strings.Contains(lines[i], "upload backup list to ab_backup/") {
		t.Errorf("the run's log does not report ab as not backed up because of the list archive:\n%s", strings.Join(lines, "\n"))
	}
	if got := f.relayedOf("ab_backup"); len(got) != 0 {
		t.Errorf("ab_backup holds %v although it refuses writes", got)
	}
	if failed, statErr := os.ReadFile(filepath.Join(dir, "ab", "backup_failed.txt")); statErr != nil && !os.IsNotExist(statErr) {
		t.Fatal(statErr)
	} else if len(failed) != 0 {
		t.Errorf("ab/backup_failed.txt = %q, want no file or an empty one: nothing was tried on an object", failed)
	}
	if !slices.ContainsFunc(lines, func(line string) bool {
		return strings.HasPrefix(line, "bucket=ef backup ok read=2 backup_ok=2 backup_failed=0 ")
	}) {
		t.Errorf("ef is not ok after the bucket whose backup bucket refused writes:\n%s", strings.Join(lines, "\n"))
	}
}

func TestBackupBatchReportsABucketWithARowThatFailed(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.missing["ab/k2"] = true
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	want := "1 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir
	if err == nil || err.Error() != want {
		t.Fatalf("startBackupBatch error = %v, want %q", err, want)
	}
	lines := runLogText(t, dir)
	if !slices.ContainsFunc(lines, func(line string) bool {
		return strings.HasPrefix(line, "bucket=ab backup failed read=3 backup_ok=2 backup_failed=1 backup_mismatch=0 parse_failed=0 total_sec=")
	}) {
		t.Errorf("ab, whose object k2 is gone, is not reported as failed with its numbers:\n%s", strings.Join(lines, "\n"))
	}
	if !slices.ContainsFunc(lines, func(line string) bool {
		return strings.HasPrefix(line, "bucket=ef backup ok read=2 backup_ok=2 ")
	}) {
		t.Errorf("ef is not ok although only ab has a failed row:\n%s", strings.Join(lines, "\n"))
	}
	if last := lines[len(lines)-1]; last != "buckets=3 ok=2 not_ok=1 scan_unfinished=0" {
		t.Errorf("the last line is %q, want buckets=3 ok=2 not_ok=1 scan_unfinished=0", last)
	}
	// Every row was handled, so the checkpoint is at the end of the list all the same.
	if got := readFile(t, filepath.Join(dir, "ab", backupCheckpointName)); got != "3\n" {
		t.Errorf("ab/backup_checkpoint.txt = %q, want \"3\\n\"", got)
	}
}

func TestBackupBatchStopsWhenTheStorageDoesNotAnswer(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir := t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, t.TempDir())
	cfg.Endpoints = []string{"127.0.0.1:1"}
	_, err := startBackupBatchRun(t, cfg, "", scanDir)
	if err == nil || !strings.Contains(err.Error(), "preflight") {
		t.Fatalf("startBackupBatch error = %v, want the startup check's error", err)
	}
	lines := runLogText(t, cfg.BackupOutputDir)
	if !slices.Contains(lines, "bucket=ab start") || !slices.ContainsFunc(lines, func(line string) bool {
		return strings.HasPrefix(line, "bucket=ab stopped err=")
	}) {
		t.Errorf("the run's log does not say that it stopped on ab:\n%s", strings.Join(lines, "\n"))
	}
	if slices.Contains(lines, "bucket=cd start") || slices.Contains(lines, "=== batch summary ===") {
		t.Errorf("the run went on after the storage gave no answer:\n%s", strings.Join(lines, "\n"))
	}
}

func TestBackupBatchStopsWhileMergingAndBacksNothingUp(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	// A directory stands where cd's alice/corrupted_objects.txt should be.
	put(t, filepath.Join(scanDir, "cd", "alice", corruptedObjectsName, "in-the-way"), "")
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	if err == nil {
		t.Fatal("startBackupBatch returned no error although a scan file cannot be read")
	}
	lines := runLogText(t, dir)
	if !slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=cd stopped err=") }) {
		t.Errorf("the run's log does not say that it stopped on cd:\n%s", strings.Join(lines, "\n"))
	}
	if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=") && strings.HasSuffix(line, " start") }) ||
		slices.Contains(lines, "=== batch summary ===") {
		t.Errorf("a bucket was started, or a summary written, although the lists were not all built:\n%s", strings.Join(lines, "\n"))
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although no list was completely built", got)
	}
	// ab comes before cd: its list was built. The merge stopped at cd.
	if got := readFile(t, filepath.Join(dir, "ab", backupListName)); got != abRows() {
		t.Errorf("ab/backup_list.txt = %q, want the rows merged before cd: %q", got, abRows())
	}
	assertFileAbsent(t, filepath.Join(dir, "cd"), backupListName)
	assertFileAbsent(t, filepath.Join(dir, "ef"), backupListName)
}

func TestBackupBatchChecksTheMappingBeforeItWrites(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir := t.TempDir()
	scannedRun(t, scanDir)
	dir := filepath.Join(t.TempDir(), "backup")
	cfg := backupBatchConfig(f, dir)
	cfg.BackupBuckets = map[string]string{"ab": "same", "cd": "same"}
	err := startBackupBatch(cfg, "", scanDir, "", io.Discard, io.Discard)
	if err == nil || err.Error() != cfg.checkBackupBuckets().Error() {
		t.Fatalf("startBackupBatch error = %v, want checkBackupBuckets' error", err)
	}
	if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
		t.Errorf("the run's directory was created although the mapping does not hold (stat error: %v)", statErr)
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although the mapping does not hold", got)
	}
}

func TestBackupBatchRefusesABucketNamedLikeTheRunsOwnFiles(t *testing.T) {
	for _, name := range []string{runLogName, scanDirName} {
		f := newBackupS3(t, map[string]map[string]string{name: {"k1": "one"}})
		scanDir := t.TempDir()
		startRun(t, scanDir, "")
		dir := filepath.Join(t.TempDir(), "backup")
		cfg := backupBatchConfig(f, dir)
		cfg.Accounts = []Account{{AK: "A1", SK: "S1", Buckets: []string{name}}}
		err := startBackupBatch(cfg, "", scanDir, "", io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("bucket %q", name)) || !strings.Contains(err.Error(), "the run's own") {
			t.Errorf("bucket %q: startBackupBatch error = %v, want one that names the bucket and the run's own file", name, err)
		}
		if got := f.requestCount(); got != 0 {
			t.Errorf("bucket %q: the fake was asked %d requests before the run was refused", name, got)
		}
		if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
			t.Errorf("bucket %q: the run's directory was created although the run was refused (stat error: %v)", name, statErr)
		}
	}
}

func TestBackupBatchRefusesADirectoryThatIsNotAScanRun(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir := t.TempDir()
	scannedRun(t, scanDir)
	cfg := backupBatchConfig(f, t.TempDir())
	if _, err := startBackupBatchRun(t, cfg, "", scanDir); err != nil {
		t.Fatalf("the first run: %v", err)
	}
	for _, tc := range []struct{ name, backupDir string }{
		{"a directory without a run.log", t.TempDir()},
		{"the directory of a backup run", cfg.BackupOutputDir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := f.requestCount()
			dir := filepath.Join(t.TempDir(), "backup")
			err := startBackupBatch(backupBatchConfig(f, dir), "", tc.backupDir, "", io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "not the output directory of a scan run") {
				t.Fatalf("startBackupBatch error = %v, want one that says the directory is not a scan run's", err)
			}
			if got := f.requestCount() - before; got != 0 {
				t.Errorf("the fake was asked %d requests for a directory that is not a scan run's", got)
			}
			if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
				t.Errorf("the run's directory was created although the run was refused (stat error: %v)", statErr)
			}
		})
	}
}

func TestBackupBatchWritesTheScanDirBeforeTheRunIsKnown(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	// A directory stands where the run's log would be opened: the run stops
	// right before that step.
	put(t, filepath.Join(dir, runLogName, "in-the-way"), "")
	if err := startBackupBatch(backupBatchConfig(f, dir), "", scanDir, "", io.Discard, io.Discard); err == nil {
		t.Fatal("startBackupBatch did not fail although its log cannot be opened")
	}
	if got := strings.TrimSuffix(readFile(t, filepath.Join(dir, scanDirName)), "\n"); got != scanDir {
		t.Errorf("scan_dir.txt holds %q, want %q: it is written before the run's log is opened", got, scanDir)
	}
	if isBackupRunDir(dir) {
		t.Error("a directory with scan_dir.txt but without the run's log counts as the directory of a backup run")
	}
}

func TestBackupBatchIsKnownByItsLog(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	if !isBackupRunDir(dir) || isScanRunDir(dir) {
		t.Errorf("the directory of a backup run: isBackupRunDir = %t, isScanRunDir = %t; want true, false", isBackupRunDir(dir), isScanRunDir(dir))
	}
	if isBackupRunDir(scanDir) || !isScanRunDir(scanDir) {
		t.Errorf("the directory of a scan run: isBackupRunDir = %t, isScanRunDir = %t; want false, true", isBackupRunDir(scanDir), isScanRunDir(scanDir))
	}
	onlyScanDir := t.TempDir()
	put(t, filepath.Join(onlyScanDir, scanDirName), scanDir+"\n")
	if isBackupRunDir(onlyScanDir) || isScanRunDir(onlyScanDir) {
		t.Error("a directory that holds only scan_dir.txt counts as the directory of a run")
	}
	// A run is known by a whole line of its log: one that only mentions the
	// markers says nothing.
	mentions := t.TempDir()
	put(t, filepath.Join(mentions, runLogName), "2026/12/19 10:30:00 a note on === accounts === and on === backup accounts ===\n")
	if isBackupRunDir(mentions) || isScanRunDir(mentions) {
		t.Error("a run.log that mentions the markers inside a longer line counts as the log of a run")
	}
}

func TestBackupBatchClearsTheOldResultsOfABucket(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	// What an earlier backup run left in ab's directory.
	for name, content := range map[string]string{
		backupListName: "stale\n", "backup_ok.txt": "stale\n", "backup_failed.txt": "stale\n",
		"stale.txt.tmp": "stale\n", backupCheckpointName: "1\n", "backup_failed.log": "keep\n",
	} {
		put(t, filepath.Join(dir, "ab", name), content)
	}
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	if err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if strings.Contains(readFile(t, path), "stale") {
			t.Errorf("%s still holds a result of the earlier run", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(dir, "ab", "backup_failed.log")); got != "keep\n" {
		t.Errorf("ab/backup_failed.log = %q, want the log kept: \"keep\\n\"", got)
	}
	if got, want := f.relayedOf("ab_backup"), map[string]string{
		"k1": backupBody("ab", "k1"), "k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3"),
	}; !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
	if last := runLogText(t, dir); !slices.Contains(last, "buckets=3 ok=3 not_ok=0 scan_unfinished=0") {
		t.Errorf("the run does not end with every bucket ok:\n%s", strings.Join(last, "\n"))
	}
}

func TestBackupBatchPutsARowOfAnotherBucketIntoParseFailed(t *testing.T) {
	objects := threeBackupBuckets()
	objects["cd"] = map[string]string{"k1": backupBody("cd", "k1")}
	f := newBackupS3(t, objects)
	scanDir, dir := t.TempDir(), t.TempDir()
	startRun(t, scanDir, "")
	cdRow := row("cd", "k1", backupBody("cd", "k1"))
	scanRows(t, scanDir, "ab", "alice", abAliceRows()+cdRow)
	for _, bkt := range []string{"ab", "cd", "ef"} {
		scanDone(t, scanDir, bkt)
	}
	_, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir)
	if err != nil {
		t.Fatalf("startBackupBatch: %v; a row of another bucket does not fail the bucket", err)
	}
	ab := filepath.Join(dir, "ab")
	assertFileContentUnordered(t, ab, "backup_ok.txt", abAliceRows())
	assertFileContent(t, ab, "parse_failed.txt", cdRow)
	if got := f.relayedOf("cd_backup"); len(got) != 0 {
		t.Errorf("cd_backup holds %v; the row of cd in ab's list must not be relayed", got)
	}
	if !slices.ContainsFunc(runLogText(t, dir), func(line string) bool {
		return strings.HasPrefix(line, "bucket=ab backup ok read=3 backup_ok=2 backup_failed=0 backup_mismatch=0 parse_failed=1 total_sec=")
	}) {
		t.Errorf("ab's result line does not count the row of another bucket as parse_failed:\n%s", strings.Join(runLogText(t, dir), "\n"))
	}
}

// startBackupRun makes dir the directory of a backup run whose lists came
// from scanDir. No scan directory is created: finishing never reads it.
func startBackupRun(t *testing.T, dir, scanDir string) {
	t.Helper()
	put(t, filepath.Join(dir, runLogName), "2026/12/19 15:00:00 "+backupAccountsMarker+"\n")
	put(t, filepath.Join(dir, scanDirName), scanDir+"\n")
}

// backupDone makes the bucket's directory in dir hold a finished backup of
// the given rows: the list and, when there is a row, backup_ok.txt with them
// all and a checkpoint at the last row. A backup of an empty list opens no
// result file.
func backupDone(t *testing.T, dir, bucket, rows string) {
	t.Helper()
	bucketDir := filepath.Join(dir, bucket)
	put(t, filepath.Join(bucketDir, backupListName), rows)
	if rows == "" {
		return
	}
	put(t, filepath.Join(bucketDir, "backup_ok.txt"), rows)
	put(t, filepath.Join(bucketDir, backupCheckpointName), strconv.Itoa(strings.Count(rows, "\n"))+"\n")
}

// finishBackupRun finishes the backup run in dir and returns its error.
func finishBackupRun(t *testing.T, cfg *Config, dir string) error {
	t.Helper()
	return finishBackupBatch(cfg, "", dir, "", io.Discard, io.Discard)
}

// abRow is the row of the object key of ab.
func abRow(key string) string { return row("ab", key, backupBody("ab", key)) }

// abRowsInKeyOrder is ab's three rows, k1, k2 and k3 in that order.
func abRowsInKeyOrder() string { return abRow("k1") + abRow("k2") + abRow("k3") }

// abInBackup is what ab_backup holds once all of ab's objects are relayed.
func abInBackup() map[string]string {
	return map[string]string{"k1": backupBody("ab", "k1"), "k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3")}
}

// abInterruptedAfterK1 makes ab's directory in dir that of a backup that was
// killed after its first row, k1, was backed up: the checkpoint is at row 1.
func abInterruptedAfterK1(t *testing.T, dir string) {
	t.Helper()
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, "backup_ok.txt"), abRow("k1"))
	put(t, filepath.Join(ab, backupCheckpointName), "1\n")
}

// cdAndEfDone makes cd's and ef's directories hold a finished backup of an
// empty list: an execution that finishes the run has nothing to do for them.
func cdAndEfDone(t *testing.T, dir string) {
	t.Helper()
	backupDone(t, dir, "cd", "")
	backupDone(t, dir, "ef", "")
}

// assertSkippedAndUntouched fails when the run's log in dir does not report
// the bucket as skipped and nothing else, or when the fake was asked
// something.
func assertSkippedAndUntouched(t *testing.T, f *batchBackupS3, dir, bucket string) {
	t.Helper()
	lines := runLogText(t, dir)
	if !slices.Contains(lines, "bucket="+bucket+" skipped") {
		t.Errorf("the run's log has no \"bucket=%s skipped\":\n%s", bucket, strings.Join(lines, "\n"))
	}
	if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket="+bucket+" backup:") }) {
		t.Errorf("a bucket that is skipped is announced as gone on with or retried:\n%s", strings.Join(lines, "\n"))
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although every bucket is skipped", got)
	}
}

func TestResumeBackupSkipsABucketThatIsFinished(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	backupDone(t, dir, "ab", abRowsInKeyOrder())
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	for _, bucket := range []string{"ab", "cd", "ef"} {
		assertSkippedAndUntouched(t, f, dir, bucket)
	}
}

func TestResumeBackupContinuesABucketFromItsCheckpoint(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	f.alreadyBackedUp("ab_backup", "k1", backupBody("ab", "k1"))
	cdAndEfDone(t, dir)
	ab := filepath.Join(dir, "ab")
	var out bytes.Buffer

	listPath := filepath.Join(ab, backupListName)
	listBefore, err := os.Stat(listPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := finishBackupBatch(backupBatchConfig(f, dir), "", dir, "", &out, io.Discard); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	// The list is the one the interrupted run worked on, not a copy of its
	// rows after the checkpoint.
	if got, want := readFile(t, listPath), abRowsInKeyOrder(); got != want {
		t.Errorf("backup_list.txt = %q, want the list as the interrupted run left it: %q", got, want)
	}
	if listAfter, err := os.Stat(listPath); err != nil || !os.SameFile(listBefore, listAfter) {
		t.Errorf("backup_list.txt is another file after the execution (stat error %v): the list was replaced", err)
	}
	if got := readFile(t, filepath.Join(ab, backupCheckpointName)); got != "3\n" {
		t.Errorf("backup_checkpoint.txt = %q, want \"3\\n\": all three rows of the list are done", got)
	}
	assertFileContentUnordered(t, ab, "backup_ok.txt", abRowsInKeyOrder())
	if got, want := f.relayedOf("ab_backup"), abInBackup(); !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
	if got := f.downloadsOf("ab", "k1"); got != 0 {
		t.Errorf("ab/k1, backed up before the kill, was downloaded %d times; want 0", got)
	}
	if got := f.downloadsOf("ab", "k2"); got != 1 {
		t.Errorf("ab/k2 was downloaded %d times, want 1", got)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=ab backup: go on from row 2",
		"bucket=ab backup ok read=2 backup_ok=2 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=")
	if !strings.Contains(out.String(), " bucket=ab backup: go on from row 2\n") {
		t.Errorf("the terminal does not get the line that says the bucket is gone on with:\n%s", out.String())
	}
}

func TestResumeBackupNeedsNoScanDirectory(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v", err)
	}
	if err := os.RemoveAll(scanDir); err != nil {
		t.Fatal(err)
	}
	// ab is an interrupted backup again: no checkpoint, and only k1 done.
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, "backup_ok.txt"), abRow("k1"))
	if err := os.Remove(filepath.Join(ab, backupCheckpointName)); err != nil {
		t.Fatal(err)
	}

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch without the scan directory: %v", err)
	}
	if got := f.downloadsOf("ab", "k1"); got != 2 {
		t.Errorf("ab/k1 was downloaded %d times, want 2: once by the run and once by the execution that finishes it", got)
	}
	if got, want := f.relayedOf("ab_backup"), abInBackup(); !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
	if !slices.Contains(runLogText(t, dir), "bucket=ab backup: go on from row 1") {
		t.Errorf("the run's log has no \"bucket=ab backup: go on from row 1\":\n%s", strings.Join(runLogText(t, dir), "\n"))
	}
	if _, err := os.Stat(scanDir); !os.IsNotExist(err) {
		t.Errorf("the scan directory exists again (stat error: %v); the execution that finishes the run must not write it", err)
	}
}

func TestResumeBackupRetriesTheFailedRowsOnceAndLeavesNewFailures(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.missing["ab/k3"] = true
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	// The round before ended with every row handled; k2 and k3 had failed.
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, "backup_ok.txt"), abRow("k1"))
	put(t, filepath.Join(ab, backupCheckpointName), "3\n")
	put(t, filepath.Join(ab, "backup_failed.txt"), abRow("k2")+abRow("k3"))
	cdAndEfDone(t, dir)
	var out bytes.Buffer

	err := finishBackupBatch(backupBatchConfig(f, dir), "", dir, "", &out, io.Discard)
	if want := "1 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir; err == nil || err.Error() != want {
		t.Fatalf("first execution: error %v, want %q", err, want)
	}
	if got, want := readFile(t, filepath.Join(ab, backupListName)), abRow("k2")+abRow("k3"); got != want {
		t.Errorf("backup_list.txt = %q, want the two rows that had failed: %q", got, want)
	}
	assertFileContent(t, ab, "backup_failed.txt", abRow("k3"))
	assertFileContentUnordered(t, ab, "backup_ok.txt", abRow("k1")+abRow("k2"))
	if got := readFile(t, filepath.Join(ab, backupCheckpointName)); got != "2\n" {
		t.Errorf("backup_checkpoint.txt = %q, want \"2\\n\": every row of the new list is handled", got)
	}
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=ab backup: new round from backup_failed.txt",
		"bucket=ab backup failed read=2 backup_ok=1 backup_failed=1 backup_mismatch=0 parse_failed=0 total_sec=")
	if !strings.Contains(out.String(), " bucket=ab backup: new round from backup_failed.txt\n") {
		t.Errorf("the terminal does not get the line that says a new round is started:\n%s", out.String())
	}

	// The second execution retries k3, the row that failed in the first one;
	// k2, which succeeded there, is not downloaded again.
	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err == nil {
		t.Fatal("second execution: no error, although k3 is still missing")
	}
	if got, want := readFile(t, filepath.Join(ab, backupListName)), abRow("k3"); got != want {
		t.Errorf("backup_list.txt = %q, want only the row that failed again: %q", got, want)
	}
	if got := f.downloadsOf("ab", "k2"); got != 1 {
		t.Errorf("ab/k2 was downloaded %d times, want 1: it is not retried a second time", got)
	}
}

func TestResumeBackupDropsATornRowOfTheFailuresFile(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, "backup_ok.txt"), abRow("k1"))
	put(t, filepath.Join(ab, backupCheckpointName), "3\n")
	// The process was killed while it wrote the failures file's second row.
	put(t, filepath.Join(ab, "backup_failed.txt"), abRow("k2")+"ab\x1fha")
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	if got, want := readFile(t, filepath.Join(ab, backupListName)), abRow("k2"); got != want {
		t.Errorf("backup_list.txt = %q, want only the whole row: %q", got, want)
	}
	// The bucket's own run.log holds the config snapshot's untimestamped
	// lines too, so it is read as text.
	blog := readFile(t, filepath.Join(ab, runLogName))
	if !strings.Contains(blog, "ends with a torn row (it has no newline; the process stopped while writing it); the row is left out of the retry") {
		t.Errorf("the bucket's run.log does not say that a torn row was left out of the retry:\n%s", blog)
	}
	if strings.Contains(blog, "the recheck") {
		t.Errorf("the bucket's run.log speaks of a recheck, which a backup run has none of:\n%s", blog)
	}
}

func TestResumeBackupRetryRoundLeavesNoOldCheckpoint(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, "backup_ok.txt"), abRow("k1")+abRow("k3"))
	put(t, filepath.Join(ab, backupCheckpointName), "3\n")
	put(t, filepath.Join(ab, "backup_failed.txt"), abRow("k2"))
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	if got := readFile(t, filepath.Join(ab, backupCheckpointName)); got != "1\n" {
		t.Errorf("backup_checkpoint.txt = %q, want \"1\\n\": the checkpoint of the round before names a row of another list", got)
	}
}

func TestResumeBackupTreatsAnEmptyFailuresFileAsNoFailure(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	backupDone(t, dir, "ab", abRowsInKeyOrder())
	put(t, filepath.Join(dir, "ab", "backup_failed.txt"), "")
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	assertSkippedAndUntouched(t, f, dir, "ab")
}

func TestResumeBackupSkipsABucketWithAnEmptyList(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	put(t, filepath.Join(dir, "ab", backupListName), "")
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	assertSkippedAndUntouched(t, f, dir, "ab")
}

func TestResumeBackupDoesNotRepeatTheScanNotes(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir, dir := t.TempDir(), t.TempDir()
	startRun(t, scanDir, "")
	scanRows(t, scanDir, "ab", "_unknown", abUnknownRows())
	scanRows(t, scanDir, "ab", "alice", abAliceRows())
	scanRows(t, scanDir, "ef", "bob", efRows())
	scanDone(t, scanDir, "cd")
	scanDone(t, scanDir, "ef")
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, dir), "", scanDir); err != nil {
		t.Fatalf("startBackupBatch: %v; a bucket whose scan is not finished is backed up all the same", err)
	}
	before := strings.Count(readFile(t, filepath.Join(dir, runLogName)), "scan not finished")
	if before == 0 {
		t.Fatal("the run that started the backup did not note that ab's scan is not finished")
	}

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	if after := strings.Count(readFile(t, filepath.Join(dir, runLogName)), "scan not finished"); after != before {
		t.Errorf("the run's log has %d lines about a scan that is not finished, %d before the execution that finishes the run", after, before)
	}
	lines := runLogText(t, dir)
	for _, bucket := range []string{"ab", "cd", "ef"} {
		if !slices.Contains(lines, "bucket="+bucket+" skipped") {
			t.Errorf("the run's log has no \"bucket=%s skipped\":\n%s", bucket, strings.Join(lines, "\n"))
		}
	}
	if last := lines[len(lines)-1]; last != "buckets=3 ok=3 not_ok=0 scan_unfinished=0" {
		t.Errorf("the last line of the run's log is %q, want buckets=3 ok=3 not_ok=0 scan_unfinished=0", last)
	}
}

func TestResumeBackupThreeTimesInARow(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	cdAndEfDone(t, dir)
	cfg := backupBatchConfig(f, dir)

	if err := finishBackupRun(t, cfg, dir); err != nil {
		t.Fatalf("first execution: %v", err)
	}
	for _, execution := range []string{"second", "third"} {
		if err := finishBackupRun(t, cfg, dir); err != nil {
			t.Fatalf("%s execution: %v", execution, err)
		}
	}
	if got, want := f.relayedOf("ab_backup"), map[string]string{"k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3")}; !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want the two rows after the checkpoint, each relayed once: %v", got, want)
	}
	if got := f.downloadsOf("ab", "k1"); got != 0 {
		t.Errorf("ab/k1, which the checkpoint says is done, was downloaded %d times in three executions; want 0", got)
	}
	if got := f.downloadsOf("ab", "k2"); got != 1 {
		t.Errorf("ab/k2 was downloaded %d times in three executions, want 1: the bucket is skipped after the first", got)
	}
	count := func(prefix string) int {
		n := 0
		for _, line := range runLogText(t, dir) {
			if strings.HasPrefix(line, prefix) {
				n++
			}
		}
		return n
	}
	// Each execution writes a bucket's result line a second time in its summary.
	for prefix, want := range map[string]int{"bucket=ab backup: go on from row 2": 1, "bucket=ab backup ok read=2 backup_ok=2 ": 2, "bucket=ab skipped": 4} {
		if got := count(prefix); got != want {
			t.Errorf("the run's log has %d lines starting with %q, want %d:\n%s", got, prefix, want, strings.Join(runLogText(t, dir), "\n"))
		}
	}
}

func TestResumeBackupOnlyBucket(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	put(t, filepath.Join(dir, "ef", backupListName), efRows())

	if err := finishBackupBatch(backupBatchConfig(f, dir), "ef", dir, "", io.Discard, io.Discard); err != nil {
		t.Fatalf("finishBackupBatch of ef alone: %v", err)
	}
	lines := runLogText(t, dir)
	if slices.ContainsFunc(lines, func(line string) bool { return strings.Contains(line, "bucket=ab") }) {
		t.Errorf("the run's log names ab although only ef was named:\n%s", strings.Join(lines, "\n"))
	}
	if keys := f.keysOf("ab"); len(keys) != 0 {
		t.Errorf("ab was asked %d requests although only ef was named", len(keys))
	}
	if got, want := f.relayedOf("ef_backup"), map[string]string{"k1": backupBody("ef", "k1"), "k2": backupBody("ef", "k2")}; !maps.Equal(got, want) {
		t.Errorf("the objects in ef_backup = %v, want all of ef's: %v", got, want)
	}
	if last := lines[len(lines)-1]; last != "buckets=1 ok=1 not_ok=0 scan_unfinished=0" {
		t.Errorf("the last line of the run's log is %q, want buckets=1 ok=1 not_ok=0 scan_unfinished=0", last)
	}
}

func TestResumeBackupReportsABucketWithoutABackupBucketAndTouchesNothing(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	cdAndEfDone(t, dir)
	cfg := backupBatchConfig(f, dir)
	delete(cfg.BackupBuckets, "ab")

	err := finishBackupRun(t, cfg, dir)
	if want := "1 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir; err == nil || err.Error() != want {
		t.Fatalf("finishBackupBatch error = %v, want %q", err, want)
	}
	lines := runLogText(t, dir)
	if !slices.Contains(lines, "bucket=ab not_backed_up err=backup_buckets has no backup bucket for bucket ab, which has 3 rows to back up") {
		t.Errorf("the run's log does not report ab as not backed up, with the reason:\n%s", strings.Join(lines, "\n"))
	}
	if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab backup: go on from row") }) {
		t.Errorf("a bucket that is not backed up is announced as gone on with:\n%s", strings.Join(lines, "\n"))
	}
	if got := readFile(t, filepath.Join(dir, "ab", backupListName)); got != abRowsInKeyOrder() {
		t.Errorf("ab/backup_list.txt = %q, want the list as it was: %q", got, abRowsInKeyOrder())
	}
	if got := readFile(t, filepath.Join(dir, "ab", backupCheckpointName)); got != "1\n" {
		t.Errorf("ab/backup_checkpoint.txt = %q, want \"1\\n\" as it was", got)
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests; ab has no backup bucket and the other buckets are finished", got)
	}
}

func TestResumeBackupReportsABucketWhoseRetryNeedsABackupBucketAndTouchesNothing(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	// The round before ended with every row handled and k2 failed: the next
	// thing to do with ab is a retry round.
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, backupCheckpointName), "3\n")
	put(t, filepath.Join(ab, "backup_failed.txt"), abRow("k2"))
	cdAndEfDone(t, dir)
	cfg := backupBatchConfig(f, dir)
	delete(cfg.BackupBuckets, "ab")

	err := finishBackupRun(t, cfg, dir)
	if want := "1 of 3 buckets are not ok; to finish them run again with -resume-dir " + dir; err == nil || err.Error() != want {
		t.Fatalf("finishBackupBatch error = %v, want %q", err, want)
	}
	lines := runLogText(t, dir)
	if !slices.Contains(lines, "bucket=ab not_backed_up err=backup_buckets has no backup bucket for bucket ab, which has 3 rows to back up") {
		t.Errorf("the run's log does not report ab as not backed up, with the reason:\n%s", strings.Join(lines, "\n"))
	}
	if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab backup:") }) {
		t.Errorf("a bucket that is not backed up is announced as gone on with or retried:\n%s", strings.Join(lines, "\n"))
	}
	for name, want := range map[string]string{
		backupListName: abRowsInKeyOrder(), backupCheckpointName: "3\n", "backup_failed.txt": abRow("k2"),
	} {
		if got := readFile(t, filepath.Join(ab, name)); got != want {
			t.Errorf("ab/%s = %q, want it as it was: %q", name, got, want)
		}
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests; ab has no backup bucket and the other buckets are finished", got)
	}
}

func TestResumeBackupRefusesARunWhoseListsAreNotAllBuilt(t *testing.T) {
	// What a run leaves before it backed anything up: ab interrupted, and
	// cd's list built (ef's not, or ef's directory not even made).
	abAndCd := func(t *testing.T, dir string) {
		t.Helper()
		abInterruptedAfterK1(t, dir)
		backupDone(t, dir, "cd", "")
	}
	for _, tc := range []struct {
		name          string
		lay           func(t *testing.T, dir string)
		withoutList   string // the first bucket of the config whose list is missing
		noScanDirFile bool
	}{
		{"no directory for ef", abAndCd, "ef", false},
		{"a directory for ef without a list", func(t *testing.T, dir string) {
			abAndCd(t, dir)
			if err := os.Mkdir(filepath.Join(dir, "ef"), 0755); err != nil {
				t.Fatal(err)
			}
		}, "ef", false},
		{"only ab has a list, as a run started with -bkt ab leaves it", func(t *testing.T, dir string) {
			abInterruptedAfterK1(t, dir)
		}, "cd", false},
		{"no directory for ef, and no scan_dir.txt", func(t *testing.T, dir string) {
			abAndCd(t, dir)
			if err := os.Remove(filepath.Join(dir, scanDirName)); err != nil {
				t.Fatal(err)
			}
		}, "ef", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBackupS3(t, threeBackupBuckets())
			dir, scanDir := t.TempDir(), filepath.Join(t.TempDir(), "scan")
			startBackupRun(t, dir, scanDir)
			tc.lay(t, dir)

			err := finishBackupRun(t, backupBatchConfig(f, dir), dir)
			if err == nil {
				t.Fatal("finishBackupBatch returned no error although a bucket has no list")
			}
			// Each command the error gives names the scan directory the run
			// recorded; without a readable scan_dir.txt the command carries
			// a stand-in and the error says so.
			at, standIn := " "+scanDir, ""
			if tc.noScanDirFile {
				at, standIn = " <scan dir>", "no readable scan_dir.txt"
			}
			for _, want := range []string{
				"bucket " + tc.withoutList + " has no backup_list.txt",
				// The run may have been stopped before every list was built.
				"start the run again with -backup-dir" + at + ",",
				// Or the bucket was never part of it: a run started with
				// -bkt, or a bucket added to accounts later.
				"started with -bkt", "added to accounts",
				"back the bucket up with -bkt " + tc.withoutList + " -backup-dir" + at + ",",
				"finish the other buckets one at a time with -resume-dir " + dir + " -bkt <bucket>",
				standIn,
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error has no %q: %v", want, err)
				}
			}
			if got := readFile(t, filepath.Join(dir, "ab", backupCheckpointName)); got != "1\n" {
				t.Errorf("ab/backup_checkpoint.txt = %q, want \"1\\n\": nothing was touched", got)
			}
			if got := f.requestCount(); got != 0 {
				t.Errorf("the fake was asked %d requests although the run was refused", got)
			}
			if lines := runLogText(t, dir); len(lines) != 1 {
				t.Errorf("the run's log gained lines although the run was refused:\n%s", strings.Join(lines, "\n"))
			}
		})
	}

	// A run that was started with -bkt ab is finished with -bkt ab.
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	if err := finishBackupBatch(backupBatchConfig(f, dir), "ab", dir, "", io.Discard, io.Discard); err != nil {
		t.Fatalf("finishBackupBatch of ab alone: %v", err)
	}
	if got, want := f.relayedOf("ab_backup"), map[string]string{"k2": backupBody("ab", "k2"), "k3": backupBody("ab", "k3")}; !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want the two rows after the checkpoint: %v", got, want)
	}
	if lines := runLogText(t, dir); lines[len(lines)-1] != "buckets=1 ok=1 not_ok=0 scan_unfinished=0" {
		t.Errorf("the last line of the run's log is %q, want buckets=1 ok=1 not_ok=0 scan_unfinished=0", lines[len(lines)-1])
	}
}

// TestResumeBackupAdviceBacksUpABucketOutsideTheRunThenTheRunFinishes — the
// error about a bucket without a list says to back the bucket up on its own
// and then to go on with the run. Followed for every bucket the run never
// held, the run then finishes: the bucket that was interrupted is relayed
// from its checkpoint and the others are not done again.
func TestResumeBackupAdviceBacksUpABucketOutsideTheRunThenTheRunFinishes(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir, scanDir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	startBackupRun(t, dir, scanDir)
	abInterruptedAfterK1(t, dir) // as a run started with -bkt ab leaves it
	f.alreadyBackedUp("ab_backup", "k1", backupBody("ab", "k1"))
	cfg := backupBatchConfig(f, dir)
	for _, bkt := range []string{"cd", "ef"} {
		err := finishBackupRun(t, cfg, dir)
		if err == nil || !strings.Contains(err.Error(), "bucket "+bkt+" has no backup_list.txt") {
			t.Fatalf("with no list for %s, finishBackupBatch error = %v, want one about %s", bkt, err, bkt)
		}
		if _, err := startBackupBatchRun(t, cfg, bkt, scanDir); err != nil {
			t.Fatalf("the advice of the error, -bkt %s -backup-dir <scan directory>: %v", bkt, err)
		}
	}
	if err := finishBackupRun(t, cfg, dir); err != nil {
		t.Fatalf("finishBackupBatch once the advice was followed for every bucket: %v", err)
	}
	for bkt, want := range map[string]map[string]string{
		"ab_backup": abInBackup(),
		"ef_backup": {"k1": backupBody("ef", "k1"), "k2": backupBody("ef", "k2")},
	} {
		if got := f.relayedOf(bkt); !maps.Equal(got, want) {
			t.Errorf("%s holds %v, want %v", bkt, got, want)
		}
	}
	log := readFile(t, filepath.Join(dir, runLogName))
	after(t, log, "bucket=ab backup: go on from row 2", "bucket=ab backup ok")
	for _, bkt := range []string{"cd", "ef"} {
		if !strings.Contains(log, " bucket="+bkt+" skipped\n") {
			t.Errorf("the last execution does not skip %s, which was backed up on its own:\n%s", bkt, log)
		}
	}
}

// TestResumeBackupAdviceFinishesTheOtherBucketsOneAtATime — a bucket backed
// up on its own goes into a directory of its own under the default
// output_dir_timestamp, so the run's directory still has no list for it:
// -resume-dir keeps refusing the run as a whole, and naming a bucket with
// -bkt finishes that bucket.
func TestResumeBackupAdviceFinishesTheOtherBucketsOneAtATime(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir, scanDir := t.TempDir(), t.TempDir()
	scannedRun(t, scanDir)
	startBackupRun(t, dir, scanDir)
	abInterruptedAfterK1(t, dir)
	f.alreadyBackedUp("ab_backup", "k1", backupBody("ab", "k1"))
	if _, err := startBackupBatchRun(t, backupBatchConfig(f, t.TempDir()), "ef", scanDir); err != nil {
		t.Fatalf("the advice of the error, -bkt ef -backup-dir <scan directory>, into a directory of its own: %v", err)
	}
	cfg := backupBatchConfig(f, dir)
	if err := finishBackupRun(t, cfg, dir); err == nil || !strings.Contains(err.Error(), "has no backup_list.txt") {
		t.Errorf("the run is finished as a whole although its directory still has no list for cd and ef: %v", err)
	}
	if err := finishBackupBatch(cfg, "ab", dir, "", io.Discard, io.Discard); err != nil {
		t.Fatalf("finishBackupBatch with -bkt ab: %v", err)
	}
	if got := f.relayedOf("ab_backup"); !maps.Equal(got, abInBackup()) {
		t.Errorf("ab_backup holds %v, want all of ab's: %v", got, abInBackup())
	}
	if got := f.relayedOf("ef_backup"); len(got) != 2 {
		t.Errorf("ef_backup holds %d objects, want the two of the run on its own", len(got))
	}
}

func TestResumeBackupStopsWhenTheCheckpointIsNotARow(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	ab := filepath.Join(dir, "ab")
	backupDone(t, dir, "ab", abRowsInKeyOrder())
	// What a power loss can leave.
	put(t, filepath.Join(ab, backupCheckpointName), "x")
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err == nil || !strings.Contains(err.Error(), backupCheckpointName) {
		t.Fatalf("finishBackupBatch error = %v, want one that names the checkpoint", err)
	}
	lines := runLogText(t, dir)
	if !slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab stopped err=") }) {
		t.Errorf("the run's log does not say that it stopped on ab:\n%s", strings.Join(lines, "\n"))
	}
	if slices.Contains(lines, "=== batch summary ===") {
		t.Errorf("the run wrote a summary although it stopped:\n%s", strings.Join(lines, "\n"))
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although ab's checkpoint cannot be read", got)
	}
}

// TestResumeBackupRefusesACheckpointPastTheList — a checkpoint naming a row
// beyond the list describes another list (a power loss on a file system that
// could not write its directory to disk, or a hand-made directory): the
// bucket is neither skipped nor gone on with, the run stops and leaves the
// directory as it is.
func TestResumeBackupRefusesACheckpointPastTheList(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, backupCheckpointName), "5\n")
	cdAndEfDone(t, dir)

	err := finishBackupRun(t, backupBatchConfig(f, dir), dir)
	if err == nil || !strings.Contains(err.Error(), "the checkpoint names row 5, but the list has 3 rows") {
		t.Fatalf("finishBackupBatch error = %v, want the refusal of a checkpoint past the list", err)
	}
	lines := runLogText(t, dir)
	if !slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab stopped err=") }) {
		t.Errorf("the run's log does not say that it stopped on ab:\n%s", strings.Join(lines, "\n"))
	}
	if slices.Contains(lines, "bucket=ab skipped") || slices.Contains(lines, "=== batch summary ===") {
		t.Errorf("ab is skipped, or a summary is written, although its checkpoint cannot be true:\n%s", strings.Join(lines, "\n"))
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although ab's checkpoint is past its list", got)
	}
	for name, want := range map[string]string{backupListName: abRowsInKeyOrder(), backupCheckpointName: "5\n"} {
		if got := readFile(t, filepath.Join(ab, name)); got != want {
			t.Errorf("ab/%s = %q, want it as it was: %q", name, got, want)
		}
	}
}

func TestResumeBackupStartsABucketWhoseBackupHadNotBegun(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	// Every list was built, and the process was killed before ab's backup began.
	put(t, filepath.Join(dir, "ab", backupListName), abRowsInKeyOrder())
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err != nil {
		t.Fatalf("finishBackupBatch: %v", err)
	}
	if got, want := f.relayedOf("ab_backup"), abInBackup(); !maps.Equal(got, want) {
		t.Errorf("the objects in ab_backup = %v, want all of ab's: %v", got, want)
	}
	if got := readFile(t, filepath.Join(dir, "ab", backupCheckpointName)); got != "3\n" {
		t.Errorf("ab/backup_checkpoint.txt = %q, want \"3\\n\": every row is done", got)
	}
}

func TestResumeBackupFinishesARetryRoundInterruptedBeforeTheFailuresFileWasRemoved(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	f.missing["ab/k3"] = true
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	// A retry round wrote its list and was killed before the failures file
	// went: its two rows are in both.
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRow("k2")+abRow("k3"))
	put(t, filepath.Join(ab, "backup_failed.txt"), abRow("k2")+abRow("k3"))
	cdAndEfDone(t, dir)

	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err == nil {
		t.Fatal("first execution: no error, although k3 is missing")
	}
	if got := f.relayedOf("ab_backup"); !maps.Equal(got, map[string]string{"k2": backupBody("ab", "k2")}) {
		t.Errorf("after the first execution the objects in ab_backup = %v, want k2 alone: k3 is missing", got)
	}
	if got := readFile(t, filepath.Join(ab, "backup_failed.txt")); !strings.Contains(got, abRow("k3")) {
		t.Errorf("backup_failed.txt = %q, want the row of k3, which failed again", got)
	}

	// The rows still in the failures file are retried: repeated, not lost.
	if err := finishBackupRun(t, backupBatchConfig(f, dir), dir); err == nil {
		t.Fatal("second execution: no error, although k3 is still missing")
	}
	if got := f.downloadsOf("ab", "k2"); got != 2 {
		t.Errorf("ab/k2 was downloaded %d times, want 2: once in each execution", got)
	}
	if got := f.relayedOf("ab_backup"); !maps.Equal(got, map[string]string{"k2": backupBody("ab", "k2")}) {
		t.Errorf("after the second execution the objects in ab_backup = %v, want k2 alone", got)
	}
}

func TestResumeBackupKeepsTheFailuresFileWhenTheNewListCannotBeWritten(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	ab := filepath.Join(dir, "ab")
	put(t, filepath.Join(ab, backupListName), abRowsInKeyOrder())
	put(t, filepath.Join(ab, backupCheckpointName), "3\n")
	put(t, filepath.Join(ab, "backup_failed.txt"), abRow("k2"))
	// A directory stands where the new list is written before it is renamed
	// into place.
	put(t, filepath.Join(ab, backupListName+".tmp", "in-the-way"), "")
	cdAndEfDone(t, dir)

	err := finishBackupRun(t, backupBatchConfig(f, dir), dir)
	if err == nil || !strings.Contains(err.Error(), backupListName+".tmp") {
		t.Fatalf("finishBackupBatch error = %v, want one that names the list that could not be written", err)
	}
	if got := readFile(t, filepath.Join(ab, "backup_failed.txt")); got != abRow("k2") {
		t.Errorf("backup_failed.txt = %q, want its row kept: the new list is not in place", got)
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although the retry round could not start", got)
	}
	// The bucket is announced as retried before the round starts, so the
	// note comes before the line that says the run stopped.
	after(t, readFile(t, filepath.Join(dir, runLogName)), "bucket=ab backup: new round from backup_failed.txt", "bucket=ab stopped err=")
}

// symlinkOntoItself makes path a link to itself: a stat of it then fails
// for a reason other than "not there", as a file the user may not look at
// does.
func symlinkOntoItself(t *testing.T, path string) {
	t.Helper()
	if err := os.Symlink(filepath.Base(path), path); err != nil {
		t.Skipf("a link cannot be made here: %v", err)
	}
}

// TestResumeBackupStopsWhenTheFailuresFileCannotBeLookedAt — only a
// failures file that is not there means no failure. One that cannot be
// looked at stops the run before anything is touched, whatever the bucket
// was about to be: finished (and skipped) or interrupted (and gone on
// with).
func TestResumeBackupStopsWhenTheFailuresFileCannotBeLookedAt(t *testing.T) {
	for _, tc := range []struct {
		name string
		lay  func(t *testing.T, dir string)
	}{
		{"the bucket would be skipped", func(t *testing.T, dir string) { backupDone(t, dir, "ab", abRowsInKeyOrder()) }},
		{"the bucket would be gone on with", abInterruptedAfterK1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBackupS3(t, threeBackupBuckets())
			dir := t.TempDir()
			startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
			tc.lay(t, dir)
			symlinkOntoItself(t, filepath.Join(dir, "ab", "backup_failed.txt"))
			cdAndEfDone(t, dir)
			ab := filepath.Join(dir, "ab")

			err := finishBackupRun(t, backupBatchConfig(f, dir), dir)
			if err == nil || !strings.Contains(err.Error(), "backup_failed.txt") {
				t.Fatalf("finishBackupBatch error = %v, want one that names the failures file", err)
			}
			lines := runLogText(t, dir)
			if !slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab stopped err=") }) {
				t.Errorf("the run's log does not say that it stopped on ab:\n%s", strings.Join(lines, "\n"))
			}
			if slices.Contains(lines, "bucket=ab skipped") || slices.Contains(lines, "=== batch summary ===") ||
				slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "bucket=ab backup: go on from row") }) {
				t.Errorf("ab is skipped or gone on with although its failures file cannot be looked at:\n%s", strings.Join(lines, "\n"))
			}
			if got := f.requestCount(); got != 0 {
				t.Errorf("the fake was asked %d requests although ab's failures file cannot be looked at", got)
			}
			// The list is not rewritten either: the backup never began.
			if got, want := readFile(t, filepath.Join(ab, backupListName)), abRowsInKeyOrder(); got != want {
				t.Errorf("backup_list.txt = %q, want it as it was: %q", got, want)
			}
		})
	}
}

// TestStartRetryRoundStopsWhenTheFailuresFileCannotBeLookedAt — only a
// failures file that is not there, or an empty one, means there is nothing
// to retry; one that cannot be looked at is an error, and the list stays.
func TestStartRetryRoundStopsWhenTheFailuresFileCannotBeLookedAt(t *testing.T) {
	dir := t.TempDir()
	put(t, filepath.Join(dir, backupListName), abRowsInKeyOrder())
	symlinkOntoItself(t, filepath.Join(dir, "backup_failed.txt"))

	err := startRetryRound(dir)
	if err == nil || !strings.Contains(err.Error(), "backup_failed.txt") {
		t.Fatalf("startRetryRound error = %v, want one that names the failures file", err)
	}
	if got := readFile(t, filepath.Join(dir, backupListName)); got != abRowsInKeyOrder() {
		t.Errorf("backup_list.txt = %q, want the list as it was: %q", got, abRowsInKeyOrder())
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

// TestResumeBackupDoesNotSayStartAgainWhenAListCannotBeLookedAt — the
// advice to start again with -backup-dir is for a bucket that has no list.
// A list that cannot be looked at (here a file stands where the bucket's
// directory should be) is reported as what it is, and nothing is touched.
func TestResumeBackupDoesNotSayStartAgainWhenAListCannotBeLookedAt(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	dir := t.TempDir()
	startBackupRun(t, dir, filepath.Join(t.TempDir(), "scan"))
	abInterruptedAfterK1(t, dir)
	backupDone(t, dir, "cd", "")
	put(t, filepath.Join(dir, "ef"), "")

	err := finishBackupRun(t, backupBatchConfig(f, dir), dir)
	if err == nil || !strings.Contains(err.Error(), "ef") || !strings.Contains(err.Error(), backupListName) {
		t.Fatalf("finishBackupBatch error = %v, want one that names ef's list", err)
	}
	for _, unwanted := range []string{"start the run again with -backup-dir", "has no " + backupListName} {
		if strings.Contains(err.Error(), unwanted) {
			t.Errorf("the error advises %q although ef's list is there and only cannot be looked at: %v", unwanted, err)
		}
	}
	if got := readFile(t, filepath.Join(dir, "ab", backupCheckpointName)); got != "1\n" {
		t.Errorf("ab/backup_checkpoint.txt = %q, want \"1\\n\": nothing was touched", got)
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests although the run was refused", got)
	}
	if lines := runLogText(t, dir); len(lines) != 1 {
		t.Errorf("the run's log gained lines although the run was refused:\n%s", strings.Join(lines, "\n"))
	}
}

func TestBackupBatchRefusesABackupDirectoryThatIsTheScanDirectory(t *testing.T) {
	f := newBackupS3(t, threeBackupBuckets())
	scanDir := t.TempDir()
	scannedRun(t, scanDir)

	err := startBackupBatch(backupBatchConfig(f, scanDir), "", scanDir, "", io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "-backup-dir "+scanDir+": ") || !strings.Contains(err.Error(), "backup_output_dir") {
		t.Fatalf("startBackupBatch error = %v, want one that refuses the scan run's directory as the backup run's output directory", err)
	}
	// The scan's own files are all still there, as they were.
	for _, bkt := range []string{"ab", "cd", "ef"} {
		if got := readFile(t, filepath.Join(scanDir, bkt, listCheckpointName)); got != "" {
			t.Errorf("%s/list_checkpoint.txt = %q, want the empty file the scan left", bkt, got)
		}
	}
	if got := readFile(t, filepath.Join(scanDir, "ab", "_unknown", corruptedObjectsName)); got != abUnknownRows() {
		t.Errorf("ab/_unknown/corrupted_objects.txt = %q, want the scan's rows: %q", got, abUnknownRows())
	}
	assertFileAbsent(t, scanDir, scanDirName)
	if log := readFile(t, filepath.Join(scanDir, runLogName)); strings.Contains(log, backupAccountsMarker) {
		t.Errorf("the scan run's log has the backup run's first line:\n%s", log)
	}
	if got := f.requestCount(); got != 0 {
		t.Errorf("the fake was asked %d requests before the run was refused", got)
	}
}
