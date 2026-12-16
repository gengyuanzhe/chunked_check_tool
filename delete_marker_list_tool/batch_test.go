package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// versioningEnabled 是「桶开启了多版本」时，查询多版本状态的应答正文。
const versioningEnabled = `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`

// fakeReq 是假的 S3 服务收到的一个请求。List 表示它是列举请求，
// Versioning 表示它是查询多版本状态的请求。
type fakeReq struct {
	Method, Bucket, Auth, Prefix string
	List                         bool
	Versioning                   bool
}

// fakeS3 是假的 S3 服务，按到达顺序记下每个请求。
// HEAD：missing 里的桶回 404，其他桶回 200。
// 列举：fail 里的桶回 500；其他桶回一个删除标记，对象名是 <桶名>.txt，版本号是 dm-<桶名>。
// 查询多版本状态：versioning[bucket] 是 "" 时回答「从来没有开启过」，是 Enabled 或
// Suspended 时照着回答，是 err 时回答 403，是以 raw: 开头时把后面的内容原样作为应答正文，
// 是别的值时把它当作状态原样回答。不在表里的桶按 Enabled 回答。
// blockList 非空时，每次列举都等到从这个 channel 收到消息才回答。
// hangVersioning 非空时，查询多版本状态的请求不回答，等到这个 channel 关闭才返回。
type fakeS3 struct {
	mu             sync.Mutex
	reqs           []fakeReq
	missing        map[string]bool
	fail           map[string]bool
	versioning     map[string]string
	blockList      chan struct{}
	hangVersioning chan struct{}
}

func newFakeS3(t *testing.T) (*fakeS3, *httptest.Server) {
	t.Helper()
	f := &fakeS3{missing: map[string]bool{}, fail: map[string]bool{}, versioning: map[string]string{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := r.URL.Query()
	bucket := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)[0]
	f.reqs = append(f.reqs, fakeReq{
		Method: r.Method, Bucket: bucket, Auth: r.Header.Get("Authorization"),
		Prefix: q.Get("prefix"), List: q.Has("versions"), Versioning: q.Has("versioning"),
	})
	w.Header().Set("Content-Type", "application/xml")
	switch {
	case r.Method == http.MethodHead && f.missing[bucket]:
		http.Error(w, "NoSuchBucket", http.StatusNotFound)
	case q.Has("versioning"):
		status, known := f.versioning[bucket]
		if !known {
			status = "Enabled"
		}
		switch {
		case status == "":
			w.Write([]byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`))
		case status == "err":
			http.Error(w, `<Error><Code>AccessDenied</Code><Message>not allowed</Message></Error>`, http.StatusForbidden)
		case status == "hang":
			hang := f.hangVersioning
			f.mu.Unlock()
			<-hang
			f.mu.Lock()
		case strings.HasPrefix(status, "raw:"):
			w.Write([]byte(strings.TrimPrefix(status, "raw:")))
		default:
			fmt.Fprintf(w, `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>%s</Status></VersioningConfiguration>`, status)
		}
	case !q.Has("versions"):
		w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
	case f.fail[bucket]:
		http.Error(w, `<Error><Code>InternalError</Code><Message>boom</Message></Error>`, http.StatusInternalServerError)
	default:
		if f.blockList != nil {
			release := f.blockList
			f.mu.Unlock()
			<-release
			f.mu.Lock()
		}
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>%s</Name><Prefix></Prefix><IsTruncated>false</IsTruncated>
<DeleteMarker><Key>%s.txt</Key><VersionId>dm-%s</VersionId><IsLatest>true</IsLatest><LastModified>2026-01-02T15:04:05.000Z</LastModified></DeleteMarker>
</ListVersionsResult>`, bucket, bucket, bucket)
	}
}

func (f *fakeS3) requests() []fakeReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeReq(nil), f.reqs...)
}

// twoAccounts 是两个账户：账户 1 有 ab、cd、ef，账户 2 有 gh。
const twoAccounts = "accounts:\n  - ak: ak1\n    sk: sk1\n    buckets: [ab, cd, ef]\n  - ak: ak2\n    sk: sk2\n    buckets: [gh]\n"

// accountsOf 写一个账户，密钥是 a 和 s，桶是 buckets。
func accountsOf(buckets ...string) string {
	return "accounts:\n  - ak: a\n    sk: s\n    buckets: [" + strings.Join(buckets, ", ") + "]\n"
}

// writeBatchConfig 把一份配置写到 dir/config.yaml：一个 endpoint、accounts
// 和 more 里的其他配置项。输出目录是 dir 下的 out，不加时间戳。
func writeBatchConfig(t *testing.T, endpoint, accounts string, dir string, more ...string) string {
	t.Helper()
	lines := append([]string{
		"endpoints:", "  - " + endpoint, "scheme: http", accounts,
		"list_type: 2", "max_keys: 500", "list_concurrency: 1",
		"output_dir: " + filepath.Join(dir, "out"), "output_dir_timestamp: false",
	}, more...)
	p := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	return p
}

// readTestFile 读 path，读不到时让测试失败。
func readTestFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// markerRow 是假的 S3 服务为 bucket 返回的那个删除标记在 delete_markers.txt 里的一行。
func markerRow(bucket string) string {
	return bucket + "\x1f" + bucket + ".txt\x1fdm-" + bucket + "\x1f2026-01-02T15:04:05Z\n"
}

// oneLineWithTime 匹配整批 run.log 里的一行：时间加一个空格，后面是内容。
var oneLineWithTime = regexp.MustCompile(`^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} \S`)

// Every bucket is scanned in the order of the config, with the keys of its
// own account, and its results go to a directory of its own.
func TestRunScansEveryBucketInOrderWithItsOwnAccount(t *testing.T) {
	f, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	akOf := map[string]string{"ab": "ak1", "cd": "ak1", "ef": "ak1", "gh": "ak2"}
	var checked []string
	for _, req := range f.requests() {
		if req.Bucket == "" {
			continue
		}
		if !strings.Contains(req.Auth, "Credential="+akOf[req.Bucket]+"/") {
			t.Errorf("the request on %s was signed with another account: %q", req.Bucket, req.Auth)
		}
		if req.Method == http.MethodHead {
			checked = append(checked, req.Bucket)
		}
	}
	if got := strings.Join(checked, ","); got != "ab,cd,ef,gh" {
		t.Errorf("the buckets were taken in the order %s, want ab,cd,ef,gh", got)
	}
	for _, bkt := range []string{"ab", "cd", "ef", "gh"} {
		bucketDir := filepath.Join(dir, "out", bkt)
		if got, want := readTestFile(t, filepath.Join(bucketDir, "delete_markers.txt")), markerRow(bkt); got != want {
			t.Errorf("delete_markers.txt of %s = %q, want %q", bkt, got, want)
		}
		if got := readTestFile(t, filepath.Join(bucketDir, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
		if log := readTestFile(t, filepath.Join(bucketDir, "run.log")); !strings.Contains(log, "=== summary ===") || !strings.Contains(log, "sk=***") {
			t.Errorf("the run.log of %s has no summary or shows the secret key: %q", bkt, log)
		}
	}
}

// The run.log of the run names the accounts with the secret key masked, then
// every bucket as it starts and as it ends, then a summary. Every line begins
// with the time.
func TestRunBatchLogLines(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{
		"=== accounts ===",
		"account=0 ak=ak1 sk=*** buckets=[ab, cd, ef]",
		"account=1 ak=ak2 sk=*** buckets=[gh]",
		"bucket=ab start",
		"bucket=ab done scanned=1 versions=0 common_prefixes=0 delete_markers=1 list_failed=0 total_sec=",
		"bucket=gh done scanned=1 versions=0 common_prefixes=0 delete_markers=1 list_failed=0 total_sec=",
		"bucket=gh ok scanned=1 versions=0 common_prefixes=0 delete_markers=1 list_failed=0 total_sec=",
		"=== batch summary ===",
		"bucket=gh ok",
		"buckets=4 ok=4 not_ok=0",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, "sk1") || strings.Contains(log, "sk2") {
		t.Errorf("the run.log of the run shows a secret key:\n%s", log)
	}
	for i, line := range strings.Split(strings.TrimRight(log, "\n"), "\n") {
		if !oneLineWithTime.MatchString(line) {
			t.Errorf("line %d of the run.log does not begin with the time: %q", i+1, line)
		}
	}
}

// -bkt narrows the run to one bucket of the config.
func TestRunOnlyBucket(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{OnlyBucket: "ef"}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := readTestFile(t, filepath.Join(dir, "out", "ef", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of ef = %q, want \"ok\\n\"", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "ab")); !os.IsNotExist(err) {
		t.Errorf("ab was given a directory although only ef was asked for: %v", err)
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	if strings.Contains(log, "bucket=ab start") || !strings.Contains(log, "buckets=1 ok=1 not_ok=0") {
		t.Errorf("the run.log of the run tells another story than one bucket scanned:\n%s", log)
	}
}

// A bucket that is not in the config is refused before anything is scanned.
func TestRunRejectsABucketThatIsNotListed(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	err := run(cfgPath, options{OnlyBucket: "zz"})
	if err == nil || !strings.Contains(err.Error(), `bucket "zz" is not listed in accounts`) {
		t.Errorf("run = %v, want an error that says the bucket is not listed", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "run.log")); !os.IsNotExist(err) {
		t.Errorf("something was written although the bucket is not in the config: %v", err)
	}
}

// A retry file belongs to one bucket, and -retry and -prefix cannot be used
// together.
func TestCheckOptions(t *testing.T) {
	cases := []struct {
		name string
		opts options
		want string
	}{
		{"retry and prefix", options{OnlyBucket: "ab", Prefix: "p/", RetryPath: "r.txt"}, "-retry and -prefix cannot be used together"},
		{"retry without the bucket", options{RetryPath: "r.txt"}, "-retry needs -bkt: a retry file belongs to one bucket"},
		{"resume-dir and prefix", options{ResumeDir: "d", Prefix: "p/"}, "-resume-dir and -prefix cannot be used together"},
		{"resume-dir and retry", options{ResumeDir: "d", RetryPath: "r.txt"}, "-resume-dir and -retry cannot be used together"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := checkOptions(c.opts)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("checkOptions = %v, want an error that says %q", err, c.want)
			}
		})
	}
	for _, opts := range []options{{}, {Prefix: "p/"}, {OnlyBucket: "ab", RetryPath: "r.txt"}, {ResumeDir: "d"}, {ResumeDir: "d", OnlyBucket: "ab"}} {
		if err := checkOptions(opts); err != nil {
			t.Errorf("checkOptions(%+v) = %v, want no error", opts, err)
		}
	}
}

// The storage answered that a bucket cannot be used (here 404): nothing of it
// is scanned, the next buckets are scanned, and the run ends with an error
// that counts the buckets that are not ok.
func TestRunBucketNotScannedDoesNotStopTheBatch(t *testing.T) {
	f, srv := newFakeS3(t)
	f.missing["cd"] = true
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	err := run(cfgPath, options{})
	if err == nil || !strings.Contains(err.Error(), "1 of 4 buckets are not ok") {
		t.Fatalf("run = %v, want an error that says one of four buckets is not ok", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "cd", "delete_markers.txt")); !os.IsNotExist(err) {
		t.Errorf("cd was scanned although the storage said it cannot be used: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "cd", scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("cd got a scan_status.txt although it was not scanned: %v", err)
	}
	// A bucket that cannot be used is not asked for its versioning state.
	for _, req := range f.requests() {
		if req.Versioning && req.Bucket == "cd" {
			t.Errorf("cd was asked for its versioning state although its check failed: %+v", req)
		}
	}
	for _, bkt := range []string{"ef", "gh"} {
		if got := readTestFile(t, filepath.Join(dir, "out", bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	// The reason is on the line that tells the bucket was not scanned, and once
	// more in the summary of the run.
	if got := strings.Count(log, "bucket=cd not_scanned err="); got != 2 {
		t.Errorf("the run.log of the run tells why cd was not scanned %d times, want 2: once when the bucket is done and once in the summary:\n%s", got, log)
	}
	if !strings.Contains(log, "buckets=4 ok=3 not_ok=1") {
		t.Errorf("the run.log of the run has no line with the count of the buckets:\n%s", log)
	}
}

// The storage did not answer at all: the run stops with that error. It is not
// counted as a bucket that was not scanned, and no other bucket is started.
func TestRunStopsWhenTheStorageCannotBeReached(t *testing.T) {
	_, srv := newFakeS3(t)
	addr := srv.Listener.Addr().String()
	srv.Close()
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, addr, twoAccounts, dir)
	err := run(cfgPath, options{})
	if err == nil || strings.Contains(err.Error(), "buckets are not ok") {
		t.Fatalf("run = %v, want the error of the unreachable storage", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "cd")); !os.IsNotExist(err) {
		t.Errorf("cd was started although the storage cannot be reached: %v", err)
	}
}

// Listing requests of a bucket fail: the bucket ends as failed, its
// list_failed.txt names where to go on, the other buckets are not held up,
// and the run ends with an error.
func TestRunBucketWithFailedListingsIsFailed(t *testing.T) {
	for _, listType := range []string{"1", "2"} {
		t.Run("list_type "+listType, func(t *testing.T) {
			f, srv := newFakeS3(t)
			f.fail["bad"] = true
			dir := t.TempDir()
			body := "endpoints:\n  - " + srv.Listener.Addr().String() + "\nscheme: http\n" +
				accountsOf("good", "bad") + "list_type: " + listType + "\nmax_keys: 500\nlist_concurrency: 1\n" +
				"output_dir: " + filepath.Join(dir, "out") + "\noutput_dir_timestamp: false\n"
			cfgPath := filepath.Join(dir, "config.yaml")
			if err := os.WriteFile(cfgPath, []byte(body), 0644); err != nil {
				t.Fatal(err)
			}
			err := run(cfgPath, options{})
			if err == nil || !strings.Contains(err.Error(), "1 of 2 buckets are not ok") {
				t.Fatalf("run = %v, want an error that says one of two buckets is not ok", err)
			}
			bad := filepath.Join(dir, "out", "bad")
			if got := readTestFile(t, filepath.Join(bad, scanStatusName)); got != "failed\n" {
				t.Errorf("scan_status.txt of bad = %q, want \"failed\\n\"", got)
			}
			if got := readTestFile(t, filepath.Join(bad, listFailedName)); got != "\x1f\x1f\n" {
				t.Errorf("list_failed.txt of bad = %q, want one row for the root prefix", got)
			}
			if got := readTestFile(t, filepath.Join(dir, "out", "good", scanStatusName)); got != "ok\n" {
				t.Errorf("scan_status.txt of good = %q, want \"ok\\n\"", got)
			}
			log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
			if want := "bucket=bad failed scanned=0 versions=0 common_prefixes=0 delete_markers=0 list_failed=1 total_sec="; !strings.Contains(log, want) {
				t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
			}
		})
	}
}

// A run that scans a bucket from the top into a directory that already holds
// its results removes them first: one bucket's file holds one scan.
func TestRunFromTheTopReplacesOldResults(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	ab := filepath.Join(dir, "out", "ab")
	writeFile(t, filepath.Join(ab, deleteMarkersName), "old\n")
	writeFile(t, filepath.Join(ab, listFailedName), "\x1f\x1f\n")
	writeFile(t, filepath.Join(ab, scanStatusName), "failed\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab"), dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(ab, deleteMarkersName)), markerRow("ab"); got != want {
		t.Errorf("delete_markers.txt of ab = %q, want only the row of this scan %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(ab, listFailedName)); !os.IsNotExist(err) {
		t.Errorf("the old list_failed.txt of ab is still there: %v", err)
	}
}

// -retry goes on from a file of failed positions: what was scanned before it
// stays in the results.
func TestRunRetryAppendsWithOutDeletingOldResults(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	bucketDir := filepath.Join(dir, "out", "testbucket")
	writeFile(t, filepath.Join(bucketDir, deleteMarkersName), "testbucket\x1fold.txt\x1fdm-old\n")
	writeFile(t, filepath.Join(dir, "retry.txt"), "sub%2F\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), testAccounts, dir)
	if err := run(cfgPath, options{OnlyBucket: "testbucket", RetryPath: filepath.Join(dir, "retry.txt")}); err != nil {
		t.Fatalf("run: %v", err)
	}
	want := "testbucket\x1fold.txt\x1fdm-old\n" + markerRow("testbucket")
	if got := readTestFile(t, filepath.Join(bucketDir, deleteMarkersName)); got != want {
		t.Errorf("delete_markers.txt = %q, want %q", got, want)
	}
}

// writeFile 把 content 写到 path，需要的目录一并建出来。
func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

// The first round cannot list one bucket. The second round, with -resume-dir,
// lists only that bucket and every bucket ends ok.
func TestRunResumeFinishesWhatTheFirstRoundCouldNot(t *testing.T) {
	f, srv := newFakeS3(t)
	f.fail["ef"] = true
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	out := filepath.Join(dir, "out")
	err := run(cfgPath, options{})
	want := "1 of 4 buckets are not ok; to finish them run again with -resume-dir " + out
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("run = %v, want an error that says %q", err, want)
	}
	f.mu.Lock()
	delete(f.fail, "ef")
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: out}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	var listed []string
	for _, req := range f.requests() {
		if req.List {
			listed = append(listed, req.Bucket)
		}
	}
	if got := strings.Join(listed, ","); got != "ef" {
		t.Errorf("the resumed run listed %s, want only ef", got)
	}
	for _, bkt := range []string{"ab", "cd", "ef", "gh"} {
		if got := readTestFile(t, filepath.Join(out, bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
	}
	log := readTestFile(t, filepath.Join(out, "run.log"))
	for _, want := range []string{"bucket=ab skipped", "bucket=ef done scanned=1 versions=0 common_prefixes=0 delete_markers=1 list_failed=0 total_sec=", "buckets=4 ok=4 not_ok=0"} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
	// A bucket skipped because an earlier round of this directory finished it
	// is "skipped" in the summary too. It must not be shown with numbers of
	// zero: that reads as a bucket without delete markers.
	summary := summaryLines(t, log[strings.LastIndex(log, "=== accounts ==="):])
	if !slices.Contains(summary, "bucket=ab skipped") {
		t.Errorf("the summary of the resume does not say that ab was skipped:\n%s", strings.Join(summary, "\n"))
	}
	for _, line := range summary {
		if strings.HasPrefix(line, "bucket=ab ok") {
			t.Errorf("the summary of the resume shows ab as scanned in this round: %q", line)
		}
	}
}

// A bucket that ended failed is listed again only from the positions in its
// list_failed.txt. What is found is appended to the results of the first round.
func TestRunResumeContinuesAFailedBucket(t *testing.T) {
	f, srv := newFakeS3(t)
	dir := t.TempDir()
	ef := filepath.Join(dir, "out", "ef")
	writeFile(t, filepath.Join(dir, "out", "run.log"), "2026/12/14 10:30:00 === accounts ===\n")
	writeFile(t, filepath.Join(ef, scanStatusName), "failed\n")
	writeFile(t, filepath.Join(ef, listFailedName), "sub%2F\n")
	writeFile(t, filepath.Join(ef, deleteMarkersName), "ef\x1fold.txt\x1fdm-old\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ef"), dir)
	if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out")}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(ef, deleteMarkersName)), "ef\x1fold.txt\x1fdm-old\n"+markerRow("ef"); got != want {
		t.Errorf("delete_markers.txt of ef = %q, want %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(ef, listFailedName)); !os.IsNotExist(err) {
		t.Errorf("list_failed.txt of ef is still there after the positions were scanned: %v", err)
	}
	reqs := f.requests()
	if last := reqs[len(reqs)-1]; !last.List || last.Prefix != "sub/" {
		t.Errorf("the last request was %+v, want the listing of the failed position sub/", last)
	}
}

// A bucket without a scan_status.txt was not finished: it is scanned from the
// top, and what the interrupted round left is removed first. With -bkt only
// that bucket is resumed.
func TestRunResumeRescansABucketThatWasNotFinished(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "out", "run.log"), "2026/12/14 10:30:00 === accounts ===\n")
	writeFile(t, filepath.Join(dir, "out", "cd", deleteMarkersName), "old\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("cd", "ef"), dir)
	if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out"), OnlyBucket: "cd"}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(dir, "out", "cd", deleteMarkersName)), markerRow("cd"); got != want {
		t.Errorf("delete_markers.txt of cd = %q, want only the row of this scan %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "ef")); !os.IsNotExist(err) {
		t.Errorf("ef was resumed although only cd was asked for: %v", err)
	}
}

// A scan_status.txt that is not one of the two words the tool writes, or one
// that says failed while list_failed.txt is gone or holds no position: the
// bucket is scanned from the top like a bucket that was not finished.
func TestRunResumeRescansABucketWithAnUnusableStatus(t *testing.T) {
	cases := []struct {
		name            string
		status          string
		emptyListFailed bool // 再建一个空的 list_failed.txt
	}{
		{"an empty status file", "", false},
		{"another word", "oops\n", false},
		{"failed without list_failed.txt", "failed\n", false},
		{"failed with an empty list_failed.txt", "failed\n", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, srv := newFakeS3(t)
			dir := t.TempDir()
			ab := filepath.Join(dir, "out", "ab")
			writeFile(t, filepath.Join(dir, "out", "run.log"), "2026/12/14 10:30:00 === accounts ===\n")
			writeFile(t, filepath.Join(ab, scanStatusName), c.status)
			if c.emptyListFailed {
				writeFile(t, filepath.Join(ab, listFailedName), "")
			}
			writeFile(t, filepath.Join(ab, deleteMarkersName), "old\n")
			cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab"), dir)
			if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out")}); err != nil {
				t.Fatalf("resume: %v", err)
			}
			if got, want := readTestFile(t, filepath.Join(ab, deleteMarkersName)), markerRow("ab"); got != want {
				t.Errorf("delete_markers.txt of ab = %q, want only the row of this scan %q", got, want)
			}
		})
	}
}

// -resume-dir names the directory of a run: one that does not exist, or an empty
// directory, is refused before anything is scanned.
func TestRunResumeRejectsADirectoryThatIsNotARun(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	empty := filepath.Join(dir, "empty")
	if err := os.Mkdir(empty, 0755); err != nil {
		t.Fatal(err)
	}
	cases := []struct{ path, want string }{
		{filepath.Join(dir, "nope"), ": not a directory"},
		{empty, ": not the directory of a run"},
	}
	for _, c := range cases {
		err := run(cfgPath, options{ResumeDir: c.path})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("run with -resume-dir %s = %v, want an error that says %q", c.path, err, c.want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "out")); !os.IsNotExist(err) {
		t.Errorf("something was written although -resume-dir names no run: %v", err)
	}
}

// The directory of one bucket of a run has a run.log of its own. Given to
// -resume-dir, it would be taken for the directory of the run and every bucket
// would be scanned from the top into it, while the real run stays unfinished.
func TestRunResumeRejectsTheDirectoryOfOneBucket(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	ab := filepath.Join(dir, "out", "ab")
	writeFile(t, filepath.Join(ab, "run.log"), "2026/12/14 10:35:20 === config ===\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd"), dir)
	err := run(cfgPath, options{ResumeDir: ab})
	if err == nil || !strings.Contains(err.Error(), "-resume-dir "+ab+": not the directory of a run") {
		t.Errorf("run = %v, want an error that says the directory is not the one of a run", err)
	}
	if _, err := os.Stat(filepath.Join(ab, "ab")); !os.IsNotExist(err) {
		t.Errorf("the bucket was scanned into its own directory: %v", err)
	}
}

// writeConfigOfListType 写一份配置，和 writeBatchConfig 写的只差 list_type。
func writeConfigOfListType(t *testing.T, endpoint, accounts, listType string, dir string) string {
	t.Helper()
	body := "endpoints:\n  - " + endpoint + "\nscheme: http\n" + accounts +
		"list_type: " + listType + "\nmax_keys: 500\nlist_concurrency: 1\n" +
		"output_dir: " + filepath.Join(dir, "out") + "\noutput_dir_timestamp: false\n"
	p := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
	return p
}

// A run stops with the error of the listing when the listing refuses its
// starting positions. The bucket is not recorded as failed: it has no failed
// position to go on from, and the error says what to do instead.
func TestARunStopsWhenTheListingRefusesItsPositions(t *testing.T) {
	f, srv := newFakeS3(t)
	dir := t.TempDir()
	ab := filepath.Join(dir, "out", "ab")
	writeFile(t, filepath.Join(ab, deleteMarkersName), "old\n")
	writeFile(t, filepath.Join(dir, "retry.txt"), "a%2F\nb%2F\n")
	cfgPath := writeConfigOfListType(t, srv.Listener.Addr().String(), accountsOf("ab"), "1", dir)
	err := run(cfgPath, options{OnlyBucket: "ab", RetryPath: filepath.Join(dir, "retry.txt")})
	if err == nil || !strings.Contains(err.Error(), "mode 1 does not support -retry (multiple prefixes)") {
		t.Fatalf("run = %v, want the error of the listing", err)
	}
	if _, err := os.Stat(filepath.Join(ab, scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("the bucket got a scan_status.txt although its listing never started: %v", err)
	}
	if got := readTestFile(t, filepath.Join(ab, deleteMarkersName)); got != "old\n" {
		t.Errorf("delete_markers.txt of ab = %q, want it left as it was", got)
	}
	for _, req := range f.requests() {
		if req.List {
			t.Errorf("a listing request was sent although the positions were refused: %+v", req)
		}
	}
}

// The same refusal during -resume-dir comes before anything of the bucket is
// removed: its failed positions are still there once the run can go on.
func TestRunResumeRefusesBeforeTouchingABucketItCannotGoOnWith(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	ab := filepath.Join(dir, "out", "ab")
	writeFile(t, filepath.Join(dir, "out", "run.log"), "2026/12/14 10:30:00 === accounts ===\n")
	writeFile(t, filepath.Join(ab, scanStatusName), "failed\n")
	writeFile(t, filepath.Join(ab, listFailedName), "a%2F\nb%2F\n")
	writeFile(t, filepath.Join(ab, deleteMarkersName), "old\n")
	cfgPath := writeConfigOfListType(t, srv.Listener.Addr().String(), accountsOf("ab"), "1", dir)
	err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out")})
	if err == nil || !strings.Contains(err.Error(), "mode 1 does not support -retry (multiple prefixes)") {
		t.Fatalf("resume = %v, want the error of the listing", err)
	}
	if got := readTestFile(t, filepath.Join(ab, scanStatusName)); got != "failed\n" {
		t.Errorf("scan_status.txt of ab = %q, want it left as it was", got)
	}
	if got := readTestFile(t, filepath.Join(ab, listFailedName)); got != "a%2F\nb%2F\n" {
		t.Errorf("list_failed.txt of ab = %q, want it left as it was", got)
	}
	if got := readTestFile(t, filepath.Join(ab, deleteMarkersName)); got != "old\n" {
		t.Errorf("delete_markers.txt of ab = %q, want it left as it was", got)
	}
}

// Why the listing of a bucket stopped reaches the terminal and the run.log of
// the bucket, not only list_failed.log.
func TestABucketWhoseListingStoppedSaysWhy(t *testing.T) {
	f, srv := newFakeS3(t)
	f.fail["ab"] = true
	dir := t.TempDir()
	cfgPath := writeConfigOfListType(t, srv.Listener.Addr().String(), accountsOf("ab"), "1", dir)
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	if err := runBatch(cfg, options{}, io.Discard, &stderr); err == nil {
		t.Fatal("runBatch returned nil, want an error because the bucket is not ok")
	}
	for _, where := range []struct{ name, text string }{
		{"the terminal", stderr.String()},
		{"the run.log of the bucket", readTestFile(t, filepath.Join(dir, "out", "ab", "run.log"))},
	} {
		if !strings.Contains(where.text, "the listing stopped") || !strings.Contains(where.text, "boom") {
			t.Errorf("%s does not say why the listing stopped:\n%s", where.name, where.text)
		}
	}
}

// scan_status.txt says ok only for results that were written, and failed only
// for a listing that has positions to go on from. An error of the listing
// without a failed position is not a state of the bucket: it is returned.
func TestScanStatusNeedsWrittenResults(t *testing.T) {
	disk := errors.New("disk full")
	if status, err := scanStatus(nil, 0, disk); status != "" || !errors.Is(err, disk) {
		t.Errorf("scanStatus(nil, 0, disk full) = %q, %v; want no status and the error", status, err)
	}
	refused := errors.New("mode 1 does not support -retry (multiple prefixes)")
	if status, err := scanStatus(refused, 0, nil); status != "" || !errors.Is(err, refused) {
		t.Errorf("scanStatus(refused, 0, nil) = %q, %v; want no status and the error", status, err)
	}
	if status, err := scanStatus(refused, 1, nil); status != statusFailed || err != nil {
		t.Errorf("scanStatus(refused, 1, nil) = %q, %v; want failed and no error", status, err)
	}
	if status, err := scanStatus(nil, 0, nil); status != statusOK || err != nil {
		t.Errorf("scanStatus(nil, 0, nil) = %q, %v; want ok and no error", status, err)
	}
	if status, err := scanStatus(nil, 12, nil); status != statusFailed || err != nil {
		t.Errorf("scanStatus(nil, 12, nil) = %q, %v; want failed and no error", status, err)
	}
}

// With the default output_dir_timestamp the directory of a run carries a time
// that nobody knows beforehand. The error of the run names it, and -resume-dir
// takes the directory from there.
func TestRunResumeTakesTheDirectoryTheErrorNames(t *testing.T) {
	f, srv := newFakeS3(t)
	f.missing["cd"] = true
	dir := t.TempDir()
	body := "endpoints:\n  - " + srv.Listener.Addr().String() + "\nscheme: http\n" + accountsOf("ab", "cd") +
		"list_type: 2\nmax_keys: 500\nlist_concurrency: 1\noutput_dir: " + filepath.Join(dir, "out") + "\n"
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
	err := run(cfgPath, options{})
	const advice = "to finish them run again with -resume-dir "
	if err == nil || !strings.Contains(err.Error(), advice) {
		t.Fatalf("run = %v, want an error that names the directory for -resume-dir", err)
	}
	runDir := err.Error()[strings.Index(err.Error(), advice)+len(advice):]
	if !strings.HasPrefix(filepath.Base(runDir), "out_") {
		t.Errorf("the error names %q, want a directory with a timestamp under %s", runDir, dir)
	}
	f.mu.Lock()
	delete(f.missing, "cd")
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: runDir}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	for _, bkt := range []string{"ab", "cd"} {
		if got := readTestFile(t, filepath.Join(runDir, bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
	}
}

// A message that spans several lines takes one line in the log of the run.
func TestErrorOnOneLine(t *testing.T) {
	if got, want := errorOnOneLine(errors.New("first\nsecond\r\nthird")), "first second third"; got != want {
		t.Errorf("errorOnOneLine = %q, want %q", got, want)
	}
}

// A bucket that is listed from several positions says how many there are and
// does not name a flag: -retry is not the only way to get several positions.
func TestABucketListedFromSeveralPositionsSaysHowMany(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	ef := filepath.Join(dir, "out", "ef")
	writeFile(t, filepath.Join(dir, "out", "run.log"), "2026/12/14 10:30:00 === accounts ===\n")
	writeFile(t, filepath.Join(ef, scanStatusName), "failed\n")
	writeFile(t, filepath.Join(ef, listFailedName), "a%2F\nb%2F\nc%2F\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ef"), dir)
	if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out")}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	log := readTestFile(t, filepath.Join(ef, "run.log"))
	if want := `prefix="(3 prefixes)"`; !strings.Contains(log, want) {
		t.Errorf("the run.log of the bucket does not say %s:\n%s", want, log)
	}
	if strings.Contains(log, "-retry") {
		t.Errorf("the run.log of the bucket names -retry although the run was a resume:\n%s", log)
	}
}

// A scan from the top removes the status of the earlier round first and the
// results last. A removal that stops part of the way, because it fails or
// because the process is killed, then leaves a bucket without a status, which
// the next resume scans again. It cannot leave one whose status says ok and
// that has no results.
func TestClearBucketResultsRemovesTheStatusFirst(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, deleteMarkersName), "old\n")
	writeFile(t, filepath.Join(dir, scanStatusName), "ok\n")
	// A directory that cannot be removed stands in for a removal that stops.
	writeFile(t, filepath.Join(dir, listFailedName, "inside"), "")
	if err := clearBucketResults(dir); err == nil {
		t.Fatal("clearBucketResults returned nil, want the error of the removal that failed")
	}
	if _, err := os.Stat(filepath.Join(dir, scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("scan_status.txt is still there after the removal stopped: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, deleteMarkersName)); err != nil {
		t.Errorf("the results were removed before the removal that failed: %v", err)
	}
}

// A bucket whose versioning was never enabled gets no listing request, no
// result file and no scan_status.txt. Enabled and suspended buckets are
// scanned. The answer of every query goes to the run.log of the run.
func TestARunSkipsABucketWhoseVersioningWasNeverEnabled(t *testing.T) {
	f, srv := newFakeS3(t)
	f.versioning["cd"] = ""
	f.versioning["ef"] = "Suspended"
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd", "ef"), dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	for _, req := range f.requests() {
		if req.List && req.Bucket == "cd" {
			t.Errorf("cd was listed although its versioning was never enabled: %+v", req)
		}
	}
	cd := filepath.Join(dir, "out", "cd")
	if _, err := os.Stat(filepath.Join(cd, deleteMarkersName)); !os.IsNotExist(err) {
		t.Errorf("cd got a delete_markers.txt although it was skipped: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cd, scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("cd got a scan_status.txt although it was skipped: %v", err)
	}
	for _, bkt := range []string{"ab", "ef"} {
		if got := readTestFile(t, filepath.Join(dir, "out", bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\": a bucket that is enabled or suspended is scanned", bkt, got)
		}
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{
		"bucket=ab versioning=Enabled",
		"bucket=cd versioning=never_enabled",
		"bucket=ef versioning=Suspended",
		"bucket=cd no_versioning",
		"buckets=3 ok=3 not_ok=0",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
	// A skipped bucket takes one line, like every other bucket.
	if strings.Count(log, "bucket=cd versioning=") != 1 || strings.Contains(log, "bucket=cd skipped") {
		t.Errorf("a skipped bucket should take one line in the run.log of the run:\n%s", log)
	}
	// The run.log of a bucket tells its versioning state. A skipped bucket gets
	// that line and no summary.
	if got := readTestFile(t, filepath.Join(dir, "out", "ab", "run.log")); !strings.Contains(got, "versioning=Enabled") {
		t.Errorf("the run.log of ab does not tell its versioning state:\n%s", got)
	}
	if got := readTestFile(t, filepath.Join(cd, "run.log")); !strings.Contains(got, "versioning=never_enabled") || strings.Contains(got, "=== summary ===") {
		t.Errorf("the run.log of a skipped bucket tells the state and holds no summary; cd has:\n%s", got)
	}

	// Only that bucket asked for: nothing is listed and the run is a success.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{OnlyBucket: "cd"}); err != nil {
		t.Fatalf("run with -bkt cd: %v", err)
	}
	for _, req := range f.requests() {
		if req.List {
			t.Errorf("a listing request was sent for a bucket that was skipped: %+v", req)
		}
	}
}

// When the versioning state of a bucket cannot be read, the bucket is not
// scanned and the run.log of the run says why. That is so when the storage
// refuses, answers with a state the tool does not know, or answers 200 with a
// body that is not a VersioningConfiguration: empty, only spaces, or another
// element. The run goes on with the next bucket, and the bucket counts as not
// finished.
func TestABucketIsNotScannedWhenItsVersioningCannotBeRead(t *testing.T) {
	const open = `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`
	cases := []struct{ name, answer string }{
		{"the storage refuses", "err"},
		{"a status the tool does not know", "Paused"},
		{"an empty body", "raw:"},
		{"only spaces", "raw: \n\t "},
		{"another element", `raw:<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`},
		{"a status without a value", "raw:" + open + "<Status></Status></VersioningConfiguration>"},
		{"text that is not XML", "raw:Not Found"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, srv := newFakeS3(t)
			f.versioning["ab"] = c.answer
			dir := t.TempDir()
			cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd"), dir)
			err := run(cfgPath, options{})
			if err == nil || !strings.Contains(err.Error(), "1 of 2 buckets are not ok") {
				t.Fatalf("run = %v, want an error that says one of two buckets is not ok", err)
			}
			for _, req := range f.requests() {
				if req.List && req.Bucket == "ab" {
					t.Errorf("ab was listed although its versioning state is unknown: %+v", req)
				}
			}
			ab := filepath.Join(dir, "out", "ab")
			for _, name := range []string{deleteMarkersName, scanStatusName} {
				if _, err := os.Stat(filepath.Join(ab, name)); !os.IsNotExist(err) {
					t.Errorf("ab has a %s although it was not scanned: %v", name, err)
				}
			}
			if got := readTestFile(t, filepath.Join(dir, "out", "cd", scanStatusName)); got != "ok\n" {
				t.Errorf("scan_status.txt of cd = %q, want \"ok\\n\": the run goes on with the next bucket", got)
			}
			log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
			for _, wrong := range []string{"bucket=ab versioning=Enabled", "bucket=ab versioning=never_enabled"} {
				if strings.Contains(log, wrong) {
					t.Errorf("the run.log of the run claims to know the versioning state of ab:\n%s", log)
				}
			}
			if !strings.Contains(log, "bucket=ab versioning=unknown err=") || !strings.Contains(log, "bucket=ab not_scanned\n") {
				t.Errorf("the run.log of the run does not say that ab was not scanned and why:\n%s", log)
			}
			// The summary of the run says why once more.
			if got := strings.Count(log, "bucket=ab not_scanned err="); got != 1 {
				t.Errorf("the summary does not tell why ab was not scanned: %d lines with the reason, want 1:\n%s", got, log)
			}
		})
	}
}

// Only an answer that is a VersioningConfiguration tells the versioning state
// of a bucket: no Status element means never enabled; Enabled and Suspended
// are returned as they are. Anything else is an error, so that the bucket is
// scanned.
func TestParseVersioningConfiguration(t *testing.T) {
	const open = `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`
	known := []struct{ name, body, want string }{
		{"never enabled", `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`, ""},
		{"enabled", open + "<Status>Enabled</Status></VersioningConfiguration>", "Enabled"},
		{"suspended", open + "<Status>Suspended</Status></VersioningConfiguration>", "Suspended"},
	}
	for _, c := range known {
		t.Run(c.name, func(t *testing.T) {
			got, err := parseVersioningConfiguration([]byte(c.body))
			if err != nil || got != c.want {
				t.Errorf("parseVersioningConfiguration = %q, %v; want %q and no error", got, err, c.want)
			}
		})
	}
	refused := []struct{ name, body string }{
		{"an empty body", ""},
		{"only spaces", " \n\t"},
		{"another element", `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`},
		{"a status without a value", open + "<Status></Status></VersioningConfiguration>"},
		{"a status the tool does not know", open + "<Status>Paused</Status></VersioningConfiguration>"},
		{"text that is not XML", "Not Found"},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			if got, err := parseVersioningConfiguration([]byte(c.body)); err == nil {
				t.Errorf("parseVersioningConfiguration(%q) = %q, nil; want an error", c.body, got)
			}
		})
	}
}

// The line with the versioning state of a bucket goes to the run.log of the
// run as soon as the state is known, not when the whole bucket has been
// scanned: a scan can take hours, and a run that is stopped in the middle
// keeps the line.
func TestTheVersioningLineIsWrittenBeforeTheBucketIsScanned(t *testing.T) {
	f, srv := newFakeS3(t)
	release := make(chan struct{})
	f.blockList = release
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab"), dir)
	done := make(chan error, 1)
	go func() { done <- run(cfgPath, options{}) }()
	var once sync.Once
	defer func() {
		once.Do(func() { close(release) })
		if err := <-done; err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		// The run.log of the run may not exist yet on the first rounds.
		log, _ := os.ReadFile(filepath.Join(dir, "out", "run.log"))
		if strings.Contains(string(log), "bucket=ab versioning=Enabled") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run.log of the run does not tell the versioning state while the listing of ab still waits:\n%s", log)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Asking with -bkt for one bucket that never had versioning is a successful
// run: nothing is listed and the exit code is 0.
func TestABucketThatNeverHadVersioningIsASuccess(t *testing.T) {
	f, srv := newFakeS3(t)
	f.versioning["ab"] = ""
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab"), dir)
	if got := runCommandLine([]string{"-c", cfgPath, "-bkt", "ab"}, &bytes.Buffer{}); got != 0 {
		t.Errorf("runCommandLine = %d, want 0", got)
	}
	for _, req := range f.requests() {
		if req.List {
			t.Errorf("a listing request was sent for a bucket that never had versioning: %+v", req)
		}
	}
}

// When the storage takes the connection but does not answer the versioning
// request in time, the bucket is not scanned: it is reported as not scanned
// with the reason, the run goes on with the next bucket, and it is counted as
// not finished. Listing it would only wait for the same storage again.
func TestABucketIsNotScannedWhenItsVersioningQueryTimesOut(t *testing.T) {
	f, srv := newFakeS3(t)
	f.versioning["ab"] = "hang"
	f.hangVersioning = make(chan struct{})
	t.Cleanup(func() { close(f.hangVersioning) })
	dir := t.TempDir()
	// The client gives up waiting for an answer after one second.
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd"), dir, "response_header_timeout: 1")
	err := run(cfgPath, options{})
	if err == nil || !strings.Contains(err.Error(), "1 of 2 buckets are not ok") {
		t.Fatalf("run = %v, want an error that says one of two buckets is not ok", err)
	}
	for _, req := range f.requests() {
		if req.List && req.Bucket == "ab" {
			t.Errorf("ab was listed although its versioning state could not be read in time: %+v", req)
		}
	}
	ab := filepath.Join(dir, "out", "ab")
	for _, name := range []string{deleteMarkersName, scanStatusName} {
		if _, err := os.Stat(filepath.Join(ab, name)); !os.IsNotExist(err) {
			t.Errorf("ab has a %s although it was not scanned: %v", name, err)
		}
	}
	if got := readTestFile(t, filepath.Join(dir, "out", "cd", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of cd = %q, want \"ok\\n\": the run goes on with the next bucket", got)
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{
		"bucket=ab versioning=unknown err=",
		"bucket=ab not_scanned\n",
		"buckets=2 ok=1 not_ok=1",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
}

// The summary of the run is one line per bucket and tells all there is to know
// without opening the directory of a bucket: a bucket that was scanned with the
// numbers of its own summary, a bucket that was not scanned with the reason why.
func TestTheBatchSummaryCarriesTheNumbersAndTheReasons(t *testing.T) {
	f, srv := newFakeS3(t)
	f.missing["cd"] = true
	f.versioning["ef"] = ""
	f.versioning["gh"] = "err"
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd", "ef", "gh"), dir)
	if err := run(cfgPath, options{}); err == nil {
		t.Fatal("run returned nil, want an error because two buckets were not scanned")
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	const head = "=== batch summary ===\n"
	if !strings.Contains(log, head) {
		t.Fatalf("the run.log of the run has no summary:\n%s", log)
	}
	summary := log[strings.Index(log, head)+len(head):]
	for _, want := range []string{
		" bucket=ab ok scanned=1 versions=0 common_prefixes=0 delete_markers=1 list_failed=0 total_sec=",
		" bucket=cd not_scanned err=operation error S3: HeadBucket",
		" bucket=ef no_versioning\n",
		" bucket=gh not_scanned err=operation error S3: GetBucketVersioning",
		" buckets=4 ok=2 not_ok=2\n",
	} {
		if !strings.Contains(summary, want) {
			t.Errorf("the summary has no line with %q:\n%s", want, summary)
		}
	}
	for i, line := range strings.Split(strings.TrimRight(summary, "\n"), "\n") {
		if !oneLineWithTime.MatchString(line) {
			t.Errorf("line %d of the summary does not begin with the time: %q", i+1, line)
		}
	}
}

// summaryLines returns the summary of a run as the tool wrote it, without the
// time at the beginning of each line and with the seconds replaced by X.
func summaryLines(t *testing.T, log string) []string {
	t.Helper()
	const head = "=== batch summary ===\n"
	if !strings.Contains(log, head) {
		t.Fatalf("the run.log of the run has no summary:\n%s", log)
	}
	var lines []string
	for _, line := range strings.Split(strings.TrimRight(log[strings.Index(log, head):], "\n"), "\n") {
		if strings.HasPrefix(line, "===") {
			lines = append(lines, line) // the heading has no time
			continue
		}
		// Drop the date and the time, which are two words.
		_, line, _ = strings.Cut(line, " ")
		_, line, _ = strings.Cut(line, " ")
		lines = append(lines, totalSeconds.ReplaceAllString(line, "total_sec=X"))
	}
	return lines
}

var totalSeconds = regexp.MustCompile(`total_sec=[0-9.]+`)

const scannedOne = "scanned=1 versions=0 common_prefixes=0 delete_markers=1 list_failed=0 total_sec=X"

// The summary of the run is grouped by account: the line of an account as it
// was written at the beginning of the run, then one line for each of its
// buckets, then the next account.
func TestTheBatchSummaryIsGroupedByAccount(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	want := []string{
		"=== batch summary ===",
		"account=0 ak=ak1 sk=*** buckets=[ab, cd, ef]",
		"bucket=ab ok " + scannedOne,
		"bucket=cd ok " + scannedOne,
		"bucket=ef ok " + scannedOne,
		"account=1 ak=ak2 sk=*** buckets=[gh]",
		"bucket=gh ok " + scannedOne,
		"buckets=4 ok=4 not_ok=0",
	}
	if got := summaryLines(t, readTestFile(t, filepath.Join(dir, "out", "run.log"))); !reflect.DeepEqual(got, want) {
		t.Errorf("the summary is:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// When -bkt names one bucket, the summary holds the line of its account and
// that bucket only.
func TestTheBatchSummaryOfOneBucketNamesItsAccount(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{OnlyBucket: "gh"}); err != nil {
		t.Fatalf("run: %v", err)
	}
	want := []string{
		"=== batch summary ===",
		"account=1 ak=ak2 sk=*** buckets=[gh]",
		"bucket=gh ok " + scannedOne,
		"buckets=1 ok=1 not_ok=0",
	}
	if got := summaryLines(t, readTestFile(t, filepath.Join(dir, "out", "run.log"))); !reflect.DeepEqual(got, want) {
		t.Errorf("the summary is:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A bucket skipped because its versioning was never enabled has no
// scan_status.txt. A resume asks for its versioning again: it is skipped once
// more while the answer is the same, and scanned when versioning was enabled
// in the meantime.
func TestRunResumeChecksVersioningAgain(t *testing.T) {
	f, srv := newFakeS3(t)
	f.fail["ab"] = true
	f.versioning["cd"] = ""
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd"), dir)
	out := filepath.Join(dir, "out")
	if err := run(cfgPath, options{}); err == nil {
		t.Fatal("run returned nil, want an error because ab could not be listed")
	}
	f.mu.Lock()
	delete(f.fail, "ab")
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: out}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	var versioningAsked []string
	for _, req := range f.requests() {
		if req.Versioning {
			versioningAsked = append(versioningAsked, req.Bucket)
		}
	}
	if got := strings.Join(versioningAsked, ","); got != "ab,cd" {
		t.Errorf("the resume asked for the versioning of %s, want ab,cd", got)
	}
	if _, err := os.Stat(filepath.Join(out, "cd", scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("cd got a scan_status.txt although it was skipped again: %v", err)
	}
	// The answer of the second query is in the run.log of the run as well.
	if got := strings.Count(readTestFile(t, filepath.Join(out, "run.log")), "bucket=cd versioning=never_enabled"); got != 2 {
		t.Errorf("the run.log of the run tells the versioning state of cd %d times, want 2: once per run", got)
	}

	f.mu.Lock()
	f.versioning["cd"] = "Enabled"
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: out}); err != nil {
		t.Fatalf("second resume: %v", err)
	}
	if got := readTestFile(t, filepath.Join(out, "cd", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of cd = %q, want \"ok\\n\" once versioning was enabled", got)
	}
}
