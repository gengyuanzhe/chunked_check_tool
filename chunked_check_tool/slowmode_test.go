package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// captureLogs routes the log package's output into a buffer for the length
// of the test and restores the previous writer on cleanup. The log
// package's output is global state, so tests that use it must not call
// t.Parallel().
func captureLogs(t *testing.T) *bytes.Buffer {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(old) })
	return &buf
}

// TestSlowModeWaitsOnlyOnceItHasFailedEnoughInARow — the wait only kicks in
// from the threshold-th consecutive failure on; below it a failed request
// costs nothing extra.
func TestSlowModeWaitsOnlyOnceItHasFailedEnoughInARow(t *testing.T) {
	s := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	for i := 1; i <= 2; i++ {
		s.failed(fakeS3Err(503, "SlowDown", "", ""))
		start := time.Now()
		s.wait()
		if took := time.Since(start); took >= 100*time.Millisecond {
			t.Errorf("wait after failure %d of 3 took %v, want < 100ms", i, took)
		}
	}
	s.failed(fakeS3Err(503, "SlowDown", "", ""))
	start := time.Now()
	s.wait()
	if took := time.Since(start); took < 100*time.Millisecond {
		t.Errorf("wait after 3 failures in a row took %v, want >= 100ms", took)
	}
}

// TestSlowModeOneSuccessEndsIt — one success resets the count: the worker
// stops waiting immediately, and it takes threshold new failures in a row
// (not threshold total) to put it back in slow mode.
func TestSlowModeOneSuccessEndsIt(t *testing.T) {
	s := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	for i := 0; i < 3; i++ {
		s.failed(fakeS3Err(503, "SlowDown", "", ""))
	}
	s.succeeded()
	start := time.Now()
	s.wait()
	if took := time.Since(start); took >= 100*time.Millisecond {
		t.Errorf("wait right after a success took %v, want < 100ms", took)
	}
	s.failed(fakeS3Err(503, "SlowDown", "", ""))
	s.failed(fakeS3Err(503, "SlowDown", "", ""))
	start = time.Now()
	s.wait()
	if took := time.Since(start); took >= 100*time.Millisecond {
		t.Errorf("wait after 2 of 3 failures took %v, want < 100ms", took)
	}
	s.failed(fakeS3Err(503, "SlowDown", "", ""))
	start = time.Now()
	s.wait()
	if took := time.Since(start); took < 100*time.Millisecond {
		t.Errorf("wait after the third failure in a row took %v, want >= 100ms", took)
	}
}

// TestNewSlowModeIsOffWithoutAThreshold — a Config with no failure threshold
// (anything a Config built without LoadConfig leaves at 0) gets nil, and
// every slowMode method on nil does nothing. With a threshold, the worker's
// node is its index reduced modulo the endpoint count.
func TestNewSlowModeIsOffWithoutAThreshold(t *testing.T) {
	nodes := newNodeStatus([]string{"a", "b", "c"})
	if s := newSlowMode(&Config{}, nodes, 0, "check-0"); s != nil {
		t.Errorf("newSlowMode without a threshold = %+v, want nil (no slow mode)", s)
	}
	var s *slowMode
	s.failed(fakeS3Err(503, "SlowDown", "", ""))
	s.succeeded()
	s.wait()
	s = newSlowMode(&Config{FailureThreshold: 3, Endpoints: []string{"a", "b", "c"}}, nodes, 4, "check-4")
	if s.nodeIdx != 1 {
		t.Errorf("newSlowMode(3 endpoints, workerIdx 4).nodeIdx = %d, want 1", s.nodeIdx)
	}
}

// TestSlowModeLogsTheNodeWhenItIsIsolatedAndWhenItRecovers — the first
// worker on a node to enter slow mode logs one line naming the node; a
// second worker entering logs nothing (the node is already isolated); the
// node recovers only when its last slow worker succeeds, and that logs one
// line. Counts() follows the same transitions.
func TestSlowModeLogsTheNodeWhenItIsIsolatedAndWhenItRecovers(t *testing.T) {
	logs := captureLogs(t)
	nodes := newNodeStatus([]string{"10.0.0.5:9000"})
	cfg := &Config{FailureThreshold: 3, Endpoints: []string{"10.0.0.5:9000"}}
	s0 := newSlowMode(cfg, nodes, 0, "check-0")
	s7 := newSlowMode(cfg, nodes, 7, "check-7")

	if got := nodes.Counts(); got != (NodeStatus{OK: 1, Total: 1}) {
		t.Errorf("initial Counts = %+v, want {OK: 1, Total: 1}", got)
	}
	for i := 0; i < 3; i++ {
		s0.failed(fakeS3Err(503, "ServiceUnavailable", "", ""))
	}
	wantIsolated := "node 10.0.0.5:9000 isolated: worker check-0 failed 3 times in a row (last error: 503 ServiceUnavailable)"
	if n := strings.Count(logs.String(), wantIsolated); n != 1 {
		t.Errorf("isolated line appears %d times, want 1; logs:\n%s", n, logs.String())
	}
	if got := nodes.Counts(); got != (NodeStatus{OK: 0, Total: 1}) {
		t.Errorf("Counts with one worker in slow mode = %+v, want {OK: 0, Total: 1}", got)
	}
	for i := 0; i < 3; i++ {
		s7.failed(fakeS3Err(503, "ServiceUnavailable", "", ""))
	}
	if n := strings.Count(logs.String(), " isolated: "); n != 1 {
		t.Errorf("the same node logged %d isolated lines, want 1; logs:\n%s", n, logs.String())
	}
	s0.succeeded()
	if strings.Contains(logs.String(), "recovered") {
		t.Errorf("node recovered while check-7 is still in slow mode; logs:\n%s", logs.String())
	}
	s7.succeeded()
	wantRecovered := "node 10.0.0.5:9000 recovered: worker check-7 succeeded"
	if n := strings.Count(logs.String(), wantRecovered); n != 1 {
		t.Errorf("recovered line appears %d times, want 1; logs:\n%s", n, logs.String())
	}
	if got := nodes.Counts(); got != (NodeStatus{OK: 1, Total: 1}) {
		t.Errorf("Counts after every worker recovered = %+v, want {OK: 1, Total: 1}", got)
	}
}

// TestNodeStatusCountsEachNodeOnItsOwn — a node is isolated from its first
// slow worker to its last one leaving; other nodes are unaffected.
func TestNodeStatusCountsEachNodeOnItsOwn(t *testing.T) {
	nodes := newNodeStatus([]string{"a", "b", "c"})
	if got := nodes.Counts(); got != (NodeStatus{OK: 3, Total: 3}) {
		t.Errorf("initial Counts = %+v, want {OK: 3, Total: 3}", got)
	}
	nodes.enter(1)
	nodes.enter(1)
	if got := nodes.Counts(); got != (NodeStatus{OK: 2, Total: 3}) {
		t.Errorf("Counts after two workers on node 1 enter = %+v, want {OK: 2, Total: 3}", got)
	}
	nodes.leave(1)
	if got := nodes.Counts(); got != (NodeStatus{OK: 2, Total: 3}) {
		t.Errorf("Counts after one of them leaves = %+v, want {OK: 2, Total: 3}", got)
	}
	nodes.leave(1)
	if got := nodes.Counts(); got != (NodeStatus{OK: 3, Total: 3}) {
		t.Errorf("Counts after the last one leaves = %+v, want {OK: 3, Total: 3}", got)
	}
}

// TestNodeStatusLogsOnceWhenWorkersOnOneNodeEnterTogether — when several
// workers on one node enter (or leave) slow mode at the same time, exactly
// one of the transitions is the isolating (or recovering) one, so the log
// line is written once no matter how the operations interleave.
func TestNodeStatusLogsOnceWhenWorkersOnOneNodeEnterTogether(t *testing.T) {
	nodes := newNodeStatus([]string{"a"})
	var isolations, recoveries atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if nodes.enter(0) {
				isolations.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := isolations.Load(); n != 1 {
		t.Errorf("%d of 8 concurrent enters reported the node isolated, want 1", n)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if nodes.leave(0) {
				recoveries.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := recoveries.Load(); n != 1 {
		t.Errorf("%d of 8 concurrent leaves reported the node recovered, want 1", n)
	}
}

// TestSlowModeErrCountsOnlyNodeFaults — only a node in trouble counts toward
// slow mode: a request that got no HTTP response at all (a timeout, a
// refused or broken connection) or a 5xx answer. A 4xx answer is a node
// that is up and refuses this one request — a 404 says the object is gone,
// a 403 that it may not be read — so it does not count.
func TestSlowModeErrCountsOnlyNodeFaults(t *testing.T) {
	err500 := fakeS3Err(500, "InternalError", "", "")
	err503 := fakeS3Err(503, "SlowDown", "", "")
	err507 := fakeS3Err(507, "InsufficientStorage", "", "")
	dial := errors.New("dial tcp 10.0.0.5:9000: connect: connection refused")
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"nil", nil, nil},
		{"404 NoSuchKey", fakeS3Err(404, "NoSuchKey", "", ""), nil},
		{"403 AccessDenied", fakeS3Err(403, "AccessDenied", "", ""), nil},
		{"400 BadRequest", fakeS3Err(400, "BadRequest", "", ""), nil},
		{"416 InvalidRange", fakeS3Err(416, "InvalidRange", "", ""), nil},
		{"500 InternalError", err500, err500},
		{"503 SlowDown", err503, err503},
		{"507 InsufficientStorage", err507, err507},
		{"deadline exceeded", context.DeadlineExceeded, context.DeadlineExceeded},
		{"dial refused", dial, dial},
	}
	for _, tc := range cases {
		if got := slowModeErr(tc.err); got != tc.want {
			t.Errorf("slowModeErr(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestErrorSummaryNamesTheStatusOrTheText — an error carrying an HTTP
// response is summarized as "<status> <S3 code>"; anything else falls back
// to its own text.
func TestErrorSummaryNamesTheStatusOrTheText(t *testing.T) {
	if got := errorSummary(fakeS3Err(503, "ServiceUnavailable", "", "")); got != "503 ServiceUnavailable" {
		t.Errorf("errorSummary(503 ServiceUnavailable) = %q, want %q", got, "503 ServiceUnavailable")
	}
	dial := errors.New("dial tcp 10.0.0.5:9000: connect: connection refused")
	if got := errorSummary(dial); got != dial.Error() {
		t.Errorf("errorSummary(dial error) = %q, want %q", got, dial.Error())
	}
}

// callLog is the shared part of the runWorker test doubles (the later tasks
// of this plan wrap other methods on top of it): it records when each
// request arrived and hands out the scripted errors in order.
type callLog struct {
	// errs holds one error per request, in order; nil means the request
	// succeeds, and once the script has run out no request errors either.
	errs  []error
	mu    sync.Mutex
	times []time.Time
}

// arrive records that a request arrived now and returns the scripted error
// for it: nil once the script has run out.
func (l *callLog) arrive() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.times = append(l.times, time.Now())
	if len(l.errs) == 0 {
		return nil
	}
	err := l.errs[0]
	l.errs = l.errs[1:]
	return err
}

// recorded returns when the requests arrived so far, in order.
func (l *callLog) recorded() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Time(nil), l.times...)
}

// rangeGetRecorder is the S3API double of the check-worker tests: a FakeS3
// whose RangeGetAt goes through the callLog — every call is recorded, and
// answered with the scripted error or, once the script has run out, with the
// FakeS3's own answer.
type rangeGetRecorder struct {
	*FakeS3
	log *callLog
}

func (r *rangeGetRecorder) RangeGetAt(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := r.log.arrive(); err != nil {
		return nil, err
	}
	return r.FakeS3.RangeGetAt(ctx, key, offset, length)
}

var _ S3API = (*rangeGetRecorder)(nil)

// headRecorder is the S3API double of the backup-worker tests: a FakeS3
// whose HeadObject goes through the callLog — every call is recorded, and
// answered with the scripted error or, once the script has run out, with
// the FakeS3's own answer.
type headRecorder struct {
	*FakeS3
	log *callLog
}

func (r *headRecorder) HeadObject(ctx context.Context, key string) (ObjectHead, error) {
	if err := r.log.arrive(); err != nil {
		return ObjectHead{}, err
	}
	return r.FakeS3.HeadObject(ctx, key)
}

var _ S3API = (*headRecorder)(nil)

// listPageRecorder is the S3API double of the list-worker tests: a FakeS3
// whose ListPage goes through the callLog — every call is recorded, and
// answered with the scripted error or, once the script has run out, with
// the FakeS3's own answer. The tests give the FakeS3 no objects, so a
// scripted nil is an empty page: the prefix is done in one request.
type listPageRecorder struct {
	*FakeS3
	log *callLog
}

func (r *listPageRecorder) ListPage(ctx context.Context, prefix, marker string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	if err := r.log.arrive(); err != nil {
		return nil, nil, "", err
	}
	return r.FakeS3.ListPage(ctx, prefix, marker, delim, maxKeys)
}

var _ S3API = (*listPageRecorder)(nil)

// gapsBetween labels the gap between each pair of neighbouring request
// times: "short" when it is under interval, "wait" when it is at least
// interval — the wait a worker in slow mode added between two requests.
func gapsBetween(times []time.Time, interval time.Duration) []string {
	if len(times) < 2 {
		return nil
	}
	gaps := make([]string, 0, len(times)-1)
	for i := 1; i < len(times); i++ {
		if times[i].Sub(times[i-1]) < interval {
			gaps = append(gaps, "short")
		} else {
			gaps = append(gaps, "wait")
		}
	}
	return gaps
}

// runCheckWorkerOver pushes the tasks through one check worker — the
// synchronous runWorker the tests stand in for the goroutine run() starts —
// then closes the output so the result files are on disk. Every RangeGetAt
// is recorded in the callLog and answered per errs. It returns the request
// log and the stats the worker filled.
func runCheckWorkerOver(t *testing.T, cfg *Config, errs []error, slow *slowMode, tasks []VerifyTask) (*callLog, *Stats) {
	t.Helper()
	out, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatalf("NewOutput: %v", err)
	}
	s := NewStats()
	reqs := &callLog{errs: errs}
	c := NewChecker(&rangeGetRecorder{FakeS3: &FakeS3{}, log: reqs}, out, s, cfg)
	ch := make(chan VerifyTask, len(tasks))
	for _, task := range tasks {
		ch <- task
	}
	close(ch)
	runWorker(ch, c.Handle, nil, 0, slow)
	if err := out.Close(); err != nil {
		t.Fatalf("close output: %v", err)
	}
	return reqs, s
}

// runBackupWorkerOver pushes the tasks through one backup worker — the
// synchronous runWorker the tests stand in for the goroutine runBackup
// starts — then closes the output so the result files are on disk. Every
// HeadObject is recorded in the callLog and answered per errs, or by the
// FakeS3 itself once the script has run out. It returns the request log
// and the stats the worker filled.
func runBackupWorkerOver(t *testing.T, f *FakeS3, errs []error, slow *slowMode, tasks []BackupTask) (*callLog, *Stats) {
	t.Helper()
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, BackupOutputDir: dir, BackupBucket: "dstbucket"}
	out, err := NewBackupOutput(cfg, "mybucket")
	if err != nil {
		t.Fatalf("NewBackupOutput: %v", err)
	}
	s := NewStats()
	reqs := &callLog{errs: errs}
	c := NewBackupChecker(&headRecorder{FakeS3: f, log: reqs}, newBackupTwin(f), out, s, cfg)
	ch := make(chan BackupTask, len(tasks))
	for _, task := range tasks {
		ch <- task
	}
	close(ch)
	runWorker(ch, c.Handle, nil, 0, slow)
	if err := out.Close(); err != nil {
		t.Fatalf("close output: %v", err)
	}
	return reqs, s
}

// runOneListWorker seeds the given number of prefixes and lists them with a
// single worker — the goroutine run() starts, stood up on a Queue, an
// Output, a Stats and a Lister of the test's own — then waits for it to
// finish and drains the object channel. cfg must carry OutputDir (a temp
// dir). It returns the Lister: the tests close its Output when they want
// the result files on disk and read them out of its output directory.
func runOneListWorker(t *testing.T, cfg *Config, s3 S3API, prefixes int) *Lister {
	t.Helper()
	out, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatalf("NewOutput: %v", err)
	}
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	for i := 0; i < prefixes; i++ {
		l.Seed(fmt.Sprintf("pfx-%02d/", i))
	}
	objCh := make(chan VerifyTask, 16)
	var drain sync.WaitGroup
	drain.Add(1)
	go func() {
		defer drain.Done()
		for range objCh {
		}
	}()
	var wg sync.WaitGroup
	wg.Add(1)
	go l.Run(&wg, objCh, 0, s3, nil)
	wg.Wait()
	close(objCh)
	drain.Wait()
	return l
}

// regularTasks builds n one-byte regular objects to feed a check worker.
func regularTasks(n int) []VerifyTask {
	tasks := make([]VerifyTask, 0, n)
	for i := 0; i < n; i++ {
		tasks = append(tasks, VerifyTask{
			Key:  fmt.Sprintf("obj-%d", i),
			ETag: "0123456789abcdef0123456789abcdef",
			Size: 1,
		})
	}
	return tasks
}

// err503s builds a script of n SlowDown errors.
func err503s(n int) []error {
	errs := make([]error, 0, n)
	for i := 0; i < n; i++ {
		errs = append(errs, fakeS3Err(503, "SlowDown", "", ""))
	}
	return errs
}

// TestCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode — the
// verdict and the error Handle returns are exactly what drives the worker's
// slow mode: nodeFailed with the request error when the node failed a
// request (a 5xx, or no answer) and the task landed in check_failed.txt;
// nodeAnswered with a nil error when the node answered — a clean object, or
// a 4xx (a missing object or a refused request still lands in
// check_failed.txt, but the node is up); nodeUntested when the task was
// settled with no request at all (an empty object; a multipart object
// without part offsets in multipart_check_mode 0).
func TestCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode(t *testing.T) {
	cases := []struct {
		name        string
		err         error
		task        VerifyTask
		wantVerdict nodeVerdict
		wantFailed  bool // the object is in check_failed.txt
	}{
		{
			name:        "503 SlowDown",
			err:         fakeS3Err(503, "SlowDown", "", ""),
			task:        VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef", Size: 1},
			wantVerdict: nodeFailed,
			wantFailed:  true,
		},
		{
			name:        "404 NoSuchKey",
			err:         fakeS3Err(404, "NoSuchKey", "", ""),
			task:        VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef", Size: 1},
			wantVerdict: nodeAnswered,
			wantFailed:  true,
		},
		{
			name:        "403 AccessDenied",
			err:         fakeS3Err(403, "AccessDenied", "", ""),
			task:        VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef", Size: 1},
			wantVerdict: nodeAnswered,
			wantFailed:  true,
		},
		{
			name:        "clean object",
			task:        VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef", Size: 1},
			wantVerdict: nodeAnswered,
		},
		{
			name:        "empty object (no request)",
			task:        VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef", Size: 0},
			wantVerdict: nodeUntested,
		},
		{
			name:        "multipart without offsets (no request)",
			task:        VerifyTask{Key: "path/obj", ETag: "0123456789abcdef0123456789abcdef-2", IsMultipart: true, Size: 10},
			wantVerdict: nodeUntested,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := &Config{OutputDir: dir, IsCheck: true}
			out, err := NewOutput(cfg, "test-bkt", FileInputNone)
			if err != nil {
				t.Fatalf("NewOutput: %v", err)
			}
			s := NewStats()
			c := NewChecker(&FakeS3{Err: tc.err, Body: []byte("normal object content")}, out, s, cfg)
			verdict, gotErr := c.Handle(tc.task)
			if err := out.Close(); err != nil {
				t.Fatalf("close output: %v", err)
			}
			if verdict != tc.wantVerdict {
				t.Errorf("Handle returned verdict %v, want %v", verdict, tc.wantVerdict)
			}
			if (gotErr != nil) != (tc.wantVerdict == nodeFailed) {
				t.Errorf("Handle returned error %v, want a non-nil one exactly for nodeFailed", gotErr)
			}
			cf, err := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
			if err != nil {
				t.Fatalf("read check_failed.txt: %v", err)
			}
			wantLine := "test-bkt\x1fpath/obj\x1f" + tc.task.ETag + "\x1f_unknown" // the row ends with the owner: none was given
			if tc.wantFailed {
				if line := strings.TrimSpace(string(cf)); line != wantLine {
					t.Errorf("check_failed.txt = %q, want %q", line, wantLine)
				}
			} else if strings.Contains(string(cf), "path/obj") {
				t.Errorf("check_failed.txt = %q, want the object absent", cf)
			}
		})
	}
}

// TestRunCheckWorkerSlowsDownAfterFailuresInARow — five objects whose every
// GET fails with a 503: the first two gaps between requests stay short, and
// from the third failure in a row on (threshold 3) each next request waits a
// full interval first.
func TestRunCheckWorkerSlowsDownAfterFailuresInARow(t *testing.T) {
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	reqs, s := runCheckWorkerOver(t, cfg, err503s(5), slow, regularTasks(5))
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait", "wait"}) {
		t.Errorf("gaps between requests = %v, want [short short wait wait]", got)
	}
	if n := len(reqs.recorded()); n != 5 {
		t.Errorf("requests = %d, want 5 (one per object)", n)
	}
	if got := s.Snapshot().CheckFailed; got != 5 {
		t.Errorf("check_failed = %d, want 5", got)
	}
}

// TestRunCheckWorkerOneSuccessEndsTheSlowMode — three failures in a row put
// the worker in slow mode (the third gap is a wait); the fourth object
// succeeds, which ends it: the fifth request goes out with no wait, and the
// two objects that succeed are counted ok.
func TestRunCheckWorkerOneSuccessEndsTheSlowMode(t *testing.T) {
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	errs := append(err503s(3), nil, nil)
	reqs, s := runCheckWorkerOver(t, cfg, errs, slow, regularTasks(5))
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait", "short"}) {
		t.Errorf("gaps between requests = %v, want [short short wait short]", got)
	}
	if got := s.Snapshot().OkObjects; got != 2 {
		t.Errorf("ok_obj = %d, want 2 (the two objects after the script runs out)", got)
	}
}

// TestRunCheckWorkerRefusedRequestsDoNotSlowTheWorker — a 403 is the node
// refusing a request, not a node in trouble: five objects whose GETs all
// answer 403 land in check_failed.txt at full speed. The worker never
// enters slow mode, no gap waits, and its node is never isolated. (Counting
// refusals would slow a healthy worker to one request per interval and show
// a healthy node as isolated, as soon as one prefix holds three of them in
// a row.)
func TestRunCheckWorkerRefusedRequestsDoNotSlowTheWorker(t *testing.T) {
	logs := captureLogs(t)
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
	nodes := newNodeStatus([]string{"10.0.0.5:9000"})
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond, nodes: nodes, worker: "check-0"}
	refused := fakeS3Err(403, "AccessDenied", "", "")
	errs := make([]error, 5)
	for i := range errs {
		errs[i] = refused
	}
	reqs, s := runCheckWorkerOver(t, cfg, errs, slow, regularTasks(5))
	if got := gapsBetween(reqs.recorded(), slow.interval); !slices.Equal(got, []string{"short", "short", "short", "short"}) {
		t.Errorf("gaps between requests = %v, want four short ones (a refused request does not put the worker in slow mode)", got)
	}
	if got := s.Snapshot().CheckFailed; got != 5 {
		t.Errorf("check_failed = %d, want 5 (a refused object is still a failed check)", got)
	}
	if slow.inSlow {
		t.Error("the worker is in slow mode after five refusals, want full speed")
	}
	if got, want := nodes.Counts(), (NodeStatus{OK: 1, Total: 1}); got != want {
		t.Errorf("nodes = %v, want %v (a node that refuses requests is up)", got, want)
	}
	if strings.Contains(logs.String(), "isolated") {
		t.Errorf("run.log has an isolated line for a node that is up:\n%s", logs.String())
	}
}

// TestRunCheckWorkerA404RestartsTheFailureStreak — a 404 (a missing object)
// does not count as a failure, so it also breaks the streak: 503, 503, 404,
// 503, 503 never reaches three failures in a row and no gap waits. The 404
// object is still written to check_failed.txt like any other.
func TestRunCheckWorkerA404RestartsTheFailureStreak(t *testing.T) {
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	errs := append(err503s(2), fakeS3Err(404, "NoSuchKey", "", ""))
	errs = append(errs, err503s(2)...)
	reqs, s := runCheckWorkerOver(t, cfg, errs, slow, regularTasks(5))
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "short", "short"}) {
		t.Errorf("gaps between requests = %v, want four short gaps (no wait: the streak never reaches 3)", got)
	}
	if got := s.Snapshot().CheckFailed; got != 5 {
		t.Errorf("check_failed = %d, want 5 (the 404 object fails like any other)", got)
	}
}

// TestRunCheckWorkerAnObjectWithoutARequestKeepsTheSlowMode — an object that
// is settled without a request says nothing about the node: a multipart
// object with no part offsets (which is every multipart object under the
// default multipart_check_mode: 0; an empty object is the same story) must
// neither add a failure nor end slow mode. Three failing GETs isolate the
// node; the multipart object after them is recorded unverified with no
// request, and the worker stays in slow mode: no recovered line, and the
// node still counts as isolated.
func TestRunCheckWorkerAnObjectWithoutARequestKeepsTheSlowMode(t *testing.T) {
	logs := captureLogs(t)
	cfg := &Config{
		OutputDir:           t.TempDir(),
		IsCheck:             true,
		Endpoints:           []string{"10.0.0.5:9000"},
		FailureThreshold:    3,
		SlowModeIntervalSec: 0.05,
	}
	nodes := newNodeStatus(cfg.Endpoints)
	slow := newSlowMode(cfg, nodes, 0, "check-0")
	tasks := append(regularTasks(3), VerifyTask{
		Key:         "mp-0",
		ETag:        "0123456789abcdef0123456789abcdef-2",
		IsMultipart: true,
		Size:        10,
	})
	reqs, _ := runCheckWorkerOver(t, cfg, err503s(3), slow, tasks)
	if n := len(reqs.recorded()); n != 3 {
		t.Errorf("requests = %d, want 3 (the multipart object is settled without a request)", n)
	}
	if !slow.inSlow {
		t.Error("the worker left slow mode on an object that sent no request; no request succeeded")
	}
	if got := nodes.Counts(); got != (NodeStatus{OK: 0, Total: 1}) {
		t.Errorf("Counts after the request-less object = %+v, want {OK: 0, Total: 1} (still isolated)", got)
	}
	wantIsolated := "node 10.0.0.5:9000 isolated: worker check-0 failed 3 times in a row"
	if !strings.Contains(logs.String(), wantIsolated) {
		t.Errorf("run.log missing %q; logs:\n%s", wantIsolated, logs.String())
	}
	if strings.Contains(logs.String(), "recovered") {
		t.Errorf("run.log has a recovered line although no request succeeded; logs:\n%s", logs.String())
	}
}

// TestRunCheckWorkerObjectsWithoutARequestDoNotRestartTheStreak — an object
// settled without a request does not break the streak of failures either:
// regular (503) and empty objects alternating, four of each, leave four
// failures in a row from the slow mode's point of view, so the third gap
// between the four GETs already waits. (Reading the request-less objects as
// successes would reset the count after every failure: twelve failing GETs,
// never a wait.)
func TestRunCheckWorkerObjectsWithoutARequestDoNotRestartTheStreak(t *testing.T) {
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	tasks := make([]VerifyTask, 0, 8)
	for i := 0; i < 4; i++ {
		tasks = append(tasks,
			VerifyTask{Key: fmt.Sprintf("obj-%d", i), ETag: "0123456789abcdef0123456789abcdef", Size: 1},
			VerifyTask{Key: fmt.Sprintf("empty-%d", i), ETag: "0123456789abcdef0123456789abcdef", Size: 0},
		)
	}
	reqs, s := runCheckWorkerOver(t, cfg, err503s(4), slow, tasks)
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait"}) {
		t.Errorf("gaps between requests = %v, want [short short wait] (the empty objects keep the streak)", got)
	}
	if n := len(reqs.recorded()); n != 4 {
		t.Errorf("requests = %d, want 4 (only the regular objects send one)", n)
	}
	if got := s.Snapshot().CheckFailed; got != 4 {
		t.Errorf("check_failed = %d, want 4 (every regular object's GET fails)", got)
	}
	if got := s.Snapshot().OkObjects; got != 4 {
		t.Errorf("ok_obj = %d, want 4 (the empty objects are clean without a request)", got)
	}
}

// TestRunCheckWorkerInSlowModeWaitsOnlyBeforeARequest — the wait of a slow
// worker paces its requests, not its objects. A failure makes the next
// object wait, but an object that sends no request does not start another
// wait: request-less objects pass at full speed, and the worker learns
// whether its node is back at its very next request. (A worker that also
// waited before every request-less object could take a long time to find a
// node that is back, and on a bucket where such objects crowd the head of
// the queue it would not find it at all.) After three failing objects,
// which put the worker in slow mode, come an empty one and then a regular
// one: the fourth GET follows the third after one interval, not two,
// whichever way the fourth goes.
func TestRunCheckWorkerInSlowModeWaitsOnlyBeforeARequest(t *testing.T) {
	regular := func(i int) VerifyTask {
		return VerifyTask{Key: fmt.Sprintf("obj-%d", i), ETag: "0123456789abcdef0123456789abcdef", Size: 1}
	}
	empty := VerifyTask{Key: "empty-0", ETag: "0123456789abcdef0123456789abcdef", Size: 0}
	tasks := []VerifyTask{regular(0), regular(1), regular(2), empty, regular(3), regular(4)}
	for _, tc := range []struct {
		name     string
		errs     []error
		wantGaps []string
		wantSlow bool
	}{
		{"the node is back", err503s(3), []string{"short", "short", "wait", "short"}, false},
		{"the node is still down", err503s(5), []string{"short", "short", "wait", "wait"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{OutputDir: t.TempDir(), IsCheck: true}
			slow := &slowMode{threshold: 3, interval: 200 * time.Millisecond}
			reqs, _ := runCheckWorkerOver(t, cfg, tc.errs, slow, tasks)
			times := reqs.recorded()
			if len(times) != 5 {
				t.Fatalf("requests = %d, want 5 (the empty object sends none)", len(times))
			}
			if gap := times[3].Sub(times[2]); gap >= 3*slow.interval/2 {
				t.Errorf("the fourth GET came %v after the third: the empty object must not add a wait of its own (interval %v)", gap, slow.interval)
			}
			if got := gapsBetween(times, slow.interval); !slices.Equal(got, tc.wantGaps) {
				t.Errorf("gaps between requests = %v, want %v", got, tc.wantGaps)
			}
			if slow.inSlow != tc.wantSlow {
				t.Errorf("in slow mode afterwards = %t, want %t", slow.inSlow, tc.wantSlow)
			}
		})
	}
}

// TestRunCheckWorkerCountsAFailedMultipartObjectOnce — a multipart object
// whose first part probe fails is settled by that one request (the object
// goes to mp_check_failed.txt), and that failure counts toward the streak
// like a regular object's: four objects, one request each, so the gaps are
// short, short, wait. The zero-value whole_object_probe_threshold leaves
// each part offset its own probe instead of the one-read fast path.
func TestRunCheckWorkerCountsAFailedMultipartObjectOnce(t *testing.T) {
	cfg := &Config{OutputDir: t.TempDir(), IsCheck: true, MultipartCheckMode: MultipartCheckModeOffset}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	tasks := make([]VerifyTask, 0, 4)
	for i := 0; i < 4; i++ {
		tasks = append(tasks, VerifyTask{
			Key:         fmt.Sprintf("mp-%d", i),
			ETag:        "0123456789abcdef0123456789abcdef-2",
			IsMultipart: true,
			Size:        10,
			Offsets:     []int64{0, 5},
		})
	}
	reqs, s := runCheckWorkerOver(t, cfg, err503s(4), slow, tasks)
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait"}) {
		t.Errorf("gaps between requests = %v, want [short short wait]", got)
	}
	if n := len(reqs.recorded()); n != 4 {
		t.Errorf("requests = %d, want 4 (the first part's failure settles each object)", n)
	}
	if got := s.Snapshot().MpCheckFailed; got != 4 {
		t.Errorf("mp_check_failed = %d, want 4", got)
	}
	data, err := os.ReadFile(filepath.Join(cfg.OutputDir, "mp_check_failed.txt"))
	if err != nil {
		t.Fatalf("read mp_check_failed.txt: %v", err)
	}
	if got, want := strings.Count(string(data), "\n"), 4; got != want {
		t.Errorf("mp_check_failed.txt holds %d lines, want %d; content:\n%s", got, want, data)
	}
	for i := 0; i < 4; i++ {
		want := fmt.Sprintf("test-bkt\x1fmp-%d\x1f0123456789abcdef0123456789abcdef-2\x1f_unknown\x1f0\x1f5", i)
		if !strings.Contains(string(data), want) {
			t.Errorf("mp_check_failed.txt missing %q; content:\n%s", want, data)
		}
	}
}

// TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode —
// the verdict and the error Handle returns are exactly what drives the
// worker's slow mode: nodeFailed with the request error only when the HEAD,
// the tags, the access permissions or the relay failed because of the node
// (a 5xx, or no answer). A 4xx — a
// 404 or a 403, of the HEAD or of the relay's download — still lands the row
// in backup_failed.txt but the node answered (nodeAnswered, nil); a rewritten
// object (mismatch) and a copy
// whose ETag disagrees with the source's (stage=etag) are settled with every
// request answered (nodeAnswered). A backup task always opens with a HEAD, so
// no row here returns nodeUntested.
func TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode(t *testing.T) {
	body := []byte("hello backup world")
	// verifySource is a source fake whose row passes every step up to the
	// read-back of the copy: one tag when withTags is set.
	verifySource := func(withTags bool) *FakeS3 {
		head := HeadInfo{ETag: md5Hex(body), Size: int64(len(body))}
		f := &FakeS3{
			Heads:       map[string]HeadInfo{"obj": head},
			RelayBodies: map[string][]byte{"obj": body},
		}
		if withTags {
			head.Meta.TagCount = aws.Int32(1)
			f.Heads["obj"] = head
			f.Tags = map[string][]Tag{"obj": {{Key: "env", Value: "prod"}}}
		}
		return f
	}
	// verifyBackup is the backup bucket's fake whose read of kind ("head",
	// "tags", "acl") fails with err.
	verifyBackup := func(kind string, err error) *FakeS3 {
		switch kind {
		case "head":
			return &FakeS3{HeadErr: err}
		case "tags":
			return &FakeS3{TagErr: err}
		}
		return &FakeS3{ACLErr: err}
	}
	cases := []struct {
		name        string
		f           *FakeS3
		backup      *FakeS3 // the backup bucket's fake; nil: the twin of f
		task        BackupTask
		wantVerdict nodeVerdict
		file        string // the result file that holds the task's raw line
	}{
		{
			name:        "head 503 SlowDown",
			f:           &FakeS3{HeadErr: fakeS3Err(503, "SlowDown", "", "")},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj"},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "head 404 NoSuchKey",
			f:           &FakeS3{HeadErr: fakeS3Err(404, "NoSuchKey", "", "")},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj"},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name: "relay 404 NoSuchKey",
			f: &FakeS3{
				Heads:       map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				DownloadErr: fakeS3Err(404, "NoSuchKey", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name:        "head 403 AccessDenied",
			f:           &FakeS3{HeadErr: fakeS3Err(403, "AccessDenied", "", "")},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj"},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name: "relay 403 AccessDenied",
			f: &FakeS3{
				Heads:       map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				DownloadErr: fakeS3Err(403, "AccessDenied", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name:        "head etag differs from the row's",
			f:           &FakeS3{Heads: map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}}},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: "0123456789abcdef0123456789abcdef"},
			wantVerdict: nodeAnswered,
			file:        "mismatch.txt",
		},
		{
			name: "copy etag differs from the source's",
			f: &FakeS3{
				Heads:       map[string]HeadInfo{"obj": {ETag: "00000000000000000000000000000000", Size: int64(len(body))}},
				RelayBodies: map[string][]byte{"obj": body},
			},
			// The row carries the bogus source ETag so the relay happens; the
			// copy's real MD5 then disagrees with it.
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: "00000000000000000000000000000000"},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name: "tags: no answer",
			f: &FakeS3{
				Heads:  map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body)), Meta: ObjectHead{TagCount: aws.Int32(1)}}},
				TagErr: errors.New("dial tcp: connection refused"),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name: "tags 503 SlowDown",
			f: &FakeS3{
				Heads:  map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body)), Meta: ObjectHead{TagCount: aws.Int32(1)}}},
				TagErr: fakeS3Err(503, "SlowDown", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name: "tags 403 AccessDenied",
			f: &FakeS3{
				Heads:  map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body)), Meta: ObjectHead{TagCount: aws.Int32(1)}}},
				TagErr: fakeS3Err(403, "AccessDenied", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name: "acl: no answer",
			f: &FakeS3{
				Heads:  map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				ACLErr: errors.New("dial tcp: connection refused"),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name: "acl 503 SlowDown",
			f: &FakeS3{
				Heads:  map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				ACLErr: fakeS3Err(503, "SlowDown", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name: "acl 403 AccessDenied",
			f: &FakeS3{
				Heads:  map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				ACLErr: fakeS3Err(403, "AccessDenied", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name: "acl write: no answer",
			f: &FakeS3{
				Heads:       map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				RelayBodies: map[string][]byte{"obj": body},
				PutACLErr:   errors.New("dial tcp: connection refused"),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name: "acl write 503 SlowDown",
			f: &FakeS3{
				Heads:       map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				RelayBodies: map[string][]byte{"obj": body},
				PutACLErr:   fakeS3Err(503, "SlowDown", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name: "acl write 400 InvalidArgument",
			f: &FakeS3{
				Heads:       map[string]HeadInfo{"obj": {ETag: md5Hex(body), Size: int64(len(body))}},
				RelayBodies: map[string][]byte{"obj": body},
				PutACLErr:   fakeS3Err(400, "InvalidArgument", "", ""),
			},
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify head: no answer",
			f:           verifySource(false),
			backup:      verifyBackup("head", errors.New("dial tcp: connection refused")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify head 503 SlowDown",
			f:           verifySource(false),
			backup:      verifyBackup("head", fakeS3Err(503, "SlowDown", "", "")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify head 403 AccessDenied",
			f:           verifySource(false),
			backup:      verifyBackup("head", fakeS3Err(403, "AccessDenied", "", "")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify tags: no answer",
			f:           verifySource(true),
			backup:      verifyBackup("tags", errors.New("dial tcp: connection refused")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify tags 503 SlowDown",
			f:           verifySource(true),
			backup:      verifyBackup("tags", fakeS3Err(503, "SlowDown", "", "")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify tags 403 AccessDenied",
			f:           verifySource(true),
			backup:      verifyBackup("tags", fakeS3Err(403, "AccessDenied", "", "")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify acl: no answer",
			f:           verifySource(false),
			backup:      verifyBackup("acl", errors.New("dial tcp: connection refused")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify acl 503 SlowDown",
			f:           verifySource(false),
			backup:      verifyBackup("acl", fakeS3Err(503, "SlowDown", "", "")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeFailed,
			file:        "backup_failed.txt",
		},
		{
			name:        "verify acl 403 AccessDenied",
			f:           verifySource(false),
			backup:      verifyBackup("acl", fakeS3Err(403, "AccessDenied", "", "")),
			task:        BackupTask{Key: "obj", RawLine: "mybucket|obj", ETag: md5Hex(body)},
			wantVerdict: nodeAnswered,
			file:        "backup_failed.txt",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.backup
			if b == nil {
				b = newBackupTwin(tc.f)
			}
			c, dir, flush := newBackupTestEnvWith(t, tc.f, b, true)
			verdict, gotErr := c.Handle(tc.task)
			flush()
			if verdict != tc.wantVerdict {
				t.Errorf("Handle returned verdict %v, want %v", verdict, tc.wantVerdict)
			}
			if (gotErr != nil) != (tc.wantVerdict == nodeFailed) {
				t.Errorf("Handle returned error %v, want a non-nil one exactly for nodeFailed", gotErr)
			}
			if data := readBackupFile(t, dir, tc.file); data != tc.task.RawLine+"\n" {
				t.Errorf("%s = %q, want the raw line %q", tc.file, data, tc.task.RawLine)
			}
		})
	}
}

// TestRunBackupWorkerSlowsDownAfterFailuresInARow — five objects whose
// every HEAD fails with a 503: the first two gaps between requests stay
// short, and from the third failure in a row on (threshold 3) each next
// request waits a full interval first.
func TestRunBackupWorkerSlowsDownAfterFailuresInARow(t *testing.T) {
	f := &FakeS3{HeadErr: fakeS3Err(503, "SlowDown", "", "")}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	tasks := make([]BackupTask, 0, 5)
	for i := 0; i < 5; i++ {
		tasks = append(tasks, BackupTask{Key: fmt.Sprintf("obj-%d", i), RawLine: fmt.Sprintf("mybucket|obj-%d", i)})
	}
	reqs, s := runBackupWorkerOver(t, f, nil, slow, tasks)
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait", "wait"}) {
		t.Errorf("gaps between requests = %v, want [short short wait wait]", got)
	}
	if n := len(reqs.recorded()); n != 5 {
		t.Errorf("requests = %d, want 5 (one per object)", n)
	}
	if got := s.Snapshot().BackupFailed; got != 5 {
		t.Errorf("backup_failed = %d, want 5", got)
	}
}

// TestRunBackupWorkerOneSuccessEndsTheSlowMode — three failures in a row put
// the worker in slow mode (the third gap is a wait); the fourth object backs
// up, which ends it: the fifth request goes out with no wait, and the two
// objects that back up are counted ok.
func TestRunBackupWorkerOneSuccessEndsTheSlowMode(t *testing.T) {
	body := []byte("relay me")
	f := &FakeS3{
		Heads:       map[string]HeadInfo{},
		RelayBodies: map[string][]byte{},
	}
	tasks := make([]BackupTask, 0, 5)
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("obj-%d", i)
		f.Heads[key] = HeadInfo{ETag: md5Hex(body), Size: int64(len(body))}
		f.RelayBodies[key] = body
		tasks = append(tasks, BackupTask{Key: key, RawLine: "mybucket|" + key, ETag: md5Hex(body)})
	}
	slow := &slowMode{threshold: 3, interval: 100 * time.Millisecond}
	reqs, s := runBackupWorkerOver(t, f, err503s(3), slow, tasks)
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait", "short"}) {
		t.Errorf("gaps between requests = %v, want [short short wait short]", got)
	}
	if got := s.Snapshot().BackupFailed; got != 3 {
		t.Errorf("backup_failed = %d, want 3 (the scripted HEAD failures)", got)
	}
	if got := s.Snapshot().BackupOk; got != 2 {
		t.Errorf("backup_ok = %d, want 2 (the two objects after the script runs out)", got)
	}
}

// TestListerRunSlowsDownAfterFailedListingsInARow — six prefixes whose LIST
// fails with a 503 until the script runs out: the first two gaps between
// requests stay short, and from the third failure in a row on (threshold 3)
// each next LIST waits a full interval first. The last two prefixes list an
// empty page, whose success ends the slow mode.
func TestListerRunSlowsDownAfterFailedListingsInARow(t *testing.T) {
	cfg := &Config{
		OutputDir:           t.TempDir(),
		Endpoints:           []string{"10.0.0.5:9000"},
		FailureThreshold:    3,
		SlowModeIntervalSec: 0.1,
	}
	reqs := &callLog{errs: err503s(4)}
	l := runOneListWorker(t, cfg, &listPageRecorder{FakeS3: &FakeS3{}, log: reqs}, 6)
	defer l.out.Close()
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "wait", "wait", "short"}) {
		t.Errorf("gaps between requests = %v, want [short short wait wait short]", got)
	}
	if n := len(reqs.recorded()); n != 6 {
		t.Errorf("requests = %d, want 6 (one per prefix)", n)
	}
	if got := l.stats.Snapshot().ListFailed; got != 4 {
		t.Errorf("list_failed = %d, want 4 (the scripted failures)", got)
	}
}

// TestListerRunA404RestartsTheFailureStreak — a 404 (a missing object's
// page) does not count as a failure, so it also breaks the streak: 503,
// 503, 404, 503, 503 never reaches three failures in a row and no gap
// waits. Every failed page — the 404 included — is still written to
// list_failed.txt like any other.
func TestListerRunA404RestartsTheFailureStreak(t *testing.T) {
	cfg := &Config{
		OutputDir:           t.TempDir(),
		Endpoints:           []string{"10.0.0.5:9000"},
		FailureThreshold:    3,
		SlowModeIntervalSec: 0.1,
	}
	errs := append(err503s(2), fakeS3Err(404, "NoSuchKey", "", ""))
	errs = append(errs, err503s(2)...)
	reqs := &callLog{errs: errs}
	l := runOneListWorker(t, cfg, &listPageRecorder{FakeS3: &FakeS3{}, log: reqs}, 5)
	if got := gapsBetween(reqs.recorded(), 100*time.Millisecond); !slices.Equal(got, []string{"short", "short", "short", "short"}) {
		t.Errorf("gaps between requests = %v, want four short gaps (no wait: the 404 breaks the streak)", got)
	}
	if err := l.out.Close(); err != nil {
		t.Fatalf("close output: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(l.cfg.OutputDir, "list_failed.txt"))
	if err != nil {
		t.Fatalf("read list_failed.txt: %v", err)
	}
	if n := strings.Count(string(data), "\n"); n != 5 {
		t.Errorf("list_failed.txt holds %d lines, want 5 (every failed page, the 404 included); content:\n%s", n, data)
	}
}

// TestRunScanReportsTheIsolatedNode — through the full run() wiring: four
// prefixes in a row whose LIST fails with 507 put the one list worker in
// slow mode (threshold 3), which isolates its node — the progress line
// counts the node out of nodes_ok — and the isolated/recovered lines name
// the node's address in run.log. The next prefix's success ends the slow
// mode and recovers the node; the LIST after it (good/2) is held until a
// progress line shows the recovered node, so the run cannot finish before
// both states have been on a line.
func TestRunScanReportsTheIsolatedNode(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.failList = func(prefix string) bool { return strings.HasPrefix(prefix, "bad/") }
	f.pages["good/|"] = pageXML(nil)
	f.pages["good/2|"] = pageXML(nil)
	logs := captureLogs(t)
	dir := t.TempDir()
	resume := filepath.Join(dir, "list_failed.txt")
	input := "bad/1\nbad/2\nbad/3\nbad/4\ngood/\ngood/2\n"
	if err := os.WriteFile(resume, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}
	gate := newProgressGate(f.holding)
	f.holdLIST("good/2", gate.Released)
	gate.releaseOn("nodes_ok=1/1")
	cfg := listingConfig(f, dir)
	cfg.ListConcurrency = 1
	cfg.IsCheck = false
	cfg.FailureThreshold = 3
	cfg.SlowModeIntervalSec = 0.2
	cfg.ProgressIntervalSec = 0.01
	if err := run(cfg, "srcbucket", "", resume, "", "", "", gate); err != nil {
		t.Fatalf("run: %v\n%s", err, gate.String())
	}
	assertProgressEnded(t, gate)
	if !strings.Contains(gate.HeldLine(), "nodes_ok=1/1") {
		t.Errorf("the line that released the gate does not show the recovered node (nodes_ok=1/1):\n%s", gate.HeldLine())
	}
	var sawIsolated bool
	for _, line := range strings.Split(gate.String(), "\n") {
		if !strings.Contains(line, "[progress]") {
			continue
		}
		if strings.Contains(line, "nodes_ok=0/1") {
			sawIsolated = true
		}
		if strings.Contains(line, host(f)) {
			t.Errorf("a progress line names the node address %q: %q", host(f), line)
		}
	}
	if !sawIsolated {
		t.Errorf("no progress line showed the isolated node (nodes_ok=0/1):\n%s", gate.String())
	}
	wantIsolated := fmt.Sprintf("node %s isolated: worker list-0 failed 3 times in a row (last error: 507 InsufficientStorage)", host(f))
	wantRecovered := fmt.Sprintf("node %s recovered: worker list-0 succeeded", host(f))
	if !strings.Contains(logs.String(), wantIsolated) {
		t.Errorf("run.log missing %q; logs:\n%s", wantIsolated, logs.String())
	}
	if !strings.Contains(logs.String(), wantRecovered) {
		t.Errorf("run.log missing %q; logs:\n%s", wantRecovered, logs.String())
	}
	if i, j := strings.Index(logs.String(), wantIsolated), strings.Index(logs.String(), wantRecovered); i > j {
		t.Errorf("the isolated line comes after the recovered one; logs:\n%s", logs.String())
	}
	if !strings.Contains(gate.String(), "list_failed: 4") {
		t.Errorf("summary missing list_failed: 4 (the four bad/ prefixes)\n%s", gate.String())
	}
}

// TestRunCheckFileEndsWhileItsWorkerIsInSlowMode — five input rows whose
// every HEAD is answered 507: the third failure in a row puts the one
// check worker in slow mode, which isolates its node, and each of the two
// rows behind it waits the interval first. A worker waiting in slow mode
// has no task in hand, so those lines count it as not busy — and the run
// still ends on its own: the channel closes and the worker drains it, with
// the node never recovering (every HEAD failed).
func TestRunCheckFileEndsWhileItsWorkerIsInSlowMode(t *testing.T) {
	f := newFakeBackupS3Server(t)
	f.headStatus = 507
	logs := captureLogs(t)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:           []string{host},
		Scheme:              "http",
		AK:                  "t",
		SK:                  "t",
		OutputDir:           dir,
		IsCheck:             true,
		CheckConcurrency:    1,
		ListConcurrency:     2,
		FailureThreshold:    3,
		SlowModeIntervalSec: 0.2,
		ProgressIntervalSec: 0.01,
	}
	checkPath := filepath.Join(dir, "check.txt")
	var input strings.Builder
	for i := 1; i <= 5; i++ {
		fmt.Fprintf(&input, "srcbucket\x1fk%d\x1f0123456789abcdef0123456789abcdef\n", i)
	}
	if err := os.WriteFile(checkPath, []byte(input.String()), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	var runErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		runErr = run(cfg, "srcbucket", "", "", checkPath, "", "", &buf)
	}()
	waitClosed(t, done, "the run to end")
	if runErr != nil {
		t.Fatalf("run: %v\n%s", runErr, buf.String())
	}
	var sawWaiting bool
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.Contains(line, "[progress]") &&
			strings.Contains(line, "nodes_ok=0/1") &&
			strings.Contains(line, "check_active=0/1") {
			sawWaiting = true
		}
	}
	if !sawWaiting {
		t.Errorf("no progress line showed the isolated node with the waiting worker (nodes_ok=0/1 check_active=0/1):\n%s", buf.String())
	}
	wantIsolated := fmt.Sprintf("node %s isolated: worker check-0 failed 3 times in a row", host)
	if !strings.Contains(logs.String(), wantIsolated) {
		t.Errorf("run.log missing %q; logs:\n%s", wantIsolated, logs.String())
	}
	if strings.Contains(logs.String(), "recovered") {
		t.Errorf("the node recovered although every HEAD failed; logs:\n%s", logs.String())
	}
	if !strings.Contains(buf.String(), "check_failed: 5") {
		t.Errorf("summary missing check_failed: 5 (every row's HEAD failed)\n%s", buf.String())
	}
}
