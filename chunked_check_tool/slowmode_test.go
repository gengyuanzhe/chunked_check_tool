package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// TestSlowModeErrPassesEverythingButA404 — a 404 is a missing object, not a
// failing node: it must not count toward slow mode. Everything else, with
// or without an HTTP response, passes through unchanged.
func TestSlowModeErrPassesEverythingButA404(t *testing.T) {
	err503 := fakeS3Err(503, "SlowDown", "", "")
	dial := errors.New("dial tcp 10.0.0.5:9000: connect: connection refused")
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"nil", nil, nil},
		{"404 NoSuchKey", fakeS3Err(404, "NoSuchKey", "", ""), nil},
		{"503 SlowDown", err503, err503},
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
