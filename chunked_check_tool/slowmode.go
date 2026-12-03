package main

import (
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"
)

// NodeStatus is a snapshot of the node table: OK is the number of nodes no
// worker is in slow mode on, Total is the number of endpoints in the config.
// The progress line prints it as nodes_ok=<OK>/<Total>; it never carries a
// node address.
type NodeStatus struct {
	OK    int
	Total int
}

// nodeStatus counts, per node, how many of the workers bound to it are in
// slow mode. A node with a count above zero is isolated: every worker that
// could serve it is waiting between requests (workers stay bound to their
// node for the whole run; there is no failover to move them). The table
// keeps the endpoints so the isolated/recovered log lines can name the
// node's address; it is always built from the same cfg.Endpoints that the
// worker index is reduced against, so the node index needs no bounds check.
//
// enter and leave also tolerate a nil table: slow mode without one (a nil
// nodes in newSlowMode) still counts and waits, it just records nothing
// about nodes.
type nodeStatus struct {
	endpoints []string
	slow      []atomic.Int64
}

// newNodeStatus builds the per-node table for the given endpoints. Every
// node starts out OK.
func newNodeStatus(endpoints []string) *nodeStatus {
	return &nodeStatus{
		endpoints: endpoints,
		slow:      make([]atomic.Int64, len(endpoints)),
	}
}

// enter records one more worker entering slow mode on node idx. It returns
// true when the node just became isolated — this was its first slow worker
// — which is the moment the caller logs the isolation.
func (n *nodeStatus) enter(idx int) bool {
	if n == nil {
		return false
	}
	return n.slow[idx].Add(1) == 1
}

// leave records one worker leaving slow mode on node idx (its request
// succeeded). It returns true when the node just recovered — its last slow
// worker left — which is the moment the caller logs the recovery.
func (n *nodeStatus) leave(idx int) bool {
	if n == nil {
		return false
	}
	return n.slow[idx].Add(-1) == 0
}

// endpoint returns node idx's address, for the log lines that name it.
func (n *nodeStatus) endpoint(idx int) string {
	return n.endpoints[idx]
}

// Counts returns how many nodes are not isolated and how many there are.
func (n *nodeStatus) Counts() NodeStatus {
	var st NodeStatus
	st.Total = len(n.slow)
	for i := range n.slow {
		if n.slow[i].Load() == 0 {
			st.OK++
		}
	}
	return st
}

// slowMode is one worker's failures-in-a-row counter. When the count
// reaches threshold the worker is in slow mode: it waits interval before
// each next item instead of hammering its node at full speed and carrying
// every failure to the result files. One success resets the count and ends
// the waiting. What counts as a failure is the caller's call: 404s are
// filtered out beforehand (slowModeErr).
//
// Only the worker itself reads and writes these fields, so they need no
// synchronization; nodes is the one shared thing, and it is atomic inside.
type slowMode struct {
	threshold int           // failures in a row that put the worker in slow mode
	interval  time.Duration // how long to wait before each item while in it
	nodes     *nodeStatus   // shared per-node table; nil = record nothing
	nodeIdx   int           // this worker's node: workerIdx % len(cfg.Endpoints)
	worker    string        // the worker's name on the progress line (check-3)
	fails     int           // consecutive failures so far
	inSlow    bool          // whether the worker has entered slow mode
}

// newSlowMode builds the worker's failure counter. A Config whose
// FailureThreshold is not set (anything <= 0 — a Config built without
// LoadConfig leaves 0) gets nil, and every slowMode method on nil does
// nothing: no counting, no waiting, no logs. nodes may be nil, in which
// case no node status is recorded.
func newSlowMode(cfg *Config, nodes *nodeStatus, workerIdx int, worker string) *slowMode {
	if cfg.FailureThreshold <= 0 {
		return nil
	}
	return &slowMode{
		threshold: cfg.FailureThreshold,
		interval:  secondsFromConfig(cfg.SlowModeIntervalSec, defaultSlowModeIntervalSec),
		nodes:     nodes,
		nodeIdx:   workerIdx % len(cfg.Endpoints),
		worker:    worker,
	}
}

// failed records one failed request. Reaching the threshold puts the worker
// in slow mode; when that isolates its node (the node's first slow worker),
// run.log gets one line naming the node.
func (s *slowMode) failed(last error) {
	if s == nil {
		return
	}
	s.fails++
	if !s.inSlow && s.fails >= s.threshold {
		s.inSlow = true
		if s.nodes.enter(s.nodeIdx) {
			log.Printf("node %s isolated: worker %s failed %d times in a row (last error: %s)",
				s.nodes.endpoint(s.nodeIdx), s.worker, s.fails, errorSummary(last))
		}
	}
}

// succeeded records one success: the failure count starts over and, if the
// worker was in slow mode, it leaves it. When that recovers its node (the
// node's last slow worker left), run.log gets one line naming the node.
func (s *slowMode) succeeded() {
	if s == nil {
		return
	}
	s.fails = 0
	if s.inSlow {
		s.inSlow = false
		if s.nodes.leave(s.nodeIdx) {
			log.Printf("node %s recovered: worker %s succeeded",
				s.nodes.endpoint(s.nodeIdx), s.worker)
		}
	}
}

// wait sleeps the interval before the worker takes its next item, but only
// while the failures-in-a-row count is at or past the threshold.
func (s *slowMode) wait() {
	if s == nil {
		return
	}
	if s.fails >= s.threshold {
		time.Sleep(s.interval)
	}
}

// slowModeErr maps a request error onto the slow-mode decision: a 404 is a
// missing object, not a failing node, so it counts as no failure (nil).
// Everything else — 5xx, timeouts, connection errors — is a failure and
// passes through unchanged.
func slowModeErr(err error) error {
	if extractHTTPStatusCode(err) == http.StatusNotFound {
		return nil
	}
	return err
}

// runWorker is the loop the check and the backup workers run: until ch
// closes, wait out the slow mode, take one task, and handle it between
// busy.begin(i) and busy.end(i) — the progress line counts a worker busy
// exactly while it has a task in hand, so one waiting in slow mode (in
// slow.wait, or for the next task) is not busy. A non-nil error from handle
// is a failed request (the caller filtered 404s out beforehand, see
// slowModeErr) and goes to slow.failed; a nil one to slow.succeeded. busy
// and slow may both be nil: no activity row, no counting, no waiting.
func runWorker[T any](ch <-chan T, handle func(T) error, busy *workerPool, i int, slow *slowMode) {
	for {
		// The wait comes before the receive: it paces the worker between
		// items instead of holding a task it has already taken.
		slow.wait()
		task, ok := <-ch
		if !ok {
			return
		}
		if busy != nil {
			busy.begin(i)
		}
		err := handle(task)
		if busy != nil {
			busy.end(i)
		}
		if err != nil {
			slow.failed(err)
		} else {
			slow.succeeded()
		}
	}
}

// errorSummary renders an error for the isolated log line: the HTTP status
// and the S3 error code when the error carries a response ("503
// ServiceUnavailable", code left out when empty), the error's own text
// otherwise. Callers only pass non-nil errors.
func errorSummary(err error) string {
	if code := extractHTTPStatusCode(err); code != 0 {
		if s3code := extractS3Code(err); s3code != "" {
			return fmt.Sprintf("%d %s", code, s3code)
		}
		return fmt.Sprintf("%d", code)
	}
	return err.Error()
}
