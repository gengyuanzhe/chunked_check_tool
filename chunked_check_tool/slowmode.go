package main

import (
	"fmt"
	"log"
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
// the waiting. What counts as a failure is decided beforehand by
// slowModeErr: only a node in trouble (no answer, or a 5xx), never a 4xx
// answer.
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

// slowModeErr maps a request error onto the slow-mode decision. Only a node
// in trouble counts: a request that got no HTTP response at all (a timeout,
// a refused or broken connection) or a 5xx answer is a failure and passes
// through unchanged. A 4xx answer is not (nil): the node is up and refused
// this one request — a 404 says the object is gone, a 403 that it may not be
// read. Slowing down would not help a node that answers, and a worker that
// counted refusals would crawl as soon as one prefix held three in a row.
func slowModeErr(err error) error {
	if status := extractHTTPStatusCode(err); status != 0 && status < 500 {
		return nil
	}
	return err
}

// nodeVerdict says what one task's requests told the worker about its node.
// The handle functions return it next to the task's error so the worker loop
// can keep its node bookkeeping honest: slow mode is driven by requests, not
// by tasks, and a task that settles without a request must not read as a
// success — that would log a recovery nothing proved and let alternating
// request-less objects defeat slow mode entirely.
type nodeVerdict int

const (
	// nodeUntested: the task was settled without a request — an empty
	// object, or a multipart object without part offsets. It says nothing
	// about the node: no failure, and no success that would end slow mode.
	nodeUntested nodeVerdict = iota
	// nodeAnswered: the node answered a request — with what the task needed,
	// or with a 4xx (the object is gone, or the request was refused: the node
	// is up). It counts as a success: it clears the failure count and ends
	// slow mode.
	nodeAnswered
	// nodeFailed: the node failed a request — no answer at all, or a 5xx;
	// the error returned with it is the one that counts toward slow mode.
	nodeFailed
)

// verdictFromErr maps one request error onto the slow-mode verdict: a 4xx
// means the node answered (the object is gone, or the request was refused:
// the node is up) — nodeAnswered with a nil error, which clears the failure
// count exactly like a success; a node in trouble — no answer at all, or a
// 5xx — is nodeFailed with the error itself, which counts toward slow mode.
// Call it with a real request error only (a nil error would read as
// nodeAnswered).
func verdictFromErr(err error) (nodeVerdict, error) {
	if slowModeErr(err) == nil {
		return nodeAnswered, nil
	}
	return nodeFailed, err
}

// String names the verdict, for test failure messages.
func (v nodeVerdict) String() string {
	switch v {
	case nodeUntested:
		return "nodeUntested"
	case nodeAnswered:
		return "nodeAnswered"
	case nodeFailed:
		return "nodeFailed"
	}
	return fmt.Sprintf("nodeVerdict(%d)", int(v))
}

// runWorker is the loop the check and the backup workers run: until ch
// closes, wait out the slow mode, take one task, and handle it between
// busy.begin(i) and busy.end(i) — the progress line counts a worker busy
// exactly while it has a task in hand, so one waiting in slow mode (in
// slow.wait, or for the next task) is not busy. What handle reports about
// the node drives the slow mode: nodeFailed calls slow.failed with the
// error that counts, nodeAnswered calls slow.succeeded (any 4xx is an answer
// too, so it clears the count like a success), and nodeUntested — a task
// settled without a request — does neither: the streak and slow mode stay
// as they were. busy and slow may both be nil: no activity row, no counting,
// no waiting.
//
// The wait comes before the receive, so a worker never holds a task it has
// already taken while sleeping — and it paces requests, not tasks: a worker
// in slow mode waits before its next task unless the last one sent no
// request. Request-less tasks therefore pass at full speed, and the worker
// learns whether its node is back at its very next request, instead of
// waiting out an interval in front of every task that could not tell.
func runWorker[T any](ch <-chan T, handle func(T) (nodeVerdict, error), busy *workerPool, i int, slow *slowMode) {
	afterNoRequest := false
	for {
		if !afterNoRequest {
			slow.wait()
		}
		afterNoRequest = false
		task, ok := <-ch
		if !ok {
			return
		}
		if busy != nil {
			busy.begin(i)
		}
		verdict, err := handle(task)
		if busy != nil {
			busy.end(i)
		}
		switch verdict {
		case nodeFailed:
			slow.failed(err)
		case nodeAnswered:
			slow.succeeded()
		case nodeUntested:
			afterNoRequest = true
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
