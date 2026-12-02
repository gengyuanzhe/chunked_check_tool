package main

import (
	"sync"
	"sync/atomic"
)

type Queue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []string
	closed bool
	// n counts queued items. It is maintained under mu so that Len can read
	// it without taking the lock: progress lines call Len from the ticker
	// goroutine while a snapshot holds mu for the time it takes to write a
	// file.
	n atomic.Int64
}

func NewQueue() *Queue {
	q := &Queue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *Queue) Push(s string) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.items = append(q.items, s)
	q.n.Add(1)
	q.cond.Signal()
	q.mu.Unlock()
}

// Pop returns the next queued item, blocking until one arrives or the queue
// is closed. ok is false once the queue is closed and empty. onPop, when
// non-nil, runs under the queue lock after the item has left the queue, so
// anything it registers is in place before another goroutine can take the
// next item or write a snapshot.
//
// The callback runs with the queue lock held. It must not call a Queue
// method that takes that lock — Push, Pop, snapshot, Close — or it
// deadlocks.
func (q *Queue) Pop(onPop func(item string)) (string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 && !q.closed {
		q.cond.Wait()
	}
	if len(q.items) == 0 {
		return "", false
	}
	s := q.items[0]
	q.items[0] = ""
	q.items = q.items[1:]
	q.n.Add(-1)
	if onPop != nil {
		onPop(s)
	}
	return s, true
}

func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

// Len returns the number of queued items. It reads the atomic counter
// maintained under mu and does not take the lock.
func (q *Queue) Len() int {
	return int(q.n.Load())
}

// snapshot calls fn with the queue lock held and hands it the current items.
// fn must not modify the slice and must not keep a reference to it after
// returning: the slice is the queue's own storage, not a copy.
func (q *Queue) snapshot(fn func(items []string) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return fn(q.items)
}
