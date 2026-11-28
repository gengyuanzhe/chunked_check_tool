package main

import (
	"sync"
	"testing"
	"time"
)

func TestQueuePushPop(t *testing.T) {
	q := NewQueue()
	q.Push("a")
	q.Push("b")
	got, ok := q.Pop(nil)
	if !ok || got != "a" {
		t.Fatalf("got %q ok=%v", got, ok)
	}
	got, ok = q.Pop(nil)
	if !ok || got != "b" {
		t.Fatalf("got %q ok=%v", got, ok)
	}
}

func TestQueueBlockingPop(t *testing.T) {
	q := NewQueue()
	done := make(chan struct{})
	go func() {
		v, ok := q.Pop(nil)
		if !ok || v != "x" {
			t.Errorf("got %q ok=%v", v, ok)
		}
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	q.Push("x")
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Pop did not unblock after Push")
	}
}

func TestQueueCloseEmpty(t *testing.T) {
	q := NewQueue()
	q.Close()
	_, ok := q.Pop(nil)
	if ok {
		t.Fatal("expected ok=false after close on empty queue")
	}
}

func TestQueueCloseAfterDrain(t *testing.T) {
	q := NewQueue()
	q.Push("a")
	q.Close()
	v, ok := q.Pop(nil)
	if !ok || v != "a" {
		t.Fatalf("got %q ok=%v", v, ok)
	}
	_, ok = q.Pop(nil)
	if ok {
		t.Fatal("expected ok=false after drain")
	}
}

func TestQueueConcurrent(t *testing.T) {
	q := NewQueue()
	const N = 1000
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < N; j++ {
				q.Push("x")
			}
		}()
	}
	go func() {
		wg.Wait()
		q.Close()
	}()
	count := 0
	for {
		_, ok := q.Pop(nil)
		if !ok {
			break
		}
		count++
	}
	if count != 5*N {
		t.Fatalf("count=%d want %d", count, 5*N)
	}
}

// TestQueuePopCallbackSeesItemAlreadyRemoved — the callback runs under the
// queue lock after the item left the queue: anything it registers is in
// place before another goroutine can take the next item or write a snapshot.
func TestQueuePopCallbackSeesItemAlreadyRemoved(t *testing.T) {
	q := NewQueue()
	q.Push("a")
	q.Push("b")
	var got []string
	var left []int
	pop := func() {
		_, ok := q.Pop(func(item string) {
			got = append(got, item)
			left = append(left, len(q.items)) // under q.mu: a direct read is safe
		})
		if !ok {
			t.Fatal("Pop returned ok=false on a non-empty queue")
		}
	}
	pop()
	pop()
	if len(got) != 2 || got[0] != "a" || got[1] != "b" || len(left) != 2 || left[0] != 1 || left[1] != 0 {
		t.Errorf("callback saw %v with %v items left, want [a b] with [1 0]", got, left)
	}
	q.Close()
	if _, ok := q.Pop(func(string) { t.Error("callback called on a closed, empty queue") }); ok {
		t.Error("Pop returned ok=true on a closed, empty queue")
	}
}

// TestQueueLenDoesNotTakeTheLock — a snapshot holds the queue lock for the
// time it takes to write the file. Progress lines read Len() from the worker
// goroutines, so Len() must not wait for that lock.
func TestQueueLenDoesNotTakeTheLock(t *testing.T) {
	q := NewQueue()
	for _, s := range []string{"a", "b", "c"} {
		q.Push(s)
	}
	q.mu.Lock()
	got := make(chan int, 1)
	go func() { got <- q.Len() }()
	select {
	case n := <-got:
		if n != 3 {
			t.Errorf("Len = %d, want 3", n)
		}
	case <-time.After(time.Second):
		t.Fatal("Len blocked while the queue lock was held")
	}
	q.mu.Unlock()
}

// TestQueueSnapshotHoldsTheLock — nothing is taken or added while snapshot's
// callback runs, and the queue works normally again afterwards.
func TestQueueSnapshotHoldsTheLock(t *testing.T) {
	q := NewQueue()
	q.Push("a")
	q.Push("b")
	popped := make(chan string, 1)
	err := q.snapshot(func(items []string) error {
		if len(items) != 2 || items[0] != "a" || items[1] != "b" {
			t.Errorf("snapshot saw %v, want [a b]", items)
		}
		go func() {
			s, _ := q.Pop(nil)
			popped <- s
		}()
		select {
		case s := <-popped:
			t.Fatalf("Pop returned %q while snapshot held the lock", s)
		case <-time.After(20 * time.Millisecond):
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-popped:
		if s != "a" {
			t.Errorf("Pop after snapshot = %q, want a", s)
		}
	case <-time.After(time.Second):
		t.Fatal("Pop still blocked after snapshot returned")
	}
}
