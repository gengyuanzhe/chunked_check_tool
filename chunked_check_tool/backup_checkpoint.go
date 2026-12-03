// backup_checkpoint.go
package main

import "sync"

// rowTracker keeps the last row of the run's list before which every row
// has been handled. A row is handled once its result line — a success, a
// failure, a mismatch, or a malformed row's — has been handed to the output.
//
// The workers finish rows out of order: with row 28,000 still uploading,
// rows up to 30,000 may be done. The safe row is therefore not the last row
// handled but the one before the first row that is not handled yet: it
// moves only once every row up to it is done. A run's checkpoint is this
// number (see backupCheckpoints), and a resumed run starts at the row
// after it.
type rowTracker struct {
	mu     sync.Mutex
	safe   int64          // every row 1..safe is handled
	beyond map[int64]bool // handled rows above safe, waiting for the gap below them to close
}

func newRowTracker() *rowTracker {
	return &rowTracker{beyond: map[int64]bool{}}
}

// handled reports that row of the list is handled. Rows are numbered from 1.
func (t *rowTracker) handled(row int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if row != t.safe+1 {
		t.beyond[row] = true
		return
	}
	t.safe = row
	for t.beyond[t.safe+1] {
		delete(t.beyond, t.safe+1)
		t.safe++
	}
}

// safeRow returns n: every row up to n is handled.
func (t *rowTracker) safeRow() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.safe
}
