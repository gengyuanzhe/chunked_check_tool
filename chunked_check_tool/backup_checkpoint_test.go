package main

import (
	"fmt"
	"sync"
	"testing"
)

func TestRowTrackerAdvancesOnlyPastHandledRows(t *testing.T) {
	rows := newRowTracker()
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d before any row is handled; want 0", got)
	}
	rows.handled(2) // finished before row 1
	rows.handled(3)
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d with row 1 not handled; want 0", got)
	}
	rows.handled(1)
	if got := rows.safeRow(); got != 3 {
		t.Fatalf("safe row = %d once rows 1, 2 and 3 are handled; want 3", got)
	}
}

// TestRowTrackerConcurrentHandled — the workers report their rows from
// their own goroutines. Once every row is reported, whatever the order,
// the safe row is the last row.
func TestRowTrackerConcurrentHandled(t *testing.T) {
	const last = 4000
	const workers = 8
	rows := newRowTracker()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			// Each worker takes every workers-th row, so the reports
			// interleave and arrive out of order.
			for row := int64(w + 1); row <= last; row += workers {
				rows.handled(row)
				if got := rows.safeRow(); got < 0 || got > last {
					panic(fmt.Sprintf("safe row %d outside 0..%d", got, last))
				}
			}
		}(w)
	}
	wg.Wait()
	if got := rows.safeRow(); got != last {
		t.Fatalf("safe row = %d once every row is handled; want %d", got, last)
	}
}
