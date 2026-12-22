// backup_checkpoint.go
package main

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// rowTracker keeps the last row of the run's list before which every row
// has been handled. A row is handled once its result line — a success, a
// failure, a mismatch, or a malformed row's — has been handed to the output.
//
// The workers finish rows out of order: with row 28,000 still uploading,
// rows up to 30,000 may be done. The safe row is therefore not the last row
// handled but the one before the first row that is not handled yet: it
// moves only once every row up to it is done. A run's checkpoint is this
// number (see rowCheckpoints), and a resumed run starts at the row
// after it.
type rowTracker struct {
	mu   sync.Mutex
	safe int64 // every row 1..safe is handled
	// runs are the handled rows above safe, as ranges [start, end). They are
	// in order and none touches the next. A worker held on one row while
	// the others go on adds no more than one range per worker: the rows
	// each of them finishes in a row join the same range. A set with one
	// entry per row would grow with every row finished after the held one.
	runs [][2]int64
}

func newRowTracker() *rowTracker {
	return &rowTracker{}
}

// newRowTrackerAfter is the tracker of a list whose first n rows an earlier
// run handled.
func newRowTrackerAfter(n int64) *rowTracker {
	return &rowTracker{safe: n}
}

// handled reports that row of the list is handled. Rows are numbered from 1.
func (t *rowTracker) handled(row int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if row <= t.safe {
		return
	}
	if row == t.safe+1 {
		t.safe++
		for len(t.runs) > 0 && t.runs[0][0] == t.safe+1 {
			t.safe = t.runs[0][1] - 1 // the range ends after its last row
			t.runs = t.runs[1:]
		}
		return
	}
	// The row is above the gap that holds the safe row back: it joins the
	// ranges before and after it if it touches them.
	i := sort.Search(len(t.runs), func(i int) bool { return t.runs[i][0] > row })
	if i > 0 && t.runs[i-1][1] == row {
		t.runs[i-1][1] = row + 1
		if i < len(t.runs) && t.runs[i][0] == row+1 {
			t.runs[i-1][1] = t.runs[i][1]
			t.runs = append(t.runs[:i], t.runs[i+1:]...)
		}
		return
	}
	if i < len(t.runs) && t.runs[i][0] == row+1 {
		t.runs[i][0] = row
		return
	}
	t.runs = append(t.runs, [2]int64{})
	copy(t.runs[i+1:], t.runs[i:])
	t.runs[i] = [2]int64{row, row + 1}
}

// safeRow returns n: every row up to n is handled.
func (t *rowTracker) safeRow() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.safe
}

// backupCheckpointName is the file a backup run keeps in its result
// directory: the safe row, which says that every row of the run's list up
// to it is handled. -resume-backup starts the next run at the row after it.
const backupCheckpointName = "backup_checkpoint.txt"

// readCheckpoint returns the row the checkpoint of dir names. A directory
// without a checkpoint gives 0: nothing is known to be handled.
func readCheckpoint(dir string, files runFiles) (int64, error) {
	path := filepath.Join(dir, files.checkpoint)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	row, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || row < 0 {
		return 0, fmt.Errorf("%s holds %q, want a row number", path, data)
	}
	return row, nil
}

// writeCheckpoint makes path hold row. It is written under a temporary name
// and renamed into place, so the checkpoint on disk is always whole: a
// process killed while writing leaves the previous one.
func writeCheckpoint(path string, row int64) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(row, 10)+"\n"), 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// rowCheckpoints writes the checkpoint of a run that works through a list —
// a backup run or a check-file run — while the run goes, and once more when
// it ends. out is the run's output, through the same resultFlusher the
// journal snapshots use; who is the run's name in run.log.
type rowCheckpoints struct {
	path     string
	interval time.Duration
	rows     *rowTracker
	out      resultFlusher
	who      string
	stop     chan struct{}
	done     chan struct{} // closed once the loop has left
}

func newCheckpoints(path string, interval time.Duration, rows *rowTracker, out resultFlusher, who string) *rowCheckpoints {
	return &rowCheckpoints{
		path:     path,
		interval: interval,
		rows:     rows,
		out:      out,
		who:      who,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// write records the safe row, after the result files on disk have caught
// up with it. The order matters: a row counts as handled when its result is
// handed to the output, but that line then waits in memory for a few
// seconds. A checkpoint written first could outlive a kill together with
// result lines that never reached the disk — a failure that leaves no
// trace, on a row the next run skips. When the results cannot be written
// the checkpoint stays where it was.
//
// A checkpoint that is written says so in the log, naming its row: it is
// the only place a running backup or check-file run shows how far its
// checkpoint is, and after a kill it is what tells how far the killed run
// had got.
func (c *rowCheckpoints) write() error {
	row := c.rows.safeRow()
	if err := c.out.FlushAndSync(); err != nil {
		return fmt.Errorf("write the result files: %w", err)
	}
	if err := writeCheckpoint(c.path, row); err != nil {
		return fmt.Errorf("write %s: %w", c.path, err)
	}
	log.Printf("%s: checkpoint %s: row %d", c.who, c.path, row)
	return nil
}

// Start writes a checkpoint every interval until Stop is called. One that
// cannot be written is logged and left to the next interval: the previous
// checkpoint stands, and a kill then costs a little more work.
func (c *rowCheckpoints) Start() {
	go func() {
		defer close(c.done)
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-ticker.C:
				if err := c.write(); err != nil {
					log.Printf("%s: checkpoint not written: %v", c.who, err)
				}
			}
		}
	}()
}

// Stop ends the loop and writes the last checkpoint. It returns once that
// is on disk, or has failed. It has to be called before the output is
// closed: the last checkpoint still asks the output to write its results.
func (c *rowCheckpoints) Stop() {
	close(c.stop)
	<-c.done
	if err := c.write(); err != nil {
		log.Printf("%s: checkpoint not written: %v", c.who, err)
	}
}

// backupJob is one row of the run's list on its way to a worker: the task
// the row parses to, and the row's number, by which the worker reports the
// row handled.
type backupJob struct {
	task BackupTask
	row  int64
}

// parseBackupJob parses one row of a backup run's list. The row's number is
// its line number in the list.
func parseBackupJob(line, bucket string, lineNum int) (backupJob, error) {
	task, err := parseMixedLine(line, bucket, lineNum)
	return backupJob{task: task, row: int64(lineNum)}, err
}

// checkCheckpointInterval is how often a -check-file run writes its
// checkpoint. A Config built without LoadConfig leaves the field at 0; that
// takes the default, as 0 in a config file does.
func checkCheckpointInterval(cfg *Config) time.Duration {
	if cfg.CheckCheckpointIntervalSec > 0 {
		return time.Duration(cfg.CheckCheckpointIntervalSec) * time.Second
	}
	return defaultCheckCheckpointIntervalSec * time.Second
}

// backupCheckpointInterval is how often a backup run writes its checkpoint.
// A Config built without LoadConfig leaves the field at 0; that takes the
// default, as 0 in a config file does.
func backupCheckpointInterval(cfg *Config) time.Duration {
	if cfg.BackupCheckpointIntervalSec > 0 {
		return time.Duration(cfg.BackupCheckpointIntervalSec) * time.Second
	}
	return defaultBackupCheckpointIntervalSec * time.Second
}
