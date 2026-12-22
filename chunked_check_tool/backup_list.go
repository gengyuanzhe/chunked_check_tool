// backup_list.go
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
)

// backupListName is the file a backup run keeps in its result directory:
// the list it is backing up. A -backup-file run copies its input there; a
// -resume-backup run writes there what the previous run had not handled.
// Either way the directory then holds the run's list and, as the run goes,
// its checkpoint, which is all the next run needs to go on from there.
const backupListName = "backup_list.txt"

// runFiles names what a run that works through a list keeps in its result
// directory — the list and, as the run goes, its checkpoint — and the word
// the run goes by in run.log. The -check-file and -backup-file modes each
// have their own, so a backup run and a check-file run can share a result
// directory without writing over each other's files.
type runFiles struct {
	who        string // "backup" or "check": how the run's log lines begin
	list       string // the run's list, e.g. backup_list.txt
	checkpoint string // the run's checkpoint, e.g. backup_checkpoint.txt
}

var backupRunFiles = runFiles{"backup", backupListName, backupCheckpointName}

// checkListName and checkCheckpointName are the check-file mode's
// counterparts of the two files above: the list a -check-file run works
// through, and its checkpoint.
const (
	checkListName       = "check_list.txt"
	checkCheckpointName = "check_checkpoint.txt"
)

// checkRunFiles belongs to the -check-file mode (see runCheckFile).
var checkRunFiles = runFiles{"check", checkListName, checkCheckpointName}

// putRunList makes <dir>/<files.list> hold what write writes, whole or not
// at all. The new list is written under a temporary name and synced before
// it is renamed into place, so a crash cannot leave a shortened list: a run
// that went on from one would skip rows without knowing.
//
// The directory's checkpoint is removed between the two steps, after the
// new list is complete and before it is visible. The checkpoint describes
// the list that was there; left in place beside a new, shorter list it
// would send the next run past rows that were never handled. The removal
// is made durable before the list is renamed, so that a power loss cannot
// leave the new list beside the old checkpoint.
//
// When a step fails, the temporary list is removed: left in the directory,
// it would look like a list waiting to be put in place. When the write
// fails nothing else changes: the old list and its checkpoint both stay.
func putRunList(dir string, files runFiles, write func(w *bufio.Writer) error) error {
	path := filepath.Join(dir, files.list)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	err = write(w)
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Remove(filepath.Join(dir, files.checkpoint)); err != nil && !errors.Is(err, os.ErrNotExist) {
		os.Remove(tmp)
		return err
	}
	// A filesystem that cannot fsync a directory costs the guarantee above,
	// not the run: the failure is logged, as the journal logs the failure of
	// its own directory fsync.
	if err := listDirSync(dir); err != nil {
		log.Printf("%s: fsync %s: %v", files.who, dir, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// listDirSync makes the directory's latest change — for putRunList, the
// removal of a file — reach the disk. A var so tests can observe the call
// and fail it.
var listDirSync = fsyncDir

// fsyncDir fsyncs the directory dir.
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return err
	}
	return d.Close()
}

// copyRunList makes <dir>/<files.list> a copy of src.
func copyRunList(src, dir string, files runFiles) error {
	return putRunList(dir, files, func(w *bufio.Writer) error {
		f, err := os.Open(src)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(w, f)
		return err
	})
}

// writeResumeList makes <dir>/<files.list> hold the rows of the list in
// prev after prev's checkpoint: every row the run in prev did not handle.
// It returns how many rows that list has, the row of the checkpoint, and
// how many rows were written.
//
// A checkpoint past the end of the list is refused: it describes some other
// list, and going on from it would skip rows of this one.
func writeResumeList(prev, dir string, files runFiles) (listRows, checkpoint, remaining int64, err error) {
	checkpoint, err = readCheckpoint(prev, files)
	if err != nil {
		return 0, 0, 0, err
	}
	// The check runs inside the write, before the new list replaces the old
	// one: refused here, a bad checkpoint leaves the directory as it was.
	err = putRunList(dir, files, func(w *bufio.Writer) error {
		var err error
		listRows, err = copyRowsAfter(filepath.Join(prev, files.list), checkpoint+1, w)
		if err != nil {
			return err
		}
		if checkpoint > listRows {
			return fmt.Errorf("%s: the checkpoint names row %d, but the list has %d rows", prev, checkpoint, listRows)
		}
		return nil
	})
	if err != nil {
		return 0, 0, 0, err
	}
	return listRows, checkpoint, listRows - checkpoint, nil
}

// runListInPlace returns the checkpoint of the list already in dir and how
// many rows that list has: a run that goes on with that list starts at the
// row after the checkpoint and keeps the row numbers the list has, so the
// list is not written again. A checkpoint past the end of the list is
// refused, as writeResumeList refuses it.
func runListInPlace(dir string, files runFiles) (checkpoint, listRows int64, err error) {
	if checkpoint, err = readCheckpoint(dir, files); err != nil {
		return 0, 0, err
	}
	if listRows, err = countRows(filepath.Join(dir, files.list)); err != nil {
		return 0, 0, err
	}
	if checkpoint > listRows {
		return 0, 0, fmt.Errorf("%s: the checkpoint names row %d, but the list has %d rows", dir, checkpoint, listRows)
	}
	return checkpoint, listRows, nil
}

// copyRowsAfter writes to w the lines of path from line first on, as they
// are; a last line without a newline gets one. It returns how many lines
// the file has.
func copyRowsAfter(path string, first int64, w *bufio.Writer) (lines int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	for {
		line, err := r.ReadString('\n')
		if len(line) > 0 {
			lines++
			if lines >= first {
				if _, err := w.WriteString(line); err != nil {
					return lines, err
				}
				if !strings.HasSuffix(line, "\n") {
					if err := w.WriteByte('\n'); err != nil {
						return lines, err
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return lines, nil
			}
			return lines, err
		}
	}
}
