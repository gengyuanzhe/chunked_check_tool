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

// putBackupList makes <dir>/backup_list.txt hold what write writes, whole
// or not at all. The new list is written under a temporary name and synced
// before it is renamed into place, so a crash cannot leave a shortened
// list: a run that went on from one would skip rows without knowing.
//
// The directory's checkpoint is removed between the two steps, after the
// new list is complete and before it is visible. The checkpoint describes
// the list that was there; left in place beside a new, shorter list it
// would send the next run past rows that were never handled. The removal
// is made durable before the list is renamed, so that a power loss cannot
// leave the new list beside the old checkpoint. When the write fails
// nothing changes: the old list and its checkpoint both stay.
func putBackupList(dir string, write func(w *bufio.Writer) error) error {
	path := filepath.Join(dir, backupListName)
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
	if err := os.Remove(filepath.Join(dir, backupCheckpointName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// A filesystem that cannot fsync a directory costs the guarantee above,
	// not the run: the failure is logged, as the journal logs the failure of
	// its own directory fsync.
	if err := backupDirSync(dir); err != nil {
		log.Printf("backup: fsync %s: %v", dir, err)
	}
	return os.Rename(tmp, path)
}

// backupDirSync makes the directory's latest change — for putBackupList, the
// removal of a file — reach the disk. A var so tests can observe the call
// and fail it.
var backupDirSync = fsyncDir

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

// copyBackupList makes <dir>/backup_list.txt a copy of src.
func copyBackupList(src, dir string) error {
	return putBackupList(dir, func(w *bufio.Writer) error {
		f, err := os.Open(src)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(w, f)
		return err
	})
}

// writeResumeList makes <dir>/backup_list.txt hold the rows of the list in
// prev after prev's checkpoint: every row the run in prev did not handle.
// It returns how many rows that list has, the row of the checkpoint, and
// how many rows were written.
//
// A checkpoint past the end of the list is refused: it describes some other
// list, and going on from it would skip rows of this one.
func writeResumeList(prev, dir string) (listRows, checkpoint, remaining int64, err error) {
	checkpoint, err = readBackupCheckpoint(prev)
	if err != nil {
		return 0, 0, 0, err
	}
	// The check runs inside the write, before the new list replaces the old
	// one: refused here, a bad checkpoint leaves the directory as it was.
	err = putBackupList(dir, func(w *bufio.Writer) error {
		var err error
		listRows, err = copyRowsAfter(filepath.Join(prev, backupListName), checkpoint+1, w)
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
