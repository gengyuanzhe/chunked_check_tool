package main

import (
	"bufio"
	"fmt"
	"os"
)

// journal_resume.go — the reading half of the journal: seeding a
// -resume-list run from the snapshot the killed run left behind. The
// writing half (the progress table, the file format, the snapshot loop) is
// journal.go.

// seedFromJournal seeds a -resume-list run from the snapshot in
// list_checkpoint.txt, one line at a time. A discovered row puts its directory in
// the queue; a cursor row puts its directory in the queue with the marker
// its listing resumes from; a listed row — a page's start and end marker —
// goes into the lister's table of listed pages (see Lister.AddListedPage).
// Nothing else is kept: the file holds every directory that was not
// finished — millions of them on a big bucket — and all of them belong in
// the queue anyway.
//
// Call it before any list worker starts and before the snapshot loop does
// (run does both). The rows of one directory come in order, its cursor row
// and then its listed rows, and a worker that was already running could
// list that directory and queue the sub-prefixes of the listed page before
// the reader reached the listed row behind it. And when a line turns out to
// be malformed, the directories in front of it must not be scanned already.
//
// seeded says whether the file queued at least one directory. Every way the
// file can be unusable is an error, never a smaller scan: it cannot be read,
// its last line has no newline, a line is malformed, or it has no directory
// row at all. On an error nothing has been scanned; directories queued
// before the error stay in the queue, which the caller closes.
func seedFromJournal(path string, l *Lister) (seeded bool, err error) {
	return forEachJournalRow(path, func(_ int, line string) (bool, error) {
		return seedJournalLine(l, line)
	})
}

// forEachJournalRow reads the snapshot at path one line at a time and hands
// each line to fn with its number, from 1; fn reports whether the line
// was a directory row. It returns whether the file holds at least one
// directory row. Every way the file can be unusable is an error, the same
// ones seedFromJournal returns, so that a caller who only wants to know
// whether the file can be read gets the scan's own answer — and queues
// nothing (see checkpointUsable in batch.go).
func forEachJournalRow(path string, fn func(lineNum int, line string) (bool, error)) (anyDirectory bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return false, fmt.Errorf("journal %q: %w", path, err)
	}
	defer f.Close()
	// A file that does not end with a newline was truncated after it was
	// written. This tool writes a snapshot to a temp file, fsyncs it and
	// renames it whole, so a kill -9 cannot leave half a row; a torn one
	// means something else damaged the file, and the missing part is its
	// tail — where the in-flight directories are written. Decided from the
	// file size, before anything is queued.
	fi, err := f.Stat()
	if err != nil {
		return false, fmt.Errorf("journal %q: %w", path, err)
	}
	if fi.Size() > 0 {
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, fi.Size()-1); err != nil {
			return false, fmt.Errorf("journal %q: %w", path, err)
		}
		if last[0] != '\n' {
			return false, fmt.Errorf("journal %q ends with a torn line (the file was truncated)", path)
		}
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		directory, err := fn(lineNum, scanner.Text())
		if err != nil {
			return false, fmt.Errorf("journal %q line %d: %w", path, lineNum, err)
		}
		anyDirectory = anyDirectory || directory
	}
	if err := scanner.Err(); err != nil {
		return false, fmt.Errorf("journal %q: %w", path, err)
	}
	if !anyDirectory {
		return false, fmt.Errorf("journal %q has no pending directories: the run that wrote it had nothing left to do, or the path is wrong", path)
	}
	return true, nil
}

// seedJournalLine queues one row of a snapshot. It reports whether the row
// was a directory row, that is whether anything was queued.
func seedJournalLine(l *Lister, line string) (bool, error) {
	ev, err := parseJournalLine(line)
	if err != nil {
		return false, err
	}
	switch ev.Kind {
	case journalEventDiscovered:
		l.Seed(ev.Prefix)
	case journalEventCursor:
		l.SeedWithMarker(ev.Prefix, ev.Marker)
	case journalEventListed:
		l.AddListedPage(ev.Prefix, ev.Marker, ev.Next)
		return false, nil
	default:
		return false, fmt.Errorf("unknown journal row kind %d", ev.Kind)
	}
	return true, nil
}
