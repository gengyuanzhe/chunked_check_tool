package main

import (
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"
)

type RunMode int

const (
	ModeListCheck RunMode = iota // bucket LIST + check (is_check=true)
	ModeListOnly                 // bucket LIST only (is_check=false)
	ModeCheckFile                // -check-file: verify tasks read from a local file (mixed format)
	ModeBackup                   // -backup-file: HEAD + relay (no probing)
)

type Stats struct {
	listedObjectsCount    atomic.Int64
	listedMpCount         atomic.Int64
	okObjectsCount        atomic.Int64
	okMpCount             atomic.Int64
	corruptedObjectsCount atomic.Int64
	corruptedMpCount      atomic.Int64
	listFailedCount       atomic.Int64
	parseFailedCount      atomic.Int64
	checkFailedCount      atomic.Int64
	mpCheckFailedCount    atomic.Int64
	listParseFailedCount  atomic.Int64
	listCalls             atomic.Int64
	getCalls              atomic.Int64

	// journalSnapshotFailedCount counts the journal snapshots of this run
	// that failed — the first and the last included.
	journalSnapshotFailedCount atomic.Int64

	// listLatency and getLatency hold the latency of LIST and GET requests
	// for the current period only (SetLatencyWindow): the latency figures
	// on the progress line. Nothing is kept for the whole run. Over a long
	// run an early spike fades from a whole-run average until it says
	// nothing about how the storage behaves now.
	listLatency         *LatencyTracker
	getLatency          *LatencyTracker
	backupOkCount       atomic.Int64
	backupFailedCount   atomic.Int64
	backupMismatchCount atomic.Int64

	// Input-file consumption for -check-file / -backup-file:
	// every line read (valid or malformed) bumps readLines. read=X is the
	// cumulative progress counter for the file modes, replacing the bucket
	// modes' list_all (no total is counted — a full pre-scan of the input
	// file is not worth the extra pass).
	readLines atomic.Int64

	// totalDurationNs is an atomic: the progress ticker reads it in
	// Snapshot while the run is going, and main sets it right before the
	// summary.
	totalDurationNs atomic.Int64
}

type StatsSnapshot struct {
	ListedObjects    int64
	ListedMp         int64
	ListedAll        int64
	OkObjects        int64
	OkMp             int64
	CorruptedObjects int64
	CorruptedMp      int64
	ListFailed       int64
	ParseFailed      int64
	CheckFailed      int64
	MpCheckFailed    int64
	ListParseFailed  int64
	ListCalls        int64
	ListLatencyAvgMs float64
	ListLatencyMaxMs float64
	GetCalls         int64
	GetLatencyAvgMs  float64
	GetLatencyMaxMs  float64
	BackupOk         int64
	BackupFailed     int64
	BackupMismatch   int64
	ReadLines        int64
	TotalSec         float64

	// JournalSnapshotFailed is how many journal snapshots this run failed to
	// write (journal_snapshot_failed in the summary of the bucket modes).
	JournalSnapshotFailed int64
}

func NewStats() *Stats {
	return &Stats{listLatency: &LatencyTracker{}, getLatency: &LatencyTracker{}}
}

// SetLatencyWindow sets how long a period the in-period LIST and GET
// latency figures cover (main passes cfg.latency_window_sec through).
func (s *Stats) SetLatencyWindow(d time.Duration) {
	s.listLatency.SetWindow(d)
	s.getLatency.SetWindow(d)
}

func (s *Stats) IncrListedObject()     { s.listedObjectsCount.Add(1) }
func (s *Stats) IncrListedMp()         { s.listedMpCount.Add(1) }
func (s *Stats) IncrOkObjects()        { s.okObjectsCount.Add(1) }
func (s *Stats) IncrOkMp()             { s.okMpCount.Add(1) }
func (s *Stats) IncrCorruptedObjects() { s.corruptedObjectsCount.Add(1) }
func (s *Stats) IncrCorruptedMp()      { s.corruptedMpCount.Add(1) }
func (s *Stats) IncrListFailed()       { s.listFailedCount.Add(1) }
func (s *Stats) IncrParseFailed()      { s.parseFailedCount.Add(1) }
func (s *Stats) IncrCheckFailed()      { s.checkFailedCount.Add(1) }
func (s *Stats) IncrMpCheckFailed()    { s.mpCheckFailedCount.Add(1) }
func (s *Stats) IncrListParseFailed()  { s.listParseFailedCount.Add(1) }
func (s *Stats) IncrBackupOk()         { s.backupOkCount.Add(1) }
func (s *Stats) IncrBackupFailed()     { s.backupFailedCount.Add(1) }
func (s *Stats) IncrBackupMismatch()   { s.backupMismatchCount.Add(1) }
func (s *Stats) IncrReadLine()         { s.readLines.Add(1) }

// IncrJournalSnapshotFailed counts one journal snapshot that failed.
func (s *Stats) IncrJournalSnapshotFailed() { s.journalSnapshotFailedCount.Add(1) }

// AddListCall records one LIST request: it counts towards list_calls, and
// its latency goes into the current period's figures.
func (s *Stats) AddListCall(latency time.Duration) {
	s.listCalls.Add(1)
	s.listLatency.Record(latency)
}

// AddGetCall records one RangeGet invocation's latency. Called once per
// public RangeGet call (a failed request is returned as it came — there
// is no retry), so getCalls counts every RangeGet issued, successful or
// failed.
func (s *Stats) AddGetCall(latency time.Duration) {
	s.getCalls.Add(1)
	s.getLatency.Record(latency)
}

func (s *Stats) SetTotalDuration(d time.Duration) { s.totalDurationNs.Store(int64(d)) }

func (s *Stats) Snapshot() StatsSnapshot {
	calls := s.listCalls.Load()
	getCalls := s.getCalls.Load()
	listedObj := s.listedObjectsCount.Load()
	listedMp := s.listedMpCount.Load()
	latSnap := s.listLatency.Snapshot()
	getLatSnap := s.getLatency.Snapshot()
	return StatsSnapshot{
		ListedObjects:    listedObj,
		ListedMp:         listedMp,
		ListedAll:        listedObj + listedMp,
		OkObjects:        s.okObjectsCount.Load(),
		OkMp:             s.okMpCount.Load(),
		CorruptedObjects: s.corruptedObjectsCount.Load(),
		CorruptedMp:      s.corruptedMpCount.Load(),
		ListFailed:       s.listFailedCount.Load(),
		ParseFailed:      s.parseFailedCount.Load(),
		CheckFailed:      s.checkFailedCount.Load(),
		MpCheckFailed:    s.mpCheckFailedCount.Load(),
		ListParseFailed:  s.listParseFailedCount.Load(),
		ListCalls:        calls,
		ListLatencyAvgMs: latSnap.AvgMs,
		ListLatencyMaxMs: latSnap.MaxMs,
		GetCalls:         getCalls,
		GetLatencyAvgMs:  getLatSnap.AvgMs,
		GetLatencyMaxMs:  getLatSnap.MaxMs,
		BackupOk:         s.backupOkCount.Load(),
		BackupFailed:     s.backupFailedCount.Load(),
		BackupMismatch:   s.backupMismatchCount.Load(),
		ReadLines:        s.readLines.Load(),
		TotalSec:         time.Duration(s.totalDurationNs.Load()).Seconds(),

		JournalSnapshotFailed: s.journalSnapshotFailedCount.Load(),
	}
}

// PrintSummary writes the final === summary === block. The metric set is
// mode-specific: the bucket modes print list_* + check outcomes, while
// -check-file / -backup-file print input consumption (read) plus only the
// outcomes those modes can produce — no S3 LIST happens there, so
// list_all/list_calls would be all-zero noise. journal_snapshot_failed is
// printed by the bucket modes only, 0 included: they write journal
// snapshots, the file-input modes do not, and a failed snapshot is otherwise
// only a line in run.log.
//
// The scan modes say how many LIST and GET requests were made and nothing
// about how long they took; the file-input modes do the same for GET. No
// summary carries a latency: latency is kept for the current period only,
// and that is on the progress lines.
func (s *Stats) PrintSummary(w io.Writer, mode RunMode) {
	printSummary(w, summaryPart{snap: s.Snapshot(), mode: mode})
}

// summaryPart is the numbers of one step of a run, for the run's summary.
type summaryPart struct {
	name string // names the step when the summary has more than one
	snap StatsSnapshot
	mode RunMode
}

// printSummary writes the === summary === block of a run with the numbers
// of each of its steps; a run of more than one step names them.
func printSummary(w io.Writer, parts ...summaryPart) {
	// The time says which run the summary belongs to: run.log is appended
	// to across runs. The lines after it are the same moment.
	fmt.Fprintf(w, "%s === summary ===\n", logTime())
	for _, p := range parts {
		if len(parts) > 1 {
			fmt.Fprintf(w, "%s:\n", p.name)
		}
		writeSummary(w, p.snap, p.mode)
	}
}

// writeSummary writes a step's numbers, the lines that follow the
// === summary === line of a summary.
func writeSummary(w io.Writer, snap StatsSnapshot, mode RunMode) {
	switch mode {
	case ModeCheckFile, ModeBackup:
		fmt.Fprintf(w, "read: %d total_sec: %.2f\n", snap.ReadLines, snap.TotalSec)
		fmt.Fprintf(w, "list_failed: %d\n", snap.ListFailed)
		// get_calls counts the probe reads only (RangeGet/RangeGetAt):
		// backup mode never probes, so it stays 0 there — the relay's
		// downloads and the tag and access-permission reads are not counted.
		fmt.Fprintf(w, "get_calls: %d\n", snap.GetCalls)
		switch mode {
		case ModeCheckFile:
			fmt.Fprintf(w, "ok_obj: %d corrupt_obj: %d ok_mp: %d corrupt_mp: %d check_failed: %d mp_check_failed: %d parse_failed: %d\n",
				snap.OkObjects, snap.CorruptedObjects, snap.OkMp, snap.CorruptedMp,
				snap.CheckFailed, snap.MpCheckFailed, snap.ParseFailed)
		default: // ModeBackup
			fmt.Fprintf(w, "backup_ok: %d backup_failed: %d backup_mismatch: %d parse_failed: %d\n",
				snap.BackupOk, snap.BackupFailed, snap.BackupMismatch, snap.ParseFailed)
		}
	case ModeListCheck:
		fmt.Fprintf(w, "list_all: %d (list_obj: %d list_mp: %d) total_sec: %.2f\n",
			snap.ListedAll, snap.ListedObjects, snap.ListedMp, snap.TotalSec)
		fmt.Fprintf(w, "list_calls: %d\n", snap.ListCalls)
		fmt.Fprintf(w, "get_calls: %d\n", snap.GetCalls)
		fmt.Fprintf(w, "ok_obj: %d corrupt_obj: %d ok_mp: %d corrupt_mp: %d list_failed: %d list_parse_failed: %d check_failed: %d mp_check_failed: %d\n",
			snap.OkObjects, snap.CorruptedObjects, snap.OkMp, snap.CorruptedMp,
			snap.ListFailed, snap.ListParseFailed, snap.CheckFailed, snap.MpCheckFailed)
		fmt.Fprintf(w, "journal_snapshot_failed: %d\n", snap.JournalSnapshotFailed)
	default: // ModeListOnly
		fmt.Fprintf(w, "list_all: %d (list_obj: %d list_mp: %d) total_sec: %.2f\n",
			snap.ListedAll, snap.ListedObjects, snap.ListedMp, snap.TotalSec)
		fmt.Fprintf(w, "list_calls: %d\n", snap.ListCalls)
		fmt.Fprintf(w, "list_failed: %d\n", snap.ListFailed)
		fmt.Fprintf(w, "journal_snapshot_failed: %d\n", snap.JournalSnapshotFailed)
	}
}

// snapshotValues writes a snapshot's numbers as name=value pairs on one
// line, total_sec last. It is the form the log of a run over several
// buckets uses (batch.go): every number is one the summary of the same
// mode prints, under the same name. The numbers belong to the one run
// that produced the snapshot; nothing is added up over several runs.
func snapshotValues(snap StatsSnapshot, mode RunMode) string {
	var b strings.Builder
	switch mode {
	case ModeListCheck:
		fmt.Fprintf(&b, "list_all=%d list_obj=%d list_mp=%d list_calls=%d get_calls=%d ok_obj=%d corrupt_obj=%d ok_mp=%d corrupt_mp=%d list_failed=%d list_parse_failed=%d check_failed=%d mp_check_failed=%d journal_snapshot_failed=%d",
			snap.ListedAll, snap.ListedObjects, snap.ListedMp, snap.ListCalls, snap.GetCalls,
			snap.OkObjects, snap.CorruptedObjects, snap.OkMp, snap.CorruptedMp,
			snap.ListFailed, snap.ListParseFailed, snap.CheckFailed, snap.MpCheckFailed, snap.JournalSnapshotFailed)
	case ModeListOnly:
		fmt.Fprintf(&b, "list_all=%d list_obj=%d list_mp=%d list_calls=%d list_failed=%d journal_snapshot_failed=%d",
			snap.ListedAll, snap.ListedObjects, snap.ListedMp, snap.ListCalls, snap.ListFailed, snap.JournalSnapshotFailed)
	case ModeCheckFile:
		fmt.Fprintf(&b, "read=%d list_failed=%d get_calls=%d ok_obj=%d corrupt_obj=%d ok_mp=%d corrupt_mp=%d check_failed=%d mp_check_failed=%d parse_failed=%d",
			snap.ReadLines, snap.ListFailed, snap.GetCalls, snap.OkObjects, snap.CorruptedObjects,
			snap.OkMp, snap.CorruptedMp, snap.CheckFailed, snap.MpCheckFailed, snap.ParseFailed)
	case ModeBackup:
		fmt.Fprintf(&b, "read=%d backup_ok=%d backup_failed=%d backup_mismatch=%d parse_failed=%d",
			snap.ReadLines, snap.BackupOk, snap.BackupFailed, snap.BackupMismatch, snap.ParseFailed)
	}
	fmt.Fprintf(&b, " total_sec=%.2f", snap.TotalSec)
	return b.String()
}
