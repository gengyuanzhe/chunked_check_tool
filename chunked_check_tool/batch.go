// batch.go
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// How one execution ended for one bucket. The words are the ones the log
// of the run uses.
const (
	statusOK         = "ok"          // finished: listing done, nothing failed
	statusFailed     = "failed"      // the execution's round is over, failures are left
	statusNotScanned = "not_scanned" // the storage refused the bucket; nothing was scanned
	statusSkipped    = "skipped"     // already finished before this execution; not touched
)

// prefixName is the file in the directory of a scan run that holds the
// prefix the run scans. A fresh run writes it; the executions that finish
// the run read it, so that a bucket they scan from the beginning is
// scanned with the same prefix as the run's first execution.
const prefixName = "prefix.txt"

// The names of the files of a bucket's directory that the code of a run
// reads or removes. output.go opens the files under the same names.
const (
	checkFailedName     = "check_failed.txt"
	mpCheckFailedName   = "mp_check_failed.txt"
	listFailedName      = "list_failed.txt"
	listParseFailedName = "list_parse_failed.txt"
	parseFailedName     = "parse_failed.txt"
)

// clearedAtRoot are the files of a bucket's directory that a scan from the
// beginning removes before it starts, together with their ".tmp" forms:
// the results and the progress records of earlier rounds. Everything in
// them is produced again by the scan. The logs are kept.
var clearedAtRoot = []string{
	listCheckpointName, checkCheckpointName, checkListName,
	checkFailedName, mpCheckFailedName, listFailedName, listParseFailedName, parseFailedName,
}

// bucketResult is what one execution did with one bucket.
//
// A bucket that was scanned carries the numbers of that scan, the ones its
// own summary prints; one that was checked again carries the numbers of
// that recheck. They belong to this execution alone: nothing is added up
// over the executions that finished the bucket. A bucket that was not
// scanned carries the reason in Err.
type bucketResult struct {
	Bucket   string
	Status   string
	Err      error
	Scan     *StatsSnapshot // the listing and checking of this execution, when one ran
	ScanMode RunMode        // the mode Scan's numbers are printed in
	Recheck  *StatsSnapshot // the recheck of this execution, when one ran
}

// lines are the bucket's lines for the log of the run: the numbers of the
// scan and of the recheck, each with the bucket's status, or the reason it
// was not scanned. A skipped bucket has its name and nothing else: it was
// not processed in this execution.
func (r bucketResult) lines() []string {
	switch r.Status {
	case statusNotScanned:
		return []string{"bucket=" + r.Bucket + " not_scanned err=" + errorOnOneLine(r.Err)}
	case statusSkipped:
		return []string{"bucket=" + r.Bucket + " skipped"}
	}
	var lines []string
	if r.Scan != nil {
		lines = append(lines, fmt.Sprintf("bucket=%s scan %s %s", r.Bucket, r.Status, snapshotValues(*r.Scan, r.ScanMode)))
	}
	if r.Recheck != nil {
		lines = append(lines, fmt.Sprintf("bucket=%s recheck %s %s", r.Bucket, r.Status, snapshotValues(*r.Recheck, ModeCheckFile)))
	}
	return lines
}

// notOK reports whether the bucket needs another execution.
func (r bucketResult) notOK() bool {
	return r.Status != statusOK && r.Status != statusSkipped
}

// runScanBatch scans the configured buckets one after the other, in the
// order of the config (only the one named by onlyBucket, when it is not
// empty). A fresh run writes into cfg.OutputDir. When resumeDir is not
// empty, nothing is scanned from the beginning for its own sake: the run
// in that directory is finished, every bucket of it that is not finished
// yet (see scanBucketInRun), and the results go back into that directory.
//
// The run's own log is <dir>/run.log: the accounts, each bucket's lines
// as it ends, and a summary grouped by account. Each bucket also keeps its
// own run.log in its directory, as a scan of one bucket always did.
//
// The returned error is nil when every bucket is ok or was skipped. A
// bucket the storage refused, or one with failures left, makes the run
// end with an error that says how to finish the buckets. An error that
// stops the run before it gets to the end (the storage gives no answer,
// the results cannot be written) is returned as it is.
func runScanBatch(cfg *Config, onlyBucket, prefix, resumeDir, cfgPath string, stdout, stderr io.Writer) error {
	buckets, err := cfg.buckets(onlyBucket)
	if err != nil {
		return err
	}
	dir := cfg.OutputDir
	resume := resumeDir != ""
	if resume {
		if !isScanRunDir(resumeDir) {
			return fmt.Errorf("-resume-dir %s: not the output directory of a scan run (its run.log has no account list)", resumeDir)
		}
		dir = resumeDir
		if prefix, err = readScanPrefix(dir); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("mkdir output: %w", err)
	}
	// The run's log opens before any bucket's files do.
	runLog, err := os.OpenFile(filepath.Join(dir, "run.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open run.log: %w", err)
	}
	defer runLog.Close()
	blog := io.MultiWriter(stdout, runLog)
	logBatchf(blog, "=== accounts ===")
	for i, a := range cfg.Accounts {
		logBatchf(blog, "%s", accountLine(i, a))
	}
	if !resume {
		if err := writeScanPrefix(dir, prefix); err != nil {
			logBatchf(blog, "stopped err=%s", errorOnOneLine(err))
			return err
		}
	}

	var results []bucketResult
	for _, bkt := range buckets {
		logBatchf(blog, "bucket=%s start", bkt)
		res, err := scanBucketInRun(cfg, bkt, prefix, dir, resume, cfgPath, stdout, stderr)
		// An error here is one that stops the run: it is not a bucket that
		// could not be scanned (that is statusNotScanned), and the
		// execution's round of the bucket did not end normally.
		if err != nil {
			// The run stops here; its log says why, after the bucket it stopped on.
			logBatchf(blog, "bucket=%s stopped err=%s", bkt, errorOnOneLine(err))
			return fmt.Errorf("bucket %s: %w", bkt, err)
		}
		for _, line := range res.lines() {
			logBatchf(blog, "%s", line)
		}
		results = append(results, res)
	}

	logBatchf(blog, "=== batch summary ===")
	// The summary is grouped by account: a line for the account, then each
	// of its buckets, so that every bucket's result can be read without
	// opening the bucket's directory.
	byBucket := make(map[string]bucketResult, len(results))
	for _, res := range results {
		byBucket[res.Bucket] = res
	}
	notOK := 0
	for i, a := range cfg.Accounts {
		headingWritten := false
		for _, bkt := range a.Buckets {
			res, inRun := byBucket[bkt]
			if !inRun {
				continue // -bkt did not select this bucket
			}
			if !headingWritten {
				logBatchf(blog, "%s", accountLine(i, a))
				headingWritten = true
			}
			for _, line := range res.lines() {
				logBatchf(blog, "%s", line)
			}
			if res.notOK() {
				notOK++
			}
		}
	}
	logBatchf(blog, "buckets=%d ok=%d not_ok=%d", len(results), len(results)-notOK, notOK)
	if notOK > 0 {
		return fmt.Errorf("%d of %d buckets are not ok; to finish them run again with -resume-dir %s", notOK, len(results), dir)
	}
	return nil
}

// scanBucketInRun is one execution's work on one bucket of the run in
// dir. It returns what the execution did, for the run's log, and the
// error that stops the run, if one came up.
//
// A fresh run scans the bucket from the beginning: the results an earlier
// run left in the bucket's directory are removed first, since everything
// in them is produced again. A run that is being finished goes on from
// where the bucket's directory says the bucket stopped (see
// finishBucketInRun).
//
// When the storage answers the check of a bucket with a refusal, the
// bucket is not scanned and the run goes on (statusNotScanned); when it
// gives no answer, the error is returned and the run stops, as every
// bucket would meet the same.
func scanBucketInRun(cfg *Config, bucket, prefix, dir string, resume bool, cfgPath string, stdout, stderr io.Writer) (bucketResult, error) {
	bcfg := cfg.forBucket(bucket)
	bucketDir := filepath.Join(dir, bucket)
	// The bucket's results go into its own directory: to a scan of the
	// bucket it is what output_dir is to a scan of one bucket on its own.
	bcfg.OutputDir = bucketDir
	if resume {
		return finishBucketInRun(bcfg, bucket, prefix, bucketDir, cfgPath, stdout, stderr)
	}
	res := bucketResult{Bucket: bucket}
	if err := os.MkdirAll(bucketDir, 0755); err != nil {
		return res, fmt.Errorf("mkdir output: %w", err)
	}
	if err := clearBucketResults(bucketDir); err != nil {
		return res, err
	}
	snap, err := scanWithBucketLog(bcfg, bucket, prefix, "", "", bucketDir, cfgPath, stdout, stderr)
	if err != nil {
		return scanStopped(res, err)
	}
	return withScanNumbers(bcfg, res, snap, bucketDir), nil
}

// finishBucketInRun is one execution's work on one bucket of a run that is
// being finished with -resume-dir. One execution moves a bucket forward by
// at most one round of each kind; failures that appear in a round wait for
// the next execution, because some never go away (a deleted object fails
// every check) and an execution has to end.
//
//  1. A bucket that is finished (scanBucketDone) is skipped.
//  2. The listing needs nothing more when the checkpoint is an empty
//     file. A checkpoint that can be read continues the listing. Without a
//     usable checkpoint the bucket is listed from the beginning, after the
//     results of the earlier attempt are removed: the scan produces all of
//     them again.
//  3. The objects whose check failed before this execution get a recheck
//     round of their own, unless one is in progress: their rows become
//     check_list.txt and leave the failures files, which fixes what this
//     round covers.
//  4. The listing of step 2, when there is one.
//  5. The recheck that is in progress, started in step 3 or earlier.
//  6. Whether the bucket is finished now.
//
// Step 3 comes before step 4 on purpose: an object that fails its check
// while step 4 lists lands in check_failed.txt after the earlier rows were
// taken, so it is not checked again in this execution.
func finishBucketInRun(bcfg *Config, bucket, prefix, bucketDir, cfgPath string, stdout, stderr io.Writer) (bucketResult, error) {
	res := bucketResult{Bucket: bucket}
	if scanBucketDone(bucketDir) {
		res.Status = statusSkipped
		return res, nil
	}
	listed := checkpointEmpty(bucketDir)
	fromTheBeginning := false
	if !listed {
		if err := checkpointUsable(bucketDir); err != nil {
			fromTheBeginning = true
			// Hours of listing are given up here: the bucket's log says why.
			noteInBucketLog(bucketDir, "list_checkpoint.txt is not used to go on with (%s): the earlier results are removed and the bucket is scanned from the beginning", errorOnOneLine(err))
		}
	}
	if !fromTheBeginning {
		// The rows of list_failed.txt name directories that the checkpoint
		// lists again, or that the listing rediscovers. Left in place they
		// would mix with this round's failures and be retried once more.
		if err := os.Remove(filepath.Join(bucketDir, listFailedName)); err != nil && !os.IsNotExist(err) {
			return res, err
		}
		if !recheckInProgress(bucketDir) {
			if err := startRecheckRound(bucketDir); err != nil {
				return res, err
			}
		}
	}
	if !listed {
		if fromTheBeginning {
			if err := os.MkdirAll(bucketDir, 0755); err != nil {
				return res, fmt.Errorf("mkdir output: %w", err)
			}
			if err := clearBucketResults(bucketDir); err != nil {
				return res, err
			}
		}
		resumeList := ""
		if !fromTheBeginning {
			resumeList = bucketDir
		}
		snap, err := scanWithBucketLog(bcfg, bucket, prefix, "", resumeList, bucketDir, cfgPath, stdout, stderr)
		if err != nil {
			return scanStopped(res, err)
		}
		res = withScanNumbers(bcfg, res, snap, bucketDir)
	}
	if !fromTheBeginning && recheckInProgress(bucketDir) {
		snap, err := recheckWithBucketLog(bcfg, bucket, bucketDir, cfgPath, stdout, stderr)
		if err != nil {
			return scanStopped(res, err)
		}
		res.Recheck = &snap
	}
	res.Status = statusFailed
	if scanBucketDone(bucketDir) {
		res.Status = statusOK
	}
	return res, nil
}

// withScanNumbers records the numbers of a scan the execution ran.
func withScanNumbers(bcfg *Config, res bucketResult, snap StatsSnapshot, bucketDir string) bucketResult {
	res.Scan, res.ScanMode = &snap, ModeListOnly
	if bcfg.IsCheck {
		res.ScanMode = ModeListCheck
	}
	res.Status = statusFailed
	if scanBucketDone(bucketDir) {
		res.Status = statusOK
	}
	return res
}

// scanStopped sorts out an error that ended a scan or a recheck before it
// did anything: a refusal from the storage leaves the bucket not scanned
// and the run goes on; anything else stops the run.
func scanStopped(res bucketResult, err error) (bucketResult, error) {
	if extractHTTPStatusCode(err) != 0 {
		res.Status, res.Err = statusNotScanned, err
		return res, nil
	}
	return res, err
}

// checkpointEmpty reports whether the bucket's list_checkpoint.txt exists
// and is empty: the listing found nothing left to do, and wrote so after
// the results were on disk.
func checkpointEmpty(bucketDir string) bool {
	fi, err := os.Stat(filepath.Join(bucketDir, listCheckpointName))
	return err == nil && fi.Size() == 0
}

// checkpointUsable returns nil when the bucket's list_checkpoint.txt can
// seed a scan — it exists, is whole, and every line of it reads — and
// otherwise the reason it cannot. It only reads the file: the scan that
// goes on from it queues the directories itself. Reading it once more
// than, and apart from, queuing it keeps a bucket with millions of
// directories from holding the listing in memory twice.
func checkpointUsable(bucketDir string) error {
	_, err := forEachJournalRow(filepath.Join(bucketDir, listCheckpointName), func(_ int, line string) (bool, error) {
		ev, err := parseJournalLine(line)
		if err != nil {
			return false, err
		}
		return ev.Kind != journalEventListed, nil
	})
	return err
}

// startRecheckRound begins a recheck of the objects whose check failed:
// the rows of check_failed.txt and mp_check_failed.txt become the recheck's
// list, and the two files are removed, so that what fails from now on is
// told apart from what failed before. putRunList writes the list: it also
// removes the checkpoint of the recheck before, which names a row of that
// recheck's list and would send this one past its own first rows. Nothing
// happens when neither file holds a row.
func startRecheckRound(bucketDir string) error {
	var failures []string
	for _, name := range []string{checkFailedName, mpCheckFailedName} {
		if fi, err := os.Stat(filepath.Join(bucketDir, name)); err == nil && fi.Size() > 0 {
			failures = append(failures, name)
		}
	}
	if len(failures) == 0 {
		return nil
	}
	err := putRunList(bucketDir, checkRunFiles, func(w *bufio.Writer) error {
		for _, name := range failures {
			if err := copyWholeRows(w, filepath.Join(bucketDir, name), bucketDir); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, name := range failures {
		if err := os.Remove(filepath.Join(bucketDir, name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// copyWholeRows writes the lines of the file at path to w. A last line
// without a newline is left out: it was being written when the process
// stopped, and half a row names no object. The bucket's log says so.
func copyWholeRows(w *bufio.Writer, path, bucketDir string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	for {
		line, err := r.ReadString('\n')
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				noteInBucketLog(bucketDir, "%s ends with a torn row (it has no newline; the process stopped while writing it); the row is left out of the recheck", filepath.Base(path))
			}
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := w.WriteString(line); err != nil {
			return err
		}
	}
}

// noteInBucketLog writes one line, with the time, to the bucket's run.log.
func noteInBucketLog(bucketDir, format string, args ...any) {
	f, err := os.OpenFile(filepath.Join(bucketDir, "run.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%s "+format+"\n", append([]any{logTime()}, args...)...)
}

// scanWithBucketLog scans one bucket with its own run.log open: the
// scan's output (config, progress, summary) and the log package's lines
// (snapshots, nodes isolated) go to the terminal and to that file while
// the scan runs. The log package's output is put back afterwards.
func scanWithBucketLog(bcfg *Config, bucket, prefix, listFile, resumeList, bucketDir, cfgPath string, stdout, stderr io.Writer) (StatsSnapshot, error) {
	runLogPath := filepath.Join(bucketDir, "run.log")
	runLog, err := os.OpenFile(runLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return StatsSnapshot{}, fmt.Errorf("open %s: %w", runLogPath, err)
	}
	defer runLog.Close()
	bucketOut := io.MultiWriter(stdout, runLog)
	log.SetOutput(io.MultiWriter(stderr, runLog))
	defer log.SetOutput(os.Stderr)
	printConfig(bucketOut, cfgPath, bcfg, bucket, prefix, listFile, "", "", resumeList, "", "", runLogPath)
	return scanBucket(bcfg, bucket, prefix, listFile, resumeList, bucketOut)
}

// recheckWithBucketLog is scanWithBucketLog for the recheck of the objects
// whose check failed: the recheck of the bucket's directory goes on from
// its own checkpoint, or starts at its first row when it has none.
func recheckWithBucketLog(bcfg *Config, bucket, bucketDir, cfgPath string, stdout, stderr io.Writer) (StatsSnapshot, error) {
	runLogPath := filepath.Join(bucketDir, "run.log")
	runLog, err := os.OpenFile(runLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return StatsSnapshot{}, fmt.Errorf("open %s: %w", runLogPath, err)
	}
	defer runLog.Close()
	bucketOut := io.MultiWriter(stdout, runLog)
	log.SetOutput(io.MultiWriter(stderr, runLog))
	defer log.SetOutput(os.Stderr)
	printConfig(bucketOut, cfgPath, bcfg, bucket, "", "", "", "", "", bucketDir, "", runLogPath)
	return checkFileBucket(bcfg, bucket, "", bucketDir, bucketOut)
}

// scanBucketDone reports whether the bucket in bucketDir is finished:
// its listing is done and left nothing failed, and so is its checking.
// It reads the files of the bucket's directory only; nothing else records
// it.
//
//   - list_checkpoint.txt is an empty file: no directory is left to list.
//     A directory leaves the checkpoint only once its pages are all listed
//     and every object on them is checked, and the checkpoint is written
//     only after the results are on disk.
//   - check_failed.txt and mp_check_failed.txt are empty or do not exist.
//     An object whose check failed counts as checked (its row is in one of
//     these files), so the files say whether any check failed.
//   - No recheck is in progress (see recheckInProgress).
func scanBucketDone(bucketDir string) bool {
	if fi, err := os.Stat(filepath.Join(bucketDir, listCheckpointName)); err != nil || fi.Size() != 0 {
		return false
	}
	for _, name := range []string{checkFailedName, mpCheckFailedName} {
		if fi, err := os.Stat(filepath.Join(bucketDir, name)); err == nil && fi.Size() > 0 {
			return false
		}
	}
	return !recheckInProgress(bucketDir)
}

// recheckInProgress reports whether the bucket's directory holds a recheck
// that has not handled every row of its list yet: check_list.txt exists
// and the row of check_checkpoint.txt is below the number of rows. A list
// whose rows cannot be counted counts as in progress: nothing is skipped
// on a doubt.
func recheckInProgress(bucketDir string) bool {
	listPath := filepath.Join(bucketDir, checkRunFiles.list)
	if _, err := os.Stat(listPath); err != nil {
		return false
	}
	rows, err := countRows(listPath)
	if err != nil {
		return true
	}
	checkpoint, err := readCheckpoint(bucketDir, checkRunFiles)
	return err != nil || checkpoint < rows
}

// countRows returns the number of lines of the file at path; a last line
// without a newline is a line too.
func countRows(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var rows int64
	r := bufio.NewReaderSize(f, 1<<20)
	for {
		line, err := r.ReadString('\n')
		if len(line) > 0 {
			rows++
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return rows, nil
			}
			return rows, err
		}
	}
}

// clearBucketResults removes the results an earlier run left in the
// bucket's directory, before the bucket is scanned from the beginning:
// the files at its root listed in clearedAtRoot (and their ".tmp" forms)
// and every result file in the owner directories under it. The logs stay.
// The checkpoint goes first: stopped half-way, the directory is one whose
// listing is not known to be finished, which the next execution scans
// from the beginning again.
func clearBucketResults(bucketDir string) error {
	for _, name := range clearedAtRoot {
		for _, n := range []string{name, name + ".tmp"} {
			if err := os.Remove(filepath.Join(bucketDir, n)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	entries, err := os.ReadDir(bucketDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		ownerDir := filepath.Join(bucketDir, e.Name())
		files, err := os.ReadDir(ownerDir)
		if err != nil {
			return err
		}
		for _, f := range files {
			if f.IsDir() {
				continue
			}
			if name := f.Name(); strings.HasSuffix(name, ".txt") || strings.HasSuffix(name, ".txt.tmp") {
				if err := os.Remove(filepath.Join(ownerDir, name)); err != nil && !os.IsNotExist(err) {
					return err
				}
			}
		}
	}
	return nil
}

// isScanRunDir reports whether dir is the output directory of a scan run:
// its run.log holds the account list every scan run writes first. The
// directory of one bucket has a run.log too, without the list.
func isScanRunDir(dir string) bool {
	data, err := os.ReadFile(filepath.Join(dir, "run.log"))
	return err == nil && strings.Contains(string(data), "=== accounts ===")
}

// writeScanPrefix makes <dir>/prefix.txt hold the run's prefix, whole or
// not at all (a temporary file that is renamed into place).
func writeScanPrefix(dir, prefix string) error {
	path := filepath.Join(dir, prefixName)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(escapeServerField(prefix)), 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// readScanPrefix returns the prefix the run in dir scans; a directory
// without the file scans whole buckets.
func readScanPrefix(dir string) (string, error) {
	data, err := os.ReadFile(filepath.Join(dir, prefixName))
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return url.QueryUnescape(string(data))
}

// accountLine is the log's description of one account: its number, its
// AK (the SK is not written) and its buckets.
func accountLine(index int, a Account) string {
	return fmt.Sprintf("account=%d ak=%s sk=*** buckets=[%s]", index, a.AK, strings.Join(a.Buckets, ", "))
}

// logBatchf writes one line of the run's log to w: the time, a space, the
// line, a newline.
func logBatchf(w io.Writer, format string, args ...any) {
	fmt.Fprintf(w, "%s "+format+"\n", append([]any{logTime()}, args...)...)
}

// errorOnOneLine puts an error on one line: a record of the run's log
// never spans two.
func errorOnOneLine(err error) string {
	return strings.ReplaceAll(strings.ReplaceAll(err.Error(), "\r\n", " "), "\n", " ")
}
