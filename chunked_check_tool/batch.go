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
// in them is produced again. When the storage answers the check of the
// bucket with a refusal, the bucket is not scanned and the run goes on
// (statusNotScanned); when it gives no answer, the error is returned and
// the run stops, as every bucket would meet the same.
func scanBucketInRun(cfg *Config, bucket, prefix, dir string, resume bool, cfgPath string, stdout, stderr io.Writer) (bucketResult, error) {
	bcfg := cfg.forBucket(bucket)
	bucketDir := filepath.Join(dir, bucket)
	// The bucket's results go into its own directory: to the scan it is
	// what output_dir is to a scan of one bucket.
	bcfg.OutputDir = bucketDir
	res := bucketResult{Bucket: bucket}
	if !resume {
		if err := os.MkdirAll(bucketDir, 0755); err != nil {
			return res, fmt.Errorf("mkdir output: %w", err)
		}
		if err := clearBucketResults(bucketDir); err != nil {
			return res, err
		}
	}
	snap, err := scanWithBucketLog(bcfg, bucket, prefix, "", "", bucketDir, cfgPath, stdout, stderr)
	if err != nil {
		if extractHTTPStatusCode(err) != 0 {
			res.Status, res.Err = statusNotScanned, err
			return res, nil
		}
		return res, err
	}
	mode := ModeListOnly
	if bcfg.IsCheck {
		mode = ModeListCheck
	}
	res.Scan, res.ScanMode = &snap, mode
	res.Status = statusFailed
	if scanBucketDone(bucketDir) {
		res.Status = statusOK
	}
	return res, nil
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
