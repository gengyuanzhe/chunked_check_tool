// batch_backup.go
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// The files of a scan run that hold the objects to back up, in the directory
// of each owner: the corrupted regular objects and the corrupted multipart
// objects.
const (
	corruptedObjectsName = "corrupted_objects.txt"
	corruptedMpName      = "corrupted_mp.txt"
)

// The words a backup run goes by: the line its run.log opens with, the file
// in its directory that names the scan run it reads, and the status of a
// bucket the storage refused.
const (
	backupAccountsMarker = "=== backup accounts ==="
	scanDirName          = "scan_dir.txt"
	statusNotBackedUp    = "not_backed_up"
)

// mergeScanRows makes <dir>/backup_list.txt hold the corrupted rows of the
// scan in scanBucketDir, the bucket's directory in a scan run: under every
// owner directory corrupted_objects.txt and then corrupted_mp.txt, each line
// as it is. A bucket directory that is not there gives an empty list; a last
// line without a newline is left out and noted in <dir>/run.log.
func mergeScanRows(dir, scanBucketDir string) error {
	entries, err := os.ReadDir(scanBucketDir)
	if os.IsNotExist(err) {
		err = nil
	}
	if err != nil {
		return err
	}
	return putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
		for _, owner := range entries {
			if !owner.IsDir() {
				continue
			}
			for _, name := range []string{corruptedObjectsName, corruptedMpName} {
				path := filepath.Join(scanBucketDir, owner.Name(), name)
				// The two files are created with their first row: one that is
				// not there holds none.
				if _, err := os.Stat(path); os.IsNotExist(err) {
					continue
				}
				if err := copyWholeRows(w, path, dir, "the retry"); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// scanNotFinishedReason says why the scan of the bucket whose results are in
// scanBucketDir, the bucket's directory in a scan run, is not finished: the
// first of its conditions that is not met. It returns "" when the scan is
// finished (scanBucketDone).
func scanNotFinishedReason(scanBucketDir string) string {
	if scanBucketDone(scanBucketDir) {
		return ""
	}
	if fi, err := os.Stat(scanBucketDir); err != nil || !fi.IsDir() {
		return "no results of a scan in " + scanBucketDir
	}
	if !checkpointEmpty(scanBucketDir) {
		return "the listing of its scan is not done"
	}
	for _, name := range []string{checkFailedName, mpCheckFailedName} {
		if fi, err := os.Stat(filepath.Join(scanBucketDir, name)); err == nil && fi.Size() > 0 {
			return "objects whose check failed are not rechecked"
		}
	}
	return "a recheck of its scan is in progress"
}

// scanNotFinishedLine is the run's line about a bucket whose scan was not
// finished when its list was read: the reason, and the command that backs
// the bucket up again once the scan is.
func scanNotFinishedLine(bucket, reason, scanDir string) string {
	return fmt.Sprintf("bucket=%s scan not finished: %s; the rows read are those the scan had written so far — back the bucket up again with -bkt %s -backup-dir %s once its scan is finished",
		bucket, reason, bucket, scanDir)
}

// backupState is what the directory of a bucket of a backup run says about
// the bucket's backup: the rows of its list, the row its checkpoint has
// reached, and whether a row failed.
type backupState struct {
	Rows       int64
	Checkpoint int64
	Failed     bool
}

// done reports whether every row of the list is handled and none failed.
func (st backupState) done() bool {
	return st.Checkpoint >= st.Rows && !st.Failed
}

// readBackupState reads the state of the backup in bucketDir: hasList is
// false, and the rest zero, when the directory has no backup_list.txt. A
// checkpoint that is not a row number or that names a row past the list, or
// a backup_failed.txt that cannot be looked at, is an error (invariant 32).
func readBackupState(bucketDir string) (st backupState, hasList bool, err error) {
	st.Rows, err = countRows(filepath.Join(bucketDir, backupListName))
	if os.IsNotExist(err) {
		return backupState{}, false, nil
	}
	if err != nil {
		return backupState{}, false, err
	}
	if st.Checkpoint, err = readCheckpoint(bucketDir, backupRunFiles); err != nil {
		return backupState{}, false, err
	}
	if st.Checkpoint > st.Rows {
		return backupState{}, false, fmt.Errorf("%s: the checkpoint names row %d, but the list has %d rows", bucketDir, st.Checkpoint, st.Rows)
	}
	failed, err := os.Stat(filepath.Join(bucketDir, "backup_failed.txt"))
	switch {
	case err == nil:
		st.Failed = failed.Size() > 0
	case !errors.Is(err, os.ErrNotExist):
		return backupState{}, false, err
	}
	return st, true, nil
}

// isBackupRunDir reports whether dir is the output directory of a backup
// run: its run.log has the line every backup run writes first.
func isBackupRunDir(dir string) bool {
	return runLogSays(dir, backupAccountsMarker)
}

// writeScanDir makes <dir>/scan_dir.txt hold the scan run's directory,
// whole or not at all (a temporary file that is renamed into place).
func writeScanDir(dir, scanDir string) error {
	path := filepath.Join(dir, scanDirName)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(scanDir+"\n"), 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// scanDirOf returns the directory of the scan run that the backup run in
// dir read, or "" when scan_dir.txt cannot be read.
func scanDirOf(dir string) string {
	data, err := os.ReadFile(filepath.Join(dir, scanDirName))
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(string(data), "\n")
}

// clearBackupResults removes the old lists and results at the root of the
// bucket's directory, the *.txt and *.txt.tmp files, so that none of an
// earlier run is taken for this one's. The logs stay, and a directory that
// is not there has nothing to remove.
func clearBackupResults(bucketDir string) error {
	entries, err := os.ReadDir(bucketDir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if name := e.Name(); !e.IsDir() && (strings.HasSuffix(name, ".txt") || strings.HasSuffix(name, ".txt.tmp")) {
			if err := os.Remove(filepath.Join(bucketDir, name)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// mergeBucketList makes <dir>/<bucket>/backup_list.txt the list of the
// bucket's rows in the scan run in scanDir (see mergeScanRows), and returns
// why the scan of the bucket is not finished, "" when it is. A reason is
// also noted in the bucket's own run.log.
func mergeBucketList(bucket, dir, scanDir string) (scanUnfinished string, err error) {
	bucketDir := filepath.Join(dir, bucket)
	if err := os.MkdirAll(bucketDir, 0755); err != nil {
		return "", fmt.Errorf("mkdir output: %w", err)
	}
	scanBucketDir := filepath.Join(scanDir, bucket)
	if scanUnfinished = scanNotFinishedReason(scanBucketDir); scanUnfinished != "" {
		noteInBucketLog(bucketDir, "%s", scanNotFinishedLine(bucket, scanUnfinished, scanDir))
	}
	err = mergeScanRows(bucketDir, scanBucketDir)
	return scanUnfinished, err
}

// backupWithBucketLog is scanWithBucketLog for the backup of one bucket of
// a run: the bucket's run.log is open while it runs, and the backup is the
// bucket's only step, so it prints the config and its own summary. The
// backup works on the list already in the bucket's directory, from the row
// after the directory's checkpoint.
func backupWithBucketLog(bcfg *Config, bucket, bucketDir, cfgPath string, stdout, stderr io.Writer) (StatsSnapshot, error) {
	return withBucketLog(bucketDir, stdout, stderr, func(bucketOut io.Writer, runLogPath string) (StatsSnapshot, error) {
		printConfig(bucketOut, cfgPath, bcfg, bucket, "", "", "", "", "", "", bucketDir, runLogPath)
		return backupBucket(bcfg, bucket, "", "", true, bucketOut)
	})
}

// backupStopped sorts out an error that ended a bucket's backup: a refusal
// from the storage leaves the bucket not backed up and the run goes on;
// anything else stops the run.
func backupStopped(res bucketResult, err error) (bucketResult, error) {
	if extractHTTPStatusCode(err) != 0 {
		res.Status, res.Err = statusNotBackedUp, err
		return res, nil
	}
	return res, err
}

// noBackupListErr is the error of a directory that holds no backup_list.txt.
func noBackupListErr(dir string) error {
	return fmt.Errorf("%s has no %s", dir, backupListName)
}

// notBackedUp is the result of a bucket whose list has rows and that has no
// backup bucket in backup_buckets.
func notBackedUp(bucket string, rows int64) bucketResult {
	return bucketResult{
		Bucket: bucket, Status: statusNotBackedUp,
		Err: fmt.Errorf("backup_buckets has no backup bucket for bucket %s, which has %d rows to back up", bucket, rows),
	}
}

// backUpBucket is one execution's backup of the list in bucketDir, the
// bucket's directory of a backup run, done as -resume-backup on that
// directory does it (invariant 32). A list without a row gives a line of
// zeros; one with a row and no backup bucket leaves the bucket not backed
// up, and the run goes on.
func backUpBucket(bcfg *Config, bucket, bucketDir, cfgPath string, stdout, stderr io.Writer) (bucketResult, error) {
	res := bucketResult{Bucket: bucket}
	st, hasList, err := readBackupState(bucketDir)
	if err != nil {
		return res, err
	}
	if !hasList {
		return res, noBackupListErr(bucketDir)
	}
	if st.Rows == 0 {
		res.Status, res.Backup = statusOK, &StatsSnapshot{}
		return res, nil
	}
	if bcfg.BackupBucket == "" {
		return notBackedUp(bucket, st.Rows), nil
	}
	snap, err := backupWithBucketLog(bcfg, bucket, bucketDir, cfgPath, stdout, stderr)
	if err != nil {
		return backupStopped(res, err)
	}
	res.Backup = &snap
	if st, _, err = readBackupState(bucketDir); err != nil {
		return res, err
	}
	res.Status = statusFailed
	if st.done() {
		res.Status = statusOK
	}
	return res, nil
}

// startRetryRound begins the retry of the rows in bucketDir's
// backup_failed.txt: they become the bucket's new backup_list.txt, and only
// once that list is in place is the failures file removed (invariant 32).
func startRetryRound(bucketDir string) error {
	failedPath := filepath.Join(bucketDir, "backup_failed.txt")
	fi, err := os.Stat(failedPath)
	switch {
	case errors.Is(err, os.ErrNotExist), err == nil && fi.Size() == 0:
		return nil
	case err != nil:
		return err
	}
	if err := putRunList(bucketDir, backupRunFiles, func(w *bufio.Writer) error {
		return copyWholeRows(w, failedPath, bucketDir, "the retry")
	}); err != nil {
		return err
	}
	if err := os.Remove(failedPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// finishBackupBucketInRun is one execution's work on one bucket of a backup
// run that is being finished with -resume-dir: at most one round, which
// leaves the bucket skipped, gone on with from its checkpoint, or given a
// retry round (invariant 32). A file of its directory that cannot be read
// stops the run.
func finishBackupBucketInRun(cfg *Config, bucket, dir, cfgPath string, note func(string, ...any), stdout, stderr io.Writer) (bucketResult, error) {
	res := bucketResult{Bucket: bucket}
	bucketDir := filepath.Join(dir, bucket)
	st, hasList, err := readBackupState(bucketDir)
	if err != nil {
		return res, err
	}
	if !hasList {
		return res, noBackupListErr(bucketDir)
	}
	if st.done() {
		res.Status = statusSkipped
		return res, nil
	}
	bcfg := cfg.forBucket(bucket)
	if bcfg.BackupBucket == "" {
		return notBackedUp(bucket, st.Rows), nil
	}
	switch {
	case st.Checkpoint < st.Rows:
		note("bucket=%s backup: go on from row %d", bucket, st.Checkpoint+1)
	case st.Failed:
		// Said before the round starts: a round that cannot start reads
		// "new round" and then that the run stopped.
		note("bucket=%s backup: new round from backup_failed.txt", bucket)
		if err := startRetryRound(bucketDir); err != nil {
			return res, err
		}
	}
	bcfg.BackupOutputDir = bucketDir
	return backUpBucket(bcfg, bucket, bucketDir, cfgPath, stdout, stderr)
}

// runBackupBatch is one execution of the backup run in dir over the given
// buckets, in that order: a new run merges every list before the first
// bucket is backed up, and an execution that finishes the run reads no scan
// directory (invariant 32). Its log is <dir>/run.log; the error is nil when
// every bucket is ok, and one that stops the run is returned as it is.
func runBackupBatch(cfg *Config, buckets []string, dir, scanDir string, resume bool, cfgPath string, stdout, stderr io.Writer) error {
	runLog, err := os.OpenFile(filepath.Join(dir, runLogName), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open %s: %w", filepath.Join(dir, runLogName), err)
	}
	defer runLog.Close()
	blog := io.MultiWriter(stdout, runLog)
	logBatchf(blog, "%s", backupAccountsMarker)
	for i, a := range cfg.Accounts {
		logBatchf(blog, "%s", accountLine(i, a))
	}
	kind := "new"
	if resume {
		kind = "resume"
	}
	logBatchf(blog, "run=%s dir=%s scan_dir=%s", kind, dir, scanDir)

	var results []bucketResult
	// A line about the step a bucket is in goes where this loop's lines go.
	note := func(format string, args ...any) { logBatchf(blog, format, args...) }
	if cfg.CreateBackupBucket {
		// Before anything else, every backup bucket the run writes into is
		// there; one that cannot be had stops the run before it writes
		// anything.
		for _, bkt := range buckets {
			target := cfg.BackupBuckets[bkt]
			if target == "" {
				continue // the bucket is reported as not backed up when its turn comes
			}
			created, err := createBackupBucketIfMissing(cfg.forBucket(bkt))
			if err != nil {
				logBatchf(blog, "bucket=%s stopped err=%s", bkt, errorOnOneLine(err))
				return fmt.Errorf("bucket %s: %w", bkt, err)
			}
			if created {
				note("bucket=%s backup bucket %s was not there and was created", bkt, target)
			}
		}
	}
	reasons := make([]string, len(buckets))
	if !resume {
		for i, bkt := range buckets {
			reason, err := mergeBucketList(bkt, dir, scanDir)
			if err != nil {
				logBatchf(blog, "bucket=%s stopped err=%s", bkt, errorOnOneLine(err))
				return fmt.Errorf("bucket %s: %w", bkt, err)
			}
			reasons[i] = reason
			if reason != "" {
				note("%s", scanNotFinishedLine(bkt, reason, scanDir))
			}
		}
	}
	// The check before the first bucket the execution works on asks every
	// endpoint; before a bucket after it goes on when an endpoint answers.
	first := true
	for i, bkt := range buckets {
		logBatchf(blog, "bucket=%s start", bkt)
		cfg.preflightTolerant = !first
		var res bucketResult
		var err error
		if resume {
			res, err = finishBackupBucketInRun(cfg, bkt, dir, cfgPath, note, stdout, stderr)
		} else {
			// The bucket's results go into its own directory: to the backup it
			// is what backup_output_dir is to a backup of one bucket on its own.
			bcfg := cfg.forBucket(bkt)
			bcfg.BackupOutputDir = filepath.Join(dir, bkt)
			res, err = backUpBucket(bcfg, bkt, bcfg.BackupOutputDir, cfgPath, stdout, stderr)
			res.ScanUnfinished, res.ScanDir = reasons[i], scanDir
		}
		if err != nil {
			logBatchf(blog, "bucket=%s stopped err=%s", bkt, errorOnOneLine(err))
			return fmt.Errorf("bucket %s: %w", bkt, err)
		}
		lines := res.lines()
		logBatchf(blog, "%s", lines[len(lines)-1])
		results = append(results, res)
		if res.Status != statusSkipped {
			first = false
		}
	}

	logBatchf(blog, "=== batch summary ===")
	_, notOK := logGroupedResults(blog, cfg.Accounts, results)
	unfinished := 0
	for _, res := range results {
		if res.ScanUnfinished != "" {
			unfinished++
		}
	}
	logBatchf(blog, "buckets=%d ok=%d not_ok=%d scan_unfinished=%d", len(results), len(results)-notOK, notOK, unfinished)
	if notOK > 0 {
		return fmt.Errorf("%d of %d buckets are not ok; to finish them run again with -resume-dir %s", notOK, len(results), dir)
	}
	return nil
}

// finishBackupBatch is one execution that finishes, with -resume-dir, the
// backup run whose directory is resumeDir: every bucket of the config, or
// only the one named by onlyBucket. It reads that directory alone: every
// list was merged when the run started. A bucket without a list, or a
// backup_buckets that does not hold, stops the run before anything is
// touched; the error about a bucket without a list says what may have
// happened and what to do in each case.
func finishBackupBatch(cfg *Config, onlyBucket, resumeDir, cfgPath string, stdout, stderr io.Writer) error {
	if !isBackupRunDir(resumeDir) {
		return fmt.Errorf("-resume-dir %s: not the output directory of a backup run", resumeDir)
	}
	buckets, err := cfg.buckets(onlyBucket)
	if err != nil {
		return err
	}
	scanDir := scanDirOf(resumeDir)
	// Each command in the error names the scan directory the run recorded;
	// without a readable scan_dir.txt it carries a stand-in and the error
	// says so.
	at, standIn := " "+scanDir, ""
	if scanDir == "" {
		at, standIn = " <scan dir>", " (the run's directory has no readable scan_dir.txt, so it does not say which scan directory <scan dir> stands for)"
	}
	for _, bkt := range buckets {
		path := filepath.Join(resumeDir, bkt, backupListName)
		if _, err := os.Stat(path); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("stat %s: %w", path, err)
			}
			return fmt.Errorf("-resume-dir %s: bucket %s has no backup_list.txt, so nothing of it was backed up in this run. Either the run was stopped before every list was built: then start the run again with -backup-dir%s, with the same -bkt if you gave one. Or the bucket was not part of the run, because the run was started with -bkt or the bucket was added to accounts after the run started: then back the bucket up with -bkt %s -backup-dir%s, and finish the other buckets one at a time with -resume-dir %s -bkt <bucket>%s",
				resumeDir, bkt, at, bkt, at, resumeDir, standIn)
		}
	}
	if err := cfg.checkBackupBuckets(); err != nil {
		return err
	}
	return runBackupBatch(cfg, buckets, resumeDir, scanDir, true, cfgPath, stdout, stderr)
}

// sameDirectory reports whether a and b are one directory; one of them not
// being there means they are not.
func sameDirectory(a, b string) bool {
	fa, err := os.Stat(a)
	if err != nil {
		return false
	}
	fb, err := os.Stat(b)
	return err == nil && os.SameFile(fa, fb)
}

// startBackupBatch starts a backup run out of the scan run whose directory
// is backupDir, into cfg.BackupOutputDir: the buckets of the config (only
// the one named by onlyBucket, when it is not empty), each into its own
// backup bucket. Every check comes before anything is written, so a run
// that is refused leaves no file in cfg.BackupOutputDir.
func startBackupBatch(cfg *Config, onlyBucket, backupDir, cfgPath string, stdout, stderr io.Writer) error {
	buckets, err := cfg.buckets(onlyBucket)
	if err != nil {
		return err
	}
	if !isScanRunDir(backupDir) {
		return fmt.Errorf("-backup-dir %s: not the output directory of a scan run (its run.log has no account list)", backupDir)
	}
	// The run clears old results out of its own directory: that must not be
	// the scan run's, or it would clear the scan's.
	if sameDirectory(backupDir, cfg.BackupOutputDir) {
		return fmt.Errorf("-backup-dir %s: it is also the directory the backup run writes into (backup_output_dir); the scan run's own result files would be removed as old ones of a backup run. Give backup_output_dir another directory", backupDir)
	}
	// A bucket named like one of the run's own files could not have a
	// directory of its own in the run's directory.
	for _, bkt := range buckets {
		if bkt == runLogName || bkt == scanDirName {
			return fmt.Errorf("bucket %q cannot be backed up in a backup run: %s in %s is the run's own file, and the bucket's results would need a directory of that name", bkt, bkt, cfg.BackupOutputDir)
		}
	}
	if err := cfg.checkBackupBuckets(); err != nil {
		return err
	}
	scanDir, err := filepath.Abs(backupDir)
	if err != nil {
		return fmt.Errorf("-backup-dir %s: %w", backupDir, err)
	}
	dir := cfg.BackupOutputDir
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("mkdir output: %w", err)
	}
	for _, bkt := range buckets {
		if err := clearBackupResults(filepath.Join(dir, bkt)); err != nil {
			return fmt.Errorf("clear the results of bucket %s: %w", bkt, err)
		}
	}
	if err := writeScanDir(dir, scanDir); err != nil {
		return fmt.Errorf("write %s: %w", filepath.Join(dir, scanDirName), err)
	}
	return runBackupBatch(cfg, buckets, dir, scanDir, false, cfgPath, stdout, stderr)
}
