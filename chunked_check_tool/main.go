package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func main() {
	cfgPath := flag.String("c", "", "config yaml path")
	bucket := flag.String("bkt", "", "bucket name; optional: scan only this bucket, it must be listed in accounts (default: every bucket of accounts). Only -list-file, -check-file, -backup-file, -resume-list, -resume-check and -resume-backup need it")
	prefix := flag.String("prefix", "", "list prefix, of every bucket scanned")
	listFile := flag.String("list-file", "", "list file path: lines of prefix<US>marker (or prefix; US=\x1f, fields URL-escaped) from a prior run's list_failed.txt; re-enumerates from each failed page's cursor. Mutually exclusive with the other file flags; needs -bkt")
	checkFile := flag.String("check-file", "", "check file path: lines of bkt<US>key<US>etag (regular) or bkt<US>key<US>md5-partcnt<US>offset0<US>... (multipart; US=\x1f, key URL-escaped); re-checks the failure files of a prior run (check_failed.txt / mp_check_failed.txt / mismatch.txt); requires is_check=true; needs -bkt")
	backupFile := flag.String("backup-file", "", "backup list file path: lines of bkt<US>key<US>etag (regular) or bkt<US>key<US>md5-partcnt<US>offset0<US>... (multipart; US=\x1f, key URL-escaped); heads each object, validates the type against the HEAD ETag, and relays it into its backup bucket (backup_buckets) without probing; needs -bkt")
	backupDir := flag.String("backup-dir", "", "start a backup run: the output directory of a scan run; the corrupted objects each of its buckets' directories hold are relayed into their backup buckets (backup_buckets), one bucket after the other, or only -bkt's. Mutually exclusive with the other file flags and with -prefix")
	resumeList := flag.String("resume-list", "", "resume a scan: the result directory (output_dir) of a scan run that was killed; the run goes on from the list_checkpoint.txt in it, seeding every directory that run had not finished (in-flight ones from their cursor). Mutually exclusive with the other file flags; -prefix must be empty (the snapshot defines the scope); needs -bkt")
	resumeDir := flag.String("resume-dir", "", "finish a scan run or a backup run: the output directory of a scan run (started without the other flags, or finished with this flag before) or of a backup run (started with -backup-dir, or finished with this flag before); each bucket of it that is not finished is continued from its checkpoint, retried once, or, for a scan run, scanned from the beginning. Mutually exclusive with the other file flags and with -prefix")
	resumeCheck := flag.String("resume-check", "", "resume a check-file run: the result directory (output_dir) of a -check-file or -resume-check run that was killed; checks the rows of its list after its checkpoint. Mutually exclusive with the other file flags; requires is_check=true; needs -bkt")
	resumeBackup := flag.String("resume-backup", "", "resume a backup run: the result directory (backup_output_dir) of a -backup-file or -resume-backup run that was killed; backs up the rows of its list after its checkpoint. Mutually exclusive with the other file flags; needs -bkt")
	flag.Parse()

	if *cfgPath == "" {
		printUsage(os.Stderr)
		os.Exit(2)
	}
	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	// -bkt, when given, has to be a bucket of the config. The keys used
	// are then those of the account it is listed in.
	if _, err := cfg.buckets(*bucket); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
	cfg = cfg.forBucket(*bucket)

	// The flags that name an input or a directory, in the order the usage
	// gives them, are mutually exclusive.
	fileFlags := 0
	for _, s := range []string{*listFile, *checkFile, *backupFile, *backupDir, *resumeList, *resumeDir, *resumeCheck, *resumeBackup} {
		if s != "" {
			fileFlags++
		}
	}
	if fileFlags > 1 {
		fmt.Fprintln(os.Stderr, "usage: -list-file / -check-file / -backup-file / -backup-dir / -resume-list / -resume-dir / -resume-check / -resume-backup are mutually exclusive")
		os.Exit(2)
	}
	// -resume-dir finishes a run whose prefix is in its directory; a
	// -prefix on the same command line would silently disagree with it.
	// -backup-dir backs up what a scan run found; a -prefix there would be
	// ignored.
	switch {
	case *resumeDir != "" && *prefix != "":
		fmt.Fprintln(os.Stderr, "usage: -resume-dir cannot be combined with -prefix (the run's directory records the prefix)")
		os.Exit(2)
	case *backupDir != "" && *prefix != "":
		fmt.Fprintln(os.Stderr, "usage: -backup-dir cannot be combined with -prefix (a prefix says what a scan lists; the backup takes the rows the scan run found)")
		os.Exit(2)
	}
	// Each of these processes one bucket, which -bkt names.
	if *bucket == "" && (*listFile != "" || *checkFile != "" || *backupFile != "" || *resumeList != "" || *resumeCheck != "" || *resumeBackup != "") {
		fmt.Fprintln(os.Stderr, "usage: -list-file / -check-file / -backup-file / -resume-list / -resume-check / -resume-backup need -bkt: each of them processes one bucket")
		os.Exit(2)
	}
	if (*checkFile != "" || *resumeCheck != "") && !cfg.IsCheck {
		fmt.Fprintln(os.Stderr, "usage: -check-file / -resume-check require -c config with is_check=true")
		os.Exit(2)
	}
	// A backup of one bucket on its own, fresh or resumed, needs what a
	// fresh one needs: a backup bucket for -bkt's bucket, and a
	// backup_buckets that holds as a whole.
	backupRun := *backupFile != "" || *resumeBackup != ""
	if backupRun && cfg.BackupBucket == "" {
		fmt.Fprintf(os.Stderr, "usage: -backup-file / -resume-backup need a backup bucket for bucket %q in backup_buckets\n", *bucket)
		os.Exit(2)
	}
	if backupRun {
		if err := cfg.checkBackupBuckets(); err != nil {
			fmt.Fprintf(os.Stderr, "usage: %v\n", err)
			os.Exit(2)
		}
	}
	// Any backup needs somewhere to write: of one bucket, or of the buckets
	// of a scan run. What else a backup run needs — the scan run's
	// directory, a backup bucket for each bucket with rows — is checked
	// inside the run.
	if (backupRun || *backupDir != "") && cfg.BackupOutputDir == "" {
		fmt.Fprintln(os.Stderr, "usage: -backup-file / -backup-dir / -resume-backup require -c config with backup_output_dir=<path>")
		os.Exit(2)
	}

	// -backup-dir is a backup run over buckets. A run that is refused there
	// ends like a scan run that fails, not as a usage error.
	if *backupDir != "" {
		if err := startBackupBatch(cfg, *bucket, *backupDir, *cfgPath, os.Stdout, os.Stderr); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		return
	}

	// -resume-dir finishes the run whose directory it names: a backup run's
	// (see finishBackupBatch), or a scan run's. Without one of the file flags
	// the work is a scan run: the configured buckets one after the other, or
	// the one named.
	if fileFlags == 0 || *resumeDir != "" {
		if *resumeDir != "" && isBackupRunDir(*resumeDir) {
			if err := finishBackupBatch(cfg, *bucket, *resumeDir, *cfgPath, os.Stdout, os.Stderr); err != nil {
				fmt.Fprintln(os.Stderr, "error:", err)
				os.Exit(1)
			}
			return
		}
		if err := runScanBatch(cfg, *bucket, *prefix, *resumeDir, *cfgPath, os.Stdout, os.Stderr); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		return
	}

	// Open run.log at the active output dir root and tee stdout+stderr into
	// it. Backup mode writes to BackupOutputDir; list/check modes write to
	// OutputDir. We open it before NewOutput so that NewOutput's mkdir error
	// (if any) is also captured. The dir may not exist yet, so mkdir here
	// first.
	outDir := cfg.OutputDir
	if backupRun {
		outDir = cfg.BackupOutputDir
	}
	if err := os.MkdirAll(outDir, 0755); err != nil {
		log.Fatalf("mkdir output dir: %v", err)
	}
	runLogPath := filepath.Join(outDir, "run.log")
	runLog, err := os.OpenFile(runLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		log.Fatalf("open run.log: %v", err)
	}
	defer runLog.Close()
	mwOut := io.MultiWriter(os.Stdout, runLog)
	mwErr := io.MultiWriter(os.Stderr, runLog)
	log.SetOutput(mwErr)

	printConfig(mwOut, *cfgPath, cfg, *bucket, *prefix, *listFile, *checkFile, *backupFile, *resumeList, *resumeCheck, *resumeBackup, runLogPath)

	// A resumed check-file or backup run goes straight to its own function:
	// like -check-file and -backup-file it reads no listing, and unlike them
	// it has no input file to pass on. Everything else is a scan.
	switch {
	case *resumeCheck != "":
		err = runCheckFile(cfg, *bucket, "", *resumeCheck, mwOut)
	case *resumeBackup != "":
		err = runBackup(cfg, *bucket, "", *resumeBackup, mwOut)
	default:
		// -list-file, -check-file, -backup-file, or -resume-list (of this one
		// bucket's directory); run hands the two file modes on.
		err = run(cfg, *bucket, *prefix, *listFile, *checkFile, *backupFile, *resumeList, mwOut)
	}
	if err != nil {
		log.Fatalf("run: %v", err)
	}
}

// logTimeFormat is the log package's default date and time. What this
// program writes to run.log itself — the config snapshot, each progress
// line, the summary — opens with it, so that it reads like the lines the
// log package writes there and can be matched to a moment.
const logTimeFormat = "2006/01/02 15:04:05"

// logTime is the time now, in that form.
func logTime() string { return time.Now().Format(logTimeFormat) }

// printUsage lists what the tool does, in the order of the work.
func printUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: -c config.yaml [-bkt <bucket>] [-prefix p]              (scans every bucket of accounts, or only -bkt)")
	fmt.Fprintln(w, "       -c config.yaml -bkt <bucket> -list-file <path>    (re-lists the failed pages in list_failed.txt)")
	fmt.Fprintln(w, "       -c config.yaml -bkt <bucket> -check-file <path>   (re-check failed objects from a prior run)")
	fmt.Fprintln(w, "       -c config.yaml -bkt <bucket> -backup-file <path>  (requires a backup bucket for -bkt in backup_buckets)")
	fmt.Fprintln(w, "       -c config.yaml [-bkt <bucket>] -backup-dir <dir>   (backs up the corrupted objects a scan run found in each bucket, or only -bkt)")
	fmt.Fprintln(w, "       -c config.yaml -bkt <bucket> -resume-list <dir>    (goes on from a killed scan's result directory)")
	fmt.Fprintln(w, "       -c config.yaml [-bkt <bucket>] -resume-dir <dir>  (finishes a scan run or a backup run: continues, retries or, for a scan run, scans each bucket that is not finished)")
	fmt.Fprintln(w, "       -c config.yaml -bkt <bucket> -resume-check <dir>  (goes on from a killed check-file run's result directory)")
	fmt.Fprintln(w, "       -c config.yaml -bkt <bucket> -resume-backup <dir>  (goes on from a killed backup run's result directory)")
}

// printConfig writes a config snapshot to w at startup. sk is masked so the
// run.log (which persists) doesn't leak the secret; ak is shown in clear.
// Each line is indented 4 spaces for readability against the progress/summary
// lines that surround it in run.log. The block opens with the time it is
// printed: it is the first thing a run writes, so that time is when the run
// started.
func printConfig(w io.Writer, cfgPath string, cfg *Config, bucket, prefix, listFile, checkFile, backupFile, resumeList, resumeCheck, resumeBackup, runLogPath string) {
	fmt.Fprintf(w, "%s === config ===\n", logTime())
	fmt.Fprintf(w, "    config: %s\n", cfgPath)
	fmt.Fprintf(w, "    bucket: %s\n", bucket)
	fmt.Fprintf(w, "    prefix: %s\n", orEmpty(prefix))
	// The file flags, in the order the usage lists them.
	fmt.Fprintf(w, "    list_file: %s\n", orEmpty(listFile))
	fmt.Fprintf(w, "    check_file: %s\n", orEmpty(checkFile))
	fmt.Fprintf(w, "    backup_file: %s\n", orEmpty(backupFile))
	fmt.Fprintf(w, "    resume_list: %s\n", orEmpty(resumeList))
	fmt.Fprintf(w, "    resume_check: %s\n", orEmpty(resumeCheck))
	fmt.Fprintf(w, "    resume_backup: %s\n", orEmpty(resumeBackup))
	fmt.Fprintf(w, "    backup_bucket: %s\n", orEmpty(cfg.BackupBucket))
	fmt.Fprintf(w, "    create_backup_bucket: %t\n", cfg.CreateBackupBucket)
	fmt.Fprintf(w, "    verify_backup_metadata: %t\n", cfg.VerifyBackupMetadata)
	fmt.Fprintf(w, "    sigv4_collapse_spaces: %t\n", cfg.SigV4CollapseSpaces)
	fmt.Fprintf(w, "    sigv4_sign_content_headers: %t\n", cfg.SigV4SignContentHeaders)
	fmt.Fprintf(w, "    endpoints: %s\n", strings.Join(cfg.Endpoints, ", "))
	fmt.Fprintf(w, "    scheme: %s\n", cfg.Scheme)
	fmt.Fprintf(w, "    ak: %s\n", cfg.AK)
	fmt.Fprintf(w, "    sk: ***\n")
	fmt.Fprintf(w, "    list_concurrency: %d\n", cfg.ListConcurrency)
	fmt.Fprintf(w, "    check_concurrency: %d\n", cfg.CheckConcurrency)
	fmt.Fprintf(w, "    output_dir: %s\n", cfg.OutputDir)
	fmt.Fprintf(w, "    output_dir_timestamp: %t\n", cfg.OutputDirTimestamp)
	fmt.Fprintf(w, "    backup_output_dir: %s\n", orEmpty(cfg.BackupOutputDir))
	fmt.Fprintf(w, "    is_check: %t\n", cfg.IsCheck)
	fmt.Fprintf(w, "    is_success_log: %t\n", cfg.IsSuccessLog)
	fmt.Fprintf(w, "    multipart_check_mode: %d\n", cfg.MultipartCheckMode)
	fmt.Fprintf(w, "    is_multipart_success_log: %t\n", cfg.IsMultipartSuccessLog)
	// The corruption regexes as they are in effect, not as the file spells
	// them: a key the file leaves out shows the built-in pattern.
	patterns := cfg.patterns()
	fmt.Fprintf(w, "    chunk_sig_regex: %s\n", patterns.chunkSigRe)
	fmt.Fprintf(w, "    trailer_regex: %s\n", patterns.trailerRe)
	fmt.Fprintf(w, "    chunk_size_line_regex: %s\n", patterns.chunkSizeLineRe)
	fmt.Fprintf(w, "    dial_timeout: %d\n", cfg.DialTimeout)
	fmt.Fprintf(w, "    response_header_timeout: %d\n", cfg.ResponseHeaderTimeout)
	fmt.Fprintf(w, "    progress_interval_sec: %g\n", cfg.ProgressIntervalSec)
	fmt.Fprintf(w, "    inflight_threshold_sec: %g\n", cfg.InflightThresholdSec)
	fmt.Fprintf(w, "    failure_threshold: %d\n", cfg.FailureThreshold)
	fmt.Fprintf(w, "    slow_mode_interval_sec: %g\n", cfg.SlowModeIntervalSec)
	fmt.Fprintf(w, "    max_keys: %d\n", cfg.MaxKeys)
	fmt.Fprintf(w, "    encoding_type_url: %t\n", cfg.EncodingTypeURL)
	fmt.Fprintf(w, "    debug_log: %t\n", cfg.DebugLog)
	fmt.Fprintf(w, "    latency_window_sec: %d\n", cfg.LatencyWindowSec)
	fmt.Fprintf(w, "    list_checkpoint_interval_sec: %d\n", cfg.ListCheckpointIntervalSec)
	fmt.Fprintf(w, "    check_checkpoint_interval_sec: %d\n", cfg.CheckCheckpointIntervalSec)
	fmt.Fprintf(w, "    backup_checkpoint_interval_sec: %d\n", cfg.BackupCheckpointIntervalSec)
	fmt.Fprintf(w, "    obj_ch_capacity: %d\n", cfg.ObjChCapacity)
	fmt.Fprintf(w, "    output_ch_capacity: %d\n", cfg.OutputChCapacity)
	fmt.Fprintf(w, "    run_log: %s\n", runLogPath)
	fmt.Fprintf(w, "=== end config ===\n")
}

func orEmpty(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

// preflightCheck probes every endpoint with a HEAD bucket request before a
// bucket is worked on. It catches configuration errors that would otherwise
// fill the failure files: wrong AK/SK (403), a wrong endpoint (connection
// refused / 5xx), or a non-existent bucket (404).
//
// Strict, it stops at the first endpoint that fails; a run over several
// buckets is strict before the first bucket it works on. Tolerant
// (cfg.preflightTolerant), it goes on once an endpoint answered: the
// workers bound to an endpoint that did not fail and slow down, as they do
// when a node stops answering in the middle of a bucket. With no endpoint
// answering it fails like the strict check, and a refusal is reported
// before a missing answer.
func preflightCheck(cfg *Config, bucket string) error {
	healthy := 0
	healthyEndpoints := make([]bool, len(cfg.Endpoints))
	var failed []error
	var first, refusal error
	for i, ep := range cfg.Endpoints {
		err := preflightProbeEndpoint(cfg, bucket, ep)
		if err == nil {
			healthy++
			healthyEndpoints[i] = true
			continue
		}
		if !cfg.preflightTolerant {
			return fmt.Errorf("preflight: %w", err)
		}
		failed = append(failed, err)
		if first == nil {
			first = err
		}
		if status := extractHTTPStatusCode(err); status >= 400 && status < 500 && refusal == nil {
			refusal = err
		}
	}
	if healthy > 0 {
		cfg.healthyEndpoints = healthyEndpoints
		for _, err := range failed {
			log.Printf("preflight: %v; bucket %s goes on: %d of %d endpoints answer", err, bucket, healthy, len(cfg.Endpoints))
		}
		return nil
	}
	if refusal != nil {
		first = refusal
	}
	if first == nil {
		return nil
	}
	return fmt.Errorf("preflight: %w", first)
}

// preflightProbeEndpoint issues a HEAD bucket to one endpoint and returns an
// error describing why it failed, or nil on success. Like every read, the
// request has no limit of its own: dial_timeout bounds the name lookup and
// the connection, response_header_timeout bounds the answer, and the SDK
// sends the request at most three times. Separated from preflightCheck so
// tests can exercise the logic without os.Exit.
func preflightProbeEndpoint(cfg *Config, bucket, ep string) error {
	client, err := NewAWSClient(ep, cfg.AK, cfg.SK, cfg.Scheme == "https",
		time.Duration(cfg.DialTimeout)*time.Second, time.Duration(cfg.ResponseHeaderTimeout)*time.Second)
	if err != nil {
		return fmt.Errorf("endpoint %s: cannot build client: %w", ep, err)
	}
	_, err = client.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	if err != nil {
		if step := probeTimeoutStep(err, cfg); step != "" {
			return fmt.Errorf("endpoint %s failed: %s; %w", ep, step, err)
		}
		return fmt.Errorf("endpoint %s failed: %w", ep, err)
	}
	return nil
}

// probeTimeoutStep says which step of a probe request timed out, or "" when
// the error is not a timeout.
func probeTimeoutStep(err error, cfg *Config) string {
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		return ""
	}
	dial := fmt.Sprintf("dial_timeout %ds", cfg.DialTimeout)
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return fmt.Sprintf("its name lookup timed out (%s covers the name lookup and the TCP connection)", dial)
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return fmt.Sprintf("connecting to it timed out (%s)", dial)
	}
	if strings.Contains(err.Error(), "net/http: TLS handshake timeout") {
		return "the TLS handshake timed out (its limit is fixed at 10s)"
	}
	return fmt.Sprintf("it accepted the request and did not answer within response_header_timeout (%ds)", cfg.ResponseHeaderTimeout)
}

// run scans one bucket, or hands the bucket to the recheck or the backup
// when checkFile or backupFile is set (see runCheckFile and runBackup). It
// returns only the scan's error; the numbers of the scan come from
// scanBucket, which it calls.
func run(cfg *Config, bucket, prefix, listFile, checkFile, backupFile, resumeList string, stdout io.Writer) error {
	// The file flags are taken in the order the usage lists them. The
	// -check-file mode has a pipeline of its own, one that works through a
	// list and keeps a checkpoint of it; see runCheckFile.
	if checkFile != "" {
		return runCheckFile(cfg, bucket, checkFile, "", stdout)
	}
	// Backup mode: an entirely separate pipeline (HEAD + type gate + relay);
	// see runBackup. Dispatched before any list/check wiring.
	if backupFile != "" {
		return runBackup(cfg, bucket, backupFile, "", stdout)
	}
	_, err := scanBucket(cfg, bucket, prefix, listFile, resumeList, stdout, true)
	return err
}

// run wires Output, Stats, Lister, and Checker workers together.
//
// The process installs no signal handler: a Ctrl-C or kill ends it at once,
// and resuming is up to the checkpoints each mode keeps in its result
// directory — see AGENTS §7.4 and §7.5.
//
// Seeding: the scan lists breadth-first with the "/" delimiter. The root
// prefix (or the entries of -list-file / -resume-list) goes into the
// queue; every worker takes a prefix from the queue, lists it page by page
// and hands the sub-directories it finds back to the queue.
//
// Termination: list workers exit when the shared Lister's inflight counter
// drops to zero (which closes the queue). listWg.Wait then closes objCh,
// which unblocks check workers. If nothing was seeded, the queue is closed
// explicitly so list workers exit immediately.
//
// The list workers start after seeding and the first journal snapshot; the
// reasons are at the call site.
// scanBucket is the scan of one bucket: the listing and the checking of
// what it lists. It returns the numbers of the scan, the ones its summary
// prints, for the log of a run over several buckets; a scan that stops
// before it produces any returns none. withSummary says whether the scan
// prints its summary; a run over several buckets prints one summary for the
// bucket's steps together.
func scanBucket(cfg *Config, bucket, prefix, listFile, resumeList string, stdout io.Writer, withSummary bool) (StatsSnapshot, error) {

	// Preflight: verify every endpoint and the bucket before starting. Catches
	// wrong AK/SK (403), wrong endpoint (connection refused / 5xx), and
	// non-existent bucket (404) up front instead of silently failing every
	// request.
	if err := preflightCheck(cfg, bucket); err != nil {
		return StatsSnapshot{}, err
	}

	// The per-node slow-worker table, shared by every worker's slow mode and
	// read by the progress line (nodes_ok=<not isolated>/<total>). Built from
	// the same cfg.Endpoints the worker indexes are reduced against.
	nodes := newNodeStatus(cfg.Endpoints)

	// Journal checkpoint interval. LoadConfig defaults it and rejects
	// negatives; a Config built without LoadConfig leaves it zero, and a
	// zero interval would panic the ticker, so that falls back to the
	// default too.
	journalInterval := time.Duration(cfg.ListCheckpointIntervalSec) * time.Second
	if journalInterval <= 0 {
		journalInterval = time.Duration(defaultListCheckpointIntervalSec) * time.Second
	}

	out, err := NewOutput(cfg, bucket, FileInputNone)
	if err != nil {
		return StatsSnapshot{}, fmt.Errorf("output: %w", err)
	}
	stats := NewStats()
	stats.SetLatencyWindow(time.Duration(cfg.LatencyWindowSec) * time.Second)
	mode := ModeListCheck
	if !cfg.IsCheck {
		mode = ModeListOnly
	}
	printer := NewProgressPrinter(stdout, mode)
	printer.SetInflightAfter(inflightThreshold(cfg))
	printer.SetNodeStatusProvider(nodes.Counts)
	start := time.Now()

	// One progress line every progress_interval_sec, with the share of
	// busy workers per pool: that needs a row per worker, a pool for each
	// kind the run has (no checkers in list-only mode).
	var listBusy, checkBusy *workerPool
	listBusy = newWorkerPool("list", cfg.ListConcurrency)
	if cfg.IsCheck {
		checkBusy = newWorkerPool("check", cfg.CheckConcurrency)
	}

	// Diagnostic loggers for the s3 clients: debugLogger carries the
	// per-LIST-request marker diagnostics (debug_log gated, run.log via the
	// stdout tee); listLogger is the list_failed.log slog — the production
	// Warn sink for wire decode failures and short-response quirks, never
	// gated on debug_log.
	var debugLogger *slog.Logger
	if cfg.DebugLog {
		debugLogger = slog.New(slog.NewTextHandler(stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	listLogger := out.ListLogger()

	objCh := make(chan VerifyTask, objChCapacity(cfg))
	q := NewQueue()
	lister := NewLister(q, out, stats, cfg)
	// The listers' slow modes record into the shared node table; set before
	// any list worker starts (each builds its own slow mode from it).
	lister.SetNodeStatus(nodes)

	// How much work waits in the two queues, for the end of each progress
	// line. Queue.Len takes no lock, so a journal snapshot holding the
	// queue lock does not hold the line up.
	printer.SetQueueSnapshotProvider(func() QueueSnapshot {
		return QueueSnapshot{Prefix: q.Len(), ObjCh: len(objCh)}
	})
	// One line every progress_interval_sec, from a ticker of its own: how
	// often it prints does not depend on how many workers there are or how
	// fast they go.
	progress := StartProgress(secondsFromConfig(cfg.ProgressIntervalSec, defaultProgressIntervalSec), stats, printer, checkBusy, listBusy)

	// Journal: kill -9 resumability for every S3-listing run (fresh scans,
	// -list-file recovery, -resume-list recovery alike — a -list-file
	// run is just as long and just as killable). A -check-file run is not a
	// scan and keeps a checkpoint of its own instead (see runCheckFile).
	// Created before seeding (a seed goes from the
	// queue straight into the tracker the moment a worker takes it) and
	// before the check workers (they report terminals). The checkpoint loop
	// and the list workers start after seeding, see below.
	journalPath := filepath.Join(cfg.OutputDir, listCheckpointName)
	journal := NewJournalTracker()
	var journalRun *JournalRunner
	lister.SetJournal(journal)

	// Spawn check workers first so they drain objCh while the list workers
	// fill it.
	var checkWg sync.WaitGroup
	if cfg.IsCheck {
		for i := 0; i < cfg.CheckConcurrency; i++ {
			checkWg.Add(1)
			workerS3 := newWorker(cfg, i+cfg.ListConcurrency, bucket, stats, checkBusy.slot(i), debugLogger, listLogger)
			// The slow mode is built here, in the starting loop, not inside
			// the goroutine: one per worker, named check-i and bound to the
			// same node its client is (i+ListConcurrency round-robin).
			slow := newSlowMode(cfg, nodes, i+cfg.ListConcurrency, fmt.Sprintf("check-%d", i))
			go func(w S3API, i int, slow *slowMode) {
				defer checkWg.Done()
				c := NewChecker(w, out, stats, cfg)
				c.SetJournal(journal)
				// runWorker owns the busy marking around each task and feeds
				// Handle's node verdict into the slow mode.
				runWorker(objCh, c.Handle, checkBusy, i, slow)
			}(workerS3, i, slow)
		}
	}

	// List workers. They block on the queue until seeds arrive, and are
	// started after seeding and the first snapshot; see below.
	var listWg sync.WaitGroup
	startListWorkers := func() {
		for i := 0; i < cfg.ListConcurrency; i++ {
			listWg.Add(1)
			workerS3 := newWorker(cfg, i, bucket, stats, listBusy.slot(i), debugLogger, listLogger)
			go lister.Run(&listWg, objCh, i, workerS3, listBusy)
		}
	}

	// Seeding.
	seeded := false
	// seedErr captures the error of a seed file that could not be read
	// (-list-file and -resume-list; nothing else can fail here) so it
	// can be returned AFTER shutdown flushes output and stats.
	var seedErr error
	if listFile != "" {
		// -list-file: read list_failed.txt lines of "prefix<US>marker"
		// (or "prefix" when the first page failed), seed each (prefix, marker)
		// into the BFS queue. Lister.processPrefix resumes listing from the
		// marker, so previously successful pages are not re-listed.
		entries, err := readResumeList(listFile, out, stats)
		if err != nil {
			seedErr = err
		} else {
			for _, e := range entries {
				lister.SeedWithMarker(e.prefix, e.marker)
				seeded = true
			}
		}
	} else if resumeList != "" {
		// -resume-list: seed from the snapshot the killed run left
		// in the result directory it names, read line by line. Every directory that run had not
		// finished goes into the queue — cursor rows from their marker,
		// discovered rows from the top — and its listed pages into the
		// lister's table. No re-walk of the finished tree: the snapshot IS
		// the seed.
		seeded, err = seedFromJournal(filepath.Join(resumeList, listCheckpointName), lister)
		if err != nil {
			seedErr = err
		}
	} else {
		// Fresh scan: the root prefix is the first item in the queue.
		lister.Seed(prefix)
		seeded = true
	}

	// The checkpoint loop starts only now, after the seeding branches, and
	// only when they succeeded. A -resume-list run reads its seeds from
	// the list_checkpoint.txt in the killed run's result directory, which is
	// this run's own snapshot file whenever the two runs share an output dir
	// (output_dir_timestamp=false):
	// list_checkpoint.txt can be the very file that is being read, or that could not
	// be read. The loop's first snapshot is synchronous and replaces that
	// file whole — a loop started earlier would overwrite it while it is
	// still being read, and one started after a failed read would replace
	// the unreadable file with an empty snapshot, leaving the operator
	// without the very file the error is about. When the seeding succeeded,
	// that first synchronous snapshot puts the seeds on disk now, not at the
	// first tick: an early kill -9 resumes instead of restarting the scan.
	if seedErr == nil {
		journalRun = StartJournalCheckpoints(q, journal, out, stats, journalPath, journalInterval)
		// The list workers start only now, right after that first snapshot.
		// A -resume-list run reads its file into the queue line by line,
		// and a directory's listed row comes behind its cursor row: a worker
		// already running could take that directory and queue the listed
		// page's sub-prefixes before the reader reached the listed row that
		// says not to. On a malformed line, the directories in front of it
		// would already be scanned by the time it is found.
		startListWorkers()
	} else {
		// Seeding failed. Nothing is scanned — no list workers are started —
		// so there is nothing to journal either, and the journal file is left
		// as it is: with output_dir_timestamp=false it is the very file that
		// could not be read. The error is returned after the summary.
		log.Printf("journal: not started because seeding failed: %v (this run writes no snapshots)", seedErr)
		q.Close()
	}

	// If nothing was seeded, close the queue so list workers exit instead of
	// blocking forever on Pop.
	if !seeded {
		q.Close()
	}

	// Close objCh once all list workers are done.
	go func() {
		listWg.Wait()
		close(objCh)
	}()

	if cfg.IsCheck {
		checkWg.Wait()
	} else {
		// No check workers: drain objCh (should be empty — lister classifies
		// locally in list-only mode and main does not send to objCh).
		for range objCh {
		}
	}

	// All work is terminal: stop the journal (its final checkpoint runs
	// FlushAndSync, which needs the writer goroutines still alive) BEFORE
	// closing the output.
	if journalRun != nil {
		journalRun.Stop()
	}

	// No progress line after this point: the summary follows.
	progress.Stop()
	if err := out.Close(); err != nil {
		log.Printf("output close: %v", err)
	}
	stats.SetTotalDuration(time.Since(start))
	if withSummary {
		stats.PrintSummary(stdout, mode)
	}
	return stats.Snapshot(), seedErr
}

// newWorker builds a per-worker S3API bound to one node, chosen by
// workerIdx round-robin: cfg.Endpoints[workerIdx % len(cfg.Endpoints)].
// The binding is fixed for the worker's whole run; a failed request is
// returned to the caller as it came. act is the worker's row in the
// progress line's activity table, nil for a client that belongs to no
// worker.
func newWorker(cfg *Config, workerIdx int, bucket string, stats *Stats, act *workerSlot, debugLogger, listLogger *slog.Logger) S3API {
	node := cfg.Endpoints[workerIdx%len(cfg.Endpoints)]
	client, err := NewAWSClient(node, cfg.AK, cfg.SK, cfg.Scheme == "https",
		time.Duration(cfg.DialTimeout)*time.Second, time.Duration(cfg.ResponseHeaderTimeout)*time.Second,
		sigV4Options(cfg.SigV4CollapseSpaces, cfg.SK)...)
	if err != nil {
		log.Fatalf("s3 client (worker %d, node %s): %v", workerIdx, node, err)
	}
	w := NewS3Client(client, bucket, stats, cfg)
	w.SetLoggers(debugLogger, listLogger)
	w.SetActivity(act)
	return w
}

// runBackup is the backup of one bucket, -backup-file or -resume-backup,
// and returns only its error. The numbers of the backup come from
// backupBucket, which it calls. With create_backup_bucket on, a backup
// bucket that is not there is created first.
func runBackup(cfg *Config, bucket, backupFile, resumeBackup string, stdout io.Writer) error {
	if cfg.CreateBackupBucket {
		created, err := createBackupBucketIfMissing(cfg)
		if err != nil {
			return err
		}
		if created {
			log.Printf("backup: the backup bucket %s was not there and was created", cfg.BackupBucket)
		}
	}
	_, err := backupBucket(cfg, bucket, backupFile, resumeBackup, false, stdout)
	return err
}

// backupBucket drives the backup pipeline: make the run's list and archive it
// to the backup bucket, then check_concurrency workers consume backupJobs
// (HEAD → type validation → relay). See BackupChecker for the per-task
// routing. It returns the numbers of the backup, the ones its summary
// prints, for the log of a run over several buckets; a backup that stops
// before it produces any returns none.
//
// The run's list is <BackupOutputDir>/backup_list.txt. A -backup-file run
// copies its input file there. A -resume-backup run names the result
// directory of a run that was killed: its list holds the rows of that run's
// list after that run's checkpoint, the rows that run did not handle, and
// the work goes on from there. Either way the run keeps a checkpoint of its
// own, so it can be resumed in turn. Exactly one of backupFile and
// resumeBackup is set. A run over several buckets sets listInPlace instead
// (backupWithBucketLog): the list is already the one in the result
// directory, written when the run started or when its retry round began,
// and the run starts at the row after the directory's own checkpoint
// without writing the list again.
func backupBucket(cfg *Config, bucket, backupFile, resumeBackup string, listInPlace bool, stdout io.Writer) (StatsSnapshot, error) {
	if err := preflightCheck(cfg, bucket); err != nil {
		return StatsSnapshot{}, err
	}
	dir := cfg.BackupOutputDir
	if resumeBackup != "" {
		// Checked before this run opens its result files. With
		// output_dir_timestamp: false they are the previous run's files, and
		// a run that cannot resume has to leave them as they are.
		if _, err := os.Stat(filepath.Join(resumeBackup, backupListName)); err != nil {
			return StatsSnapshot{}, fmt.Errorf("resume backup: %s has no %s (it is not the result directory of a backup run, or that run was killed before its list was in place; start again with -backup-file)", resumeBackup, backupListName)
		}
	}
	// The per-node slow-worker table, shared by the backup workers' slow modes
	// and read by the progress line (nodes_ok=<not isolated>/<total>). Built
	// from the same cfg.Endpoints the worker indexes are reduced against.
	nodes := newNodeStatus(cfg.Endpoints)
	out, err := NewBackupOutput(cfg, bucket)
	if err != nil {
		return StatsSnapshot{}, fmt.Errorf("output: %w", err)
	}
	stats := NewStats()
	printer := NewProgressPrinter(stdout, ModeBackup)
	printer.SetInflightAfter(inflightThreshold(cfg))
	printer.SetNodeStatusProvider(nodes.Counts)
	start := time.Now()

	// The run's list. A failure here ends the run before any object is
	// touched.
	listPath := filepath.Join(dir, backupListName)
	archiveBase := "backup_list"
	// Rows up to this one were handled by an earlier run; this one starts at the next.
	var handledBefore int64
	switch {
	case listInPlace:
		checkpoint, listRows, err := runListInPlace(dir, backupRunFiles)
		if err != nil {
			out.Close()
			return StatsSnapshot{}, fmt.Errorf("resume backup: %w", err)
		}
		handledBefore = checkpoint
		log.Printf("backup: list %s: %d rows, %d handled before this run, %d rows to back up", listPath, listRows, checkpoint, listRows-checkpoint)
	case resumeBackup != "":
		listRows, checkpoint, remaining, err := writeResumeList(resumeBackup, dir, backupRunFiles)
		if err != nil {
			out.Close()
			return StatsSnapshot{}, fmt.Errorf("resume backup: %w", err)
		}
		log.Printf("backup: resume from %s: %d rows in its list, checkpoint after row %d, %d rows to back up", resumeBackup, listRows, checkpoint, remaining)
	default:
		archiveBase = strings.TrimSuffix(filepath.Base(backupFile), ".txt")
		if err := copyRunList(backupFile, dir, backupRunFiles); err != nil {
			out.Close()
			return StatsSnapshot{}, fmt.Errorf("copy the backup list to %s: %w", listPath, err)
		}
	}
	// The list archive is the record of what this run intended to back up,
	// so it goes up FIRST — a run that dies mid-way still leaves its input
	// archived. Abort before touching any object if this fails.
	if err := uploadBackupList(context.Background(), cfg, bucket, listPath, archiveBase); err != nil {
		out.Close()
		return StatsSnapshot{}, err
	}

	ch := make(chan backupJob, objChCapacity(cfg))
	backupBusy := newWorkerPool("backup", cfg.CheckConcurrency)
	printer.SetQueueSnapshotProvider(func() QueueSnapshot { return QueueSnapshot{ObjCh: len(ch)} })
	progress := StartProgress(secondsFromConfig(cfg.ProgressIntervalSec, defaultProgressIntervalSec), stats, printer, backupBusy)

	// rows tells the checkpoint how far the list is handled (see rowTracker).
	rows := newRowTrackerAfter(handledBefore)
	var wg sync.WaitGroup
	for i := 0; i < cfg.CheckConcurrency; i++ {
		wg.Add(1)
		workerS3 := newWorker(cfg, i, bucket, stats, backupBusy.slot(i), nil, out.ListLogger())
		// The read-back of the backup object goes through a second client
		// bound to the backup bucket: same node, same worker slot. It is only
		// needed while the read-back is on.
		var backupS3 S3API
		if cfg.VerifyBackupMetadata {
			backupS3 = newWorker(cfg, i, cfg.BackupBucket, stats, backupBusy.slot(i), nil, out.ListLogger())
		}
		// The slow mode is built here, in the starting loop, not inside the
		// goroutine: one per worker, named backup-i and bound to the same
		// node its client is (i round-robin).
		slow := newSlowMode(cfg, nodes, i, fmt.Sprintf("backup-%d", i))
		go func(w, b S3API, i int, slow *slowMode) {
			defer wg.Done()
			c := NewBackupChecker(w, b, out, stats, cfg)
			// runWorker owns the busy marking around each task and feeds
			// Handle's node verdict into the slow mode. The row is reported
			// to the checkpoint once Handle has returned: by then the row's
			// result is handed to the output, so the checkpoint may pass it.
			runWorker(ch, func(job backupJob) (nodeVerdict, error) {
				verdict, err := c.Handle(job.task)
				rows.handled(job.row)
				return verdict, err
			}, backupBusy, i, slow)
		}(workerS3, backupS3, i, slow)
	}
	checkpoints := newCheckpoints(filepath.Join(dir, backupRunFiles.checkpoint), backupCheckpointInterval(cfg), rows, out, backupRunFiles.who)
	checkpoints.Start()

	src := newFileSource[backupJob](listPath, bucket, out, stats, parseBackupJob)
	src.handledBefore = handledBefore
	// A malformed row is over as soon as its line is handed to parse_failed.
	src.onMalformed = rows.handled
	// srcErr is the input read error, if any: like -check-file, the lines
	// that were read are relayed and the summary printed, then the error is
	// returned and the process exits non-zero.
	var srcErr error
	go func() {
		srcErr = src.Run(ch)
		close(ch)
	}()

	wg.Wait()
	// The last checkpoint has the result files written first, so it needs
	// the output's writers still running: it comes before the output is
	// closed.
	checkpoints.Stop()
	// No progress line after this point: the summary follows.
	progress.Stop()
	if err := out.Close(); err != nil {
		log.Printf("output close: %v", err)
	}
	stats.SetTotalDuration(time.Since(start))
	stats.PrintSummary(stdout, ModeBackup)
	return stats.Snapshot(), srcErr
}

// objChCapacity is the capacity of the channel the tasks of a run wait in:
// the configured one, or 4 per check worker, floored at 2000.
func objChCapacity(cfg *Config) int {
	if cfg.ObjChCapacity > 0 {
		return cfg.ObjChCapacity
	}
	n := cfg.CheckConcurrency * 4
	if n < 2000 {
		return 2000
	}
	return n
}

// runCheckFile drives the -check-file and -resume-check modes:
// check_concurrency workers consume checkJobs (a HEAD, the ETag comparison,
// then the probes; see Checker). The run works through a list and keeps a
// checkpoint of it, the way a backup run does (see runBackup).
//
// The run's list is <OutputDir>/check_list.txt. A -check-file run copies its
// input there. A -resume-check run names the result directory of a run that
// was killed: its list holds the rows of that run's list after that run's
// checkpoint, the rows that run did not handle, and the work goes on from
// there. Either way the run keeps a checkpoint of its own, so it can be
// resumed in turn. Exactly one of checkFile and resumeCheck is set.
// runCheckFile is the recheck of one bucket, -check-file or -resume-check,
// and returns only its error. The numbers of the recheck come from
// checkFileBucket, which it calls.
func runCheckFile(cfg *Config, bucket, checkFile, resumeCheck string, stdout io.Writer) error {
	_, err := checkFileBucket(cfg, bucket, checkFile, resumeCheck, false, FileInputCheckFile, stdout, true)
	return err
}

// checkFileBucket drives the -check-file and -resume-check modes and
// returns the numbers of the recheck, the ones its summary prints. A
// recheck that stops before it produces any returns none. fileInput is
// FileInputCheckFile, or FileInputRecheck for the recheck of a scan run.
// withSummary is scanBucket's. The recheck of a scan run sets listInPlace
// (recheckWithBucketLog): the list is already the one in the bucket's
// directory, written when the round began, and the recheck starts at the
// row after the directory's own checkpoint without writing the list again.
func checkFileBucket(cfg *Config, bucket, checkFile, resumeCheck string, listInPlace bool, fileInput FileInputMode, stdout io.Writer, withSummary bool) (StatsSnapshot, error) {
	if err := preflightCheck(cfg, bucket); err != nil {
		return StatsSnapshot{}, err
	}
	if resumeCheck != "" {
		// Checked before this run opens its result files. With
		// output_dir_timestamp: false they are the previous run's files, and
		// a run that cannot resume has to leave them as they are.
		if _, err := os.Stat(filepath.Join(resumeCheck, checkRunFiles.list)); err != nil {
			return StatsSnapshot{}, fmt.Errorf("resume check: %s has no %s (it is not the result directory of a check-file run, or that run was killed before its list was in place; start again with -check-file)", resumeCheck, checkRunFiles.list)
		}
	}
	// The per-node slow-worker table, shared by the check workers' slow modes
	// and read by the progress line (nodes_ok=<not isolated>/<total>). Built
	// from the same cfg.Endpoints the worker indexes are reduced against.
	nodes := newNodeStatus(cfg.Endpoints)
	out, err := NewOutput(cfg, bucket, fileInput)
	if err != nil {
		return StatsSnapshot{}, fmt.Errorf("output: %w", err)
	}
	stats := NewStats()
	stats.SetLatencyWindow(time.Duration(cfg.LatencyWindowSec) * time.Second)
	printer := NewProgressPrinter(stdout, ModeCheckFile)
	printer.SetInflightAfter(inflightThreshold(cfg))
	printer.SetNodeStatusProvider(nodes.Counts)
	start := time.Now()

	// The run's list. A failure here ends the run before any object is
	// touched.
	listPath := filepath.Join(cfg.OutputDir, checkRunFiles.list)
	// Rows up to this one were handled by an earlier run; this one starts at the next.
	var handledBefore int64
	switch {
	case listInPlace:
		checkpoint, listRows, err := runListInPlace(cfg.OutputDir, checkRunFiles)
		if err != nil {
			out.Close()
			return StatsSnapshot{}, fmt.Errorf("resume check: %w", err)
		}
		handledBefore = checkpoint
		log.Printf("check: list %s: %d rows, %d handled before this run, %d rows to check", listPath, listRows, checkpoint, listRows-checkpoint)
	case resumeCheck != "":
		listRows, checkpoint, remaining, err := writeResumeList(resumeCheck, cfg.OutputDir, checkRunFiles)
		if err != nil {
			out.Close()
			return StatsSnapshot{}, fmt.Errorf("resume check: %w", err)
		}
		log.Printf("check: resume from %s: %d rows in its list, checkpoint after row %d, %d rows to check", resumeCheck, listRows, checkpoint, remaining)
	default:
		if err := copyRunList(checkFile, cfg.OutputDir, checkRunFiles); err != nil {
			out.Close()
			return StatsSnapshot{}, fmt.Errorf("copy the check list to %s: %w", listPath, err)
		}
	}

	ch := make(chan checkJob, objChCapacity(cfg))
	checkBusy := newWorkerPool("check", cfg.CheckConcurrency)
	printer.SetQueueSnapshotProvider(func() QueueSnapshot { return QueueSnapshot{ObjCh: len(ch)} })
	progress := StartProgress(secondsFromConfig(cfg.ProgressIntervalSec, defaultProgressIntervalSec), stats, printer, checkBusy)

	// rows tells the checkpoint how far the list is handled (see rowTracker).
	rows := newRowTrackerAfter(handledBefore)
	var wg sync.WaitGroup
	for i := 0; i < cfg.CheckConcurrency; i++ {
		wg.Add(1)
		workerS3 := newWorker(cfg, i, bucket, stats, checkBusy.slot(i), nil, out.ListLogger())
		// The slow mode is built here, in the starting loop, not inside the
		// goroutine: one per worker, named check-i and bound to the same
		// node its client is (i round-robin).
		slow := newSlowMode(cfg, nodes, i, fmt.Sprintf("check-%d", i))
		go func(w S3API, i int, slow *slowMode) {
			defer wg.Done()
			c := NewChecker(w, out, stats, cfg)
			// runWorker owns the busy marking around each task and feeds
			// Handle's node verdict into the slow mode. The row is reported
			// to the checkpoint once Handle has returned: by then the row's
			// result is handed to the output, so the checkpoint may pass it.
			runWorker(ch, func(job checkJob) (nodeVerdict, error) {
				verdict, err := c.Handle(job.task)
				rows.handled(job.row)
				return verdict, err
			}, checkBusy, i, slow)
		}(workerS3, i, slow)
	}
	checkpoints := newCheckpoints(filepath.Join(cfg.OutputDir, checkRunFiles.checkpoint), checkCheckpointInterval(cfg), rows, out, checkRunFiles.who)
	checkpoints.Start()

	src := newFileSource[checkJob](listPath, bucket, out, stats, parseCheckJob)
	src.handledBefore = handledBefore
	// A malformed row is over as soon as its line is handed to parse_failed.
	src.onMalformed = rows.handled
	// srcErr is the input read error, if any: the lines that were read are
	// checked and the summary printed, then the error is returned and the
	// process exits non-zero.
	var srcErr error
	go func() {
		srcErr = src.Run(ch)
		close(ch)
	}()

	wg.Wait()
	// The last checkpoint has the result files written first, so it needs
	// the output's writers still running: it comes before the output is
	// closed.
	checkpoints.Stop()
	// No progress line after this point: the summary follows.
	progress.Stop()
	if err := out.Close(); err != nil {
		log.Printf("output close: %v", err)
	}
	stats.SetTotalDuration(time.Since(start))
	if withSummary {
		stats.PrintSummary(stdout, ModeCheckFile)
	}
	return stats.Snapshot(), srcErr
}

// uploadBackupList archives the run's list into the backup bucket under
// .backup_lists/<base>_<YYYYMMDD_HHMMSS>.txt. The file is STREAMED from
// disk — the corrupted-objects list is the disaster artifact and can be
// gigabytes, so it must never be fully buffered in memory.
func uploadBackupList(ctx context.Context, cfg *Config, bucket, path, base string) error {
	// One client for this one upload, bound to a node the check before the
	// bucket found answering (archiveNode).
	w := newWorker(cfg, archiveNode(cfg), bucket, NewStats(), nil, nil, nil)
	listKey := fmt.Sprintf(".backup_lists/%s_%s.txt", base, time.Now().Format("20060102_150405"))
	if _, err := w.PutObjectLocal(ctx, cfg.BackupBucket, listKey, path); err != nil {
		return fmt.Errorf("upload backup list to %s/%s: %w", cfg.BackupBucket, listKey, err)
	}
	return nil
}

// archiveNode returns the index of the endpoint the archive of the list is
// uploaded through: the one the worker after the backup workers is bound to
// (endpoints[check_concurrency % number of endpoints]), unless the check
// before the bucket found that endpoint not answering and another one
// answering. That can be the same node as the first backup worker's — when
// check_concurrency is a multiple of the endpoint count — which is fine:
// this one upload is done before the workers start.
func archiveNode(cfg *Config) int {
	pick := cfg.CheckConcurrency % len(cfg.Endpoints)
	if len(cfg.healthyEndpoints) == len(cfg.Endpoints) && !cfg.healthyEndpoints[pick] {
		for i, answers := range cfg.healthyEndpoints {
			if answers {
				return i
			}
		}
	}
	return pick
}

// createBackupBucketIfMissing makes sure the backup bucket of cfg is there
// before a backup starts. Only a bucket the storage says it does not have,
// with a 404 to the HEAD of the bucket, is created; anything else the
// storage answers, to that HEAD or to the creation, is an error naming the
// bucket. The bucket is created with the keys the backup writes with, those
// of the account the source bucket belongs to. It reports whether the
// bucket was created.
func createBackupBucketIfMissing(cfg *Config) (created bool, err error) {
	client, err := NewAWSClient(cfg.Endpoints[0], cfg.AK, cfg.SK, cfg.Scheme == "https",
		time.Duration(cfg.DialTimeout)*time.Second, time.Duration(cfg.ResponseHeaderTimeout)*time.Second)
	if err != nil {
		return false, fmt.Errorf("backup bucket %s: %w", cfg.BackupBucket, err)
	}
	ctx := context.Background()
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(cfg.BackupBucket)}); err != nil {
		// A 403 does not say the bucket is not there: the storage answers it
		// for a bucket that exists and may not be accessed as well.
		if extractHTTPStatusCode(err) != 404 {
			return false, fmt.Errorf("backup bucket %s: %w", cfg.BackupBucket, err)
		}
		if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(cfg.BackupBucket)}); err != nil {
			return false, fmt.Errorf("create backup bucket %s: %w", cfg.BackupBucket, err)
		}
		return true, nil
	}
	return false, nil
}
