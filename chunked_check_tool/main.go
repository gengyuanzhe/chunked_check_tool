package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

func main() {
	cfgPath := flag.String("c", "", "config yaml path")
	bucket := flag.String("bkt", "", "bucket name")
	prefix := flag.String("prefix", "", "list prefix")
	startAfter := flag.String("nextmarker", "", "start-after key (Mode 1 root pagination only)")
	checkFile := flag.String("check-file", "", "check file path: mixed lines of bkt<US>key (regular) or bkt<US>key<US>partcnt<US>offset0<US>... (multipart; US=\x1f, key URL-escaped); re-checks the failure files of a prior run (check_failed.txt / mp_check_failed.txt / mismatch.txt); requires is_check=true")
	backupFile := flag.String("backup-file", "", "backup list file path: mixed lines of bkt<US>key (regular) or bkt<US>key<US>partcnt<US>offset0<US>... (multipart; US=\x1f, key URL-escaped); heads each object, validates the type against the HEAD ETag, and relays it into backup_bucket without probing")
	resumeList := flag.String("resume-list", "", "resume file path: lines of prefix<US>token (or prefix; US=\x1f, fields URL-escaped) from a prior run's list_failed.txt; re-enumerates from each failed page's cursor. Mode 2 only; mutually exclusive with the other file flags")
	resumeJournal := flag.String("resume-journal", "", "resume file path: journal.txt from a prior Mode 2 run killed by kill -9; seeds every directory that run had not finished (in-flight ones from their cursor). Mode 2 only; mutually exclusive with the other file flags; -prefix must be empty (the journal defines the scope)")
	flag.Parse()

	if *cfgPath == "" || *bucket == "" {
		fmt.Fprintln(os.Stderr, "usage: -c config.yaml -bkt <bucket> [-prefix p] [-nextmarker key]")
		fmt.Fprintln(os.Stderr, "       -c config.yaml -bkt <bucket> -check-file <path>   (re-check failed objects from a prior run)")
		fmt.Fprintln(os.Stderr, "       -c config.yaml -bkt <bucket> -backup-file <path>  (requires backup_bucket in config)")
		fmt.Fprintln(os.Stderr, "       -c config.yaml -bkt <bucket> -resume-list <path>  (Mode 2 only; resumes from list_failed.txt)")
		os.Exit(2)
	}

	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	// The four file flags are mutually exclusive input sources.
	fileFlags := 0
	for _, s := range []string{*checkFile, *backupFile, *resumeList, *resumeJournal} {
		if s != "" {
			fileFlags++
		}
	}
	if fileFlags > 1 {
		fmt.Fprintln(os.Stderr, "usage: -check-file / -backup-file / -resume-list / -resume-journal are mutually exclusive")
		os.Exit(2)
	}
	if *checkFile != "" && !cfg.IsCheck {
		fmt.Fprintln(os.Stderr, "usage: -check-file requires -c config with is_check=true")
		os.Exit(2)
	}
	// -resume-list is list_type=2 only — Mode 1 mixes a delimiter'd root
	// loop with flat sub-prefix listings and the line format cannot say
	// which loop a cursor belongs to. Listing failures under Mode 1 are
	// retried by re-running the original scan (idempotent; the cross-run
	// union absorbs duplicates).
	if (*resumeList != "" || *resumeJournal != "") && cfg.ListType != 2 {
		fmt.Fprintln(os.Stderr, "usage: -resume-list / -resume-journal require list_type=2 (BFS)")
		os.Exit(2)
	}
	// -resume-journal defines its own scan scope (the journal's prefix set);
	// a -prefix on the same command line would silently disagree with it.
	if *resumeJournal != "" && *prefix != "" {
		fmt.Fprintln(os.Stderr, "usage: -resume-journal cannot be combined with -prefix (the journal defines the scan scope)")
		os.Exit(2)
	}
	if *backupFile != "" && cfg.BackupBucket == "" {
		fmt.Fprintln(os.Stderr, "usage: -backup-file requires -c config with backup_bucket=<name>")
		os.Exit(2)
	}
	if *backupFile != "" && cfg.BackupOutputDir == "" {
		fmt.Fprintln(os.Stderr, "usage: -backup-file requires -c config with backup_output_dir=<path>")
		os.Exit(2)
	}

	// Open run.log at the active output dir root and tee stdout+stderr into
	// it. Backup mode writes to BackupOutputDir; list/check modes write to
	// OutputDir. We open it before NewOutput so that NewOutput's mkdir error
	// (if any) is also captured. The dir may not exist yet, so mkdir here
	// first.
	outDir := cfg.OutputDir
	if *backupFile != "" {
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

	printConfig(mwOut, *cfgPath, cfg, *bucket, *prefix, *startAfter, *checkFile, *backupFile, *resumeList, *resumeJournal, runLogPath)

	if err := run(cfg, *bucket, *prefix, *startAfter, *checkFile, *backupFile, *resumeList, *resumeJournal, mwOut); err != nil {
		log.Fatalf("run: %v", err)
	}
}

// printConfig writes a config snapshot to w at startup. sk is masked so the
// run.log (which persists) doesn't leak the secret; ak is shown in clear.
// Each line is indented 4 spaces for readability against the progress/summary
// lines that surround it in run.log.
func printConfig(w io.Writer, cfgPath string, cfg *Config, bucket, prefix, startAfter, checkFile, backupFile, resumeList, resumeJournal, runLogPath string) {
	fmt.Fprintf(w, "=== config ===\n")
	fmt.Fprintf(w, "    config: %s\n", cfgPath)
	fmt.Fprintf(w, "    bucket: %s\n", bucket)
	fmt.Fprintf(w, "    prefix: %s\n", orEmpty(prefix))
	fmt.Fprintf(w, "    nextmarker: %s\n", orEmpty(startAfter))
	fmt.Fprintf(w, "    check_file: %s\n", orEmpty(checkFile))
	fmt.Fprintf(w, "    backup_file: %s\n", orEmpty(backupFile))
	fmt.Fprintf(w, "    resume_list: %s\n", orEmpty(resumeList))
	fmt.Fprintf(w, "    resume_journal: %s\n", orEmpty(resumeJournal))
	fmt.Fprintf(w, "    backup_bucket: %s\n", orEmpty(cfg.BackupBucket))
	fmt.Fprintf(w, "    endpoints: %s\n", strings.Join(cfg.Endpoints, ", "))
	fmt.Fprintf(w, "    scheme: %s\n", cfg.Scheme)
	fmt.Fprintf(w, "    ak: %s\n", cfg.AK)
	fmt.Fprintf(w, "    sk: ***\n")
	fmt.Fprintf(w, "    list_type: %d\n", cfg.ListType)
	fmt.Fprintf(w, "    list_api_version: %d\n", cfg.ListAPIVersion)
	fmt.Fprintf(w, "    list_concurrency: %d\n", cfg.ListConcurrency)
	fmt.Fprintf(w, "    check_concurrency: %d\n", cfg.CheckConcurrency)
	fmt.Fprintf(w, "    output_dir: %s\n", cfg.OutputDir)
	fmt.Fprintf(w, "    output_dir_timestamp: %t\n", cfg.OutputDirTimestamp)
	fmt.Fprintf(w, "    backup_output_dir: %s\n", orEmpty(cfg.BackupOutputDir))
	fmt.Fprintf(w, "    is_check: %t\n", cfg.IsCheck)
	fmt.Fprintf(w, "    is_success_log: %t\n", cfg.IsSuccessLog)
	fmt.Fprintf(w, "    multipart_check_mode: %d\n", cfg.MultipartCheckMode)
	fmt.Fprintf(w, "    is_multipart_success_log: %t\n", cfg.IsMultipartSuccessLog)
	fmt.Fprintf(w, "    node_isolate_threshold: %d\n", cfg.NodeIsolateThreshold)
	fmt.Fprintf(w, "    node_recover_probe_interval: %d\n", cfg.NodeRecoverProbeInterval)
	fmt.Fprintf(w, "    progress_interval: %d\n", cfg.ProgressInterval)
	fmt.Fprintf(w, "    max_keys: %d\n", cfg.MaxKeys)
	fmt.Fprintf(w, "    encoding_type_url: %t\n", cfg.EncodingTypeURL)
	fmt.Fprintf(w, "    debug_log: %t\n", cfg.DebugLog)
	fmt.Fprintf(w, "    latency_window_sec: %d\n", cfg.LatencyWindowSec)
	fmt.Fprintf(w, "    journal_checkpoint_interval_sec: %d\n", cfg.JournalCheckpointIntervalSec)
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

// run wires NodePool, Output, Stats, Lister, and Checker workers together.
//
// The process installs no signal handler: a Ctrl-C or kill ends it at once,
// and resuming is up to the periodic snapshot (journal.txt, Mode 2) or the
// result files (file-input modes) — see AGENTS §7.4 / §7.5.
//
// Seeding:
//   - Mode 1: main paginates the root prefix WITH delimiter in a loop. Each
//     page's direct objects are emitted to objCh (check mode) or classified
//     locally (list-only mode); each page's CommonPrefixes are seeded into
//     the queue. The root prefix itself is NEVER seeded — workers list
//     sub-prefixes flat (delim=false), so seeding root would flat-list
//     subdir objects and duplicate them.
//   - Mode 2: lister.Seed(prefix). The -nextmarker flag is ignored in Mode 2
//     (documented limitation — it is only meaningful for Mode 1 root
//     pagination).
//
// Termination: list workers exit when the shared Lister's inflight counter
// drops to zero (which closes the queue). listWg.Wait then closes objCh,
// which unblocks check workers. If nothing was seeded (e.g. Mode 1 root
// pagination returned no sub-prefixes), the queue is closed explicitly so
// list workers exit immediately.
//
// List workers start before seeding in Mode 1, and in Mode 2 after seeding
// and the first journal snapshot (the reasons are at the two call sites).
func run(cfg *Config, bucket, prefix, startAfter, checkFile, backupFile, resumeList, resumeJournal string, stdout io.Writer) error {
	// Backup mode: an entirely separate pipeline (HEAD + type gate + relay);
	// see runBackup. Dispatched before any list/check wiring.
	if backupFile != "" {
		return runBackup(cfg, bucket, backupFile, stdout)
	}

	pool := NewNodePool(cfg)
	startNodeRecovery(context.Background(), pool, cfg, bucket)

	// Journal checkpoint interval. LoadConfig defaults it and rejects
	// negatives; a Config built without LoadConfig leaves it zero, and a
	// zero interval would panic the ticker, so that falls back to the
	// default too.
	journalInterval := time.Duration(cfg.JournalCheckpointIntervalSec) * time.Second
	if journalInterval <= 0 {
		journalInterval = time.Duration(defaultJournalCheckpointIntervalSec) * time.Second
	}

	fileInput := FileInputNone
	if checkFile != "" {
		fileInput = FileInputCheckFile
	}
	out, err := NewOutput(cfg, bucket, fileInput)
	if err != nil {
		return fmt.Errorf("output: %w", err)
	}
	stats := NewStats()
	stats.SetListLatencyWindow(time.Duration(cfg.LatencyWindowSec) * time.Second)
	mode := ModeListCheck
	switch {
	case fileInput == FileInputCheckFile:
		mode = ModeCheckFile
	case !cfg.IsCheck:
		mode = ModeListOnly
	}
	printer := NewProgressPrinter(stdout, mode)
	start := time.Now()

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

	objChCap := cfg.ObjChCapacity
	if objChCap <= 0 {
		// default: 4× check workers, floored at 2000
		objChCap = cfg.CheckConcurrency * 4
		if objChCap < 2000 {
			objChCap = 2000
		}
	}
	objCh := make(chan VerifyTask, objChCap)
	q := NewQueue()
	lister := NewLister(q, out, stats, cfg)

	// Journal: kill -9 resumability for every Mode 2 S3-listing run (fresh
	// scans, -resume-list recovery, -resume-journal recovery alike — a
	// -resume-list run is just as long and just as killable). File inputs
	// and Mode 1/3 do not journal. Created before seeding (a seed goes from
	// the queue straight into the tracker the moment a worker takes it) and
	// before the check workers (they report terminals). The checkpoint loop
	// and the list workers start after seeding, see below.
	journalPath := filepath.Join(cfg.OutputDir, "journal.txt")
	var journal *JournalTracker
	var journalRun *JournalRunner
	if cfg.ListType == 2 && fileInput == FileInputNone {
		journal = NewJournalTracker()
		lister.SetJournal(journal)
	}
	printer.SetQueueSnapshotProvider(func() QueueSnapshot {
		cor, mpAll, cmp, mpOk, mcf, lf, cf, su, lpf := out.ChannelSnapshot()
		return QueueSnapshot{
			Prefix:           q.Len(),
			ObjCh:            len(objCh),
			CorruptedObjects: cor,
			OkMp:             mpAll + mpOk,
			CorruptedMp:      cmp,
			ListFailed:       lf,
			CheckFailed:      cf,
			MpCheckFailed:    mcf,
			ListParseFailed:  lpf,
			OkObjects:        su,
		}
	})

	// Spawn check workers first so they drain objCh while main paginates the
	// root prefix in Mode 1 (which writes directly to objCh).
	var checkWg sync.WaitGroup
	if cfg.IsCheck {
		for i := 0; i < cfg.CheckConcurrency; i++ {
			checkWg.Add(1)
			workerS3 := newWorker(pool, i+cfg.ListConcurrency, cfg, bucket, stats, debugLogger, listLogger)
			lc := &localCounter{interval: cfg.ProgressInterval, printer: printer}
			go func(w S3API, lc *localCounter) {
				defer checkWg.Done()
				c := NewChecker(w, out, stats, cfg)
				if journal != nil {
					c.SetJournal(journal)
				}
				for obj := range objCh {
					c.Handle(obj)
					lc.incr(stats, "checked")
				}
			}(workerS3, lc)
		}
	}

	// File-input source (-check-file): bypasses S3 listing entirely. Read
	// the file line-by-line, push tasks to objCh. No list workers, no
	// queue, no Lister. is_check must be true (validated in main).
	if fileInput != FileInputNone {
		listStart := time.Now()
		src := newFileSource[VerifyTask](checkFile, bucket, out, stats, parseCheckFileLine)
		// srcErr is the input read error, if any. The lines that were read
		// are still processed and the summary is still printed; the error is
		// returned after that, so the process exits non-zero instead of
		// looking like a completed run.
		var srcErr error
		go func() {
			srcErr = src.Run(objCh)
			close(objCh)
			stats.SetListDuration(time.Since(listStart))
		}()
		checkWg.Wait()
		if err := out.Close(); err != nil {
			log.Printf("output close: %v", err)
		}
		stats.SetTotalDuration(time.Since(start))
		stats.PrintSummary(stdout, mode)
		return srcErr
	}

	// List workers. They block on the queue until seeds arrive. When they
	// start depends on the mode; see the two call sites below.
	var listWg sync.WaitGroup
	listStart := time.Now()
	startListWorkers := func() {
		for i := 0; i < cfg.ListConcurrency; i++ {
			listWg.Add(1)
			workerS3 := newWorker(pool, i, cfg, bucket, stats, debugLogger, listLogger)
			lc := &localCounter{interval: cfg.ProgressInterval, printer: printer}
			onObject := func() { lc.incr(stats, "listed") }
			go lister.Run(&listWg, objCh, i, workerS3, onObject)
		}
	}
	// A run without a journal (Mode 1) starts the list workers before
	// seeding, as it always did: main lists the root prefix page by page and
	// hands each page's sub-prefixes to the queue as it goes. A journaled run
	// (Mode 2) starts them after seeding and the first snapshot, see below.
	if journal == nil {
		startListWorkers()
	}

	// Seeding.
	seeded := false
	// seedErr captures the error of a seed file that could not be read
	// (-resume-list and -resume-journal; nothing else can fail here) so it
	// can be returned AFTER shutdown flushes output and stats.
	var seedErr error
	if cfg.ListType == 1 {
		// Mode 1: root pagination with delimiter. Use a worker index past
		// the list+check ranges so node assignment does not collide.
		seedWorker := newWorker(pool, cfg.ListConcurrency+cfg.CheckConcurrency, cfg, bucket, stats, debugLogger, listLogger)
		sa := startAfter
		continuationToken := ""
		for {
			objs, subprefixes, next, err := seedWorker.ListPage(context.Background(), prefix, sa, continuationToken, true, int(cfg.MaxKeys))
			if err != nil {
				out.WriteListFailed(prefix, continuationToken)
				out.WriteListFailedLog(prefix, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
				stats.IncrListFailed()
				break
			}
			checkShortResponse(out, prefix, continuationToken, len(objs)+len(subprefixes), next != "", cfg.MaxKeys)
			sa = "" // continuation tokens take over after the first page
			for _, o := range objs {
				if cfg.IsCheck {
					objCh <- resolveOffsets(o, cfg)
				} else {
					// list-only: lister is the sole counter, so main counts
					// and classifies root direct objects here. No check is
					// performed, so we only bump listed counters (no ok_*).
					if !isNormalETag(o.ETag) {
						stats.IncrListedMp()
					} else {
						stats.IncrListedObject()
					}
				}
			}
			for _, sp := range subprefixes {
				lister.Seed(sp)
				seeded = true
			}
			if next == "" {
				break
			}
			continuationToken = next
		}
	} else if resumeJournal != "" {
		// Mode 2 + -resume-journal: seed from the snapshot the killed run
		// left behind, read line by line. Every directory that run had not
		// finished goes into the queue — cursor rows from their token,
		// discovered rows from the top — and its listed pages into the
		// lister's table. No re-walk of the finished tree: the snapshot IS
		// the seed.
		seeded, err = seedFromJournal(resumeJournal, lister)
		if err != nil {
			seedErr = err
		}
	} else if resumeList != "" {
		// Mode 2 + -resume-list: read list_failed.txt lines of "prefix<US>token"
		// (or "prefix" when the first page failed), seed each (prefix, token)
		// into the BFS queue. Lister.processPrefix resumes listing from the
		// token, so previously successful pages are not re-listed.
		entries, err := readResumeList(resumeList, out, stats)
		if err != nil {
			seedErr = err
		} else {
			for _, e := range entries {
				lister.SeedWithToken(e.prefix, e.token)
				seeded = true
			}
		}
	} else {
		// Mode 2: ignore -nextmarker (documented limitation).
		lister.Seed(prefix)
		seeded = true
	}

	// The checkpoint loop starts only now, after the seeding branches, and
	// only when they succeeded. A -resume-journal run reads its seeds from
	// the killed run's journal file, which is this run's journal path
	// whenever the two runs share an output dir (output_dir_timestamp=false):
	// journal.txt can be the very file that is being read, or that could not
	// be read. The loop's first snapshot is synchronous and replaces that
	// file whole — a loop started earlier would overwrite it while it is
	// still being read, and one started after a failed read would replace
	// the unreadable file with an empty snapshot, leaving the operator
	// without the very file the error is about. When the seeding succeeded,
	// that first synchronous snapshot puts the seeds on disk now, not at the
	// first tick: an early kill -9 resumes instead of restarting the scan.
	if journal != nil && seedErr == nil {
		journalRun = StartJournalCheckpoints(q, journal, out, journalPath, journalInterval)
		// The list workers start only now, right after that first snapshot.
		// A -resume-journal run reads its file into the queue line by line,
		// and a directory's listed row comes behind its cursor row: a worker
		// already running could take that directory and queue the listed
		// page's sub-prefixes before the reader reached the listed row that
		// says not to. On a malformed line, the directories in front of it
		// would already be scanned by the time it is found.
		startListWorkers()
	} else if journal != nil {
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
		stats.SetListDuration(time.Since(listStart))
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

	if err := out.Close(); err != nil {
		log.Printf("output close: %v", err)
	}
	stats.SetTotalDuration(time.Since(start))
	stats.PrintSummary(stdout, mode)
	return seedErr
}

// newWorker builds a per-worker S3API bound to a single node via NodePool
// round-robin assignment. If every node is failed, Assign returns -1 and we
// fatal — the tool cannot run without at least one reachable endpoint.
func newWorker(pool *NodePool, workerIdx int, cfg *Config, bucket string, stats *Stats, debugLogger, listLogger *slog.Logger) S3API {
	nodeIdx := pool.Assign(workerIdx)
	if nodeIdx < 0 {
		log.Fatalf("no available nodes for worker %d", workerIdx)
	}
	client, err := NewAWSClient(pool.Endpoint(nodeIdx), cfg.AK, cfg.SK, cfg.Scheme == "https",
		time.Duration(cfg.DialTimeout)*time.Second, time.Duration(cfg.ResponseHeaderTimeout)*time.Second)
	if err != nil {
		log.Fatalf("s3 client (worker %d): %v", workerIdx, err)
	}
	w := NewS3Client(client, bucket, stats, pool, nodeIdx, cfg)
	w.SetLoggers(debugLogger, listLogger)
	return w
}

// runBackup drives the -backup-file pipeline: upload the input list to the
// backup bucket, then check_concurrency workers consume BackupTasks
// (HEAD → type validation → relay). See BackupChecker for the per-task
// routing.
func runBackup(cfg *Config, bucket, backupFile string, stdout io.Writer) error {
	pool := NewNodePool(cfg)
	startNodeRecovery(context.Background(), pool, cfg, bucket)
	out, err := NewBackupOutput(cfg, bucket)
	if err != nil {
		return fmt.Errorf("output: %w", err)
	}
	stats := NewStats()
	printer := NewProgressPrinter(stdout, ModeBackup)
	start := time.Now()

	// The list archive is the record of what this run intended to back up,
	// so it goes up FIRST — a run that dies mid-way still leaves its input
	// archived. Abort before touching any object if this fails.
	if err := uploadBackupList(context.Background(), pool, cfg, bucket, backupFile); err != nil {
		out.Close()
		return err
	}

	objChCap := cfg.ObjChCapacity
	if objChCap <= 0 {
		objChCap = cfg.CheckConcurrency * 4
		if objChCap < 2000 {
			objChCap = 2000
		}
	}
	ch := make(chan BackupTask, objChCap)
	printer.SetQueueSnapshotProvider(func() QueueSnapshot {
		lf, bok, bfail, mm := out.BackupChannelSnapshot()
		return QueueSnapshot{
			ObjCh:        len(ch),
			ListFailed:   lf,
			BackupOk:     bok,
			BackupFailed: bfail,
			Mismatch:     mm,
		}
	})

	var wg sync.WaitGroup
	for i := 0; i < cfg.CheckConcurrency; i++ {
		wg.Add(1)
		workerS3 := newWorker(pool, i, cfg, bucket, stats, nil, out.ListLogger())
		lc := &localCounter{interval: cfg.ProgressInterval, printer: printer}
		go func(w S3API, lc *localCounter) {
			defer wg.Done()
			c := NewBackupChecker(w, out, stats, cfg)
			for task := range ch {
				c.Handle(task)
				lc.incr(stats, "backed")
			}
		}(workerS3, lc)
	}

	src := newFileSource[BackupTask](backupFile, bucket, out, stats, parseMixedLine)
	// srcErr is the input read error, if any: like -check-file, the lines
	// that were read are relayed and the summary printed, then the error is
	// returned and the process exits non-zero.
	var srcErr error
	go func() {
		srcErr = src.Run(ch)
		close(ch)
	}()

	wg.Wait()
	if err := out.Close(); err != nil {
		log.Printf("output close: %v", err)
	}
	stats.SetTotalDuration(time.Since(start))
	stats.PrintSummary(stdout, ModeBackup)
	return srcErr
}

// uploadBackupList archives the input list file into the backup bucket under
// .backup_lists/<basename>_<YYYYMMDD_HHMMSS>.txt. The file is STREAMED from
// disk — the corrupted-objects list is the disaster artifact and can be
// gigabytes, so it must never be fully buffered in memory.
func uploadBackupList(ctx context.Context, pool *NodePool, cfg *Config, bucket, backupFile string) error {
	// Worker index past the backup worker pool (0..check_concurrency-1) so
	// node assignment does not collide.
	w := newWorker(pool, cfg.CheckConcurrency, cfg, bucket, NewStats(), nil, nil)
	base := strings.TrimSuffix(filepath.Base(backupFile), ".txt")
	listKey := fmt.Sprintf(".backup_lists/%s_%s.txt", base, time.Now().Format("20060102_150405"))
	if _, err := w.PutObjectLocal(ctx, cfg.BackupBucket, listKey, backupFile); err != nil {
		return fmt.Errorf("upload backup list to %s/%s: %w", cfg.BackupBucket, listKey, err)
	}
	return nil
}
