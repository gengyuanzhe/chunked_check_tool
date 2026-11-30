package main

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// rowSep is the field separator of every record file line — ASCII Unit
// Separator (\x1f), migrated from '|'. S3 keys are allowed to contain '|'
// and occasionally do; \x1f is a control character that essentially never
// appears in a key. The second guarantee is the escape rule below: server
// fields go through escapeServerField on write, so '|', '\n', '\r' and \x1f
// itself (%7C, %0A, %0D, %1F) can never reach the file raw — the line
// structure cannot tear. Parse side (resume-list, file inputs, journal)
// splits on \x1f and unescapes exactly once.
const rowSep = "\x1f"

// escapeServerField is how a server field (key, prefix, token, ETag) is
// written into every record file. It is the encoding S3 answers a LIST with
// when the request asks for encoding-type=url — the bytes minio and AWS put
// on the wire, measured on both servers on 2026-11-30 and read in minio's
// source (s3URLEncode, cmd/api-utils.go, RELEASE.2025-09-06T17-38-46Z):
//
//   - A-Z a-z 0-9 and - _ . / * stay as they are
//   - a space becomes +
//   - every other byte becomes %XX with upper-case hex (a UTF-8 sequence
//     byte by byte)
//
// So the name a result file holds for an object is the one the wire
// carries for it — what `aws s3api list-objects --encoding-type url`
// prints, and what this tool's own LIST (encoding_type_url=true) gets back
// before it decodes it — and such files can be compared without decoding.
// Until 2026-11-30 the tool wrote Go's url.QueryEscape instead, which
// differs in three bytes: it escapes '/' and '*' and keeps
// '~'. The reading side, url.QueryUnescape, decodes both forms and did not
// change: result files and journals of either version load.
//
// A name with nothing to escape (most keys: letters, digits and - _ . /) is
// returned as it is, without a copy.
func escapeServerField(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || serverFieldSpecial(s[i]) {
			return escapeServerFieldSlow(s, i)
		}
	}
	return s
}

// escapeServerFieldSlow escapes s whose first space or special byte is at
// index first; the bytes before it are copied as they are.
func escapeServerFieldSlow(s string, first int) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(3 * len(s)) // %XX: three bytes is the most one byte can become.
	b.WriteString(s[:first])
	for i := first; i < len(s); i++ {
		c := s[i]
		switch {
		case c == ' ':
			b.WriteByte('+')
		case serverFieldSpecial(c):
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&15])
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// serverFieldSpecial reports whether escapeServerField writes c as %XX: c is
// neither a letter, a digit, one of - _ . / *, nor a space.
func serverFieldSpecial(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return false
	case c == '-', c == '_', c == '.', c == '/', c == '*', c == ' ':
		return false
	}
	return true
}

// ownerLine is one row of a per-owner result file: the ownerID (drives the
// per-owner output routing), the object key, its ETag, and — for
// corrupted_mp and ok_mp lines — the object's part offsets (nil → render via
// renderLineFmt).
type ownerLine struct {
	ownerID string
	key     string
	etag    string
	offsets []int64
}

// ownerRenderer renders one ownerLine to w. Per-owner result files use
// renderLineFmt (bucket\x1f<escaped-key>\x1f<escaped-etag>); corrupted_mp
// and ok_mp use renderMultipartOffsets
// (bucket\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1...).
type ownerRenderer func(w io.Writer, bucket string, ol ownerLine)

// FileInputMode tells NewOutput which file-input mode (if any) is running,
// so it can gate the multipart result routing that is otherwise keyed on
// multipart_check_mode (the mode only governs offset synthesis during S3
// LIST and is meaningless for file inputs, whose lines carry their own
// offsets).
type FileInputMode int

const (
	// FileInputNone: S3 list/check or list-only mode.
	FileInputNone FileInputMode = iota
	// FileInputCheckFile: -check-file (mixed lines). mp.txt IS enabled: a
	// regular line whose HEAD reveals a multipart object (type drift) has no
	// offsets and must land unverified in mp.txt.
	FileInputCheckFile
)

type Output struct {
	dir    string
	bucket string

	// per-owner channels (each carries ownerID + key)
	corruptedCh          chan ownerLine
	multipartAllCh       chan ownerLine
	corruptedMultipartCh chan ownerLine
	multipartOkCh        chan ownerLine
	successCh            chan ownerLine

	// root-level channels (global, no ownerID)
	listFailedCh      chan string
	parseFailedCh     chan string
	checkFailedCh     chan string
	mpCheckFailedCh   chan string
	listParseFailedCh chan string
	backupOkCh        chan string
	backupFailedCh    chan string
	mismatchCh        chan string

	// slog loggers for the three .log files (root, concurrency-safe)
	listLogger             *slog.Logger
	listLogFile            *os.File
	checkLogger            *slog.Logger
	checkLogFile           *os.File
	mpCheckFailedLogger    *slog.Logger
	mpCheckFailedLogFile   *os.File
	listParseFailedLogger  *slog.Logger
	listParseFailedLogFile *os.File
	backupFailedLogger     *slog.Logger
	backupFailedLogFile    *os.File
	mismatchLogger         *slog.Logger
	mismatchLogFile        *os.File

	// enable flags — each gates one writer goroutine + file
	corruptedEnabled          bool // is_check
	multipartAllEnabled       bool // is_check && (mode==off || check-file type drift)
	corruptedMultipartEnabled bool // is_check && (mode!=off || file input)
	multipartOkEnabled        bool // is_check && (mode!=off || file input) && (is_multipart_success_log || check-file)
	mpCheckFailedEnabled      bool // is_check && (mode!=off || file input)
	checkEnabled              bool // is_check
	successEnabled            bool // is_check && (is_success_log || check-file)
	backupEnabled             bool // backup mode: the three backup files
	listParseFailedEnabled    bool // is_check && mode=offset && S3-list (not file-input)

	wg    sync.WaitGroup
	files []*os.File // root files only — per-owner files are owned by their goroutines

	// flushCtrls hands FlushAndSync to every writer goroutine (one entry per
	// openAndStart* call). All entries are appended while NewOutput is still
	// single-threaded, before any goroutine starts — the slice is immutable
	// once serving and needs no lock.
	flushCtrls []*flushCtrl

	// syncFile fsyncs one open result file. nil means (*os.File).Sync; tests
	// install a spy to see which files FlushAndSync syncs. The writer
	// goroutines read it when they handle a flush request — not when they
	// start — so a test can set it after NewOutput returns.
	syncFile func(*os.File) error
}

// NewOutput builds the Output for list/check modes. fileInput selects the
// file-input mode (if any) and forces the multipart result routing
// (corrupted_mp/mp_check_failed/ok_mp) on regardless of multipart_check_mode:
// file-input tasks carry explicit offsets, so their verification results must
// land in those files even when the mode is off. It also forces the success
// logs (ok_objects/ok_mp) on regardless of is_success_log /
// is_multipart_success_log: every line of a finite input list must leave a
// result line, as in backup mode.
func NewOutput(cfg *Config, bucket string, fileInput FileInputMode) (*Output, error) {
	if err := os.MkdirAll(cfg.OutputDir, 0755); err != nil {
		return nil, fmt.Errorf("mkdir output: %w", err)
	}
	chCap := cfg.OutputChCapacity
	if chCap <= 0 {
		chCap = 1024
	}
	isCheck := cfg.IsCheck
	mpOutputs := cfg.MultipartCheckMode != MultipartCheckModeOff || fileInput != FileInputNone
	// mp.txt gating:
	//   - mode=off writes every multipart here.
	//   - mode=offset routes ETag parse failures to list_parse_failed.txt
	//     (not mp.txt), so mp.txt is disabled.
	//   - -check-file accepts regular lines, and a regular line whose HEAD
	//     reveals a multipart object (type drift) has no offsets → on.
	// list_parse_failed.txt gating:
	//   - mode=offset + S3 LIST only: the server returned a multipart ETag
	//     whose offset suffix did not parse. The file-input mode carries its
	//     own offsets and never hits this path.
	var multipartAll bool
	var listParseFailed bool
	switch fileInput {
	case FileInputCheckFile:
		multipartAll = isCheck
	default:
		multipartAll = isCheck && cfg.MultipartCheckMode == MultipartCheckModeOff
		listParseFailed = isCheck && cfg.MultipartCheckMode == MultipartCheckModeOffset
	}
	o := &Output{
		dir:                       cfg.OutputDir,
		bucket:                    bucket,
		corruptedCh:               make(chan ownerLine, chCap),
		multipartAllCh:            make(chan ownerLine, chCap),
		corruptedMultipartCh:      make(chan ownerLine, chCap),
		multipartOkCh:             make(chan ownerLine, chCap),
		successCh:                 make(chan ownerLine, chCap),
		listFailedCh:              make(chan string, chCap),
		parseFailedCh:             make(chan string, chCap),
		checkFailedCh:             make(chan string, chCap),
		mpCheckFailedCh:           make(chan string, chCap),
		listParseFailedCh:         make(chan string, chCap),
		corruptedEnabled:          isCheck,
		multipartAllEnabled:       multipartAll,
		corruptedMultipartEnabled: isCheck && mpOutputs,
		multipartOkEnabled:        isCheck && mpOutputs && (cfg.IsMultipartSuccessLog || fileInput == FileInputCheckFile),
		mpCheckFailedEnabled:      isCheck && mpOutputs,
		checkEnabled:              isCheck,
		successEnabled:            isCheck && (cfg.IsSuccessLog || fileInput == FileInputCheckFile),
		listParseFailedEnabled:    listParseFailed,
	}
	// list_failed is written by the lister in both check and list-only modes,
	// so it always opens. The object files are gated on is_check — in
	// list-only mode the checker never runs and no one writes to those
	// channels, so we don't create empty files.
	if err := o.openAndStartRoot("list_failed.txt", o.listFailedCh); err != nil {
		return nil, err
	}
	if err := o.openAndStartRoot("parse_failed.txt", o.parseFailedCh); err != nil {
		return nil, err
	}
	if err := o.openListParseFailedLog(); err != nil {
		return nil, err
	}
	if err := o.openListFailedLog(); err != nil {
		return nil, err
	}
	if o.corruptedEnabled {
		if err := o.openAndStartOwner("corrupted_objects.txt", o.corruptedCh, o.renderLineFmt); err != nil {
			return nil, err
		}
	}
	if o.multipartAllEnabled {
		if err := o.openAndStartOwner("mp.txt", o.multipartAllCh, o.renderLineFmt); err != nil {
			return nil, err
		}
	}
	if o.listParseFailedEnabled {
		if err := o.openAndStartRoot("list_parse_failed.txt", o.listParseFailedCh); err != nil {
			return nil, err
		}
	}
	// corrupted_mp and ok_mp lines carry the ETag followed by the offsets. Both files are only
	// opened in offset mode (ETag-derived boundaries) and the file-input mode
	// (the input line's boundaries), so the offsets are always real part
	// boundaries.
	if o.corruptedMultipartEnabled {
		if err := o.openAndStartOwner("corrupted_mp.txt", o.corruptedMultipartCh, o.renderMultipartOffsets); err != nil {
			return nil, err
		}
	}
	if o.multipartOkEnabled {
		if err := o.openAndStartOwner("ok_mp.txt", o.multipartOkCh, o.renderMultipartOffsets); err != nil {
			return nil, err
		}
	}
	if o.successEnabled {
		if err := o.openAndStartOwner("ok_objects.txt", o.successCh, o.renderLineFmt); err != nil {
			return nil, err
		}
	}
	if o.checkEnabled {
		if err := o.openAndStartRoot("check_failed.txt", o.checkFailedCh); err != nil {
			return nil, err
		}
		if err := o.openCheckFailedLog(); err != nil {
			return nil, err
		}
	}
	if o.mpCheckFailedEnabled {
		if err := o.openAndStartRoot("mp_check_failed.txt", o.mpCheckFailedCh); err != nil {
			return nil, err
		}
		if err := o.openMpCheckFailedLog(); err != nil {
			return nil, err
		}
	}
	return o, nil
}

// NewBackupOutput builds an Output for -backup-file mode: list_failed
// (malformed input lines) plus the three backup result files and
// backup_failed.log. The per-owner check-mode files (corrupted/ok/multipart)
// are not opened.
func NewBackupOutput(cfg *Config, bucket string) (*Output, error) {
	if err := os.MkdirAll(cfg.BackupOutputDir, 0755); err != nil {
		return nil, fmt.Errorf("mkdir output: %w", err)
	}
	chCap := cfg.OutputChCapacity
	if chCap <= 0 {
		chCap = 1024
	}
	o := &Output{
		dir:            cfg.BackupOutputDir,
		bucket:         bucket,
		listFailedCh:   make(chan string, chCap),
		parseFailedCh:  make(chan string, chCap),
		backupOkCh:     make(chan string, chCap),
		backupFailedCh: make(chan string, chCap),
		mismatchCh:     make(chan string, chCap),
		backupEnabled:  true,
	}
	if err := o.openAndStartRoot("list_failed.txt", o.listFailedCh); err != nil {
		return nil, err
	}
	if err := o.openAndStartRoot("parse_failed.txt", o.parseFailedCh); err != nil {
		return nil, err
	}
	if err := o.openListFailedLog(); err != nil {
		return nil, err
	}
	if err := o.openAndStartRoot("backup_ok.txt", o.backupOkCh); err != nil {
		return nil, err
	}
	if err := o.openAndStartRoot("backup_failed.txt", o.backupFailedCh); err != nil {
		return nil, err
	}
	if err := o.openBackupFailedLog(); err != nil {
		return nil, err
	}
	if err := o.openAndStartRoot("mismatch.txt", o.mismatchCh); err != nil {
		return nil, err
	}
	if err := o.openMismatchLog(); err != nil {
		return nil, err
	}
	return o, nil
}

// ownerDirName normalizes an OwnerID into a safe single path component.
// Empty (when the LIST response omits owner) routes to "_unknown". Any
// ownerID containing a path separator or ".." is also folded to "_unknown"
// to prevent a malformed ownerID from escaping the output_dir.
func ownerDirName(ownerID string) string {
	if ownerID == "" || ownerID == "." || ownerID == ".." {
		return "_unknown"
	}
	if strings.ContainsAny(ownerID, `/\`) {
		return "_unknown"
	}
	return ownerID
}

// outputFlushInterval is how often each output writer goroutine flushes its
// bufio buffer into the file. Without it, lines sit in the 64KB buffer until
// the channel closes at run end — a kill -9 (SIGKILL, OOM) then evaporates
// them even though they were "written", up to ~64KB per file, tail of the
// failure files that ARE the resume inputs. Periodic flush bounds the loss
// window to ≤ this interval. A var (not const) so tests can shrink it.
// The periodic flush guards against the process being killed only: write()
// into the page cache already survives that. Guarding against a machine
// crash (power loss) is FlushAndSync's job — it fsyncs the open result files
// when the journal snapshot is taken; the periodic flush does not fsync.
var outputFlushInterval = 3 * time.Second

// openAndStartRoot opens <dir>/<name> (append mode) and starts a writer
// goroutine that writes one channel value per line, flushing buffered lines
// every outputFlushInterval so a kill -9 loses at most one interval of tail
// lines instead of the whole bufio buffer. Used for the global root .txt
// files (list_failed, check_failed, mp_check_failed).
func (o *Output) openAndStartRoot(name string, ch chan string) error {
	f, err := os.OpenFile(filepath.Join(o.dir, name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	o.files = append(o.files, f)
	w := bufio.NewWriterSize(f, 64*1024)
	ctrl := &flushCtrl{req: make(chan chan error)}
	o.flushCtrls = append(o.flushCtrls, ctrl)
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		ticker := time.NewTicker(outputFlushInterval)
		defer ticker.Stop()
		for {
			select {
			case line, ok := <-ch:
				if !ok {
					w.Flush()
					return
				}
				w.WriteString(line)
				w.WriteByte('\n')
			case <-ticker.C:
				w.Flush()
			case reply := <-ctrl.req:
				o.drainRoot(ch, w)
				reply <- o.flushAndSync(f, w)
			}
		}
	}()
	return nil
}

// drainRoot empties ch's current backlog into w without blocking. FlushAndSync
// semantics (see FlushAndSync): a line pushed before the flush started is
// either already in w's bufio or still queued in ch — draining covers both,
// and the channel's FIFO order makes that airtight. Lines pushed during the
// drain are extra (a later flush or the ticker covers them).
func (o *Output) drainRoot(ch chan string, w *bufio.Writer) {
drain:
	for {
		select {
		case line, ok := <-ch:
			if !ok {
				break drain
			}
			w.WriteString(line)
			w.WriteByte('\n')
		default:
			break drain
		}
	}
}

// openAndStartOwner opens <dir>/<ownerID>/<name> lazily per ownerID and
// starts a writer goroutine that fans lines out by ownerID, rendering each
// line with the given renderer. The goroutine owns its own
// map[ownerID]*os.File + map[ownerID]*bufio.Writer; on Close (channel close)
// it flushes + closes every opened file. This way we pay one goroutine per
// result file regardless of how many owners appear, instead of one goroutine
// per owner. Every outputFlushInterval all opened writers flush, bounding
// kill -9 tail loss per file to one interval of lines; FlushAndSync drains
// the channel backlog first, then flushes and fsyncs every opened file.
func (o *Output) openAndStartOwner(name string, ch chan ownerLine, render ownerRenderer) error {
	ctrl := &flushCtrl{req: make(chan chan error)}
	o.flushCtrls = append(o.flushCtrls, ctrl)
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		files := make(map[string]*os.File)
		writers := make(map[string]*bufio.Writer)
		defer func() {
			for _, w := range writers {
				w.Flush()
			}
			for _, f := range files {
				f.Close()
			}
		}()
		writeLine := func(ol ownerLine) {
			dirName := ownerDirName(ol.ownerID)
			w, exists := writers[dirName]
			if !exists {
				subDir := filepath.Join(o.dir, dirName)
				if err := os.MkdirAll(subDir, 0755); err != nil {
					return
				}
				f, err := os.OpenFile(filepath.Join(subDir, name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
				if err != nil {
					return
				}
				files[dirName] = f
				w = bufio.NewWriterSize(f, 64*1024)
				writers[dirName] = w
			}
			render(w, o.bucket, ol)
			w.WriteByte('\n')
		}
		ticker := time.NewTicker(outputFlushInterval)
		defer ticker.Stop()
		for {
			select {
			case ol, ok := <-ch:
				if !ok {
					return
				}
				writeLine(ol)
			case <-ticker.C:
				for _, w := range writers {
					w.Flush()
				}
			case reply := <-ctrl.req:
			drain:
				for {
					select {
					case ol, ok := <-ch:
						if !ok {
							break drain
						}
						writeLine(ol)
					default:
						break drain
					}
				}
				// writers and files share one key set — only an owner that
				// received a line has an open file, and only those are synced.
				var firstErr error
				for dirName, w := range writers {
					if err := o.flushAndSync(files[dirName], w); err != nil && firstErr == nil {
						firstErr = err
					}
				}
				reply <- firstErr
			}
		}
	}()
	return nil
}

// flushCtrl is one writer goroutine's flush handoff: FlushAndSync sends a
// reply channel on req, the writer drains its data channel's backlog,
// flushes its bufio, fsyncs its open files, then sends the first error
// (nil when they all succeeded) on the reply.
type flushCtrl struct {
	req chan chan error
}

// FlushAndSync returns when every line pushed into any output data channel
// BEFORE this call is written into its file and every open result file has
// been fsynced: the rows are on the disk, not just in a bufio buffer or the
// operating system's page cache, so they also survive a machine crash. Each
// writer goroutine drains its channel's current backlog before flushing —
// the channel's FIFO order guarantees a line pushed before the call is
// covered whether it was still queued in the channel or already sitting in
// the bufio buffer. Producers may keep pushing during the flush; those
// later lines land on the next flush or the periodic ticker.
//
// The error is the first failed bufio flush or fsync, in writer order,
// naming the file; nil means every writer succeeded. The journal checkpoint
// relies on exactly this (snapshot -> FlushAndSync -> write journal): a
// failed flush means the snapshot must not be published. The .log files are
// not synced — they are diagnostics, nothing resumes from them. Must not be
// called concurrently with Close.
func (o *Output) FlushAndSync() error {
	replies := make([]chan error, len(o.flushCtrls))
	for i, ctrl := range o.flushCtrls {
		reply := make(chan error)
		ctrl.req <- reply
		replies[i] = reply
	}
	// Every reply is consumed before returning, whichever fail: a writer
	// blocked on an unread reply would never serve its channel again.
	var firstErr error
	for _, r := range replies {
		if err := <-r; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// flushAndSync makes everything written through w reach the disk: it flushes
// w's buffered lines into f, then fsyncs f. A failed flush or fsync is
// returned with the file name; f is not synced when its flush failed.
func (o *Output) flushAndSync(f *os.File, w *bufio.Writer) error {
	if err := w.Flush(); err != nil {
		return fmt.Errorf("flush %s: %w", f.Name(), err)
	}
	if err := o.sync(f); err != nil {
		return fmt.Errorf("fsync %s: %w", f.Name(), err)
	}
	return nil
}

// sync fsyncs f through o.syncFile, or (*os.File).Sync when it is nil.
func (o *Output) sync(f *os.File) error {
	if o.syncFile != nil {
		return o.syncFile(f)
	}
	return f.Sync()
}

// ListLogger exposes the list_failed.log slog logger. The S3Client uses it
// as the Warn-level sink for production signals (wire decode failures,
// short-response quirks) — those belong in list_failed.log regardless of
// debug_log, so they are visible in production runs.
func (o *Output) ListLogger() *slog.Logger { return o.listLogger }

// WriteShortResponseWarning records a contradictory server state: the page
// said IsTruncated=true yet returned fewer entries (objects + common
// prefixes) than the requested max_keys. That combination usually precedes
// a server pagination quirk (e.g. a bogus next marker). The page itself
// succeeded, so this is a Warn in list_failed.log — NOT a list_failed.txt
// entry and NOT a failure count.
func (o *Output) WriteShortResponseWarning(prefix, token string, returned, maxKeys int) {
	if o.listLogger == nil {
		return
	}
	o.listLogger.Warn("short response while truncated",
		slog.String("bucket", orDash(o.bucket)),
		slog.String("prefix", prefix),
		slog.String("token", token),
		slog.Int("returned", returned),
		slog.Int("max_keys", maxKeys))
}

// renderLineFmt writes bucket\x1f<escaped-key>\x1f<escaped-etag> — the
// line shape of the per-owner result files (corrupted_objects, ok_objects,
// mp) and of check_failed.txt / list_parse_failed.txt. key and etag are
// server fields and go through escapeServerField (the key may contain \x1f,
// |, \n; so may an ETag the server garbled); bucket comes from the CLI and
// stays raw.
// Same separator and escape rule as the other record files (invariant 22)
// and renderMultipartOffsets, so every row survives hostile keys.
//
// etag is the object's ETag as this run saw it: the MD5 of a regular
// object; <md5>-<partcnt> of a multipart one; for mp.txt and
// list_parse_failed.txt whatever the server returned.
func (o *Output) renderLineFmt(w io.Writer, bucket string, ol ownerLine) {
	w.Write([]byte(bucket))
	w.Write([]byte(rowSep))
	w.Write([]byte(escapeServerField(ol.key)))
	w.Write([]byte(rowSep))
	w.Write([]byte(escapeServerField(ol.etag)))
}

// renderMultipartOffsets writes
// bucket\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1... — the exact -backup-file
// input shape, so corrupted_mp.txt, ok_mp.txt and mp_check_failed.txt can be
// fed straight back for re-check or backup. The part count is the one in the
// ETag: a multipart object's ETag is <md5>-<N> with N its number of parts,
// which is the number of offsets on the row. The key and the ETag go
// through escapeServerField (server fields); bucket and offsets are
// tool-safe and raw.
// strconv.AppendInt into a per-call stack buffer keeps it allocation-free
// apart from growth.
//
// Lines with no offsets (should not happen — every multipart result implies
// offsets) fall back to the regular shape rather than emitting a row whose
// offsets are missing.
func (o *Output) renderMultipartOffsets(w io.Writer, bucket string, ol ownerLine) {
	if len(ol.offsets) == 0 {
		o.renderLineFmt(w, bucket, ol)
		return
	}
	sep := []byte(rowSep)
	w.Write([]byte(bucket))
	w.Write(sep)
	w.Write([]byte(escapeServerField(ol.key)))
	w.Write(sep)
	w.Write([]byte(escapeServerField(ol.etag)))
	var buf [20]byte
	for _, off := range ol.offsets {
		w.Write(sep)
		w.Write(strconv.AppendInt(buf[:0], off, 10))
	}
}

// openListFailedLog opens list_failed.log at the root and wires it to a
// *slog.Logger with the stdlib text handler. Each WriteListFailedLog call
// becomes one structured record:
//
//	time=... level=ERROR msg="list failed" req_id=... prefix=... http_code=... s3_code=... err=...
//
// slog is concurrency-safe, so we drop the channel + writer goroutine that
// the .txt files still use.
func (o *Output) openListFailedLog() error {
	f, err := os.OpenFile(filepath.Join(o.dir, "list_failed.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open list_failed.log: %w", err)
	}
	o.listLogFile = f
	o.files = append(o.files, f)
	o.listLogger = slog.New(slog.NewTextHandler(f, nil))
	return nil
}

// openCheckFailedLog opens check_failed.log at the root and wires it to a
// *slog.Logger with the stdlib text handler. Each WriteCheckFailedLog call
// becomes one structured log record:
//
//	time=... level=ERROR msg="check failed" req_id=... key=... http_code=... s3_code=... err=...
func (o *Output) openCheckFailedLog() error {
	f, err := os.OpenFile(filepath.Join(o.dir, "check_failed.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open check_failed.log: %w", err)
	}
	o.checkLogFile = f
	o.files = append(o.files, f)
	o.checkLogger = slog.New(slog.NewTextHandler(f, nil))
	return nil
}

// openListParseFailedLog opens list_parse_failed.log at the root and wires it
// to a *slog.Logger. Used for S3-side ETag parse failures in mode=offset —
// the server returned a multipart ETag whose offset suffix did not parse, so
// the object lands in list_parse_failed.txt unverified. Each entry becomes
// one structured log record:
//
//	time=... level=WARN msg="multipart etag parse failed" key=... owner=... size=... etag_len=... etag=...
func (o *Output) openListParseFailedLog() error {
	f, err := os.OpenFile(filepath.Join(o.dir, "list_parse_failed.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open list_parse_failed.log: %w", err)
	}
	o.listParseFailedLogFile = f
	o.files = append(o.files, f)
	o.listParseFailedLogger = slog.New(slog.NewTextHandler(f, nil))
	return nil
}

// openMpCheckFailedLog opens mp_check_failed.log at the root
// and wires it to a *slog.Logger. Each WriteMpCheckFailedLog call
// becomes one structured log record:
//
//	time=... level=ERROR msg="multipart check failed" req_id=... key=... http_code=... s3_code=... err=...
func (o *Output) openMpCheckFailedLog() error {
	f, err := os.OpenFile(filepath.Join(o.dir, "mp_check_failed.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open mp_check_failed.log: %w", err)
	}
	o.mpCheckFailedLogFile = f
	o.files = append(o.files, f)
	o.mpCheckFailedLogger = slog.New(slog.NewTextHandler(f, nil))
	return nil
}

// openBackupFailedLog opens backup_failed.log at the root and wires it to a
// *slog.Logger. Each WriteBackupFailedLog call becomes one structured
// record carrying the failure stage (head/verify/copy) and the error:
//
//	time=... level=ERROR msg="backup failed" req_id=... key=... stage=copy http_code=... s3_code=... err=...
func (o *Output) openBackupFailedLog() error {
	f, err := os.OpenFile(filepath.Join(o.dir, "backup_failed.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open backup_failed.log: %w", err)
	}
	o.backupFailedLogFile = f
	o.files = append(o.files, f)
	o.backupFailedLogger = slog.New(slog.NewTextHandler(f, nil))
	return nil
}

// openMismatchLog opens mismatch.log at the root and wires it to a
// *slog.Logger. Each WriteMismatchLog call becomes one structured record
// explaining WHY the input line disagreed with the HEAD:
//
//	time=... level=WARN msg="backup mismatch" bucket=... key=... line_is_multipart=false line_etag=... head_etag=... head_size=... reason=...
func (o *Output) openMismatchLog() error {
	f, err := os.OpenFile(filepath.Join(o.dir, "mismatch.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open mismatch.log: %w", err)
	}
	o.mismatchLogFile = f
	o.files = append(o.files, f)
	o.mismatchLogger = slog.New(slog.NewTextHandler(f, nil))
	return nil
}

func (o *Output) WriteCorrupted(ownerID, key, etag string) {
	if o.corruptedEnabled {
		o.corruptedCh <- ownerLine{ownerID, key, etag, nil}
	}
}

// WriteCorruptedMultipart records a corrupted multipart object. The line
// carries the object's ETag (<md5>-<partcnt>) followed by offsets, the real
// part boundaries the probes ran at, in the -backup-file input shape so the
// file can be fed straight back for re-check or backup.
func (o *Output) WriteCorruptedMultipart(ownerID, key, etag string, offsets []int64) {
	if o.corruptedMultipartEnabled {
		o.corruptedMultipartCh <- ownerLine{ownerID, key, etag, offsets}
	}
}
func (o *Output) WriteMultipartAll(ownerID, key, etag string) {
	if o.multipartAllEnabled {
		o.multipartAllCh <- ownerLine{ownerID, key, etag, nil}
	}
}

// WriteMultipartOk records a multipart object that passed its per-part
// check: the same line shape as corrupted_mp.txt (ETag, then the real part
// boundaries the probes ran at).
func (o *Output) WriteMultipartOk(ownerID, key, etag string, offsets []int64) {
	if o.multipartOkEnabled {
		o.multipartOkCh <- ownerLine{ownerID, key, etag, offsets}
	}
}
func (o *Output) WriteSuccess(ownerID, key, etag string) {
	if o.successEnabled {
		o.successCh <- ownerLine{ownerID, key, etag, nil}
	}
}

// orDash returns s, or "-" when s is empty. Used for slog fields that are
// optional (e.g. req_id on non-S3 errors) so the log line still carries a
// placeholder column instead of dropping the field entirely.
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// WriteListFailed records a failed listing of `prefix` starting from
// `continuationToken`. Token is the cursor of the FAILED page (i.e. the `next`
// returned by the previous successful page) — empty when the first page failed
// or when the caller has no resumption cursor (legacy
// callers). Line format `prefix\x1ftoken`, both fields escaped by
// escapeServerField;
// when token=="" the line is just the escaped prefix, when prefix=="" too
// the line is empty (the -resume-list root-prefix entry). -resume-list
// parses these lines and feeds (prefix, token) back into the BFS queue to
// continue enumeration from the failed page.
func (o *Output) WriteListFailed(prefix, continuationToken string) {
	pfx := escapeServerField(prefix)
	if continuationToken == "" {
		o.listFailedCh <- pfx
		return
	}
	o.listFailedCh <- pfx + rowSep + escapeServerField(continuationToken)
}
func (o *Output) WriteListFailedLog(prefix string, statusCode int, s3Code, reqID string, err error) {
	if o.listLogger == nil {
		return
	}
	attrs := []any{slog.String("req_id", orDash(reqID)), slog.String("bucket", orDash(o.bucket))}
	attrs = append(attrs, slog.String("prefix", prefix))
	if statusCode > 0 {
		attrs = append(attrs, slog.Int("http_code", statusCode))
	} else {
		attrs = append(attrs, slog.String("http_code", "N/A"))
	}
	if s3Code != "" {
		attrs = append(attrs, slog.String("s3_code", s3Code))
	}
	attrs = append(attrs, slog.Any("err", err))
	o.listLogger.Error("list failed", attrs...)
}

// WriteParseFailed records a malformed input line from -check-file / -backup-file
// (e.g. too few fields, bucket mismatch, non-integer offset). Lines go to
// parse_failed.txt — distinct from list_failed.txt (which is for S3 LIST
// failures and is -resume-list compatible). parse_failed lines are not
// auto-resumable; they signal a bad input file needing manual fixing.
func (o *Output) WriteParseFailed(line string) { o.parseFailedCh <- line }

// WriteListParseFailedLog records a structured log entry when an S3-listed
// multipart ETag's offset suffix did not parse in mode=offset. The object
// lands in list_parse_failed.txt unverified; this log explains why. The full
// ETag is logged — no truncation — so the operator can see the exact bytes
// the server returned, even for 10000-part objects (~145 KB).
func (o *Output) WriteListParseFailedLog(key, ownerID string, size int64, etag string) {
	if o.listParseFailedLogger == nil {
		return
	}
	attrs := []any{
		slog.String("bucket", orDash(o.bucket)),
		slog.String("key", key),
		slog.String("owner", orDash(ownerID)),
		slog.Int64("size", size),
		slog.Int("etag_len", len(etag)),
		slog.String("etag", etag),
	}
	o.listParseFailedLogger.Warn("multipart etag parse failed", attrs...)
}

// WriteListParseFailed records a multipart object whose S3-listed ETag did
// not parse in mode=offset. Routed to root-level list_parse_failed.txt —
// distinct from mp.txt (which is for mode=off / type drift) and from
// parse_failed.txt (which is for malformed -check-file / -backup-file input
// lines). Line format `bucket\x1fkey\x1f<etag>`, the same shape as
// check_failed.txt: etag is the ETag exactly as the server returned it, the
// one that did not parse. Both are server fields and are escaped with
// escapeServerField.
func (o *Output) WriteListParseFailed(key, etag string) {
	if o.listParseFailedEnabled {
		o.listParseFailedCh <- o.bucket + rowSep + escapeServerField(key) + rowSep + escapeServerField(etag)
	}
}

// WriteCheckFailed records a failed RangeGet on a regular object. Line
// format `bkt\x1fkey\x1f<etag>` — the shape of every regular-object row, so
// the file can be fed straight back to -check-file or -backup-file. Size is
// not on the row: the retry HEADs the object for it.
func (o *Output) WriteCheckFailed(key, etag string) {
	if o.checkEnabled {
		o.checkFailedCh <- o.bucket + rowSep + escapeServerField(key) + rowSep + escapeServerField(etag)
	}
}
func (o *Output) WriteCheckFailedLog(key string, statusCode int, s3Code, reqID string, err error) {
	if !o.checkEnabled || o.checkLogger == nil {
		return
	}
	attrs := []any{slog.String("req_id", orDash(reqID)), slog.String("bucket", orDash(o.bucket))}
	attrs = append(attrs, slog.String("key", key))
	if statusCode > 0 {
		attrs = append(attrs, slog.Int("http_code", statusCode))
	} else {
		attrs = append(attrs, slog.String("http_code", "N/A"))
	}
	if s3Code != "" {
		attrs = append(attrs, slog.String("s3_code", s3Code))
	}
	attrs = append(attrs, slog.Any("err", err))
	o.checkLogger.Error("check failed", attrs...)
}

// WriteMpCheckFailed records a failed RangeGet on a multipart object's probe.
// Line format `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1...` (key and
// ETag escaped, offsets raw) — aligned with corrupted_mp.txt and
// -backup-file multipart input, so the file can be fed straight back for
// backup or re-check.
func (o *Output) WriteMpCheckFailed(key, etag string, offsets []int64) {
	if !o.mpCheckFailedEnabled {
		return
	}
	var b []byte
	b = append(b, o.bucket...)
	b = append(b, rowSep...)
	b = append(b, escapeServerField(key)...)
	b = append(b, rowSep...)
	b = append(b, escapeServerField(etag)...)
	for _, off := range offsets {
		b = append(b, rowSep...)
		b = strconv.AppendInt(b, off, 10)
	}
	o.mpCheckFailedCh <- string(b)
}

// WriteBackupOk records the raw input line of a successfully backed-up
// object into backup_ok.txt (shape-compatible with -backup-file input).
func (o *Output) WriteBackupOk(rawLine string) {
	if o.backupEnabled {
		o.backupOkCh <- rawLine
	}
}

// WriteBackupFailed records the raw input line of a failed backup into
// backup_failed.txt — the line carries the offsets, so the file can be fed
// straight back into -backup-file for a retry.
func (o *Output) WriteBackupFailed(rawLine string) {
	if o.backupEnabled {
		o.backupFailedCh <- rawLine
	}
}

// WriteBackupFailedLog records the failure stage (head/verify/copy) and the
// error behind a backup_failed.txt entry.
func (o *Output) WriteBackupFailedLog(key, stage string, statusCode int, s3Code, reqID string, err error) {
	if !o.backupEnabled || o.backupFailedLogger == nil {
		return
	}
	attrs := []any{slog.String("req_id", orDash(reqID)), slog.String("bucket", orDash(o.bucket))}
	attrs = append(attrs, slog.String("key", key), slog.String("stage", stage))
	if statusCode > 0 {
		attrs = append(attrs, slog.Int("http_code", statusCode))
	} else {
		attrs = append(attrs, slog.String("http_code", "N/A"))
	}
	if s3Code != "" {
		attrs = append(attrs, slog.String("s3_code", s3Code))
	}
	attrs = append(attrs, slog.Any("err", err))
	o.backupFailedLogger.Error("backup failed", attrs...)
}

// WriteMismatch records the raw input line whose field shape (regular vs
// multipart) disagrees with the HEAD ETag.
func (o *Output) WriteMismatch(rawLine string) {
	if o.backupEnabled {
		o.mismatchCh <- rawLine
	}
}

// WriteMismatchLog records why an input row disagreed with the HEAD: the
// row's ETag, the HEAD ETag/size, and an actionable reason.
func (o *Output) WriteMismatchLog(key string, lineIsMultipart bool, lineETag, headETag string, headSize int64) {
	if !o.backupEnabled || o.mismatchLogger == nil {
		return
	}
	headIsMultipart := !isNormalETag(headETag)
	var reason string
	switch {
	case !lineIsMultipart && headIsMultipart:
		reason = "line is regular (no offsets) but HEAD ETag is multipart-style: a multipart object's row is bkt\\x1fkey\\x1f<md5>-<partcnt>\\x1foffset0\\x1f..."
	case lineIsMultipart && !headIsMultipart:
		reason = "line declares multipart (offsets present) but HEAD ETag is a plain MD5: object type changed since the check run"
	default:
		reason = "object rewritten since the row was written: the row's ETag is that of the earlier version"
	}
	attrs := []any{
		slog.String("bucket", orDash(o.bucket)),
		slog.String("key", key),
		slog.Bool("line_is_multipart", lineIsMultipart),
		slog.String("line_etag", orDash(lineETag)),
		slog.String("head_etag", orDash(headETag)),
		slog.Int64("head_size", headSize),
		slog.String("reason", reason),
	}
	o.mismatchLogger.Warn("backup mismatch", attrs...)
}

func (o *Output) WriteMpCheckFailedLog(key string, statusCode int, s3Code, reqID string, err error) {
	if !o.mpCheckFailedEnabled || o.mpCheckFailedLogger == nil {
		return
	}
	attrs := []any{slog.String("req_id", orDash(reqID)), slog.String("bucket", orDash(o.bucket))}
	attrs = append(attrs, slog.String("key", key))
	if statusCode > 0 {
		attrs = append(attrs, slog.Int("http_code", statusCode))
	} else {
		attrs = append(attrs, slog.String("http_code", "N/A"))
	}
	if s3Code != "" {
		attrs = append(attrs, slog.String("s3_code", s3Code))
	}
	attrs = append(attrs, slog.Any("err", err))
	o.mpCheckFailedLogger.Error("multipart check failed", attrs...)
}

// ChannelSnapshot returns the current length of each buffered writer
// channel. Channels whose writer goroutine was not started (because the
// corresponding mode is disabled) report 0. Called from
// ProgressPrinter's queueSnapshot provider once per progress line.
func (o *Output) ChannelSnapshot() (corrupted, multipartAll, corruptedMultipart, multipartOk, mpCheckFailed, listFailed, checkFailed, success, listParseFailed int) {
	if o.corruptedEnabled {
		corrupted = len(o.corruptedCh)
	}
	if o.multipartAllEnabled {
		multipartAll = len(o.multipartAllCh)
	}
	if o.corruptedMultipartEnabled {
		corruptedMultipart = len(o.corruptedMultipartCh)
	}
	if o.multipartOkEnabled {
		multipartOk = len(o.multipartOkCh)
	}
	if o.mpCheckFailedEnabled {
		mpCheckFailed = len(o.mpCheckFailedCh)
	}
	listFailed = len(o.listFailedCh) // list_failed is always enabled
	if o.checkEnabled {
		checkFailed = len(o.checkFailedCh)
	}
	if o.successEnabled {
		success = len(o.successCh)
	}
	if o.listParseFailedEnabled {
		listParseFailed = len(o.listParseFailedCh)
	}
	return
}

// BackupChannelSnapshot returns the current length of the backup-mode
// writer channels. list_failed is shared with the other modes and always
// reports; the backup channels report 0 when backup mode is off.
// Called from ProgressPrinter's queueSnapshot provider once per progress
// line in -backup-file mode.
func (o *Output) BackupChannelSnapshot() (listFailed, backupOk, backupFailed, mismatch int) {
	listFailed = len(o.listFailedCh)
	if o.backupEnabled {
		backupOk = len(o.backupOkCh)
		backupFailed = len(o.backupFailedCh)
		mismatch = len(o.mismatchCh)
	}
	return
}

func (o *Output) Close() error {
	// list_failed / parse_failed always have consumers (opened
	// unconditionally in both NewOutput and NewBackupOutput). The other
	// channels only have a consumer when their file was opened. Closing a
	// channel with no goroutine consuming it is safe.
	close(o.listFailedCh)
	close(o.parseFailedCh)
	if o.corruptedEnabled {
		close(o.corruptedCh)
	}
	if o.multipartAllEnabled {
		close(o.multipartAllCh)
	}
	if o.listParseFailedEnabled {
		close(o.listParseFailedCh)
	}
	if o.corruptedMultipartEnabled {
		close(o.corruptedMultipartCh)
	}
	if o.multipartOkEnabled {
		close(o.multipartOkCh)
	}
	if o.mpCheckFailedEnabled {
		close(o.mpCheckFailedCh)
	}
	if o.checkEnabled {
		close(o.checkFailedCh)
	}
	if o.successEnabled {
		close(o.successCh)
	}
	if o.backupEnabled {
		close(o.backupOkCh)
		close(o.backupFailedCh)
		close(o.mismatchCh)
	}
	o.wg.Wait()
	var firstErr error
	for _, f := range o.files {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
