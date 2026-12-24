package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
)

// The built-in patterns. The config file can replace any of them
// (chunk_sig_regex / trailer_regex / chunk_size_line_regex); an absent or
// empty key keeps these.
const (
	defaultChunkSigPattern      = `^[0-9a-fA-F]{1,10};chunk-signature=[0-9a-fA-F*]{32,256}\r\n`
	defaultTrailerPattern       = `0\r\nx-amz-checksum-[a-z0-9]+:[^\r\n]*\n?(?:\r\n){2,}$`
	defaultChunkSizeLinePattern = `^[0-9a-fA-F]+\r\n`
)

// corruptionPatterns is the set of three compiled regexes a run decides
// with: the chunk-signature header, the trailer marker, and the chunk-size
// line that gates the trailer marker. The fields carry the names AGENTS.md
// gives the three rules. LoadConfig compiles one set and keeps it in the
// Config; every checker of the run uses that set (Config.patterns).
type corruptionPatterns struct {
	// chunkSigRe matches the streaming chunked-upload signature header embedded
	// in object bodies when a client uploads via streaming signing with chunked
	// transfer encoding. Format: <hex-size>;chunk-signature=<signature>\r\n
	// CRLF is mandatory (RFC 7230 chunked; the server writes the body verbatim).
	// Anchored: the header only counts at the first byte of the object or of a
	// part, where a corrupted body puts it. The same text elsewhere in a probe
	// is object data. matchFunc lines the anchor up with each part head.
	//
	// The signature is not one fixed length. Chunks signed with SigV4 carry an
	// HMAC-SHA256 signature, 64 hex characters. They can also be signed with
	// SigV4a (STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD): the AWS SDK for .NET
	// writes that signature in hex and pads it with '*' to 144 characters, and
	// writes the chunk size in uppercase. So the signature field is 32 to 256
	// hex characters or '*', and the chunk size 1 to 10 digits (a chunk is
	// smaller than one upload, 5 GB, which is 9 digits).
	chunkSigRe *regexp.Regexp
	// trailerRe matches the aws-chunked trailer end-structure of a
	// STREAMING-UNSIGNED-PAYLOAD-TRAILER upload:
	//
	//	0\r\nx-amz-checksum-<algo>:<value>\r\n\r\n
	//
	// or, equally, with a line feed after the value:
	//
	//	0\r\nx-amz-checksum-<algo>:<value>\n\r\n\r\n
	//
	// The AWS user guide gives both (the use of the \n varies by client):
	// minio-go writes the second, aws-sdk-go-v2 and botocore the first.
	// [^\r\n]* stops the value at either line ending, so the \n is matched
	// on its own.
	//
	// No leading \r\n: an empty payload (payloadSize==0) has no data chunk, so
	// AWS SDK v2 emits it with no preceding CRLF — requiring one would miss
	// empty objects. <algo> is [a-z0-9]+ (not an explicit list) so future AWS
	// algorithms won't evade detection; <value> is [^\r\n]* (bounded by ':' and
	// the line ending after it).
	//
	// The marker ends the upload, so it ends the body: after the value (and at
	// most one line feed) come two or more CRLFs and then nothing. The AWS user
	// guide's Example 1 lists one more CRLF after the trailer chunk ("Every
	// chunked upload must end with a final CRLF"), so the count is open-ended;
	// any other byte after the marker is object data, and the same text there is
	// not corruption.
	//
	// Only single-PUT trailer uploads land on private storage; multipart parts
	// encoded as trailer uploads are rejected (root AGENTS.md §1), so trailerRe
	// runs only on single-PUT probe paths (see matchFunc). The signed -TRAILER
	// variant is not matched (its value is followed by x-amz-trailer-signature,
	// not the end of the upload) but is caught by chunkSigRe.
	trailerRe *regexp.Regexp
	// chunkSizeLineRe matches the chunk-size line that opens every
	// STREAMING-UNSIGNED-PAYLOAD-TRAILER body: <hex-size>\r\n, with no
	// chunk-signature after the size.
	//
	// A weak feature on its own — any text starting with hex digits and a CRLF
	// matches — so it is never a verdict. It gates trailerRe: the server writes
	// the request body verbatim, so an unsigned-trailer body always opens with
	// this line, and only such a body ends with the trailer marker. The marker
	// in an object whose head lacks the line is not counted.
	chunkSizeLineRe *regexp.Regexp
}

// compilePatterns compiles the regexes cfg names, taking the built-in
// pattern for every one it leaves empty. LoadConfig calls it to reject a
// regex that does not compile before any worker starts, and keeps the set
// it compiled.
func compilePatterns(cfg *Config) (*corruptionPatterns, error) {
	p := &corruptionPatterns{}
	var err error
	if p.chunkSigRe, err = compileOrDefault(cfg.ChunkSigRegex, defaultChunkSigPattern); err != nil {
		return nil, fmt.Errorf("chunk_sig_regex: %w", err)
	}
	if p.trailerRe, err = compileOrDefault(cfg.TrailerRegex, defaultTrailerPattern); err != nil {
		return nil, fmt.Errorf("trailer_regex: %w", err)
	}
	if p.chunkSizeLineRe, err = compileOrDefault(cfg.ChunkSizeLineRegex, defaultChunkSizeLinePattern); err != nil {
		return nil, fmt.Errorf("chunk_size_line_regex: %w", err)
	}
	return p, nil
}

func compileOrDefault(pattern, def string) (*regexp.Regexp, error) {
	if pattern == "" {
		return regexp.MustCompile(def), nil
	}
	return regexp.Compile(pattern)
}

// patterns returns the regexes to decide with: the set LoadConfig compiled
// and kept, or — for a Config built without LoadConfig, as the tests do —
// the set its values compile to at this call. LoadConfig has already
// rejected an uncompilable regex, so the panic can only come from such a
// Config.
func (c *Config) patterns() *corruptionPatterns {
	if c.corruption != nil {
		return c.corruption
	}
	p, err := compilePatterns(c)
	if err != nil {
		panic(err)
	}
	return p
}

// extractHTTPStatusCode pulls the HTTP status code off err if it wraps an
// *awshttp.ResponseError (every S3 protocol error from the aws SDK does).
// Returns 0 when err carries no HTTP response (e.g. context.DeadlineExceeded,
// net.OpError) — the caller writes "N/A" in that case.
func extractHTTPStatusCode(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.Response.StatusCode
	}
	return 0
}

// extractS3Code pulls the S3 error Code string (e.g. "NoSuchKey",
// "InvalidRange") off err if it wraps a smithy.APIError. Returns "" for
// non-S3 errors (e.g. context timeout, net.OpError).
// Distinct from the HTTP status code — the S3 Code carries semantic info
// that HTTP status doesn't (e.g. 404 could be NoSuchKey or NoSuchBucket).
func extractS3Code(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

// extractRequestID pulls the x-amz-request-id value off err if it wraps an
// *awshttp.ResponseError. Returns "" for non-S3 errors (e.g. context timeout,
// net.OpError) — caller writes "N/A" in that case.
func extractRequestID(err error) string {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.Response.Header.Get("x-amz-request-id")
	}
	return ""
}

// isNormalETag reports whether etag is a normal (single-part) S3 ETag:
// exactly 32 lowercase hex characters. Anything else — uppercase hex,
// wrong length, a `-N` multipart suffix, empty — is treated as multipart
// (or at least "not a normal ETag") and skips the Range GET probe.
func isNormalETag(etag string) bool {
	if len(etag) != 32 {
		return false
	}
	for i := 0; i < 32; i++ {
		c := etag[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// Checker classifies a single VerifyTask: routes to corrupted/ok/failed
// outputs based on RangeGet probes (head/boundary/tail or whole-object
// fast-path) per buildProbes.
type Checker struct {
	worker S3API
	out    *Output
	stats  *Stats
	cfg    *Config
	// patterns are the corruption regexes this checker decides with: the
	// ones the config names, or the built-in defaults.
	patterns *corruptionPatterns
	// journal tracks scan progress for kill -9 resume (S3 listing only;
	// nil = off).
	journal *JournalTracker
}

func NewChecker(worker S3API, out *Output, stats *Stats, cfg *Config) *Checker {
	return &Checker{worker: worker, out: out, stats: stats, cfg: cfg, patterns: cfg.patterns()}
}

// SetJournal wires the progress tracker. Setter (not a constructor param)
// to keep existing test constructions untouched.
func (c *Checker) SetJournal(j *JournalTracker) {
	c.journal = j
}

// Handle routes task to verify. The empty-object shortcut stays here (RangeGet
// on an empty body returns 416 → would misclassify as check_failed /
// mp_check_failed). Listed-counter bumps (list_obj/list_mp) are NOT done here —
// the S3 lister bumps them in check mode before pushing the task. The
// file-input mode (-check-file) does not bump them either (no S3 LIST);
// its summary reports read instead of list_all.
//
// The returned nodeVerdict and error tell the worker's slow mode what this
// task's requests said about its node (runWorker): nodeFailed with the
// request error exactly when the node failed a request (no answer, or a 5xx)
// and that settled the task into check_failed.txt or mp_check_failed.txt;
// nodeAnswered — with a nil error — when the node answered (clean,
// corrupted, or a 4xx: the object is gone or the request was refused, the
// node is up, and the task is still written to its failure file);
// nodeUntested when the task was settled without a request at all — an
// empty object, or a multipart object without part offsets — which neither
// fails the node nor ends slow mode. Under HeadFirst the HEAD is answered
// first, so even the paths that send nothing more report nodeAnswered.
//
// HeadFirst (set by the file-input sources) HEADs the object to fill ETag/Size
// before probing — file input rows omit Size, and it is needed by
// buildProbesStatic to compute the tail probe (@Size-128). The first thing
// done with the HEAD is comparing its ETag with the row's (LineETag): the
// row was written for the object as it was during a previous run, and it may
// have been overwritten since.
//   - HEAD failure routes by the LINE's declared type (all we have):
//     regular → check_failed, multipart → mp_check_failed (offsets preserved
//     for the -check-file retry).
//   - another ETag than the row's: the object was rewritten since the row
//     was written. It is checked as what it is now, by the HEAD's ETag — a
//     regular object is probed, a multipart one has no offsets that belong
//     to it and is recorded unverified in mp.txt, never claimed clean — and
//     run.log gets a line. (A row whose type disagrees with the HEAD is
//     necessarily this case.)
//   - the row's ETag, but offsets that do not fit the object (one at or
//     beyond its size): the row's offsets are wrong, so they are not probed
//     at; the object is recorded unverified in mp.txt the same way, and
//     run.log gets a line. Offsets that are wrong but inside the object
//     cannot be told from right ones and are probed at as they stand.
func (c *Checker) Handle(task VerifyTask) (nodeVerdict, error) {
	if c.journal != nil {
		// Terminal AFTER the body pushed the result line into its output
		// channel: the deferred call runs after every write in Handle, so
		// the tracker only counts terminals whose lines are already queued
		// — the precondition of the checkpoint's snapshot-then-flush
		// ordering (see runJournalCheckpoints).
		defer c.journal.Terminal(task.JournalPrefix, task.PageSeq)
	}
	// headAnswered stays false in the scan (no request of the task's own
	// came before the paths below) and turns true once HeadFirst's HEAD is
	// answered: every later path then reports an answered node, even the
	// ones that send nothing more.
	headAnswered := false
	if task.HeadFirst {
		head, err := c.worker.HeadObject(context.Background(), task.Key)
		if err != nil {
			if task.IsMultipart {
				// The row carries the ETag of the input row: the HEAD that
				// would give the object's current one is what failed. Without
				// it the row would not be in the shape -check-file reads.
				c.out.WriteMpCheckFailed(task.OwnerID, task.Key, task.LineETag, task.Offsets)
				c.out.WriteMpCheckFailedLog(task.Key, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
				c.stats.IncrMpCheckFailed()
			} else {
				c.out.WriteCheckFailed(task.OwnerID, task.Key, task.LineETag)
				c.out.WriteCheckFailedLog(task.Key, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
				c.stats.IncrCheckFailed()
			}
			return verdictFromErr(err)
		}
		headAnswered = true
		task.ETag = head.ETag
		task.Size = head.Size
		// The row's offsets are part boundaries of the object the row was
		// written for. They are this object's only while the HEAD gives the
		// ETag the row carries. Another ETag means the object was rewritten
		// since: what it is, is what the HEAD says, and the offsets belong to
		// the earlier version. A multipart object is then recorded unverified
		// (mp.txt), like one whose row never had offsets.
		if head.ETag != task.LineETag {
			log.Printf("check-file: rewritten since its row was written, the row's offsets are not used: key=%q row_etag=%q head_etag=%q",
				task.Key, task.LineETag, head.ETag)
			task.IsMultipart = !isNormalETag(head.ETag)
			task.Offsets = nil
		} else if task.IsMultipart && head.Size > 0 && !offsetsFitSize(task.Offsets, head.Size) {
			// The ETag is the row's, so the offsets are meant for this
			// object — but they do not fit it: a part starts inside the
			// object, so an offset at or beyond its size is no boundary. A
			// hand-written row can carry one (the rows of mp.txt and
			// list_parse_failed.txt get their offsets by hand). Probing only
			// at the offsets that do fit would pass a corrupt object as
			// clean, so this row is not trusted either: recorded unverified
			// in mp.txt. Offsets that are wrong but inside the object cannot
			// be told from right ones.
			log.Printf("check-file: the row's offsets do not fit the object of %d bytes, they are not used: key=%q offsets=%v",
				head.Size, task.Key, task.Offsets)
			task.Offsets = nil
		}
	}
	// An empty object holds no bytes, so it cannot hold leftover upload
	// framing: clean, and probing it would only mislead — a range read on an
	// empty body is answered with 416, which reads as a failure that no retry
	// clears. A multipart object without offsets is never probed; verify()
	// records it unverified, so it stays on that path.
	if task.Size == 0 && (!task.IsMultipart || len(task.Offsets) > 0) {
		if task.IsMultipart {
			c.out.WriteMultipartOk(task.OwnerID, task.Key, task.ETag, task.Offsets)
			c.stats.IncrOkMp()
		} else {
			c.out.WriteSuccess(task.OwnerID, task.Key, task.ETag) // Output gates it on the success-log switch
			c.stats.IncrOkObjects()
		}
		return noRequestVerdict(headAnswered), nil
	}
	return c.verify(task, headAnswered)
}

// noRequestVerdict maps a path that settled the task without any request of
// its own onto the slow-mode verdict: nodeUntested in the scan (an empty
// object, or a multipart object without part offsets — nothing was asked of
// the node, so the streak and slow mode stay as they were), nodeAnswered
// under HeadFirst (this task's HEAD was answered, which already said the
// node is up).
func noRequestVerdict(headAnswered bool) nodeVerdict {
	if headAnswered {
		return nodeAnswered
	}
	return nodeUntested
}

// offsetsFitSize says whether every part offset lies inside an object of
// size bytes: a part is at least one byte long, so each offset is below the
// size. Call it for a non-empty object only. An empty one has the single
// offset 0, and Handle records it as clean without probing.
func offsetsFitSize(offs []int64, size int64) bool {
	for _, off := range offs {
		if off >= size {
			return false
		}
	}
	return true
}

// verify routes task to probe-and-route. Multipart + nil Offsets means there
// are no part boundaries to probe at; where the object is recorded depends on
// what the run opens. List+check in offset mode opens list_parse_failed.txt
// (the ETag should have carried offsets but did not parse) and routes there.
// Otherwise it goes to mp.txt unverified, without claiming ok_mp: off
// mode, and every mode under -check-file (HEAD never carries offsets).
// With offsets, buildProbes produces the probe plan
// for this object's shape (small-object fast-path / head+tail / head+
// boundary+tail) and probeAndRoute runs each probe; first settled
// (corrupted or failed) wins. All probes clean → ok_object / ok_mp.
//
// It returns, with the nodeVerdict, what this task's requests said about the
// worker's node (see Handle): nodeFailed with the request error exactly when
// the node failed a request (no answer, or a 5xx) and a part/whole-object
// probe error routed the task to check_failed.txt or mp_check_failed.txt;
// nodeAnswered when the node answered (clean, corrupted, or a 4xx);
// nodeUntested when the object was
// recorded unverified with no request at all (multipart without offsets).
func (c *Checker) verify(task VerifyTask, headAnswered bool) (nodeVerdict, error) {
	if task.IsMultipart && len(task.Offsets) == 0 {
		if c.out.listParseFailedEnabled {
			c.out.WriteListParseFailedLog(task.Key, task.OwnerID, task.Size, task.ETag)
			c.out.WriteListParseFailed(task.Key, task.ETag)
			c.stats.IncrListParseFailed()
		} else {
			c.out.WriteMultipartAll(task.OwnerID, task.Key, task.ETag)
		}
		return noRequestVerdict(headAnswered), nil
	}
	result, err := runProbes(context.Background(), c.worker, task, c.cfg.WholeObjectProbeThreshold, c.patterns)
	switch result {
	case probeCorrupted:
		if task.IsMultipart {
			c.out.WriteCorruptedMultipart(task.OwnerID, task.Key, task.ETag, task.Offsets)
			c.stats.IncrCorruptedMp()
		} else {
			c.out.WriteCorrupted(task.OwnerID, task.Key, task.ETag)
			c.stats.IncrCorruptedObjects()
		}
		return nodeAnswered, nil
	case probeFailed:
		if task.IsMultipart {
			c.out.WriteMpCheckFailed(task.OwnerID, task.Key, task.ETag, task.Offsets)
			c.out.WriteMpCheckFailedLog(task.Key, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
			c.stats.IncrMpCheckFailed()
		} else {
			c.out.WriteCheckFailed(task.OwnerID, task.Key, task.ETag)
			c.out.WriteCheckFailedLog(task.Key, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
			c.stats.IncrCheckFailed()
		}
		return verdictFromErr(err)
	}
	// probeClean: the success lines are gated by Output, not here: bucket
	// mode honours is_success_log / is_multipart_success_log, -check-file
	// always records them.
	if task.IsMultipart {
		c.out.WriteMultipartOk(task.OwnerID, task.Key, task.ETag, task.Offsets)
		c.stats.IncrOkMp()
	} else {
		c.out.WriteSuccess(task.OwnerID, task.Key, task.ETag)
		c.stats.IncrOkObjects()
	}
	return nodeAnswered, nil
}

// probeResult is the outcome of running a VerifyTask's probe matrix.
type probeResult int

const (
	// probeClean: every probe succeeded and none matched a corruption regex.
	probeClean probeResult = iota
	// probeCorrupted: at least one probe matched a corruption regex.
	probeCorrupted
	// probeFailed: a RangeGet returned an error before any probe matched.
	// err is the RangeGet error; the caller routes to check_failed /
	// mp_check_failed.
	probeFailed
)

// runProbes runs the probe matrix and returns the first non-clean result:
// all clean → probeClean; any RangeGet error → probeFailed (no further
// probes); an object settled as corrupted → probeCorrupted.
//
// Single PUT follows probeSinglePut. Multipart matches the chunk-signature
// pattern only, at each part head (matchFunc).
//
// Shared by list-check and the file-input check mode (-check-file). Backup
// mode does not probe. threshold is WholeObjectProbeThreshold from cfg; pat
// are the regexes the run decides with.
func runProbes(ctx context.Context, worker S3API, task VerifyTask, threshold int, pat *corruptionPatterns) (probeResult, error) {
	probes := buildProbesStatic(task, threshold)
	if !task.IsMultipart {
		return probeSinglePut(ctx, worker, task, probes, pat)
	}
	match := matchFunc(task, probes, pat)
	for _, p := range probes {
		body, err := worker.RangeGetAt(ctx, task.Key, p.start, p.length)
		if err != nil {
			return probeFailed, err
		}
		if match(body) {
			return probeCorrupted, nil
		}
	}
	return probeClean, nil
}

// probeSinglePut decides a single-PUT object. It is corrupted when a
// chunk-signature header opens it (signed streaming), or when it opens with
// a chunk-size line and ends with the trailer marker (unsigned trailer, see
// chunkSizeLineRe).
//
// probes is either one read of the whole object, or head@0 followed by a
// tail probe. The first read settles everything but a trailer still out of
// its reach, so the tail probe is only sent when the head opens with a
// chunk-size line and holds no marker itself.
func probeSinglePut(ctx context.Context, worker S3API, task VerifyTask, probes []probeSpec, pat *corruptionPatterns) (probeResult, error) {
	head, err := worker.RangeGetAt(ctx, task.Key, probes[0].start, probes[0].length)
	if err != nil {
		return probeFailed, err
	}
	switch {
	case pat.chunkSigRe.Match(head):
		return probeCorrupted, nil
	case !pat.chunkSizeLineRe.Match(head):
		return probeClean, nil
	case pat.trailerRe.Match(head):
		return probeCorrupted, nil
	case len(probes) == 1:
		return probeClean, nil
	}
	tail, err := worker.RangeGetAt(ctx, task.Key, probes[1].start, probes[1].length)
	if err != nil {
		return probeFailed, err
	}
	if pat.trailerRe.Match(tail) {
		return probeCorrupted, nil
	}
	return probeClean, nil
}

// matchFunc returns the corruption-match function for the probes planned
// for a multipart task: chunkSigRe only, as multipart parts can't be trailer
// uploads on private storage. chunkSigRe is anchored, so the header must be
// the first byte of a part; this is what points the anchor at each part:
//
//   - one probe per part: every probe starts at its own part head, so the
//     header is at byte 0.
//   - the one-read plan: all part heads are inside the single body, each at
//     its offset.
func matchFunc(task VerifyTask, probes []probeSpec, pat *corruptionPatterns) func([]byte) bool {
	if len(probes) > 1 {
		return pat.chunkSigRe.Match
	}
	return func(body []byte) bool {
		for _, off := range task.Offsets {
			if off < int64(len(body)) && pat.chunkSigRe.Match(body[off:]) {
				return true
			}
		}
		return false
	}
}

// probeSpec is one RangeGet probe in a VerifyTask's plan.
type probeSpec struct {
	start  int64
	length int64
}

// chunkHeadWindow is the read size of a probe that looks for a
// chunk-signature header: the head of a single-PUT object and the head of
// every multipart part (bytes). The read has to hold the whole header, which
// only ends at its CRLF: a SigV4 header is 88 bytes, a SigV4a one — the AWS
// SDK for .NET pads the signature to 144 characters — is 168, or 173 with a
// 10-digit chunk size. A 128-byte read cut a SigV4a header before its end,
// and the object read clean.
const chunkHeadWindow int64 = 256

// trailerWindow is the read size of the tail probe, which looks for the
// unsigned-trailer marker (bytes). The marker is 76 bytes at most for the
// checksum algorithms the AWS user guide lists, sha256 being the longest.
const trailerWindow int64 = 128

// buildProbes returns the probe plan for task:
//   - 0 < Size <= WholeObjectProbeThreshold → single RangeGetAt(0, thr)
//     (Size==0 never reaches here — Handle short-circuits.)
//   - single PUT, Size > threshold → head@0, then tail@Size-W (probeSinglePut
//     skips the tail when the head does not open with a chunk-size line).
//   - multipart N parts, Size > threshold → one probe per part offset,
//     each reads [off_i, off_i+W). Multipart runs chunkSigRe only, which
//     matches ;chunk-signature= at chunk HEADS, so each part's head is
//     covered by its own probe. No tail probe (heads-only matching).
//
// Probes clamp length to Size when the object is smaller than the window.
func (c *Checker) buildProbes(task VerifyTask) []probeSpec {
	return buildProbesStatic(task, c.cfg.WholeObjectProbeThreshold)
}

// buildProbesStatic is the package-level probe planner shared by list-check
// and the file-input check mode (-check-file). threshold is
// WholeObjectProbeThreshold (0 disables the small-object fast-path).
func buildProbesStatic(task VerifyTask, threshold int) []probeSpec {
	thr := int64(threshold)
	if task.Size > 0 && thr > 0 && task.Size <= thr {
		return []probeSpec{{0, thr}}
	}
	if !task.IsMultipart {
		return headTail(task.Size)
	}
	// Multipart: one probe per part offset, each reading [off, off+W).
	// chunkSigRe matches chunk heads, so each part's head is covered by its
	// own probe — no part depends on another's probe, and no tail probe.
	offs := task.Offsets
	out := make([]probeSpec, 0, len(offs))
	for _, off := range offs {
		e := off + chunkHeadWindow
		if task.Size > 0 && e > task.Size {
			e = task.Size
		}
		if e > off {
			out = append(out, probeSpec{off, e - off})
		}
	}
	return out
}

// headTail returns the head and tail probes for a single-PUT object: the
// head is read for a chunk-signature header, the tail for the trailer
// marker, so the two reads are not the same size.
func headTail(size int64) []probeSpec {
	return []probeSpec{{0, chunkHeadWindow}, tailProbe(size, trailerWindow)}
}

// tailProbe returns the tail probe spec. Used only by headTail (single-PUT);
// multipart has no tail probe.
func tailProbe(size, probe int64) probeSpec {
	tailStart := size - probe
	if tailStart < 0 {
		tailStart = 0
	}
	tailLen := probe
	if size < probe {
		tailLen = size
	}
	return probeSpec{tailStart, tailLen}
}
