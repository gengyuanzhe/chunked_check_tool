package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
)

// Lister enumerates S3 objects under a set of prefixes, breadth-first: each
// queued prefix is listed WITH the "/" delimiter, so the immediate object
// keys are returned and the sub-prefixes are enqueued for later processing
// by any worker.
//
// Termination: inflight counts prefixes that have been pushed onto the
// queue but not yet fully processed (Seed/Add in processPrefix balance the
// Add(-1) in Run). When a worker's Add(-1) returns 0, every prefix has
// been drained — that worker closes the queue so blocked Pop calls in
// list_sub workers return (ok=false) and they exit too.
//
// Controller ruling (deviates from the original brief): s3 is NOT a field.
// inflight must be shared across all workers — if each worker owned its
// own Lister (as Task 10's main.go does), per-instance counters would break
// BFS termination. Run and processPrefix therefore take s3 as a parameter.
type Lister struct {
	queue    *Queue
	out      *Output
	stats    *Stats
	cfg      *Config
	inflight atomic.Int64
	// journal tracks scan progress for kill -9 resume (S3 listing only;
	// nil = off, every bookkeeping call is guarded by a nil check).
	journal *JournalTracker
	// nodes is the shared per-node slow-worker table each list worker's
	// slow mode records into; nil = record nothing (no SetNodeStatus call,
	// see slowMode).
	nodes *nodeStatus
	// listedPages holds the pages the killed run had listed without finishing
	// their objects, keyed by prefix, start marker and end marker
	// (-resume-journal only; nil otherwise — a lookup in a nil map finds
	// nothing, so an ordinary scan pays nothing for it). See AddListedPage.
	listedPages map[journalPageID]struct{}
}

func NewLister(queue *Queue, out *Output, stats *Stats, cfg *Config) *Lister {
	return &Lister{queue: queue, out: out, stats: stats, cfg: cfg}
}

// SetJournal wires the progress tracker. Setter (not a constructor param)
// to keep the dozens of existing test constructions untouched.
func (l *Lister) SetJournal(j *JournalTracker) {
	l.journal = j
}

// SetNodeStatus wires the shared per-node slow-worker table the workers'
// slow modes record into. Setter (not a constructor param) to keep the
// dozens of existing test constructions untouched; call it before the
// list workers start.
func (l *Lister) SetNodeStatus(nodes *nodeStatus) {
	l.nodes = nodes
}

// journalPageID tells pages apart: the prefix a page belongs to, the marker
// the listing request that returned it started from, and the marker it
// returned. It is the same page only when all three are the same.
type journalPageID struct{ prefix, start, next string }

// AddListedPage records a page the killed run had listed without finishing
// its objects: requested from start, it returned next ("" for a last page).
// When this round lists that page again — the same prefix, and the page it
// gets from start also returns next — processPrefix leaves its sub-prefixes
// out of the queue: they are rows of the same snapshot and were queued from
// it. A page with another end marker is queued like any other, see
// processPrefix. Call it while seeding, before the list workers start.
func (l *Lister) AddListedPage(prefix, start, next string) {
	if l.listedPages == nil {
		l.listedPages = make(map[journalPageID]struct{})
	}
	l.listedPages[journalPageID{prefix, start, next}] = struct{}{}
}

// Seed pushes a starting prefix and bumps inflight so the first worker does
// not observe inflight==0 (and spuriously close the queue) before the
// prefix has been processed.
func (l *Lister) Seed(prefix string) {
	l.inflight.Add(1)
	l.queue.Push(prefix)
}

// SeedWithMarker pushes a starting prefix with an initial marker
// (the cursor to resume listing from — i.e. the `next` returned by the last
// successful page of a prior run). Two callers: -resume-list, where
// list_failed.txt carries (prefix, marker) pairs and re-listing from the
// marker skips pages that previously succeeded; and the cursor rows of a
// snapshot on -resume-journal (seedFromJournal), which name the first page
// of the directory that is not complete. The queue carries them as a
// combined value "prefix\x00marker" — NUL is safe because S3 keys/prefixes
// cannot contain NUL (S3 keys are arbitrary UTF-8 bytes but not NUL). Run
// splits the queue value back into prefix+marker (splitQueueItem).
func (l *Lister) SeedWithMarker(prefix, marker string) {
	l.inflight.Add(1)
	l.queue.Push(prefix + "\x00" + marker)
}

// Run is the worker loop. It pops prefixes off the queue and lists them
// until inflight drops to zero. The worker that drives inflight to zero
// closes the queue, which unblocks any workers waiting in Queue.Pop. Each
// popped prefix is handed to the journal before the queue lock is released
// (see onStart).
//
// The worker owns a slow mode: a run of failed LISTs makes it wait the
// interval before each next prefix instead of hammering its node at full
// speed (see slowMode; a Config without a failure threshold gets none, so
// tests that build one directly keep their behaviour).
//
// act, when not nil, is the progress line's activity table: worker workerIdx
// is marked busy from the moment it takes a directory until that directory
// is done, which tells a lister holding work apart from one waiting on the
// queue.
func (l *Lister) Run(wg *sync.WaitGroup, objCh chan<- VerifyTask, workerIdx int, s3 S3API, act *workerPool) {
	defer wg.Done()
	slow := newSlowMode(l.cfg, l.nodes, workerIdx, fmt.Sprintf("list-%d", workerIdx))
	for {
		// The wait comes before the pop: it paces the worker between
		// prefixes instead of holding one it has already taken.
		slow.wait()
		item, ok := l.queue.Pop(l.onStart)
		if !ok {
			return
		}
		prefix, initialMarker := splitQueueItem(item)
		if act != nil {
			act.begin(workerIdx)
		}
		err := l.processPrefix(prefix, initialMarker, objCh, s3)
		if act != nil {
			act.end(workerIdx)
		}
		if err != nil {
			slow.failed(err)
		} else {
			slow.succeeded()
		}
		// Every prefix that is popped accounts for one Add(-1). Seed and the
		// Mode-2 sub-prefix enqueue path do the matching Add(+1).
		if l.inflight.Add(-1) == 0 {
			l.queue.Close()
			return
		}
	}
}

// splitQueueItem splits a queue value into the prefix and the marker
// listing it starts from ("" = from the top). Queue values are
// "prefix" (a plain Seed, or a sub-prefix found by a page) or
// "prefix\x00marker" (SeedWithMarker). NUL cannot appear in S3 keys, so the
// split is unambiguous.
func splitQueueItem(item string) (prefix, marker string) {
	prefix, marker, _ = strings.Cut(item, "\x00")
	return prefix, marker
}

// onStart is the Queue.Pop callback: it registers a prefix with the journal
// at the moment a worker takes it out of the queue, with the marker listing
// starts from. The callback runs under the queue lock, after the item has
// left the queue, so a prefix is never out of the queue and not yet in the
// journal tracker at the same time: a snapshot taken in that gap would lose
// the prefix and everything under it. It runs with the queue lock held, so
// it must not touch the queue.
func (l *Lister) onStart(item string) {
	if l.journal == nil {
		return
	}
	prefix, marker := splitQueueItem(item)
	l.journal.StartPrefix(prefix, marker)
}

// recordListFailure writes one prefix failure (with the resume cursor of the
// page that did not complete) to list_failed.txt + list_failed.log.
func (l *Lister) recordListFailure(prefix, marker string, err error) {
	l.out.WriteListFailed(prefix, marker)
	l.out.WriteListFailedLog(prefix, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
	l.stats.IncrListFailed()
}

// processPrefix lists all pages under prefix, sending objects to objCh
// (when IsCheck) or classifying them locally (when list-only). It also
// enqueues discovered sub-prefixes, bumping inflight for each so they are
// accounted for in the termination counter.
//
// Counting rule: the lister bumps listed counters (IncrListedMp /
// IncrListedObject) exactly once per S3-listed object —
// in check mode the bump happens before pushing the VerifyTask to objCh
// (moved from Checker.Handle in Task 2), in list-only mode the bump is
// the only effect since no check is performed.
//
// Failure recording: the marker recorded is always the cursor of
// the page that did NOT complete — the `next` of the last successful page
// (empty when the first page failed) — so a -resume-list round skips the
// pages that already succeeded.
//
// The returned error is the one that counts toward the worker's slow mode:
// the LIST error of the page that did not complete, filtered by slowModeErr
// (a 4xx is the node refusing the request, not a failing node, and settles as nil).
// Every other ending — a prefix listed to its last page — returns nil.
func (l *Lister) processPrefix(prefix, initialMarker string, objCh chan<- VerifyTask, s3 S3API) error {
	marker := initialMarker
	for {
		objs, prefixes, next, err := s3.ListPage(context.Background(), prefix, marker, true, int(l.cfg.MaxKeys))
		if err != nil {
			l.recordListFailure(prefix, marker, err)
			return slowModeErr(err)
		}
		checkShortResponse(l.out, prefix, marker, len(objs)+len(prefixes), next != "", l.cfg.MaxKeys)
		// The killed run listed this page — this prefix, requested from this
		// marker — and never got its objects checked, so this round lists it
		// again. Its sub-prefixes were queued before the killed run registered
		// the page; they are rows of the same snapshot and have been in the
		// queue since seeding. Queueing them again would list each one twice in
		// this round, everything under it included.
		//
		// That holds only for the page the killed run got, so the page has to
		// end where that one ended: the marker it returned is compared too.
		// The killed run listed no further, and the snapshot holds
		// sub-prefixes only of what was listed. A page with the same start but
		// a later end — a larger max_keys, deletions since, the paging bug
		// coming and going — reaches into what was the next page then, which
		// the killed run may not have listed: those sub-prefixes are in
		// neither the queue nor the table, and skipping them would lose whole
		// subtrees. A different end marker queues everything on the page,
		// which repeats at most.
		//
		// The page is registered and its objects pushed all the same, so
		// this round's snapshot carries the same listed row and a second kill
		// skips them again.
		_, listed := l.listedPages[journalPageID{prefix, marker, next}]
		// From here on the order matters to the journal snapshot (the queue
		// plus the progress table, read together under the queue lock):
		//
		//  1. Sub-prefixes are queued BEFORE the page is registered (those of
		//     a listed page are in the queue already, see above). A page
		//     with no objects is complete the moment it is registered, so
		//     queueing them after the objects was not enough: a snapshot
		//     taken in between would record the page as listed while its
		//     sub-prefixes were in neither the queue nor the table, and
		//     resume would skip the subtree. Queueing first makes it an
		//     ordering of the code: whenever the table shows the page, the
		//     queue holds its sub-prefixes. Each Add happens before its Push
		//     so a racing worker cannot observe inflight==0 between the two.
		//  2. The page is registered with its FULL object count, BEFORE any
		//     object of the page can reach a terminal state (the first objCh
		//     send): the page counts as complete only once all of its objects
		//     have reported, so the resume marker never crosses a page whose
		//     results may not be on disk yet.
		//  3. Only then are the objects pushed.
		if !listed {
			for _, p := range prefixes {
				l.inflight.Add(1)
				l.queue.Push(p)
			}
		}
		var pageSeq int32 = -1
		if l.journal != nil {
			// marker is still the one this page was requested
			// from (it becomes next only at the end of the iteration): the
			// page's own start, which the listed row carries.
			pageSeq = l.journal.RegisterPage(prefix, marker, len(objs), next)
		}
		for _, o := range objs {
			if l.cfg.IsCheck {
				// Check mode: lister bumps listed counters (moved from Checker.Handle).
				// file-input sources do not go through this path, so their summary
				// shows list_all: 0 — see fileSource.
				task := resolveOffsets(o, l.cfg)
				if l.journal != nil {
					task.JournalPrefix = prefix
					task.PageSeq = pageSeq
				}
				if task.IsMultipart {
					l.stats.IncrListedMp()
				} else {
					l.stats.IncrListedObject()
				}
				objCh <- task
			} else {
				// list-only mode: classify via ETag directly so no per-object
				// []int64 offset slice is allocated (resolveOffsets would
				// allocate ceil(Size/seg) entries that are immediately discarded
				// in list-only mode — only IsMultipart is read here).
				if !isNormalETag(o.ETag) {
					l.stats.IncrListedMp()
				} else {
					l.stats.IncrListedObject()
				}
				if l.journal != nil {
					// No checker in list-only mode: the classification IS
					// the terminal event.
					l.journal.Terminal(prefix, pageSeq)
				}
			}
		}
		if next == "" {
			if l.journal != nil {
				l.journal.MarkPaginationDone(prefix)
			}
			return nil
		}
		marker = next
	}
}

// checkShortResponse warns when a truncated page returned fewer entries
// (objects + common prefixes) than the requested max_keys — a contradictory
// state that usually precedes a server pagination quirk. maxKeys <= 0
// (config constructed without LoadConfig, e.g. tests) disables the check:
// without knowing the requested page size, "fewer than requested" is
// undecidable. Called at the lister's ListPage call site.
func checkShortResponse(out *Output, prefix, marker string, entries int, truncated bool, maxKeys int32) {
	if maxKeys <= 0 || !truncated || entries >= int(maxKeys) {
		return
	}
	out.WriteShortResponseWarning(prefix, marker, entries, int(maxKeys))
}
