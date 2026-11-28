package main

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
)

// Lister enumerates S3 objects under a set of prefixes. It supports two
// modes selected by cfg.ListType:
//
//   - Mode 1 (flat): each queued prefix is listed without a delimiter, so
//     every object key under it is returned in full (BFS collapses to a
//     single level — sub-prefixes are NOT enqueued because delim()=false
//     means the S3 ListPage returns no CommonPrefixes).
//   - Mode 2 (BFS): each queued prefix is listed WITH a delimiter, so
//     immediate object keys are returned and sub-prefixes are enqueued for
//     later processing by any worker.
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
	// journal tracks scan progress for kill -9 resume (Mode 2 S3 listing
	// only; nil = off, every bookkeeping call is guarded by a nil check).
	journal *JournalTracker
	// listedPages holds the pages the killed run had listed without finishing
	// their objects, keyed by prefix, start token and end token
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

// journalPageID tells pages apart: the prefix a page belongs to, the token
// the listing request that returned it started from, and the token it
// returned. It is the same page only when all three are the same.
type journalPageID struct{ prefix, start, next string }

// AddListedPage records a page the killed run had listed without finishing
// its objects: requested from start, it returned next ("" for a last page).
// When this round lists that page again — the same prefix, and the page it
// gets from start also returns next — processPrefix leaves its sub-prefixes
// out of the queue: they are rows of the same snapshot and were queued from
// it. A page with another end token is queued like any other, see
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

// SeedWithToken pushes a starting prefix with an initial continuation token
// (the cursor to resume listing from — i.e. the `next` returned by the last
// successful page of a prior run). Two callers: -resume-list, where
// list_failed.txt carries (prefix, token) pairs and re-listing from the
// token skips pages that previously succeeded; and the cursor rows of a
// snapshot on -resume-journal (seedFromJournal), which name the first page
// of the directory that is not complete. The queue carries them as a
// combined value "prefix\x00token" — NUL is safe because S3 keys/prefixes
// cannot contain NUL (S3 keys are arbitrary UTF-8 bytes but not NUL). Run
// splits the queue value back into prefix+token (splitQueueItem).
func (l *Lister) SeedWithToken(prefix, token string) {
	l.inflight.Add(1)
	l.queue.Push(prefix + "\x00" + token)
}

// Run is the worker loop. It pops prefixes off the queue and lists them
// until inflight drops to zero. The worker that drives inflight to zero
// closes the queue, which unblocks any workers waiting in Queue.Pop. Each
// popped prefix is handed to the journal before the queue lock is released
// (see onStart).
//
// onObject is invoked after each object is processed (sent to objCh in
// check mode, classified locally in list-only mode). It is used by main to
// drive per-worker progress printing. Pass nil to disable.
func (l *Lister) Run(wg *sync.WaitGroup, objCh chan<- VerifyTask, workerIdx int, s3 S3API, onObject func()) {
	defer wg.Done()
	_ = workerIdx
	for {
		item, ok := l.queue.Pop(l.onStart)
		if !ok {
			return
		}
		prefix, initialToken := splitQueueItem(item)
		l.processPrefix(prefix, initialToken, objCh, s3, onObject)
		// Every prefix that is popped accounts for one Add(-1). Seed and the
		// Mode-2 sub-prefix enqueue path do the matching Add(+1).
		if l.inflight.Add(-1) == 0 {
			l.queue.Close()
			return
		}
	}
}

// splitQueueItem splits a queue value into the prefix and the continuation
// token listing it starts from ("" = from the top). Queue values are
// "prefix" (a plain Seed, or a sub-prefix found by a page) or
// "prefix\x00token" (SeedWithToken). NUL cannot appear in S3 keys, so the
// split is unambiguous.
func splitQueueItem(item string) (prefix, token string) {
	prefix, token, _ = strings.Cut(item, "\x00")
	return prefix, token
}

// onStart is the Queue.Pop callback: it registers a prefix with the journal
// at the moment a worker takes it out of the queue, with the token listing
// starts from. The callback runs under the queue lock, after the item has
// left the queue, so a prefix is never out of the queue and not yet in the
// journal tracker at the same time: a snapshot taken in that gap would lose
// the prefix and everything under it. It runs with the queue lock held, so
// it must not touch the queue.
func (l *Lister) onStart(item string) {
	if l.journal == nil {
		return
	}
	prefix, token := splitQueueItem(item)
	l.journal.StartPrefix(prefix, token)
}

// recordListFailure writes one prefix failure (with the resume cursor of the
// page that did not complete) to list_failed.txt + list_failed.log.
func (l *Lister) recordListFailure(prefix, token string, err error) {
	l.out.WriteListFailed(prefix, token)
	l.out.WriteListFailedLog(prefix, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
	l.stats.IncrListFailed()
}

// processPrefix lists all pages under prefix, sending objects to objCh
// (when IsCheck) or classifying them locally (when list-only). In Mode 2
// (delim=true) it also enqueues discovered sub-prefixes, bumping inflight
// for each so they are accounted for in the termination counter.
//
// Counting rule: the lister bumps listed counters (IncrListedMp /
// IncrListedObject) exactly once per S3-listed object in both modes —
// in check mode the bump happens before pushing the VerifyTask to objCh
// (moved from Checker.Handle in Task 2), in list-only mode the bump is
// the only effect since no check is performed.
//
// Failure recording: the continuationToken recorded is always the cursor of
// the page that did NOT complete — the `next` of the last successful page
// (empty when the first page failed) — so a -resume-list round skips the
// pages that already succeeded.
func (l *Lister) processPrefix(prefix, initialToken string, objCh chan<- VerifyTask, s3 S3API, onObject func()) {
	continuationToken := initialToken
	for {
		objs, prefixes, next, err := s3.ListPage(context.Background(), prefix, "", continuationToken, l.delim(), int(l.cfg.MaxKeys))
		if err != nil {
			l.recordListFailure(prefix, continuationToken, err)
			return
		}
		checkShortResponse(l.out, prefix, continuationToken, len(objs)+len(prefixes), next != "", l.cfg.MaxKeys)
		// The killed run listed this page — this prefix, requested from this
		// token — and never got its objects checked, so this round lists it
		// again. Its sub-prefixes were queued before the killed run registered
		// the page; they are rows of the same snapshot and have been in the
		// queue since seeding. Queueing them again would list each one twice in
		// this round, everything under it included.
		//
		// That holds only for the page the killed run got, so the page has to
		// end where that one ended: the token it returned is compared too.
		// The killed run listed no further, and the snapshot holds
		// sub-prefixes only of what was listed. A page with the same start but
		// a later end — a larger max_keys, deletions since, the paging bug
		// coming and going — reaches into what was the next page then, which
		// the killed run may not have listed: those sub-prefixes are in
		// neither the queue nor the table, and skipping them would lose whole
		// subtrees. A different end token queues everything on the page,
		// which repeats at most.
		//
		// The page is registered and its objects pushed all the same, so
		// this round's snapshot carries the same listed row and a second kill
		// skips them again.
		_, listed := l.listedPages[journalPageID{prefix, continuationToken, next}]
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
		//     have reported, so the resume token never crosses a page whose
		//     results may not be on disk yet.
		//  3. Only then are the objects pushed.
		if l.cfg.ListType == 2 && !listed {
			for _, p := range prefixes {
				l.inflight.Add(1)
				l.queue.Push(p)
			}
		}
		var pageSeq int32 = -1
		if l.journal != nil {
			// continuationToken is still the token this page was requested
			// from (it becomes next only at the end of the iteration): the
			// page's own start, which the listed row carries.
			pageSeq = l.journal.RegisterPage(prefix, continuationToken, len(objs), next)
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
			if onObject != nil {
				onObject()
			}
		}
		if next == "" {
			if l.journal != nil {
				l.journal.MarkPaginationDone(prefix)
			}
			return
		}
		continuationToken = next
	}
}

// delim reports whether ListPage should be called with the "/" delimiter.
// Mode 1 (flat): false — every key under the prefix is returned in full.
// Mode 2 (BFS): true — CommonPrefixes are returned and enqueued.
func (l *Lister) delim() bool {
	return l.cfg.ListType == 2
}

// checkShortResponse warns when a truncated page returned fewer entries
// (objects + common prefixes) than the requested max_keys — a contradictory
// state that usually precedes a server pagination quirk. maxKeys <= 0
// (config constructed without LoadConfig, e.g. tests) disables the check:
// without knowing the requested page size, "fewer than requested" is
// undecidable. Shared by the lister, the walker, and Mode 1's root loop —
// every ListPage call site.
func checkShortResponse(out *Output, prefix, token string, entries int, truncated bool, maxKeys int32) {
	if maxKeys <= 0 || !truncated || entries >= int(maxKeys) {
		return
	}
	out.WriteShortResponseWarning(prefix, token, entries, int(maxKeys))
}
