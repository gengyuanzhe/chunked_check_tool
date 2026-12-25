// backup.go
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

// BackupChecker processes one BackupTask: HEAD the object, validate the
// input line's type against the HEAD ETag, then relay the object into the
// configured backup bucket (download → re-upload) and verify the
// destination ETag against the source.
//
// No corruption probing happens here: the input list is the output of a
// check run (corrupted_objects.txt / corrupted_mp.txt, possibly unioned
// across runs) — whether an object is corrupt was decided there, and this
// mode's job is only to preserve the bytes.
//
// The three result .txt files (backup_ok / backup_failed / mismatch) all
// carry the task's raw input line verbatim (bkt\x1fkey\x1f<etag> or
// bkt\x1fkey\x1f<etag>\x1foffsets...) — the outputs stay shape-compatible with the
// input, so backup_failed.txt can be fed straight back into -backup-file
// for a retry (it carries the offsets), and mismatch.txt into -check-file
// (the object changed since the check run — re-check its current state).
// The .log files stay structured with the bare key.
//
// Routing:
//   - HEAD fails                         → backup_failed (stage=head)
//   - HEAD ETag != the row's ETag        → mismatch (raw line), no relay
//   - reading the tags fails             → backup_failed (stage=tags)
//   - reading the access permissions
//     fails, or the answer is empty      → backup_failed (stage=acl)
//   - relay error                        → backup_failed (stage=upload)
//   - dst ETag != src ETag               → backup_failed (stage=etag);
//     the bad copy stays in the backup
//     bucket as evidence
//   - writing the access permissions
//     onto the copy fails                → backup_failed (stage=acl_write)
//   - the read-back of the copy differs
//     from what was uploaded, or a read
//     of the copy fails (verify_backup_
//     metadata)                         → backup_failed (stage=verify)
//
// Handle returns, with the nodeVerdict, what this task's requests said about
// the worker's node (runWorker): nodeFailed with the request error only when
// the HEAD, the tags, the access permissions, the relay, the permission
// write or a read of the copy failed because of the node (no answer, or a 5xx); nodeAnswered — with a
// nil error — for everything else: a 4xx (the object is gone or the request was refused: the node
// answered, and the row still lands in backup_failed.txt), a rewritten object
// (mismatch), a failed ETag verification (the requests succeeded; the copy
// is bad), an empty access-permissions answer (not a request error at all),
// a copy that does not carry what was uploaded
// and a passed backup. A backup task always opens with a HEAD, so
// there is no nodeUntested here.
type BackupChecker struct {
	worker S3API
	// backupS3 is bound to the backup bucket: it reads the copy back.
	backupS3 S3API
	out      *Output
	stats    *Stats
	cfg      *Config
}

func NewBackupChecker(worker, backup S3API, out *Output, stats *Stats, cfg *Config) *BackupChecker {
	return &BackupChecker{worker: worker, backupS3: backup, out: out, stats: stats, cfg: cfg}
}

func (c *BackupChecker) Handle(task BackupTask) (nodeVerdict, error) {
	head, err := c.worker.HeadObject(context.Background(), task.Key)
	if err != nil {
		return c.fail(task, "head", err)
	}
	if head.ETag != task.ETag {
		// The row names, by its ETag, the object the check judged corrupt.
		// Another ETag from the HEAD means the object was rewritten since the
		// row was written: what is there now is not that object, and relaying
		// it would put something else into the backup bucket under the corrupt
		// object's name. Its type is the HEAD's, not the row's.
		c.out.WriteMismatch(task.RawLine)
		c.out.WriteMismatchLog(task.Key, task.IsMultipart, task.ETag, head.ETag, head.Size)
		c.stats.IncrBackupMismatch()
		return nodeAnswered, nil
	}
	return c.backup(task, head)
}

// backup reads what the backup object must carry besides the bytes — the
// tags (only when the HEAD answer counted any) and the access permissions —
// relays the object with the content headers and the tags, verifies the
// destination ETag and then writes the access permissions onto the copy. The
// ETag comparison is meaningful because multipart relays re-upload parts
// split exactly at the input line's original offsets: a byte-faithful relay
// then reproduces the source's md5-of-part-md5s-N ETag (regular objects:
// plain MD5).
func (c *BackupChecker) backup(task BackupTask, head ObjectHead) (nodeVerdict, error) {
	ctx := context.Background()
	var tags []Tag
	if head.TagCount != nil {
		var err error
		if tags, err = c.worker.GetObjectTagging(ctx, task.Key); err != nil {
			return c.fail(task, "tags", err)
		}
	}
	acl, aclPolicy, err := c.worker.GetObjectACL(ctx, task.Key)
	if err != nil {
		return c.fail(task, "acl", err)
	}
	if len(acl) == 0 {
		// Nothing to write back, and an empty body is not a request error:
		// the node answered, so the verdict is nodeAnswered.
		c.fail(task, "acl", fmt.Errorf("the source object's access permissions are empty"))
		return nodeAnswered, nil
	}
	meta := uploadMeta(head, tags)
	var dstETag string
	if task.IsMultipart {
		dstETag, err = c.relayMultipart(task, head.Size, meta)
	} else {
		dstETag, err = c.relayRegular(task.Key, head.Size, meta)
	}
	if err != nil {
		return c.fail(task, "upload", err)
	}
	if dstETag != head.ETag {
		// Not a request error: the relay succeeded, the copy just does not
		// reproduce the source ETag. It is recorded like any failure, but the
		// node answered every request, so the verdict is nodeAnswered.
		c.fail(task, "etag", fmt.Errorf("backup bucket etag %q != source etag %q", dstETag, head.ETag))
		return nodeAnswered, nil
	}
	if err := c.worker.PutObjectACL(ctx, c.cfg.BackupBucket, task.Key, acl); err != nil {
		return c.fail(task, "acl_write", err)
	}
	if c.cfg.VerifyBackupMetadata {
		if err := c.verifyBackupObject(ctx, task.Key, meta, tags, head.TagCount != nil, acl, aclPolicy); err != nil {
			var mismatch *verifyMismatch
			if errors.As(err, &mismatch) {
				// Not a request error: the node answered, the copy just does
				// not carry what was uploaded.
				c.fail(task, "verify", err)
				return nodeAnswered, nil
			}
			return c.fail(task, "verify", err)
		}
	}
	c.out.WriteBackupOk(task.RawLine)
	c.stats.IncrBackupOk()
	return nodeAnswered, nil
}

// relayRegular streams the whole object through one PUT. size==0 skips the
// download (empty body).
func (c *BackupChecker) relayRegular(key string, size int64, meta UploadMeta) (string, error) {
	var r io.Reader = strings.NewReader("")
	if size > 0 {
		rc, err := c.worker.DownloadRange(context.Background(), key, 0, size)
		if err != nil {
			return "", err
		}
		defer rc.Close()
		r = rc
	}
	return c.worker.PutObjectStream(context.Background(), c.cfg.BackupBucket, key, r, size, meta)
}

// relayMultipart re-uploads the object as multipart parts split at the
// input line's offsets: part i+1 covers [offset_i, offset_{i+1}), the last
// part runs to the object end. Parts are streamed (download reader piped
// straight into the part upload — no per-part buffering). Any failure
// aborts the in-progress upload so no partial object lingers.
func (c *BackupChecker) relayMultipart(task BackupTask, size int64, meta UploadMeta) (string, error) {
	dst := c.cfg.BackupBucket
	uploadID, err := c.worker.CreateMultipart(context.Background(), dst, task.Key, meta)
	if err != nil {
		return "", err
	}
	parts := make([]UploadedPart, 0, len(task.Offsets))
	for i, off := range task.Offsets {
		end := size
		if i+1 < len(task.Offsets) {
			end = task.Offsets[i+1]
		}
		length := end - off
		if length <= 0 {
			c.worker.AbortMultipart(context.Background(), dst, task.Key, uploadID)
			return "", fmt.Errorf("part %d at offset %d has non-positive length %d (object size %d)", i+1, off, length, size)
		}
		rc, err := c.worker.DownloadRange(context.Background(), task.Key, off, length)
		if err != nil {
			c.worker.AbortMultipart(context.Background(), dst, task.Key, uploadID)
			return "", err
		}
		partETag, err := c.worker.UploadPart(context.Background(), dst, task.Key, uploadID, i+1, rc, length)
		rc.Close()
		if err != nil {
			c.worker.AbortMultipart(context.Background(), dst, task.Key, uploadID)
			return "", err
		}
		parts = append(parts, UploadedPart{PartNumber: i + 1, ETag: partETag})
	}
	dstETag, err := c.worker.CompleteMultipart(context.Background(), dst, task.Key, uploadID, parts)
	if err != nil {
		c.worker.AbortMultipart(context.Background(), dst, task.Key, uploadID)
		return "", err
	}
	return dstETag, nil
}

// fail writes the task's result files and returns the slow-mode verdict for
// the request that failed: nodeFailed with the error itself, or nodeAnswered
// with a nil error for a 4xx (the node is up: the object is gone, or the
// request was refused).
func (c *BackupChecker) fail(task BackupTask, stage string, err error) (nodeVerdict, error) {
	c.out.WriteBackupFailed(task.RawLine)
	c.out.WriteBackupFailedLog(task.Key, stage, extractHTTPStatusCode(err), extractS3Code(err), extractRequestID(err), err)
	c.stats.IncrBackupFailed()
	return verdictFromErr(err)
}
