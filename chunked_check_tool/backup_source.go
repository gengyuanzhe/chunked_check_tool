// backup_source.go — parser for the mixed input line format shared by
// -check-file and -backup-file.
package main

import (
	"fmt"
	"net/url"
	"strings"
)

// BackupTask is the unit of backup work. IsMultipart and Offsets come from
// the input row's shape (3 fields → regular, more → multipart); the HEAD
// ETag in the backup worker is the authoritative type check. ETag is the one
// the row carries. RawLine keeps the original input line so mismatch/failed
// output preserves it verbatim (and stays re-feedable into -backup-file).
// OwnerID is the owner the row names, empty when it names none.
type BackupTask struct {
	Key         string
	RawLine     string
	ETag        string
	OwnerID     string
	IsMultipart bool
	Offsets     []int64
}

// unescapeField decodes one record-file server field — the key, or the
// ETag. name says which one an invalid escape is in. A stray %XX escape (a
// hand-mangled line, not tool output — the write side always escapes
// validly) errors so the line lands in parse_failed instead of silently
// mis-decoding.
func unescapeField(name, field, line string, lineNum int) (string, error) {
	v, err := url.QueryUnescape(field)
	if err != nil {
		return "", &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("%s invalid escape %q: %v", name, field, err)}
	}
	return v, nil
}

func unescapeKey(field, line string, lineNum int) (string, error) {
	return unescapeField("key", field, line, lineNum)
}

func unescapeETag(field, line string, lineNum int) (string, error) {
	return unescapeField("etag", field, line, lineNum)
}

// ownerOfField is the owner field of a row. Owner IDs are not escaped. An
// empty field is a malformed row: a row without an owner leaves it out.
func ownerOfField(field, line string, lineNum int) (string, error) {
	if field == "" {
		return "", &MalformedLineError{Line: line, LineNum: lineNum, Reason: "empty owner field"}
	}
	return field, nil
}

// splitObjectRow applies the rules every object row shares and returns the
// key and the ETag, both unescaped, with the fields after the ETag: the part
// offsets of a multipart row, none for a regular one.
func splitObjectRow(line, expectedBucket string, lineNum int) (key, etag string, rest []string, err error) {
	if strings.TrimSpace(line) == "" {
		return "", "", nil, &MalformedLineError{Line: line, LineNum: lineNum, Reason: "empty line"}
	}
	parts := strings.Split(line, rowSep)
	if len(parts) < 3 {
		return "", "", nil, &MalformedLineError{Line: line, LineNum: lineNum, Reason: "too few fields (want bkt\\x1fkey\\x1f<etag> or bkt\\x1fkey\\x1f<etag>\\x1foffsets...)"}
	}
	if parts[0] != expectedBucket {
		return "", "", nil, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("bucket mismatch: got %q want %q", parts[0], expectedBucket)}
	}
	// Reject whitespace-only keys at parse time (the aws SDK does no
	// client-side name validation, so this is our own input hygiene).
	if strings.TrimSpace(parts[1]) == "" {
		return "", "", nil, &MalformedLineError{Line: line, LineNum: lineNum, Reason: "empty key"}
	}
	key, err = unescapeKey(parts[1], line, lineNum)
	if err != nil {
		return "", "", nil, err
	}
	etag, err = unescapeETag(parts[2], line, lineNum)
	if err != nil {
		return "", "", nil, err
	}
	return key, etag, parts[3:], nil
}

// parseMixedLine parses one line of the object-row format consumed by
// -check-file and -backup-file. It is the format of every object row the
// tool writes — corrupted_objects / ok_objects, corrupted_mp / ok_mp,
// check_failed, mp_check_failed — so each of those files is directly
// re-feedable. Two outputs are rows of that shape with nothing to check or
// relay by, and are rejected by the rules below: mp.txt (a multipart ETag,
// no offsets) and list_parse_failed (the ETag that did not parse).
//
// Format (self-describing by field count; fields separated by \x1f, key and
// ETag url-decoded on read: the escapeServerField form the tool writes,
// the url.QueryEscape form it wrote until 2026-11-30, and plain values
// without special characters, which are their own escape form, so
// handwritten rows keep working):
//   - regular:   bkt\x1fkey\x1f<etag>
//   - multipart: bkt\x1fkey\x1f<md5>-<partcnt>\x1foffset0\x1foffset1\x1f...
//
// The third field is always the object's ETag: the MD5 of a regular object;
// for a multipart object <md5>-<partcnt>, whose part count is the number of
// offsets on the row.
//
// A row may name the object's owner in the field after the ETag, as the
// listing gave it (owner IDs are not escaped). check_failed.txt and
// mp_check_failed.txt do, so that a recheck writes its result under that
// owner; the result files do not, their directory being the owner.
//   - regular:   bkt\x1fkey\x1f<etag>\x1f<owner>
//   - multipart: bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foffset0\x1foffset1\x1f...
//
// Semantic rules:
//   - bkt must equal expectedBucket (both forms; bucket is CLI-provided
//     and never escaped); the key must be non-empty (splitObjectRow)
//   - regular: the ETag must be a regular ETag, 32 lowercase hex. A
//     multipart ETag on a row without offsets means the offsets are missing:
//     the object can be neither probed nor relayed by part.
//   - the owner field, when there is one, must not be empty
//   - multipart: all parseMultipartLine rules (etag is <md5>-<partcnt>,
//     offset count == partcnt, offset0==0, strictly increasing) via
//     delegation
func parseMixedLine(line, expectedBucket string, lineNum int) (BackupTask, error) {
	key, etag, rest, err := splitObjectRow(line, expectedBucket, lineNum)
	if err != nil {
		return BackupTask{}, err
	}
	if isNormalETag(etag) {
		// A regular object: nothing follows its ETag but the owner.
		switch len(rest) {
		case 0:
			return BackupTask{Key: key, RawLine: line, ETag: etag}, nil
		case 1:
			owner, err := ownerOfField(rest[0], line, lineNum)
			if err != nil {
				return BackupTask{}, err
			}
			return BackupTask{Key: key, RawLine: line, ETag: etag, OwnerID: owner}, nil
		}
		return BackupTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("a regular object's row has no part offsets: %d field(s) follow the etag", len(rest))}
	}
	if len(rest) == 0 {
		return BackupTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("etag %q is not a regular ETag (32 lowercase hex); a multipart object's row carries <md5>-<partcnt> followed by its part offsets", etag)}
	}
	task, err := parseMultipartLine(line, expectedBucket, lineNum)
	if err != nil {
		return BackupTask{}, err
	}
	return BackupTask{Key: task.Key, RawLine: line, ETag: task.LineETag, OwnerID: task.OwnerID, IsMultipart: true, Offsets: task.Offsets}, nil
}
