// multipart_line.go — parser for the multipart line of the mixed manifest
// format shared by -check-file and -backup-file.
package main

import (
	"fmt"
	"strconv"
	"strings"
)

// parseMultipartLine parses one multipart object row:
//
//	bkt\x1fkey\x1f<md5>-<partcnt>\x1foffset0\x1foffset1\x1f...
//
// or, when the row names the object's owner (mp_check_failed.txt does),
// with the owner between the ETag and the offsets:
//
//	bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foffset0\x1foffset1\x1f...
//
// (key and ETag URL-escaped at the write boundary; plain values without
// special characters are their own escape form, so handwritten rows keep
// working).
//
// Semantic rules, on top of the rules every object row shares
// (splitObjectRow):
//   - the ETag is a multipart ETag, <md5>-<partcnt>: a 32-char lowercase
//     hex md5, then a part count >= 1
//   - exactly partcnt offsets follow the ETag, or the owner and then
//     exactly partcnt offsets
//   - all offsets >= 0, strictly increasing
//   - offset0 must be 0
//
// The part count comes from the ETag, where S3 puts it. A row whose ETag and
// offsets disagree does not describe one object and is rejected — which is
// also what rejects the rows an earlier version wrote, with a bare part
// count in the ETag's place.
//
// On success returns a VerifyTask with IsMultipart=true and Offsets from the
// row. LineETag is the row's ETag; ETag and Size stay empty (the object may
// have changed since the row was written) and HeadFirst is true, so the
// checker HEADs the object to fill them in before probing.
func parseMultipartLine(line, expectedBucket string, lineNum int) (VerifyTask, error) {
	key, etag, fields, err := splitObjectRow(line, expectedBucket, lineNum)
	if err != nil {
		return VerifyTask{}, err
	}
	if len(fields) == 0 {
		return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: "too few fields (want bkt\\x1fkey\\x1f<etag>\\x1foffsets...)"}
	}
	md5, partcntStr, found := strings.Cut(etag, "-")
	partcnt, atoiErr := strconv.Atoi(partcntStr)
	if !found || !isNormalETag(md5) || atoiErr != nil || partcnt < 1 {
		return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("etag %q is not a multipart ETag (<md5>-<partcnt>)", etag)}
	}
	var owner string
	if len(fields) == partcnt+1 {
		if owner, err = ownerOfField(fields[0], line, lineNum); err != nil {
			return VerifyTask{}, err
		}
		fields = fields[1:]
	}
	if len(fields) != partcnt {
		return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("offset count != partcnt: got %d offsets, the etag says %d parts", len(fields), partcnt)}
	}
	offs := make([]int64, 0, partcnt)
	for _, s := range fields {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("offset not an integer: %q", s)}
		}
		if v < 0 {
			return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("offset negative: %d", v)}
		}
		offs = append(offs, v)
	}
	if offs[0] != 0 {
		return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: fmt.Sprintf("offset0 must be 0, got %d", offs[0])}
	}
	for i := 1; i < partcnt; i++ {
		if offs[i] <= offs[i-1] {
			return VerifyTask{}, &MalformedLineError{Line: line, LineNum: lineNum, Reason: "offsets must be strictly increasing"}
		}
	}
	return VerifyTask{
		Key:         key,
		OwnerID:     owner,
		IsMultipart: true,
		Offsets:     offs,
		LineETag:    etag,
		HeadFirst:   true, // the row does not carry the object's current ETag/Size — the checker HEADs to fill them in
	}, nil
}
