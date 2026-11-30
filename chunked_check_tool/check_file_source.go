// check_file_source.go — parser for the -check-file input format.
package main

// parseCheckFileLine parses one line of the -check-file input: the
// object-row format shared with -backup-file (parseMixedLine). The intended
// inputs are the files a check run produced — check_failed.txt
// (bkt\x1fkey\x1f<etag>), mp_check_failed.txt / corrupted_mp.txt /
// mismatch.txt (bkt\x1fkey\x1f<etag>\x1foff...) — or any manifest in that
// shape.
func parseCheckFileLine(line string, expectedBucket string, lineNum int) (VerifyTask, error) {
	t, err := parseMixedLine(line, expectedBucket, lineNum)
	if err != nil {
		return VerifyTask{}, err
	}
	return VerifyTask{
		Key:         t.Key,
		LineETag:    t.ETag,
		IsMultipart: t.IsMultipart,
		Offsets:     t.Offsets,
		HeadFirst:   true,
	}, nil
}
