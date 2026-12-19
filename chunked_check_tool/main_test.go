package main

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// TestRunIntegration_FakeS3 documents the intended integration surface.
// A real run needs a live S3 because run() builds s3 clients via
// newWorker -> NewAWSClient, which cannot be injected with a FakeS3
// without refactoring the worker factory. The test is therefore skipped
// in CI; run it manually against a real endpoint (see TestRunEndToEnd_smoke).
func TestRunIntegration_FakeS3(t *testing.T) {
	t.Skip("integration test requires real S3; see manual test plan")
}

// TestRunEndToEnd_smoke drives the full run() against a real endpoint
// specified via S3_ENDPOINT/S3_AK/S3_SK/S3_BUCKET env vars. It is skipped
// when S3_ENDPOINT is unset.
func TestRunEndToEnd_smoke(t *testing.T) {
	if os.Getenv("S3_ENDPOINT") == "" {
		t.Skip("set S3_ENDPOINT to run smoke test")
	}
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfgContent := "endpoints:\n  - " + os.Getenv("S3_ENDPOINT") +
		"\nscheme: " + envOr("S3_SCHEME", "http") +
		"\nak: " + os.Getenv("S3_AK") +
		"\nsk: " + os.Getenv("S3_SK") +
		"\nlist_concurrency: 2\ncheck_concurrency: 2\nmax_keys: 1000\noutput_dir: " + dir +
		"\nis_success_log: false\n"
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(cfg, os.Getenv("S3_BUCKET"), os.Getenv("S3_PREFIX"), "", "", "", "", &buf); err != nil {
		t.Fatal(err)
	}
}

// TestRunCheckFileDispatch exercises the -check-file dispatch branch in
// run(): a single malformed line (bucket mismatch) is rejected before any
// S3 GET.
func TestRunCheckFileDispatch(t *testing.T) {
	f := newFakeBackupS3Server(t)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	cfgContent := "endpoints:\n  - " + host + "\n" +
		"scheme: http\n" +
		"accounts:\n" +
		"  - ak: test\n" +
		"    sk: test\n" +
		"    buckets: [srcbucket]\n" +
		"list_concurrency: 2\n" +
		"check_concurrency: 2\n" +
		"output_dir: " + dir + "\n" +
		"is_success_log: false\n" +
		"max_keys: 1000\n"
	if err := os.WriteFile(cfgPath, []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	// The keys are those of the account the bucket is listed in.
	cfg = cfg.forBucket("srcbucket")

	checkPath := filepath.Join(dir, "check.txt")
	if err := os.WriteFile(checkPath, []byte("wrongbucket\x1fk\x1f0123456789abcdef0123456789abcdef\n"), 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	err = run(cfg, "srcbucket", "", "", checkPath, "", "", &buf)
	if err != nil {
		t.Fatalf("run returned err: %v (want nil)", err)
	}

	out := buf.String()
	for _, want := range []string{"parse_failed: 1", "read: 1"} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want substring %q", out, want)
		}
	}
	if strings.Contains(out, "list_all:") {
		t.Errorf("stdout = %q should not contain list_all (all-zero noise in check-file mode)", out)
	}
	parseFailedPath := filepath.Join(cfg.OutputDir, "parse_failed.txt")
	content, err := os.ReadFile(parseFailedPath)
	if err != nil {
		t.Fatalf("read parse_failed.txt: %v", err)
	}
	const wrongBucketRow = "wrongbucket\x1fk\x1f0123456789abcdef0123456789abcdef"
	if !strings.Contains(string(content), wrongBucketRow) {
		t.Errorf("parse_failed.txt = %q, want substring %q", string(content), wrongBucketRow)
	}
}

// TestRunCheckFileOffsetsBeyondSize — a -check-file row carries the part
// offsets, and the checker probes at each of them and nowhere else. A row
// whose offsets do not fit the object (one at or beyond its size) is
// therefore not trusted once the HEAD has given the size: the object is
// recorded unverified in mp.txt, as one whose ETag changed is. Until
// 2026-12-01 such a row was probed at the offsets that did fit and, when
// those were clean, recorded in ok_mp.txt. The object here is corrupt — its
// second part opens with a chunk-signature header — and two of the three
// rows passed it as clean. Offsets that are merely wrong but inside the
// object cannot be told from right ones; nothing catches those.
func TestRunCheckFileOffsetsBeyondSize(t *testing.T) {
	const partSize = 5 << 20
	const size = partSize + 1<<20
	const etag = "0123456789abcdef0123456789abcdef-2"
	head := chunkSigHeader()
	content := append(filler(partSize, 1), append([]byte(head), filler(1<<20-len(head), 2)...)...)
	mpRow := "srcbucket\x1fmp-x\x1f" + etag

	for _, tc := range []struct {
		name    string
		offsets string
		file    string // where the object ends up, under _unknown/
		row     string // its one row there
		corrupt string // the corrupt_mp count the summary gives
	}{
		{"offset beyond the size", "0\x1f" + strconv.FormatInt(size+90000000, 10), "mp.txt", mpRow, "0"},
		{"offset equal to the size", "0\x1f" + strconv.FormatInt(size, 10), "mp.txt", mpRow, "0"},
		{"the real offsets", "0\x1f" + strconv.FormatInt(partSize, 10), "corrupted_mp.txt", mpRow + "\x1f0\x1f" + strconv.FormatInt(partSize, 10), "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// run() logs through the standard logger; keep it out of the test log.
			var logs bytes.Buffer
			oldWriter, oldFlags := log.Writer(), log.Flags()
			log.SetOutput(&logs)
			log.SetFlags(0)
			t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

			f := newFakeBackupS3Server(t)
			f.objects["mp-x"] = fakeBackupObject{ETag: etag, Content: content}
			host := strings.TrimPrefix(f.srv.URL, "http://")
			dir := t.TempDir()
			cfg := &Config{
				Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir,
				IsCheck: true, CheckConcurrency: 1, ListConcurrency: 1,
			}
			checkPath := filepath.Join(dir, "check.txt")
			if err := os.WriteFile(checkPath, []byte("srcbucket\x1fmp-x\x1f"+etag+"\x1f"+tc.offsets+"\n"), 0644); err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			if err := run(cfg, "srcbucket", "", "", checkPath, "", "", &buf); err != nil {
				t.Fatalf("run: %v\n%s", err, buf.String())
			}
			if out := buf.String(); !strings.Contains(out, "ok_obj: 0 corrupt_obj: 0 ok_mp: 0 corrupt_mp: "+tc.corrupt+" check_failed: 0 mp_check_failed: 0 parse_failed: 0") {
				t.Errorf("summary is not what this row should give:\n%s", buf.String())
			}
			assertFileContent(t, dir, filepath.Join("_unknown", tc.file), tc.row+"\n")
			// The object is in that one file and no other. A file the run
			// opened but never wrote to is fine.
			for _, name := range []string{"mp.txt", "corrupted_mp.txt", "ok_mp.txt", "ok_objects.txt", "corrupted_objects.txt"} {
				if name == tc.file {
					continue
				}
				if data, err := os.ReadFile(filepath.Join(dir, "_unknown", name)); err == nil && len(data) > 0 {
					t.Errorf("_unknown/%s holds a row too; the object belongs in %s only: %q", name, tc.file, data)
				}
			}
			if tc.file == "mp.txt" && (!strings.Contains(logs.String(), `"mp-x"`) || !strings.Contains(logs.String(), "offsets")) {
				t.Errorf("run.log does not say that the row's offsets were not used: %q", logs.String())
			}
		})
	}
}

// TestRunCheckFileEndToEnd — -check-file against the fake S3 server: mixed
// regular/multipart input (the failure-file shapes of a prior run), with
// multipart_check_mode=0 proving the mode's irrelevance for file inputs
// (offsets come from the lines), and both success-log switches left off
// proving check-file records clean objects regardless of them. Covers both
// type-drift directions: line multipart + HEAD regular (probed as regular →
// ok_obj) and line regular + HEAD multipart (no offsets → mp.txt unverified).
func TestRunCheckFileEndToEnd(t *testing.T) {
	f := newFakeBackupS3Server(t)
	f.objects["regcorrupt"] = fakeBackupObject{ETag: md5Hex([]byte(corruptBody)), Content: []byte(corruptBody)}
	f.objects["mpcorrupt"] = fakeBackupObject{ETag: "0123456789abcdef0123456789abcdef-1", Content: []byte(corruptBody)}
	f.objects["mpclean"] = fakeBackupObject{ETag: "0123456789abcdef0123456789abcdef-1", Content: []byte("clean multipart content")}
	f.objects["driftreg"] = fakeBackupObject{ETag: md5Hex([]byte("now a regular object")), Content: []byte("now a regular object")}
	f.objects["driftmp"] = fakeBackupObject{ETag: "0123456789abcdef0123456789abcdef-2", Content: []byte("now a multipart object")}
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:          []string{host},
		Scheme:             "http",
		AK:                 "t",
		SK:                 "t",
		OutputDir:          dir,
		IsCheck:            true,
		MultipartCheckMode: MultipartCheckModeOff,
		CheckConcurrency:   2,
		ListConcurrency:    2,
	}
	// The rows are what a check run writes: the object's ETag after the
	// key, <md5>-<partcnt> before the offsets of a multipart object.
	// driftreg's row was written while that object was still multipart and
	// driftmp's while it was still regular; both were rewritten since.
	const mpETag1 = "0123456789abcdef0123456789abcdef-1"
	regcorruptRow := "srcbucket\x1fregcorrupt\x1f" + md5Hex([]byte(corruptBody))
	mpcorruptRow := "srcbucket\x1fmpcorrupt\x1f" + mpETag1 + "\x1f0"
	mpcleanRow := "srcbucket\x1fmpclean\x1f" + mpETag1 + "\x1f0"
	badRow := "srcbucket\x1fbad\x1f" + mpETag1 + "\x1f100" // the first offset must be 0
	checkPath := filepath.Join(dir, "check.txt")
	content := regcorruptRow + "\n" +
		mpcorruptRow + "\n" +
		mpcleanRow + "\n" +
		"srcbucket\x1fdriftreg\x1f" + mpETag1 + "\x1f0\n" +
		"srcbucket\x1fdriftmp\x1f" + md5Hex([]byte("the regular body this key had when the row was written")) + "\n" +
		badRow + "\n"
	if err := os.WriteFile(checkPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", checkPath, "", "", &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}

	// The rows of the drifted objects carry the ETag of what the object is
	// now, which only the HEAD knows.
	driftregRow := "srcbucket\x1fdriftreg\x1f" + md5Hex([]byte("now a regular object"))
	driftmpRow := "srcbucket\x1fdriftmp\x1f0123456789abcdef0123456789abcdef-2"
	assertFileContent(t, dir, filepath.Join("_unknown", "corrupted_objects.txt"), regcorruptRow+"\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "corrupted_mp.txt"), mpcorruptRow+"\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_mp.txt"), mpcleanRow+"\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_objects.txt"), driftregRow+"\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "mp.txt"), driftmpRow+"\n")
	assertFileContent(t, dir, "parse_failed.txt", badRow+"\n")

	// Every row the run wrote is one -check-file reads back: these files are
	// the retry input. The one exception is mp.txt: its rows carry a
	// multipart ETag and no offsets, so there is nothing to check. The reader
	// says so instead of taking the object round to mp.txt again.
	for _, row := range []string{regcorruptRow, mpcorruptRow, mpcleanRow, driftregRow} {
		if _, err := parseCheckFileLine(row, "srcbucket", 1); err != nil {
			t.Errorf("the tool cannot read back the row it wrote, %q: %v", row, err)
		}
	}
	if _, err := parseCheckFileLine(driftmpRow, "srcbucket", 1); err == nil || !strings.Contains(err.Error(), "part offsets") {
		t.Errorf("the mp.txt row %q reads back with err %v, want a malformed-line error naming the missing part offsets", driftmpRow, err)
	}

	out := buf.String()
	for _, want := range []string{
		"read: 6",
		"ok_obj: 1 corrupt_obj: 1 ok_mp: 1 corrupt_mp: 1 check_failed: 0 mp_check_failed: 0",
		"parse_failed: 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("summary missing %q\nfull:\n%s", want, out)
		}
	}
}

// TestRunCheckFileUnreadableInputFailsTheRun — an input file that cannot be
// opened must fail the run. The file source runs in a goroutine that used to
// only log the error, so the run finished with exit code 0, an empty summary
// and empty failure files — which under "failure files empty = converged"
// reads as a completed retry. The run copies its input into the result
// directory before it checks anything, so an input that cannot be opened
// ends the run at that copy: the error names the input, nothing is checked
// and no summary is printed.
func TestRunCheckFileUnreadableInputFailsTheRun(t *testing.T) {
	dir := t.TempDir()
	// Use a real fake server so preflight passes; the run must still fail
	// when the input file does not exist.
	f := newFakeBackupS3Server(t)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	cfg := &Config{Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir, IsCheck: true,
		CheckConcurrency: 1, ListConcurrency: 1}
	var buf bytes.Buffer
	err := run(cfg, "srcbucket", "", "", filepath.Join(dir, "no-such-file.txt"), "", "", &buf)
	if err == nil {
		t.Fatal("run returned nil for an input file that does not exist, want an error")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("run error = %v, want one that wraps fs.ErrNotExist", err)
	}
	if !strings.Contains(err.Error(), "no-such-file.txt") {
		t.Errorf("run error = %v, want it to name the input file", err)
	}
	// No list is left behind: a directory without check_list.txt is not one a
	// -resume-check run can go on from.
	if _, err := os.Stat(filepath.Join(dir, checkRunFiles.list)); !os.IsNotExist(err) {
		t.Errorf("the failed run left a %s behind (err=%v); want none", checkRunFiles.list, err)
	}
}

// checkFileRows writes a -check-file input of clean regular objects named
// one, two, ... into dir and adds the objects to f. It returns the input's
// path and its content.
func checkFileRows(t *testing.T, f *fakeBackupS3Server, dir string, names ...string) (string, string) {
	t.Helper()
	var rows strings.Builder
	for _, name := range names {
		f.objects[name] = fakeBackupObject{ETag: md5Hex([]byte("clean")), Content: []byte("clean")}
		rows.WriteString("srcbucket\x1f" + name + "\x1f" + md5Hex([]byte("clean")) + "\n")
	}
	path := filepath.Join(dir, "check.txt")
	if err := os.WriteFile(path, []byte(rows.String()), 0644); err != nil {
		t.Fatal(err)
	}
	return path, rows.String()
}

// TestRunCheckFileKeepsItsListAndCheckpoint — a -check-file run leaves in its
// result directory what a -resume-check run needs: a copy of the list it
// worked through, and a checkpoint naming its last row once the run has
// handled every row. Each checkpoint written says so in the log, naming its
// row.
func TestRunCheckFileKeepsItsListAndCheckpoint(t *testing.T) {
	f := newFakeBackupS3Server(t)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir, IsCheck: true,
		CheckConcurrency: 2, ListConcurrency: 1}
	checkPath, rows := checkFileRows(t, f, dir, "one", "two", "three")
	var logs bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&logs)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", checkPath, "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	assertFileContent(t, dir, checkRunFiles.list, rows)
	assertFileContent(t, dir, checkRunFiles.checkpoint, "3\n")
	if want := "check: checkpoint " + filepath.Join(dir, checkRunFiles.checkpoint) + ": row 3\n"; !strings.Contains(logs.String(), want) {
		t.Errorf("log has no line %q\nfull:\n%s", want, logs.String())
	}
	if !strings.Contains(buf.String(), "read: 3") || !strings.Contains(buf.String(), "ok_obj: 3") {
		t.Errorf("summary does not count three rows read and three objects ok\nfull:\n%s", buf.String())
	}
}

// TestRunCheckFileAMalformedRowIsHandled — a malformed row is over once its
// line is in parse_failed.txt: it does not hold the checkpoint back, so the
// checkpoint of a finished run names the list's last row whoever the rows
// were.
func TestRunCheckFileAMalformedRowIsHandled(t *testing.T) {
	f := newFakeBackupS3Server(t)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir, IsCheck: true,
		CheckConcurrency: 2, ListConcurrency: 1}
	checkPath, rows := checkFileRows(t, f, dir, "one", "two")
	// The bad row is the first of the list, the row before two good ones.
	const bad = "wrongbucket\x1fk\x1f\n" // the bucket is not the run's
	if err := os.WriteFile(checkPath, []byte(bad+rows), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(cfg, "srcbucket", "", "", checkPath, "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	assertFileContent(t, dir, checkRunFiles.checkpoint, "3\n")
	if !strings.Contains(buf.String(), "parse_failed: 1") || !strings.Contains(buf.String(), "ok_obj: 2") {
		t.Errorf("summary does not count one malformed row and two objects ok\nfull:\n%s", buf.String())
	}
}

// TestRunCheckFileInputReadErrorFailsTheRun — a read error part-way through
// the input (here: a line over the 1 MiB limit) processes the lines before
// it and still fails the run, naming the line where it stopped.
func TestRunCheckFileInputReadErrorFailsTheRun(t *testing.T) {
	f := newFakeBackupS3Server(t)
	f.objects["reg1"] = fakeBackupObject{ETag: md5Hex([]byte("clean")), Content: []byte("clean")}
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir, IsCheck: true,
		CheckConcurrency: 2, ListConcurrency: 2}
	checkPath := filepath.Join(dir, "check.txt")
	reg1Row := "srcbucket\x1freg1\x1f" + md5Hex([]byte("clean"))
	content := reg1Row + "\n" +
		"srcbucket\x1f" + strings.Repeat("k", 1<<20) + "\n" + // line 2: over the limit
		reg1Row + "\n" // line 3: never reached
	if err := os.WriteFile(checkPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err := run(cfg, "srcbucket", "", "", checkPath, "", "", &buf)
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("run error = %v, want a read error naming line 2", err)
	}
	// Line 1 was processed; line 3 was not.
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_objects.txt"), reg1Row+"\n")
	if !strings.Contains(buf.String(), "read: 1") {
		t.Errorf("summary missing read: 1\nfull:\n%s", buf.String())
	}
}

// checkRunConfig is a Config for a -check-file run against f that writes its
// result files into dir. A Config built this way leaves
// check_checkpoint_interval_sec at 0, which takes the default.
func checkRunConfig(f *fakeBackupS3Server, dir string) *Config {
	return &Config{
		Endpoints:        []string{strings.TrimPrefix(f.srv.URL, "http://")},
		Scheme:           "http",
		AK:               "test",
		SK:               "test",
		OutputDir:        dir,
		IsCheck:          true,
		CheckConcurrency: 2,
		ListConcurrency:  1,
	}
}

// checkListRows adds n clean regular objects k1..kn to f and returns their
// rows, as a -check-file list holds them.
func checkListRows(f *fakeBackupS3Server, n int) []string {
	rows := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		key := "k" + strconv.Itoa(i)
		f.objects[key] = fakeBackupObject{ETag: md5Hex([]byte("clean")), Content: []byte("clean")}
		rows = append(rows, "srcbucket\x1f"+key+"\x1f"+md5Hex([]byte("clean")))
	}
	return rows
}

// TestRunCheckFileResumeChecksOnlyTheRowsAfterTheCheckpoint — a -resume-check
// run takes the rows of the previous run's list after its checkpoint and
// leaves the ones before it alone. Its own directory then holds the shorter
// list and a checkpoint of its own.
func TestRunCheckFileResumeChecksOnlyTheRowsAfterTheCheckpoint(t *testing.T) {
	f := newFakeBackupS3Server(t)
	rows := checkListRows(f, 6)
	// The previous run was killed once its checkpoint passed row 4.
	prev := t.TempDir()
	writeFile(t, prev, checkRunFiles.list, strings.Join(rows, "\n")+"\n")
	writeFile(t, prev, checkRunFiles.checkpoint, "4\n")
	dir := t.TempDir()

	var buf bytes.Buffer
	if err := runCheckFile(checkRunConfig(f, dir), "srcbucket", "", prev, &buf); err != nil {
		t.Fatalf("run returned err: %v", err)
	}
	for _, want := range []string{"read: 2", "ok_obj: 2"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("summary missing %s\nfull:\n%s", want, buf.String())
		}
	}
	want := strings.Join(rows[4:], "\n") + "\n"
	assertFileContentUnordered(t, dir, filepath.Join("_unknown", "ok_objects.txt"), want)
	assertFileContent(t, dir, checkRunFiles.list, want)
	assertFileContent(t, dir, checkRunFiles.checkpoint, "2\n")
}

// TestRunCheckFileResumeRefusesADirectoryWithoutAList — the directory named
// to -resume-check holds no list, here because that run was killed while
// copying it. Nothing is checked, and the run stops before it opens its
// result files, so the directory it would have written stays empty.
func TestRunCheckFileResumeRefusesADirectoryWithoutAList(t *testing.T) {
	f := newFakeBackupS3Server(t)
	rows := checkListRows(f, 1)
	prev := t.TempDir()
	writeFile(t, prev, checkRunFiles.list+".tmp", rows[0]+"\n")
	dir := t.TempDir()

	var buf bytes.Buffer
	err := runCheckFile(checkRunConfig(f, dir), "srcbucket", "", prev, &buf)
	if err == nil || !strings.Contains(err.Error(), checkRunFiles.list) {
		t.Fatalf("run error = %v, want one naming the missing %s", err, checkRunFiles.list)
	}
	assertDirEmpty(t, dir)
}

// TestRunCheckFileResumeRefusesACheckpointThatIsNotARow — a checkpoint that
// is not a row number (an empty file, say, after a power loss) is not
// guessed at: the run fails, nothing is checked, and the previous run's
// files are left as they are.
func TestRunCheckFileResumeRefusesACheckpointThatIsNotARow(t *testing.T) {
	f := newFakeBackupS3Server(t)
	rows := checkListRows(f, 1)
	prev := t.TempDir()
	writeFile(t, prev, checkRunFiles.list, rows[0]+"\n")
	writeFile(t, prev, checkRunFiles.checkpoint, "")

	var buf bytes.Buffer
	err := runCheckFile(checkRunConfig(f, t.TempDir()), "srcbucket", "", prev, &buf)
	if err == nil || !strings.Contains(err.Error(), checkRunFiles.checkpoint) {
		t.Fatalf("run error = %v, want one naming the unreadable %s", err, checkRunFiles.checkpoint)
	}
	assertFileContent(t, prev, checkRunFiles.list, rows[0]+"\n")
	assertFileContent(t, prev, checkRunFiles.checkpoint, "")
}

// TestRunCheckFileResumeRefusesACheckpointPastTheList — a checkpoint naming
// a row the list does not have describes some other list: the run fails
// rather than skip rows of this one.
func TestRunCheckFileResumeRefusesACheckpointPastTheList(t *testing.T) {
	f := newFakeBackupS3Server(t)
	rows := checkListRows(f, 1)
	prev := t.TempDir()
	writeFile(t, prev, checkRunFiles.list, rows[0]+"\n")
	writeFile(t, prev, checkRunFiles.checkpoint, "5\n")
	dir := t.TempDir()

	var buf bytes.Buffer
	err := runCheckFile(checkRunConfig(f, dir), "srcbucket", "", prev, &buf)
	if err == nil || !strings.Contains(err.Error(), "row 5") {
		t.Fatalf("run error = %v, want one saying the checkpoint names row 5", err)
	}
	assertFileAbsent(t, dir, checkRunFiles.list)
}

// TestRunCheckFileWithAnEmptyList — a run with nothing to check ends with a
// checkpoint at row 0, and resuming from it has nothing to do either.
func TestRunCheckFileWithAnEmptyList(t *testing.T) {
	f := newFakeBackupS3Server(t)
	dir := t.TempDir()
	cfg := checkRunConfig(f, dir)
	input := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(input, nil, 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := runCheckFile(cfg, "srcbucket", input, "", &buf); err != nil {
		t.Fatalf("first run returned err: %v", err)
	}
	if !strings.Contains(buf.String(), "read: 0") {
		t.Errorf("first run's summary is missing read: 0\nfull:\n%s", buf.String())
	}
	assertFileContent(t, dir, checkRunFiles.checkpoint, "0\n")

	buf.Reset()
	if err := runCheckFile(cfg, "srcbucket", "", dir, &buf); err != nil {
		t.Fatalf("resumed run returned err: %v", err)
	}
	if !strings.Contains(buf.String(), "read: 0") {
		t.Errorf("resumed run's summary is missing read: 0\nfull:\n%s", buf.String())
	}
	assertFileContent(t, dir, checkRunFiles.list, "")
	assertFileContent(t, dir, checkRunFiles.checkpoint, "0\n")
}

// TestRunCheckFileResumeOfAFinishedRunChecksNothing — resuming a run that
// finished has nothing left to do. Its checkpoint names the last row of its
// list, so the resumed run's list is empty: it sends no request for an
// object.
func TestRunCheckFileResumeOfAFinishedRunChecksNothing(t *testing.T) {
	f := newFakeBackupS3Server(t)
	rows := checkListRows(f, 2)
	dir := t.TempDir()
	cfg := checkRunConfig(f, dir)
	input := filepath.Join(t.TempDir(), "check.txt")
	if err := os.WriteFile(input, []byte(strings.Join(rows, "\n")+"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := runCheckFile(cfg, "srcbucket", input, "", &buf); err != nil {
		t.Fatalf("first run returned err: %v", err)
	}
	assertFileContent(t, dir, checkRunFiles.checkpoint, "2\n")

	requests := f.objectRequestsSoFar()
	buf.Reset()
	if err := runCheckFile(cfg, "srcbucket", "", dir, &buf); err != nil {
		t.Fatalf("resumed run returned err: %v", err)
	}
	if !strings.Contains(buf.String(), "read: 0") {
		t.Errorf("resumed run's summary is missing read: 0\nfull:\n%s", buf.String())
	}
	if got := f.objectRequestsSoFar() - requests; got != 0 {
		t.Errorf("the resumed run sent %d requests for objects; want none", got)
	}
	assertFileContent(t, dir, checkRunFiles.list, "")
	assertFileContent(t, dir, checkRunFiles.checkpoint, "0\n")
}

// TestScanAndCheckFileShareAnOutputDirectory — a scan and a -check-file run
// may write into the same result directory (output_dir_timestamp: false).
// Each keeps a checkpoint of its own name there, and neither run touches
// the other's.
func TestScanAndCheckFileShareAnOutputDirectory(t *testing.T) {
	list := newFakeListS3()
	defer list.Close()
	check := newFakeBackupS3Server(t)
	dir := t.TempDir()
	rows := checkListRows(check, 2)
	input := filepath.Join(t.TempDir(), "check.txt")
	if err := os.WriteFile(input, []byte(strings.Join(rows, "\n")+"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	// A scan, then a check-file run, into the same directory.
	scanCfg := listingConfig(list, dir)
	var buf bytes.Buffer
	if err := run(scanCfg, "srcbucket", "", "", "", "", "", &buf); err != nil {
		t.Fatalf("scan: %v", err)
	}
	checkCfg := checkRunConfig(check, dir)
	if err := runCheckFile(checkCfg, "srcbucket", input, "", &buf); err != nil {
		t.Fatalf("check-file run: %v", err)
	}
	assertFileContent(t, dir, checkRunFiles.checkpoint, "2\n")
	// A finished scan leaves an empty snapshot; the check-file run's list
	// replacement, which removes its own checkpoint first, left it alone.
	assertFileContent(t, dir, listCheckpointName, "")
	// A second scan goes on where it would and leaves the check-file
	// run's files alone.
	if err := run(scanCfg, "srcbucket", "", "", "", "", "", &buf); err != nil {
		t.Fatalf("second scan: %v", err)
	}
	assertFileContent(t, dir, checkRunFiles.checkpoint, "2\n")
	assertFileContent(t, dir, checkRunFiles.list, strings.Join(rows, "\n")+"\n")
}

// TestRunListFileRelistsOnlyTheFailedPages — a -list-file round takes the
// rows of a prior run's list_failed.txt and lists each failed page again: a
// row with a marker from that marker, a single-field row from the top of its
// prefix, and the root prefix's row with an empty prefix field. Nothing else
// is listed: the pages before each marker were listed by the run that wrote
// the file, and their objects are in that run's result files.
func TestRunListFileRelistsOnlyTheFailedPages(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	// Three failed pages: the root's page that starts at marker B1, a/'s page
	// that starts at A1, and b/'s first page, which has no marker.
	f.pages["|B1"] = pageXML(map[string]string{"top": "top body"})
	f.pages["a/|A1"] = pageXML(map[string]string{"a/x": "x body"})
	f.pages["b/|"] = pageXML(map[string]string{"b/y": "y body"})
	f.objs["top"], f.objs["a/x"], f.objs["b/y"] = "top body", "x body", "y body"
	dir := t.TempDir()
	listFile := filepath.Join(dir, "list_failed.txt")
	// The rows as WriteListFailed writes them; the root prefix is an empty field.
	if err := os.WriteFile(listFile, []byte("\x1fB1\na/\x1fA1\nb/\n"), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(listingConfig(f, dir), "srcbucket", "", listFile, "", "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	f.mu.Lock()
	pages := "\n" + strings.Join(f.lists, "\n") + "\n"
	n := len(f.lists)
	f.mu.Unlock()
	// A page is asked for as "<prefix>|<marker>".
	for _, page := range []string{"|B1", "a/|A1", "b/|"} {
		if got := strings.Count(pages, "\n"+page+"\n"); got != 1 {
			t.Errorf("the failed page %s was listed %d times; want once. LIST requests: %v", page, got, f.lists)
		}
	}
	if n != 3 {
		t.Errorf("the run made %d LIST requests (%v); want only the three failed pages, none from before a marker", n, f.lists)
	}
	if !strings.Contains(buf.String(), "list_all: 3") || !strings.Contains(buf.String(), "list_failed: 0") {
		t.Errorf("summary does not count the three objects and no failed page\nfull:\n%s", buf.String())
	}
	// A result row is the bucket, the escaped key, and the object's ETag.
	var rows strings.Builder
	for _, k := range []string{"top", "a/x", "b/y"} {
		rows.WriteString("srcbucket\x1f" + k + "\x1f" + md5Hex([]byte(f.objs[k])) + "\n")
	}
	assertFileContentUnordered(t, dir, filepath.Join("_unknown", "ok_objects.txt"), rows.String())
}

// TestRunListFileUnreadableInputFailsTheRun — a -list-file that cannot be
// opened fails the run, and the error names the file as the list file, the
// way the check and backup inputs do. A retry round that listed nothing must
// not end like a completed one.
func TestRunListFileUnreadableInputFailsTheRun(t *testing.T) {
	dir := t.TempDir()
	// Use a real fake server so preflight passes; the run must still fail
	// when the list file does not exist.
	f := newFakeBackupS3Server(t)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	cfg := &Config{Endpoints: []string{host}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir, IsCheck: true,
		CheckConcurrency: 1, ListConcurrency: 1}
	missing := filepath.Join(dir, "no-such-list_failed.txt")
	var buf bytes.Buffer
	err := run(cfg, "srcbucket", "", missing, "", "", "", &buf)
	if err == nil {
		t.Fatal("run returned nil for a list file that does not exist, want an error")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("run error = %v, want one that wraps fs.ErrNotExist", err)
	}
	if !strings.Contains(err.Error(), `open list-file "`+missing+`"`) {
		t.Errorf("run error = %v, want it to name the file as the list file", err)
	}
	// The summary is still printed before the error is returned.
	if !strings.Contains(buf.String(), "=== summary ===") {
		t.Errorf("no summary before the error\nfull:\n%s", buf.String())
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// TestRunCheckFileProgressLine — the check-file progress line must fire
// through the full run() wiring, not just direct Print calls: the ticker
// prints while the run is going, with the check-file fields, the rate and
// the check workers' activity, and it is stopped before the summary. The
// GET of the second object is held until a line has been printed, so the
// run cannot finish before the ticker fires.
func TestRunCheckFileProgressLine(t *testing.T) {
	f := newFakeBackupS3Server(t)
	f.objects["mp1"] = fakeBackupObject{ETag: "0123456789abcdef0123456789abcdef-1", Content: []byte(corruptBody)}
	f.objects["mpclean"] = fakeBackupObject{ETag: "0123456789abcdef0123456789abcdef-1", Content: []byte("clean multipart content")}
	gate := newProgressGate(f.holding)
	gate.releaseOn("inflight: check-", "check_active=1/2")
	f.holdGET("mpclean", gate.Released)
	host := strings.TrimPrefix(f.srv.URL, "http://")
	dir := t.TempDir()
	cfg := &Config{
		Endpoints:            []string{host},
		Scheme:               "http",
		AK:                   "t",
		SK:                   "t",
		OutputDir:            dir,
		IsCheck:              true,
		ProgressIntervalSec:  0.01,
		InflightThresholdSec: 0.01,
		CheckConcurrency:     2,
		ListConcurrency:      2,
	}
	checkPath := filepath.Join(dir, "check.txt")
	content := "srcbucket\x1fmp1\x1f0123456789abcdef0123456789abcdef-1\x1f0\n" +
		"srcbucket\x1fmpclean\x1f0123456789abcdef0123456789abcdef-1\x1f0\n"
	if err := os.WriteFile(checkPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	if err := run(cfg, "srcbucket", "", "", checkPath, "", "", gate); err != nil {
		t.Fatalf("run returned err: %v", err)
	}
	assertProgressEnded(t, gate)
	if gate.HeldLine() == "" {
		t.Fatalf("no progress line while the run was held:\n%s", gate.String())
	}
	// The run is held on the second task, which is only handed to a worker
	// once both lines were read: the line shows read=2, and the checker
	// held on it counts as active.
	requireFields(t, gate.HeldLine(),
		[]string{"[progress] read=2 ", "ok_obj=", "corrupt_obj=", "ok_mp=", "corrupt_mp=", "check_failed=", "mp_check_failed=", "get_calls=", "(rate=", "check_active=", " q=obj:0"},
		[]string{"list_all=", "list_calls=", "pfx:", "(checked=", "list_active=", "cor_obj:", "ok_o:", "cf:", "mcf:", "lf:"},
	)
	// One checker is held, the other finished its object and is waiting:
	// exactly one is active.
	if n := activeOf(t, gate.HeldLine(), "check"); n != 1 {
		t.Errorf("one checker is held and the other is idle, check_active counts %d, want 1:\n%s", n, gate.HeldLine())
	}
	// The checker held on its GET is named: either of the two may have taken
	// the second task.
	if !regexp.MustCompile(`\n  inflight: check-[01] \(\d+s\)`).MatchString(gate.HeldLine()) {
		t.Errorf("the held checker is not named on an inflight line:\n%s", gate.HeldLine())
	}
	_, summary, ok := strings.Cut(gate.String(), "=== summary ===")
	if !ok {
		t.Fatalf("no summary in output:\n%s", gate.String())
	}
	if strings.Contains(summary, "[progress]") {
		t.Errorf("a progress line was printed after the summary began:\n%s", summary)
	}
}

// TestNewWorkerReportsOpenRequestsToItsSlot — a worker's client reports its
// open requests to the worker's own row of the activity table, which is
// what lets the progress line name a worker that is not getting an answer.
func TestNewWorkerReportsOpenRequestsToItsSlot(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(entered) })
		<-release
		w.WriteHeader(404)
	}))
	t.Cleanup(srv.Close)
	cfg := &Config{
		Endpoints: []string{strings.TrimPrefix(srv.URL, "http://")},
		Scheme:    "http",
		AK:        "t",
		SK:        "t",
	}
	slot := &workerSlot{}
	w := newWorker(cfg, 0, "bkt", NewStats(), slot, nil, nil)

	done := make(chan struct{})
	go func() {
		w.HeadObject(context.Background(), "k")
		close(done)
	}()
	waitClosed(t, entered, "the request to be sent")
	if slot.req.Load() == 0 {
		t.Error("a request is open, the worker's slot should say so")
	}
	close(release)
	waitClosed(t, done, "the request to come back")
	if slot.req.Load() != 0 {
		t.Error("the request returned, the slot should be cleared")
	}
}

// TestNewWorkerBindsEachWorkerToTheNextNode — worker i is bound to
// endpoints[i % len(endpoints)] for the whole run. With three nodes,
// workers 0..4 land on nodes 0,1,2,0,1, so node 0 and node 1 each see two
// HEAD requests and node 2 sees one.
func TestNewWorkerBindsEachWorkerToTheNextNode(t *testing.T) {
	var hits [3]int64
	eps := make([]string, 3)
	for i := range eps {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt64(&hits[i], 1)
			w.WriteHeader(404)
		}))
		t.Cleanup(srv.Close)
		eps[i] = strings.TrimPrefix(srv.URL, "http://")
	}
	cfg := &Config{Endpoints: eps, Scheme: "http", AK: "t", SK: "t"}
	for i := 0; i < 5; i++ {
		w := newWorker(cfg, i, "bkt", NewStats(), nil, nil, nil)
		if _, _, err := w.HeadObject(context.Background(), "k"); err == nil {
			t.Fatalf("worker %d: a HEAD against a 404-only node must fail", i)
		}
	}
	want := []int64{2, 2, 1} // worker 0→node 0, 1→1, 2→2, 3→0, 4→1
	for i := range want {
		if got := atomic.LoadInt64(&hits[i]); got != want[i] {
			t.Errorf("node %d saw %d HEAD requests, want %d", i, got, want[i])
		}
	}
}
