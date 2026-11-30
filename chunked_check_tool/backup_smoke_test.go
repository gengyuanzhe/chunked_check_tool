// backup_smoke_test.go
package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// TestBackupRelayRealS3 drives the full -backup-file relay against a real
// S3 endpoint: seeds four object flavors (regular corrupt/clean, multipart
// corrupt/clean), runs the backup, and verifies the ETag-gated routing
// plus byte-identical relays in the destination bucket.
//
// Skipped unless S3_ENDPOINT is set:
//
//	S3_ENDPOINT=127.0.0.1:9100 S3_AK=testak S3_SK=testsk123 \
//	  go test . -run TestBackupRelayRealS3 -v
func TestBackupRelayRealS3(t *testing.T) {
	env := realS3OrSkip(t)
	srcBkt := envOr("S3_BUCKET", "verify-src")
	dstBkt := envOr("S3_BACKUP_BUCKET", "verify-dst")
	env.ensureBucket(t, srcBkt)
	env.ensureBucket(t, dstBkt)

	// Test data. The corrupt bodies start with a chunk-signature header so
	// the verification probes match chunkSigRe; the rest is a deterministic
	// filler pattern.
	const partSize = 5 << 20 // 5 MiB
	regCorrupt := append([]byte(chunkSigHeader()), filler(1<<20, 1)...)
	regClean := filler(1<<20, 2)
	mpPart1Corrupt := append([]byte(chunkSigHeader()), filler(partSize-len(chunkSigHeader()), 3)...)
	mpPart1Clean := filler(partSize, 4)
	mpPart2 := filler(1<<20, 5)

	env.putRegular(t, srcBkt, "reg-corrupt", regCorrupt)
	env.putRegular(t, srcBkt, "reg-clean", regClean)
	env.putMultipart(t, srcBkt, "mp-corrupt", mpPart1Corrupt, mpPart2)
	env.putMultipart(t, srcBkt, "mp-clean", mpPart1Clean, mpPart2)

	// Source ETags for the post-run comparison.
	srcETags := map[string]string{}
	for _, k := range []string{"reg-corrupt", "reg-clean", "mp-corrupt", "mp-clean"} {
		srcETags[k] = env.headETag(t, srcBkt, k)
	}

	// Backup list: 4 relays, 1 type mismatch, 1 malformed. Backup does not
	// probe — reg-clean and mp-clean are relayed like the corrupt ones.
	dir := t.TempDir()
	backupPath := filepath.Join(dir, "list.txt")
	// Rows are written the way the tool writes its result files (which is
	// what -backup-file reads): fields joined by \x1f, the key escaped
	// and the object's ETag after the key — <md5> for a regular object, and
	// for a multipart one <md5>-<partcnt>, followed by the part offsets. The
	// ETags are the ones the seeded objects got, as if a check run had
	// written the list. These keys have nothing to escape.
	// reg-corrupt and the like are their own S3 form (letters and '-'), so
	// the key field is the key.
	reg := func(key, etag string) string {
		return srcBkt + rowSep + key + rowSep + etag
	}
	mp := func(key, etag string, offsets ...int64) string {
		fields := []string{srcBkt, key, etag}
		for _, off := range offsets {
			fields = append(fields, strconv.FormatInt(off, 10))
		}
		return strings.Join(fields, rowSep)
	}
	list := strings.Join([]string{
		reg("reg-corrupt", srcETags["reg-corrupt"]),
		reg("reg-clean", srcETags["reg-clean"]),
		mp("mp-corrupt", srcETags["mp-corrupt"], 0, partSize),
		mp("mp-clean", srcETags["mp-clean"], 0, partSize),
		// a regular row for a multipart object → mismatch
		reg("mp-clean", srcETags["reg-clean"]),
		// malformed: the first offset must be 0 → parse_failed
		mp("bad", srcETags["reg-clean"]+"-1", 100),
	}, "\n") + "\n"
	if err := os.WriteFile(backupPath, []byte(list), 0644); err != nil {
		t.Fatal(err)
	}

	cfg := env.config()
	cfg.OutputDir, cfg.BackupOutputDir, cfg.BackupBucket = dir, dir, dstBkt
	var buf bytes.Buffer
	if err := run(cfg, srcBkt, "", "", backupPath, "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}

	// Local result files (order-insensitive: check workers finish
	// concurrently). dumpResults prints everything when anything is off.
	dumpResults := func() {
		for _, name := range []string{"backup_ok.txt", "backup_failed.txt", "backup_failed.log", "mismatch.txt", "parse_failed.txt"} {
			if data, err := os.ReadFile(filepath.Join(dir, name)); err == nil && len(data) > 0 {
				t.Logf("--- %s ---\n%s", name, data)
			}
		}
		t.Logf("--- stdout ---\n%s", buf.String())
	}
	assertLines := func(name string, want ...string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		got := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
		if len(got) == 1 && got[0] == "" {
			got = nil
		}
		sort.Strings(got)
		sort.Strings(want)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			dumpResults()
			t.Errorf("%s = %v, want %v (order-insensitive run)", name, got, want)
		}
	}
	assertLines("backup_ok.txt", reg("reg-corrupt", srcETags["reg-corrupt"]), reg("reg-clean", srcETags["reg-clean"]),
		mp("mp-corrupt", srcETags["mp-corrupt"], 0, partSize), mp("mp-clean", srcETags["mp-clean"], 0, partSize))
	assertLines("mismatch.txt", reg("mp-clean", srcETags["reg-clean"]))
	// Malformed input lines route to parse_failed (invariant 4a), not
	// list_failed (S3 LIST failures).
	assertLines("parse_failed.txt", mp("bad", srcETags["reg-clean"]+"-1", 100))
	if data, err := os.ReadFile(filepath.Join(dir, "backup_failed.txt")); err == nil && len(data) > 0 {
		dumpResults()
		t.Errorf("backup_failed.txt not empty: %s", data)
	}
	out := buf.String()
	if !strings.Contains(out, "backup_ok: 4 backup_failed: 0 backup_mismatch: 1") {
		dumpResults()
		t.Errorf("summary line wrong")
	}

	// Destination objects: ETag equal to source and bytes identical.
	for _, k := range []string{"reg-corrupt", "reg-clean", "mp-corrupt", "mp-clean"} {
		if got := env.headETag(t, dstBkt, k); got != srcETags[k] {
			t.Errorf("dst etag %s = %q, src %q", k, got, srcETags[k])
		}
		if dst, want := env.getObject(t, dstBkt, k), env.getObject(t, srcBkt, k); !bytes.Equal(dst, want) {
			t.Errorf("relayed %s differs from source (%d vs %d bytes)", k, len(dst), len(want))
		}
	}

	// The list archive landed under .backup_lists/.
	if archives := env.countObjects(t, dstBkt, ".backup_lists/"); archives < 1 {
		t.Errorf("no .backup_lists/ archive found in destination bucket")
	}
}
