package main

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadConfig_DefaultsAndParse(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte(`
endpoints:
  - 10.0.0.1:9000
  - 10.0.0.2:9000
accounts:
  - ak: ACCESSKEY
    sk: SECRETKEY
    buckets: [bkt]
max_keys: 1000
list_concurrency: 4
check_concurrency: 8
output_dir: ./out
is_success_log: true
progress_interval_sec: 30
obj_ch_capacity: 5000
output_ch_capacity: 2048
`)
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Scheme != "http" {
		t.Errorf("default scheme = %q, want http", cfg.Scheme)
	}
	if len(cfg.Endpoints) != 2 || cfg.Endpoints[1] != "10.0.0.2:9000" {
		t.Errorf("endpoints = %v", cfg.Endpoints)
	}
	if cfg.ListConcurrency != 4 || cfg.CheckConcurrency != 8 {
		t.Errorf("concurrency fields wrong: %+v", cfg)
	}
	if !cfg.IsSuccessLog || cfg.ProgressIntervalSec != 30 {
		t.Errorf("bool/int fields wrong: %+v", cfg)
	}
	if cfg.ObjChCapacity != 5000 {
		t.Errorf("obj_ch_capacity = %d, want 5000", cfg.ObjChCapacity)
	}
	if cfg.OutputChCapacity != 2048 {
		t.Errorf("output_ch_capacity = %d, want 2048", cfg.OutputChCapacity)
	}
}

func TestLoadConfig_ChannelCapacityDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte(`
endpoints:
  - 10.0.0.1:9000
accounts:
  - ak: ak
    sk: sk
    buckets: [bkt]
max_keys: 1000
bucket: b
`)
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	// 0 means "not configured" — caller falls back to current defaults
	// (objCh: formula max(check_concurrency×4, 2000); output channels: 1024).
	if cfg.ObjChCapacity != 0 {
		t.Errorf("obj_ch_capacity default = %d, want 0 (unset)", cfg.ObjChCapacity)
	}
	if cfg.OutputChCapacity != 0 {
		t.Errorf("output_ch_capacity default = %d, want 0 (unset)", cfg.OutputChCapacity)
	}
}

func TestLoadConfig_MissingEndpoints(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	if err := os.WriteFile(path, []byte("accounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("expected error for missing endpoints")
	}
}

func TestLoadConfig_SchemeHttps(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 1.2.3.4:9000\nscheme: https\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Scheme != "https" {
		t.Errorf("scheme = %q, want https", cfg.Scheme)
	}
}

// TestLoadConfig_SchemeRange — scheme is http or https, nothing else. The
// code compares it with "https" exactly as written, so a file that said
// HTTPS or Https got a plain http connection without a word, and ftp or
// http:// the same; until 2026-12-01 none of them was rejected. An absent
// key is http.
func TestLoadConfig_SchemeRange(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string // the YAML text after "scheme:", "" when the key is absent
		want  string // the scheme LoadConfig gives; "" when it must refuse the file
	}{
		{"absent", "", "http"},
		{"http", "http", "http"},
		{"https", "https", "https"},
		{"ftp", "ftp", ""},
		{"HTTP", "HTTP", ""},
		{"HTTPS", "HTTPS", ""},
		{"Https", "Https", ""},
		{"http://", "http://", ""},
		{"ws", "ws", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n"
			if tc.value != "" {
				content += "scheme: " + tc.value + "\n"
			}
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.want == "" {
				if err == nil || !strings.Contains(err.Error(), "scheme must be http or https") || !strings.Contains(err.Error(), tc.value) {
					t.Fatalf("scheme %q: err = %v, want one that says scheme must be http or https and names the value", tc.value, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("scheme %q: %v", tc.value, err)
			}
			if cfg.Scheme != tc.want {
				t.Errorf("scheme %q: LoadConfig gives %q, want %q", tc.value, cfg.Scheme, tc.want)
			}
		})
	}
}

func TestLoadConfig_MultipartCheckMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\nmultipart_check_mode: 1\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MultipartCheckMode != MultipartCheckModeOffset {
		t.Errorf("multipart_check_mode = %d, want %d (offset)", cfg.MultipartCheckMode, MultipartCheckModeOffset)
	}
}

// TestLoadConfig_MultipartCheckModeDefault — an absent multipart_check_mode
// must default to 0 (off): the yaml zero value IS the off value, so no
// LoadConfig defaulting is needed (and none must be added).
func TestLoadConfig_MultipartCheckModeDefault(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MultipartCheckMode != MultipartCheckModeOff {
		t.Errorf("multipart_check_mode = %d, want %d (off)", cfg.MultipartCheckMode, MultipartCheckModeOff)
	}
}

// TestLoadConfig_MultipartCheckModeInvalid — values outside 0/1 must fail
// at startup with a message naming the valid ones: silently treating a typo
// as "off" would skip multipart checking without the operator noticing.
func TestLoadConfig_MultipartCheckModeInvalid(t *testing.T) {
	for _, mode := range []string{"3", "2", "-1"} {
		t.Run("mode="+mode, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\nmultipart_check_mode: " + mode + "\n")
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			_, err := LoadConfig(path)
			if err == nil || !strings.Contains(err.Error(), "multipart_check_mode must be 0 (off) or 1 (offset)") {
				t.Fatalf("multipart_check_mode=%s: err = %v, want the 0/1 error", mode, err)
			}
		})
	}
}

// TestLoadConfig_BackupBuckets — backup_buckets maps each source bucket to
// its own backup bucket. BackupBucket is not read from the file: forBucket
// fills it with the bucket's entry, as it fills in the keys. A file without
// the key gives an empty map, and the old backup_bucket key gives nothing.
func TestLoadConfig_BackupBuckets(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		want       map[string]string
	}{
		{"mapped", "backup_buckets:\n  ab: ab_backup\n  cd: cd_backup\n", map[string]string{"ab": "ab_backup", "cd": "cd_backup"}},
		{"absent", "", nil},
		{"old key", "backup_bucket: backup-target\n", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [ab, cd, ef]\nmax_keys: 1000\n" + tc.yaml
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(cfg.BackupBuckets) != len(tc.want) {
				t.Fatalf("BackupBuckets = %v, want %v", cfg.BackupBuckets, tc.want)
			}
			for src, want := range tc.want {
				if cfg.BackupBuckets[src] != want {
					t.Errorf("BackupBuckets[%q] = %q, want %q", src, cfg.BackupBuckets[src], want)
				}
			}
			if cfg.BackupBucket != "" {
				t.Errorf("BackupBucket = %q, want empty: it is not read from the file", cfg.BackupBucket)
			}
			for bucket, want := range map[string]string{"ab": tc.want["ab"], "cd": tc.want["cd"], "ef": ""} {
				if got := cfg.forBucket(bucket).BackupBucket; got != want {
					t.Errorf("forBucket(%q).BackupBucket = %q, want %q", bucket, got, want)
				}
			}
		})
	}
}

// TestCheckBackupBucketsRefusesATargetUsedTwice — objects are relayed under
// their own names, so two source buckets sharing one backup bucket would
// overwrite each other's objects and both be recorded as backed up. The
// error names the two source buckets in the order of their names.
func TestCheckBackupBucketsRefusesATargetUsedTwice(t *testing.T) {
	cfg := &Config{
		Accounts:      []Account{{AK: "a", SK: "s", Buckets: []string{"ab", "cd"}}},
		BackupBuckets: map[string]string{"cd": "same", "ab": "same"},
	}
	err := cfg.checkBackupBuckets()
	if err == nil {
		t.Fatal("ab and cd both back up into \"same\": checkBackupBuckets returned nil")
	}
	msg := err.Error()
	for _, want := range []string{`"ab"`, `"cd"`, `"same"`} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q does not name %s", msg, want)
		}
	}
	if strings.Index(msg, `"ab"`) > strings.Index(msg, `"cd"`) {
		t.Errorf("error %q names cd before ab: the check goes through the source buckets in the order of their names", msg)
	}
}

// TestCheckBackupBucketsRefusesATargetThatIsASourceBucket — a backup bucket
// that is one of the accounts' buckets would have the relay overwrite the
// source object of the same name, be it another bucket's or the bucket's own.
func TestCheckBackupBucketsRefusesATargetThatIsASourceBucket(t *testing.T) {
	for _, tc := range []struct{ name, target string }{
		{"another bucket of accounts", "cd"},
		{"the bucket itself", "ab"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{
				Accounts:      []Account{{AK: "a", SK: "s", Buckets: []string{"ab", "cd"}}},
				BackupBuckets: map[string]string{"ab": tc.target},
			}
			err := cfg.checkBackupBuckets()
			if err == nil || !strings.Contains(err.Error(), `"`+tc.target+`"`) {
				t.Errorf("ab backs up into %q: err = %v, want one naming the backup bucket", tc.target, err)
			}
		})
	}
}

// TestCheckBackupBucketsAcceptsWhatItShould — three source buckets with a
// backup bucket each. A source bucket without an entry and an entry whose
// value is empty have no backup bucket, which this check does not mind.
func TestCheckBackupBucketsAcceptsWhatItShould(t *testing.T) {
	cfg := &Config{
		Accounts: []Account{
			{AK: "a", SK: "s", Buckets: []string{"ab", "cd", "gh"}},
			{AK: "a2", SK: "s2", Buckets: []string{"ef", "ij"}},
		},
		BackupBuckets: map[string]string{"ab": "ab_backup", "cd": "cd_backup", "ef": "ef_backup", "gh": ""},
	}
	if err := cfg.checkBackupBuckets(); err != nil {
		t.Errorf("checkBackupBuckets = %v, want nil", err)
	}
}

// TestCheckBackupBucketsIgnoresASourceOutsideAccounts — nothing is ever
// relayed from a source bucket outside accounts (aa here), so its entry is
// not checked: it may share a backup bucket with a real source or name one
// of the accounts' buckets. The entries of the accounts' buckets are still
// checked after it, and the error names none but them.
func TestCheckBackupBucketsIgnoresASourceOutsideAccounts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mapping map[string]string
		wantErr string // a fragment of the error; "" when nil is wanted
	}{
		{"shares a backup bucket with a source of accounts", map[string]string{"aa": "same", "ab": "same"}, ""},
		{"backs up into a bucket of accounts", map[string]string{"aa": "cd"}, ""},
		{"before two sources of accounts that share a backup bucket", map[string]string{"aa": "same", "ab": "same", "cd": "same"}, `"ab" and "cd" both back up into "same"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{
				Accounts:      []Account{{AK: "a", SK: "s", Buckets: []string{"ab", "cd"}}},
				BackupBuckets: tc.mapping,
			}
			err := cfg.checkBackupBuckets()
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("checkBackupBuckets = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("checkBackupBuckets = %v, want an error containing %s", err, tc.wantErr)
				return
			}
			if strings.Contains(err.Error(), `"aa"`) {
				t.Errorf("error %q names aa, a bucket outside accounts", err)
			}
		})
	}
}

// assertStampedOutputDir checks that cfg.OutputDir is base + "_" + a
// YYYYMMDD_HHMMSS stamp (8 digits, underscore, 6 digits).
func assertStampedOutputDir(t *testing.T, cfg *Config, base string) {
	t.Helper()
	stampLen := len(time.Now().Format("20060102_150405"))
	if !strings.HasPrefix(cfg.OutputDir, base+"_") {
		t.Errorf("output_dir = %q, want prefix %q", cfg.OutputDir, base+"_")
		return
	}
	stamp := strings.TrimPrefix(cfg.OutputDir, base+"_")
	if len(stamp) != stampLen {
		t.Errorf("output_dir = %q, stamp %q is not %d chars (YYYYMMDD_HHMMSS)", cfg.OutputDir, stamp, stampLen)
	}
}

// TestLoadConfig_OutputDirTimestampDefaultOn — the key is absent, so the
// default (true) applies: output_dir gets a sibling-suffix stamp
// (./out → ./out_<YYYYMMDD_HHMMSS>) so repeated runs land in separate
// directories instead of appending into the same result files.
func TestLoadConfig_OutputDirTimestampDefaultOn(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\noutput_dir: ./out\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.OutputDirTimestamp {
		t.Errorf("output_dir_timestamp default = false, want true")
	}
	assertStampedOutputDir(t, cfg, "./out")
}

// TestLoadConfig_OutputDirTimestampExplicitFalse — an explicit false uses
// output_dir verbatim (fixed dir, resume-friendly append mode). The raw YAML
// value passes through untouched — no path cleaning.
func TestLoadConfig_OutputDirTimestampExplicitFalse(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\noutput_dir: ./out\noutput_dir_timestamp: false\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OutputDirTimestamp {
		t.Errorf("output_dir_timestamp = true, want false")
	}
	if cfg.OutputDir != "./out" {
		t.Errorf("output_dir = %q, want %q", cfg.OutputDir, "./out")
	}
}

// TestLoadConfig_OutputDirTimestampTrailingSlash — ./out/ must stamp to
// ./out_<stamp> (trailing separator trimmed), NOT become ./out/_<stamp>
// which would be a subdir inside ./out.
func TestLoadConfig_OutputDirTimestampTrailingSlash(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\noutput_dir: ./out/\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	assertStampedOutputDir(t, cfg, "./out")
}

// TestLoadConfig_OutputDirTimestampEmptyDir — no output_dir configured: the
// "." default is stamped too (._<stamp> in the CWD).
func TestLoadConfig_OutputDirTimestampEmptyDir(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	assertStampedOutputDir(t, cfg, ".")
}

// TestLoadConfig_OutputDirTimestampExplicitTrue — explicit true behaves the
// same as the default (sibling-suffix stamp).
func TestLoadConfig_OutputDirTimestampExplicitTrue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\noutput_dir: /tmp/e2e_out\noutput_dir_timestamp: true\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.OutputDirTimestamp {
		t.Errorf("output_dir_timestamp = false, want true")
	}
	assertStampedOutputDir(t, cfg, "/tmp/e2e_out")
}

// TestLoadConfig_BackupOutputDir — a dedicated output directory for
// -backup-file mode, kept separate from output_dir so a single config can
// drive both list/check and backup runs without their result files mixing.
// Required when in backup mode (main.go enforces); ignored otherwise.
func TestLoadConfig_BackupOutputDir(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte(`
endpoints:
  - 10.0.0.1:9000
accounts:
  - ak: x
    sk: y
    buckets: [bkt]
max_keys: 1000
output_dir: ./out
backup_output_dir: ./backup_out
`)
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	// output_dir_timestamp defaults to true, so backup_output_dir also gets
	// the stamp — same stamp as output_dir so a run lands in a matched pair.
	if !strings.HasPrefix(cfg.BackupOutputDir, "./backup_out_") {
		t.Errorf("backup_output_dir = %q, want prefix %q", cfg.BackupOutputDir, "./backup_out_")
	}
	outputStamp := strings.TrimPrefix(cfg.OutputDir, "./out_")
	backupStamp := strings.TrimPrefix(cfg.BackupOutputDir, "./backup_out_")
	if outputStamp != backupStamp {
		t.Errorf("output_dir stamp %q != backup_output_dir stamp %q (should share one timestamp)", outputStamp, backupStamp)
	}
}

// TestLoadConfig_BackupOutputDirTimestampOff — with output_dir_timestamp
// explicitly false, backup_output_dir is used verbatim (no stamp). Resume-
// friendly for backup retries that need to append into a fixed dir.
func TestLoadConfig_BackupOutputDirTimestampOff(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte(`
endpoints:
  - 10.0.0.1:9000
accounts:
  - ak: x
    sk: y
    buckets: [bkt]
max_keys: 1000
output_dir: ./out
backup_output_dir: ./backup_out
output_dir_timestamp: false
`)
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BackupOutputDir != "./backup_out" {
		t.Errorf("backup_output_dir = %q, want %q verbatim", cfg.BackupOutputDir, "./backup_out")
	}
	if cfg.OutputDir != "./out" {
		t.Errorf("output_dir = %q, want %q verbatim", cfg.OutputDir, "./out")
	}
}

// TestLoadConfig_BackupOutputDirDefaultEmpty — no "reasonable" default for
// the backup output dir; it must be explicit in backup mode. LoadConfig is
// mode-agnostic (the mode comes from flags), so it stays empty here and
// main.go fatals when -backup-file is used without it.
func TestLoadConfig_BackupOutputDirDefaultEmpty(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 1000\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BackupOutputDir != "" {
		t.Errorf("backup_output_dir default = %q, want empty (unset)", cfg.BackupOutputDir)
	}
}

// TestLoadConfig_MaxKeysDefault — max_keys is optional: absent, or 0 (what
// an absent key unmarshals to), falls back to 1000, the S3 page maximum. It
// is both the LIST page size and the threshold for the short-response quirk
// detection ("IsTruncated but fewer entries than requested").
func TestLoadConfig_MaxKeysDefault(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
	}{
		{"absent", ""},
		{"zero", "max_keys: 0\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.MaxKeys != 1000 {
				t.Errorf("MaxKeys = %d, want 1000 (the default)", cfg.MaxKeys)
			}
		})
	}
}

func TestLoadConfig_MaxKeysRange(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    string
		want string
	}{
		{"ok_min", "1", ""},
		{"ok_max", "1000", ""},
		{"over", "1001", "max_keys"},
		{"negative", "-5", "max_keys"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: " + tc.v + "\n")
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("expected %q error, got %v", tc.want, err)
				}
				return
			}
			if cfg.MaxKeys < 1 || cfg.MaxKeys > 1000 {
				t.Errorf("MaxKeys = %d, want 1..1000", cfg.MaxKeys)
			}
		})
	}
}

// TestLoadConfig_LatencyWindowSec — absent falls back to 60s (windowed
// latency stats window); a positive explicit value is kept; negative is
// rejected (a negative window is meaningless).
func TestLoadConfig_LatencyWindowSec(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want int
		err  string
	}{
		{"default", "", 60, ""},
		{"explicit", "latency_window_sec: 120\n", 120, ""},
		{"negative", "latency_window_sec: -1\n", 0, "latency_window_sec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.LatencyWindowSec != tc.want {
				t.Errorf("LatencyWindowSec = %d, want %d", cfg.LatencyWindowSec, tc.want)
			}
		})
	}
}

// TestLoadConfig_ListCheckpointIntervalSec — absent falls back to 1800s
// (30 minutes: a kill -9 loses at most one interval of scan progress); a
// positive explicit value is kept; negative is rejected.
func TestLoadConfig_ListCheckpointIntervalSec(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want int64
		err  string
	}{
		{"default", "", 1800, ""},
		{"explicit", "list_checkpoint_interval_sec: 30\n", 30, ""},
		{"negative", "list_checkpoint_interval_sec: -1\n", 0, "list_checkpoint_interval_sec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ListCheckpointIntervalSec != tc.want {
				t.Errorf("ListCheckpointIntervalSec = %d, want %d", cfg.ListCheckpointIntervalSec, tc.want)
			}
		})
	}
}

// TestPrintConfigNamesTheListCheckpointInterval — the config snapshot shows
// the scan's checkpoint interval under the key the config file uses, so
// run.log says how much a kill -9 can cost this run.
func TestPrintConfigNamesTheListCheckpointInterval(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{ListCheckpointIntervalSec: 1800}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    list_checkpoint_interval_sec: 1800\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}

// TestLoadConfig_ProgressIntervalSec — absent falls back to 10s; a positive
// explicit value is kept, fractions included (tests tick in milliseconds);
// negative is rejected. The old object-count key progress_interval is not a
// field any more and is ignored like any unknown key.
func TestLoadConfig_ProgressIntervalSec(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want float64
		err  string
	}{
		{"default", "", 10, ""},
		{"explicit", "progress_interval_sec: 30\n", 30, ""},
		{"fraction", "progress_interval_sec: 0.05\n", 0.05, ""},
		{"negative", "progress_interval_sec: -1\n", 0, "progress_interval_sec"},
		{"not a number", "progress_interval_sec: .nan\n", 0, "progress_interval_sec"},
		{"infinite", "progress_interval_sec: .inf\n", 0, "progress_interval_sec"},
		{"old key", "progress_interval: 5000\n", 10, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ProgressIntervalSec != tc.want {
				t.Errorf("ProgressIntervalSec = %v, want %v", cfg.ProgressIntervalSec, tc.want)
			}
		})
	}
}

// TestLoadConfig_InflightThresholdSec — how long a worker's request must be
// open before the progress line names it. Absent falls back to 10s; a
// positive explicit value is kept, fractions included (tests use
// milliseconds); negative is rejected.
func TestLoadConfig_InflightThresholdSec(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want float64
		err  string
	}{
		{"default", "", 10, ""},
		{"explicit", "inflight_threshold_sec: 30\n", 30, ""},
		{"fraction", "inflight_threshold_sec: 0.01\n", 0.01, ""},
		{"zero is the default", "inflight_threshold_sec: 0\n", 10, ""},
		{"negative", "inflight_threshold_sec: -1\n", 0, "inflight_threshold_sec"},
		{"not a number", "inflight_threshold_sec: .nan\n", 0, "inflight_threshold_sec"},
		{"infinite", "inflight_threshold_sec: .inf\n", 0, "inflight_threshold_sec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.InflightThresholdSec != tc.want {
				t.Errorf("InflightThresholdSec = %v, want %v", cfg.InflightThresholdSec, tc.want)
			}
		})
	}
}

// TestLoadConfig_RetiredListTypeIsIgnored — there is one listing mode and no
// list_type setting any more. A config file written before that still
// carries the key; the parser does not reject unknown keys, so the file
// loads and the key has no effect. Pinned because AGENTS.md states it.
func TestLoadConfig_RetiredListTypeIsIgnored(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nlist_type: 1\n")
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err != nil {
		t.Fatalf("a config that still carries list_type must load (the key is ignored): %v", err)
	}
}

// TestLoadConfig_IsCheckDefaultTrue — is_check defaults to true: a config
// file that does not have the key lists and checks. README and AGENTS.md
// say so. Before 2026-12-01 the code gave false, so a file that merely
// omitted the line listed without checking a single object, and ended
// normally. An explicit true or false is still read.
func TestLoadConfig_IsCheckDefaultTrue(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want bool
	}{
		{"absent", "", true},
		{"true", "is_check: true\n", true},
		{"false", "is_check: false\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.IsCheck != tc.want {
				t.Errorf("with %q in the file: IsCheck = %v, want %v", tc.yaml, cfg.IsCheck, tc.want)
			}
		})
	}
}

// TestLoadConfig_EncodingTypeURLAndDebugLog — both are plain opt-in booleans
// (default false, no validation).
func TestLoadConfig_EncodingTypeURLAndDebugLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	content := []byte(`
endpoints:
  - 10.0.0.1:9000
accounts:
  - ak: x
    sk: y
    buckets: [bkt]
max_keys: 500
encoding_type_url: true
debug_log: true
`)
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.EncodingTypeURL || !cfg.DebugLog {
		t.Errorf("EncodingTypeURL/DebugLog not parsed: %+v", cfg)
	}

	path2 := filepath.Join(dir, "cfg2.yaml")
	content2 := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n")
	if err := os.WriteFile(path2, content2, 0644); err != nil {
		t.Fatal(err)
	}
	cfg2, err := LoadConfig(path2)
	if err != nil {
		t.Fatal(err)
	}
	if cfg2.EncodingTypeURL || cfg2.DebugLog {
		t.Errorf("EncodingTypeURL/DebugLog should default false: %+v", cfg2)
	}
}

// TestPrintConfigNamesTheProgressSettings — the config snapshot printed at
// startup shows the two progress settings as they are in effect, so run.log
// says how often progress lines come and when a worker is named inflight.
func TestPrintConfigNamesTheProgressSettings(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{ProgressIntervalSec: 5, InflightThresholdSec: 20}, "bkt", "", "", "", "", "", "", "", "")
	for _, want := range []string{"\n    progress_interval_sec: 5\n", "\n    inflight_threshold_sec: 20\n"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
		}
	}
}

// TestSecondsFromConfig — one of the float-second config values as a
// duration. Zero and anything that rounds to less than a nanosecond give
// the default: a sub-nanosecond interval must not turn into a ticker that
// never waits.
func TestSecondsFromConfig(t *testing.T) {
	const def = 10.0
	for _, tc := range []struct {
		name string
		v    float64
		want time.Duration
	}{
		{"zero is the default", 0, 10 * time.Second},
		{"fraction", 0.5, 500 * time.Millisecond},
		{"rounds to zero", 1e-10, 10 * time.Second},
		{"not a number", math.NaN(), 10 * time.Second},
		{"infinite", math.Inf(1), 10 * time.Second},
	} {
		if got := secondsFromConfig(tc.v, def); got != tc.want {
			t.Errorf("%s: secondsFromConfig(%v) = %v, want %v", tc.name, tc.v, got, tc.want)
		}
	}
}

// TestLoadConfig_ResponseHeaderTimeout — response_header_timeout bounds
// every read (LIST, HEAD, GET), and nothing else bounds them. Absent is 30
// seconds. An explicit 0 means no timeout at all and must not be replaced
// by the default. Negative is rejected.
func TestLoadConfig_ResponseHeaderTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want int64
		err  string
	}{
		{"default", "", 30, ""},
		{"explicit", "response_header_timeout: 45\n", 45, ""},
		{"zero means no timeout", "response_header_timeout: 0\n", 0, ""},
		{"negative", "response_header_timeout: -1\n", 0, "response_header_timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ResponseHeaderTimeout != tc.want {
				t.Errorf("ResponseHeaderTimeout = %d, want %d", cfg.ResponseHeaderTimeout, tc.want)
			}
		})
	}
}

// TestPrintConfigNamesTheTimeouts — the snapshot shows the two network
// timeouts as they are in effect. response_header_timeout is the only
// timeout LIST, HEAD and GET have, so run.log has to say which value the
// run went with: the default, the file's, or an explicit 0.
// TestPrintConfigOpensWithTheTime — the config snapshot opens with the time
// it was printed: it is the first thing a run writes to run.log, so the
// time says when the run started.
func TestPrintConfigOpensWithTheTime(t *testing.T) {
	var buf bytes.Buffer
	before := time.Now()
	printConfig(&buf, "cfg.yaml", &Config{}, "bkt", "", "", "", "", "", "", "", "")
	after := time.Now()
	line, _, _ := strings.Cut(buf.String(), "\n")
	if rest := requireLogTime(t, line, before, after); rest != "=== config ===" {
		t.Errorf("first line = %q, want the time followed by === config ===", line)
	}
}

func TestPrintConfigNamesTheTimeouts(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{DialTimeout: 10, ResponseHeaderTimeout: 30}, "bkt", "", "", "", "", "", "", "", "")
	for _, want := range []string{"\n    dial_timeout: 10\n", "\n    response_header_timeout: 30\n"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
		}
	}
}

// TestLoadConfig_CreateBackupBucket — backup buckets that are not there are
// created only when the config says so; the switch is off unless it is set
// to true.
func TestLoadConfig_CreateBackupBucket(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		want       bool
	}{
		{"absent", "", false},
		{"on", "create_backup_bucket: true\n", true},
		{"off", "create_backup_bucket: false\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [ab, cd, ef]\n" + tc.yaml
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatalf("LoadConfig: %v", err)
			}
			if cfg.CreateBackupBucket != tc.want {
				t.Errorf("CreateBackupBucket = %t, want %t", cfg.CreateBackupBucket, tc.want)
			}
		})
	}
}

func TestPrintConfigNamesTheCreateBackupBucketSwitch(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{CreateBackupBucket: true}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    create_backup_bucket: true\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}

// TestLoadConfig_SlowMode — the two slow-mode settings: failure_threshold is
// how many consecutive failures a worker allows before it slows down, and
// slow_mode_interval_sec is how long it waits between requests once slow.
// Both fall back to defaults when absent (3 and 60); negative values are
// rejected, and the interval also rejects NaN.
func TestLoadConfig_SlowMode(t *testing.T) {
	for _, tc := range []struct {
		name         string
		yaml         string
		wantFailure  int
		wantInterval float64
		err          string
	}{
		{"default", "", 3, 60, ""},
		{"explicit", "failure_threshold: 5\nslow_mode_interval_sec: 120\n", 5, 120, ""},
		{"negative failure_threshold", "failure_threshold: -1\n", 0, 0, "failure_threshold"},
		{"negative interval", "slow_mode_interval_sec: -1\n", 0, 0, "slow_mode_interval_sec"},
		{"not a number", "slow_mode_interval_sec: .nan\n", 0, 0, "slow_mode_interval_sec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.FailureThreshold != tc.wantFailure {
				t.Errorf("FailureThreshold = %d, want %d", cfg.FailureThreshold, tc.wantFailure)
			}
			if cfg.SlowModeIntervalSec != tc.wantInterval {
				t.Errorf("SlowModeIntervalSec = %v, want %v", cfg.SlowModeIntervalSec, tc.wantInterval)
			}
		})
	}
}

func TestLoadConfig_BackupCheckpointIntervalSec(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want int64
		err  string
	}{
		{"default", "", 60, ""},
		{"explicit", "backup_checkpoint_interval_sec: 5\n", 5, ""},
		{"negative", "backup_checkpoint_interval_sec: -1\n", 0, "backup_checkpoint_interval_sec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.BackupCheckpointIntervalSec != tc.want {
				t.Errorf("BackupCheckpointIntervalSec = %d, want %d", cfg.BackupCheckpointIntervalSec, tc.want)
			}
		})
	}
}

func TestPrintConfigNamesTheBackupCheckpointSettings(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{}, "bkt", "", "", "", "", "", "", "/prev", "run.log")
	for _, want := range []string{"\n    resume_backup: /prev\n", "\n    backup_checkpoint_interval_sec: 0\n"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
		}
	}
}

// TestPrintConfigNamesTheListFlags — the config snapshot shows the list retry
// file and the result directory a -resume-list run goes on from under their
// flags' names, as it shows the check and backup files, so run.log says what
// a round was seeded from.
func TestPrintConfigNamesTheListFlags(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{}, "bkt", "", "/prev/list_failed.txt", "", "", "/prev/out_20261203_210000", "", "", "run.log")
	for _, want := range []string{"\n    list_file: /prev/list_failed.txt\n", "\n    resume_list: /prev/out_20261203_210000\n"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
		}
	}
}

// TestLoadConfig_CheckCheckpointIntervalSec — the interval between two
// checkpoints of a -check-file run. Absent falls back to 60s, as for a backup
// run; a positive explicit value is kept; negative is rejected.
func TestLoadConfig_CheckCheckpointIntervalSec(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want int64
		err  string
	}{
		{"default", "", 60, ""},
		{"explicit", "check_checkpoint_interval_sec: 5\n", 5, ""},
		{"negative", "check_checkpoint_interval_sec: -1\n", 0, "check_checkpoint_interval_sec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.CheckCheckpointIntervalSec != tc.want {
				t.Errorf("CheckCheckpointIntervalSec = %d, want %d", cfg.CheckCheckpointIntervalSec, tc.want)
			}
		})
	}
}

// TestPrintConfigNamesTheCheckCheckpointInterval — the config snapshot shows
// the check-file checkpoint interval as it is in effect, so run.log says how
// often a -check-file run wrote its checkpoint.
func TestPrintConfigNamesTheCheckCheckpointInterval(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{CheckCheckpointIntervalSec: 60}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    check_checkpoint_interval_sec: 60\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}

// TestPrintConfigNamesTheSlowModeSettings — the snapshot shows the two
// slow-mode settings as they are in effect, so run.log says after a run both
// when a worker went slow (failure_threshold) and how slow it went
// (slow_mode_interval_sec).
func TestPrintConfigNamesTheSlowModeSettings(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{FailureThreshold: 3, SlowModeIntervalSec: 60}, "bkt", "", "", "", "", "", "", "", "")
	for _, want := range []string{"\n    failure_threshold: 3\n", "\n    slow_mode_interval_sec: 60\n"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
		}
	}
}

// TestLoadConfig_CorruptionRegexes — the three regexes a run decides with
// come from the config file; a key that is absent or empty keeps the built-in
// default, and one that does not compile stops the run before any worker
// starts.
func TestLoadConfig_CorruptionRegexes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		yaml         string
		wantChunkSig string
		wantTrailer  string
		wantSizeLine string
		err          string
	}{
		{"absent", "", defaultChunkSigPattern, defaultTrailerPattern, defaultChunkSizeLinePattern, ""},
		{"empty", "chunk_sig_regex: ''\ntrailer_regex: ''\nchunk_size_line_regex: ''\n",
			defaultChunkSigPattern, defaultTrailerPattern, defaultChunkSizeLinePattern, ""},
		{"explicit", "chunk_sig_regex: '^CORRUPT'\ntrailer_regex: 'TAIL$'\nchunk_size_line_regex: '^HDR'\n",
			"^CORRUPT", "TAIL$", "^HDR", ""},
		{"one of three", "trailer_regex: 'TAIL$'\n",
			defaultChunkSigPattern, "TAIL$", defaultChunkSizeLinePattern, ""},
		{"uncompilable chunk_sig_regex", "chunk_sig_regex: '('\n", "", "", "", "chunk_sig_regex"},
		{"uncompilable trailer_regex", "trailer_regex: 'a{2,1}'\n", "", "", "", "trailer_regex"},
		{"uncompilable chunk_size_line_regex", "chunk_size_line_regex: '['\n", "", "", "", "chunk_size_line_regex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cfg.yaml")
			content := []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\nmax_keys: 500\n" + tc.yaml)
			if err := os.WriteFile(path, content, 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("expected %q error, got %v", tc.err, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			p := cfg.patterns()
			for _, got := range []struct {
				field, pattern, want string
			}{
				{"chunk_sig_regex", p.chunkSigRe.String(), tc.wantChunkSig},
				{"trailer_regex", p.trailerRe.String(), tc.wantTrailer},
				{"chunk_size_line_regex", p.chunkSizeLineRe.String(), tc.wantSizeLine},
			} {
				if got.pattern != got.want {
					t.Errorf("%s = %q, want %q", got.field, got.pattern, got.want)
				}
			}
		})
	}
}

// TestPrintConfigNamesTheCorruptionRegexes — the snapshot shows the three
// regexes as they are in effect (the defaults when the file names none), so
// run.log says what a run actually decided with.
func TestPrintConfigNamesTheCorruptionRegexes(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{}, "bkt", "", "", "", "", "", "", "", "")
	for _, want := range []string{
		"\n    chunk_sig_regex: " + defaultChunkSigPattern + "\n",
		"\n    trailer_regex: " + defaultTrailerPattern + "\n",
		"\n    chunk_size_line_regex: " + defaultChunkSizeLinePattern + "\n",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
		}
	}

	buf.Reset()
	printConfig(&buf, "cfg.yaml", &Config{TrailerRegex: "TAIL$"}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    trailer_regex: TAIL$\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}

// TestARunSharesOneSetOfRegexes — LoadConfig compiles the three regexes
// once and keeps them, and every checker of the run uses that one set, as
// the whole process shared three regexes before they became configurable.
func TestARunSharesOneSetOfRegexes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yaml")
	if err := os.WriteFile(path, []byte("endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [bkt]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	shared := cfg.patterns()
	if cfg.patterns() != shared {
		t.Errorf("two calls of patterns() returned two sets")
	}
	a, b := NewChecker(nil, nil, nil, cfg), NewChecker(nil, nil, nil, cfg)
	if a.patterns != shared || b.patterns != shared {
		t.Errorf("two checkers do not share the set LoadConfig compiled")
	}
}

// TestLoadConfig_Accounts — the keys come from accounts: each has ak, sk
// and its buckets. Config.AK and Config.SK are not read from the file;
// forBucket fills them with the keys of the account its bucket is in and
// leaves everything else as it is.
func TestLoadConfig_Accounts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cfg.yaml")
	content := []byte(`
endpoints:
  - 10.0.0.1:9000
accounts:
  - ak: A1
    sk: S1
    buckets: [ab, cd]
  - ak: A2
    sk: S2
    buckets: [ef]
max_keys: 700
`)
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Accounts) != 2 {
		t.Fatalf("accounts = %+v, want two", cfg.Accounts)
	}
	a0, a1 := cfg.Accounts[0], cfg.Accounts[1]
	if a0.AK != "A1" || a0.SK != "S1" || len(a0.Buckets) != 2 || a0.Buckets[1] != "cd" {
		t.Errorf("accounts[0] = %+v", a0)
	}
	if a1.AK != "A2" || a1.SK != "S2" || len(a1.Buckets) != 1 || a1.Buckets[0] != "ef" {
		t.Errorf("accounts[1] = %+v", a1)
	}
	if cfg.AK != "" || cfg.SK != "" {
		t.Errorf("AK, SK read from the file: %q, %q; they come from accounts", cfg.AK, cfg.SK)
	}
	for bucket, want := range map[string][2]string{
		"ab": {"A1", "S1"}, "cd": {"A1", "S1"}, "ef": {"A2", "S2"},
	} {
		b := cfg.forBucket(bucket)
		if b.AK != want[0] || b.SK != want[1] {
			t.Errorf("forBucket(%q): AK, SK = %q, %q; want %q, %q", bucket, b.AK, b.SK, want[0], want[1])
		}
		if b.MaxKeys != cfg.MaxKeys || b.OutputDir != cfg.OutputDir || b.ListConcurrency != cfg.ListConcurrency {
			t.Errorf("forBucket(%q) changed another setting: %+v", bucket, b)
		}
	}
	if cfg.forBucket("ef") == cfg {
		t.Error("forBucket returned the Config itself: filling in a bucket's keys would change the run's Config")
	}
}

// TestLoadConfig_AccountsRequired — a config is refused, before anything
// runs, when accounts is missing or not filled in, when a bucket name
// cannot be a directory name (every bucket's results go into a directory
// named after it), or when a bucket is listed twice (the results of two
// accounts would be mixed).
func TestLoadConfig_AccountsRequired(t *testing.T) {
	const head = "endpoints:\n  - 10.0.0.1:9000\n"
	for _, tc := range []struct{ name, yaml, wantErr string }{
		{"no accounts", head + "ak: x\nsk: y\n", "accounts must have at least one entry"},
		{"ak missing", head + "accounts:\n  - sk: y\n    buckets: [ab]\n", "accounts[0]: ak, sk and buckets are required"},
		{"sk missing", head + "accounts:\n  - ak: x\n    buckets: [ab]\n", "accounts[0]: ak, sk and buckets are required"},
		{"buckets missing", head + "accounts:\n  - ak: x\n    sk: y\n", "accounts[0]: ak, sk and buckets are required"},
		{"bucket empty", head + "accounts:\n  - ak: x\n    sk: y\n    buckets: [\"\"]\n", `bucket "" cannot be used as a directory name`},
		{"bucket dot", head + "accounts:\n  - ak: x\n    sk: y\n    buckets: [ab, .]\n", `bucket "." cannot be used as a directory name`},
		{"bucket dot-dot", head + "accounts:\n  - ak: x\n    sk: y\n    buckets: [..]\n", `bucket ".." cannot be used as a directory name`},
		{"bucket slash", head + "accounts:\n  - ak: x\n    sk: y\n    buckets: [a/b]\n", `bucket "a/b" cannot be used as a directory name`},
		{"bucket backslash", head + "accounts:\n  - ak: x\n    sk: y\n    buckets: ['a\\b']\n", `bucket "a\\b" cannot be used as a directory name`},
		{"bucket listed twice", head + "accounts:\n  - ak: x\n    sk: y\n    buckets: [ab]\n  - ak: z\n    sk: w\n    buckets: [cd, ab]\n", `bucket "ab" is listed more than once`},
	} {
		path := filepath.Join(t.TempDir(), "cfg.yaml")
		if err := os.WriteFile(path, []byte(tc.yaml), 0644); err != nil {
			t.Fatal(err)
		}
		_, err := LoadConfig(path)
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: LoadConfig error = %v, want one containing %q", tc.name, err, tc.wantErr)
		}
	}
}

// TestConfig_BucketsInConfigOrder — buckets lists every bucket in the
// order of the config, or only the one named; a named bucket that is not
// in the config is an error.
func TestConfig_BucketsInConfigOrder(t *testing.T) {
	cfg := &Config{Accounts: []Account{
		{AK: "a", SK: "b", Buckets: []string{"ab", "cd"}},
		{AK: "c", SK: "d", Buckets: []string{"ef"}},
	}}
	if got, err := cfg.buckets(""); err != nil || strings.Join(got, ",") != "ab,cd,ef" {
		t.Errorf("buckets(\"\") = %v, %v; want [ab cd ef]", got, err)
	}
	if got, err := cfg.buckets("cd"); err != nil || strings.Join(got, ",") != "cd" {
		t.Errorf("buckets(\"cd\") = %v, %v; want [cd]", got, err)
	}
	if _, err := cfg.buckets("gh"); err == nil || !strings.Contains(err.Error(), `bucket "gh" is not listed in accounts`) {
		t.Errorf("buckets(\"gh\") error = %v, want one naming the bucket", err)
	}
}

// TestLoadConfig_VerifyBackupMetadata — the read-back of the backup object's
// metadata is on unless the config turns it off.
func TestLoadConfig_VerifyBackupMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		want       bool
	}{
		{"absent", "", true},
		{"on", "verify_backup_metadata: true\n", true},
		{"off", "verify_backup_metadata: false\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [ab, cd, ef]\n" + tc.yaml
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatalf("LoadConfig: %v", err)
			}
			if cfg.VerifyBackupMetadata != tc.want {
				t.Errorf("VerifyBackupMetadata = %t, want %t", cfg.VerifyBackupMetadata, tc.want)
			}
		})
	}
}

func TestPrintConfigNamesTheVerifyBackupMetadataSwitch(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{VerifyBackupMetadata: true}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    verify_backup_metadata: true\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}

// TestLoadConfig_SigV4CollapseSpaces — the signature collapses the
// consecutive spaces of a header value unless the config turns it off.
func TestLoadConfig_SigV4CollapseSpaces(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		want       bool
	}{
		{"absent", "", true},
		{"on", "sigv4_collapse_spaces: true\n", true},
		{"off", "sigv4_collapse_spaces: false\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [ab, cd, ef]\n" + tc.yaml
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatalf("LoadConfig: %v", err)
			}
			if cfg.SigV4CollapseSpaces != tc.want {
				t.Errorf("SigV4CollapseSpaces = %t, want %t", cfg.SigV4CollapseSpaces, tc.want)
			}
		})
	}
}

func TestPrintConfigNamesTheSigV4CollapseSpacesSwitch(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{SigV4CollapseSpaces: true}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    sigv4_collapse_spaces: true\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}

// TestLoadConfig_SigV4SignContentHeaders — the six standard content headers
// of a backup upload take part in the signature unless the config turns it off.
func TestLoadConfig_SigV4SignContentHeaders(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		want       bool
	}{
		{"absent", "", true},
		{"on", "sigv4_sign_content_headers: true\n", true},
		{"off", "sigv4_sign_content_headers: false\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cfg.yaml")
			content := "endpoints:\n  - 10.0.0.1:9000\naccounts:\n  - ak: x\n    sk: y\n    buckets: [ab, cd, ef]\n" + tc.yaml
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatalf("LoadConfig: %v", err)
			}
			if cfg.SigV4SignContentHeaders != tc.want {
				t.Errorf("SigV4SignContentHeaders = %t, want %t", cfg.SigV4SignContentHeaders, tc.want)
			}
		})
	}
}

func TestPrintConfigNamesTheSigV4SignContentHeadersSwitch(t *testing.T) {
	var buf bytes.Buffer
	printConfig(&buf, "cfg.yaml", &Config{SigV4SignContentHeaders: true}, "bkt", "", "", "", "", "", "", "", "")
	if want := "\n    sigv4_sign_content_headers: true\n"; !strings.Contains(buf.String(), want) {
		t.Errorf("config snapshot missing %q\nfull:\n%s", want, buf.String())
	}
}
