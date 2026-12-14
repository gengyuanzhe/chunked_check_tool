package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// testAccounts is one account in the form the config asks for: the keys a
// and s, and the bucket testbucket.
const testAccounts = "accounts:\n  - ak: a\n    sk: s\n    buckets: [testbucket]\n"

func writeConfigFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadConfig_HappyPath(t *testing.T) {
	p := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
scheme: http
accounts:
  - ak: myak
    sk: mysk
    buckets: [testbucket]
list_type: 2
max_keys: 500
list_concurrency: 4
output_dir: ./out
`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListType != 2 {
		t.Errorf("ListType=%d want 2", cfg.ListType)
	}
	if cfg.ListConcurrency != 4 {
		t.Errorf("ListConcurrency=%d want 4", cfg.ListConcurrency)
	}
	if cfg.OutputDirTimestamp != true {
		t.Errorf("OutputDirTimestamp default should be true")
	}
	if cfg.Scheme != "http" {
		t.Errorf("Scheme=%q want http", cfg.Scheme)
	}
	// timestamp suffix applied to OutputDir
	if cfg.OutputDir == "./out" {
		t.Errorf("OutputDir not rewritten with timestamp suffix")
	}
	if !strings.HasPrefix(filepath.Base(cfg.OutputDir), "out_") {
		t.Errorf("OutputDir base=%q want out_<stamp>", filepath.Base(cfg.OutputDir))
	}
}

func TestLoadConfig_RejectsInvalidListType(t *testing.T) {
	for _, v := range []int{0, 3, -1} {
		body := "endpoints: [\"1.2.3.4:80\"]\n" + testAccounts + "list_type: " + strconv.Itoa(v) + "\n"
		p := writeConfigFile(t, body)
		_, err := LoadConfig(p)
		if err == nil {
			t.Errorf("list_type=%d: expected error, got nil", v)
		}
	}
}

func TestLoadConfig_OutputDirTimestampSiblingSuffix(t *testing.T) {
	p := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
accounts:
  - ak: a
    sk: s
    buckets: [testbucket]
list_type: 2
max_keys: 500
output_dir: ./out/
output_dir_timestamp: true
`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Base(cfg.OutputDir)
	// ./out/ → ./out_<stamp> (not ./out/_<stamp>)
	if filepath.Base(filepath.Dir(cfg.OutputDir)) != "." && filepath.Base(filepath.Dir(cfg.OutputDir)) != "out" {
		// On some platforms filepath.Dir("./out_<stamp>") = "."; accept either way.
	}
	if base == "out" || !strings.HasPrefix(base, "out_") {
		t.Errorf("OutputDir base=%q want out_<stamp>", base)
	}
}

func TestLoadConfig_OutputDirTimestampExplicitFalse(t *testing.T) {
	p := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
accounts:
  - ak: a
    sk: s
    buckets: [testbucket]
list_type: 2
max_keys: 500
output_dir: ./fixed
output_dir_timestamp: false
`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OutputDir != "./fixed" {
		t.Errorf("OutputDir=%q want ./fixed", cfg.OutputDir)
	}
}

func TestLoadConfig_UnknownFieldsIgnored(t *testing.T) {
	// 复用 chunked_check_tool 的 config.yaml 风格——本工具只读自己认识的字段。
	p := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
accounts:
  - ak: a
    sk: s
    buckets: [testbucket]
list_type: 2
max_keys: 500
unknown_field: whatever
is_check: true
multipart_check_mode: 1
`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatalf("unknown fields should be ignored: %v", err)
	}
	if cfg.ListType != 2 {
		t.Errorf("ListType=%d want 2", cfg.ListType)
	}
}

func TestLoadConfig_LatencyWindowDefault60(t *testing.T) {
	p := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
scheme: http
accounts:
  - ak: a
    sk: s
    buckets: [testbucket]
list_type: 2
max_keys: 500
`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LatencyWindowSec != 60 {
		t.Errorf("LatencyWindowSec default=%d, want 60", cfg.LatencyWindowSec)
	}
}

func TestLoadConfig_LatencyWindowExplicitAndNegative(t *testing.T) {
	p := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
scheme: http
accounts:
  - ak: a
    sk: s
    buckets: [testbucket]
list_type: 2
max_keys: 500
latency_window_sec: 30
`)
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LatencyWindowSec != 30 {
		t.Errorf("LatencyWindowSec=%d, want 30", cfg.LatencyWindowSec)
	}

	pBad := writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
scheme: http
accounts:
  - ak: a
    sk: s
    buckets: [testbucket]
list_type: 2
max_keys: 500
latency_window_sec: -1
`)
	if _, err := LoadConfig(pBad); err == nil {
		t.Errorf("expected error for latency_window_sec=-1")
	}
}

// accounts names every account with its keys and its buckets, in the order
// they are written. Keys written outside accounts are not read.
func TestLoadConfigAccounts(t *testing.T) {
	cfg, err := LoadConfig(writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
accounts:
  - ak: ak1
    sk: sk1
    buckets: [ab, cd, ef]
  - ak: ak2
    sk: sk2
    buckets: [gh]
list_type: 2
max_keys: 500
`))
	if err != nil {
		t.Fatal(err)
	}
	want := []Account{
		{AK: "ak1", SK: "sk1", Buckets: []string{"ab", "cd", "ef"}},
		{AK: "ak2", SK: "sk2", Buckets: []string{"gh"}},
	}
	if len(cfg.Accounts) != len(want) {
		t.Fatalf("LoadConfig read %d accounts, want %d", len(cfg.Accounts), len(want))
	}
	for i, w := range want {
		g := cfg.Accounts[i]
		if g.AK != w.AK || g.SK != w.SK || strings.Join(g.Buckets, ",") != strings.Join(w.Buckets, ",") {
			t.Errorf("account %d = %+v, want %+v", i, g, w)
		}
	}
	if cfg.AK != "" || cfg.SK != "" {
		t.Errorf("LoadConfig read the keys %q and %q from outside accounts", cfg.AK, cfg.SK)
	}
}

// An account list is refused when it is missing, when an account is not
// filled in, when a bucket is listed twice or when a bucket's name cannot be
// a directory name.
func TestLoadConfigRejectsBadAccounts(t *testing.T) {
	const head = "endpoints: [\"1.2.3.4:80\"]\nlist_type: 2\nmax_keys: 500\n"
	const one = "  - ak: a\n    sk: b\n    buckets: [ab]\n"
	cases := []struct{ name, yaml, want string }{
		{"no accounts", head + "ak: a\nsk: b\n", "accounts must have at least one entry"},
		{"no ak", head + "accounts:\n  - sk: b\n    buckets: [ab]\n", "accounts[0]: ak, sk and buckets are required"},
		{"no sk", head + "accounts:\n  - ak: a\n    buckets: [ab]\n", "accounts[0]: ak, sk and buckets are required"},
		{"no buckets", head + "accounts:\n  - ak: a\n    sk: b\n", "accounts[0]: ak, sk and buckets are required"},
		{"empty bucket name", head + "accounts:\n  - ak: a\n    sk: b\n    buckets: [\"\"]\n", `bucket "" cannot be used as a directory name`},
		{"a slash in a bucket name", head + "accounts:\n  - ak: a\n    sk: b\n    buckets: [a/b]\n", `bucket "a/b" cannot be used as a directory name`},
		{"a bucket named two dots", head + "accounts:\n  - ak: a\n    sk: b\n    buckets: [..]\n", `bucket ".." cannot be used as a directory name`},
		{"a bucket listed twice", head + "accounts:\n" + one + "  - ak: c\n    sk: d\n    buckets: [ab]\n", `bucket "ab" is listed more than once`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := LoadConfig(writeConfigFile(t, c.yaml))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("LoadConfig = %v, want an error that says %q", err, c.want)
			}
		})
	}
}

// forBucket gives a bucket the keys of its account and a directory of its own
// inside the directory of the run, and leaves the other settings as they are.
func TestConfigForBucket(t *testing.T) {
	cfg := &Config{
		OutputDir: "/out_20261214_103000", OutputDirTimestamp: true, ListType: 2,
		Accounts: []Account{
			{AK: "ak1", SK: "sk1", Buckets: []string{"ab", "cd"}},
			{AK: "ak2", SK: "sk2", Buckets: []string{"gh"}},
		},
	}
	got := cfg.forBucket("gh")
	if got.AK != "ak2" || got.SK != "sk2" {
		t.Errorf("forBucket(gh) has the keys %q and %q, want ak2 and sk2", got.AK, got.SK)
	}
	if got.OutputDir != "/out_20261214_103000/gh" || got.OutputDirTimestamp {
		t.Errorf("forBucket(gh) writes to %q with the timestamp on = %v, want /out_20261214_103000/gh and false", got.OutputDir, got.OutputDirTimestamp)
	}
	if got.ListType != 2 {
		t.Errorf("forBucket(gh) lost the other settings: list_type = %d, want 2", got.ListType)
	}
	if cfg.AK != "" || cfg.OutputDir != "/out_20261214_103000" {
		t.Errorf("forBucket changed the config it was called on")
	}
}

// buckets lists the buckets in the order of the config, or only the one asked
// for. A bucket that is not in the config is an error.
func TestConfigBuckets(t *testing.T) {
	cfg := &Config{Accounts: []Account{
		{Buckets: []string{"ab", "cd", "ef"}},
		{Buckets: []string{"gh"}},
	}}
	got, err := cfg.buckets("")
	if err != nil || strings.Join(got, ",") != "ab,cd,ef,gh" {
		t.Errorf("buckets(\"\") = %v, %v; want [ab cd ef gh] and no error", got, err)
	}
	got, err = cfg.buckets("gh")
	if err != nil || strings.Join(got, ",") != "gh" {
		t.Errorf("buckets(\"gh\") = %v, %v; want [gh] and no error", got, err)
	}
	if _, err := cfg.buckets("zz"); err == nil || !strings.Contains(err.Error(), `bucket "zz" is not listed in accounts`) {
		t.Errorf("buckets(\"zz\") = %v, want an error that says the bucket is not listed", err)
	}
}
