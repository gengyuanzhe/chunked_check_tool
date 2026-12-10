package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The settings a small test upload needs are the three a storage always
// asks for; everything else has a value that works.
func TestLoadConfigFillsTheDefaults(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if want := []string{"127.0.0.1:9100"}; strings.Join(cfg.Endpoints, ",") != strings.Join(want, ",") {
		t.Errorf("endpoints = %v, want %v", cfg.Endpoints, want)
	}
	if cfg.Scheme != "http" {
		t.Errorf("scheme = %q, want http", cfg.Scheme)
	}
	if cfg.Prefix != "aws-chunked/" {
		t.Errorf("prefix = %q, want aws-chunked/", cfg.Prefix)
	}
	if cfg.ObjectSize != 200*1024 {
		t.Errorf("object_size = %d, want %d", cfg.ObjectSize, 200*1024)
	}
	if cfg.Count != 1 {
		t.Errorf("count = %d, want 1", cfg.Count)
	}
}

func TestLoadConfigKeepsWhatIsSet(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, ""+
		"endpoints:\n  - 10.0.0.1:8080\n  - 10.0.0.2:8080\n"+
		"scheme: https\nak: a\nsk: b\nprefix: test\nobject_size: 5\ncount: 3\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Scheme != "https" || cfg.ObjectSize != 5 || cfg.Count != 3 || len(cfg.Endpoints) != 2 {
		t.Errorf("scheme=%q object_size=%d count=%d endpoints=%v: the settings in the file were not kept",
			cfg.Scheme, cfg.ObjectSize, cfg.Count, cfg.Endpoints)
	}
	// A prefix is a directory: the key names start with it as written.
	if cfg.Prefix != "test/" {
		t.Errorf("prefix = %q, want test/", cfg.Prefix)
	}
}

// Each of these leaves the tool unable to do what was asked, so it stops
// before sending anything rather than upload something else.
func TestLoadConfigRejectsWhatItCannotWorkWith(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	cases := []struct{ name, yaml, wantErr string }{
		{"no endpoints", "ak: a\nsk: b\n", "endpoints"},
		{"a scheme that is neither http nor https", "endpoints:\n  - 127.0.0.1:9100\nscheme: HTTPS\nak: a\nsk: b\n", "scheme"},
		{"no access key", "endpoints:\n  - 127.0.0.1:9100\nsk: b\n", "ak"},
		{"no secret key", "endpoints:\n  - 127.0.0.1:9100\nak: a\n", "sk"},
		{"an empty object", good + "object_size: 0\n", "object_size"},
		{"a negative object size", good + "object_size: -1\n", "object_size"},
		{"no object at all", good + "count: 0\n", "count"},
		{"a negative count", good + "count: -3\n", "count"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := LoadConfig(writeConfig(t, c.yaml))
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("LoadConfig error = %v, want one that names %s", err, c.wantErr)
			}
		})
	}
}

func TestLoadConfigReportsAnUnreadableFile(t *testing.T) {
	_, err := LoadConfig(filepath.Join(t.TempDir(), "missing.yaml"))
	if err == nil {
		t.Fatal("LoadConfig of a missing file returned no error")
	}
}

// The config is echoed at the start of a run. The secret key stays out of
// it, and the access key is shown only by its ends.
func TestConfigLinesHideTheKeys(t *testing.T) {
	cfg := &Config{
		Endpoints: []string{"10.0.0.1:8080"}, Scheme: "https", AK: "ABCDEFGHIJKLMNOPQRST", SK: "0123456789abcdef",
		Prefix: "p/", ObjectSize: 4096, Count: 2,
	}
	got := strings.Join(configLines(cfg), "\n")
	if strings.Contains(got, cfg.SK) {
		t.Errorf("the config echo prints the secret key:\n%s", got)
	}
	if strings.Contains(got, cfg.AK) {
		t.Errorf("the config echo prints the whole access key:\n%s", got)
	}
	for _, want := range []string{"10.0.0.1:8080", "https", "p/", "4096", "count"} {
		if !strings.Contains(got, want) {
			t.Errorf("the config echo does not name %q:\n%s", want, got)
		}
	}
}
