package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestWriteListFailedMarkerFormat — WriteListFailed(prefix, marker) writes
// `prefix|marker` to list_failed.txt; empty marker writes just `prefix`.
// -resume-list parses these lines and feeds (prefix, marker) back into BFS.
func TestWriteListFailedMarkerFormat(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: false}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)

	// First page failed: no marker → single field.
	o.WriteListFailed("data/2026/", "")
	// Later page failed: marker from previous successful page.
	o.WriteListFailed("data/2027/", "abc123marker")
	// Another first-page failure.
	o.WriteListFailed("data/2028/", "")

	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "list_failed.txt"))
	if err != nil {
		t.Fatalf("read list_failed.txt: %v", err)
	}
	want := "data/2026/\ndata/2027/\x1fabc123marker\ndata/2028/\n"
	if string(data) != want {
		t.Errorf("list_failed.txt = %q, want %q", string(data), want)
	}
}

// TestWriteListFailedPipePrefixEscaped — a prefix containing '|' (legal in
// S3 keys) is now safely escapable: the line lands in list_failed.txt with
// the pipe percent-encoded, and no invalid_keys diversion exists anymore.
func TestWriteListFailedPipePrefixEscaped(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: false}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)

	o.WriteListFailed("data/a|b/", "markerX")

	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	listData, _ := os.ReadFile(filepath.Join(dir, "list_failed.txt"))
	if got, want := string(listData), "data/a%7Cb/\x1fmarkerX\n"; got != want {
		t.Errorf("list_failed.txt = %q, want %q", got, want)
	}
}

// TestParseResumeListLine — parse one line of list_failed.txt back into
// (prefix, marker). Covers both single-field (first page failed) and
// two-field (later page failed) shapes.
func TestParseResumeListLine(t *testing.T) {
	cases := []struct {
		line   string
		prefix string
		marker string
	}{
		// handwritten plain prefixes (nothing to escape) keep working
		{"data/2026/", "data/2026/", ""},
		{"data/2027/\x1fabc123", "data/2027/", "abc123"},
		{"data/2028/\x1f", "data/2028/", ""},
		// tool-written lines, server fields escaped. The first is in the
		// form written until 2026-11-30 ('/' as %2F); it still loads.
		{"data%2F2027%2F\x1ftok%7Cen", "data/2027/", "tok|en"},
		{"dir+one/\x1ftok%7Cen", "dir one/", "tok|en"},
		{"dir%0Asub\x1f", "dir\nsub", ""},
	}
	for _, c := range cases {
		e, err := parseResumeListLine(c.line)
		if err != nil {
			t.Errorf("parseResumeListLine(%q) err: %v", c.line, err)
			continue
		}
		if e.prefix != c.prefix || e.marker != c.marker {
			t.Errorf("parseResumeListLine(%q) = {%q, %q}, want {%q, %q}",
				c.line, e.prefix, e.marker, c.prefix, c.marker)
		}
	}
}

// TestParseResumeListLineEmpty — empty line is a LEGAL root-prefix failure
// record (prefix=="", marker==""), not an error. Whitespace-only lines are
// errors: WriteListFailed never emits them, so they indicate a manually
// corrupted file.
func TestParseResumeListLineEmpty(t *testing.T) {
	// "" is legal: root prefix failed on first page.
	e, err := parseResumeListLine("")
	if err != nil {
		t.Errorf("parseResumeListLine(\"\") err: %v (empty line is a legal root-prefix entry)", err)
	}
	if e.prefix != "" || e.marker != "" {
		t.Errorf("parseResumeListLine(\"\") = {%q, %q}, want {\"\", \"\"}", e.prefix, e.marker)
	}
	// Whitespace-only lines are errors (manually corrupted file).
	for _, line := range []string{"   ", "\t"} {
		if _, err := parseResumeListLine(line); err == nil {
			t.Errorf("parseResumeListLine(%q) should error on whitespace-only line", line)
		}
	}
}

// TestParseResumeListLineDecodeFailure — a stray %XX escape in a field (a
// manually mangled file, not tool output) fails loudly at the input
// boundary instead of silently mis-decoding.
func TestParseResumeListLineDecodeFailure(t *testing.T) {
	for _, line := range []string{"bad%zz\x1ftok", "good%2Fp\x1fbad%qq"} {
		if _, err := parseResumeListLine(line); err == nil {
			t.Errorf("parseResumeListLine(%q) should error on invalid escape", line)
		}
	}
}

// TestResumeListRoundTrip — WriteListFailed output parses back into the
// exact (prefix, marker) pair, including pipe/newline/\x1f-bearing values
// that the old '|' format could not carry.
func TestResumeListRoundTrip(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: false}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)

	cases := []struct{ prefix, marker string }{
		{"data/2026/", ""},
		{"", ""},
		{"weird|prefix/", "tok\n1"},
		{"pfx\x1funit/", "tok%2Fpipe"},
	}
	for _, c := range cases {
		o.WriteListFailed(c.prefix, c.marker)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	stats := NewStats()
	entries, err := readResumeList(filepath.Join(dir, "list_failed.txt"), o, stats)
	if err != nil {
		t.Fatalf("readResumeList: %v", err)
	}
	if len(entries) != len(cases) {
		t.Fatalf("got %d entries, want %d", len(entries), len(cases))
	}
	for i, c := range cases {
		if entries[i].prefix != c.prefix || entries[i].marker != c.marker {
			t.Errorf("entries[%d] = {%q, %q}, want {%q, %q}", i, entries[i].prefix, entries[i].marker, c.prefix, c.marker)
		}
	}
}

// TestReadResumeListEndToEnd — write a list_failed.txt file, then
// readResumeList parses all lines and returns entries.
//
// NOTE: list_failed.txt is assumed to be written by WriteListFailed, which
// routes prefix-with-| lines to invalid_keys.txt. So every line in
// list_failed.txt has prefix without |, and SplitN("|", 2) is unambiguous.
// Manually editing list_failed.txt to inject a prefix with | would silently
// mis-split (the | would be treated as the separator), but that's a contract
// violation outside the tool's responsibility.
func TestReadResumeListEndToEnd(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OutputDir: dir, IsCheck: false}
	o, _ := NewOutput(cfg, "test-bkt", FileInputNone)

	// Write the resume-list file manually (simulating a prior run's output).
	resumePath := filepath.Join(dir, "list_failed.txt")
	content := "data/2026/\ndata/2027/\x1fmarkerABC\ndata/2028/\x1fmarkerDEF\n"
	if err := os.WriteFile(resumePath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	stats := NewStats()
	entries, err := readResumeList(resumePath, o, stats)
	if err != nil {
		t.Fatalf("readResumeList: %v", err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}

	if len(entries) != 3 {
		t.Fatalf("got %d entries, want 3", len(entries))
	}
	if entries[0].prefix != "data/2026/" || entries[0].marker != "" {
		t.Errorf("entries[0] = {%q, %q}, want {%q, %q}",
			entries[0].prefix, entries[0].marker, "data/2026/", "")
	}
	if entries[1].prefix != "data/2027/" || entries[1].marker != "markerABC" {
		t.Errorf("entries[1] = {%q, %q}, want {%q, %q}",
			entries[1].prefix, entries[1].marker, "data/2027/", "markerABC")
	}
	if entries[2].prefix != "data/2028/" || entries[2].marker != "markerDEF" {
		t.Errorf("entries[2] = {%q, %q}, want {%q, %q}",
			entries[2].prefix, entries[2].marker, "data/2028/", "markerDEF")
	}
}
