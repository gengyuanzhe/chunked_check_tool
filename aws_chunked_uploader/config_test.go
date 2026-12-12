package main

import (
	"bytes"
	"encoding/xml"
	"maps"
	"os"
	"path/filepath"
	"strconv"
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

// The config.yaml shipped with the tool is a starting point for the
// user's own config, so the tool must be able to read it as it is, and it
// names every combination there is.
func TestTheShippedConfigTemplateLoads(t *testing.T) {
	cfg, err := LoadConfig("config.yaml")
	if err != nil {
		t.Fatalf("LoadConfig of the shipped config.yaml: %v", err)
	}
	if got, want := strings.Join(wayNames(cfg.uploadWays()), ","), strings.Join(wayNames(ways), ","); got != want {
		t.Errorf("the template uploads %s, want it to name every combination: %s", got, want)
	}
	if len(cfg.bodyBytes) == 0 {
		t.Error("the template names no content bytes")
	}
	if got, want := tagSetOf(t, cfg.taggingXML), map[string]string{"owner": "cct", "purpose": "post-test"}; !maps.Equal(got, want) {
		t.Errorf("the template gives a POST upload the tags %v, want %v", got, want)
	}
}

// content_bytes names the bytes an object's content is made of, each as
// the character itself or as 0x and two hex digits. A number written
// without quotes reaches the tool as its text, so it works as it is.
func TestLoadConfigContentBytes(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	cfg, err := LoadConfig(writeConfig(t, good+
		"content_bytes: [a, b, 1, 2, \"?\", 0xff, \"0X0D\", 0x80]\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := []byte{'a', 'b', '1', '2', '?', 0xff, 0x0d, 0x80}
	if !bytes.Equal(cfg.bodyBytes, want) {
		t.Errorf("content_bytes = % x, want % x", cfg.bodyBytes, want)
	}
}

// Left out, or written with nothing in it, the content is what it has
// always been: every byte value.
func TestLoadConfigWithoutContentBytes(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for _, yaml := range []string{good, good + "content_bytes: []\n", good + "content_bytes:\n"} {
		cfg, err := LoadConfig(writeConfig(t, yaml))
		if err != nil {
			t.Fatalf("LoadConfig of %q: %v", yaml, err)
		}
		if len(cfg.bodyBytes) != 0 {
			t.Errorf("LoadConfig of %q gave content bytes % x, want none", yaml, cfg.bodyBytes)
		}
	}
}

// An entry that is not exactly one byte stops the run before anything is
// sent, and the error names the entry as it was written.
func TestLoadConfigRejectsAContentByteThatIsNotOneByte(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for _, entry := range []string{"", "ab", "ff", "0d0a", "0x", "0x1", "0xfff", "0xzz", "255", "\r\n", "é", "\t "} {
		t.Run(strconv.Quote(entry), func(t *testing.T) {
			_, err := LoadConfig(writeConfig(t, good+"content_bytes: ["+strconv.Quote(entry)+"]\n"))
			if err == nil {
				t.Fatal("LoadConfig returned no error")
			}
			for _, want := range []string{"content_bytes", strconv.Quote(entry)} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %s:\n%v", want, err)
				}
			}
		})
	}
}

// An entry of several bytes, such as a character that takes more than one
// byte in the file, is reported with the bytes it holds, named as the
// entries to write. Asking for the character itself would not help: that
// is what was written.
func TestLoadConfigNamesTheBytesOfAnEntryWithSeveralBytes(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for entry, want := range map[string]string{
		"中":    `"中" is 3 bytes, and an entry is one byte: write its bytes as 0xe4, 0xb8, 0xad`,
		"\r\n": `"\r\n" is 2 bytes, and an entry is one byte: write its bytes as 0x0d, 0x0a`,
	} {
		_, err := LoadConfig(writeConfig(t, good+"content_bytes: ["+strconv.Quote(entry)+"]\n"))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("LoadConfig of %s: error = %v, want one that says %s", strconv.Quote(entry), err, want)
		}
	}
}

// A question mark without quotes is an empty key to YAML, not a byte, so
// it cannot be uploaded by accident.
func TestLoadConfigRejectsAnUnquotedQuestionMark(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	_, err := LoadConfig(writeConfig(t, good+"content_bytes:\n  - ?\n"))
	if err == nil {
		t.Fatal("LoadConfig of an unquoted ? returned no error")
	}
}

// ways names the combinations to upload, each as the SDK and the kind.
// Left out, every combination is uploaded; named, they are kept in the
// order of the file.
func TestLoadConfigWays(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	all := []string{"aws/unsigned-trailer", "minio/unsigned-trailer", "minio/signed", "minio/signed-trailer", "aws/post", "minio/post"}

	cfg, err := LoadConfig(writeConfig(t, good))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := wayNames(cfg.uploadWays()); strings.Join(got, ",") != strings.Join(all, ",") {
		t.Errorf("without ways, the combinations are %v, want %v", got, all)
	}

	cfg, err = LoadConfig(writeConfig(t, good+"ways:\n  - minio/signed\n  - aws/unsigned-trailer\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := wayNames(cfg.uploadWays()); strings.Join(got, ",") != "minio/signed,aws/unsigned-trailer" {
		t.Errorf("the combinations are %v, want them in the order of the file", got)
	}
}

// A combination the tool cannot upload stops the run before anything is
// sent, and the error says which combinations there are.
func TestLoadConfigRejectsAWayItCannotUpload(t *testing.T) {
	cases := []struct{ name, ways, bad string }{
		{"the AWS SDK with a signed kind", "ways:\n  - aws/signed\n", `"aws/signed"`},
		{"a kind without its SDK", "ways:\n  - signed\n", `"signed"`},
		{"an SDK without a kind", "ways:\n  - minio\n", `"minio"`},
		{"nothing at all", "ways:\n  - \"\"\n", `""`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := LoadConfig(writeConfig(t, "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"+c.ways))
			if err == nil {
				t.Fatal("LoadConfig returned no error")
			}
			for _, want := range []string{"ways", c.bad, "aws/unsigned-trailer, minio/unsigned-trailer, minio/signed, minio/signed-trailer, aws/post, minio/post"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %s:\n%v", want, err)
				}
			}
		})
	}
}

// The config echo says which bytes the content is made of.
func TestConfigLinesNameTheContentBytes(t *testing.T) {
	cfg := &Config{
		Endpoints: []string{"10.0.0.1:8080"}, Scheme: "https", AK: "ABCDEFGHIJKLMNOPQRST", SK: "0123456789abcdef",
		Prefix: "p/", ObjectSize: 4096, Count: 2, ContentBytes: []string{"a", "0xff"},
	}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "content_bytes: a, 0xff") {
		t.Errorf("the config echo does not name the content bytes:\n%s", got)
	}
	cfg.ContentBytes = nil
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "content_bytes: all byte values") {
		t.Errorf("the config echo does not say the content is every byte value:\n%s", got)
	}
}

// An entry that holds a character which would not show on a line, such as
// a line break, is shown quoted, so that every line of the output stays
// one line with the time at its start.
func TestConfigLinesQuoteAnEntryThatWouldBreakTheLine(t *testing.T) {
	cfg := &Config{
		Endpoints: []string{"10.0.0.1:8080"}, AK: "a", SK: "b",
		ContentBytes: []string{"a", "\r", "\n", " ", "0x0d", "?"},
	}
	for _, line := range configLines(cfg) {
		if strings.ContainsAny(line, "\r\n") {
			t.Errorf("a line of the config echo holds a line break: %q", line)
		}
	}
	want := `content_bytes: a, "\r", "\n", " ", 0x0d, ?`
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, want) {
		t.Errorf("the config echo does not show the entries as %s:\n%s", want, got)
	}
}

// tagging names the tags of a POST upload. Each pair becomes one Tag in
// the tagging field of the form. Their order is not fixed, so the tags are
// read back and compared as a set.
func TestLoadConfigTagging(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"+
		"tagging:\n  purpose: post test\n  owner: cct\n  version: 2\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := map[string]string{"owner": "cct", "purpose": "post test", "version": "2"}
	if got := tagSetOf(t, cfg.taggingXML); !maps.Equal(got, want) {
		t.Errorf("the tags are %v, want %v", got, want)
	}
}

// tagSetOf reads the tags back out of the tagging field of a POST upload.
func tagSetOf(t *testing.T, tagging string) map[string]string {
	t.Helper()
	var set xmlTagging
	if err := xml.Unmarshal([]byte(tagging), &set); err != nil {
		t.Fatalf("read the tags out of %s: %v", tagging, err)
	}
	got := map[string]string{}
	for _, tag := range set.TagSet {
		got[tag.Key] = tag.Value
	}
	return got
}

// Left out, or written with nothing in it, a POST upload carries no tag.
func TestLoadConfigWithoutTagging(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for _, yaml := range []string{good, good + "tagging: {}\n", good + "tagging:\n"} {
		cfg, err := LoadConfig(writeConfig(t, yaml))
		if err != nil {
			t.Fatalf("LoadConfig of %q: %v", yaml, err)
		}
		if cfg.taggingXML != "" {
			t.Errorf("LoadConfig of %q gave the tags %s, want none", yaml, cfg.taggingXML)
		}
	}
}

// A tag's name or value can hold a character that means something in XML.
// It is written escaped, so that it reads back as that character.
func TestTaggingXMLEscapesItsCharacters(t *testing.T) {
	got := taggingXML(map[string]string{"a&b": "1 < 2"})
	want := "<Tagging><TagSet><Tag><Key>a&amp;b</Key><Value>1 &lt; 2</Value></Tag></TagSet></Tagging>"
	if got != want {
		t.Errorf("taggingXML = %s, want %s", got, want)
	}
}

// The config echo names the tags. A tag holding a character that would not
// show on a line of its own, such as a line break, is shown in quotes, as
// the bytes of content_bytes are.
func TestConfigLinesNameTheTags(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, Tagging: map[string]string{"purpose": "post test", "owner": "cct"}}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "tagging: owner=cct, purpose=post test") {
		t.Errorf("the config echo does not name the tags:\n%s", got)
	}
	cfg.Tagging = map[string]string{"note": "two\nlines"}
	for _, line := range configLines(cfg) {
		if strings.ContainsAny(line, "\r\n") {
			t.Errorf("a line of the config echo holds a line break: %q", line)
		}
	}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, `tagging: "note=two\nlines"`) {
		t.Errorf("the tag with a line break is not shown quoted:\n%s", got)
	}
	cfg.Tagging = nil
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "tagging: none") {
		t.Errorf("the config echo does not say there are no tags:\n%s", got)
	}
}

// The echo separates the tags with a comma and shows each as name=value.
// A tag holding a comma, or a character that some viewers of logs show as
// a line break, would not read back as one tag, so it is shown in quotes.
func TestConfigLinesQuoteATagThatWouldNotReadBackAsOne(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, Tagging: map[string]string{"note": "x, y", "owner": "cct"}}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, `tagging: "note=x, y", owner=cct`) {
		t.Errorf("a tag holding a comma is not shown in quotes:\n%s", got)
	}
	for _, sep := range []rune{0x2028, 0x2029, 0x85} {
		cfg.Tagging = map[string]string{"note": "two" + string(sep) + "lines"}
		got := strings.Join(configLines(cfg), "\n")
		if strings.ContainsRune(got, sep) {
			t.Errorf("the echo shows U+%04X as it is:\n%q", sep, got)
		}
		if !strings.Contains(got, `tagging: "note=two`) {
			t.Errorf("a tag holding U+%04X is not shown in quotes:\n%q", sep, got)
		}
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
