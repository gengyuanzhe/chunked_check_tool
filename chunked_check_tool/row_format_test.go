package main

import (
	"fmt"
	"net/url"
	"strings"
	"testing"
)

// TestEscapeServerFieldIsTheS3Encoding — the rule a server field (key,
// prefix, marker, ETag) is written with into every record file, byte by
// byte. It is the encoding S3 uses for encoding-type=url: measured on AWS
// and on minio on 2026-11-30, and read in minio's source (s3URLEncode,
// cmd/api-utils.go, RELEASE.2025-09-06T17-38-46Z). Letters, digits and
// - _ . / * stay as they are, a space becomes '+', and every other byte
// becomes %XX in upper-case hex. The kept set is spelled out here so that
// the test does not lean on the function's own predicate.
func TestEscapeServerFieldIsTheS3Encoding(t *testing.T) {
	const kept = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_./*"
	for b := 0; b < 256; b++ {
		c := string([]byte{byte(b)})
		want := c
		if b == ' ' {
			want = "+"
		} else if !strings.Contains(kept, c) {
			want = fmt.Sprintf("%%%02X", b)
		}
		if got := escapeServerField(c); got != want {
			t.Errorf("byte %#02x: escaped to %q, want %q", b, got, want)
		}
	}

	// What the servers answered for these names, copied from the listings of
	// 2026-11-30 (a LIST with encoding-type=url). AWS (ap-northeast-2) and
	// minio answered each of the first seventeen with the same bytes.
	for _, c := range []struct{ name, want string }{
		{"100% done.txt", "100%25+done.txt"},
		{"a+b c.txt", "a%2Bb+c.txt"},
		{"dir one/four.bin", "dir+one/four.bin"},
		{"dir one/sub dir/five.txt", "dir+one/sub+dir/five.txt"},
		{"dir one/two three.txt", "dir+one/two+three.txt"},
		{"dir two.txt", "dir+two.txt"},
		{"dir%pct/seven.txt", "dir%25pct/seven.txt"},
		{"dir*star/nine.txt", "dir*star/nine.txt"},
		{"dir+plus/six.txt", "dir%2Bplus/six.txt"},
		{"dir~tilde/eight.txt", "dir%7Etilde/eight.txt"},
		{"mix/a+b c~d*e.txt", "mix/a%2Bb+c%7Ed*e.txt"},
		{"plain.txt", "plain.txt"},
		{"star*key.txt", "star*key.txt"},
		{"tilde~key.txt", "tilde%7Ekey.txt"},
		{"tom & jerry.txt", "tom+%26+jerry.txt"},
		{"x%2Fy.txt", "x%252Fy.txt"},
		{"x+y.txt", "x%2By.txt"},
		// minio only answered these (AWS was not asked for them). The last
		// one has control characters: a listing without encoding-type=url
		// cannot carry them and comes back as broken XML.
		{"p!\"#$%&'()*+,-.:;<=>?@[\\]^_`{|}~q", `p%21%22%23%24%25%26%27%28%29*%2B%2C-.%3A%3B%3C%3D%3E%3F%40%5B%5C%5D%5E_%60%7B%7C%7D%7Eq`},
		{"p/q", "p/q"},
		{"p q", "p+q"},
		{"中文 キー café", "%E4%B8%AD%E6%96%87+%E3%82%AD%E3%83%BC+caf%C3%A9"},
		{"ctl\x1f\x7f\t\x01q", "ctl%1F%7F%09%01q"},
	} {
		if got := escapeServerField(c.name); got != c.want {
			t.Errorf("escapeServerField(%q) = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestEscapeServerFieldDiffersFromQueryEscapeInThreeBytes — until
// 2026-11-30 the tool wrote server fields with Go's url.QueryEscape. The
// two rules differ for '/', '*' and '~' only: QueryEscape escapes the
// first two and keeps the third; S3 keeps the first two and escapes the
// third.
func TestEscapeServerFieldDiffersFromQueryEscapeInThreeBytes(t *testing.T) {
	for b := 0; b < 256; b++ {
		c := string([]byte{byte(b)})
		differ := escapeServerField(c) != url.QueryEscape(c)
		if want := strings.ContainsRune("*/~", rune(b)); differ != want {
			t.Errorf("byte %#02x: differs from QueryEscape = %v, want %v", b, differ, want)
		}
	}
}

// TestEscapeServerFieldReadsBack — what the tool writes, the tool reads.
// The reading side is url.QueryUnescape and did not change: it restores
// the original for every byte, so Python's unquote_plus and Java's
// URLDecoder, which follow the same rule, give other tools the original
// name as well.
func TestEscapeServerFieldReadsBack(t *testing.T) {
	var all strings.Builder
	for b := 0; b < 256; b++ {
		all.WriteByte(byte(b))
	}
	for _, s := range []string{
		all.String(),
		"dir one/two*three~four+fif%.bin",
		"e4da3b7fbbce2345d7772b0674a318d5-3",
		"中文 キー café",
		"ctl\x1f\x7f\t\x01q",
	} {
		back, err := url.QueryUnescape(escapeServerField(s))
		if err != nil || back != s {
			t.Errorf("escapeServerField(%q) = %q: reads back as %q (err %v), want the original", s, escapeServerField(s), back, err)
		}
	}
}

// TestReadersAcceptBothEscapings — files written before 2026-11-30 hold the
// url.QueryEscape form, files written since hold the S3 form. The three
// readers decode with the unchanged url.QueryUnescape, so a row of either
// form gives the same key, prefix and marker: result files and journals of
// either version load.
func TestReadersAcceptBothEscapings(t *testing.T) {
	const etag = "0123456789abcdef0123456789abcdef-2"
	const key = "dir one/two*three~.txt"
	for _, c := range []struct{ name, old, new string }{
		{"key", "dir+one%2Ftwo%2Athree~.txt", "dir+one/two*three%7E.txt"},
	} {
		for _, form := range []string{c.old, c.new} {
			backup, err := parseMixedLine("bkt\x1f"+form+"\x1f"+etag+"\x1f0\x1f5", "bkt", 1)
			if err != nil || backup.Key != key {
				t.Errorf("a multipart row whose %s is %q reads as %q (err %v), want %q", c.name, form, backup.Key, err, key)
			}
			verify, err := parseMultipartLine("bkt\x1f"+form+"\x1f"+etag+"\x1f0\x1f5", "bkt", 1)
			if err != nil || verify.Key != key {
				t.Errorf("a multipart row whose %s is %q reads as %q (err %v), want %q", c.name, form, verify.Key, err, key)
			}
			ev, err := parseJournalLine("discovered\x1f" + form)
			if err != nil || ev.Prefix != key {
				t.Errorf("a journal row whose prefix is %q reads as %q (err %v), want %q", form, ev.Prefix, err, key)
			}
			entry, err := parseResumeListLine(form)
			if err != nil || entry.prefix != key {
				t.Errorf("a list_failed row whose prefix is %q reads as %q (err %v), want %q", form, entry.prefix, err, key)
			}
		}
	}
	// The marker of a cursor row is a key too, so it gets both spellings.
	for _, c := range []struct{ name, old, new string }{
		{"marker", "dir+one%2Ftwo%2Athree~.txt", "dir+one/two*three%7E.txt"},
	} {
		for _, form := range []string{c.old, c.new} {
			ev, err := parseJournalLine("cursor\x1fp/\x1f" + form)
			if err != nil || ev.Marker != key {
				t.Errorf("a cursor row whose %s is %q reads as %q (err %v), want %q", c.name, form, ev.Marker, err, key)
			}
			ev, err = parseJournalLine("listed\x1fp/\x1f" + form + "\x1f" + form)
			if err != nil || ev.Marker != key || ev.Next != key {
				t.Errorf("a listed row whose %ss are %q reads as %q / %q (err %v), want %q", c.name, form, ev.Marker, ev.Next, err, key)
			}
			entry, err := parseResumeListLine("p/\x1f" + form)
			if err != nil || entry.marker != key {
				t.Errorf("a list_failed row whose %s is %q reads as %q (err %v), want %q", c.name, form, entry.marker, err, key)
			}
		}
	}
}

// TestEscapeServerFieldPlainNameAllocatesNothing — most keys are made of
// letters, digits and - _ . / only (a path under a directory), and none of
// those is escaped. Such a name is written as it is, without building a
// copy: a row costs no allocation for its key (AGENTS.md invariant 11).
func TestEscapeServerFieldPlainNameAllocatesNothing(t *testing.T) {
	const key = "data/2026/01/file_01.bin"
	if got := escapeServerField(key); got != key {
		t.Fatalf("escapeServerField(%q) = %q, want the name unchanged", key, got)
	}
	if n := testing.AllocsPerRun(1000, func() { _ = escapeServerField(key) }); n != 0 {
		t.Errorf("escapeServerField(%q) allocates %v time(s) per call, want 0", key, n)
	}
}
