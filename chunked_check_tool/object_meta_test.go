package main

import (
	"reflect"
	"testing"
)

// TestEncodeTagging — the value of x-amz-tagging: name and value each
// url.QueryEscape with a space written as %20, joined with "&" in the order
// given; an empty name or value keeps its empty side.
func TestEncodeTagging(t *testing.T) {
	cases := []struct {
		name string
		tags []Tag
		want string
	}{
		{"nil", nil, ""},
		{"one tag", []Tag{{"env", "prod"}}, "env=prod"},
		{"order kept", []Tag{{"env", "prod"}, {"owner", "team-a"}}, "env=prod&owner=team-a"},
		{"space in name", []Tag{{"team a", "x"}}, "team%20a=x"},
		{"space in value", []Tag{{"name", "team a"}}, "name=team%20a"},
		{"plus in value", []Tag{{"plus", "a+b"}}, "plus=a%2Bb"},
		{"ampersand in value", []Tag{{"amp", "a&b"}}, "amp=a%26b"},
		{"equals sign in value", []Tag{{"eq", "x=y"}}, "eq=x%3Dy"},
		{"slash in value", []Tag{{"path", "a/b"}}, "path=a%2Fb"},
		{"non-ASCII value", []Tag{{"note", "备份"}}, "note=%E5%A4%87%E4%BB%BD"},
		{"empty name", []Tag{{"", "v"}}, "=v"},
		{"empty value", []Tag{{"k", ""}}, "k="},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := encodeTagging(c.tags); got != c.want {
				t.Errorf("encodeTagging(%v) = %q, want %q", c.tags, got, c.want)
			}
		})
	}
}

// TestUploadMeta — the upload of a backup object carries the eight content
// items of the HEAD answer as they are, and the tags encoded; the aws-chunked
// token of Content-Encoding is dropped.
func TestUploadMeta(t *testing.T) {
	head := ObjectHead{
		ETag:                    "0123456789abcdef0123456789abcdef",
		Size:                    11,
		ContentType:             "image/jpeg",
		CacheControl:            "max-age=3600",
		ContentDisposition:      `attachment; filename="a.jpg"`,
		ContentEncoding:         "x-test",
		ContentLanguage:         "zh-CN",
		Expires:                 "0",
		WebsiteRedirectLocation: "/index.html",
		Metadata:                map[string]string{"batch": "20261220"},
	}
	want := UploadMeta{
		ContentType:             "image/jpeg",
		CacheControl:            "max-age=3600",
		ContentDisposition:      `attachment; filename="a.jpg"`,
		ContentEncoding:         "x-test",
		ContentLanguage:         "zh-CN",
		Expires:                 "0",
		WebsiteRedirectLocation: "/index.html",
		Metadata:                map[string]string{"batch": "20261220"},
		Tagging:                 "env=prod&owner=team-a",
	}
	if got := uploadMeta(head, []Tag{{"env", "prod"}, {"owner", "team-a"}}); !reflect.DeepEqual(got, want) {
		t.Errorf("uploadMeta(head, tags) = %+v, want %+v", got, want)
	}

	// The aws-chunked token never reaches the upload; the other tokens do,
	// with the spacing they had.
	for _, c := range []struct{ in, want string }{
		{"aws-chunked", ""},
		{"gzip,aws-chunked", "gzip"},
		{"AWS-Chunked", ""},
		{"x-test", "x-test"},
		{"zstd, identity, gzip", "zstd, identity, gzip"},
		{"gzip, aws-chunked", "gzip"},
		{"gzip,aws-chunked, br", "gzip, br"},
		{"aws-chunked, gzip", "gzip"},
	} {
		head.ContentEncoding = c.in
		if got := uploadMeta(head, nil).ContentEncoding; got != c.want {
			t.Errorf("uploadMeta with Content-Encoding %q = %q, want %q", c.in, got, c.want)
		}
	}

	// Every other header the upload carries is the HEAD answer's value as it
	// is, commas and the spaces around them included.
	const list = "first, second,  third"
	for _, f := range []struct {
		name string
		set  func(*ObjectHead, string)
		read func(UploadMeta) string
	}{
		{"ContentType", func(h *ObjectHead, v string) { h.ContentType = v }, func(m UploadMeta) string { return m.ContentType }},
		{"CacheControl", func(h *ObjectHead, v string) { h.CacheControl = v }, func(m UploadMeta) string { return m.CacheControl }},
		{"ContentDisposition", func(h *ObjectHead, v string) { h.ContentDisposition = v }, func(m UploadMeta) string { return m.ContentDisposition }},
		{"ContentLanguage", func(h *ObjectHead, v string) { h.ContentLanguage = v }, func(m UploadMeta) string { return m.ContentLanguage }},
		{"Expires", func(h *ObjectHead, v string) { h.Expires = v }, func(m UploadMeta) string { return m.Expires }},
		{"WebsiteRedirectLocation", func(h *ObjectHead, v string) { h.WebsiteRedirectLocation = v }, func(m UploadMeta) string { return m.WebsiteRedirectLocation }},
	} {
		h := ObjectHead{}
		f.set(&h, list)
		if got := f.read(uploadMeta(h, nil)); got != list {
			t.Errorf("%s = %q, want the HEAD answer's value %q", f.name, got, list)
		}
	}
	h := ObjectHead{Metadata: map[string]string{"note": list}}
	if got := uploadMeta(h, nil).Metadata["note"]; got != list {
		t.Errorf("user metadata note = %q, want the HEAD answer's value %q", got, list)
	}
}
