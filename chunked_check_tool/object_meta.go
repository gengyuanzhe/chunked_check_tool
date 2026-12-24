// object_meta.go — what a HEAD request says about an object besides its
// bytes.
package main

import (
	"net/url"
	"strings"
)

// ObjectHead is the answer of one HEAD request: the object's ETag (quotes
// stripped), its size, the content headers, the user metadata and the number
// of its tags.
type ObjectHead struct {
	ETag                    string
	Size                    int64
	ContentType             string
	CacheControl            string
	ContentDisposition      string
	ContentEncoding         string
	ContentLanguage         string
	Expires                 string
	WebsiteRedirectLocation string
	Metadata                map[string]string
	TagCount                *int32 // nil when the answer has no x-amz-tagging-count
}

// Tag is one tag of an object.
type Tag struct{ Key, Value string }

// UploadMeta is what an upload request carries besides the bytes: the
// object's content headers, its user metadata and its tags. An empty field
// is left out of the request.
type UploadMeta struct {
	ContentType             string
	CacheControl            string
	ContentDisposition      string
	ContentEncoding         string
	ContentLanguage         string
	Expires                 string // sent as it is
	WebsiteRedirectLocation string
	Metadata                map[string]string
	Tagging                 string // the value of x-amz-tagging, "" for none
}

// encodeTagging turns tags into the value of x-amz-tagging: name and value
// each escaped as a tag field, joined with "&" in the order given.
func encodeTagging(tags []Tag) string {
	pairs := make([]string, 0, len(tags))
	for _, t := range tags {
		pairs = append(pairs, tagField(t.Key)+"="+tagField(t.Value))
	}
	return strings.Join(pairs, "&")
}

// tagField percent-encodes one tag name or value. url.QueryEscape writes a
// space as "+"; a tag's space goes out as "%20" (a literal "+" is already
// "%2B" after QueryEscape, so it is left alone).
func tagField(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// uploadMeta is what the upload of a backup object carries: the content
// headers and the metadata of the HEAD answer as they are, the tags encoded.
// The aws-chunked token is dropped from Content-Encoding.
func uploadMeta(head ObjectHead, tags []Tag) UploadMeta {
	return UploadMeta{
		ContentType:             head.ContentType,
		CacheControl:            head.CacheControl,
		ContentDisposition:      head.ContentDisposition,
		ContentEncoding:         contentEncodingWithoutChunked(head.ContentEncoding),
		ContentLanguage:         head.ContentLanguage,
		Expires:                 head.Expires,
		WebsiteRedirectLocation: head.WebsiteRedirectLocation,
		Metadata:                head.Metadata,
		Tagging:                 encodeTagging(tags),
	}
}

// contentEncodingWithoutChunked drops the aws-chunked token from a
// Content-Encoding value: it says how the original request was sent, not how
// the content is encoded, and the backup upload sends the bytes raw. The
// tokens left are joined with commas; nothing left means no header is sent.
func contentEncodingWithoutChunked(v string) string {
	kept := make([]string, 0, 2)
	for _, token := range strings.Split(v, ",") {
		token = strings.TrimSpace(token)
		if strings.EqualFold(token, "aws-chunked") {
			continue
		}
		kept = append(kept, token)
	}
	return strings.Join(kept, ",")
}
