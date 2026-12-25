// backup_verify_test.go — what the read-back of the backup object compares.
package main

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// wantMismatch fails unless err is a difference between the upload and the
// backup object, not a request error.
func wantMismatch(t *testing.T, err error) {
	t.Helper()
	var m *verifyMismatch
	if !errors.As(err, &m) {
		t.Fatalf("err = %v, want a difference", err)
	}
}

func headOf(m UploadMeta) ObjectHead {
	return ObjectHead{
		ContentType:             m.ContentType,
		CacheControl:            m.CacheControl,
		ContentDisposition:      m.ContentDisposition,
		ContentEncoding:         m.ContentEncoding,
		ContentLanguage:         m.ContentLanguage,
		Expires:                 m.Expires,
		WebsiteRedirectLocation: m.WebsiteRedirectLocation,
		Metadata:                m.Metadata,
	}
}

func TestVerifyContentHeadersComparesOnlyWhatWasUploaded(t *testing.T) {
	full := UploadMeta{
		ContentType:             "image/jpeg",
		CacheControl:            "max-age=3600",
		ContentDisposition:      `attachment; filename="a.jpg"`,
		ContentEncoding:         "gzip",
		ContentLanguage:         "zh-CN",
		Expires:                 "0",
		WebsiteRedirectLocation: "/index.html",
	}
	if err := verifyContentHeaders(full, headOf(full)); err != nil {
		t.Errorf("the same values: %v", err)
	}
	for _, f := range []struct {
		name   string
		change func(*ObjectHead)
	}{
		{"content type", func(h *ObjectHead) { h.ContentType = "text/plain" }},
		{"cache control", func(h *ObjectHead) { h.CacheControl = "no-cache" }},
		{"content disposition", func(h *ObjectHead) { h.ContentDisposition = "inline" }},
		{"content encoding", func(h *ObjectHead) { h.ContentEncoding = "aws-chunked" }},
		{"content language", func(h *ObjectHead) { h.ContentLanguage = "en" }},
		{"expires", func(h *ObjectHead) { h.Expires = "Thu, 22 Oct 2026 07:28:00 GMT" }},
		{"website redirect location", func(h *ObjectHead) { h.WebsiteRedirectLocation = "/other.html" }},
	} {
		t.Run(f.name, func(t *testing.T) {
			got := headOf(full)
			f.change(&got)
			wantMismatch(t, verifyContentHeaders(full, got))
		})
	}
	t.Run("a header the upload did not carry", func(t *testing.T) {
		want := UploadMeta{ContentType: "image/jpeg"}
		got := ObjectHead{ContentType: "image/jpeg", CacheControl: "no-cache", ContentEncoding: "identity"}
		if err := verifyContentHeaders(want, got); err != nil {
			t.Errorf("the storage's defaults for the other headers: %v", err)
		}
	})
}

func TestVerifyUserMetadataNeedsTheSameMap(t *testing.T) {
	for _, tc := range []struct {
		name       string
		want, got  map[string]string
		difference bool
	}{
		{"the same entries", map[string]string{"batch": "20261220", "note": "x"}, map[string]string{"note": "x", "batch": "20261220"}, false},
		{"none and an empty map", nil, map[string]string{}, false},
		{"an entry the backup object lacks", map[string]string{"batch": "20261220"}, nil, true},
		{"an entry the upload did not carry", nil, map[string]string{"batch": "20261220"}, true},
		{"a different value", map[string]string{"batch": "20261220"}, map[string]string{"batch": "20261221"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyUserMetadata(tc.want, tc.got)
			if tc.difference {
				wantMismatch(t, err)
			} else if err != nil {
				t.Errorf("err = %v, want nil", err)
			}
		})
	}
}

func TestVerifyTagsIgnoresOrder(t *testing.T) {
	tags := []Tag{{Key: "env", Value: "prod"}, {Key: "owner", Value: "team a"}}
	for _, tc := range []struct {
		name       string
		want, got  []Tag
		difference bool
	}{
		{"the same pairs in another order", tags, []Tag{{Key: "owner", Value: "team a"}, {Key: "env", Value: "prod"}}, false},
		{"none on both sides", nil, nil, false},
		{"the same name twice, in another order", []Tag{{Key: "k", Value: "a"}, {Key: "k", Value: "b"}}, []Tag{{Key: "k", Value: "b"}, {Key: "k", Value: "a"}}, false},
		{"a pair the backup object lacks", tags, tags[:1], true},
		{"a pair the upload did not carry", tags[:1], tags, true},
		{"a different value", tags, []Tag{{Key: "env", Value: "staging"}, {Key: "owner", Value: "team a"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyTags(tc.want, tc.got)
			if tc.difference {
				wantMismatch(t, err)
			} else if err != nil {
				t.Errorf("err = %v, want nil", err)
			}
		})
	}
}

func TestVerifyACLAcceptsEqualBytesOrEqualStructure(t *testing.T) {
	grant := func(id, display string, perm types.Permission) types.Grant {
		return types.Grant{
			Grantee:    &types.Grantee{Type: types.Type("CanonicalUser"), ID: aws.String(id), DisplayName: aws.String(display)},
			Permission: perm,
		}
	}
	policy := func(owner, display string, grants ...types.Grant) *types.AccessControlPolicy {
		return &types.AccessControlPolicy{Owner: &types.Owner{ID: aws.String(owner), DisplayName: aws.String(display)}, Grants: grants}
	}
	ownerGrant := grant("owner-id", "the owner as the source names it", types.PermissionFullControl)
	readGrant := grant("other-id", "the other as the source names it", types.PermissionRead)
	source := policy("owner-id", "the owner as the source names it", ownerGrant, readGrant)

	t.Run("the same bytes", func(t *testing.T) {
		if err := verifyACL(srcACL, source, srcACL, source); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})
	t.Run("other bytes, the same structure", func(t *testing.T) {
		// the grants in another order, other display names, other bytes
		backup := policy("owner-id", "the owner as the backup names it",
			grant("other-id", "the other as the backup names it", types.PermissionRead),
			grant("owner-id", "the owner as the backup names it", types.PermissionFullControl))
		if err := verifyACL(srcACL, source, []byte("<other/>"), backup); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})
	for _, tc := range []struct {
		name   string
		backup *types.AccessControlPolicy
	}{
		{"another owner", policy("someone-else", "the owner as the backup names it", ownerGrant, readGrant)},
		{"a grant the backup object lacks", policy("owner-id", "the owner as the backup names it", ownerGrant)},
		{"another permission", policy("owner-id", "the owner as the backup names it", ownerGrant, grant("other-id", "the other as the backup names it", types.PermissionWrite))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantMismatch(t, verifyACL(srcACL, source, []byte("<other/>"), tc.backup))
		})
	}
	t.Run("other bytes and an answer that was not parsed", func(t *testing.T) {
		wantMismatch(t, verifyACL(srcACL, source, []byte("<other/>"), nil))
	})
	t.Run("an empty answer for the backup object", func(t *testing.T) {
		wantMismatch(t, verifyACL(srcACL, source, nil, nil))
	})
}
