// backup_verify.go — what a backup reads back from the backup object and
// compares with what it uploaded.
package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// verifyMismatch is a difference between what the upload carried and what
// the backup object holds. It is not a request error: the node answered.
type verifyMismatch struct {
	what, source, backup string
}

func (m *verifyMismatch) Error() string {
	return fmt.Sprintf("verify: %s: source %s, backup %s", m.what, m.source, m.backup)
}

// verifyBackupObject reads the backup object's content headers, its tags
// (when readTags is set: the source's HEAD counted tags) and its access
// permissions back, and compares them with what the upload carried. A request
// error is returned as it came; a difference is a *verifyMismatch.
func (c *BackupChecker) verifyBackupObject(ctx context.Context, key string, meta UploadMeta, tags []Tag, readTags bool, acl []byte, policy *types.AccessControlPolicy) error {
	head, err := c.backupS3.HeadObject(ctx, key)
	if err != nil {
		return err
	}
	if err := verifyContentHeaders(meta, head); err != nil {
		return err
	}
	if readTags {
		got, err := c.backupS3.GetObjectTagging(ctx, key)
		if err != nil {
			return err
		}
		if err := verifyTags(tags, got); err != nil {
			return err
		}
	}
	gotACL, gotPolicy, err := c.backupS3.GetObjectACL(ctx, key)
	if err != nil {
		return err
	}
	return verifyACL(acl, policy, gotACL, gotPolicy)
}

// verifyContentHeaders compares the seven content headers the upload
// carried with the backup object's HEAD answer. A header the upload did not
// carry is not compared: the storage's default is not a difference. The user
// metadata must be the same map.
func verifyContentHeaders(want UploadMeta, got ObjectHead) error {
	for _, f := range []struct{ name, want, got string }{
		{"content type", want.ContentType, got.ContentType},
		{"cache control", want.CacheControl, got.CacheControl},
		{"content disposition", want.ContentDisposition, got.ContentDisposition},
		{"content encoding", want.ContentEncoding, got.ContentEncoding},
		{"content language", want.ContentLanguage, got.ContentLanguage},
		{"expires", want.Expires, got.Expires},
		{"website redirect location", want.WebsiteRedirectLocation, got.WebsiteRedirectLocation},
	} {
		if f.want != "" && f.want != f.got {
			return &verifyMismatch{what: f.name, source: strconv.Quote(f.want), backup: strconv.Quote(f.got)}
		}
	}
	return verifyUserMetadata(want.Metadata, got.Metadata)
}

func verifyUserMetadata(want, got map[string]string) error {
	if maps.Equal(want, got) {
		return nil
	}
	return &verifyMismatch{what: "user metadata", source: fmt.Sprint(want), backup: fmt.Sprint(got)}
}

// verifyTags compares the tags as name-to-value maps: the order does not
// matter, a missing, extra or different pair does.
// verifyTags compares the tags as lists of name-value pairs: the order does
// not matter, a missing, extra or different pair does. A name that appears
// twice is compared pair by pair.
func verifyTags(want, got []Tag) error {
	if len(want) == len(got) {
		as, bs := slices.Clone(want), slices.Clone(got)
		slices.SortFunc(as, compareTags)
		slices.SortFunc(bs, compareTags)
		if slices.Equal(as, bs) {
			return nil
		}
	}
	return &verifyMismatch{what: "tags", source: tagList(want), backup: tagList(got)}
}

func compareTags(a, b Tag) int {
	if c := strings.Compare(a.Key, b.Key); c != 0 {
		return c
	}
	return strings.Compare(a.Value, b.Value)
}

func tagList(tags []Tag) string {
	parts := make([]string, len(tags))
	for i, t := range tags {
		parts[i] = strconv.Quote(t.Key + "=" + t.Value)
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// verifyACL compares the access permissions. The same bytes pass. Otherwise
// the parsed policies must agree on the owner's ID and on every grant (the
// grantee's type, ID, URI and e-mail, and the permission), in any order.
// Display names are filled in by the storage and are not compared.
func verifyACL(wantRaw []byte, want *types.AccessControlPolicy, gotRaw []byte, got *types.AccessControlPolicy) error {
	if len(gotRaw) == 0 {
		return &verifyMismatch{what: "access permissions", source: fmt.Sprintf("%d bytes", len(wantRaw)), backup: "an empty answer"}
	}
	if bytes.Equal(wantRaw, gotRaw) {
		return nil
	}
	if want == nil || got == nil {
		return &verifyMismatch{
			what:   "access permissions (the bytes differ and an answer was not parsed)",
			source: fmt.Sprintf("%d bytes", len(wantRaw)),
			backup: fmt.Sprintf("%d bytes", len(gotRaw)),
		}
	}
	if aclOwner(want) != aclOwner(got) || !slices.Equal(aclGrants(want), aclGrants(got)) {
		return &verifyMismatch{what: "access permissions", source: describeACL(want), backup: describeACL(got)}
	}
	return nil
}

func aclOwner(p *types.AccessControlPolicy) string {
	if p.Owner == nil {
		return ""
	}
	return aws.ToString(p.Owner.ID)
}

// aclGrants renders every grant as one string and sorts them, so that two
// lists with the same grants in another order are equal.
func aclGrants(p *types.AccessControlPolicy) []string {
	grants := make([]string, 0, len(p.Grants))
	for _, g := range p.Grants {
		var kind, id, uri, email string
		if g.Grantee != nil {
			kind = string(g.Grantee.Type)
			id = aws.ToString(g.Grantee.ID)
			uri = aws.ToString(g.Grantee.URI)
			email = aws.ToString(g.Grantee.EmailAddress)
		}
		grants = append(grants, strings.Join([]string{kind, id, uri, email, string(g.Permission)}, "|"))
	}
	slices.Sort(grants)
	return grants
}

func describeACL(p *types.AccessControlPolicy) string {
	return fmt.Sprintf("owner %s grants %v", aclOwner(p), aclGrants(p))
}
