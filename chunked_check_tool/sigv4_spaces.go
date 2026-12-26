// sigv4_spaces.go — the storage's switch: whether the signature is computed
// over header values whose consecutive spaces are collapsed.
package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const sigV4Algorithm = "AWS4-HMAC-SHA256"

// sigV4Options returns the API options a client is built with: none while the
// signature collapses consecutive spaces (the SigV4 rule, and the storage's
// default), the one option below for a storage that keeps them.
func sigV4Options(collapse bool, sk string) []func(*middleware.Stack) error {
	if collapse {
		return nil
	}
	return []func(*middleware.Stack) error{withoutSpaceCollapsing(sk)}
}

// withoutSpaceCollapsing adds a middleware right behind the SDK's signer. It
// leaves every request the SDK signed untouched, and recomputes the signature
// of the few whose signed header values the SDK's cleaning would change.
func withoutSpaceCollapsing(sk string) func(*middleware.Stack) error {
	return func(stack *middleware.Stack) error {
		return stack.Finalize.Insert(&keepSpacesSigner{sk: sk}, "Signing", middleware.After)
	}
}

type keepSpacesSigner struct{ sk string }

func (m *keepSpacesSigner) ID() string { return "KeepHeaderSpaces" }

func (m *keepSpacesSigner) HandleFinalize(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
	if req, ok := in.Request.(*smithyhttp.Request); ok {
		resignWithoutCollapsing(req.Request, m.sk)
	}
	return next.HandleFinalize(ctx, in)
}

// resignWithoutCollapsing replaces the signature of a signed request when the
// SDK's cleaning of a signed header value would have changed it: the storage
// computes the signature over the value as it arrived, its edges trimmed. A
// request whose signed values need no cleaning, or whose Authorization header
// is not a SigV4 one this function can read, is left as it is. It mirrors
// the SDK's signer (aws/signer/v4, the version in go.mod) apart from the
// cleaning of the values; check it again after an SDK upgrade.
func resignWithoutCollapsing(r *http.Request, sk string) {
	credential, scope, signedHeaders, ok := parseSigV4Authorization(r.Header.Get("Authorization"))
	amzDate, payloadHash := r.Header.Get("X-Amz-Date"), r.Header.Get("X-Amz-Content-Sha256")
	if !ok || len(amzDate) < 8 || payloadHash == "" {
		return
	}
	values := make([]string, len(signedHeaders))
	changed := false
	for i, name := range signedHeaders {
		values[i] = signedHeaderValue(r, name)
		if sdkCleanedValue(values[i]) != values[i] {
			changed = true
		}
	}
	if !changed {
		return
	}
	var canonicalHeaders strings.Builder
	for i, name := range signedHeaders {
		canonicalHeaders.WriteString(name)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(strings.TrimSpace(values[i]))
		canonicalHeaders.WriteByte('\n')
	}
	canonicalRequest := strings.Join([]string{
		r.Method,
		sigV4Path(r.URL),
		sigV4Query(r.URL.Query()),
		canonicalHeaders.String(),
		strings.Join(signedHeaders, ";"),
		payloadHash,
	}, "\n")
	sum := sha256.Sum256([]byte(canonicalRequest))
	scopeParts := strings.Split(scope, "/") // date/region/service/aws4_request
	key := hmacSHA256([]byte("AWS4"+sk), amzDate[:8])
	key = hmacSHA256(key, scopeParts[1])
	key = hmacSHA256(key, scopeParts[2])
	key = hmacSHA256(key, "aws4_request")
	stringToSign := strings.Join([]string{sigV4Algorithm, amzDate, scope, hex.EncodeToString(sum[:])}, "\n")
	r.Header.Set("Authorization", sigV4Algorithm+" Credential="+credential+
		", SignedHeaders="+strings.Join(signedHeaders, ";")+
		", Signature="+hex.EncodeToString(hmacSHA256(key, stringToSign)))
}

// parseSigV4Authorization returns the credential (access key and scope, as
// the header spells it), the scope alone and the signed header names of an
// `AWS4-HMAC-SHA256 Credential=…, SignedHeaders=…, Signature=…` header.
func parseSigV4Authorization(auth string) (credential, scope string, signedHeaders []string, ok bool) {
	rest, ok := strings.CutPrefix(auth, sigV4Algorithm+" ")
	if !ok {
		return "", "", nil, false
	}
	var signed string
	for _, field := range strings.Split(rest, ", ") {
		switch {
		case strings.HasPrefix(field, "Credential="):
			cred := strings.TrimPrefix(field, "Credential=")
			i := strings.Index(cred, "/")
			if i < 0 {
				return "", "", nil, false
			}
			credential, scope = cred, cred[i+1:]
		case strings.HasPrefix(field, "SignedHeaders="):
			signed = strings.TrimPrefix(field, "SignedHeaders=")
		}
	}
	if len(strings.Split(scope, "/")) != 4 || signed == "" {
		return "", "", nil, false
	}
	return credential, scope, strings.Split(signed, ";"), true
}

// signedHeaderValue returns what the SDK signs for one header name: several
// values are joined with commas.
func signedHeaderValue(r *http.Request, name string) string {
	switch name {
	case "host":
		if r.Host != "" {
			return r.Host
		}
		return r.URL.Host
	case "content-length":
		if r.ContentLength > 0 {
			return strconv.FormatInt(r.ContentLength, 10)
		}
	}
	return strings.Join(r.Header.Values(name), ",")
}

// sdkCleanedValue is what the SDK signs for a header value: its edges
// trimmed, runs of spaces folded into one.
func sdkCleanedValue(v string) string {
	return strings.TrimSpace(strings.Join(strings.FieldsFunc(v, func(r rune) bool { return r == ' ' }), " "))
}

// sigV4Path is the canonical path: the escaped path as sent. S3 signs it as
// it is (the client sets DisableURIPathEscaping), which this mirrors.
func sigV4Path(u *url.URL) string {
	if p := u.EscapedPath(); p != "" {
		return p
	}
	return "/"
}

// sigV4Query is the canonical query string: every name and value encoded on
// its own, then sorted by the encoded name and value.
func sigV4Query(values url.Values) string {
	encode := func(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }
	type pair struct{ name, value string }
	pairs := make([]pair, 0, len(values))
	for name, vs := range values {
		for _, v := range vs {
			pairs = append(pairs, pair{encode(name), encode(v)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].name != pairs[j].name {
			return pairs[i].name < pairs[j].name
		}
		return pairs[i].value < pairs[j].value
	})
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.name + "=" + p.value
	}
	return strings.Join(parts, "&")
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}
