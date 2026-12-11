package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

// A POST upload carries the tags twice: as the tagging field of the form,
// and in the policy, which the storage checks the field against. Both SDKs
// sign such a policy.
func TestAPostUploadCarriesItsTagsInTheFormAndInThePolicy(t *testing.T) {
	const tagging = "<Tagging><TagSet><Tag><Key>owner</Key><Value>uploader test</Value></Tag></TagSet></Tagging>"
	for _, w := range ways[len(ways)-2:] {
		t.Run(w.sdk, func(t *testing.T) {
			srv, rec := newTestStorage(t, "http")
			up, err := newUploader(w.sdk, "http", "minioadmin", "minioadmin123")
			if err != nil {
				t.Fatalf("newUploader: %v", err)
			}
			if _, _, err := up.upload(context.Background(), srv.Listener.Addr().String(),
				"testbucket", "some/key", []byte("x"), kindPost, tagging); err != nil {
				t.Fatalf("upload: %v", err)
			}
			fields, _, _ := formParts(t, *rec)
			if fields["tagging"] != tagging {
				t.Errorf("the tagging field is %q, want %q", fields["tagging"], tagging)
			}
			policy, err := base64.StdEncoding.DecodeString(fields["policy"])
			if err != nil {
				t.Fatalf("the policy field does not hold base64: %v", err)
			}
			if !policySaysTaggingEquals(policy, tagging) {
				t.Errorf("the policy has no condition that tagging equals the tags:\n%s", policy)
			}
		})
	}
}

// policySaysTaggingEquals says whether a POST policy, as the base64 of its
// JSON decodes to, holds a condition that the tagging field equals tagging.
// A condition is written as an object, {"tagging": "<XML>"} by the AWS SDK
// for Go, or as a list, ["eq", "$tagging", "<XML>"] by minio-go.
func policySaysTaggingEquals(policy []byte, tagging string) bool {
	var doc struct {
		Conditions []any `json:"conditions"`
	}
	if json.Unmarshal(policy, &doc) != nil {
		return false
	}
	for _, c := range doc.Conditions {
		switch c := c.(type) {
		case map[string]any:
			if c["tagging"] == tagging {
				return true
			}
		case []any:
			if len(c) == 3 && c[0] == "eq" && c[1] == "$tagging" && c[2] == tagging {
				return true
			}
		}
	}
	return false
}

// The AWS SDK for Go makes no check of the tags of a POST upload. A tag
// minio-go refuses goes out all the same, and the storage decides.
func TestAwsPostSendsATagMinioGoRefuses(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	up, err := newUploader("aws", "http", "minioadmin", "minioadmin123")
	if err != nil {
		t.Fatalf("newUploader: %v", err)
	}
	_, wentOutAs, err := up.upload(context.Background(), srv.Listener.Addr().String(),
		"testbucket", "some/key", []byte("x"), kindPost, taggingXML(map[string]string{"owner": "R&D"}))
	if err != nil {
		t.Fatalf("an upload with a tag minio-go refuses: %v", err)
	}
	if wentOutAs != "POST" {
		t.Errorf("the upload went out as %s, want POST", wentOutAs)
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("%d requests reached the storage, want the one POST", got)
	}
}

// A redirect is not followed. The upload is reported as failed, and the
// form is not sent to the address the storage names.
func TestAPostUploadDoesNotFollowARedirect(t *testing.T) {
	for _, status := range []int{http.StatusMovedPermanently, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var elsewhere atomic.Int64 // requests that reached the address of the redirect
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				elsewhere.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(other.Close)
			var here atomic.Int64 // requests that reached the storage
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				here.Add(1)
				http.Redirect(w, r, other.URL+"/bucket", status)
			}))
			t.Cleanup(srv.Close)

			up, err := newUploader("aws", "http", "minioadmin", "minioadmin123")
			if err != nil {
				t.Fatalf("newUploader: %v", err)
			}
			_, _, err = up.upload(context.Background(), srv.Listener.Addr().String(),
				"testbucket", "some/key", []byte("x"), kindPost, "")
			if err == nil {
				t.Fatal("an upload the storage answered with a redirect returned no error")
			}
			if !strings.Contains(err.Error(), strconv.Itoa(status)) {
				t.Errorf("the error %q does not name the status %d of the answer", err, status)
			}
			if got := here.Load(); got != 1 {
				t.Errorf("%d requests reached the storage, want one", got)
			}
			if got := elsewhere.Load(); got != 0 {
				t.Errorf("the redirect was followed: %d requests reached the address it names", got)
			}
		})
	}
}

// A failed upload is reported on one line, as every upload is: each line of
// the report starts with the time. So the storage's answer, which can hold
// line breaks, goes into the error on one line. An answer with no body
// leaves the error at the status.
func TestAFailedPostUploadsErrorIsOneLine(t *testing.T) {
	const answer = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>\n  <Code>MalformedPOSTRequest</Code>\n</Error>\n"
	for _, c := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"an answer on several lines", http.StatusBadRequest, answer,
			`400 Bad Request: <?xml version="1.0" encoding="UTF-8"?> <Error> <Code>MalformedPOSTRequest</Code> </Error>`},
		{"an answer with no body", http.StatusServiceUnavailable, "", "503 Service Unavailable"},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
			}))
			t.Cleanup(srv.Close)
			up, err := newUploader("aws", "http", "minioadmin", "minioadmin123")
			if err != nil {
				t.Fatalf("newUploader: %v", err)
			}
			_, _, err = up.upload(context.Background(), srv.Listener.Addr().String(),
				"testbucket", "some/key", []byte("x"), kindPost, "")
			if err == nil {
				t.Fatal("an upload the storage did not take returned no error")
			}
			if err.Error() != c.want {
				t.Errorf("the error is %q, want %q", err, c.want)
			}
			if strings.ContainsAny(err.Error(), "\r\n") {
				t.Errorf("the error is on several lines, so the report line would be too:\n%s", err)
			}
		})
	}
}

// The two POST ways are named in the object's name like the other ways.
func TestPostWaysAreNamedAfterTheirSdk(t *testing.T) {
	if got, want := objectKey("aws-chunked/", ways[4], 1), "aws-chunked/aws_post_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	if got, want := objectKey("aws-chunked/", ways[5], 1), "aws-chunked/minio_post_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
}

// A storage that answers a POST upload without an ETag, as a 204 answer
// has none, gets the upload reported without one. The other uploads keep
// theirs.
func TestRunLeavesTheEtagOutWhenTheStorageGivesNone(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, ObjectSize: 10, Count: 1}
	up := &fakeUploader{noETagFor: kindPost}
	var lines []string
	if failed := run(context.Background(), cfg, "bkt", up, logLines(&lines)); failed != 0 {
		t.Fatalf("run reports %d failed uploads:\n%s", failed, strings.Join(lines, "\n"))
	}
	if !slices.Contains(lines, "ok aws_post_000000") {
		t.Errorf("the POST upload is not reported as its own line without an etag:\n%s", strings.Join(lines, "\n"))
	}
	if !slices.Contains(lines, `ok aws_unsigned-trailer_000000 etag="etag"`) {
		t.Errorf("an upload with an ETag is not reported with it:\n%s", strings.Join(lines, "\n"))
	}
}

// minio-go checks the tags of a POST upload itself, by the rules of AWS
// tags: their characters, their lengths and their number. A tag it refuses
// is reported without a request being made, and the error says which
// config field the tags came from and what the rules are: minio-go's own
// message blames the XML, which is the tool's and well-formed.
func TestMinioPostRefusesATagItsSdkRejectsWithoutSending(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	up, err := newUploader("minio", "http", "minioadmin", "minioadmin123")
	if err != nil {
		t.Fatalf("newUploader: %v", err)
	}
	for name, tagging := range map[string]string{
		"a value with a character AWS tags do not allow": taggingXML(map[string]string{"owner": "R&D"}),
		"eleven tags": taggingXML(map[string]string{
			"k0": "v", "k1": "v", "k2": "v", "k3": "v", "k4": "v", "k5": "v", "k6": "v", "k7": "v", "k8": "v", "k9": "v", "k10": "v",
		}),
	} {
		t.Run(name, func(t *testing.T) {
			requests.Store(0)
			_, _, err := up.upload(context.Background(), srv.Listener.Addr().String(),
				"testbucket", "some/key", []byte("x"), kindPost, tagging)
			if err == nil {
				t.Fatal("an upload with tags minio-go refuses returned no error")
			}
			for _, want := range []string{
				"tagging",               // the config field the tags came from
				"minio-go",              // who refuses them
				"+ - = . _ : / @",       // the characters a tag may hold beyond letters, digits and spaces
				"128", "256", "10 tags", // the limits
				"The XML you provided was not well-formed", // minio-go's own message, kept
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %q:\n%s", want, err)
				}
			}
			if got := requests.Load(); got != 0 {
				t.Errorf("%d requests reached the storage, want none", got)
			}
		})
	}
}

// run hands the configured tags to every upload. What an upload does with
// them is its uploader's business: only the POST kinds put them in the form.
func TestRunGivesTheConfiguredTagsToTheUploads(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, ObjectSize: 10, Count: 1, taggingXML: "<Tagging/>"}
	up := &fakeUploader{}
	run(context.Background(), cfg, "bkt", up, logLines(&[]string{}))
	if len(up.taggings) != len(ways) {
		t.Fatalf("%d uploads were made, want %d", len(up.taggings), len(ways))
	}
	for i, tagging := range up.taggings {
		if tagging != "<Tagging/>" {
			t.Errorf("upload %d was given the tags %q", i, tagging)
		}
	}
}
