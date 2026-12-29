package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// readsWithoutATimeoutOfTheirOwn lists, file by file, the functions that
// issue a LIST, a HEAD or a GET, the three that read an object's tags and
// access permissions or write the latter, and the HEAD bucket of the check
// before a bucket.
var readsWithoutATimeoutOfTheirOwn = []struct {
	file  string
	funcs []string
}{
	{"s3client.go", []string{
		"ListPage", "listPageOnce",
		"HeadObject", "headObjectOnce",
		"RangeGet", "RangeGetAt", "rangeGetAtOnce",
		"DownloadRange", "downloadRangeOnce",
		"GetObjectTagging", "GetObjectACL", "PutObjectACL",
	}},
	{"main.go", []string{"preflightProbeEndpoint"}},
}

// TestReadsCarryNoTimeoutOfTheirOwn — LIST, HEAD and GET are bounded by
// response_header_timeout alone, the one setting the operator controls. A
// read that grew a timeout of its own would not honor it: a hard-coded 30s
// used to cut HEAD and GET at 30s although 12s were configured (three
// attempts of 12s come to 36s), and a hard-coded 10s cut the HEAD bucket of
// the check before a bucket at 10s although dial_timeout was set higher for
// a name lookup that takes longer. The reads' source is inspected, because
// showing it by waiting would take half a minute per read.
func TestReadsCarryNoTimeoutOfTheirOwn(t *testing.T) {
	fset := token.NewFileSet()
	for _, group := range readsWithoutATimeoutOfTheirOwn {
		file, err := parser.ParseFile(fset, group.file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]bool{}
		for _, n := range group.funcs {
			want[n] = true
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || !want[fn.Name.Name] {
				continue
			}
			delete(want, fn.Name.Name)
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "WithTimeout" || sel.Sel.Name == "WithDeadline") {
					t.Errorf("%s sets a timeout of its own (%s at %s): reads are bounded by response_header_timeout alone",
						fn.Name.Name, sel.Sel.Name, fset.Position(sel.Pos()))
				}
				return true
			})
		}
		for name := range want {
			t.Errorf("%s no longer has a function named %s; update readsWithoutATimeoutOfTheirOwn in this test", group.file, name)
		}
	}
}

// TestHeadAndRangeGetTimeOutOnANodeThatNeverAnswers — HEAD and the range
// GET of a check are bounded by response_header_timeout, like LIST: on a
// node that accepts the request and never answers they are cut off once it
// has passed, and the error is returned to the caller as it came.
func TestHeadAndRangeGetTimeOutOnANodeThatNeverAnswers(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // never answer; return once the client gives up
	}))
	t.Cleanup(hung.Close)
	const timeout = 200 * time.Millisecond
	// A client bound to the hung node. Each read gets a fresh one, bound
	// there again.
	onHung := func() *S3Client {
		client, err := NewAWSClient(strings.TrimPrefix(hung.URL, "http://"), "ak", "sk", false, 0, timeout)
		if err != nil {
			t.Fatal(err)
		}
		return NewS3Client(client, "srcbucket", NewStats(), &Config{})
	}

	// The deadline is only a backstop against a broken timeout hanging the
	// test: the cut must come from response_header_timeout, long before it.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w := onHung()
	start := time.Now()
	if _, err := w.HeadObject(ctx, "k"); err == nil {
		t.Fatal("the HEAD was answered by a node that never answers: it must be cut off")
	}
	if d := time.Since(start); d > 8*time.Second {
		t.Errorf("HEAD took %v: it was not cut off by response_header_timeout (%v), only by the test's backstop", d, timeout)
	}

	w = onHung()
	start = time.Now()
	if _, err := w.RangeGetAt(ctx, "k", 0, 128); err == nil {
		t.Fatal("the range GET was answered by a node that never answers: it must be cut off")
	}
	if d := time.Since(start); d > 8*time.Second {
		t.Errorf("the range GET took %v: it was not cut off by response_header_timeout (%v), only by the test's backstop", d, timeout)
	}
}
