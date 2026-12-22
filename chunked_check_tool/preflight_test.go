package main

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// makeHeadBucketServer returns an httptest.Server that responds to the S3
// GetBucketLocation probe and the HEAD bucket call. status is the HTTP status
// the HEAD bucket call returns.
func makeHeadBucketServer(t *testing.T, status int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// S3 GetBucketLocation: the SDK's HeadBucket first calls
		// GET /<bucket>?location= to detect the region.
		if r.URL.RawQuery == "location=" {
			w.Header().Set("Content-Type", "application/xml")
			w.Write([]byte(`<LocationConstraint>us-east-1</LocationConstraint>`))
			return
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestPreflightProbeSuccess(t *testing.T) {
	srv := makeHeadBucketServer(t, 200)
	host := strings.TrimPrefix(srv.URL, "http://")
	cfg := &Config{
		Endpoints: []string{host},
		Scheme:    "http",
		AK:        "testak",
		SK:        "testsk",
	}
	if err := preflightProbeEndpoint(cfg, "testbucket", host); err != nil {
		t.Errorf("expected no error for 200, got: %v", err)
	}
}

func TestPreflightProbeWrongCredentials(t *testing.T) {
	srv := makeHeadBucketServer(t, 403)
	host := strings.TrimPrefix(srv.URL, "http://")
	cfg := &Config{
		Endpoints: []string{host},
		Scheme:    "http",
		AK:        "wrongak",
		SK:        "wrongsk",
	}
	err := preflightProbeEndpoint(cfg, "testbucket", host)
	if err == nil {
		t.Error("expected error for 403, got nil")
	}
	if !strings.Contains(err.Error(), "failed") {
		t.Errorf("error should mention failure: %v", err)
	}
}

func TestPreflightProbeBucketNotFound(t *testing.T) {
	srv := makeHeadBucketServer(t, 404)
	host := strings.TrimPrefix(srv.URL, "http://")
	cfg := &Config{
		Endpoints: []string{host},
		Scheme:    "http",
		AK:        "testak",
		SK:        "testsk",
	}
	err := preflightProbeEndpoint(cfg, "nosuchbucket", host)
	if err == nil {
		t.Error("expected error for 404, got nil")
	}
}

func TestPreflightProbeServerError(t *testing.T) {
	srv := makeHeadBucketServer(t, 500)
	host := strings.TrimPrefix(srv.URL, "http://")
	cfg := &Config{
		Endpoints: []string{host},
		Scheme:    "http",
		AK:        "testak",
		SK:        "testsk",
	}
	err := preflightProbeEndpoint(cfg, "testbucket", host)
	if err == nil {
		t.Error("expected error for 500, got nil")
	}
}

// TestPreflightCheckStrictStopsOnOneEndpointThatDoesNotAnswer — the check
// before the first bucket an execution works on asks every endpoint, and
// one that does not answer fails it although the others answer.
func TestPreflightCheckStrictStopsOnOneEndpointThatDoesNotAnswer(t *testing.T) {
	live := makeHeadBucketServer(t, 200)
	defer live.Close()
	cfg := &Config{Endpoints: []string{addressOf(live), "127.0.0.1:1"}, Scheme: "http", AK: "testak", SK: "testsk"}
	if err := preflightCheck(cfg, "testbucket"); err == nil || !strings.Contains(err.Error(), "endpoint 127.0.0.1:1 failed") {
		t.Fatalf("preflightCheck error = %v, want the endpoint that does not answer to fail the check", err)
	}
}

// TestPreflightCheckTolerantGoesOnWhenAnEndpointAnswers — the check before
// any later bucket goes on when an endpoint answers; the one that does not
// is named in the log.
func TestPreflightCheckTolerantGoesOnWhenAnEndpointAnswers(t *testing.T) {
	live := makeHeadBucketServer(t, 200)
	defer live.Close()
	cfg := &Config{Endpoints: []string{addressOf(live), "127.0.0.1:1"}, Scheme: "http", AK: "testak", SK: "testsk", preflightTolerant: true}
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	if err := preflightCheck(cfg, "testbucket"); err != nil {
		t.Fatalf("preflightCheck: %v; an endpoint answers", err)
	}
	if !strings.Contains(logged.String(), "preflight: endpoint 127.0.0.1:1 failed") {
		t.Errorf("the log does not name the endpoint that does not answer:\n%s", logged.String())
	}
}

// TestPreflightCheckTolerantFailsWhenNoEndpointAnswers — with no endpoint
// answering, the check fails as the strict one does, and a refusal is
// reported before a missing answer.
func TestPreflightCheckTolerantFailsWhenNoEndpointAnswers(t *testing.T) {
	refusing := makeHeadBucketServer(t, 403)
	defer refusing.Close()
	cfg := &Config{Endpoints: []string{"127.0.0.1:1", addressOf(refusing)}, Scheme: "http", AK: "testak", SK: "testsk", preflightTolerant: true}
	if err := preflightCheck(cfg, "testbucket"); err == nil || extractHTTPStatusCode(err) != 403 {
		t.Fatalf("preflightCheck error = %v, want the refusal of the endpoint that answers", err)
	}
	cfg.Endpoints = []string{"127.0.0.1:1", "127.0.0.1:1"}
	if err := preflightCheck(cfg, "testbucket"); err == nil {
		t.Fatal("preflightCheck returned no error although no endpoint answers")
	}
}

func TestPreflightProbeConnectionRefused(t *testing.T) {
	cfg := &Config{
		Endpoints:    []string{"127.0.0.1:1"},
		Scheme:       "http",
		AK:           "testak",
		SK:           "testsk",
		DialTimeout:  2,
	}
	err := preflightProbeEndpoint(cfg, "testbucket", "127.0.0.1:1")
	if err == nil {
		t.Error("expected error for connection refused, got nil")
	}
}
