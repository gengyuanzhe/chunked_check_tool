package main

import (
	"net/http"
	"net/http/httptest"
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
