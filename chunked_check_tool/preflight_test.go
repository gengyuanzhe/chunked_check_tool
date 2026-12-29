package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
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

// netTimeout is an error the way the net package reports a timeout.
type netTimeout struct{ msg string }

func (e netTimeout) Error() string   { return e.msg }
func (e netTimeout) Timeout() bool   { return true }
func (e netTimeout) Temporary() bool { return true }

// TestPreflightProbeIsNotCutOffAfterTenSeconds — the check before a bucket
// has no limit of its own: a node that answers within response_header_timeout
// passes it, even when it takes longer than ten seconds.
func TestPreflightProbeIsNotCutOffAfterTenSeconds(t *testing.T) {
	if testing.Short() {
		t.Skip("waits eleven seconds")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "location=" {
			w.Header().Set("Content-Type", "application/xml")
			w.Write([]byte(`<LocationConstraint>us-east-1</LocationConstraint>`))
			return
		}
		select {
		case <-time.After(11 * time.Second):
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(200)
	}))
	t.Cleanup(srv.Close)
	host := addressOf(srv)
	cfg := &Config{Endpoints: []string{host}, Scheme: "http", AK: "testak", SK: "testsk", DialTimeout: 2, ResponseHeaderTimeout: 20}
	if err := preflightProbeEndpoint(cfg, "testbucket", host); err != nil {
		t.Errorf("a node that answers after eleven seconds failed the check: %v", err)
	}
}

// TestPreflightProbeSaysTheAnswerDidNotCome — a node that accepts the
// request and never answers fails the check once response_header_timeout has
// passed; the error says which step timed out, in front of the error as it
// came.
func TestPreflightProbeSaysTheAnswerDidNotCome(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // never answer; return once the client gives up
	}))
	t.Cleanup(hung.Close)
	cfg := &Config{Scheme: "http", AK: "testak", SK: "testsk", DialTimeout: 2, ResponseHeaderTimeout: 1}
	err := preflightProbeEndpoint(cfg, "testbucket", addressOf(hung))
	if err == nil {
		t.Fatal("a node that never answers passed the check")
	}
	for _, want := range []string{
		"endpoint " + addressOf(hung) + " failed",
		"it accepted the request and did not answer within response_header_timeout (1s)",
		"timeout awaiting response headers",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q:\n%s", want, err)
		}
	}
	if strings.Contains(err.Error(), "canceled, context deadline exceeded") {
		t.Errorf("the error hides what timed out behind the canceled request:\n%s", err)
	}
}

// TestProbeTimeoutStepNamesTheStep — each kind of timeout the check can end
// with is matched with the step that used up its limit; an error that is not
// a timeout gets none.
func TestProbeTimeoutStepNamesTheStep(t *testing.T) {
	cfg := &Config{DialTimeout: 10, ResponseHeaderTimeout: 30}
	for _, tc := range []struct {
		name, want string
		err        error
	}{
		{"name lookup",
			"its name lookup timed out (dial_timeout 10s covers the name lookup and the TCP connection)",
			&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "i/o timeout", Name: "obs.example.com", IsTimeout: true}}},
		{"connecting",
			"connecting to it timed out (dial_timeout 10s)",
			&net.OpError{Op: "dial", Net: "tcp", Err: netTimeout{"i/o timeout"}}},
		{"TLS handshake",
			"the TLS handshake timed out (its limit is fixed at 10s)",
			netTimeout{"net/http: TLS handshake timeout"}},
		{"the answer",
			"it accepted the request and did not answer within response_header_timeout (30s)",
			netTimeout{"net/http: timeout awaiting response headers"}},
		{"a refused connection",
			"",
			&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}},
		{"a name that does not exist",
			"",
			&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "obs.example.com", IsNotFound: true}}},
		{"another error",
			"",
			errors.New("x")},
	} {
		if got := probeTimeoutStep(tc.err, cfg); got != tc.want {
			t.Errorf("%s: probeTimeoutStep = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestPreflightProbeSaysTheNameLookupTimedOut — an endpoint given as a
// domain name whose lookup does not finish within dial_timeout fails the
// check; the error says that the name lookup is what timed out, in front of
// the error as it came.
func TestPreflightProbeSaysTheNameLookupTimedOut(t *testing.T) {
	// A name server that never answers stands in for a slow one: the
	// resolver's queries all go to it.
	silent, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { silent.Close() })
	go func() {
		buf := make([]byte, 512)
		for {
			if _, _, err := silent.ReadFrom(buf); err != nil {
				return
			}
		}
	}()
	previous := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", silent.LocalAddr().String())
	}}
	t.Cleanup(func() { net.DefaultResolver = previous })

	cfg := &Config{Scheme: "http", AK: "testak", SK: "testsk", DialTimeout: 1, ResponseHeaderTimeout: 5}
	err = preflightProbeEndpoint(cfg, "testbucket", "slow.example.test:80")
	if err == nil {
		t.Fatal("a name whose lookup never finishes passed the check")
	}
	for _, want := range []string{
		"endpoint slow.example.test:80 failed",
		"its name lookup timed out (dial_timeout 1s covers the name lookup and the TCP connection)",
		"lookup slow.example.test",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q:\n%s", want, err)
		}
	}
}
