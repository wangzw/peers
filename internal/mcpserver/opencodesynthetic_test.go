package mcpserver

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// TestOpencodeHTTPClientDoesNotFollowRedirect checks that a 3xx answer is
// returned to the caller and its target is not requested.
func TestOpencodeHTTPClientDoesNotFollowRedirect(t *testing.T) {
	var followed atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		followed.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/elsewhere", http.StatusFound)
	}))
	defer redirecting.Close()

	resp, err := newOpencodeHTTPClient().Get(redirecting.URL)
	if err != nil {
		t.Fatalf("the request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusFound)
	}
	if got := followed.Load(); got != 0 {
		t.Fatalf("the redirect target was requested %d times, want 0", got)
	}
}

// TestOpencodeHTTPClientIgnoresProxy checks that a proxy named in the
// environment is never contacted: the request goes to the target or fails at
// the dial, and the recording proxy stays empty.
func TestOpencodeHTTPClientIgnoresProxy(t *testing.T) {
	var proxied atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxied.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer proxy.Close()

	for _, tc := range []struct {
		name    string
		env     string
		target  string
		wantErr bool
	}{
		{name: "HTTP_PROXY", env: "HTTP_PROXY", target: "http://opencode.invalid:17444/api", wantErr: true},
		{name: "HTTPS_PROXY", env: "HTTPS_PROXY", target: "https://opencode.invalid:17444/api", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, proxy.URL)
			_, err := newOpencodeHTTPClient().Get(tc.target)
			if tc.wantErr && err == nil {
				t.Fatalf("the request to %s succeeded, want the dial refused", tc.target)
			}
			if got := proxied.Load(); got != 0 {
				t.Fatalf("the proxy was contacted %d times, want 0", got)
			}
		})
	}
}

// TestOpencodeHTTPClientOpensEachAttemptOnItsOwnConnection checks that two
// requests use two connections.
func TestOpencodeHTTPClientOpensEachAttemptOnItsOwnConnection(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	client := newOpencodeHTTPClient()
	for i := 0; i < 2; i++ {
		resp, err := client.Get(server.URL)
		if err != nil {
			t.Fatalf("request %d failed: %v", i+1, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if got := connections.Load(); got != 2 {
		t.Fatalf("connections = %d, want 2", got)
	}
}

// TestOpencodeHTTPClientRefusesNonLoopbackDial checks that a host that is not a
// loopback address is refused before any connection is opened.
func TestOpencodeHTTPClientRefusesNonLoopbackDial(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connections.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	// localhost. resolves to the same listener as localhost but is neither the
	// literal localhost nor a loopback IP literal.
	_, port, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatalf("splitting %q: %v", server.URL, err)
	}
	_, err = newOpencodeHTTPClient().Get("http://localhost.:" + port + "/")
	if err == nil || !strings.Contains(err.Error(), "must be a loopback address") {
		t.Fatalf("error = %v, want the loopback refusal", err)
	}
	if got := connections.Load(); got != 0 {
		t.Fatalf("the server was contacted %d times, want 0", got)
	}
}

// TestIsLoopbackHost checks the host test.
func TestIsLoopbackHost(t *testing.T) {
	for _, tc := range []struct {
		host string
		want bool
	}{
		{"localhost", true},
		{"LocalHost", true},
		{"127.0.0.1", true},
		{"::1", true},
		{"127.0.0.2", true},
		{"localhost.", false},
		{"192.0.2.1", false},
		{"opencode.invalid", false},
		{"", false},
	} {
		if got := isLoopbackHost(tc.host); got != tc.want {
			t.Errorf("isLoopbackHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}
