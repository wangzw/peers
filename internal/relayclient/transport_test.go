package relayclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// relayTestServer is an httptest TLS server whose certificate names 127.0.0.1
// and is signed by a test authority whose pool the tests trust.
type relayTestServer struct {
	addr  string
	roots *x509.CertPool
	caPEM []byte
}

// leafWithKey creates a server certificate for ips signed by the authority and
// keeps its private key, so the certificate can serve TLS.
func (ca *verifyCA) leafWithKey(t testing.TB, ips []net.IP) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("transport: generate the leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(11),
		Subject:               pkix.Name{CommonName: "relayclient transport test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IPAddresses:           ips,
		DNSNames:              []string{"localhost"},
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("transport: create the leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("transport: parse the leaf certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// startRelayServerWith starts an httptest TLS server with a certificate for
// 127.0.0.1 and runs configure before the listener starts.
func startRelayServerWith(t testing.TB, handler http.Handler, configure func(*httptest.Server)) *relayTestServer {
	t.Helper()
	ca := newVerifyCA(t)
	cert := ca.leafWithKey(t, []net.IP{net.ParseIP("127.0.0.1")})
	ts := httptest.NewUnstartedServer(handler)
	ts.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	if configure != nil {
		configure(ts)
	}
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return &relayTestServer{
		addr:  ts.Listener.Addr().String(),
		roots: ca.roots,
		caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}),
	}
}

// startRelayServer starts an httptest TLS server.
func startRelayServer(t testing.TB, handler http.Handler) *relayTestServer {
	t.Helper()
	return startRelayServerWith(t, handler, nil)
}

// entry returns a relay entry that names this server.
func (s *relayTestServer) entry() config.RelayEntry {
	return config.RelayEntry{Name: "relay", Address: s.addr}
}

// relayURL returns the https URL of this server on path.
func (s *relayTestServer) relayURL(path string) string {
	return "https://" + s.addr + path
}

// getRequest builds a GET request to this server on path.
func (s *relayTestServer) getRequest(t testing.TB, path string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, s.relayURL(path), nil)
	if err != nil {
		t.Fatalf("building the request: %v", err)
	}
	return req
}

func TestRequestCarriesUserAgentAndNoOrigin(t *testing.T) {
	headers := make(chan http.Header, 1)
	srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers <- r.Header.Clone()
		_, _ = io.WriteString(w, `{}`)
	}))
	entry := srv.entry()
	clients := newHTTPClients(entry, srv.roots, "9.9.9", 5*time.Second)
	req := srv.getRequest(t, "/v2/me")
	req.Header.Set("Origin", "https://evil.example")
	body, err := doRequest(context.Background(), clients.request, entry, nil, req)
	if err != nil {
		t.Fatalf("doRequest: %v", err)
	}
	if string(body) != `{}` {
		t.Fatalf("body = %q, want {}", body)
	}
	got := <-headers
	if ua := got.Get("User-Agent"); ua != "peers/9.9.9" {
		t.Fatalf("User-Agent = %q, want peers/9.9.9", ua)
	}
	if origin := got.Get("Origin"); origin != "" {
		t.Fatalf("Origin = %q, want none", origin)
	}
}

func TestRequestUserAgentDefaultsToDev(t *testing.T) {
	headers := make(chan http.Header, 1)
	srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers <- r.Header.Clone()
		_, _ = io.WriteString(w, `{}`)
	}))
	entry := srv.entry()
	clients := newHTTPClients(entry, srv.roots, "", 5*time.Second)
	if _, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me")); err != nil {
		t.Fatalf("doRequest: %v", err)
	}
	if ua := (<-headers).Get("User-Agent"); ua != "peers/dev" {
		t.Fatalf("User-Agent = %q, want peers/dev", ua)
	}
}

func TestHTTPSProxyHasNoEffect(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	reached := make(chan struct{}, 1)
	srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
		_, _ = io.WriteString(w, `{}`)
	}))
	entry := srv.entry()
	clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
	if _, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me")); err != nil {
		t.Fatalf("doRequest reached no relay through the proxy variable: %v", err)
	}
	select {
	case <-reached:
	default:
		t.Fatal("the relay received no request")
	}
}

func TestRedirectIsProtocolError(t *testing.T) {
	targetHit := make(chan struct{}, 1)
	target := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHit <- struct{}{}
	}))
	redirector := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.relayURL("/v2/me"), http.StatusTemporaryRedirect)
	}))
	entry := redirector.entry()
	clients := newHTTPClients(entry, redirector.roots, "test", 5*time.Second)
	_, err := doRequest(context.Background(), clients.request, entry, nil, redirector.getRequest(t, "/v2/me"))
	if err == nil {
		t.Fatal("doRequest followed a redirect without an error")
	}
	if !strings.Contains(err.Error(), "protocol error (redirect)") {
		t.Fatalf("error = %q, want protocol error (redirect)", err)
	}
	select {
	case <-targetHit:
		t.Fatal("the redirect target received a request")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestResponseHeaderBound(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{"just under the bound", 15 << 10, false},
		{"over the bound", 17 << 10, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Big", strings.Repeat("a", tt.size))
				_, _ = io.WriteString(w, `{}`)
			}))
			entry := srv.entry()
			clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
			_, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me"))
			if tt.wantErr {
				if err == nil {
					t.Fatal("doRequest accepted response headers over the bound")
				}
				if !strings.Contains(err.Error(), "protocol error (headers)") {
					t.Fatalf("error = %q, want protocol error (headers)", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("doRequest refused response headers under the bound: %v", err)
			}
		})
	}
}

func TestResponseBodyBound(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{"at the bound", relayBodyLimit, false},
		{"over the bound", relayBodyLimit + 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(strings.Repeat("a", tt.size)))
			}))
			entry := srv.entry()
			clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
			_, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me"))
			if tt.wantErr {
				if err == nil {
					t.Fatal("doRequest accepted a body over the bound")
				}
				if !strings.Contains(err.Error(), "protocol error (body)") {
					t.Fatalf("error = %q, want protocol error (body)", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("doRequest refused a body at the bound: %v", err)
			}
		})
	}
}

func TestOnlyHTTP11IsOffered(t *testing.T) {
	offered := make(chan []string, 1)
	srv := startRelayServerWith(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}), func(ts *httptest.Server) {
		ts.TLS.NextProtos = []string{"http/1.1"}
		ts.TLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			select {
			case offered <- append([]string(nil), hello.SupportedProtos...):
			default:
			}
			return nil, nil
		}
	})
	entry := srv.entry()
	clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
	if _, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me")); err != nil {
		t.Fatalf("doRequest: %v", err)
	}
	select {
	case got := <-offered:
		if len(got) != 1 || got[0] != "http/1.1" {
			t.Fatalf("ALPN offered %v, want only http/1.1", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the server saw no ClientHello")
	}
}

func TestIdleRequestConnectionClosedAfter30Seconds(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the 30-second idle timeout")
	}
	idleAt := make(chan time.Time, 1)
	closedAt := make(chan time.Time, 1)
	srv := startRelayServerWith(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}), func(ts *httptest.Server) {
		ts.Config.ConnState = func(c net.Conn, state http.ConnState) {
			switch state {
			case http.StateIdle:
				select {
				case idleAt <- time.Now():
				default:
				}
			case http.StateClosed:
				select {
				case closedAt <- time.Now():
				default:
				}
			}
		}
	})
	entry := srv.entry()
	clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
	if _, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me")); err != nil {
		t.Fatalf("doRequest: %v", err)
	}
	var idle time.Time
	select {
	case idle = <-idleAt:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection never became idle")
	}
	select {
	case closed := <-closedAt:
		waited := closed.Sub(idle)
		if waited < 25*time.Second || waited > 40*time.Second {
			t.Fatalf("idle connection closed after %v, want about 30 seconds", waited)
		}
	case <-time.After(45 * time.Second):
		t.Fatal("the idle connection was not closed")
	}
}

func TestOpenStreamReturnsBodyAndMapsRefusal(t *testing.T) {
	t.Run("returns the event body", func(t *testing.T) {
		srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: registered\ndata: {}\n\n")
		}))
		entry := srv.entry()
		clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
		req, err := http.NewRequest(http.MethodPost, srv.relayURL("/v2/registrations"), strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("building the request: %v", err)
		}
		body, err := openStream(context.Background(), clients.stream, entry, nil, req)
		if err != nil {
			t.Fatalf("openStream: %v", err)
		}
		defer func() { _ = body.Close() }()
		got, err := io.ReadAll(body)
		if err != nil {
			t.Fatalf("reading the stream: %v", err)
		}
		if !strings.Contains(string(got), "event: registered") {
			t.Fatalf("stream body = %q, want the event line", got)
		}
	})

	t.Run("maps a key refusal", func(t *testing.T) {
		srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"code":"key_unknown"}}`)
		}))
		entry := srv.entry()
		clients := newHTTPClients(entry, srv.roots, "test", 5*time.Second)
		req, err := http.NewRequest(http.MethodPost, srv.relayURL("/v2/registrations"), strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("building the request: %v", err)
		}
		_, err = openStream(context.Background(), clients.stream, entry, nil, req)
		var relayErr *Error
		if !errors.As(err, &relayErr) {
			t.Fatalf("openStream error = %v, want *Error", err)
		}
		if relayErr.Reason != KeyRejected || relayErr.KeyRefusal != KeyUnknown {
			t.Fatalf("error = %+v, want KeyRejected/KeyUnknown", relayErr)
		}
	})
}
