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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "9.9.9", 5*time.Second, EntryFromConfigFile, "")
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
	clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "", 5*time.Second, EntryFromConfigFile, "")
	if _, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me")); err != nil {
		t.Fatalf("doRequest: %v", err)
	}
	if ua := (<-headers).Get("User-Agent"); ua != "peers/dev" {
		t.Fatalf("User-Agent = %q, want peers/dev", ua)
	}
}

// TestDirectRouteIgnoresProxyVariables checks that a transport built with a
// direct route ignores the proxy variables: the record's route, not the
// transport, decides how a relay is reached.
func TestDirectRouteIgnoresProxyVariables(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	reached := make(chan struct{}, 1)
	srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
		_, _ = io.WriteString(w, `{}`)
	}))
	entry := srv.entry()
	clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
	if _, err := doRequest(context.Background(), clients.request, entry, nil, srv.getRequest(t, "/v2/me")); err != nil {
		t.Fatalf("doRequest reached no relay over a direct route: %v", err)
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
	clients := newHTTPClients(entry, proxyRoute{}, redirector.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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
			clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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
			clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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
	clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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
		t.Skip("waits for the idle timeout")
	}
	const idleTimeout = time.Second
	previous := requestIdleTimeout
	requestIdleTimeout = idleTimeout
	t.Cleanup(func() { requestIdleTimeout = previous })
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
	clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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
		// net/http measures the idle timeout in real time, so the window keeps
		// the original absolute margins around the scaled value rather than
		// scaling them: five seconds below it and ten above. A one-second value
		// leaves the lower margin below zero, so only the upper one applies.
		if lower := idleTimeout - 5*time.Second; lower > 0 && waited < lower {
			t.Fatalf("idle connection closed after %v, before %v", waited, lower)
		}
		if upper := idleTimeout + 10*time.Second; waited > upper {
			t.Fatalf("idle connection closed after %v, want about %v", waited, idleTimeout)
		}
	case <-time.After(idleTimeout + 15*time.Second):
		t.Fatal("the idle connection was not closed")
	}
}

// TestTransportTimeoutsAreTheReleaseValues checks the idle and response-header
// timeouts, the two waits net/http measures in real time.
func TestTransportTimeoutsAreTheReleaseValues(t *testing.T) {
	if requestIdleTimeout != 30*time.Second {
		t.Errorf("requestIdleTimeout = %v, want 30s", requestIdleTimeout)
	}
	if relayResponseHeaderTimeout != 15*time.Second {
		t.Errorf("relayResponseHeaderTimeout = %v, want 15s", relayResponseHeaderTimeout)
	}
}

func TestOpenStreamReturnsBodyAndMapsRefusal(t *testing.T) {
	t.Run("returns the event body", func(t *testing.T) {
		srv := startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: registered\ndata: {}\n\n")
		}))
		entry := srv.entry()
		clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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
		clients := newHTTPClients(entry, proxyRoute{}, srv.roots, "test", 5*time.Second, EntryFromConfigFile, "")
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

// dialedConn records whether the transport closed the connection it wraps.
type dialedConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *dialedConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// watchRequestDials wraps the record's request transport dialer so the test
// sees every connection it dials and whether it is closed.
func watchRequestDials(t *testing.T, rec *record) func() []*dialedConn {
	t.Helper()
	rt, ok := rec.http.request.Transport.(*relayRoundTripper)
	if !ok {
		t.Fatalf("request transport is %T, want *relayRoundTripper", rec.http.request.Transport)
	}
	inner, ok := rt.base.(*http.Transport)
	if !ok {
		t.Fatalf("base transport is %T, want *http.Transport", rt.base)
	}
	orig := inner.DialContext
	var mu sync.Mutex
	var conns []*dialedConn
	inner.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := orig(ctx, network, address)
		if err != nil {
			return nil, err
		}
		tracked := &dialedConn{Conn: conn}
		mu.Lock()
		conns = append(conns, tracked)
		mu.Unlock()
		return tracked, nil
	}
	return func() []*dialedConn {
		mu.Lock()
		defer mu.Unlock()
		return append([]*dialedConn(nil), conns...)
	}
}

// heldProbeTransport holds a matching request until the test releases it, then
// runs it with the cancellation detached, so only the record's wait group
// decides when it finishes. Like gatedRequestTransport it ignores the context.
type heldProbeTransport struct {
	base    http.RoundTripper
	match   func(*http.Request) bool
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (h *heldProbeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !h.armed.Load() || !h.match(req) {
		return h.base.RoundTrip(req)
	}
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return h.base.RoundTrip(req.WithContext(context.WithoutCancel(req.Context())))
}

// CloseIdleConnections forwards to the base, so the record's idle-connection
// close reaches the transport this wrapper stands in front of.
func (h *heldProbeTransport) CloseIdleConnections() {
	if c, ok := h.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// TestCloseClosesReplacedRecordPool checks that Close returns only after the
// pool of a record a Reconfigure replaced is closed. The record's probe is held
// past the record's shutdown and released only after Close has begun, so it
// opens its connection and returns it to the pool after shutdown closed the
// pool; Close must still leave no connection of the replaced record open.
func TestCloseClosesReplacedRecordPool(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	held := &heldProbeTransport{
		base:    rec.http.request.Transport,
		match:   func(req *http.Request) bool { return req.URL.Path == relayproto.PathMe },
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	rec.http.request.Transport = held
	held.armed.Store(true)
	// Registered after the client, so this cleanup runs before Close; otherwise
	// an early failure leaves the held probe in flight and Close hangs.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	c.Start()
	select {
	case <-held.entered:
	case <-time.After(6 * time.Second):
		t.Fatal("the record's probe did not reach the held transport")
	}

	reconfigured := make(chan struct{})
	go func() {
		c.Reconfigure(nil)
		close(reconfigured)
	}()
	waitFor(t, 3*time.Second, "the replaced record stopping", func() bool { return rec.isStopping() })
	select {
	case <-reconfigured:
	case <-time.After(6 * time.Second):
		t.Fatal("Reconfigure did not return while the probe was held")
	}

	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned while the replaced record's probe was held")
	case <-time.After(300 * time.Millisecond):
	}
	release()
	select {
	case <-closeDone:
	case <-time.After(6 * time.Second):
		t.Fatal("Close did not return after the probe was released")
	}

	conns := dialed()
	if len(conns) == 0 {
		t.Fatal("the probe opened no connection")
	}
	for i, conn := range conns {
		if !conn.closed.Load() {
			t.Fatalf("connection %d of the replaced record stayed open after Close returned", i)
		}
	}
}

// TestCloseClosesAnIdleRequestConnection checks that Close closes a connection
// a record's request has already returned to its pool. The connection is idle
// before Close begins, so any close in Close closes it, and only
// relayRoundTripper lets such a close reach the pool.
func TestCloseClosesAnIdleRequestConnection(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a")}
	c := clientWithRoots(t, entry, relaytest.NewIdentity(t), r.RootCAs(), 2*time.Second, nil)
	rec := c.find(entry.Address)
	if rec == nil {
		t.Fatal("no record for the entry")
	}
	dialed := watchRequestDials(t, rec)
	c.Start()
	waitFor(t, 6*time.Second, "the probe to finish", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.facts != nil
	})
	conns := dialed()
	if len(conns) == 0 {
		t.Fatal("the probe opened no connection")
	}
	c.Close()
	for i, conn := range conns {
		if !conn.closed.Load() {
			t.Fatalf("connection %d stayed open in the record's pool after Close returned", i)
		}
	}
}

// TestResponseHeadersBounded checks that a server that sends no response
// headers fails the request once the header bound passes, independent of the
// probe deadline.
func TestResponseHeadersBounded(t *testing.T) {
	const headerTimeout = time.Second
	previous := relayResponseHeaderTimeout
	relayResponseHeaderTimeout = headerTimeout
	t.Cleanup(func() { relayResponseHeaderTimeout = previous })
	stop := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-req.Context().Done():
		case <-stop:
		}
	}))
	t.Cleanup(func() { close(stop); srv.Close() })
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	entry := config.RelayEntry{Name: "home", Address: strings.TrimPrefix(srv.URL, "https://"), APIKey: validKey("a")}
	clients := newHTTPClients(entry, proxyRoute{}, roots, "dev", 2*time.Second, EntryFromConfigFile, "")
	reqCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://"+entry.Address+"/v2/me", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+entry.APIKey)
	done := make(chan error, 1)
	go func() {
		_, derr := doRequest(reqCtx, clients.request, entry, nil, req)
		done <- derr
	}()
	// net/http measures the response-header timeout in real time, and this wait
	// also covers the TLS handshake before the timer starts, so the bound keeps
	// the original absolute margin of three seconds above the scaled value
	// rather than scaling it.
	select {
	case derr := <-done:
		e, ok := derr.(*Error)
		if !ok || e == nil || !strings.HasPrefix(e.Error(), "relay unreachable:") {
			t.Fatalf("error = %v, want a relay-unreachable error", derr)
		}
	case <-time.After(headerTimeout + 3*time.Second):
		t.Fatal("the response-header bound did not fire")
	}
}
