package node

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// gatewayTestUpstream is an httptest server that counts its accepted and closed
// connections, so a test can see how the gateway dials it.
type gatewayTestUpstream struct {
	*httptest.Server
	accepted atomic.Int64
	closed   atomic.Int64
}

// gatewayTestStartUpstream starts a plain HTTP upstream with handler and counts
// its connections.
func gatewayTestStartUpstream(t *testing.T, handler http.HandlerFunc) *gatewayTestUpstream {
	t.Helper()
	ts := httptest.NewUnstartedServer(handler)
	up := &gatewayTestUpstream{Server: ts}
	ts.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			up.accepted.Add(1)
		case http.StateClosed:
			up.closed.Add(1)
		}
	}
	ts.Start()
	t.Cleanup(ts.Close)
	return up
}

// gatewayTestStart starts a gateway in front of upstream and returns it with
// the authority its leaf was issued from.
func gatewayTestStart(t *testing.T, upstream, header string) (*Gateway, *TestCA) {
	t.Helper()
	return gatewayTestStartWithConfig(t, GatewayConfig{Upstream: upstream, Header: header})
}

// gatewayTestStartWithConfig issues a gateway leaf and starts a gateway from
// cfg, filling in the listen address and certificate.
func gatewayTestStartWithConfig(t *testing.T, cfg GatewayConfig) (*Gateway, *TestCA) {
	t.Helper()
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("creating the test authority: %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	cfg.Listen = "127.0.0.1:0"
	cfg.CertPEM = leaf.CertPEM
	cfg.KeyPEM = leaf.KeyPEM
	gw, err := StartGateway(cfg)
	if err != nil {
		t.Fatalf("starting the gateway: %v", err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	return gw, ca
}

// gatewayTestClientConfig verifies the gateway with only ca and offers HTTP/1.1.
func gatewayTestClientConfig(t *testing.T, ca *TestCA) *tls.Config {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca.CertPEM()) {
		t.Fatal("the test authority's PEM holds no certificate")
	}
	return &tls.Config{
		RootCAs:    pool,
		ServerName: "gateway.test",
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
	}
}

// gatewayTestDial dials the gateway over TLS.
func gatewayTestDial(t *testing.T, addr string, cfg *tls.Config) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		t.Fatalf("dialing the gateway at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("setting the connection deadline: %v", err)
	}
	return conn, bufio.NewReader(conn)
}

// gatewayTestSend writes one request on conn and reads its answer, returning the
// response and its body.
func gatewayTestSend(t *testing.T, conn net.Conn, br *bufio.Reader, method, target, host string, extra map[string]string) (*http.Response, string) {
	t.Helper()
	var head strings.Builder
	fmt.Fprintf(&head, "%s %s HTTP/1.1\r\n", method, target)
	if host == "" {
		host = "upstream.test"
	}
	fmt.Fprintf(&head, "Host: %s\r\n", host)
	for name, value := range extra {
		fmt.Fprintf(&head, "%s: %s\r\n", name, value)
	}
	head.WriteString("\r\n")
	if _, err := io.WriteString(conn, head.String()); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: method})
	if err != nil {
		t.Fatalf("reading the response: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the response body: %v", err)
	}
	_ = resp.Body.Close()
	return resp, string(body)
}

// gatewayTestEcho writes the request path and selected headers into its answer.
func gatewayTestEcho(w http.ResponseWriter, r *http.Request) {
	_, _ = fmt.Fprintf(w, "path=%s host=%s xff=%q forwarded=%q real=%q",
		r.URL.Path, r.Host,
		r.Header.Get("X-Forwarded-For"),
		r.Header.Get("Forwarded"),
		r.Header.Get("X-Real-Ip"))
}

func TestGatewayConfigChecks(t *testing.T) {
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("creating the test authority: %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	valid := GatewayConfig{Listen: "127.0.0.1:0", Upstream: "127.0.0.1:9", CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM}

	cases := []struct {
		name   string
		change func(*GatewayConfig)
		field  string
	}{
		{"upstream is not host:port", func(c *GatewayConfig) { c.Upstream = "not-an-address" }, "Upstream"},
		{"certificate does not parse", func(c *GatewayConfig) { c.CertPEM = []byte("garbage") }, "KeyPEM"},
		{"header is not a name", func(c *GatewayConfig) { c.Header = "Bad Header" }, "Header"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.change(&cfg)
			_, err := StartGateway(cfg)
			if err == nil {
				t.Fatalf("StartGateway succeeded with %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("error %q does not name %s", err, tc.field)
			}
		})
	}

	t.Run("listen fails", func(t *testing.T) {
		held, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("holding a port: %v", err)
		}
		defer func() { _ = held.Close() }()
		cfg := valid
		cfg.Listen = held.Addr().String()
		if _, err := StartGateway(cfg); err == nil || !strings.Contains(err.Error(), "Listen") {
			t.Fatalf("StartGateway on a held port returned %v, want an error naming Listen", err)
		}
	})
}

func TestGatewayTLSAndForwarding(t *testing.T) {
	var peer atomic.Value
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		peer.Store(r.RemoteAddr)
		gatewayTestEcho(w, r)
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")

	probe, err := tls.Dial("tcp", gw.Addr(), gatewayTestClientConfig(t, ca))
	if err != nil {
		t.Fatalf("TLS handshake with the gateway: %v", err)
	}
	state := probe.ConnectionState()
	_ = probe.Close()
	if state.NegotiatedProtocol != "http/1.1" {
		t.Fatalf("negotiated protocol = %q, want http/1.1", state.NegotiatedProtocol)
	}

	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	resp, body := gatewayTestSend(t, conn, br, "POST", "/hello?q=1", "example.test", map[string]string{"Content-Length": "0"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if want := `path=/hello host=example.test xff="127.0.0.1"`; !strings.Contains(body, want) {
		t.Fatalf("body = %q, want it to contain %q", body, want)
	}
	upstreamPeer, _ := peer.Load().(string)
	if upstreamPeer == "" {
		t.Fatal("the upstream recorded no peer address")
	}
	// The upstream's peer must be the local address of a connection the gateway
	// dialed, so the request reached it through the gateway. Comparing this
	// address with the client's own would not prove that and can fail by chance:
	// on loopback two connections to different destinations can share an
	// ephemeral local port.
	if dialed := gw.UpstreamLocalAddrs(); !slices.Contains(dialed, upstreamPeer) {
		t.Fatalf("the upstream saw peer %q, which is no local address the gateway dialed %q", upstreamPeer, dialed)
	}
}

func TestGatewayForwardingHeaders(t *testing.T) {
	cases := []struct {
		name   string
		header string
		extra  map[string]string
		want   string
	}{
		{"x-forwarded-for sets", "", nil, `xff="127.0.0.1"`},
		{"x-forwarded-for appends", "", map[string]string{"X-Forwarded-For": "10.0.0.1"}, `xff="10.0.0.1, 127.0.0.1"`},
		{"forwarded sets", "Forwarded", nil, `forwarded="for=127.0.0.1"`},
		{"another name replaces", "X-Real-IP", map[string]string{"X-Real-IP": "10.9.9.9"}, `real="127.0.0.1"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := gatewayTestStartUpstream(t, gatewayTestEcho)
			gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), tc.header)
			conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
			_, body := gatewayTestSend(t, conn, br, "GET", "/", "", tc.extra)
			if !strings.Contains(body, tc.want) {
				t.Fatalf("body = %q, want it to contain %q", body, tc.want)
			}
		})
	}
}

func TestGatewayForwardingHeaderAfterHopByHop(t *testing.T) {
	up := gatewayTestStartUpstream(t, gatewayTestEcho)
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))

	// A client that names the forwarding header in Connection must not delete
	// the value the gateway adds after removing the hop-by-hop headers.
	_, body := gatewayTestSend(t, conn, br, "GET", "/", "", map[string]string{
		"Connection":      "X-Forwarded-For",
		"X-Forwarded-For": "10.0.0.1",
	})
	if !strings.Contains(body, `xff="127.0.0.1"`) {
		t.Fatalf("body = %q, want the gateway's own forwarding value", body)
	}

	// Multiple X-Forwarded-For lines are merged before the client's address is
	// appended.
	conn2, br2 := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET / HTTP/1.1\r\nHost: upstream.test\r\nX-Forwarded-For: 10.0.0.1\r\nX-Forwarded-For: 10.0.0.2\r\n\r\n"
	if _, err := io.WriteString(conn2, req); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br2, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response: %v", err)
	}
	merged, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the response body: %v", err)
	}
	_ = resp.Body.Close()
	if !strings.Contains(string(merged), `xff="10.0.0.1, 10.0.0.2, 127.0.0.1"`) {
		t.Fatalf("body = %q, want every client value before the gateway's", merged)
	}
}

func TestGatewayStreamsEvents(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	var released atomic.Bool
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		released.Store(true)
		_, _ = io.WriteString(w, "data: two\n\n")
		w.(http.Flusher).Flush()
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")

	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /events HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	body := bufio.NewReader(resp.Body)
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	line, err := body.ReadString('\n')
	if err != nil {
		t.Fatalf("reading the first event: %v", err)
	}
	if line != "data: one\n" {
		t.Fatalf("first line = %q, want %q", line, "data: one\n")
	}
	if released.Load() {
		t.Fatal("the upstream finished before the first event arrived, so streaming was not observed")
	}
	if blank, err := body.ReadString('\n'); err != nil || blank != "\n" {
		t.Fatalf("event separator = %q, %v, want a blank line", blank, err)
	}
	releaseFn()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	second, err := body.ReadString('\n')
	if err != nil {
		t.Fatalf("reading the second event: %v", err)
	}
	if second != "data: two\n" {
		t.Fatalf("second line = %q, want %q", second, "data: two\n")
	}
}

func TestGatewayUpgrade(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "echo" {
			http.Error(w, "no upgrade", http.StatusBadRequest)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.Copy(conn, rw)
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")

	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET /chat HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatalf("writing through the upgraded connection: %v", err)
	}
	echo := make([]byte, 4)
	if _, err := io.ReadFull(br, echo); err != nil {
		t.Fatalf("reading through the upgraded connection: %v", err)
	}
	if string(echo) != "ping" {
		t.Fatalf("echo = %q, want ping", echo)
	}
}

func TestGatewayUpstreamConnectionPerClient(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	cfg := gatewayTestClientConfig(t, ca)

	connA, brA := gatewayTestDial(t, gw.Addr(), cfg)
	respA1, _ := gatewayTestSend(t, connA, brA, "GET", "/a1", "", nil)
	respA2, _ := gatewayTestSend(t, connA, brA, "GET", "/a2", "", nil)
	if respA1.Header.Get("X-Upstream-Peer") != respA2.Header.Get("X-Upstream-Peer") {
		t.Fatalf("one client connection used two upstream connections: %q then %q",
			respA1.Header.Get("X-Upstream-Peer"), respA2.Header.Get("X-Upstream-Peer"))
	}

	connB, brB := gatewayTestDial(t, gw.Addr(), cfg)
	respB, _ := gatewayTestSend(t, connB, brB, "GET", "/b", "", nil)
	if respB.Header.Get("X-Upstream-Peer") == respA1.Header.Get("X-Upstream-Peer") {
		t.Fatal("two client connections shared an upstream connection")
	}
	if got := up.accepted.Load(); got != 2 {
		t.Fatalf("the upstream accepted %d connections, want 2", got)
	}

	// Closing the client connection closes its upstream connection.
	_ = connB.Close()
	deadline := time.Now().Add(5 * time.Second)
	for up.closed.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if up.closed.Load() < 1 {
		t.Fatal("closing the client connection did not close the upstream connection")
	}
}

// gatewayRawUpstream listens for one connection, answers the first request and
// leaves the connection open for the test to close. It returns the accepted
// connection so a test can close it behind the gateway.
func gatewayRawUpstream(t *testing.T) (string, <-chan net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the raw upstream: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- conn
		if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return
		}
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
		body := "ok"
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"+body)
	}()
	return listener.Addr().String(), accepted
}

func TestGatewayDetectsUpstreamIdleClose(t *testing.T) {
	addr, accepted := gatewayRawUpstream(t)
	gw, ca := gatewayTestStart(t, addr, "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	resp, body := gatewayTestSend(t, conn, br, "GET", "/", "", nil)
	if resp.StatusCode != http.StatusOK || body != "ok" {
		t.Fatalf("first answer = %d %q, want 200 ok", resp.StatusCode, body)
	}
	upstream := <-accepted
	_ = upstream.Close()

	// The client is idle; the gateway must close it when the upstream does.
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	start := time.Now()
	_, err := br.ReadByte()
	if err == nil {
		t.Fatal("the idle client connection delivered a byte after the upstream closed")
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("the gateway did not close the idle client connection after the upstream closed")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("the idle client connection closed after %s, want within 3s", elapsed)
	}
}

func TestGatewayInterimResponse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the upstream: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\n")
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
		_, _ = io.Copy(io.Discard, conn)
	}()
	gw, ca := gatewayTestStart(t, listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	interim, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the interim answer: %v", err)
	}
	if interim.StatusCode != http.StatusEarlyHints {
		t.Fatalf("first answer = %d, want 103", interim.StatusCode)
	}
	_ = interim.Body.Close()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	final, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the final answer after the interim one: %v", err)
	}
	body, err := io.ReadAll(final.Body)
	if err != nil {
		t.Fatalf("reading the final body: %v", err)
	}
	_ = final.Body.Close()
	if final.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("final answer = %d %q, want 200 ok", final.StatusCode, body)
	}
}

func TestGatewayUnreachableUpstream(t *testing.T) {
	// Port 0 is never handed to a listening socket, so a dial to it always
	// fails as an unreachable upstream. A port freed from a close cannot serve
	// here: the kernel can hand a just-freed ephemeral port back to the
	// gateway's own :0 listener, which would make the gateway its own upstream
	// and skip the 502 path.
	addr := "127.0.0.1:0"

	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("creating the test authority: %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	gw, err := StartGateway(GatewayConfig{Listen: "127.0.0.1:0", Upstream: addr, CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM})
	if err != nil {
		t.Fatalf("starting the gateway: %v", err)
	}
	t.Cleanup(func() { _ = gw.Close() })

	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	resp, body := gatewayTestSend(t, conn, br, "GET", "/", "", nil)
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
	if body != "gateway: upstream unreachable" {
		t.Fatalf("body = %q, want %q", body, "gateway: upstream unreachable")
	}
}

func TestGatewayRequestLines(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))

	gatewayTestSend(t, conn, br, "POST", "/v2/registrations", "", map[string]string{"X-Secret": "leak-me"})
	gatewayTestSend(t, conn, br, "GET", "/healthz", "", nil)
	lines := gw.RequestLines()
	want := []string{"POST /v2/registrations HTTP/1.1", "GET /healthz HTTP/1.1"}
	if len(lines) != len(want) {
		t.Fatalf("RequestLines = %q, want %q", lines, want)
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Fatalf("RequestLines[%d] = %q, want %q", i, lines[i], want[i])
		}
		if strings.Contains(lines[i], "leak-me") || strings.Contains(lines[i], "X-Secret") {
			t.Fatalf("RequestLines leaked a header: %q", lines[i])
		}
	}
}

func TestGatewayRequestUpstreams(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	gatewayTestSend(t, conn, br, "GET", "/v2/me", "", nil)
	gatewayTestSend(t, conn, br, "POST", "/v2/registrations/acct/keepalive", "", nil)

	pairs := gw.RequestUpstreams()
	want := []string{"GET /v2/me HTTP/1.1", "POST /v2/registrations/acct/keepalive HTTP/1.1"}
	if len(pairs) != len(want) {
		t.Fatalf("RequestUpstreams = %+v, want %d requests", pairs, len(want))
	}
	dialed := gw.UpstreamLocalAddrs()
	for i, pair := range pairs {
		if pair.Line != want[i] {
			t.Fatalf("RequestUpstreams[%d].Line = %q, want %q", i, pair.Line, want[i])
		}
		if pair.Client != conn.LocalAddr().String() {
			t.Fatalf("RequestUpstreams[%d].Client = %q, want the client %q", i, pair.Client, conn.LocalAddr())
		}
		if !slices.Contains(dialed, pair.Upstream) {
			t.Fatalf("RequestUpstreams[%d].Upstream = %q, which is no address the gateway dialed %q", i, pair.Upstream, dialed)
		}
		if pair.Upstream != pairs[0].Upstream {
			t.Fatalf("the requests of one client connection reached two upstreams, %q and %q", pairs[0].Upstream, pair.Upstream)
		}
	}
}

func TestGatewayRecordsUpstream(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))

	gatewayTestSend(t, conn, br, "POST", "/v2/registrations", "", map[string]string{"X-Marker": "plaintext-marker"})

	if got := gw.UpstreamBytes(); got <= 0 {
		t.Fatalf("UpstreamBytes = %d, want the bytes written to the upstream", got)
	}
	found := gw.ScanUpstream([][]byte{
		[]byte("POST /v2/registrations HTTP/1.1"),
		[]byte("plaintext-marker"),
		[]byte("absent-marker"),
	})
	want := []bool{true, true, false}
	for i := range want {
		if found[i] != want[i] {
			t.Fatalf("ScanUpstream[%d] = %v, want %v", i, found[i], want[i])
		}
	}

	log := gw.Log()
	if !strings.Contains(string(log), "request POST /v2/registrations HTTP/1.1") {
		t.Fatalf("the gateway log %q holds no request line", log)
	}
	if strings.Contains(string(log), "plaintext-marker") {
		t.Fatalf("the gateway log holds a request header value: %q", log)
	}
}

// TestGatewayScanUpstreamWebSocket checks that a masked client frame's payload
// is unreadable in the raw recording but found once the frame is decoded.
func TestGatewayScanUpstreamWebSocket(t *testing.T) {
	payload := []byte("relay-read-body-marker")
	mask := []byte{0x11, 0x22, 0x33, 0x44}
	frame := []byte{0x82, 0x80 | byte(len(payload))}
	frame = append(frame, mask...)
	for i, b := range payload {
		frame = append(frame, b^mask[i%4])
	}
	gw := &Gateway{}
	gw.recordUpstream(frame)

	if found := gw.ScanUpstream([][]byte{payload}); found[0] {
		t.Fatalf("the raw recording holds the masked frame's payload")
	}
	found := gw.ScanUpstreamWebSocket([][]byte{payload, []byte("absent-marker")})
	if !found[0] {
		t.Errorf("the decoded frame payload was not found")
	}
	if found[1] {
		t.Errorf("the decoded frame payload holds an absent marker")
	}
}

// TestGatewayRecordsBothDirections checks the recording holds both what the
// gateway writes to its upstream and what the upstream writes back: a server
// frame is recorded in plaintext, while a masked client frame's payload is found
// only once the frame is decoded.
func TestGatewayRecordsBothDirections(t *testing.T) {
	serverMarker := "relay-writes-back-marker"
	serverFrame := []byte{0x82, byte(len(serverMarker))}
	serverFrame = append(serverFrame, serverMarker...)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_, _ = rw.Write(serverFrame)
		_ = rw.Flush()
		_, _ = io.Copy(conn, rw)
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")

	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET /chat HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}

	clientMarker := []byte("client-writes-marker")
	mask := []byte{0x11, 0x22, 0x33, 0x44}
	frame := []byte{0x82, 0x80 | byte(len(clientMarker))}
	frame = append(frame, mask...)
	for i, b := range clientMarker {
		frame = append(frame, b^mask[i%4])
	}
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("writing the masked client frame: %v", err)
	}

	got := make([]byte, len(serverFrame))
	if _, err := io.ReadFull(br, got); err != nil {
		t.Fatalf("reading the server frame: %v", err)
	}
	if !bytes.Contains(got, []byte(serverMarker)) {
		t.Fatalf("the client read %q, want the server frame", got)
	}
	// The upstream echoes the client frame, so reading it back proves the frame
	// traveled through the gateway to the upstream before the scan.
	echo := make([]byte, len(frame))
	if _, err := io.ReadFull(br, echo); err != nil {
		t.Fatalf("reading the echoed client frame: %v", err)
	}
	if !bytes.Equal(echo, frame) {
		t.Fatalf("the client read %q, want its own frame %q", echo, frame)
	}

	if got := gw.UpstreamBytes(); got <= 0 {
		t.Fatalf("UpstreamBytes = %d, want the bytes exchanged with the upstream", got)
	}
	if gw.UpstreamTruncated() {
		t.Fatal("the recording dropped bytes at its limit")
	}
	raw := gw.ScanUpstream([][]byte{[]byte(serverMarker), clientMarker})
	if !raw[0] {
		t.Error("the raw recording does not hold the server-frame marker the upstream wrote")
	}
	if raw[1] {
		t.Error("the raw recording holds the masked client frame's payload in plaintext")
	}
	decoded := gw.ScanUpstreamWebSocket([][]byte{[]byte(serverMarker), clientMarker})
	if !decoded[0] || !decoded[1] {
		t.Errorf("ScanUpstreamWebSocket = %v, want the server-frame marker and the decoded client marker", decoded)
	}
}

// TestGatewayUpstreamRecordingLimit checks that the recording reports when it
// drops bytes at its limit rather than truncating silently.
func TestGatewayUpstreamRecordingLimit(t *testing.T) {
	gw := &Gateway{}
	half := bytes.Repeat([]byte("x"), gatewayRecordLimit/2)
	gw.recordUpstream(half)
	if gw.UpstreamTruncated() {
		t.Fatal("the recording reports truncation below its limit")
	}
	gw.recordUpstream(half)
	gw.recordUpstream([]byte("y"))
	if !gw.UpstreamTruncated() {
		t.Fatal("the recording reached its limit without reporting truncation")
	}
	if got := gw.UpstreamBytes(); got <= gatewayRecordLimit {
		t.Fatalf("UpstreamBytes = %d, want more than the %d-byte limit", got, gatewayRecordLimit)
	}

	// A configured limit replaces the default.
	const custom = 2 * gatewayRecordLimit
	larger := &Gateway{recordLimit: custom}
	larger.recordUpstream(bytes.Repeat([]byte("x"), custom))
	if larger.UpstreamTruncated() {
		t.Fatal("a configured limit truncated at the default limit")
	}
	larger.recordUpstream([]byte("y"))
	if !larger.UpstreamTruncated() {
		t.Fatal("a configured limit did not truncate at its own bound")
	}
}

func TestGatewayRequestLinesBound(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	// The bound needs more than the connection's default deadline for 10001
	// round trips under the race detector.
	if err := conn.SetDeadline(time.Now().Add(2 * time.Minute)); err != nil {
		t.Fatalf("extending the connection deadline: %v", err)
	}
	const total = gatewayRequestLinesMax + 1
	for i := 0; i < total; i++ {
		gatewayTestSend(t, conn, br, "GET", "/n"+strconv.Itoa(i), "", nil)
	}
	lines := gw.RequestLines()
	if len(lines) != gatewayRequestLinesMax {
		t.Fatalf("RequestLines kept %d lines, want %d", len(lines), gatewayRequestLinesMax)
	}
	if lines[0] != "GET /n1 HTTP/1.1" {
		t.Fatalf("RequestLines[0] = %q, want the second request", lines[0])
	}
	if last := "GET /n" + strconv.Itoa(total-1) + " HTTP/1.1"; lines[len(lines)-1] != last {
		t.Fatalf("RequestLines last = %q, want %q", lines[len(lines)-1], last)
	}
}

func TestGatewayCloseEndsConnections(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")

	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /events HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	body := bufio.NewReader(resp.Body)
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	if _, err := body.ReadString('\n'); err != nil {
		t.Fatalf("reading the first event: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- gw.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}

	var readErr error
	_, readErr = body.ReadString('\n')
	for i := 0; i < 4 && readErr == nil; i++ {
		_, readErr = body.ReadString('\n')
	}
	if readErr == nil {
		t.Fatal("the event stream still delivered bytes after Close")
	}
	if ne, ok := readErr.(net.Error); ok && ne.Timeout() {
		t.Fatal("the event stream was not closed by Close")
	}
}

// gatewayRead is one bounded read of a gateway response.
type gatewayRead struct {
	data []byte
	err  error
}

// gatewayTestReadExact reads exactly n bytes in the background.
func gatewayTestReadExact(r io.Reader, n int) <-chan gatewayRead {
	ch := make(chan gatewayRead, 1)
	go func() {
		buf := make([]byte, n)
		_, err := io.ReadFull(r, buf)
		ch <- gatewayRead{data: buf, err: err}
	}()
	return ch
}

// gatewayTestPeer reads the upstream peer address the answer recorded.
func gatewayTestPeer(resp *http.Response) string { return resp.Header.Get("X-Upstream-Peer") }

// gatewayTestEventuallyRead waits for a background read to deliver data.
func gatewayTestEventuallyRead(t *testing.T, ch <-chan gatewayRead, what string) []byte {
	t.Helper()
	select {
	case got := <-ch:
		if got.err != nil {
			t.Fatalf("%s: %v", what, got.err)
		}
		return got.data
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

// gatewayTestExpectNoRead fails when a background read delivers within d.
func gatewayTestExpectNoRead(t *testing.T, ch <-chan gatewayRead, d time.Duration, what string) {
	t.Helper()
	select {
	case got := <-ch:
		t.Fatalf("%s delivered %q before it should have", what, got.data)
	case <-time.After(d):
	}
}

// gatewayTestEventuallyRequestLine waits until RequestLines contains line.
func gatewayTestEventuallyRequestLine(t *testing.T, gw *Gateway, line string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, got := range gw.RequestLines() {
			if got == line {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("RequestLines = %q, want %q before Unstall", gw.RequestLines(), line)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestGatewayBuffersStreams(t *testing.T) {
	releaseBuffered := make(chan struct{})
	var bufferedOnce sync.Once
	bufferedFn := func() { bufferedOnce.Do(func() { close(releaseBuffered) }) }
	t.Cleanup(bufferedFn)
	releaseLive := make(chan struct{})
	var liveOnce sync.Once
	liveFn := func() { liveOnce.Do(func() { close(releaseLive) }) }
	t.Cleanup(liveFn)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		switch r.URL.Path {
		case "/buffered":
			_, _ = io.WriteString(w, "data: one\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-releaseBuffered:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "data: two\n\n")
			w.(http.Flusher).Flush()
		case "/live":
			_, _ = io.WriteString(w, "data: live\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-releaseLive:
			case <-r.Context().Done():
			}
		}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.BufferStreams(true)
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	stream := gatewayTestStreamStart(t, conn, br, "/buffered")
	first := gatewayTestReadExact(stream.Body, len("data: one\n\n"))
	gatewayTestExpectNoRead(t, first, 200*time.Millisecond, "a buffered stream")
	bufferedFn()
	if got := string(gatewayTestEventuallyRead(t, first, "the buffered event")); got != "data: one\n\n" {
		t.Fatalf("buffered read = %q, want the first event", got)
	}
	rest, err := io.ReadAll(stream.Body)
	if err != nil {
		t.Fatalf("reading the buffered remainder: %v", err)
	}
	if !strings.Contains(string(rest), "data: two") {
		t.Fatalf("buffered remainder = %q, want the second event", rest)
	}

	// Turning buffering off on the same gateway lets a later stream through
	// event by event.
	gw.BufferStreams(false)
	conn2, br2 := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	live := gatewayTestStreamStart(t, conn2, br2, "/live")
	got := gatewayTestEventuallyRead(t, gatewayTestReadExact(live.Body, len("data: live\n\n")), "the live event with buffering off")
	if string(got) != "data: live\n\n" {
		t.Fatalf("live read = %q, want the first event", got)
	}
	liveFn()
}

func TestGatewayBuffersFlushAt64KiB(t *testing.T) {
	// The threshold this test pins, written here so a change to the package's
	// value cannot move it along with the code.
	const flushAt = 64 << 10
	reach := make(chan struct{})
	var reachOnce sync.Once
	reachFn := func() { reachOnce.Do(func() { close(reach) }) }
	t.Cleanup(reachFn)
	afterFlush := make(chan struct{})
	var afterOnce sync.Once
	afterFn := func() { afterOnce.Do(func() { close(afterFlush) }) }
	t.Cleanup(afterFn)
	releaseEnd := make(chan struct{})
	var endOnce sync.Once
	endFn := func() { endOnce.Do(func() { close(releaseEnd) }) }
	t.Cleanup(endFn)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		// Hold one byte short of the flush size, so the test can see the
		// threshold itself rather than only that it is at most 64 KiB.
		_, _ = w.Write(bytes.Repeat([]byte("x"), flushAt-1))
		w.(http.Flusher).Flush()
		select {
		case <-reach:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte("y"))
		w.(http.Flusher).Flush()
		select {
		case <-afterFlush:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "tail")
		w.(http.Flusher).Flush()
		select {
		case <-releaseEnd:
		case <-r.Context().Done():
		}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	gw.BufferStreams(true)

	if _, err := io.WriteString(conn, "GET /big HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	flush := gatewayTestReadExact(resp.Body, flushAt)
	gatewayTestExpectNoRead(t, flush, 200*time.Millisecond, "the held bytes short of the flush size")
	reachFn()
	got := gatewayTestEventuallyRead(t, flush, "the first 64 KiB")
	if len(got) != flushAt {
		t.Fatalf("read %d bytes, want %d", len(got), flushAt)
	}
	// Bytes after the flush are held again until the response ends.
	tail := gatewayTestReadExact(resp.Body, len("tail"))
	afterFn()
	gatewayTestExpectNoRead(t, tail, 200*time.Millisecond, "the bytes after the flush")
	endFn()
	if got := string(gatewayTestEventuallyRead(t, tail, "the bytes after the flush when the response ends")); got != "tail" {
		t.Fatalf("read %q after the response ended, want tail", got)
	}
}

func TestGatewayCutsIdleStreams(t *testing.T) {
	upstreamClosed := make(chan struct{}, 1)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		upstreamClosed <- struct{}{}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /idle HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	gatewayTestEventuallyRead(t, gatewayTestReadExact(resp.Body, len("data: one\n\n")), "the first event")

	gw.CutStreamsAfter(100 * time.Millisecond)
	select {
	case <-upstreamClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("the idle cut did not close the upstream connection")
	}
	buf := make([]byte, 1)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := resp.Body.Read(buf); err == nil {
		t.Fatal("the idle cut did not close the client connection")
	}
}

func TestGatewayCutLeavesBusyStream(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for i := 0; i < 20; i++ {
			_, _ = io.WriteString(w, "data: tick\n\n")
			w.(http.Flusher).Flush()
			time.Sleep(50 * time.Millisecond)
		}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /busy HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	// A byte every 50ms is far inside the 1s idle time, so no tick may be cut.
	gw.CutStreamsAfter(1 * time.Second)
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading a busy stream: %v", err)
	}
	if got := strings.Count(string(data), "data: tick"); got != 20 {
		t.Fatalf("received %d ticks, want 20; the cut ended a stream that carried bytes", got)
	}
}

func TestGatewayCutOff(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(300 * time.Millisecond)
		_, _ = io.WriteString(w, "data: two\n\n")
		w.(http.Flusher).Flush()
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	gw.CutStreamsAfter(100 * time.Millisecond)
	gw.CutStreamsAfter(0)

	if _, err := io.WriteString(conn, "GET /off HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading with the cut off: %v", err)
	}
	if !strings.Contains(string(data), "data: two") {
		t.Fatalf("body = %q, want the second event after the idle time", data)
	}
}

func TestGatewayCutsIdleUpgrade(t *testing.T) {
	upstreamClosed := make(chan struct{}, 1)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.ReadAll(conn)
		upstreamClosed <- struct{}{}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET /up HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	gw.CutStreamsAfter(100 * time.Millisecond)
	select {
	case <-upstreamClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("the idle cut did not close the upgraded connection")
	}
	if _, err := br.ReadByte(); err == nil {
		t.Fatal("the idle cut did not close the client side of the upgrade")
	}
}

func TestGatewayStall(t *testing.T) {
	releaseTwo := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(releaseTwo) }) }
	t.Cleanup(releaseFn)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "one\n")
		w.(http.Flusher).Flush()
		select {
		case <-releaseTwo:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "two\n")
		w.(http.Flusher).Flush()
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /stall HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers: %v", err)
	}
	gatewayTestEventuallyRead(t, gatewayTestReadExact(resp.Body, len("one\n")), "the first event")

	if _, err := gw.Stall(GatewayMatch{Path: "/missing"}); err == nil {
		t.Fatal("Stall with no matching connection succeeded")
	}
	id, err := gw.Stall(GatewayMatch{Path: "/stall"})
	if err != nil {
		t.Fatalf("stalling the stream: %v", err)
	}
	releaseFn()
	second := gatewayTestReadExact(resp.Body, len("two\n"))
	gatewayTestExpectNoRead(t, second, 200*time.Millisecond, "a stalled stream")
	gw.Unstall(id)
	if got := string(gatewayTestEventuallyRead(t, second, "the second event after Unstall")); got != "two\n" {
		t.Fatalf("unstalled read = %q, want two", got)
	}
}

func TestGatewayStallUpgradeBothWays(t *testing.T) {
	push := make(chan struct{})
	var pushOnce sync.Once
	pushFn := func() { pushOnce.Do(func() { close(push) }) }
	t.Cleanup(pushFn)
	upstreamGot := make(chan string, 1)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_ = rw.Flush()
		go func() {
			<-push
			_, _ = conn.Write([]byte("pong"))
		}()
		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err == nil {
			upstreamGot <- string(buf)
		}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET /up HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	if _, err := http.ReadResponse(br, &http.Request{Method: "GET"}); err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	probe, err := gw.Stall(GatewayMatch{Path: "/up"})
	if err != nil {
		t.Fatalf("stalling the upgrade: %v", err)
	}
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatalf("writing through the stalled upgrade: %v", err)
	}
	pushFn()
	down := gatewayTestReadExact(br, 4)
	gatewayTestExpectNoRead(t, down, 200*time.Millisecond, "a stalled upgrade")
	select {
	case got := <-upstreamGot:
		t.Fatalf("the stalled upgrade delivered %q upstream", got)
	case <-time.After(200 * time.Millisecond):
	}
	gw.Unstall(probe)
	select {
	case got := <-upstreamGot:
		if got != "ping" {
			t.Fatalf("upstream received %q, want ping", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unstall did not deliver the client's bytes upstream")
	}
	if got := string(gatewayTestEventuallyRead(t, down, "the stalled downstream bytes")); got != "pong" {
		t.Fatalf("downstream read = %q, want pong", got)
	}
}

func TestGatewayStallOnlyMatchedConnection(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "first\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "second\n")
		w.(http.Flusher).Flush()
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	cfg := gatewayTestClientConfig(t, ca)
	connA, brA := gatewayTestDial(t, gw.Addr(), cfg)
	connB, brB := gatewayTestDial(t, gw.Addr(), cfg)
	respA := gatewayTestStreamStart(t, connA, brA, "/a")
	respB := gatewayTestStreamStart(t, connB, brB, "/b")
	gatewayTestEventuallyRead(t, gatewayTestReadExact(respA.Body, len("first\n")), "A's first event")
	gatewayTestEventuallyRead(t, gatewayTestReadExact(respB.Body, len("first\n")), "B's first event")

	id, err := gw.Stall(GatewayMatch{Path: "/a"})
	if err != nil {
		t.Fatalf("stalling A: %v", err)
	}
	releaseFn()
	readA := gatewayTestReadExact(respA.Body, len("second\n"))
	readB := gatewayTestReadExact(respB.Body, len("second\n"))
	if got := string(gatewayTestEventuallyRead(t, readB, "B's second event")); got != "second\n" {
		t.Fatalf("B read = %q, want its event while A is stalled", got)
	}
	gatewayTestExpectNoRead(t, readA, 200*time.Millisecond, "the stalled connection A")
	gw.Unstall(id)
	if got := string(gatewayTestEventuallyRead(t, readA, "A's second event")); got != "second\n" {
		t.Fatalf("A read = %q, want its event after Unstall", got)
	}
}

// gatewayTestStreamStart sends a request whose answer streams and returns the
// response.
func gatewayTestStreamStart(t *testing.T, conn net.Conn, br *bufio.Reader, path string) *http.Response {
	t.Helper()
	if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request for %s: %v", path, err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the response headers for %s: %v", path, err)
	}
	return resp
}

func TestGatewayStallsIdleConnection(t *testing.T) {
	received := make(chan string, 4)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		received <- r.URL.Path
		if r.URL.Path == "/first" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = io.WriteString(w, "second")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	resp, _ := gatewayTestSend(t, conn, br, "GET", "/first", "", nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first status = %d, want 204", resp.StatusCode)
	}
	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("the first request did not reach the upstream")
	}
	id, err := gw.Stall(GatewayMatch{Path: "/first"})
	if err != nil {
		t.Fatalf("stalling the idle connection: %v", err)
	}
	if _, err := io.WriteString(conn, "GET /second HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the second request: %v", err)
	}
	select {
	case path := <-received:
		t.Fatalf("the stalled connection forwarded %q to the upstream before Unstall", path)
	case <-time.After(300 * time.Millisecond):
	}
	gw.Unstall(id)
	select {
	case path := <-received:
		if path != "/second" {
			t.Fatalf("the upstream received %q after Unstall, want /second", path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unstall did not forward the request to the upstream")
	}
	resp2, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the second response: %v", err)
	}
	body, err := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if err != nil {
		t.Fatalf("reading the second body: %v", err)
	}
	if string(body) != "second" {
		t.Fatalf("second body = %q, want second", body)
	}
}

func TestGatewayStallsIdlePooledConnection(t *testing.T) {
	received := make(chan string, 8)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		received <- r.URL.Path
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(1)
	cfg := gatewayTestClientConfig(t, ca)

	connA, brA := gatewayTestDial(t, gw.Addr(), cfg)
	respA, bodyA := gatewayTestSend(t, connA, brA, "GET", "/a", "", nil)
	if respA.StatusCode != http.StatusOK || bodyA != "ok" {
		t.Fatalf("first answer = %d %q, want 200 ok", respA.StatusCode, bodyA)
	}
	select {
	case path := <-received:
		if path != "/a" {
			t.Fatalf("the upstream received %q, want /a", path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first request did not reach the upstream")
	}

	// B takes the pool's only connection once before the stall, so the test
	// knows A has returned it; otherwise the stall could land before A's
	// release and the test would not show A taking the connection.
	connB, brB := gatewayTestDial(t, gw.Addr(), cfg)
	respWarm, bodyWarm := gatewayTestSend(t, connB, brB, "GET", "/warm", "", nil)
	if respWarm.StatusCode != http.StatusOK || bodyWarm != "ok" {
		t.Fatalf("warm answer = %d %q, want 200 ok", respWarm.StatusCode, bodyWarm)
	}
	select {
	case path := <-received:
		if path != "/warm" {
			t.Fatalf("the upstream received %q, want /warm", path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the warm request did not reach the upstream")
	}

	id, err := gw.Stall(GatewayMatch{Path: "/a"})
	if err != nil {
		t.Fatalf("stalling the idle pooled connection: %v", err)
	}
	if _, err := io.WriteString(connA, "GET /x HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the stalled request: %v", err)
	}

	// The stalled connection must not take the pool's only connection while the
	// gate holds it, so client B can still use it.
	answered := make(chan gatewayRead, 1)
	go func() {
		resp, err := http.ReadResponse(brB, &http.Request{Method: "GET"})
		if err != nil {
			answered <- gatewayRead{err: err}
			return
		}
		if resp.StatusCode != http.StatusOK {
			answered <- gatewayRead{err: fmt.Errorf("status %d", resp.StatusCode)}
			return
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		answered <- gatewayRead{data: body, err: err}
	}()
	if _, err := io.WriteString(connB, "GET /b HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing B's request: %v", err)
	}
	if got := string(gatewayTestEventuallyRead(t, answered, "B's answer while A is stalled")); got != "ok" {
		t.Fatalf("B's body = %q, want ok", got)
	}
	select {
	case path := <-received:
		if path != "/b" {
			t.Fatalf("the upstream received %q, want /b before Unstall", path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("B's request did not reach the upstream before Unstall")
	}
	select {
	case path := <-received:
		t.Fatalf("the stalled connection forwarded %q to the upstream before Unstall", path)
	case <-time.After(300 * time.Millisecond):
	}

	gw.Unstall(id)
	select {
	case path := <-received:
		if path != "/x" {
			t.Fatalf("the upstream received %q after Unstall, want /x", path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unstall did not forward the stalled request")
	}
}

func TestGatewayStallRecordsArrivingRequest(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	resp, body := gatewayTestSend(t, conn, br, "GET", "/first", "", nil)
	if resp.StatusCode != http.StatusOK || body != "ok" {
		t.Fatalf("first answer = %d %q, want 200 ok", resp.StatusCode, body)
	}

	id, err := gw.Stall(GatewayMatch{Path: "/first"})
	if err != nil {
		t.Fatalf("stalling the idle connection: %v", err)
	}
	if _, err := io.WriteString(conn, "GET /x HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the stalled request: %v", err)
	}

	// The request is recorded as it arrives, before Unstall, so RequestLines
	// keeps arrival order and a later match can select it.
	gatewayTestEventuallyRequestLine(t, gw, "GET /x HTTP/1.1")

	gw.Unstall(id)
	resp2, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the stalled answer: %v", err)
	}
	body2, err := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if err != nil {
		t.Fatalf("reading the stalled body: %v", err)
	}
	if string(body2) != "ok" {
		t.Fatalf("stalled body = %q, want ok", body2)
	}
}

func TestGatewayStallsBeforeResponseHeaders(t *testing.T) {
	requestSeen := make(chan struct{})
	var seenOnce sync.Once
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		seenOnce.Do(func() { close(requestSeen) })
		time.Sleep(300 * time.Millisecond)
		_, _ = io.WriteString(w, "late")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /slow HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	select {
	case <-requestSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("the request did not reach the upstream")
	}
	id, err := gw.Stall(GatewayMatch{Path: "/slow"})
	if err != nil {
		t.Fatalf("stalling the exchange: %v", err)
	}
	headersSeen := make(chan struct{})
	answered := make(chan gatewayRead, 1)
	go func() {
		resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
		if err != nil {
			answered <- gatewayRead{err: err}
			return
		}
		close(headersSeen)
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		answered <- gatewayRead{data: body, err: err}
	}()
	select {
	case <-headersSeen:
		t.Fatal("the stalled exchange delivered response headers before Unstall")
	case <-time.After(700 * time.Millisecond):
	}
	gw.Unstall(id)
	select {
	case got := <-answered:
		if got.err != nil {
			t.Fatalf("reading the response after Unstall: %v", got.err)
		}
		if string(got.data) != "late" {
			t.Fatalf("body = %q, want late", got.data)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unstall did not deliver the response")
	}
}

func TestGatewayForgeAndStripHeader(t *testing.T) {
	up := gatewayTestStartUpstream(t, gatewayTestEcho)
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))

	gw.ForgeHeader("1.2.3.4")
	_, body := gatewayTestSend(t, conn, br, "GET", "/", "", map[string]string{"X-Forwarded-For": "10.0.0.1"})
	if !strings.Contains(body, `xff="1.2.3.4"`) {
		t.Fatalf("forged body = %q, want the forged value", body)
	}

	gw.ForgeHeader("")
	_, body = gatewayTestSend(t, conn, br, "GET", "/", "", map[string]string{"X-Forwarded-For": "10.0.0.1"})
	if !strings.Contains(body, `xff="10.0.0.1, 127.0.0.1"`) {
		t.Fatalf("body after ForgeHeader(\"\") = %q, want the ordinary rule", body)
	}

	gw.StripHeader(true)
	_, body = gatewayTestSend(t, conn, br, "GET", "/", "", map[string]string{"X-Forwarded-For": "10.0.0.1"})
	if !strings.Contains(body, `xff=""`) {
		t.Fatalf("stripped body = %q, want no forwarding header", body)
	}

	gw.ForgeHeader("9.9.9.9")
	_, body = gatewayTestSend(t, conn, br, "GET", "/", "", nil)
	if !strings.Contains(body, `xff=""`) {
		t.Fatalf("body with strip and forge = %q, want stripping to win", body)
	}

	gw.StripHeader(false)
	_, body = gatewayTestSend(t, conn, br, "GET", "/", "", nil)
	if !strings.Contains(body, `xff="9.9.9.9"`) {
		t.Fatalf("body after StripHeader(false) = %q, want the forged value", body)
	}
}

func TestGatewayDelayUpgrade(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/refuse" {
			http.Error(w, "no", http.StatusBadRequest)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.Copy(io.Discard, conn)
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	cfg := gatewayTestClientConfig(t, ca)
	const delay = 150 * time.Millisecond
	request := "GET %s HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"

	gw.DelayUpgrade(delay)
	for _, path := range []string{"/up", "/refuse"} {
		conn, br := gatewayTestDial(t, gw.Addr(), cfg)
		start := time.Now()
		if _, err := io.WriteString(conn, fmt.Sprintf(request, path)); err != nil {
			t.Fatalf("%s: writing the request: %v", path, err)
		}
		if _, err := http.ReadResponse(br, &http.Request{Method: "GET"}); err != nil {
			t.Fatalf("%s: reading the answer: %v", path, err)
		}
		if elapsed := time.Since(start); elapsed < delay/2 {
			t.Fatalf("%s: answer arrived after %s, want at least %s", path, elapsed, delay)
		}
	}

	gw.DelayUpgrade(0)
	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	start := time.Now()
	if _, err := io.WriteString(conn, fmt.Sprintf(request, "/up")); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	if _, err := http.ReadResponse(br, &http.Request{Method: "GET"}); err != nil {
		t.Fatalf("reading the answer: %v", err)
	}
	if elapsed := time.Since(start); elapsed > delay {
		t.Fatalf("answer arrived after %s with the delay off, want under %s", elapsed, delay)
	}
}

func TestGatewayPoolSpreadsOverConnections(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(3)
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))

	peers := map[string]bool{}
	for i := 0; i < 3; i++ {
		resp, _ := gatewayTestSend(t, conn, br, "GET", "/n"+strconv.Itoa(i), "", nil)
		peers[gatewayTestPeer(resp)] = true
	}
	if len(peers) < 2 {
		t.Fatalf("sequential requests reached the upstream over %d connection(s), want more than one", len(peers))
	}
	if got := up.accepted.Load(); got > 3 {
		t.Fatalf("the pool opened %d upstream connections, want at most 3", got)
	}
}

func TestGatewayPoolSharesBetweenClients(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(3)
	cfg := gatewayTestClientConfig(t, ca)

	connA, brA := gatewayTestDial(t, gw.Addr(), cfg)
	aPeers := map[string]bool{}
	for i := 0; i < 3; i++ {
		resp, _ := gatewayTestSend(t, connA, brA, "GET", "/a"+strconv.Itoa(i), "", nil)
		aPeers[gatewayTestPeer(resp)] = true
	}
	connB, brB := gatewayTestDial(t, gw.Addr(), cfg)
	respB, _ := gatewayTestSend(t, connB, brB, "GET", "/b", "", nil)
	if !aPeers[gatewayTestPeer(respB)] {
		t.Fatalf("client B used upstream %q, which client A never used; the pool did not share", gatewayTestPeer(respB))
	}
	if got := up.accepted.Load(); got > 3 {
		t.Fatalf("the pool opened %d upstream connections, want at most 3", got)
	}
}

func TestGatewayPoolWaitsWhenFull(t *testing.T) {
	hold := make(chan struct{})
	var holdOnce sync.Once
	holdFn := func() { holdOnce.Do(func() { close(hold) }) }
	t.Cleanup(holdFn)
	holdStarted := make(chan struct{}, 4)
	fourthStarted := make(chan struct{}, 1)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fourth" {
			fourthStarted <- struct{}{}
			_, _ = io.WriteString(w, "ok")
			return
		}
		holdStarted <- struct{}{}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-hold:
		case <-r.Context().Done():
		}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(3)
	cfg := gatewayTestClientConfig(t, ca)

	for i := 0; i < 3; i++ {
		conn, br := gatewayTestDial(t, gw.Addr(), cfg)
		if _, err := io.WriteString(conn, "GET /hold HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
			t.Fatalf("writing hold request %d: %v", i, err)
		}
		if _, err := http.ReadResponse(br, &http.Request{Method: "GET"}); err != nil {
			t.Fatalf("reading hold answer %d: %v", i, err)
		}
		select {
		case <-holdStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("a hold request did not reach the upstream")
		}
	}

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	if _, err := io.WriteString(conn, "GET /fourth HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the fourth request: %v", err)
	}
	select {
	case <-fourthStarted:
		t.Fatal("the fourth request reached the upstream while all three pooled connections were busy")
	case <-time.After(200 * time.Millisecond):
	}
	holdFn()
	select {
	case <-fourthStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the fourth request did not reach the upstream after a pooled connection freed")
	}
	if _, err := http.ReadResponse(br, &http.Request{Method: "GET"}); err != nil {
		t.Fatalf("reading the fourth answer: %v", err)
	}
}

func TestGatewayPoolKeepsIdleAfterClientClose(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(3)
	cfg := gatewayTestClientConfig(t, ca)

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	gatewayTestSend(t, conn, br, "GET", "/warm", "", nil)
	_ = conn.Close()

	// Give the gateway time to close the pooled connection if it were going to.
	time.Sleep(200 * time.Millisecond)
	if got := up.closed.Load(); got != 0 {
		t.Fatalf("closing a client connection between requests closed %d pooled connection(s)", got)
	}
}

func TestGatewayPoolKeepsIdleAfterClientCloseDuringHandoff(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	handedOff := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	gw, ca := gatewayTestStartWithConfig(t, GatewayConfig{
		Upstream: up.Listener.Addr().String(),
		// Hold the serve loop after it handed the answer to the client and
		// before it stops the client watcher, so the close below lands in the
		// window a spread-out close races into on a loaded runner.
		AfterResponse: func() {
			once.Do(func() {
				close(handedOff)
				<-release
			})
		},
	})
	gw.PoolUpstream(3)
	cfg := gatewayTestClientConfig(t, ca)

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	gatewayTestSend(t, conn, br, "GET", "/warm", "", nil)
	select {
	case <-handedOff:
	case <-time.After(5 * time.Second):
		t.Fatal("the gateway did not hand the answer to its client")
	}
	_ = conn.Close()
	// Let the close watcher see the close while the serve loop still holds at
	// the handoff, with margin over its tick on a loaded runner.
	time.Sleep(500 * time.Millisecond)
	close(release)
	time.Sleep(200 * time.Millisecond)
	if got := up.closed.Load(); got != 0 {
		t.Fatalf("closing a client connection during the handoff closed %d pooled connection(s)", got)
	}
}

func TestGatewayPoolReplacesUpstreamClosedIdle(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(1)
	cfg := gatewayTestClientConfig(t, ca)

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	resp, body := gatewayTestSend(t, conn, br, "GET", "/first", "", nil)
	if resp.StatusCode != http.StatusOK || body != "ok" {
		t.Fatalf("first answer = %d %q, want 200 ok", resp.StatusCode, body)
	}
	if got := up.accepted.Load(); got != 1 {
		t.Fatalf("the pool opened %d connections, want 1", got)
	}
	// The upstream closes the idle pooled connection behind the gateway.
	up.CloseClientConnections()
	gatewayTestWaitClosed(t, up, 1)

	resp2, body2 := gatewayTestSend(t, conn, br, "GET", "/second", "", nil)
	if resp2.StatusCode != http.StatusOK || body2 != "ok" {
		t.Fatalf("second answer = %d %q, want 200 ok", resp2.StatusCode, body2)
	}
	if got := up.accepted.Load(); got != 2 {
		t.Fatalf("the gateway reused a closed pooled connection: accepted = %d, want 2", got)
	}
}

func TestGatewayPoolKeepsConnectionOnClientCloseRequest(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(1)
	cfg := gatewayTestClientConfig(t, ca)

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	resp, body := gatewayTestSend(t, conn, br, "GET", "/one", "", map[string]string{"Connection": "close"})
	if resp.StatusCode != http.StatusOK || body != "ok" {
		t.Fatalf("answer = %d %q, want 200 ok", resp.StatusCode, body)
	}
	// The client connection closes as asked, but the shared pooled upstream
	// connection stays open.
	if got := up.closed.Load(); got != 0 {
		t.Fatalf("the client's Connection: close closed %d pooled connection(s)", got)
	}
	conn2, br2 := gatewayTestDial(t, gw.Addr(), cfg)
	resp2, body2 := gatewayTestSend(t, conn2, br2, "GET", "/two", "", nil)
	if resp2.StatusCode != http.StatusOK || body2 != "ok" {
		t.Fatalf("second answer = %d %q, want 200 ok", resp2.StatusCode, body2)
	}
	if got := up.accepted.Load(); got != 1 {
		t.Fatalf("the second request opened a new upstream connection: accepted = %d", got)
	}
}

func TestGatewayClientCloseMidRequest(t *testing.T) {
	ctxDone := make(chan struct{}, 1)
	started := make(chan struct{})
	var startedOnce sync.Once
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		startedOnce.Do(func() { close(started) })
		select {
		case <-r.Context().Done():
			ctxDone <- struct{}{}
		case <-time.After(5 * time.Second):
		}
		_, _ = io.WriteString(w, "late")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, _ := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	if _, err := io.WriteString(conn, "GET /slow HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the slow request: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the slow request did not reach the upstream")
	}
	_ = conn.Close()

	select {
	case <-ctxDone:
	case <-time.After(3 * time.Second):
		t.Fatal("closing the client mid-request did not end the upstream request")
	}
}

func TestGatewayPoolClientCloseMidRequest(t *testing.T) {
	ctxDone := make(chan struct{}, 1)
	started := make(chan struct{})
	var startedOnce sync.Once
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/slow" {
			_, _ = io.WriteString(w, "ok")
			return
		}
		startedOnce.Do(func() { close(started) })
		select {
		case <-r.Context().Done():
			ctxDone <- struct{}{}
		case <-time.After(5 * time.Second):
		}
		_, _ = io.WriteString(w, "late")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(3)
	cfg := gatewayTestClientConfig(t, ca)

	// Fill the pool with three connections and leave them idle.
	warm, warmBR := gatewayTestDial(t, gw.Addr(), cfg)
	for i := 0; i < 3; i++ {
		gatewayTestSend(t, warm, warmBR, "GET", "/warm"+strconv.Itoa(i), "", nil)
	}
	if got := up.accepted.Load(); got != 3 {
		t.Fatalf("warming opened %d upstream connections, want 3", got)
	}

	conn, _ := gatewayTestDial(t, gw.Addr(), cfg)
	if _, err := io.WriteString(conn, "GET /slow HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the slow request: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the slow request did not reach the upstream")
	}
	_ = conn.Close()

	select {
	case <-ctxDone:
	case <-time.After(3 * time.Second):
		t.Fatal("closing the client mid-request did not end the upstream request")
	}
	// The close ends only the busy pooled connection, not the idle ones.
	gatewayTestWaitClosed(t, up, 1)
	gatewayTestExpectNoClose(t, up, 1, 300*time.Millisecond)
	// The remaining idle pooled connections are still usable.
	conn2, br2 := gatewayTestDial(t, gw.Addr(), cfg)
	resp, body := gatewayTestSend(t, conn2, br2, "GET", "/after", "", nil)
	if resp.StatusCode != http.StatusOK || body != "ok" {
		t.Fatalf("later answer = %d %q, want 200 ok", resp.StatusCode, body)
	}
}

func TestGatewayPoolReplacesClosedUpstream(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/close" {
			w.Header().Set("Connection", "close")
		}
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(1)
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	gatewayTestSend(t, conn, br, "GET", "/close", "", nil)
	afterClose := up.accepted.Load()
	// The upstream's Connection: close ends the client connection too, so a new
	// client connection carries the later request.
	conn2, br2 := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	gatewayTestSend(t, conn2, br2, "GET", "/plain", "", nil)
	if got := up.accepted.Load(); got <= afterClose {
		t.Fatalf("a later request reused a closed pooled connection: accepted stayed %d", afterClose)
	}
}

func TestGatewayPoolUpgradeDedicated(t *testing.T) {
	upgradeClosed := make(chan struct{}, 1)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "echo" {
			_, _ = io.WriteString(w, "ok")
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.Copy(io.Discard, conn)
		_ = conn.Close()
		upgradeClosed <- struct{}{}
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(1)
	cfg := gatewayTestClientConfig(t, ca)

	// Warm the only pooled connection and leave it idle, so an upgrade that
	// went through the pool would reuse it instead of opening a connection.
	plain, plainBR := gatewayTestDial(t, gw.Addr(), cfg)
	gatewayTestSend(t, plain, plainBR, "GET", "/plain", "", nil)
	if got := up.accepted.Load(); got != 1 {
		t.Fatalf("the pool opened %d connections while warming, want 1", got)
	}

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	req := "GET /up HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	if _, err := http.ReadResponse(br, &http.Request{Method: "GET"}); err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	if got := up.accepted.Load(); got != 2 {
		t.Fatalf("the upgrade reused the idle pooled connection: accepted = %d, want 2", got)
	}
	_ = conn.Close()
	select {
	case <-upgradeClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("the upgrade's upstream connection did not close with its client")
	}
}

func TestGatewayPoolShrinks(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	gw.PoolUpstream(3)
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	for i := 0; i < 3; i++ {
		gatewayTestSend(t, conn, br, "GET", "/n"+strconv.Itoa(i), "", nil)
	}
	if got := up.accepted.Load(); got != 3 {
		t.Fatalf("the pool opened %d connections, want 3", got)
	}
	gw.PoolUpstream(1)
	gatewayTestWaitClosed(t, up, 2)
	gw.PoolUpstream(0)
	gatewayTestWaitClosed(t, up, 3)
}

// gatewayTestWaitClosed waits until the upstream has closed want connections.
func gatewayTestWaitClosed(t *testing.T, up *gatewayTestUpstream, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for up.closed.Load() < want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := up.closed.Load(); got < want {
		t.Fatalf("%d upstream connections closed, want %d", got, want)
	}
}

// gatewayTestExpectNoClose fails when the upstream's closed count differs from
// want at any point within d.
func gatewayTestExpectNoClose(t *testing.T, up *gatewayTestUpstream, want int64, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		if got := up.closed.Load(); got != want {
			t.Fatalf("%d upstream connections closed, want exactly %d", got, want)
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestGatewayPoolKeepsClientMode(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	cfg := gatewayTestClientConfig(t, ca)

	conn, br := gatewayTestDial(t, gw.Addr(), cfg)
	resp1, _ := gatewayTestSend(t, conn, br, "GET", "/one", "", nil)
	gw.PoolUpstream(3)
	resp2, _ := gatewayTestSend(t, conn, br, "GET", "/two", "", nil)
	if gatewayTestPeer(resp1) != gatewayTestPeer(resp2) {
		t.Fatalf("a client opened before the pool switch changed mode: %q then %q",
			gatewayTestPeer(resp1), gatewayTestPeer(resp2))
	}

	// The other direction: a client opened with the pool on keeps its mode
	// after the pool is switched off, so each request after the switch dials
	// its own connection rather than reusing one.
	gw.PoolUpstream(3)
	pooled, pooledBR := gatewayTestDial(t, gw.Addr(), cfg)
	respP1, _ := gatewayTestSend(t, pooled, pooledBR, "GET", "/p1", "", nil)
	gw.PoolUpstream(0)
	respP2, _ := gatewayTestSend(t, pooled, pooledBR, "GET", "/p2", "", nil)
	if gatewayTestPeer(respP1) == gatewayTestPeer(respP2) {
		t.Fatalf("a client opened with the pool on changed mode: %q then %q",
			gatewayTestPeer(respP1), gatewayTestPeer(respP2))
	}
	respP3, _ := gatewayTestSend(t, pooled, pooledBR, "GET", "/p3", "", nil)
	if gatewayTestPeer(respP2) == gatewayTestPeer(respP3) {
		t.Fatalf("a client opened with the pool on reused its upstream after the pool was switched off: %q then %q",
			gatewayTestPeer(respP2), gatewayTestPeer(respP3))
	}
}

// gatewaySilentUpgradeUpstream accepts one upgrade request and never answers it.
// The test closes the returned connection to observe the gateway's close.
func gatewaySilentUpgradeUpstream(t *testing.T) (string, <-chan net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the upgrade upstream: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- conn
		if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return
		}
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		// Never answer; wait for the gateway to close.
		_, _ = io.Copy(io.Discard, conn)
	}()
	return listener.Addr().String(), accepted
}

func TestGatewayPoolCloseEndsDedicatedUpgrade(t *testing.T) {
	addr, accepted := gatewaySilentUpgradeUpstream(t)
	gw, ca := gatewayTestStart(t, addr, "")
	gw.PoolUpstream(1)
	conn, _ := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET /up HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	var upstream net.Conn
	select {
	case upstream = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("the upgrade request did not reach the upstream")
	}

	done := make(chan error, 1)
	go func() { done <- gw.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return while the upgrade answer was outstanding")
	}

	// The upstream sees the dedicated connection close.
	if err := upstream.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	if _, err := io.Copy(io.Discard, upstream); err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatal("Close did not close the dedicated upstream connection")
		}
	}
}

func TestGatewayPoolClientCloseEndsDedicatedUpgrade(t *testing.T) {
	addr, accepted := gatewaySilentUpgradeUpstream(t)
	gw, ca := gatewayTestStart(t, addr, "")
	gw.PoolUpstream(1)
	conn, _ := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
	req := "GET /up HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	var upstream net.Conn
	select {
	case upstream = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("the upgrade request did not reach the upstream")
	}
	_ = conn.Close()

	if err := upstream.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	if _, err := io.Copy(io.Discard, upstream); err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatal("closing the client before the 101 did not close the dedicated upstream connection")
		}
	}
}

// TestGatewayDropsUntil checks the DropUntil rule: a request of the dropped
// class is closed without an answer and never reaches the upstream until a
// request whose method and path equal the ending pair is recorded. A keepalive
// that only shares the ending pair's prefix does not end the rule.
func TestGatewayDropsUntil(t *testing.T) {
	type hit struct{ method, path string }
	hits := make(chan hit, 4)
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		hits <- hit{method: r.Method, path: r.URL.Path}
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	client := gatewayTestClientConfig(t, ca)

	gw.DropUntil("POST", "/v2/dials", "POST", "/v2/registrations")

	// A registered Broker's keepalive shares the ending request's prefix but is
	// not that request, so it is forwarded and does not end the rule.
	conn, br := gatewayTestDial(t, gw.Addr(), client)
	if _, body := gatewayTestSend(t, conn, br, "POST", "/v2/registrations/x/keepalive", "", map[string]string{"Content-Length": "0"}); body != "ok" {
		t.Fatalf("the keepalive answer = %q, want ok", body)
	}
	select {
	case h := <-hits:
		if h.method != "POST" || h.path != "/v2/registrations/x/keepalive" {
			t.Fatalf("the upstream saw %s %s, want POST /v2/registrations/x/keepalive", h.method, h.path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the keepalive did not reach the upstream")
	}

	// A dial after the keepalive is still dropped: the keepalive did not end the
	// rule. The connection is closed with no answer and the upstream never sees
	// it.
	conn, br = gatewayTestDial(t, gw.Addr(), client)
	if _, err := io.WriteString(conn, "POST /v2/dials HTTP/1.1\r\nHost: upstream.test\r\nContent-Length: 0\r\n\r\n"); err != nil {
		t.Fatalf("writing the dial to drop: %v", err)
	}
	if _, err := http.ReadResponse(br, &http.Request{Method: "POST"}); err == nil {
		t.Fatal("a dial after the keepalive got an answer; the keepalive ended the rule")
	}
	select {
	case h := <-hits:
		t.Fatalf("the dropped dial reached the upstream: %s %s", h.method, h.path)
	case <-time.After(100 * time.Millisecond):
	}

	// The exact registration reaches the upstream and is answered, ending the
	// rule.
	conn, br = gatewayTestDial(t, gw.Addr(), client)
	if _, body := gatewayTestSend(t, conn, br, "POST", "/v2/registrations", "", map[string]string{"Content-Length": "0"}); body != "ok" {
		t.Fatalf("the registration answer = %q, want ok", body)
	}
	select {
	case h := <-hits:
		if h.method != "POST" || h.path != "/v2/registrations" {
			t.Fatalf("the upstream saw %s %s, want POST /v2/registrations", h.method, h.path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the registration did not reach the upstream")
	}

	// A dial after the registration is forwarded and answered.
	conn, br = gatewayTestDial(t, gw.Addr(), client)
	if _, body := gatewayTestSend(t, conn, br, "POST", "/v2/dials", "", map[string]string{"Content-Length": "0"}); body != "ok" {
		t.Fatalf("the dial answer after the registration = %q, want ok", body)
	}
	select {
	case h := <-hits:
		if h.method != "POST" || h.path != "/v2/dials" {
			t.Fatalf("the upstream saw %s %s, want POST /v2/dials", h.method, h.path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dial after the registration did not reach the upstream")
	}
}
