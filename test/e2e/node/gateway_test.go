package node

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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
	ca, err := NewTestCA()
	if err != nil {
		t.Fatalf("creating the test authority: %v", err)
	}
	leaf, err := ca.Issue(LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	gw, err := StartGateway(GatewayConfig{
		Listen:   "127.0.0.1:0",
		Upstream: upstream,
		CertPEM:  leaf.CertPEM,
		KeyPEM:   leaf.KeyPEM,
		Header:   header,
	})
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
	if upstreamPeer == conn.LocalAddr().String() {
		t.Fatalf("the upstream saw the client's own address %q as its peer", upstreamPeer)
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
	// A listener whose port is closed refuses the gateway's dial.
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a closed port: %v", err)
	}
	addr := closed.Addr().String()
	_ = closed.Close()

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

func TestGatewayRequestLinesBound(t *testing.T) {
	up := gatewayTestStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	gw, ca := gatewayTestStart(t, up.Listener.Addr().String(), "")
	conn, br := gatewayTestDial(t, gw.Addr(), gatewayTestClientConfig(t, ca))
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
