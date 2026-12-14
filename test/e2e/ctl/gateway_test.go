package ctl_test

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// ctlGatewayUpstream is an httptest server that counts accepted connections.
type ctlGatewayUpstream struct {
	*httptest.Server
	accepted atomic.Int64
}

func ctlGatewayStartUpstream(t *testing.T, handler http.HandlerFunc) *ctlGatewayUpstream {
	t.Helper()
	ts := httptest.NewUnstartedServer(handler)
	up := &ctlGatewayUpstream{Server: ts}
	ts.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			up.accepted.Add(1)
		}
	}
	ts.Start()
	t.Cleanup(ts.Close)
	return up
}

// ctlGatewayAuthority issues a leaf and returns the client configuration that
// trusts only its authority.
func ctlGatewayAuthority(t *testing.T) (*node.TestCA, []byte, []byte, *tls.Config) {
	t.Helper()
	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the test authority: %v", err)
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca.CertPEM()) {
		t.Fatal("the test authority's PEM holds no certificate")
	}
	return ca, leaf.CertPEM, leaf.KeyPEM, &tls.Config{
		RootCAs:    pool,
		ServerName: "gateway.test",
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
	}
}

func ctlGatewayDial(t *testing.T, addr string, cfg *tls.Config) (net.Conn, *bufio.Reader) {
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

// ctlGatewayRequest writes one request and reads its whole answer.
func ctlGatewayRequest(t *testing.T, conn net.Conn, br *bufio.Reader, method, path string, headers map[string]string) (*http.Response, string) {
	t.Helper()
	var head strings.Builder
	head.WriteString(method + " " + path + " HTTP/1.1\r\nHost: upstream.test\r\n")
	for name, value := range headers {
		head.WriteString(name + ": " + value + "\r\n")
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

// ctlGatewayStart starts a gateway through the control protocol.
func ctlGatewayStart(t *testing.T, client *ctl.Client, id, upstream string, certPEM, keyPEM []byte) string {
	t.Helper()
	res, err := client.GatewayStart(t.Context(), ctl.GatewayStartRequest{
		ID:       id,
		Listen:   "127.0.0.1:0",
		Upstream: upstream,
		CertPEM:  certPEM,
		KeyPEM:   keyPEM,
	})
	if err != nil {
		t.Fatalf("starting gateway %q: %v", id, err)
	}
	return res.Addr
}

func TestCtlGatewayRoundTripAndIDs(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	_, certPEM, keyPEM, tlsCfg := ctlGatewayAuthority(t)
	up := ctlGatewayStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "path="+r.URL.Path)
	})
	addr := ctlGatewayStart(t, client, "g", up.Listener.Addr().String(), certPEM, keyPEM)

	conn, br := ctlGatewayDial(t, addr, tlsCfg)
	if _, body := ctlGatewayRequest(t, conn, br, "GET", "/first", nil); body != "path=/first" {
		t.Fatalf("body = %q, want the first path", body)
	}
	if _, body := ctlGatewayRequest(t, conn, br, "POST", "/second", map[string]string{"Content-Length": "0"}); body != "path=/second" {
		t.Fatalf("body = %q, want the second path", body)
	}
	lines, err := client.GatewayRequests(ctx, ctl.GatewayIDRequest{ID: "g"})
	if err != nil {
		t.Fatalf("reading the request lines: %v", err)
	}
	want := []string{"GET /first HTTP/1.1", "POST /second HTTP/1.1"}
	if len(lines.Lines) != len(want) {
		t.Fatalf("request lines = %q, want %q", lines.Lines, want)
	}
	for i := range want {
		if lines.Lines[i] != want[i] {
			t.Fatalf("request line %d = %q, want %q", i, lines.Lines[i], want[i])
		}
	}

	gwLog, err := client.GatewayLog(ctx, ctl.GatewayIDRequest{ID: "g"})
	if err != nil {
		t.Fatalf("reading the gateway log: %v", err)
	}
	if !strings.Contains(string(gwLog.Log), "request GET /first HTTP/1.1") {
		t.Fatalf("the gateway log %q holds no request line", gwLog.Log)
	}
	scan, err := client.GatewayUpstream(ctx, ctl.GatewayUpstreamRequest{ID: "g", Needles: []string{"GET /first HTTP/1.1"}})
	if err != nil {
		t.Fatalf("scanning the gateway upstream: %v", err)
	}
	if scan.Truncated {
		t.Fatal("the gateway upstream recording reports truncation")
	}
	if scan.Bytes <= 0 || len(scan.Found) != 1 || !scan.Found[0] {
		t.Fatalf("gateway upstream scan = %d bytes, %v, want the request line recorded", scan.Bytes, scan.Found)
	}

	if _, err := client.GatewayStart(ctx, ctl.GatewayStartRequest{
		ID: "g", Listen: "127.0.0.1:0", Upstream: up.Listener.Addr().String(), CertPEM: certPEM, KeyPEM: keyPEM,
	}); err == nil {
		t.Fatal("starting gateway g a second time succeeded")
	}
	if _, err := client.GatewayRequests(ctx, ctl.GatewayIDRequest{ID: "missing"}); err == nil {
		t.Fatal("GatewayRequests on an unknown id succeeded")
	}
	if err := client.GatewayStop(ctx, ctl.GatewayIDRequest{ID: "missing"}); err == nil {
		t.Fatal("GatewayStop on an unknown id succeeded")
	}
	if err := client.GatewayStop(ctx, ctl.GatewayIDRequest{ID: "g"}); err != nil {
		t.Fatalf("stopping gateway g: %v", err)
	}
	if _, err := client.GatewayRequests(ctx, ctl.GatewayIDRequest{ID: "g"}); err == nil {
		t.Fatal("GatewayRequests after GatewayStop succeeded")
	}
}

func TestCtlGatewayFaults(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	_, certPEM, keyPEM, tlsCfg := ctlGatewayAuthority(t)

	streamRelease := make(chan struct{})
	var streamOnce sync.Once
	streamFn := func() { streamOnce.Do(func() { close(streamRelease) }) }
	t.Cleanup(streamFn)
	stallRelease := make(chan struct{})
	var stallOnce sync.Once
	stallFn := func() { stallOnce.Do(func() { close(stallRelease) }) }
	t.Cleanup(stallFn)

	up := ctlGatewayStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "one\n")
			w.(http.Flusher).Flush()
			select {
			case <-streamRelease:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "two\n")
			w.(http.Flusher).Flush()
		case "/idle":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "one\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/stall":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "one\n")
			w.(http.Flusher).Flush()
			select {
			case <-stallRelease:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "two\n")
			w.(http.Flusher).Flush()
		case "/upgrade":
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
			_, _ = io.Copy(io.Discard, conn)
		default:
			w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
			_, _ = io.WriteString(w, `xff="`+r.Header.Get("X-Forwarded-For")+`"`)
		}
	})
	addr := ctlGatewayStart(t, client, "g", up.Listener.Addr().String(), certPEM, keyPEM)
	conn, br := ctlGatewayDial(t, addr, tlsCfg)

	if err := client.GatewayForge(ctx, ctl.GatewayForgeRequest{ID: "g", Value: "1.2.3.4"}); err != nil {
		t.Fatalf("forging the header: %v", err)
	}
	if _, body := ctlGatewayRequest(t, conn, br, "GET", "/", nil); !strings.Contains(body, `xff="1.2.3.4"`) {
		t.Fatalf("forged body = %q", body)
	}
	if err := client.GatewayForge(ctx, ctl.GatewayForgeRequest{ID: "g", Value: ""}); err != nil {
		t.Fatalf("turning forging off: %v", err)
	}
	if err := client.GatewayStrip(ctx, ctl.GatewayStripRequest{ID: "g", On: true}); err != nil {
		t.Fatalf("stripping the header: %v", err)
	}
	if _, body := ctlGatewayRequest(t, conn, br, "GET", "/", map[string]string{"X-Forwarded-For": "10.0.0.1"}); !strings.Contains(body, `xff=""`) {
		t.Fatalf("stripped body = %q", body)
	}
	if err := client.GatewayStrip(ctx, ctl.GatewayStripRequest{ID: "g", On: false}); err != nil {
		t.Fatalf("turning stripping off: %v", err)
	}

	// Buffering holds an event until the response ends.
	if err := client.GatewayBuffer(ctx, ctl.GatewayBufferRequest{ID: "g", On: true}); err != nil {
		t.Fatalf("turning buffering on: %v", err)
	}
	buffered := ctlGatewayStreamStart(t, conn, br, "/stream")
	held := ctlGatewayReadExact(buffered.Body, len("one\n"))
	select {
	case got := <-held:
		t.Fatalf("buffering delivered %q before the response ended", got)
	case <-time.After(150 * time.Millisecond):
	}
	streamFn()
	if got := string(<-held); got != "one\n" {
		t.Fatalf("buffered read = %q, want one", got)
	}
	if err := client.GatewayBuffer(ctx, ctl.GatewayBufferRequest{ID: "g", On: false}); err != nil {
		t.Fatalf("turning buffering off: %v", err)
	}
	conn2, br2 := ctlGatewayDial(t, addr, tlsCfg)

	// The idle cut ends a stream that carries no bytes.
	if err := client.GatewayCut(ctx, ctl.GatewayCutRequest{ID: "g", IdleMS: 100}); err != nil {
		t.Fatalf("setting the idle cut: %v", err)
	}
	idle := ctlGatewayStreamStart(t, conn2, br2, "/idle")
	if got := string(<-ctlGatewayReadExact(idle.Body, len("one\n"))); got != "one\n" {
		t.Fatalf("idle read = %q, want one", got)
	}
	cutStart := time.Now()
	_ = conn2.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, readErr := idle.Body.Read(make([]byte, 1))
	if readErr == nil {
		t.Fatal("the idle cut did not end the stream")
	}
	if errors.Is(readErr, os.ErrDeadlineExceeded) {
		t.Fatal("the idle cut did not end the stream; the read only reached its deadline")
	}
	if elapsed := time.Since(cutStart); elapsed > 2*time.Second {
		t.Fatalf("the idle cut ended the stream after %s, want clearly under the read deadline", elapsed)
	}
	if err := client.GatewayCut(ctx, ctl.GatewayCutRequest{ID: "g", IdleMS: 0}); err != nil {
		t.Fatalf("turning the idle cut off: %v", err)
	}

	// A stall holds the matched connection and Unstall releases it.
	conn3, br3 := ctlGatewayDial(t, addr, tlsCfg)
	stalled := ctlGatewayStreamStart(t, conn3, br3, "/stall")
	if got := string(<-ctlGatewayReadExact(stalled.Body, len("one\n"))); got != "one\n" {
		t.Fatalf("stall read = %q, want one", got)
	}
	stall, err := client.GatewayStall(ctx, ctl.GatewayStallRequest{ID: "g", Match: ctl.GatewayMatch{Path: "/stall"}})
	if err != nil {
		t.Fatalf("stalling the stream: %v", err)
	}
	stallFn()
	pending := ctlGatewayReadExact(stalled.Body, len("two\n"))
	select {
	case got := <-pending:
		t.Fatalf("the stalled stream delivered %q", got)
	case <-time.After(150 * time.Millisecond):
	}
	if err := client.GatewayUnstall(ctx, ctl.GatewayUnstallRequest{ID: "g", Stall: stall.Stall}); err != nil {
		t.Fatalf("unstalling the stream: %v", err)
	}
	if got := string(<-pending); got != "two\n" {
		t.Fatalf("unstalled read = %q, want two", got)
	}
	if _, err := client.GatewayStall(ctx, ctl.GatewayStallRequest{ID: "g", Match: ctl.GatewayMatch{Path: "/missing"}}); err == nil {
		t.Fatal("stalling with no matching connection succeeded")
	}

	// The upgrade delay holds the answer.
	if err := client.GatewayDelayUpgrade(ctx, ctl.GatewayDelayUpgradeRequest{ID: "g", DelayMS: 150}); err != nil {
		t.Fatalf("setting the upgrade delay: %v", err)
	}
	conn4, br4 := ctlGatewayDial(t, addr, tlsCfg)
	start := time.Now()
	if _, err := io.WriteString(conn4, "GET /upgrade HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	if _, err := http.ReadResponse(br4, &http.Request{Method: "GET"}); err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 75*time.Millisecond {
		t.Fatalf("upgrade answer arrived after %s, want a delay", elapsed)
	}
	if err := client.GatewayDelayUpgrade(ctx, ctl.GatewayDelayUpgradeRequest{ID: "g", DelayMS: 0}); err != nil {
		t.Fatalf("turning the upgrade delay off: %v", err)
	}

	// The pool spreads sequential requests over more than one connection.
	if err := client.GatewayPool(ctx, ctl.GatewayPoolRequest{ID: "g", Size: 3}); err != nil {
		t.Fatalf("turning the pool on: %v", err)
	}
	beforePool := up.accepted.Load()
	conn5, br5 := ctlGatewayDial(t, addr, tlsCfg)
	peers := map[string]bool{}
	for i := 0; i < 3; i++ {
		resp, _ := ctlGatewayRequest(t, conn5, br5, "GET", "/", nil)
		peers[resp.Header.Get("X-Upstream-Peer")] = true
	}
	if len(peers) < 2 {
		t.Fatalf("the pool used %d upstream connection(s), want more than one", len(peers))
	}
	if got := up.accepted.Load() - beforePool; got > 3 {
		t.Fatalf("the pool opened %d upstream connections, want at most 3", got)
	}
	if err := client.GatewayPool(ctx, ctl.GatewayPoolRequest{ID: "g", Size: -1}); err == nil {
		t.Fatal("a negative pool size was accepted")
	} else if !strings.Contains(err.Error(), "negative") {
		t.Fatalf("a negative pool size answered %q, want an error naming the negative size", err)
	}
	// The answered error leaves the agent serving later requests.
	if err := client.GatewayPool(ctx, ctl.GatewayPoolRequest{ID: "g", Size: 1}); err != nil {
		t.Fatalf("a pool call after the negative one failed: %v", err)
	}
}

// ctlGatewayStreamStart sends a request whose answer streams and returns the
// response.
func ctlGatewayStreamStart(t *testing.T, conn net.Conn, br *bufio.Reader, path string) *http.Response {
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

// ctlGatewayReadExact reads exactly n bytes in the background.
func ctlGatewayReadExact(r io.Reader, n int) <-chan []byte {
	ch := make(chan []byte, 1)
	go func() {
		buf := make([]byte, n)
		_, _ = io.ReadFull(r, buf)
		ch <- buf
	}()
	return ch
}

func TestCtlGatewayAgentClose(t *testing.T) {
	_, agent, client := newTestAgentWithNode(t)
	ctx := t.Context()
	_, certPEM, keyPEM, tlsCfg := ctlGatewayAuthority(t)
	up := ctlGatewayStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	addr := ctlGatewayStart(t, client, "closing", up.Listener.Addr().String(), certPEM, keyPEM)
	conn, br := ctlGatewayDial(t, addr, tlsCfg)
	if _, body := ctlGatewayRequest(t, conn, br, "GET", "/", nil); body != "ok" {
		t.Fatalf("body = %q, want ok", body)
	}

	closeWithin(t, "the agent", agent.Close)
	if conn, err := net.Dial("tcp", addr); err == nil {
		_ = conn.Close()
		t.Fatal("dialing the gateway after Agent.Close succeeded")
	}
	if _, err := client.GatewayRequests(ctx, ctl.GatewayIDRequest{ID: "closing"}); err == nil {
		t.Fatal("GatewayRequests after Agent.Close succeeded")
	}
}

func TestCtlGatewayRequestUpstreams(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	_, certPEM, keyPEM, tlsCfg := ctlGatewayAuthority(t)
	up := ctlGatewayStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	addr := ctlGatewayStart(t, client, "g", up.Listener.Addr().String(), certPEM, keyPEM)
	conn, br := ctlGatewayDial(t, addr, tlsCfg)
	if _, body := ctlGatewayRequest(t, conn, br, "GET", "/v2/me", nil); body != "ok" {
		t.Fatalf("body = %q, want ok", body)
	}

	res, err := client.GatewayRequestUpstreams(ctx, ctl.GatewayIDRequest{ID: "g"})
	if err != nil {
		t.Fatalf("reading the gateway's forwarded requests: %v", err)
	}
	if len(res.Requests) != 1 {
		t.Fatalf("GatewayRequestUpstreams returned %d requests, want 1", len(res.Requests))
	}
	request := res.Requests[0]
	if request.Line != "GET /v2/me HTTP/1.1" {
		t.Fatalf("request line = %q, want %q", request.Line, "GET /v2/me HTTP/1.1")
	}
	if request.Client != conn.LocalAddr().String() {
		t.Fatalf("request client = %q, want the client %q", request.Client, conn.LocalAddr())
	}
	if request.Upstream == "" {
		t.Fatal("the request names no upstream connection")
	}
}

func TestCtlGatewayUpstreamRecordingLimit(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	_, certPEM, keyPEM, tlsCfg := ctlGatewayAuthority(t)
	// The recording bounds its prefix at 1 MiB; an answer larger than that
	// pushes it past the limit, so the recording must report truncation.
	const size = 2 << 20
	body := strings.Repeat("z", size)
	up := ctlGatewayStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, body)
	})
	addr := ctlGatewayStart(t, client, "g", up.Listener.Addr().String(), certPEM, keyPEM)
	conn, br := ctlGatewayDial(t, addr, tlsCfg)
	if _, got := ctlGatewayRequest(t, conn, br, "GET", "/big", nil); len(got) != size {
		t.Fatalf("body = %d bytes, want the whole %d-byte answer", len(got), size)
	}

	scan, err := client.GatewayUpstream(ctx, ctl.GatewayUpstreamRequest{ID: "g"})
	if err != nil {
		t.Fatalf("scanning the gateway upstream: %v", err)
	}
	if !scan.Truncated {
		t.Fatal("the gateway upstream recording reports no truncation after a 2 MiB answer, want truncation")
	}
}

// TestCtlGatewayRecordLimit checks that a gateway started with RecordLimit
// truncates its upstream recording at that bound rather than the default.
func TestCtlGatewayRecordLimit(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := t.Context()
	_, certPEM, keyPEM, tlsCfg := ctlGatewayAuthority(t)
	const limit = 4096
	early := strings.Repeat("a", 3000) + "EARLY-MARKER"
	late := strings.Repeat("b", 3000) + "LATE-MARKER"
	body := early + late
	up := ctlGatewayStartUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, body)
	})
	res, err := client.GatewayStart(ctx, ctl.GatewayStartRequest{
		ID:          "g",
		Listen:      "127.0.0.1:0",
		Upstream:    up.Listener.Addr().String(),
		CertPEM:     certPEM,
		KeyPEM:      keyPEM,
		RecordLimit: limit,
	})
	if err != nil {
		t.Fatalf("starting the gateway with a record limit: %v", err)
	}
	conn, br := ctlGatewayDial(t, res.Addr, tlsCfg)
	if _, got := ctlGatewayRequest(t, conn, br, "GET", "/limit", nil); len(got) != len(body) {
		t.Fatalf("body = %d bytes, want the whole %d-byte answer", len(got), len(body))
	}
	scan, err := client.GatewayUpstream(ctx, ctl.GatewayUpstreamRequest{ID: "g", Needles: []string{"EARLY-MARKER", "LATE-MARKER"}})
	if err != nil {
		t.Fatalf("scanning the gateway upstream: %v", err)
	}
	if !scan.Truncated {
		t.Fatal("the gateway upstream recording reports no truncation, want truncation at the configured limit")
	}
	if len(scan.Found) != 2 || !scan.Found[0] || scan.Found[1] {
		t.Fatalf("Found = %v, want the early marker recorded and the late marker past the limit", scan.Found)
	}
	if scan.Bytes <= limit {
		t.Fatalf("Bytes = %d, want more than the %d-byte limit", scan.Bytes, limit)
	}
}
