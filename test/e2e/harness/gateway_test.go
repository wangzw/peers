package harness

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

func gatewayHarnessClientConfig(t *testing.T, ca *node.TestCA) *tls.Config {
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

func gatewayHarnessDial(t *testing.T, addr string, cfg *tls.Config) (net.Conn, *bufio.Reader) {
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

func gatewayHarnessRequest(t *testing.T, conn net.Conn, br *bufio.Reader, path string) (*http.Response, string) {
	t.Helper()
	if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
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

func TestTestGatewayHarness(t *testing.T) {
	c, _ := newForwardCluster(t)
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}

	streamRelease := make(chan struct{})
	var streamOnce sync.Once
	streamFn := func() { streamOnce.Do(func() { close(streamRelease) }) }
	t.Cleanup(streamFn)
	stallRelease := make(chan struct{})
	var stallOnce sync.Once
	stallFn := func() { stallOnce.Do(func() { close(stallRelease) }) }
	t.Cleanup(stallFn)
	flowRelease := make(chan struct{})
	var flowOnce sync.Once
	flowFn := func() { flowOnce.Do(func() { close(flowRelease) }) }
	t.Cleanup(flowFn)

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		case "/flow":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "flow1\n")
			w.(http.Flusher).Flush()
			select {
			case <-flowRelease:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "flow2\n")
			w.(http.Flusher).Flush()
		case "/idle":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "one\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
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
	}))
	t.Cleanup(up.Close)

	gw := c.StartTestGateway(t, "router", "gw", TestGatewaySpec{
		Listen:   "127.0.0.1:0",
		Upstream: up.Listener.Addr().String(),
		Leaf:     &leaf,
	})
	if gw.Addr() == "" {
		t.Fatal("StartTestGateway returned no listen address")
	}
	if got := c.TestGateway("router", "gw"); got != gw {
		t.Fatalf("TestGateway returned a different handle %p, want %p", got, gw)
	}
	cfg := gatewayHarnessClientConfig(t, ca)
	conn, br := gatewayHarnessDial(t, gw.Addr(), cfg)

	gw.ForgeHeader(t, "1.2.3.4")
	if _, body := gatewayHarnessRequest(t, conn, br, "/"); !strings.Contains(body, `xff="1.2.3.4"`) {
		t.Fatalf("forged body = %q", body)
	}
	gw.ForgeHeader(t, "")
	gw.StripHeader(t, true)
	if _, body := gatewayHarnessRequest(t, conn, br, "/"); !strings.Contains(body, `xff=""`) {
		t.Fatalf("stripped body = %q", body)
	}
	gw.StripHeader(t, false)

	lines := gw.RequestLines(t)
	if len(lines) < 2 {
		t.Fatalf("RequestLines = %q, want the two requests", lines)
	}
	if _, err := gw.RequestLinesOK(); err != nil {
		t.Fatalf("RequestLinesOK: %v", err)
	}

	// Buffering holds an event until the response ends.
	gw.BufferStreams(t, true)
	conn2, br2 := gatewayHarnessDial(t, gw.Addr(), cfg)
	if _, err := io.WriteString(conn2, "GET /stream HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the stream request: %v", err)
	}
	stream, err := http.ReadResponse(br2, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the stream headers: %v", err)
	}
	held := gatewayHarnessReadExact(stream.Body, len("one\n"))
	select {
	case got := <-held:
		t.Fatalf("buffering delivered %q before the response ended", got)
	case <-time.After(150 * time.Millisecond):
	}
	streamFn()
	if got := string(<-held); got != "one\n" {
		t.Fatalf("buffered read = %q, want one", got)
	}
	gw.BufferStreams(t, false)

	// The idle cut ends a stream that carries no bytes.
	gw.CutStreamsAfter(t, 100*time.Millisecond)
	conn3, br3 := gatewayHarnessDial(t, gw.Addr(), cfg)
	if _, err := io.WriteString(conn3, "GET /idle HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the idle request: %v", err)
	}
	idle, err := http.ReadResponse(br3, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the idle headers: %v", err)
	}
	if got := string(<-gatewayHarnessReadExact(idle.Body, len("one\n"))); got != "one\n" {
		t.Fatalf("idle read = %q, want one", got)
	}
	cutStart := time.Now()
	_ = conn3.SetReadDeadline(time.Now().Add(5 * time.Second))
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
	gw.CutStreamsAfter(t, 0)

	// A stall holds the matched connection and Unstall releases it, while an
	// open connection the match does not name keeps flowing.
	conn4, br4 := gatewayHarnessDial(t, gw.Addr(), cfg)
	if _, err := io.WriteString(conn4, "GET /stall HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the stall request: %v", err)
	}
	stalled, err := http.ReadResponse(br4, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the stall headers: %v", err)
	}
	if got := string(<-gatewayHarnessReadExact(stalled.Body, len("one\n"))); got != "one\n" {
		t.Fatalf("stall read = %q, want one", got)
	}
	connFlow, brFlow := gatewayHarnessDial(t, gw.Addr(), cfg)
	if _, err := io.WriteString(connFlow, "GET /flow HTTP/1.1\r\nHost: upstream.test\r\n\r\n"); err != nil {
		t.Fatalf("writing the flow request: %v", err)
	}
	flowing, err := http.ReadResponse(brFlow, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatalf("reading the flow headers: %v", err)
	}
	if got := string(<-gatewayHarnessReadExact(flowing.Body, len("flow1\n"))); got != "flow1\n" {
		t.Fatalf("flow read = %q, want flow1", got)
	}

	stall := gw.Stall(t, TestGatewayMatch{Path: "/stall"})
	if stall == "" {
		t.Fatal("Stall returned no id")
	}
	stallFn()
	flowFn()
	if got := string(<-gatewayHarnessReadExact(flowing.Body, len("flow2\n"))); got != "flow2\n" {
		t.Fatalf("unmatched flow read = %q, want flow2 while the match is stalled", got)
	}
	pending := gatewayHarnessReadExact(stalled.Body, len("two\n"))
	select {
	case got := <-pending:
		t.Fatalf("the stalled connection delivered %q before Unstall", got)
	case <-time.After(150 * time.Millisecond):
	}
	gw.Unstall(t, stall)
	select {
	case got := <-pending:
		if string(got) != "two\n" {
			t.Fatalf("unstalled read = %q, want two", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Unstall did not deliver the stalled event")
	}

	// The upgrade delay holds the answer.
	gw.DelayUpgrade(t, 150*time.Millisecond)
	conn5, br5 := gatewayHarnessDial(t, gw.Addr(), cfg)
	start := time.Now()
	if _, err := io.WriteString(conn5, "GET /upgrade HTTP/1.1\r\nHost: upstream.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n"); err != nil {
		t.Fatalf("writing the upgrade request: %v", err)
	}
	if _, err := http.ReadResponse(br5, &http.Request{Method: "GET"}); err != nil {
		t.Fatalf("reading the upgrade answer: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 75*time.Millisecond {
		t.Fatalf("upgrade answer arrived after %s, want a delay", elapsed)
	}
	gw.DelayUpgrade(t, 0)

	// The pool spreads sequential requests over more than one connection.
	gw.PoolUpstream(t, 3)
	conn6, br6 := gatewayHarnessDial(t, gw.Addr(), cfg)
	peers := map[string]bool{}
	for i := 0; i < 3; i++ {
		resp, _ := gatewayHarnessRequest(t, conn6, br6, "/")
		peers[resp.Header.Get("X-Upstream-Peer")] = true
	}
	if len(peers) < 2 {
		t.Fatalf("the pool used %d upstream connection(s), want more than one", len(peers))
	}

	gw.Stop(t)
	gw.Stop(t)
	if conn, err := net.Dial("tcp", gw.Addr()); err == nil {
		_ = conn.Close()
		t.Fatal("dialing the gateway after Stop succeeded")
	}

	// The cleanup stops a gateway when its test ends.
	var gone string
	t.Run("cleanup stops the gateway", func(t *testing.T) {
		g := c.StartTestGateway(t, "router", "gone", TestGatewaySpec{
			Listen:   "127.0.0.1:0",
			Upstream: up.Listener.Addr().String(),
			Leaf:     &leaf,
		})
		gone = g.Addr()
	})
	if conn, err := net.Dial("tcp", gone); err == nil {
		_ = conn.Close()
		t.Fatal("dialing a gateway after its test's cleanup succeeded")
	}
}

// TestTestGatewayRequestUpstreams checks that RequestUpstreams pairs each
// forwarded request with its client connection and the upstream connection the
// upstream server saw as its peer, for requests on two client connections.
func TestTestGatewayRequestUpstreams(t *testing.T) {
	c, _ := newForwardCluster(t)
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(up.Close)
	gw := c.StartTestGateway(t, "router", "gw", TestGatewaySpec{
		Listen:   "127.0.0.1:0",
		Upstream: up.Listener.Addr().String(),
		Leaf:     &leaf,
	})
	cfg := gatewayHarnessClientConfig(t, ca)
	type forwarded struct {
		client net.Conn
		line   string
		peer   string
	}
	var want []forwarded
	for _, path := range []string{"/one", "/two"} {
		conn, br := gatewayHarnessDial(t, gw.Addr(), cfg)
		resp, body := gatewayHarnessRequest(t, conn, br, path)
		if body != "ok" {
			t.Fatalf("%s body = %q, want ok", path, body)
		}
		peer := resp.Header.Get("X-Upstream-Peer")
		if peer == "" {
			t.Fatalf("%s: the upstream recorded no peer address", path)
		}
		want = append(want, forwarded{client: conn, line: "GET " + path + " HTTP/1.1", peer: peer})
	}

	pairs := gw.RequestUpstreams(t)
	if len(pairs) != len(want) {
		t.Fatalf("RequestUpstreams returned %d requests, want %d", len(pairs), len(want))
	}
	for i, w := range want {
		if pairs[i].Line != w.line {
			t.Errorf("request %d line = %q, want %q", i, pairs[i].Line, w.line)
		}
		if pairs[i].Client != w.client.LocalAddr().String() {
			t.Errorf("request %d client = %q, want %q", i, pairs[i].Client, w.client.LocalAddr())
		}
		if pairs[i].Upstream != w.peer {
			t.Errorf("request %d upstream = %q, want the peer the upstream saw %q", i, pairs[i].Upstream, w.peer)
		}
	}
}

// TestTestGatewayUpstreamScanTruncation checks that the harness reports the
// recording's truncation flag: false below the 1 MiB bound and true after an
// answer past it, in both scans.
func TestTestGatewayUpstreamScanTruncation(t *testing.T) {
	c, _ := newForwardCluster(t)
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1", "gateway.test"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	const small = "small-answer"
	big := strings.Repeat("z", 2<<20)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/big" {
			_, _ = io.WriteString(w, big)
			return
		}
		_, _ = io.WriteString(w, small)
	}))
	t.Cleanup(up.Close)
	gw := c.StartTestGateway(t, "router", "gw", TestGatewaySpec{
		Listen:   "127.0.0.1:0",
		Upstream: up.Listener.Addr().String(),
		Leaf:     &leaf,
	})
	cfg := gatewayHarnessClientConfig(t, ca)
	conn, br := gatewayHarnessDial(t, gw.Addr(), cfg)

	gatewayHarnessRequest(t, conn, br, "/small")
	if _, truncated, found := gw.UpstreamScan(t, []string{small}); truncated {
		t.Fatal("UpstreamScan reports truncation below the recording bound")
	} else if len(found) != 1 || !found[0] {
		t.Fatal("UpstreamScan did not find the answer below the bound")
	}
	if _, truncated, found := gw.UpstreamWebSocketScan(t, []string{small}); truncated {
		t.Fatal("UpstreamWebSocketScan reports truncation below the recording bound")
	} else if len(found) != 1 || !found[0] {
		t.Fatal("UpstreamWebSocketScan did not find the answer below the bound")
	}

	if _, got := gatewayHarnessRequest(t, conn, br, "/big"); len(got) != len(big) {
		t.Fatalf("the big answer = %d bytes, want the whole %d-byte answer", len(got), len(big))
	}
	if _, truncated, _ := gw.UpstreamScan(t, nil); !truncated {
		t.Fatal("UpstreamScan reports no truncation after an answer past the bound")
	}
	if _, truncated, _ := gw.UpstreamWebSocketScan(t, nil); !truncated {
		t.Fatal("UpstreamWebSocketScan reports no truncation after an answer past the bound")
	}
}

// gatewayHarnessReadExact reads exactly n bytes in the background.
func gatewayHarnessReadExact(r io.Reader, n int) <-chan []byte {
	ch := make(chan []byte, 1)
	go func() {
		buf := make([]byte, n)
		_, _ = io.ReadFull(r, buf)
		ch <- buf
	}()
	return ch
}

func TestTestGatewayStopAfterDownSkipsTheControlCall(t *testing.T) {
	c, listener := newForwardCluster(t)
	installFakeDocker(t)
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatalf("issuing the gateway certificate: %v", err)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(up.Close)
	gw := c.StartTestGateway(t, "router", "gw", TestGatewaySpec{
		Listen:   "127.0.0.1:0",
		Upstream: up.Listener.Addr().String(),
		Leaf:     &leaf,
	})

	c.Down()
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the agent listener: %v", err)
	}
	// Down tore the project down, so its agent is gone: closing the idle
	// connections makes every later control call fail.
	client := c.control("router")
	client.Close()
	if _, err := client.GatewayRequests(context.Background(), ctl.GatewayIDRequest{ID: "gw"}); err == nil {
		t.Fatal("the control protocol still answers after the agent went away")
	}
	gw.Stop(t)
}

func TestTestGatewayLookupUnknownIDFails(t *testing.T) {
	if os.Getenv("E2E_GATEWAY_LOOKUP_HELPER") == "1" {
		c := &Cluster{t: t, project: "harness-gateway"}
		c.TestGateway("router", "missing")
		t.Fatal("TestGateway returned a handle for an id that was never started")
		return
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command(executable, "-test.run=^TestTestGatewayLookupUnknownIDFails$")
	cmd.Env = append(os.Environ(), "E2E_GATEWAY_LOOKUP_HELPER=1")
	output, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the child test process did not fail: %s", output)
	}
	if !strings.Contains(string(output), `no test gateway "missing" on node "router"`) {
		t.Fatalf("child output = %q, want the missing-gateway message", output)
	}
}

func TestTestGatewayLookupAfterStopFails(t *testing.T) {
	if os.Getenv("E2E_GATEWAY_STOPPED_HELPER") == "1" {
		c, _ := newForwardCluster(t)
		ca := c.CA(t)
		leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1"}})
		if err != nil {
			t.Fatalf("issuing the gateway certificate: %v", err)
		}
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		t.Cleanup(up.Close)
		g := c.StartTestGateway(t, "router", "gone", TestGatewaySpec{
			Listen:   "127.0.0.1:0",
			Upstream: up.Listener.Addr().String(),
			Leaf:     &leaf,
		})
		g.Stop(t)
		c.TestGateway("router", "gone")
		t.Fatal("TestGateway returned a handle after Stop")
		return
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command(executable, "-test.run=^TestTestGatewayLookupAfterStopFails$")
	cmd.Env = append(os.Environ(), "E2E_GATEWAY_STOPPED_HELPER=1")
	output, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the child test process did not fail: %s", output)
	}
	if !strings.Contains(string(output), `no test gateway "gone" on node "router"`) {
		t.Fatalf("child output = %q, want the missing-gateway message", output)
	}
}

// TestGatewayStartRequestCarriesRecordLimit checks that a relay node's gateway
// record limit and a test gateway spec's RecordLimit reach the control
// request, and that an unset limit stays zero.
func TestGatewayStartRequestCarriesRecordLimit(t *testing.T) {
	spec := relayGatewaySpec(":0", &node.Leaf{}, 4096)
	if spec.RecordLimit != 4096 || spec.Upstream != relayGatewayUpstream || spec.Listen != ":0" {
		t.Fatalf("relay gateway spec = %+v, want RecordLimit 4096", spec)
	}
	req := testGatewayStartRequest("relay", spec, node.Leaf{CertPEM: []byte("c"), KeyPEM: []byte("k")})
	if req.RecordLimit != 4096 || req.ID != "relay" || string(req.CertPEM) != "c" || string(req.KeyPEM) != "k" {
		t.Fatalf("gateway start request = %+v, want RecordLimit 4096 and the leaf carried", req)
	}
	if got := testGatewayStartRequest("g", TestGatewaySpec{}, node.Leaf{}).RecordLimit; got != 0 {
		t.Fatalf("RecordLimit = %d for an unset spec, want 0", got)
	}
}
