package relayserver

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// benchmarkRelayedConnections is the number of relayed connections the memory
// benchmark opens.
const benchmarkRelayedConnections = 1000

// benchmarkClientEnv marks the re-executed test binary that runs the client
// side of the benchmark in its own process, so its heap is not counted in the
// server's.
const benchmarkClientEnv = "RELAYSERVER_BENCH_CLIENT"

// BenchmarkMemoryPerRelayedConnection measures the heap one relayed connection
// holds in off and in self_signed mode with 1000 relayed connections forwarding.
// The relayed and idle clients run in a child process re-executed from this test
// binary, so the growth of this process's HeapInuse and StackInuse after a
// garbage collection is the server's own share of the connections.
func BenchmarkMemoryPerRelayedConnection(b *testing.B) {
	for _, mode := range []Mode{ModeOff, ModeSelfSigned} {
		b.Run(string(mode), func(b *testing.B) { benchmarkMemory(b, mode) })
	}
}

func benchmarkMemory(b *testing.B, mode Mode) {
	const n = benchmarkRelayedConnections
	cfg := DefaultConfig()
	cfg.Address = "relay.example:443"
	cfg.Mode = mode
	if mode == ModeSelfSigned {
		cert, err := benchmarkTLS()
		if err != nil {
			b.Fatalf("certificate: %v", err)
		}
		cfg.TLS = cert
	}
	cfg.MaxConnections = 4*n + 100
	cfg.MaxUnauthenticated = n + 100
	cfg.MaxUnauthenticatedPerSource = n + 100
	cfg.MaxRelayedConnections = n + 100
	cfg.Bandwidth = 1 << 30
	cfg.HandshakeTimeout = time.Hour
	cfg.AcceptTimeout = time.Hour
	cfg.PairTimeout = time.Hour
	cfg.TokenLifetime = time.Hour
	cfg.IdleTimeout = time.Hour
	deps := Deps{
		Users:        newMemUsers(),
		Limits:       fixedLimits{limits: Limits{Registrations: 10, RelayedConnections: 1 << 20, ControlConnections: 100, AttemptsPerMinute: 1 << 30, DialsPerTargetPerMinute: 1 << 30, Bandwidth: 1 << 30}},
		DialerTagKey: [32]byte{1},
	}
	srv, err := New(cfg, deps)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(listener) }()
	defer func() { _ = srv.Shutdown(context.Background()) }()

	client := startBenchmarkClient(b, listener.Addr().String(), mode, n)
	defer client.close(b)

	// Measurement of an other (idle, unauthenticated) connection, before any
	// relayed connection so the two measurements do not disturb each other. The
	// dial records are created only after this reading, so their memory is not
	// part of it.
	otherBaseline := heapInUse()
	client.openIdle()
	client.waitLines(b, "idle")
	waitForBenchmark(b, "idle connections to open", func() bool { return srv.Snapshot().Connections == n })
	other := grown(otherBaseline, heapInUse())
	client.closeIdle()
	client.waitLines(b, "idle-closed")
	waitForBenchmark(b, "idle connections to close", func() bool { return srv.Snapshot().Connections == 0 })

	// Measurement of the relayed connections, all live and forwarding. The dial
	// records, which the server keeps for each of them, are created after this
	// baseline so their heap counts toward the live relayed connections.
	relayedBaseline := heapInUse()
	tokens := make([][2]string, n)
	for i := 0; i < n; i++ {
		dialerToken, targetToken, err := benchmarkDial(srv, i)
		if err != nil {
			b.Fatalf("dial %d: %v", i, err)
		}
		tokens[i] = [2]string{dialerToken, targetToken}
	}
	client.sendTokens(b, tokens)
	client.openRelayed()
	client.waitLines(b, "relayed")
	waitForBenchmark(b, "relayed connections to pair", func() bool { return srv.Snapshot().RelayedConnections == n })
	relayed := grown(relayedBaseline, heapInUse())

	perRelayed := float64(relayed) / float64(n)
	perOther := float64(other) / float64(n)

	b.ReportMetric(perRelayed, "B/relayed-conn")
	b.ReportMetric(perOther, "B/other-conn")
	if perRelayed > float64(PerRelayedConnection(mode)) {
		b.Fatalf("a relayed connection holds %.0f bytes, over the stated %d", perRelayed, PerRelayedConnection(mode))
	}
	if perOther > float64(PerOtherConnection(mode)) {
		b.Fatalf("an other connection holds %.0f bytes, over the stated %d", perOther, PerOtherConnection(mode))
	}
	_ = serveDone
}

// heapInUse returns HeapInuse plus StackInuse after a garbage collection.
func heapInUse() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapInuse + stats.StackInuse
}

// grown returns the growth from before to after, or 0 when a garbage
// collection made the later reading smaller.
func grown(before, after uint64) int64 {
	if after < before {
		return 0
	}
	return int64(after - before)
}

// waitForBenchmark polls cond until it is true or a minute passes.
func waitForBenchmark(b *testing.B, what string, cond func() bool) {
	b.Helper()
	deadline := time.Now().Add(time.Minute)
	for !cond() {
		if time.Now().After(deadline) {
			b.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// benchClientSpec is the description the parent writes to the child process.
type benchClientSpec struct {
	Addr string
	Mode string
	N    int
}

// benchmarkClientProcess runs the client side of the benchmark in a child
// process re-executed from this test binary.
type benchmarkClientProcess struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Reader
}

// startBenchmarkClient starts the child process and writes it the spec.
func startBenchmarkClient(b *testing.B, addr string, mode Mode, n int) *benchmarkClientProcess {
	b.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestBenchmarkClientHelper$")
	cmd.Env = append(os.Environ(), benchmarkClientEnv+"=1")
	in, err := cmd.StdinPipe()
	if err != nil {
		b.Fatalf("stdin pipe: %v", err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		b.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		b.Fatalf("start client process: %v", err)
	}
	spec := benchClientSpec{Addr: addr, Mode: string(mode), N: n}
	if err := json.NewEncoder(in).Encode(spec); err != nil {
		b.Fatalf("write spec: %v", err)
	}
	return &benchmarkClientProcess{cmd: cmd, in: in, out: bufio.NewReader(out)}
}

// sendTokens writes the dial tokens the child presents, after the idle
// measurement and after the parent created the dial records.
func (c *benchmarkClientProcess) sendTokens(b *testing.B, tokens [][2]string) {
	b.Helper()
	if err := json.NewEncoder(c.in).Encode(tokens); err != nil {
		b.Fatalf("write tokens: %v", err)
	}
}

func (c *benchmarkClientProcess) openIdle() {
	_, _ = fmt.Fprintln(c.in, "idle")
}

func (c *benchmarkClientProcess) closeIdle() {
	_, _ = fmt.Fprintln(c.in, "close-idle")
}

func (c *benchmarkClientProcess) openRelayed() {
	_, _ = fmt.Fprintln(c.in, "relayed")
}

// benchmarkLineTimeout bounds one line the client process writes, so a stuck
// child fails the benchmark instead of blocking it.
const benchmarkLineTimeout = time.Minute

// waitLines reads one line the child writes and checks it.
func (c *benchmarkClientProcess) waitLines(b *testing.B, want string) {
	b.Helper()
	type lineResult struct {
		line string
		err  error
	}
	done := make(chan lineResult, 1)
	go func() {
		line, err := c.out.ReadString('\n')
		done <- lineResult{line: line, err: err}
	}()
	select {
	case got := <-done:
		if got.err != nil {
			b.Fatalf("read %q from client process: %v", want, got.err)
		}
		if trimmed := trimLine(got.line); trimmed != want {
			b.Fatalf("client process said %q, want %q", trimmed, want)
		}
	case <-time.After(benchmarkLineTimeout):
		b.Fatalf("timed out waiting for the client process to say %q", want)
	}
}

func (c *benchmarkClientProcess) close(b *testing.B) {
	b.Helper()
	_, _ = fmt.Fprintln(c.in, "close")
	_ = c.in.Close()
	if err := c.cmd.Wait(); err != nil {
		b.Fatalf("client process exited: %v", err)
	}
}

func trimLine(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

// TestBenchmarkClientHelper is the client side of the benchmark, run in a
// child process re-executed from the test binary. It does nothing under a
// normal test run.
func TestBenchmarkClientHelper(t *testing.T) {
	if os.Getenv(benchmarkClientEnv) != "1" {
		t.Skip("only runs as the benchmark's client process")
	}
	ctx := context.Background()
	in := bufio.NewReader(os.Stdin)
	out := bufio.NewWriter(os.Stdout)
	defer func() { _ = out.Flush() }()
	line, err := in.ReadString('\n')
	if err != nil {
		t.Fatalf("read spec: %v", err)
	}
	var spec benchClientSpec
	if err := json.Unmarshal([]byte(line), &spec); err != nil {
		t.Fatalf("decode spec: %v", err)
	}
	command := func() string {
		line, err := in.ReadString('\n')
		if err != nil {
			t.Fatalf("read command: %v", err)
		}
		return trimLine(line)
	}

	if command() != "idle" {
		t.Fatalf("expected idle")
	}
	idle := make([]net.Conn, 0, spec.N)
	for i := 0; i < spec.N; i++ {
		conn, err := net.Dial("tcp", spec.Addr)
		if err != nil {
			t.Fatalf("idle connection %d: %v", i, err)
		}
		idle = append(idle, conn)
	}
	_, _ = fmt.Fprintln(out, "idle")
	_ = out.Flush()

	if command() != "close-idle" {
		t.Fatalf("expected close-idle")
	}
	for _, conn := range idle {
		_ = conn.Close()
	}
	_, _ = fmt.Fprintln(out, "idle-closed")
	_ = out.Flush()

	// The parent creates the dial records only after the idle measurement and
	// sends their tokens now.
	line, err = in.ReadString('\n')
	if err != nil {
		t.Fatalf("read tokens: %v", err)
	}
	var tokens [][2]string
	if err := json.Unmarshal([]byte(line), &tokens); err != nil {
		t.Fatalf("decode tokens: %v", err)
	}
	if len(tokens) != spec.N {
		t.Fatalf("got %d tokens, want %d", len(tokens), spec.N)
	}

	if command() != "relayed" {
		t.Fatalf("expected relayed")
	}
	clients := make([]*benchmarkClient, 0, spec.N)
	for i := 0; i < spec.N; i++ {
		client, err := benchmarkPair(ctx, spec.Addr, Mode(spec.Mode), tokens[i][0], tokens[i][1])
		if err != nil {
			t.Fatalf("pair %d: %v", i, err)
		}
		clients = append(clients, client)
	}
	_, _ = fmt.Fprintln(out, "relayed")
	_ = out.Flush()

	if command() != "close" {
		t.Fatalf("expected close")
	}
	for _, client := range clients {
		client.close()
	}
}

// benchmarkClient is one relayed connection's two client sides.
type benchmarkClient struct {
	dialer *relayws.Conn
	target *relayws.Conn
	raws   []net.Conn
}

func (c *benchmarkClient) close() {
	_ = c.dialer.Close()
	_ = c.target.Close()
	for _, raw := range c.raws {
		_ = raw.Close()
	}
}

// benchmarkDial creates one accepted dial and returns its two tokens.
func benchmarkDial(srv *Server, i int) (string, string, error) {
	rendezvousID := fmt.Sprintf("%032d", i)
	// A distinct target user per dial keeps each (dialer, target) window's
	// pending count at one; the ledger holds at most eight pending dials to one
	// target.
	targetUser := fmt.Sprintf("target%06d", i)
	srv.ledger.mu.Lock()
	reservation, ref := srv.ledger.dial(dialReq{dialer: "alice", rendezvousID: rendezvousID, target: targetUser})
	if !ref.ok() {
		srv.ledger.mu.Unlock()
		return "", "", fmt.Errorf("dial refused: %v", ref.limit)
	}
	id, err := srv.randomID()
	if err != nil {
		srv.ledger.mu.Unlock()
		return "", "", err
	}
	now := srv.clock.Now()
	expiry := now.Add(srv.config().TokenLifetime)
	dialerToken := issueToken(srv.macKey, tokenDialer, id, expiry, "alice", "abcd1234")
	targetToken := issueToken(srv.macKey, tokenTarget, id, expiry, targetUser, "wxyz2345")
	srv.dials[id] = &dial{
		id:             id,
		rendezvousID:   rendezvousID,
		dialerUser:     "alice",
		dialerKeyID:    "abcd1234",
		targetUser:     targetUser,
		acceptingKeyID: "wxyz2345",
		created:        now,
		expiresAt:      now.Add(time.Hour),
		reservation:    reservation,
		result:         make(chan dialResult, 1),
		pairCh:         make(chan struct{}),
		pairSignal:     make(chan struct{}),
		endCh:          make(chan struct{}),
		done:           true,
		accepted:       true,
	}
	srv.ledger.mu.Unlock()
	return dialerToken, targetToken, nil
}

// benchmarkPair opens both data connections of one dial and forwards one
// message each way, so the relay's forwarder is running on both.
func benchmarkPair(ctx context.Context, addr string, mode Mode, dialerToken, targetToken string) (*benchmarkClient, error) {
	type result struct {
		conn *relayws.Conn
		raw  net.Conn
		err  error
	}
	results := make(chan result, 2)
	open := func(token string) {
		raw, err := net.Dial("tcp", addr)
		if err != nil {
			results <- result{err: err}
			return
		}
		if mode == ModeSelfSigned {
			tlsConn := tls.Client(raw, &tls.Config{
				InsecureSkipVerify: true,
				MinVersion:         tls.VersionTLS13,
				NextProtos:         []string{"http/1.1"},
			})
			raw = tlsConn
		}
		req := relayws.ClientRequest{
			URL:         &url.URL{Scheme: "http", Host: addr, Path: relayproto.PathConnect},
			Subprotocol: relayproto.Subprotocol,
			Header:      httpHeaderWithToken(token),
		}
		conn, _, err := relayws.Client(ctx, raw, req)
		results <- result{conn: conn, raw: raw, err: err}
	}
	go open(dialerToken)
	go open(targetToken)
	first, second := <-results, <-results
	if first.err != nil {
		return nil, first.err
	}
	if second.err != nil {
		return nil, second.err
	}
	client := &benchmarkClient{dialer: first.conn, target: second.conn, raws: []net.Conn{first.raw, second.raw}}
	_ = client.dialer.WriteBinary([]byte("forward"))
	buf := make([]byte, relayws.MaxMessage)
	_ = client.target.SetReadDeadline(time.Now().Add(5 * time.Second))
	if frame, err := client.target.NextFrame(buf); err != nil || frame.Kind != relayws.FrameBinary {
		return nil, fmt.Errorf("first message: %v", err)
	}
	_ = client.target.WriteBinary([]byte("forward"))
	_ = client.dialer.SetReadDeadline(time.Now().Add(5 * time.Second))
	if frame, err := client.dialer.NextFrame(buf); err != nil || frame.Kind != relayws.FrameBinary {
		return nil, fmt.Errorf("second message: %v", err)
	}
	return client, nil
}

// httpHeaderWithToken returns an Authorization header carrying token.
func httpHeaderWithToken(token string) http.Header {
	return http.Header{"Authorization": {"Bearer " + token}}
}

// benchmarkTLS makes a self-signed certificate for the benchmark.
func benchmarkTLS() (*tls.Config, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate key: %w", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"relay.example"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		return nil, fmt.Errorf("create certificate: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}}, nil
}
