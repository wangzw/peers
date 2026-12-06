package relayserver

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
	"github.com/wangzw/peers/relayws"
)

// benchmarkRelayedConnections is the number of relayed connections the memory
// benchmark opens.
const benchmarkRelayedConnections = 1000

// BenchmarkMemoryPerRelayedConnection measures the heap one relayed connection
// holds in off and in self_signed mode with 1000 relayed connections forwarding.
func BenchmarkMemoryPerRelayedConnection(b *testing.B) {
	for _, mode := range []Mode{ModeOff, ModeSelfSigned} {
		b.Run(string(mode), func(b *testing.B) { benchmarkMemory(b, mode) })
	}
}

func benchmarkMemory(b *testing.B, mode Mode) {
	b.Helper()
	const n = benchmarkRelayedConnections
	cfg := DefaultConfig()
	cfg.Address = "relay.example:443"
	cfg.Mode = mode
	if mode == ModeSelfSigned {
		cfg.TLS = benchmarkTLS(b)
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
	defer func() { _ = srv.Shutdown(b.Context()) }()

	baseline := heapInUse()

	// Measurement of an other (idle, unauthenticated) connection, before any
	// relayed connection so the two measurements do not disturb each other.
	otherBaseline := baseline
	var idle []net.Conn
	for i := 0; i < n; i++ {
		conn, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			b.Fatalf("idle connection %d: %v", i, err)
		}
		idle = append(idle, conn)
	}
	other := grown(otherBaseline, heapInUse())
	for _, conn := range idle {
		_ = conn.Close()
	}
	for srv.Snapshot().Connections > 0 {
		time.Sleep(time.Millisecond)
	}

	// Measurement of the relayed connections.
	relayedBaseline := heapInUse()
	var clients []*benchmarkClient
	for i := 0; i < n; i++ {
		dialerToken, targetToken, err := benchmarkDial(srv, i)
		if err != nil {
			b.Fatalf("dial %d: %v", i, err)
		}
		client, err := benchmarkPair(b, listener.Addr().String(), mode, dialerToken, targetToken)
		if err != nil {
			b.Fatalf("pair %d: %v", i, err)
		}
		clients = append(clients, client)
	}
	for _, client := range clients {
		client.close()
	}
	for srv.Snapshot().RelayedConnections > 0 {
		time.Sleep(time.Millisecond)
	}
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
	srv.ledger.mu.Lock()
	reservation, ref := srv.ledger.dial(dialReq{dialer: "alice", rendezvousID: rendezvousID, target: "bob"})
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
	targetToken := issueToken(srv.macKey, tokenTarget, id, expiry, "bob", "wxyz2345")
	srv.dials[id] = &dial{
		id:             id,
		rendezvousID:   rendezvousID,
		dialerUser:     "alice",
		dialerKeyID:    "abcd1234",
		targetUser:     "bob",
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

// benchmarkPair opens both data connections of one dial.
func benchmarkPair(b *testing.B, addr string, mode Mode, dialerToken, targetToken string) (*benchmarkClient, error) {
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
		conn, _, err := relayws.Client(b.Context(), raw, req)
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
func benchmarkTLS(b *testing.B) *tls.Config {
	b.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		b.Fatalf("generate key: %v", err)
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
		b.Fatalf("create certificate: %v", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}}
}
