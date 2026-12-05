package relay

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// keyHash returns the SHA-256 of a key text, which is what a key set is keyed
// by.
func keyHash(key string) [32]byte { return sha256.Sum256([]byte(key)) }

// validOwner returns a valid key owner for user and key id.
func validOwner(user, id string) relayusers.KeyOwner {
	return relayusers.KeyOwner{User: user, KeyID: id, State: relayusers.KeyValid}
}

// testRelayCert returns a fresh self-signed certificate for the relay.
func testRelayCert(t *testing.T) tls.Certificate {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate certificate key: %v", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatalf("generate certificate serial: %v", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "relay-test"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        leaf,
	}
}

// testBrokerIdentity returns a fresh Broker identity key pair.
func testBrokerIdentity(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Broker identity: %v", err)
	}
	return pub, priv
}

// testRelay is one relay server started for a test, with its run log buffer.
type testRelay struct {
	srv     *server
	cert    tls.Certificate
	log     *bytes.Buffer
	cancel  context.CancelFunc
	stopped sync.Once
}

// newTestRelay builds a relay on loopback port 0 with alice, bob and carol
// (disabled) in its key set. mutate may change the configuration before start.
func newTestRelay(t *testing.T, mutate func(*Config)) *testRelay {
	t.Helper()
	cfg := defaultConfig()
	cfg.listen = "127.0.0.1:0"
	cfg.handshakeTimeout = 2 * time.Second
	if mutate != nil {
		mutate(&cfg)
	}
	cert := testRelayCert(t)
	r := &testRelay{cert: cert, log: new(bytes.Buffer)}
	r.srv = newServer(cfg, &cert, newKeyState(testKeyFile().KeySet()),
		slog.New(slog.NewJSONHandler(r.log, nil)))
	t.Cleanup(func() { r.stop(t) })
	return r
}

// start binds the server and returns its address.
func (r *testRelay) start(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if err := r.srv.start(ctx); err != nil {
		cancel()
		t.Fatalf("start relay: %v", err)
	}
	r.cancel = cancel
	return r.srv.addr()
}

// stop cancels the server and waits until every goroutine it started ended.
func (r *testRelay) stop(t *testing.T) {
	t.Helper()
	r.stopped.Do(func() {
		if r.cancel == nil {
			return
		}
		r.cancel()
		r.srv.wait()
	})
}

// testTLSConfig returns the TLS configuration a test client uses: TLS 1.3, the
// relay protocol's ALPN and no certificate verification.
func testTLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{relaypb.ALPN},
		InsecureSkipVerify: true,
	}
}

// testClient is a Broker stand-in on one leg.
type testClient struct {
	t    *testing.T
	conn *tls.Conn
}

// dialTestClient opens a leg from any local address.
func dialTestClient(t *testing.T, addr string) *testClient {
	t.Helper()
	return dialTestClientFrom(t, addr, nil, testTLSConfig())
}

// dialTestClientFrom opens a leg from local, or from any local address when it
// is nil.
func dialTestClientFrom(t *testing.T, addr string, local *net.TCPAddr, conf *tls.Config) *testClient {
	t.Helper()
	raw := dialRawFrom(t, addr, local)
	c := tls.Client(raw, conf)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		t.Fatalf("TLS handshake: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &testClient{t: t, conn: c}
}

// sendHello writes one ClientHello frame.
func (c *testClient) sendHello(hello *relaypb.ClientHello) {
	c.t.Helper()
	if err := relaypb.WriteFrame(c.conn, hello); err != nil {
		c.t.Fatalf("write ClientHello: %v", err)
	}
}

// sendClientMessage writes one ClientMessage frame.
func (c *testClient) sendClientMessage(msg *relaypb.ClientMessage) {
	c.t.Helper()
	if err := relaypb.WriteFrame(c.conn, msg); err != nil {
		c.t.Fatalf("write ClientMessage: %v", err)
	}
}

// sendRawFrame writes a frame with the given body.
func (c *testClient) sendRawFrame(body []byte) {
	c.t.Helper()
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame, uint32(len(body)))
	copy(frame[4:], body)
	if _, err := c.conn.Write(frame); err != nil {
		c.t.Fatalf("write raw frame: %v", err)
	}
}

// sendOversizedFrameHeader writes the length prefix of a frame over the size
// limit, without a body.
func (c *testClient) sendOversizedFrameHeader() {
	c.t.Helper()
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], relaypb.MaxFrameSize+1)
	if _, err := c.conn.Write(header[:]); err != nil {
		c.t.Fatalf("write oversized frame header: %v", err)
	}
}

// readMessage reads one ServerMessage frame.
func (c *testClient) readMessage() *relaypb.ServerMessage {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var msg relaypb.ServerMessage
	if err := relaypb.ReadFrame(c.conn, &msg); err != nil {
		c.t.Fatalf("read ServerMessage: %v", err)
	}
	return &msg
}

// exporter returns the keying material the client exports from its side of the
// leg, as a registering Broker signs over it.
func (c *testClient) exporter() []byte {
	c.t.Helper()
	state := c.conn.ConnectionState()
	exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
	if err != nil {
		c.t.Fatalf("export keying material: %v", err)
	}
	return exported
}

// expectClosed checks that the server closed the leg without a message.
func (c *testClient) expectClosed() {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var buf [1]byte
	_, err := c.conn.Read(buf[:])
	if err == nil {
		c.t.Fatal("read a byte from a leg that should be closed")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		c.t.Fatal("the leg stayed open past the read deadline")
	}
}

// dialRaw opens a TCP connection from any local address.
func dialRaw(t *testing.T, addr string) net.Conn {
	t.Helper()
	return dialRawFrom(t, addr, nil)
}

// dialRawFrom opens a TCP connection from local, or from any local address
// when it is nil.
func dialRawFrom(t *testing.T, addr string, local *net.TCPAddr) net.Conn {
	t.Helper()
	dialer := net.Dialer{Timeout: 5 * time.Second}
	if local != nil {
		dialer.LocalAddr = local
	}
	conn, err := dialer.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// expectRawClosed checks that the server closed a raw connection.
func expectRawClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var buf [1]byte
	_, err := conn.Read(buf[:])
	if err == nil {
		t.Fatal("read a byte from a connection that should be closed")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatal("the connection stayed open past the read deadline")
	}
}

// testSources is the per-source seam of a test server: local ports the test
// reserved before dialing map to the source that connection must carry, so
// two sources can be exercised from one loopback host on every platform.
type testSources struct {
	mu     sync.Mutex
	byPort map[int]string
}

func newTestSources() *testSources {
	return &testSources{byPort: make(map[int]string)}
}

// sourceOf maps a remote host:port to the source its local port was assigned.
func (s *testSources) sourceOf(remote string) string {
	_, portText, err := net.SplitHostPort(remote)
	if err == nil {
		if port, convErr := strconv.Atoi(portText); convErr == nil {
			s.mu.Lock()
			source, ok := s.byPort[port]
			s.mu.Unlock()
			if ok {
				return source
			}
		}
	}
	return sourcePrefix(remote)
}

// localAddr reserves a loopback port and assigns it source, for a dialer that
// then binds that port.
func (s *testSources) localAddr(t *testing.T, source string) *net.TCPAddr {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a local port: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	s.mu.Lock()
	s.byPort[port] = source
	s.mu.Unlock()
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}
}

// testHello returns a ClientHello with the given version and key and no
// request.
func testHello(version uint32, apiKey string) *relaypb.ClientHello {
	return &relaypb.ClientHello{ProtocolVersion: version, ApiKey: apiKey}
}

// testLogMessage returns the msg attribute of one decoded log line.
func testLogMessage(line map[string]any) string {
	msg, _ := line["msg"].(string)
	return msg
}
