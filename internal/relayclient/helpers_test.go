package relayclient

import (
	"bytes"
	"context"
	"crypto/ed25519"
	crand "crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/linktest"
)

type fakeSettings struct {
	mu                sync.Mutex
	relays            []config.RelayEntry
	reconnectMin      time.Duration
	reconnectMax      time.Duration
	keepaliveInterval time.Duration
	keepaliveTimeout  time.Duration
	dialTimeout       time.Duration
}

// newFakeSettings returns settings with the default link timings.
func newFakeSettings(relays ...config.RelayEntry) *fakeSettings {
	return &fakeSettings{
		relays:            append([]config.RelayEntry(nil), relays...),
		reconnectMin:      time.Second,
		reconnectMax:      time.Minute,
		keepaliveInterval: 15 * time.Second,
		keepaliveTimeout:  10 * time.Second,
		dialTimeout:       5 * time.Second,
	}
}

func (s *fakeSettings) SetRelays(relays ...config.RelayEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.relays = append([]config.RelayEntry(nil), relays...)
}

func (s *fakeSettings) SetReconnect(min, max time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconnectMin = min
	s.reconnectMax = max
}

func (s *fakeSettings) SetKeepalive(interval, timeout time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keepaliveInterval = interval
	s.keepaliveTimeout = timeout
}

func (s *fakeSettings) SetDialTimeout(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dialTimeout = d
}

func (s *fakeSettings) Relays() []config.RelayEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.RelayEntry(nil), s.relays...)
}

func (s *fakeSettings) ReconnectMin() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reconnectMin
}

func (s *fakeSettings) ReconnectMax() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reconnectMax
}

func (s *fakeSettings) KeepaliveInterval() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keepaliveInterval
}

func (s *fakeSettings) KeepaliveTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keepaliveTimeout
}

func (s *fakeSettings) DialTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dialTimeout
}

type acceptRecorder struct {
	mu    sync.Mutex
	calls int
	conns []net.Conn
}

func newAcceptRecorder() *acceptRecorder { return &acceptRecorder{} }

func (r *acceptRecorder) record(conn net.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.conns = append(r.conns, conn)
}

type testIdentity struct {
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey
	fp   [32]byte
}

// newTestIdentity returns an identity whose fingerprint is the SHA-256 of the
// PKIX DER of its public key, as the relay computes it.
func newTestIdentity(t testing.TB) *testIdentity {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(crand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519 key: %v", err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatalf("marshal identity public key: %v", err)
	}
	return &testIdentity{pub: pub, priv: priv, fp: sha256.Sum256(der)}
}

func (i *testIdentity) PublicKey() []byte { return i.pub }

func (i *testIdentity) Fingerprint() [32]byte { return i.fp }

func (i *testIdentity) Sign(data []byte) []byte { return ed25519.Sign(i.priv, data) }

var testStart = time.Unix(1_700_000_000, 0)

// newTestClient fills the options tests need and registers Close as cleanup.
// mutate may replace any default option.
func newTestClient(t testing.TB, settings Settings, mutate func(*Options)) (*Client, *linktest.FakeClock, *acceptRecorder) {
	t.Helper()
	clock := linktest.NewFakeClock(testStart)
	recorder := newAcceptRecorder()
	opts := Options{
		Identity:   newTestIdentity(t),
		Settings:   settings,
		OnAccepted: recorder.record,
		Clock:      clock,
		Rand:       rand.New(rand.NewPCG(0x5eed, 0x5eed)),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if mutate != nil {
		mutate(&opts)
	}
	c, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c, clock, recorder
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newLogCapture() (*slog.Logger, *syncBuffer) {
	buffer := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logger, buffer
}

func relayEntry(name, address, apiKey string, register bool) config.RelayEntry {
	return config.RelayEntry{Name: name, Address: address, APIKey: apiKey, Register: register}
}

func statusOf(t testing.TB, c *Client, name string) Status {
	t.Helper()
	for _, s := range c.States() {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no record named %q", name)
	return Status{}
}

func recvString(t testing.TB, ch <-chan string) string {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a goroutine")
		return ""
	}
}

func waitClosed(t testing.TB, ctx context.Context, what string) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s to end", what)
	}
}
