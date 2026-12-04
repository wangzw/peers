package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/internal/relayclient"
)

// Modes a relay dialer runs in.
const (
	// RelayDialerHold keeps connections joined to a rendezvous id open without
	// starting TLS, replacing each one the target closes.
	RelayDialerHold = "hold"
	// RelayDialerHello runs the link's client side once over the joined
	// connection and reports the Reject reason.
	RelayDialerHello = "hello"
)

const (
	relayDialerDialTimeout     = 5 * time.Second
	relayDialerReconnectMin    = 100 * time.Millisecond
	relayDialerReconnectMax    = 400 * time.Millisecond
	relayDialerKeepalive       = 30 * time.Second
	relayDialerKeepaliveExpiry = 10 * time.Second
	relayDialerRetryGap        = 50 * time.Millisecond
)

// RelayDialerSpec describes one relay dialer run. The dialer holds a relay
// user's API key and a fresh identity and, through the relay client, dials the
// rendezvous id at the relay.
type RelayDialerSpec struct {
	// Relay is the relay's host:port.
	Relay string
	// Name is the configuration entry name; empty uses "dialer".
	Name string
	// APIKey is the relay user's key.
	APIKey string
	// Fingerprint pins the relay certificate; empty verifies system roots.
	Fingerprint string
	// ID is the rendezvous id to dial.
	ID string
	// Mode is RelayDialerHold or RelayDialerHello.
	Mode string
	// Hold is how many connections hold mode keeps at once.
	Hold int
	// Timeout bounds one hello-mode run; zero uses 20 seconds.
	Timeout time.Duration
}

// RelayDialerStatus reports what a running relay dialer holds.
type RelayDialerStatus struct {
	// Open is the number of joined connections hold mode holds. A dial still
	// waiting for a join is not counted: only a connection the relay has joined
	// has reached the target.
	Open int
	// Reject is the Reject reason name hello mode received.
	Reject string
	// Fingerprint is the SubjectPublicKeyInfo fingerprint hello mode presented.
	Fingerprint string
	// Done reports that hello mode finished.
	Done bool
	// Error is the failure hello mode ended with, if any.
	Error string
}

// relayDialer is one running relay dialer.
type relayDialer struct {
	spec   RelayDialerSpec
	client *relayclient.Client
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.Mutex
	conns       map[net.Conn]struct{}
	open        int
	reject      string
	fingerprint string
	done        bool
	errText     string
	closed      bool
}

// StartRelayDialer starts the relay dialer on this node.
func (a *Agent) StartRelayDialer(spec RelayDialerSpec) error {
	return Guard(func() {
		a.mu.Lock()
		existing := a.relayDialer
		a.mu.Unlock()
		if existing != nil {
			a.tb.Fatalf("node: a relay dialer is already running")
		}
		d := a.newRelayDialer(spec)
		a.mu.Lock()
		a.relayDialer = d
		a.mu.Unlock()
		d.start()
	})
}

// RelayDialerStatus reports the running relay dialer's counters and hello-mode
// result.
func (a *Agent) RelayDialerStatus() (RelayDialerStatus, error) {
	var status RelayDialerStatus
	err := Guard(func() {
		a.mu.Lock()
		d := a.relayDialer
		a.mu.Unlock()
		if d == nil {
			a.tb.Fatalf("node: no relay dialer has been started")
		}
		status = d.status()
	})
	return status, err
}

// StopRelayDialer stops the relay dialer. It is a no-op when none runs.
func (a *Agent) StopRelayDialer() error {
	return Guard(func() {
		a.mu.Lock()
		d := a.relayDialer
		a.relayDialer = nil
		a.mu.Unlock()
		if d == nil {
			return
		}
		d.Close()
	})
}

// relayRootCAs returns the roots the node's product relay client verifies a
// relay certificate against: the system bundle plus the node's trust
// directory. A missing system bundle, as on macOS, contributes nothing. It
// returns nil, leaving the product's system roots, only when neither holds a
// certificate; any other error reading them fails the test instead of silently
// falling back, which would show as an unknown authority.
func (a *Agent) relayRootCAs() *x509.CertPool {
	pool := x509.NewCertPool()
	added, err := appendTrustRoots(pool, a.trustDir())
	if err != nil {
		a.tb.Fatalf("node: reading the relay roots: %v", err)
	}
	if !added {
		return nil
	}
	return pool
}

func (a *Agent) newRelayDialer(spec RelayDialerSpec) *relayDialer {
	if spec.Relay == "" {
		a.tb.Fatalf("node: the relay dialer needs a relay address")
	}
	if spec.ID == "" {
		a.tb.Fatalf("node: the relay dialer needs a rendezvous id")
	}
	switch spec.Mode {
	case RelayDialerHold:
		if spec.Hold < 1 {
			a.tb.Fatalf("node: the relay dialer holds %d connections, want at least 1", spec.Hold)
		}
	case RelayDialerHello:
	default:
		a.tb.Fatalf("node: unknown relay dialer mode %q", spec.Mode)
	}
	relay, err := relayaddr.Canonical(spec.Relay)
	if err != nil {
		a.tb.Fatalf("node: relay dialer address %q: %v", spec.Relay, err)
	}
	identity, err := newRelayDialerIdentity()
	if err != nil {
		a.tb.Fatalf("node: creating the relay dialer identity: %v", err)
	}
	name := spec.Name
	if name == "" {
		name = "dialer"
	}
	entry := config.RelayEntry{
		Name:        name,
		Address:     relay,
		APIKey:      spec.APIKey,
		Fingerprint: spec.Fingerprint,
		Register:    false,
	}
	client, err := relayclient.New(relayclient.Options{
		Identity:   identity,
		Settings:   relayDialerSettings{entry: entry},
		OnAccepted: func(conn net.Conn) { _ = conn.Close() },
		RootCAs:    a.relayRootCAs(),
	})
	if err != nil {
		a.tb.Fatalf("node: creating the relay dialer client: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &relayDialer{
		spec:   spec,
		client: client,
		ctx:    ctx,
		cancel: cancel,
		conns:  map[net.Conn]struct{}{},
	}
	d.spec.Relay = relay
	return d
}

func (d *relayDialer) start() {
	d.client.Start()
	if d.spec.Mode == RelayDialerHello {
		d.wg.Add(1)
		go d.runHello()
		return
	}
	for i := 0; i < d.spec.Hold; i++ {
		d.wg.Add(1)
		go d.holdLoop()
	}
}

// holdLoop keeps one connection open: it dials, holds the joined connection
// without TLS until the target closes it, and dials again.
func (d *relayDialer) holdLoop() {
	defer d.wg.Done()
	for d.ctx.Err() == nil {
		conn, err := d.client.Dial(d.ctx, d.spec.Relay, d.spec.ID)
		if err != nil {
			if d.ctx.Err() != nil {
				return
			}
			if !d.wait(relayDialerRetryGap) {
				return
			}
			continue
		}
		d.track(conn)
		d.changeOpen(1)
		buffer := make([]byte, 1)
		_, _ = conn.Read(buffer)
		d.untrack(conn)
		d.changeOpen(-1)
		_ = conn.Close()
		if d.ctx.Err() != nil {
			return
		}
		if !d.wait(relayDialerRetryGap) {
			return
		}
	}
}

// runHello dials once, runs the link's client side over the joined connection,
// and records the reject reason and the certificate fingerprint it presented.
func (d *relayDialer) runHello() {
	defer d.wg.Done()
	timeout := d.spec.Timeout
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	ctx, cancel := context.WithTimeout(d.ctx, timeout)
	defer cancel()

	conn, err := d.client.Dial(ctx, d.spec.Relay, d.spec.ID)
	if err != nil {
		d.finish("", "", err.Error())
		return
	}
	defer func() { _ = conn.Close() }()
	d.track(conn)
	defer d.untrack(conn)

	reason, fingerprint, err := linkHelloOver(ctx, conn)
	if err != nil {
		d.finish("", fingerprint, err.Error())
		return
	}
	d.finish(reason.String(), fingerprint, "")
}

func (d *relayDialer) wait(delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-d.ctx.Done():
		return false
	}
}

func (d *relayDialer) track(conn net.Conn) {
	d.mu.Lock()
	d.conns[conn] = struct{}{}
	d.mu.Unlock()
}

func (d *relayDialer) untrack(conn net.Conn) {
	d.mu.Lock()
	delete(d.conns, conn)
	d.mu.Unlock()
}

func (d *relayDialer) changeOpen(delta int) {
	d.mu.Lock()
	d.open += delta
	if d.open < 0 {
		d.open = 0
	}
	d.mu.Unlock()
}

func (d *relayDialer) finish(reject, fingerprint, errText string) {
	d.mu.Lock()
	d.reject = reject
	d.fingerprint = fingerprint
	d.errText = errText
	d.done = true
	d.mu.Unlock()
}

func (d *relayDialer) status() RelayDialerStatus {
	d.mu.Lock()
	defer d.mu.Unlock()
	return RelayDialerStatus{
		Open:        d.open,
		Reject:      d.reject,
		Fingerprint: d.fingerprint,
		Done:        d.done,
		Error:       d.errText,
	}
}

// Close stops the dialer: it aborts pending dials, closes every held
// connection and waits for the loops to end.
func (d *relayDialer) Close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	conns := make([]net.Conn, 0, len(d.conns))
	for conn := range d.conns {
		conns = append(conns, conn)
	}
	d.mu.Unlock()

	d.cancel()
	for _, conn := range conns {
		_ = conn.Close()
	}
	d.client.Close()
	d.wg.Wait()
}

// relayDialerSettings is the client settings of one dialer entry.
type relayDialerSettings struct{ entry config.RelayEntry }

func (s relayDialerSettings) Relays() []config.RelayEntry { return []config.RelayEntry{s.entry} }
func (relayDialerSettings) ReconnectMin() time.Duration   { return relayDialerReconnectMin }
func (relayDialerSettings) ReconnectMax() time.Duration   { return relayDialerReconnectMax }
func (relayDialerSettings) KeepaliveInterval() time.Duration {
	return relayDialerKeepalive
}
func (relayDialerSettings) KeepaliveTimeout() time.Duration { return relayDialerKeepaliveExpiry }
func (relayDialerSettings) DialTimeout() time.Duration      { return relayDialerDialTimeout }

// relayDialerIdentity is a fresh Ed25519 relay identity.
type relayDialerIdentity struct {
	publicKey   ed25519.PublicKey
	privateKey  ed25519.PrivateKey
	fingerprint [32]byte
}

func newRelayDialerIdentity() (*relayDialerIdentity, error) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalPKIXPublicKey(publicKey)
	if err != nil {
		return nil, fmt.Errorf("encoding the public key: %w", err)
	}
	return &relayDialerIdentity{
		publicKey:   publicKey,
		privateKey:  privateKey,
		fingerprint: sha256.Sum256(der),
	}, nil
}

func (i *relayDialerIdentity) PublicKey() []byte     { return i.publicKey }
func (i *relayDialerIdentity) Fingerprint() [32]byte { return i.fingerprint }
func (i *relayDialerIdentity) Sign(data []byte) []byte {
	return ed25519.Sign(i.privateKey, data)
}
