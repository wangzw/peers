package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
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
	relayDialerDialTimeout  = 5 * time.Second
	relayDialerReconnectMin = 100 * time.Millisecond
	relayDialerReconnectMax = 400 * time.Millisecond
	relayDialerRetryGap     = 50 * time.Millisecond
	// relayDialerClosedRecordLimit bounds the closed connection records a
	// dialer keeps; the records of the connections it still holds are always
	// kept, so a status call returns the open records plus at most this many
	// closed ones.
	relayDialerClosedRecordLimit = 64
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
	// ID is the rendezvous id to dial.
	ID string
	// Mode is RelayDialerHold or RelayDialerHello.
	Mode string
	// Hold is how many connections hold mode keeps at once.
	Hold int
	// Timeout bounds one hello-mode run; zero uses 20 seconds.
	Timeout time.Duration
	// NoRedial stops a hold loop after the connection it held closes, instead
	// of dialing again.
	NoRedial bool
	// Stagger delays each hold loop's first dial until its index times this value
	// after the dialer's start, so the connections open in a known order.
	Stagger time.Duration
	// KeyPEM and CertPEM, when set, give the Ed25519 identity and TLS
	// certificate the dialer presents as a paired peer instead of a fresh one.
	KeyPEM, CertPEM []byte
	// Purpose is the dial's declared connection type: "link" (the default) or
	// "file".
	Purpose string
	// FirstFrame is the first link frame sent on a hello-mode connection:
	// "hello" (the default) or "data_open".
	FirstFrame string
	// OfferID is the offer id a "data_open" first frame carries.
	OfferID string
}

// RelayDialerConn is one connection a hold-mode dialer opened, and how it
// ended.
type RelayDialerConn struct {
	// ID names the connection within the dialer.
	ID string
	// Index is the hold loop that dialed the connection.
	Index int
	// DialStartedAt is when the loop started the dial.
	DialStartedAt time.Time
	// OpenedAt is when the relay joined the dial.
	OpenedAt time.Time
	// ClosedAt is when the connection ended; zero while it is open.
	ClosedAt time.Time
	// CloseReason is the error that ended the connection.
	CloseReason string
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
	// Conns are the connections hold mode opened, in open order; the oldest
	// closed records beyond a fixed limit are dropped and every open one is kept.
	Conns []RelayDialerConn
	// Origin is when the dialer launched its hold loops; the stagger counts from
	// it.
	Origin time.Time
}

// relayDialer is one running relay dialer.
type relayDialer struct {
	spec   RelayDialerSpec
	client *relayclient.Client
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	customCert bool
	cert       tls.Certificate
	identityFP string

	mu          sync.Mutex
	conns       map[net.Conn]struct{}
	open        int
	reject      string
	fingerprint string
	done        bool
	errText     string
	closed      bool
	records     []RelayDialerConn
	connSeq     int
	origin      time.Time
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
	switch spec.Purpose {
	case "", "link", "file":
	default:
		a.tb.Fatalf("node: unknown relay dialer purpose %q", spec.Purpose)
	}
	switch spec.FirstFrame {
	case "", "hello", "data_open":
	default:
		a.tb.Fatalf("node: unknown relay dialer first frame %q", spec.FirstFrame)
	}
	relay, err := relayaddr.Canonical(spec.Relay)
	if err != nil {
		a.tb.Fatalf("node: relay dialer address %q: %v", spec.Relay, err)
	}
	var (
		identity  *relayDialerIdentity
		cert      tls.Certificate
		custom    bool
		certError error
	)
	if len(spec.KeyPEM) > 0 || len(spec.CertPEM) > 0 {
		custom = true
		identity, cert, certError = newRelayDialerIdentityFromPEM(spec.KeyPEM, spec.CertPEM)
	} else {
		identity, certError = newRelayDialerIdentity()
	}
	if certError != nil {
		a.tb.Fatalf("node: creating the relay dialer identity: %v", certError)
	}
	name := spec.Name
	if name == "" {
		name = "dialer"
	}
	entry := config.RelayEntry{
		Name:     name,
		Address:  relay,
		APIKey:   spec.APIKey,
		Register: false,
	}
	client, err := relayclient.New(relayclient.Options{
		Identity:   identity,
		Settings:   relayDialerSettings{entry: entry},
		OnAccepted: func(conn net.Conn, purpose relayclient.Purpose) { _ = conn.Close() },
		RootCAs:    a.relayRootCAs(),
		Version:    "e2e",
	})
	if err != nil {
		a.tb.Fatalf("node: creating the relay dialer client: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &relayDialer{
		spec:       spec,
		client:     client,
		ctx:        ctx,
		cancel:     cancel,
		conns:      map[net.Conn]struct{}{},
		customCert: custom,
		cert:       cert,
		identityFP: fmt.Sprintf("%x", identity.fingerprint),
	}
	d.spec.Relay = relay
	return d
}

func (d *relayDialer) start() {
	d.client.Start()
	origin := time.Now()
	d.mu.Lock()
	d.origin = origin
	d.mu.Unlock()
	if d.spec.Mode == RelayDialerHello {
		d.wg.Add(1)
		go d.runHello()
		return
	}
	for i := 0; i < d.spec.Hold; i++ {
		d.wg.Add(1)
		go d.holdLoop(i, origin)
	}
}

// noteOpen records a connection the relay just joined, drops the oldest closed
// records beyond the limit, and returns the record's identifier.
func (d *relayDialer) noteOpen(index int, dialStartedAt time.Time) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.connSeq++
	id := fmt.Sprintf("c%d", d.connSeq)
	d.records = append(d.records, RelayDialerConn{ID: id, Index: index, DialStartedAt: dialStartedAt, OpenedAt: time.Now()})
	d.pruneClosedLocked()
	return id
}

// pruneClosedLocked drops closed records from the front of the list until at
// most relayDialerClosedRecordLimit of them remain. A record stays until the
// first close is recorded, so its noteClose call always finds it.
func (d *relayDialer) pruneClosedLocked() {
	closed := 0
	for _, record := range d.records {
		if !record.ClosedAt.IsZero() {
			closed++
		}
	}
	for closed > relayDialerClosedRecordLimit {
		index := -1
		for i, record := range d.records {
			if !record.ClosedAt.IsZero() {
				index = i
				break
			}
		}
		if index < 0 {
			return
		}
		d.records = append(d.records[:index], d.records[index+1:]...)
		closed--
	}
}

// noteClose records when and why the connection with id ended and drops the
// oldest closed records beyond the limit, so the bound holds between opens too.
func (d *relayDialer) noteClose(id string, reason error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range d.records {
		if d.records[i].ID != id {
			continue
		}
		d.records[i].ClosedAt = time.Now()
		if reason != nil {
			d.records[i].CloseReason = reason.Error()
		}
		d.pruneClosedLocked()
		return
	}
}

// holdLoop keeps one connection open: it dials, holds the joined connection
// without TLS until the target closes it, and dials again.
func (d *relayDialer) holdLoop(index int, origin time.Time) {
	defer d.wg.Done()
	if index > 0 && d.spec.Stagger > 0 {
		if !d.wait(time.Until(origin.Add(time.Duration(index) * d.spec.Stagger))) {
			return
		}
	}
	for d.ctx.Err() == nil {
		dialStartedAt := time.Now()
		conn, err := d.client.Dial(d.ctx, d.spec.Relay, d.spec.ID, relayclient.PurposeLink)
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
		id := d.noteOpen(index, dialStartedAt)
		buffer := make([]byte, 1)
		_, readErr := conn.Read(buffer)
		d.noteClose(id, readErr)
		d.untrack(conn)
		d.changeOpen(-1)
		_ = conn.Close()
		if d.spec.NoRedial {
			return
		}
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

	purpose := relayclient.PurposeLink
	if d.spec.Purpose == "file" {
		purpose = relayclient.PurposeFile
	}
	conn, err := d.client.Dial(ctx, d.spec.Relay, d.spec.ID, purpose)
	if err != nil {
		d.finish("", "", err.Error())
		return
	}
	defer func() { _ = conn.Close() }()
	d.track(conn)
	defer d.untrack(conn)

	firstFrame := d.spec.FirstFrame
	if firstFrame == "" {
		firstFrame = "hello"
	}
	if !d.customCert && purpose == relayclient.PurposeLink && firstFrame == "hello" {
		reason, fingerprint, err := linkHelloOver(ctx, conn)
		if err != nil {
			d.finish("", fingerprint, err.Error())
			return
		}
		d.finish(reason.String(), fingerprint, "")
		return
	}
	reason, fingerprint, err := linkCustomFrameOver(ctx, conn, d.cert, firstFrame, d.spec.OfferID)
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
		Conns:       append([]RelayDialerConn(nil), d.records...),
		Origin:      d.origin,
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

// newRelayDialerIdentityFromPEM loads an Ed25519 identity key and its TLS
// certificate in PEM form.
func newRelayDialerIdentityFromPEM(keyPEM, certPEM []byte) (*relayDialerIdentity, tls.Certificate, error) {
	if len(keyPEM) == 0 || len(certPEM) == 0 {
		return nil, tls.Certificate{}, fmt.Errorf("both the key and the certificate are required")
	}
	keyBlock, rest := pem.Decode(keyPEM)
	if keyBlock == nil || keyBlock.Type != "PRIVATE KEY" || len(rest) != 0 {
		return nil, tls.Certificate{}, fmt.Errorf("the key is not a PKCS#8 PRIVATE KEY PEM block")
	}
	key, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	if err != nil {
		return nil, tls.Certificate{}, fmt.Errorf("parsing the private key: %w", err)
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, tls.Certificate{}, fmt.Errorf("the private key is %T, not Ed25519", key)
	}
	certBlock, rest := pem.Decode(certPEM)
	if certBlock == nil || certBlock.Type != "CERTIFICATE" || len(rest) != 0 {
		return nil, tls.Certificate{}, fmt.Errorf("the certificate is not a CERTIFICATE PEM block")
	}
	leaf, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, tls.Certificate{}, fmt.Errorf("parsing the certificate: %w", err)
	}
	pub, ok := leaf.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, tls.Certificate{}, fmt.Errorf("the certificate key is %T, not Ed25519", leaf.PublicKey)
	}
	if !pub.Equal(priv.Public()) {
		return nil, tls.Certificate{}, fmt.Errorf("the certificate does not match the private key")
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, tls.Certificate{}, fmt.Errorf("encoding the public key: %w", err)
	}
	return &relayDialerIdentity{
		publicKey:   pub,
		privateKey:  priv,
		fingerprint: sha256.Sum256(der),
	}, tls.Certificate{Certificate: [][]byte{certBlock.Bytes}, PrivateKey: priv, Leaf: leaf}, nil
}

// relayDialerSettings is the client settings of one dialer entry.
type relayDialerSettings struct{ entry config.RelayEntry }

func (s relayDialerSettings) Relays() []config.RelayEntry { return []config.RelayEntry{s.entry} }
func (relayDialerSettings) ReconnectMin() time.Duration   { return relayDialerReconnectMin }
func (relayDialerSettings) ReconnectMax() time.Duration   { return relayDialerReconnectMax }
func (relayDialerSettings) ReconnectGrace() time.Duration { return relayDialerReconnectMax }
func (relayDialerSettings) DialTimeout() time.Duration    { return relayDialerDialTimeout }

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
