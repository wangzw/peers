package link

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// relayAddr is the RemoteAddr of a relayed connection.
type relayAddr struct{ relay string }

func (a relayAddr) Network() string { return "relay" }
func (a relayAddr) String() string  { return relayaddr.Scheme + a.relay }

// relayedConn presents a relay RemoteAddr and reports whether it was closed.
type relayedConn struct {
	net.Conn
	relay  string
	closed atomic.Bool
}

func (c *relayedConn) RemoteAddr() net.Addr { return relayAddr{c.relay} }

func (c *relayedConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// fakeRelayDialer joins each Dial to serve over a net.Pipe and remembers the
// client ends it handed out.
type fakeRelayDialer struct {
	serve   func(net.Conn)
	dialErr error

	mu    sync.Mutex
	calls int
	conns []*relayedConn
}

func (d *fakeRelayDialer) Dial(ctx context.Context, relay, id string, purpose relayclient.Purpose) (net.Conn, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d.dialErr != nil {
		return nil, d.dialErr
	}
	client, server := net.Pipe()
	go d.serve(newBufferedWriteConn(server))
	c := &relayedConn{Conn: client, relay: relay}
	d.mu.Lock()
	d.conns = append(d.conns, c)
	d.mu.Unlock()
	return c, nil
}

func (d *fakeRelayDialer) Usable(string) bool { return true }

func (d *fakeRelayDialer) RegisteredSince(string) time.Time { return time.Time{} }

func (d *fakeRelayDialer) AdmitFile(net.Conn) error { return nil }

func (d *fakeRelayDialer) lastConn() *relayedConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.conns) == 0 {
		return nil
	}
	return d.conns[len(d.conns)-1]
}

// bufferedWriteConn queues Writes and drains them in order, so a TLS server
// writing its flight does not block a client that aborts the handshake and
// writes an alert into the same unbuffered net.Pipe.
type bufferedWriteConn struct {
	net.Conn
	writes chan []byte
	done   chan struct{}
	once   sync.Once
}

func newBufferedWriteConn(c net.Conn) *bufferedWriteConn {
	b := &bufferedWriteConn{Conn: c, writes: make(chan []byte, 64), done: make(chan struct{})}
	go b.drain()
	return b
}

func (b *bufferedWriteConn) drain() {
	for {
		select {
		case p := <-b.writes:
			if _, err := b.Conn.Write(p); err != nil {
				return
			}
		case <-b.done:
			return
		}
	}
}

func (b *bufferedWriteConn) Write(p []byte) (int, error) {
	select {
	case b.writes <- append([]byte(nil), p...):
		return len(p), nil
	case <-b.done:
		return 0, io.ErrClosedPipe
	}
}

func (b *bufferedWriteConn) Close() error {
	b.once.Do(func() { close(b.done) })
	return b.Conn.Close()
}

// relayTLSRecorder runs the server side of a relayed TLS handshake and records
// whether the client presented a certificate.
type relayTLSRecorder struct {
	id          linktest.Identity
	finished    atomic.Int32
	completed   atomic.Int32
	clientCerts atomic.Int32
}

func (r *relayTLSRecorder) serve(raw net.Conn) {
	defer r.finished.Add(1)
	defer func() { _ = raw.Close() }()
	tc := tls.Server(raw, r.id.TLSConfig())
	if err := tc.Handshake(); err != nil {
		return
	}
	if len(tc.ConnectionState().PeerCertificates) > 0 {
		r.clientCerts.Add(1)
	}
	r.completed.Add(1)
	_, _ = io.Copy(io.Discard, tc)
}

// TestDialRelayTLSHandshake checks that the relayed dial runs the TLS handshake
// with the caller's identity check over the connection the relay joined.
func TestDialRelayTLSHandshake(t *testing.T) {
	t.Run("passing check presents the certificate", func(t *testing.T) {
		serverID := linktest.NewIdentity(t)
		recorder := &relayTLSRecorder{id: serverID}
		dialer := &fakeRelayDialer{serve: recorder.serve}
		l := newTransportTestLink(t)
		l.relays = dialer
		const relay = "r.example:17444"

		tc, id, err := l.dialRelayTLS(context.Background(), relay, "rendezvous", relayclient.PurposeLink, func(presented Fingerprint) bool {
			return presented == serverID.Fingerprint
		})
		if err != nil {
			t.Fatalf("dialRelayTLS: %v", err)
		}
		t.Cleanup(func() { _ = tc.Close() })
		if id.fp != serverID.Fingerprint {
			t.Fatalf("identity = %s, want %s", id.fp, serverID.Fingerprint)
		}
		if want := relayaddr.Scheme + relay; id.remote != want {
			t.Fatalf("identity remote = %q, want %q", id.remote, want)
		}
		waitFor(t, func() bool { return recorder.completed.Load() >= 1 })
		if n := recorder.clientCerts.Load(); n < 1 {
			t.Fatalf("server saw %d client certificates, want 1", n)
		}
	})

	t.Run("failing check presents no certificate", func(t *testing.T) {
		serverID := linktest.NewIdentity(t)
		recorder := &relayTLSRecorder{id: serverID}
		dialer := &fakeRelayDialer{serve: recorder.serve}
		l := newTransportTestLink(t)
		l.relays = dialer

		_, _, err := l.dialRelayTLS(context.Background(), "r.example:17444", "rendezvous", relayclient.PurposeLink, func(Fingerprint) bool {
			return false
		})
		var mismatch *identityMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("dialRelayTLS error = %v, want *identityMismatchError", err)
		}
		if mismatch.Presented != serverID.Fingerprint {
			t.Fatalf("mismatch presented = %s, want %s", mismatch.Presented, serverID.Fingerprint)
		}
		waitFor(t, func() bool { return recorder.finished.Load() >= 1 })
		if n := recorder.clientCerts.Load(); n != 0 {
			t.Fatalf("server saw %d client certificates, want 0", n)
		}
	})
}

// TestDialRelayTLSReturnsDialError checks that a relay client error comes back
// unchanged so errors.As reaches it.
func TestDialRelayTLSReturnsDialError(t *testing.T) {
	want := &relayclient.Error{Reason: relayclient.KeyRejected, Relay: "r.example:17444", Name: "relay-one"}
	dialer := &fakeRelayDialer{dialErr: want}
	l := newTransportTestLink(t)
	l.relays = dialer

	_, _, err := l.dialRelayTLS(context.Background(), "r.example:17444", "rendezvous", relayclient.PurposeLink, nil)
	var relayErr *relayclient.Error
	if !errors.As(err, &relayErr) {
		t.Fatalf("dialRelayTLS error = %v, want *relayclient.Error", err)
	}
	if relayErr != want {
		t.Fatalf("dialRelayTLS error = %p, want the Dial error %p unchanged", relayErr, want)
	}
}

// TestDialRelayTLSHonorsDialTimeout checks that a server which never answers
// leaves the handshake bounded by link.dial_timeout and closes the connection.
func TestDialRelayTLSHonorsDialTimeout(t *testing.T) {
	dialer := &fakeRelayDialer{serve: func(server net.Conn) {
		defer func() { _ = server.Close() }()
		_, _ = io.Copy(io.Discard, server)
	}}
	l := newTransportTestLink(t)
	l.relays = dialer

	done := make(chan error, 1)
	go func() {
		_, _, err := l.dialRelayTLS(context.Background(), "r.example:17444", "rendezvous", relayclient.PurposeLink, nil)
		done <- err
	}()

	waitFor(t, func() bool { return l.clock.Pending() >= 1 })
	select {
	case err := <-done:
		t.Fatalf("dialRelayTLS returned before the dial timeout: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	l.clock.Advance(l.settings.DialTimeout())
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("dialRelayTLS succeeded against a silent server")
		}
	case <-time.After(eventTimeout):
		t.Fatal("dialRelayTLS did not return after the dial timeout")
	}
	if c := dialer.lastConn(); c == nil || !c.closed.Load() {
		t.Fatal("the relayed connection was not closed after the timeout")
	}
}

// newRemoteRecordConn builds a connection with the given remote address.
func newRemoteRecordConn(t *testing.T, peer Fingerprint, role pairing.Role, remote string) *conn {
	t.Helper()
	a, _ := newPipe(t)
	c := newConn(a, func() {}, peerIdentity{fp: peer, pub: make([]byte, 32), remote: remote}, 8)
	c.role = role
	return c
}

// TestRecordTracksViaAndRelayFailure checks that a record reports the relay of
// its established connection and the latest relay outcome per its role.
func TestRecordTracksViaAndRelayFailure(t *testing.T) {
	t.Run("relayed connection sets Via", func(t *testing.T) {
		h := newRecordHarness(t)
		peer := Fingerprint{21}
		c := newRemoteRecordConn(t, peer, pairing.RoleDialer, "relay://r.example:17444")

		delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("s"), h.l.dropGeneration(peer))
		if !ok {
			t.Fatal("install returned false")
		}
		<-delivered

		state := h.l.State(peer)
		if state.Phase != PhaseEstablished {
			t.Fatalf("phase = %v, want established", state.Phase)
		}
		if state.Via != "r.example:17444" {
			t.Fatalf("Via = %q, want %q", state.Via, "r.example:17444")
		}
	})

	t.Run("direct connection leaves Via empty", func(t *testing.T) {
		h := newRecordHarness(t)
		peer := Fingerprint{22}
		c := newRemoteRecordConn(t, peer, pairing.RoleDialer, "127.0.0.1:1234")

		delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("s"), h.l.dropGeneration(peer))
		if !ok {
			t.Fatal("install returned false")
		}
		<-delivered

		if got := h.l.State(peer).Via; got != "" {
			t.Fatalf("Via = %q, want empty", got)
		}
	})

	t.Run("teardown clears Via", func(t *testing.T) {
		h := newRecordHarness(t)
		peer := Fingerprint{23}
		c := newRemoteRecordConn(t, peer, pairing.RoleDialer, "relay://r.example:17444")

		delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("s"), h.l.dropGeneration(peer))
		if !ok {
			t.Fatal("install returned false")
		}
		<-delivered
		c.closeAsync(FailConnectionLost)
		c.markStateDone()
		h.l.teardown(c)

		if got := h.l.State(peer).Via; got != "" {
			t.Fatalf("Via after teardown = %q, want empty", got)
		}
	})

	t.Run("install resets LastRelayFailure", func(t *testing.T) {
		h := newRecordHarness(t)
		peer := Fingerprint{24}
		h.l.mu.Lock()
		rec := h.l.ensureRecord(peer, pairing.RoleDialer, PhaseDialing)
		h.l.mu.Unlock()

		failure := RelayFailure{Reason: RelayFailWrongEndpoint, Relay: "r.example:17444"}
		h.l.setLastRelayFailure(rec, failure)
		if got := h.l.State(peer).LastRelayFailure; got != failure {
			t.Fatalf("LastRelayFailure = %+v, want %+v", got, failure)
		}

		c := newRemoteRecordConn(t, peer, pairing.RoleDialer, "relay://r.example:17444")
		delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("s"), h.l.dropGeneration(peer))
		if !ok {
			t.Fatal("install returned false")
		}
		<-delivered

		if got := h.l.State(peer).LastRelayFailure; got != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure after install = %+v, want none", got)
		}
	})

	t.Run("acceptor record reports relay failure", func(t *testing.T) {
		h := newRecordHarness(t)
		peer := Fingerprint{25}
		want := RelayFailure{Reason: RelayFailUserLimit, Relay: "r.example:17444"}
		h.l.mu.Lock()
		rec := h.l.ensureRecord(peer, pairing.RoleAcceptor, PhaseWaiting)
		rec.lastRelayFailure = want
		h.l.mu.Unlock()

		if got := h.l.State(peer).LastRelayFailure; got != want {
			t.Fatalf("LastRelayFailure = %+v, want %+v", got, want)
		}
	})
}

// newAcceptorOpenedRelayedPairWith builds a relayed pair whose connection the
// acceptor opened through its round, wrapping both ends of the connection in
// relays.
func newAcceptorOpenedRelayedPairWith(t *testing.T, relays *closingRelays) (acceptor, dialer *acceptTestLink, fpDialer, fpAcceptor Fingerprint, done <-chan dialOutcome) {
	t.Helper()
	acceptor = newAcceptTestLink(t, "a", relays)
	dialer = newAcceptTestLink(t, "b", relays)
	fpAcceptor = acceptor.peers.Fingerprint()
	fpDialer = dialer.peers.Fingerprint()
	acceptor.peers.Add(fpDialer, pairing.RoleAcceptor, "dialer")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "acceptor")
	relayAddr := relayCandidateFor(t, roundRelayOne, fpDialer)
	acceptor.Link.peers = &fixedCandidatePeers{FakePeers: acceptor.peers, addrs: []string{relayAddr}}
	id := relayIDFor(t, roundRelayOne, fpDialer)
	relays.Register(roundRelayOne, id, func(c net.Conn) {
		dialer.AcceptRelayed(relays.wrap(c), relayclient.PurposeLink)
	})
	acceptor.notifier.start()
	dialer.notifier.start()
	acceptor.mu.Lock()
	rec := acceptor.ensureRecord(fpDialer, pairing.RoleAcceptor, PhaseWaiting)
	acceptor.mu.Unlock()
	dialer.mu.Lock()
	dialer.ensureRecord(fpAcceptor, pairing.RoleDialer, PhaseWaiting)
	dialer.mu.Unlock()
	ch := make(chan dialOutcome, 1)
	go func() {
		ch <- acceptor.dialRound(context.Background(), rec)
	}()
	waitFor(t, func() bool {
		return acceptor.State(fpDialer).Phase == PhaseEstablished &&
			dialer.State(fpAcceptor).Phase == PhaseEstablished
	})
	return acceptor, dialer, fpDialer, fpAcceptor, ch
}

// TestRelayedLinkQuotaCloseSetsFailure checks that a relayed link the relay
// closes with code 4003 keeps a quota-exhausted failure with no reset time on
// the side that opened the connection, whichever its role, and leaves no
// failure on the side that did not open it or for other codes.
func TestRelayedLinkQuotaCloseSetsFailure(t *testing.T) {
	t.Run("code 4003", func(t *testing.T) {
		relays := newClosingRelays(4003)
		dialer, _, _, fpAcceptor := newRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		want := RelayFailure{Reason: RelayFailQuotaExhausted, Relay: roundRelayOne}
		waitFor(t, func() bool { return dialer.State(fpAcceptor).LastRelayFailure == want })
		if got := dialer.State(fpAcceptor).LastRelayFailure; !got.Until.IsZero() {
			t.Fatalf("Until = %v, want the zero time", got.Until)
		}
	})

	t.Run("code 4002", func(t *testing.T) {
		relays := newClosingRelays(4002)
		dialer, _, _, fpAcceptor := newRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		waitFor(t, func() bool { return dialer.State(fpAcceptor).Phase != PhaseEstablished })
		if got := dialer.State(fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
			t.Fatalf("LastRelayFailure = %+v, want none", got)
		}
	})

	t.Run("peer-opened acceptor record records none", func(t *testing.T) {
		relays := newClosingRelays(4003)
		_, acceptor, fpDialer, _ := newRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		waitFor(t, func() bool { return acceptor.State(fpDialer).Phase != PhaseEstablished })
		if got := acceptor.State(fpDialer).LastRelayFailure; got != (RelayFailure{}) {
			t.Fatalf("acceptor LastRelayFailure = %+v, want none", got)
		}
	})

	t.Run("acceptor opened code 4003", func(t *testing.T) {
		relays := newClosingRelays(4003)
		acceptor, dialer, fpDialer, fpAcceptor, done := newAcceptorOpenedRelayedPairWith(t, relays)
		relays.SetUsable(roundRelayOne, false)
		relays.closeAll()

		want := RelayFailure{Reason: RelayFailQuotaExhausted, Relay: roundRelayOne}
		waitFor(t, func() bool { return acceptor.State(fpDialer).LastRelayFailure == want })
		if got := acceptor.State(fpDialer); got.Phase != PhaseWaiting || !got.NextDial.IsZero() {
			t.Fatalf("acceptor state = %+v, want waiting with no next dial", got)
		}
		if got := dialer.State(fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
			t.Fatalf("dialer LastRelayFailure = %+v, want none for the peer-opened connection", got)
		}
		select {
		case <-done:
		case <-time.After(eventTimeout):
			t.Fatal("the acceptor's dialRound did not return after the link closed")
		}
	})
}
