package link

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const probeRequestKind FrameKind = 302

type probeEvent struct {
	up   bool
	salt []byte
}

// probeNode is one side of a relayed link under test: a Link, its fake
// configuration and clock, and the link events it received.
type probeNode struct {
	*Link
	peers    *linktest.FakePeers
	settings *linktest.FakeSettings
	clock    *linktest.FakeClock

	evMu   sync.Mutex
	events []probeEvent
}

func newProbeNode(t *testing.T, alias string, relays RelayDialer) *probeNode {
	t.Helper()
	peers := linktest.NewFakePeers(t)
	settings := linktest.NewFakeSettings(alias)
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Relays:   relays,
		Clock:    clock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	interceptUnreachable(l)
	n := &probeNode{Link: l, peers: peers, settings: settings, clock: clock}
	l.Subscribe(n.onUp, n.onDown)
	l.notifier.start()
	t.Cleanup(l.Close)
	return n
}

func (n *probeNode) onUp(_ Fingerprint, salt []byte) {
	n.evMu.Lock()
	n.events = append(n.events, probeEvent{up: true, salt: append([]byte(nil), salt...)})
	n.evMu.Unlock()
}

func (n *probeNode) onDown(_ Fingerprint) {
	n.evMu.Lock()
	n.events = append(n.events, probeEvent{})
	n.evMu.Unlock()
}

func (n *probeNode) eventSnapshot() []probeEvent {
	n.evMu.Lock()
	defer n.evMu.Unlock()
	out := make([]probeEvent, len(n.events))
	for i, ev := range n.events {
		out[i] = probeEvent{up: ev.up, salt: append([]byte(nil), ev.salt...)}
	}
	return out
}

func (n *probeNode) waitEvents(t *testing.T, want int) []probeEvent {
	t.Helper()
	waitFor(t, func() bool { return len(n.eventSnapshot()) >= want })
	return n.eventSnapshot()
}

func (n *probeNode) listen(t *testing.T) string {
	t.Helper()
	if err := n.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := n.Addr()
	if addr == nil {
		t.Fatal("Addr returned nil after Listen")
	}
	return addr.String()
}

func (n *probeNode) waitState(t *testing.T, peer Fingerprint, what string, cond func(LinkState) bool) LinkState {
	t.Helper()
	waitFor(t, func() bool { return cond(n.State(peer)) })
	st := n.State(peer)
	if !cond(st) {
		t.Fatalf("%s: link state = %+v, want %s", what, st, what)
	}
	return st
}

// establishRelayed joins the dialer to the acceptor through the fake relay,
// with the acceptor receiving the relayed connection through AcceptRelayed.
// The dialer holds an unreachable direct candidate and the relay candidate, so
// its first dial round establishes the link through the relay.
func establishRelayed(t *testing.T, dialer, acceptor *probeNode, relays *relaylinktest.FakeRelays) {
	t.Helper()
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()
	relay := testRelayOne
	relays.Register(relay, relayIDFor(t, relay, acceptorFP), func(c net.Conn) { acceptor.AcceptRelayed(c, relayclient.PurposeLink) })
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor",
		unreachableAddr, relayCandidateFor(t, relay, acceptorFP))
	dialer.Start()

	dialer.waitState(t, acceptorFP, "relayed establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == relay
	})
	acceptor.waitState(t, dialerFP, "relayed establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == relay
	})
	dialer.waitEvents(t, 1)
	acceptor.waitEvents(t, 1)
	// The notifier writes each event's audit line after its subscriber
	// callbacks, so the callback waits above do not order the audit write.
	dialer.settings.WaitEvent(t, config.EventLinkUp)
	acceptor.settings.WaitEvent(t, config.EventLinkUp)
	// install publishes the record and posts its up event before armDirectProbe
	// registers the probe timer, so a caller that advances the fake clock next
	// can beat the registration and leave the timer armed one interval past the
	// advance, where it never fires.
	if interval := dialer.settings.DirectProbeInterval(); interval > 0 {
		waitProbeArmed(t, dialer, interval)
	}
}

// waitProbeArmed waits until n has exactly one pending timer, the probe armed
// one interval from now; a transient dial timer has another deadline.
func waitProbeArmed(t *testing.T, n *probeNode, interval time.Duration) {
	t.Helper()
	waitFor(t, func() bool {
		earliest, ok := n.clock.Earliest()
		return ok && n.clock.Pending() == 1 && earliest.Equal(n.clock.Now().Add(interval))
	})
}

func waitDirect(t *testing.T, n *probeNode, peer Fingerprint) LinkState {
	t.Helper()
	return n.waitState(t, peer, "direct link", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == ""
	})
}

func hasAudit(settings *linktest.FakeSettings, kind config.EventKind, detail string) bool {
	for _, ev := range settings.Events() {
		if ev.Event == kind && ev.Detail == detail {
			return true
		}
	}
	return false
}

func auditCount(settings *linktest.FakeSettings) int {
	return len(settings.Events())
}

// blockAcceptorRole holds the first role query the acceptor makes after the
// returned armed function is called; the returned function releases it.
func blockAcceptorRole(acceptor *probeNode) (entered <-chan struct{}, unblock func()) {
	var armed atomic.Bool
	enteredCh := make(chan struct{}, 1)
	unblockCh := make(chan struct{})
	var once sync.Once
	acceptor.peers.SetRoleHook(func(pairing.Fingerprint) {
		if armed.Load() {
			select {
			case enteredCh <- struct{}{}:
			default:
			}
			<-unblockCh
		}
	})
	armed.Store(true)
	return enteredCh, func() { once.Do(func() { close(unblockCh) }) }
}

// blockAcceptorInstall holds the acceptor after it sends the Hello reply and
// before it adopts the connection; the returned function releases it. Arm it
// after the relayed link is established, so only the probe's connection is
// held.
func blockAcceptorInstall(acceptor *probeNode) (entered <-chan struct{}, unblock func()) {
	enteredCh := make(chan struct{})
	unblockCh := make(chan struct{})
	var once sync.Once
	SetTestKnobs(acceptor.Link, TestKnobs{AfterHelloSent: func() {
		close(enteredCh)
		<-unblockCh
	}})
	return enteredCh, func() { once.Do(func() { close(unblockCh) }) }
}

func waitProbeReplacing(t *testing.T, n *probeNode, peer Fingerprint) {
	t.Helper()
	waitFor(t, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		rec := n.records[peer]
		return rec != nil && rec.replacing
	})
}

// waitProbeConn returns the connection a running probe is authenticating.
func waitProbeConn(t *testing.T, n *probeNode, peer Fingerprint) *conn {
	t.Helper()
	var c *conn
	waitFor(t, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		rec := n.records[peer]
		if rec == nil {
			return false
		}
		c = rec.probeConn
		return c != nil
	})
	return c
}

func closeRelayedConn(t *testing.T, n *probeNode, peer Fingerprint) {
	t.Helper()
	n.mu.Lock()
	rec := n.records[peer]
	var c *conn
	if rec != nil {
		c = rec.conn
	}
	n.mu.Unlock()
	if c == nil {
		t.Fatal("no relayed connection to close")
	}
	c.closeAsync(FailConnectionLost)
	waitRelayedEnded(t, n, peer)
}

// waitRelayedEnded waits until the record of peer holds no current connection,
// which a probe's replacement leaves while it waits for the outcome.
func waitRelayedEnded(t *testing.T, n *probeNode, peer Fingerprint) {
	t.Helper()
	waitFor(t, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		rec := n.records[peer]
		return rec != nil && rec.conn == nil
	})
}

func probeEcho(_ context.Context, _ Fingerprint, f Frame) Frame {
	return Frame{Kind: f.Kind, Payload: append([]byte(nil), f.Payload...)}
}

// openRelayedAsAcceptor establishes a relayed link opened by the acceptor through
// the fake relay, calling configure before the opener dials. It returns the
// acceptor opener, the dialer target, the acceptor's candidate override and the
// channel receiving the acceptor dialRound outcome.
func openRelayedAsAcceptor(t *testing.T, relays *relaylinktest.FakeRelays, configure func(acceptor, dialer *probeNode)) (*probeNode, *probeNode, *fixedCandidatePeers, chan dialOutcome) {
	t.Helper()
	acceptor := newProbeNode(t, "acceptor", relays)
	dialer := newProbeNode(t, "dialer", relays)
	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	relay := testRelayOne
	relays.Register(relay, relayIDFor(t, relay, fpDialer), func(c net.Conn) {
		dialer.AcceptRelayed(c, relayclient.PurposeLink)
	})
	acceptor.peers.Add(fpDialer, pairing.RoleAcceptor, "dialer")
	dialer.peers.Add(fpAcceptor, pairing.RoleDialer, "acceptor")
	relayAddr := relayCandidateFor(t, relay, fpDialer)
	cands := &fixedCandidatePeers{FakePeers: acceptor.peers, addrs: []string{relayAddr}}
	acceptor.Link.peers = cands
	if configure != nil {
		configure(acceptor, dialer)
	}

	acceptor.mu.Lock()
	rec := acceptor.ensureRecord(fpDialer, pairing.RoleAcceptor, PhaseWaiting)
	acceptor.mu.Unlock()
	done := make(chan dialOutcome, 1)
	go func() {
		done <- acceptor.dialRound(context.Background(), rec)
	}()
	acceptor.waitState(t, fpDialer, "acceptor-opened relayed establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == relay && st.OpenedHere
	})
	dialer.waitState(t, fpAcceptor, "dialer relayed establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == relay && !st.OpenedHere
	})
	acceptor.waitEvents(t, 1)
	dialer.waitEvents(t, 1)
	acceptor.settings.WaitEvent(t, config.EventLinkUp)
	dialer.settings.WaitEvent(t, config.EventLinkUp)
	return acceptor, dialer, cands, done
}

// TestDirectProbeAcceptorOpenedLinkMovesToDirect checks that an acceptor that
// opened a relayed connection probes the dialer's direct addresses and moves
// the link to direct, with the dialer running no probe.
func TestDirectProbeAcceptorOpenedLinkMovesToDirect(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	acceptor, dialer, cands, done := openRelayedAsAcceptor(t, relays, func(acceptor, dialer *probeNode) {
		acceptor.settings.SetDirectProbeInterval(time.Minute)
		dialer.settings.SetDirectProbeInterval(time.Minute)
	})
	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	waitProbeArmed(t, acceptor, time.Minute)
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("dialer has %d pending probe timers, want none", n)
	}

	directAddr := dialer.listen(t)
	cands.addrs = []string{directAddr}
	var dialerDials atomic.Int32
	dialer.onDial = func(string) { dialerDials.Add(1) }

	acceptor.clock.Advance(time.Minute)
	waitDirect(t, acceptor, fpDialer)
	waitDirect(t, dialer, fpAcceptor)
	acceptor.waitEvents(t, 3)
	dialer.waitEvents(t, 3)

	acceptorState := acceptor.State(fpDialer)
	if !acceptorState.OpenedHere {
		t.Fatalf("acceptor state after direct move = %+v, want OpenedHere true", acceptorState)
	}
	dialerState := dialer.State(fpAcceptor)
	if dialerState.OpenedHere {
		t.Fatalf("dialer state after direct move = %+v, want OpenedHere false", dialerState)
	}
	if n := dialerDials.Load(); n != 0 {
		t.Fatalf("dialer made %d direct dials, want none", n)
	}
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor's initial dialRound did not return after the replacement")
	}
}

// TestDirectProbeNotOnDialerWhenAcceptorOpened checks that a dialer whose
// acceptor opened the relayed connection arms no probe and dials no direct
// address.
func TestDirectProbeNotOnDialerWhenAcceptorOpened(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	acceptor, dialer, _, _ := openRelayedAsAcceptor(t, relays, func(acceptor, dialer *probeNode) {
		acceptor.settings.SetDirectProbeInterval(0)
		dialer.settings.SetDirectProbeInterval(time.Minute)
	})
	fpAcceptor := acceptor.peers.Fingerprint()
	fpDialer := dialer.peers.Fingerprint()
	directAddr := acceptor.listen(t)
	dialer.peers.SetCandidates(fpAcceptor, []string{directAddr}, nil, "")
	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }

	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("dialer has %d pending timers, want none", n)
	}
	for i := 0; i < 3; i++ {
		dialer.clock.Advance(time.Minute)
	}
	time.Sleep(20 * time.Millisecond)
	if n := dials.Load(); n != 0 {
		t.Fatalf("dialer made %d direct dials, want none", n)
	}
	if st := dialer.State(fpAcceptor); st.Phase != PhaseEstablished || st.Via != testRelayOne {
		t.Fatalf("dialer state = %+v, want the relayed link", st)
	}
	if st := acceptor.State(fpDialer); st.Phase != PhaseEstablished || st.Via != testRelayOne {
		t.Fatalf("acceptor state = %+v, want the relayed link", st)
	}
}

// TestProbeReplacementInboundInstallUsesRelayedFailure checks that an inbound
// connection that installs while a probe replacement waits reports the relayed
// connection's own failure, not moved_to_direct, which belongs to a probe
// connection's install.
func TestProbeReplacementInboundInstallUsesRelayedFailure(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	one := newProbeNode(t, "one", relays)
	two := newProbeNode(t, "two", relays)
	dialer, acceptor := one, two
	fpOne := one.peers.Fingerprint()
	fpTwo := two.peers.Fingerprint()
	if bytes.Compare(fpOne[:], fpTwo[:]) < 0 {
		dialer, acceptor = two, one
	}
	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	fpAcceptor := acceptor.peers.Fingerprint()
	dialer.peers.SetCandidates(fpAcceptor, []string{directAddr}, nil, "")
	_, unblockAcceptor := blockAcceptorInstall(acceptor)
	defer unblockAcceptor()

	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseProbe) }) }
	defer release()
	SetTestKnobs(dialer.Link, TestKnobs{BeforeProbeInstall: func() {
		close(probeEntered)
		<-releaseProbe
	}})

	dialer.clock.Advance(time.Minute)
	select {
	case <-probeEntered:
	case <-time.After(eventTimeout):
		t.Fatal("the probe never reached its install")
	}
	closeRelayedConn(t, dialer, fpAcceptor)
	inbound := newRecordConn(t, fpAcceptor, pairing.RoleDialer)
	inbound.openedHere = false
	delivered, ok := dialer.install(fpAcceptor, pairing.RoleDialer, inbound, []byte("inbound"), dialer.dropGeneration(fpAcceptor))
	if !ok {
		t.Fatal("the inbound connection was refused while the probe waited")
	}
	<-delivered
	inbound.markStateDone()
	st := dialer.waitState(t, fpAcceptor, "inbound direct link", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == ""
	})
	if st.OpenedHere {
		t.Fatalf("state after inbound install = %+v, want OpenedHere false", st)
	}
	release()
	unblockAcceptor()
	waitFor(t, func() bool {
		dialer.mu.Lock()
		defer dialer.mu.Unlock()
		rec := dialer.records[fpAcceptor]
		return rec != nil && !rec.probing
	})
	dialer.waitEvents(t, 3)
	var downDetail string
	waitFor(t, func() bool {
		for _, ev := range dialer.settings.Events() {
			if ev.Event == config.EventLinkDown {
				downDetail = ev.Detail
				return true
			}
		}
		return false
	})
	if downDetail != FailConnectionLost.String() {
		t.Fatalf("link_down detail = %q, want %q", downDetail, FailConnectionLost.String())
	}
	if hasAudit(dialer.settings, config.EventLinkDown, "moved_to_direct") {
		t.Fatal("an inbound install was reported as moved_to_direct")
	}
	if got := dialer.State(fpAcceptor); got.Phase != PhaseEstablished || got.OpenedHere {
		t.Fatalf("final state = %+v, want the inbound direct link", got)
	}
}

// TestDirectProbeHelloCompletesWhileRelayedInstalled checks that the probe
// connection is exempt from the close-before-Hello rule: its Hello completes
// while the relayed connection it replaces is still installed.
func TestDirectProbeHelloCompletesWhileRelayedInstalled(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	fpAcceptor := acceptor.peers.Fingerprint()
	dialer.peers.SetCandidates(fpAcceptor, []string{directAddr}, nil, "")

	acceptorEntered, unblockAcceptor := blockAcceptorInstall(acceptor)
	defer unblockAcceptor()
	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseProbe) }) }
	defer release()
	SetTestKnobs(dialer.Link, TestKnobs{BeforeProbeInstall: func() {
		close(probeEntered)
		<-releaseProbe
	}})

	dialer.clock.Advance(time.Minute)
	select {
	case <-probeEntered:
	case <-time.After(eventTimeout):
		t.Fatal("the probe Hello did not complete while the relayed connection was installed")
	}
	st := dialer.State(fpAcceptor)
	if st.Phase != PhaseEstablished || st.Via != testRelayOne || !st.OpenedHere {
		t.Fatalf("state during probe = %+v, want the relayed link installed", st)
	}
	dialer.mu.Lock()
	installed := dialer.records[fpAcceptor].conn
	dialer.mu.Unlock()
	if installed == nil {
		t.Fatal("the relayed connection was not installed during the probe Hello")
	}
	select {
	case <-acceptorEntered:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor never sent the probe's Hello reply")
	}
	release()
	unblockAcceptor()
	waitDirect(t, dialer, fpAcceptor)
	dialer.waitEvents(t, 3)
	acceptor.waitEvents(t, 3)
}

// TestDirectProbeAcceptorFailureChangesNothing checks that an acceptor's probe
// that finds no direct address or whose Hello is rejected leaves its state,
// failure reason and detail unchanged.
func TestDirectProbeAcceptorFailureChangesNothing(t *testing.T) {
	t.Run("no address passes", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		acceptor, _, cands, _ := openRelayedAsAcceptor(t, relays, func(acceptor, dialer *probeNode) {
			acceptor.settings.SetDirectProbeInterval(time.Minute)
			dialer.settings.SetDirectProbeInterval(0)
		})
		fpDialer := acceptor.scanPeer()
		before := acceptor.State(fpDialer)
		events := len(acceptor.eventSnapshot())
		audits := auditCount(acceptor.settings)
		cands.addrs = []string{unreachableAddr}
		var dials atomic.Int32
		acceptor.onDial = func(string) { dials.Add(1) }

		acceptor.clock.Advance(time.Minute)
		waitFor(t, func() bool { return dials.Load() >= 1 })
		waitProbeArmed(t, acceptor, time.Minute)

		if got := acceptor.State(fpDialer); got != before {
			t.Fatalf("state after failed probe = %+v, want unchanged %+v", got, before)
		}
		if n := len(acceptor.eventSnapshot()); n != events {
			t.Fatalf("events = %d, want %d", n, events)
		}
		if n := auditCount(acceptor.settings); n != audits {
			t.Fatalf("audit events = %d, want %d", n, audits)
		}
	})

	t.Run("hello rejected", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		acceptor, dialer, cands, _ := openRelayedAsAcceptor(t, relays, func(acceptor, dialer *probeNode) {
			acceptor.settings.SetDirectProbeInterval(time.Minute)
			dialer.settings.SetDirectProbeInterval(0)
		})
		fpDialer := acceptor.scanPeer()
		fpAcceptor := dialer.scanPeer()
		directAddr := dialer.listen(t)
		dialer.peers.Remove(fpAcceptor)
		before := acceptor.State(fpDialer)
		events := len(acceptor.eventSnapshot())
		audits := auditCount(acceptor.settings)
		cands.addrs = []string{directAddr}
		var dials atomic.Int32
		acceptor.onDial = func(string) { dials.Add(1) }

		acceptor.clock.Advance(time.Minute)
		waitFor(t, func() bool { return dials.Load() >= 1 })
		waitProbeArmed(t, acceptor, time.Minute)

		if got := acceptor.State(fpDialer); got != before {
			t.Fatalf("state after rejected probe = %+v, want unchanged %+v", got, before)
		}
		if n := len(acceptor.eventSnapshot()); n != events {
			t.Fatalf("events = %d, want %d", n, events)
		}
		if n := auditCount(acceptor.settings); n != audits {
			t.Fatalf("audit events = %d, want %d", n, audits)
		}
		if hasAudit(acceptor.settings, config.EventRejectedByPeer, "") {
			t.Fatal("a probe's Reject wrote rejected_by_peer")
		}
	})
}

// TestDirectProbeAcceptorRelayedEndsDuringFailedHelloWaits checks that an
// acceptor whose relayed connection ends while a probe's Hello fails follows
// the loss by returning to waiting with no next dial.
func TestDirectProbeAcceptorRelayedEndsDuringFailedHelloWaits(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	acceptor, dialer, cands, done := openRelayedAsAcceptor(t, relays, func(acceptor, dialer *probeNode) {
		acceptor.settings.SetDirectProbeInterval(time.Minute)
		dialer.settings.SetDirectProbeInterval(0)
	})
	fpDialer := acceptor.scanPeer()
	fpAcceptor := dialer.scanPeer()
	directAddr := dialer.listen(t)
	dialer.peers.Remove(fpAcceptor)
	entered, unblock := blockAcceptorRole(dialer)
	defer unblock()
	cands.addrs = []string{directAddr}

	acceptor.clock.Advance(time.Minute)
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the dialer never held the probe's handshake")
	}
	waitProbeReplacing(t, acceptor, fpDialer)
	closeRelayedConn(t, acceptor, fpDialer)
	if st := acceptor.State(fpDialer); st.Phase != PhaseEstablished || st.Via != testRelayOne || st.LastFailure != FailNone {
		t.Fatalf("state during the replacement = %+v, want the relayed link with no failure", st)
	}
	unblock()

	st := acceptor.waitState(t, fpDialer, "waiting after the failed probe", func(st LinkState) bool {
		return st.Phase == PhaseWaiting
	})
	if !st.NextDial.IsZero() {
		t.Fatalf("next dial = %v, want none", st.NextDial)
	}
	if st.Via != "" || st.OpenedHere {
		t.Fatalf("state = %+v, want no connection or opener recorded", st)
	}
	if st.LastFailure != FailConnectionLost {
		t.Fatalf("last failure = %v, want connection_lost", st.LastFailure)
	}
	evs := acceptor.waitEvents(t, 2)
	if len(evs) != 2 || !evs[0].up || evs[1].up {
		t.Fatalf("events = %+v, want up, down", evs)
	}
	waitFor(t, func() bool { return acceptor.clock.Pending() == 0 })
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor's dialRound did not return after the relayed connection ended")
	}
}

// TestDirectProbeMovesRelayedLinkToDirect checks the worked example: a probe
// replaces a relayed link with a direct one, with one down then one up, the
// moved_to_direct detail, the direct address recorded, no probe re-armed and
// frames flowing both ways.
func TestDirectProbeMovesRelayedLinkToDirect(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	entered, unblock := blockAcceptorInstall(acceptor)
	defer unblock()

	relayedSalt := dialer.eventSnapshot()[0].salt
	dialer.clock.Advance(time.Minute)

	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor never sent the probe's Hello reply")
	}
	// The acceptor is held before it adopts the probe's connection, so the
	// dialer's replacement closes the relayed connection itself and its down
	// event carries moved_to_direct.
	dialer.waitEvents(t, 3)
	unblock()

	st := waitDirect(t, dialer, acceptorFP)
	if st.LastFailure != FailNone || st.LastRelayFailure.Reason != RelayFailNone {
		t.Fatalf("state after replacement = %+v, want no failure", st)
	}
	acceptor.waitState(t, dialerFP, "the acceptor's direct link", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == ""
	})

	events := dialer.waitEvents(t, 3)
	if len(events) != 3 || !events[0].up || events[1].up || !events[2].up {
		t.Fatalf("dialer events = %+v, want up, down, up", events)
	}
	if len(events[0].salt) == 0 || string(events[0].salt) == string(events[2].salt) {
		t.Fatalf("salt did not change across the replacement")
	}
	if string(events[0].salt) != string(relayedSalt) {
		t.Fatal("the first up event is not the relayed establishment")
	}

	// The notifier writes each event's audit line after its subscriber
	// callbacks, so the audit log, not the callbacks, decides the order.
	waitFor(t, func() bool {
		audit := dialer.settings.Events()
		for i, ev := range audit {
			if ev.Event != config.EventLinkDown || ev.Detail != "moved_to_direct" {
				continue
			}
			for _, after := range audit[i+1:] {
				if after.Event == config.EventLinkUp {
					return true
				}
			}
			return false
		}
		return false
	})

	if addrs := dialer.peers.Observed(acceptorFP).Connected; len(addrs) == 0 || addrs[len(addrs)-1] != directAddr {
		t.Fatalf("connected addresses = %v, want the direct address %s last", addrs, directAddr)
	}

	acceptorEvents := acceptor.waitEvents(t, 3)
	if len(acceptorEvents) != 3 || !acceptorEvents[0].up || acceptorEvents[1].up || !acceptorEvents[2].up {
		t.Fatalf("acceptor events = %+v, want up, down, up", acceptorEvents)
	}

	dialer.HandleRequest(probeRequestKind, probeEcho)
	acceptor.HandleRequest(probeRequestKind, probeEcho)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	for _, tc := range []struct {
		name string
		from *probeNode
		to   Fingerprint
	}{
		{"dialer to acceptor", dialer, acceptorFP},
		{"acceptor to dialer", acceptor, dialerFP},
	} {
		reply, _, err := tc.from.Request(ctx, tc.to, Frame{Kind: probeRequestKind, Payload: []byte(tc.name)})
		if err != nil {
			t.Fatalf("%s request after replacement: %v", tc.name, err)
		}
		if string(reply.Payload) != tc.name {
			t.Fatalf("%s reply = %q, want %q", tc.name, reply.Payload, tc.name)
		}
	}

	waitFor(t, func() bool { return dialer.clock.Pending() == 0 })
}

// TestDirectProbeIntervalZeroDisables checks that an interval of 0 arms no
// probe, so the link stays relayed and no direct connection is attempted.
func TestDirectProbeIntervalZeroDisables(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(0)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("%d fake timers pending after a relayed establishment, want none", n)
	}
	for i := 0; i < 3; i++ {
		dialer.clock.Advance(10 * time.Minute)
	}
	time.Sleep(50 * time.Millisecond)
	if st := dialer.State(acceptorFP); st.Phase != PhaseEstablished || st.Via != testRelayOne {
		t.Fatalf("state = %+v, want the relayed link", st)
	}
	if n := dials.Load(); n != 0 {
		t.Fatalf("%d direct dials, want none", n)
	}
}

// TestDirectProbeIntervalIsReadAtArming checks that a one-minute interval probes
// within a minute and that a change applies at the next arming, not to the
// armed timer.
func TestDirectProbeIntervalIsReadAtArming(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(5 * time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{unreachableAddr}, nil, "")

	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }
	armed, ok := dialer.clock.Earliest()
	if !ok || !armed.Equal(dialer.clock.Now().Add(5*time.Minute)) {
		t.Fatalf("armed probe deadline = %v (present %v), want %v", armed, ok, dialer.clock.Now().Add(5*time.Minute))
	}

	dialer.settings.SetDirectProbeInterval(time.Minute)
	dialer.clock.Advance(time.Minute)
	time.Sleep(20 * time.Millisecond)
	if n := dials.Load(); n != 0 {
		t.Fatalf("%d dials after a shortened interval, want the armed 5-minute timer to wait", n)
	}
	if st := dialer.State(acceptorFP); st.Via != testRelayOne {
		t.Fatalf("state = %+v, want the relayed link", st)
	}

	dialer.clock.Advance(4 * time.Minute)
	waitFor(t, func() bool { return dials.Load() >= 1 })
	waitProbeArmed(t, dialer, time.Minute)

	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
	dialer.clock.Advance(time.Minute)
	waitDirect(t, dialer, acceptorFP)
}

// TestDirectProbeArmsAfterRelayedDialRound checks that a relayed link a dial
// round established through a relay candidate arms exactly one probe timer, one
// interval from now.
func TestDirectProbeArmsAfterRelayedDialRound(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)

	dialer.settings.SetDirectProbeInterval(time.Minute)
	acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)

	waitProbeArmed(t, dialer, time.Minute)
	if n := dialer.clock.Pending(); n != 1 {
		t.Fatalf("%d fake timers pending after a relayed dial round, want 1", n)
	}
}

// TestDirectProbeArmsAfterRelayedPairDial checks that a relayed link PairDial
// established arms exactly one probe timer, one interval from now.
func TestDirectProbeArmsAfterRelayedPairDial(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(time.Minute)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	acceptor.Start()
	relay := testRelayOne
	id := relayIDFor(t, relay, acceptorFP)
	relays.Register(relay, id, func(c net.Conn) { acceptor.AcceptRelayed(c, relayclient.PurposeLink) })

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, relayaddr.Format(relay, id), nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial through the relay: %v", err)
	}
	dialer.waitState(t, acceptorFP, "relayed establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == relay
	})
	acceptor.waitState(t, dialerFP, "relayed establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == relay
	})
	waitProbeArmed(t, dialer, time.Minute)
}

// TestDirectProbeArmsOnlyForRelayedLinks checks that a direct link established
// by a dial round arms no probe timer and dials no probe.
func TestDirectProbeArmsOnlyForRelayedLinks(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", nil)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	dialer.peers.Add(acceptorFP, pairing.RoleDialer, "acceptor", directAddr)
	acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")

	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }
	dialer.Start()

	waitDirect(t, dialer, acceptorFP)
	acceptor.waitState(t, dialerFP, "direct establishment", func(st LinkState) bool {
		return st.Phase == PhaseEstablished
	})
	if n := dialer.clock.Pending(); n != 0 {
		t.Fatalf("%d fake timers pending after a direct establishment, want none", n)
	}
	for i := 0; i < 3; i++ {
		dialer.clock.Advance(time.Minute)
	}
	time.Sleep(20 * time.Millisecond)
	if n := dials.Load(); n != 1 {
		t.Fatalf("%d dials, want only the direct establishment", n)
	}
}

// TestDirectProbeFailureChangesNothing checks that a probe with no passing
// address, one to another fingerprint and one whose Hello is rejected all leave
// the relayed link's state untouched and probe again one interval later.
func TestDirectProbeFailureChangesNothing(t *testing.T) {
	newPair := func(t *testing.T, interval time.Duration) (*probeNode, *probeNode, *relaylinktest.FakeRelays, string) {
		t.Helper()
		relays := relaylinktest.NewFakeRelays()
		dialer := newProbeNode(t, "dialer", relays)
		acceptor := newProbeNode(t, "acceptor", relays)
		dialer.settings.SetDirectProbeInterval(interval)
		directAddr := acceptor.listen(t)
		establishRelayed(t, dialer, acceptor, relays)
		return dialer, acceptor, relays, directAddr
	}

	t.Run("no address passes", func(t *testing.T) {
		dialer, _, _, directAddr := newPair(t, 5*time.Minute)
		acceptorFP := dialer.scanPeer()
		dialer.peers.SetCandidates(acceptorFP, []string{unreachableAddr}, nil, "")
		var dials atomic.Int32
		dialer.onDial = func(string) { dials.Add(1) }
		before := dialer.State(acceptorFP)
		events := len(dialer.eventSnapshot())
		audits := auditCount(dialer.settings)

		dialer.clock.Advance(5 * time.Minute)
		waitFor(t, func() bool { return dials.Load() >= 1 })
		waitProbeArmed(t, dialer, 5*time.Minute)

		if got := dialer.State(acceptorFP); got != before {
			t.Fatalf("state = %+v, want unchanged %+v", got, before)
		}
		if n := len(dialer.eventSnapshot()); n != events {
			t.Fatalf("%d events, want %d", n, events)
		}
		if n := auditCount(dialer.settings); n != audits {
			t.Fatalf("%d audit events, want %d", n, audits)
		}

		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
		dialer.clock.Advance(5 * time.Minute)
		waitDirect(t, dialer, acceptorFP)
	})

	t.Run("another fingerprint", func(t *testing.T) {
		dialer, _, _, directAddr := newPair(t, 5*time.Minute)
		acceptorFP := dialer.scanPeer()
		impostor := startTLSRecorder(t, linktest.NewIdentity(t))
		dialer.peers.SetCandidates(acceptorFP, []string{impostor.addr}, nil, "")
		var dials atomic.Int32
		dialer.onDial = func(string) { dials.Add(1) }
		before := dialer.State(acceptorFP)
		events := len(dialer.eventSnapshot())
		audits := auditCount(dialer.settings)

		dialer.clock.Advance(5 * time.Minute)
		waitFor(t, func() bool { return impostor.handshakes.Load() >= 1 })
		waitProbeArmed(t, dialer, 5*time.Minute)
		if n := impostor.clientCerts.Load(); n != 0 {
			t.Fatalf("the wrong endpoint received %d client certificates, want 0", n)
		}
		if got := dialer.State(acceptorFP); got != before {
			t.Fatalf("state = %+v, want unchanged %+v", got, before)
		}
		if n := len(dialer.eventSnapshot()); n != events {
			t.Fatalf("%d events, want %d", n, events)
		}
		if n := auditCount(dialer.settings); n != audits {
			t.Fatalf("%d audit events, want %d", n, audits)
		}

		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
		dialer.clock.Advance(5 * time.Minute)
		waitDirect(t, dialer, acceptorFP)
	})

	t.Run("hello rejected", func(t *testing.T) {
		dialer, acceptor, _, directAddr := newPair(t, 5*time.Minute)
		acceptorFP := dialer.scanPeer()
		dialerFP := acceptor.scanPeer()
		acceptor.peers.Remove(dialerFP)
		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
		var dials atomic.Int32
		dialer.onDial = func(string) { dials.Add(1) }
		before := dialer.State(acceptorFP)
		events := len(dialer.eventSnapshot())
		audits := auditCount(dialer.settings)

		dialer.clock.Advance(5 * time.Minute)
		waitFor(t, func() bool { return dials.Load() >= 1 })
		waitProbeArmed(t, dialer, 5*time.Minute)

		if got := dialer.State(acceptorFP); got != before {
			t.Fatalf("state = %+v, want unchanged %+v", got, before)
		}
		if n := len(dialer.eventSnapshot()); n != events {
			t.Fatalf("%d events, want %d", n, events)
		}
		if n := auditCount(dialer.settings); n != audits {
			t.Fatalf("%d audit events, want %d", n, audits)
		}
		if hasAudit(dialer.settings, config.EventRejectedByPeer, "") {
			t.Fatal("a probe's not-a-peer Reject wrote rejected_by_peer")
		}

		acceptor.peers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
		dialer.clock.Advance(5 * time.Minute)
		waitDirect(t, dialer, acceptorFP)
	})
}

// TestDirectProbeRelayedEndsDuringHello checks that a relayed connection ending
// while a probe's Hello runs yields the direct link when the Hello succeeds and
// backoff with the relayed reason when it fails, with the relayed state reported
// throughout the window.
func TestDirectProbeRelayedEndsDuringHello(t *testing.T) {
	newPair := func(t *testing.T) (*probeNode, *probeNode, *relaylinktest.FakeRelays, string) {
		t.Helper()
		relays := relaylinktest.NewFakeRelays()
		dialer := newProbeNode(t, "dialer", relays)
		acceptor := newProbeNode(t, "acceptor", relays)
		dialer.settings.SetDirectProbeInterval(time.Minute)
		directAddr := acceptor.listen(t)
		establishRelayed(t, dialer, acceptor, relays)
		return dialer, acceptor, relays, directAddr
	}

	t.Run("hello succeeds", func(t *testing.T) {
		dialer, acceptor, _, directAddr := newPair(t)
		acceptorFP := dialer.scanPeer()
		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
		entered, unblock := blockAcceptorRole(acceptor)
		defer unblock()

		dialer.clock.Advance(time.Minute)
		select {
		case <-entered:
		case <-time.After(eventTimeout):
			t.Fatal("the acceptor never held the probe's handshake")
		}
		waitProbeReplacing(t, dialer, acceptorFP)
		closeRelayedConn(t, dialer, acceptorFP)
		if st := dialer.State(acceptorFP); st.Phase != PhaseEstablished || st.Via != testRelayOne || st.LastFailure != FailNone {
			t.Fatalf("state during the replacement = %+v, want the relayed link with no failure", st)
		}
		unblock()

		waitDirect(t, dialer, acceptorFP)
		st := dialer.State(acceptorFP)
		if st.Phase != PhaseEstablished || st.Via != "" || st.LastFailure != FailNone {
			t.Fatalf("state after the replacement = %+v, want the direct link with no failure", st)
		}
		events := dialer.waitEvents(t, 3)
		if len(events) != 3 || !events[0].up || events[1].up || !events[2].up {
			t.Fatalf("dialer events = %+v, want up, down, up", events)
		}
		if !hasAudit(dialer.settings, config.EventLinkDown, "moved_to_direct") {
			t.Fatal("the relayed connection's teardown was not reported as moved_to_direct")
		}
	})

	t.Run("hello fails", func(t *testing.T) {
		dialer, acceptor, _, directAddr := newPair(t)
		acceptorFP := dialer.scanPeer()
		dialerFP := acceptor.scanPeer()
		acceptor.peers.Remove(dialerFP)
		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
		entered, unblock := blockAcceptorRole(acceptor)
		defer unblock()

		dialer.clock.Advance(time.Minute)
		select {
		case <-entered:
		case <-time.After(eventTimeout):
			t.Fatal("the acceptor never held the probe's handshake")
		}
		waitProbeReplacing(t, dialer, acceptorFP)
		closeRelayedConn(t, dialer, acceptorFP)
		if st := dialer.State(acceptorFP); st.Phase != PhaseEstablished || st.Via != testRelayOne || st.LastFailure != FailNone {
			t.Fatalf("state during the replacement = %+v, want the relayed link with no failure", st)
		}
		unblock()

		st := dialer.waitState(t, acceptorFP, "backoff after a failed probe", func(st LinkState) bool {
			return st.Phase == PhaseBackoff
		})
		if st.LastFailure != FailConnectionLost {
			t.Fatalf("last failure = %v, want connection_lost", st.LastFailure)
		}
		if st.Via != "" {
			t.Fatalf("via = %q, want empty", st.Via)
		}
		if hasAudit(dialer.settings, config.EventRejectedByPeer, "") {
			t.Fatal("a probe's Reject wrote rejected_by_peer")
		}
	})
}

// TestDirectProbeDropAndClose checks that Drop during a probe closes its
// connection without a following up event, and that Close during a probe
// returns without a callback afterwards.
func TestDirectProbeDropAndClose(t *testing.T) {
	newPair := func(t *testing.T) (*probeNode, *probeNode, string) {
		t.Helper()
		relays := relaylinktest.NewFakeRelays()
		dialer := newProbeNode(t, "dialer", relays)
		acceptor := newProbeNode(t, "acceptor", relays)
		dialer.settings.SetDirectProbeInterval(time.Minute)
		directAddr := acceptor.listen(t)
		establishRelayed(t, dialer, acceptor, relays)
		return dialer, acceptor, directAddr
	}

	t.Run("drop", func(t *testing.T) {
		dialer, acceptor, directAddr := newPair(t)
		acceptorFP := dialer.scanPeer()
		dialerFP := acceptor.scanPeer()
		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

		_, unblockAcceptor := blockAcceptorInstall(acceptor)
		defer unblockAcceptor()
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		releaseProbe := func() { once.Do(func() { close(release) }) }
		defer releaseProbe()
		SetTestKnobs(dialer.Link, TestKnobs{BeforeProbeInstall: func() {
			close(entered)
			<-release
		}})

		dialer.clock.Advance(time.Minute)
		select {
		case <-entered:
		case <-time.After(eventTimeout):
			t.Fatal("the dialer never reached its install")
		}
		waitProbeReplacing(t, dialer, acceptorFP)
		pc := waitProbeConn(t, dialer, acceptorFP)
		dialer.Drop(acceptorFP)
		select {
		case <-pc.done():
		case <-time.After(eventTimeout):
			t.Fatal("Drop did not close the probe's connection")
		}
		unblockAcceptor()
		releaseProbe()

		waitFor(t, func() bool {
			for _, ev := range dialer.eventSnapshot() {
				if !ev.up {
					return true
				}
			}
			return false
		})
		time.Sleep(50 * time.Millisecond)
		ups, downs := 0, 0
		for _, ev := range dialer.eventSnapshot() {
			if ev.up {
				ups++
			} else {
				downs++
			}
		}
		if ups != 1 {
			t.Fatalf("%d up events, want only the relayed establishment", ups)
		}
		if downs != 1 {
			t.Fatalf("%d down events, want exactly the drop's down", downs)
		}
		waitFor(t, func() bool {
			st := acceptor.State(dialerFP)
			return st.Phase != PhaseEstablished
		})
	})

	t.Run("close", func(t *testing.T) {
		dialer, acceptor, directAddr := newPair(t)
		acceptorFP := dialer.scanPeer()
		dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")
		entered, unblock := blockAcceptorRole(acceptor)
		defer unblock()

		dialer.clock.Advance(time.Minute)
		select {
		case <-entered:
		case <-time.After(eventTimeout):
			t.Fatal("the acceptor never held the probe's handshake")
		}
		waitProbeReplacing(t, dialer, acceptorFP)

		done := make(chan struct{})
		go func() {
			dialer.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(eventTimeout):
			t.Fatal("Close did not return while a probe ran")
		}

		after := len(dialer.eventSnapshot())
		time.Sleep(50 * time.Millisecond)
		if n := len(dialer.eventSnapshot()); n != after {
			t.Fatalf("%d link events after Close returned, want %d", n-after, 0)
		}
	})
}

// TestClearReplacingPostsDownUnderLock checks that a failed probe posts the
// relayed connection's down event in the same critical section that clears the
// replacement mark, so an install cannot post its up event first.
func TestClearReplacingPostsDownUnderLock(t *testing.T) {
	h := newRecordHarness(t)
	peer := Fingerprint{4}
	gen := h.l.dropGeneration(peer)
	c := newRecordConn(t, peer, pairing.RoleDialer)
	delivered, ok := h.l.install(peer, pairing.RoleDialer, c, []byte("relayed"), gen)
	if !ok {
		t.Fatal("install returned false")
	}
	<-delivered

	h.l.mu.Lock()
	rec := h.l.records[peer]
	rec.replacing = true
	rec.replaceDone = make(chan struct{})
	rec.replacedEnded = true
	rec.replacedFailure = FailConnectionLost
	rec.conn = nil
	h.l.mu.Unlock()

	// With the notifier's lock held, the down post must block; holding Link.mu
	// across that post is what keeps an install from queueing its up first.
	h.l.notifier.mu.Lock()
	done := make(chan struct{})
	go func() {
		h.l.clearReplacing(rec)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	holdsLock := false
	for time.Now().Before(deadline) {
		if !h.l.mu.TryLock() {
			holdsLock = true
			break
		}
		h.l.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	h.l.notifier.mu.Unlock()
	<-done
	if !holdsLock {
		t.Fatal("clearReplacing posted the down event without holding Link.mu")
	}
}

// TestDirectProbeHeldDownPostedWhenDroppedBeforeSetProbeConn checks that when
// the relayed connection ends during a probe replacement and the record is
// dropped before the probe sets its connection, the held down is posted once.
func TestDirectProbeHeldDownPostedWhenDroppedBeforeSetProbeConn(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	acceptorFP := dialer.scanPeer()
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	releaseProbe := func() { once.Do(func() { close(release) }) }
	defer releaseProbe()
	SetTestKnobs(dialer.Link, TestKnobs{BeforeProbeConn: func() {
		close(entered)
		<-release
	}})

	dialer.clock.Advance(time.Minute)
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the probe never reached setProbeConn")
	}
	closeRelayedConn(t, dialer, acceptorFP)
	dialer.Drop(acceptorFP)
	releaseProbe()

	dialer.waitEvents(t, 2)
	time.Sleep(50 * time.Millisecond)
	events := dialer.eventSnapshot()
	ups, downs := 0, 0
	for _, ev := range events {
		if ev.up {
			ups++
		} else {
			downs++
		}
	}
	if ups != 1 {
		t.Fatalf("%d up events, want only the relayed establishment", ups)
	}
	if downs != 1 {
		t.Fatalf("%d down events, want exactly the held down", downs)
	}
	if st := dialer.State(acceptorFP); st.Phase != PhaseNone {
		t.Fatalf("state after drop = %+v, want PhaseNone", st)
	}
}

// TestDirectProbeStartsNoSecondDial checks that a successful probe replacement
// starts no second dial round and no backoff timer, sampling the state across
// the whole replacement.
func TestDirectProbeStartsNoSecondDial(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	acceptorFP := acceptor.peers.Fingerprint()

	var accepted atomic.Int32
	acceptor.onConnect = func() { accepted.Add(1) }

	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	var dials atomic.Int32
	dialer.onDial = func(string) { dials.Add(1) }

	stopSampling := make(chan struct{})
	var samples atomic.Int64
	var sawBackoff atomic.Bool
	go func() {
		for {
			select {
			case <-stopSampling:
				return
			default:
			}
			samples.Add(1)
			if dialer.State(acceptorFP).Phase == PhaseBackoff {
				sawBackoff.Store(true)
			}
			runtime.Gosched()
		}
	}()

	dialer.clock.Advance(time.Minute)
	waitDirect(t, dialer, acceptorFP)
	close(stopSampling)
	dialer.waitEvents(t, 3)
	acceptor.waitEvents(t, 3)

	if sawBackoff.Load() {
		t.Fatal("the link reported PhaseBackoff during the replacement")
	}
	if samples.Load() == 0 {
		t.Fatal("the state was never sampled during the replacement")
	}
	if n := dials.Load(); n != 1 {
		t.Fatalf("%d dials for one probe, want 1", n)
	}
	if n := accepted.Load(); n != 2 {
		t.Fatalf("the acceptor saw %d connections, want the relayed and the direct one", n)
	}
	waitFor(t, func() bool { return dialer.clock.Pending() == 0 })

	for i := 0; i < 3; i++ {
		dialer.clock.Advance(time.Minute)
	}
	time.Sleep(20 * time.Millisecond)
	if n := dials.Load(); n != 1 {
		t.Fatalf("%d dials after the replacement, want no second dial", n)
	}
	if n := accepted.Load(); n != 2 {
		t.Fatalf("the acceptor saw %d connections after the replacement, want 2", n)
	}
	if st := dialer.State(acceptorFP); st.Phase != PhaseEstablished || st.Via != "" {
		t.Fatalf("state = %+v, want the direct link", st)
	}
}

// TestDirectProbeAcceptorClosesRelayedFirst checks that the relayed
// connection's end is reported as moved_to_direct when the acceptor adopts the
// direct connection and closes the relayed one before the dialer installs.
func TestDirectProbeAcceptorClosesRelayedFirst(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	releaseInstall := func() { once.Do(func() { close(release) }) }
	defer releaseInstall()
	SetTestKnobs(dialer.Link, TestKnobs{BeforeProbeInstall: func() {
		close(entered)
		<-release
	}})

	dialer.clock.Advance(time.Minute)
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the dialer never reached its install")
	}

	// The acceptor adopts the direct connection and closes the relayed one
	// before the dialer installs.
	acceptor.waitState(t, dialerFP, "the acceptor's direct link", func(st LinkState) bool {
		return st.Phase == PhaseEstablished && st.Via == ""
	})
	waitRelayedEnded(t, dialer, acceptorFP)
	if st := dialer.State(acceptorFP); st.Phase != PhaseEstablished || st.Via != testRelayOne || st.LastFailure != FailNone {
		t.Fatalf("state while the replacement waits = %+v, want the relayed link with no failure", st)
	}
	releaseInstall()

	st := waitDirect(t, dialer, acceptorFP)
	if st.LastFailure != FailNone {
		t.Fatalf("last failure after the replacement = %v, want none", st.LastFailure)
	}
	events := dialer.waitEvents(t, 3)
	if len(events) != 3 || !events[0].up || events[1].up || !events[2].up {
		t.Fatalf("dialer events = %+v, want up, down, up", events)
	}
	if !hasAudit(dialer.settings, config.EventLinkDown, "moved_to_direct") {
		t.Fatal("the relayed connection's teardown was not reported as moved_to_direct")
	}
}

// TestDirectProbeReplacementCarriesInFlightRequests checks that requests in
// flight in both directions across a probe-driven replacement end as success,
// not sent or unknown, with each id handled at most once.
func TestDirectProbeReplacementCarriesInFlightRequests(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newProbeNode(t, "dialer", relays)
	acceptor := newProbeNode(t, "acceptor", relays)
	dialerFP := dialer.peers.Fingerprint()
	acceptorFP := acceptor.peers.Fingerprint()

	dialer.settings.SetDirectProbeInterval(time.Minute)
	directAddr := acceptor.listen(t)
	establishRelayed(t, dialer, acceptor, relays)
	dialer.peers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	responderDialer := newInflightResponder(5)
	responderAcceptor := newInflightResponder(5)
	dialer.HandleRequest(inflightRequestKind, responderDialer.handle)
	acceptor.HandleRequest(inflightRequestKind, responderAcceptor.handle)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	ids := make([]uint64, 100)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	toAcceptor := startInflightBatch(ctx, dialer.Link, acceptorFP, ids)
	toDialer := startInflightBatch(ctx, acceptor.Link, dialerFP, ids)
	waitInflightHeld(t, "the dialer", responderAcceptor, 5)
	waitInflightHeld(t, "the acceptor", responderDialer, 5)

	dialer.clock.Advance(time.Minute)
	waitDirect(t, dialer, acceptorFP)
	dialer.waitEvents(t, 3)

	responderDialer.release()
	responderAcceptor.release()
	inflightBounded(t, "the in-flight requests", func() error {
		toAcceptor.wait()
		toDialer.wait()
		return nil
	})

	classifyInflight(t, "dialer to acceptor", toAcceptor.results, responderAcceptor)
	classifyInflight(t, "acceptor to dialer", toDialer.results, responderDialer)
}

// scanPeer returns the only peer in n's table.
func (n *probeNode) scanPeer() Fingerprint {
	peers := n.peers.Peers()
	if len(peers) != 1 {
		return Fingerprint{}
	}
	return peers[0].Fingerprint
}

const inflightRequestKind FrameKind = 301

const (
	inflightPerDirection = 500
	inflightHeldPerSide  = 20
)

type inflightResult struct {
	id    uint64
	reply []byte
	sent  bool
	err   error
}

// inflightResponder counts how often it ran for each request id and echoes the
// id. Holding the first heldPerSide ids until release keeps those requests in
// flight across the replacement.
type inflightResponder struct {
	heldPerSide int
	gate        chan struct{}
	entered     chan uint64

	mu     sync.Mutex
	counts map[uint64]int
}

func newInflightResponder(heldPerSide int) *inflightResponder {
	return &inflightResponder{
		heldPerSide: heldPerSide,
		gate:        make(chan struct{}),
		entered:     make(chan uint64, inflightPerDirection),
		counts:      make(map[uint64]int),
	}
}

func (r *inflightResponder) handle(ctx context.Context, _ Fingerprint, f Frame) Frame {
	id := binary.BigEndian.Uint64(f.Payload)

	r.mu.Lock()
	r.counts[id]++
	r.mu.Unlock()

	if id >= 1 && id <= uint64(r.heldPerSide) {
		select {
		case r.entered <- id:
		default:
		}
		select {
		case <-r.gate:
		case <-ctx.Done():
		}
	}
	return Frame{Kind: f.Kind, Payload: append([]byte(nil), f.Payload...)}
}

func (r *inflightResponder) count(id uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counts[id]
}

func (r *inflightResponder) release() { close(r.gate) }

type inflightEvents struct {
	mu    sync.Mutex
	ups   int
	downs int
}

func newInflightEvents() *inflightEvents { return &inflightEvents{} }

func (e *inflightEvents) onUp(Fingerprint, []byte) {
	e.mu.Lock()
	e.ups++
	e.mu.Unlock()
}

func (e *inflightEvents) onDown(Fingerprint) {
	e.mu.Lock()
	e.downs++
	e.mu.Unlock()
}

func (e *inflightEvents) counts() (ups, downs int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ups, e.downs
}

func newInflightLink(t *testing.T, peers *linktest.FakePeers, settings *linktest.FakeSettings, relays RelayDialer, clock *linktest.FakeClock) *Link {
	t.Helper()
	l, err := New(Options{
		Peers:    peers,
		Settings: settings,
		Relays:   relays,
		Clock:    clock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	interceptUnreachable(l)
	l.notifier.start()
	t.Cleanup(l.Close)
	return l
}

// interceptUnreachable makes a dial to unreachableAddr fail without touching a
// host port, as dial_test.go's harness does.
func interceptUnreachable(l *Link) {
	l.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == unreachableAddr {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
}

func listenInflight(t *testing.T, l *Link) string {
	t.Helper()
	if err := l.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := l.Addr()
	if addr == nil {
		t.Fatal("Addr returned nil after Listen")
	}
	return addr.String()
}

type inflightBatch struct {
	results []inflightResult
	wg      sync.WaitGroup
}

func startInflightBatch(ctx context.Context, l *Link, peer Fingerprint, ids []uint64) *inflightBatch {
	b := &inflightBatch{results: make([]inflightResult, len(ids))}
	b.wg.Add(len(ids))
	for i, id := range ids {
		go func(i int, id uint64) {
			defer b.wg.Done()
			payload := make([]byte, 8)
			binary.BigEndian.PutUint64(payload, id)
			reply, sent, err := l.Request(ctx, peer, Frame{Kind: inflightRequestKind, Payload: payload})
			b.results[i] = inflightResult{id: id, reply: reply.Payload, sent: sent, err: err}
		}(i, id)
	}
	return b
}

func (b *inflightBatch) wait() { b.wg.Wait() }

func inflightBounded(t *testing.T, what string, f func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(eventTimeout):
		t.Fatalf("%s did not finish within %s", what, eventTimeout)
	}
}

func waitInflight(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitInflightHeld(t *testing.T, what string, r *inflightResponder, want int) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for got := 0; got < want; {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for %d held requests of %s; saw %d", want, what, got)
		}
		select {
		case <-r.entered:
			got++
		case <-time.After(remaining):
			t.Fatalf("timed out waiting for %d held requests of %s; saw %d", want, what, got)
		}
	}
}

func classifyInflight(t *testing.T, direction string, results []inflightResult, responder *inflightResponder) (success, notSent, unknown, unknownHandled int) {
	t.Helper()
	for _, r := range results {
		switch {
		case r.err == nil:
			if len(r.reply) != 8 || binary.BigEndian.Uint64(r.reply) != r.id {
				t.Fatalf("%s: reply to %d carried %x, want its own id", direction, r.id, r.reply)
			}
			if n := responder.count(r.id); n != 1 {
				t.Fatalf("%s: request %d succeeded but its handler ran %d times, want 1", direction, r.id, n)
			}
			success++
		case errors.Is(r.err, ErrQueueFull):
			t.Fatalf("%s: request %d hit a full send queue: %v", direction, r.id, r.err)
		case !r.sent && errors.Is(r.err, ErrNotEstablished):
			if n := responder.count(r.id); n != 0 {
				t.Fatalf("%s: request %d was not sent but its handler ran %d times, want 0", direction, r.id, n)
			}
			notSent++
		case r.sent && errors.Is(r.err, ErrLinkDown):
			n := responder.count(r.id)
			if n > 1 {
				t.Fatalf("%s: request %d was handled %d times, want at most 1", direction, r.id, n)
			}
			if n == 1 {
				unknownHandled++
			}
			unknown++
		default:
			t.Fatalf("%s: request %d ended adversely (sent=%v): %v", direction, r.id, r.sent, r.err)
		}
	}
	return success, notSent, unknown, unknownHandled
}

// TestSendsInFlightAcrossRelayedReplacement checks that requests in flight in
// both directions across a probe-driven replacement of a relayed connection end
// as success, not sent or unknown, with each id handled at most once.
func TestSendsInFlightAcrossRelayedReplacement(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialerPeers := linktest.NewFakePeers(t)
	acceptorPeers := linktest.NewFakePeers(t)
	dialerSettings := linktest.NewFakeSettings("dialer")
	dialerSettings.SetDirectProbeInterval(time.Minute)
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	dialer := newInflightLink(t, dialerPeers, dialerSettings, relays, clock)
	acceptor := newInflightLink(t, acceptorPeers, linktest.NewFakeSettings("acceptor"), relays,
		linktest.NewFakeClock(time.Unix(1_700_000_000, 0)))

	dialerFP := dialerPeers.Fingerprint()
	acceptorFP := acceptorPeers.Fingerprint()

	directAddr := listenInflight(t, acceptor)

	dialerEvents := newInflightEvents()
	acceptorEvents := newInflightEvents()
	dialer.Subscribe(dialerEvents.onUp, dialerEvents.onDown)
	acceptor.Subscribe(acceptorEvents.onUp, acceptorEvents.onDown)

	relay := testRelayOne
	relays.Register(relay, relayIDFor(t, relay, acceptorFP), func(c net.Conn) { acceptor.AcceptRelayed(c, relayclient.PurposeLink) })
	acceptorPeers.Add(dialerFP, pairing.RoleAcceptor, "dialer")
	dialerPeers.Add(acceptorFP, pairing.RoleDialer, "acceptor",
		unreachableAddr, relayCandidateFor(t, relay, acceptorFP))
	dialer.Start()
	waitInflight(t, "the relayed link on the dialer", func() bool {
		st := dialer.State(acceptorFP)
		return st.Phase == PhaseEstablished && st.Via == relay
	})
	waitInflight(t, "the relayed link on the acceptor", func() bool {
		st := acceptor.State(dialerFP)
		return st.Phase == PhaseEstablished && st.Via == relay
	})

	dialerPeers.SetCandidates(acceptorFP, []string{directAddr}, nil, "")

	responderDialer := newInflightResponder(inflightHeldPerSide)
	responderAcceptor := newInflightResponder(inflightHeldPerSide)
	dialer.HandleRequest(inflightRequestKind, responderDialer.handle)
	acceptor.HandleRequest(inflightRequestKind, responderAcceptor.handle)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ids := make([]uint64, inflightPerDirection)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	toAcceptor := startInflightBatch(ctx, dialer, acceptorFP, ids)
	toDialer := startInflightBatch(ctx, acceptor, dialerFP, ids)

	waitInflightHeld(t, "the dialer", responderAcceptor, inflightHeldPerSide)
	waitInflightHeld(t, "the acceptor", responderDialer, inflightHeldPerSide)

	// The clock fires the probe, whose replacement crosses the held requests.
	clock.Advance(time.Minute)
	waitInflight(t, "the acceptor to adopt the direct connection", func() bool {
		ups, downs := acceptorEvents.counts()
		return ups >= 2 && downs >= 1
	})
	responderDialer.release()
	responderAcceptor.release()

	inflightBounded(t, "the in-flight requests", func() error {
		toAcceptor.wait()
		toDialer.wait()
		return nil
	})
	dialer.Close()
	acceptor.Close()

	success, notSent, unknown, handled := classifyInflight(t, "dialer to acceptor", toAcceptor.results, responderAcceptor)
	t.Logf("dialer to acceptor: success=%d not_sent=%d unknown=%d unknown_handled=%d", success, notSent, unknown, handled)
	success, notSent, unknown, handled = classifyInflight(t, "acceptor to dialer", toDialer.results, responderDialer)
	t.Logf("acceptor to dialer: success=%d not_sent=%d unknown=%d unknown_handled=%d", success, notSent, unknown, handled)
}
