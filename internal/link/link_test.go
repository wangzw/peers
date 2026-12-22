package link_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"
)

// eventTimeout is the package-wide fallback for every wait. It must not be
// shorter than the product's default link.keepalive_interval (15s) plus
// link.keepalive_timeout (10s), the values linktest.FakeSettings returns.
const eventTimeout = 15*time.Second + 10*time.Second

type node struct {
	*link.Link
	Peers    *linktest.FakePeers
	Settings *linktest.FakeSettings
	Clock    *linktest.FakeClock

	mu     sync.Mutex
	events []linkEvent
	notify chan struct{}
}

type linkEvent struct {
	up   bool
	peer link.Fingerprint
	salt []byte
}

func newNode(t *testing.T, alias string, opts ...func(*link.Options)) *node {
	t.Helper()
	return newNodeFrom(t,
		linktest.NewFakePeers(t),
		linktest.NewFakeSettings(alias),
		linktest.NewFakeClock(time.Unix(1_700_000_000, 0)),
		opts...)
}

func newNodeFrom(t *testing.T, peers *linktest.FakePeers, settings *linktest.FakeSettings, clock *linktest.FakeClock, opts ...func(*link.Options)) *node {
	t.Helper()
	options := link.Options{
		Peers:    peers,
		Settings: settings,
		Clock:    clock,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, opt := range opts {
		opt(&options)
	}
	l, err := link.New(options)
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	n := &node{
		Link:     l,
		Peers:    peers,
		Settings: settings,
		Clock:    clock,
		notify:   make(chan struct{}),
	}
	l.Subscribe(n.onUp, n.onDown)
	t.Cleanup(l.Close)
	return n
}

func (n *node) onUp(peer link.Fingerprint, salt []byte) {
	n.mu.Lock()
	n.events = append(n.events, linkEvent{up: true, peer: peer, salt: append([]byte(nil), salt...)})
	n.wakeLocked()
	n.mu.Unlock()
}

func (n *node) onDown(peer link.Fingerprint) {
	n.mu.Lock()
	n.events = append(n.events, linkEvent{peer: peer})
	n.wakeLocked()
	n.mu.Unlock()
}

// wakeLocked wakes every waiter. The caller must hold n.mu.
func (n *node) wakeLocked() {
	close(n.notify)
	n.notify = make(chan struct{})
}

func (n *node) changed() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.notify
}

func (n *node) snapshot() []linkEvent {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]linkEvent, len(n.events))
	for i, ev := range n.events {
		out[i] = linkEvent{up: ev.up, peer: ev.peer, salt: append([]byte(nil), ev.salt...)}
	}
	return out
}

func (n *node) eventsOf(peer link.Fingerprint) []linkEvent {
	var out []linkEvent
	for _, ev := range n.snapshot() {
		if ev.peer == peer {
			out = append(out, ev)
		}
	}
	return out
}

func (n *node) upCount(peer link.Fingerprint) int {
	count := 0
	for _, ev := range n.eventsOf(peer) {
		if ev.up {
			count++
		}
	}
	return count
}

func (n *node) downCount(peer link.Fingerprint) int {
	count := 0
	for _, ev := range n.eventsOf(peer) {
		if !ev.up {
			count++
		}
	}
	return count
}

func (n *node) lastSalt(peer link.Fingerprint) []byte {
	events := n.eventsOf(peer)
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].up {
			return events[i].salt
		}
	}
	return nil
}

func (n *node) waitUp(t *testing.T, peer link.Fingerprint, atLeast int) {
	t.Helper()
	waitUntil(t, "link up", n.changed, func() bool { return n.upCount(peer) >= atLeast })
}

func (n *node) waitDown(t *testing.T, peer link.Fingerprint, atLeast int) {
	t.Helper()
	waitUntil(t, "link down", n.changed, func() bool { return n.downCount(peer) >= atLeast })
}

func waitUntil(t testing.TB, what string, changed func() <-chan struct{}, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		ch := changed()
		if cond() {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("link_test: timed out waiting for %s", what)
		}
		select {
		case <-ch:
		case <-time.After(remaining):
		}
	}
}

func waitWithin(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

func waitState(t *testing.T, l *link.Link, peer link.Fingerprint, what string, cond func(link.LinkState) bool) link.LinkState {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		st := l.State(peer)
		if cond(st) {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("link_test: timed out waiting for %s; state = %+v", what, st)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func listenAt(t *testing.T, n *node) string {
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

func connect(t *testing.T, dialer, acceptor *node) {
	t.Helper()
	addr := listenAt(t, acceptor)
	connectVia(t, dialer, acceptor, addr)
}

func connectVia(t *testing.T, dialer, acceptor *node, dialAddr string) {
	t.Helper()
	linktest.Introduce(dialer.Peers, acceptor.Peers, dialer.Settings.Alias(), acceptor.Settings.Alias(), dialAddr)
	dialer.Start()
	acceptor.Start()
	dialer.waitUp(t, acceptor.Peers.Fingerprint(), 1)
	acceptor.waitUp(t, dialer.Peers.Fingerprint(), 1)
}

// startAcceptorThenDialer starts the accepting node before the dialing node. A
// dial that reaches the acceptor before it started is rejected with no record
// to record the failure, leaving the dialer in backoff and the test waiting
// forever.
func startAcceptorThenDialer(acceptor, dialer *node) {
	acceptor.Start()
	dialer.Start()
}

type dialRecorder struct {
	mu      sync.Mutex
	count   int
	changed chan struct{}
}

func newDialRecorder() *dialRecorder {
	return &dialRecorder{changed: make(chan struct{})}
}

func (d *dialRecorder) dial(string) {
	d.mu.Lock()
	d.count++
	close(d.changed)
	d.changed = make(chan struct{})
	d.mu.Unlock()
}

func (d *dialRecorder) n() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.count
}

func (d *dialRecorder) changedCh() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.changed
}

func (d *dialRecorder) waitAtLeast(t *testing.T, n int) {
	t.Helper()
	waitUntil(t, "dial attempts", d.changedCh, func() bool { return d.n() >= n })
}

func (d *dialRecorder) assertNoDial(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case <-d.changedCh():
		t.Fatal("link dialed after Close")
	case <-time.After(within):
	}
}

func sameAddrs(a, b []config.AdvertisedAddr) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsAlias(aliases []string, want string) bool {
	for _, alias := range aliases {
		if alias == want {
			return true
		}
	}
	return false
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

func logHasVersionMismatch(text string, local, peer uint32) bool {
	for _, line := range strings.Split(text, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["msg"] != "link: protocol version mismatch" {
			continue
		}
		localValue, okLocal := entry["local"].(float64)
		peerValue, okPeer := entry["peer_version"].(float64)
		return okLocal && okPeer && uint32(localValue) == local && uint32(peerValue) == peer
	}
	return false
}

// TestREQBrokerPairing027_AcceptorNeverDials checks that only the dialing side
// redials after a transport break and that Kick cannot make an acceptor dial.
func TestREQBrokerPairing027_AcceptorNeverDials(t *testing.T) {
	acceptor := newNode(t, "acceptor")
	dialer := newNode(t, "dialer")
	dials := newDialRecorder()
	link.SetTestKnobs(acceptor.Link, link.TestKnobs{OnDial: dials.dial})

	addr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, addr)
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()
	if got := dials.n(); got != 0 {
		t.Fatalf("acceptor dialed %d times before the link broke", got)
	}

	proxy.CloseConns()
	acceptor.waitDown(t, fpDialer, 1)
	dialer.waitDown(t, fpAcceptor, 1)

	acceptor.Kick(fpDialer)

	dialer.Clock.WaitPending(t, 1)
	dialer.Clock.Advance(time.Second)
	dialer.waitUp(t, fpAcceptor, 2)
	acceptor.waitUp(t, fpDialer, 2)

	acceptor.Kick(fpDialer)
	if got := dials.n(); got != 0 {
		t.Fatalf("acceptor dialed %d times across the reconnect", got)
	}
}

// TestREQBrokerPairing019_RestartRestoresBothRoles checks that a restarted Link
// immediately redials the peers it dials and accepts the peers that dial it.
func TestREQBrokerPairing019_RestartRestoresBothRoles(t *testing.T) {
	d := newNode(t, "d")
	x := newNode(t, "x")
	dAddr := listenAt(t, d)
	linktest.Introduce(x.Peers, d.Peers, "x", "d", dAddr)

	xAddr := listenAt(t, x)
	e := newNode(t, "e")
	linktest.Introduce(e.Peers, x.Peers, "e", "x", xAddr)

	d.Start()
	x.Start()
	e.Start()
	x.waitUp(t, d.Peers.Fingerprint(), 1)
	d.waitUp(t, x.Peers.Fingerprint(), 1)
	x.waitUp(t, e.Peers.Fingerprint(), 1)
	e.waitUp(t, x.Peers.Fingerprint(), 1)

	fpX := x.Peers.Fingerprint()
	oldSaltWithD := x.lastSalt(d.Peers.Fingerprint())
	oldSaltWithE := x.lastSalt(e.Peers.Fingerprint())
	if len(oldSaltWithD) == 0 || len(oldSaltWithE) == 0 {
		t.Fatal("restart test needs the salts of both roles recorded before Close")
	}

	x.Close()
	d.waitDown(t, fpX, 1)
	e.waitDown(t, fpX, 1)

	restarted := newNodeFrom(t, x.Peers, x.Settings, linktest.NewFakeClock(time.Unix(1_700_000_000, 0)))
	if err := restarted.Listen(xAddr); err != nil {
		t.Fatalf("restarted Listen(%s): %v", xAddr, err)
	}
	restarted.Start()

	restarted.waitUp(t, d.Peers.Fingerprint(), 1)
	d.waitUp(t, fpX, 2)

	e.Clock.WaitPending(t, 1)
	e.Clock.Advance(time.Second)
	e.waitUp(t, fpX, 2)
	restarted.waitUp(t, e.Peers.Fingerprint(), 1)

	newSaltWithD := restarted.lastSalt(d.Peers.Fingerprint())
	newSaltWithE := restarted.lastSalt(e.Peers.Fingerprint())
	if bytes.Equal(oldSaltWithD, newSaltWithD) {
		t.Fatal("salt with the dialed peer did not change across the restart")
	}
	if bytes.Equal(oldSaltWithE, newSaltWithE) {
		t.Fatal("salt with the accepting peer did not change across the restart")
	}
	if len(newSaltWithD) != 64 || len(newSaltWithE) != 64 {
		t.Fatalf("restarted salts have lengths %d and %d, want 64", len(newSaltWithD), len(newSaltWithE))
	}
}

// TestREQBrokerPairing022_UnpairedPeerRejectedUntilRepair checks that a peer
// removed from the peer table is rejected until it pairs again, and that both
// sides audit the event.
func TestREQBrokerPairing022_UnpairedPeerRejectedUntilRepair(t *testing.T) {
	acceptor := newNode(t, "acceptor")
	dialer := newNode(t, "dialer")
	connect(t, dialer, acceptor)

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()

	acceptor.Peers.Remove(fpDialer)
	acceptor.Drop(fpDialer)
	dialer.waitDown(t, fpAcceptor, 1)
	acceptor.waitDown(t, fpDialer, 1)

	dialer.Clock.WaitPending(t, 1)
	dialer.Clock.Advance(time.Second)

	acceptor.Settings.WaitEvent(t, config.EventConnectionRejected)
	dialer.Settings.WaitEvent(t, config.EventRejectedByPeer)

	st := dialer.State(fpAcceptor)
	if st.Phase != link.PhaseRejected || st.LastFailure != link.FailNotAPeer {
		t.Fatalf("dialer state after rejection = %+v, want rejected with not_a_peer", st)
	}

	acceptor.Peers.SetAccept(linktest.FakePairAccept(acceptor.Peers, "dialer"))
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, acceptor.Addr().String(), nil, linktest.FakePairRun(dialer.Peers, "acceptor")); err != nil {
		t.Fatalf("PairDial repair: %v", err)
	}
	dialer.waitUp(t, fpAcceptor, 2)
	acceptor.waitUp(t, fpDialer, 2)

	if st := dialer.State(fpAcceptor); st.Phase != link.PhaseEstablished {
		t.Fatalf("dialer state after repair = %+v, want established", st)
	}
}

// TestREQBrokerPairing015_StrangerRejected checks that a peer the acceptor does
// not know is rejected and leaves no trace in the acceptor's peer table.
func TestREQBrokerPairing015_StrangerRejected(t *testing.T) {
	acceptor := newNode(t, "a")
	stranger := newNode(t, "c")
	addr := listenAt(t, acceptor)
	acceptor.Start()

	stranger.Peers.Add(acceptor.Peers.Fingerprint(), pairing.RoleDialer, "a", addr)
	stranger.Start()

	acceptor.Settings.WaitEvent(t, config.EventConnectionRejected)
	stranger.Settings.WaitEvent(t, config.EventRejectedByPeer)

	fpA := acceptor.Peers.Fingerprint()
	fpC := stranger.Peers.Fingerprint()

	st := stranger.State(fpA)
	if st.Phase != link.PhaseRejected || st.LastFailure != link.FailNotAPeer {
		t.Fatalf("stranger state = %+v, want rejected with not_a_peer", st)
	}
	if st := acceptor.State(fpC); st.Phase != link.PhaseNone {
		t.Fatalf("acceptor state for the stranger = %+v, want none", st)
	}
	if role := acceptor.Peers.Role(fpC); role != pairing.RoleUnknown {
		t.Fatalf("acceptor peer table role for the stranger = %v, want unknown", role)
	}
	obs := acceptor.Peers.Observed(fpC)
	if len(obs.Aliases) != 0 || len(obs.PeerAddresses) != 0 || len(obs.Connected) != 0 {
		t.Fatalf("acceptor recorded an unknown peer: %+v", obs)
	}
}

// TestREQBrokerPairing034_DialerUsesUpdatedAcceptorList checks that the dialer
// picks up an address list announced during the link and later reconnects
// through the new candidate.
func TestREQBrokerPairing034_DialerUsesUpdatedAcceptorList(t *testing.T) {
	acceptor := newNode(t, "a")
	dialer := newNode(t, "b")
	directAddr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, directAddr)

	acceptor.Settings.SetAdvertised([]config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: proxy.Addr()},
	})
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()
	dialer.Peers.Wait(t, func() bool {
		return len(dialer.Peers.Observed(fpAcceptor).PeerAddresses) >= 1
	})

	acceptor.Settings.SetAdvertised([]config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: proxy.Addr()},
		{Kind: config.AdvertisedKindDirect, Addr: directAddr},
	})
	acceptor.AnnounceAddresses()
	dialer.Peers.Wait(t, func() bool {
		for _, list := range dialer.Peers.Observed(fpAcceptor).PeerAddresses {
			for _, addr := range list {
				if addr.Kind == config.AdvertisedKindDirect && addr.Addr == directAddr {
					return true
				}
			}
		}
		return false
	})

	proxy.Close()
	dialer.waitDown(t, fpAcceptor, 1)
	acceptor.waitDown(t, fpDialer, 1)

	dialer.Clock.WaitPending(t, 1)
	dialer.Clock.Advance(time.Second)
	dialer.waitUp(t, fpAcceptor, 2)
	acceptor.waitUp(t, fpDialer, 2)

	connected := dialer.Peers.Observed(fpAcceptor).Connected
	if len(connected) == 0 || connected[len(connected)-1] != directAddr {
		t.Fatalf("dialer reconnected through %v, want the announced direct address %s", connected, directAddr)
	}
}

// TestREQBrokerConfig030_031_BothRolesCarryList checks that each side carries
// its advertised address list and the other observes it in order.
func TestREQBrokerConfig030_031_BothRolesCarryList(t *testing.T) {
	acceptor := newNode(t, "a")
	dialer := newNode(t, "b")

	wantAcceptor := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.10:17443"},
		{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.11:17443"},
	}
	wantDialer := []config.AdvertisedAddr{
		{Kind: config.AdvertisedKindDirect, Addr: "203.0.113.20:17443"},
	}
	acceptor.Settings.SetAdvertised(wantAcceptor)
	dialer.Settings.SetAdvertised(wantDialer)

	connect(t, dialer, acceptor)

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()
	dialer.Peers.Wait(t, func() bool {
		return len(dialer.Peers.Observed(fpAcceptor).PeerAddresses) >= 1
	})
	lists := dialer.Peers.Observed(fpAcceptor).PeerAddresses
	if got := lists[len(lists)-1]; !sameAddrs(got, wantAcceptor) {
		t.Fatalf("dialer observed addresses %v, want %v in order", got, wantAcceptor)
	}
	acceptor.Peers.Wait(t, func() bool {
		return len(acceptor.Peers.Observed(fpDialer).PeerAddresses) >= 1
	})
	gotDialer := acceptor.Peers.Observed(fpDialer).PeerAddresses
	if got := gotDialer[len(gotDialer)-1]; !sameAddrs(got, wantDialer) {
		t.Fatalf("acceptor observed addresses %v, want %v in order", got, wantDialer)
	}
}

// TestREQBrokerPairing002_003_AliasAnnounced checks that AnnounceAlias carries a
// changed alias in both directions.
func TestREQBrokerPairing002_003_AliasAnnounced(t *testing.T) {
	acceptor := newNode(t, "initial-a")
	dialer := newNode(t, "initial-b")
	connect(t, dialer, acceptor)

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()

	acceptor.Settings.SetAlias("build-box")
	acceptor.AnnounceAlias()
	dialer.Peers.Wait(t, func() bool {
		return containsAlias(dialer.Peers.Observed(fpAcceptor).Aliases, "build-box")
	})

	dialer.Settings.SetAlias("test-box")
	dialer.AnnounceAlias()
	acceptor.Peers.Wait(t, func() bool {
		return containsAlias(acceptor.Peers.Observed(fpDialer).Aliases, "test-box")
	})
}

// TestREQBrokerPairing013_TrafficEncrypted checks that no plaintext alias or
// payload appears in the bytes a proxy forwards between two links.
func TestREQBrokerPairing013_TrafficEncrypted(t *testing.T) {
	const (
		aliasMarker   = "ALIAS-MARKER-7f3a"
		payloadMarker = "PAYLOAD-MARKER-91c2"
		requestMarker = "REQUEST-MARKER-55d0"
	)

	acceptor := newNode(t, "acceptor-"+aliasMarker)
	dialer := newNode(t, "dialer-"+aliasMarker)

	received := make(chan []byte, 1)
	acceptor.HandleState(200, func(_ link.Fingerprint, f link.Frame) {
		received <- append([]byte(nil), f.Payload...)
	})
	acceptor.HandleRequest(201, func(_ context.Context, _ link.Fingerprint, _ link.Frame) link.Frame {
		return link.Frame{Kind: 201, Payload: []byte("ack")}
	})

	addr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, addr)
	connectVia(t, dialer, acceptor, proxy.Addr())
	fpAcceptor := acceptor.Peers.Fingerprint()

	if err := dialer.Send(fpAcceptor, link.Frame{Kind: 200, Payload: []byte(payloadMarker)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case got := <-received:
		if string(got) != payloadMarker {
			t.Fatalf("state payload = %q, want %q", got, payloadMarker)
		}
	case <-time.After(eventTimeout):
		t.Fatal("acceptor did not receive the state frame")
	}

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	reply, sent, err := dialer.Request(ctx, fpAcceptor, link.Frame{Kind: 201, Payload: []byte(requestMarker)})
	if err != nil || !sent {
		t.Fatalf("Request: sent=%v err=%v", sent, err)
	}
	if string(reply.Payload) != "ack" {
		t.Fatalf("reply payload = %q, want ack", reply.Payload)
	}

	captured := proxy.Captured()
	for _, marker := range []string{aliasMarker, payloadMarker, requestMarker} {
		if bytes.Contains(captured, []byte(marker)) {
			t.Fatalf("proxy captured plaintext %q", marker)
		}
	}
}

// TestAcceptorReplacesStaleConnection checks that a new connection from the
// same peer replaces a stale one: one down then one up, a fresh salt, and Send
// goes over the new connection.
func TestAcceptorReplacesStaleConnection(t *testing.T) {
	acceptor := newNode(t, "a")
	dialer := newNode(t, "b")
	directAddr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, directAddr)
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()

	proxy.Pause()
	dialer.Close()

	restarted := newNodeFrom(t, dialer.Peers, dialer.Settings, linktest.NewFakeClock(time.Unix(1_700_000_000, 0)))
	restarted.Peers.SetCandidates(fpAcceptor, []string{directAddr}, nil, directAddr)
	received := make(chan []byte, 1)
	restarted.HandleState(200, func(_ link.Fingerprint, f link.Frame) {
		received <- append([]byte(nil), f.Payload...)
	})
	restarted.Start()

	restarted.Clock.WaitPending(t, 1)
	restarted.Clock.Advance(5 * time.Second)

	acceptor.waitUp(t, fpDialer, 2)
	restarted.waitUp(t, fpAcceptor, 1)

	events := acceptor.eventsOf(fpDialer)
	if len(events) != 3 {
		t.Fatalf("acceptor events = %+v, want up, down, up", events)
	}
	if !events[0].up || events[1].up || !events[2].up {
		t.Fatalf("acceptor event order = %+v, want up, down, up", events)
	}
	if bytes.Equal(events[0].salt, events[2].salt) {
		t.Fatal("the replacing connection reused the old salt")
	}

	if err := acceptor.Send(fpDialer, link.Frame{Kind: 200, Payload: []byte("after-replace")}); err != nil {
		t.Fatalf("Send after replacement: %v", err)
	}
	select {
	case got := <-received:
		if string(got) != "after-replace" {
			t.Fatalf("new connection payload = %q", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the new connection did not receive the frame")
	}
}

// TestBothDialersReportRoleMismatch checks that two Brokers that both dial each
// other back off with role_mismatch and keep dialing with the same reason.
func TestBothDialersReportRoleMismatch(t *testing.T) {
	a := newNode(t, "a")
	b := newNode(t, "b")
	aDials := newDialRecorder()
	bDials := newDialRecorder()
	link.SetTestKnobs(a.Link, link.TestKnobs{OnDial: aDials.dial})
	link.SetTestKnobs(b.Link, link.TestKnobs{OnDial: bDials.dial})

	aAddr := listenAt(t, a)
	bAddr := listenAt(t, b)
	fpA := a.Peers.Fingerprint()
	fpB := b.Peers.Fingerprint()
	a.Peers.Add(fpB, pairing.RoleDialer, "b", bAddr)
	b.Peers.Add(fpA, pairing.RoleDialer, "a", aAddr)

	a.Start()
	b.Start()
	aDials.waitAtLeast(t, 1)
	bDials.waitAtLeast(t, 1)

	wantBackoff := func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailRoleMismatch
	}
	waitState(t, a.Link, fpB, "a to back off with role_mismatch", wantBackoff)
	waitState(t, b.Link, fpA, "b to back off with role_mismatch", wantBackoff)

	aBefore, bBefore := aDials.n(), bDials.n()
	aSt := waitState(t, a.Link, fpB, "a backoff before the redial", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.NextDial.After(a.Clock.Now())
	})
	bSt := waitState(t, b.Link, fpA, "b backoff before the redial", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.NextDial.After(b.Clock.Now())
	})
	a.Clock.Advance(aSt.NextDial.Sub(a.Clock.Now()))
	b.Clock.Advance(bSt.NextDial.Sub(b.Clock.Now()))
	aDials.waitAtLeast(t, aBefore+1)
	bDials.waitAtLeast(t, bBefore+1)
	waitState(t, a.Link, fpB, "a to back off again with role_mismatch", wantBackoff)
	waitState(t, b.Link, fpA, "b to back off again with role_mismatch", wantBackoff)
}

// TestProtocolVersionIncompatible checks that a version mismatch is rejected,
// recorded on both sides and logged with both versions.
func TestProtocolVersionIncompatible(t *testing.T) {
	var logs syncBuffer
	acceptor := newNode(t, "a", func(o *link.Options) {
		o.ProtocolVersion = linkpb.ProtocolVersion + 1
		o.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	})
	dialer := newNode(t, "b")
	addr := listenAt(t, acceptor)
	linktest.Introduce(dialer.Peers, acceptor.Peers, "b", "a", addr)
	startAcceptorThenDialer(acceptor, dialer)

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()

	waitState(t, dialer.Link, fpAcceptor, "dialer to back off with version_incompatible", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailVersionIncompatible
	})

	if got := acceptor.State(fpDialer).PeerVersion; got != linkpb.ProtocolVersion {
		t.Fatalf("acceptor recorded peer version %d, want %d", got, linkpb.ProtocolVersion)
	}
	if !logHasVersionMismatch(logs.String(), linkpb.ProtocolVersion+1, linkpb.ProtocolVersion) {
		t.Fatalf("acceptor log does not name both versions:\n%s", logs.String())
	}
}

// TestAcceptorDetectsSilentPeerByKeepalive checks that the accepting side
// closes a link whose peer stopped answering, using gRPC's real keepalive
// timers.
func TestAcceptorDetectsSilentPeerByKeepalive(t *testing.T) {
	// The server reads the keepalive settings when New creates it.
	acceptor := newNode(t, "a", func(o *link.Options) {
		o.Settings.(*linktest.FakeSettings).SetKeepalive(time.Second, 500*time.Millisecond)
	})
	dialer := newNode(t, "b")

	addr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, addr)
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpDialer := dialer.Peers.Fingerprint()
	proxy.Pause()

	acceptor.waitDown(t, fpDialer, 1)
	st := acceptor.State(fpDialer)
	if st.Phase != link.PhaseWaiting || st.LastFailure != link.FailConnectionLost {
		t.Fatalf("acceptor state after the silent peer = %+v, want waiting with connection_lost", st)
	}
}

// TestClosedLinkRejectsStartAndPairDial checks that a closed Link refuses to
// start any new work.
func TestClosedLinkRejectsStartAndPairDial(t *testing.T) {
	n := newNode(t, "closed")
	dials := newDialRecorder()
	link.SetTestKnobs(n.Link, link.TestKnobs{OnDial: dials.dial})
	n.Close()

	runCalled := false
	err := n.PairDial(context.Background(), "127.0.0.1:1", nil, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	if !errors.Is(err, link.ErrClosed) {
		t.Fatalf("PairDial on a closed link = %v, want ErrClosed", err)
	}
	if runCalled {
		t.Fatal("PairDial called run on a closed link")
	}

	n.Start()
	if got := dials.n(); got != 0 {
		t.Fatalf("a closed link dialed %d times after Start", got)
	}
	dials.assertNoDial(t, 100*time.Millisecond)

	if err := n.Listen("127.0.0.1:0"); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("Listen on a closed link = %v, want ErrClosed", err)
	}
}

// TestTopicStyleLockingDoesNotDeadlock checks that holding one mutex across
// Send while the callbacks take the same mutex does not deadlock under
// concurrent reconnects.
func TestTopicStyleLockingDoesNotDeadlock(t *testing.T) {
	acceptor := newNode(t, "a")
	dialer := newNode(t, "b")

	addr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, addr)
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()

	var lock sync.Mutex
	var upHits, downHits, stateHits atomic.Int64
	acceptor.Subscribe(
		func(link.Fingerprint, []byte) { lock.Lock(); upHits.Add(1); lock.Unlock() },
		func(link.Fingerprint) { lock.Lock(); downHits.Add(1); lock.Unlock() },
	)
	acceptor.HandleState(200, func(link.Fingerprint, link.Frame) {
		lock.Lock()
		stateHits.Add(1)
		lock.Unlock()
	})
	dialer.HandleState(200, func(link.Fingerprint, link.Frame) {})

	stop := make(chan struct{})
	var senders sync.WaitGroup
	for i := 0; i < 8; i++ {
		senders.Add(1)
		go func() {
			defer senders.Done()
			ticker := time.NewTicker(100 * time.Microsecond)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				default:
				}
				lock.Lock()
				_ = acceptor.Send(fpDialer, link.Frame{Kind: 200, Payload: []byte("to-dialer")})
				_ = dialer.Send(fpAcceptor, link.Frame{Kind: 200, Payload: []byte("to-acceptor")})
				lock.Unlock()
				select {
				case <-stop:
					return
				case <-ticker.C:
				}
			}
		}()
	}

	for i := 0; i < 3; i++ {
		upAcceptor := acceptor.upCount(fpDialer)
		upDialer := dialer.upCount(fpAcceptor)
		proxy.CloseConns()
		waitState(t, dialer.Link, fpAcceptor, "dialer to back off after a proxy break", func(st link.LinkState) bool {
			return st.Phase == link.PhaseBackoff && !st.NextDial.IsZero()
		})
		dialer.Clock.Advance(time.Second)
		dialer.waitUp(t, fpAcceptor, upDialer+1)
		acceptor.waitUp(t, fpDialer, upAcceptor+1)
	}

	acceptor.Peers.SetAccept(linktest.FakePairAccept(acceptor.Peers, "dialer"))
	for i := 0; i < 2; i++ {
		upAcceptor := acceptor.upCount(fpDialer)
		upDialer := dialer.upCount(fpAcceptor)
		dialer.Drop(fpAcceptor)
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		err := dialer.PairDial(ctx, proxy.Addr(), nil, linktest.FakePairRun(dialer.Peers, "acceptor"))
		cancel()
		if err != nil {
			t.Fatalf("PairDial rebuild: %v", err)
		}
		dialer.waitUp(t, fpAcceptor, upDialer+1)
		acceptor.waitUp(t, fpDialer, upAcceptor+1)
	}

	close(stop)
	done := make(chan struct{})
	go func() {
		senders.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatalf("send goroutines did not stop within %v", eventTimeout)
	}
}

// TestPairDialRunsInstalledConnAfterDropCancelsLoop checks that a connection
// installed before Drop cancels the dial loop still runs.
func TestPairDialRunsInstalledConnAfterDropCancelsLoop(t *testing.T) {
	dialer := newNode(t, "dialer")
	acceptor := newNode(t, "acceptor")
	addr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, addr)
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpAcceptor := acceptor.Peers.Fingerprint()
	acceptor.Peers.SetAccept(linktest.FakePairAccept(acceptor.Peers, "dialer"))

	loopHeld := make(chan struct{})
	releaseLoop := make(chan struct{})
	var heldOnce sync.Once
	link.SetTestKnobs(dialer.Link, link.TestKnobs{
		BeforeDialLoop: func() {
			heldOnce.Do(func() {
				close(loopHeld)
				<-releaseLoop
			})
		},
	})

	if err := dialer.PairDial(context.Background(), proxy.Addr(), nil, linktest.FakePairRun(dialer.Peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	select {
	case <-loopHeld:
	case <-time.After(eventTimeout):
		t.Fatal("the dial loop goroutine did not reach the test hook")
	}

	dialer.waitUp(t, fpAcceptor, 2)
	downBeforeDrop := dialer.downCount(fpAcceptor)

	dialer.Drop(fpAcceptor)
	close(releaseLoop)

	var failed bool
	if !waitWithin(eventTimeout, func() bool { return dialer.downCount(fpAcceptor) > downBeforeDrop }) {
		t.Errorf("Drop did not post onDown within %v: down count stayed at %d", eventTimeout, downBeforeDrop)
		failed = true
	}

	pairdialDone := make(chan error, 1)
	go func() {
		pairdialDone <- dialer.PairDial(context.Background(), proxy.Addr(), nil, linktest.FakePairRun(dialer.Peers, "acceptor"))
	}()
	select {
	case err := <-pairdialDone:
		if err != nil {
			t.Errorf("PairDial after Drop: %v", err)
			failed = true
		}
	case <-time.After(eventTimeout):
		t.Errorf("PairDial after Drop did not return within %v", eventTimeout)
		failed = true
	}

	closed := make(chan struct{})
	go func() {
		dialer.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(eventTimeout):
		t.Errorf("Close did not return within %v", eventTimeout)
		failed = true
	}
	if failed {
		t.FailNow()
	}
}

// TestREQBrokerPairing027_AcceptorNeverDialsWithCandidates checks that the
// accepting side never dials after a teardown even when its peer table holds a
// candidate address.
func TestREQBrokerPairing027_AcceptorNeverDialsWithCandidates(t *testing.T) {
	acceptor := newNode(t, "acceptor")
	dialer := newNode(t, "dialer")
	dials := newDialRecorder()
	link.SetTestKnobs(acceptor.Link, link.TestKnobs{OnDial: dials.dial})

	addr := listenAt(t, acceptor)
	proxy := linktest.NewProxy(t, addr)
	connectVia(t, dialer, acceptor, proxy.Addr())

	fpDialer := dialer.Peers.Fingerprint()
	if got := dials.n(); got != 0 {
		t.Fatalf("acceptor dialed %d times before the link broke", got)
	}

	// Register the dialer as RoleDialer because FakePeers offers candidates only
	// to such an entry, and only after the link is up: the established record
	// keeps its acceptor role.
	acceptor.Peers.Add(fpDialer, pairing.RoleDialer, "dialer", "127.0.0.1:1")

	proxy.CloseConns()
	acceptor.waitDown(t, fpDialer, 1)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		acceptor.Clock.Advance(2 * time.Minute)
		if dials.n() > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	if got := dials.n(); got != 0 {
		t.Fatalf("acceptor dialed %d times after the link broke", got)
	}
	if st := acceptor.State(fpDialer); st.Phase != link.PhaseWaiting || st.Role != pairing.RoleAcceptor || !st.NextDial.IsZero() {
		t.Fatalf("acceptor state after the teardown = %+v, want a waiting acceptor with no next dial", st)
	}
}

// lingerStubServerCreds performs the TLS handshake itself because the real
// dialer offers no ALPN protocol, which grpc's standard TLS credentials refuse.
type lingerStubServerCreds struct {
	id linktest.Identity
}

func (c lingerStubServerCreds) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	tc := tls.Server(raw, c.id.TLSConfig())
	if err := tc.Handshake(); err != nil {
		_ = tc.Close()
		return nil, nil, err
	}
	return tc, lingerStubAuthInfo{}, nil
}

func (lingerStubServerCreds) ClientHandshake(context.Context, string, net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("stub: server credentials cannot dial")
}

func (lingerStubServerCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls"}
}

func (c lingerStubServerCreds) Clone() credentials.TransportCredentials { return c }

func (lingerStubServerCreds) OverrideServerName(string) error { return nil }

type lingerStubAuthInfo struct{}

func (lingerStubAuthInfo) AuthType() string { return "stub" }

// lingerStubAcceptor answers the dialer's Hello with a newer protocol version
// and then pauses before reading, so a dialer that closes early loses the
// Reject.
type lingerStubAcceptor struct {
	linkpb.UnimplementedLinkServer

	version   uint32
	readDelay time.Duration
	frames    chan *linkpb.Frame
	ended     chan error
}

func (s *lingerStubAcceptor) Connect(stream grpc.BidiStreamingServer[linkpb.Frame, linkpb.Frame]) error {
	first, err := stream.Recv()
	if err != nil {
		s.ended <- fmt.Errorf("read the dialer's Hello: %w", err)
		return nil
	}
	if first.GetKind() != linkpb.KindHello {
		s.ended <- fmt.Errorf("first frame kind %d, want Hello", first.GetKind())
		return nil
	}
	hello := new(linkpb.Hello)
	if err := proto.Unmarshal(first.GetPayload(), hello); err != nil {
		s.ended <- fmt.Errorf("decode the dialer's Hello: %w", err)
		return nil
	}
	if got := hello.GetProtocolVersion(); got != linkpb.ProtocolVersion {
		s.ended <- fmt.Errorf("dialer version %d, want %d", got, linkpb.ProtocolVersion)
		return nil
	}

	payload, err := proto.Marshal(&linkpb.Hello{
		ProtocolVersion: s.version,
		Alias:           "stub",
		Nonce:           make([]byte, 32),
	})
	if err != nil {
		s.ended <- fmt.Errorf("encode the stub Hello: %w", err)
		return nil
	}
	if err := stream.Send(&linkpb.Frame{Kind: linkpb.KindHello, Payload: payload}); err != nil {
		s.ended <- fmt.Errorf("send the stub Hello: %w", err)
		return nil
	}

	time.Sleep(s.readDelay)

	for {
		f, err := stream.Recv()
		if err != nil {
			s.ended <- err
			return nil
		}
		s.frames <- f
	}
}

// TestDialerRejectReachesAcceptorBeforeClose checks that the dialer's Reject for
// a version mismatch is written to the stream before the dialer closes it.
func TestDialerRejectReachesAcceptorBeforeClose(t *testing.T) {
	id := linktest.NewIdentity(t)
	stub := &lingerStubAcceptor{
		version:   linkpb.ProtocolVersion + 1,
		readDelay: 250 * time.Millisecond,
		frames:    make(chan *linkpb.Frame, 4),
		ended:     make(chan error, 1),
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer(grpc.Creds(lingerStubServerCreds{id: id}))
	linkpb.RegisterLinkServer(srv, stub)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)

	dialer := newNode(t, "dialer")
	dialer.Peers.Add(id.Fingerprint, pairing.RoleDialer, "stub", ln.Addr().String())
	dialer.Start()

	select {
	case f := <-stub.frames:
		if f.GetKind() != linkpb.KindReject {
			t.Fatalf("the dialer sent frame kind %d after the Hello, want Reject", f.GetKind())
		}
		reject := new(linkpb.Reject)
		if err := proto.Unmarshal(f.GetPayload(), reject); err != nil {
			t.Fatalf("decode the dialer's Reject: %v", err)
		}
		if got := reject.GetReason(); got != linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE {
			t.Fatalf("reject reason = %v, want PROTOCOL_VERSION_INCOMPATIBLE", got)
		}
	case err := <-stub.ended:
		t.Fatalf("the accepting side never received the dialer's Reject: %v", err)
	case <-time.After(eventTimeout):
		t.Fatal("the accepting side never received the dialer's Reject")
	}

	waitState(t, dialer.Link, id.Fingerprint, "dialer to back off with version_incompatible", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailVersionIncompatible && st.PeerVersion == linkpb.ProtocolVersion+1
	})
	if got := dialer.upCount(id.Fingerprint); got != 0 {
		t.Fatalf("dialer reported the link up %d times, want never", got)
	}
}

// TestAuthenticatedLinkAcceptsLargeFrameAfterHello checks that the acceptor
// leaves the pre-authentication read budget before a 1 MiB frame arrives after
// its Hello.
func TestAuthenticatedLinkAcceptsLargeFrameAfterHello(t *testing.T) {
	helloSent := make(chan struct{})
	release := make(chan struct{})
	readPastBudget := make(chan struct{})
	var readOnce sync.Once

	acceptor := newNode(t, "acceptor")
	link.SetTestKnobs(acceptor.Link, link.TestKnobs{
		AfterHelloSent: func() {
			close(helloSent)
			<-release
		},
		OnUnauthenticatedRead: func(total int64) {
			if total > 64<<10 {
				readOnce.Do(func() { close(readPastBudget) })
			}
		},
	})
	dialer := newNode(t, "dialer")

	payload := bytes.Repeat([]byte("p"), 1<<20)
	received := make(chan []byte, 1)
	acceptor.HandleState(200, func(_ link.Fingerprint, f link.Frame) {
		received <- append([]byte(nil), f.Payload...)
	})

	addr := listenAt(t, acceptor)
	linktest.Introduce(dialer.Peers, acceptor.Peers, dialer.Settings.Alias(), acceptor.Settings.Alias(), addr)
	dialer.Start()
	acceptor.Start()
	fpAcceptor := acceptor.Peers.Fingerprint()

	dialer.waitUp(t, fpAcceptor, 1)
	select {
	case <-helloSent:
	case <-time.After(eventTimeout):
		t.Fatal("the acceptor never sent its Hello")
	}

	if err := dialer.Send(fpAcceptor, link.Frame{Kind: 200, Payload: payload}); err != nil {
		t.Fatalf("Send a 1 MiB frame after the Hello: %v", err)
	}

	// The observer runs after the budget check, so when it fires the outcome is
	// already decided.
	select {
	case <-readPastBudget:
	case <-time.After(eventTimeout):
		t.Fatal("the accepting side never read the frame past the pre-authentication budget")
	}
	close(release)

	select {
	case got := <-received:
		if !bytes.Equal(got, payload) {
			t.Fatalf("acceptor received %d bytes, want the 1 MiB payload", len(got))
		}
	case <-time.After(eventTimeout):
		t.Fatal("acceptor did not receive the 1 MiB state frame")
	}
	if st := acceptor.State(dialer.Peers.Fingerprint()); st.Phase != link.PhaseEstablished {
		t.Fatalf("acceptor link state = %+v, want established", st)
	}
}

// TestPairingHandshakeStaysWithinReadBudget checks that an ordinary pairing
// handshake stays below the 64 KiB pre-authentication read budget.
func TestPairingHandshakeStaysWithinReadBudget(t *testing.T) {
	var logs syncBuffer
	acceptor := newNode(t, "acceptor", func(o *link.Options) {
		o.Logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	})
	dialer := newNode(t, "dialer")
	addr := listenAt(t, acceptor)
	acceptor.Start()
	dialer.Start()

	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()
	acceptor.Peers.SetAccept(linktest.FakePairAccept(acceptor.Peers, "dialer"))

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, addr, nil, linktest.FakePairRun(dialer.Peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}

	dialer.waitUp(t, fpAcceptor, 1)
	acceptor.waitUp(t, fpDialer, 1)

	if strings.Contains(logs.String(), `"cause":"byte_budget"`) {
		t.Fatalf("a normal pairing handshake hit the pre-authentication read budget:\n%s", logs.String())
	}
}

// TestLinkVersionAcceptorNewer checks that a newer accepting side leaves the
// dialer backing off with version incompatible and records the version on the
// waiting side.
func TestLinkVersionAcceptorNewer(t *testing.T) {
	acceptor := newNode(t, "b", func(o *link.Options) { o.ProtocolVersion = linkpb.ProtocolVersion + 1 })
	dialer := newNode(t, "a")
	addr := listenAt(t, acceptor)
	linktest.Introduce(dialer.Peers, acceptor.Peers, "a", "b", addr)
	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()
	acceptor.Start()
	acceptor.Track(fpDialer)
	dialer.Start()

	waitState(t, dialer.Link, fpAcceptor, "dialer to back off with version_incompatible", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailVersionIncompatible
	})

	waitState(t, acceptor.Link, fpDialer, "acceptor to record the dialer's version", func(st link.LinkState) bool {
		return st.Phase == link.PhaseWaiting && st.LastFailure == link.FailVersionIncompatible && st.PeerVersion == linkpb.ProtocolVersion
	})
	if got := acceptor.upCount(fpDialer); got != 0 {
		t.Fatalf("acceptor reported the link up %d times, want never", got)
	}
	if got := dialer.upCount(fpAcceptor); got != 0 {
		t.Fatalf("dialer reported the link up %d times, want never", got)
	}
}

// TestLinkVersionDialerNewer checks that the accepting side rejects a newer
// dialer's Hello and waits with the dialer's recorded version while the dialer
// backs off as version incompatible and the link never comes up.
func TestLinkVersionDialerNewer(t *testing.T) {
	dialer := newNode(t, "b", func(o *link.Options) { o.ProtocolVersion = linkpb.ProtocolVersion + 1 })
	acceptor := newNode(t, "a")
	addr := listenAt(t, acceptor)
	linktest.Introduce(dialer.Peers, acceptor.Peers, "b", "a", addr)
	fpAcceptor := acceptor.Peers.Fingerprint()
	fpDialer := dialer.Peers.Fingerprint()
	acceptor.Start()
	acceptor.Track(fpDialer)
	dialer.Start()

	waitState(t, acceptor.Link, fpDialer, "acceptor to record the dialer's version", func(st link.LinkState) bool {
		return st.Phase == link.PhaseWaiting && st.LastFailure == link.FailVersionIncompatible && st.PeerVersion == linkpb.ProtocolVersion+1
	})
	waitState(t, dialer.Link, fpAcceptor, "dialer to back off after the reject", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailVersionIncompatible
	})
	if got := acceptor.upCount(fpDialer); got != 0 {
		t.Fatalf("acceptor reported the link up %d times, want never", got)
	}
	if got := dialer.upCount(fpAcceptor); got != 0 {
		t.Fatalf("dialer reported the link up %d times, want never", got)
	}
}

// stubServerCreds performs the TLS handshake itself because the real dialer
// offers no ALPN protocol, which grpc's standard TLS credentials refuse.
type stubServerCreds struct {
	id linktest.Identity
}

func (c stubServerCreds) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	tc := tls.Server(raw, c.id.TLSConfig())
	if err := tc.Handshake(); err != nil {
		_ = tc.Close()
		return nil, nil, err
	}
	return tc, stubAuthInfo{}, nil
}

func (stubServerCreds) ClientHandshake(context.Context, string, net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("stub: server credentials cannot dial")
}

func (stubServerCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls"}
}

func (c stubServerCreds) Clone() credentials.TransportCredentials { return c }

func (stubServerCreds) OverrideServerName(string) error { return nil }

type stubAuthInfo struct{}

func (stubAuthInfo) AuthType() string { return "stub" }

// stubAcceptor answers the dialer's Hello with a newer protocol version and
// records the frames the dialer sends after it.
type stubAcceptor struct {
	linkpb.UnimplementedLinkServer

	version uint32
	frames  chan *linkpb.Frame
	ended   chan error
}

func (s *stubAcceptor) Connect(stream grpc.BidiStreamingServer[linkpb.Frame, linkpb.Frame]) error {
	first, err := stream.Recv()
	if err != nil {
		s.ended <- fmt.Errorf("read the dialer's Hello: %w", err)
		return nil
	}
	if first.GetKind() != linkpb.KindHello {
		s.ended <- fmt.Errorf("first frame kind %d, want Hello", first.GetKind())
		return nil
	}
	hello := new(linkpb.Hello)
	if err := proto.Unmarshal(first.GetPayload(), hello); err != nil {
		s.ended <- fmt.Errorf("decode the dialer's Hello: %w", err)
		return nil
	}
	if got := hello.GetProtocolVersion(); got != linkpb.ProtocolVersion {
		s.ended <- fmt.Errorf("dialer version %d, want %d", got, linkpb.ProtocolVersion)
		return nil
	}

	payload, err := proto.Marshal(&linkpb.Hello{
		ProtocolVersion: s.version,
		Alias:           "stub",
		Nonce:           make([]byte, 32),
	})
	if err != nil {
		s.ended <- fmt.Errorf("encode the stub Hello: %w", err)
		return nil
	}
	if err := stream.Send(&linkpb.Frame{Kind: linkpb.KindHello, Payload: payload}); err != nil {
		s.ended <- fmt.Errorf("send the stub Hello: %w", err)
		return nil
	}

	for {
		f, err := stream.Recv()
		if err != nil {
			s.ended <- err
			return nil
		}
		s.frames <- f
	}
}

// TestDialerRejectsAcceptorHello checks that a dialer rejects a Hello with a
// newer version, sends Reject, ends the stream and never reports the link up.
func TestDialerRejectsAcceptorHello(t *testing.T) {
	id := linktest.NewIdentity(t)
	stub := &stubAcceptor{version: linkpb.ProtocolVersion + 1, frames: make(chan *linkpb.Frame, 4), ended: make(chan error, 1)}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer(grpc.Creds(stubServerCreds{id: id}))
	linkpb.RegisterLinkServer(srv, stub)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)

	dialer := newNode(t, "dialer")
	dialer.Peers.Add(id.Fingerprint, pairing.RoleDialer, "stub", ln.Addr().String())
	dialer.Start()

	waitState(t, dialer.Link, id.Fingerprint, "dialer to back off with version_incompatible after the newer Hello", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailVersionIncompatible && st.PeerVersion == linkpb.ProtocolVersion+1
	})

	select {
	case f := <-stub.frames:
		if f.GetKind() != linkpb.KindReject {
			t.Fatalf("the dialer sent frame kind %d after the Hello, want Reject", f.GetKind())
		}
		reject := new(linkpb.Reject)
		if err := proto.Unmarshal(f.GetPayload(), reject); err != nil {
			t.Fatalf("decode the dialer's Reject: %v", err)
		}
		if got := reject.GetReason(); got != linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE {
			t.Fatalf("reject reason = %v, want PROTOCOL_VERSION_INCOMPATIBLE", got)
		}
	case <-time.After(eventTimeout):
		select {
		case err := <-stub.ended:
			t.Fatalf("the dialer sent no Reject after the version mismatch (stream ended: %v)", err)
		default:
			t.Fatal("the dialer sent no Reject after the version mismatch")
		}
	}
	select {
	case f := <-stub.frames:
		t.Fatalf("the dialer sent an extra frame after the Reject: kind %d", f.GetKind())
	case err := <-stub.ended:
		t.Logf("the dialer ended the stream after the Reject: %v", err)
	case <-time.After(eventTimeout):
		t.Fatalf("the dialer did not end the stream within %v", eventTimeout)
	}
	if got := dialer.upCount(id.Fingerprint); got != 0 {
		t.Fatalf("dialer reported the link up %d times, want never", got)
	}
}

// TestLinkVersionRecoversAfterUpgrade checks that the dialer establishes the
// link once the accepting side runs the same version.
func TestLinkVersionRecoversAfterUpgrade(t *testing.T) {
	acceptor := newNode(t, "b", func(o *link.Options) { o.ProtocolVersion = linkpb.ProtocolVersion + 1 })
	dialer := newNode(t, "a")
	addr := listenAt(t, acceptor)
	linktest.Introduce(dialer.Peers, acceptor.Peers, "a", "b", addr)
	dialer.Start()
	acceptor.Start()

	fpAcceptor := acceptor.Peers.Fingerprint()
	waitState(t, dialer.Link, fpAcceptor, "dialer to back off with version_incompatible", func(st link.LinkState) bool {
		return st.Phase == link.PhaseBackoff && st.LastFailure == link.FailVersionIncompatible
	})

	acceptor.Close()
	upgraded := newNodeFrom(t, acceptor.Peers, acceptor.Settings, linktest.NewFakeClock(time.Unix(1_700_000_000, 0)))
	if err := upgraded.Listen(addr); err != nil {
		t.Fatalf("restarted Listen(%s): %v", addr, err)
	}
	upgraded.Start()
	dialer.Kick(fpAcceptor)

	dialer.waitUp(t, fpAcceptor, 1)
	st := dialer.State(fpAcceptor)
	if st.LastFailure != link.FailNone {
		t.Fatalf("last failure after the upgrade = %v, want none", st.LastFailure)
	}
	if st.PeerVersion != 0 {
		t.Fatalf("peer version after the upgrade = %d, want 0", st.PeerVersion)
	}
}
