package link

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
)

const relayedLinkRelay = "r1.example:17444"

// relayedLinkPair joins two Links that never listen on TCP through one fake
// relay, pairing them with PairDial.
type relayedLinkPair struct {
	dialer   *acceptTestLink
	acceptor *acceptTestLink

	fpDialer   Fingerprint
	fpAcceptor Fingerprint

	mu    sync.Mutex
	conns []net.Conn
}

func newRelayedLinkPair(t *testing.T) *relayedLinkPair {
	t.Helper()
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor := newAcceptTestLink(t, "a", relays)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	acceptor.Start()
	dialer.Start()

	p := &relayedLinkPair{
		dialer:     dialer,
		acceptor:   acceptor,
		fpDialer:   dialer.peers.Fingerprint(),
		fpAcceptor: acceptor.peers.Fingerprint(),
	}
	id := relayIDFor(t, relayedLinkRelay, p.fpAcceptor)
	relays.Register(relayedLinkRelay, id, func(c net.Conn) {
		p.mu.Lock()
		p.conns = append(p.conns, c)
		p.mu.Unlock()
		acceptor.AcceptRelayed(c)
	})

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	address := relayaddr.Format(relayedLinkRelay, id)
	if err := dialer.PairDial(ctx, address, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial through the relay: %v", err)
	}
	p.waitEstablished(t)
	return p
}

func (p *relayedLinkPair) waitEstablished(t *testing.T) {
	t.Helper()
	waitFor(t, func() bool {
		return p.dialer.State(p.fpAcceptor).Phase == PhaseEstablished &&
			p.acceptor.State(p.fpDialer).Phase == PhaseEstablished
	})
}

func (p *relayedLinkPair) requireVia(t *testing.T) {
	t.Helper()
	if got := p.dialer.State(p.fpAcceptor).Via; got != relayedLinkRelay {
		t.Fatalf("dialer Via = %q, want %q", got, relayedLinkRelay)
	}
	if got := p.acceptor.State(p.fpDialer).Via; got != relayedLinkRelay {
		t.Fatalf("acceptor Via = %q, want %q", got, relayedLinkRelay)
	}
}

func (p *relayedLinkPair) closeFirstConn() {
	p.mu.Lock()
	c := p.conns[0]
	p.mu.Unlock()
	_ = c.Close()
}

func (p *relayedLinkPair) connCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// TestRelayedLinkEstablishes checks that pairing through the relay establishes
// the link with Via the relay on both sides and no relay failure recorded.
func TestRelayedLinkEstablishes(t *testing.T) {
	p := newRelayedLinkPair(t)
	p.requireVia(t)

	if got := p.dialer.State(p.fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
		t.Fatalf("dialer LastRelayFailure = %+v, want none", got)
	}
}

// TestRelayedLinkReEstablishes checks that the dialer re-establishes a relayed
// link after it goes down, with only the clock advancing, and that the acceptor
// audits link_up and link_down.
func TestRelayedLinkReEstablishes(t *testing.T) {
	p := newRelayedLinkPair(t)
	if ev := p.acceptor.settings.WaitEvent(t, config.EventLinkUp); ev.Peer == nil || ev.Peer.Fingerprint != p.fpDialer {
		t.Fatalf("first link_up peer = %+v, want the dialer", ev.Peer)
	}

	p.closeFirstConn()
	if ev := p.acceptor.settings.WaitEvent(t, config.EventLinkDown); ev.Peer == nil || ev.Peer.Fingerprint != p.fpDialer {
		t.Fatalf("link_down peer = %+v, want the dialer", ev.Peer)
	}
	waitBackoff(t, p.dialer.Link, p.fpAcceptor, p.dialer.clock, time.Second)

	p.dialer.clock.Advance(time.Second)
	p.waitEstablished(t)
	p.requireVia(t)

	if got := p.dialer.State(p.fpAcceptor).LastRelayFailure; got != (RelayFailure{}) {
		t.Fatalf("LastRelayFailure after re-establishment = %+v, want none", got)
	}
	if got := p.connCount(); got < 2 {
		t.Fatalf("relay joined %d connections, want at least 2", got)
	}
	waitFor(t, func() bool { return eventCount(p.acceptor.settings, config.EventLinkUp) >= 2 })
}

func eventCount(s *linktest.FakeSettings, kind config.EventKind) int {
	n := 0
	for _, e := range s.Events() {
		if e.Event == kind {
			n++
		}
	}
	return n
}

// TestRelayedLinkFramesInOrder checks that frames sent each way arrive in order
// over the relayed link.
func TestRelayedLinkFramesInOrder(t *testing.T) {
	p := newRelayedLinkPair(t)

	const (
		toAcceptor FrameKind = 300
		toDialer   FrameKind = 301
	)
	acceptorGot := make(chan string, 3)
	dialerGot := make(chan string, 3)
	p.acceptor.HandleState(toAcceptor, func(_ Fingerprint, f Frame) {
		acceptorGot <- string(f.Payload)
	})
	p.dialer.HandleState(toDialer, func(_ Fingerprint, f Frame) {
		dialerGot <- string(f.Payload)
	})

	for i := 0; i < 3; i++ {
		if err := p.dialer.Send(p.fpAcceptor, Frame{Kind: toAcceptor, Payload: []byte(fmt.Sprintf("d%d", i))}); err != nil {
			t.Fatalf("dialer Send %d: %v", i, err)
		}
		if err := p.acceptor.Send(p.fpDialer, Frame{Kind: toDialer, Payload: []byte(fmt.Sprintf("a%d", i))}); err != nil {
			t.Fatalf("acceptor Send %d: %v", i, err)
		}
	}

	assertOrdered(t, acceptorGot, []string{"d0", "d1", "d2"})
	assertOrdered(t, dialerGot, []string{"a0", "a1", "a2"})
}

func assertOrdered(t *testing.T, got <-chan string, want []string) {
	t.Helper()
	for _, w := range want {
		select {
		case g := <-got:
			if g != w {
				t.Fatalf("received %q, want %q", g, w)
			}
		case <-time.After(eventTimeout):
			t.Fatalf("timed out waiting for %q", w)
		}
	}
}
