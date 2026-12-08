package link

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaylinktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const pairRelay = "r1.example:17444"

// newRelayPairingAcceptor returns a listening Link whose pairing handshake
// accepts the dialer, and the listener's address.
func newRelayPairingAcceptor(t *testing.T, alias string) (*acceptTestLink, string) {
	t.Helper()
	acceptor, addr := newListeningAcceptor(t, alias)
	acceptor.peers.SetAccept(linktest.FakePairAccept(acceptor.peers, "dialer"))
	return acceptor, addr
}

// TestPairDialThroughRelayPairs checks that a relay address whose id matches the
// endpoint pairs and establishes the link through the relay.
func TestPairDialThroughRelayPairs(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newRelayPairingAcceptor(t, "a")

	fpAcceptor := acceptor.peers.Fingerprint()
	id := relayIDFor(t, pairRelay, fpAcceptor)
	address := relayaddr.Format(pairRelay, id)
	registerProxy(t, relays, pairRelay, id, addr)

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if err := dialer.PairDial(ctx, address, nil, linktest.FakePairRun(dialer.peers, "acceptor")); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	waitEstablished(t, acceptor.Link, dialer.peers.Fingerprint())

	st := waitEstablished(t, dialer.Link, fpAcceptor)
	if st.Via != pairRelay {
		t.Fatalf("Via = %q, want %q", st.Via, pairRelay)
	}
	obs := dialer.peers.Observed(fpAcceptor)
	if len(obs.Connected) == 0 || obs.Connected[len(obs.Connected)-1] != address {
		t.Fatalf("ObserveConnected = %v, want the relay address last", obs.Connected)
	}
	if got := relays.UsableCount(pairRelay); got != 0 {
		t.Fatalf("Usable asked %d times, want 0", got)
	}
}

// TestPairDialThroughRelayExpectation checks that a matching id with an
// expectation the endpoint does not meet is a mismatch with the relay set.
func TestPairDialThroughRelayExpectation(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	acceptor, addr := newRelayPairingAcceptor(t, "a")

	fpAcceptor := acceptor.peers.Fingerprint()
	id := relayIDFor(t, pairRelay, fpAcceptor)
	address := relayaddr.Format(pairRelay, id)
	registerProxy(t, relays, pairRelay, id, addr)

	expect := []pairing.Fingerprint{linktest.NewFakePeers(t).Fingerprint()}
	runCalled := false
	err := dialer.PairDial(context.Background(), address, expect, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	var mismatch *pairing.EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("PairDial error = %v, want *pairing.EndpointMismatchError", err)
	}
	if mismatch.Presented != fpAcceptor || mismatch.Relay != pairRelay {
		t.Fatalf("mismatch = %+v, want presented %s and relay %q", mismatch, fpAcceptor, pairRelay)
	}
	if errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("mismatch error wrapped pairing.ErrDialFailed")
	}
	if runCalled {
		t.Fatal("PairDial called run after a mismatched endpoint")
	}
	if got := relays.UsableCount(pairRelay); got != 0 {
		t.Fatalf("Usable asked %d times, want 0", got)
	}
}

// TestPairDialThroughRelayWrongEndpoint checks REQ-relay-003: the relay joins
// the dial to another endpoint, which is a mismatch with the relay set and gets
// no client certificate.
func TestPairDialThroughRelayWrongEndpoint(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	fpTarget := linktest.NewFakePeers(t).Fingerprint()
	id := relayIDFor(t, pairRelay, fpTarget)
	address := relayaddr.Format(pairRelay, id)

	recorder := &relayTLSRecorder{id: linktest.NewIdentity(t)}
	relays.Register(pairRelay, id, func(c net.Conn) {
		recorder.serve(newBufferedWriteConn(c))
	})

	runCalled := false
	err := dialer.PairDial(context.Background(), address, nil, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	var mismatch *pairing.EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("PairDial error = %v, want *pairing.EndpointMismatchError", err)
	}
	if mismatch.Presented != recorder.id.Fingerprint || mismatch.Relay != pairRelay {
		t.Fatalf("mismatch = %+v, want the impostor and relay %q", mismatch, pairRelay)
	}
	if errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("mismatch error wrapped pairing.ErrDialFailed")
	}
	if runCalled {
		t.Fatal("PairDial called run after a mismatched endpoint")
	}
	waitFor(t, func() bool { return recorder.finished.Load() >= 1 })
	if got := recorder.clientCerts.Load(); got != 0 {
		t.Fatalf("impostor saw %d client certificates, want 0", got)
	}
}

// TestPairDialThroughRelayDialError checks that a relay client error is wrapped
// with pairing.ErrDialFailed but stays reachable through errors.As, and that the
// call does not retry.
func TestPairDialThroughRelayDialError(t *testing.T) {
	relays := relaylinktest.NewFakeRelays()
	dialer := newAcceptTestLink(t, "b", relays)
	fpTarget := linktest.NewFakePeers(t).Fingerprint()
	id := relayIDFor(t, pairRelay, fpTarget)
	address := relayaddr.Format(pairRelay, id)

	want := &relayclient.Error{Reason: relayclient.KeyRejected, Relay: pairRelay}
	relays.SetDialError(pairRelay, want)

	runCalled := false
	err := dialer.PairDial(context.Background(), address, nil, func(pairing.PairConn) error {
		runCalled = true
		return nil
	})
	if !errors.Is(err, pairing.ErrDialFailed) {
		t.Fatalf("PairDial error = %v, want pairing.ErrDialFailed", err)
	}
	var relayErr *relayclient.Error
	if !errors.As(err, &relayErr) || relayErr != want {
		t.Fatalf("PairDial error = %v, want the *relayclient.Error unchanged", err)
	}
	if runCalled {
		t.Fatal("PairDial called run after a relay dial error")
	}
	if got := relays.DialCount(pairRelay); got != 1 {
		t.Fatalf("relay dialed %d times, want 1", got)
	}
}

// TestPairDialRejectsUnreachableRelayAddress checks that an unconfigured relay
// client and an unparseable relay address fail without connecting, wrapped with
// pairing.ErrDialFailed.
func TestPairDialRejectsUnreachableRelayAddress(t *testing.T) {
	fpTarget := linktest.NewFakePeers(t).Fingerprint()
	valid := relayaddr.Format(pairRelay, relayIDFor(t, pairRelay, fpTarget))

	t.Run("no relay client", func(t *testing.T) {
		dialer := newAcceptTestLink(t, "b", nil)
		err := dialer.PairDial(context.Background(), valid, nil, func(pairing.PairConn) error {
			t.Error("run called without a relay client")
			return nil
		})
		if !errors.Is(err, pairing.ErrDialFailed) {
			t.Fatalf("PairDial error = %v, want pairing.ErrDialFailed", err)
		}
		if want := "no relay client is available to dial " + valid; !strings.Contains(err.Error(), want) {
			t.Fatalf("PairDial error = %q, want it to contain %q", err, want)
		}
	})

	t.Run("unparseable relay address", func(t *testing.T) {
		relays := relaylinktest.NewFakeRelays()
		dialer := newAcceptTestLink(t, "b", relays)
		err := dialer.PairDial(context.Background(), "relay://r1.example:17444/short", nil, func(pairing.PairConn) error {
			t.Error("run called for an unparseable relay address")
			return nil
		})
		if !errors.Is(err, pairing.ErrDialFailed) {
			t.Fatalf("PairDial error = %v, want pairing.ErrDialFailed", err)
		}
		if got := relays.TotalDials(); got != 0 {
			t.Fatalf("relay dialed %d times in total, want 0", got)
		}
	})
}
