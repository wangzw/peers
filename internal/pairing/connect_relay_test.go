package pairing

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

const (
	relayTestHostport = "relay.example.net:17444"
	relayTestID       = "0123456789abcdefghjkmnpqrstvwxyz"
	relayTestAddress  = "relay://" + relayTestHostport + "/" + relayTestID
)

func (t *hsTransport) recordedAddress() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.address
}

type relayConnectResult struct {
	initP   *Pairing
	peer    Peer
	shown   string
	connect error
	accept  error
	tr      *hsTransport
}

func connectRelayWithAcceptor(t *testing.T, address string, setup func(initP *Pairing, accFP Fingerprint)) relayConnectResult {
	t.Helper()
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	tr := &hsTransport{}
	initP := hsNewPairing(t, initS, tr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if setup != nil {
		setup(initP, accP.identity.fingerprint())
	}

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	tr.raw = aConn
	tr.afterRun = func(ctx context.Context, raw PairConn) error { return hsSendHello(raw) }

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(&hsRecordingConn{PairConn: bConn}) }()

	peer, shown, connectErr := initP.Connect(context.Background(), address, "STATIC-KEY")
	return relayConnectResult{
		initP:   initP,
		peer:    peer,
		shown:   shown,
		connect: connectErr,
		accept:  awaitAccept(acceptErr),
		tr:      tr,
	}
}

// TestConnectRelayAddressPairsAndRecordsCanonicalAddress checks that a relay
// address, plain or shown, pairs with the canonical address and no card
// expectation.
func TestConnectRelayAddressPairsAndRecordsCanonicalAddress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		address string
		shown   string
	}{
		{"plain", relayTestAddress, ""},
		{"shown form with upper-case scheme, host and id", "RelayHost(RELAY://Relay.Example.NET:17444/0123456789ABCDEFGHJKMNPQRSTVWXYZ)", "RelayHost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ix := newCardIndexFake(map[string][]CardRef{
				relayTestAddress: {{Fingerprint: Fingerprint{0x7}, Alias: "publisher"}},
			})
			res := connectRelayWithAcceptor(t, tc.address, func(initP *Pairing, _ Fingerprint) {
				initP.SetCardIndex(ix)
			})
			if res.connect != nil {
				t.Fatalf("Connect = %v, want success", res.connect)
			}
			if res.accept != nil {
				t.Fatalf("Accept = %v, want success", res.accept)
			}
			if got := res.tr.recordedAddress(); got != relayTestAddress {
				t.Fatalf("PairDial address = %q, want %q", got, relayTestAddress)
			}
			if res.tr.dials != 1 {
				t.Fatalf("PairDial calls = %d, want 1", res.tr.dials)
			}
			if got := ix.queryList(); len(got) != 0 {
				t.Fatalf("CardsByAddress called for a relay address: %v", got)
			}
			assertExpect(t, res.tr, nil)
			if res.shown != tc.shown {
				t.Fatalf("shownHost = %q, want %q", res.shown, tc.shown)
			}
			if res.peer.LastConnected != relayTestAddress {
				t.Fatalf("last connected address = %q, want %q", res.peer.LastConnected, relayTestAddress)
			}
			candidates, last := res.initP.Candidates(res.peer.Fingerprint)
			if last != relayTestAddress {
				t.Fatalf("Candidates last = %q, want %q", last, relayTestAddress)
			}
			if !slices.Contains(candidates, relayTestAddress) {
				t.Fatalf("candidates %v do not hold %q", candidates, relayTestAddress)
			}
		})
	}
}

// TestConnectInvalidRelayAddressRejected checks that a malformed relay address
// is rejected before any dial.
func TestConnectInvalidRelayAddressRejected(t *testing.T) {
	t.Parallel()
	tr := &hsTransport{}
	p := hsNewPairing(t, newHSSettings(t), tr, newHSClock())

	invalid := []string{
		"relay://r.example:17444",
		"relay://r.example:17444/abc",
		"relay://r.example:17444/0123456789abcdefghjkmnpqrstvwxyi",
		"relay://r.example:17444/" + relayTestID + "/extra",
		"relay://r.example/" + relayTestID,
		"relay://bad host:17444/" + relayTestID,
		"relay://",
		"Name(relay://bad)",
	}
	for _, address := range invalid {
		if _, _, err := p.Connect(context.Background(), address, "K"); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("Connect(%q) error = %v, want ErrInvalidAddress", address, err)
		}
	}
	if tr.dials != 0 {
		t.Fatalf("PairDial was called %d times for invalid relay addresses", tr.dials)
	}
}

// TestConnectRelayEndpointMismatchReturnedUnchanged checks that a relay-carrying
// EndpointMismatchError passes through Connect unchanged and stores nothing.
func TestConnectRelayEndpointMismatchReturnedUnchanged(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	want := &EndpointMismatchError{Presented: Fingerprint{0x5a}, Relay: relayTestHostport}
	f.tr.pairErr = want

	err := f.connect(t, relayTestAddress)
	var mismatch *EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("Connect error = %v (%T), want *EndpointMismatchError", err, err)
	}
	if mismatch != want {
		t.Fatalf("Connect returned %v, want the transport's error unchanged", mismatch)
	}
	if mismatch.Presented != want.Presented || mismatch.Relay != want.Relay {
		t.Fatalf("mismatch Presented/Relay = %v/%q, want %v/%q", mismatch.Presented, mismatch.Relay, want.Presented, want.Relay)
	}
	if got := f.initP.Peers(); len(got) != 0 {
		t.Fatalf("peer table changed: %+v", got)
	}
}

type relayDialStandIn struct {
	reason string
}

func (e *relayDialStandIn) Error() string { return "relay client: " + e.reason }

// TestConnectDialFailureWrapsDialError checks that a failed dial returns
// ErrPeerUnreachable wrapping the dial error, for a relay and a direct address.
func TestConnectDialFailureWrapsDialError(t *testing.T) {
	t.Parallel()
	addresses := []struct {
		name    string
		address string
	}{
		{"relay", relayTestAddress},
		{"direct", "peer.example:17443"},
	}
	reasons := []string{"stopped relay", "missing API key", "limit refusal"}
	for _, addr := range addresses {
		for _, reason := range reasons {
			t.Run(addr.name+"/"+reason, func(t *testing.T) {
				t.Parallel()
				stand := &relayDialStandIn{reason: reason}
				tr := &hsTransport{dialErr: fmt.Errorf("%w: %w", ErrDialFailed, stand)}
				p := hsNewPairing(t, newHSSettings(t), tr, newHSClock())

				_, _, err := p.Connect(context.Background(), addr.address, "K")
				if !errors.Is(err, ErrPeerUnreachable) {
					t.Fatalf("error = %v, want ErrPeerUnreachable", err)
				}
				var got *relayDialStandIn
				if !errors.As(err, &got) || got != stand {
					t.Fatalf("error = %v, want the dial error reachable through errors.As", err)
				}
				if !strings.HasPrefix(err.Error(), ErrPeerUnreachable.Error()+": ") {
					t.Fatalf("error text = %q, want it to begin with %q", err.Error(), ErrPeerUnreachable.Error()+": ")
				}
				if tr.dials != 1 {
					t.Fatalf("PairDial calls = %d, want 1", tr.dials)
				}
				if got := p.Peers(); len(got) != 0 {
					t.Fatalf("peer table changed: %+v", got)
				}
			})
		}
	}
}

func connectWrongKeyAt(t *testing.T, address string) error {
	t.Helper()
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "RIGHT-KEY"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	aConn, bConn := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accP.identity.fingerprint(), accP.identity.publicKey())
	initTr.raw = aConn

	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(&hsRecordingConn{PairConn: bConn}) }()

	_, _, err := initP.Connect(context.Background(), address, "WRONG-KEY")
	_ = awaitAccept(acceptErr)
	return err
}

// TestConnectRelayPairRejectMatchesDirect checks that a key-invalid PairReject
// through a relay address is the same pairing error as through a direct one.
func TestConnectRelayPairRejectMatchesDirect(t *testing.T) {
	t.Parallel()
	direct := connectWrongKeyAt(t, "127.0.0.1:17443")
	relay := connectWrongKeyAt(t, relayTestAddress)

	var directErr, relayErr *PairingError
	if !errors.As(direct, &directErr) {
		t.Fatalf("direct Connect error = %v (%T), want *PairingError", direct, direct)
	}
	if !errors.As(relay, &relayErr) {
		t.Fatalf("relay Connect error = %v (%T), want *PairingError", relay, relay)
	}
	if directErr.Reason != ReasonKeyInvalid || relayErr.Reason != ReasonKeyInvalid {
		t.Fatalf("reasons = %v and %v, want %v", directErr.Reason, relayErr.Reason, ReasonKeyInvalid)
	}
	if directErr.Detail != relayErr.Detail {
		t.Fatalf("details = %q and %q, want the same", directErr.Detail, relayErr.Detail)
	}
	if direct.Error() != relay.Error() {
		t.Fatalf("texts = %q and %q, want the same", direct.Error(), relay.Error())
	}
}
