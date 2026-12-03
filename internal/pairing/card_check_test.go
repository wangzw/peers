package pairing

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
)

// cardIndexFake answers CardsByAddress from a map keyed by the canonical
// address it expects and records every address it is asked about.
type cardIndexFake struct {
	mu      sync.Mutex
	byAddr  map[string][]CardRef
	queries []string
}

func newCardIndexFake(byAddr map[string][]CardRef) *cardIndexFake {
	return &cardIndexFake{byAddr: byAddr}
}

func (f *cardIndexFake) CardsByAddress(address string) []CardRef {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, address)
	return append([]CardRef(nil), f.byAddr[address]...)
}

func (f *cardIndexFake) queryList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.queries...)
}

// cardCheckFixture is an initiator whose dialed connection presents accFP with
// no acceptor on the other end, for assertions that finish before any frame is
// sent.
type cardCheckFixture struct {
	initP *Pairing
	conn  *hsConn
	rec   *hsRecordingConn
	tr    *hsTransport
	accFP Fingerprint
}

func newCardCheckFixture(t *testing.T) *cardCheckFixture {
	t.Helper()
	clk := newHSClock()
	s := newHSSettings(t)
	s.alias = "alpha"
	tr := &hsTransport{}
	initP := hsNewPairing(t, s, tr, clk)
	accFP, accPub := hsKey(t)
	aConn, _ := hsConnPairFor(initP.identity.fingerprint(), initP.identity.publicKey(), accFP, accPub)
	rec := &hsRecordingConn{PairConn: aConn}
	tr.raw = aConn
	tr.runConn = rec
	return &cardCheckFixture{initP: initP, conn: aConn, rec: rec, tr: tr, accFP: accFP}
}

func (f *cardCheckFixture) connect(t *testing.T, address string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testWaitBound)
	defer cancel()
	_, _, err := f.initP.Connect(ctx, address, "STATIC-KEY", "")
	return err
}

// connectWithAcceptor runs a full pairing at address, letting setup install the
// card index once the acceptor's fingerprint is known. The transport sends the
// handoff Hello after a successful run.
func connectWithAcceptor(t *testing.T, address string, setup func(initP *Pairing, accFP Fingerprint)) (*hsTransport, Peer, error, error) {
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

	peer, _, connectErr := initP.Connect(context.Background(), address, "STATIC-KEY", "")
	return tr, peer, connectErr, awaitAccept(acceptErr)
}

// assertExpect checks the fingerprints the transport was handed as the
// endpoint's expected identity.
func assertExpect(t *testing.T, tr *hsTransport, want []Fingerprint) {
	t.Helper()
	tr.mu.Lock()
	got := append([]Fingerprint(nil), tr.expect...)
	tr.mu.Unlock()
	if !slices.Equal(got, want) {
		t.Fatalf("transport expect = %v, want %v", got, want)
	}
}

// wantCardDetail builds the exact failure text independently of the
// implementation.
func wantCardDetail(address string, presented Fingerprint, cards []CardRef) string {
	named := make([]string, 0, len(cards))
	for _, c := range cards {
		named = append(named, fmt.Sprintf("%s (%s)", c.Alias, c.Fingerprint))
	}
	return fmt.Sprintf("the Broker at %s presented fingerprint %s, which matches no card this Broker holds for that address; cards held for it: %s; a card is reported by its publisher and stays valid until 7 days after its publisher last renewed it, so pairing with this address succeeds once this Broker holds the card of the Broker at that address or once these cards expire", address, presented, strings.Join(named, ", "))
}

// assertNoSendAndClosed checks that the initiator sent no frame, closed the
// connection and left the peer table and alias reservations unchanged.
func assertNoSendAndClosed(t *testing.T, f *cardCheckFixture) {
	t.Helper()
	if got := f.rec.sentKinds(); len(got) != 0 {
		t.Fatalf("initiator sent frames %v before the card check", got)
	}
	f.conn.mu.Lock()
	closed := f.conn.closed
	f.conn.mu.Unlock()
	if !closed {
		t.Fatal("the connection was not closed")
	}
	if got := f.initP.Peers(); len(got) != 0 {
		t.Fatalf("peer table changed: %+v", got)
	}
	f.initP.peers.mu.Lock()
	reserved := len(f.initP.peers.reserved)
	f.initP.peers.mu.Unlock()
	if reserved != 0 {
		t.Fatalf("%d aliases left reserved", reserved)
	}
}

// TestConnectRefusesCardMismatch checks the refusal for a host name and for
// globally routable IPv4 and IPv6 addresses, including an IPv4-mapped spelling
// that the card lists in IPv4 form.
func TestConnectRefusesCardMismatch(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		address    string
		query      string
		detailAddr string
	}{
		{"host name", "pair.example:443", "pair.example:443", "pair.example:443"},
		{"public host name", "pub.example:17443", "pub.example:17443", "pub.example:17443"},
		{"host name containing local", "local.example:17443", "local.example:17443", "local.example:17443"},
		{"host name containing home.arpa", "home.arpa.example:17443", "home.arpa.example:17443", "home.arpa.example:17443"},
		{"global IPv4", "203.0.113.9:443", "203.0.113.9:443", "203.0.113.9:443"},
		{"global IPv6", "[2001:db8::9]:443", "[2001:db8::9]:443", "[2001:db8::9]:443"},
		{"mapped IPv4", "[::ffff:203.0.113.5]:443", "203.0.113.5:443", "[::ffff:203.0.113.5]:443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newCardCheckFixture(t)
			card := CardRef{Fingerprint: Fingerprint{0x42}, Alias: "publisher"}
			ix := newCardIndexFake(map[string][]CardRef{tc.query: {card}})
			f.initP.SetCardIndex(ix)

			err := f.connect(t, tc.address)
			var pairErr *PairingError
			if !errors.As(err, &pairErr) {
				t.Fatalf("Connect error = %v (%T), want *PairingError", err, err)
			}
			if pairErr.Reason != ReasonCardMismatch {
				t.Fatalf("reason = %v, want ReasonCardMismatch", pairErr.Reason)
			}
			if !errors.Is(err, ErrPairingRejected) {
				t.Fatalf("error %v does not unwrap to ErrPairingRejected", err)
			}
			if pairErr.Presented != f.accFP {
				t.Fatalf("Presented = %s, want %s", pairErr.Presented, f.accFP)
			}
			if want := []CardRef{card}; !slices.Equal(pairErr.Cards, want) {
				t.Fatalf("Cards = %+v, want %+v", pairErr.Cards, want)
			}
			if want := wantCardDetail(tc.detailAddr, f.accFP, []CardRef{card}); pairErr.Detail != want {
				t.Fatalf("Detail = %q, want %q", pairErr.Detail, want)
			}
			if want := []string{tc.query}; !slices.Equal(ix.queryList(), want) {
				t.Fatalf("index queries = %v, want %v", ix.queryList(), want)
			}
			assertExpect(t, f.tr, []Fingerprint{card.Fingerprint})
			assertNoSendAndClosed(t, f)
		})
	}
}

// TestConnectCardMismatchNamesEveryHeldCard checks that a refusal names every
// card held for the address, in the order the index returned them.
func TestConnectCardMismatchNamesEveryHeldCard(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	cards := []CardRef{
		{Fingerprint: Fingerprint{0x11}, Alias: "first"},
		{Fingerprint: Fingerprint{0x22}, Alias: "second"},
	}
	ix := newCardIndexFake(map[string][]CardRef{"pair.example:443": cards})
	f.initP.SetCardIndex(ix)

	err := f.connect(t, "pair.example:443")
	var pairErr *PairingError
	if !errors.As(err, &pairErr) {
		t.Fatalf("Connect error = %v (%T), want *PairingError", err, err)
	}
	if pairErr.Reason != ReasonCardMismatch {
		t.Fatalf("reason = %v, want ReasonCardMismatch", pairErr.Reason)
	}
	if !slices.Equal(pairErr.Cards, cards) {
		t.Fatalf("Cards = %+v, want %+v", pairErr.Cards, cards)
	}
	if want := wantCardDetail("pair.example:443", f.accFP, cards); pairErr.Detail != want {
		t.Fatalf("Detail = %q, want %q", pairErr.Detail, want)
	}
	assertExpect(t, f.tr, []Fingerprint{cards[0].Fingerprint, cards[1].Fingerprint})
	assertNoSendAndClosed(t, f)
}

// TestConnectCardMismatchWithLocalAlias checks that a provided local alias does
// not change the refusal or reserve an alias.
func TestConnectCardMismatchWithLocalAlias(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	card := CardRef{Fingerprint: Fingerprint{0x33}, Alias: "publisher"}
	f.initP.SetCardIndex(newCardIndexFake(map[string][]CardRef{"pair.example:443": {card}}))

	ctx, cancel := context.WithTimeout(t.Context(), testWaitBound)
	defer cancel()
	_, _, err := f.initP.Connect(ctx, "pair.example:443", "STATIC-KEY", "lab-b")
	var pairErr *PairingError
	if !errors.As(err, &pairErr) || pairErr.Reason != ReasonCardMismatch {
		t.Fatalf("Connect error = %v, want a card-mismatch PairingError", err)
	}
	assertExpect(t, f.tr, []Fingerprint{card.Fingerprint})
	assertNoSendAndClosed(t, f)
}

// TestConnectRejectsNonCanonicalNumericHost checks that numeric IPv4 spellings
// netip does not accept as addresses are refused before any dial, rather than
// reaching a resolver as a domain name.
func TestConnectRejectsNonCanonicalNumericHost(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		host string
	}{
		{"leading zero", "203.0.113.05"},
		{"leading zero in high octet", "0313.0.113.5"},
		{"single integer", "3405803781"},
		{"hex integer", "0xcb007105"},
		{"out-of-range octet", "203.0.29445"},
		{"bare 0x segment", "203.0x.113.5"},
		{"bare 0X segment", "0X.0.0.1"},
	}
	card := CardRef{Fingerprint: Fingerprint{0x44}, Alias: "publisher"}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newCardCheckFixture(t)
			byAddr := make(map[string][]CardRef, len(cases))
			for _, c := range cases {
				byAddr[CanonicalAddress(c.host+":443")] = []CardRef{card}
			}
			f.initP.SetCardIndex(newCardIndexFake(byAddr))

			err := f.connect(t, tc.host+":443")
			if !errors.Is(err, ErrInvalidAddress) {
				t.Fatalf("Connect = %v, want ErrInvalidAddress", err)
			}
			if got := f.tr.dials; got != 0 {
				t.Fatalf("PairDial called %d times, want 0", got)
			}
		})
	}
}

// TestNonCanonicalNumericHost distinguishes inet_aton numeric spellings from
// host names that merely contain digits or hexadecimal letters.
func TestNonCanonicalNumericHost(t *testing.T) {
	t.Parallel()
	cases := []struct {
		host string
		want bool
	}{
		{"203.0.113.05", true},
		{"0313.0.113.5", true},
		{"3405803781", true},
		{"0xcb007105", true},
		{"203.0.29445", true},
		{"1.2", true},
		{"203.0.113.5", false},
		{"dead.beef", false},
		{"cafe.1234", false},
		{"host1.example", false},
		{"1e5.example", false},
		{"0xg.example", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := nonCanonicalNumericHost(tc.host); got != tc.want {
			t.Errorf("nonCanonicalNumericHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}

// TestConnectCardCheckUsesDialAddress checks that the lookup and the failure
// text use the dialed address: the part inside hostname(...) and its spelling
// before canonicalisation.
func TestConnectCardCheckUsesDialAddress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		address    string
		query      string
		detailAddr string
	}{
		{"hostname form", "shownhost(pub.example:443)", "pub.example:443", "pub.example:443"},
		{"hostname form trailing dot", "shownhost(pub.example.:443)", "pub.example:443", "pub.example.:443"},
		{"plain trailing dot", "pub.example.:443", "pub.example:443", "pub.example.:443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newCardCheckFixture(t)
			card := CardRef{Fingerprint: Fingerprint{0x43}, Alias: "publisher"}
			ix := newCardIndexFake(map[string][]CardRef{tc.query: {card}})
			f.initP.SetCardIndex(ix)

			err := f.connect(t, tc.address)
			var pairErr *PairingError
			if !errors.As(err, &pairErr) || pairErr.Reason != ReasonCardMismatch {
				t.Fatalf("Connect error = %v, want a card-mismatch PairingError", err)
			}
			if want := wantCardDetail(tc.detailAddr, f.accFP, []CardRef{card}); pairErr.Detail != want {
				t.Fatalf("Detail = %q, want %q", pairErr.Detail, want)
			}
			if want := []string{tc.query}; !slices.Equal(ix.queryList(), want) {
				t.Fatalf("index queries = %v, want %v", ix.queryList(), want)
			}
			assertExpect(t, f.tr, []Fingerprint{card.Fingerprint})
			assertNoSendAndClosed(t, f)
		})
	}
}

// TestConnectCompletesWhenEndpointIsAHeldCard checks that a fingerprint
// matching any held card passes, with more than one card held.
func TestConnectCompletesWhenEndpointIsAHeldCard(t *testing.T) {
	t.Parallel()
	var accFP Fingerprint
	tr, peer, connectErr, acceptErr := connectWithAcceptor(t, "pair.example:443", func(initP *Pairing, fp Fingerprint) {
		accFP = fp
		initP.SetCardIndex(newCardIndexFake(map[string][]CardRef{
			"pair.example:443": {
				{Fingerprint: Fingerprint{0x01}, Alias: "other"},
				{Fingerprint: accFP, Alias: "owner"},
			},
		}))
	})
	if connectErr != nil {
		t.Fatalf("Connect = %v, want success", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept = %v, want success", acceptErr)
	}
	if peer.Role != RoleDialer {
		t.Fatalf("peer role = %v, want dialer", peer.Role)
	}
	assertExpect(t, tr, []Fingerprint{{0x01}, accFP})
}

// TestConnectCompletesWithoutHeldCard checks that an empty lookup at a checked
// address imposes no expectation.
func TestConnectCompletesWithoutHeldCard(t *testing.T) {
	t.Parallel()
	ix := newCardIndexFake(nil)
	tr, peer, connectErr, acceptErr := connectWithAcceptor(t, "pair.example:443", func(initP *Pairing, _ Fingerprint) {
		initP.SetCardIndex(ix)
	})
	if connectErr != nil {
		t.Fatalf("Connect = %v, want success", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept = %v, want success", acceptErr)
	}
	if peer.Role != RoleDialer {
		t.Fatalf("peer role = %v, want dialer", peer.Role)
	}
	if want := []string{"pair.example:443"}; !slices.Equal(ix.queryList(), want) {
		t.Fatalf("index queries = %v, want %v", ix.queryList(), want)
	}
	assertExpect(t, tr, nil)
}

// TestConnectSkipsCardCheckForLocalAddresses checks that every address kind the
// rule excludes pairs normally without consulting the index, even when a held
// card for it names another fingerprint.
func TestConnectSkipsCardCheckForLocalAddresses(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		address string
		query   string
	}{
		{"private 10/8", "10.1.2.3:443", "10.1.2.3:443"},
		{"private 172.16/12", "172.16.5.4:443", "172.16.5.4:443"},
		{"private 192.168/16", "192.168.1.10:443", "192.168.1.10:443"},
		{"link-local IPv4", "169.254.1.1:443", "169.254.1.1:443"},
		{"link-local IPv6", "[fe80::1]:443", "[fe80::1]:443"},
		{"loopback IPv4", "127.0.0.1:443", "127.0.0.1:443"},
		{"loopback IPv6", "[::1]:443", "[::1]:443"},
		{"unique-local", "[fd12:3456::1]:443", "[fd12:3456::1]:443"},
		{"shared address space", "100.64.0.1:443", "100.64.0.1:443"},
		{"mapped private", "[::ffff:10.0.0.1]:443", "10.0.0.1:443"},
		{"localhost", "localhost:17443", "localhost:17443"},
		{"localhost with case and trailing dot", "LocalHost.:17443", "localhost:17443"},
		{"under localhost", "dev.localhost:17443", "dev.localhost:17443"},
		{"single-label host name", "hostb:17443", "hostb:17443"},
		{"under local", "printer.local:17443", "printer.local:17443"},
		{"under home.arpa", "nas.home.arpa:17443", "nas.home.arpa:17443"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ix := newCardIndexFake(map[string][]CardRef{
				tc.query: {{Fingerprint: Fingerprint{0x7}, Alias: "publisher"}},
			})
			tr, peer, connectErr, acceptErr := connectWithAcceptor(t, tc.address, func(initP *Pairing, _ Fingerprint) {
				initP.SetCardIndex(ix)
			})
			if connectErr != nil {
				t.Fatalf("Connect = %v, want success for an unchecked address", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept = %v, want success", acceptErr)
			}
			if peer.Role != RoleDialer {
				t.Fatalf("peer role = %v, want dialer", peer.Role)
			}
			if got := ix.queryList(); len(got) != 0 {
				t.Fatalf("index consulted for an unchecked address: %v", got)
			}
			assertExpect(t, tr, nil)
		})
	}
}

// TestConnectWithoutCardIndexChecksNothing checks that a never-set index and a
// nil index both leave the pairing unchanged at a checked address.
func TestConnectWithoutCardIndexChecksNothing(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(*Pairing, Fingerprint)
	}{
		{"never set", nil},
		{"nil index", func(initP *Pairing, _ Fingerprint) { initP.SetCardIndex(nil) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tr, peer, connectErr, acceptErr := connectWithAcceptor(t, "pair.example:443", tc.setup)
			if connectErr != nil {
				t.Fatalf("Connect = %v, want success", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept = %v, want success", acceptErr)
			}
			if peer.Role != RoleDialer {
				t.Fatalf("peer role = %v, want dialer", peer.Role)
			}
			assertExpect(t, tr, nil)
		})
	}
}

// TestConnectReturnsRelayEndpointMismatchUnchanged checks that a transport's
// relay-carrying EndpointMismatchError passes through Connect unchanged.
func TestConnectReturnsRelayEndpointMismatchUnchanged(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	want := &EndpointMismatchError{Presented: Fingerprint{0x5a}, Relay: "relay.example.net:17444"}
	f.tr.pairErr = want

	err := f.connect(t, "pair.example:443")
	var mismatch *EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("Connect error = %v (%T), want *EndpointMismatchError", err, err)
	}
	if mismatch != want {
		t.Fatalf("Connect returned %v, want the transport's error unchanged", mismatch)
	}
	var pairErr *PairingError
	if errors.As(err, &pairErr) {
		t.Fatalf("Connect error wraps *PairingError: %v", err)
	}
	if errors.Is(err, ErrDialFailed) {
		t.Fatalf("%v matches ErrDialFailed", err)
	}
	assertExpect(t, f.tr, nil)
}

// TestConnectWrapsUnexpectedDirectMismatch checks that a direct mismatch with
// no expectation is a transport contract violation reported as ErrProtocol.
func TestConnectWrapsUnexpectedDirectMismatch(t *testing.T) {
	t.Parallel()
	f := newCardCheckFixture(t)
	f.tr.pairErr = &EndpointMismatchError{Presented: Fingerprint{0x6b}}

	err := f.connect(t, "pair.example:443")
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("Connect error = %v, want ErrProtocol", err)
	}
	var pairErr *PairingError
	if errors.As(err, &pairErr) {
		t.Fatalf("Connect error wraps *PairingError: %v", err)
	}
	assertExpect(t, f.tr, nil)
}
