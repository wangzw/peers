package pairing

import (
	"fmt"
	"slices"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// testRelayID is a rendezvous id accepted by relayaddr: 32 characters of its
// lowercase alphabet.
const testRelayID = "0123456789abcdefghjkmnpqrstvwxyz"

func direct(addr string) config.AdvertisedAddr {
	return config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: addr}
}

func relay(host, id string) config.AdvertisedAddr {
	return config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relayaddr.Format(host, id)}
}

// TestValidDialPortBounds checks the accepted port range and digit rules: 1 to
// 65535, leading zeros accepted, signs and the empty string rejected.
func TestValidDialPortBounds(t *testing.T) {
	t.Parallel()
	cases := []struct {
		port string
		want bool
	}{
		{"1", true},
		{"65535", true},
		{"65536", false},
		{"0", false},
		{"080", true},
		{"+1", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := validDialPort(tc.port); got != tc.want {
			t.Errorf("validDialPort(%q) = %v, want %v", tc.port, got, tc.want)
		}
	}
}

// TestCandidateMergeOrderAndDedup checks the merge order acceptor, card,
// pairing and that a duplicate keeps its first source; relay items follow the
// direct ones.
func TestCandidateMergeOrderAndDedup(t *testing.T) {
	t.Parallel()
	r1 := relay("r1.example:17444", testRelayID)
	e := &peerEntry{
		role: RoleDialer,
		acceptor: []config.AdvertisedAddr{
			direct("a1:1"), r1, direct("a2:2"),
		},
		card: []config.AdvertisedAddr{
			direct("a2:2"), direct("a3:3"),
		},
		pairingAddr: "a4:4",
	}
	got := mergeCandidateList(e)
	want := []Candidate{
		{Source: SourceAcceptor, Addr: "a1:1"},
		{Source: SourceAcceptor, Addr: "a2:2"},
		{Source: SourceCard, Addr: "a3:3"},
		{Source: SourcePairing, Addr: "a4:4"},
		{Source: SourceAcceptor, Addr: r1.Addr},
	}
	if len(got) != len(want) {
		t.Fatalf("merged candidates = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("candidate %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	addrs, last := mergeCandidates(e)
	if last != "" {
		t.Errorf("last connected = %q, want empty", last)
	}
	if len(addrs) != 5 || addrs[0] != "a1:1" || addrs[3] != "a4:4" || addrs[4] != r1.Addr {
		t.Errorf("addresses = %v", addrs)
	}
}

// TestCandidateRelayOrderAndDedup checks that relay items follow every direct
// item in source order and that a relay repeated across sources keeps its first
// source, in both the peer view and the Pairing query.
func TestCandidateRelayOrderAndDedup(t *testing.T) {
	t.Parallel()
	rAcceptor := relay("r1.example:17444", testRelayID)
	rShared := relay("r2.example:17444", testRelayID)
	rCard := relay("r3.example:17444", testRelayID)
	rPairing := relay("r4.example:17444", testRelayID)

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	e := peerTestEntry(fp, pub, "hostB", RoleDialer)
	e.acceptor = []config.AdvertisedAddr{direct("a1:1"), rAcceptor, rShared}
	e.card = []config.AdvertisedAddr{direct("c1:2"), rShared, rCard}
	e.pairingAddr = rPairing.Addr
	table.mu.Lock()
	table.peers[fp] = &e
	table.mu.Unlock()

	want := []Candidate{
		{Source: SourceAcceptor, Addr: "a1:1"},
		{Source: SourceCard, Addr: "c1:2"},
		{Source: SourceAcceptor, Addr: rAcceptor.Addr},
		{Source: SourceAcceptor, Addr: rShared.Addr},
		{Source: SourceCard, Addr: rCard.Addr},
		{Source: SourcePairing, Addr: rPairing.Addr},
	}
	if peer := e.toPeer(); !slices.Equal(peer.Candidates, want) {
		t.Fatalf("Peer.Candidates = %v, want %v", peer.Candidates, want)
	}
	wantAddrs := make([]string, len(want))
	for i := range want {
		wantAddrs[i] = want[i].Addr
	}
	p := &Pairing{peers: table}
	addrs, last := p.Candidates(fp)
	if !slices.Equal(addrs, wantAddrs) {
		t.Fatalf("Candidates = %v, want %v", addrs, wantAddrs)
	}
	if last != "" {
		t.Errorf("last connected = %q, want empty", last)
	}
}

// TestCandidateDirectAndRelayItemsTogether checks that a list within the direct
// and relay caps yields all its direct items and then all its relay items.
func TestCandidateDirectAndRelayItemsTogether(t *testing.T) {
	t.Parallel()
	e := &peerEntry{role: RoleDialer}
	e.acceptor = append(e.acceptor, directItems(8, "d")...)
	for i := 0; i < 4; i++ {
		e.acceptor = append(e.acceptor, relay(fmt.Sprintf("r%d.example:17444", i), testRelayID))
	}
	got := mergeCandidateList(e)
	if len(got) != 12 {
		t.Fatalf("candidates = %d, want 12", len(got))
	}
	for i := 0; i < 8; i++ {
		if want := (Candidate{Source: SourceAcceptor, Addr: fmt.Sprintf("d%d:1", i)}); got[i] != want {
			t.Errorf("candidate %d = %+v, want %+v", i, got[i], want)
		}
	}
	for i := 8; i < 12; i++ {
		want := Candidate{Source: SourceAcceptor, Addr: relay(fmt.Sprintf("r%d.example:17444", i-8), testRelayID).Addr}
		if got[i] != want {
			t.Errorf("candidate %d = %+v, want %+v", i, got[i], want)
		}
	}
}

// TestCandidateRelayLastConnected checks that a relay last connected address is
// returned when no candidate source is populated.
func TestCandidateRelayLastConnected(t *testing.T) {
	t.Parallel()
	last := relay("r9.example:17444", testRelayID).Addr
	e := &peerEntry{role: RoleDialer, lastConnected: last}
	if addrs, gotLast := mergeCandidates(e); addrs != nil || gotLast != last {
		t.Fatalf("mergeCandidates = (%v, %q), want (nil, %q)", addrs, gotLast, last)
	}

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostB", RoleDialer)
	entry.lastConnected = last
	mustPut(t, table, entry)
	p := &Pairing{peers: table}
	addrs, gotLast := p.Candidates(fp)
	if addrs != nil || gotLast != last {
		t.Fatalf("Candidates = (%v, %q), want (nil, %q)", addrs, gotLast, last)
	}
}

// TestRePairAddressStaysCardSourced covers a re-pair to an address the card
// already advertises: the table keeps the card source, drops the pairing
// source, and LastConnected still names the address.
func TestRePairAddressStaysCardSourced(t *testing.T) {
	t.Parallel()
	const addr = "10.0.0.1:17443"
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	first := peerTestEntry(fp, pub, "hostB", RoleDialer)
	first.acceptor = []config.AdvertisedAddr{direct("10.0.0.2:17443")}
	first.card = []config.AdvertisedAddr{direct(addr)}
	first.pairingAddr = addr
	if mustPut(t, table, first) {
		t.Fatal("the first pairing replaced an entry")
	}

	rePair := peerTestEntry(fp, pub, "hostB", RoleDialer)
	rePair.acceptor = []config.AdvertisedAddr{direct("10.0.0.9:17443")}
	rePair.pairingAddr = addr
	if !mustPut(t, table, rePair) {
		t.Fatal("the re-pairing did not replace the entry")
	}

	entry, ok := table.get(fp)
	if !ok {
		t.Fatal("the re-paired entry is missing from the table")
	}
	peer := entry.toPeer()
	want := []Candidate{
		{Source: SourceAcceptor, Addr: "10.0.0.9:17443"},
		{Source: SourceCard, Addr: addr},
	}
	if len(peer.Candidates) != len(want) {
		t.Fatalf("candidates = %v, want %v", peer.Candidates, want)
	}
	for i := range want {
		if peer.Candidates[i] != want[i] {
			t.Fatalf("candidate %d = %+v, want %+v", i, peer.Candidates[i], want[i])
		}
	}
	if peer.LastConnected != addr {
		t.Errorf("last connected = %q, want %q", peer.LastConnected, addr)
	}
}

// TestCandidatesSkipUnknownKinds checks that address kinds this version does
// not know are left out.
func TestCandidatesSkipUnknownKinds(t *testing.T) {
	t.Parallel()
	e := &peerEntry{
		role: RoleDialer,
		acceptor: []config.AdvertisedAddr{
			{Kind: "future", Addr: "future:1"},
			direct("direct:1"),
		},
		card: []config.AdvertisedAddr{{Kind: "future", Addr: "future:2"}},
	}
	got := mergeCandidateList(e)
	if len(got) != 1 || got[0].Addr != "direct:1" {
		t.Fatalf("candidates = %v, want only the direct address", got)
	}
}

// TestCandidatesSkipInvalidRelay checks that a relay-kind item relayaddr does
// not parse is not a candidate.
func TestCandidatesSkipInvalidRelay(t *testing.T) {
	t.Parallel()
	e := &peerEntry{
		role: RoleDialer,
		acceptor: []config.AdvertisedAddr{
			{Kind: config.AdvertisedKindRelay, Addr: "relay://not-a-relay-address"},
			direct("direct:1"),
		},
	}
	got := mergeCandidateList(e)
	if len(got) != 1 || got[0].Addr != "direct:1" {
		t.Fatalf("candidates = %v, want only the direct address", got)
	}
}

// TestCandidatesForAcceptorAreEmpty checks that an acceptor peer has no
// candidates and no last connected address.
func TestCandidatesForAcceptorAreEmpty(t *testing.T) {
	t.Parallel()
	e := &peerEntry{
		role:          RoleAcceptor,
		acceptor:      []config.AdvertisedAddr{direct("a:1")},
		pairingAddr:   "b:2",
		lastConnected: "b:2",
	}
	if got := mergeCandidateList(e); got != nil {
		t.Fatalf("acceptor candidates = %v, want none", got)
	}
	if addrs, last := mergeCandidates(e); addrs != nil || last != "" {
		t.Fatalf("acceptor candidates = %v, %q", addrs, last)
	}
}

// TestREQBrokerPairing034_ObserveAcceptorAddressesReplacesSource checks that
// observing the acceptor addresses replaces only that source, leaving the card
// source.
func TestREQBrokerPairing034_ObserveAcceptorAddressesReplacesSource(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.acceptor = []config.AdvertisedAddr{direct("old:1")}
	entry.card = []config.AdvertisedAddr{direct("card:2")}
	mustPut(t, table, entry)

	p := &Pairing{peers: table}
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{direct("new:3")})
	got, _ := table.get(fp)
	if len(got.acceptor) != 1 || got.acceptor[0].Addr != "new:3" {
		t.Fatalf("acceptor source = %v, want [new:3]", got.acceptor)
	}
	if len(got.card) != 1 || got.card[0].Addr != "card:2" {
		t.Fatalf("card source changed: %v", got.card)
	}
	addrs, _ := p.Candidates(fp)
	if len(addrs) != 2 || addrs[0] != "new:3" || addrs[1] != "card:2" {
		t.Fatalf("Candidates = %v, want [new:3 card:2]", addrs)
	}
}

// TestREQBrokerPairing034_CandidatesUseUpdatedSource checks that Candidates
// reads the latest observed acceptor list.
func TestREQBrokerPairing034_CandidatesUseUpdatedSource(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	p := &Pairing{peers: table}
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{direct("one:1")})
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{direct("two:2")})
	addrs, _ := p.Candidates(fp)
	if len(addrs) != 1 || addrs[0] != "two:2" {
		t.Fatalf("Candidates = %v, want only the latest source", addrs)
	}
}

// TestUpdateCardAddressesOnlyForDialerPeers checks that card addresses are
// stored for a dialer peer and ignored for an acceptor peer.
func TestUpdateCardAddressesOnlyForDialerPeers(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fpDialer, pubDialer := peerTestKey(t)
	fpAcceptor, pubAcceptor := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpDialer, pubDialer, "dialer", RoleDialer))
	mustPut(t, table, peerTestEntry(fpAcceptor, pubAcceptor, "acceptor", RoleAcceptor))

	p := &Pairing{peers: table}
	p.UpdateCardAddresses(fpDialer, []config.AdvertisedAddr{direct("card:1")})
	p.UpdateCardAddresses(fpAcceptor, []config.AdvertisedAddr{direct("nope:1")})

	dialer, _ := table.get(fpDialer)
	if len(dialer.card) != 1 || dialer.card[0].Addr != "card:1" {
		t.Fatalf("dialer card = %v", dialer.card)
	}
	acceptor, _ := table.get(fpAcceptor)
	if len(acceptor.card) != 0 {
		t.Fatalf("acceptor card = %v, want none", acceptor.card)
	}
}

// TestObserveConnectedOnlyForDialerPeers checks that the last connected address
// is recorded only for a dialer peer.
func TestObserveConnectedOnlyForDialerPeers(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fpDialer, pubDialer := peerTestKey(t)
	fpAcceptor, pubAcceptor := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpDialer, pubDialer, "dialer", RoleDialer))
	mustPut(t, table, peerTestEntry(fpAcceptor, pubAcceptor, "acceptor", RoleAcceptor))

	p := &Pairing{peers: table}
	p.ObserveConnected(fpDialer, "192.0.2.10:17443")
	p.ObserveConnected(fpAcceptor, "203.0.113.5:17443")

	dialer, _ := table.get(fpDialer)
	if dialer.lastConnected != "192.0.2.10:17443" {
		t.Fatalf("dialer last connected = %q", dialer.lastConnected)
	}
	acceptor, _ := table.get(fpAcceptor)
	if acceptor.lastConnected != "" {
		t.Fatalf("acceptor last connected = %q, want empty", acceptor.lastConnected)
	}
	if _, last := p.Candidates(fpDialer); last != "192.0.2.10:17443" {
		t.Fatalf("Candidates last = %q", last)
	}
}

// TestAddressUpdatePersistenceFailureKeepsOldValue checks that a failed persist
// leaves every address source and the last connected address unchanged.
func TestAddressUpdatePersistenceFailureKeepsOldValue(t *testing.T) {
	t.Parallel()
	table, _, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.acceptor = []config.AdvertisedAddr{direct("old:1")}
	mustPut(t, table, entry)

	ops.set(true, false, false)
	p := &Pairing{peers: table}
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{direct("new:2")})
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card:3")})
	p.ObserveConnected(fp, "new:2")

	got, _ := table.get(fp)
	if len(got.acceptor) != 1 || got.acceptor[0].Addr != "old:1" {
		t.Fatalf("acceptor source changed after failed persist: %v", got.acceptor)
	}
	if len(got.card) != 0 {
		t.Fatalf("card source changed after failed persist: %v", got.card)
	}
	if got.lastConnected != "" {
		t.Fatalf("last connected changed after failed persist: %q", got.lastConnected)
	}
}

// TestUpdateOnUnknownPeerIsIgnored checks that observing an unknown fingerprint
// creates no entry.
func TestUpdateOnUnknownPeerIsIgnored(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, _ := peerTestKey(t)
	p := &Pairing{peers: table}
	p.ObserveAcceptorAddresses(fp, []config.AdvertisedAddr{direct("a:1")})
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("b:2")})
	p.ObserveConnected(fp, "c:3")
	if _, ok := table.get(fp); ok {
		t.Fatalf("observing an unknown peer created an entry")
	}
}

// TestAddressSourceConstants checks the string form of each address source.
func TestAddressSourceConstants(t *testing.T) {
	t.Parallel()
	cases := map[AddressSource]string{
		SourceAcceptor: "acceptor",
		SourceCard:     "card",
		SourcePairing:  "pairing",
	}
	for source, want := range cases {
		if got := source.String(); got != want {
			t.Errorf("AddressSource(%d).String() = %q, want %q", source, got, want)
		}
	}
}

// TestRoleString checks the string form of each role.
func TestRoleString(t *testing.T) {
	t.Parallel()
	cases := map[Role]string{
		RoleUnknown:  "unknown",
		RoleDialer:   "dialer",
		RoleAcceptor: "acceptor",
	}
	for role, want := range cases {
		if got := role.String(); got != want {
			t.Errorf("Role(%d).String() = %q, want %q", role, got, want)
		}
	}
}
