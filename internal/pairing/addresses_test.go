package pairing

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"google.golang.org/protobuf/proto"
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
		rel: peerRelationship{role: RoleDialer, pairingAddr: "a4:4"},
		obs: peerObservation{
			peer: []config.AdvertisedAddr{
				direct("a1:1"), r1, direct("a2:2"),
			},
			card: []config.AdvertisedAddr{
				direct("a2:2"), direct("a3:3"),
			},
		},
	}
	got := mergeCandidateList(e)
	want := []Candidate{
		{Source: SourcePeer, Addr: "a1:1"},
		{Source: SourcePeer, Addr: "a2:2"},
		{Source: SourceCard, Addr: "a3:3"},
		{Source: SourcePairing, Addr: "a4:4"},
		{Source: SourcePeer, Addr: r1.Addr},
	}
	if len(got) != len(want) {
		t.Fatalf("merged candidates = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("candidate %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	addrs, relationship, last := mergeCandidates(e)
	if last != "" {
		t.Errorf("last connected = %q, want empty", last)
	}
	if len(addrs) != 5 || addrs[0] != "a1:1" || addrs[3] != "a4:4" || addrs[4] != r1.Addr {
		t.Errorf("addresses = %v", addrs)
	}
	if !slices.Equal(relationship, []string{"a4:4"}) {
		t.Errorf("relationship = %v, want [a4:4]", relationship)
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
	e.obs.peer = []config.AdvertisedAddr{direct("a1:1"), rAcceptor, rShared}
	e.obs.card = []config.AdvertisedAddr{direct("c1:2"), rShared, rCard}
	e.rel.recorded = []config.AdvertisedAddr{direct("c1:2"), direct("r2:2")}
	e.rel.pairingAddr = rPairing.Addr
	table.mu.Lock()
	table.peers[fp] = &e
	table.mu.Unlock()

	want := []Candidate{
		{Source: SourcePeer, Addr: "a1:1"},
		{Source: SourceCard, Addr: "c1:2"},
		{Source: SourceRecorded, Addr: "r2:2"},
		{Source: SourcePeer, Addr: rAcceptor.Addr},
		{Source: SourcePeer, Addr: rShared.Addr},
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
	addrs, relationship, last := p.Candidates(fp)
	if !slices.Equal(addrs, wantAddrs) {
		t.Fatalf("Candidates = %v, want %v", addrs, wantAddrs)
	}
	wantRel := []string{"c1:2", "r2:2", rPairing.Addr}
	if !slices.Equal(relationship, wantRel) {
		t.Errorf("relationship = %v, want %v", relationship, wantRel)
	}
	if last != "" {
		t.Errorf("last connected = %q, want empty", last)
	}
}

// TestCandidatesRelationshipUsesMergedSpelling checks that a relationship
// address comes back in the spelling addresses carries, including a relay
// address spelled differently in the pairing source.
func TestCandidatesRelationshipUsesMergedSpelling(t *testing.T) {
	t.Parallel()
	canonicalRelay := relay("r4.example:17444", testRelayID).Addr
	upperSpelling := "RELAY://r4.example:17444/" + strings.ToUpper(testRelayID)
	e := &peerEntry{
		rel: peerRelationship{
			role:        RoleDialer,
			pairingAddr: upperSpelling,
		},
	}
	addrs, relationship, _ := mergeCandidates(e)
	if !slices.Equal(addrs, []string{canonicalRelay}) {
		t.Fatalf("addresses = %v, want [%s]", addrs, canonicalRelay)
	}
	if !slices.Equal(relationship, []string{canonicalRelay}) {
		t.Fatalf("relationship = %v, want [%s]", relationship, canonicalRelay)
	}

	duplicate := &peerEntry{
		rel: peerRelationship{
			role:        RoleDialer,
			pairingAddr: "10.0.0.1:17443",
		},
		obs: peerObservation{
			peer: []config.AdvertisedAddr{direct("10.0.0.1:17443")},
		},
	}
	addrs, relationship, _ = mergeCandidates(duplicate)
	if !slices.Equal(addrs, []string{"10.0.0.1:17443"}) {
		t.Fatalf("addresses = %v, want [10.0.0.1:17443]", addrs)
	}
	if !slices.Equal(relationship, []string{"10.0.0.1:17443"}) {
		t.Fatalf("relationship = %v, want [10.0.0.1:17443]", relationship)
	}

	unpaired := &peerEntry{rel: peerRelationship{role: RoleDialer}}
	if addrs, relationship, _ := mergeCandidates(unpaired); addrs != nil || relationship != nil {
		t.Fatalf("mergeCandidates without sources = (%v, %v), want (nil, nil)", addrs, relationship)
	}
}

// TestCandidateDirectAndRelayItemsTogether checks that a list within the direct
// and relay caps yields all its direct items and then all its relay items.
func TestCandidateDirectAndRelayItemsTogether(t *testing.T) {
	t.Parallel()
	e := &peerEntry{rel: peerRelationship{role: RoleDialer}}
	e.obs.peer = append(e.obs.peer, directItems(8, "d")...)
	for i := 0; i < 4; i++ {
		e.obs.peer = append(e.obs.peer, relay(fmt.Sprintf("r%d.example:17444", i), testRelayID))
	}
	got := mergeCandidateList(e)
	if len(got) != 12 {
		t.Fatalf("candidates = %d, want 12", len(got))
	}
	for i := 0; i < 8; i++ {
		if want := (Candidate{Source: SourcePeer, Addr: fmt.Sprintf("d%d:1", i)}); got[i] != want {
			t.Errorf("candidate %d = %+v, want %+v", i, got[i], want)
		}
	}
	for i := 8; i < 12; i++ {
		want := Candidate{Source: SourcePeer, Addr: relay(fmt.Sprintf("r%d.example:17444", i-8), testRelayID).Addr}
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
	e := &peerEntry{rel: peerRelationship{role: RoleDialer}, obs: peerObservation{lastConnected: last}}
	if addrs, relationship, gotLast := mergeCandidates(e); addrs != nil || relationship != nil || gotLast != last {
		t.Fatalf("mergeCandidates = (%v, %v, %q), want (nil, nil, %q)", addrs, relationship, gotLast, last)
	}

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostB", RoleDialer)
	entry.obs.lastConnected = last
	mustPut(t, table, entry)
	p := &Pairing{peers: table}
	addrs, relationship, gotLast := p.Candidates(fp)
	if addrs != nil || relationship != nil || gotLast != last {
		t.Fatalf("Candidates = (%v, %v, %q), want (nil, nil, %q)", addrs, relationship, gotLast, last)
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
	first.obs.card = []config.AdvertisedAddr{direct(addr)}
	first.rel.pairingAddr = addr
	if mustPut(t, table, first) {
		t.Fatal("the first pairing replaced an entry")
	}

	p := &Pairing{peers: table, clock: newHSClock()}
	rePair := p.dialerEntry(fp, pub, "hostB", addr, []config.AdvertisedAddr{direct("10.0.0.9:17443")}, false)
	if !mustPut(t, table, rePair) {
		t.Fatal("the re-pairing did not replace the entry")
	}

	entry, ok := table.get(fp)
	if !ok {
		t.Fatal("the re-paired entry is missing from the table")
	}
	peer := entry.toPeer()
	want := []Candidate{
		{Source: SourcePeer, Addr: "10.0.0.9:17443"},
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
		rel: peerRelationship{role: RoleDialer},
		obs: peerObservation{
			peer: []config.AdvertisedAddr{
				{Kind: "future", Addr: "future:1"},
				direct("direct:1"),
			},
			card: []config.AdvertisedAddr{{Kind: "future", Addr: "future:2"}},
		},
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
		rel: peerRelationship{role: RoleDialer},
		obs: peerObservation{
			peer: []config.AdvertisedAddr{
				{Kind: config.AdvertisedKindRelay, Addr: "relay://not-a-relay-address"},
				direct("direct:1"),
			},
		},
	}
	got := mergeCandidateList(e)
	if len(got) != 1 || got[0].Addr != "direct:1" {
		t.Fatalf("candidates = %v, want only the direct address", got)
	}
}

// TestCandidatesForAcceptorMergeEverySource checks that an acceptor peer merges
// observed peer, observed card and recorded in source order, direct before
// relay, has no pairing source, and returns its last connected address.
func TestCandidatesForAcceptorMergeEverySource(t *testing.T) {
	t.Parallel()
	rPeer := relay("r-peer.example:17444", testRelayID)
	rRecorded := relay("r-recorded.example:17444", testRelayID)
	e := &peerEntry{
		rel: peerRelationship{
			role:        RoleAcceptor,
			pairingAddr: "pairing.example:17443",
			recorded:    []config.AdvertisedAddr{direct("recorded.example:17443"), rRecorded},
		},
		obs: peerObservation{
			peer:          []config.AdvertisedAddr{direct("peer.example:17443"), rPeer},
			card:          []config.AdvertisedAddr{direct("card.example:17443")},
			lastConnected: "last.example:17443",
		},
	}
	want := []Candidate{
		{Source: SourcePeer, Addr: "peer.example:17443"},
		{Source: SourceCard, Addr: "card.example:17443"},
		{Source: SourceRecorded, Addr: "recorded.example:17443"},
		{Source: SourcePeer, Addr: rPeer.Addr},
		{Source: SourceRecorded, Addr: rRecorded.Addr},
	}
	if got := mergeCandidateList(e); !slices.Equal(got, want) {
		t.Fatalf("acceptor candidates = %v, want %v", got, want)
	}
	wantAddrs := make([]string, len(want))
	for i := range want {
		wantAddrs[i] = want[i].Addr
	}
	addrs, relationship, last := mergeCandidates(e)
	if !slices.Equal(addrs, wantAddrs) || last != "last.example:17443" {
		t.Fatalf("acceptor Candidates = %v, %q, want %v, last.example:17443", addrs, last, wantAddrs)
	}
	if wantRel := []string{"recorded.example:17443", rRecorded.Addr}; !slices.Equal(relationship, wantRel) {
		t.Fatalf("acceptor relationship = %v, want %v", relationship, wantRel)
	}
	peer := e.toPeer()
	if !slices.Equal(peer.Candidates, want) {
		t.Fatalf("Peer.Candidates = %v, want %v", peer.Candidates, want)
	}
	if peer.LastConnected != "last.example:17443" {
		t.Fatalf("Peer.LastConnected = %q, want last.example:17443", peer.LastConnected)
	}
}

// TestREQBrokerPairing034_ObservePeerAddressesReplacesSource checks that
// observing the acceptor addresses replaces only that source, leaving the card
// source.
func TestREQBrokerPairing034_ObservePeerAddressesReplacesSource(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = []config.AdvertisedAddr{direct("old:1")}
	entry.obs.card = []config.AdvertisedAddr{direct("card:2")}
	mustPut(t, table, entry)

	p := &Pairing{peers: table}
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("new:3")})
	got, _ := table.get(fp)
	if len(got.obs.peer) != 1 || got.obs.peer[0].Addr != "new:3" {
		t.Fatalf("acceptor source = %v, want [new:3]", got.obs.peer)
	}
	if len(got.obs.card) != 1 || got.obs.card[0].Addr != "card:2" {
		t.Fatalf("card source changed: %v", got.obs.card)
	}
	addrs, _, _ := p.Candidates(fp)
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
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("one:1")})
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("two:2")})
	addrs, _, _ := p.Candidates(fp)
	if len(addrs) != 1 || addrs[0] != "two:2" {
		t.Fatalf("Candidates = %v, want only the latest source", addrs)
	}
}

// TestUpdateCardAddressesForEveryPeer checks that card addresses are stored for
// a dialer peer and for an acceptor peer.
func TestUpdateCardAddressesForEveryPeer(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fpDialer, pubDialer := peerTestKey(t)
	fpAcceptor, pubAcceptor := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fpDialer, pubDialer, "dialer", RoleDialer))
	mustPut(t, table, peerTestEntry(fpAcceptor, pubAcceptor, "acceptor", RoleAcceptor))

	p := &Pairing{peers: table}
	p.UpdateCardAddresses(fpDialer, []config.AdvertisedAddr{direct("card:1")})
	p.UpdateCardAddresses(fpAcceptor, []config.AdvertisedAddr{direct("card:2")})

	dialer, _ := table.get(fpDialer)
	if len(dialer.obs.card) != 1 || dialer.obs.card[0].Addr != "card:1" {
		t.Fatalf("dialer card = %v", dialer.obs.card)
	}
	acceptor, _ := table.get(fpAcceptor)
	if len(acceptor.obs.card) != 1 || acceptor.obs.card[0].Addr != "card:2" {
		t.Fatalf("acceptor card = %v, want [card:2]", acceptor.obs.card)
	}
}

// TestObserveConnectedForEveryPeer checks that the last connected address is
// recorded for every peer, whichever this side's role.
func TestObserveConnectedForEveryPeer(t *testing.T) {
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
	if dialer.obs.lastConnected != "192.0.2.10:17443" {
		t.Fatalf("dialer last connected = %q", dialer.obs.lastConnected)
	}
	acceptor, _ := table.get(fpAcceptor)
	if acceptor.obs.lastConnected != "203.0.113.5:17443" {
		t.Fatalf("acceptor last connected = %q, want 203.0.113.5:17443", acceptor.obs.lastConnected)
	}
	if _, _, last := p.Candidates(fpDialer); last != "192.0.2.10:17443" {
		t.Fatalf("dialer Candidates last = %q", last)
	}
	if _, _, last := p.Candidates(fpAcceptor); last != "203.0.113.5:17443" {
		t.Fatalf("acceptor Candidates last = %q", last)
	}
	if peer, ok := p.Peer(fpAcceptor); !ok || peer.LastConnected != "203.0.113.5:17443" {
		t.Fatalf("acceptor Peer.LastConnected = %q, %v", peer.LastConnected, ok)
	}
}

// TestAddressUpdatePersistenceFailureKeepsNewValue checks that a failed
// observations write keeps the new value in memory and leaves peers.json
// unchanged.
func TestAddressUpdatePersistenceFailureKeepsNewValue(t *testing.T) {
	t.Parallel()
	table, path, ops := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = []config.AdvertisedAddr{direct("old:1")}
	mustPut(t, table, entry)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}

	ops.set(true, false, false)
	p := &Pairing{peers: table}
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("new:2")})
	got, _ := table.get(fp)
	if len(got.obs.peer) != 1 || got.obs.peer[0].Addr != "new:2" {
		t.Fatalf("observed page list after failed write = %v, want [new:2]", got.obs.peer)
	}
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card:3")})
	p.ObserveConnected(fp, "new:2")

	got, _ = table.get(fp)
	if len(got.obs.card) != 1 || got.obs.card[0].Addr != "card:3" {
		t.Fatalf("card source after failed write = %v, want [card:3]", got.obs.card)
	}
	if got.obs.lastConnected != "new:2" {
		t.Fatalf("last connected after failed write = %q, want new:2", got.obs.lastConnected)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("an observation wrote peers.json")
	}
}

// TestUpdateOnUnknownPeerIsIgnored checks that observing an unknown fingerprint
// creates no entry.
func TestUpdateOnUnknownPeerIsIgnored(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, _ := peerTestKey(t)
	p := &Pairing{peers: table}
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("a:1")})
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
		SourcePeer:     "peer",
		SourceCard:     "card",
		SourcePairing:  "pairing",
		SourceRecorded: "recorded",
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

const refusedDetail = "advertised address list exceeds 8 direct or 4 relay items"

func directItems(n int, prefix string) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, direct(fmt.Sprintf("%s%d:1", prefix, i)))
	}
	return out
}

func kindItems(kind string, n int, prefix string) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, config.AdvertisedAddr{Kind: kind, Addr: fmt.Sprintf("%s%d:1", prefix, i)})
	}
	return out
}

func addressListRefusedEvents(events []config.Event) []config.Event {
	var out []config.Event
	for _, e := range events {
		if e.Event == config.EventAddressListRefused {
			out = append(out, e)
		}
	}
	return out
}

// TestPairChallengeOverLimitRefusedWhole pairs with an acceptor that advertises
// a list over a cap: the pairing succeeds, the acceptor source is empty, the
// peer carries the refusal mark and exactly one event names the committed alias.
// A list the peer had from an earlier pairing does not survive the refusal.
func TestPairChallengeOverLimitRefusedWhole(t *testing.T) {
	cases := []struct {
		name string
		list []config.AdvertisedAddr
	}{
		{"nine direct", directItems(9, "adv")},
		{"five relay", relayItems(5, "relay.example")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			initS := newHSSettings(t)
			initS.alias = "alpha"
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = "STATIC-KEY"
			accS.advertised = tc.list
			initTr := &hsTransport{}
			initP := hsNewPairing(t, initS, initTr, clk)
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)
			accFP := accP.identity.fingerprint()

			prior := peerTestEntry(accFP, accP.identity.publicKey(), "beta", RoleDialer)
			prior.obs.peer = directItems(2, "old")
			if _, err := initP.peers.put(prior); err != nil {
				t.Fatalf("seed the earlier acceptor list: %v", err)
			}

			peer, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
				return hsSendHello(raw)
			})
			if connectErr != nil {
				t.Fatalf("Connect: %v", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept: %v", acceptErr)
			}
			if !peer.AddressListRefused {
				t.Fatal("the returned Peer does not report the refused list")
			}

			entry, ok := initP.peers.get(accFP)
			if !ok {
				t.Fatal("the paired peer is missing from the table")
			}
			if len(entry.obs.peer) != 0 {
				t.Fatalf("acceptor source = %v, want empty", entry.obs.peer)
			}
			if !entry.refused {
				t.Fatal("the peer does not carry the refusal mark")
			}

			found := false
			for _, p := range initP.Peers() {
				if p.Fingerprint == accFP {
					found = true
					if !p.AddressListRefused {
						t.Fatal("Peers does not report the refusal mark")
					}
				}
			}
			if !found {
				t.Fatal("Peers does not list the paired peer")
			}

			events := addressListRefusedEvents(initS.recorded())
			if len(events) != 1 {
				t.Fatalf("recorded %d address_list_refused events, want 1", len(events))
			}
			e := events[0]
			if e.Peer == nil || e.Peer.Fingerprint != [32]byte(accFP) {
				t.Fatalf("Peer = %+v, want %s", e.Peer, accFP)
			}
			if e.Peer.Alias != "beta" {
				t.Errorf("Peer.Alias = %q, want the committed alias beta", e.Peer.Alias)
			}
			if e.Detail != refusedDetail {
				t.Errorf("Detail = %q, want %q", e.Detail, refusedDetail)
			}
			if e.MergeKey != "peer:"+accFP.String() {
				t.Errorf("MergeKey = %q, want peer:%s", e.MergeKey, accFP)
			}
			if e.Actor != "" || e.Account != "" {
				t.Errorf("Actor/Account = %q/%q, want empty", e.Actor, e.Account)
			}
		})
	}
}

// TestPairChallengeAtTheDirectCapAdoptedWhole covers the handshake path's own
// cap comparison: exactly eight direct items are adopted whole, and within-cap
// relay items are recorded beside them in canonical form.
func TestPairChallengeAtTheDirectCapAdoptedWhole(t *testing.T) {
	cases := []struct {
		name string
		list []config.AdvertisedAddr
		want []config.AdvertisedAddr
	}{
		{"eight direct", directItems(8, "d"), directItems(8, "d")},
		{
			"eight direct four relay",
			append(directItems(8, "d"), upperRelayItems(4, "relay.example")...),
			append(directItems(8, "d"), relayItems(4, "relay.example")...),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			initS := newHSSettings(t)
			initS.alias = "alpha"
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = "STATIC-KEY"
			accS.advertised = tc.list
			initTr := &hsTransport{}
			initP := hsNewPairing(t, initS, initTr, clk)
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)
			accFP := accP.identity.fingerprint()

			peer, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", func(ctx context.Context, raw PairConn) error {
				return hsSendHello(raw)
			})
			if connectErr != nil {
				t.Fatalf("Connect: %v", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept: %v", acceptErr)
			}
			if peer.AddressListRefused {
				t.Fatal("the returned Peer reports a refusal for a list within the cap")
			}
			entry, ok := initP.peers.get(accFP)
			if !ok {
				t.Fatal("the paired peer is missing from the table")
			}
			if entry.refused {
				t.Fatal("the peer carries the refusal mark")
			}
			if want := tc.want; !slices.Equal(entry.obs.peer, want) {
				t.Fatalf("acceptor source = %v, want %v", entry.obs.peer, want)
			}
			if events := addressListRefusedEvents(initS.recorded()); len(events) != 0 {
				t.Fatalf("recorded %d address_list_refused events, want 0", len(events))
			}
		})
	}
}

// TestPairChallengeOverLimitNoMarkWhenPairingFails checks that a pairing that
// receives an over-limit PairChallenge but fails before PairDone leaves no mark
// and writes no event.
func TestPairChallengeOverLimitNoMarkWhenPairingFails(t *testing.T) {
	clk := newHSClock()
	initS := newHSSettings(t)
	initS.alias = "alpha"
	initTr := &hsTransport{}
	initP := hsNewPairing(t, initS, initTr, clk)
	initFP := initP.identity.fingerprint()
	responderFP, responderPub := hsKey(t)

	aConn, bConn := hsConnPairFor(initFP, initP.identity.publicKey(), responderFP, responderPub)
	initTr.raw = aConn
	responder := make(chan error, 1)
	go func() {
		defer func() { _ = bConn.Close() }()
		kind, payload, err := receiveWithTimeout(bConn)
		if err != nil {
			responder <- fmt.Errorf("receive PairRequest: %v", err)
			return
		}
		if kind != kindPairRequest {
			responder <- fmt.Errorf("first frame = %d, want PairRequest", kind)
			return
		}
		var request pairingpb.PairRequest
		if err := proto.Unmarshal(payload, &request); err != nil {
			responder <- fmt.Errorf("decode PairRequest: %v", err)
			return
		}
		ni := request.GetInitiatorNonce()
		nr := makeSeq(7, nonceLength)
		challenge := &pairingpb.PairChallenge{
			ResponderNonce:      nr,
			ResponderAlias:      "beta",
			AdvertisedAddresses: advertisedToPB(directItems(9, "adv")),
			Proof:               designResponderProof([]byte("STATIC-KEY"), ni, nr, responderFP, initFP),
		}
		if err := hsSendProto(bConn, kindPairChallenge, challenge); err != nil {
			responder <- fmt.Errorf("send PairChallenge: %v", err)
			return
		}
		// The responder closes without sending PairDone, so the pairing fails
		// after the over-limit challenge arrived.
		kind, _, err = receiveWithTimeout(bConn)
		if err != nil {
			responder <- fmt.Errorf("receive PairConfirm: %v", err)
			return
		}
		if kind != kindPairConfirm {
			responder <- fmt.Errorf("frame after the challenge = %d, want PairConfirm", kind)
			return
		}
		responder <- nil
	}()

	if _, _, err := initP.Connect(context.Background(), "127.0.0.1:17443", "STATIC-KEY"); err == nil {
		t.Fatal("Connect succeeded although the responder never sent PairDone")
	}
	if _, ok := initP.peers.get(responderFP); ok {
		t.Fatal("a failed pairing committed the peer")
	}
	if len(addressListRefusedEvents(initS.recorded())) != 0 {
		t.Fatal("a failed pairing wrote an address_list_refused event")
	}
	if err := awaitError(responder); err != nil {
		t.Fatalf("scripted responder: %v", err)
	}
}

// TestObservePeerAddressesOverLimitKeepsPrevious checks that an over-limit
// list leaves the adopted list in place, sets the mark, writes one event per call
// and does not touch peers.json.
func TestObservePeerAddressesOverLimitKeepsPrevious(t *testing.T) {
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = directItems(2, "keep")
	mustPut(t, table, entry)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}

	s := &peerTestSettings{alias: "hostA"}
	p := &Pairing{peers: table, settings: s}
	p.ObservePeerAddresses(fp, directItems(9, "bad"))
	p.ObservePeerAddresses(fp, directItems(9, "worse"))

	got, _ := table.get(fp)
	want := directItems(2, "keep")
	if !slices.Equal(got.obs.peer, want) {
		t.Fatalf("acceptor source = %v, want the previous %v", got.obs.peer, want)
	}
	if !got.refused {
		t.Fatal("the peer does not carry the refusal mark")
	}
	addrs, _, _ := p.Candidates(fp)
	if len(addrs) != 2 {
		t.Fatalf("Candidates = %v, want the two adopted addresses", addrs)
	}
	for _, a := range addrs {
		for _, bad := range directItems(9, "bad") {
			if a == bad.Addr {
				t.Fatalf("Candidates adopted the refused item %q", a)
			}
		}
	}
	events := addressListRefusedEvents(s.recordedEvents())
	if len(events) != 2 {
		t.Fatalf("recorded %d events, want one per call", len(events))
	}
	for _, e := range events {
		if e.Peer == nil || e.Peer.Fingerprint != [32]byte(fp) || e.Peer.Alias != "hostA" {
			t.Fatalf("Peer = %+v, want %s as hostA", e.Peer, fp)
		}
		if e.Detail != refusedDetail || e.MergeKey != "peer:"+fp.String() {
			t.Fatalf("Detail/MergeKey = %q/%q", e.Detail, e.MergeKey)
		}
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("a mark change alone rewrote peers.json")
	}
}

// TestRefusalMarkClearing covers every way the mark is cleared: an adopted list,
// even one equal to the stored list, pairing again, unpairing and a restart.
func TestRefusalMarkClearing(t *testing.T) {
	t.Run("adopted list", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
		entry.obs.peer = directItems(2, "keep")
		mustPut(t, table, entry)
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObservePeerAddresses(fp, directItems(9, "bad"))
		if !refusedOf(t, table, fp) {
			t.Fatal("the mark was not set")
		}
		p.ObservePeerAddresses(fp, directItems(3, "new"))
		got, _ := table.get(fp)
		if got.refused {
			t.Fatal("an adopted list did not clear the mark")
		}
		if want := directItems(3, "new"); !slices.Equal(got.obs.peer, want) {
			t.Fatalf("acceptor source = %v, want %v", got.obs.peer, want)
		}
	})

	t.Run("adopted list equal to the stored one", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
		entry.obs.peer = directItems(2, "keep")
		mustPut(t, table, entry)
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObservePeerAddresses(fp, directItems(9, "bad"))
		p.ObservePeerAddresses(fp, directItems(2, "keep"))
		got, _ := table.get(fp)
		if got.refused {
			t.Fatal("an adopted list equal to the stored one did not clear the mark")
		}
		if want := directItems(2, "keep"); !slices.Equal(got.obs.peer, want) {
			t.Fatalf("acceptor source = %v, want %v", got.obs.peer, want)
		}
	})

	t.Run("pairing again", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
		entry.obs.peer = directItems(2, "keep")
		mustPut(t, table, entry)
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObservePeerAddresses(fp, directItems(9, "bad"))
		mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
		if refusedOf(t, table, fp) {
			t.Fatal("pairing again did not clear the mark")
		}
		if got := peersRefused(t, p, fp); got {
			t.Fatal("Peers reports the mark after pairing again")
		}
	})

	t.Run("unpairing", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObservePeerAddresses(fp, directItems(9, "bad"))
		if err := p.Unpair(fp); err != nil {
			t.Fatalf("Unpair: %v", err)
		}
		if p.IsPeer(fp) {
			t.Fatal("Unpair kept the peer")
		}
	})

	t.Run("reopen", func(t *testing.T) {
		table, path, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObservePeerAddresses(fp, directItems(9, "bad"))
		// A later content change persists the entry while the mark is set.
		p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card:1")})
		if !refusedOf(t, table, fp) {
			t.Fatal("the mark was lost in memory")
		}
		reopened, err := loadPeerTable(path, table.statePath, realFileOps{})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if refusedOf(t, reopened, fp) {
			t.Fatal("a restart kept the refusal mark")
		}
	})
}

// TestAdoptingListsAtTheDirectCap covers the boundary: exactly eight direct items
// are adopted whole, relay items within their cap are recorded, items of an
// unrecognized kind are skipped, and a list over a cap is refused whole even when
// one of its items is malformed.
func TestAdoptingListsAtTheDirectCap(t *testing.T) {
	cases := []struct {
		name string
		list []config.AdvertisedAddr
		want []config.AdvertisedAddr
	}{
		{"eight direct", directItems(8, "d"), directItems(8, "d")},
		{
			"eight direct four relay",
			append(directItems(8, "d"), relayItems(4, "relay.example")...),
			append(directItems(8, "d"), relayItems(4, "relay.example")...),
		},
		{"eight direct twenty future", append(directItems(8, "d"), kindItems("future", 20, "f")...), directItems(8, "d")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table, _, _ := newPeerTestTable(t)
			fp, pub := peerTestKey(t)
			mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
			s := &peerTestSettings{}
			p := &Pairing{peers: table, settings: s}

			p.ObservePeerAddresses(fp, tc.list)
			got, _ := table.get(fp)
			if got.refused {
				t.Fatal("a list within the cap was refused")
			}
			if want := tc.want; !slices.Equal(got.obs.peer, want) {
				t.Fatalf("acceptor source = %v, want %v", got.obs.peer, want)
			}
			if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
				t.Fatal("a list within the cap wrote an event")
			}
		})
	}

	t.Run("nine direct one malformed", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
		s := &peerTestSettings{}
		p := &Pairing{peers: table, settings: s}

		list := append(directItems(8, "d"), direct("not-a-host"))
		p.ObservePeerAddresses(fp, list)
		got, _ := table.get(fp)
		if !got.refused {
			t.Fatal("nine direct items were not refused")
		}
		if len(got.obs.peer) != 0 {
			t.Fatalf("acceptor source = %v, want empty", got.obs.peer)
		}
		if len(addressListRefusedEvents(s.recordedEvents())) != 1 {
			t.Fatal("the refused list did not write exactly one event")
		}
	})

	t.Run("nine direct four relay", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
		s := &peerTestSettings{}
		p := &Pairing{peers: table, settings: s}

		list := append(directItems(9, "d"), relayItems(4, "relay.example")...)
		p.ObservePeerAddresses(fp, list)
		got, _ := table.get(fp)
		if !got.refused {
			t.Fatal("a list over the direct cap was not refused")
		}
		if len(got.obs.peer) != 0 {
			t.Fatalf("acceptor source = %v, want empty", got.obs.peer)
		}
		if len(addressListRefusedEvents(s.recordedEvents())) != 1 {
			t.Fatal("the refused list did not write exactly one event")
		}
	})
}

// TestCardAddressesAndStoredListsAreNotCapped checks that card lists are recorded
// whole and that a stored list over the cap loads whole.
func TestCardAddressesAndStoredListsAreNotCapped(t *testing.T) {
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	s := &peerTestSettings{}
	p := &Pairing{peers: table, settings: s}

	card := directItems(12, "card")
	p.UpdateCardAddresses(fp, card)
	got, _ := table.get(fp)
	if len(got.obs.card) != 12 {
		t.Fatalf("card source has %d items, want all 12", len(got.obs.card))
	}
	if got.refused {
		t.Fatal("a card list set the refusal mark")
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("a card list wrote an event")
	}

	// A stored list over the cap is not truncated on load either.
	got.obs.peer = directItems(10, "acc")
	got.obs.card = card
	mustPut(t, table, got)
	reopened, err := loadPeerTable(path, table.statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	stored, _ := reopened.get(fp)
	if len(stored.obs.peer) != 10 {
		t.Fatalf("loaded observed peer source has %d items, want 10", len(stored.obs.peer))
	}
	if len(stored.obs.card) != 12 {
		t.Fatalf("loaded card source has %d items, want 12", len(stored.obs.card))
	}
}

// TestOverLimitListIgnoredForUnknownPeer checks that the calls change nothing
// and write no event when the fingerprint is not a peer at all.
func TestOverLimitListIgnoredForUnknownPeer(t *testing.T) {
	table, _, _ := newPeerTestTable(t)
	unknownFP, _ := peerTestKey(t)
	s := &peerTestSettings{}
	p := &Pairing{peers: table, settings: s}

	p.ObservePeerAddresses(unknownFP, directItems(9, "x"))
	p.UpdateCardAddresses(unknownFP, directItems(9, "x"))
	p.ObserveConnected(unknownFP, "192.0.2.1:1")

	if _, ok := table.get(unknownFP); ok {
		t.Fatal("an unknown fingerprint gained an entry")
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("an ignored call wrote an event")
	}
}

// TestAcceptorOverLimitListRefusedWhole checks that an over-limit list for an
// acceptor peer leaves the previous list in place, sets the refusal mark and
// writes one address_list_refused event naming the peer; a later adopted list
// clears the mark.
func TestAcceptorOverLimitListRefusedWhole(t *testing.T) {
	cases := []struct {
		name string
		list []config.AdvertisedAddr
	}{
		{"nine direct", directItems(9, "bad")},
		{"five relay", relayItems(5, "relay.example")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table, path, _ := newPeerTestTable(t)
			fp, pub := peerTestKey(t)
			entry := peerTestEntry(fp, pub, "hostA", RoleAcceptor)
			entry.obs.peer = directItems(2, "keep")
			mustPut(t, table, entry)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read peers.json: %v", err)
			}

			s := &peerTestSettings{alias: "hostA"}
			p := &Pairing{peers: table, settings: s}
			p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card:1")})
			p.ObservePeerAddresses(fp, tc.list)

			got, _ := table.get(fp)
			if want := directItems(2, "keep"); !slices.Equal(got.obs.peer, want) {
				t.Fatalf("observed peer list = %v, want the previous %v", got.obs.peer, want)
			}
			if !got.refused {
				t.Fatal("the peer does not carry the refusal mark")
			}
			events := addressListRefusedEvents(s.recordedEvents())
			if len(events) != 1 {
				t.Fatalf("recorded %d address_list_refused events, want 1", len(events))
			}
			e := events[0]
			if e.Peer == nil || e.Peer.Fingerprint != [32]byte(fp) || e.Peer.Alias != "hostA" {
				t.Fatalf("Peer = %+v, want %s as hostA", e.Peer, fp)
			}
			if e.Detail != refusedDetail || e.MergeKey != "peer:"+fp.String() {
				t.Fatalf("Detail/MergeKey = %q/%q", e.Detail, e.MergeKey)
			}
			addrs, _, _ := p.Candidates(fp)
			if strings.Join(addrs, ",") != "keep0:1,keep1:1,card:1" {
				t.Fatalf("Candidates = %v, want the previous observed list and the card", addrs)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read peers.json: %v", err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("a refused list rewrote peers.json")
			}

			p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("new:9")})
			got, _ = table.get(fp)
			if got.refused {
				t.Fatal("an adopted list did not clear the refusal mark")
			}
			if want := []config.AdvertisedAddr{direct("new:9")}; !slices.Equal(got.obs.peer, want) {
				t.Fatalf("observed peer list after adoption = %v, want %v", got.obs.peer, want)
			}
		})
	}
}

// lockProbeSettings reports whether the peer table lock was held when an audit
// event was written.
type lockProbeSettings struct {
	settings
	table  *peerTable
	locked bool
}

func (s *lockProbeSettings) Audit(e config.Event) {
	if s.table.mu.TryLock() {
		s.table.mu.Unlock()
	} else {
		s.locked = true
	}
	s.settings.Audit(e)
}

// TestRefusedListAuditOutsidePeerTableLock asserts that the refused-list event is
// written after the peer table lock is released.
func TestRefusedListAuditOutsidePeerTableLock(t *testing.T) {
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	inner := &peerTestSettings{}
	probe := &lockProbeSettings{settings: inner, table: table}
	p := &Pairing{peers: table, settings: probe}

	p.ObservePeerAddresses(fp, directItems(9, "bad"))

	if probe.locked {
		t.Fatal("the audit event was written while the peer table lock was held")
	}
	if len(addressListRefusedEvents(inner.recordedEvents())) != 1 {
		t.Fatal("the refused list did not write exactly one event")
	}
}

func refusedOf(t *testing.T, table *peerTable, fp Fingerprint) bool {
	t.Helper()
	entry, ok := table.get(fp)
	if !ok {
		t.Fatalf("peer %s is missing from the table", fp)
	}
	return entry.refused
}

func peersRefused(t *testing.T, p *Pairing, fp Fingerprint) bool {
	t.Helper()
	for _, peer := range p.Peers() {
		if peer.Fingerprint == fp {
			return peer.AddressListRefused
		}
	}
	t.Fatalf("peer %s is not listed by Peers", fp)
	return false
}

// relayAddr returns a valid relay address on host whose rendezvous id differs by
// i.
func relayAddr(host string, i int) string {
	return relayaddr.Format(host+":17444", fmt.Sprintf("%032d", i))
}

func relayItems(n int, host string) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: relayAddr(host, i)})
	}
	return out
}

func upperRelayItems(n int, host string) []config.AdvertisedAddr {
	out := relayItems(n, host)
	for i := range out {
		out[i].Addr = strings.ToUpper(out[i].Addr)
	}
	return out
}

func malformedRelayItem() config.AdvertisedAddr {
	return config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay://missing-the-id"}
}

// TestObserveAcceptorRelayItems covers counting and recording relay items in a
// Hello or PeerInfo list: a list over the relay cap keeps the previous list, sets
// the mark and writes one event per call; counting happens before validation; a
// list within both caps is recorded with its malformed items skipped.
func TestObserveAcceptorRelayItems(t *testing.T) {
	cases := []struct {
		name    string
		seed    []config.AdvertisedAddr
		list    []config.AdvertisedAddr
		calls   int
		want    []config.AdvertisedAddr
		refused bool
		events  int
	}{
		{
			name:    "five relay keeps the previous list",
			seed:    directItems(2, "keep"),
			list:    relayItems(5, "relay.example"),
			calls:   2,
			want:    directItems(2, "keep"),
			refused: true,
			events:  2,
		},
		{
			name:    "five relay one malformed counted before validation",
			seed:    directItems(2, "keep"),
			list:    append(relayItems(4, "relay.example"), malformedRelayItem()),
			calls:   1,
			want:    directItems(2, "keep"),
			refused: true,
			events:  1,
		},
		{
			name:    "four relay one malformed records three",
			seed:    directItems(2, "keep"),
			list:    append(relayItems(3, "relay.example"), malformedRelayItem()),
			calls:   1,
			want:    relayItems(3, "relay.example"),
			refused: false,
			events:  0,
		},
		{
			name:    "eight direct four relay twenty future records twelve",
			seed:    directItems(2, "keep"),
			list:    append(append(directItems(8, "d"), relayItems(4, "relay.example")...), kindItems("future", 20, "f")...),
			calls:   1,
			want:    append(directItems(8, "d"), relayItems(4, "relay.example")...),
			refused: false,
			events:  0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table, _, _ := newPeerTestTable(t)
			fp, pub := peerTestKey(t)
			entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
			entry.obs.peer = tc.seed
			mustPut(t, table, entry)
			s := &peerTestSettings{}
			p := &Pairing{peers: table, settings: s}

			for i := 0; i < tc.calls; i++ {
				p.ObservePeerAddresses(fp, tc.list)
			}

			got, _ := table.get(fp)
			if got.refused != tc.refused {
				t.Fatalf("refused = %v, want %v", got.refused, tc.refused)
			}
			if !slices.Equal(got.obs.peer, tc.want) {
				t.Fatalf("acceptor source = %v, want %v", got.obs.peer, tc.want)
			}
			events := addressListRefusedEvents(s.recordedEvents())
			if len(events) != tc.events {
				t.Fatalf("recorded %d events, want %d", len(events), tc.events)
			}
			for _, e := range events {
				if e.Peer == nil || e.Peer.Fingerprint != [32]byte(fp) || e.Peer.Alias != "hostA" {
					t.Fatalf("Peer = %+v, want %s as hostA", e.Peer, fp)
				}
				if e.Detail != refusedDetail || e.MergeKey != "peer:"+fp.String() {
					t.Fatalf("Detail/MergeKey = %q/%q", e.Detail, e.MergeKey)
				}
			}
		})
	}
}

// TestCardAddressesRecordRelayItemsUncapped checks that a card-sourced list is
// filtered but neither counted nor capped, and that a malformed relay item is
// skipped.
func TestCardAddressesRecordRelayItemsUncapped(t *testing.T) {
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	s := &peerTestSettings{}
	p := &Pairing{peers: table, settings: s}

	list := append(relayItems(5, "card.example"), malformedRelayItem())
	p.UpdateCardAddresses(fp, list)

	got, _ := table.get(fp)
	if want := relayItems(5, "card.example"); !slices.Equal(got.obs.card, want) {
		t.Fatalf("card source = %v, want %v", got.obs.card, want)
	}
	if got.refused {
		t.Fatal("a card list set the refusal mark")
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("a card list wrote an event")
	}
}

// TestLoadedRelayListsAreRecordedUncapped checks that a peers-observed.json
// source over the relay cap loads whole in canonical form, with a malformed
// relay item skipped and no refusal mark.
func TestLoadedRelayListsAreRecordedUncapped(t *testing.T) {
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))
	rec := observedRecord{
		Fingerprint: fp.String(),
		Alias:       "hostA",
	}
	acceptor := append(relayItems(5, "relay.example"), malformedRelayItem())
	acceptorUpper := append(upperRelayItems(5, "relay.example"), malformedRelayItem())
	peerDocs := addrDocs(acceptorUpper)
	cardDocs := addrDocs(acceptor)
	last := ""
	rec.Peer = &peerDocs
	rec.Card = &cardDocs
	rec.LastConnected = &last
	data, err := json.Marshal(observedFile{Format: observedFileFormat, Peers: []observedRecord{rec}})
	if err != nil {
		t.Fatalf("marshal peers-observed.json: %v", err)
	}
	if err := os.WriteFile(table.statePath, data, peersFileMode); err != nil {
		t.Fatalf("write peers-observed.json: %v", err)
	}

	reopened, err := loadPeerTable(path, table.statePath, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got, ok := reopened.get(fp)
	if !ok {
		t.Fatal("the peer is missing after reopen")
	}
	if want := relayItems(5, "relay.example"); !slices.Equal(got.obs.peer, want) {
		t.Fatalf("loaded observed peer source = %v, want %v", got.obs.peer, want)
	}
	if want := relayItems(5, "relay.example"); !slices.Equal(got.obs.card, want) {
		t.Fatalf("loaded card source = %v, want %v", got.obs.card, want)
	}
	if got.refused {
		t.Fatal("a loaded list set the refusal mark")
	}
}

// TestRelayItemsDifferingInCaseWriteNothing checks that an adopted list whose
// relay items differ only in letter case from the stored list is canonicalized to
// the stored form, so peers.json is not rewritten and no event is written.
func TestRelayItemsDifferingInCaseWriteNothing(t *testing.T) {
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.obs.peer = relayItems(4, "relay.example")
	mustPut(t, table, entry)
	before, err := os.ReadFile(table.statePath)
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}

	s := &peerTestSettings{}
	p := &Pairing{peers: table, settings: s}
	p.ObservePeerAddresses(fp, upperRelayItems(4, "relay.example"))

	after, err := os.ReadFile(table.statePath)
	if err != nil {
		t.Fatalf("read peers-observed.json: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("a list differing only in letter case rewrote peers-observed.json")
	}
	got, _ := table.get(fp)
	if got.refused {
		t.Fatal("a list differing only in letter case set the refusal mark")
	}
	if want := relayItems(4, "relay.example"); !slices.Equal(got.obs.peer, want) {
		t.Fatalf("acceptor source = %v, want the canonical %v", got.obs.peer, want)
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("a list differing only in letter case wrote an event")
	}
}

// TestSelfReportedCandidateAddressLengthBound checks that a 259-byte candidate address without a trailing dot is kept and a 260-byte one is skipped.
func TestSelfReportedCandidateAddressLengthBound(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))

	label := func(n int) string { return strings.Repeat("a", n) }
	longest := label(63) + "." + label(63) + "." + label(63) + "." + label(61) + ":17443"
	if len(longest) != 259 {
		t.Fatalf("longest test address has %d bytes, want 259", len(longest))
	}
	tooLong := label(63) + "." + label(63) + "." + label(63) + "." + label(62) + ":17443"
	if len(tooLong) != 260 {
		t.Fatalf("too-long test address has %d bytes, want 260", len(tooLong))
	}

	p := &Pairing{peers: table}
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct(tooLong), direct(longest)})

	got, _ := table.get(fp)
	if len(got.obs.peer) != 1 || got.obs.peer[0].Addr != longest {
		t.Fatalf("acceptor source = %v, want only the 259-byte address", got.obs.peer)
	}
}

// TestAdvertisedAddrBoundaryMatchesConfig checks that pairing accepts exactly
// the advertised addresses config accepts, including a domain with a trailing
// dot.
func TestAdvertisedAddrBoundaryMatchesConfig(t *testing.T) {
	t.Parallel()

	label := func(n int) string { return strings.Repeat("a", n) }
	domain := func(last int) string {
		return label(63) + "." + label(63) + "." + label(63) + "." + label(last)
	}
	full := domain(61) // 253 bytes, the domain limit
	over := domain(62) // 254 bytes, one past the limit

	addrs := []string{
		full + ":17443",  // 259 bytes
		full + ".:17443", // 260 bytes with the trailing dot
		over + ":17443",  // 260 bytes, domain over the limit
		over + ".:17443", // 261 bytes
	}
	for _, addr := range addrs {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatalf("SplitHostPort(%q): %v", addr, err)
		}
		configOK := config.ValidDialHost(host)
		pairingOK := validAdvertisedAddr(addr)
		if configOK != pairingOK {
			t.Fatalf("address of %d bytes: config accepts it = %v, pairing accepts it = %v", len(addr), configOK, pairingOK)
		}
	}

	// Pin the boundary itself: a change that rejected the trailing-dot address
	// on both sides would satisfy the agreement check above while dropping a
	// configuration this version accepts.
	if !config.ValidDialHost(full + ".") {
		t.Fatal("config rejects a 253-byte domain with a trailing dot")
	}
	if !validAdvertisedAddr(full + ".:17443") {
		t.Fatal("pairing rejects a 253-byte domain with a trailing dot and a port")
	}
}

// TestSelfReportedCandidateAddressPortDigits checks that every port byte must be
// a decimal digit, so leading zeros pass and signs, letters and multibyte digits
// fail.
func TestSelfReportedCandidateAddressPortDigits(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))

	bad := []string{
		"host.example:12a",
		"host.example:+80",
		"host.example:-80",
		"host.example:1_0",
		"host.example:８０",
	}
	const good = "host.example:00080"
	addrs := make([]config.AdvertisedAddr, 0, len(bad)+1)
	for _, a := range bad {
		addrs = append(addrs, direct(a))
	}
	addrs = append(addrs, direct(good))

	p := &Pairing{peers: table}
	p.ObservePeerAddresses(fp, addrs)

	got, _ := table.get(fp)
	if len(got.obs.peer) != 1 || got.obs.peer[0].Addr != good {
		t.Fatalf("acceptor source = %v, want only %q", got.obs.peer, good)
	}
}

// TestSelfReportedCandidateAddressesValidated checks that acceptor- and
// card-sourced addresses keep only dialable host:port entries and skip malformed
// ones.
func TestSelfReportedCandidateAddressesValidated(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(fp, pub, "hostA", RoleDialer))

	p := &Pairing{peers: table}
	bad := []config.AdvertisedAddr{
		direct("bad host:80"),
		direct("/var/run/peers.sock:80"),
		direct(strings.Repeat("a", 300) + ":80"),
		direct("example.com:70000"),
	}
	const good = "192.0.2.10:17443"
	p.ObservePeerAddresses(fp, append(append([]config.AdvertisedAddr(nil), bad...), direct(good)))
	p.UpdateCardAddresses(fp, append(append([]config.AdvertisedAddr(nil), bad...), direct("card.example:17443")))

	got, _ := table.get(fp)
	if len(got.obs.peer) != 1 || got.obs.peer[0].Addr != good {
		t.Fatalf("acceptor source = %v, want only %q", got.obs.peer, good)
	}
	if len(got.obs.card) != 1 || got.obs.card[0].Addr != "card.example:17443" {
		t.Fatalf("card source = %v, want only the valid entry", got.obs.card)
	}
}

// TestValidAdvertisedAddrRejectsParens checks that validAdvertisedAddr rejects an
// address with parentheses and accepts a plain host:port.
func TestValidAdvertisedAddrRejectsParens(t *testing.T) {
	t.Parallel()

	if validAdvertisedAddr("host(1.2.3.4):1") {
		t.Fatal("validAdvertisedAddr accepted an address with parentheses")
	}
	if !validAdvertisedAddr("192.0.2.1:17443") {
		t.Fatal("validAdvertisedAddr rejected a plain host:port")
	}
}

// TestCandidatesUnknownPeer checks that Candidates returns nothing for an unknown
// fingerprint and the stored address for a known dialer.
func TestCandidatesUnknownPeer(t *testing.T) {
	t.Parallel()

	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "known", RoleDialer)
	entry.rel.pairingAddr = "192.0.2.9:17443"
	mustPut(t, table, entry)
	unknown, _ := peerTestKey(t)
	p := &Pairing{peers: table}
	if addrs, relationship, last := p.Candidates(unknown); addrs != nil || relationship != nil || last != "" {
		t.Fatalf("Candidates(unknown) = (%v, %v, %q), want (nil, nil, \"\")", addrs, relationship, last)
	}
	addrs, relationship, _ := p.Candidates(fp)
	if len(addrs) != 1 || addrs[0] != "192.0.2.9:17443" {
		t.Fatalf("Candidates(known) = %v, want [192.0.2.9:17443]", addrs)
	}
	if !slices.Equal(relationship, []string{"192.0.2.9:17443"}) {
		t.Fatalf("Candidates(known) relationship = %v, want [192.0.2.9:17443]", relationship)
	}
}

// TestCandidateMergeRecordedAndCanonicalDedup checks the full source order
// observed peer, observed card, recorded, pairing with canonical deduplication
// of direct and relay items, keeping the earliest source.
func TestCandidateMergeRecordedAndCanonicalDedup(t *testing.T) {
	t.Parallel()
	e := &peerEntry{
		rel: peerRelationship{
			role:        RoleDialer,
			pairingAddr: "Example.COM:080",
			recorded: []config.AdvertisedAddr{
				direct("example.com:80"),
				direct("recorded.example:17443"),
				relay("r-shared.example:17444", testRelayID),
				relay("r-recorded.example:17444", testRelayID),
			},
		},
		obs: peerObservation{
			peer: []config.AdvertisedAddr{
				direct("Example.COM:80"),
				relay("r-peer.example:17444", testRelayID),
			},
			card: []config.AdvertisedAddr{
				direct("example.com:080"),
				direct("card.example:17443"),
				relay("r-shared.example:17444", testRelayID),
			},
		},
	}
	got := mergeCandidateList(e)
	want := []Candidate{
		{Source: SourcePeer, Addr: "Example.COM:80"},
		{Source: SourceCard, Addr: "card.example:17443"},
		{Source: SourceRecorded, Addr: "recorded.example:17443"},
		{Source: SourcePeer, Addr: relay("r-peer.example:17444", testRelayID).Addr},
		{Source: SourceCard, Addr: relay("r-shared.example:17444", testRelayID).Addr},
		{Source: SourceRecorded, Addr: relay("r-recorded.example:17444", testRelayID).Addr},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("candidates = %v, want %v", got, want)
	}
	addrs, relationship, last := mergeCandidates(e)
	wantAddrs := make([]string, len(want))
	for i := range want {
		wantAddrs[i] = want[i].Addr
	}
	if !slices.Equal(addrs, wantAddrs) || last != "" {
		t.Fatalf("mergeCandidates = %v, %q, want %v, empty", addrs, last, wantAddrs)
	}
	wantRel := []string{"Example.COM:80", "recorded.example:17443", relay("r-shared.example:17444", testRelayID).Addr, relay("r-recorded.example:17444", testRelayID).Addr}
	if !slices.Equal(relationship, wantRel) {
		t.Fatalf("relationship = %v, want %v", relationship, wantRel)
	}
}

// TestCandidatesRelationshipForPeerAddedFromCard checks that recorded addresses
// from a card give the relationship, in the merged spelling, for a dialer and an
// acceptor, while observed and last connected addresses stay outside it.
func TestCandidatesRelationshipForPeerAddedFromCard(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		role Role
	}{
		{"acceptor", RoleAcceptor},
		{"dialer", RoleDialer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCardTestEnv(t)
			rRecorded := relay("r-recorded.example:17444", testRelayID)
			card := newTestCard(t, "hostA",
				direct("10.0.0.1:17443"),
				direct("10.0.0.1:17443"),
				rRecorded,
			)
			if _, err := env.p.AddFromCard(card, tc.role); err != nil {
				t.Fatalf("AddFromCard: %v", err)
			}
			fp := card.Fingerprint
			env.p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("peer.example:17443")})
			env.p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card.example:17443")})
			env.p.ObserveConnected(fp, "last.example:17443")

			addrs, relationship, last := env.p.Candidates(fp)
			wantAddrs := []string{"peer.example:17443", "card.example:17443", "10.0.0.1:17443", rRecorded.Addr}
			if !slices.Equal(addrs, wantAddrs) {
				t.Fatalf("addresses = %v, want %v", addrs, wantAddrs)
			}
			wantRel := []string{"10.0.0.1:17443", rRecorded.Addr}
			if !slices.Equal(relationship, wantRel) {
				t.Fatalf("relationship = %v, want %v", relationship, wantRel)
			}
			if last != "last.example:17443" {
				t.Fatalf("last = %q, want last.example:17443", last)
			}
		})
	}
}

// TestAcceptorObservationCandidatesSourceOrder checks that an acceptor peer
// adopts a list through the observation method and returns its observed peer,
// card and recorded sources from Candidates and Peer.Candidates in source order,
// direct before relay, with its last connected address.
func TestAcceptorObservationCandidatesSourceOrder(t *testing.T) {
	t.Parallel()
	table, _, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	rPeer := relay("r-peer.example:17444", testRelayID)
	rCard := relay("r-card.example:17444", testRelayID)
	entry := peerTestEntry(fp, pub, "hostA", RoleAcceptor)
	entry.rel.recorded = []config.AdvertisedAddr{direct("recorded.example:17443")}
	mustPut(t, table, entry)

	p := &Pairing{peers: table}
	p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card.example:17443"), rCard})
	p.ObservePeerAddresses(fp, []config.AdvertisedAddr{direct("peer.example:17443"), rPeer})
	p.ObserveConnected(fp, "192.0.2.9:17443")

	want := []Candidate{
		{Source: SourcePeer, Addr: "peer.example:17443"},
		{Source: SourceCard, Addr: "card.example:17443"},
		{Source: SourceRecorded, Addr: "recorded.example:17443"},
		{Source: SourcePeer, Addr: rPeer.Addr},
		{Source: SourceCard, Addr: rCard.Addr},
	}
	addrs, relationship, last := p.Candidates(fp)
	wantAddrs := make([]string, len(want))
	for i := range want {
		wantAddrs[i] = want[i].Addr
	}
	if !slices.Equal(addrs, wantAddrs) || last != "192.0.2.9:17443" {
		t.Fatalf("Candidates = %v, %q, want %v, 192.0.2.9:17443", addrs, last, wantAddrs)
	}
	if wantRel := []string{"recorded.example:17443"}; !slices.Equal(relationship, wantRel) {
		t.Fatalf("relationship = %v, want %v", relationship, wantRel)
	}
	peer, ok := p.Peer(fp)
	if !ok {
		t.Fatal("the acceptor peer is missing")
	}
	if !slices.Equal(peer.Candidates, want) {
		t.Fatalf("Peer.Candidates = %v, want %v", peer.Candidates, want)
	}
	if peer.LastConnected != "192.0.2.9:17443" {
		t.Fatalf("Peer.LastConnected = %q, want 192.0.2.9:17443", peer.LastConnected)
	}
	paired := &peerEntry{rel: peerRelationship{role: RoleAcceptor}}
	if got := mergeCandidateList(paired); got != nil {
		t.Fatalf("paired acceptor without lists candidates = %v, want none", got)
	}
	if addrs, _, last := mergeCandidates(paired); addrs != nil || last != "" {
		t.Fatalf("paired acceptor without lists Candidates = %v, %q, want none", addrs, last)
	}
}
