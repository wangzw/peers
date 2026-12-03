package pairing

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"google.golang.org/protobuf/proto"
)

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
			prior.acceptor = directItems(2, "old")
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
			if len(entry.acceptor) != 0 {
				t.Fatalf("acceptor source = %v, want empty", entry.acceptor)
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
			if want := tc.want; !slices.Equal(entry.acceptor, want) {
				t.Fatalf("acceptor source = %v, want %v", entry.acceptor, want)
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

// TestObserveAcceptorAddressesOverLimitKeepsPrevious checks that an over-limit
// list leaves the adopted list in place, sets the mark, writes one event per call
// and does not touch peers.json.
func TestObserveAcceptorAddressesOverLimitKeepsPrevious(t *testing.T) {
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.acceptor = directItems(2, "keep")
	mustPut(t, table, entry)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}

	s := &peerTestSettings{alias: "hostA"}
	p := &Pairing{peers: table, settings: s}
	p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))
	p.ObserveAcceptorAddresses(fp, directItems(9, "worse"))

	got, _ := table.get(fp)
	want := directItems(2, "keep")
	if !slices.Equal(got.acceptor, want) {
		t.Fatalf("acceptor source = %v, want the previous %v", got.acceptor, want)
	}
	if !got.refused {
		t.Fatal("the peer does not carry the refusal mark")
	}
	addrs, _ := p.Candidates(fp)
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
		entry.acceptor = directItems(2, "keep")
		mustPut(t, table, entry)
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))
		if !refusedOf(t, table, fp) {
			t.Fatal("the mark was not set")
		}
		p.ObserveAcceptorAddresses(fp, directItems(3, "new"))
		got, _ := table.get(fp)
		if got.refused {
			t.Fatal("an adopted list did not clear the mark")
		}
		if want := directItems(3, "new"); !slices.Equal(got.acceptor, want) {
			t.Fatalf("acceptor source = %v, want %v", got.acceptor, want)
		}
	})

	t.Run("adopted list equal to the stored one", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
		entry.acceptor = directItems(2, "keep")
		mustPut(t, table, entry)
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))
		p.ObserveAcceptorAddresses(fp, directItems(2, "keep"))
		got, _ := table.get(fp)
		if got.refused {
			t.Fatal("an adopted list equal to the stored one did not clear the mark")
		}
		if want := directItems(2, "keep"); !slices.Equal(got.acceptor, want) {
			t.Fatalf("acceptor source = %v, want %v", got.acceptor, want)
		}
	})

	t.Run("pairing again", func(t *testing.T) {
		table, _, _ := newPeerTestTable(t)
		fp, pub := peerTestKey(t)
		entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
		entry.acceptor = directItems(2, "keep")
		mustPut(t, table, entry)
		p := &Pairing{peers: table, settings: &peerTestSettings{}}

		p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))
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

		p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))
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

		p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))
		// A later content change persists the entry while the mark is set.
		p.UpdateCardAddresses(fp, []config.AdvertisedAddr{direct("card:1")})
		if !refusedOf(t, table, fp) {
			t.Fatal("the mark was lost in memory")
		}
		reopened, err := loadPeerTable(path, realFileOps{})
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

			p.ObserveAcceptorAddresses(fp, tc.list)
			got, _ := table.get(fp)
			if got.refused {
				t.Fatal("a list within the cap was refused")
			}
			if want := tc.want; !slices.Equal(got.acceptor, want) {
				t.Fatalf("acceptor source = %v, want %v", got.acceptor, want)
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
		p.ObserveAcceptorAddresses(fp, list)
		got, _ := table.get(fp)
		if !got.refused {
			t.Fatal("nine direct items were not refused")
		}
		if len(got.acceptor) != 0 {
			t.Fatalf("acceptor source = %v, want empty", got.acceptor)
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
		p.ObserveAcceptorAddresses(fp, list)
		got, _ := table.get(fp)
		if !got.refused {
			t.Fatal("a list over the direct cap was not refused")
		}
		if len(got.acceptor) != 0 {
			t.Fatalf("acceptor source = %v, want empty", got.acceptor)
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
	if len(got.card) != 12 {
		t.Fatalf("card source has %d items, want all 12", len(got.card))
	}
	if got.refused {
		t.Fatal("a card list set the refusal mark")
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("a card list wrote an event")
	}

	// A stored list over the cap is not truncated on load either.
	got.acceptor = directItems(10, "acc")
	got.card = card
	mustPut(t, table, got)
	reopened, err := loadPeerTable(path, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	stored, _ := reopened.get(fp)
	if len(stored.acceptor) != 10 {
		t.Fatalf("loaded acceptor source has %d items, want 10", len(stored.acceptor))
	}
	if len(stored.card) != 12 {
		t.Fatalf("loaded card source has %d items, want 12", len(stored.card))
	}
}

// TestOverLimitListIgnoredForAcceptorAndUnknownPeer checks that the calls change
// nothing and write no event when the fingerprint is an acceptor peer or not a
// peer at all.
func TestOverLimitListIgnoredForAcceptorAndUnknownPeer(t *testing.T) {
	table, _, _ := newPeerTestTable(t)
	acceptorFP, acceptorPub := peerTestKey(t)
	mustPut(t, table, peerTestEntry(acceptorFP, acceptorPub, "hostB", RoleAcceptor))
	unknownFP, _ := peerTestKey(t)
	s := &peerTestSettings{}
	p := &Pairing{peers: table, settings: s}

	p.ObserveAcceptorAddresses(acceptorFP, directItems(9, "x"))
	p.UpdateCardAddresses(acceptorFP, directItems(9, "x"))
	p.ObserveAcceptorAddresses(unknownFP, directItems(9, "x"))
	p.UpdateCardAddresses(unknownFP, directItems(9, "x"))

	got, _ := table.get(acceptorFP)
	if got.refused || len(got.acceptor) != 0 || len(got.card) != 0 {
		t.Fatalf("the acceptor peer changed: %+v", got)
	}
	if _, ok := table.get(unknownFP); ok {
		t.Fatal("an unknown fingerprint gained an entry")
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("an ignored call wrote an event")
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

	p.ObserveAcceptorAddresses(fp, directItems(9, "bad"))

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
