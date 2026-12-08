package pairing

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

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
			entry.acceptor = tc.seed
			mustPut(t, table, entry)
			s := &peerTestSettings{}
			p := &Pairing{peers: table, settings: s}

			for i := 0; i < tc.calls; i++ {
				p.ObserveAcceptorAddresses(fp, tc.list)
			}

			got, _ := table.get(fp)
			if got.refused != tc.refused {
				t.Fatalf("refused = %v, want %v", got.refused, tc.refused)
			}
			if !slices.Equal(got.acceptor, tc.want) {
				t.Fatalf("acceptor source = %v, want %v", got.acceptor, tc.want)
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
	if want := relayItems(5, "card.example"); !slices.Equal(got.card, want) {
		t.Fatalf("card source = %v, want %v", got.card, want)
	}
	if got.refused {
		t.Fatal("a card list set the refusal mark")
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("a card list wrote an event")
	}
}

// TestLoadedRelayListsAreRecordedUncapped checks that a peers.json source over
// the relay cap loads whole in canonical form, with a malformed relay item
// skipped and no refusal mark.
func TestLoadedRelayListsAreRecordedUncapped(t *testing.T) {
	_, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)

	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	rec := entry.toRecord()
	acceptor := append(relayItems(5, "relay.example"), malformedRelayItem())
	acceptorUpper := append(upperRelayItems(5, "relay.example"), malformedRelayItem())
	rec.Addresses = &addressesDoc{
		Acceptor: addrDocs(acceptorUpper),
		Card:     addrDocs(acceptor),
		Pairing:  "",
	}
	data, err := json.Marshal(peersFile{Version: peersFileVersion, Peers: []peerRecord{rec}})
	if err != nil {
		t.Fatalf("marshal peers.json: %v", err)
	}
	if err := os.WriteFile(path, data, peersFileMode); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}

	reopened, err := loadPeerTable(path, realFileOps{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got, ok := reopened.get(fp)
	if !ok {
		t.Fatal("the peer is missing after reopen")
	}
	if want := relayItems(5, "relay.example"); !slices.Equal(got.acceptor, want) {
		t.Fatalf("loaded acceptor source = %v, want %v", got.acceptor, want)
	}
	if want := relayItems(5, "relay.example"); !slices.Equal(got.card, want) {
		t.Fatalf("loaded card source = %v, want %v", got.card, want)
	}
	if got.refused {
		t.Fatal("a loaded list set the refusal mark")
	}
}

// TestRelayItemsDifferingInCaseWriteNothing checks that an adopted list whose
// relay items differ only in letter case from the stored list is canonicalized to
// the stored form, so peers.json is not rewritten and no event is written.
func TestRelayItemsDifferingInCaseWriteNothing(t *testing.T) {
	table, path, _ := newPeerTestTable(t)
	fp, pub := peerTestKey(t)
	entry := peerTestEntry(fp, pub, "hostA", RoleDialer)
	entry.acceptor = relayItems(4, "relay.example")
	mustPut(t, table, entry)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}

	s := &peerTestSettings{}
	p := &Pairing{peers: table, settings: s}
	p.ObserveAcceptorAddresses(fp, upperRelayItems(4, "relay.example"))

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("a list differing only in letter case rewrote peers.json")
	}
	got, _ := table.get(fp)
	if got.refused {
		t.Fatal("a list differing only in letter case set the refusal mark")
	}
	if want := relayItems(4, "relay.example"); !slices.Equal(got.acceptor, want) {
		t.Fatalf("acceptor source = %v, want the canonical %v", got.acceptor, want)
	}
	if len(addressListRefusedEvents(s.recordedEvents())) != 0 {
		t.Fatal("a list differing only in letter case wrote an event")
	}
}
