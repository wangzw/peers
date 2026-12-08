package config

import (
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// TestRelayItemsOnePerRegisteringEntry checks that only entries set to register
// contribute an item, in entry order.
func TestRelayItemsOnePerRegisteringEntry(t *testing.T) {
	entries := []RelayEntry{
		{Name: "home", Address: "relay1.example:443", Register: true},
		{Name: "office", Address: "relay2.example:443", Register: false},
		{Name: "vpn", Address: "relay3.example:443", Register: true},
	}
	got := relayItems(entries, testFingerprint(1))
	if len(got) != 2 {
		t.Fatalf("%d relay items, want 2: %v", len(got), got)
	}
	for i, want := range []string{"relay1.example:443", "relay3.example:443"} {
		if got[i].Kind != AdvertisedKindRelay {
			t.Fatalf("item %d has kind %q, want %q", i, got[i].Kind, AdvertisedKindRelay)
		}
		relay, _, err := relayaddr.Parse(got[i].Addr)
		if err != nil {
			t.Fatalf("parse item %d %q: %v", i, got[i].Addr, err)
		}
		if relay != want {
			t.Fatalf("item %d names relay %q, want %q", i, relay, want)
		}
	}
}

// TestRelayItemsAddressCarriesTheRendezvousID checks that each item parses back
// to the entry's address with the rendezvous id derived from the fingerprint.
func TestRelayItemsAddressCarriesTheRendezvousID(t *testing.T) {
	fp := testFingerprint(7)
	entries := []RelayEntry{{Name: "home", Address: "relay.example:443", Register: true}}
	got := relayItems(entries, fp)
	if len(got) != 1 {
		t.Fatalf("%d relay items, want 1: %v", len(got), got)
	}
	if !relayaddr.Matches(got[0].Addr, fp) {
		t.Fatalf("item %q does not match the fingerprint", got[0].Addr)
	}
	wantID, err := relayaddr.ID(entries[0].Address, fp)
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	if _, id, err := relayaddr.Parse(got[0].Addr); err != nil {
		t.Fatalf("parse %q: %v", got[0].Addr, err)
	} else if id != wantID {
		t.Fatalf("item %q carries id %q, want %q", got[0].Addr, id, wantID)
	}
}

// TestRelayItemsIDsDifferBetweenRelays checks that two relays yield different
// rendezvous ids under one fingerprint.
func TestRelayItemsIDsDifferBetweenRelays(t *testing.T) {
	fp := testFingerprint(3)
	got := relayItems([]RelayEntry{
		{Name: "a", Address: "relay1.example:443", Register: true},
		{Name: "b", Address: "relay2.example:443", Register: true},
	}, fp)
	if len(got) != 2 {
		t.Fatalf("%d relay items, want 2: %v", len(got), got)
	}
	_, first, err := relayaddr.Parse(got[0].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", got[0].Addr, err)
	}
	_, second, err := relayaddr.Parse(got[1].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", got[1].Addr, err)
	}
	if first == second {
		t.Fatalf("two relays share the rendezvous id %q", first)
	}
}

// TestRelayItemsDeterministic checks that the same entries and fingerprint give
// the same list.
func TestRelayItemsDeterministic(t *testing.T) {
	entries := []RelayEntry{
		{Name: "home", Address: "relay1.example:443", Register: true},
		{Name: "vpn", Address: "relay2.example:443", Register: true},
	}
	fp := testFingerprint(9)
	first := relayItems(entries, fp)
	second := relayItems(entries, fp)
	if !sameAddresses(first, second) {
		t.Fatalf("relay items differ: %v and %v", first, second)
	}
}

// TestRelayItemsDifferentFingerprintChangesIDs checks that another fingerprint
// changes every rendezvous id.
func TestRelayItemsDifferentFingerprintChangesIDs(t *testing.T) {
	entries := []RelayEntry{{Name: "home", Address: "relay.example:443", Register: true}}
	first := relayItems(entries, testFingerprint(1))
	second := relayItems(entries, testFingerprint(2))
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("relay items = %v and %v, want one each", first, second)
	}
	_, firstID, err := relayaddr.Parse(first[0].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", first[0].Addr, err)
	}
	_, secondID, err := relayaddr.Parse(second[0].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", second[0].Addr, err)
	}
	if firstID == secondID {
		t.Fatalf("fingerprints share the rendezvous id %q", firstID)
	}
}

// TestRelayItemsNoneRegisteringIsNil checks that no registering entry gives a
// nil list.
func TestRelayItemsNoneRegisteringIsNil(t *testing.T) {
	entries := []RelayEntry{{Name: "home", Address: "relay.example:443", Register: false}}
	if got := relayItems(entries, testFingerprint(1)); got != nil {
		t.Fatalf("relay items = %v, want nil", got)
	}
}

// TestRelayItemsSkipsEntryWithoutID checks that an entry whose rendezvous id
// cannot be derived contributes no item.
func TestRelayItemsSkipsEntryWithoutID(t *testing.T) {
	entries := []RelayEntry{
		{Name: "bad", Address: "not-an-address", Register: true},
		{Name: "good", Address: "relay.example:443", Register: true},
	}
	got := relayItems(entries, testFingerprint(1))
	if len(got) != 1 {
		t.Fatalf("%d relay items, want 1: %v", len(got), got)
	}
	if !relayaddr.Matches(got[0].Addr, testFingerprint(1)) {
		t.Fatalf("item %q does not match the fingerprint", got[0].Addr)
	}
}
