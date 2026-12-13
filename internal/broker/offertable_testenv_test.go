//go:build peers_testenv

package broker

import (
	"testing"
	"time"
)

// TestOfferTableTombstoneHook checks that PEERS_TEST_OFFER_TOMBSTONE_RETENTION
// shortens a tombstone's life.
func TestOfferTableTombstoneHook(t *testing.T) {
	t.Setenv(testTombstoneRetentionEnv, "10ms")
	if got := tombstoneRetention(); got != 10*time.Millisecond {
		t.Fatalf("tombstoneRetention = %v, want 10ms", got)
	}
	t.Setenv(testTombstoneRetentionEnv, "0s")
	if got := tombstoneRetention(); got != defaultTombstoneRetention {
		t.Fatalf("tombstoneRetention with a non-positive value = %v, want the default", got)
	}
}

// TestOfferTableTotalCapHook checks that PEERS_TEST_OFFER_TOTAL_CAP lowers the
// Broker's total, with a local transfer counted once.
func TestOfferTableTotalCapHook(t *testing.T) {
	t.Setenv(testOfferTotalCapEnv, "4")
	if got := offerTotalCap(); got != 4 {
		t.Fatalf("offerTotalCap = %d, want 4", got)
	}
	f := newOfferTableFixture(t)
	for i := 0; i < 4; i++ {
		id := capOfferID(i)
		out := f.capEntry(localOfferSide, outgoing, offerTestA, 1, id)
		out.pairedLocal = offerTestB
		out.localTarget = offerTestB
		in := f.capEntry(localOfferSide, incoming, offerTestB, 2, id)
		in.pairedLocal = offerTestA
		if err := f.table.admit(out, f.now); err != nil {
			t.Fatalf("admit transfer %d outgoing: %v", i, err)
		}
		if err := f.table.admit(in, f.now); err != nil {
			t.Fatalf("admit transfer %d incoming: %v", i, err)
		}
	}
	out := f.capEntry(localOfferSide, outgoing, offerTestA, 1, capOfferID(99))
	out.pairedLocal = offerTestB
	out.localTarget = offerTestB
	wantCap(t, f.table.admit(out, f.now), capTotal)
}

// TestOfferTableNoIncomingCapsHook checks that PEERS_TEST_NO_INCOMING_OFFER_CAPS
// drops the receiving side's caps while the sending side stays capped.
func TestOfferTableNoIncomingCapsHook(t *testing.T) {
	t.Setenv(testNoIncomingOfferCapsEnv, "1")
	if !noIncomingOfferCaps() {
		t.Fatal("noIncomingOfferCaps = false, want true")
	}
	f := newOfferTableFixture(t)
	side := capPeerSide(0)
	for i := 0; i < maxIncomingPerSendingBroker+1; i++ {
		if err := f.table.admit(f.capEntry(side, incoming, offerTestB, 2, capOfferID(i)), f.now); err != nil {
			t.Fatalf("incoming %d was capped with the hook set: %v", i, err)
		}
	}
	for i := 0; i < maxOffersPerAgentDir; i++ {
		if err := f.table.admit(f.capEntry(capPeerSide(5), outgoing, offerTestA, 1, capOfferID(1000+i)), f.now); err != nil {
			t.Fatalf("outgoing %d: %v", i, err)
		}
	}
	wantCap(t, f.table.admit(f.capEntry(capPeerSide(5), outgoing, offerTestA, 1, capOfferID(9999)), f.now), capAgentOutgoing)
}

// TestOfferTableCapHooksIgnoreOtherValues checks that a non-positive total and a
// value other than "1" leave the release behaviour.
func TestOfferTableCapHooksIgnoreOtherValues(t *testing.T) {
	t.Setenv(testOfferTotalCapEnv, "0")
	if got := offerTotalCap(); got != maxOffersTotal {
		t.Fatalf("offerTotalCap with 0 = %d, want %d", got, maxOffersTotal)
	}
	t.Setenv(testNoIncomingOfferCapsEnv, "true")
	if noIncomingOfferCaps() {
		t.Fatal(`noIncomingOfferCaps accepted "true", want only "1"`)
	}
}
