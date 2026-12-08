package directory

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func relayCapItem(t *testing.T, relay string, fp [32]byte) *directorypb.AdvertisedAddress {
	t.Helper()
	id, err := relayaddr.ID(relay, fp)
	if err != nil {
		t.Fatalf("relayaddr.ID(%q): %v", relay, err)
	}
	return advAddr(config.AdvertisedKindRelay, relayaddr.Format(relay, id))
}

func relayCapItems(t *testing.T, n int) []*directorypb.AdvertisedAddress {
	t.Helper()
	fp := [32]byte{0xaa}
	out := make([]*directorypb.AdvertisedAddress, n)
	for i := range out {
		out[i] = relayCapItem(t, fmt.Sprintf("relay%d.example:17443", i+1), fp)
	}
	return out
}

func relayCapRequireEvent(t *testing.T, got []config.Event, publisher Fingerprint) {
	t.Helper()
	if len(got) != 1 {
		t.Fatalf("wrote %d audit events, want one card_invalid", len(got))
	}
	e := got[0]
	if e.Event != config.EventCardInvalid {
		t.Errorf("event kind = %q, want %q", e.Event, config.EventCardInvalid)
	}
	if e.Peer == nil {
		t.Fatalf("audit event has no peer")
	}
	if [32]byte(publisher) != e.Peer.Fingerprint {
		t.Errorf("event names %x, want the publisher %x", e.Peer.Fingerprint, publisher)
	}
	if e.Detail != cardInvalidEventDetail {
		t.Errorf("event detail = %q, want %q", e.Detail, cardInvalidEventDetail)
	}
	if want := "publisher:" + publisher.String(); e.MergeKey != want {
		t.Errorf("event merge key = %q, want %q", e.MergeKey, want)
	}
}

// TestRelayOverCapCardDroppedAsInvalid checks that a card of five relay items is dropped as invalid and audited.
func TestRelayOverCapCardDroppedAsInvalid(t *testing.T) {
	cases := []struct {
		name   string
		direct int
	}{
		{"no direct items", 0},
		{"eight direct items", 8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			net := newFakeNet()
			b := newReconcileNode(t, net, 2)
			a := newTestIdentity(1).Fingerprint()
			c := newTestIdentity(3).Fingerprint()
			net.Connect(a, b.fp)
			net.Connect(c, b.fp)
			net.Settle(t)
			clearReconcileSent(b.ep)

			onCardCalls := 0
			b.d.OnCard(func(Fingerprint, []config.AdvertisedAddr) { onCardCalls++ })

			publisher := capCardPublisher(100)
			addrs := append(capDirectAddrs(tc.direct), relayCapItems(t, 5)...)
			wire := capOverCapCard(t, 100, 1, "hostP", addrs...)
			b.d.acceptBatch(a, []*directorypb.Record{wire})

			b.d.mu.RLock()
			held := len(b.d.st.records)
			b.d.mu.RUnlock()
			if held != 0 {
				t.Fatalf("B holds %d records after an over-cap card, want 0", held)
			}
			if got := reconcileFrames(b.ep, c, directorypb.KindRecordList); got != 0 {
				t.Fatalf("B forwarded %d record lists after an over-cap card, want 0", got)
			}
			if scenarioHas(b.d.Brokers(), publisher) {
				t.Fatalf("B lists the over-cap card's publisher")
			}
			if onCardCalls != 0 {
				t.Fatalf("OnCard ran %d times for an over-cap card, want 0", onCardCalls)
			}
			if tc.direct > 0 {
				if refs := b.d.CardsByAddress("198.51.100.1:17443"); refs != nil {
					t.Fatalf("CardsByAddress returned %v for an over-cap card, want nil", refs)
				}
			}

			relayCapRequireEvent(t, b.set.Audited(), publisher)
		})
	}
}

// TestRelayOverCapCountedBeforeSpelling checks that relay items count before their spelling is checked and that unknown kinds do not count.
func TestRelayOverCapCountedBeforeSpelling(t *testing.T) {
	t.Run("malformed relay items still count", func(t *testing.T) {
		net := newFakeNet()
		b := newReconcileNode(t, net, 2)
		a := newTestIdentity(1).Fingerprint()
		net.Connect(a, b.fp)
		net.Settle(t)

		publisher := capCardPublisher(100)
		var addrs []*directorypb.AdvertisedAddress
		for i := 0; i < 5; i++ {
			// A host:port is not a relay address, so every item is malformed.
			addrs = append(addrs, advAddr(config.AdvertisedKindRelay, fmt.Sprintf("relay%d.example:17443", i+1)))
		}
		wire := capOverCapCard(t, 100, 1, "hostP", addrs...)
		b.d.acceptBatch(a, []*directorypb.Record{wire})

		b.d.mu.RLock()
		held := len(b.d.st.records)
		b.d.mu.RUnlock()
		if held != 0 {
			t.Fatalf("B holds %d records after a card with five malformed relay items, want 0", held)
		}
		relayCapRequireEvent(t, b.set.Audited(), publisher)
	})

	t.Run("unknown kinds are not counted", func(t *testing.T) {
		net := newFakeNet()
		b := newReconcileNode(t, net, 2)
		a := newTestIdentity(1).Fingerprint()
		c := newTestIdentity(3).Fingerprint()
		net.Connect(a, b.fp)
		net.Connect(c, b.fp)
		net.Settle(t)
		clearReconcileSent(b.ep)

		addrs := append(capKindAddrs("future", 5), relayCapItems(t, 4)...)
		pub, priv := recTestKey(100)
		publisher := pairing.FingerprintOf(pub)
		wire := recTestWire(t, recTestBody(pub, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP", addrs...)), priv)

		b.d.acceptBatch(a, []*directorypb.Record{wire})

		if _, ok := reconcileLookup(b, recordID{publisher: publisher, kind: recKindCard}); !ok {
			t.Fatalf("B dropped a card of five future and four relay items")
		}
		if got := reconcileFrames(b.ep, c, directorypb.KindRecordList); got == 0 {
			t.Fatalf("B forwarded no record list for an accepted card")
		}
		if events := b.set.Audited(); len(events) != 0 {
			t.Fatalf("B wrote %d audit events for a card within the caps, want 0", len(events))
		}
	})
}

// TestRelayCardWithinCapAcceptedWhole checks that a card of eight direct and four relay items is stored and forwarded unchanged.
func TestRelayCardWithinCapAcceptedWhole(t *testing.T) {
	net := newFakeNet()
	b := newReconcileNode(t, net, 2)
	a := newTestIdentity(1).Fingerprint()
	c := newTestIdentity(3).Fingerprint()
	net.Connect(a, b.fp)
	net.Connect(c, b.fp)
	net.Settle(t)
	clearReconcileSent(b.ep)

	addrs := append(capDirectAddrs(8), relayCapItems(t, 4)...)
	pub, priv := recTestKey(100)
	publisher := pairing.FingerprintOf(pub)
	wire := recTestWire(t, recTestBody(pub, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP", addrs...)), priv)

	b.d.acceptBatch(a, []*directorypb.Record{wire})

	held, ok := reconcileLookup(b, recordID{publisher: publisher, kind: recKindCard})
	if !ok {
		t.Fatalf("B dropped a card of eight direct and four relay items")
	}
	if !bytes.Equal(held.raw, wire.Raw) || !bytes.Equal(held.sig, wire.Signature) {
		t.Fatalf("B stored bytes that differ from the received record")
	}
	if got := reconcileFrames(b.ep, c, directorypb.KindRecordList); got == 0 {
		t.Fatalf("B forwarded no record list for an accepted card")
	}
	if events := b.set.Audited(); len(events) != 0 {
		t.Fatalf("B wrote %d audit events for a card within the caps, want 0", len(events))
	}
}

// TestRelayAndDirectOverCapOneEvent checks that a card over both caps writes one audit event.
func TestRelayAndDirectOverCapOneEvent(t *testing.T) {
	net := newFakeNet()
	b := newReconcileNode(t, net, 2)
	a := newTestIdentity(1).Fingerprint()
	net.Connect(a, b.fp)
	net.Settle(t)

	publisher := capCardPublisher(100)
	addrs := append(capDirectAddrs(9), relayCapItems(t, 5)...)
	wire := capOverCapCard(t, 100, 1, "hostP", addrs...)
	b.d.acceptBatch(a, []*directorypb.Record{wire})

	b.d.mu.RLock()
	held := len(b.d.st.records)
	b.d.mu.RUnlock()
	if held != 0 {
		t.Fatalf("B holds %d records after an over-cap card, want 0", held)
	}
	relayCapRequireEvent(t, b.set.Audited(), publisher)
}

// TestRelayOverCapCardDroppedOnLoad checks that a card of five relay items is dropped when loading the directory.
func TestRelayOverCapCardDroppedOnLoad(t *testing.T) {
	dir := t.TempDir()
	wire := capOverCapCard(t, 100, 1, "hostP", relayCapItems(t, 5)...)
	mustSaveFile(t, dir, 0, []fileRecord{{Raw: wire.Raw, Signature: wire.Signature}})

	logger, logs := newLogBuffer()
	deps, _ := dirTestDeps(t, 1, dir, newFakeNet(), logger)
	d, err := openWith(deps, newFakeClock(dirTestNow()), realFileOps{})
	if err != nil {
		t.Fatalf("openWith: %v", err)
	}
	defer d.Close()

	d.mu.RLock()
	held := len(d.st.records)
	d.mu.RUnlock()
	if held != 0 {
		t.Fatalf("loaded %d records, want the over-cap card dropped", held)
	}
	if !strings.Contains(logs.String(), "dropped invalid records") {
		t.Fatalf("the load dropped the card without a warning: %s", logs.String())
	}
	if events := deps.Settings.(*fakeSettings).Audited(); len(events) != 0 {
		t.Fatalf("loading wrote %d audit events, want 0", len(events))
	}
}
