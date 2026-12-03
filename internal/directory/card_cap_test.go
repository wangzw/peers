package directory

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/pairing"
)

const cardInvalidEventDetail = "card advertised address list exceeds 8 direct or 4 relay items"

func capDirectAddrs(n int) []*directorypb.AdvertisedAddress {
	out := make([]*directorypb.AdvertisedAddress, n)
	for i := range out {
		out[i] = advAddr("direct", fmt.Sprintf("198.51.100.%d:17443", i+1))
	}
	return out
}

func capKindAddrs(kind string, n int) []*directorypb.AdvertisedAddress {
	out := make([]*directorypb.AdvertisedAddress, n)
	for i := range out {
		out[i] = advAddr(kind, fmt.Sprintf("%s%d.example:17443", kind, i+1))
	}
	return out
}

// capOverCapCard builds a signed card record directly from its body, so a card
// that parseRecord rejects as over the cap can still reach it.
func capOverCapCard(t *testing.T, seed byte, version uint64, alias string, addrs ...*directorypb.AdvertisedAddress) *directorypb.Record {
	t.Helper()
	pub, priv := recTestKey(seed)
	body := recTestBody(pub, recKindCard, "", version, dirTestNow().Add(recordTTL), recTestCard(alias, addrs...))
	return recTestWire(t, body, priv)
}

func capCardPublisher(seed byte) Fingerprint {
	pub, _ := recTestKey(seed)
	return pairing.FingerprintOf(pub)
}

func capWantDirect(n int) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, n)
	for i := range out {
		out[i] = config.AdvertisedAddr{Kind: config.AdvertisedKindDirect, Addr: fmt.Sprintf("198.51.100.%d:17443", i+1)}
	}
	return out
}

func TestOverCapCardDroppedAsInvalid(t *testing.T) {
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
	wire := capOverCapCard(t, 100, 1, "hostP", capDirectAddrs(9)...)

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
	if refs := b.d.CardsByAddress("198.51.100.1:17443"); refs != nil {
		t.Fatalf("CardsByAddress returned %v for an over-cap card, want nil", refs)
	}

	events := b.set.Audited()
	if len(events) != 1 {
		t.Fatalf("B wrote %d audit events, want 1", len(events))
	}
	e := events[0]
	if e.Event != config.EventCardInvalid {
		t.Errorf("event kind = %q, want %q", e.Event, config.EventCardInvalid)
	}
	if e.Peer == nil {
		t.Fatalf("audit event has no peer")
	}
	if [32]byte(publisher) != e.Peer.Fingerprint {
		t.Errorf("event names %x, want the publisher %x", e.Peer.Fingerprint, publisher)
	}
	if e.Peer.Alias != "" {
		t.Errorf("event alias = %q, want empty", e.Peer.Alias)
	}
	if e.Detail != cardInvalidEventDetail {
		t.Errorf("event detail = %q, want %q", e.Detail, cardInvalidEventDetail)
	}
	if want := "publisher:" + publisher.String(); e.MergeKey != want {
		t.Errorf("event merge key = %q, want %q", e.MergeKey, want)
	}
	if e.Actor != "" || e.Account != "" {
		t.Errorf("event actor %q account %q, want both empty", e.Actor, e.Account)
	}
}

func TestOverCapCardsAllAudited(t *testing.T) {
	net := newFakeNet()
	b := newReconcileNode(t, net, 2)
	a := newTestIdentity(1).Fingerprint()
	net.Connect(a, b.fp)
	net.Settle(t)

	const total = 100
	publisher := capCardPublisher(100)
	var batch []*directorypb.Record
	for v := 1; v <= total; v++ {
		batch = append(batch, capOverCapCard(t, 100, uint64(v), "hostP", capDirectAddrs(9)...))
		if len(batch) == 10 {
			b.d.acceptBatch(a, batch)
			batch = nil
		}
	}

	events := b.set.Audited()
	if len(events) != total {
		t.Fatalf("B wrote %d audit events for %d over-cap cards, want %d", len(events), total, total)
	}
	wantKey := "publisher:" + publisher.String()
	for i, e := range events {
		if e.Event != config.EventCardInvalid || e.MergeKey != wantKey {
			t.Fatalf("event %d = %q with merge key %q, want %q with %q", i, e.Event, e.MergeKey, config.EventCardInvalid, wantKey)
		}
		if e.Peer == nil || [32]byte(publisher) != e.Peer.Fingerprint {
			t.Fatalf("event %d does not name the publisher", i)
		}
	}
}

func TestOverCapCardChecksCapBeforeAliasAndAfterSignature(t *testing.T) {
	publisher := capCardPublisher(100)

	t.Run("invalid alias is still audited", func(t *testing.T) {
		net := newFakeNet()
		b := newReconcileNode(t, net, 2)
		a := newTestIdentity(1).Fingerprint()
		net.Connect(a, b.fp)
		net.Settle(t)

		wire := capOverCapCard(t, 100, 1, "", capDirectAddrs(9)...)
		b.d.acceptBatch(a, []*directorypb.Record{wire})

		events := b.set.Audited()
		if len(events) != 1 || events[0].Event != config.EventCardInvalid {
			t.Fatalf("B wrote %d events for an over-cap card with an invalid alias, want one card_invalid", len(events))
		}
		if events[0].Peer == nil || [32]byte(publisher) != events[0].Peer.Fingerprint {
			t.Fatalf("event does not name the publisher")
		}
	})

	t.Run("malformed direct item still counts", func(t *testing.T) {
		net := newFakeNet()
		b := newReconcileNode(t, net, 2)
		a := newTestIdentity(1).Fingerprint()
		net.Connect(a, b.fp)
		net.Settle(t)

		onCardCalls := 0
		b.d.OnCard(func(Fingerprint, []config.AdvertisedAddr) { onCardCalls++ })

		addrs := append(capDirectAddrs(8), advAddr("direct", "198.51.100.9:17443\x1b"))
		wire := capOverCapCard(t, 100, 1, "hostP", addrs...)
		b.d.acceptBatch(a, []*directorypb.Record{wire})

		b.d.mu.RLock()
		held := len(b.d.st.records)
		b.d.mu.RUnlock()
		if held != 0 {
			t.Fatalf("B holds %d records after a card with a malformed ninth item, want 0", held)
		}
		if onCardCalls != 0 {
			t.Fatalf("OnCard ran %d times for a card with a malformed ninth item, want 0", onCardCalls)
		}
		events := b.set.Audited()
		if len(events) != 1 || events[0].Event != config.EventCardInvalid {
			t.Fatalf("B wrote %d events, want one card_invalid", len(events))
		}
		if events[0].Peer == nil || [32]byte(publisher) != events[0].Peer.Fingerprint {
			t.Fatalf("event does not name the publisher")
		}
	})

	t.Run("bad signature is not audited", func(t *testing.T) {
		net := newFakeNet()
		b := newReconcileNode(t, net, 2)
		a := newTestIdentity(1).Fingerprint()
		net.Connect(a, b.fp)
		net.Settle(t)

		pub, _ := recTestKey(100)
		_, wrongPriv := recTestKey(101)
		body := recTestBody(pub, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP", capDirectAddrs(9)...))
		wire := recTestWire(t, body, wrongPriv)
		b.d.acceptBatch(a, []*directorypb.Record{wire})

		if events := b.set.Audited(); len(events) != 0 {
			t.Fatalf("B wrote %d events for a badly signed over-cap card, want 0", len(events))
		}
		b.d.mu.RLock()
		held := len(b.d.st.records)
		b.d.mu.RUnlock()
		if held != 0 {
			t.Fatalf("B holds %d records after a badly signed card, want 0", held)
		}
	})
}

func TestCardsWithinCapAcceptedWhole(t *testing.T) {
	cases := []struct {
		name  string
		extra []*directorypb.AdvertisedAddress
	}{
		{"eight direct", nil},
		{"eight direct and four relay", relayCapItems(t, 4)},
		{"eight direct and twenty future", capKindAddrs("future", 20)},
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

			var onCardAddrs []config.AdvertisedAddr
			b.d.OnCard(func(_ Fingerprint, addrs []config.AdvertisedAddr) {
				onCardAddrs = append([]config.AdvertisedAddr(nil), addrs...)
			})

			addrs := append(capDirectAddrs(8), tc.extra...)
			pub, priv := recTestKey(100)
			publisher := pairing.FingerprintOf(pub)
			wire := recTestWire(t, recTestBody(pub, recKindCard, "", 1, dirTestNow().Add(recordTTL), recTestCard("hostP", addrs...)), priv)

			b.d.acceptBatch(a, []*directorypb.Record{wire})

			held, ok := reconcileLookup(b, recordID{publisher: publisher, kind: recKindCard})
			if !ok {
				t.Fatalf("B dropped a card within the cap")
			}
			if !bytes.Equal(held.raw, wire.Raw) || !bytes.Equal(held.sig, wire.Signature) {
				t.Fatalf("B stored bytes that differ from the received record")
			}
			if got := reconcileFrames(b.ep, c, directorypb.KindRecordList); got == 0 {
				t.Fatalf("B forwarded no record list for an accepted card")
			}

			want := capWantDirect(8)
			for _, a := range tc.extra {
				if a.GetKind() == config.AdvertisedKindRelay {
					want = append(want, config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: a.GetAddr()})
				}
			}
			entry, ok := scenarioFind(b.d.Brokers(), publisher)
			if !ok {
				t.Fatalf("B does not list the card's publisher")
			}
			if !reflect.DeepEqual(entry.Addresses, want) {
				t.Fatalf("B lists addresses %v, want %v", entry.Addresses, want)
			}
			if !reflect.DeepEqual(onCardAddrs, want) {
				t.Fatalf("OnCard received %v, want %v", onCardAddrs, want)
			}
			refs := b.d.CardsByAddress("198.51.100.1:17443")
			if len(refs) != 1 || refs[0].Fingerprint != publisher {
				t.Fatalf("CardsByAddress returned %v, want the publisher alone", refs)
			}

			kind, reply := b.d.handleRecordRequest(context.Background(), a, reconcileRequestPayload(t, held.id.toProto()))
			if kind != directorypb.KindRecords {
				t.Fatalf("record request reply kind = %d, want %d", kind, directorypb.KindRecords)
			}
			var recs directorypb.Records
			if err := proto.Unmarshal(reply, &recs); err != nil {
				t.Fatalf("unmarshal Records: %v", err)
			}
			if len(recs.Records) != 1 || !bytes.Equal(recs.Records[0].Raw, wire.Raw) || !bytes.Equal(recs.Records[0].Signature, wire.Signature) {
				t.Fatalf("B served record bytes that differ from the received record")
			}
		})
	}
}

func TestOverCapCardDroppedOnLoad(t *testing.T) {
	dir := t.TempDir()
	wire := capOverCapCard(t, 100, 1, "hostP", capDirectAddrs(9)...)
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
