package pairing

import (
	"context"
	"sync"
	"testing"
)

// noLookupCardIndex records whether the card check asks it for cards. At an
// unchecked (loopback) address the pairing card index is not consulted.
type noLookupCardIndex struct {
	mu    sync.Mutex
	cards []CardRef
	calls int
}

func (f *noLookupCardIndex) CardsByAddress(string) []CardRef {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return append([]CardRef(nil), f.cards...)
}

func (f *noLookupCardIndex) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// TestSetCardIndexLeavesConnectUnchanged checks that installing no index, a nil
// index or a fake index does not change a pairing at an address the card check
// does not cover: Connect completes, commits the acceptor as the peer and never
// asks the index for cards.
func TestSetCardIndexLeavesConnectUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		install func(p *Pairing) *noLookupCardIndex
	}{
		{"no index", func(*Pairing) *noLookupCardIndex { return nil }},
		{"nil index", func(p *Pairing) *noLookupCardIndex {
			p.SetCardIndex(nil)
			return nil
		}},
		{"fake index", func(p *Pairing) *noLookupCardIndex {
			f := &noLookupCardIndex{cards: []CardRef{{Fingerprint: Fingerprint{0x01}, Alias: "other"}}}
			p.SetCardIndex(f)
			return f
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newHSClock()
			initS := newHSSettings(t)
			initS.alias = "alpha"
			accS := newHSSettings(t)
			accS.alias = "beta"
			accS.staticKey = "STATIC-KEY"
			initTr := &hsTransport{}
			initP := hsNewPairing(t, initS, initTr, clk)
			accP := hsNewPairing(t, accS, &hsTransport{}, clk)

			fake := tt.install(initP)

			peer, _, connectErr, acceptErr := hsPair(t, initP, accP, initTr, "STATIC-KEY", "",
				func(_ context.Context, raw PairConn) error { return hsSendHello(raw) })
			if connectErr != nil {
				t.Fatalf("Connect: %v", connectErr)
			}
			if acceptErr != nil {
				t.Fatalf("Accept: %v", acceptErr)
			}
			if peer.Role != RoleDialer || peer.Fingerprint != accP.identity.fingerprint() {
				t.Fatalf("peer = %+v, want dialer with the acceptor fingerprint", peer)
			}
			if !initP.IsPeer(accP.identity.fingerprint()) {
				t.Fatal("initiator did not commit the acceptor")
			}
			if fake != nil {
				if got := fake.callCount(); got != 0 {
					t.Fatalf("CardsByAddress called %d times, want 0", got)
				}
				if got := initP.cardIndex(); got != fake {
					t.Fatalf("cardIndex() = %v, want the installed fake", got)
				}
			}
		})
	}
}

// TestReasonCardMismatchIsLocalOnly checks that the card-mismatch reason, like
// the other local-only reasons, has no wire mapping and cannot be sent.
func TestReasonCardMismatchIsLocalOnly(t *testing.T) {
	t.Parallel()

	if _, ok := rejectReasonToPB(ReasonCardMismatch); ok {
		t.Fatal("rejectReasonToPB(ReasonCardMismatch) = _, true; want false")
	}
}
