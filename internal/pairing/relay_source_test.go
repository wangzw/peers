package pairing

import (
	"context"
	"errors"
	"testing"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
)

const (
	relaySourceR1 = "relay://r1.example:17444"
	relaySourceR2 = "relay://r2.example:17444"
)

// TestRelaySourcePrefix checks that a relayed connection is its own source and
// that direct and unparsable remotes keep the existing derivation.
func TestRelaySourcePrefix(t *testing.T) {
	tests := []struct {
		remote    string
		wantSrc   string
		wantMerge string
	}{
		{relaySourceR1, relaySourceR1, "source:" + relaySourceR1},
		{relaySourceR2, relaySourceR2, "source:" + relaySourceR2},
		{"192.0.2.10:17443", "192.0.2.10/32", "source:192.0.2.10/32"},
		{"[2001:db8::1]:17443", "2001:db8::/64", "source:2001:db8::/64"},
		{"peer.example:17443", "", ""},
		{"not-an-address", "", ""},
	}
	for _, tt := range tests {
		if got := sourcePrefix(tt.remote); got != tt.wantSrc {
			t.Errorf("sourcePrefix(%q) = %q, want %q", tt.remote, got, tt.wantSrc)
		}
		if got := auditSourceMergeKey(tt.remote); got != tt.wantMerge {
			t.Errorf("auditSourceMergeKey(%q) = %q, want %q", tt.remote, got, tt.wantMerge)
		}
	}
	if sourcePrefix(relaySourceR1) == sourcePrefix(relaySourceR2) {
		t.Errorf("relays %q and %q share one source", relaySourceR1, relaySourceR2)
	}
}

// TestRelayAttemptLimitIsPerRelaySource checks that exhausting the attempts
// through one relay leaves another relay and a direct source checked.
func TestRelayAttemptLimitIsPerRelaySource(t *testing.T) {
	t.Run("R1 exhausted", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		accS.maxAttempts = 1
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR1); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("R1 first request error = %v", err)
		}
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("R1 second request error = %v", err)
		}

		relayPairFromSource(t, accP, clk, relaySourceR2)
		relayPairFromSource(t, accP, clk, "198.51.100.2:2000")
	})

	t.Run("R2 exhausted", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.staticKey = "STATIC-KEY"
		accS.maxAttempts = 1
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR2); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("R2 first request error = %v", err)
		}
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR2); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("R2 second request error = %v", err)
		}

		relayPairFromSource(t, accP, clk, relaySourceR1)
	})
}

// relayPairFromSource pairs with the acceptor from remote using the static key,
// which is checked whenever that source is not rate-limited.
func relayPairFromSource(t *testing.T, accP *Pairing, clk *hsClock, remote string) {
	t.Helper()
	initP, tr := newInitiatorPairing(t, clk)
	peer, _, connectErr, acceptErr := hsPairFrom(t, initP, accP, tr, "STATIC-KEY", remote, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	if connectErr != nil {
		t.Fatalf("pairing from %s: Connect = %v, want success", remote, connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("pairing from %s: Accept = %v, want success", remote, acceptErr)
	}
	if peer.Fingerprint != accP.identity.fingerprint() {
		t.Fatalf("paired peer fingerprint = %x, want the acceptor", peer.Fingerprint)
	}
}

// TestRelaySourceAuditMergeKey checks that the try-later and version
// incompatible failures through one relay merge under that relay's source.
func TestRelaySourceAuditMergeKey(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, relaySourceR1); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first request through R1 error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, relaySourceR1); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("rate-limited request through R1 error = %v", err)
	}

	fp, pub := hsKey(t)
	wantReason := int32(pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_VERSION_INCOMPATIBLE)
	if reason, err := hsVersionMismatch(t, accP, "any-key", fp, pub, relaySourceR1, hsProtocolVersion-1); reason != wantReason {
		t.Fatalf("version mismatch reason = %d, want %d: %v", reason, wantReason, err)
	}

	wantKey := "source:" + relaySourceR1
	got := map[string]bool{}
	for _, e := range accS.recorded() {
		if e.Event != config.EventPairingFailed || e.MergeKey != wantKey {
			continue
		}
		got[e.Detail] = true
	}
	for _, reason := range []string{auditReasonTryLater, auditReasonVersionIncompatible} {
		if !got[reason] {
			t.Errorf("no %q pairing_failed event under %q; recorded events: %+v", reason, wantKey, accS.recorded())
		}
	}
}
