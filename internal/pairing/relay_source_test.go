package pairing

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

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
		{relaySourceR1 + "#tag", relaySourceR1 + "#tag", "source:" + relaySourceR1 + "#tag"},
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

// TestRelayAttemptLimitIsPerRelayAcrossTags checks that requests through one
// relay with different tags share a cap of four times the per-source limit.
func TestRelayAttemptLimitIsPerRelayAcrossTags(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 4; i++ {
		remote := fmt.Sprintf("%s#tag%d", relaySourceR1, i)
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, remote); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("request under tag %d error = %v, want key invalid", i, err)
		}
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#tag4"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request under the fifth tag error = %v, want try later", err)
	}
}

// TestRelayAttemptLimitLeavesOtherSources checks that a relay at its per-relay
// cap does not affect another relay or a direct source.
func TestRelayAttemptLimitLeavesOtherSources(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 4; i++ {
		remote := fmt.Sprintf("%s#tag%d", relaySourceR1, i)
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, remote); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("R1 request under tag %d error = %v", i, err)
		}
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR2+"#tag0"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("R2 request error = %v, want key invalid", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, "198.51.100.2:2000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("direct request error = %v, want key invalid", err)
	}
}

// TestRelayAttemptLimitIsPerTag checks that one dialer tag at a relay keeps its
// own per-source allowance.
func TestRelayAttemptLimitIsPerTag(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR1+"#same"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first request through the tag error = %v", err)
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#same"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second request through the tag error = %v, want try later", err)
	}
}

// TestRelayStaticKeyAttemptsAreCounted checks that a static-key match from a
// relayed source stays counted, while another tag of the same relay still pairs.
func TestRelayStaticKeyAttemptsAreCounted(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	relayPairFromSource(t, accP, clk, relaySourceR1+"#tag1")

	if err := hsRequestAttemptFrom(t, accP, "STATIC-KEY", ReasonTryLater, relaySourceR1+"#tag1"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("second static-key pairing from the same tag error = %v, want try later", err)
	}
	relayPairFromSource(t, accP, clk, relaySourceR1+"#tag2")
}

// TestRelayStaticKeyCountsTowardRelayAndTotal checks that static-key matches
// through relays fill the per-relay and all-source counters.
func TestRelayStaticKeyCountsTowardRelayAndTotal(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 4; i++ {
		relayPairFromSource(t, accP, clk, fmt.Sprintf("%s#tag%d", relaySourceR1, i))
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#tag4"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("unmatched request through the fifth tag error = %v, want try later", err)
	}

	for i := 0; i < 4; i++ {
		relayPairFromSource(t, accP, clk, fmt.Sprintf("%s#tag%d", relaySourceR2, i))
	}
	for i := 0; i < 2; i++ {
		relayPairFromSource(t, accP, clk, fmt.Sprintf("relay://r3.example:17444#tag%d", i))
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, "198.51.100.2:2000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("direct request after ten static-key attempts error = %v, want try later", err)
	}
}

// TestRelayAttemptRefusalIsNotCounted checks that a try-later refusal through a
// relay does not add to the all-source counter.
func TestRelayAttemptRefusalIsNotCounted(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 4; i++ {
		relayPairFromSource(t, accP, clk, fmt.Sprintf("%s#tag%d", relaySourceR1, i))
	}
	// R1 is at its per-relay cap: this refusal must not count.
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#tag4"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("refused request error = %v, want try later", err)
	}
	for i := 0; i < 4; i++ {
		relayPairFromSource(t, accP, clk, fmt.Sprintf("%s#tag%d", relaySourceR2, i))
	}
	relayPairFromSource(t, accP, clk, "relay://r3.example:17444#tag0")

	// Four from R1, four from R2 and one from R3 leave the all-source counter at
	// nine, so a direct request is still counted; a counted refusal would have
	// made it ten and refused it.
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, "198.51.100.2:2000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("direct request error = %v, want key invalid", err)
	}
}

// TestRelayAttemptCounterResetsEachMinute checks that the per-relay counter
// starts over when the clock crosses a minute boundary.
func TestRelayAttemptCounterResetsEachMinute(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 4; i++ {
		relayPairFromSource(t, accP, clk, fmt.Sprintf("%s#tag%d", relaySourceR1, i))
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#tag4"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request at the relay cap error = %v, want try later", err)
	}

	clk.Advance(time.Minute)
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR1+"#tag5"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request after the minute boundary error = %v, want key invalid", err)
	}
}

// TestRelayAttemptRefusalIsNotCountedInByRelay checks that a try-later refusal
// because a source is at its own cap does not add to the per-relay counter.
func TestRelayAttemptRefusalIsNotCountedInByRelay(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	// One attempt under tag "a" fills that tag's own allowance, so the next two
	// are refused before they count anywhere.
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR1+"#a"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first request through tag a error = %v, want key invalid", err)
	}
	for i := 0; i < 2; i++ {
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#a"); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("refused request %d through tag a error = %v, want try later", i, err)
		}
	}

	// The relay has one counted attempt. Three more under new tags must all stay
	// below its cap of four; a refusal counted in byRelay would fill it after the
	// second and refuse the third.
	for _, tag := range []string{"b", "c", "d"} {
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR1+"#"+tag); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("request through tag %s error = %v, want key invalid", tag, err)
		}
	}
}

// TestRelayAttemptLimitCountsTaglessAndTaggedTogether checks that attempts
// through one relay without a dialer tag and with one share the per-relay cap.
func TestRelayAttemptLimitCountsTaglessAndTaggedTogether(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, relaySourceR1); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("tagless request error = %v, want key invalid", err)
	}
	for i := 0; i < 3; i++ {
		if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonKeyInvalid, fmt.Sprintf("%s#tag%d", relaySourceR1, i)); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("request under tag %d error = %v, want key invalid", i, err)
		}
	}
	if err := hsRequestAttemptFrom(t, accP, "not-the-static-key", ReasonTryLater, relaySourceR1+"#tag3"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("request under the fourth tag error = %v, want try later", err)
	}
}
