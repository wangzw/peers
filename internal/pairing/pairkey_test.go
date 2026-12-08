package pairing

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"google.golang.org/protobuf/proto"
)

func setStaticKey(s *hsSettings, key string) {
	s.mu.Lock()
	s.staticKey = key
	s.mu.Unlock()
}

func setAdvertised(s *hsSettings, addrs ...config.AdvertisedAddr) {
	s.mu.Lock()
	s.advertised = append([]config.AdvertisedAddr(nil), addrs...)
	s.mu.Unlock()
}

func pairWithHello(t *testing.T, initP, accP *Pairing, tr *hsTransport, key string) (Peer, error, error) {
	t.Helper()
	peer, _, connectErr, acceptErr := hsPair(t, initP, accP, tr, key, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	return peer, connectErr, acceptErr
}

func newInitiatorPairing(t *testing.T, clk *hsClock) (*Pairing, *hsTransport) {
	t.Helper()
	s := newHSSettings(t)
	s.alias = "alpha"
	tr := &hsTransport{}
	return hsNewPairing(t, s, tr, clk), tr
}

func validKeyShape(key string) bool {
	if len(key) != 19 {
		return false
	}
	groups := strings.Split(key, "-")
	if len(groups) != 4 {
		return false
	}
	for _, group := range groups {
		if len(group) != 4 {
			return false
		}
		for _, r := range group {
			if !strings.ContainsRune(crockfordAlphabet, r) {
				return false
			}
		}
	}
	return true
}

// TestOneTimeKeyEncodingZeroVector checks that ten zero bytes encode as
// 0000-0000-0000-0000.
func TestOneTimeKeyEncodingZeroVector(t *testing.T) {
	if got := encodeOneTimeKey([10]byte{}); got != "0000-0000-0000-0000" {
		t.Fatalf("encodeOneTimeKey(zero) = %q, want %q", got, "0000-0000-0000-0000")
	}
}

// TestOneTimeKeyEncodingFormat checks that encoding produces the four-group
// Crockford form deterministically.
func TestOneTimeKeyEncodingFormat(t *testing.T) {
	var ones [10]byte
	for i := range ones {
		ones[i] = 0xff
	}
	if got := encodeOneTimeKey(ones); got != "ZZZZ-ZZZZ-ZZZZ-ZZZZ" {
		t.Fatalf("encodeOneTimeKey(all ones) = %q, want %q", got, "ZZZZ-ZZZZ-ZZZZ-ZZZZ")
	}

	var mixed [10]byte
	for i := range mixed {
		mixed[i] = byte(i*17 + 3)
	}
	got := encodeOneTimeKey(mixed)
	if !validKeyShape(got) {
		t.Fatalf("encodeOneTimeKey(%x) = %q, not four groups of four Crockford chars", mixed, got)
	}
	if again := encodeOneTimeKey(mixed); again != got {
		t.Fatalf("encoding is not deterministic: %q then %q", got, again)
	}
	var other [10]byte
	other[9] = 1
	if encodeOneTimeKey(other) == got {
		t.Fatalf("distinct inputs encoded to the same key %q", got)
	}
}

// TestREQBrokerPairing005_CreateOneTimeKeyReturnsKeyAndExpiry checks that a
// created key has the one-time format, expires in ten minutes and is stored
// once.
func TestREQBrokerPairing005_CreateOneTimeKeyReturnsKeyAndExpiry(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	p := hsNewPairing(t, s, &hsTransport{}, clk)
	now := clk.Now()

	key, expires, shown, err := p.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if !validKeyShape(key) {
		t.Fatalf("key = %q, want four groups of four Crockford Base32 characters", key)
	}
	if want := now.Add(10 * time.Minute); !expires.Equal(want) {
		t.Fatalf("expires = %v, want %v", expires, want)
	}
	if len(shown) != 0 {
		t.Fatalf("shown = %v, want none for an empty advertised list", shown)
	}
	if got := len(p.keys.keys); got != 1 || p.keys.keys[0].key != key {
		t.Fatalf("key table = %+v, want one entry for %q", p.keys.keys, key)
	}
}

// TestREQBrokerPairing005_KeyWorksForConnect checks that a one-time key
// completes a handshake, commits both sides and is consumed.
func TestREQBrokerPairing005_KeyWorksForConnect(t *testing.T) {
	clk := newHSClock()
	initP, tr := newInitiatorPairing(t, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	peer, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, key)
	if connectErr != nil {
		t.Fatalf("Connect: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept: %v", acceptErr)
	}
	if peer.Fingerprint != accP.identity.fingerprint() {
		t.Fatalf("peer fingerprint = %s, want the acceptor", peer.Fingerprint)
	}
	if !accP.IsPeer(initP.identity.fingerprint()) || !initP.IsPeer(accP.identity.fingerprint()) {
		t.Fatal("a successful one-time-key handshake did not commit both sides")
	}
	if got := len(accP.keys.keys); got != 0 {
		t.Fatalf("%d one-time keys survived a successful use", got)
	}
}

// TestREQBrokerPairing006_KeyWorksAtNineMinutes checks that a key still works
// nine minutes after creation.
func TestREQBrokerPairing006_KeyWorksAtNineMinutes(t *testing.T) {
	clk := newHSClock()
	initP, tr := newInitiatorPairing(t, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, expires, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(9 * time.Minute)
	if !clk.Now().Before(expires) {
		t.Fatalf("test clock %v is not before the expiry %v", clk.Now(), expires)
	}
	_, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, key)
	if connectErr != nil {
		t.Fatalf("Connect at nine minutes: %v", connectErr)
	}
	if acceptErr != nil {
		t.Fatalf("Accept at nine minutes: %v", acceptErr)
	}
}

// TestREQBrokerPairing006_KeyExpiredAtExactlyTenMinutes checks that a key is
// already expired at the exact ten-minute instant.
func TestREQBrokerPairing006_KeyExpiredAtExactlyTenMinutes(t *testing.T) {
	clk := newHSClock()
	initP, tr := newInitiatorPairing(t, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(10 * time.Minute)

	_, _, connectErr, acceptErr := hsPair(t, initP, accP, tr, key, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	assertRejectedReason(t, connectErr, ReasonKeyExpired)
	if !strings.Contains(connectErr.Error(), "key expired") {
		t.Fatalf("Connect error = %q, want it to mention key expired", connectErr.Error())
	}
	if acceptErr == nil {
		t.Fatal("Accept succeeded with a key at its exact expiry")
	}
	if len(initP.Peers()) != 0 || len(accP.Peers()) != 0 {
		t.Fatalf("peer tables changed at exact expiry: initiator=%+v acceptor=%+v", initP.Peers(), accP.Peers())
	}
	if got := len(accP.keys.keys); got != 0 {
		t.Fatalf("expired key remains in the table: %d entries", got)
	}
	if got := len(accP.keys.expired); got != 1 {
		t.Fatalf("expired-key records = %d, want 1", got)
	}
}

// TestREQBrokerPairing006_KeyExpiredAtElevenMinutes checks that a key is
// rejected as expired eleven minutes after creation.
func TestREQBrokerPairing006_KeyExpiredAtElevenMinutes(t *testing.T) {
	clk := newHSClock()
	initP, tr := newInitiatorPairing(t, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(11 * time.Minute)

	_, _, connectErr, acceptErr := hsPair(t, initP, accP, tr, key, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	assertRejectedReason(t, connectErr, ReasonKeyExpired)
	if !strings.Contains(connectErr.Error(), "key expired") {
		t.Fatalf("Connect error = %q, want it to mention key expired", connectErr.Error())
	}
	if acceptErr == nil {
		t.Fatal("Accept succeeded with an expired one-time key")
	}
	if len(initP.Peers()) != 0 || len(accP.Peers()) != 0 {
		t.Fatalf("peer tables changed on an expired key: initiator=%+v acceptor=%+v", initP.Peers(), accP.Peers())
	}
	if got := len(accP.keys.keys); got != 0 {
		t.Fatalf("expired key remains in the table: %d entries", got)
	}
	if got := len(accP.keys.expired); got != 1 {
		t.Fatalf("expired-key records = %d, want 1", got)
	}
}

// TestREQBrokerPairing006_ChosenLifetime checks that a key created with a
// chosen lifetime expires exactly that long after generation, with no rounding,
// and then answers KEY_EXPIRED.
func TestREQBrokerPairing006_ChosenLifetime(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, expires, _, err := accP.CreateOneTimeKey(2 * time.Hour)
	if err != nil {
		t.Fatalf("CreateOneTimeKey(2h): %v", err)
	}
	if want := clk.Now().Add(2 * time.Hour); !expires.Equal(want) {
		t.Fatalf("expires = %v, want %v", expires, want)
	}

	first, firstTr := newInitiatorPairing(t, clk)
	clk.Advance(1*time.Hour + 59*time.Minute)
	if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, key); connectErr != nil || acceptErr != nil {
		t.Fatalf("pair at 1h59m: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	second, expires2, _, err := accP.CreateOneTimeKey(2 * time.Hour)
	if err != nil {
		t.Fatalf("CreateOneTimeKey(2h): %v", err)
	}
	if want := clk.Now().Add(2 * time.Hour); !expires2.Equal(want) {
		t.Fatalf("second expires = %v, want %v", expires2, want)
	}
	clk.Advance(2*time.Hour + time.Minute)

	initiator, tr := newInitiatorPairing(t, clk)
	_, _, connectErr, acceptErr := hsPair(t, initiator, accP, tr, second, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	assertRejectedReason(t, connectErr, ReasonKeyExpired)
	if acceptErr == nil {
		t.Fatal("Accept accepted a key at 2h1m of a 2h lifetime")
	}
}

// TestREQBrokerPairing006_LifetimeBounds checks that the longest lifetime is
// accepted, a lifetime above it or below zero is refused with
// ErrInvalidLifetime and generates nothing, and zero selects the default.
func TestREQBrokerPairing006_LifetimeBounds(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, expires, _, err := accP.CreateOneTimeKey(24 * time.Hour)
	if err != nil {
		t.Fatalf("CreateOneTimeKey(24h): %v", err)
	}
	if key == "" {
		t.Fatal("CreateOneTimeKey(24h) generated no key")
	}
	if want := clk.Now().Add(24 * time.Hour); !expires.Equal(want) {
		t.Fatalf("expires = %v, want %v", expires, want)
	}

	for _, lifetime := range []time.Duration{24*time.Hour + time.Second, -time.Minute} {
		before := len(accP.keys.keys)
		got, expires, shown, err := accP.CreateOneTimeKey(lifetime)
		if !errors.Is(err, ErrInvalidLifetime) {
			t.Fatalf("CreateOneTimeKey(%v) error = %v, want ErrInvalidLifetime", lifetime, err)
		}
		if got != "" || !expires.IsZero() || shown != nil {
			t.Fatalf("CreateOneTimeKey(%v) returned key=%q expires=%v shown=%v on refusal", lifetime, got, expires, shown)
		}
		if len(accP.keys.keys) != before {
			t.Fatalf("CreateOneTimeKey(%v) generated a key", lifetime)
		}
	}

	_, expires, _, err = accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey(0): %v", err)
	}
	if want := clk.Now().Add(DefaultOneTimeKeyLifetime); !expires.Equal(want) {
		t.Fatalf("default expires = %v, want %v", expires, want)
	}
}

// TestREQBrokerPairing006_LongKeyStillSingleUse checks that a key with the
// longest lifetime still becomes invalid after one successful pairing.
func TestREQBrokerPairing006_LongKeyStillSingleUse(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(24 * time.Hour)
	if err != nil {
		t.Fatalf("CreateOneTimeKey(24h): %v", err)
	}

	first, firstTr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, key); connectErr != nil || acceptErr != nil {
		t.Fatalf("first use: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	second, secondTr := newInitiatorPairing(t, clk)
	_, _, connectErr, acceptErr := hsPair(t, second, accP, secondTr, key, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if acceptErr == nil {
		t.Fatal("Accept accepted a 24h key for a second use")
	}
	if !accP.IsPeer(first.identity.fingerprint()) {
		t.Fatal("the first successful pairing was lost")
	}
	if accP.IsPeer(second.identity.fingerprint()) {
		t.Fatal("the acceptor committed the second use of a 24h key")
	}
}

// TestREQBrokerPairing006_LongKeyMaxFailures checks that a key with the longest
// lifetime stops after pairing.max_failures failed verifications.
func TestREQBrokerPairing006_LongKeyMaxFailures(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.maxFailures = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(24 * time.Hour)
	if err != nil {
		t.Fatalf("CreateOneTimeKey(24h): %v", err)
	}
	if got := hsBadConfirmAttempt(t, accP, key); !errors.Is(got, ErrPairingRejected) {
		t.Fatalf("failed verification error = %v, want a pairing rejection", got)
	}
	_ = hsRequestAttempt(t, accP, key, ReasonKeyInvalid)
	if got := len(accP.keys.keys); got != 0 {
		t.Fatalf("%d keys remain after the failure cap, want 0", got)
	}
}

// TestREQBrokerPairing007_KeySucceedsOnceThenInvalid checks that a one-time key
// works once and its second use is rejected as invalid.
func TestREQBrokerPairing007_KeySucceedsOnceThenInvalid(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}

	firstInit, firstTr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, firstInit, accP, firstTr, key); connectErr != nil || acceptErr != nil {
		t.Fatalf("first use: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	secondInit, secondTr := newInitiatorPairing(t, clk)
	_, _, connectErr, acceptErr := hsPair(t, secondInit, accP, secondTr, key, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if acceptErr == nil {
		t.Fatal("Accept accepted a one-time key for a second use")
	}
	if accP.IsPeer(secondInit.identity.fingerprint()) {
		t.Fatal("the acceptor committed the second use of a one-time key")
	}
	if !accP.IsPeer(firstInit.identity.fingerprint()) {
		t.Fatal("the first successful pairing was lost")
	}
}

// TestREQBrokerPairing008_NoStaticKeyRejectsArbitraryKey checks that an
// arbitrary key is rejected when no static key is configured.
func TestREQBrokerPairing008_NoStaticKeyRejectsArbitraryKey(t *testing.T) {
	clk := newHSClock()
	initP, tr := newInitiatorPairing(t, clk)
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	_, _, connectErr, acceptErr := hsPair(t, initP, accP, tr, "ARBITRARY-KEY", nil)
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if acceptErr == nil {
		t.Fatal("Accept accepted an arbitrary key without a static key configured")
	}
	if len(initP.Peers()) != 0 || len(accP.Peers()) != 0 {
		t.Fatalf("peer tables changed on a rejected key: initiator=%+v acceptor=%+v", initP.Peers(), accP.Peers())
	}
}

// TestREQBrokerPairing009_StaticKeyRepeatedUses checks that the static key can
// pair repeatedly.
func TestREQBrokerPairing009_StaticKeyRepeatedUses(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < 2; i++ {
		initP, tr := newInitiatorPairing(t, clk)
		if _, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
			t.Fatalf("use %d: Connect=%v Accept=%v", i, connectErr, acceptErr)
		}
	}
	if got := len(accP.Peers()); got != 2 {
		t.Fatalf("acceptor peers = %d, want 2 after two static-key uses", got)
	}
}

// TestREQBrokerPairing009_StaticKeyNotExpired checks that the static key still
// works after eleven minutes.
func TestREQBrokerPairing009_StaticKeyNotExpired(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	init1, tr1 := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, init1, accP, tr1, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("first use: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	clk.Advance(11 * time.Minute)

	init2, tr2 := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, init2, accP, tr2, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("use after eleven minutes: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if !accP.IsPeer(init2.identity.fingerprint()) {
		t.Fatal("the static key stopped working after eleven minutes")
	}
}

// TestLookupAtRequestReadsStaticKeyOutsideTableLock checks that the static key
// is read without holding the key table lock.
func TestLookupAtRequestReadsStaticKeyOutsideTableLock(t *testing.T) {
	ni := makeSeq(1, nonceLength)
	fp, _ := hsKey(t)
	const key = "STATIC-KEY"
	now := time.Date(2026, 11, 18, 12, 0, 30, 0, time.UTC)

	t.Run("matching static key", func(t *testing.T) {
		table := &keyTable{}
		heldWhileReading := false
		staticKey := func() string {
			if table.mu.TryLock() {
				table.mu.Unlock()
			} else {
				heldWhileReading = true
			}
			return key
		}

		match, found, err := table.lookupAtRequest(ni, computeHint([]byte(key), ni, fp), fp, now, "192.0.2.1/32", 10, staticKey)
		if err != nil || !found || match.key != key {
			t.Fatalf("lookup = (%+v, found=%v, err=%v), want the static key", match, found, err)
		}
		if heldWhileReading {
			t.Fatal("lookupAtRequest read the static key while holding keys.mu")
		}
		if table.attempts.total != 0 || len(table.attempts.bySource) != 0 {
			t.Fatalf("a static-key match was counted: total=%d sources=%v", table.attempts.total, table.attempts.bySource)
		}
	})

	t.Run("unmatched key", func(t *testing.T) {
		table := &keyTable{}
		heldWhileReading := false
		staticKey := func() string {
			if table.mu.TryLock() {
				table.mu.Unlock()
			} else {
				heldWhileReading = true
			}
			return key
		}

		_, found, err := table.lookupAtRequest(ni, computeHint([]byte("OTHER-KEY"), ni, fp), fp, now, "192.0.2.1/32", 10, staticKey)
		if found || err == nil {
			t.Fatalf("lookup = (found=%v, err=%v), want a rejection", found, err)
		}
		if heldWhileReading {
			t.Fatal("lookupAtRequest read the static key while holding keys.mu")
		}
		if table.attempts.total != 1 || table.attempts.bySource["192.0.2.1/32"] != 1 {
			t.Fatalf("an unmatched request was not counted once: total=%d sources=%v", table.attempts.total, table.attempts.bySource)
		}
	})
}

// TestUndoAttemptIgnoresARolledWindow checks that undoing a tentative attempt
// leaves a later minute's window untouched.
func TestUndoAttemptIgnoresARolledWindow(t *testing.T) {
	ni := makeSeq(2, nonceLength)
	fp, _ := hsKey(t)
	const key = "STATIC-KEY"
	const source = "192.0.2.1/32"
	const other = "198.51.100.7/32"
	now := time.Date(2026, 11, 18, 12, 0, 30, 0, time.UTC)
	next := now.Truncate(time.Minute).Add(time.Minute)

	table := &keyTable{}
	staticKey := func() string {
		table.mu.Lock()
		table.attempts = attemptWindow{minute: next, total: 1, bySource: map[string]int{other: 1}}
		table.mu.Unlock()
		return key
	}

	match, found, err := table.lookupAtRequest(ni, computeHint([]byte(key), ni, fp), fp, now, source, 10, staticKey)
	if err != nil || !found || match.key != key {
		t.Fatalf("lookup = (%+v, found=%v, err=%v), want the static key", match, found, err)
	}

	table.mu.Lock()
	minute := table.attempts.minute
	total := table.attempts.total
	theOther := table.attempts.bySource[other]
	sources := len(table.attempts.bySource)
	table.mu.Unlock()
	if !minute.Equal(next) {
		t.Fatalf("window minute = %v, want %v", minute, next)
	}
	if total != 1 || theOther != 1 || sources != 1 {
		t.Fatalf("the undo changed the next minute's window: total=%d other=%d sources=%d", total, theOther, sources)
	}
}

// TestREQBrokerPairing025_OnlyOneTimeKeysAreGenerated checks that generated
// keys differ, use the one-time format and never equal the static key.
func TestREQBrokerPairing025_OnlyOneTimeKeysAreGenerated(t *testing.T) {
	clk := newHSClock()
	const static = "STATIC-KEY-UNIQUE-SENTINEL"
	accS := newHSSettings(t)
	accS.staticKey = static
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	first, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("first CreateOneTimeKey: %v", err)
	}
	second, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("second CreateOneTimeKey: %v", err)
	}
	if first == second {
		t.Fatalf("two generations produced the same key %q", first)
	}
	for _, key := range []string{first, second} {
		if !validKeyShape(key) {
			t.Fatalf("generated key %q is not in the one-time format", key)
		}
		if key == static {
			t.Fatalf("generated key equals the preset static key")
		}
	}
	if got := len(accP.keys.keys); got != 2 {
		t.Fatalf("key table has %d entries, want 2 one-time keys", got)
	}
}

// TestREQBrokerPairing025_NoReusableKeyOnDisk checks that neither the static
// key nor a generated key is written into the data directory.
func TestREQBrokerPairing025_NoReusableKeyOnDisk(t *testing.T) {
	clk := newHSClock()
	const static = "STATIC-SECRET-7Q4Z-DO-NOT-PERSIST"
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = static
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	oneTime, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}

	initP, tr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, static); connectErr != nil || acceptErr != nil {
		t.Fatalf("static-key handshake: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	assertDirDoesNotContain(t, accS.dataDir, static)
	assertDirDoesNotContain(t, accS.dataDir, oneTime)
}

func assertDirDoesNotContain(t *testing.T, dir, needle string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if bytes.Contains(data, []byte(needle)) {
			return fmt.Errorf("%s contains %q", path, needle)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestREQBrokerPairing028_ShownAddressesOrderAndFormat checks that shown
// addresses are the direct and relay ones, in order, in hostname(address) form.
func TestREQBrokerPairing028_ShownAddressesOrderAndFormat(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.hostname = "nodeA"
	setAdvertised(s,
		direct("192.0.2.20:17443"),
		config.AdvertisedAddr{Kind: "relay", Addr: "relay.example:17443"},
		direct(""),
		direct("[2001:db8::1]:17443"),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay://Relay.Example:17444/0123456789ABCDEFGHJKMNPQRSTVWXYZ"},
	)
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	key, _, shown, err := p.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	want := []string{
		"nodeA(192.0.2.20:17443)",
		"nodeA([2001:db8::1]:17443)",
		"nodeA(relay://relay.example:17444/0123456789abcdefghjkmnpqrstvwxyz)",
	}
	if len(shown) != len(want) {
		t.Fatalf("shown = %v, want %v", shown, want)
	}
	for i := range want {
		if shown[i] != want[i] {
			t.Fatalf("shown[%d] = %q, want %q", i, shown[i], want[i])
		}
	}
	if strings.Contains(key, "192.0.2.20") || strings.Contains(key, "2001:db8") {
		t.Fatalf("key %q embeds an address", key)
	}
}

// TestREQEmbeddedBroker021_PairingKeyCarriesPort443 checks that a one-time key
// shows a relay address with port 443, the port included.
func TestREQEmbeddedBroker021_PairingKeyCarriesPort443(t *testing.T) {
	const id = "0123456789abcdefghjkmnpqrstvwxyz"
	clk := newHSClock()
	s := newHSSettings(t)
	s.hostname = "nodeA"
	setAdvertised(s, config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay://127.0.0.1:443/" + id})
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	_, _, shown, err := p.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	want := "nodeA(relay://127.0.0.1:443/" + id + ")"
	if len(shown) != 1 || shown[0] != want {
		t.Fatalf("shown = %v, want [%q]", shown, want)
	}
}

// TestREQBrokerPairing028_EmptyAdvertisedWhileListening checks that a key is
// still created with an empty shown list when listening with no advertised
// address.
func TestREQBrokerPairing028_EmptyAdvertisedWhileListening(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.listen = "127.0.0.1:17443"
	setAdvertised(s)
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	key, expires, shown, err := p.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if key == "" || expires.IsZero() {
		t.Fatalf("key=%q expires=%v, want a generated key while listening", key, expires)
	}
	if len(shown) != 0 {
		t.Fatalf("shown = %v, want an empty list", shown)
	}
}

// TestREQBrokerPairing032_DeletedStaticKeyStopsNextHandshake checks that
// deleting the static key rejects the next handshake without removing an
// existing peer.
func TestREQBrokerPairing032_DeletedStaticKeyStopsNextHandshake(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "OLD-STATIC"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	first, firstTr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, "OLD-STATIC"); connectErr != nil || acceptErr != nil {
		t.Fatalf("first handshake: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	setStaticKey(accS, "")

	second, secondTr := newInitiatorPairing(t, clk)
	_, _, connectErr, acceptErr := hsPair(t, second, accP, secondTr, "OLD-STATIC", nil)
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if acceptErr == nil {
		t.Fatal("Accept succeeded after the static key was deleted")
	}
	if accP.IsPeer(second.identity.fingerprint()) {
		t.Fatal("the acceptor committed a handshake that used the deleted key")
	}
	if !accP.IsPeer(first.identity.fingerprint()) {
		t.Fatal("deleting the static key removed an existing peer")
	}
}

// TestREQBrokerPairing033_RotatedStaticKeyAcceptsOnlyNewValue checks that after
// rotation the old value is rejected and the new one pairs.
func TestREQBrokerPairing033_RotatedStaticKeyAcceptsOnlyNewValue(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "OLD-STATIC"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	first, firstTr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, "OLD-STATIC"); connectErr != nil || acceptErr != nil {
		t.Fatalf("handshake with the old key: Connect=%v Accept=%v", connectErr, acceptErr)
	}

	setStaticKey(accS, "NEW-STATIC")

	stale, staleTr := newInitiatorPairing(t, clk)
	_, _, connectErr, acceptErr := hsPair(t, stale, accP, staleTr, "OLD-STATIC", nil)
	assertRejectedReason(t, connectErr, ReasonKeyInvalid)
	if acceptErr == nil {
		t.Fatal("Accept accepted the rotated-away static key")
	}
	if accP.IsPeer(stale.identity.fingerprint()) {
		t.Fatal("the acceptor committed a handshake that used the old key")
	}
	if !accP.IsPeer(first.identity.fingerprint()) {
		t.Fatal("rotating the static key removed an existing peer")
	}

	fresh, freshTr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, fresh, accP, freshTr, "NEW-STATIC"); connectErr != nil || acceptErr != nil {
		t.Fatalf("handshake with the new key: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if !accP.IsPeer(fresh.identity.fingerprint()) {
		t.Fatal("the acceptor did not commit a handshake with the new key")
	}
}

// TestREQBrokerPairing036_CreateKeyFailsWhenNotListening checks that
// CreateOneTimeKey returns ErrNotListening and generates no key when the listen
// address is empty.
func TestREQBrokerPairing036_CreateKeyFailsWhenNotListening(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.listen = ""
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	key, expires, shown, err := p.CreateOneTimeKey(0)
	if !errors.Is(err, ErrNotListening) {
		t.Fatalf("CreateOneTimeKey error = %v, want ErrNotListening", err)
	}
	if key != "" || !expires.IsZero() || shown != nil {
		t.Fatalf("CreateOneTimeKey returned key=%q expires=%v shown=%v on failure", key, expires, shown)
	}
	if got := len(p.keys.keys); got != 0 {
		t.Fatalf("%d keys were generated while not listening", got)
	}
}

func assertRejectedReason(t *testing.T, err error, want RejectReason) {
	t.Helper()
	if !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("error = %v, want a pairing rejection", err)
	}
	var pairErr *PairingError
	if !errors.As(err, &pairErr) {
		t.Fatalf("error = %v, want a *PairingError", err)
	}
	if pairErr.Reason != want {
		t.Fatalf("reject reason = %v, want %v", pairErr.Reason, want)
	}
}

// TestREQBrokerPairing006_NineMinutesSucceedsElevenMinutesExpired checks that a
// key works at nine minutes and answers KEY_EXPIRED at eleven without changing
// either peer table.
func TestREQBrokerPairing006_NineMinutesSucceedsElevenMinutesExpired(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	firstKey, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	first, firstTr := newInitiatorPairing(t, clk)
	clk.Advance(9 * time.Minute)
	if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, firstKey); connectErr != nil || acceptErr != nil {
		t.Fatalf("pair at nine minutes: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	before := accP.Peers()
	if len(before) != 1 {
		t.Fatalf("peer table after the first pairing = %d entries, want 1", len(before))
	}

	secondKey, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(11 * time.Minute)
	second, secondTr := newInitiatorPairing(t, clk)
	_, _, connectErr, acceptErr := hsPair(t, second, accP, secondTr, secondKey, func(ctx context.Context, raw PairConn) error {
		return hsSendHello(raw)
	})
	assertRejectedReason(t, connectErr, ReasonKeyExpired)
	var pairErr *PairingError
	if !errors.As(acceptErr, &pairErr) || pairErr.Reason != ReasonKeyExpired {
		t.Fatalf("Accept error = %v, want reason %v", acceptErr, ReasonKeyExpired)
	}
	if len(second.Peers()) != 0 {
		t.Fatalf("initiator table = %+v, want empty", second.Peers())
	}
	after := accP.Peers()
	if len(after) != len(before) || after[0].Fingerprint != before[0].Fingerprint {
		t.Fatalf("acceptor table = %+v, want the previous %+v", after, before)
	}
}

// TestREQBrokerPairing006_ExpiredRecordDroppedAfter24Hours checks that an
// expired-key record answers KEY_EXPIRED until 24 hours after expiry and is
// dropped at the cutoff.
func TestREQBrokerPairing006_ExpiredRecordDroppedAfter24Hours(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(10*time.Minute + expiredKeyRetention - time.Second)
	_ = hsRequestAttempt(t, accP, key, ReasonKeyExpired)

	clk.Advance(time.Second)
	_ = hsRequestAttempt(t, accP, key, ReasonKeyInvalid)
	if got := len(accP.keys.expired); got != 0 {
		t.Fatalf("expired-key records = %d, want 0 after the cutoff", got)
	}
}

// TestREQBrokerPairing006_UnknownLookupTagStillKeyInvalid checks that an
// unknown lookup tag answers KEY_INVALID even while an expired record is held.
func TestREQBrokerPairing006_UnknownLookupTagStillKeyInvalid(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if _, _, _, err := accP.CreateOneTimeKey(0); err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(11 * time.Minute)
	if _, _, _, err := accP.CreateOneTimeKey(0); err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if len(accP.keys.keys) != 1 || len(accP.keys.expired) != 1 {
		t.Fatalf("table state: %d unexpired, %d expired, want 1 and 1", len(accP.keys.keys), len(accP.keys.expired))
	}
	_ = hsRequestAttempt(t, accP, "ZZZZ-ZZZZ-ZZZZ-ZZZZ", ReasonKeyInvalid)

	freshS := newHSSettings(t)
	freshS.alias = "beta"
	freshP := hsNewPairing(t, freshS, &hsTransport{}, clk)
	_ = hsRequestAttempt(t, freshP, "ZZZZ-ZZZZ-ZZZZ-ZZZZ", ReasonKeyInvalid)
}

// TestREQBrokerPairing006_ExpiredHitsNotCounted checks that a hit on an expired
// record answers KEY_EXPIRED without counting toward the per-minute limit.
func TestREQBrokerPairing006_ExpiredHitsNotCounted(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(11 * time.Minute)
	for i := 0; i < 3; i++ {
		_ = hsRequestAttempt(t, accP, key, ReasonKeyExpired)
	}
	if got := accP.keys.attempts.total; got != 0 {
		t.Fatalf("attempt counter = %d after expired hits, want 0", got)
	}

	_ = hsRequestAttempt(t, accP, "WRNG-WRNG-WRNG-WRNG", ReasonKeyInvalid)
	_ = hsRequestAttempt(t, accP, "WRNG-WRNG-WRNG-WRNG", ReasonTryLater)

	// An expired key is still answered with KEY_EXPIRED when the counter is
	// full; a lookup placed after the limit check would answer TRY_LATER.
	_ = hsRequestAttempt(t, accP, key, ReasonKeyExpired)
}

// TestREQBrokerPairing006_UsedAndDiscardedKeysAreNotExpired checks that a key
// removed by use or by the verification-failure limit becomes no expired-key
// record.
func TestREQBrokerPairing006_UsedAndDiscardedKeysAreNotExpired(t *testing.T) {
	t.Run("used", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}
		first, firstTr := newInitiatorPairing(t, clk)
		if _, connectErr, acceptErr := pairWithHello(t, first, accP, firstTr, key); connectErr != nil || acceptErr != nil {
			t.Fatalf("first use: Connect=%v Accept=%v", connectErr, acceptErr)
		}

		clk.Advance(11 * time.Minute)
		_ = hsRequestAttempt(t, accP, key, ReasonKeyInvalid)
		if got := len(accP.keys.expired); got != 0 {
			t.Fatalf("expired-key records = %d for a used key, want 0", got)
		}
	})

	t.Run("verification failure", func(t *testing.T) {
		clk := newHSClock()
		accS := newHSSettings(t)
		accS.alias = "beta"
		accS.maxFailures = 1
		accP := hsNewPairing(t, accS, &hsTransport{}, clk)

		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey: %v", err)
		}

		initiatorFP, initiatorPub := hsKey(t)
		aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
		acceptErr := make(chan error, 1)
		go func() { acceptErr <- accP.Accept(bConn) }()

		ni := makeSeq(0, nonceLength)
		hsManualChallenge(t, aConn, initiatorFP, ni, key)
		if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: make([]byte, proofLength)}); err != nil {
			t.Fatalf("send bad PairConfirm: %v", err)
		}
		if _, _, err := receiveWithTimeout(aConn); err != nil {
			t.Fatalf("receive the reply to PairConfirm: %v", err)
		}
		var pairErr *PairingError
		if err := awaitAccept(acceptErr); !errors.As(err, &pairErr) || pairErr.Reason != ReasonVerificationFailed {
			t.Fatalf("Accept error = %v, want reason %v", err, ReasonVerificationFailed)
		}

		clk.Advance(11 * time.Minute)
		_ = hsRequestAttempt(t, accP, key, ReasonKeyInvalid)
		if got := len(accP.keys.expired); got != 0 {
			t.Fatalf("expired-key records = %d for a discarded key, want 0", got)
		}
	})
}

// TestREQBrokerPairing006_ExpiredRecordLimit checks that expired-key records
// are capped at maxExpiredKeyRecords, dropping the earliest cutoff.
func TestREQBrokerPairing006_ExpiredRecordLimit(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	keys := make([]string, 0, maxExpiredKeyRecords+1)
	for i := 0; i < maxExpiredKeyRecords+1; i++ {
		key, _, _, err := accP.CreateOneTimeKey(0)
		if err != nil {
			t.Fatalf("CreateOneTimeKey %d: %v", i, err)
		}
		keys = append(keys, key)
		clk.Advance(time.Second)
	}
	clk.Advance(11 * time.Minute)

	_ = hsRequestAttempt(t, accP, keys[0], ReasonKeyInvalid)
	if got := len(accP.keys.expired); got != maxExpiredKeyRecords {
		t.Fatalf("expired-key records = %d, want %d", got, maxExpiredKeyRecords)
	}
	_ = hsRequestAttempt(t, accP, keys[1], ReasonKeyExpired)
	_ = hsRequestAttempt(t, accP, keys[len(keys)-1], ReasonKeyExpired)
}

// TestREQBrokerPairing006_KeyExpiresBetweenRequestAndConfirm checks that a key
// expiring between PairRequest and PairConfirm is rejected as KEY_EXPIRED.
func TestREQBrokerPairing006_KeyExpiresBetweenRequestAndConfirm(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	clk.Advance(10*time.Minute - time.Second)

	initiatorFP, initiatorPub := hsKey(t)
	aConn, bConn := hsConnPairFor(initiatorFP, initiatorPub, accP.identity.fingerprint(), accP.identity.publicKey())
	acceptErr := make(chan error, 1)
	go func() { acceptErr <- accP.Accept(bConn) }()

	ni := makeSeq(0, nonceLength)
	nr := hsManualChallenge(t, aConn, initiatorFP, ni, key)
	clk.Advance(2 * time.Second)

	proof := initiatorProof([]byte(key), ni, nr, initiatorFP, accP.identity.fingerprint())
	if err := hsSendProto(aConn, kindPairConfirm, &pairingpb.PairConfirm{Proof: proof}); err != nil {
		t.Fatalf("send PairConfirm: %v", err)
	}
	kind, payload, err := receiveWithTimeout(aConn)
	if err != nil {
		t.Fatalf("receive the reply to PairConfirm: %v", err)
	}
	if kind != kindPairReject {
		t.Fatalf("frame after PairConfirm = %d, want PairReject", kind)
	}
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		t.Fatalf("decode PairReject: %v", err)
	}
	if got, ok := rejectReasonFromPB(reject.GetReason()); !ok || got != ReasonKeyExpired {
		t.Fatalf("reject reason = %v, want %v", reject.GetReason(), ReasonKeyExpired)
	}

	var pairErr *PairingError
	if err := awaitAccept(acceptErr); !errors.As(err, &pairErr) || pairErr.Reason != ReasonKeyExpired {
		t.Fatalf("Accept error = %v, want reason %v", err, ReasonKeyExpired)
	}
	var failed *config.Event
	for _, e := range accS.recorded() {
		if e.Event == config.EventPairingFailed {
			ev := e
			failed = &ev
		}
	}
	if failed == nil || failed.Detail != auditReasonKeyExpired {
		t.Fatalf("last pairing_failed audit = %+v, want detail %q", failed, auditReasonKeyExpired)
	}
	if len(accP.Peers()) != 0 {
		t.Fatalf("acceptor table = %+v, want empty", accP.Peers())
	}
}

const (
	relaySourceR1 = "relay://r1.example:17444"
	relaySourceR2 = "relay://r2.example:17444"
)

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

const relayTestRendezvousID = "0123456789abcdefghjkmnpqrstvwxyz"

// TestOneTimeKeyNotListeningWithoutRelayRegistration checks that an empty listen
// address without a relay registration is still ErrNotListening and adds no key.
func TestOneTimeKeyNotListeningWithoutRelayRegistration(t *testing.T) {
	cases := []struct {
		name    string
		install func(*Pairing)
	}{
		{"no query", func(*Pairing) {}},
		{"query false", func(p *Pairing) { p.SetRelayRegistered(func() bool { return false }) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			s := newHSSettings(t)
			s.listen = ""
			p := hsNewPairing(t, s, &hsTransport{}, clk)
			tc.install(p)

			key, expires, shown, err := p.CreateOneTimeKey(0)
			if !errors.Is(err, ErrNotListening) {
				t.Fatalf("CreateOneTimeKey error = %v, want ErrNotListening", err)
			}
			if key != "" || !expires.IsZero() || shown != nil {
				t.Fatalf("CreateOneTimeKey returned key=%q expires=%v shown=%v on failure", key, expires, shown)
			}
			if got := len(p.keys.keys); got != 0 {
				t.Fatalf("%d keys were generated while not listening", got)
			}
		})
	}
}

// TestOneTimeKeyNotListeningWithRelayRegistration checks that a held relay
// registration lets an unlistening Broker create a key and shows the relay items
// only, in order and canonical.
func TestOneTimeKeyNotListeningWithRelayRegistration(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.listen = ""
	s.hostname = "remote"
	canonical := relayaddr.Format("relay.example:17444", relayTestRendezvousID)
	setAdvertised(s,
		direct("192.0.2.20:17443"),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "RELAY://Relay.Example:17444/" + strings.ToUpper(relayTestRendezvousID)},
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay.example:17444"},
		config.AdvertisedAddr{Kind: "future", Addr: "x.example:17443"},
	)
	p := hsNewPairing(t, s, &hsTransport{}, clk)
	p.SetRelayRegistered(func() bool { return true })

	key, expires, shown, err := p.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if !validKeyShape(key) {
		t.Fatalf("key = %q, want four groups of four Crockford Base32 characters", key)
	}
	if expires.IsZero() {
		t.Fatal("expires is zero, want a one-time key expiry")
	}
	want := []string{"remote(" + canonical + ")"}
	if len(shown) != len(want) {
		t.Fatalf("shown = %v, want %v", shown, want)
	}
	for i := range want {
		if shown[i] != want[i] {
			t.Fatalf("shown[%d] = %q, want %q", i, shown[i], want[i])
		}
	}
	if got := len(p.keys.keys); got != 1 || p.keys.keys[0].key != key {
		t.Fatalf("key table = %+v, want one entry for %q", p.keys.keys, key)
	}
}

// TestOneTimeKeyListeningShowsDirectAndRelay checks that a listening Broker
// shows its direct and relay items in list order, skipping the items that are
// not showable, and never consults the relay query.
func TestOneTimeKeyListeningShowsDirectAndRelay(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.hostname = "nodeA"
	canonical := relayaddr.Format("relay.example:17444", relayTestRendezvousID)
	setAdvertised(s,
		direct("192.0.2.20:17443"),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "RELAY://Relay.Example:17444/" + relayTestRendezvousID},
		direct(""),
		config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: "relay.example:17444"},
		config.AdvertisedAddr{Kind: "future", Addr: "x.example:17443"},
		direct("[2001:db8::1]:17443"),
	)
	p := hsNewPairing(t, s, &hsTransport{}, clk)
	p.SetRelayRegistered(func() bool {
		t.Fatal("the relay query was consulted while the Broker listens")
		return false
	})

	_, _, shown, err := p.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	want := []string{
		"nodeA(192.0.2.20:17443)",
		"nodeA(" + canonical + ")",
		"nodeA([2001:db8::1]:17443)",
	}
	if len(shown) != len(want) {
		t.Fatalf("shown = %v, want %v", shown, want)
	}
	for i := range want {
		if shown[i] != want[i] {
			t.Fatalf("shown[%d] = %q, want %q", i, shown[i], want[i])
		}
	}
}

// TestREQBrokerPairing065_RelayAddressesFirstWithoutReachableDirect checks that
// a listening Broker with no directly reachable direct address shows its relay
// addresses first, in list order, then its direct addresses, in list order, and
// keeps the advertised list's order otherwise (REQ-broker-pairing-065).
func TestREQBrokerPairing065_RelayAddressesFirstWithoutReachableDirect(t *testing.T) {
	t.Parallel()
	canonical1 := relayaddr.Format("relay1.example:17444", relayTestRendezvousID)
	canonical2 := relayaddr.Format("relay2.example:17444", relayTestRendezvousID)
	relay1 := config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: canonical1}
	relay2 := config.AdvertisedAddr{Kind: config.AdvertisedKindRelay, Addr: canonical2}
	shown := func(addr string) string { return "nodeA(" + addr + ")" }

	nonReachable := []struct{ name, addr string }{
		{"private 10.0.0.0/8", "10.0.0.5:17443"},
		{"private 172.16.0.0/12", "172.20.5.5:17443"},
		{"private 192.168.0.0/16", "192.168.1.10:17443"},
		{"loopback", "127.0.0.1:17443"},
		{"link-local", "169.254.10.1:17443"},
		{"unique-local IPv6", "[fd00::1]:17443"},
		{"shared address space 100.64.0.0/10", "100.64.10.1:17443"},
		{"IPv4-mapped private", "[::ffff:192.168.1.10]:17443"},
		{"localhost", "localhost:17443"},
		{"single-label name", "host1:17443"},
		{"name under .localhost", "host1.localhost:17443"},
		{"name under .local", "host1.local:17443"},
		{"name under .home.arpa", "host1.home.arpa:17443"},
		{"upper case and trailing dot", "HOST1.LOCAL.:17443"},
	}

	type pairKeyCase struct {
		name       string
		noListen   bool
		advertised []config.AdvertisedAddr
		want       []string
	}
	cases := make([]pairKeyCase, 0, len(nonReachable)+4)
	for _, nr := range nonReachable {
		second := "10.9.9.9:17443"
		cases = append(cases, pairKeyCase{
			name:       "no reachable direct: " + nr.name,
			advertised: []config.AdvertisedAddr{direct(nr.addr), relay1, direct(second), relay2},
			want: []string{
				shown(canonical1),
				shown(canonical2),
				shown(nr.addr),
				shown(second),
			},
		})
	}
	cases = append(cases,
		pairKeyCase{
			name:       "one globally routable IP keeps the list order",
			advertised: []config.AdvertisedAddr{direct("192.168.1.10:17443"), relay1, direct("93.184.216.34:17443"), relay2},
			want: []string{
				shown("192.168.1.10:17443"),
				shown(canonical1),
				shown("93.184.216.34:17443"),
				shown(canonical2),
			},
		},
		pairKeyCase{
			name:       "one non-local domain keeps the list order",
			advertised: []config.AdvertisedAddr{direct("192.168.1.10:17443"), relay1, direct("host1.example.test:17443"), relay2},
			want: []string{
				shown("192.168.1.10:17443"),
				shown(canonical1),
				shown("host1.example.test:17443"),
				shown(canonical2),
			},
		},
		pairKeyCase{
			name:       "a globally routable IP before a non-reachable direct keeps the list order",
			advertised: []config.AdvertisedAddr{direct("93.184.216.34:17443"), relay1, direct("192.168.1.10:17443"), relay2},
			want: []string{
				shown("93.184.216.34:17443"),
				shown(canonical1),
				shown("192.168.1.10:17443"),
				shown(canonical2),
			},
		},
		pairKeyCase{
			name:       "no showable relay keeps the list order",
			advertised: []config.AdvertisedAddr{direct("10.0.0.5:17443"), {Kind: config.AdvertisedKindRelay, Addr: "relay1.example:17444"}, direct("192.168.1.10:17443")},
			want:       []string{shown("10.0.0.5:17443"), shown("192.168.1.10:17443")},
		},
		pairKeyCase{
			name:       "does not listen shows relay items only",
			noListen:   true,
			advertised: []config.AdvertisedAddr{direct("10.0.0.5:17443"), relay1, relay2},
			want:       []string{shown(canonical1), shown(canonical2)},
		},
	)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newHSClock()
			s := newHSSettings(t)
			s.hostname = "nodeA"
			if tc.noListen {
				s.listen = ""
			}
			setAdvertised(s, tc.advertised...)
			p := hsNewPairing(t, s, &hsTransport{}, clk)
			if tc.noListen {
				p.SetRelayRegistered(func() bool { return true })
			} else {
				p.SetRelayRegistered(func() bool {
					t.Fatal("the relay query was consulted while the Broker listens")
					return false
				})
			}

			_, _, got, err := p.CreateOneTimeKey(0)
			if err != nil {
				t.Fatalf("CreateOneTimeKey: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("shown = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("shown[%d] = %q, want %q (shown %v)", i, got[i], tc.want[i], got)
				}
			}
		})
	}
}

// TestOneTimeKeyRelayQueryRunsWithoutLock checks that CreateOneTimeKey calls the
// relay query with none of the pairing locks held.
func TestOneTimeKeyRelayQueryRunsWithoutLock(t *testing.T) {
	clk := newHSClock()
	s := newHSSettings(t)
	s.listen = ""
	p := hsNewPairing(t, s, &hsTransport{}, clk)

	var relayLockHeld, keyLockHeld, peerLockHeld bool
	p.SetRelayRegistered(func() bool {
		if !p.relayMu.TryLock() {
			relayLockHeld = true
		} else {
			p.relayMu.Unlock()
		}
		if !p.keys.mu.TryLock() {
			keyLockHeld = true
		} else {
			p.keys.mu.Unlock()
		}
		if !p.peers.mu.TryLock() {
			peerLockHeld = true
		} else {
			p.peers.mu.Unlock()
		}
		return true
	})
	if _, _, _, err := p.CreateOneTimeKey(0); err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	if relayLockHeld {
		t.Error("the relay query ran while relayMu was held")
	}
	if keyLockHeld {
		t.Error("the relay query ran while keys.mu was held")
	}
	if peerLockHeld {
		t.Error("the relay query ran while peers.mu was held")
	}
}

// TestRateLimitOrderingOneTimeKeyAfterCounterExhausted checks that a valid
// one-time key is accepted after the per-minute limit is exhausted.
func TestRateLimitOrderingOneTimeKeyAfterCounterExhausted(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttempt(t, accP, "no-such-key", ReasonKeyInvalid); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("exhausting request error = %v", err)
	}

	key, _, _, err := accP.CreateOneTimeKey(0)
	if err != nil {
		t.Fatalf("CreateOneTimeKey: %v", err)
	}
	initP, tr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, key); connectErr != nil || acceptErr != nil {
		t.Fatalf("valid one-time key after the attempt limit: Connect=%v Accept=%v", connectErr, acceptErr)
	}
	if !accP.IsPeer(initP.identity.fingerprint()) {
		t.Fatal("the acceptor did not commit a valid one-time key after the attempt limit")
	}
}

// TestRateLimitOrderingStaticKeyHitsAreNotCounted checks that static-key hits
// are not counted and keep working past the per-minute limit.
func TestRateLimitOrderingStaticKeyHitsAreNotCounted(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	const uses = 3
	for i := 0; i < uses; i++ {
		initP, tr := newInitiatorPairing(t, clk)
		if _, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
			t.Fatalf("static-key use %d above the attempt limit: Connect=%v Accept=%v", i+1, connectErr, acceptErr)
		}
	}
	if got := len(accP.Peers()); got != uses {
		t.Fatalf("acceptor peers = %d, want %d", got, uses)
	}
	if got := accP.keys.attempts.total; got != 0 {
		t.Fatalf("static-key hits counted %d attempts, want 0", got)
	}
}

// TestRateLimitTryLaterIsNotCounted checks that a try-later rejection is not
// counted as an attempt.
func TestRateLimitTryLaterIsNotCounted(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = ""
	accS.maxAttempts = 1
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonKeyInvalid, "198.51.100.5:1000"); !errors.Is(err, ErrPairingRejected) {
		t.Fatalf("first request error = %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := hsRequestAttemptFrom(t, accP, "bad-key", ReasonTryLater, "198.51.100.5:1001"); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("rate-limited request %d error = %v", i+1, err)
		}
	}
	if got := accP.keys.attempts.total; got != 1 {
		t.Fatalf("attempt total = %d, want 1: try-later rejections were counted", got)
	}
	if got := accP.keys.attempts.bySource["198.51.100.5/32"]; got != 1 {
		t.Fatalf("source attempts = %d, want 1: try-later rejections were counted", got)
	}
}

// TestRateLimitOrderingStaticKeySurvivesVerificationFailures checks that the
// static key still pairs after more verification failures than maxFailures.
func TestRateLimitOrderingStaticKeySurvivesVerificationFailures(t *testing.T) {
	clk := newHSClock()
	accS := newHSSettings(t)
	accS.alias = "beta"
	accS.staticKey = "STATIC-KEY"
	accS.maxFailures = 2
	accS.maxAttempts = 10
	accP := hsNewPairing(t, accS, &hsTransport{}, clk)

	for i := 0; i < accS.maxFailures+1; i++ {
		if err := hsBadConfirmAttempt(t, accP, "STATIC-KEY"); !errors.Is(err, ErrPairingRejected) {
			t.Fatalf("bad proof %d error = %v, want a rejection", i+1, err)
		}
	}

	initP, tr := newInitiatorPairing(t, clk)
	if _, connectErr, acceptErr := pairWithHello(t, initP, accP, tr, "STATIC-KEY"); connectErr != nil || acceptErr != nil {
		t.Fatalf("static key after %d verification failures: Connect=%v Accept=%v", accS.maxFailures+1, connectErr, acceptErr)
	}
	if !accP.IsPeer(initP.identity.fingerprint()) {
		t.Fatal("the static key stopped working after mi verification failures")
	}
}

type stubSettings struct {
	*hsSettings
	aliasErr       error
	listenErr      error
	advErr         error
	hostErr        error
	maxFailuresErr error
	maxAttemptsErr error
}

func (s *stubSettings) Alias() (string, error) {
	if s.aliasErr != nil {
		return "", s.aliasErr
	}
	return s.hsSettings.Alias()
}

func (s *stubSettings) ListenAddress() (string, error) {
	if s.listenErr != nil {
		return "", s.listenErr
	}
	return s.hsSettings.ListenAddress()
}

func (s *stubSettings) Advertised() ([]config.AdvertisedAddr, error) {
	if s.advErr != nil {
		return nil, s.advErr
	}
	return s.hsSettings.Advertised()
}

func (s *stubSettings) Hostname() (string, error) {
	if s.hostErr != nil {
		return "", s.hostErr
	}
	return s.hsSettings.Hostname()
}

func (s *stubSettings) MaxFailures() (int, error) {
	if s.maxFailuresErr != nil {
		return 0, s.maxFailuresErr
	}
	return s.hsSettings.MaxFailures()
}

func (s *stubSettings) MaxAttemptsPerMinute() (int, error) {
	if s.maxAttemptsErr != nil {
		return 0, s.maxAttemptsErr
	}
	return s.hsSettings.MaxAttemptsPerMinute()
}

// TestRecordVerificationFailureSkipsOtherKeys covers the key scan: a failure is
// counted against the matching one-time key only.
func TestRecordVerificationFailureSkipsOtherKeys(t *testing.T) {
	t.Parallel()

	now := identityTestTime()
	table := &keyTable{}
	table.add("first-key", now, now.Add(DefaultOneTimeKeyLifetime))
	table.add("second-key", now, now.Add(DefaultOneTimeKeyLifetime))

	table.recordVerificationFailure(keyMatch{key: "second-key", oneTime: true}, 5, now)
	if got := table.keys[0].failures; got != 0 {
		t.Fatalf("first key failures = %d, want 0", got)
	}
	if got := table.keys[1].failures; got != 1 {
		t.Fatalf("second key failures = %d, want 1", got)
	}
}

// TestCreateOneTimeKeyErrors checks that CreateOneTimeKey reports ErrNotOpen, the
// settings errors and the random source error.
func TestCreateOneTimeKeyErrors(t *testing.T) {
	t.Parallel()

	if _, _, _, err := (&Pairing{}).CreateOneTimeKey(0); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("CreateOneTimeKey on a zero Pairing = %v, want ErrNotOpen", err)
	}

	clk := newHSClock()
	base := newHSSettings(t)
	tr := &hsTransport{}
	p := hsNewPairing(t, base, tr, clk)

	injected := errors.New("injected failure")
	cases := []struct {
		name string
		s    *stubSettings
		want error
	}{
		{"listen", &stubSettings{hsSettings: base, listenErr: injected}, ErrStore},
		{"advertised", &stubSettings{hsSettings: base, advErr: injected}, ErrStore},
		{"hostname", &stubSettings{hsSettings: base, hostErr: injected}, ErrStore},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			p.settings = tc.s
			_, _, _, err := p.CreateOneTimeKey(0)
			if !errors.Is(err, tc.want) {
				t.Fatalf("CreateOneTimeKey(%s error) = %v, want %v", tc.name, err, tc.want)
			}
			if !strings.Contains(err.Error(), injected.Error()) {
				t.Fatalf("CreateOneTimeKey error = %v, want the injected message", err)
			}
		})
	}

	p.settings = base
	p.randRead = func([]byte) (int, error) { return 0, injected }
	if _, _, _, err := p.CreateOneTimeKey(0); !errors.Is(err, injected) {
		t.Fatalf("CreateOneTimeKey with a failing random source = %v, want the injected error", err)
	}
}

// TestRandomBytesFallback checks that the crypto/rand path writes bytes into the
// buffer when no random seam is installed.
func TestRandomBytesFallback(t *testing.T) {
	t.Parallel()

	buf := make([]byte, 16)
	if err := (&Pairing{}).randomBytes(buf); err != nil {
		t.Fatalf("randomBytes = %v, want nil", err)
	}
	if bytes.Equal(buf, make([]byte, len(buf))) {
		t.Fatal("randomBytes left the buffer zero, want crypto/rand to fill it")
	}
}
