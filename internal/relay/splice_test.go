package relay

import (
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// waitRelayedClosed waits until the relay holds no relayed connection.
func waitRelayedClosed(t *testing.T, r *testRelay) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.srv.keys.mu.Lock()
		n := len(r.srv.relayed)
		r.srv.keys.mu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d relayed connections still open", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestSpliceIdleTimeout checks that a relayed connection with no byte in either
// direction is closed and logged idle_timeout.
func TestSpliceIdleTimeout(t *testing.T) {
	const idle = 300 * time.Millisecond
	r := newTestRelay(t, func(cfg *Config) { cfg.idleTimeout = idle })
	start := time.Now()
	dial, accept := joinPair(t, r)

	dial.expectClosed()
	if elapsed := time.Since(start); elapsed < idle {
		t.Fatalf("closed after %v, want at least %v", elapsed, idle)
	}
	accept.expectClosed()
	waitRelayedClosed(t, r)
	r.stop(t)
	line := findLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":         string(connKindRelayed),
		"close_reason": closeIdleTimeout,
	})
	if line == nil {
		t.Fatal("no relayed line with idle_timeout")
	}
}

// TestSplicePeerClosed checks that closing either side closes the other and
// logs peer_closed.
func TestSplicePeerClosed(t *testing.T) {
	r := newTestRelay(t, nil)
	dial, accept := joinPair(t, r)

	_ = dial.conn.Close()
	accept.expectClosed()
	waitRelayedClosed(t, r)
	r.stop(t)
	line := findLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":         string(connKindRelayed),
		"close_reason": closePeerClosed,
		"user":         "bob",
		"peer_user":    "alice",
	})
	if line == nil {
		t.Fatal("no relayed line with peer_closed")
	}
	if connLogString(t, line, "rendezvous_id") == "" {
		t.Error("relayed line has no rendezvous_id")
	}
	if connLogInt(t, line, "bytes_up") <= 0 {
		t.Error("relayed line has no bytes_up")
	}
}

// TestSpliceBandwidthTargetLower checks that a transfer whose target user has
// the lower bandwidth takes at least the time that limit implies.
func TestSpliceBandwidthTargetLower(t *testing.T) {
	const rate = 8192
	r := newTestRelay(t, func(cfg *Config) {
		cfg.userLimits["alice"] = limitSet{bandwidth: rate}
	})
	dial, accept := joinPair(t, r)

	payload := make([]byte, 3*rate)
	start := time.Now()
	dial.writeBytes(payload)
	accept.readBytesWithin(len(payload), 30*time.Second)
	elapsed := time.Since(start)
	if min := time.Duration(len(payload))*time.Second/time.Duration(rate) - time.Second; elapsed < min {
		t.Fatalf("transfer took %v, want at least %v", elapsed, min)
	}

	_ = dial.conn.Close()
	accept.expectClosed()
	waitRelayedClosed(t, r)
	r.stop(t)
	line := findLogLine(t, r, "relay: connection closed", map[string]string{"kind": string(connKindRelayed)})
	if line == nil {
		t.Fatal("no relayed line")
	}
	if connLogInt(t, line, "throttled") <= 0 {
		t.Error("relayed line has no throttled time")
	}
}

// TestSpliceBandwidthDialerLower checks that a transfer whose dialer user has
// the lower bandwidth takes at least the time that limit implies.
func TestSpliceBandwidthDialerLower(t *testing.T) {
	const rate = 8192
	r := newTestRelay(t, func(cfg *Config) {
		cfg.userLimits["bob"] = limitSet{bandwidth: rate}
	})
	dial, accept := joinPair(t, r)

	payload := make([]byte, 3*rate)
	start := time.Now()
	dial.writeBytes(payload)
	accept.readBytesWithin(len(payload), 30*time.Second)
	elapsed := time.Since(start)
	if min := time.Duration(len(payload))*time.Second/time.Duration(rate) - time.Second; elapsed < min {
		t.Fatalf("transfer took %v, want at least %v", elapsed, min)
	}
}

// TestSpliceBandwidthSharedTarget checks that another connection of the
// target's user using its bandwidth slows this connection though the dialer is
// under its limit.
func TestSpliceBandwidthSharedTarget(t *testing.T) {
	const rate = 16384
	r := newTestRelay(t, func(cfg *Config) {
		cfg.userLimits["alice"] = limitSet{bandwidth: rate}
	})
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)

	joinDial := func() (*testClient, *testClient) {
		dial := sendDial(t, addr, bobKey, reg.RendezvousId)
		joinID := readJoinOffer(t, regLeg)
		accept := sendAccept(t, addr, aliceKey, joinID)
		_ = dial.readMessage()
		_ = accept.readMessage()
		return dial, accept
	}
	firstDial, firstAccept := joinDial()
	secondDial, secondAccept := joinDial()

	drain := make([]byte, 2*rate)
	secondDial.writeBytes(drain)
	secondAccept.readBytesWithin(len(drain), 30*time.Second)

	payload := make([]byte, rate/2)
	start := time.Now()
	firstDial.writeBytes(payload)
	firstAccept.readBytesWithin(len(payload), 30*time.Second)
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Fatalf("transfer took %v after the target's bandwidth was used, want at least 300ms", elapsed)
	}
}

// findLogLine returns the first decoded line with msg and every want attribute,
// or nil.
func findLogLine(t *testing.T, r *testRelay, msg string, want map[string]string) map[string]any {
	t.Helper()
	for _, line := range connLogDecode(t, r.log) {
		if testLogMessage(line) != msg {
			continue
		}
		match := true
		for key, value := range want {
			if got, _ := line[key].(string); got != value {
				match = false
				break
			}
		}
		if match {
			return line
		}
	}
	return nil
}

// aliceOnlyKeys returns a key set holding only alice's key.
func aliceOnlyKeys() map[string]relayusers.KeyOwner {
	return map[string]relayusers.KeyOwner{
		relayusers.HashKey(aliceKey): {User: "alice", KeyID: aliceKeyID},
	}
}

// TestKeySetSweepClosesRelayedConnectionOnce checks that a key set swap that
// invalidates one of a relayed connection's keys closes it once and logs one
// relayed key_invalid line, with no line from either leg.
func TestKeySetSweepClosesRelayedConnectionOnce(t *testing.T) {
	r := newTestRelay(t, nil)
	joinPair(t, r)

	r.srv.replaceKeySet(aliceOnlyKeys())
	r.stop(t)

	relayedInvalid := 0
	for _, line := range connLogDecode(t, r.log) {
		if testLogMessage(line) != "relay: connection closed" {
			continue
		}
		switch connLogString(t, line, "kind") {
		case string(connKindRelayed):
			if connLogString(t, line, "close_reason") == closeKeyInvalid {
				relayedInvalid++
			}
		case "":
			t.Errorf("a swept leg wrote a line with no kind: %v", line)
		}
	}
	if relayedInvalid != 1 {
		t.Errorf("relayed key_invalid lines = %d, want 1", relayedInvalid)
	}

	r.srv.keys.mu.Lock()
	joins, relayed := len(r.srv.joins), len(r.srv.relayed)
	r.srv.keys.mu.Unlock()
	if joins != 0 || relayed != 0 {
		t.Errorf("joins = %d, relayed = %d after the sweep, want 0, 0", joins, relayed)
	}
}

// TestKeySetSweepDropsPendingDialJoin checks that a pending dial whose key is
// revoked drops its join at once rather than holding the slot until the
// handshake deadline.
func TestKeySetSweepDropsPendingDialJoin(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	_ = readJoinOffer(t, regLeg)

	r.srv.keys.mu.Lock()
	before := len(r.srv.joins)
	r.srv.keys.mu.Unlock()
	if before != 1 {
		t.Fatalf("pending joins = %d before the sweep, want 1", before)
	}

	r.srv.replaceKeySet(aliceOnlyKeys())

	r.srv.keys.mu.Lock()
	joins := len(r.srv.joins)
	r.srv.keys.mu.Unlock()
	if joins != 0 {
		t.Errorf("pending joins = %d after the sweep, want 0", joins)
	}
	dial.expectClosed()
}

// TestThrottledConnectionCount checks that the current number of relayed
// connections waiting for bandwidth is readable under the state mutex.
func TestThrottledConnectionCount(t *testing.T) {
	const rate = 8192
	r := newTestRelay(t, func(cfg *Config) {
		cfg.userLimits["alice"] = limitSet{bandwidth: rate}
	})
	dial, accept := joinPair(t, r)

	payload := make([]byte, 3*rate)
	dial.writeBytes(payload)

	deadline := time.Now().Add(5 * time.Second)
	for {
		r.srv.keys.mu.Lock()
		waiting := r.srv.limits.throttledWaiting
		r.srv.keys.mu.Unlock()
		if waiting == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("throttled connections = %d, want 1", waiting)
		}
		time.Sleep(2 * time.Millisecond)
	}
	accept.readBytesWithin(len(payload), 30*time.Second)
}
