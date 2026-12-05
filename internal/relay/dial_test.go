package relay

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/relayaddr"
)

// registerTarget registers a Broker identity as the given relay user and
// returns the registration leg and its request.
func registerTarget(t *testing.T, addr, key string, pub ed25519.PublicKey, priv ed25519.PrivateKey) (*testClient, *relaypb.Register) {
	t.Helper()
	c := dialTestClient(t, addr)
	reg := registrationFor(t, c, addr, pub, priv)
	hello := testHello(relaypb.ProtocolVersion, key)
	hello.Request = &relaypb.ClientHello_Register{Register: reg}
	c.sendHello(hello)
	expectRegistered(t, c.readMessage())
	return c, reg
}

// sendDial sends a Dial request for id and returns the leg without reading its
// answer.
func sendDial(t *testing.T, addr, key, id string) *testClient {
	t.Helper()
	c := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, key)
	hello.Request = &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: id}}
	c.sendHello(hello)
	return c
}

// sendAccept sends an Accept request for joinID and returns the leg without
// reading its answer.
func sendAccept(t *testing.T, addr, key string, joinID []byte) *testClient {
	t.Helper()
	c := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, key)
	hello.Request = &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: joinID}}
	c.sendHello(hello)
	return c
}

// readJoinOffer reads the JoinOffer on a registration leg.
func readJoinOffer(t *testing.T, c *testClient) []byte {
	t.Helper()
	msg := c.readMessage()
	offer := msg.GetJoinOffer()
	if offer == nil {
		t.Fatalf("answer = %v, want JoinOffer", msg)
	}
	return offer.GetJoinId()
}

// writeBytes writes raw bytes on a leg.
func (c *testClient) writeBytes(b []byte) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(b); err != nil {
		c.t.Fatalf("write bytes: %v", err)
	}
}

// readBytes reads exactly n raw bytes from a leg.
func (c *testClient) readBytes(n int) []byte {
	c.t.Helper()
	return c.readBytesWithin(n, 5*time.Second)
}

// readBytesWithin reads exactly n raw bytes, failing past the deadline.
func (c *testClient) readBytesWithin(n int, within time.Duration) []byte {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(within))
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.conn, buf); err != nil {
		c.t.Fatalf("read bytes: %v", err)
	}
	return buf
}

// joinPair registers alice and joins bob's dial to alice's accept leg.
func joinPair(t *testing.T, r *testRelay) (dial, accept *testClient) {
	t.Helper()
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
	dial = sendDial(t, addr, bobKey, reg.RendezvousId)
	joinID := readJoinOffer(t, regLeg)
	accept = sendAccept(t, addr, aliceKey, joinID)
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	return dial, accept
}

// TestDialJoinSplice checks the join offer, both Joined answers and bytes
// flowing both ways unaltered.
func TestDialJoinSplice(t *testing.T) {
	dial, accept := joinPair(t, newTestRelay(t, nil))

	dial.writeBytes([]byte("from the dialer"))
	if got := accept.readBytes(len("from the dialer")); string(got) != "from the dialer" {
		t.Errorf("accept side read %q", got)
	}
	accept.writeBytes([]byte("from the target"))
	if got := dial.readBytes(len("from the target")); string(got) != "from the target" {
		t.Errorf("dial side read %q", got)
	}
}

// TestDialAcceptWritesBeforeJoined checks that bytes the accept side writes
// right after its Accept frame reach the dialer.
func TestDialAcceptWritesBeforeJoined(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	joinID := readJoinOffer(t, regLeg)

	accept := sendAccept(t, addr, aliceKey, joinID)
	accept.writeBytes([]byte("early"))
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}
	if got := dial.readBytes(len("early")); string(got) != "early" {
		t.Errorf("dial side read %q, want %q", got, "early")
	}
}

// TestDialTargetNotRegistered checks that a dial to an unregistered id is
// refused TARGET_NOT_REGISTERED.
func TestDialTargetNotRegistered(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	dial := sendDial(t, addr, bobKey, "unknown")
	expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED)
}

// TestDialAttemptRate checks that the dial attempt rate refuses with USER_LIMIT
// and a retry_after_ms above zero.
func TestDialAttemptRate(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.limits.attemptsPerMinute = 1 })
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)

	_ = sendDial(t, addr, bobKey, reg.RendezvousId)
	// Wait for the relay to count the first attempt, so the second is the one
	// refused.
	readJoinOffer(t, regLeg)
	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	refused := expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)
	if refused.GetRetryAfterMs() == 0 {
		t.Error("retry_after_ms = 0, want above 0")
	}
}

// TestDialDialerRelayedLimit checks that the dialer's user over its relayed
// connections is refused USER_LIMIT.
func TestDialDialerRelayedLimit(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.limits.relayedConnections = 1 })
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)

	_ = sendDial(t, addr, bobKey, reg.RendezvousId)
	// Wait for the relay to count the first dial, so the second is the one
	// refused.
	readJoinOffer(t, regLeg)
	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)
}

// TestDialTargetRelayedLimit checks that the target's user over its relayed
// connections is refused UNAVAILABLE.
func TestDialTargetRelayedLimit(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) {
		cfg.limits.relayedConnections = 1
		cfg.userLimits["bob"] = limitSet{relayedConnections: 10}
	})
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)

	_ = sendDial(t, addr, bobKey, reg.RendezvousId)
	// Wait for the relay to count the first dial, so the second is the one
	// refused.
	readJoinOffer(t, regLeg)
	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	refused := expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
	if refused.GetRetryAfterMs() != 0 {
		t.Errorf("UNAVAILABLE carries retry_after_ms %d", refused.GetRetryAfterMs())
	}
}

// TestDialRelayTotal checks that a dial is refused UNAVAILABLE when the relay
// has no connection left for the accept leg.
func TestDialRelayTotal(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.maxConnections = 3 })
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	_, reg := registerTarget(t, addr, aliceKey, pub, priv)

	filler := dialRaw(t, addr)
	defer func() { _ = filler.Close() }()

	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
}

// TestAcceptCases checks the accept leg's refusals and that another user's
// accept leg leaves the join pending.
func TestAcceptCases(t *testing.T) {
	t.Run("another user's key leaves the join pending", func(t *testing.T) {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		pub, priv := testBrokerIdentity(t)
		regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
		dial := sendDial(t, addr, bobKey, reg.RendezvousId)
		joinID := readJoinOffer(t, regLeg)

		wrong := sendAccept(t, addr, bobKey, joinID)
		expectRefused(t, wrong.readMessage(), relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)

		right := sendAccept(t, addr, aliceKey, joinID)
		if msg := right.readMessage(); msg.GetJoined() == nil {
			t.Fatalf("accept leg answer = %v, want Joined", msg)
		}
		if msg := dial.readMessage(); msg.GetJoined() == nil {
			t.Fatalf("dial leg answer = %v, want Joined", msg)
		}
	})

	t.Run("unknown join id", func(t *testing.T) {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		accept := sendAccept(t, addr, aliceKey, make([]byte, joinIDLength))
		expectRefused(t, accept.readMessage(), relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED)
	})

	t.Run("invalid key", func(t *testing.T) {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		accept := sendAccept(t, addr, strangerKey, make([]byte, joinIDLength))
		expectRefused(t, accept.readMessage(), relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
	})

	t.Run("wrong-length join id", func(t *testing.T) {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		accept := sendAccept(t, addr, aliceKey, []byte{1, 2, 3})
		expectRefused(t, accept.readMessage(), relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
	})
}

// TestDialHandshakeTimeout checks that a dial whose target never accepts is
// refused UNAVAILABLE at its handshake deadline and logged handshake_timeout.
func TestDialHandshakeTimeout(t *testing.T) {
	const timeout = 300 * time.Millisecond
	r := newTestRelay(t, func(cfg *Config) { cfg.handshakeTimeout = timeout })
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	_, reg := registerTarget(t, addr, aliceKey, pub, priv)

	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	refused := expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
	if refused.GetRetryAfterMs() != 0 {
		t.Errorf("UNAVAILABLE carries retry_after_ms %d", refused.GetRetryAfterMs())
	}
	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":         string(connKindRefused),
		"close_reason": closeHandshakeTimeout,
	})
}

// TestAcceptBeyondTotalDropsJoin checks that an accept leg beyond the relay's
// total gets UNAVAILABLE, drops its join and refuses the dial leg at once.
func TestAcceptBeyondTotalDropsJoin(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) {
		cfg.maxConnections = 3
		cfg.handshakeTimeout = 30 * time.Second
	})
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	joinID := readJoinOffer(t, regLeg)

	filler := dialRaw(t, addr)
	defer func() { _ = filler.Close() }()

	accept := sendAccept(t, addr, aliceKey, joinID)
	expectRefused(t, accept.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
	expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)

	r.srv.keys.mu.Lock()
	pending := len(r.srv.joins)
	r.srv.keys.mu.Unlock()
	if pending != 0 {
		t.Errorf("pending joins = %d, want 0", pending)
	}
}

// TestJoinCountsBothUsersOnce checks that a pending join and the joined
// connection count once against both users when they are the same user.
func TestJoinCountsBothUsersOnce(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)

	dial := sendDial(t, addr, aliceKey, reg.RendezvousId)
	joinID := readJoinOffer(t, regLeg)
	r.srv.keys.mu.Lock()
	pending := r.srv.limits.user("alice").relayedConnections
	r.srv.keys.mu.Unlock()
	if pending != 1 {
		t.Errorf("alice relayed connections = %d while pending, want 1", pending)
	}

	accept := sendAccept(t, addr, aliceKey, joinID)
	_ = dial.readMessage()
	_ = accept.readMessage()
	r.srv.keys.mu.Lock()
	joined := r.srv.limits.user("alice").relayedConnections
	r.srv.keys.mu.Unlock()
	if joined != 1 {
		t.Errorf("alice relayed connections = %d while joined, want 1", joined)
	}
}

// TestDialJoinOfferDeadline checks that a dial whose target cannot be sent the
// join offer is refused UNAVAILABLE at its handshake deadline, not held for the
// idle time. The first case blocks the registration leg's writer; the second
// blocks the offer's write itself.
func TestDialJoinOfferDeadline(t *testing.T) {
	const handshake = 300 * time.Millisecond
	newRelay := func(t *testing.T) (*testRelay, string) {
		r := newTestRelay(t, func(cfg *Config) {
			cfg.handshakeTimeout = handshake
			cfg.idleTimeout = time.Hour
		})
		return r, r.start(t)
	}
	expectTimeout := func(t *testing.T, r *testRelay, id string, dial *testClient) {
		t.Helper()
		refused := expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
		if refused.GetRetryAfterMs() != 0 {
			t.Errorf("UNAVAILABLE carries retry_after_ms %d", refused.GetRetryAfterMs())
		}
		r.stop(t)
		assertLogLine(t, r, "relay: connection closed", map[string]string{
			"kind":          string(connKindRefused),
			"close_reason":  closeHandshakeTimeout,
			"rendezvous_id": id,
		})
	}

	t.Run("writer held", func(t *testing.T) {
		r, addr := newRelay(t)
		pub, priv := testBrokerIdentity(t)
		_, reg := registerTarget(t, addr, aliceKey, pub, priv)
		r.srv.keys.mu.Lock()
		target := r.srv.registrations[reg.RendezvousId].leg
		r.srv.keys.mu.Unlock()
		if !target.lockWriter(time.Time{}) {
			t.Fatal("the registration leg's writer was not free")
		}
		defer target.unlockWriter()

		dial := sendDial(t, addr, bobKey, reg.RendezvousId)
		expectTimeout(t, r, reg.RendezvousId, dial)
	})

	t.Run("write blocks", func(t *testing.T) {
		r, addr := newRelay(t)
		pub, _ := testBrokerIdentity(t)
		fp, err := registeringFingerprint(pub)
		if err != nil {
			t.Fatal(err)
		}
		id, err := relayaddr.ID(addr, fp)
		if err != nil {
			t.Fatal(err)
		}
		target, _, clientConn := newPipeLeg(t, r.srv)
		defer func() { _ = clientConn.Close() }()
		target.authenticated = true
		target.key = keyedKey{owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
		r.srv.keys.mu.Lock()
		r.srv.registrations[id] = &registration{rendezvousID: id, leg: target, user: "alice", keyID: aliceKeyID}
		r.srv.limits.user("alice").registrations++
		r.srv.keys.mu.Unlock()

		dial := sendDial(t, addr, bobKey, id)
		expectTimeout(t, r, id, dial)
	})
}

// TestRefusedDialLogCarriesDialedID checks that a refused dial leg's log line
// names the dialed rendezvous id.
func TestRefusedDialLogCarriesDialedID(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	dial := sendDial(t, addr, bobKey, "missing-id")
	expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED)

	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":          string(connKindRefused),
		"close_reason":  "refused_target_not_registered",
		"rendezvous_id": "missing-id",
	})
}

// TestDialStopAfterJoin checks that a dial leg whose join completed while the
// relay stopped writes no refused line of its own.
func TestDialStopAfterJoin(t *testing.T) {
	for i := 0; i < 100; i++ {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		pub, priv := testBrokerIdentity(t)
		regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
		sendDial(t, addr, bobKey, reg.RendezvousId)
		joinID := readJoinOffer(t, regLeg)

		_ = sendAccept(t, addr, aliceKey, joinID)
		r.srv.cancel()
		r.srv.wait()

		relayed, refusedStopping := false, false
		for _, line := range connLogDecode(t, r.log) {
			if testLogMessage(line) != "relay: connection closed" {
				continue
			}
			if connLogString(t, line, "kind") == string(connKindRelayed) {
				relayed = true
			}
			if connLogString(t, line, "kind") == string(connKindRefused) &&
				connLogString(t, line, "close_reason") == closeRelayStopping {
				refusedStopping = true
			}
		}
		if relayed && refusedStopping {
			t.Fatalf("iteration %d: a joined dial also logged refused relay_stopping", i)
		}
	}
}

// TestAcceptAfterDialerSweptGetsJoinExpired checks that an Accept naming a join
// whose dial leg a key set swap removed from the key state, but whose sweep has
// not closed it yet, is refused JOIN_EXPIRED instead of completing a join the
// swap can no longer return.
func TestAcceptAfterDialerSweptGetsJoinExpired(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
	sendDial(t, addr, bobKey, reg.RendezvousId)
	joinID := readJoinOffer(t, regLeg)

	next := testKeyFile().KeySet()
	delete(next, relayusers.HashKey(bobKey))
	if invalid := r.srv.keys.swapKeySet(next); len(invalid) != 1 {
		t.Fatalf("swap returned %d connections, want the dial leg", len(invalid))
	}

	accept := sendAccept(t, addr, aliceKey, joinID)
	expectRefused(t, accept.readMessage(), relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED)

	r.srv.keys.mu.Lock()
	joined := len(r.srv.relayed)
	r.srv.keys.mu.Unlock()
	if joined != 0 {
		t.Errorf("relayed connections = %d, want 0", joined)
	}
}

// TestSweptPendingDialLogsRefused checks that a pending dial leg a key set swap
// closes logs kind=refused and close_reason=key_invalid.
func TestSweptPendingDialLogsRefused(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	regLeg, reg := registerTarget(t, addr, aliceKey, pub, priv)
	sendDial(t, addr, bobKey, reg.RendezvousId)
	readJoinOffer(t, regLeg)

	next := testKeyFile().KeySet()
	delete(next, relayusers.HashKey(bobKey))
	r.srv.replaceKeySet(next)

	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":          string(connKindRefused),
		"close_reason":  closeKeyInvalid,
		"rendezvous_id": reg.RendezvousId,
	})
}

// TestDialJoinOfferWriteError checks that a dial whose join offer cannot be
// written for a reason other than the deadline is refused UNAVAILABLE and logs
// refused_unavailable.
func TestDialJoinOfferWriteError(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.handshakeTimeout = 30 * time.Second })
	addr := r.start(t)
	pub, _ := testBrokerIdentity(t)
	fp, err := registeringFingerprint(pub)
	if err != nil {
		t.Fatal(err)
	}
	id, err := relayaddr.ID(addr, fp)
	if err != nil {
		t.Fatal(err)
	}
	target, _, clientConn := newPipeLeg(t, r.srv)
	target.authenticated = true
	target.key = keyedKey{owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
	r.srv.keys.mu.Lock()
	r.srv.registrations[id] = &registration{rendezvousID: id, leg: target, user: "alice", keyID: aliceKeyID}
	r.srv.limits.user("alice").registrations++
	r.srv.keys.mu.Unlock()
	_ = clientConn.Close()

	dial := sendDial(t, addr, bobKey, id)
	expectRefused(t, dial.readMessage(), relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)

	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":          string(connKindRefused),
		"close_reason":  "refused_unavailable",
		"rendezvous_id": id,
	})
}

// TestDialJoinOfferWriteWhileStopping checks that a join offer write that fails
// while the relay stops closes the dial leg with relay_stopping.
func TestDialJoinOfferWriteWhileStopping(t *testing.T) {
	cfg := defaultConfig()
	cert := testRelayCert(t)
	buf := new(bytes.Buffer)
	s := newServer(cfg, &cert, newKeyState(testKeyFile().KeySet()),
		slog.New(slog.NewJSONHandler(buf, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	s.ctx, s.cancel = ctx, cancel

	const id = "relay-stopping-target"
	target, _, targetClient := newPipeLeg(t, s)
	target.authenticated = true
	target.key = keyedKey{owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
	s.keys.mu.Lock()
	s.registrations[id] = &registration{rendezvousID: id, leg: target, user: "alice", keyID: aliceKeyID}
	s.limits.user("alice").registrations++
	s.keys.mu.Unlock()
	_ = targetClient.Close()

	dialLeg, _, dialClient := newPipeLeg(t, s)
	dialLeg.authenticated = true
	dialLeg.key = keyedKey{owner: relayusers.KeyOwner{User: "bob", KeyID: bobKeyID}}
	_ = dialClient.Close()

	cancel()
	s.handleDial(dialLeg, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          bobKey,
		Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: id}},
	})

	want := map[string]string{
		"kind":          string(connKindRefused),
		"close_reason":  closeRelayStopping,
		"rendezvous_id": id,
	}
	for _, line := range connLogDecode(t, buf) {
		if testLogMessage(line) != "relay: connection closed" {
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
			return
		}
	}
	t.Errorf("no %q line with %v", "relay: connection closed", want)
}

// TestSupersessionKeepsRelayedConnections checks that a new registration for
// the id closes the old leg but leaves the relayed connection and pending joins
// open.
func TestSupersessionKeepsRelayedConnections(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)
	first, reg := registerTarget(t, addr, aliceKey, pub, priv)
	_ = first

	dial := sendDial(t, addr, bobKey, reg.RendezvousId)
	joinID := readJoinOffer(t, first)
	accept := sendAccept(t, addr, aliceKey, joinID)
	_ = dial.readMessage()
	_ = accept.readMessage()

	second := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, second, addr, pub, priv)}
	second.sendHello(hello)
	expectRegistered(t, second.readMessage())
	if msg := first.readMessage(); msg.GetSuperseded() == nil {
		t.Fatalf("old registration leg got %v, want Superseded", msg)
	}

	dial.writeBytes([]byte("still joined"))
	if got := accept.readBytes(len("still joined")); string(got) != "still joined" {
		t.Errorf("accept side read %q after supersession", got)
	}
}
