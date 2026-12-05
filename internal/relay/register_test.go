package relay

import (
	"crypto/ed25519"
	"crypto/tls"
	"encoding/hex"
	"net"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/relayaddr"
)

// registrationFor returns a Register request for this leg's exported keying
// material, with the given identity key at the server's address.
func registrationFor(t *testing.T, c *testClient, relayAddr string, pub ed25519.PublicKey, priv ed25519.PrivateKey) *relaypb.Register {
	t.Helper()
	fp, err := registeringFingerprint(pub)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	id, err := relayaddr.ID(relayAddr, fp)
	if err != nil {
		t.Fatalf("rendezvous id: %v", err)
	}
	statement := relaypb.RegistrationStatement(c.exporter(), relayAddr, id)
	return &relaypb.Register{
		PublicKey:    pub,
		RelayAddress: relayAddr,
		RendezvousId: id,
		Signature:    ed25519.Sign(priv, statement),
	}
}

// registerWith opens a leg, sends a registration bound to it and returns the
// answer.
func registerWith(t *testing.T, addr, key string, pub ed25519.PublicKey, priv ed25519.PrivateKey) (*testClient, *relaypb.ServerMessage) {
	t.Helper()
	c := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, key)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, c, addr, pub, priv)}
	c.sendHello(hello)
	return c, c.readMessage()
}

// expectRegistered fails the test unless msg is one Registered answer.
func expectRegistered(t *testing.T, msg *relaypb.ServerMessage) {
	t.Helper()
	if msg.GetRegistered() == nil {
		t.Fatalf("answer = %v, want Registered", msg)
	}
}

// expectRefused fails the test unless msg refuses with reason.
func expectRefused(t *testing.T, msg *relaypb.ServerMessage, reason relaypb.RefuseReason) *relaypb.Refused {
	t.Helper()
	refused := msg.GetRefused()
	if refused == nil || refused.GetReason() != reason {
		t.Fatalf("answer = %v, want refusal %v", msg, reason)
	}
	return refused
}

// TestRegistrationAccepted checks that a registration bound to this leg's
// exported material and derived from its key is accepted and recorded.
func TestRegistrationAccepted(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	c := dialTestClient(t, addr)
	c.sendHello(func() *relaypb.ClientHello {
		h := testHello(relaypb.ProtocolVersion, aliceKey)
		h.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, c, addr, pub, priv)}
		return h
	}())
	expectRegistered(t, c.readMessage())

	r.srv.keys.mu.Lock()
	defer r.srv.keys.mu.Unlock()
	if len(r.srv.registrations) != 1 {
		t.Fatalf("registrations = %d, want 1", len(r.srv.registrations))
	}
	for _, reg := range r.srv.registrations {
		if reg.user != "alice" || reg.keyID != aliceKeyID || len(reg.publicKey) != ed25519.PublicKeySize {
			t.Errorf("registration = %+v", reg)
		}
	}
	if got := r.srv.limits.user("alice").registrations; got != 1 {
		t.Errorf("alice registrations = %d, want 1", got)
	}
}

// TestRegistrationRejected checks each invalid registration: another Broker's
// id, another leg's exported material, a wrong-length key and an unparseable
// relay address, none of which registers the id.
func TestRegistrationRejected(t *testing.T) {
	pub, priv := testBrokerIdentity(t)
	otherPub, _ := testBrokerIdentity(t)

	cases := []struct {
		name  string
		build func(t *testing.T, c *testClient, addr string) *relaypb.Register
	}{
		{"another broker's id", func(t *testing.T, c *testClient, addr string) *relaypb.Register {
			reg := registrationFor(t, c, addr, pub, priv)
			fp, err := registeringFingerprint(otherPub)
			if err != nil {
				t.Fatal(err)
			}
			reg.RendezvousId, _ = relayaddr.ID(addr, fp)
			return reg
		}},
		{"replayed on another leg", func(t *testing.T, c *testClient, addr string) *relaypb.Register {
			first := dialTestClient(t, addr)
			return registrationFor(t, first, addr, pub, priv)
		}},
		{"wrong-length key", func(t *testing.T, c *testClient, addr string) *relaypb.Register {
			reg := registrationFor(t, c, addr, pub, priv)
			reg.PublicKey = pub[:16]
			return reg
		}},
		{"invalid relay address", func(t *testing.T, c *testClient, addr string) *relaypb.Register {
			reg := registrationFor(t, c, addr, pub, priv)
			reg.RelayAddress = "not a host:port"
			return reg
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRelay(t, nil)
			addr := r.start(t)
			c := dialTestClient(t, addr)
			hello := testHello(relaypb.ProtocolVersion, aliceKey)
			hello.Request = &relaypb.ClientHello_Register{Register: tc.build(t, c, addr)}
			c.sendHello(hello)
			expectRefused(t, c.readMessage(), relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION)

			r.srv.keys.mu.Lock()
			defer r.srv.keys.mu.Unlock()
			if len(r.srv.registrations) != 0 {
				t.Errorf("registrations = %d, want 0", len(r.srv.registrations))
			}
		})
	}
}

// TestRegistrationSupersession checks that a second registration for the same
// id takes effect, the first leg is told Superseded and closed, and the user's
// count is unchanged.
func TestRegistrationSupersession(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	first := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, first, addr, pub, priv)}
	first.sendHello(hello)
	expectRegistered(t, first.readMessage())

	second := dialTestClient(t, addr)
	hello = testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, second, addr, pub, priv)}
	second.sendHello(hello)
	expectRegistered(t, second.readMessage())

	if msg := first.readMessage(); msg.GetSuperseded() == nil {
		t.Fatalf("first leg got %v, want Superseded", msg)
	}
	first.expectClosed()

	r.srv.keys.mu.Lock()
	count := r.srv.limits.user("alice").registrations
	registered := len(r.srv.registrations)
	r.srv.keys.mu.Unlock()
	if count != 1 {
		t.Errorf("alice registrations = %d, want 1", count)
	}
	if registered != 1 {
		t.Errorf("registrations = %d, want 1", registered)
	}

	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":         string(connKindRegistration),
		"close_reason": closeSuperseded,
	})
}

// TestRegistrationSupersessionMovesCount checks that supersession under
// another relay user moves the registration count between users.
func TestRegistrationSupersessionMovesCount(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	first := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, first, addr, pub, priv)}
	first.sendHello(hello)
	expectRegistered(t, first.readMessage())

	second := dialTestClient(t, addr)
	hello = testHello(relaypb.ProtocolVersion, bobKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, second, addr, pub, priv)}
	second.sendHello(hello)
	expectRegistered(t, second.readMessage())

	r.srv.keys.mu.Lock()
	defer r.srv.keys.mu.Unlock()
	if got := r.srv.limits.user("alice").registrations; got != 0 {
		t.Errorf("alice registrations = %d, want 0", got)
	}
	if got := r.srv.limits.user("bob").registrations; got != 1 {
		t.Errorf("bob registrations = %d, want 1", got)
	}
}

// TestRegistrationLimit checks that a per-user registration override holds its
// user to the override while another user stays at the global limits value.
func TestRegistrationLimit(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) {
		cfg.limits.registrations = 2
		cfg.userLimits["alice"] = limitSet{registrations: 1}
	})
	addr := r.start(t)
	alice1, alice1Priv := testBrokerIdentity(t)
	alice2, alice2Priv := testBrokerIdentity(t)
	bob1, bob1Priv := testBrokerIdentity(t)
	bob2, bob2Priv := testBrokerIdentity(t)

	_, msg := registerWith(t, addr, aliceKey, alice1, alice1Priv)
	expectRegistered(t, msg)
	_, msg = registerWith(t, addr, aliceKey, alice2, alice2Priv)
	expectRefused(t, msg, relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)

	_, msg = registerWith(t, addr, bobKey, bob1, bob1Priv)
	expectRegistered(t, msg)
	_, msg = registerWith(t, addr, bobKey, bob2, bob2Priv)
	expectRegistered(t, msg)
}

// TestRegistrationAttemptRate checks that the attempt rate refuses with
// USER_LIMIT and a retry_after_ms above zero.
func TestRegistrationAttemptRate(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.limits.attemptsPerMinute = 1 })
	addr := r.start(t)
	pub1, priv1 := testBrokerIdentity(t)
	pub2, priv2 := testBrokerIdentity(t)

	_, msg := registerWith(t, addr, aliceKey, pub1, priv1)
	expectRegistered(t, msg)

	_, msg = registerWith(t, addr, aliceKey, pub2, priv2)
	refused := expectRefused(t, msg, relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)
	if refused.GetRetryAfterMs() == 0 {
		t.Error("retry_after_ms = 0, want above 0")
	}
}

// TestAttemptRateUserOverride checks that a user_limits value holds one user to
// it while another user stays at the limits value.
func TestAttemptRateUserOverride(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) {
		cfg.userLimits["alice"] = limitSet{attemptsPerMinute: 1}
	})
	addr := r.start(t)
	pub1, priv1 := testBrokerIdentity(t)
	pub2, priv2 := testBrokerIdentity(t)

	_, msg := registerWith(t, addr, aliceKey, pub1, priv1)
	expectRegistered(t, msg)
	_, msg = registerWith(t, addr, aliceKey, pub2, priv2)
	expectRefused(t, msg, relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)

	_, msg = registerWith(t, addr, bobKey, pub1, priv1)
	expectRegistered(t, msg)
	_, msg = registerWith(t, addr, bobKey, pub2, priv2)
	expectRegistered(t, msg)
}

// TestRegistrationKeepalive checks that Ping gets Pong and keeps the leg past
// the idle time, and that no Ping closes it with idle_timeout.
func TestRegistrationKeepalive(t *testing.T) {
	const idle = 300 * time.Millisecond
	r := newTestRelay(t, func(cfg *Config) { cfg.idleTimeout = idle })
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	c := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, c, addr, pub, priv)}
	c.sendHello(hello)
	expectRegistered(t, c.readMessage())

	start := time.Now()
	for time.Since(start) < 2*idle {
		c.sendClientMessage(&relaypb.ClientMessage{
			Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}},
		})
		if msg := c.readMessage(); msg.GetPong() == nil {
			t.Fatalf("answer = %v, want Pong", msg)
		}
		time.Sleep(idle / 2)
	}
	c.expectClosed()
}

// TestRegistrationIdleTimeout checks that a registration leg with no Ping is
// closed after relay.idle_timeout and logs idle_timeout.
func TestRegistrationIdleTimeout(t *testing.T) {
	const idle = 200 * time.Millisecond
	r := newTestRelay(t, func(cfg *Config) { cfg.idleTimeout = idle })
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	c := dialTestClient(t, addr)
	reg := registrationFor(t, c, addr, pub, priv)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: reg}
	start := time.Now()
	c.sendHello(hello)
	expectRegistered(t, c.readMessage())

	c.expectClosed()
	if elapsed := time.Since(start); elapsed < idle {
		t.Fatalf("closed after %v, want at least %v", elapsed, idle)
	}
	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":          string(connKindRegistration),
		"close_reason":  closeIdleTimeout,
		"rendezvous_id": reg.RendezvousId,
	})
}

// TestRegistrationProtocolError checks that a Dial frame on a registered leg
// closes it with protocol_error, and that a closed registration leg logs its
// kind=registration line.
func TestRegistrationProtocolError(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	c := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, c, addr, pub, priv)}
	c.sendHello(hello)
	expectRegistered(t, c.readMessage())

	c.sendHello(testHello(relaypb.ProtocolVersion, aliceKey))
	c.expectClosed()
	r.stop(t)
	assertLogLine(t, r, "relay: connection closed", map[string]string{
		"kind":         string(connKindRegistration),
		"close_reason": closeProtocolError,
	})
}

// TestRegistrationFingerprintKnownAnswer checks the fingerprint and rendezvous
// id against values computed outside the package.
func TestRegistrationFingerprintKnownAnswer(t *testing.T) {
	pub := make([]byte, ed25519.PublicKeySize)
	for i := range pub {
		pub[i] = byte(i)
	}
	fp, err := registeringFingerprint(pub)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	const wantFP = "9408457aefd071cec127c1f98539930861ad1ba94c940db975c972c09fc68b68"
	if got := fpHex(fp); got != wantFP {
		t.Errorf("fingerprint = %s, want %s", got, wantFP)
	}
	id, err := relayaddr.ID("relay.example.net:17444", fp)
	if err != nil {
		t.Fatalf("rendezvous id: %v", err)
	}
	const wantID = "egg1jd7n8dgezpyc5e9gmesmcf45gn18"
	if id != wantID {
		t.Errorf("rendezvous id = %s, want %s", id, wantID)
	}
}

// fpHex renders a fingerprint as 64 lowercase hexadecimal digits.
func fpHex(fp [32]byte) string { return hex.EncodeToString(fp[:]) }

// assertLogLine checks that buf holds one decoded line with msg and every want
// attribute.
func assertLogLine(t *testing.T, r *testRelay, msg string, want map[string]string) {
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
			return
		}
	}
	t.Errorf("no %q line with %v", msg, want)
}

// registrationForConn returns a Register request signed over conn's exported
// keying material.
func registrationForConn(t *testing.T, conn *tls.Conn, relayAddr string, pub ed25519.PublicKey, priv ed25519.PrivateKey) *relaypb.Register {
	t.Helper()
	fp, err := registeringFingerprint(pub)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	id, err := relayaddr.ID(relayAddr, fp)
	if err != nil {
		t.Fatalf("rendezvous id: %v", err)
	}
	state := conn.ConnectionState()
	exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
	if err != nil {
		t.Fatalf("export keying material: %v", err)
	}
	statement := relaypb.RegistrationStatement(exported, relayAddr, id)
	return &relaypb.Register{
		PublicKey:    pub,
		RelayAddress: relayAddr,
		RendezvousId: id,
		Signature:    ed25519.Sign(priv, statement),
	}
}

// newPipeLeg returns a leg with a completed TLS handshake over an in-memory
// pipe, and the client side of that pipe. Closing the client side makes writes
// on the leg fail.
func newPipeLeg(t *testing.T, srv *server) (*leg, *tls.Conn, net.Conn) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	serverTLS := tls.Server(serverConn, srv.tlsConfig(nil))
	clientTLS := tls.Client(clientConn, testTLSConfig())
	errs := make(chan error, 1)
	go func() { errs <- serverTLS.Handshake() }()
	if err := clientTLS.Handshake(); err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	if err := <-errs; err != nil {
		t.Fatalf("server handshake: %v", err)
	}
	l := &leg{
		srv:        srv,
		conn:       serverConn,
		tls:        serverTLS,
		counted:    &countingConn{Conn: serverConn},
		acceptedAt: time.Now(),
	}
	return l, clientTLS, clientConn
}

// TestSupersedeRestoresOldRegistrationWhenRegisteredFails checks that a
// superseding leg whose Registered write fails leaves the old registration in
// effect instead of orphaning it.
func TestSupersedeRestoresOldRegistrationWhenRegisteredFails(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	_, reg := registerTarget(t, addr, aliceKey, pub, priv)
	srv := r.srv

	second, clientTLS, clientConn := newPipeLeg(t, srv)
	remote := "127.0.0.1:1"
	source, admitted, beyond := srv.admit(remote)
	if !admitted {
		t.Fatal("the second leg was not admitted")
	}
	second.remote = remote
	second.source = source
	second.beyond = beyond
	second.authenticated = true
	second.key = keyedKey{owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
	srv.trackLeg(second)
	hello := &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          aliceKey,
		Request: &relaypb.ClientHello_Register{
			Register: registrationForConn(t, clientTLS, addr, pub, priv),
		},
	}
	// Close the pipe before the TLS conn so the close alert write fails at once
	// rather than waiting out its five-second deadline.
	_ = clientConn.Close()
	_ = clientTLS.Close()

	srv.handleRegister(second, hello)

	srv.keys.mu.Lock()
	got := srv.registrations[reg.RendezvousId]
	srv.keys.mu.Unlock()
	if got == nil || got.leg == nil || got.leg == second {
		t.Fatalf("registration = %+v after the second leg failed Registered; want the first leg", got)
	}
}

// TestSupersedeLeavesIDUnregisteredWhenOldLegClosed checks that a superseding
// leg whose Registered write fails after the old leg closed itself leaves the
// id unregistered and the user's count at zero.
func TestSupersedeLeavesIDUnregisteredWhenOldLegClosed(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	first := dialTestClient(t, addr)
	reg := registrationFor(t, first, addr, pub, priv)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: reg}
	first.sendHello(hello)
	expectRegistered(t, first.readMessage())
	srv := r.srv

	srv.keys.mu.Lock()
	oldLeg := srv.registrations[reg.RendezvousId].leg
	srv.keys.mu.Unlock()
	srv.beforeRegistered = func(*leg) {
		oldLeg.closeWith(closePeerClosed)
	}

	second, clientTLS, clientConn := newPipeLeg(t, srv)
	remote := "127.0.0.1:1"
	source, admitted, beyond := srv.admit(remote)
	if !admitted {
		t.Fatal("the second leg was not admitted")
	}
	second.remote = remote
	second.source = source
	second.beyond = beyond
	second.authenticated = true
	second.key = keyedKey{owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
	srv.trackLeg(second)
	secondHello := &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          aliceKey,
		Request: &relaypb.ClientHello_Register{
			Register: registrationForConn(t, clientTLS, addr, pub, priv),
		},
	}
	_ = clientConn.Close()
	_ = clientTLS.Close()

	srv.handleRegister(second, secondHello)

	srv.keys.mu.Lock()
	defer srv.keys.mu.Unlock()
	if got := srv.registrations[reg.RendezvousId]; got != nil {
		t.Errorf("registration = %+v, want none", got)
	}
	if got := srv.limits.user("alice").registrations; got != 0 {
		t.Errorf("alice registrations = %d, want 0", got)
	}
}

// TestSupersedeSweptBeforeRegisteredSendsSuperseded checks that when the
// superseding leg is swept before its Registered write fails, the replaced
// registration leg is told Superseded and closed rather than left open and
// untracked.
func TestSupersedeSweptBeforeRegisteredSendsSuperseded(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	first := dialTestClient(t, addr)
	reg := registrationFor(t, first, addr, pub, priv)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: reg}
	first.sendHello(hello)
	expectRegistered(t, first.readMessage())
	srv := r.srv
	srv.beforeRegistered = func(l *leg) {
		l.closeWith(closeKeyInvalid)
	}

	second, clientTLS, clientConn := newPipeLeg(t, srv)
	remote := "127.0.0.1:2"
	source, admitted, beyond := srv.admit(remote)
	if !admitted {
		t.Fatal("the second leg was not admitted")
	}
	second.remote = remote
	second.source = source
	second.beyond = beyond
	second.authenticated = true
	second.key = keyedKey{owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
	srv.trackLeg(second)
	secondHello := &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          aliceKey,
		Request: &relaypb.ClientHello_Register{
			Register: registrationForConn(t, clientTLS, addr, pub, priv),
		},
	}
	_ = clientConn.Close()
	_ = clientTLS.Close()

	srv.handleRegister(second, secondHello)

	if msg := first.readMessage(); msg.GetSuperseded() == nil {
		t.Fatalf("old registration leg got %v, want Superseded", msg)
	}
	first.expectClosed()

	srv.keys.mu.Lock()
	defer srv.keys.mu.Unlock()
	if got := srv.registrations[reg.RendezvousId]; got != nil {
		t.Errorf("registration = %+v, want none", got)
	}
	if got := srv.limits.user("alice").registrations; got != 0 {
		t.Errorf("alice registrations = %d, want 0", got)
	}
}

// TestRegisteredBeforeJoinOffer checks that a registration leg's first frame is
// Registered, never a JoinOffer that a concurrent dial might send first.
func TestRegisteredBeforeJoinOffer(t *testing.T) {
	r := newTestRelay(t, nil)
	offerReached := make(chan struct{})
	dialResult := make(chan error, 1)
	r.srv.beforeJoinOffer = func(_, _ *leg) { close(offerReached) }
	r.srv.beforeRegistered = func(l *leg) {
		if l.tryLockWriter() {
			l.unlockWriter()
			t.Error("the registration leg's writer was free between install and Registered")
		}
		id := l.registration.rendezvousID
		go func() { dialResult <- rawDialForRendezvous(l.srv.addr(), bobKey, id) }()
		select {
		case <-offerReached:
		case <-time.After(2 * time.Second):
			t.Error("the dial never reached the join offer")
		}
	}
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	c := dialTestClient(t, addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, c, addr, pub, priv)}
	c.sendHello(hello)
	expectRegistered(t, c.readMessage())
	readJoinOffer(t, c)
	if err := <-dialResult; err != nil {
		t.Errorf("dial: %v", err)
	}
}

// TestSupersededCloseReasonWins checks that a leg superseded while its peer
// closes at once still logs superseded.
func TestSupersededCloseReasonWins(t *testing.T) {
	const iterations = 100
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, priv := testBrokerIdentity(t)

	prev, _ := registerTarget(t, addr, aliceKey, pub, priv)
	for i := 0; i < iterations; i++ {
		next := dialTestClient(t, addr)
		hello := testHello(relaypb.ProtocolVersion, aliceKey)
		hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, next, addr, pub, priv)}
		next.sendHello(hello)
		expectRegistered(t, next.readMessage())
		if msg := prev.readMessage(); msg.GetSuperseded() == nil {
			t.Fatalf("iteration %d: old leg got %v, want Superseded", i, msg)
		}
		_ = prev.conn.Close()
		prev = next
	}
	r.stop(t)

	superseded, peerClosed := 0, 0
	for _, line := range connLogDecode(t, r.log) {
		if testLogMessage(line) != "relay: connection closed" {
			continue
		}
		if connLogString(t, line, "kind") != string(connKindRegistration) {
			continue
		}
		switch connLogString(t, line, "close_reason") {
		case closeSuperseded:
			superseded++
		case closePeerClosed:
			peerClosed++
		}
	}
	if superseded != iterations {
		t.Errorf("superseded lines = %d, want %d", superseded, iterations)
	}
	if peerClosed != 0 {
		t.Errorf("peer_closed lines = %d, want 0", peerClosed)
	}
}

// rawDialForRendezvous dials id without a *testing.T helper, so it can run in a
// goroutine. It returns once the Dial frame is sent.
func rawDialForRendezvous(addr, key, id string) error {
	raw, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = raw.Close() }()
	conn := tls.Client(raw, testTLSConfig())
	if err := conn.Handshake(); err != nil {
		return err
	}
	hello := testHello(relaypb.ProtocolVersion, key)
	hello.Request = &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: id}}
	if err := relaypb.WriteFrame(conn, hello); err != nil {
		return err
	}
	return nil
}
