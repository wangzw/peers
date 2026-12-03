package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

// TestServerPresentsCertificate checks that the relay presents the configured
// certificate and negotiates the relay protocol's ALPN.
func TestServerPresentsCertificate(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	c := dialTestClient(t, addr)

	state := c.conn.ConnectionState()
	if state.NegotiatedProtocol != relaypb.ALPN {
		t.Errorf("negotiated protocol = %q, want %q", state.NegotiatedProtocol, relaypb.ALPN)
	}
	if len(state.PeerCertificates) != 1 || !bytes.Equal(state.PeerCertificates[0].Raw, r.cert.Certificate[0]) {
		t.Fatal("the relay did not present the configured certificate")
	}
	if got := len(c.exporter()); got != relaypb.ExporterLength {
		t.Errorf("exporter returned %d bytes, want %d", got, relaypb.ExporterLength)
	}
}

// TestServerTLSHandshake checks that TLS 1.2, no ALPN and another ALPN each
// fail the handshake.
func TestServerTLSHandshake(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)

	cases := []struct {
		name string
		conf *tls.Config
	}{
		{"tls 1.2", &tls.Config{
			MinVersion:         tls.VersionTLS12,
			MaxVersion:         tls.VersionTLS12,
			NextProtos:         []string{relaypb.ALPN},
			InsecureSkipVerify: true,
		}},
		{"no alpn", &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true,
		}},
		{"another alpn", &tls.Config{
			MinVersion:         tls.VersionTLS13,
			NextProtos:         []string{"peers-relay/2"},
			InsecureSkipVerify: true,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := dialRaw(t, addr)
			conn := tls.Client(raw, tc.conf)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := conn.HandshakeContext(ctx); err == nil {
				t.Fatal("handshake succeeded, want a failure")
			}
		})
	}
}

// TestServerProtocolVersion checks that an unsupported protocol_version is
// refused with PROTOCOL_VERSION.
func TestServerProtocolVersion(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	c := dialTestClient(t, addr)

	c.sendHello(testHello(relaypb.ProtocolVersion+1, aliceKey))
	msg := c.readMessage()
	if got := msg.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_PROTOCOL_VERSION {
		t.Fatalf("refused with %v, want PROTOCOL_VERSION", got)
	}
}

// TestServerKeyRejected checks that an unknown key, a disabled user's key and
// an empty key are refused with KEY_REJECTED.
func TestServerKeyRejected(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)

	cases := []struct {
		name string
		key  string
	}{
		{"unknown", strangerKey},
		{"disabled user", carolKey},
		{"empty", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := dialTestClient(t, addr)
			hello := testHello(relaypb.ProtocolVersion, tc.key)
			hello.Request = &relaypb.ClientHello_Register{Register: &relaypb.Register{}}
			c.sendHello(hello)
			msg := c.readMessage()
			if got := msg.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED {
				t.Fatalf("refused with %v, want KEY_REJECTED", got)
			}
		})
	}
}

// TestServerBadRequest checks that a ClientHello with no request, a malformed
// ClientHello and each handler this item does not implement yet are refused
// BAD_REQUEST, and that an authenticated refusal writes its connection log
// line.
func TestServerBadRequest(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	pub, _ := testBrokerIdentity(t)

	cases := []struct {
		name  string
		hello *relaypb.ClientHello
	}{
		{"no request", testHello(relaypb.ProtocolVersion, aliceKey)},
		{"register", func() *relaypb.ClientHello {
			h := testHello(relaypb.ProtocolVersion, aliceKey)
			h.Request = &relaypb.ClientHello_Register{Register: &relaypb.Register{PublicKey: pub}}
			return h
		}()},
		{"dial", func() *relaypb.ClientHello {
			h := testHello(relaypb.ProtocolVersion, aliceKey)
			h.Request = &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: "rid"}}
			return h
		}()},
		{"accept", func() *relaypb.ClientHello {
			h := testHello(relaypb.ProtocolVersion, aliceKey)
			h.Request = &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: make([]byte, 16)}}
			return h
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := dialTestClient(t, addr)
			c.sendHello(tc.hello)
			msg := c.readMessage()
			if got := msg.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST {
				t.Fatalf("refused with %v, want BAD_REQUEST", got)
			}
		})
	}

	t.Run("malformed frame", func(t *testing.T) {
		c := dialTestClient(t, addr)
		c.sendRawFrame([]byte{0x0f})
		msg := c.readMessage()
		if got := msg.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST {
			t.Fatalf("refused with %v, want BAD_REQUEST", got)
		}
	})

	r.stop(t)
	found := false
	for _, line := range connLogDecode(t, r.log) {
		if testLogMessage(line) != "relay: connection closed" {
			continue
		}
		if connLogString(t, line, "kind") == string(connKindRefused) &&
			connLogString(t, line, "close_reason") == "refused_bad_request" {
			found = true
		}
	}
	if !found {
		t.Error("no refused connection log line with refused_bad_request")
	}
}

// TestServerFrameTooLarge checks that a frame over 16 KiB closes the leg
// without a message.
func TestServerFrameTooLarge(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	c := dialTestClient(t, addr)

	c.sendOversizedFrameHeader()
	c.expectClosed()
}

// TestServerHandshakeTimeout checks that a client that sends nothing, and one
// that completes TLS but sends no ClientHello, are closed after the handshake
// deadline.
func TestServerHandshakeTimeout(t *testing.T) {
	const timeout = time.Second
	r := newTestRelay(t, func(cfg *Config) { cfg.handshakeTimeout = timeout })
	addr := r.start(t)

	t.Run("no bytes", func(t *testing.T) {
		start := time.Now()
		conn := dialRaw(t, addr)
		expectRawClosed(t, conn)
		if elapsed := time.Since(start); elapsed < timeout {
			t.Fatalf("closed after %v, want at least %v", elapsed, timeout)
		}
	})

	t.Run("no ClientHello", func(t *testing.T) {
		start := time.Now()
		c := dialTestClient(t, addr)
		c.expectClosed()
		if elapsed := time.Since(start); elapsed < timeout {
			t.Fatalf("closed after %v, want at least %v", elapsed, timeout)
		}
	})
}

// TestServerSourceLimit checks that a source holding the unauthenticated limit
// has its next connection closed at accept while another source connects.
func TestServerSourceLimit(t *testing.T) {
	sources := newTestSources()
	r := newTestRelay(t, func(cfg *Config) {
		cfg.maxUnauthenticatedPerSource = 1
		cfg.maxConnections = 100
	})
	r.srv.sourceOf = sources.sourceOf
	addr := r.start(t)

	first := dialTestClientFrom(t, addr, sources.localAddr(t, "198.51.100.1/32"), testTLSConfig())
	defer func() { _ = first.conn.Close() }()

	second := dialRawFrom(t, addr, sources.localAddr(t, "198.51.100.1/32"))
	expectRawClosed(t, second)

	other := dialTestClientFrom(t, addr, sources.localAddr(t, "198.51.100.2/32"), testTLSConfig())
	defer func() { _ = other.conn.Close() }()
}

// TestServerTotalLimit checks that a leg taken beyond the total is answered
// UNAVAILABLE after its ClientHello and that beyond 64 such legs a connection
// is closed at accept.
func TestServerTotalLimit(t *testing.T) {
	t.Run("answered beyond the total", func(t *testing.T) {
		r := newTestRelay(t, func(cfg *Config) {
			cfg.maxConnections = 1
			cfg.maxUnauthenticatedPerSource = 1000
		})
		addr := r.start(t)
		holder := dialRaw(t, addr)
		defer func() { _ = holder.Close() }()

		extra := dialTestClient(t, addr)
		extra.sendHello(testHello(relaypb.ProtocolVersion, aliceKey))
		msg := extra.readMessage()
		refused := msg.GetRefused()
		if refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE {
			t.Fatalf("refused with %v, want UNAVAILABLE", refused.GetReason())
		}
		if refused.GetRetryAfterMs() != 0 {
			t.Errorf("retry_after_ms = %d, want 0", refused.GetRetryAfterMs())
		}
	})

	t.Run("closed beyond the answered extras", func(t *testing.T) {
		r := newTestRelay(t, func(cfg *Config) {
			cfg.maxConnections = 1
			cfg.maxUnauthenticatedPerSource = 1000
			cfg.handshakeTimeout = 30 * time.Second
		})
		addr := r.start(t)
		holder := dialRaw(t, addr)
		defer func() { _ = holder.Close() }()

		for range maxAnsweredExtras {
			_ = dialRaw(t, addr)
		}
		over := dialRaw(t, addr)
		expectRawClosed(t, over)
	})
}

// TestServerStateTables checks that the state holds registrations, pending
// joins and relayed connections under its mutex.
func TestServerStateTables(t *testing.T) {
	r := newTestRelay(t, nil)
	s := r.srv
	reg := &registration{
		rendezvousID: "id",
		leg:          &leg{},
		user:         "alice",
		keyID:        aliceKeyID,
		publicKey:    []byte{1},
	}
	join := &pendingJoin{
		joinID:   []byte("join"),
		dialLeg:  &leg{},
		target:   reg,
		deadline: limitBase,
	}
	relayed := &relayedConn{
		dialLeg:    &leg{},
		acceptLeg:  &leg{},
		dialerUser: "bob",
		targetUser: "alice",
		bytesUp:    1,
		bytesDown:  2,
	}

	s.keys.mu.Lock()
	s.registrations[reg.rendezvousID] = reg
	s.joins[string(join.joinID)] = join
	s.relayed[relayed] = struct{}{}
	gotReg := s.registrations["id"]
	gotJoin := s.joins["join"]
	relayedCount := len(s.relayed)
	s.keys.mu.Unlock()

	if gotReg != reg || gotReg.publicKey[0] != 1 || gotReg.keyID != aliceKeyID {
		t.Errorf("registration = %+v", gotReg)
	}
	if gotJoin != join || gotJoin.deadline != limitBase || gotJoin.target != reg {
		t.Errorf("pending join = %+v", gotJoin)
	}
	if relayedCount != 1 || relayed.dialerUser != "bob" || relayed.targetUser != "alice" ||
		relayed.bytesUp != 1 || relayed.bytesDown != 2 {
		t.Errorf("relayed connection = %+v", relayed)
	}
}

// TestLegSourceReleasedAfterAuthentication checks that a leg stops counting
// against its source once its key is valid.
func TestLegSourceReleasedAfterAuthentication(t *testing.T) {
	cfg := defaultConfig()
	cert := testRelayCert(t)
	s := newServer(cfg, &cert, newKeyState(testKeyFile().KeySet()), nil)

	source, admitted, beyond := s.admit("198.51.100.7:1234")
	if !admitted || beyond {
		t.Fatalf("admit = %v, beyond = %v; want true, false", admitted, beyond)
	}
	l := &leg{srv: s, remote: "198.51.100.7:1234", source: source}
	kk, ok := s.authenticate(l, aliceKey)
	if !ok {
		t.Fatal("alice's key did not resolve")
	}
	if kk.owner.User != "alice" || kk.owner.KeyID != aliceKeyID {
		t.Errorf("key = %+v, want alice/%s", kk.owner, aliceKeyID)
	}

	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	if got := s.limits.sources[source]; got != 0 {
		t.Errorf("source count = %d after authentication, want 0", got)
	}
	if s.limits.open != 1 {
		t.Errorf("open connections = %d, want 1", s.limits.open)
	}
}

// TestServerStopClosesLegs checks that cancelling the context closes every leg,
// that the caller sees every goroutine ended, and that an unauthenticated leg
// writes only the per-source line.
func TestServerStopClosesLegs(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.handshakeTimeout = 30 * time.Second })
	addr := r.start(t)
	c := dialTestClient(t, addr)

	r.stop(t)
	c.expectClosed()

	lines := connLogDecode(t, r.log)
	unauthenticated := 0
	for _, line := range lines {
		switch testLogMessage(line) {
		case "relay: connection closed":
			t.Errorf("an unauthenticated leg wrote a connection closed line: %v", line)
		case "relay: unauthenticated connections":
			unauthenticated++
			if got := connLogString(t, line, "source"); got != "127.0.0.1/32" {
				t.Errorf("source = %q, want 127.0.0.1/32", got)
			}
			if got := connLogInt(t, line, "count"); got != 1 {
				t.Errorf("count = %d, want 1", got)
			}
		}
	}
	if unauthenticated != 1 {
		t.Errorf("wrote %d unauthenticated lines, want 1", unauthenticated)
	}
}

// TestServerStartErrors checks that a start failure returns an error and
// leaves no listener.
func TestServerStartErrors(t *testing.T) {
	cfg := defaultConfig()
	cfg.listen = "127.0.0.1:0"

	t.Run("no certificate", func(t *testing.T) {
		s := newServer(cfg, nil, newKeyState(nil), nil)
		if err := s.start(context.Background()); err == nil {
			t.Fatal("start without a certificate succeeded")
		}
	})

	t.Run("address in use", func(t *testing.T) {
		r := newTestRelay(t, nil)
		addr := r.start(t)
		cert := testRelayCert(t)
		bound := defaultConfig()
		bound.listen = addr
		s := newServer(bound, &cert, newKeyState(nil), nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := s.start(ctx); err == nil {
			t.Fatal("start on a bound address succeeded")
		}
	})
}

// TestServerStartServer checks the entry point Run uses: it binds, serves, and
// stops when the context ends.
func TestServerStartServer(t *testing.T) {
	cfg := defaultConfig()
	cfg.listen = "127.0.0.1:0"
	cert := testRelayCert(t)
	ctx, cancel := context.WithCancel(context.Background())
	s, err := startServer(ctx, cfg, &cert, newKeyState(testKeyFile().KeySet()), nil)
	if err != nil {
		t.Fatalf("startServer: %v", err)
	}
	c := dialTestClient(t, s.addr())

	cancel()
	s.wait()
	c.expectClosed()
}

// TestServerAdmissionDefaults checks the per-source prefix rule used when the
// seam is not replaced.
func TestServerAdmissionDefaults(t *testing.T) {
	r := newTestRelay(t, nil)
	source, admitted, beyond := r.srv.admit("203.0.113.9:443")
	if source != "203.0.113.9/32" || !admitted || beyond {
		t.Fatalf("admit = %q, %v, %v; want 203.0.113.9/32, true, false", source, admitted, beyond)
	}
}
