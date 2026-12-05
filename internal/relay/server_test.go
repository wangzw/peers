package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strings"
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

// waitUnauthenticated waits until conns has counted at least want legs from
// source that closed without a valid key.
func waitUnauthenticated(t *testing.T, conns *connLog, source string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		count := 0
		conns.mu.Lock()
		if entry := conns.unauthed[source]; entry != nil {
			count = entry.count
		}
		conns.mu.Unlock()
		if count >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("counted %d unauthenticated legs from %s, want %d", count, source, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitAccepted waits until the relay has accepted the connection and tracked
// its leg. A reset sent before the relay accepts is dropped on a BSD-derived
// kernel such as macOS's, where the pending connection is discarded and Go's
// accept retries silently, so a test that resets must wait for the leg first.
func waitAccepted(t *testing.T, s *server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.keys.mu.Lock()
		n := len(s.legs)
		s.keys.mu.Unlock()
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the relay did not accept the connection")
		}
		time.Sleep(time.Millisecond)
	}
}

// takeUnauthenticated flushes the connection log and returns the
// unauthenticated line of source, failing when there is no such line.
func takeUnauthenticated(t *testing.T, r *testRelay, source string) map[string]any {
	t.Helper()
	r.srv.conns.flush()
	var found map[string]any
	for _, line := range connLogDecode(t, r.log) {
		if testLogMessage(line) != "relay: unauthenticated connections" {
			continue
		}
		if connLogString(t, line, "source") != source {
			continue
		}
		if found != nil {
			t.Fatalf("two unauthenticated lines for %s", source)
		}
		found = line
	}
	if found == nil {
		t.Fatalf("no unauthenticated line for %s", source)
	}
	return found
}

// checkUnauthenticated checks the count and reason counts of an unauthenticated
// line; a reason absent from reasons must be absent from the line.
func checkUnauthenticated(t *testing.T, line map[string]any, count int64, reasons map[string]int64) {
	t.Helper()
	if got := connLogInt(t, line, "count"); got != count {
		t.Errorf("count = %d, want %d", got, count)
	}
	for _, reason := range tlsReasons {
		want, ok := reasons[reason]
		if !ok {
			connLogAbsent(t, line, reason)
			continue
		}
		if got := connLogInt(t, line, reason); got != want {
			t.Errorf("%s = %d, want %d", reason, got, want)
		}
	}
}

// TestServerHandshakeReasons checks that a leg without the ALPN and one with
// TLS 1.2 and the ALPN are counted by reason in the unauthenticated
// connections line.
func TestServerHandshakeReasons(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)

	configs := []*tls.Config{
		{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true},
		{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12, NextProtos: []string{relaypb.ALPN}, InsecureSkipVerify: true},
	}
	for _, conf := range configs {
		conn := tls.Client(dialRaw(t, addr), conf)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := conn.HandshakeContext(ctx)
		cancel()
		if err == nil {
			t.Fatal("TLS handshake succeeded, want a failure")
		}
	}

	waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 2)
	r.srv.conns.flush()
	lines := connLogDecode(t, r.log)
	if len(lines) != 1 {
		t.Fatalf("wrote %d lines, want 1", len(lines))
	}
	line := lines[0]
	if got := connLogString(t, line, "source"); got != "127.0.0.1/32" {
		t.Errorf("source = %q, want 127.0.0.1/32", got)
	}
	if got := connLogInt(t, line, "count"); got != 2 {
		t.Errorf("count = %d, want 2", got)
	}
	if got := connLogInt(t, line, "tls_no_alpn"); got != 1 {
		t.Errorf("tls_no_alpn = %d, want 1", got)
	}
	if got := connLogInt(t, line, "tls_unsupported_version"); got != 1 {
		t.Errorf("tls_unsupported_version = %d, want 1", got)
	}
}

// failClientHandshake dials addr and completes a TLS handshake that must fail.
func failClientHandshake(t *testing.T, addr string, conf *tls.Config) {
	t.Helper()
	conn := tls.Client(dialRaw(t, addr), conf)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.HandshakeContext(ctx); err == nil {
		t.Fatal("TLS handshake succeeded, want a failure")
	}
}

// TestServerHandshakeReasonNoALPN checks that a client offering no usable ALPN
// is counted tls_no_alpn, including a TLS 1.2 client that also offers none.
func TestServerHandshakeReasonNoALPN(t *testing.T) {
	cases := []struct {
		name string
		conf *tls.Config
	}{
		{"tls 1.3 without alpn", &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true,
		}},
		{"tls 1.3 with peers-relay/2", &tls.Config{
			MinVersion:         tls.VersionTLS13,
			NextProtos:         []string{"peers-relay/2"},
			InsecureSkipVerify: true,
		}},
		{"tls 1.2 without alpn", &tls.Config{
			MinVersion:         tls.VersionTLS12,
			MaxVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRelay(t, nil)
			addr := r.start(t)
			failClientHandshake(t, addr, tc.conf)

			waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
			line := takeUnauthenticated(t, r, "127.0.0.1/32")
			checkUnauthenticated(t, line, 1, map[string]int64{tlsNoALPN: 1})
		})
	}
}

// TestServerHandshakeReasonUnsupportedVersion checks that a client offering the
// ALPN but only TLS 1.2 is counted tls_unsupported_version.
func TestServerHandshakeReasonUnsupportedVersion(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	failClientHandshake(t, addr, &tls.Config{
		MinVersion:         tls.VersionTLS12,
		MaxVersion:         tls.VersionTLS12,
		NextProtos:         []string{relaypb.ALPN},
		InsecureSkipVerify: true,
	})

	waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
	line := takeUnauthenticated(t, r, "127.0.0.1/32")
	checkUnauthenticated(t, line, 1, map[string]int64{tlsUnsupportedVersion: 1})
}

// TestServerHandshakeReasonNotTLS checks that plain HTTP and a PROXY protocol
// header are counted tls_not_tls.
func TestServerHandshakeReasonNotTLS(t *testing.T) {
	cases := []struct {
		name    string
		payload string
	}{
		{"http", "GET / HTTP/1.1\r\nHost: example\r\n\r\n"},
		{"proxy v1", "PROXY TCP4 192.0.2.1 192.0.2.2 1234 80\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRelay(t, nil)
			addr := r.start(t)
			conn := dialRaw(t, addr)
			if _, err := conn.Write([]byte(tc.payload)); err != nil {
				t.Fatalf("write %s: %v", tc.name, err)
			}

			waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
			line := takeUnauthenticated(t, r, "127.0.0.1/32")
			checkUnauthenticated(t, line, 1, map[string]int64{tlsNotTLS: 1})
		})
	}
}

// TestServerHandshakeReasonAlert checks that a client aborting the handshake
// with a TLS alert is counted tls_alert.
func TestServerHandshakeReasonAlert(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	conf := testTLSConfig()
	conf.VerifyConnection = func(tls.ConnectionState) error {
		return errors.New("certificate rejected")
	}
	failClientHandshake(t, addr, conf)

	waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
	line := takeUnauthenticated(t, r, "127.0.0.1/32")
	checkUnauthenticated(t, line, 1, map[string]int64{tlsAlert: 1})
}

// TestServerHandshakeReasonTimeout checks that a client sending nothing, and
// one stalling inside a ClientHello record, are counted tls_timeout.
func TestServerHandshakeReasonTimeout(t *testing.T) {
	cases := []struct {
		name string
		send []byte
	}{
		{"no bytes", nil},
		{"partial client hello", []byte{0x16, 0x03, 0x01, 0x00, 0x20, 0x01, 0x00}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRelay(t, func(cfg *Config) { cfg.handshakeTimeout = 200 * time.Millisecond })
			addr := r.start(t)
			conn := dialRaw(t, addr)
			if len(tc.send) > 0 {
				if _, err := conn.Write(tc.send); err != nil {
					t.Fatalf("write partial ClientHello: %v", err)
				}
			}

			waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
			line := takeUnauthenticated(t, r, "127.0.0.1/32")
			checkUnauthenticated(t, line, 1, map[string]int64{tlsTimeout: 1})
		})
	}
}

// TestServerHandshakeReasonPeerClosed checks that a connection closed without
// bytes, one closed inside a ClientHello record, and one reset are counted
// tls_peer_closed.
func TestServerHandshakeReasonPeerClosed(t *testing.T) {
	cases := []struct {
		name string
		act  func(t *testing.T, conn net.Conn)
	}{
		{"closed without bytes", func(t *testing.T, conn net.Conn) {
			if err := conn.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		}},
		{"closed inside a client hello", func(t *testing.T, conn net.Conn) {
			if _, err := conn.Write([]byte{0x16, 0x03, 0x01, 0x00, 0x20, 0x01}); err != nil {
				t.Fatalf("write partial ClientHello: %v", err)
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		}},
		{"reset", func(t *testing.T, conn net.Conn) {
			tcp, ok := conn.(*net.TCPConn)
			if !ok {
				t.Fatalf("connection is %T, want *net.TCPConn", conn)
			}
			if err := tcp.SetLinger(0); err != nil {
				t.Fatalf("set linger: %v", err)
			}
			if err := tcp.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRelay(t, nil)
			addr := r.start(t)
			conn := dialRaw(t, addr)
			waitAccepted(t, r.srv)
			tc.act(t, conn)

			waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
			line := takeUnauthenticated(t, r, "127.0.0.1/32")
			checkUnauthenticated(t, line, 1, map[string]int64{tlsPeerClosed: 1})
		})
	}
}

// TestServerHandshakeReasonOther checks that a handshake record whose body does
// not decode as a ClientHello is counted tls_other.
func TestServerHandshakeReasonOther(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	conn := dialRaw(t, addr)
	body := []byte{0x02, 0x00, 0x00, 0x00}
	record := append([]byte{0x16, 0x03, 0x01, 0x00, byte(len(body))}, body...)
	if _, err := conn.Write(record); err != nil {
		t.Fatalf("write handshake record: %v", err)
	}

	waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
	line := takeUnauthenticated(t, r, "127.0.0.1/32")
	checkUnauthenticated(t, line, 1, map[string]int64{tlsOther: 1})
}

// TestServerHandshakeReasonNoneAfterTLS checks that a leg refused KEY_REJECTED
// after a completed TLS handshake adds to count with no reason field.
func TestServerHandshakeReasonNoneAfterTLS(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	c := dialTestClient(t, addr)
	c.sendHello(testHello(relaypb.ProtocolVersion, strangerKey))
	if got := c.readMessage().GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED {
		t.Fatalf("refused with %v, want KEY_REJECTED", got)
	}

	waitUnauthenticated(t, r.srv.conns, "127.0.0.1/32", 1)
	line := takeUnauthenticated(t, r, "127.0.0.1/32")
	checkUnauthenticated(t, line, 1, nil)
}

// TestServerHandshakeReasonNoneAtStop checks that a connection still in its
// handshake when the relay stops adds to count with no reason field.
func TestServerHandshakeReasonNoneAtStop(t *testing.T) {
	r := newTestRelay(t, func(cfg *Config) { cfg.handshakeTimeout = 30 * time.Second })
	addr := r.start(t)

	reached := make(chan struct{})
	release := make(chan struct{})
	conf := testTLSConfig()
	conf.VerifyConnection = func(tls.ConnectionState) error {
		close(reached)
		<-release
		return errors.New("released")
	}
	client := tls.Client(dialRaw(t, addr), conf)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = client.Handshake()
	}()

	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the client did not reach the certificate check")
	}

	r.stop(t)
	close(release)
	<-done

	var found map[string]any
	for _, line := range connLogDecode(t, r.log) {
		if testLogMessage(line) != "relay: unauthenticated connections" {
			continue
		}
		if connLogString(t, line, "source") == "127.0.0.1/32" {
			found = line
		}
	}
	if found == nil {
		t.Fatal("no unauthenticated line for 127.0.0.1/32")
	}
	checkUnauthenticated(t, found, 1, nil)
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

// TestServerKeyRejectedWithoutARequest checks that the key is authenticated
// before the request is inspected: a requestless ClientHello with an unknown key
// is refused KEY_REJECTED, not BAD_REQUEST. The harness's requestless key probe
// relies on this order to tell a key the relay has not adopted from one it has.
func TestServerKeyRejectedWithoutARequest(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)
	c := dialTestClient(t, addr)

	c.sendHello(testHello(relaypb.ProtocolVersion, strangerKey))
	if got := c.readMessage().GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED {
		t.Fatalf("refused with %v, want KEY_REJECTED", got)
	}
}

// TestServerBadRequest checks that a ClientHello with no request and a
// malformed ClientHello are refused BAD_REQUEST, and that an authenticated
// refusal writes its connection log line.
func TestServerBadRequest(t *testing.T) {
	r := newTestRelay(t, nil)
	addr := r.start(t)

	cases := []struct {
		name  string
		hello *relaypb.ClientHello
	}{
		{"no request", testHello(relaypb.ProtocolVersion, aliceKey)},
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
			for key := range line {
				if strings.HasPrefix(key, "tls_") {
					t.Errorf("a leg stopped by the relay carries %q", key)
				}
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
