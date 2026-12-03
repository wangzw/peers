package link

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/wangzw/peers/internal/testkit/linktest"
)

// TestClientHandshakeChecksIdentityInsideHandshake checks that the expectation
// runs inside the TLS handshake, before this side presents its certificate.
func TestClientHandshakeChecksIdentityInsideHandshake(t *testing.T) {
	t.Run("failing check presents no certificate", func(t *testing.T) {
		serverID := linktest.NewIdentity(t)
		recorder := startTLSRecorder(t, serverID)
		client := newTransportTestLink(t)

		raw, err := net.Dial("tcp", recorder.addr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		_, _, err = client.clientHandshake(context.Background(), raw, func(Fingerprint) bool { return false })
		var mismatch *identityMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("clientHandshake error = %v, want *identityMismatchError", err)
		}
		if mismatch.Presented != serverID.Fingerprint {
			t.Fatalf("mismatch presented = %s, want %s", mismatch.Presented, serverID.Fingerprint)
		}
		waitFor(t, func() bool { return recorder.finished.Load() >= 1 })
		if n := recorder.completed.Load(); n != 0 {
			t.Fatalf("server completed %d handshakes, want 0", n)
		}
		if n := recorder.clientCerts.Load(); n != 0 {
			t.Fatalf("server saw %d client certificates, want 0", n)
		}
	})

	t.Run("passing check presents the certificate", func(t *testing.T) {
		serverID := linktest.NewIdentity(t)
		recorder := startTLSRecorder(t, serverID)
		client := newTransportTestLink(t)

		raw, err := net.Dial("tcp", recorder.addr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		tc, id, err := client.clientHandshake(context.Background(), raw, func(presented Fingerprint) bool {
			return presented == serverID.Fingerprint
		})
		if err != nil {
			t.Fatalf("clientHandshake: %v", err)
		}
		t.Cleanup(func() { _ = tc.Close() })
		if id.fp != serverID.Fingerprint {
			t.Fatalf("identity = %s, want %s", id.fp, serverID.Fingerprint)
		}
		waitFor(t, func() bool { return recorder.completed.Load() >= 1 })
		if n := recorder.clientCerts.Load(); n < 1 {
			t.Fatalf("server saw %d client certificates, want 1", n)
		}
	})

	t.Run("nil check presents the certificate", func(t *testing.T) {
		serverID := linktest.NewIdentity(t)
		recorder := startTLSRecorder(t, serverID)
		client := newTransportTestLink(t)

		raw, err := net.Dial("tcp", recorder.addr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		tc, _, err := client.clientHandshake(context.Background(), raw, nil)
		if err != nil {
			t.Fatalf("clientHandshake: %v", err)
		}
		t.Cleanup(func() { _ = tc.Close() })
		waitFor(t, func() bool { return recorder.completed.Load() >= 1 })
		if n := recorder.clientCerts.Load(); n < 1 {
			t.Fatalf("server saw %d client certificates, want 1", n)
		}
	})
}
