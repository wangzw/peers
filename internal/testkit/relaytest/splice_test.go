package relaytest

import (
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayws"
)

// TestSpliceCarriesBytesBothWays checks that the relay joins two data
// connections and carries payload in both directions.
func TestSpliceCarriesBytesBothWays(t *testing.T) {
	r := New(t, Options{})
	dialer := newProtoPeer(t, r, protoKey("d"))
	target := newProtoPeer(t, r, protoKey("t"))
	target.register()
	dialerConn, targetConn, _ := splice(t, dialer, target)

	buf := make([]byte, 128)
	toTarget := []byte("dialer to target")
	if err := dialerConn.WriteBinary(toTarget); err != nil {
		t.Fatalf("dialer write: %v", err)
	}
	frame, err := targetConn.NextFrame(buf)
	if err != nil {
		t.Fatalf("target read: %v", err)
	}
	if frame.Kind != relayws.FrameBinary || string(buf[:frame.N]) != string(toTarget) {
		t.Fatalf("target read %q, want %q", buf[:frame.N], toTarget)
	}

	toDialer := []byte("target to dialer")
	if err := targetConn.WriteBinary(toDialer); err != nil {
		t.Fatalf("target write: %v", err)
	}
	frame, err = dialerConn.NextFrame(buf)
	if err != nil {
		t.Fatalf("dialer read: %v", err)
	}
	if frame.Kind != relayws.FrameBinary || string(buf[:frame.N]) != string(toDialer) {
		t.Fatalf("dialer read %q, want %q", buf[:frame.N], toDialer)
	}
}
