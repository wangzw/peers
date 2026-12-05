package node

import (
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
)

// TestStressForwarderResetConnsHalfClosedFixedHelper runs the half-closed reset
// scenario 2000 times against forwardTestWriteReset.
func TestStressForwarderResetConnsHalfClosedFixedHelper(t *testing.T) {
	for i := range 2000 {
		t.Run(fmt.Sprintf("round-%d", i), func(t *testing.T) {
			upstream, accepted := forwardTestUpstream(t)
			f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
			if err != nil {
				t.Fatalf("starting the forwarder: %v", err)
			}
			t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

			down := forwardTestDial(t, f.Addr())
			up := forwardTestAccept(t, accepted)
			if _, err := down.Write([]byte("x")); err != nil {
				t.Fatalf("writing up: %v", err)
			}
			forwardTestRead(t, up, "x")

			if err := down.CloseWrite(); err != nil {
				t.Fatalf("half-closing the downstream: %v", err)
			}
			_ = up.SetReadDeadline(time.Now().Add(5 * time.Second))
			if n, err := up.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("upstream read after the half-close = (%d, %v), want (0, EOF)", n, err)
			}
			if got := f.ResetConns(); got != 1 {
				t.Fatalf("ResetConns() after a half-close = %d, want 1", got)
			}
			forwardTestReadReset(t, down)
			forwardTestWriteReset(t, up)
		})
	}
}
