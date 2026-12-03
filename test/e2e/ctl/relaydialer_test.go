package ctl_test

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/test/e2e/ctl"
)

// TestCtlRelayDialer drives the test relay dialer through the control protocol
// and checks the hold count and the stop.
func TestCtlRelayDialer(t *testing.T) {
	_, client := newTestAgent(t)
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	ctx := context.Background()

	const id = "0123456789abcdefghjkmnpqrstvwxyz"
	if err := client.StartRelayDialer(ctx, ctl.RelayDialerStartRequest{
		Relay:       relay.Addr(),
		Fingerprint: relay.Fingerprint(),
		APIKey:      "ctl-relay-key",
		ID:          id,
		Mode:        "hold",
		Hold:        2,
	}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}

	for i := 0; i < 2; i++ {
		leg := relay.Next(t)
		if got := leg.Hello().GetDial().GetRendezvousId(); got != id {
			t.Fatalf("leg %d dials %q, want %q", i+1, got, id)
		}
		if err := leg.Send(&relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}); err != nil {
			t.Fatalf("joining leg %d: %v", i+1, err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		status, err := client.RelayDialerStatus(ctx, struct{}{})
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		if status.Open == 2 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the relay dialer holds %d connections, want 2", status.Open)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := client.StopRelayDialer(ctx, struct{}{}); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}
