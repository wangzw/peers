package node

import (
	"os"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// TestRelayDialerHold keeps three connections joined through a scripted relay,
// replaces one the relay closes, and reports the count.
func TestRelayDialerHold(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	tb := NewTB("relay-dialer", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir()}, os.Args[0], t.TempDir())
	defer func() { _ = agent.Close() }()

	const apiKey = "relay-dialer-key"
	const id = "0123456789abcdefghjkmnpqrstvwxyz"
	if err := agent.StartRelayDialer(RelayDialerSpec{
		Relay:       relay.Addr(),
		APIKey:      apiKey,
		Fingerprint: relay.Fingerprint(),
		ID:          id,
		Mode:        RelayDialerHold,
		Hold:        3,
	}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}

	legs := make([]*relaytest.Leg, 0, 3)
	for i := 0; i < 3; i++ {
		leg := relay.Next(t)
		if got := leg.Hello().GetDial().GetRendezvousId(); got != id {
			t.Fatalf("leg %d dials %q, want %q", i+1, got, id)
		}
		if got := leg.Hello().GetApiKey(); got != apiKey {
			t.Fatalf("leg %d carries key %q, want %q", i+1, got, apiKey)
		}
		joinLeg(t, leg)
		legs = append(legs, leg)
	}
	dialerWaitOpen(t, agent, 3)

	legs[0].Close()
	joinLeg(t, relay.Next(t))
	dialerWaitOpen(t, agent, 3)

	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

func joinLeg(t *testing.T, leg *relaytest.Leg) {
	t.Helper()
	if err := leg.Send(&relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}); err != nil {
		t.Fatalf("joining the leg: %v", err)
	}
}

func dialerWaitOpen(t *testing.T, agent *Agent, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last int
	for {
		status, err := agent.RelayDialerStatus()
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		last = status.Open
		if last == want {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the relay dialer holds %d connections, want %d", last, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
