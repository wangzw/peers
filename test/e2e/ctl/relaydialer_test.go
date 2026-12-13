package ctl_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/ctl"
)

// ctlRelaySettings is the client settings of the test target registered at a
// fake relay.
type ctlRelaySettings struct{ entry config.RelayEntry }

func (s ctlRelaySettings) Relays() []config.RelayEntry { return []config.RelayEntry{s.entry} }
func (ctlRelaySettings) ReconnectMin() time.Duration   { return 100 * time.Millisecond }
func (ctlRelaySettings) ReconnectMax() time.Duration   { return 400 * time.Millisecond }
func (ctlRelaySettings) ReconnectGrace() time.Duration { return 400 * time.Millisecond }
func (ctlRelaySettings) DialTimeout() time.Duration    { return 5 * time.Second }

// ctlTestAPIKey returns a relay API key of the form the engine accepts.
func ctlTestAPIKey() string { return "prk_" + strings.Repeat("a", 52) }

// startCtlRelayTarget registers a version 2 target at relay and returns its
// rendezvous id and a channel of the connections it accepts.
func startCtlRelayTarget(t *testing.T, relay *relaytest.Relay) (string, <-chan net.Conn) {
	t.Helper()
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "target", Address: relay.Addr(), APIKey: ctlTestAPIKey(), Register: true}
	accepted := make(chan net.Conn, 16)
	client, err := relayclient.New(relayclient.Options{
		Identity:   identity,
		Settings:   ctlRelaySettings{entry: entry},
		OnAccepted: func(conn net.Conn, purpose relayclient.Purpose) { accepted <- conn },
		RootCAs:    relay.RootCAs(),
	})
	if err != nil {
		t.Fatalf("creating the target client: %v", err)
	}
	client.Start()
	t.Cleanup(client.Close)
	id, err := relayaddr.ID(relay.Addr(), identity.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the target's rendezvous id: %v", err)
	}
	relay.WaitRegistered(t, id)
	return id, accepted
}

// TestCtlRelayDialer drives the test relay dialer through the control protocol
// and checks the hold count and the stop.
func TestCtlRelayDialer(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), relay.CAPEM(), 0o644); err != nil {
		t.Fatalf("writing the relay authority: %v", err)
	}
	id, accepted := startCtlRelayTarget(t, relay)
	_, _, client := newTestAgentWithExtra(t, map[string]string{"SSL_CERT_DIR": trustDir})
	ctx := context.Background()

	if err := client.StartRelayDialer(ctx, ctl.RelayDialerStartRequest{
		Relay:  relay.Addr(),
		APIKey: ctlTestAPIKey(),
		ID:     id,
		Mode:   "hold",
		Hold:   1,
	}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}

	var conn net.Conn
	select {
	case conn = <-accepted:
	case <-time.After(10 * time.Second):
		t.Fatal("the target accepted no connection")
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		status, err := client.RelayDialerStatus(ctx, struct{}{})
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		if status.Open == 1 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the relay dialer holds %d connections, want 1", status.Open)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("closing the accepted connection: %v", err)
	}
	if err := client.StopRelayDialer(ctx, struct{}{}); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}
