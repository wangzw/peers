package node

import (
	"crypto/x509"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// TestRelayDialerRootCAsFollowTheAgentEnvironment checks that the agent's relay
// client trusts the node's trust directory and reads none when the environment
// carries no SSL_CERT_DIR.
func TestRelayDialerRootCAsFollowTheAgentEnvironment(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	other := newRelayProbeTestCert(t, "127.0.0.1")
	bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
	if err := os.WriteFile(bundle, other.caPEM, 0o644); err != nil {
		t.Fatalf("writing the system bundle: %v", err)
	}
	redirectRelayProbeRoots(t, bundle, "")

	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), cert.caPEM, 0o644); err != nil {
		t.Fatalf("writing the test authority: %v", err)
	}
	agentWith := func(t *testing.T, extra map[string]string) *Agent {
		t.Helper()
		tb := NewTB("relay-roots", t.TempDir())
		agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: extra}, os.Args[0], t.TempDir())
		t.Cleanup(func() { _ = agent.Close() })
		return agent
	}

	t.Run("trust directory is trusted", func(t *testing.T) {
		pool := agentWith(t, map[string]string{"SSL_CERT_DIR": trustDir}).relayRootCAs()
		if pool == nil {
			t.Fatal("relayRootCAs returned nil although the trust directory holds an authority")
		}
		if _, err := cert.cert.Leaf.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Fatalf("the leaf did not verify against the agent's roots: %v", err)
		}
	})

	t.Run("no trust directory is read", func(t *testing.T) {
		pool := agentWith(t, map[string]string{"SSL_CERT_DIR": ""}).relayRootCAs()
		if pool == nil {
			t.Fatal("relayRootCAs returned nil although the system bundle holds an authority")
		}
		if _, err := cert.cert.Leaf.Verify(x509.VerifyOptions{Roots: pool}); err == nil {
			t.Fatal("the leaf verified although the agent reads no trust directory")
		}
	})

	t.Run("no certificate leaves the system roots", func(t *testing.T) {
		emptyBundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
		if err := os.WriteFile(emptyBundle, nil, 0o644); err != nil {
			t.Fatalf("writing the empty system bundle: %v", err)
		}
		redirectRelayProbeRoots(t, emptyBundle, "")
		if pool := agentWith(t, map[string]string{"SSL_CERT_DIR": ""}).relayRootCAs(); pool != nil {
			t.Fatalf("relayRootCAs = %v, want nil when no certificate was added", pool)
		}
	})
}

// TestRelayRootCAsFailsOnUnreadableBundle checks that a system bundle the agent
// cannot read fails the test instead of silently leaving the product's roots,
// which would show only as an unknown authority. A directory named as the
// bundle is a read the agent cannot carry out on every platform and every uid.
func TestRelayRootCAsFailsOnUnreadableBundle(t *testing.T) {
	redirectRelayProbeRoots(t, t.TempDir(), "")
	agent := NewAgent(NewTB("relay-roots", t.TempDir()), BaseEnv{
		Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: map[string]string{"SSL_CERT_DIR": ""},
	}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	var pool *x509.CertPool
	fatal, ok := catchFatal(func() { pool = agent.relayRootCAs() })
	if !ok {
		t.Fatalf("relayRootCAs = %v, want a failure on the unreadable bundle", pool)
	}
	if !strings.Contains(fatal.Msg, "reading the system bundle") {
		t.Fatalf("relayRootCAs failed with %q, want the bundle read", fatal.Msg)
	}
}

// TestRelayRootCAsWithoutTheSystemBundle checks that a platform where the Linux
// system bundle does not exist, as macOS is, still builds the roots from the
// node's trust directory instead of failing the test.
func TestRelayRootCAsWithoutTheSystemBundle(t *testing.T) {
	cert := newRelayProbeTestCert(t, "127.0.0.1")
	redirectRelayProbeRoots(t, filepath.Join(t.TempDir(), "ca-certificates.crt"), "")
	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), cert.caPEM, 0o644); err != nil {
		t.Fatalf("writing the test authority: %v", err)
	}
	agent := NewAgent(NewTB("relay-roots", t.TempDir()), BaseEnv{
		Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: map[string]string{"SSL_CERT_DIR": trustDir},
	}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	var pool *x509.CertPool
	if fatal, ok := catchFatal(func() { pool = agent.relayRootCAs() }); ok {
		t.Fatalf("relayRootCAs failed on a missing system bundle: %s", fatal.Msg)
	}
	if pool == nil {
		t.Fatal("relayRootCAs returned nil although the trust directory holds an authority")
	}
	if _, err := cert.cert.Leaf.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
		t.Fatalf("the leaf did not verify against the agent's roots: %v", err)
	}
}

// catchFatal runs fn and reports the FatalError a node TB raises, re-raising
// any other panic.
func catchFatal(fn func()) (fatal FatalError, ok bool) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		var isFatal bool
		fatal, isFatal = r.(FatalError)
		if !isFatal {
			panic(r)
		}
		ok = true
	}()
	fn()
	return
}

// TestRelayDialerTrustsTheNodeTrustDir checks that the dialer's product relay
// client verifies the relay against the node's trust directory: the relay's
// authority exists only there, so dropping the pooled roots from the client
// fails the connection.
func TestRelayDialerTrustsTheNodeTrustDir(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), relay.CAPEM(), 0o644); err != nil {
		t.Fatalf("writing the relay authority: %v", err)
	}
	bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
	if err := os.WriteFile(bundle, nil, 0o644); err != nil {
		t.Fatalf("writing the system bundle: %v", err)
	}
	redirectRelayProbeRoots(t, bundle, "")

	agent := NewAgent(NewTB("relay-dialer", t.TempDir()), BaseEnv{
		Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: map[string]string{"SSL_CERT_DIR": trustDir},
	}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	const id = "0123456789abcdefghjkmnpqrstvwxyz"
	if err := agent.StartRelayDialer(RelayDialerSpec{
		Relay:  relay.Addr(),
		APIKey: "relay-dialer-key",
		ID:     id,
		Mode:   RelayDialerHold,
		Hold:   1,
	}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	joinLeg(t, relay.Next(t))
	dialerWaitOpen(t, agent, 1)

	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerHold keeps three connections joined through a scripted relay,
// replaces one the relay closes, and reports the count.
func TestRelayDialerHold(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{Manual: true})
	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), relay.CAPEM(), 0o644); err != nil {
		t.Fatalf("writing the relay authority: %v", err)
	}
	tb := NewTB("relay-dialer", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: map[string]string{"SSL_CERT_DIR": trustDir}}, os.Args[0], t.TempDir())
	defer func() { _ = agent.Close() }()

	const apiKey = "relay-dialer-key"
	const id = "0123456789abcdefghjkmnpqrstvwxyz"
	if err := agent.StartRelayDialer(RelayDialerSpec{
		Relay:  relay.Addr(),
		APIKey: apiKey,
		ID:     id,
		Mode:   RelayDialerHold,
		Hold:   3,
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
