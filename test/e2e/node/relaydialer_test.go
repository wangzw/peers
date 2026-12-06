package node

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/relayaddr"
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

// relayTargetSettings is the client settings of the test target registered at a
// fake relay.
type relayTargetSettings struct{ entry config.RelayEntry }

func (s relayTargetSettings) Relays() []config.RelayEntry { return []config.RelayEntry{s.entry} }
func (relayTargetSettings) ReconnectMin() time.Duration   { return 100 * time.Millisecond }
func (relayTargetSettings) ReconnectMax() time.Duration   { return 400 * time.Millisecond }
func (relayTargetSettings) ReconnectGrace() time.Duration { return 400 * time.Millisecond }
func (relayTargetSettings) DialTimeout() time.Duration    { return 5 * time.Second }

// relayTestAPIKey returns a relay API key of the form the engine accepts.
func relayTestAPIKey() string { return "prk_" + strings.Repeat("a", 52) }

// writeRelayTrust writes relay's authority into a fresh trust directory.
func writeRelayTrust(t *testing.T, relay *relaytest.Relay) string {
	t.Helper()
	trustDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(trustDir, "test-ca.crt"), relay.CAPEM(), 0o644); err != nil {
		t.Fatalf("writing the relay authority: %v", err)
	}
	return trustDir
}

// startRelayTestTarget registers a version 2 target at relay and returns its
// rendezvous id and a channel of the connections it accepts.
func startRelayTestTarget(t *testing.T, relay *relaytest.Relay) (string, <-chan net.Conn) {
	t.Helper()
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "target", Address: relay.Addr(), APIKey: relayTestAPIKey(), Register: true}
	accepted := make(chan net.Conn, 16)
	client, err := relayclient.New(relayclient.Options{
		Identity:   identity,
		Settings:   relayTargetSettings{entry: entry},
		OnAccepted: func(conn net.Conn) { accepted <- conn },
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

// newRelayDialerAgent returns a node agent whose relay client trusts only
// trustDir.
func newRelayDialerAgent(t *testing.T, trustDir string) *Agent {
	t.Helper()
	agent := NewAgent(NewTB("relay-dialer", t.TempDir()), BaseEnv{
		Home: t.TempDir(), Path: os.Getenv("PATH"), Extra: map[string]string{"SSL_CERT_DIR": trustDir},
	}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })
	return agent
}

// dialerWaitOpen waits until the relay dialer holds want connections.
func dialerWaitOpen(t *testing.T, agent *Agent, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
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

// acceptWithin returns the next connection the target accepted.
func acceptWithin(t *testing.T, accepted <-chan net.Conn) net.Conn {
	t.Helper()
	select {
	case conn := <-accepted:
		return conn
	case <-time.After(10 * time.Second):
		t.Fatal("the target accepted no connection")
		return nil
	}
}

// TestRelayDialerTrustsTheNodeTrustDir checks that the dialer verifies the relay
// against the node's trust directory: the authority exists only there.
func TestRelayDialerTrustsTheNodeTrustDir(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	bundle := filepath.Join(t.TempDir(), "ca-certificates.crt")
	if err := os.WriteFile(bundle, nil, 0o644); err != nil {
		t.Fatalf("writing the system bundle: %v", err)
	}
	redirectRelayProbeRoots(t, bundle, "")
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHold, Hold: 1}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	conn := acceptWithin(t, accepted)
	dialerWaitOpen(t, agent, 1)
	if err := conn.Close(); err != nil {
		t.Fatalf("closing the accepted connection: %v", err)
	}
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerHold keeps two connections spliced through the relay, closes
// one on the target side and checks that the dialer replaces it while the other
// stays open.
func TestRelayDialerHold(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHold, Hold: 2}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	first := acceptWithin(t, accepted)
	second := acceptWithin(t, accepted)
	dialerWaitOpen(t, agent, 2)
	if err := first.Close(); err != nil {
		t.Fatalf("closing the first connection: %v", err)
	}
	replacement := acceptWithin(t, accepted)
	dialerWaitOpen(t, agent, 2)
	_ = second.Close()
	_ = replacement.Close()
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerUserAgent checks that the dialer's requests reach the relay
// with the version the node reports.
func TestRelayDialerUserAgent(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHold, Hold: 1}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	conn := acceptWithin(t, accepted)
	deadline := time.Now().Add(10 * time.Second)
	for {
		found := false
		for _, req := range relay.Requests() {
			if req.Path != "/v2/dials" {
				continue
			}
			found = true
			if got := req.Header.Get("User-Agent"); got != "peers/e2e" {
				t.Fatalf("User-Agent = %q, want peers/e2e", got)
			}
		}
		if found {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatal("no dial request reached the relay")
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = conn.Close()
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerHello checks that hello mode reports the reject reason a link
// server sends over the spliced connection.
func TestRelayDialerHello(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	srv := &linkTestServer{rejectReason: linkpb.RejectReason_REJECT_REASON_NOT_A_PEER}
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case conn := <-accepted:
				go serveLinkServerOverConn(srv, conn)
			case <-stop:
				return
			}
		}
	}()
	t.Cleanup(func() { close(stop) })

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHello, Timeout: 20 * time.Second}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, err := agent.RelayDialerStatus()
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		if status.Done {
			if status.Error != "" {
				t.Fatalf("hello mode failed: %s", status.Error)
			}
			if want := linkpb.RejectReason_REJECT_REASON_NOT_A_PEER.String(); status.Reject != want {
				t.Fatalf("reject = %q, want %q", status.Reject, want)
			}
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatal("hello mode did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// serveLinkServerOverConn serves the link service over one spliced connection.
func serveLinkServerOverConn(srv linkpb.LinkServer, conn net.Conn) {
	cert, err := NewSelfSignedCert()
	if err != nil {
		_ = conn.Close()
		return
	}
	server := grpc.NewServer(grpc.Creds(probeServerCreds{cfg: &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAnyClientCert,
		NextProtos:   []string{"h2"},
	}}))
	defer server.Stop()
	linkpb.RegisterLinkServer(server, srv)
	_ = server.Serve(newSingleConnListener(conn))
}

// singleConnListener hands one connection to a server once and then blocks, so
// the server keeps the connection until the peer ends it.
type singleConnListener struct {
	conn net.Conn
	once sync.Once
	done chan struct{}
}

func newSingleConnListener(conn net.Conn) *singleConnListener {
	return &singleConnListener{conn: conn, done: make(chan struct{})}
}

func (l *singleConnListener) Accept() (net.Conn, error) {
	var out net.Conn
	l.once.Do(func() { out = l.conn })
	if out != nil {
		return out, nil
	}
	<-l.done
	return nil, io.EOF
}

func (l *singleConnListener) Close() error {
	close(l.done)
	return nil
}

func (l *singleConnListener) Addr() net.Addr { return l.conn.LocalAddr() }
