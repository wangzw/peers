package node

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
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
	"github.com/wangzw/peers/pkg/relay/relayaddr"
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

// TestRelayDialerHoldRecords drives a hold loop, closes one of its connections
// at the target and checks that the dialer records when each connection opened
// and closed, why it closed, and that it replaced the closed one.
func TestRelayDialerHoldRecords(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHold, Hold: 1}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	first := acceptWithin(t, accepted)
	dialerWaitOpen(t, agent, 1)
	if err := first.Close(); err != nil {
		t.Fatalf("closing the accepted connection: %v", err)
	}
	second := acceptWithin(t, accepted)
	dialerWaitOpen(t, agent, 1)

	status := dialerWaitRecords(t, agent, 2)
	record := status.Conns[0]
	if record.ClosedAt.IsZero() || record.ClosedAt.Before(record.OpenedAt) {
		t.Fatalf("first record = %+v, want it closed at or after it opened", record)
	}
	if record.CloseReason == "" {
		t.Fatalf("first record = %+v, want the error that closed it", record)
	}
	open := 0
	for _, conn := range status.Conns {
		if conn.ClosedAt.IsZero() {
			open++
		}
	}
	if open != 1 {
		t.Fatalf("records = %+v, want the replacement open", status.Conns)
	}
	_ = second.Close()
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerNoRedial drives a hold loop with redials off, closes its one
// connection at the target and checks that the dialer dials no replacement and
// records the close.
func TestRelayDialerNoRedial(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHold, Hold: 1, NoRedial: true}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	conn := acceptWithin(t, accepted)
	dialerWaitOpen(t, agent, 1)
	if err := conn.Close(); err != nil {
		t.Fatalf("closing the accepted connection: %v", err)
	}
	status := dialerWaitClosed(t, agent)
	if status.Open != 0 {
		t.Fatalf("open = %d after the target closed the only connection, want 0", status.Open)
	}
	record := status.Conns[0]
	if record.ClosedAt.IsZero() || record.CloseReason == "" {
		t.Fatalf("record = %+v, want the close and its reason", record)
	}
	select {
	case replacement := <-accepted:
		_ = replacement.Close()
		t.Fatal("the dialer dialed a replacement although redials are off")
	case <-time.After(500 * time.Millisecond):
	}
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerStagger drives a hold loop with several connections and checks
// that the stagger keeps the later ones from dialing before their turn.
func TestRelayDialerStagger(t *testing.T) {
	const stagger = 400 * time.Millisecond
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	if err := agent.StartRelayDialer(RelayDialerSpec{Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHold, Hold: 3, Stagger: stagger}); err != nil {
		t.Fatalf("StartRelayDialer: %v", err)
	}
	first := acceptWithin(t, accepted)
	// The target can accept the first dial before the dialer's Dial returns and
	// holdLoop counts the connection, so wait for the count before the window.
	dialerWaitOpen(t, agent, 1)
	started, err := agent.RelayDialerStatus()
	if err != nil {
		t.Fatalf("RelayDialerStatus: %v", err)
	}
	if started.Origin.IsZero() {
		t.Fatal("the dialer recorded no origin")
	}
	// The later loops wait until the origin plus their index times the stagger,
	// so at most one connection may be counted before the first stagger passed.
	// The window runs on the origin, not from the first count, so a slow first
	// dial cannot start it late.
	for end := started.Origin.Add(stagger); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		status, err := agent.RelayDialerStatus()
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		if status.Open > 1 {
			t.Fatalf("the dialer holds %d connections within %s of its start, want at most 1 until the stagger lets the next dial", status.Open, stagger)
		}
	}
	second := acceptWithin(t, accepted)
	third := acceptWithin(t, accepted)
	status := dialerWaitRecords(t, agent, 3)
	// Each loop waits until the origin plus its index times the stagger, so its
	// first dial starts no earlier than that. A completion-time gap would shrink
	// when one dial's join is slow; this lower bound on start times does not.
	firstDial := map[int]time.Time{}
	for _, conn := range status.Conns {
		if _, ok := firstDial[conn.Index]; !ok {
			firstDial[conn.Index] = conn.DialStartedAt
		}
	}
	for index := 0; index < 3; index++ {
		at, ok := firstDial[index]
		if !ok {
			t.Fatalf("no connection recorded for loop %d, records %+v", index, status.Conns)
		}
		if want := status.Origin.Add(time.Duration(index) * stagger); at.Before(want) {
			t.Fatalf("loop %d started its dial %s after the origin, want no earlier than %s", index, at.Sub(status.Origin), time.Duration(index)*stagger)
		}
	}
	_ = first.Close()
	_ = second.Close()
	_ = third.Close()
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}

// TestRelayDialerRecordsBounded checks that the closed connection records stay
// bounded while the open ones are all kept.
func TestRelayDialerRecordsBounded(t *testing.T) {
	d := &relayDialer{conns: map[net.Conn]struct{}{}}
	openID := d.noteOpen(0, time.Now())
	for i := 0; i < 4*relayDialerClosedRecordLimit; i++ {
		d.noteOpen(0, time.Now())
		d.noteClose(d.records[len(d.records)-1].ID, io.EOF)
	}
	// The last call was noteClose, so only the close-side prune bounds the closed
	// records here; an open after it would prune through noteOpen instead.
	status := d.status()
	var closed int
	openFound := false
	for _, record := range status.Conns {
		if record.ClosedAt.IsZero() {
			if record.ID == openID {
				openFound = true
			}
			continue
		}
		closed++
	}
	if closed != relayDialerClosedRecordLimit {
		t.Fatalf("recorded %d closed connections, want %d", closed, relayDialerClosedRecordLimit)
	}
	if !openFound {
		t.Fatalf("the open connection %s is not among the records", openID)
	}
}

// dialerWaitRecords waits until the dialer recorded want connections and
// returns its status.
func dialerWaitRecords(t *testing.T, agent *Agent, want int) RelayDialerStatus {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, err := agent.RelayDialerStatus()
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		if len(status.Conns) >= want {
			return status
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the dialer recorded %d connections, want %d", len(status.Conns), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// dialerWaitClosed waits until the dialer's only connection is recorded closed
// and returns its status.
func dialerWaitClosed(t *testing.T, agent *Agent) RelayDialerStatus {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, err := agent.RelayDialerStatus()
		if err != nil {
			t.Fatalf("RelayDialerStatus: %v", err)
		}
		if status.Open == 0 && len(status.Conns) > 0 && !status.Conns[0].ClosedAt.IsZero() {
			return status
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the dialer did not record the close: open %d, records %+v", status.Open, status.Conns)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayDialerCustomIdentityAndFrame checks that hello mode can present a
// caller's paired TLS identity and send a chosen first link frame.
func TestRelayDialerCustomIdentityAndFrame(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	trustDir := writeRelayTrust(t, relay)
	id, accepted := startRelayTestTarget(t, relay)
	agent := newRelayDialerAgent(t, trustDir)

	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("NewSelfSignedCert: %v", err)
	}
	priv, ok := cert.PrivateKey.(ed25519.PrivateKey)
	if !ok {
		t.Fatalf("private key is %T, want ed25519.PrivateKey", cert.PrivateKey)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("encoding the private key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	spki, err := x509.MarshalPKIXPublicKey(priv.Public())
	if err != nil {
		t.Fatalf("encoding the public key: %v", err)
	}
	wantFP := sha256.Sum256(spki)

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

	if err := agent.StartRelayDialer(RelayDialerSpec{
		Relay: relay.Addr(), APIKey: relayTestAPIKey(), ID: id, Mode: RelayDialerHello,
		Timeout: 20 * time.Second, KeyPEM: keyPEM, CertPEM: certPEM,
		Purpose: "file", FirstFrame: "data_open", OfferID: "11111111-2222-4333-8444-555555555555",
	}); err != nil {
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
			if status.Fingerprint != hex.EncodeToString(wantFP[:]) {
				t.Fatalf("fingerprint = %q, want %q", status.Fingerprint, hex.EncodeToString(wantFP[:]))
			}
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatal("hello mode did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.frameKindRecorded(); got != linkpb.KindDataOpen {
		t.Fatalf("first frame kind = %d, want KindDataOpen", got)
	}
	if err := agent.StopRelayDialer(); err != nil {
		t.Fatalf("StopRelayDialer: %v", err)
	}
}
