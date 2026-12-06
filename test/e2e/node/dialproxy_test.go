package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

func init() {
	registerStub("dialproxy-client", runDialProxyClientStub)
}

// runDialProxyClientStub makes one product dial from a second process, which
// the proxy records as Origin "product".
func runDialProxyClientStub() int {
	proxy := &DialProxy{socket: os.Getenv("DP_SOCKET")}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := proxy.Dial(ctx, os.Getenv("DP_NETWORK"), os.Getenv("DP_ADDR"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial proxy client: %v\n", err)
		return 1
	}
	defer func() { _ = conn.Close() }()
	payload := os.Getenv("DP_PAYLOAD")
	if payload != "" {
		if _, err := io.WriteString(conn, payload); err != nil {
			fmt.Fprintf(os.Stderr, "dial proxy client: write: %v\n", err)
			return 1
		}
		echo := make([]byte, len(payload))
		if _, err := io.ReadFull(conn, echo); err != nil {
			fmt.Fprintf(os.Stderr, "dial proxy client: read: %v\n", err)
			return 1
		}
		if string(echo) != payload {
			fmt.Fprintf(os.Stderr, "dial proxy client: echo = %q\n", echo)
			return 1
		}
	}
	fmt.Printf("pid=%d\n", os.Getpid())
	return 0
}

func startProxy(t *testing.T) *DialProxy {
	t.Helper()
	p, err := StartDialProxy(socktest.Path(t, "dial.sock"))
	if err != nil {
		t.Fatalf("starting the dial proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// startTarget accepts connections on loopback and runs serve on each.
func startTarget(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on loopback: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()
	return listener.Addr().String()
}

func startEchoTarget(t *testing.T) string {
	t.Helper()
	return startTarget(t, func(conn net.Conn) {
		defer func() { _ = conn.Close() }()
		_, _ = io.Copy(conn, conn)
	})
}

func dialProxy(t *testing.T, p *DialProxy, network, addr string) net.Conn {
	t.Helper()
	conn, err := p.Dial(context.Background(), network, addr)
	if err != nil {
		t.Fatalf("dialing %s through the proxy: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func writeString(t *testing.T, conn net.Conn, value string) {
	t.Helper()
	if _, err := io.WriteString(conn, value); err != nil {
		t.Fatalf("writing %q: %v", value, err)
	}
}

func readN(t *testing.T, conn net.Conn, n int) string {
	t.Helper()
	buf := make([]byte, n)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("reading %d bytes: %v", n, err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return string(buf)
}

type dialAttempt struct {
	conn net.Conn
	err  error
}

func receiveConn(t *testing.T, ch <-chan net.Conn, what string) net.Conn {
	t.Helper()
	select {
	case conn := <-ch:
		return conn
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func receiveAttempt(t *testing.T, ch <-chan dialAttempt, what string) dialAttempt {
	t.Helper()
	select {
	case attempt := <-ch:
		return attempt
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return dialAttempt{}
	}
}

func receiveError(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func waitConns(t *testing.T, p *DialProxy, target string, includeClosed, includeAgent bool, cond func([]DialConn) bool) []DialConn {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var conns []DialConn
	for {
		conns = p.Conns(target, includeClosed, includeAgent)
		if cond(conns) {
			return conns
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for a connection; have %+v", conns)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestDialProxyPassAndBytes checks that a dial passes through, carries bytes
// both ways, reports its addresses and byte counts, and half-closes.
func TestDialProxyPassAndBytes(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	conn := dialProxy(t, p, "tcp", addr)
	writeString(t, conn, "ping")
	if got := readN(t, conn, 4); got != "ping" {
		t.Fatalf("echo = %q, want %q", got, "ping")
	}

	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].BytesUp >= 4 && cs[0].BytesDown >= 4
	})
	got := conns[0]
	if got.Outcome != "connected" || got.State != "open" || got.Origin != "agent" {
		t.Fatalf("connection = %+v, want connected, open and agent", got)
	}
	if got.Local == "" || got.Remote != addr {
		t.Fatalf("local/remote = %q/%q, want a local address and remote %q", got.Local, got.Remote, addr)
	}

	if err := conn.(closeWriter).CloseWrite(); err != nil {
		t.Fatalf("half-closing: %v", err)
	}
	buf := make([]byte, 1)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := conn.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("after half-close read = (%d, %v), want (0, EOF)", n, err)
	}
	waitConns(t, p, "", true, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].State == "closed"
	})
}

// TestDialProxyRefuseLeavesOpen checks that a refuse rule answers new dials
// with refused, leaves an open connection alone, and that removing it restores
// passing.
func TestDialProxyRefuseLeavesOpen(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	open := dialProxy(t, p, "tcp", addr)
	writeString(t, open, "a")
	if got := readN(t, open, 1); got != "a" {
		t.Fatalf("echo before the rule = %q", got)
	}

	id := p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse"})
	if id == "" {
		t.Fatal("AddRule returned no id")
	}
	if _, err := p.Dial(context.Background(), "tcp", addr); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("refused dial error = %v, want ECONNREFUSED", err)
	}
	waitConns(t, p, addr, true, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.Outcome == "refused" && !c.At.IsZero() {
				return true
			}
		}
		return false
	})

	writeString(t, open, "b")
	if got := readN(t, open, 1); got != "b" {
		t.Fatalf("echo after the rule = %q, want the open connection untouched", got)
	}

	p.RemoveRule(id)
	after := dialProxy(t, p, "tcp", addr)
	writeString(t, after, "c")
	if got := readN(t, after, 1); got != "c" {
		t.Fatalf("echo after removing the rule = %q", got)
	}
}

// TestDialProxyHoldDeadline checks that a hold rule answers nothing until the
// client's context deadline ends the dial.
func TestDialProxyHoldDeadline(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	p.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := p.Dial(ctx, "tcp", addr)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("held dial error = %v, want context.DeadlineExceeded", err)
	}
	waitConns(t, p, addr, true, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State == "closed" && c.CloseBy == "client" {
				return true
			}
		}
		return false
	})
}

// TestDialProxyHoldReleased checks that removing a hold rule releases the dial
// and it passes.
func TestDialProxyHoldReleased(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	id := p.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})
	released := make(chan dialAttempt, 1)
	go func() {
		conn, err := p.Dial(context.Background(), "tcp", addr)
		released <- dialAttempt{conn: conn, err: err}
	}()
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].State == "held"
	})
	p.RemoveRule(id)
	outcome := receiveAttempt(t, released, "the released dial")
	if outcome.err != nil {
		t.Fatalf("released dial: %v", outcome.err)
	}
	t.Cleanup(func() { _ = outcome.conn.Close() })
	writeString(t, outcome.conn, "x")
	if echo := readN(t, outcome.conn, 1); echo != "x" {
		t.Fatalf("released dial echo = %q", echo)
	}
}

// TestDialProxyHoldJudgedByRulesThenInForce checks that a held dial released
// after the rules changed is judged by the rules in force at release.
func TestDialProxyHoldJudgedByRulesThenInForce(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	holdID := p.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})
	result := make(chan error, 1)
	go func() {
		_, err := p.Dial(context.Background(), "tcp", addr)
		result <- err
	}()
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].State == "held"
	})
	p.RemoveRule(holdID)
	p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse"})
	if err := receiveError(t, result, "the released dial"); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("released dial error = %v, want ECONNREFUSED from the rule in force", err)
	}
}

// TestDialProxyResetUsesRST checks that Reset resets the target's connection so
// the far end sees ECONNRESET.
func TestDialProxyResetUsesRST(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 1)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	conn := dialProxy(t, p, "tcp", addr)
	target := receiveConn(t, accepted, "the target connection")
	t.Cleanup(func() { _ = target.Close() })
	writeString(t, conn, "hello")
	if got := readN(t, target, 5); got != "hello" {
		t.Fatalf("target received %q", got)
	}

	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].State == "open"
	})
	if n := p.Reset(ConnMatch{ID: conns[0].ID}); n != 1 {
		t.Fatalf("Reset = %d, want 1", n)
	}
	_ = target.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := target.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("target read error = %v, want ECONNRESET", err)
	}
	waitConns(t, p, "", true, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.ID == conns[0].ID {
				return c.State == "closed" && c.CloseBy == "proxy"
			}
		}
		return false
	})
}

// TestDialProxyStall checks that a stall holds bytes and the EOF and delivers
// them in order on unstall.
func TestDialProxyStall(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 1)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	conn := dialProxy(t, p, "tcp", addr)
	target := receiveConn(t, accepted, "the target connection")
	t.Cleanup(func() { _ = target.Close() })
	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 1 })

	stallID, err := p.Stall(ConnMatch{ID: conns[0].ID})
	if err != nil {
		t.Fatalf("stalling: %v", err)
	}
	writeString(t, conn, "abc")
	_ = target.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, err := target.Read(make([]byte, 1)); n != 0 || err == nil {
		t.Fatalf("target read before unstall = (%d, %v), want a timeout", n, err)
	}
	_ = target.SetReadDeadline(time.Time{})
	if err := conn.(closeWriter).CloseWrite(); err != nil {
		t.Fatalf("half-closing: %v", err)
	}
	p.Unstall(stallID)

	if got := readN(t, target, 3); got != "abc" {
		t.Fatalf("target read after unstall = %q", got)
	}
	_ = target.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := target.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("EOF after unstall = (%d, %v)", n, err)
	}
}

// TestDialProxyHosts checks that the hosts table resolves a name, that a second
// SetHosts replaces it, and that a name outside it uses the system resolver.
func TestDialProxyHosts(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting the echo address: %v", err)
	}

	p.SetHosts(map[string]string{"mapped.test": addr})
	conn := dialProxy(t, p, "tcp", "mapped.test:"+port)
	writeString(t, conn, "m")
	if got := readN(t, conn, 1); got != "m" {
		t.Fatalf("mapped name echo = %q", got)
	}

	p.SetHosts(map[string]string{"other.test": addr})
	if _, err := p.Dial(context.Background(), "tcp", "mapped.test:"+port); err == nil {
		t.Fatal("dialing the replaced name succeeded, want a lookup error")
	}
	other := dialProxy(t, p, "tcp", "other.test:"+port)
	writeString(t, other, "o")
	if got := readN(t, other, 1); got != "o" {
		t.Fatalf("second table echo = %q", got)
	}

	// localhost is outside the table and resolves through the system resolver.
	local := dialProxy(t, p, "tcp", "localhost:"+port)
	writeString(t, local, "l")
	if got := readN(t, local, 1); got != "l" {
		t.Fatalf("system-resolved echo = %q", got)
	}
}

// TestDialProxyConnsFilters checks the target filters and the agent and closed
// switches.
func TestDialProxyConnsFilters(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting the echo address: %v", err)
	}
	if host != "127.0.0.1" {
		t.Fatalf("echo host = %q, want loopback", host)
	}

	first := dialProxy(t, p, "tcp", addr)
	second := dialProxy(t, p, "tcp", addr)
	waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 2 })

	for _, filter := range []string{"", addr, host, host + ":" + port} {
		if got := p.Conns(filter, false, true); len(got) != 2 {
			t.Fatalf("Conns(%q) = %d connections, want 2", filter, len(got))
		}
	}
	if got := p.Conns("192.0.2.9", false, true); len(got) != 0 {
		t.Fatalf("Conns to another target = %d, want 0", len(got))
	}
	if got := p.Conns("", false, false); len(got) != 0 {
		t.Fatalf("Conns without agent dials = %d, want 0", len(got))
	}
	if got := p.Conns("", false, true); len(got) != 2 {
		t.Fatalf("Conns with agent dials = %d, want 2", len(got))
	}

	_ = first.Close()
	_ = second.Close()
	waitConns(t, p, "", true, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State != "closed" {
				return false
			}
		}
		return len(cs) == 2
	})
	if got := p.Conns("", false, true); len(got) != 0 {
		t.Fatalf("Conns without closed = %d, want 0", len(got))
	}
	if got := p.Conns("", true, true); len(got) != 2 {
		t.Fatalf("Conns with closed = %d, want 2", len(got))
	}
}

// TestDialProxyRecordOnlyLaterConnections checks that Record covers only
// connections dialed after it, that the limit caps what is stored, and that
// Scan and TLSRecords read the recording.
func TestDialProxyRecordOnlyLaterConnections(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	early := dialProxy(t, p, "tcp", addr)
	writeString(t, early, "early")
	_ = readN(t, early, 5)
	earlyConns := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 1 })
	earlyID := earlyConns[0].ID

	p.Record(addr, 4)
	late := dialProxy(t, p, "tcp", addr)
	writeString(t, late, "late123")
	_ = readN(t, late, 7)
	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 2 })
	var lateID string
	for _, c := range conns {
		if c.ID != earlyID {
			lateID = c.ID
		}
	}
	if lateID == "" {
		t.Fatalf("no second connection in %+v", conns)
	}

	if got := p.Scan(earlyID, [][]byte{[]byte("early")}); got != nil {
		t.Fatalf("Scan of an unrecorded connection = %v, want nil", got)
	}
	if got := p.Scan(lateID, [][]byte{[]byte("late"), []byte("e123")}); !got[0] || got[1] {
		t.Fatalf("Scan = %v, want [true false] with the 4-byte limit", got)
	}

	// A later connection recorded without a limit keeps enough plaintext for
	// TLSRecords to reject it.
	p.Record(addr, 0)
	plain := dialProxy(t, p, "tcp", addr)
	writeString(t, plain, "not-a-tls-record")
	_ = readN(t, plain, len("not-a-tls-record"))
	all := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 3 })
	var plainID string
	for _, c := range all {
		if c.ID != earlyID && c.ID != lateID {
			plainID = c.ID
		}
	}
	if _, err := p.TLSRecords(plainID, "up"); err == nil {
		t.Fatal("plaintext recorded direction parsed as TLS")
	}
}

// TestDialProxyTLSRecords checks that a real TLS session recorded through the
// proxy parses as TLS records in both directions.
func TestDialProxyTLSRecords(t *testing.T) {
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("generating a certificate: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	tlsListener := tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	go func() {
		for {
			conn, err := tlsListener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	addr := listener.Addr().String()

	p := startProxy(t)
	p.Record(addr, 0)
	conn := dialProxy(t, p, "tcp", addr)
	client := tls.Client(conn, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.HandshakeContext(ctx); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}
	writeString(t, client, "ping")
	if got := readN(t, client, 4); got != "ping" {
		t.Fatalf("TLS echo = %q", got)
	}

	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 1 })
	for _, dir := range []string{"up", "down"} {
		records, err := p.TLSRecords(conns[0].ID, dir)
		if err != nil {
			t.Fatalf("TLSRecords(%q): %v", dir, err)
		}
		if len(records) == 0 {
			t.Fatalf("TLSRecords(%q) returned no record", dir)
		}
		// The recorded byte count comes from the same snapshot as the records:
		// it covers them and at most one partial record follows the last one.
		_, recorded, err := p.TLSRecordsWithBytes(conns[0].ID, dir)
		if err != nil {
			t.Fatalf("TLSRecordsWithBytes(%q): %v", dir, err)
		}
		var covered int64
		for _, record := range records {
			covered += int64(5 + record.Length)
		}
		if recorded < covered || recorded-covered > 5+(1<<14) {
			t.Fatalf("TLSRecordsWithBytes(%q) recorded %d bytes, %d covered by records", dir, recorded, covered)
		}
	}
}

// TestDialProxyErrors checks the codes for an unknown name and a closed port,
// and the error-code mapping.
func TestDialProxyErrors(t *testing.T) {
	p := startProxy(t)

	if _, err := p.Dial(context.Background(), "tcp", "no-such-host.invalid:80"); err == nil {
		t.Fatal("dialing an unknown name succeeded")
	}
	waitConns(t, p, "no-such-host.invalid:80", true, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].Outcome == "lookup"
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	closed := listener.Addr().String()
	_ = listener.Close()
	if _, err := p.Dial(context.Background(), "tcp", closed); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("closed port error = %v, want ECONNREFUSED", err)
	}

	if code, _ := dialErrCode(context.DeadlineExceeded); code != "timeout" {
		t.Fatalf("deadline code = %q, want timeout", code)
	}
	if code, _ := dialErrCode(&net.OpError{Err: syscall.EHOSTUNREACH}); code != "unreachable" {
		t.Fatalf("host unreachable code = %q, want unreachable", code)
	}
	if code, _ := dialErrCode(&net.OpError{Err: syscall.ECONNREFUSED}); code != "refused" {
		t.Fatalf("connection refused code = %q, want refused", code)
	}
}

// TestDialProxySocketMode checks that the socket is created with mode 0600.
func TestDialProxySocketMode(t *testing.T) {
	p := startProxy(t)
	info, err := os.Stat(p.socket)
	if err != nil {
		t.Fatalf("stat the socket: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("socket mode = %#o, want 0600", got)
	}
}

// TestDialProxyDialFailsClosed checks that Dial fails when the socket is gone.
func TestDialProxyDialFailsClosed(t *testing.T) {
	p := startProxy(t)
	if err := p.Close(); err != nil {
		t.Fatalf("closing the proxy: %v", err)
	}
	if _, err := p.Dial(context.Background(), "tcp", "127.0.0.1:1"); err == nil {
		t.Fatal("Dial succeeded after the proxy closed")
	}
}

// TestDialProxyOriginAndPID checks that an agent dial is tagged agent with the
// test process's pid and hidden by default, while a product dial from a second
// process is tagged product with the child's pid.
func TestDialProxyOriginAndPID(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	conn := dialProxy(t, p, "tcp", addr)
	writeString(t, conn, "a")
	_ = readN(t, conn, 1)
	if got := p.Conns("", false, false); len(got) != 0 {
		t.Fatalf("Conns hid no agent dial: %+v", got)
	}
	agent := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 1 })
	if agent[0].Origin != "agent" || agent[0].PID != os.Getpid() {
		t.Fatalf("agent dial = origin %q, pid %d, want agent and %d", agent[0].Origin, agent[0].PID, os.Getpid())
	}

	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(),
		"E2E_NODE_STUB=dialproxy-client",
		"DP_SOCKET="+p.socket,
		"DP_NETWORK=tcp",
		"DP_ADDR="+addr,
		"DP_PAYLOAD=x",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("product dial child: %v\n%s", err, out)
	}
	childPID := cmd.Process.Pid
	product := waitConns(t, p, addr, true, false, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.Origin == "product" && c.PID == childPID && c.State == "closed" {
				return true
			}
		}
		return false
	})
	var found bool
	for _, c := range product {
		if c.Origin == "product" && c.PID == childPID {
			found = true
			if c.State != "closed" {
				t.Fatalf("product attempt state = %q, want closed", c.State)
			}
		}
	}
	if !found {
		t.Fatalf("no product attempt with pid %d in %+v", childPID, product)
	}
}

// TestDialProxyResetOnData checks that a reset_on_data rule resets an open
// connection at its next byte and does not refuse new dials.
func TestDialProxyResetOnData(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 2)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	conn := dialProxy(t, p, "tcp", addr)
	target := receiveConn(t, accepted, "the target connection")
	t.Cleanup(func() { _ = target.Close() })
	writeString(t, conn, "a")
	if got := readN(t, target, 1); got != "a" {
		t.Fatalf("target received %q", got)
	}

	p.AddRule(DialRule{Targets: []string{addr}, Action: "reset_on_data"})
	writeString(t, conn, "b")
	_ = target.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := target.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("target read error = %v, want ECONNRESET from reset_on_data", err)
	}

	// reset_on_data alone does not refuse new dials: this one is accepted.
	dialProxy(t, p, "tcp", addr)
	waitConns(t, p, "", false, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State == "open" {
				return true
			}
		}
		return false
	})
}

// TestDialProxyResetOnDataReadsNextByte checks that a reset_on_data rule does
// not touch an idle connection, including a fresh one, and that it resets at
// the target's next outgoing byte without delivering it.
func TestDialProxyResetOnDataReadsNextByte(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 4)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	conn := dialProxy(t, p, "tcp", addr)
	target := receiveConn(t, accepted, "the target connection")
	t.Cleanup(func() { _ = target.Close() })
	writeString(t, conn, "a")
	if got := readN(t, target, 1); got != "a" {
		t.Fatalf("target received %q", got)
	}

	p.AddRule(DialRule{Targets: []string{addr}, Action: "reset_on_data"})

	// A new dial while the rule stands stays open while it is idle.
	dialProxy(t, p, "tcp", addr)
	idleTarget := receiveConn(t, accepted, "the idle target connection")
	t.Cleanup(func() { _ = idleTarget.Close() })
	time.Sleep(200 * time.Millisecond)
	conns := p.Conns(addr, false, true)
	open := 0
	for _, c := range conns {
		if c.State == "open" && c.Target == addr {
			open++
		}
	}
	if open < 2 {
		t.Fatalf("only %d connections are open, want the idle dial untouched: %+v", open, conns)
	}

	// A byte from the target is dropped and resets the connection.
	writeString(t, target, "x")
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || err == nil {
		t.Fatalf("client read after the target byte = (%d, %v), want the connection closed with no byte", n, err)
	}
	_ = target.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := target.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("target read error = %v, want ECONNRESET", err)
	}
}

// TestDialProxyHoldCancel checks that cancelling the context of a held dial
// returns instead of blocking forever.
func TestDialProxyHoldCancel(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	p.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := p.Dial(ctx, "tcp", addr)
		result <- err
	}()
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].State == "held"
	})
	cancel()
	if err := receiveError(t, result, "the cancelled dial"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled dial error = %v, want context.Canceled", err)
	}
}

// TestDialProxyRefuseMatchesResolvedAddress checks that a rule naming only the
// resolved IP refuses a dial made through a host name.
func TestDialProxyRefuseMatchesResolvedAddress(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting the echo address: %v", err)
	}
	if host != "127.0.0.1" {
		t.Fatalf("echo host = %q, want loopback", host)
	}

	p.AddRule(DialRule{Targets: []string{host}, Action: "refuse"})
	p.SetHosts(map[string]string{"alias.test": addr})
	if _, err := p.Dial(context.Background(), "tcp", "alias.test:"+port); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial by resolved address error = %v, want ECONNREFUSED", err)
	}
}

// TestDialProxyResetMatchesByID checks that a Reset naming one connection's id
// leaves the other open.
func TestDialProxyResetMatchesByID(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	first := dialProxy(t, p, "tcp", addr)
	second := dialProxy(t, p, "tcp", addr)
	writeString(t, first, "1")
	_ = readN(t, first, 1)
	writeString(t, second, "2")
	_ = readN(t, second, 1)

	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 2 })
	if n := p.Reset(ConnMatch{ID: conns[0].ID}); n != 1 {
		t.Fatalf("Reset(id) = %d, want 1", n)
	}
	writeString(t, second, "3")
	if got := readN(t, second, 1); got != "3" {
		t.Fatalf("the connection not selected by the id was reset: echo = %q", got)
	}
}

// TestDialProxyUnrecordedScanAndTLS checks that an unrecorded or unknown
// connection yields no scan result and an error from TLSRecords.
func TestDialProxyUnrecordedScanAndTLS(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)
	conn := dialProxy(t, p, "tcp", addr)
	writeString(t, conn, "a")
	_ = readN(t, conn, 1)
	conns := waitConns(t, p, "", false, true, func(cs []DialConn) bool { return len(cs) == 1 })
	id := conns[0].ID

	for _, connID := range []string{id, "missing"} {
		if got := p.Scan(connID, [][]byte{[]byte("a")}); got != nil {
			t.Fatalf("Scan(%q) of an unrecorded connection = %v, want nil", connID, got)
		}
		if _, err := p.TLSRecords(connID, "up"); err == nil {
			t.Fatalf("TLSRecords(%q) of an unrecorded connection succeeded", connID)
		}
	}
}

// TestDialProxyCloseByTargetReset checks that a reset from the target is
// attributed to the target.
func TestDialProxyCloseByTargetReset(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 1)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	conn := dialProxy(t, p, "tcp", addr)
	target := receiveConn(t, accepted, "the target connection")
	writeString(t, conn, "a")
	_ = readN(t, target, 1)

	if err := target.(*net.TCPConn).SetLinger(0); err != nil {
		t.Fatalf("setting linger: %v", err)
	}
	if err := target.Close(); err != nil {
		t.Fatalf("closing the target: %v", err)
	}
	waitConns(t, p, "", true, true, func(cs []DialConn) bool {
		return len(cs) == 1 && cs[0].State == "closed" && cs[0].CloseBy == "target"
	})
}

// dialLine builds the DIAL request line for a network, an address and an
// optional purpose.
func dialLine(network, addr, purpose string) string {
	line := "DIAL " + network + " " + addr
	if purpose != "" {
		line += " " + purpose
	}
	return line
}

// rawDial opens a connection to the proxy, writes line, and returns the
// connection with the reply's first line.
func rawDial(t *testing.T, p *DialProxy, line string) (net.Conn, string) {
	t.Helper()
	conn, err := net.Dial("unix", p.socket)
	if err != nil {
		t.Fatalf("connecting to the proxy: %v", err)
	}
	if _, err := io.WriteString(conn, line+"\n"); err != nil {
		_ = conn.Close()
		t.Fatalf("writing %q: %v", line, err)
	}
	reply, err := readLine(conn)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("reading the reply to %q: %v", line, err)
	}
	return conn, reply
}

// startRawDial opens a connection to the proxy and writes line without waiting
// for the reply, so a hold rule can leave it unanswered.
func startRawDial(t *testing.T, p *DialProxy, line string) net.Conn {
	t.Helper()
	conn, err := net.Dial("unix", p.socket)
	if err != nil {
		t.Fatalf("connecting to the proxy: %v", err)
	}
	if _, err := io.WriteString(conn, line+"\n"); err != nil {
		_ = conn.Close()
		t.Fatalf("writing %q: %v", line, err)
	}
	return conn
}

// TestDialProxyPurposeRequestLine checks that the proxy serves a four-field DIAL
// line carrying a purpose and records the purpose, serves a three-field line
// without one, and answers a malformed fourth field or a fifth field as a
// malformed line.
func TestDialProxyPurposeRequestLine(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	purposed, reply := rawDial(t, p, dialLine("tcp", addr, "relay-stream"))
	t.Cleanup(func() { _ = purposed.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a purposed line = %q, want OK", reply)
	}
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State == "open" && c.Purpose == "relay-stream" {
				return true
			}
		}
		return false
	})

	plain, reply := rawDial(t, p, dialLine("tcp", addr, ""))
	t.Cleanup(func() { _ = plain.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a three-field line = %q, want OK", reply)
	}
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State == "open" && c.Purpose == "" {
				return true
			}
		}
		return false
	})

	for _, line := range []string{
		"DIAL tcp " + addr + " Bad_Purpose",
		"DIAL tcp " + addr + " " + strings.Repeat("a", 33),
		"DIAL tcp " + addr + " relay-stream extra",
	} {
		conn, reply := rawDial(t, p, line)
		_ = conn.Close()
		if reply != "ERR lookup malformed DIAL line" {
			t.Fatalf("reply to %q = %q, want the malformed-line reply", line, reply)
		}
	}
}

// TestDialProxyRefuseByPurpose checks that a refuse rule naming a purpose
// refuses only connections dialed with it, while a rule naming none refuses all.
func TestDialProxyRefuseByPurpose(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	id := p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse", Purpose: "relay-stream"})
	if id == "" {
		t.Fatal("AddRule refused a rule with a valid purpose")
	}
	conn, reply := rawDial(t, p, dialLine("tcp", addr, "relay-stream"))
	_ = conn.Close()
	if !strings.HasPrefix(reply, "ERR refused") {
		t.Fatalf("reply to a purposed dial = %q, want refused", reply)
	}
	for _, purpose := range []string{"relay-data", ""} {
		conn, reply := rawDial(t, p, dialLine("tcp", addr, purpose))
		_ = conn.Close()
		if !strings.HasPrefix(reply, "OK ") {
			t.Fatalf("reply to a dial with purpose %q = %q, want OK", purpose, reply)
		}
	}

	p.RemoveRule(id)
	p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse"})
	for _, purpose := range []string{"relay-stream", ""} {
		conn, reply := rawDial(t, p, dialLine("tcp", addr, purpose))
		_ = conn.Close()
		if !strings.HasPrefix(reply, "ERR refused") {
			t.Fatalf("reply to a dial with purpose %q under a rule with no purpose = %q, want refused", purpose, reply)
		}
	}
}

// TestDialProxyHoldByPurpose checks that a hold rule naming a purpose holds only
// connections dialed with it, and a rule naming none holds every connection.
func TestDialProxyHoldByPurpose(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)

	id := p.AddRule(DialRule{Targets: []string{addr}, Action: "hold", Purpose: "relay-stream"})
	held := startRawDial(t, p, dialLine("tcp", addr, "relay-stream"))
	t.Cleanup(func() { _ = held.Close() })
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State == "held" && c.Purpose == "relay-stream" {
				return true
			}
		}
		return false
	})

	other, reply := rawDial(t, p, dialLine("tcp", addr, "relay-data"))
	_ = other.Close()
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with another purpose = %q, want OK", reply)
	}

	plain, reply := rawDial(t, p, dialLine("tcp", addr, ""))
	_ = plain.Close()
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with no purpose = %q, want OK", reply)
	}

	p.RemoveRule(id)
	if reply, err := readLine(held); err != nil || !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("released held dial reply = (%q, %v), want OK", reply, err)
	}

	all := p.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})
	heldPurposed := startRawDial(t, p, dialLine("tcp", addr, "relay-data"))
	t.Cleanup(func() { _ = heldPurposed.Close() })
	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		for _, c := range cs {
			if c.State == "held" && c.Purpose == "relay-data" {
				return true
			}
		}
		return false
	})
	p.RemoveRule(all)
	if reply, err := readLine(heldPurposed); err != nil || !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("released held dial reply = (%q, %v), want OK", reply, err)
	}
}

// TestDialProxyResetOnDataByPurpose checks that a reset_on_data rule naming a
// purpose resets only connections dialed with it, and a rule naming none resets
// a purposed connection.
func TestDialProxyResetOnDataByPurpose(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 4)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	stream, reply := rawDial(t, p, dialLine("tcp", addr, "relay-stream"))
	t.Cleanup(func() { _ = stream.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a purposed dial = %q, want OK", reply)
	}
	streamTarget := receiveConn(t, accepted, "the purposed target connection")
	t.Cleanup(func() { _ = streamTarget.Close() })

	data, reply := rawDial(t, p, dialLine("tcp", addr, "relay-data"))
	t.Cleanup(func() { _ = data.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with another purpose = %q, want OK", reply)
	}
	dataTarget := receiveConn(t, accepted, "the other target connection")
	t.Cleanup(func() { _ = dataTarget.Close() })

	p.AddRule(DialRule{Targets: []string{addr}, Action: "reset_on_data", Purpose: "relay-stream"})

	plain, reply := rawDial(t, p, dialLine("tcp", addr, ""))
	t.Cleanup(func() { _ = plain.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with no purpose = %q, want OK", reply)
	}
	plainTarget := receiveConn(t, accepted, "the plain target connection")
	t.Cleanup(func() { _ = plainTarget.Close() })

	writeString(t, data, "b")
	if got := readN(t, dataTarget, 1); got != "b" {
		t.Fatalf("the connection with another purpose delivered %q, want b", got)
	}
	writeString(t, plain, "p")
	if got := readN(t, plainTarget, 1); got != "p" {
		t.Fatalf("the connection with no purpose delivered %q, want p", got)
	}
	writeString(t, stream, "a")
	_ = streamTarget.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := streamTarget.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("purposed target read error = %v, want ECONNRESET", err)
	}

	// A rule naming no purpose resets a purposed connection too.
	p.AddRule(DialRule{Targets: []string{addr}, Action: "reset_on_data"})
	third, reply := rawDial(t, p, dialLine("tcp", addr, "relay-data"))
	t.Cleanup(func() { _ = third.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a third dial = %q, want OK", reply)
	}
	thirdTarget := receiveConn(t, accepted, "the third target connection")
	t.Cleanup(func() { _ = thirdTarget.Close() })
	writeString(t, third, "c")
	_ = thirdTarget.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := thirdTarget.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("third target read error = %v, want ECONNRESET from the rule with no purpose", err)
	}
}

// TestDialProxyResetByPurpose checks that Reset selects only open connections
// dialed with the match's purpose.
func TestDialProxyResetByPurpose(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 2)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	stream, reply := rawDial(t, p, dialLine("tcp", addr, "relay-stream"))
	t.Cleanup(func() { _ = stream.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a purposed dial = %q, want OK", reply)
	}
	streamTarget := receiveConn(t, accepted, "the purposed target connection")
	t.Cleanup(func() { _ = streamTarget.Close() })

	data, reply := rawDial(t, p, dialLine("tcp", addr, "relay-data"))
	t.Cleanup(func() { _ = data.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with another purpose = %q, want OK", reply)
	}
	dataTarget := receiveConn(t, accepted, "the other target connection")
	t.Cleanup(func() { _ = dataTarget.Close() })

	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		var streamOpen, dataOpen bool
		for _, c := range cs {
			if c.State != "open" {
				continue
			}
			switch c.Purpose {
			case "relay-stream":
				streamOpen = true
			case "relay-data":
				dataOpen = true
			}
		}
		return streamOpen && dataOpen
	})

	if n := p.Reset(ConnMatch{Purpose: "relay-stream"}); n != 1 {
		t.Fatalf("Reset(purpose relay-stream) = %d, want 1", n)
	}
	_ = streamTarget.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := streamTarget.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("purposed target read error = %v, want ECONNRESET", err)
	}
	writeString(t, data, "d")
	if got := readN(t, dataTarget, 1); got != "d" {
		t.Fatalf("the connection with another purpose delivered %q after the reset, want d", got)
	}
}

// TestDialProxyStallByPurpose checks that Stall selects only open connections
// dialed with the match's purpose.
func TestDialProxyStallByPurpose(t *testing.T) {
	p := startProxy(t)
	accepted := make(chan net.Conn, 2)
	addr := startTarget(t, func(conn net.Conn) { accepted <- conn })

	stream, reply := rawDial(t, p, dialLine("tcp", addr, "relay-stream"))
	t.Cleanup(func() { _ = stream.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a purposed dial = %q, want OK", reply)
	}
	streamTarget := receiveConn(t, accepted, "the purposed target connection")
	t.Cleanup(func() { _ = streamTarget.Close() })

	data, reply := rawDial(t, p, dialLine("tcp", addr, "relay-data"))
	t.Cleanup(func() { _ = data.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with another purpose = %q, want OK", reply)
	}
	dataTarget := receiveConn(t, accepted, "the other target connection")
	t.Cleanup(func() { _ = dataTarget.Close() })

	waitConns(t, p, addr, false, true, func(cs []DialConn) bool {
		var streamOpen, dataOpen bool
		for _, c := range cs {
			if c.State != "open" {
				continue
			}
			switch c.Purpose {
			case "relay-stream":
				streamOpen = true
			case "relay-data":
				dataOpen = true
			}
		}
		return streamOpen && dataOpen
	})

	stallID, err := p.Stall(ConnMatch{Purpose: "relay-stream"})
	if err != nil {
		t.Fatalf("stalling by purpose: %v", err)
	}
	t.Cleanup(func() { p.Unstall(stallID) })

	writeString(t, data, "d")
	if got := readN(t, dataTarget, 1); got != "d" {
		t.Fatalf("the connection with another purpose delivered %q while the other was stalled, want d", got)
	}
	writeString(t, stream, "s")
	_ = streamTarget.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, err := streamTarget.Read(make([]byte, 1)); n != 0 || err == nil {
		t.Fatalf("purposed target read while stalled = (%d, %v), want a timeout", n, err)
	}
	_ = streamTarget.SetReadDeadline(time.Time{})
}

// TestDialProxyAddRuleRejectsMalformedPurpose checks that AddRule refuses a rule
// whose purpose is outside the wire form.
func TestDialProxyAddRuleRejectsMalformedPurpose(t *testing.T) {
	p := startProxy(t)
	addr := startEchoTarget(t)
	for _, purpose := range []string{"Bad_Purpose", "UPPER", strings.Repeat("a", 33), "has space"} {
		if id := p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse", Purpose: purpose}); id != "" {
			t.Fatalf("AddRule accepted purpose %q", purpose)
		}
	}
}

// TestAgentAddDialRuleRejectsMalformedPurpose checks that the agent refuses a
// rule whose purpose is outside the wire form.
func TestAgentAddDialRuleRejectsMalformedPurpose(t *testing.T) {
	proxy := startProxy(t)
	agent := NewAgent(NewTB("dialrule-purpose", t.TempDir()), BaseEnv{Home: t.TempDir()}, "", t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })
	agent.SetDialProxy(proxy)
	if _, err := agent.AddDialRule(DialRule{Targets: []string{"127.0.0.1:1"}, Action: "refuse", Purpose: "Bad_Purpose"}); err == nil {
		t.Fatal("AddDialRule accepted a malformed purpose")
	}
}
