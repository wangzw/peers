package ctl_test

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// startCtlEcho accepts connections on loopback and echoes them.
func startCtlEcho(t *testing.T) string {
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
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

// startCtlTLS accepts TLS connections on loopback and echoes them.
func startCtlTLS(t *testing.T) string {
	t.Helper()
	cert, err := node.NewSelfSignedCert()
	if err != nil {
		t.Fatalf("generating a certificate: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on loopback: %v", err)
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
	return listener.Addr().String()
}

func waitCtlDialConns(t *testing.T, client *ctl.Client, cond func([]ctl.DialProxyConn) bool) []ctl.DialProxyConn {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var conns []ctl.DialProxyConn
	for {
		res, err := client.DialProxyConns(context.Background(), ctl.DialProxyConnsRequest{IncludeClosed: true, IncludeAgent: true})
		if err != nil {
			t.Fatalf("listing dial proxy connections: %v", err)
		}
		conns = res.Conns
		if cond(conns) {
			return conns
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for a dial proxy connection; have %+v", conns)
		}
		time.Sleep(time.Millisecond)
	}
}

func openCtlDialConn(conns []ctl.DialProxyConn, target string) (ctl.DialProxyConn, bool) {
	for _, conn := range conns {
		if conn.State == "open" && conn.Target == target {
			return conn, true
		}
	}
	return ctl.DialProxyConn{}, false
}

// TestCtlDialProxyRoutes drives every dial proxy route through the control
// client and checks the values survive the wire, including the times.
func TestCtlDialProxyRoutes(t *testing.T) {
	_, agent, client := newTestAgentWithNode(t)
	ctx := context.Background()
	addr := startCtlEcho(t)
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting the echo address: %v", err)
	}
	mappedTarget := "mapped.test:" + port

	// Every route names the missing proxy when none is set.
	if _, err := client.DialProxyConns(ctx, ctl.DialProxyConnsRequest{}); err == nil {
		t.Fatal("DialProxyConns succeeded without a proxy")
	}

	proxy, err := node.StartDialProxy(socktest.Path(t, "dial.sock"))
	if err != nil {
		t.Fatalf("starting the dial proxy: %v", err)
	}
	agent.SetDialProxy(proxy)

	if _, err := client.DialProxySetHosts(ctx, ctl.DialProxySetHostsRequest{Hosts: map[string]string{"mapped.test": addr}}); err != nil {
		t.Fatalf("setting hosts: %v", err)
	}

	// A rule that cannot take effect is an error.
	if _, err := client.DialProxyAddRule(ctx, ctl.DialProxyAddRuleRequest{Targets: []string{addr}, Action: "nonsense"}); err == nil {
		t.Fatal("AddRule accepted an unknown action")
	}
	if _, err := client.DialProxyAddRule(ctx, ctl.DialProxyAddRuleRequest{Targets: []string{""}, Action: "refuse"}); err == nil {
		t.Fatal("AddRule accepted a rule with no target")
	}

	rule, err := client.DialProxyAddRule(ctx, ctl.DialProxyAddRuleRequest{Targets: []string{addr}, Action: "hold"})
	if err != nil {
		t.Fatalf("adding a hold rule: %v", err)
	}
	if rule.ID == "" {
		t.Fatal("AddRule returned no id")
	}

	type dialOutcome struct {
		conn net.Conn
		err  error
	}
	released := make(chan dialOutcome, 1)
	go func() {
		conn, err := proxy.Dial(ctx, "tcp", mappedTarget)
		released <- dialOutcome{conn: conn, err: err}
	}()
	waitCtlDialConns(t, client, func(conns []ctl.DialProxyConn) bool {
		for _, c := range conns {
			if c.State == "held" {
				return true
			}
		}
		return false
	})
	if _, err := client.DialProxyRemoveRule(ctx, ctl.DialProxyRemoveRuleRequest(rule)); err != nil {
		t.Fatalf("removing the hold rule: %v", err)
	}
	var outcome dialOutcome
	select {
	case outcome = <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the released dial")
	}
	if outcome.err != nil {
		t.Fatalf("released dial: %v", outcome.err)
	}
	t.Cleanup(func() { _ = outcome.conn.Close() })
	if _, err := io.WriteString(outcome.conn, "hi"); err != nil {
		t.Fatalf("writing through the released dial: %v", err)
	}
	echo := make([]byte, 2)
	if _, err := io.ReadFull(outcome.conn, echo); err != nil {
		t.Fatalf("reading the echo: %v", err)
	}

	conns := waitCtlDialConns(t, client, func(conns []ctl.DialProxyConn) bool {
		_, ok := openCtlDialConn(conns, mappedTarget)
		return ok
	})
	first, ok := openCtlDialConn(conns, mappedTarget)
	if !ok {
		t.Fatalf("no open connection in %+v", conns)
	}
	if first.At.IsZero() || first.ConnectedAt.IsZero() {
		t.Fatalf("connection times did not survive the wire: at %v, connected %v", first.At, first.ConnectedAt)
	}
	if first.Origin != "agent" || first.Remote != addr {
		t.Fatalf("connection = %+v, want agent origin and remote %q", first, addr)
	}

	product, err := client.DialProxyConns(ctx, ctl.DialProxyConnsRequest{})
	if err != nil {
		t.Fatalf("listing product dials: %v", err)
	}
	if len(product.Conns) != 0 {
		t.Fatalf("agent dials were not hidden: %+v", product.Conns)
	}

	// An unrecorded connection cannot be scanned or parsed as TLS.
	if _, err := client.DialProxyScan(ctx, ctl.DialProxyScanRequest{ID: first.ID, Needles: [][]byte{[]byte("x")}}); err == nil {
		t.Fatal("Scan of an unrecorded connection succeeded")
	}
	if _, err := client.DialProxyTLSRecords(ctx, ctl.DialProxyTLSRecordsRequest{ID: first.ID, Direction: "up"}); err == nil {
		t.Fatal("TLSRecords of an unrecorded connection succeeded")
	}

	// The times match the node side exactly.
	var nodeFirst node.DialConn
	nodeFound := false
	for _, c := range proxy.Conns("", false, true) {
		if c.ID == first.ID {
			nodeFirst = c
			nodeFound = true
		}
	}
	if !nodeFound {
		t.Fatalf("connection %q missing from the node side", first.ID)
	}
	if !first.At.Equal(nodeFirst.At) || !first.ConnectedAt.Equal(nodeFirst.ConnectedAt) || !first.ClosedAt.Equal(nodeFirst.ClosedAt) {
		t.Fatalf("times differ: wire at %v connected %v closed %v, node at %v connected %v closed %v",
			first.At, first.ConnectedAt, first.ClosedAt, nodeFirst.At, nodeFirst.ConnectedAt, nodeFirst.ClosedAt)
	}

	// Stalling an unknown connection is an error.
	if _, err := client.DialProxyStall(ctx, ctl.DialProxyStallRequest{Match: ctl.DialProxyMatch{ID: "no-such-connection"}}); err == nil {
		t.Fatal("Stall of an unknown connection succeeded")
	}

	stall, err := client.DialProxyStall(ctx, ctl.DialProxyStallRequest{Match: ctl.DialProxyMatch{ID: first.ID}})
	if err != nil {
		t.Fatalf("stalling: %v", err)
	}
	if stall.ID == "" {
		t.Fatal("Stall returned no id")
	}
	if _, err := client.DialProxyUnstall(ctx, ctl.DialProxyUnstallRequest(stall)); err != nil {
		t.Fatalf("unstalling: %v", err)
	}

	if _, err := client.DialProxyRecord(ctx, ctl.DialProxyRecordRequest{Target: addr, Limit: 0}); err != nil {
		t.Fatalf("recording: %v", err)
	}
	recorded, err := proxy.Dial(ctx, "tcp", addr)
	if err != nil {
		t.Fatalf("dialing the recorded target: %v", err)
	}
	t.Cleanup(func() { _ = recorded.Close() })
	if _, err := io.WriteString(recorded, "record-me"); err != nil {
		t.Fatalf("writing to the recorded connection: %v", err)
	}
	recordedEcho := make([]byte, len("record-me"))
	if _, err := io.ReadFull(recorded, recordedEcho); err != nil {
		t.Fatalf("reading the recorded echo: %v", err)
	}
	conns = waitCtlDialConns(t, client, func(conns []ctl.DialProxyConn) bool {
		_, ok := openCtlDialConn(conns, addr)
		return ok
	})
	second, ok := openCtlDialConn(conns, addr)
	if !ok {
		t.Fatalf("no recorded connection in %+v", conns)
	}

	scan, err := client.DialProxyScan(ctx, ctl.DialProxyScanRequest{
		ID:      second.ID,
		Needles: [][]byte{[]byte("record-me"), []byte("absent")},
	})
	if err != nil {
		t.Fatalf("scanning: %v", err)
	}
	if len(scan.Found) != 2 || !scan.Found[0] || scan.Found[1] {
		t.Fatalf("scan = %v, want [true false]", scan.Found)
	}
	if _, err := client.DialProxyTLSRecords(ctx, ctl.DialProxyTLSRecordsRequest{ID: second.ID, Direction: "up"}); err == nil {
		t.Fatal("plaintext recorded direction parsed as TLS")
	}

	// A real TLS session recorded through the proxy returns records.
	tlsAddr := startCtlTLS(t)
	if _, err := client.DialProxyRecord(ctx, ctl.DialProxyRecordRequest{Target: tlsAddr, Limit: 0}); err != nil {
		t.Fatalf("recording TLS: %v", err)
	}
	tlsConn, err := proxy.Dial(ctx, "tcp", tlsAddr)
	if err != nil {
		t.Fatalf("dialing the TLS target: %v", err)
	}
	t.Cleanup(func() { _ = tlsConn.Close() })
	tlsClient := tls.Client(tlsConn, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	handshakeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := tlsClient.HandshakeContext(handshakeCtx); err != nil {
		cancel()
		t.Fatalf("TLS handshake: %v", err)
	}
	cancel()
	if _, err := io.WriteString(tlsClient, "ping"); err != nil {
		t.Fatalf("writing over TLS: %v", err)
	}
	tlsEcho := make([]byte, 4)
	if _, err := io.ReadFull(tlsClient, tlsEcho); err != nil {
		t.Fatalf("reading over TLS: %v", err)
	}
	conns = waitCtlDialConns(t, client, func(conns []ctl.DialProxyConn) bool {
		_, ok := openCtlDialConn(conns, tlsAddr)
		return ok
	})
	tlsRecorded, ok := openCtlDialConn(conns, tlsAddr)
	if !ok {
		t.Fatalf("no TLS connection in %+v", conns)
	}
	for _, direction := range []string{"up", "down"} {
		res, err := client.DialProxyTLSRecords(ctx, ctl.DialProxyTLSRecordsRequest{ID: tlsRecorded.ID, Direction: direction})
		if err != nil {
			t.Fatalf("TLS records %q: %v", direction, err)
		}
		if len(res.Records) == 0 {
			t.Fatalf("TLS records %q: none", direction)
		}
	}

	reset, err := client.DialProxyReset(ctx, ctl.DialProxyResetRequest{Match: ctl.DialProxyMatch{ID: first.ID}})
	if err != nil {
		t.Fatalf("resetting: %v", err)
	}
	if reset.Count != 1 {
		t.Fatalf("reset count = %d, want 1", reset.Count)
	}
}

// rawCtlDial writes line to the dial proxy socket and returns the connection
// with the reply's first line.
func rawCtlDial(t *testing.T, socket, line string) (net.Conn, string) {
	t.Helper()
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatalf("connecting to the dial proxy: %v", err)
	}
	if _, err := io.WriteString(conn, line+"\n"); err != nil {
		_ = conn.Close()
		t.Fatalf("writing %q: %v", line, err)
	}
	reply, err := readCtlReplyLine(conn)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("reading the reply to %q: %v", line, err)
	}
	return conn, reply
}

// readCtlReplyLine reads one newline-terminated reply without reading past it.
func readCtlReplyLine(conn net.Conn) (string, error) {
	var b strings.Builder
	buf := make([]byte, 1)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			if buf[0] == '\n' {
				return b.String(), nil
			}
			b.WriteByte(buf[0])
		}
		if err != nil {
			return "", err
		}
	}
}

// TestCtlDialProxyPurpose checks that a rule set by address and purpose over the
// control interface applies only to connections dialed with that purpose, and
// that the purpose survives the wire in the connection list and in the match of
// Reset and Stall.
func TestCtlDialProxyPurpose(t *testing.T) {
	_, agent, client := newTestAgentWithNode(t)
	ctx := context.Background()
	addr := startCtlEcho(t)
	socket := socktest.Path(t, "dial.sock")
	proxy, err := node.StartDialProxy(socket)
	if err != nil {
		t.Fatalf("starting the dial proxy: %v", err)
	}
	agent.SetDialProxy(proxy)

	if _, err := client.DialProxyAddRule(ctx, ctl.DialProxyAddRuleRequest{Targets: []string{addr}, Action: "refuse", Purpose: "Bad_Purpose"}); err == nil {
		t.Fatal("AddRule accepted a malformed purpose")
	}

	rule, err := client.DialProxyAddRule(ctx, ctl.DialProxyAddRuleRequest{Targets: []string{addr}, Action: "refuse", Purpose: "relay-stream"})
	if err != nil {
		t.Fatalf("adding a purpose rule: %v", err)
	}
	if rule.ID == "" {
		t.Fatal("AddRule returned no id")
	}
	refused, reply := rawCtlDial(t, socket, "DIAL tcp "+addr+" relay-stream")
	_ = refused.Close()
	if !strings.HasPrefix(reply, "ERR refused") {
		t.Fatalf("reply to a purposed dial = %q, want refused", reply)
	}
	data, reply := rawCtlDial(t, socket, "DIAL tcp "+addr+" relay-data")
	t.Cleanup(func() { _ = data.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a dial with another purpose = %q, want OK", reply)
	}
	if _, err := client.DialProxyRemoveRule(ctx, ctl.DialProxyRemoveRuleRequest(rule)); err != nil {
		t.Fatalf("removing the purpose rule: %v", err)
	}

	stream, reply := rawCtlDial(t, socket, "DIAL tcp "+addr+" relay-stream")
	t.Cleanup(func() { _ = stream.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a purposed dial = %q, want OK", reply)
	}
	plain, reply := rawCtlDial(t, socket, "DIAL tcp "+addr)
	t.Cleanup(func() { _ = plain.Close() })
	if !strings.HasPrefix(reply, "OK ") {
		t.Fatalf("reply to a three-field dial = %q, want OK", reply)
	}

	conns := waitCtlDialConns(t, client, func(conns []ctl.DialProxyConn) bool {
		var streamOpen, dataOpen, plainOpen bool
		for _, c := range conns {
			if c.State != "open" {
				continue
			}
			switch c.Purpose {
			case "relay-stream":
				streamOpen = true
			case "relay-data":
				dataOpen = true
			case "":
				if c.Target == addr {
					plainOpen = true
				}
			}
		}
		return streamOpen && dataOpen && plainOpen
	})
	seen := map[string]bool{}
	for _, c := range conns {
		if c.State != "open" {
			continue
		}
		seen[c.Purpose] = true
	}
	for _, purpose := range []string{"relay-stream", "relay-data", ""} {
		if !seen[purpose] {
			t.Fatalf("no open connection with purpose %q survived the wire: %+v", purpose, conns)
		}
	}

	if _, err := client.DialProxyStall(ctx, ctl.DialProxyStallRequest{Match: ctl.DialProxyMatch{Purpose: "relay-absent"}}); err == nil {
		t.Fatal("Stall with a purpose no connection carries succeeded")
	}
	stall, err := client.DialProxyStall(ctx, ctl.DialProxyStallRequest{Match: ctl.DialProxyMatch{Purpose: "relay-stream"}})
	if err != nil {
		t.Fatalf("stalling by purpose: %v", err)
	}
	if _, err := client.DialProxyUnstall(ctx, ctl.DialProxyUnstallRequest(stall)); err != nil {
		t.Fatalf("unstalling: %v", err)
	}

	if res, err := client.DialProxyReset(ctx, ctl.DialProxyResetRequest{Match: ctl.DialProxyMatch{Purpose: "relay-absent"}}); err != nil || res.Count != 0 {
		t.Fatalf("Reset with a purpose no connection carries = (%+v, %v), want 0", res, err)
	}
	if res, err := client.DialProxyReset(ctx, ctl.DialProxyResetRequest{Match: ctl.DialProxyMatch{Purpose: "relay-data"}}); err != nil || res.Count != 1 {
		t.Fatalf("Reset(purpose relay-data) = (%+v, %v), want 1", res, err)
	}
	if res, err := client.DialProxyReset(ctx, ctl.DialProxyResetRequest{Match: ctl.DialProxyMatch{Purpose: "relay-stream"}}); err != nil || res.Count != 1 {
		t.Fatalf("Reset(purpose relay-stream) = (%+v, %v), want 1", res, err)
	}
	// Reset records the close asynchronously, so wait for the two resets to
	// reach the connection list before matching what remains.
	waitCtlDialConns(t, client, func(conns []ctl.DialProxyConn) bool {
		open := 0
		for _, c := range conns {
			if c.State == "open" && c.Target == addr {
				open++
			}
		}
		return open == 1
	})
	if res, err := client.DialProxyReset(ctx, ctl.DialProxyResetRequest{Match: ctl.DialProxyMatch{}}); err != nil || res.Count != 1 {
		t.Fatalf("Reset with an empty match = (%+v, %v), want 1", res, err)
	}
}
