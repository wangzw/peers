//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay069_ControlPlaneOverHTTPS checks that the relay serves relay
// protocol version 2 over HTTPS, behind a TLS-terminating gateway and with a
// self-signed certificate of its own, that two Brokers pair and exchange a
// message through it, and that every recorded byte between each Broker and its
// relay entry is a TLS record.
func TestREQRelay069_ControlPlaneOverHTTPS(t *testing.T) {
	t.Run("gateway", func(t *testing.T) {
		testControlPlaneOverHTTPS(t, harness.RelayModeGateway)
	})
	t.Run("self-signed", func(t *testing.T) {
		testControlPlaneOverHTTPS(t, harness.RelayModeSelfSigned)
	})
}

// testControlPlaneOverHTTPS runs one deployment mode of
// TestREQRelay069_ControlPlaneOverHTTPS.
func testControlPlaneOverHTTPS(t *testing.T, mode harness.RelayMode) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   2,
		Relays:    1,
		Users:     map[string][]string{"relay1": {"alice"}},
		RelayMode: mode,
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")

	// The dial proxy records what the Brokers dial from here on, so the
	// registrations and the relayed connection are recorded while the earlier
	// registrations are not.
	proxies := map[string]*harness.DialProxy{}
	for _, node := range []string{"hostA", "hostB"} {
		dp := rc.c.DialProxy(t, node)
		dp.Record(rn.Address(), 0)
		proxies[node] = dp
	}
	for _, node := range []string{"hostA", "hostB"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", key, true))
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}

	dialer := rc.peer(t, "hostA", "cp069dialer")
	target := rc.peer(t, "hostB", "cp069target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	alias := relayedPeerAlias(t, dialer.node)
	waitAgentVisible(t, dialer.sess, "cp069target")
	sent := dialer.sess.Call(t, "send_message", map[string]any{
		"to":      "cp069target@" + alias,
		"message": "through the relay",
	})
	sent.MustOK(t)

	// Every byte the Broker dialed to its relay entry is a TLS record, and no
	// plaintext request line, header or relay API key appears in one.
	needles := [][]byte{
		[]byte("GET /v2"), []byte("POST /v2"), []byte("Authorization"),
		[]byte("Bearer "), []byte(key), []byte("prk_"),
	}
	for _, node := range []string{"hostA", "hostB"} {
		dp := proxies[node]
		conns := dp.Conns(rn.Address(), true)
		if len(conns) == 0 {
			t.Errorf("%s dialed no recorded connection to %s", node, rn.Address())
		}
		for _, conn := range conns {
			for _, dir := range []string{"up", "down"} {
				// The records and the recorded byte count come from one
				// snapshot. The recording can end inside the last record while
				// that write is still being copied, so at most one partial
				// record follows the complete ones.
				records, recorded := dp.TLSRecordsWithBytes(conn.ID, dir)
				var total int64
				for _, record := range records {
					total += int64(5 + record.Length)
				}
				if recorded == 0 {
					t.Errorf("%s connection %s: the %s recording is empty", node, conn.ID, dir)
				}
				if total > recorded || recorded-total > 5+(1<<14) {
					t.Errorf("%s connection %s: %d of the %s recording's %d bytes are not TLS records", node, conn.ID, recorded-total, dir, recorded)
				}
			}
			for i, found := range dp.Scan(conn.ID, needles) {
				if found {
					t.Errorf("%s connection %s carries %q in plaintext", node, conn.ID, needles[i])
				}
			}
		}
	}

	// The relay serves no other HTTP version: a client that offers h2 and
	// http/1.1 negotiates http/1.1, and one that offers only h2 completes no
	// handshake.
	served := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), TrustSelfSigned: mode == harness.RelayModeSelfSigned,
		ALPN: []string{"h2", "http/1.1"}, Timeout: harness.EventTimeout,
	})
	if served.HandshakeErr != "" {
		t.Fatalf("the ALPN probe failed its handshake: %s", served.HandshakeErr)
	}
	if served.ALPN != "http/1.1" {
		t.Errorf("a client offering h2 and http/1.1 negotiated %q, want http/1.1", served.ALPN)
	}
	refused := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), TrustSelfSigned: mode == harness.RelayModeSelfSigned,
		ALPN: []string{"h2"}, Timeout: harness.EventTimeout,
	})
	if refused.HandshakeErr == "" {
		t.Errorf("a client offering only h2 completed a handshake")
	}
}

// TestREQRelay071_BrowserRequestsRefused checks that a request carrying an
// Origin header is refused before its credential is checked, that the relay
// closes the connection, that the key's relay user is charged nothing, and that
// every response carries no-store and no CORS header.
func TestREQRelay071_BrowserRequestsRefused(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	auth := "Bearer " + key

	// The requests the acceptance of REQ-relay-069 has a client make: the
	// version, the key and the nonce through the control plane, and a dial.
	for _, req := range []struct {
		name string
		spec harness.RelayClientRequest
	}{
		{"GET /v2/info", harness.RelayClientRequest{Method: "GET", Path: "/v2/info"}},
		{"GET /v2/me", harness.RelayClientRequest{Method: "GET", Path: "/v2/me", Header: map[string]string{"Authorization": auth}}},
		{"POST /v2/nonces", harness.RelayClientRequest{Method: "POST", Path: "/v2/nonces", Header: map[string]string{"Authorization": auth}}},
		{"POST /v2/dials", harness.RelayClientRequest{Method: "POST", Path: "/v2/dials", Header: map[string]string{"Authorization": auth, "Content-Type": "application/json"}, Body: []byte(`{"rendezvous_id":"00000000000000000000000000000000"}`)}},
		{"GET /v2/nope", harness.RelayClientRequest{Method: "GET", Path: "/v2/nope", Header: map[string]string{"Authorization": auth}}},
	} {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Request: &req.spec, Bound: harness.EventTimeout,
		})
		checkResponseHeaders(t, leg.Answer, req.name)
	}

	usage := userUsage(t, rn, "alice")
	origin := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
		Request: &harness.RelayClientRequest{
			Method: "GET", Path: "/v2/me", KeepOpen: true,
			Header: map[string]string{"Authorization": auth, "Origin": "https://example.test"},
		},
	})
	if origin.Answer.Kind != "refused" || origin.Answer.Reason != "bad_request" {
		t.Fatalf("a request with an Origin header answered %q (%s), want refused bad_request",
			origin.Answer.Kind, origin.Answer.Reason)
	}
	checkResponseHeaders(t, origin.Answer, "GET /v2/me with an Origin header")
	if !origin.Answer.Close {
		t.Errorf("the Origin refusal did not state that the connection closes")
	}

	// The refusal came before the credential was checked, so the key's relay
	// user is charged nothing.
	time.Sleep(time.Second)
	after := userUsage(t, rn, "alice")
	if after.ControlConnections != usage.ControlConnections || after.BytesSent != usage.BytesSent {
		t.Errorf("the Origin refusal charged %s: control connections %d then %d, bytes %d then %d",
			"alice", usage.ControlConnections, after.ControlConnections, usage.BytesSent, after.BytesSent)
	}
}

// checkResponseHeaders requires answer to carry Cache-Control: no-store and no
// header beginning with Access-Control-.
func checkResponseHeaders(t *testing.T, answer harness.RelayClientAnswer, what string) {
	t.Helper()
	if !headerHasToken(answer.Header, "Cache-Control", "no-store") {
		t.Errorf("%s: Cache-Control is %v, want no-store", what, answer.Header["Cache-Control"])
	}
	for name := range answer.Header {
		if strings.HasPrefix(strings.ToLower(name), "access-control-") {
			t.Errorf("%s: the answer carries the CORS header %s", what, name)
		}
	}
}

// headerHasToken reports whether header holds value among the tokens of the
// named header, split on commas.
func headerHasToken(header map[string][]string, name, value string) bool {
	for headerName, values := range header {
		if !strings.EqualFold(headerName, name) {
			continue
		}
		for _, item := range values {
			for _, token := range strings.Split(item, ",") {
				if strings.EqualFold(strings.TrimSpace(token), value) {
					return true
				}
			}
		}
	}
	return false
}

// userUsage returns the status record's usage entry for user, waiting for the
// record to list it.
func userUsage(t *testing.T, rn *harness.RelayNode, user string) harness.RelayUsageRecord {
	t.Helper()
	var usage harness.RelayUsageRecord
	harness.Eventually(t, harness.EventTimeout, "the status record to list "+user+"'s usage", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, record := range status.Usage {
			if record.User == user {
				usage = record
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d usage records", len(status.Usage))
	})
	return usage
}

// TestREQRelay079_PlainHTTPBehindGateway checks that a relay with relay.tls off
// listens on the loopback interface by default with no warning, and that a
// listen address that is not loopback warns in the log and in the status record,
// naming relay.listen.
func TestREQRelay079_PlainHTTPBehindGateway(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
	})
	rn := rc.relay(t, "relay1")

	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	if status.Listen != "127.0.0.1:17444" {
		t.Errorf("with relay.listen unset the relay listens on %q, want 127.0.0.1:17444", status.Listen)
	}
	if warningOf(status, "plain_http_exposed") != nil {
		t.Errorf("the loopback listener raises the plain_http_exposed warning: %v", status.Warnings)
	}
	if logHasCode(t, rn, "plain_http_exposed") {
		t.Errorf("the loopback listener logs the plain_http_exposed warning")
	}

	// The test gateway in front of the relay holds port 17444, so the
	// non-loopback listen address uses another port; the relay's own listener
	// is what the warning is about.
	rn.WriteConfig(t, "relay:\n  listen: \":17445\"\n")
	rn.Restart(t)
	waitRelayServing(t, rn)
	harness.Eventually(t, harness.EventTimeout, "the non-loopback listener to warn", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return warningOf(status, "plain_http_exposed") != nil, fmt.Sprintf("%v", status.Warnings)
	})
	status, _ = rn.Status(t)
	warning := warningOf(status, "plain_http_exposed")
	if warning == nil {
		t.Fatalf("the status record carries no plain_http_exposed warning")
	}
	if !strings.Contains(warning.Message, "relay.listen") {
		t.Errorf("the status warning %q does not name relay.listen", warning.Message)
	}
	harness.Eventually(t, harness.EventTimeout, "the non-loopback listener's warning to reach the log", func() (bool, string) {
		return logHasCode(t, rn, "plain_http_exposed"), "no warning line"
	})
}

// warningOf returns the status record's warning with code, or nil.
func warningOf(status harness.RelayStatus, code string) *harness.RelayWarning {
	for i := range status.Warnings {
		if status.Warnings[i].Code == code {
			return &status.Warnings[i]
		}
	}
	return nil
}

// logHasCode reports whether the relay's log holds a warning with code.
func logHasCode(t *testing.T, rn *harness.RelayNode, code string) bool {
	t.Helper()
	return strings.Contains(string(rn.Log(t)), code)
}

// relayLogLineWithAll returns the first line of log that contains every marker,
// or "" when no line does.
func relayLogLineWithAll(log string, markers ...string) string {
	for _, line := range strings.Split(log, "\n") {
		matches := true
		for _, marker := range markers {
			if !strings.Contains(line, marker) {
				matches = false
				break
			}
		}
		if matches {
			return line
		}
	}
	return ""
}
