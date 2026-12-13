//go:build e2e

package relayreg

import (
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"syscall"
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
		// A low registration count lowers the per-key request rate to
		// registrations+10, so the Origin refusals below would exhaust it if they
		// were charged to the key.
		RelayConfig: map[string]string{"relay1": "limits:\n  registrations: 5\n"},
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
		{"POST /v2/dials", harness.RelayClientRequest{Method: "POST", Path: "/v2/dials", Header: map[string]string{"Authorization": auth, "Content-Type": "application/json"}, Body: []byte(`{"rendezvous_id":"00000000000000000000000000000000","purpose":"link"}`)}},
		{"GET /v2/nope", harness.RelayClientRequest{Method: "GET", Path: "/v2/nope", Header: map[string]string{"Authorization": auth}}},
	} {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Request: &req.spec, Bound: harness.EventTimeout,
		})
		checkResponseHeaders(t, leg.Answer, req.name)
	}

	// The registration event stream response has no-store too.
	regLeg, regID := openStreamRegistration(t, rc, rn, key, "cp071stream")
	checkResponseHeaders(t, regLeg.Answer, "POST /v2/registrations")

	// A keepalive answer is a 204 that carries no-store.
	keep := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
		Request: &harness.RelayClientRequest{
			Method: "POST", Path: "/v2/registrations/" + regID + "/keepalive",
			Header: map[string]string{"Authorization": auth},
		},
	})
	if keep.Answer.Status != 204 {
		t.Errorf("POST .../keepalive answered %d, want 204", keep.Answer.Status)
	}
	checkResponseHeaders(t, keep.Answer, "POST .../keepalive")
	rc.c.RelayClientClose(t, "hostA", regLeg.Leg)

	// An accept answer carries no-store.
	accept, acceptLegs := openScriptedAccept(t, rc, rn, key, "cp071accept")
	checkResponseHeaders(t, accept.Answer, "POST .../accept")
	for _, leg := range acceptLegs {
		rc.c.RelayClientClose(t, "hostA", leg)
	}

	// A /v2/connect refusal carries no-store.
	refused := openDataplaneConnect(t, rc.c, "hostA", "wss://"+rn.Address()+"/v2/connect", "prt_not-a-relay-token")
	if refused.Answer.Kind != "refused" {
		t.Errorf("GET /v2/connect with an unusable token answered %q (%s), want refused", refused.Answer.Kind, refused.Answer.Reason)
	}
	checkResponseHeaders(t, refused.Answer, "GET /v2/connect refusal")

	// A request carrying an Origin header is refused before its credential is
	// checked: an unissued key still answers bad_request, not key_unknown.
	origin := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
		Request: &harness.RelayClientRequest{
			Method: "GET", Path: "/v2/me", KeepOpen: true,
			Header: map[string]string{"Authorization": "Bearer " + unissuedKey, "Origin": "https://example.test"},
		},
	})
	if origin.Answer.Kind != "refused" || origin.Answer.Reason != "bad_request" {
		t.Fatalf("a request with an Origin header and an unissued key answered %q (%s), want refused bad_request",
			origin.Answer.Kind, origin.Answer.Reason)
	}
	checkResponseHeaders(t, origin.Answer, "GET /v2/me with an Origin header")
	if !origin.Answer.Close {
		t.Errorf("the Origin refusal did not state that the connection closes")
	}
	harness.Eventually(t, harness.EventTimeout, "the Origin refusal to close the connection", func() (bool, string) {
		return rc.c.RelayClientEvents(t, "hostA", origin.Leg).Closed, "the leg is open"
	})

	// The Origin refusals charged the key nothing. Their count exceeds the
	// per-key rate the low registration count leaves, so a normal request under
	// that key is still served only if the refusals were not charged to it.
	rateKey, _ := rn.IssueKey(t, "alice")
	rateAuth := "Bearer " + rateKey
	for i := 0; i < 16; i++ {
		o := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
			Request: &harness.RelayClientRequest{
				Method: "GET", Path: "/v2/me",
				Header: map[string]string{"Authorization": rateAuth, "Origin": "https://example.test"},
			},
		})
		if o.Answer.Kind != "refused" || o.Answer.Reason != "bad_request" {
			t.Fatalf("Origin request %d answered %q (%s), want refused before its credential is checked", i+1, o.Answer.Kind, o.Answer.Reason)
		}
	}
	me := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
		Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me", Header: map[string]string{"Authorization": rateAuth}},
	})
	if me.Answer.Kind != "answered" || me.Answer.Status != 200 {
		t.Errorf("the Origin refusals charged the key: a normal GET /v2/me answered %q (%s) with status %d",
			me.Answer.Kind, me.Answer.Reason, me.Answer.Status)
	}
}

// openStreamRegistration opens a scripted registration and returns its leg and
// the registration id the relay assigned, decoded from the event stream's first
// event.
func openStreamRegistration(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key, identity string) (harness.RelayClientLeg, string) {
	t.Helper()
	leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: identity, Addr: rn.Address(), Kind: "register", APIKey: key, Bound: harness.EventTimeout,
	})
	if leg.Answer.Kind != "registered" {
		t.Fatalf("the scripted registration answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
	}
	var event struct {
		RegistrationID string `json:"registration_id"`
	}
	if err := json.Unmarshal(leg.Answer.Body, &event); err != nil || event.RegistrationID == "" {
		t.Fatalf("the registered event body %q names no registration id: %v", leg.Answer.Body, err)
	}
	return leg, event.RegistrationID
}

// openScriptedAccept opens a scripted target registration, dials it without a
// data connection and opens the accept leg, returning that leg's answer and the
// legs opened so the caller can close them.
func openScriptedAccept(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key, identity string) (harness.RelayClientLeg, []string) {
	t.Helper()
	id := rcRendezvousID(t, rc.c, "hostA", identity, rn.Address())
	target := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: identity, Addr: rn.Address(), Kind: "register", APIKey: key, Bound: harness.EventTimeout,
	})
	if target.Answer.Kind != "registered" {
		t.Fatalf("the accept target's registration answered %q (%s), want registered", target.Answer.Kind, target.Answer.Reason)
	}
	dialCh := make(chan harness.RelayClientLeg, 1)
	go func() {
		dialCh <- rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: id, NoData: true, Bound: harness.EventTimeout,
		})
	}()
	var dialID string
	harness.Eventually(t, harness.EventTimeout, "the target to receive the dial", func() (bool, string) {
		for _, event := range rc.c.RelayClientEvents(t, "hostA", target.Leg).Events {
			if event.Kind == "dial" && event.DialID != "" {
				dialID = event.DialID
				return true, ""
			}
		}
		return false, "no dial notification"
	})
	accept := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "accept", APIKey: key, AcceptID: dialID, Bound: harness.EventTimeout,
	})
	dial := <-dialCh
	return accept, []string{target.Leg, dial.Leg, accept.Leg}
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

// TestREQRelay079_PlainHTTPBehindGateway checks that a relay with relay.tls
// off and no relay.listen listens on the loopback default 127.0.0.1:17444 with
// no warning, and that a listen address that is not loopback warns in the log
// and in the status record, naming relay.listen.
func TestREQRelay079_PlainHTTPBehindGateway(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relayNode := c.Node("relay1")
	paths := relayPaths(t, "relay1", relayNode, nil)
	if res := relayNode.Exec(t, []string{"mkdir", "-p", filepath.Dir(paths.ConfigFile)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the relay's directory: %s%s", res.Stdout, res.Stderr)
	}
	writeRelayUsers(t, relayNode, paths.UsersFile)
	relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	stopRelay := func() {
		c.SignalRelayProc(t, "relay1", syscall.SIGTERM)
		c.WaitRelayProc(t, "relay1", 0)
	}
	defer stopRelay()

	// The configuration sets relay.tls off and no relay.listen, so the relay
	// must listen on the loopback default rather than on its node's address.
	writeRelayConfig(t, relayNode.Exec, paths.ConfigFile,
		"relay:\n  address: \""+relayAddr+"\"\n  tls: off\n")
	if res := relayNode.Exec(t, []string{"grep", "-q", "listen:", paths.ConfigFile}, nil); res.ExitCode == 0 {
		t.Fatalf("the configuration file on disk sets a listen key, so the default is not exercised")
	}
	start := c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if !start.Running {
		t.Fatalf("the relay did not start: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	status, ok := relayStatusFile(t, relayNode, paths.StatusFile)
	if !ok {
		t.Fatalf("the relay wrote no status record")
	}
	if status.Listen != "127.0.0.1:17444" {
		t.Errorf("with relay.listen unset the relay listens on %q, want 127.0.0.1:17444", status.Listen)
	}
	if warningOf(status, "plain_http_exposed") != nil {
		t.Errorf("the loopback listener raises the plain_http_exposed warning: %v", status.Warnings)
	}
	if c.TCPReachable(t, "hostA", relayAddr, 2*time.Second) {
		t.Errorf("the default listener answers on the node's address %s, want the loopback interface only", relayAddr)
	}
	// The loopback listener raises no warning in its log either.
	if line := relayLogLineWithAll(string(c.RelayProcLog(t, "relay1")), "plain_http_exposed"); line != "" {
		t.Errorf("the loopback listener logs the plain_http_exposed warning: %q", line)
	}

	// A listen address that is not loopback must warn in the log and in the
	// status record, naming relay.listen.
	stopRelay()
	writeRelayConfig(t, relayNode.Exec, paths.ConfigFile,
		"relay:\n  address: \""+relayAddr+"\"\n  tls: off\n  listen: \":17445\"\n")
	start = c.StartRelayProc(t, "relay1", harness.RelayProcSpec{StatusFile: paths.StatusFile})
	if !start.Running {
		t.Fatalf("the relay did not start on the non-loopback listen address: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	harness.Eventually(t, harness.EventTimeout, "the non-loopback listener to warn", func() (bool, string) {
		status, ok := relayStatusFile(t, relayNode, paths.StatusFile)
		if !ok {
			return false, "no status record"
		}
		return warningOf(status, "plain_http_exposed") != nil, fmt.Sprintf("%v", status.Warnings)
	})
	status, _ = relayStatusFile(t, relayNode, paths.StatusFile)
	warning := warningOf(status, "plain_http_exposed")
	if warning == nil {
		t.Fatalf("the status record carries no plain_http_exposed warning")
	}
	if !strings.Contains(warning.Message, "relay.listen") {
		t.Errorf("the status warning %q does not name relay.listen", warning.Message)
	}
	harness.Eventually(t, harness.EventTimeout, "the non-loopback listener's warning line to name relay.listen", func() (bool, string) {
		return relayLogLineWithAll(string(c.RelayProcLog(t, "relay1")), "plain_http_exposed", "relay.listen") != "",
			"no plain_http_exposed warning line naming relay.listen"
	})
}

// writeRelayConfig writes config as the relay node's account, at mode 0600.
func writeRelayConfig(t testing.TB, run execRunner, path, config string) {
	t.Helper()
	replaceFileAsAccount(t, run, path, []byte(config), 0o600)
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

// warningOf returns the status record's warning with code, or nil.
func warningOf(status harness.RelayStatus, code string) *harness.RelayWarning {
	for i := range status.Warnings {
		if status.Warnings[i].Code == code {
			return &status.Warnings[i]
		}
	}
	return nil
}
