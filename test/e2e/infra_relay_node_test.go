//go:build e2e

package e2e

// These self-tests provision the product relay in a container and check it
// from the Broker nodes: the status record, the gateway and self-signed
// topologies, certificate trust, the connection log, the process lifecycle,
// the scripted client through the product relay and the faulty relay.

import (
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// relayInfraFaultyKey is a well-formed relay API key the faulty relay accepts
// for its user faulty; its key id is the eight characters after prk_.
const relayInfraFaultyKey = "prk_000g40r40m30e209185gr38e1w8124gk2gahc5rr34d1p70x3rfg"

// relayInfraProbeTimeout bounds one relay probe; a reachable relay answers at
// once, so it only bounds one that never answers.
const relayInfraProbeTimeout = 10 * time.Second

// TestInfraRelayGatewayStarted starts the product relay behind the test
// gateway and checks its status record: plain HTTP behind the gateway, the
// loopback listen address the gateway dials, the canonical address Brokers
// write and the protocol versions it serves.
func TestInfraRelayGatewayStarted(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})

	if rn.Mode() != harness.RelayModeGateway {
		t.Fatalf("relay mode = %q, want %q", rn.Mode(), harness.RelayModeGateway)
	}
	if rn.Gateway() == nil {
		t.Fatalf("relay1 runs in gateway mode without a test gateway")
	}

	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("relay1 has no status record after StartRelayNode returned")
	}
	if status.TLS != "off" {
		t.Errorf("status record tls = %q, want %q behind the gateway", status.TLS, "off")
	}
	if status.Listen != "127.0.0.1:17444" {
		t.Errorf("status record listen = %q, want the loopback address %q the gateway dials", status.Listen, "127.0.0.1:17444")
	}
	if want := net.JoinHostPort(c.Addr("relay1", "net"), "17444"); status.Address != want {
		t.Errorf("status record address = %q, want the canonical address %q", status.Address, want)
	}
	if status.Address != rn.Address() {
		t.Errorf("status record address = %q, want RelayNode.Address %q", status.Address, rn.Address())
	}
	if !slices.Equal(status.ProtocolVersions, []int{relayproto.Version}) {
		t.Errorf("status record protocol_versions = %v, want [%d]", status.ProtocolVersions, relayproto.Version)
	}
}

// TestInfraRelayGatewayTrust checks the gateway's certificate from the Broker
// nodes: a node without the test authority fails verification, TrustCA makes
// it verify, ServerName names the relay node, the request appears in the
// gateway's request lines and the self-signed rule alone does not accept the
// authority-issued leaf.
func TestInfraRelayGatewayTrust(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	addr := rn.Address()

	hostBProbe := c.ProbeRelay(t, "hostB", harness.RelayProbe{Addr: addr, Timeout: relayInfraProbeTimeout})
	relayInfraWantCertFailure(t, "hostB without the test authority", hostBProbe.HandshakeErr)

	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	res := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr, Timeout: relayInfraProbeTimeout})
	if res.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the gateway's leaf after TrustCA: %s", res.HandshakeErr)
	}
	if res.Answer != "ok" {
		t.Fatalf("GET /v2/info through the gateway answered %q, want ok", res.Answer)
	}
	if res.ALPN != "http/1.1" {
		t.Errorf("hostA negotiated ALPN %q, want http/1.1", res.ALPN)
	}
	if !slices.Equal(res.Versions, []int{relayproto.Version}) {
		t.Errorf("GET /v2/info returned versions %v, want [%d]", res.Versions, relayproto.Version)
	}
	harness.Eventually(t, harness.EventTimeout, "the gateway to record GET /v2/info", func() (bool, string) {
		lines := rn.Gateway().RequestLines(t)
		for _, line := range lines {
			if strings.Contains(line, "GET "+relayproto.PathInfo) {
				return true, ""
			}
		}
		return false, fmt.Sprintf("request lines: %v", lines)
	})

	named := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr, ServerName: "relay1", Timeout: relayInfraProbeTimeout})
	if named.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the gateway's leaf by the relay node's name: %s", named.HandshakeErr)
	}

	other, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating another certificate authority: %v", err)
	}
	selfSigned := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr:            addr,
		RootCAsPEM:      other.CertPEM(),
		TrustSelfSigned: true,
		Timeout:         relayInfraProbeTimeout,
	})
	relayInfraWantCertFailure(t, "the self-signed rule against the gateway's authority-issued leaf", selfSigned.HandshakeErr)
}

// TestInfraRelaySelfSigned starts the product relay with a certificate it
// generates itself and checks its status record, that a node without the
// self-signed rule fails verification, and that the rule accepts the leaf
// naming the host of the address.
func TestInfraRelaySelfSigned(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelaySelfSigned(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})

	if rn.Mode() != harness.RelayModeSelfSigned {
		t.Fatalf("relay mode = %q, want %q", rn.Mode(), harness.RelayModeSelfSigned)
	}
	if rn.Gateway() != nil {
		t.Fatalf("the self-signed relay has a test gateway in front of it")
	}

	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("relay1 has no status record after StartRelayNode returned")
	}
	if status.TLS != "self_signed" {
		t.Errorf("status record tls = %q, want %q", status.TLS, "self_signed")
	}
	if status.SelfSignedNotAfter.IsZero() {
		t.Errorf("status record self_signed_not_after is missing")
	}

	addr := rn.Address()
	relayInfraWantCertFailure(t, "hostA without the self-signed rule", c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr, Timeout: relayInfraProbeTimeout}).HandshakeErr)

	res := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr, TrustSelfSigned: true, Timeout: relayInfraProbeTimeout})
	if res.HandshakeErr != "" {
		t.Fatalf("hostA did not accept the relay's self-signed certificate with the rule on: %s", res.HandshakeErr)
	}
	if res.Answer != "ok" {
		t.Fatalf("GET /v2/info answered %q, want ok", res.Answer)
	}
	if !res.LeafSelfSigned {
		t.Errorf("the relay's leaf is not self-issued with a valid signature by its own key")
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("relay address %q is not host:port: %v", addr, err)
	}
	if !slices.Contains(res.LeafHosts, host) {
		t.Errorf("the relay's leaf names %v, not the host %q of its address", res.LeafHosts, host)
	}
	if !slices.Equal(res.Versions, []int{relayproto.Version}) {
		t.Errorf("GET /v2/info returned versions %v, want [%d]", res.Versions, relayproto.Version)
	}
}

// TestInfraRelayNodeConnLog checks the connection log: a key is issued and
// confirmed, GET /v2/me with it answers its user and key id, and a well-formed
// unknown key is counted on the unauthenticated line under the Broker node's
// address, which shows the trusted gateway's forwarding header in effect. The
// line is read after an orderly stop, which writes the counts not yet written.
func TestInfraRelayNodeConnLog(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	rn.AddUser(t, "alice")
	key, id := rn.IssueKey(t, "alice")
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())

	me := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: rn.Address(), APIKey: key, Timeout: relayInfraProbeTimeout})
	if me.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the relay for GET /v2/me: %s", me.HandshakeErr)
	}
	if me.Answer != "ok" || me.User != "alice" || me.KeyID != id {
		t.Fatalf("GET /v2/me answered %q for user %q key id %q, want ok for alice %q", me.Answer, me.User, me.KeyID, id)
	}

	unknown := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr:    rn.Address(),
		APIKey:  "prk_" + strings.Repeat("a", 52),
		Timeout: relayInfraProbeTimeout,
	})
	if unknown.Answer != string(relayproto.CodeKeyUnknown) {
		t.Fatalf("a well-formed unknown key answered %q, want %q", unknown.Answer, relayproto.CodeKeyUnknown)
	}

	if code := rn.Stop(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("the relay exited with code %d on SIGTERM, want 0", code)
	}

	hostA := c.Addr("hostA", "net")
	harness.Eventually(t, harness.EventTimeout, "the unauthenticated line to count the unknown key under hostA", func() (bool, string) {
		_, unauth := rn.ConnLog(t)
		for _, record := range unauth {
			if relayInfraSourceIs(record.Source, hostA) && record.Reasons[string(relayproto.CodeKeyUnknown)] > 0 {
				return true, ""
			}
		}
		return false, fmt.Sprintf("unauthenticated records: %+v", unauth)
	})
}

// TestInfraRelayNodeLifecycle stops, starts and restarts the relay, checking
// that every start has a new pid and that the gateway answers GET /v2/info
// again after the restart.
func TestInfraRelayNodeLifecycle(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())

	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("relay1 has no status record after StartRelayNode returned")
	}
	if code := rn.Stop(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("the relay exited with code %d on SIGTERM, want 0", code)
	}
	if _, ok := rn.Status(t); ok {
		t.Fatalf("the status record survived an orderly stop")
	}

	start := rn.Start(t)
	if !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	if start.PID == before.PID {
		t.Fatalf("the started relay kept pid %d", before.PID)
	}
	rn.Restart(t)

	harness.Eventually(t, harness.EventTimeout, "the gateway to answer GET /v2/info after the restart", func() (bool, string) {
		res := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: rn.Address(), Timeout: relayInfraProbeTimeout})
		return res.HandshakeErr == "" && res.Answer == "ok", fmt.Sprintf("handshake error %q, answer %q", res.HandshakeErr, res.Answer)
	})
}

// TestInfraRelayScriptedClient registers from one Broker node and dials from
// another through the product relay, pumps bytes both ways, and checks that
// the connection log records the relayed connection with both relay users and
// their byte counts.
func TestInfraRelayScriptedClient(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	rn.AddUser(t, "alice")
	rn.AddUser(t, "bob")
	keyA, _ := rn.IssueKey(t, "alice")
	keyB, _ := rn.IssueKey(t, "bob")

	fingerprint := c.RelayClientIdentity(t, "hostA", "alice")
	id := relayInfraRendezvousID(t, rn.Address(), fingerprint)
	registration := c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity:   "alice",
		Addr:       rn.Address(),
		Kind:       "register",
		APIKey:     keyA,
		ClaimedID:  id,
		AutoAccept: true,
		Bound:      15 * time.Second,
	})
	if registration.Answer.Kind != "registered" {
		t.Fatalf("the registration answered %q (%s), want registered", registration.Answer.Kind, registration.Answer.Reason)
	}

	dial := c.RelayClientOpen(t, "hostB", harness.RelayClientLegSpec{
		Addr:   rn.Address(),
		Kind:   "dial",
		APIKey: keyB,
		DialID: id,
		Bound:  15 * time.Second,
	})
	if dial.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", dial.Answer.Kind, dial.Answer.Reason)
	}

	var acceptLeg string
	harness.Eventually(t, harness.EventTimeout, "the registration to answer the dial with an accept leg", func() (bool, string) {
		for _, event := range c.RelayClientEvents(t, "hostA", registration.Leg).Events {
			if event.Kind == "dial" && event.AcceptLeg != "" {
				acceptLeg = event.AcceptLeg
				return true, ""
			}
		}
		return false, "no dial event with an accept leg"
	})

	c.RelayClientPump(t, "hostB", dial.Leg, harness.RelayClientPumpSpec{Duration: 100 * time.Millisecond})
	harness.Eventually(t, harness.EventTimeout, "the accept leg to read the dial's bytes", func() (bool, string) {
		stats := c.RelayClientStats(t, "hostA", acceptLeg)
		return stats.BytesRead > 0, fmt.Sprintf("the accept leg read %d bytes", stats.BytesRead)
	})
	c.RelayClientPump(t, "hostA", acceptLeg, harness.RelayClientPumpSpec{Duration: 100 * time.Millisecond})
	harness.Eventually(t, harness.EventTimeout, "the dial leg to read the target's bytes", func() (bool, string) {
		stats := c.RelayClientStats(t, "hostB", dial.Leg)
		return stats.BytesRead > 0, fmt.Sprintf("the dial leg read %d bytes", stats.BytesRead)
	})

	c.RelayClientClose(t, "hostB", dial.Leg)
	c.RelayClientClose(t, "hostA", acceptLeg)
	c.RelayClientClose(t, "hostA", registration.Leg)

	harness.Eventually(t, harness.EventTimeout, "the connection log to record the relayed connection", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "relayed" &&
				record.User == "bob" &&
				record.PeerUser == "alice" &&
				record.BytesUp > 0 &&
				record.BytesDown > 0 {
				return true, ""
			}
		}
		return false, fmt.Sprintf("records: %+v", records)
	})
}

// TestInfraRelayNodeFaultyRelay starts the faulty relay in a container, once
// directly over HTTPS and once behind a test gateway, and checks GET /v2/info,
// GET /v2/me with a key, a refusal rule's answer and the legs in order.
func TestInfraRelayNodeFaultyRelay(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	ca := c.CA(t)
	hostA := c.Addr("hostA", "net")

	directLeaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	direct := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  ":17444",
		CertPEM: directLeaf.CertPEM,
		KeyPEM:  directLeaf.KeyPEM,
	})
	directAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")

	info := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: directAddr, RootCAsPEM: ca.CertPEM(), Timeout: relayInfraProbeTimeout})
	if info.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the faulty relay over HTTPS: %s", info.HandshakeErr)
	}
	if info.Answer != "ok" {
		t.Fatalf("GET /v2/info answered %q, want ok", info.Answer)
	}
	if !slices.Equal(info.Versions, []int{relayproto.Version}) {
		t.Errorf("GET /v2/info returned versions %v, want [%d]", info.Versions, relayproto.Version)
	}

	me := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr:       directAddr,
		RootCAsPEM: ca.CertPEM(),
		APIKey:     relayInfraFaultyKey,
		Timeout:    relayInfraProbeTimeout,
	})
	if me.Answer != "ok" || me.User != "faulty" || me.KeyID != relayInfraFaultyKey[4:12] {
		t.Fatalf("GET /v2/me answered %q for user %q key id %q, want ok for faulty %q", me.Answer, me.User, me.KeyID, relayInfraFaultyKey[4:12])
	}

	direct.RefuseEndpoint(t, "info", harness.FaultyRefusal{
		Code:      string(relayproto.CodeUnsupportedVersion),
		Supported: []int{3},
		Status:    404,
	})
	refused := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: directAddr, RootCAsPEM: ca.CertPEM(), Timeout: relayInfraProbeTimeout})
	if refused.Answer != string(relayproto.CodeUnsupportedVersion) || refused.Status != 404 {
		t.Fatalf("the refused GET /v2/info answered %q with status %d, want %q 404", refused.Answer, refused.Status, relayproto.CodeUnsupportedVersion)
	}

	harness.Eventually(t, harness.EventTimeout, "the faulty relay to list the three requests in order", func() (bool, string) {
		legs := direct.Legs(t)
		if len(legs) < 3 {
			return false, fmt.Sprintf("%d legs", len(legs))
		}
		for index, kind := range []string{"info", "me", "info"} {
			if !strings.HasPrefix(legs[index].Remote, hostA+":") {
				return false, fmt.Sprintf("leg %d remote %q is not from hostA %s", index, legs[index].Remote, hostA)
			}
			if legs[index].Kind != kind {
				return false, fmt.Sprintf("leg %d kind = %q, want %q", index, legs[index].Kind, kind)
			}
		}
		return true, ""
	})

	gatewayLeaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay gateway certificate: %v", err)
	}
	gatewayAddr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	behind := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  gatewayAddr,
		CertPEM: gatewayLeaf.CertPEM,
		KeyPEM:  gatewayLeaf.KeyPEM,
		Address: gatewayAddr,
		Gateway: true,
	})
	if behind.Gateway() == nil {
		t.Fatalf("the faulty relay behind a gateway has no test gateway")
	}

	through := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: gatewayAddr, RootCAsPEM: ca.CertPEM(), Timeout: relayInfraProbeTimeout})
	if through.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the faulty relay's gateway: %s", through.HandshakeErr)
	}
	if through.Answer != "ok" {
		t.Fatalf("GET /v2/info through the gateway answered %q, want ok", through.Answer)
	}
	throughMe := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr:       gatewayAddr,
		RootCAsPEM: ca.CertPEM(),
		APIKey:     relayInfraFaultyKey,
		Timeout:    relayInfraProbeTimeout,
	})
	if throughMe.Answer != "ok" || throughMe.User != "faulty" {
		t.Fatalf("GET /v2/me through the gateway answered %q for user %q, want ok for faulty", throughMe.Answer, throughMe.User)
	}
	harness.Eventually(t, harness.EventTimeout, "the faulty relay's gateway to record GET /v2/info", func() (bool, string) {
		lines := behind.Gateway().RequestLines(t)
		for _, line := range lines {
			if strings.Contains(line, "GET "+relayproto.PathInfo) {
				return true, ""
			}
		}
		return false, fmt.Sprintf("request lines: %v", lines)
	})
}

// relayInfraWantCertFailure fails the test unless handshakeErr is a certificate
// verification failure. A probe reports a dial failure in the same field, so an
// empty error or a dial error must not satisfy a negative certificate check.
func relayInfraWantCertFailure(t *testing.T, what, handshakeErr string) {
	t.Helper()
	if handshakeErr == "" {
		t.Fatalf("%s verified the leaf, want a certificate verification failure", what)
	}
	if strings.HasPrefix(handshakeErr, "dial ") {
		t.Fatalf("%s failed to dial: %s", what, handshakeErr)
	}
	if !strings.Contains(handshakeErr, "x509") && !strings.Contains(handshakeErr, "certificate") {
		t.Fatalf("%s failed for a reason other than certificate verification: %s", what, handshakeErr)
	}
}

// relayInfraSourceIs reports whether a connection log source names addr: the
// log writes a source without a port, as the address itself or as its prefix.
func relayInfraSourceIs(source, addr string) bool {
	return source == addr || source == addr+"/32" || source == addr+"/128"
}

// relayInfraRendezvousID derives the rendezvous id of a Broker identity at a
// relay address from the identity's hexadecimal fingerprint.
func relayInfraRendezvousID(t *testing.T, addr, fingerprint string) string {
	t.Helper()
	raw, err := hex.DecodeString(fingerprint)
	if err != nil || len(raw) != 32 {
		t.Fatalf("identity fingerprint %q is not 32 bytes of hexadecimal: %v", fingerprint, err)
	}
	var fp [32]byte
	copy(fp[:], raw)
	id, err := relayaddr.ID(addr, fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id at %s: %v", addr, err)
	}
	return id
}
