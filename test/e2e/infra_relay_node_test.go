//go:build e2e

package e2e

// These self-tests provision the product relay in a container and check it
// from the Broker nodes: the status record, certificate trust, the connection
// log, the process lifecycle and the faulty relay.

import (
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestInfraRelayNodeStarted starts the product relay and checks its status
// record: the process pid, the version, the level, the listen port, the
// certificate fingerprint and, after provisioning, the user and key counts.
func TestInfraRelayNodeStarted(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})

	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("relay1 has no status record after StartRelayNode returned")
	}
	if res := c.Node("relay1").Exec(t, []string{"test", "-d", "/proc/" + fmt.Sprint(status.PID)}, nil); res.ExitCode != 0 {
		t.Fatalf("the status record names pid %d, which is not a live process: exit code %d: %s", status.PID, res.ExitCode, res.Stderr)
	}
	if want := relayNodeVersion(t, c, "relay1"); status.Version != want {
		t.Errorf("status record version = %q, want the version peers --version prints, %q", status.Version, want)
	}
	if status.Level != "user" {
		t.Errorf("status record level = %q, want %q", status.Level, "user")
	}
	if port := relayNodeListenPort(t, status.Listen); port != "17444" {
		t.Errorf("status record listen = %q, want port 17444", status.Listen)
	}
	if status.CertificateFingerprint != rn.Fingerprint() {
		t.Errorf("status record certificate_fingerprint = %q, want RelayNode.Fingerprint %q",
			status.CertificateFingerprint, rn.Fingerprint())
	}

	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")
	if !strings.HasPrefix(key, "prk_") {
		t.Errorf("issued key %q does not start with prk_", key)
	}
	rn.IssueKey(t, "alice")

	harness.Eventually(t, harness.EventTimeout, "the status record to count one relay user and two keys", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Users == 1 && status.Keys == 2, fmt.Sprintf("users = %d, keys = %d", status.Users, status.Keys)
	})
}

// TestInfraRelayNodeTrust checks the relay certificate against system roots
// and a pin: an untrusting node fails verification, TrustCA makes the same
// agent verify the relay, and a pin works without trust.
func TestInfraRelayNodeTrust(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	addr := rn.Address()

	if res := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr}); res.HandshakeErr == "" {
		t.Fatalf("hostA verified the relay with its system roots before the test CA was trusted")
	}

	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	res := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr})
	if res.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the relay after TrustCA: %s", res.HandshakeErr)
	}
	if res.ALPN != relaypb.ALPN {
		t.Errorf("hostA negotiated ALPN %q, want %q", res.ALPN, relaypb.ALPN)
	}
	if res.Fingerprint != rn.Fingerprint() {
		t.Errorf("hostA saw fingerprint %q, want %q", res.Fingerprint, rn.Fingerprint())
	}

	if res := c.ProbeRelay(t, "hostB", harness.RelayProbe{Addr: addr}); res.HandshakeErr == "" {
		t.Fatalf("hostB verified the relay without trusting the test CA")
	}
	if res := c.ProbeRelay(t, "hostB", harness.RelayProbe{Addr: addr, Fingerprint: rn.Fingerprint()}); res.HandshakeErr != "" {
		t.Fatalf("hostB did not verify the relay by its fingerprint: %s", res.HandshakeErr)
	}
	if res := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr, ServerName: "relay1"}); res.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the relay by its service name: %s", res.HandshakeErr)
	}
}

// TestInfraRelayNodeConnLog checks that a dial refused for an unknown target
// appears in the connection log with its user, key id, close reason and
// source, and that an unknown key is refused before authentication.
func TestInfraRelayNodeConnLog(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	rn.AddUser(t, "alice")
	key, id := rn.IssueKey(t, "alice")
	harness.Eventually(t, harness.EventTimeout, "the relay to adopt the issued key", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Users == 1 && status.Keys == 1, fmt.Sprintf("users = %d, keys = %d", status.Users, status.Keys)
	})

	probe := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: rn.Address(), Fingerprint: rn.Fingerprint(), APIKey: key})
	if probe.Answer != relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED.String() {
		t.Fatalf("probe with a valid key answered %q (handshake error %q), want %q", probe.Answer, probe.HandshakeErr, relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED)
	}
	hostA := c.Addr("hostA", "net")
	harness.Eventually(t, harness.EventTimeout, "the connection log to record the refused dial", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "refused" &&
				record.User == "alice" &&
				record.KeyID == id &&
				record.CloseReason == "refused_target_not_registered" &&
				strings.HasPrefix(record.Source, hostA+":") {
				return true, ""
			}
		}
		return false, fmt.Sprintf("records: %+v", records)
	})

	// The key has now been presented to the relay for real; once the refused
	// connection is in the log, the log must not hold it.
	if strings.Contains(string(rn.Log(t)), key) {
		t.Errorf("the relay log contains the API key that authenticated a probe")
	}

	unknown := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr:        rn.Address(),
		Fingerprint: rn.Fingerprint(),
		APIKey:      "prk_" + strings.Repeat("a", 52),
	})
	if unknown.Answer != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String() {
		t.Fatalf("probe with an unknown key answered %q (handshake error %q), want %q", unknown.Answer, unknown.HandshakeErr, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
	}
}

// TestInfraRelayNodeLifecycle checks that a restart changes the pid, that an
// orderly stop exits 0 and removes the status record, and that a start with a
// missing certificate file reports the failure.
func TestInfraRelayNodeLifecycle(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})

	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("relay1 has no status record after StartRelayNode returned")
	}
	rn.Restart(t)
	after, ok := rn.Status(t)
	if !ok {
		t.Fatalf("relay1 has no status record after Restart returned")
	}
	if after.PID == before.PID {
		t.Fatalf("the restarted relay kept pid %d", before.PID)
	}

	if code := rn.Stop(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("the relay exited with code %d on SIGTERM, want 0", code)
	}
	if _, ok := rn.Status(t); ok {
		t.Fatalf("the status record survived an orderly stop")
	}

	rn.WriteConfig(t, fmt.Sprintf("relay:\n  tls_cert_file: %q\n", "/home/peer/.peers/missing-relay.crt"))
	start := rn.Start(t)
	if start.Running {
		t.Fatalf("the relay started with a missing certificate file")
	}
	if start.ExitCode != 1 {
		t.Fatalf("the relay exited with code %d with a missing certificate file, want 1", start.ExitCode)
	}
	if !strings.Contains(start.StderrLast, "relay.tls_cert_file") {
		t.Fatalf("the relay's failure line %q does not name relay.tls_cert_file", start.StderrLast)
	}
}

// TestInfraRelayNodeFaultyRelay starts the faulty relay on relay2 with a leaf
// from the test CA, checks that a trusting Broker node reaches it, that a
// refusal rule answers later dials and that the legs are listed in order.
func TestInfraRelayNodeFaultyRelay(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	c.TrustCA(t, "hostA", ca.CertPEM())

	f := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  ":17444",
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")

	first := c.ProbeRelay(t, "hostA", harness.RelayProbe{Addr: addr})
	if first.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the faulty relay: %s", first.HandshakeErr)
	}
	if first.Fingerprint != leaf.Fingerprint {
		t.Errorf("hostA saw fingerprint %q, want %q", first.Fingerprint, leaf.Fingerprint)
	}

	f.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 30*time.Second)
	second := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr:   addr,
		APIKey: "prk_" + strings.Repeat("a", 52),
	})
	if second.HandshakeErr != "" {
		t.Fatalf("hostA did not verify the faulty relay on the second probe: %s", second.HandshakeErr)
	}
	if second.Answer != relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT.String() {
		t.Fatalf("the refused dial answered %q, want %q", second.Answer, relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)
	}
	if second.RetryAfter != 30*time.Second {
		t.Fatalf("the refusal carried retry_after %s, want 30s", second.RetryAfter)
	}

	hostA := c.Addr("hostA", "net")
	harness.Eventually(t, harness.EventTimeout, "the faulty relay to list both probes in order", func() (bool, string) {
		legs := f.Legs(t)
		if len(legs) < 2 {
			return false, fmt.Sprintf("%d legs", len(legs))
		}
		for _, leg := range legs[:2] {
			if !strings.HasPrefix(leg.Remote, hostA+":") {
				return false, fmt.Sprintf("leg remote %q is not from hostA %s", leg.Remote, hostA)
			}
		}
		if legs[0].Kind != "none" {
			return false, fmt.Sprintf("first leg kind = %q, want %q", legs[0].Kind, "none")
		}
		if legs[1].Kind != "dial" {
			return false, fmt.Sprintf("second leg kind = %q, want %q", legs[1].Kind, "dial")
		}
		return true, ""
	})
}

// relayNodeVersion returns the version peers --version prints on the node.
func relayNodeVersion(t *testing.T, c *harness.Cluster, nodeName string) string {
	t.Helper()
	res := c.Node(nodeName).Exec(t, []string{"peers", "--version"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("node %s: peers --version: exit code %d: %s%s", nodeName, res.ExitCode, res.Stdout, res.Stderr)
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) != 2 || fields[0] != "peers" {
		t.Fatalf("node %s: peers --version printed %q, want \"peers <version>\"", nodeName, res.Stdout)
	}
	return fields[1]
}

// relayNodeListenPort returns the port of a relay listen address.
func relayNodeListenPort(t *testing.T, listen string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		t.Fatalf("status record listen %q is not host:port: %v", listen, err)
	}
	return port
}
