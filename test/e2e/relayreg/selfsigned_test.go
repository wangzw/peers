//go:build e2e

package relayreg

import (
	"net"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay077_SelfSignedCertificate checks that a relay in self-signed mode
// listens with HTTPS using a certificate it generates for the host of
// relay.address, keeps it across a restart, replaces it when that host changes,
// and names no certificate or key file in its configuration.
func TestREQRelay077_SelfSignedCertificate(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   2,
		Relays:    1,
		RelayMode: harness.RelayModeSelfSigned,
	})
	rn := rc.relay(t, "relay1")
	host, _, err := net.SplitHostPort(rn.Address())
	if err != nil {
		t.Fatalf("relay.address %q is not host:port: %v", rn.Address(), err)
	}

	first := probeSelfSigned(t, rc.c, rn.Address(), "")
	if !first.LeafSelfSigned {
		t.Errorf("the certificate is not self-signed")
	}
	if !contains(first.LeafHosts, host) {
		t.Errorf("the certificate names %v, want the host %q of relay.address", first.LeafHosts, host)
	}
	if first.LeafSHA256 == "" {
		t.Fatalf("the probe reported no certificate identifier")
	}

	// A restart keeps the same certificate.
	rn.Restart(t)
	waitRelayServing(t, rn)
	second := probeSelfSigned(t, rc.c, rn.Address(), "")
	if second.LeafSHA256 != first.LeafSHA256 {
		t.Errorf("a restart changed the certificate: %s then %s", first.LeafSHA256, second.LeafSHA256)
	}

	// Changing the host of relay.address yields a new certificate naming it.
	const newHost = "relay-new.example.test"
	rn.WriteConfig(t, "relay:\n  address: \""+newHost+":17444\"\n")
	rn.Restart(t)
	waitRelayServing(t, rn)
	third := probeSelfSigned(t, rc.c, rn.Address(), newHost)
	if third.LeafSHA256 == first.LeafSHA256 {
		t.Errorf("changing the host of relay.address kept the certificate")
	}
	if !contains(third.LeafHosts, newHost) {
		t.Errorf("the new certificate names %v, want %q", third.LeafHosts, newHost)
	}

	// The configuration names no certificate or key file.
	res := rc.c.Node(rn.Node()).Exec(t, []string{"cat", rn.Paths().ConfigFile}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("reading the relay configuration: %s%s", res.Stdout, res.Stderr)
	}
	for _, key := range []string{"tls_cert_file", "tls_key_file"} {
		if strings.Contains(res.Stdout, key) {
			t.Errorf("the relay configuration names %q", key)
		}
	}
}

// probeSelfSigned probes the relay, trusting its self-signed certificate and
// verifying the given server name (the host of Addr when empty).
func probeSelfSigned(t *testing.T, c *harness.Cluster, addr, serverName string) harness.RelayProbeResult {
	t.Helper()
	result := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: addr, ServerName: serverName, TrustSelfSigned: true, Timeout: harness.EventTimeout,
	})
	if result.HandshakeErr != "" {
		t.Fatalf("probing the self-signed relay: %s", result.HandshakeErr)
	}
	return result
}

// waitRelayServing waits until the relay's status record names a listen address
// after a restart.
func waitRelayServing(t *testing.T, rn *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay to serve after the restart", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Listen != "", "no listen address"
	})
}

// contains reports whether values holds want.
func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
