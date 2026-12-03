package harness

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/node"
)

// TestRelayNodeFingerprintFromCertPEM checks that a relay leaf given without a
// fingerprint still yields one computed from its certificate.
func TestRelayNodeFingerprintFromCertPEM(t *testing.T) {
	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("node.NewTestCA: %v", err)
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"relay.test"}})
	if err != nil {
		t.Fatalf("issuing the relay leaf: %v", err)
	}
	want := leaf.Fingerprint
	leaf.Fingerprint = ""

	if got := relayNodeFingerprint(t, "relay1", leaf); got != want {
		t.Fatalf("relayNodeFingerprint = %q, want %q", got, want)
	}
}
