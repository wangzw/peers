package harness

import "testing"

// TestRelayNodeFingerprintIsAVersion1Facility checks that the retained
// RelayNode.Fingerprint fails the test with its version 1 message.
func TestRelayNodeFingerprintIsAVersion1Facility(t *testing.T) {
	r := &relayToolsRecorder{TB: t}
	want := "harness: RelayNode.Fingerprint is a relay protocol version 1 facility"
	if got := relayToolsFailure(t, r, func() { (&RelayNode{t: r}).Fingerprint() }); got != want {
		t.Errorf("failure message = %q, want %q", got, want)
	}
}
