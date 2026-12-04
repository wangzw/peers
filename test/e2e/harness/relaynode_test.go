package harness

import (
	"testing"

	"github.com/wangzw/peers/internal/relay/relaypb"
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

// TestKeyAdoptedRejectsARejectedKey checks that only the answer a known key
// gets for a requestless hello ends the wait: a rejected key, an unanswered
// probe, a bad frame, a handshake failure and any other refusal keep it going.
func TestKeyAdoptedRejectsARejectedKey(t *testing.T) {
	accepted := RelayProbeResult{Answer: relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST.String()}
	if ok, state := keyAdopted(accepted); !ok {
		t.Fatalf("keyAdopted(%q) = false (%s), want true", accepted.Answer, state)
	}
	rejected := []RelayProbeResult{
		{Answer: relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()},
		{Answer: relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED.String()},
		{Answer: relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT.String()},
		{Answer: "joined"},
		{},
		{Answer: "closed"},
		{Answer: "timeout"},
		{Answer: "bad frame"},
		{Answer: "unexpected pong"},
		{HandshakeErr: "unknown authority"},
	}
	for _, res := range rejected {
		if ok, _ := keyAdopted(res); ok {
			t.Errorf("keyAdopted(%+v) = true, want false", res)
		}
	}
}

// TestWaitKeyAdoptedKeepsWaitingOnARejectedKey checks that the wait keeps
// probing a key the relay rejects until it is accepted instead of stopping on
// the first answer.
func TestWaitKeyAdoptedKeepsWaitingOnARejectedKey(t *testing.T) {
	calls := 0
	waitKeyAdopted(t, func() RelayProbeResult {
		calls++
		if calls < 3 {
			return RelayProbeResult{Answer: relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()}
		}
		return RelayProbeResult{Answer: relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST.String()}
	})
	if calls != 3 {
		t.Fatalf("the wait probed %d times, want it to keep probing the rejected key then stop", calls)
	}
}
