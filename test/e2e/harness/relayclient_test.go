package harness

import "testing"

// TestRelayClientOpenRequestCarriesPurpose checks that the open spec's
// connection type and its omission reach the control request.
func TestRelayClientOpenRequestCarriesPurpose(t *testing.T) {
	file := relayClientOpenRequest(RelayClientLegSpec{Addr: "relay:1", Kind: "dial", DialID: "id", Purpose: "file"})
	if file.Purpose != "file" || file.NoPurpose {
		t.Fatalf("request = %+v, want Purpose file and NoPurpose false", file)
	}
	omitted := relayClientOpenRequest(RelayClientLegSpec{Addr: "relay:1", Kind: "dial", DialID: "id", NoPurpose: true})
	if !omitted.NoPurpose || omitted.Purpose != "" {
		t.Fatalf("request = %+v, want NoPurpose true and an empty Purpose", omitted)
	}
	if omitted.DialID != "id" || omitted.Addr != "relay:1" || omitted.Kind != "dial" {
		t.Fatalf("request = %+v, want the dial fields carried", omitted)
	}
}
