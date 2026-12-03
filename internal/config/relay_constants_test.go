package config

import "testing"

// TestRelayAdvertisedConstants checks the relay address kind and its cap.
func TestRelayAdvertisedConstants(t *testing.T) {
	if AdvertisedKindRelay != "relay" {
		t.Errorf("AdvertisedKindRelay = %q, want %q", AdvertisedKindRelay, "relay")
	}
	if MaxRelayAdvertised != 4 {
		t.Errorf("MaxRelayAdvertised = %d, want 4", MaxRelayAdvertised)
	}
	if AdvertisedKindRelay == AdvertisedKindDirect {
		t.Errorf("AdvertisedKindRelay = %q, want a kind other than %q", AdvertisedKindRelay, AdvertisedKindDirect)
	}
}
