package relayclient

import "testing"

func TestAddr(t *testing.T) {
	dialed := Addr{Relay: "relay.example.net:443"}
	if got := dialed.Network(); got != "relay" {
		t.Fatalf("Network() = %q, want relay", got)
	}
	if got := dialed.String(); got != "relay://relay.example.net:443" {
		t.Fatalf("String() = %q, want relay://relay.example.net:443", got)
	}
	accepted := Addr{Relay: "relay.example.net:443", DialerTag: "abcdefghijklmnopqrstuv"}
	if got := accepted.String(); got != "relay://relay.example.net:443#abcdefghijklmnopqrstuv" {
		t.Fatalf("String() = %q, want the dialer tag appended", got)
	}
}

func TestCloseError(t *testing.T) {
	plain := &CloseError{Code: 4001}
	if got := plain.Error(); got != "relay closed the data connection with code 4001" {
		t.Fatalf("Error() = %q", got)
	}
	withReason := &CloseError{Code: 4001, Reason: "idle_timeout"}
	if got := withReason.Error(); got != "relay closed the data connection with code 4001 (idle_timeout)" {
		t.Fatalf("Error() = %q", got)
	}
}
