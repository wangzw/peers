package relayclient

import (
	"crypto/x509"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestStateString checks the four state spellings and that an undeclared value
// gives a non-empty text.
func TestStateString(t *testing.T) {
	tests := []struct {
		state State
		want  string
	}{
		{Registering, "registering"},
		{Registered, "registered"},
		{RegistrationFailed, "registration failed"},
		{RegistrationOff, "registration off"},
	}
	for _, tt := range tests {
		if got := tt.state.String(); got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, got, tt.want)
		}
	}
	for _, state := range []State{0, 200} {
		if got := state.String(); got == "" {
			t.Errorf("State(%d).String() = %q, want a non-empty text", state, got)
		}
	}
}

// TestErrorText checks each row of the reason message table and its variants.
func TestErrorText(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		relayText = "relay home (relay.example.net:17444)"
	)
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "unreachable with cause",
			err:  &Error{Reason: Unreachable, Relay: relayAddr, Name: entryName, Cause: errors.New("connection refused")},
			want: "relay unreachable: " + relayText + ": connection refused",
		},
		{
			name: "unreachable without cause",
			err:  &Error{Reason: Unreachable, Relay: relayAddr, Name: entryName},
			want: "relay unreachable: " + relayText,
		},
		{
			name: "certificate unverified with cause",
			err:  &Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName, Cause: errors.New("x509: certificate signed by unknown authority")},
			want: "relay certificate could not be verified: " + relayText + ": the certificate could not be verified",
		},
		{
			name: "certificate unverified without cause",
			err:  &Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName},
			want: "relay certificate could not be verified: " + relayText,
		},
		{
			name: "key rejected",
			err:  &Error{Reason: KeyRejected, Relay: relayAddr, Name: entryName},
			want: "relay rejected the API key: " + relayText,
		},
		{
			name: "no key",
			err:  &Error{Reason: NoKey, Relay: relayAddr},
			want: "no API key for the relay named in the address: " + relayAddr + " has no entry in the configuration file",
		},
		{
			name: "target not registered",
			err:  &Error{Reason: TargetNotRegistered, Relay: relayAddr, Name: entryName},
			want: "target not registered at the relay: " + relayText,
		},
		{
			name: "user limit without wait",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName},
			want: "relay refused: this relay user exceeded a limit: " + relayText,
		},
		{
			name: "user limit with whole-second wait",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 30 * time.Second},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 30s",
		},
		{
			name: "user limit with a wait over a minute",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 65 * time.Second},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 1m5s",
		},
		{
			name: "user limit with a wait under a second",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: time.Millisecond},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 1s",
		},
		{
			name: "user limit with a wait rounded up",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 1500 * time.Millisecond},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 2s",
		},
		{
			name: "cannot join",
			err:  &Error{Reason: CannotJoin, Relay: relayAddr, Name: entryName},
			want: "relay cannot join the connection at this time: " + relayText,
		},
		{
			name: "stopped after a rejected key",
			err:  &Error{Reason: Unreachable, Stopped: StoppedKeyRejected, Relay: relayAddr, Name: entryName},
			want: "relay rejected the API key: " + relayText + " is not used until its entry in the configuration file changes or the Broker restarts",
		},
		{
			name: "stopped after a supersession",
			err:  &Error{Reason: ReasonNone, Stopped: StoppedSuperseded, Relay: relayAddr, Name: entryName},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts",
		},
		{
			name: "supersession before the reason",
			err:  &Error{Reason: KeyRejected, Stopped: StoppedSuperseded, Relay: relayAddr, Name: entryName},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts",
		},
		{
			name: "reason none without a stop",
			err:  &Error{Reason: ReasonNone, Relay: relayAddr, Name: entryName},
			want: relayText,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestErrorCertificateCauseText checks that a failed certificate check shows
// the sentence the check chose and none of the text the relay's certificate
// carries, and that a failure outside the check uses the generic sentence.
func TestErrorCertificateCauseText(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		prefix    = "relay certificate could not be verified: relay home (relay.example.net:17444): "
	)
	tests := []struct {
		name      string
		cause     error
		want      string
		forbidden []string
	}{
		{
			name:  "sentence from the check",
			cause: &certificateSentenceError{sentence: "the certificate does not name this host"},
			want:  prefix + "the certificate does not name this host",
		},
		{
			name:      "cause outside the check",
			cause:     errors.New("relay-controlled text"),
			want:      prefix + "the certificate could not be verified",
			forbidden: []string{"relay-controlled text"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := (&Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName, Cause: tt.cause}).Error()
			if got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
			for _, s := range tt.forbidden {
				if strings.Contains(got, s) {
					t.Errorf("Error() = %q, contains certificate-provided text %q", got, s)
				}
			}
		})
	}
}

// TestErrorUnwrapsCause checks that the cause stays reachable through
// errors.As on the Error value.
func TestErrorUnwrapsCause(t *testing.T) {
	cause := &x509.HostnameError{Host: "relay.example", Certificate: &x509.Certificate{DNSNames: []string{"relay.example"}}}
	err := &Error{Reason: CertificateUnverified, Relay: "relay.example.net:17444", Name: "home", Cause: cause}
	var got *x509.HostnameError
	if !errors.As(err, &got) {
		t.Error("errors.As did not reach the cause")
	}
}
