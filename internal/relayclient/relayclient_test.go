package relayclient

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestErrorText checks each row of P3 §11's message table and its variants.
func TestErrorText(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		relayText = "relay home (relay.example.net:17444)"
	)
	quotaEnd := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "unreachable with cause",
			err:  &Error{Reason: Unreachable, Name: entryName, Relay: relayAddr, Cause: errors.New("connection refused")},
			want: "relay unreachable: " + relayText + ": the connection to the relay failed",
		},
		{
			name: "unreachable with a protocol error",
			err:  &Error{Reason: Unreachable, Name: entryName, Relay: relayAddr, Cause: &relayproto.FieldError{Field: "key_missing"}},
			want: "relay unreachable: " + relayText + ": protocol error (key_missing)",
		},
		{
			name: "unreachable without a cause",
			err:  &Error{Reason: Unreachable, Name: entryName, Relay: relayAddr},
			want: "relay unreachable: " + relayText,
		},
		{
			name: "unreachable with a fixed sentence",
			err:  &Error{Reason: Unreachable, Name: entryName, Relay: relayAddr, sentence: "the relay is stopping"},
			want: "relay unreachable: " + relayText + ": the relay is stopping",
		},
		{
			name: "certificate with a cause",
			err:  &Error{Reason: CertificateUnverified, Name: entryName, Relay: relayAddr, Cause: errors.New("the certificate does not name this host")},
			want: "relay certificate could not be verified: " + relayText + ": the certificate could not be verified",
		},
		{
			name: "certificate without a cause",
			err:  &Error{Reason: CertificateUnverified, Name: entryName, Relay: relayAddr},
			want: "relay certificate could not be verified: " + relayText,
		},
		{
			name: "key unknown",
			err:  &Error{Reason: KeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: KeyUnknown},
			want: "relay rejected the API key: " + relayText + ": the relay does not know this key",
		},
		{
			name: "key revoked",
			err:  &Error{Reason: KeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: KeyRevoked},
			want: "relay rejected the API key: " + relayText + ": the key was revoked",
		},
		{
			name: "user disabled",
			err:  &Error{Reason: KeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: UserDisabled},
			want: "relay rejected the API key: " + relayText + ": the relay user of this key is disabled",
		},
		{
			name: "no key",
			err:  &Error{Reason: NoKey, Relay: relayAddr},
			want: "no API key for the relay named in the address: " + relayAddr + " has no entry in the configuration file; add one with peers config relay add",
		},
		{
			name: "no key but another spelling",
			err:  &Error{Reason: NoKey, Name: "work", Relay: relayAddr, noKeyEntry: "203.0.113.9:17444"},
			want: "no API key for the relay named in the address: " + relayAddr + " has no entry in the configuration file; the relay of entry work (203.0.113.9:17444) states that its address is " + relayAddr + ", and the addresses must match",
		},
		{
			name: "target not registered",
			err:  &Error{Reason: TargetNotRegistered, Name: entryName, Relay: relayAddr},
			want: "target not registered at the relay: " + relayText,
		},
		{
			name: "target not registered with a learned canonical address",
			err:  &Error{Reason: TargetNotRegistered, Name: entryName, Relay: relayAddr, Canonical: "relay2.example.net:443"},
			want: "target not registered at the relay: " + relayText + "; the relay states that its address is relay2.example.net, and relay addresses must use the spelling of the relay's own address",
		},
		{
			name: "user limit without a value or wait",
			err:  &Error{Reason: UserLimit, Name: entryName, Relay: relayAddr, Limit: "relayed_connections"},
			want: "relay refused: this relay user exceeded a limit: " + relayText + ": relayed connections",
		},
		{
			name: "user limit with a value",
			err:  &Error{Reason: UserLimit, Name: entryName, Relay: relayAddr, Limit: "relayed_connections", LimitValue: 18},
			want: "relay refused: this relay user exceeded a limit: " + relayText + ": relayed connections (18)",
		},
		{
			name: "user limit with a wait rounded up",
			err:  &Error{Reason: UserLimit, Name: entryName, Relay: relayAddr, Limit: "registrations", RetryAfter: 1500 * time.Millisecond},
			want: "relay refused: this relay user exceeded a limit: " + relayText + ": registrations; retry after 2s",
		},
		{
			name: "user limit with a wait under a second",
			err:  &Error{Reason: UserLimit, Name: entryName, Relay: relayAddr, Limit: "registrations", RetryAfter: time.Millisecond},
			want: "relay refused: this relay user exceeded a limit: " + relayText + ": registrations; retry after 1s",
		},
		{
			name: "user limit share without a value",
			err:  &Error{Reason: UserLimit, Name: entryName, Relay: relayAddr, Limit: "target_share", LimitValue: 0},
			want: "relay refused: this relay user exceeded a limit: " + relayText + ": share of one relay user's relayed connections",
		},
		{
			name: "dial rate limited",
			err:  &Error{Reason: UserLimit, Name: entryName, Relay: relayAddr, Limit: "dials_per_target_per_minute", LimitValue: 10, RetryAfter: 5 * time.Second},
			want: "relay refused: this relay user exceeded a limit: " + relayText + ": dials to this target per minute (10); retry after 5s",
		},
		{
			name: "quota exhausted",
			err:  &Error{Reason: QuotaExhausted, Name: entryName, Relay: relayAddr, ResetsAt: quotaEnd},
			want: "relay refused: this relay user's traffic quota is used up: " + relayText + ": until 2026-12-06T12:00:00Z",
		},
		{
			name: "relay full",
			err:  &Error{Reason: RelayFull, Name: entryName, Relay: relayAddr},
			want: "relay is full: " + relayText + " carries as many connections as it allows",
		},
		{
			name: "cannot join",
			err:  &Error{Reason: CannotJoin, Name: entryName, Relay: relayAddr, sentence: "the target did not answer"},
			want: "relay cannot join the connection at this time: " + relayText + ": the target did not answer",
		},
		{
			name: "stopped after a key refusal",
			err:  &Error{Reason: Unreachable, Stopped: StoppedKeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: KeyUnknown},
			want: "relay rejected the API key: " + relayText + ": the relay does not know this key; this relay is not used until its entry changes, with peers config relay change home or in the configuration file, or the Broker restarts",
		},
		{
			name: "stopped after a revocation",
			err:  &Error{Reason: KeyRejected, Stopped: StoppedKeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: KeyRevoked},
			want: "relay rejected the API key: " + relayText + ": the key was revoked; this relay is not used until its entry changes, with peers config relay change home or in the configuration file, or the Broker restarts",
		},
		{
			name: "stopped after a supersession",
			err:  &Error{Reason: ReasonNone, Stopped: StoppedSuperseded, Name: entryName, Relay: relayAddr},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers config relay change home or in the configuration file, or the Broker restarts",
		},
		{
			name: "reason none without a stop",
			err:  &Error{Reason: ReasonNone, Name: entryName, Relay: relayAddr},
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

// TestErrorTextDisplayForm checks that a relay on port 443 is named without its
// port in the failure texts and a relay on another port keeps it.
func TestErrorTextDisplayForm(t *testing.T) {
	if got, want := (&Error{Reason: Unreachable, Name: "home", Relay: "relay.example.net:443", Cause: errors.New("boom")}).Error(),
		"relay unreachable: relay home (relay.example.net): the connection to the relay failed"; got != want {
		t.Errorf("443 text = %q, want %q", got, want)
	}
	if got, want := (&Error{Reason: Unreachable, Name: "home", Relay: "relay.example.net:17444", Cause: errors.New("boom")}).Error(),
		"relay unreachable: relay home (relay.example.net:17444): the connection to the relay failed"; got != want {
		t.Errorf("17444 text = %q, want %q", got, want)
	}
	if got, want := (&Error{Reason: NoKey, Name: "work", Relay: "relay.example.net:443", noKeyEntry: "relay.example.net:17444"}).Error(),
		"no API key for the relay named in the address: relay.example.net has no entry in the configuration file; the relay of entry work (relay.example.net:17444) states that its address is relay.example.net, and the addresses must match"; got != want {
		t.Errorf("no-key text = %q, want %q", got, want)
	}
	if got, want := (&Error{Reason: NoKey, Name: "work", Relay: "relay.example.net:443", noKeyEntry: "relay-two.example.net:443"}).Error(),
		"no API key for the relay named in the address: relay.example.net has no entry in the configuration file; the relay of entry work (relay-two.example.net) states that its address is relay.example.net, and the addresses must match"; got != want {
		t.Errorf("no-key text with a :443 entry = %q, want %q", got, want)
	}
	if got, want := (&Error{Reason: TargetNotRegistered, Name: "home", Relay: "relay.example.net:443", Canonical: "relay2.example.net:443"}).Error(),
		"target not registered at the relay: relay home (relay.example.net); the relay states that its address is relay2.example.net, and relay addresses must use the spelling of the relay's own address"; got != want {
		t.Errorf("target text = %q, want %q", got, want)
	}
}

// TestErrorUnwrapsCause checks that a protocol error stays reachable through
// errors.As.
func TestErrorUnwrapsCause(t *testing.T) {
	err := &Error{Reason: Unreachable, Name: "home", Relay: "relay.example.net:17444", Cause: &relayproto.FieldError{Field: "body"}}
	var field *relayproto.FieldError
	if !errors.As(err, &field) {
		t.Fatal("errors.As did not reach the field error")
	}
	if field.Field != "body" {
		t.Errorf("Field = %q, want %q", field.Field, "body")
	}
}

// TestFixedBrokerSentencesSurviveExtra checks that the Broker's own fixed
// sentences reach the error text instead of extra()'s generic fallback.
func TestFixedBrokerSentencesSurviveExtra(t *testing.T) {
	entry := config.RelayEntry{Name: "home", Address: "relay.example.test:443"}
	cases := []struct {
		name string
		err  *Error
		want string
	}{
		{"silent registration", lostRegistrationError(entry), "no event arrived on the registration stream"},
		{"stream closed", streamReadError(entry, io.EOF), "the registration stream closed"},
	}
	for _, tc := range cases {
		if !strings.Contains(tc.err.Error(), tc.want) {
			t.Errorf("%s text = %q, want %q", tc.name, tc.err.Error(), tc.want)
		}
	}
}

// fakeSettings is a Settings over a fixed set of entries and timings.
type fakeSettings struct {
	relays []config.RelayEntry
	min    time.Duration
	max    time.Duration
	grace  time.Duration
	dial   time.Duration
}

func (f *fakeSettings) Relays() []config.RelayEntry { return f.relays }

func (f *fakeSettings) ReconnectMin() time.Duration { return f.min }

func (f *fakeSettings) ReconnectMax() time.Duration { return f.max }

func (f *fakeSettings) ReconnectGrace() time.Duration {
	return f.grace
}

func (f *fakeSettings) DialTimeout() time.Duration { return f.dial }
