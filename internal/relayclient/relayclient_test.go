package relayclient

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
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
			want: "no API key for the relay named in the address: " + relayAddr + " has no entry in relays.yaml; add one with peers relay add",
		},
		{
			name: "no key but another spelling",
			err:  &Error{Reason: NoKey, Name: "work", Relay: relayAddr, noKeyEntry: "203.0.113.9:17444"},
			want: "no API key for the relay named in the address: " + relayAddr + " has no entry in relays.yaml; the relay of entry work (203.0.113.9:17444) states that its address is " + relayAddr + ", and the addresses must match",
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
			want: "relay rejected the API key: " + relayText + ": the relay does not know this key; this relay is not used until its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
		},
		{
			name: "stopped after a revocation",
			err:  &Error{Reason: KeyRejected, Stopped: StoppedKeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: KeyRevoked},
			want: "relay rejected the API key: " + relayText + ": the key was revoked; this relay is not used until its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
		},
		{
			name: "stopped after a supersession",
			err:  &Error{Reason: ReasonNone, Stopped: StoppedSuperseded, Name: entryName, Relay: relayAddr},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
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
		"no API key for the relay named in the address: relay.example.net has no entry in relays.yaml; the relay of entry work (relay.example.net:17444) states that its address is relay.example.net, and the addresses must match"; got != want {
		t.Errorf("no-key text = %q, want %q", got, want)
	}
	if got, want := (&Error{Reason: NoKey, Name: "work", Relay: "relay.example.net:443", noKeyEntry: "relay-two.example.net:443"}).Error(),
		"no API key for the relay named in the address: relay.example.net has no entry in relays.yaml; the relay of entry work (relay-two.example.net) states that its address is relay.example.net, and the addresses must match"; got != want {
		t.Errorf("no-key text with a :443 entry = %q, want %q", got, want)
	}
	if got, want := (&Error{Reason: TargetNotRegistered, Name: "home", Relay: "relay.example.net:443", Canonical: "relay2.example.net:443"}).Error(),
		"target not registered at the relay: relay home (relay.example.net); the relay states that its address is relay2.example.net, and relay addresses must use the spelling of the relay's own address"; got != want {
		t.Errorf("target text = %q, want %q", got, want)
	}
}

// TestErrorTextStartupOption checks the texts for the key-refused stop, the
// superseded stop and NoKey when the entries came from a startup option.
func TestErrorTextStartupOption(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		relayText = "relay home (relay.example.net:17444)"
		replace   = "; a --relay option replaces every relay entry stored in the session's persistence directory"
	)
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "stopped after a key refusal",
			err:  &Error{Reason: KeyRejected, Stopped: StoppedKeyRejected, Name: entryName, Relay: relayAddr, KeyRefusal: KeyUnknown, source: EntryFromStartupOption},
			want: "relay rejected the API key: " + relayText + ": the relay does not know this key; this relay is not used until the session restarts with a new key in PEERS_RELAY_API_KEY_HOME or a new --relay option for it" + replace,
		},
		{
			name: "stopped after a revocation names the entry's key variable",
			err:  &Error{Reason: KeyRejected, Stopped: StoppedKeyRejected, Name: "office-relay", Relay: relayAddr, KeyRefusal: KeyRevoked, source: EntryFromStartupOption},
			want: "relay rejected the API key: relay office-relay (relay.example.net:17444): the key was revoked; this relay is not used until the session restarts with a new key in PEERS_RELAY_API_KEY_OFFICE_RELAY or a new --relay option for it" + replace,
		},
		{
			name: "stopped after a supersession",
			err:  &Error{Stopped: StoppedSuperseded, Name: entryName, Relay: relayAddr, source: EntryFromStartupOption},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when the session restarts",
		},
		{
			name: "no key",
			err:  &Error{Reason: NoKey, Relay: relayAddr, source: EntryFromStartupOption},
			want: "no API key for the relay named in the address: " + relayAddr + " has no --relay option in the session's MCP server configuration; add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session" + replace,
		},
		{
			name: "no key but another spelling",
			err:  &Error{Reason: NoKey, Name: "work", Relay: relayAddr, noKeyEntry: "203.0.113.9:17444", source: EntryFromStartupOption},
			want: "no API key for the relay named in the address: " + relayAddr + " has no --relay option in the session's MCP server configuration; the relay of entry work (203.0.113.9:17444) states that its address is " + relayAddr + ", and the addresses must match" + replace,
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

// TestErrorTextStartupOptionWithPersistDir checks the persistence-directory
// endings: an entry's remedies name peers relay change with --dir and the
// entry's persistence directory, the No entry text names peers relay add, and
// a key refusal names the variable the entry's api_key_env gives rather than
// the default variable.
func TestErrorTextStartupOptionWithPersistDir(t *testing.T) {
	const (
		relayAddr  = "relay.example.net:17444"
		persistDir = "/checkout/persist"
	)
	tests := []struct {
		name string
		err  *Error
		want string
		not  []string
	}{
		{
			name: "stopped after a key refusal names the entry's variable and the change command",
			err: &Error{Reason: KeyRejected, Stopped: StoppedKeyRejected, Name: "r", Relay: relayAddr, KeyRefusal: KeyRevoked,
				apiKeyEnv: "CI_RELAY_KEY", source: EntryFromStartupOption, persistDir: persistDir},
			want: "relay rejected the API key: relay r (relay.example.net:17444): the key was revoked; this relay is not used until the session restarts with a new key in CI_RELAY_KEY or a new --relay option for it; between sessions, peers relay change r --dir /checkout/persist changes the stored entry",
			not:  []string{"PEERS_RELAY_API_KEY_R", "a --relay option replaces every relay entry stored"},
		},
		{
			name: "no entry names the add command",
			err:  &Error{Reason: NoKey, Relay: relayAddr, source: EntryFromStartupOption, persistDir: persistDir},
			want: "no API key for the relay named in the address: " + relayAddr + " has no --relay option in the session's MCP server configuration; add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session; between sessions, peers relay add <entry name> --address <host:port> --dir /checkout/persist adds a stored entry, its key in PEERS_RELAY_API_KEY_<NAME>",
			not:  []string{"peers relay change", "a --relay option replaces every relay entry stored"},
		},
		{
			name: "no key but another spelling names the change command",
			err:  &Error{Reason: NoKey, Name: "work", Relay: relayAddr, noKeyEntry: "203.0.113.9:17444", source: EntryFromStartupOption, persistDir: persistDir},
			want: "no API key for the relay named in the address: " + relayAddr + " has no --relay option in the session's MCP server configuration; the relay of entry work (203.0.113.9:17444) states that its address is " + relayAddr + ", and the addresses must match; between sessions, peers relay change work --dir /checkout/persist changes the stored entry",
			not:  []string{"peers relay add", "a --relay option replaces every relay entry stored"},
		},
		{
			name: "supersession has no --relay ending",
			err:  &Error{Stopped: StoppedSuperseded, Name: "r", Relay: relayAddr, source: EntryFromStartupOption, persistDir: persistDir},
			want: "relay r (relay.example.net:17444) is not used: its registration was superseded by another registration under the same identity; it is used again when the session restarts",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
			for _, forbidden := range tt.not {
				if strings.Contains(tt.err.Error(), forbidden) {
					t.Errorf("Error() = %q contains %q", tt.err.Error(), forbidden)
				}
			}
		})
	}
}

// TestStartupOptionTextsNameNoConfigToolOrKey checks that no startup-option
// text names peers relay, a relays.<name> key or a configuration file,
// and that a client whose entry carries an API key puts no key value in its
// failures.
func TestStartupOptionTextsNameNoConfigToolOrKey(t *testing.T) {
	errs := []*Error{
		{Reason: KeyRejected, Stopped: StoppedKeyRejected, Name: "home", Relay: "relay.example.net:17444", KeyRefusal: KeyRevoked, source: EntryFromStartupOption},
		{Stopped: StoppedSuperseded, Name: "home", Relay: "relay.example.net:17444", source: EntryFromStartupOption},
		{Reason: NoKey, Relay: "relay.example.net:17444", source: EntryFromStartupOption},
		{Reason: NoKey, Name: "work", Relay: "relay.example.net:17444", noKeyEntry: "203.0.113.9:17444", source: EntryFromStartupOption},
	}
	for _, e := range errs {
		for _, forbidden := range []string{"peers relay", "relays.", "configuration file"} {
			if strings.Contains(e.Error(), forbidden) {
				t.Errorf("text %q contains %q", e.Error(), forbidden)
			}
		}
	}

	r := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClientWithSource(t, r, entry, relaytest.NewIdentity(t), nil, EntryFromStartupOption)
	registerOnce(t, c)
	if !r.InjectEvent(relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: relayproto.CodeKeyRevoked}) {
		t.Fatal("no open stream to inject key_invalid on")
	}
	waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
	_, derr := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
	states := c.States()
	if len(states) != 1 {
		t.Fatalf("states = %d, want 1", len(states))
	}
	for _, text := range []string{asRelayError(t, derr).Error(), states[0].Detail} {
		if strings.Contains(text, entry.APIKey) {
			t.Errorf("text %q carries the entry's API key", text)
		}
	}
}

// TestErrorBuiltOutsideClientKeepsConfigFileTexts checks that an *Error built
// outside the client, with no entry source set, keeps the configuration-file
// texts.
func TestErrorBuiltOutsideClientKeepsConfigFileTexts(t *testing.T) {
	e := &Error{Reason: NoKey, Relay: "relay.example.net:17444"}
	if got := e.source; got != EntryFromConfigFile {
		t.Errorf("source = %v, want EntryFromConfigFile for an error built outside the client", got)
	}
	const want = "no API key for the relay named in the address: relay.example.net:17444 has no entry in relays.yaml; add one with peers relay add"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// TestEntrySourceChangesNoReasonOrStop checks that the entry source changes
// neither the Reason nor the Stopped of the failure the client returns: a
// startup-option client's key-rejected stop has the configuration-file
// client's reason and stop.
func TestEntrySourceChangesNoReasonOrStop(t *testing.T) {
	keyRejectedStop := func(t *testing.T, source EntrySource) *Error {
		t.Helper()
		r := relaytest.New(t, relaytest.Options{})
		entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
		c := newTestClientWithSource(t, r, entry, relaytest.NewIdentity(t), nil, source)
		registerOnce(t, c)
		if !r.InjectEvent(relayproto.EventKeyInvalid, relayproto.KeyInvalid{Code: relayproto.CodeKeyRevoked}) {
			t.Fatal("no open stream to inject key_invalid on")
		}
		waitFor(t, 5*time.Second, "registration failed", func() bool { return stateOf(c) == RegistrationFailed })
		_, err := c.Dial(context.Background(), r.Addr(), "id", PurposeLink)
		return asRelayError(t, err)
	}
	want := keyRejectedStop(t, EntryFromConfigFile)
	got := keyRejectedStop(t, EntryFromStartupOption)
	if got.Reason != want.Reason {
		t.Errorf("Reason = %v, want the configuration-file client's %v", got.Reason, want.Reason)
	}
	if got.Stopped != want.Stopped {
		t.Errorf("Stopped = %v, want the configuration-file client's %v", got.Stopped, want.Stopped)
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
