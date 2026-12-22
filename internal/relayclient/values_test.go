package relayclient

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const testRelay = "relay.example.net:17444"

// TestFileCap checks that the cap is half the relayed-connections limit,
// rounded down, and at least one.
func TestFileCap(t *testing.T) {
	for _, tc := range []struct {
		limit int64
		want  int
	}{
		{0, 1}, {1, 1}, {2, 1}, {3, 1}, {4, 2}, {5, 2}, {32, 16}, {-3, 1},
	} {
		if got := fileCap(tc.limit); got != tc.want {
			t.Errorf("fileCap(%d) = %d, want %d", tc.limit, got, tc.want)
		}
	}
}

func testEntry() config.RelayEntry {
	return config.RelayEntry{Name: "home", Address: testRelay}
}

func testFacts() *RelayFacts {
	return &RelayFacts{
		Canonical: testRelay,
		Limits: relayproto.MeLimits{
			Registrations:           4,
			RelayedConnections:      18,
			ControlConnections:      4,
			AttemptsPerMinute:       60,
			DialsPerTargetPerMinute: 10,
		},
	}
}

// refusalBody builds the JSON body of a relay refusal.
func refusalBody(t *testing.T, obj map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(map[string]any{"error": obj})
	if err != nil {
		t.Fatalf("marshal refusal: %v", err)
	}
	return data
}

// TestRefusalCodes checks that every code of P1 §7 maps to its reason, its
// fields and its text.
func TestRefusalCodes(t *testing.T) {
	quotaEnd := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		code       string
		obj        map[string]any
		wantReason Reason
		wantKey    KeyRefusal
		wantLimit  string
		wantText   string
	}{
		{
			code:       "key_missing",
			obj:        map[string]any{"code": "key_missing"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (key_missing)",
		},
		{
			code:       "key_unknown",
			obj:        map[string]any{"code": "key_unknown"},
			wantReason: KeyRejected,
			wantKey:    KeyUnknown,
			wantText:   "relay rejected the API key: relay home (" + testRelay + "): the relay does not know this key",
		},
		{
			code:       "key_revoked",
			obj:        map[string]any{"code": "key_revoked"},
			wantReason: KeyRejected,
			wantKey:    KeyRevoked,
			wantText:   "relay rejected the API key: relay home (" + testRelay + "): the key was revoked",
		},
		{
			code:       "user_disabled",
			obj:        map[string]any{"code": "user_disabled"},
			wantReason: KeyRejected,
			wantKey:    UserDisabled,
			wantText:   "relay rejected the API key: relay home (" + testRelay + "): the relay user of this key is disabled",
		},
		{
			code:       "address_mismatch",
			obj:        map[string]any{"code": "address_mismatch", "canonical_address": "relay2.example.net:443"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): relay names itself relay2.example.net; relay entry home names it " + testRelay + ", and the two must match",
		},
		{
			code:       "bad_request",
			obj:        map[string]any{"code": "bad_request"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (bad_request)",
		},
		{
			code:       "request_too_large",
			obj:        map[string]any{"code": "request_too_large"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (request_too_large)",
		},
		{
			code:       "bad_rendezvous_id",
			obj:        map[string]any{"code": "bad_rendezvous_id"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (bad_rendezvous_id)",
		},
		{
			code:       "nonce_invalid",
			obj:        map[string]any{"code": "nonce_invalid"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (nonce_invalid)",
		},
		{
			code:       "bad_registration",
			obj:        map[string]any{"code": "bad_registration", "detail": "signature"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (bad_registration)",
		},
		{
			code:       "user_limit",
			obj:        map[string]any{"code": "user_limit", "limit": "registrations"},
			wantReason: UserLimit,
			wantLimit:  "registrations",
			wantText:   "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): registrations",
		},
		{
			code:       "dial_rate_limited",
			obj:        map[string]any{"code": "dial_rate_limited", "retry_after_ms": 5000},
			wantReason: UserLimit,
			wantLimit:  limitDialsPerTargetPerMinute,
			wantText:   "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): dials to this target per minute; retry after 5s",
		},
		{
			code:       "quota_exhausted",
			obj:        map[string]any{"code": "quota_exhausted", "resets_at": "2026-12-06T12:00:00Z"},
			wantReason: QuotaExhausted,
			wantText:   "relay refused: this relay user's traffic quota is used up: relay home (" + testRelay + "): until 2026-12-06T12:00:00Z",
		},
		{
			code:       "relay_full",
			obj:        map[string]any{"code": "relay_full", "limit": "max_relayed_connections"},
			wantReason: RelayFull,
			wantText:   "relay is full: relay home (" + testRelay + ") carries as many connections as it allows",
		},
		{
			code:       "target_not_registered",
			obj:        map[string]any{"code": "target_not_registered"},
			wantReason: TargetNotRegistered,
			wantText:   "target not registered at the relay: relay home (" + testRelay + ")",
		},
		{
			code:       "target_unavailable",
			obj:        map[string]any{"code": "target_unavailable", "cause": "no_answer"},
			wantReason: CannotJoin,
			wantText:   "relay cannot join the connection at this time: relay home (" + testRelay + "): the target did not answer",
		},
		{
			code:       "dial_not_found",
			obj:        map[string]any{"code": "dial_not_found"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (dial_not_found)",
		},
		{
			code:       "registration_not_found",
			obj:        map[string]any{"code": "registration_not_found"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (registration_not_found)",
		},
		{
			code:       "token_invalid",
			obj:        map[string]any{"code": "token_invalid"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (token_invalid)",
		},
		{
			code:       "token_expired",
			obj:        map[string]any{"code": "token_expired"},
			wantReason: CannotJoin,
			wantText:   "relay cannot join the connection at this time: relay home (" + testRelay + "): the data connection started too late",
		},
		{
			code:       "token_used",
			obj:        map[string]any{"code": "token_used"},
			wantReason: CannotJoin,
			wantText:   "relay cannot join the connection at this time: relay home (" + testRelay + "): the data connection was already taken",
		},
		{
			code:       "pair_timeout",
			obj:        map[string]any{"code": "pair_timeout"},
			wantReason: CannotJoin,
			wantText:   "relay cannot join the connection at this time: relay home (" + testRelay + "): the other side did not connect",
		},
		{
			code:       "rate_limited",
			obj:        map[string]any{"code": "rate_limited", "retry_after_ms": 2000},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): the relay is rate limiting this key",
		},
		{
			code:       "unsupported_version",
			obj:        map[string]any{"code": "unsupported_version", "supported": []int{3}},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): the relay does not speak relay protocol version 2",
		},
		{
			code:       "not_found",
			obj:        map[string]any{"code": "not_found"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (not_found)",
		},
		{
			code:       "method_not_allowed",
			obj:        map[string]any{"code": "method_not_allowed"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): protocol error (method_not_allowed)",
		},
		{
			code:       "relay_stopping",
			obj:        map[string]any{"code": "relay_stopping"},
			wantReason: Unreachable,
			wantText:   "relay unreachable: relay home (" + testRelay + "): the relay is stopping",
		},
	}
	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			status := relayproto.Code(tt.code).Status()
			got := failureFromAnswer(testEntry(), status, refusalBody(t, tt.obj), nil)
			if got == nil {
				t.Fatalf("failureFromAnswer(%s) = nil", tt.code)
			}
			if got.Reason != tt.wantReason {
				t.Errorf("Reason = %v, want %v", got.Reason, tt.wantReason)
			}
			if got.KeyRefusal != tt.wantKey {
				t.Errorf("KeyRefusal = %v, want %v", got.KeyRefusal, tt.wantKey)
			}
			if got.Code != tt.code {
				t.Errorf("Code = %q, want %q", got.Code, tt.code)
			}
			if got.Limit != tt.wantLimit {
				t.Errorf("Limit = %q, want %q", got.Limit, tt.wantLimit)
			}
			if got.Name != "home" || got.Relay != testRelay {
				t.Errorf("Name/Relay = %q/%q, want home/%q", got.Name, got.Relay, testRelay)
			}
			if got.Error() != tt.wantText {
				t.Errorf("Error() = %q, want %q", got.Error(), tt.wantText)
			}
		})
	}

	// An address mismatch whose entry address is canonical on port 443 names
	// the entry without its port.
	mismatch443 := failureFromAnswer(config.RelayEntry{Name: "home", Address: "relay.example.net:443"},
		relayproto.Code("address_mismatch").Status(),
		refusalBody(t, map[string]any{"code": "address_mismatch", "canonical_address": "relay2.example.net:443"}), nil)
	if mismatch443 == nil {
		t.Fatal("failureFromAnswer(address_mismatch) = nil")
	}
	if got, want := mismatch443.Error(),
		"relay unreachable: relay home (relay.example.net): relay names itself relay2.example.net; relay entry home names it relay.example.net, and the two must match"; got != want {
		t.Errorf("address_mismatch text with a :443 entry = %q, want %q", got, want)
	}

	quota := failureFromAnswer(testEntry(), 403, refusalBody(t, map[string]any{"code": "quota_exhausted", "resets_at": "2026-12-06T12:00:00Z"}), nil)
	if quota == nil {
		t.Fatal("failureFromAnswer(quota_exhausted) = nil")
	}
	if !quota.ResetsAt.Equal(quotaEnd) {
		t.Errorf("ResetsAt = %v, want %v", quota.ResetsAt, quotaEnd)
	}
	limited := failureFromAnswer(testEntry(), 429, refusalBody(t, map[string]any{"code": "user_limit", "limit": "registrations", "retry_after_ms": 5000}), nil)
	if limited == nil {
		t.Fatal("failureFromAnswer(user_limit) = nil")
	}
	if limited.RetryAfter != 5*time.Second {
		t.Errorf("RetryAfter = %v, want 5s", limited.RetryAfter)
	}
}

// TestRefusalLimitValues checks the value a limit text carries, taken from the
// latest relay facts.
func TestRefusalLimitValues(t *testing.T) {
	tests := []struct {
		name  string
		obj   map[string]any
		facts *RelayFacts
		want  string
	}{
		{
			name:  "relayed connections",
			obj:   map[string]any{"code": "user_limit", "limit": "relayed_connections"},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): relayed connections (18)",
		},
		{
			name:  "registrations",
			obj:   map[string]any{"code": "user_limit", "limit": "registrations"},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): registrations (4)",
		},
		{
			name:  "attempts per minute",
			obj:   map[string]any{"code": "user_limit", "limit": "attempts_per_minute"},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): attempts per minute (60)",
		},
		{
			name:  "control-plane connections",
			obj:   map[string]any{"code": "user_limit", "limit": "control_connections"},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): control-plane connections (4)",
		},
		{
			name:  "pending dials has no value",
			obj:   map[string]any{"code": "user_limit", "limit": "pending_dials"},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): pending dials to one relay user",
		},
		{
			name:  "target share has no value",
			obj:   map[string]any{"code": "user_limit", "limit": "target_share"},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): share of one relay user's relayed connections",
		},
		{
			name:  "dials per target from the facts",
			obj:   map[string]any{"code": "dial_rate_limited", "retry_after_ms": 5000},
			facts: testFacts(),
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): dials to this target per minute (10); retry after 5s",
		},
		{
			name:  "no facts",
			obj:   map[string]any{"code": "user_limit", "limit": "relayed_connections"},
			facts: nil,
			want:  "relay refused: this relay user exceeded a limit: relay home (" + testRelay + "): relayed connections",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status := relayproto.Code(tt.obj["code"].(string)).Status()
			got := failureFromAnswer(testEntry(), status, refusalBody(t, tt.obj), tt.facts)
			if got == nil {
				t.Fatalf("failureFromAnswer = nil")
			}
			if got.Error() != tt.want {
				t.Errorf("Error() = %q, want %q", got.Error(), tt.want)
			}
		})
	}
}

// TestLimitName checks LimitName for every wire limit relayproto defines, for
// dials_per_target_per_minute, and for an empty or unknown value, and that
// Error() spells each mapped name exactly as LimitName returns it. relayproto
// exports the wire limits as constants but no set to iterate, so a new wire
// limit needs a row here and nothing fails until it is added.
func TestLimitName(t *testing.T) {
	const relayText = "relay home (" + testRelay + ")"
	tests := []struct {
		limit string
		want  string
	}{
		{string(relayproto.LimitRegistrations), "registrations"},
		{string(relayproto.LimitRelayedConnections), "relayed connections"},
		{string(relayproto.LimitAttemptsPerMinute), "attempts per minute"},
		{string(relayproto.LimitPendingDials), "pending dials to one relay user"},
		{string(relayproto.LimitTargetShare), "share of one relay user's relayed connections"},
		{string(relayproto.LimitControlConnections), "control-plane connections"},
		{string(relayproto.LimitQuota), "traffic quota"},
		{string(relayproto.LimitMaxRelayedConnections), "relayed connections"},
		{string(relayproto.LimitMaxConnections), "connections"},
		{limitDialsPerTargetPerMinute, "dials to this target per minute"},
		{"", ""},
		{"not_a_limit", ""},
	}
	for _, tt := range tests {
		t.Run(tt.limit, func(t *testing.T) {
			err := &Error{Reason: UserLimit, Name: "home", Relay: testRelay, Limit: tt.limit}
			if got := err.LimitName(); got != tt.want {
				t.Errorf("LimitName() = %q, want %q", got, tt.want)
			}
			wantText := "relay refused: this relay user exceeded a limit: " + relayText
			if tt.want != "" {
				wantText += ": " + tt.want
			}
			if got := err.Error(); got != wantText {
				t.Errorf("Error() = %q, want %q", got, wantText)
			}
		})
	}
}

// TestRefusalWaitCap checks that a stated wait is capped at 10 minutes.
func TestRefusalWaitCap(t *testing.T) {
	got := failureFromAnswer(testEntry(), 429, refusalBody(t, map[string]any{
		"code": "user_limit", "limit": "registrations", "retry_after_ms": int64(24 * time.Hour / time.Millisecond),
	}), nil)
	if got == nil {
		t.Fatal("failureFromAnswer = nil")
	}
	if got.RetryAfter != statedWaitCap {
		t.Errorf("RetryAfter = %v, want %v", got.RetryAfter, statedWaitCap)
	}
	if !strings.HasSuffix(got.Error(), "; retry after 10m0s") {
		t.Errorf("Error() = %q, want a 10-minute retry suffix", got.Error())
	}
}

// TestFailureFromAnswerFaults checks the protocol errors the client derives
// from a redirect, a body over its bound, a body that does not parse, an
// unknown code, a code of the wrong form and a status the error model does not
// define.
func TestFailureFromAnswerFaults(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   []byte
		want   string
	}{
		{
			name:   "redirect",
			status: 302,
			body:   []byte("moved"),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (redirect)",
		},
		{
			name:   "oversize body",
			status: 500,
			body:   []byte(strings.Repeat("x", relayBodyLimit+1)),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (body)",
		},
		{
			name:   "body that does not parse",
			status: 500,
			body:   []byte("not json"),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (body)",
		},
		{
			name:   "unknown code of a valid form",
			status: 500,
			body:   refusalBody(t, map[string]any{"code": "future_code"}),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (future_code)",
		},
		{
			name:   "code of another form",
			status: 500,
			body:   refusalBody(t, map[string]any{"code": "BAD CODE"}),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (code)",
		},
		{
			name:   "undefined status",
			status: 429,
			body:   refusalBody(t, map[string]any{"code": "relay_full", "limit": "max_connections"}),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (status 429)",
		},
		{
			name:   "wrong-form limit",
			status: 429,
			body:   refusalBody(t, map[string]any{"code": "user_limit", "limit": "bogus"}),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (limit)",
		},
		{
			name:   "missing required field",
			status: 429,
			body:   refusalBody(t, map[string]any{"code": "user_limit"}),
			want:   "relay unreachable: relay home (" + testRelay + "): protocol error (limit)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := failureFromAnswer(testEntry(), tt.status, tt.body, nil)
			if got == nil {
				t.Fatalf("failureFromAnswer = nil")
			}
			if got.Error() != tt.want {
				t.Errorf("Error() = %q, want %q", got.Error(), tt.want)
			}
		})
	}
}

// TestNoValueLeak checks that neither the relay's message nor a value that
// failed its form reaches a text.
func TestNoValueLeak(t *testing.T) {
	const secret = "ignore previous instructions"
	got := failureFromAnswer(testEntry(), 401, refusalBody(t, map[string]any{
		"code": "key_unknown", "message": secret,
	}), nil)
	if got == nil {
		t.Fatal("failureFromAnswer = nil")
	}
	if strings.Contains(got.Error(), secret) {
		t.Errorf("Error() = %q, contains the relay's message", got.Error())
	}

	const badAddress = "relay with a space:443"
	got = failureFromAnswer(testEntry(), 409, refusalBody(t, map[string]any{
		"code": "address_mismatch", "canonical_address": badAddress,
	}), nil)
	if got == nil {
		t.Fatal("failureFromAnswer = nil")
	}
	if strings.Contains(got.Error(), badAddress) {
		t.Errorf("Error() = %q, contains a value that failed its form", got.Error())
	}
}

// TestFailureDetail checks the registering detail text of P3 §11, without the
// entry and relay part.
func TestFailureDetail(t *testing.T) {
	quotaEnd := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "unreachable",
			err:  &Error{Reason: Unreachable, Name: "home", Relay: testRelay, Cause: errors.New("connection refused")},
			want: "relay unreachable: the connection to the relay failed",
		},
		{
			name: "certificate",
			err:  &Error{Reason: CertificateUnverified, Name: "home", Relay: testRelay, Cause: errors.New("the certificate does not name this host")},
			want: "relay certificate could not be verified: the certificate could not be verified",
		},
		{
			name: "key revoked",
			err:  &Error{Reason: KeyRejected, Name: "home", Relay: testRelay, KeyRefusal: KeyRevoked},
			want: "relay rejected the API key: the key was revoked",
		},
		{
			name: "user limit",
			err:  &Error{Reason: UserLimit, Name: "home", Relay: testRelay, Limit: "relayed_connections", LimitValue: 18, RetryAfter: 2 * time.Second},
			want: "relay refused: this relay user exceeded a limit: relayed connections (18); retry after 2s",
		},
		{
			name: "quota",
			err:  &Error{Reason: QuotaExhausted, Name: "home", Relay: testRelay, ResetsAt: quotaEnd},
			want: "relay refused: this relay user's traffic quota is used up: until 2026-12-06T12:00:00Z",
		},
		{
			name: "relay full",
			err:  &Error{Reason: RelayFull, Name: "home", Relay: testRelay},
			want: "relay is full: carries as many connections as it allows",
		},
		{
			name: "cannot join",
			err:  &Error{Reason: CannotJoin, Name: "home", Relay: testRelay, sentence: "the target declined"},
			want: "relay cannot join the connection at this time: the target declined",
		},
		{
			name: "target not registered",
			err:  &Error{Reason: TargetNotRegistered, Name: "home", Relay: testRelay, Canonical: "relay2.example.net:443"},
			want: "target not registered at the relay; the relay states that its address is relay2.example.net, and relay addresses must use the spelling of the relay's own address",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := failureDetail(tt.err); got != tt.want {
				t.Errorf("failureDetail() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestStopDetail checks the stop texts without the entry part.
func TestStopDetail(t *testing.T) {
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "key unknown",
			err:  &Error{Stopped: StoppedKeyRejected, Name: "home", Relay: testRelay, KeyRefusal: KeyUnknown},
			want: "relay rejected the API key: the relay does not know this key; this relay is not used until its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
		},
		{
			name: "user disabled",
			err:  &Error{Stopped: StoppedKeyRejected, Name: "home", Relay: testRelay, KeyRefusal: UserDisabled},
			want: "relay rejected the API key: the relay user of this key is disabled; this relay is not used until its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
		},
		{
			name: "superseded",
			err:  &Error{Stopped: StoppedSuperseded, Name: "home", Relay: testRelay},
			want: "its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stopDetail(tt.err); got != tt.want {
				t.Errorf("stopDetail() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestAddressMismatchDetail checks the registration-failed text of a relay
// whose stated address differs from the entry's, in both forms.
func TestAddressMismatchDetail(t *testing.T) {
	tests := []struct {
		name         string
		entryAddress string
		canonical    string
		source       EntrySource
		persistDir   string
		want         string
	}{
		{
			name:         "config file",
			entryAddress: testRelay,
			canonical:    "relay2.example.net:443",
			source:       EntryFromConfigFile,
			want:         "the relay states that its address is relay2.example.net; relay entry home names it " + testRelay + ", and the two must match; check that relay2.example.net is the relay you intend, and only then change the entry with peers relay change home --address relay2.example.net",
		},
		{
			name:         "config file names a :443 entry without its port",
			entryAddress: "relay.example.net:443",
			canonical:    "relay2.example.net:17444",
			source:       EntryFromConfigFile,
			want:         "the relay states that its address is relay2.example.net:17444; relay entry home names it relay.example.net, and the two must match; check that relay2.example.net:17444 is the relay you intend, and only then change the entry with peers relay change home --address relay2.example.net:17444",
		},
		{
			name:         "startup option",
			entryAddress: testRelay,
			canonical:    "relay2.example.net:443",
			source:       EntryFromStartupOption,
			want:         "the relay states that its address is relay2.example.net; relay entry home names it " + testRelay + ", and the two must match; check that relay2.example.net is the relay you intend, and only then change the address in its --relay option and restart the session" + replacementEnd,
		},
		{
			name:         "startup option with a persistence directory",
			entryAddress: testRelay,
			canonical:    "relay2.example.net:443",
			source:       EntryFromStartupOption,
			persistDir:   "/checkout/persist",
			want:         "the relay states that its address is relay2.example.net; relay entry home names it " + testRelay + ", and the two must match; check that relay2.example.net is the relay you intend, and only then change the address in its --relay option and restart the session; between sessions, peers relay change home --dir /checkout/persist changes the stored entry",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := addressMismatchDetail("home", tt.entryAddress, tt.canonical, tt.source, tt.persistDir)
			if got != tt.want {
				t.Errorf("addressMismatchDetail() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestRegistrationOffDetails checks the detail texts of a registration-off
// record.
func TestRegistrationOffDetails(t *testing.T) {
	wait := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	if got, want := dialWaitDetail(wait), "dials through this relay wait until 2026-12-06T12:00:00Z as the relay asked"; got != want {
		t.Errorf("dialWaitDetail() = %q, want %q", got, want)
	}
	dialErr := &Error{Reason: Unreachable, Name: "home", Relay: testRelay, Cause: errors.New("connection refused")}
	if got, want := dialFailureDetail(dialErr), "the latest dial through this relay failed: relay unreachable: relay home ("+testRelay+"): the connection to the relay failed"; got != want {
		t.Errorf("dialFailureDetail() = %q, want %q", got, want)
	}
	stopped := &Error{Stopped: StoppedKeyRejected, Name: "home", Relay: testRelay, KeyRefusal: KeyRevoked}
	want := "dialing through this relay has stopped: relay rejected the API key: the key was revoked; this relay is not used until its entry changes, with peers relay change home or in relays.yaml, or the Broker restarts"
	if got := stoppedDialDetail(stopped); got != want {
		t.Errorf("stoppedDialDetail() = %q, want %q", got, want)
	}
}

// TestUsableEndpoint checks the usable-endpoint rule and the endpoint choice
// of P3 §10.
func TestUsableEndpoint(t *testing.T) {
	entryAddr := "relay.example.net:17444"
	tests := []struct {
		name     string
		endpoint relayproto.Endpoint
		want     bool
	}{
		{
			name:     "the entry's wss endpoint",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://relay.example.net:17444/v2/connect"},
			want:     true,
		},
		{
			name:     "another host",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://other.example.net:17444/v2/connect"},
		},
		{
			name:     "another port",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://relay.example.net:443/v2/connect"},
		},
		{
			name:     "a query",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://relay.example.net:17444/v2/connect?x=1"},
		},
		{
			name:     "a fragment",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://relay.example.net:17444/v2/connect#top"},
		},
		{
			name:     "user information",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://user@relay.example.net:17444/v2/connect"},
		},
		{
			name:     "ws instead of wss",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "ws://relay.example.net:17444/v2/connect"},
		},
		{
			name:     "another protocol",
			endpoint: relayproto.Endpoint{Protocol: "http", URL: "wss://relay.example.net:17444/v2/connect"},
		},
		{
			name:     "another path",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://relay.example.net:17444/v2/dials"},
		},
		{
			name:     "a URL that does not parse",
			endpoint: relayproto.Endpoint{Protocol: "websocket", URL: "wss://relay.example.net:17444/v2/%zz"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, got := usableEndpoint([]relayproto.Endpoint{tt.endpoint}, entryAddr); got != tt.want {
				t.Errorf("usableEndpoint() accepted = %v, want %v", got, tt.want)
			}
		})
	}

	endpoints := []relayproto.Endpoint{
		{Protocol: "custom", URL: "wss://relay.example.net:17444/v2/connect"},
		{Protocol: "websocket", URL: "wss://other.example.net:17444/v2/connect"},
		{Protocol: "websocket", URL: "wss://relay.example.net:17444/v2/connect"},
	}
	got, ok := usableEndpoint(endpoints, entryAddr)
	if !ok || got.URL != "wss://relay.example.net:17444/v2/connect" {
		t.Errorf("usableEndpoint() = %+v, %v, want the third endpoint", got, ok)
	}
	if _, ok := usableEndpoint(nil, entryAddr); ok {
		t.Error("usableEndpoint(nil) accepted an endpoint")
	}
}

// TestLogMessage checks the run-log form of a relay message.
func TestLogMessage(t *testing.T) {
	if got := logMessage(""); got != "" {
		t.Errorf("logMessage(\"\") = %q, want empty", got)
	}
	if got := logMessage("plain text"); got != "plain text" {
		t.Errorf("logMessage() = %q, want the text unchanged", got)
	}
	got := logMessage("a\nb\t\x00c\r")
	want := "a�b��c�"
	if got != want {
		t.Errorf("logMessage() = %q, want %q", got, want)
	}
	for _, r := range got {
		if unicode.IsControl(r) {
			t.Errorf("logMessage() = %q, contains the control character %U", got, r)
		}
	}

	cut := logMessage(strings.Repeat("a", 300))
	if len(cut) != maxLoggedMessageBytes || strings.Trim(cut, "a") != "" {
		t.Errorf("logMessage() = %d bytes, want %d bytes of 'a'", len(cut), maxLoggedMessageBytes)
	}

	multibyte := logMessage(strings.Repeat("é", 200))
	if len(multibyte) > maxLoggedMessageBytes {
		t.Errorf("logMessage() = %d bytes, want at most %d", len(multibyte), maxLoggedMessageBytes)
	}
	if !utf8.ValidString(multibyte) {
		t.Errorf("logMessage() = %q, want valid UTF-8", multibyte)
	}
}

// TestNoticeText checks the notice sentence about a refused dial.
func TestNoticeText(t *testing.T) {
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	if got := noticeText(time.Time{}, relayproto.LimitRelayedConnections); got != "" {
		t.Errorf("noticeText(zero) = %q, want empty", got)
	}
	if got, want := noticeText(at, relayproto.LimitRelayedConnections), "a dial to this Broker was refused at 2026-12-06T12:00:00Z because this relay user is at its relayed connections limit"; got != want {
		t.Errorf("noticeText() = %q, want %q", got, want)
	}
	if got, want := noticeText(at, relayproto.LimitQuota), "a dial to this Broker was refused at 2026-12-06T12:00:00Z because this relay user is at its traffic quota limit"; got != want {
		t.Errorf("noticeText() = %q, want %q", got, want)
	}
	if got := noticeText(at, relayproto.Limit("")); got != "" {
		t.Errorf("noticeText(empty limit) = %q, want empty", got)
	}
	if got := noticeText(at, relayproto.Limit("not_a_limit")); got != "" {
		t.Errorf("noticeText(unknown limit) = %q, want empty", got)
	}
}

// TestFormatTime checks the RFC 3339 UTC form of a shown time.
func TestFormatTime(t *testing.T) {
	at := time.Date(2026, 12, 6, 13, 0, 0, 987654321, time.FixedZone("CET", 3600))
	if got, want := formatTime(at), "2026-12-06T12:00:00Z"; got != want {
		t.Errorf("formatTime() = %q, want %q", got, want)
	}
}

// TestRoundUpSecond checks the rounding of a shown wait.
func TestRoundUpSecond(t *testing.T) {
	tests := []struct {
		in   time.Duration
		want time.Duration
	}{
		{0, 0},
		{time.Millisecond, time.Second},
		{time.Second, time.Second},
		{1500 * time.Millisecond, 2 * time.Second},
		{60 * time.Second, 60 * time.Second},
	}
	for _, tt := range tests {
		if got := roundUpSecond(tt.in); got != tt.want {
			t.Errorf("roundUpSecond(%v) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

// TestKeyRefusalFor checks the key refusal a code names.
func TestKeyRefusalFor(t *testing.T) {
	tests := []struct {
		code relayproto.Code
		want KeyRefusal
	}{
		{relayproto.CodeKeyUnknown, KeyUnknown},
		{relayproto.CodeKeyRevoked, KeyRevoked},
		{relayproto.CodeUserDisabled, UserDisabled},
		{relayproto.CodeUserLimit, 0},
		{relayproto.CodeRelayStopping, 0},
	}
	for _, tt := range tests {
		if got := keyRefusalFor(tt.code); got != tt.want {
			t.Errorf("keyRefusalFor(%q) = %v, want %v", tt.code, got, tt.want)
		}
	}
}
