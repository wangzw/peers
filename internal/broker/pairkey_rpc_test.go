package broker

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func newKeyPairing(key string, expires time.Time, shown []string, err error) *fakePairing {
	return &fakePairing{
		keyFn: func() (string, time.Time, []string, error) {
			return key, expires, shown, err
		},
	}
}

func pairkeyCalls(p *fakePairing) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

func pairkeyLifetimes(p *fakePairing) []time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]time.Duration(nil), p.keyLifetimes...)
}

func callCreatePairingKey(t *testing.T, tb *testBroker, req *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	return tb.client.CreatePairingKey(ctx, req)
}

// TestCreatePairingKeyReturnsKeyAndShown checks that the key, the expiry and
// every shown address come back in pairing's order.
func TestCreatePairingKeyReturnsKeyAndShown(t *testing.T) {
	t0 := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
	shown := []string{"box(192.0.2.10:17443)", "box(10.0.0.5:17443)"}
	p := newKeyPairing("K7QF-2M9X-HT4C-PWZ3", t0.Add(10*time.Minute), shown, nil)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	resp, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{})
	if err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}
	if got, want := resp.GetKey(), "K7QF-2M9X-HT4C-PWZ3"; got != want {
		t.Fatalf("Key = %q, want %q", got, want)
	}
	if got, want := resp.GetExpiresAt().AsTime(), t0.Add(10*time.Minute); !got.Equal(want) {
		t.Fatalf("ExpiresAt = %v, want %v", got, want)
	}
	if got := resp.GetShownAddresses(); len(got) != len(shown) {
		t.Fatalf("ShownAddresses = %v, want %v", got, shown)
	} else {
		for i := range shown {
			if got[i] != shown[i] {
				t.Fatalf("ShownAddresses[%d] = %q, want %q (order must not change)", i, got[i], shown[i])
			}
		}
	}
}

// TestCreatePairingKeyEmptyShownStillSucceeds checks that a Broker with no
// address to show still returns a key and an expiry.
func TestCreatePairingKeyEmptyShownStillSucceeds(t *testing.T) {
	p := newKeyPairing("KEY", time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil, nil)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	resp, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{})
	if err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}
	if got := resp.GetShownAddresses(); len(got) != 0 {
		t.Fatalf("ShownAddresses = %v, want empty", got)
	}
	if resp.GetExpiresAt() == nil {
		t.Fatal("ExpiresAt is nil, want the expiry")
	}
}

// TestCreatePairingKeyNotListening checks that a Broker that neither listens
// nor holds a relay registration returns invalid_argument and writes no audit.
func TestCreatePairingKeyNotListening(t *testing.T) {
	p := newKeyPairing("", time.Time{}, nil, pairing.ErrNotListening)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	for _, want := range []string{"neither listens", "relay registration"} {
		if !strings.Contains(detail.GetMessage(), want) {
			t.Fatalf("message = %q, want it to contain %q", detail.GetMessage(), want)
		}
	}
	if strings.Contains(detail.GetMessage(), "connect_broker") {
		t.Fatalf("message = %q, want no MCP tool name", detail.GetMessage())
	}
	if evs := auditsOf(tb.cfg, config.EventPairingKeyCreated); len(evs) != 0 {
		t.Fatalf("audit events = %d, want none for a failed key creation", len(evs))
	}
}

// TestCreatePairingKeyEmbeddedNoRelay checks that an embedded Broker without a
// relay registration refuses with invalid_argument and the embedded text.
func TestCreatePairingKeyEmbeddedNoRelay(t *testing.T) {
	p := newKeyPairing("", time.Time{}, nil, pairing.ErrNotListening)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}), func(d *Deps) { d.Embedded = true })

	_, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	want := "this embedded Broker holds no relay registration, so the other Broker cannot reach it"
	if got := detail.GetMessage(); got != want {
		t.Errorf("message = %q, want %q", got, want)
	}
	if evs := auditsOf(tb.cfg, config.EventPairingKeyCreated); len(evs) != 0 {
		t.Fatalf("audit events = %d, want none for a failed key creation", len(evs))
	}
}

// TestCreatePairingKeyOnlyOneTimeKey checks that the handler asks pairing for
// exactly one one-time key.
func TestCreatePairingKeyOnlyOneTimeKey(t *testing.T) {
	p := newKeyPairing("K7QF-2M9X-HT4C-PWZ3", time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil, nil)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	resp, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{})
	if err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}
	if got, want := resp.GetKey(), "K7QF-2M9X-HT4C-PWZ3"; got != want {
		t.Fatalf("Key = %q, want %q", got, want)
	}
	calls := pairkeyCalls(p)
	if len(calls) != 1 || calls[0] != "CreateOneTimeKey" {
		t.Fatalf("pairing calls = %v, want exactly [CreateOneTimeKey]", calls)
	}
}

// TestCreatePairingKeyAudited checks that one pairing_key_created record names
// the agent as actor and does not carry the key.
func TestCreatePairingKeyAudited(t *testing.T) {
	const key = "K7QF-2M9X-HT4C-PWZ3"
	expires := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
	p := newKeyPairing(key, expires, nil, nil)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))
	id, _, uniqueAddress := auditRegister(t, tb, "api-worker")

	if _, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{AgentId: id}); err != nil {
		t.Fatalf("CreatePairingKey: %v", err)
	}

	evs := auditsOf(tb.cfg, config.EventPairingKeyCreated)
	if len(evs) != 1 {
		t.Fatalf("pairing_key_created events = %d, want 1", len(evs))
	}
	ev := evs[0]
	if ev.Actor != uniqueAddress {
		t.Fatalf("Actor = %q, want the agent unique address %q", ev.Actor, uniqueAddress)
	}
	if want := usernameFor(uint32(os.Geteuid())); ev.Account != want {
		t.Fatalf("Account = %q, want %q", ev.Account, want)
	}
	if strings.Contains(ev.Detail, key) {
		t.Fatalf("Detail = %q carries the pairing key", ev.Detail)
	}
	if want := "expires 2026-11-18T10:00:00Z"; ev.Detail != want {
		t.Fatalf("Detail = %q, want %q", ev.Detail, want)
	}
	if !ev.Time.IsZero() {
		t.Fatalf("Time = %v, want the zero time (config fills it)", ev.Time)
	}
}

// TestCreatePairingKeyBadAgentNoKey checks that an unknown agent id is refused
// before any key is created.
func TestCreatePairingKeyBadAgentNoKey(t *testing.T) {
	p := newKeyPairing("KEY", time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil, nil)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{AgentId: "nope"})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED)
	if calls := pairkeyCalls(p); len(calls) != 0 {
		t.Fatalf("pairing calls = %v, want none before the actor is resolved", calls)
	}
}

// TestCreatePairingKeyRefusesInvalidLifetimeFromPairing checks that an
// ErrInvalidLifetime from pairing becomes invalid_argument naming the received
// lifetime and the bounds.
func TestCreatePairingKeyRefusesInvalidLifetimeFromPairing(t *testing.T) {
	p := newKeyPairing("", time.Time{}, nil, pairing.ErrInvalidLifetime)
	tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

	_, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{Lifetime: durationpb.New(2 * time.Hour)})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	want := fmt.Sprintf("invalid lifetime %s: want %s", (2 * time.Hour).String(), localpb.PairingKeyLifetimeRule)
	if detail.GetMessage() != want {
		t.Errorf("message = %q, want %q", detail.GetMessage(), want)
	}
	if calls := pairkeyCalls(p); len(calls) != 1 || calls[0] != "CreateOneTimeKey" {
		t.Errorf("pairing calls = %v, want exactly [CreateOneTimeKey]", calls)
	}
}

// TestCreatePairingKeyWithoutPairing checks that a missing pairing returns
// internal instead of panicking.
func TestCreatePairingKeyWithoutPairing(t *testing.T) {
	tb := newTestBroker(t)

	_, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{})
	wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INTERNAL)
}

// TestPairingKeyLifetimeConstantsAgree checks that the Broker and pairing agree
// on the default and maximum one-time key lifetimes.
func TestPairingKeyLifetimeConstantsAgree(t *testing.T) {
	if pairing.DefaultOneTimeKeyLifetime != localpb.DefaultPairingKeyLifetime {
		t.Errorf("pairing default = %v, want localpb %v", pairing.DefaultOneTimeKeyLifetime, localpb.DefaultPairingKeyLifetime)
	}
	if pairing.MaxOneTimeKeyLifetime != localpb.MaxPairingKeyLifetime {
		t.Errorf("pairing maximum = %v, want localpb %v", pairing.MaxOneTimeKeyLifetime, localpb.MaxPairingKeyLifetime)
	}
}

// TestCreatePairingKeyLifetime checks that the request's lifetime reaches
// pairing, that the reply states the effective lifetime, and that an invalid
// one is refused before pairing is called and without an audit record.
func TestCreatePairingKeyLifetime(t *testing.T) {
	expires := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
	valid := []struct {
		name    string
		request *durationpb.Duration
		want    time.Duration
		sent    time.Duration
	}{
		{"unset", nil, pairing.DefaultOneTimeKeyLifetime, 0},
		{"2h", durationpb.New(2 * time.Hour), 2 * time.Hour, 2 * time.Hour},
		{"24h", durationpb.New(24 * time.Hour), 24 * time.Hour, 24 * time.Hour},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			p := newKeyPairing("K7QF-2M9X-HT4C-PWZ3", expires, nil, nil)
			tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

			req := &localpb.CreatePairingKeyRequest{}
			if tc.request != nil {
				req.Lifetime = tc.request
			}
			resp, err := callCreatePairingKey(t, tb, req)
			if err != nil {
				t.Fatalf("CreatePairingKey: %v", err)
			}
			if got := resp.GetLifetime().AsDuration(); got != tc.want {
				t.Errorf("reply lifetime = %v, want %v", got, tc.want)
			}
			if got := pairkeyLifetimes(p); len(got) != 1 || got[0] != tc.sent {
				t.Errorf("pairing lifetimes = %v, want [%v]", got, tc.sent)
			}
			if evs := auditsOf(tb.cfg, config.EventPairingKeyCreated); len(evs) != 1 {
				t.Errorf("pairing_key_created events = %d, want 1", len(evs))
			}
		})
	}

	invalid := &durationpb.Duration{Seconds: 0, Nanos: 1_000_000_000}
	refused := []struct {
		name    string
		request *durationpb.Duration
	}{
		{"zero", durationpb.New(0)},
		{"negative", durationpb.New(-time.Minute)},
		{"24h1s", durationpb.New(24*time.Hour + time.Second)},
		{"invalid Duration", invalid},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			p := newKeyPairing("K7QF-2M9X-HT4C-PWZ3", expires, nil, nil)
			tb := newTestBroker(t, withPeers(p, &fakePeerLinks{}))

			_, err := callCreatePairingKey(t, tb, &localpb.CreatePairingKeyRequest{Lifetime: tc.request})
			detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
			want := fmt.Sprintf("invalid lifetime %s: want %s", tc.request.AsDuration().String(), localpb.PairingKeyLifetimeRule)
			if detail.GetMessage() != want {
				t.Errorf("message = %q, want %q", detail.GetMessage(), want)
			}
			if calls := pairkeyCalls(p); len(calls) != 0 {
				t.Errorf("pairing calls = %v, want none", calls)
			}
			if evs := auditsOf(tb.cfg, config.EventPairingKeyCreated); len(evs) != 0 {
				t.Errorf("pairing_key_created events = %d, want none", len(evs))
			}
		})
	}
}

// TestCreatePairingKeyRefusedLocallyOnly checks that CreatePairingKey returns
// broker_degraded in local-only degradation but not on a normal Broker.
func TestCreatePairingKeyRefusedLocallyOnly(t *testing.T) {
	b := degradedTestBroker(t)
	state := &localpb.DegradedState{
		Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
		Step:   "listen",
		Reason: "listen address :17443 is unavailable: address already in use",
		Fix:    "peers-broker config set broker.listen <free address>",
	}
	b.setDegraded(state)

	_, err := b.CreatePairingKey(context.Background(), &localpb.CreatePairingKeyRequest{})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
		t.Errorf("code = %v, want broker_degraded", detail.GetCode())
	}
	for _, want := range []string{":17443", "broker.listen", "peers-broker config set"} {
		if !strings.Contains(detail.GetMessage(), want) {
			t.Errorf("message %q does not contain %q", detail.GetMessage(), want)
		}
	}

	b.setDegraded(nil)
	_, err = b.CreatePairingKey(context.Background(), &localpb.CreatePairingKeyRequest{})
	if err == nil {
		t.Fatal("CreatePairingKey succeeded without a pairing backend")
	}
	if detail := errorDetailOf(t, err); detail.GetCode() == localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
		t.Errorf("normal Broker answered broker_degraded: %+v", detail)
	}
}
