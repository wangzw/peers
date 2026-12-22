package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/peer"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func auditCallerContext(uid uint32, username string) context.Context {
	p := &peer.Peer{AuthInfo: &callerAuthInfo{caller: Caller{UID: uid, Username: username}}}
	return peer.NewContext(context.Background(), p)
}

// auditRegister registers an adapter agent and returns its id, display address
// and unique address; the registration stream stays open until the test ends
// because closing it unregisters the agent.
func auditRegister(t *testing.T, tb *testBroker, name string) (id, address, uniqueAddress string) {
	t.Helper()

	registered := registerAgentAs(t, tb, nil, name)
	return string(registered.id), registered.address, registered.uniqueAddress
}

// TestAuditActorEmptyAgent checks that an empty agent id gives an actor from the
// caller's identity, not the process's.
func TestAuditActorEmptyAgent(t *testing.T) {
	tb := newTestBroker(t)
	// A fixed non-root uid keeps the assertion meaningful when the test process
	// runs as root.
	const callerUID = 1234
	ctx := auditCallerContext(callerUID, "alice")

	actor, err := tb.b.auditActor(ctx, "")
	if err != nil {
		t.Fatalf("auditActor: %v", err)
	}
	want := config.Actor{UIDKnown: true, UID: callerUID, Account: "alice"}
	if actor != want {
		t.Fatalf("auditActor = %+v, want %+v", actor, want)
	}
}

// TestAuditActorRegisteredAgent checks that a registered agent id gives the
// caller's account and the agent's unique address.
func TestAuditActorRegisteredAgent(t *testing.T) {
	tb := newTestBroker(t)
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	registered := registerAgentAs(t, tb, nil, "api-worker")
	id, address, uniqueAddress := string(registered.id), registered.address, registered.uniqueAddress
	if address != "api-worker@hostA" {
		t.Fatalf("registration address = %q, want %q", address, "api-worker@hostA")
	}

	actor, err := tb.b.auditActor(ctx, id)
	if err != nil {
		t.Fatalf("auditActor: %v", err)
	}
	if !actor.UIDKnown || actor.UID != uint32(os.Geteuid()) {
		t.Fatalf("AuditActor identity = (%v, %d), want the caller uid %d", actor.UIDKnown, actor.UID, os.Geteuid())
	}
	if actor.Account != "alice" {
		t.Fatalf("AuditActor.Account = %q, want %q", actor.Account, "alice")
	}
	if actor.Agent != uniqueAddress {
		t.Fatalf("AuditActor.Agent = %q, want the registered unique address %q", actor.Agent, uniqueAddress)
	}
}

// TestAuditActorUnknownAgent checks that an unknown agent id returns
// not_registered.
func TestAuditActorUnknownAgent(t *testing.T) {
	tb := newTestBroker(t)
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	_, err := tb.b.auditActor(ctx, "nope")
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("auditActor error = %v, want *Error", err)
	}
	if e.Code != localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED {
		t.Fatalf("error code = %v, want NOT_REGISTERED", e.Code)
	}
}

// TestConnectEventSucceeded checks that a successful Connect yields a
// pairing_succeeded record with the peer's own alias.
func TestConnectEventSucceeded(t *testing.T) {
	actor := config.Actor{Account: "alice", Agent: "api-worker@hostA"}
	peer := pairing.Peer{Alias: "hostB"}

	e, ok := connectEvent(actor, "198.51.100.4:17443", peer, nil)
	if !ok {
		t.Fatal("connectEvent(success) = not auditable, want auditable")
	}
	if e.Event != config.EventPairingSucceeded {
		t.Fatalf("Event = %v, want pairing_succeeded", e.Event)
	}
	if e.Actor != actor.Agent || e.Account != actor.Account {
		t.Fatalf("actor = (%q, %q), want (%q, %q)", e.Actor, e.Account, actor.Agent, actor.Account)
	}
	if e.Peer == nil {
		t.Fatal("Peer = nil, want the peer reference")
	}
	if e.Peer.Alias != "hostB" {
		t.Fatalf("Peer.Alias = %q, want the peer's own alias %q", e.Peer.Alias, "hostB")
	}
	if e.Detail != "" {
		t.Fatalf("Detail = %q, want empty", e.Detail)
	}
}

// TestConnectEventSucceededEphemeral checks that a successful Connect with a
// peer that declared itself ephemeral carries the detail "ephemeral" and the
// same record as a persisted peer otherwise.
func TestConnectEventSucceededEphemeral(t *testing.T) {
	actor := config.Actor{Account: "alice", Agent: "api-worker@hostA"}

	tests := []struct {
		name      string
		ephemeral bool
		want      string
	}{
		{name: "declared", ephemeral: true, want: "ephemeral"},
		{name: "not declared", ephemeral: false, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peer := pairing.Peer{Alias: "hostB", Ephemeral: tt.ephemeral}
			e, ok := connectEvent(actor, "198.51.100.4:17443", peer, nil)
			if !ok {
				t.Fatal("connectEvent(success) = not auditable, want auditable")
			}
			if e.Event != config.EventPairingSucceeded {
				t.Fatalf("Event = %v, want pairing_succeeded", e.Event)
			}
			if e.Detail != tt.want {
				t.Fatalf("Detail = %q, want %q", e.Detail, tt.want)
			}
			if e.Peer == nil || e.Peer.Alias != "hostB" {
				t.Fatalf("Peer = %+v, want the peer's alias %q", e.Peer, "hostB")
			}
		})
	}
}

// TestConnectEventFailures checks that every failure after dialing yields a
// pairing_failed record with the matching reason text.
func TestConnectEventFailures(t *testing.T) {
	const address = "198.51.100.4:17443"
	actor := config.Actor{Account: "alice", Agent: "api-worker@hostA"}

	tests := []struct {
		name        string
		err         error
		wantDetail  string
		wantNoEvent bool
	}{
		{
			name:       "key invalid",
			err:        &pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: "the key does not match"},
			wantDetail: "key invalid; address " + address,
		},
		{
			name:       "verification failed",
			err:        &pairing.PairingError{Reason: pairing.ReasonVerificationFailed, Detail: "the identity proof did not verify"},
			wantDetail: "verification failed; address " + address,
		},
		{
			name:       "try later",
			err:        &pairing.PairingError{Reason: pairing.ReasonTryLater, Detail: "the other side is busy"},
			wantDetail: "try later; address " + address,
		},
		{
			name:       "handshake timeout",
			err:        &pairing.PairingError{Reason: pairing.ReasonTimeout, Detail: "the other side did not answer"},
			wantDetail: "handshake timeout; address " + address,
		},
		{
			name:       "not connected",
			err:        &pairing.PairingError{Reason: pairing.ReasonNotConnected, Detail: "the other side closed the connection"},
			wantDetail: "not connected; address " + address,
		},
		{
			name:       "key expired",
			err:        &pairing.PairingError{Reason: pairing.ReasonKeyExpired, Detail: "key expired; ask the other side to generate a new pairing key"},
			wantDetail: "key expired; address " + address,
		},
		{
			name:       "card mismatch",
			err:        &pairing.PairingError{Reason: pairing.ReasonCardMismatch, Detail: "the presented fingerprint matches no held card"},
			wantDetail: "card mismatch; address " + address,
		},
		{
			name:       "unknown reason",
			err:        &pairing.PairingError{Reason: pairing.RejectReason(250), Detail: "something else"},
			wantDetail: "rejected; address " + address,
		},
		{
			name:       "rejected without a reason",
			err:        fmt.Errorf("handshake: %w", pairing.ErrPairingRejected),
			wantDetail: "rejected; address " + address,
		},
		{
			name:       "peer unreachable",
			err:        fmt.Errorf("dial: %w", pairing.ErrPeerUnreachable),
			wantDetail: "peer unreachable; address " + address,
		},
		{
			name:       "protocol error",
			err:        pairing.ErrProtocol,
			wantDetail: "protocol error; address " + address,
		},
		{
			name: "relay unreachable",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.Unreachable, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: unreachable; address " + address,
		},
		{
			name: "relay certificate unverified",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.CertificateUnverified, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: certificate_unverified; address " + address,
		},
		{
			name: "relay key rejected",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.KeyRejected, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: key_rejected; address " + address,
		},
		{
			name: "relay target not registered",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.TargetNotRegistered, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: target_not_registered; address " + address,
		},
		{
			name: "relay user limit",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.UserLimit, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: user_limit; address " + address,
		},
		{
			name: "relay cannot join",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.CannotJoin, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: cannot_join; address " + address,
		},
		{
			name: "relay full",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.RelayFull, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: relay_full; address " + address,
		},
		{
			name: "relay quota exhausted",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.QuotaExhausted, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: quota_exhausted; address " + address,
		},
		{
			name: "relay reason none is unspecified",
			err: fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
				&relayclient.Error{Reason: relayclient.ReasonNone, Name: "lab", Relay: "relay.example:17444"}),
			wantDetail: "relay failed: unspecified; address " + address,
		},
		{
			name:       "relay wrong endpoint",
			err:        &pairing.EndpointMismatchError{Presented: fp(0x5a), Relay: "relay.example:17444"},
			wantDetail: "relay failed: wrong_endpoint; address " + address,
		},
		{
			name:        "endpoint mismatch without a relay",
			err:         &pairing.EndpointMismatchError{Presented: fp(0x5a)},
			wantNoEvent: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, ok := connectEvent(actor, address, pairing.Peer{}, tt.err)
			if tt.wantNoEvent {
				if ok {
					t.Fatalf("connectEvent(%v) = %+v, want no record", tt.err, e)
				}
				return
			}
			if !ok {
				t.Fatalf("connectEvent(%v) = not auditable, want auditable", tt.err)
			}
			if e.Event != config.EventPairingFailed {
				t.Fatalf("Event = %v, want pairing_failed", e.Event)
			}
			if e.Peer != nil {
				t.Fatalf("Peer = %+v, want nil on failure", e.Peer)
			}
			if e.Actor != actor.Agent || e.Account != actor.Account {
				t.Fatalf("actor = (%q, %q), want (%q, %q)", e.Actor, e.Account, actor.Agent, actor.Account)
			}
			if e.Detail != tt.wantDetail {
				t.Fatalf("Detail = %q, want %q", e.Detail, tt.wantDetail)
			}
		})
	}
}

// TestConnectEventArgumentErrorsNotAudited checks that argument and
// cancellation errors are not audited.
func TestConnectEventArgumentErrorsNotAudited(t *testing.T) {
	actor := config.Actor{Account: "alice"}
	tests := []error{
		pairing.ErrInvalidAddress,
		pairing.ErrStore,
		context.Canceled,
	}
	for _, err := range tests {
		if _, ok := connectEvent(actor, "198.51.100.4:17443", pairing.Peer{}, err); ok {
			t.Errorf("connectEvent(%v) = auditable, want not auditable", err)
		}
	}
}

// TestConnectEventRelayRefusedWithoutConnectionNotAudited checks that a stopped
// relay and a missing key, refused before contacting the relay, leave no record.
func TestConnectEventRelayRefusedWithoutConnectionNotAudited(t *testing.T) {
	actor := config.Actor{Account: "alice"}
	tests := []error{
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
			&relayclient.Error{Stopped: relayclient.StoppedKeyRejected, Name: "lab", Relay: "relay.example:17444"}),
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
			&relayclient.Error{Stopped: relayclient.StoppedSuperseded, Name: "lab", Relay: "relay.example:17444"}),
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
			&relayclient.Error{Reason: relayclient.NoKey, Relay: "relay.example:17444"}),
	}
	for _, err := range tests {
		if _, ok := connectEvent(actor, "198.51.100.4:17443", pairing.Peer{}, err); ok {
			t.Errorf("connectEvent(%v) = auditable, want not auditable", err)
		}
	}
}

// TestConnectEventRelayCanceled checks that a canceled chain carrying a relay
// error is recorded as the same chain without the relay error is today.
func TestConnectEventRelayCanceled(t *testing.T) {
	const address = "relay://relay.example:17444/abcdef"
	actor := config.Actor{Account: "alice"}
	relayErr := &relayclient.Error{Reason: relayclient.Unreachable, Name: "lab", Relay: "relay.example:17444"}

	withRelay, ok := connectEvent(actor, address, pairing.Peer{},
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, fmt.Errorf("%w: %w", context.Canceled, relayErr)))
	if !ok {
		t.Fatal("connectEvent(canceled + relay) = not auditable, want the canceled chain's record")
	}
	withoutRelay, ok := connectEvent(actor, address, pairing.Peer{},
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable, context.Canceled))
	if !ok {
		t.Fatal("connectEvent(canceled) = not auditable, want a record")
	}
	if withRelay.Detail != withoutRelay.Detail {
		t.Fatalf("Detail = %q, want the canceled chain's %q", withRelay.Detail, withoutRelay.Detail)
	}
	if strings.Contains(withRelay.Detail, "relay failed") {
		t.Fatalf("Detail = %q, want no relay audit", withRelay.Detail)
	}
}

// TestAuditEventsNeverCarryKey checks that neither a success nor a failure
// record carries the pairing key.
func TestAuditEventsNeverCarryKey(t *testing.T) {
	const key = "K7QF-2M9X-HT4C-PWZ3"
	actor := config.Actor{Account: "alice", Agent: "api-worker@hostA"}
	const address = "1.2.3.4:5"

	success, ok := connectEvent(actor, address, pairing.Peer{Alias: "hostB"}, nil)
	if !ok {
		t.Fatal("connectEvent(success) = not auditable, want auditable")
	}
	failure, ok := connectEvent(actor, address, pairing.Peer{},
		&pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: "key " + key + " is wrong"})
	if !ok {
		t.Fatal("connectEvent(failure) = not auditable, want auditable")
	}
	relayFailure, ok := connectEvent(actor, address, pairing.Peer{},
		fmt.Errorf("%w: %w", pairing.ErrPeerUnreachable,
			&relayclient.Error{Reason: relayclient.Unreachable, Name: "lab", Relay: "relay.example:17444", Cause: errors.New("key " + key)}))
	if !ok {
		t.Fatal("connectEvent(relay failure) = not auditable, want auditable")
	}

	for _, e := range []config.Event{success, failure, relayFailure} {
		fields := []string{e.Detail, e.Actor, e.Account}
		if e.Peer != nil {
			fields = append(fields, e.Peer.Alias)
		}
		for _, f := range fields {
			if strings.Contains(f, key) {
				t.Fatalf("audit event %v carries the pairing key in %q", e.Event, f)
			}
		}
	}
}

// TestPairingKeyCreatedEvent checks that the pairing_key_created record names
// the actor and carries only the UTC expiry.
func TestPairingKeyCreatedEvent(t *testing.T) {
	actor := config.Actor{Account: "alice", Agent: "api-worker@hostA"}
	expires := time.Date(2026, 11, 18, 10, 0, 0, 0, time.FixedZone("CST", 8*60*60))

	e := pairingKeyCreatedEvent(actor, expires)
	if e.Event != config.EventPairingKeyCreated {
		t.Fatalf("Event = %v, want pairing_key_created", e.Event)
	}
	if e.Actor != actor.Agent || e.Account != actor.Account {
		t.Fatalf("actor = (%q, %q), want (%q, %q)", e.Actor, e.Account, actor.Agent, actor.Account)
	}
	if e.Detail != "expires 2026-11-18T02:00:00Z" {
		t.Fatalf("Detail = %q, want %q", e.Detail, "expires 2026-11-18T02:00:00Z")
	}
	if !e.Time.IsZero() {
		t.Fatalf("Time = %v, want the zero time", e.Time)
	}
	if e.Peer != nil {
		t.Fatalf("Peer = %+v, want nil", e.Peer)
	}
}

// TestEphemeralRemovedEvent checks that the record of an ephemeral removal is an
// unpaired record naming the peer and the reason, with no actor or account.
func TestEphemeralRemovedEvent(t *testing.T) {
	peer := fp(2)
	e := ephemeralRemovedEvent(peer, "hostB")

	if e.Event != config.EventUnpaired {
		t.Fatalf("Event = %v, want unpaired", e.Event)
	}
	if e.Actor != "" || e.Account != "" {
		t.Fatalf("actor = (%q, %q), want both empty", e.Actor, e.Account)
	}
	if e.Peer == nil {
		t.Fatal("Peer = nil, want the removed peer's reference")
	}
	if e.Peer.Fingerprint != peer {
		t.Fatalf("Peer.Fingerprint = %v, want %v", e.Peer.Fingerprint, peer)
	}
	if e.Peer.Alias != "hostB" {
		t.Fatalf("Peer.Alias = %q, want %q", e.Peer.Alias, "hostB")
	}
	if want := "ephemeral peer removed after its link was down for longer than link.reconnect_grace"; e.Detail != want {
		t.Fatalf("Detail = %q, want %q", e.Detail, want)
	}
}

// TestFileRefusalDetail checks that a refusal's detail names the failed member
// and handles a malformed offer id as fixed text.
func TestFileRefusalDetail(t *testing.T) {
	canonical := fileRefusalDetail("invalid_argument", checkOfferID, "name")
	if !strings.Contains(canonical, "offer "+checkOfferID) || !strings.HasSuffix(canonical, "name") {
		t.Fatalf("canonical detail = %q", canonical)
	}
	malformed := fileRefusalDetail("invalid_argument", "not-a-uuid", "offer_id")
	if !strings.Contains(malformed, "malformed offer id") || strings.Contains(malformed, "not-a-uuid") {
		t.Fatalf("malformed detail = %q", malformed)
	}
}

// TestPeerAddedEvent checks that the peer_added record names the peer and the
// role word as detail, with the actor and account and no card text.
func TestPeerAddedEvent(t *testing.T) {
	actor := config.Actor{Account: "alice", Agent: "api-worker@hostA"}
	peer := fp(0x2b)
	for _, tc := range []struct {
		role pairing.Role
		want string
	}{
		{pairing.RoleDialer, "dialer"},
		{pairing.RoleAcceptor, "acceptor"},
	} {
		e := peerAddedEvent(actor, peer, "hostB", tc.role)
		if e.Event != config.EventPeerAdded {
			t.Errorf("Event = %v, want peer_added", e.Event)
		}
		if e.Actor != actor.Agent || e.Account != actor.Account {
			t.Errorf("actor = (%q, %q), want (%q, %q)", e.Actor, e.Account, actor.Agent, actor.Account)
		}
		if e.Peer == nil {
			t.Fatal("Peer = nil, want the peer reference")
		}
		if e.Peer.Fingerprint != peer || e.Peer.Alias != "hostB" {
			t.Errorf("Peer = %+v, want fingerprint %v alias hostB", e.Peer, peer)
		}
		if e.Detail != tc.want {
			t.Errorf("Detail = %q, want %q", e.Detail, tc.want)
		}
		if !e.Time.IsZero() {
			t.Errorf("Time = %v, want the zero time", e.Time)
		}
	}
}
