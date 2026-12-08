package broker

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
)

// CreatePairingKey generates a one-time pairing key valid for the requested
// lifetime and returns it with the addresses to show and its expiry. An unset
// lifetime selects the default of 10 minutes; a set one that is invalid, not
// greater than zero or above 24 hours is refused with invalid_argument before
// any key is created, and the reply states the lifetime the key received. It
// never reports the key in an audit record or a log line. The optional agent_id
// only fills the audit actor, and a bad one is refused before any key is
// created. A Broker that neither listens nor holds a relay registration returns
// invalid_argument; a local-only degraded Broker returns broker_degraded, and a
// Broker without pairing returns internal.
func (b *Broker) CreatePairingKey(ctx context.Context, req *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
	if degraded := b.degradedState(); degraded != nil &&
		degraded.Level == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY {
		msg := degraded.Reason
		if degraded.Fix != "" {
			msg += "; " + degraded.Fix
		}
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED, "%s", msg))
	}

	actor, err := b.auditActor(ctx, req.GetAgentId())
	if err != nil {
		return nil, toStatus(err)
	}

	lifetime := req.GetLifetime()
	chosen := time.Duration(0)
	if lifetime != nil {
		chosen = lifetime.AsDuration()
		if err := lifetime.CheckValid(); err != nil || !localpb.ValidPairingKeyLifetime(chosen) {
			return nil, toStatus(invalidLifetimeError(chosen))
		}
	}

	if b.deps.Pairing == nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "peer management is not available in this Broker"))
	}

	key, expires, shown, err := b.deps.Pairing.CreateOneTimeKey(chosen)
	if err != nil {
		if errors.Is(err, pairing.ErrInvalidLifetime) {
			return nil, toStatus(invalidLifetimeError(chosen))
		}
		return nil, toStatus(pairingKeyError(err, b.deps.Embedded))
	}

	b.deps.Config.Audit(pairingKeyCreatedEvent(actor, expires))

	if shown == nil {
		shown = []string{}
	}
	effective := chosen
	if effective == 0 {
		effective = pairing.DefaultOneTimeKeyLifetime
	}
	return &localpb.CreatePairingKeyResponse{
		Key:            key,
		ExpiresAt:      timestamppb.New(expires),
		ShownAddresses: shown,
		Lifetime:       durationpb.New(effective),
	}, nil
}
