package broker

import (
	"context"
	"errors"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func (b *Broker) auditActor(ctx context.Context, agentID string) (config.Actor, error) {
	caller, ok := CallerFrom(ctx)
	if !ok {
		return config.Actor{}, Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "caller identity is missing")
	}
	if agentID == "" {
		return config.Actor{UIDKnown: true, UID: caller.UID, Account: caller.Username}, nil
	}
	a, err := b.agentFor(ctx, agentID)
	if err != nil {
		return config.Actor{}, err
	}
	b.mu.Lock()
	uniqueAddress := b.uniqueAddressOf(a)
	b.mu.Unlock()
	return config.Actor{UIDKnown: true, UID: caller.UID, Account: caller.Username, Agent: uniqueAddress}, nil
}

func pairingKeyCreatedEvent(actor config.Actor, expires time.Time) config.Event {
	return config.Event{
		Event:   config.EventPairingKeyCreated,
		Actor:   actor.Agent,
		Account: actor.Account,
		Detail:  "expires " + expires.UTC().Format(time.RFC3339),
	}
}

// auditDetailEphemeral is the fixed detail of a pairing whose peer declared
// itself ephemeral.
const auditDetailEphemeral = "ephemeral"

func connectEvent(actor config.Actor, address string, peer pairing.Peer, err error) (config.Event, bool) {
	if err == nil {
		detail := ""
		if peer.Ephemeral {
			detail = auditDetailEphemeral
		}
		return config.Event{
			Event:   config.EventPairingSucceeded,
			Actor:   actor.Agent,
			Account: actor.Account,
			Peer:    &config.PeerRef{Fingerprint: peer.Fingerprint, Alias: displayPeerAlias(peer)},
			Detail:  detail,
		}, true
	}

	// A stopped relay and a missing key were refused before contacting the
	// relay, so they leave no record.
	if !errors.Is(err, context.Canceled) {
		var re *relayclient.Error
		if errors.As(err, &re) {
			if re.Stopped != relayclient.NotStopped || re.Reason == relayclient.NoKey {
				return config.Event{}, false
			}
			return pairingFailedEvent(actor, address, "relay failed: "+relayReasonName(relayFailureReason(re))), true
		}
		var mismatch *pairing.EndpointMismatchError
		if errors.As(err, &mismatch) && mismatch.Relay != "" {
			return pairingFailedEvent(actor, address,
				"relay failed: "+relayReasonName(localpb.RelayFailureReason_RELAY_FAILURE_REASON_WRONG_ENDPOINT)), true
		}
	}

	// A *PairingError unwraps to ErrPairingRejected, so check it first to keep
	// its Reason; that Reason is the accept-side vocabulary.
	var pe *pairing.PairingError
	if errors.As(err, &pe) {
		return pairingFailedEvent(actor, address, pairReasonText(pe.Reason)), true
	}
	switch {
	case errors.Is(err, pairing.ErrPairingRejected):
		return pairingFailedEvent(actor, address, "rejected"), true
	case errors.Is(err, pairing.ErrProtocol):
		return pairingFailedEvent(actor, address, "protocol error"), true
	case errors.Is(err, pairing.ErrPeerUnreachable):
		return pairingFailedEvent(actor, address, "peer unreachable"), true
	default:
		return config.Event{}, false
	}
}

func pairReasonText(reason pairing.RejectReason) string {
	switch reason {
	case pairing.ReasonKeyInvalid:
		return "key invalid"
	case pairing.ReasonVerificationFailed:
		return "verification failed"
	case pairing.ReasonTryLater:
		return "try later"
	case pairing.ReasonTimeout:
		return "handshake timeout"
	case pairing.ReasonNotConnected:
		return "not connected"
	case pairing.ReasonKeyExpired:
		return "key expired"
	case pairing.ReasonVersionIncompatible:
		return "version incompatible"
	case pairing.ReasonCardMismatch:
		return "card mismatch"
	default:
		return "rejected"
	}
}

func pairingFailedEvent(actor config.Actor, address, reason string) config.Event {
	return config.Event{
		Event:   config.EventPairingFailed,
		Actor:   actor.Agent,
		Account: actor.Account,
		Detail:  reason + "; address " + address,
	}
}

func unpairedEvent(actor config.Actor, fp pairing.Fingerprint, alias string) config.Event {
	return config.Event{
		Event:   config.EventUnpaired,
		Actor:   actor.Agent,
		Account: actor.Account,
		Peer:    &config.PeerRef{Fingerprint: fp, Alias: alias},
	}
}

// peerAddedEvent is the audit record of a peer added from its card: the peer's
// fingerprint and alias, the actor and account, and the role word as detail. It
// never carries the card text.
func peerAddedEvent(actor config.Actor, fp pairing.Fingerprint, alias string, role pairing.Role) config.Event {
	return config.Event{
		Event:   config.EventPeerAdded,
		Actor:   actor.Agent,
		Account: actor.Account,
		Peer:    &config.PeerRef{Fingerprint: fp, Alias: alias},
		Detail:  role.String(),
	}
}

// ephemeralRemovalDetail is the detail of the unpaired record written when an
// ephemeral peer's link stayed down for the whole reconnect grace.
const ephemeralRemovalDetail = "ephemeral peer removed after its link was down for longer than link.reconnect_grace"

// ephemeralRemovedEvent is the audit record of an ephemeral peer removed after
// its link stayed down for the whole reconnect grace. It carries no actor: no
// caller caused the removal.
func ephemeralRemovedEvent(fp pairing.Fingerprint, alias string) config.Event {
	return config.Event{
		Event:  config.EventUnpaired,
		Peer:   &config.PeerRef{Fingerprint: fp, Alias: alias},
		Detail: ephemeralRemovalDetail,
	}
}

// fileRefusalDetail builds a file_transfer_refused record's detail: the reason,
// the offer id or the fixed text for a malformed one, and the failed member in
// fixed text. It never holds a value from the message.
func fileRefusalDetail(reason, offerID, member string) string {
	detail := reason
	if canonicalUUID(offerID) {
		detail += "; offer " + offerID
	} else {
		detail += "; malformed offer id"
	}
	if member != "" {
		detail += "; " + member
	}
	return detail
}
