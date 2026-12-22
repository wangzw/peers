package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// sendToPeer delivers one message under the send's budget, following the peer's
// reachability record.
func (d *delivery) sendToPeer(ctx context.Context, r peerSend) (err error) {
	ctx, cancel := context.WithDeadline(ctx, r.Budget.Deadline)
	defer cancel()

	// Direct copy is local-only: an accept leaving this Broker never carries the
	// block, before any validation, audit, offer-table change or encoding sees it.
	if accept := r.File.GetAccept(); accept != nil && accept.GetLocalDirectCopy() != nil {
		accept.LocalDirectCopy = nil
	}

	// A file offer is admitted once the target is resolved, and an answer moves
	// its entry at the start of the hand-off. A definite failure aborts the
	// change; delivery_unknown keeps it, so a resend goes out again. A finished
	// transfer's run log line is written only once the end is final.
	var abort, finish func()
	defer func() {
		switch {
		case err == nil || isDeliveryUnknown(err):
			if finish != nil {
				finish()
			}
		default:
			if abort != nil {
				abort()
			}
		}
	}()

	role := d.deps.Peers.Role(r.Peer)
	if role == pairing.RoleUnknown {
		return notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND, "no Broker is known as %q", r.Addr.Alias)
	}

	alias, ok := d.deps.Peers.Alias(r.Peer)
	if !ok {
		// An unpaired peer has no alias to show.
		alias = ""
	}

	// Send the caller's name and ref verbatim, never the roster's canonical ref:
	// only the receiving Broker can decide whether a short ref selects the
	// owner's Agent.
	var target *remoteMember
	everSent := false

	for {
		if d.deps.Peers.Role(r.Peer) == pairing.RoleUnknown {
			return notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND, "no Broker is known as %q", r.Addr.Alias)
		}

		// Take the notification before reading the record, so a transition
		// between the two cannot be missed.
		unreachable := d.unreachableCh(r.Peer)
		reach, hasReach := d.reachability(r.Peer)
		if hasReach && reach.State == ReachUnreachable {
			d.promptRedial(r.Peer, reach, role)
			if everSent {
				return d.unknownNoReply(alias, r.Budget)
			}
			return d.unreachableError(alias, r.Peer, reach, role)
		}

		// The generations are taken before the check so an event landing between
		// the check and the wait still satisfies it.
		gen := d.waiter.generation(r.Peer)
		downGen := d.waiter.downGeneration(r.Peer)
		if !d.deps.Link.Established(r.Peer) {
			if ctx.Err() != nil {
				if everSent {
					return d.unknownNoReply(alias, r.Budget)
				}
				return d.budgetNotWritten(alias, reach, hasReach, r.Budget)
			}
			d.waiter.waitUp(ctx, r.Peer, time.Until(r.Budget.Deadline), unreachable, gen)
			continue
		}

		if d.deps.Roster != nil {
			if ready := d.deps.Roster.RosterReady(r.Peer); ready != nil && !channelClosed(ready) {
				if !d.waiter.waitRoster(ctx, r.Peer, time.Until(r.Budget.Deadline), ready, unreachable, downGen) && ctx.Err() == nil {
					continue
				}
				// The budget ended with the roster still missing: resolve
				// against what has arrived.
			}
		}

		if target == nil {
			members := d.deps.Topics.RemoteMembers(r.Peer)
			cands := remoteCandidates(members,
				func(m remoteMember) bool {
					return d.deps.Topics.VisibleRemote(r.Caller.ID, r.Peer, m.Name, m.Ref)
				},
				uniqueAddressFunc(r.Peer))
			idx, perr := pickTarget(r.Addr, cands, remoteRefMatch, "on Broker "+alias)
			if perr != nil {
				return perr
			}
			target = &remoteMember{
				Name: r.Addr.Name,
				Ref:  r.Addr.Ref,
			}
			if r.File != nil {
				matched := cands[idx]
				other := FormatUniqueFull(matched.Name, matched.Ref, [32]byte(r.Peer))
				var ferr *fileApplyError
				// A send to a peer has no local target to lose, so a definite
				// refusal restores the entry rather than cancelling the transfer.
				abort, _, finish, ferr = d.prepareFileSend(r.Caller, r.File, r.MessageID, other, offerSide(r.Peer.String()), nil, alias)
				if ferr != nil {
					return ferr.err
				}
			}
		}

		f, err := encodeDeliverRequest(deliverRequest{
			MessageID:   r.MessageID,
			SenderName:  r.Caller.Name,
			SenderRef:   r.Caller.Ref,
			TargetName:  target.Name,
			TargetRef:   target.Ref,
			Remaining:   time.Until(r.Budget.Deadline),
			Text:        r.Text,
			File:        r.File,
			SenderID:    r.Caller.ID,
			Fingerprint: d.selfFingerprintHex(),
		})
		if err != nil {
			return notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "cannot encode the delivery request: %v", err)
		}

		reply, sent, reqErr := d.request(ctx, r.Peer, f, unreachable)

		var unsupported *link.UnsupportedError
		switch {
		case errors.As(reqErr, &unsupported):
			return &Error{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: fmt.Sprintf("Not sent: Broker %s does not support message delivery", alias),
				Origin:  peerFingerprintBytes(r.Peer),
			}
		case reqErr == nil:
			detail, decodeErr := decodeDeliverResult(reply)
			if decodeErr != nil {
				// A reply that arrived and cannot be decoded.
				return unknownResult("unreadable reply from %s", alias)
			}
			if detail == nil {
				return nil
			}
			return d.peerError(r.Peer, alias, detail, r.File != nil && r.File.GetOffer() != nil)
		case sent && errors.Is(reqErr, link.ErrLinkDown):
			everSent = true
			continue
		case sent:
			if errors.Is(reqErr, context.Canceled) || errors.Is(reqErr, context.DeadlineExceeded) {
				if reach, ok := d.reachability(r.Peer); ok && reach.State == ReachUnreachable {
					d.promptRedial(r.Peer, reach, role)
				}
				return d.unknownNoReply(alias, r.Budget)
			}
			// A reply that arrived and cannot be decoded.
			return unknownResult("unreadable reply from %s", alias)
		}

		// Nothing left the transport.
		if ctx.Err() != nil {
			if everSent {
				return d.unknownNoReply(alias, r.Budget)
			}
			return d.budgetNotWritten(alias, reach, hasReach, r.Budget)
		}
		// Wait for the link before retrying, so a stale Established does not spin
		// the loop.
		gen = d.waiter.generation(r.Peer)
		d.waiter.waitUp(ctx, r.Peer, time.Until(r.Budget.Deadline), unreachable, gen)
	}
}

// request sends the delivery request and cancels it when the peer's record
// becomes unreachable, so a written request does not wait out the budget.
func (d *delivery) request(ctx context.Context, peer peerID, f link.Frame, unreachable <-chan struct{}) (link.Frame, bool, error) {
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	wake := make(chan struct{})
	go func() {
		defer close(wake)
		if unreachable == nil {
			<-reqCtx.Done()
			return
		}
		select {
		case <-unreachable:
			cancel()
		case <-reqCtx.Done():
		}
	}()
	reply, sent, err := d.deps.Link.Request(reqCtx, peer, f)
	cancel()
	<-wake
	return reply, sent, err
}

func (d *delivery) reachability(peer peerID) (Reachability, bool) {
	if d.deps.Reachability == nil {
		return Reachability{}, false
	}
	return d.deps.Reachability.Reachability(peer)
}

func (d *delivery) unreachableCh(peer peerID) <-chan struct{} {
	if d.deps.Reachability == nil {
		return nil
	}
	return d.deps.Reachability.Unreachable(peer)
}

// promptRedial asks the tracker to start a redial when this side is the dialer
// and the record is not a refusal.
func (d *delivery) promptRedial(peer peerID, reach Reachability, role pairing.Role) {
	if reach.Refused || role != pairing.RoleDialer || d.deps.Reachability == nil {
		return
	}
	d.deps.Reachability.PromptRedial(peer)
}

// deliveryLinkState is the optional link state view the delivery reads to tell
// that a dialer stopped redialing.
type deliveryLinkState interface {
	State(peer peerID) link.LinkState
}

// unreachableError is the not-sent result for a send to an unreachable peer.
func (d *delivery) unreachableError(alias string, peer peerID, reach Reachability, role pairing.Role) *Error {
	message := fmt.Sprintf("Broker %s has been unreachable since %s; latest reason: %s",
		alias, reach.Since.UTC().Format(time.RFC3339), reach.Reason)
	if role == pairing.RoleDialer && d.dialerStopped(peer) {
		message += stoppedSendSuffix(d.commandPeerName(peer, alias))
	} else if !reach.Refused {
		switch role {
		case pairing.RoleDialer:
			message += "; this Broker keeps trying to reconnect"
		case pairing.RoleAcceptor:
			message += "; this Broker is waiting for it to connect"
		}
	}
	return notSent(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "%s", message)
}

// dialerStopped reports whether peer's link record is in the stopped state.
func (d *delivery) dialerStopped(peer peerID) bool {
	states, ok := d.deps.Link.(deliveryLinkState)
	if !ok {
		return false
	}
	return states.State(peer).Phase == link.PhaseStopped
}

// commandPeerName returns the name a command text uses for peer: its alias when
// no other peer reports that alias, otherwise its 12-digit fingerprint prefix.
func (d *delivery) commandPeerName(peer peerID, alias string) string {
	lister, ok := d.deps.Peers.(interface{ Peers() []pairing.Peer })
	if !ok {
		return alias
	}
	peers := lister.Peers()
	for _, p := range peers {
		if p.Fingerprint == peer {
			return peerNameForCommand(p, peers)
		}
	}
	return alias
}

// budgetNotWritten is the not-sent result for a budget that ended before the
// delivery request was written.
func (d *delivery) budgetNotWritten(alias string, reach Reachability, hasReach bool, budget sendBudget) *Error {
	limit := budget.Deadline.Sub(budget.Start).Round(time.Millisecond)
	if hasReach && reach.State == ReachReconnecting {
		return notSent(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			"the link to Broker %s is reconnecting and was not restored within %s; retry shortly", alias, limit)
	}
	return notSent(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
		"the link to Broker %s did not carry the request within %s; retry shortly", alias, limit)
}

// unknownNoReply is the unknown result for a request that was written and never
// got a definite answer.
func (d *delivery) unknownNoReply(alias string, budget sendBudget) *Error {
	return unknownResult("no reply from %s within %s; the message may have been delivered",
		alias, time.Since(budget.Start).Round(time.Millisecond))
}

func channelClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// peerFingerprintBytes returns a copy of p so a later change to p cannot alter an error already returned.
func peerFingerprintBytes(p peerID) []byte {
	return append([]byte(nil), p[:]...)
}
