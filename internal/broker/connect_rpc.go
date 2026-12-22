package broker

import (
	"context"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Runtime log event names for the peer management calls.
const (
	EvPeerPaired           = "peer_paired"
	EvPairingFailed        = "pairing_failed"
	EvPeerRedial           = "peer_redial"
	EvPeerUnpaired         = "peer_unpaired"
	EvPeerEphemeralRemoved = "peer_ephemeral_removed"
)

const (
	// connectLinkWaitLimit is how long Connect waits for the link after the
	// pairing returned, timed with Deps.Clock.
	connectLinkWaitLimit = 15 * time.Second
	// connectLinkDeadlineMargin is how far before the call's own deadline the
	// wait ends, so the reply reaches the caller inside it.
	connectLinkDeadlineMargin = 5 * time.Second
	// connectLinkPollInterval is how often the wait re-reads the peer's link
	// state.
	connectLinkPollInterval = 200 * time.Millisecond
)

// noLinkRecordDetail is the status detail Connect reports when the peer has no
// link record.
const noLinkRecordDetail = "the link was removed before it was established; pair again to reconnect"

// connectLinkOutcome classifies st as the Connect reply reports it: established;
// failed when no retry without user action can bring the link up; or not
// established while this Broker is still trying.
func connectLinkOutcome(st PeerLinkStatus) localpb.ConnectLinkOutcome {
	switch {
	case st.Phase == LinkEstablished:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED
	case st.Phase == LinkRejected || st.Phase == LinkStopped || st.Phase == LinkNone:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED
	case st.Failure == FailureRoleMismatch || st.Failure == FailureBothAcceptors || st.Failure == FailureVersionIncompatible:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED
	default:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED
	}
}

// redialLinkOutcome classifies st as the Redial reply reports it. It differs
// from connectLinkOutcome in treating an acceptor refused as not a peer as
// failed, because the refusal ends the acceptor's rounds, and in counting role
// mismatch and version incompatible as failed only outside a round of this
// call, while the link is neither dialing nor handshaking, so a failure left
// from before the call is not read as its result.
func redialLinkOutcome(st PeerLinkStatus) localpb.ConnectLinkOutcome {
	switch {
	case st.Phase == LinkEstablished:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED
	case st.Phase == LinkRejected || st.Phase == LinkStopped:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED
	case st.Phase != LinkDialing && st.Phase != LinkHandshaking &&
		(st.Failure == FailureRoleMismatch || st.Failure == FailureBothAcceptors || st.Failure == FailureVersionIncompatible):
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED
	case st.Phase == LinkWaiting && st.Failure == FailureNotAPeer:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED
	default:
		return localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED
	}
}

// waitForLink waits until classify reports the link established or failed, the
// limit passes, or the call's own deadline comes within its margin, and returns
// the last status it read. It holds no lock.
func (b *Broker) waitForLink(ctx context.Context, fp pairing.Fingerprint, classify func(PeerLinkStatus) localpb.ConnectLinkOutcome) PeerLinkStatus {
	st := b.deps.PeerLinks.Status(fp)
	if classify(st) != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
		return st
	}

	waitCtx, cancel := ctx, context.CancelFunc(func() {})
	if deadline, ok := ctx.Deadline(); ok {
		if time.Until(deadline) < connectLinkDeadlineMargin {
			return st
		}
		waitCtx, cancel = context.WithDeadline(ctx, deadline.Add(-connectLinkDeadlineMargin))
	}
	defer cancel()

	limit := make(chan struct{})
	limitTimer := b.deps.Clock.AfterFunc(connectLinkWaitLimit, func() { close(limit) })
	defer limitTimer.Stop()

	for {
		poll := make(chan struct{})
		pollTimer := b.deps.Clock.AfterFunc(connectLinkPollInterval, func() { close(poll) })
		select {
		case <-waitCtx.Done():
			pollTimer.Stop()
			return b.deps.PeerLinks.Status(fp)
		case <-limit:
			pollTimer.Stop()
			return b.deps.PeerLinks.Status(fp)
		case <-poll:
			st = b.deps.PeerLinks.Status(fp)
			if classify(st) != localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED {
				return st
			}
		}
	}
}

// waitForConnectLink waits after the pairing returned until the link is
// established or has failed, the limit passes, or the call's own deadline comes
// within its margin, and returns the last status it read. It holds no lock.
func (b *Broker) waitForConnectLink(ctx context.Context, fp pairing.Fingerprint) PeerLinkStatus {
	return b.waitForLink(ctx, fp, connectLinkOutcome)
}

// connectLinkReport builds the link path, relay address and status detail of a
// Connect or Redial reply from the peer's last status. The status detail comes
// from the function ListBrokers uses.
func (b *Broker) connectLinkReport(peer pairing.Peer, st PeerLinkStatus, outcome localpb.ConnectLinkOutcome) (localpb.LinkPath, string, string) {
	fp := peer.Fingerprint
	var linkPath localpb.LinkPath
	var relayAddress string
	if outcome == localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED {
		if st.Via == "" {
			linkPath = localpb.LinkPath_LINK_PATH_DIRECT
		} else {
			linkPath = localpb.LinkPath_LINK_PATH_RELAYED
			relayAddress = st.Via
		}
	}
	statusDetail := noLinkRecordDetail
	if st.Phase != LinkNone {
		st.RelayFailure = relayFailureWithFacts(st.RelayFailure, b.deps.Relays)
		var rec Reachability
		var reachOK bool
		if b.deps.Reachability != nil {
			rec, reachOK = b.deps.Reachability.Reachability(fp)
		}
		peers := b.deps.Pairing.Peers()
		named := peer
		for _, p := range peers {
			if p.Fingerprint == fp {
				named = p
				break
			}
		}
		stopped := stoppedDetail{
			broker:    peerNameForCommand(named, peers),
			redialFor: configSettings{cfg: b.deps.Config, log: b.deps.Logger}.RedialFor(),
		}
		statusDetail = peerStatusDetailWithReachability(st, b.peerAddressListRefused(fp), rec, reachOK, b.deps.Clock.Now(), stopped)
	}
	return linkPath, relayAddress, statusDetail
}

// peerAddressListRefused reports whether the peer's latest advertised address
// list was refused, as the peer's current record holds it.
func (b *Broker) peerAddressListRefused(fp pairing.Fingerprint) bool {
	for _, p := range b.deps.Pairing.Peers() {
		if p.Fingerprint == fp {
			return p.AddressListRefused
		}
	}
	return false
}

// Connect pairs with the Broker at req.Address using a one-time pairing key,
// then waits for the link to the new peer and reports whether it is established,
// failed or not established yet, together with its path and a status detail. The
// response also carries the peer's own alias, fingerprint and the host name from
// the address. A failure returns the local interface error and, once dialing has
// started, writes one audit record.
func (b *Broker) Connect(ctx context.Context, req *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
	actor, err := b.auditActor(ctx, req.GetAgentId())
	if err != nil {
		return nil, toStatus(err)
	}
	if b.deps.Pairing == nil || b.deps.PeerLinks == nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"peer management is not available in this Broker"))
	}

	address := req.GetAddress()
	peer, shownHost, err := b.deps.Pairing.Connect(ctx, address, req.GetKey())
	if ev, ok := connectEvent(actor, address, peer, err); ok {
		b.deps.Config.Audit(ev)
	}
	if err != nil {
		e := connectError(address, err)
		code := "canceled"
		if e != nil {
			code = errorCodeName(e.Code)
		}
		b.log.Warn(EvPairingFailed, "code", code, "address", address)
		if e != nil {
			return nil, toStatus(e)
		}
		return nil, toStatus(err)
	}

	if b.deps.Reachability != nil {
		b.deps.Reachability.PairingCommitted(peer)
	}
	// Kick forces an immediate redial if the handshake connection dropped; it
	// does nothing on an established link or on the acceptor.
	b.deps.PeerLinks.Kick(peer.Fingerprint)

	alias := displayPeerAlias(peer)
	b.log.Info(EvPeerPaired, "fingerprint", peer.Fingerprint.String(), "alias", alias, "role", "dialer")

	st := b.waitForConnectLink(ctx, peer.Fingerprint)
	outcome := connectLinkOutcome(st)
	linkPath, relayAddress, statusDetail := b.connectLinkReport(peer, st, outcome)

	return &localpb.ConnectResponse{
		Alias:        alias,
		Fingerprint:  append([]byte(nil), peer.Fingerprint[:]...),
		ShownHost:    shownHost,
		LinkOutcome:  outcome,
		LinkPath:     linkPath,
		RelayAddress: relayAddress,
		StatusDetail: statusDetail,
	}, nil
}
