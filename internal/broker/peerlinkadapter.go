package broker

import (
	"context"
	"errors"
	"fmt"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
)

// peerLink is the part of *link.Link the adapter forwards to. *link.Link
// satisfies it; tests substitute a recorder.
type peerLink interface {
	PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error
	Drop(fp pairing.Fingerprint)
	Track(fp pairing.Fingerprint)
	Kick(fp pairing.Fingerprint)
	Redial(fp pairing.Fingerprint) error
	State(fp pairing.Fingerprint) link.LinkState
	Subscribe(onUp func(peer pairing.Fingerprint, salt []byte), onDown func(peer pairing.Fingerprint))
	OnFailure(f func(peer pairing.Fingerprint, r link.FailureReport))
	OpenData(ctx context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error)
}

type peerLinkAdapter struct{ l peerLink }

func (a peerLinkAdapter) PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	return a.l.PairDial(ctx, address, expect, run)
}

func (a peerLinkAdapter) Drop(fp pairing.Fingerprint) {
	a.l.Drop(fp)
}

func (a peerLinkAdapter) Track(fp pairing.Fingerprint) {
	a.l.Track(fp)
}

func (a peerLinkAdapter) Kick(fp pairing.Fingerprint) {
	a.l.Kick(fp)
}

// Redial makes link dial fp at once, whichever this side's role, and maps the
// link's errors to the broker's RedialStart.
func (a peerLinkAdapter) Redial(fp pairing.Fingerprint) RedialStart {
	err := a.l.Redial(fp)
	switch {
	case err == nil:
		return RedialStarted
	case errors.Is(err, link.ErrEstablished):
		return RedialEstablished
	case errors.Is(err, link.ErrNoCandidates):
		return RedialNoCandidates
	default:
		return RedialNoRecord
	}
}

func (a peerLinkAdapter) OpenData(ctx context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error) {
	return a.l.OpenData(ctx, peer, offerID)
}

func (a peerLinkAdapter) Status(fp pairing.Fingerprint) PeerLinkStatus {
	return peerLinkStatus(a.l.State(fp))
}

func (a peerLinkAdapter) Subscribe(onUp func(peer peerID, salt []byte), onDown func(peer peerID)) {
	a.l.Subscribe(onUp, onDown)
}

// OnFailure forwards a link failure report in the broker's own vocabulary.
func (a peerLinkAdapter) OnFailure(f func(peer peerID, r PeerFailureReport)) {
	a.l.OnFailure(func(peer pairing.Fingerprint, r link.FailureReport) {
		f(peer, PeerFailureReport{
			Failure:           mapLinkFailure(r.LastFailure),
			RelayFailure:      mapRelayFailure(r.LastRelayFailure),
			NotRegisteredOnly: r.NotRegisteredOnly,
		})
	})
}

func mapLinkPhase(ph link.Phase) LinkPhase {
	switch ph {
	case link.PhaseDialing:
		return LinkDialing
	case link.PhaseWaiting:
		return LinkWaiting
	case link.PhaseHandshaking:
		return LinkHandshaking
	case link.PhaseEstablished:
		return LinkEstablished
	case link.PhaseBackoff:
		return LinkBackoff
	case link.PhaseRejected:
		return LinkRejected
	case link.PhaseStopped:
		return LinkStopped
	default:
		return LinkNone
	}
}

func mapLinkFailure(r link.FailReason) LinkFailure {
	switch r {
	case link.FailNotAPeer:
		return FailureNotAPeer
	case link.FailRoleMismatch:
		return FailureRoleMismatch
	case link.FailVersionIncompatible:
		return FailureVersionIncompatible
	case link.FailInboundLimit:
		return FailureInboundLimit
	case link.FailUnreachable:
		return FailureUnreachable
	case link.FailConnectionLost:
		return FailureConnectionLost
	case link.FailQueueFull:
		return FailureQueueFull
	case link.FailProtocol:
		return FailureProtocol
	case link.FailBothAcceptors:
		return FailureBothAcceptors
	default:
		return FailureNone
	}
}

func mapRelayFailure(f link.RelayFailure) RelayFailure {
	kind := RelayFailureNone
	switch f.Reason {
	case link.RelayFailWrongEndpoint:
		kind = RelayFailureWrongEndpoint
	case link.RelayFailUserLimit:
		kind = RelayFailureUserLimit
	case link.RelayFailCannotJoin:
		kind = RelayFailureCannotJoin
	case link.RelayFailTargetNotRegistered:
		kind = RelayFailureTargetNotRegistered
	case link.RelayFailRelayFull:
		kind = RelayFailureRelayFull
	case link.RelayFailQuotaExhausted:
		kind = RelayFailureQuotaExhausted
	}
	if kind == RelayFailureNone {
		return RelayFailure{}
	}
	return RelayFailure{Reason: kind, Relay: f.Relay, Limit: f.Limit, LimitValue: f.LimitValue, Until: f.Until, DialWaitUntil: f.DialWaitUntil}
}

// peerLinkStatus converts a link state. The detail carries the peer's version
// only when an incompatible version failed the link and that version is known:
// reporting version 0 would name a version the peer never spoke.
func peerLinkStatus(st link.LinkState) PeerLinkStatus {
	out := PeerLinkStatus{
		Phase:        mapLinkPhase(st.Phase),
		Failure:      mapLinkFailure(st.LastFailure),
		Via:          st.Via,
		RelayFailure: mapRelayFailure(st.LastRelayFailure),
		OpenedHere:   st.OpenedHere,
		StoppedSince: st.StoppedSince,
	}
	if out.Failure == FailureVersionIncompatible && st.PeerVersion != 0 {
		out.Detail = fmt.Sprintf("peer speaks link protocol version %d", st.PeerVersion)
	}
	return out
}

var (
	_ PeerLinks         = peerLinkAdapter{}
	_ peerRedialer      = peerLinkAdapter{}
	_ cardLinks         = peerLinkAdapter{}
	_ fileDataLinks     = peerLinkAdapter{}
	_ reachabilityLink  = peerLinkAdapter{}
	_ transportTarget   = peerLinkAdapter{}
	_ LinkRunner        = (*link.Link)(nil)
	_ pairing.Transport = (*link.Link)(nil)
)
