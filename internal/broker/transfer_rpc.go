package broker

import (
	"context"

	"google.golang.org/grpc"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// transferStream is the two-way stream of one file transfer.
type transferStream = grpc.BidiStreamingServer[localpb.TransferUp, localpb.TransferDown]

// The reasons a refusal of a Transfer stream or a file-transfer connection
// records in the audit log.
const (
	transferReasonRefused = "refused"
	transferReasonInvalid = "invalid_argument"
)

// Transfer serves the records of one file transfer between an adapter and the
// other side of an accepted offer. It refuses a stream that does not name an
// accepted offer of the caller's own agent, held by the caller's process.
func (b *Broker) Transfer(stream transferStream) error {
	ctx := stream.Context()
	caller, ok := CallerFrom(ctx)
	if !ok {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "no caller identified on this connection"))
	}

	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil {
		b.auditLocalTransferRefused(transferReasonInvalid, "", "open", "", caller.Username, "")
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"a Transfer stream starts with one TransferOpen"))
	}
	if !canonicalUUID(open.GetOfferId()) {
		b.auditLocalTransferRefused(transferReasonInvalid, open.GetOfferId(), "offer_id", "", caller.Username, "")
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"offer id %q is not a canonical UUID", open.GetOfferId()))
	}

	agent := b.transferAgent(caller, open.GetAgentId())
	if !agent.own {
		b.auditLocalTransferRefused(transferReasonRefused, open.GetOfferId(), "", "", caller.Username, "")
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"agent %q is not registered for this account", open.GetAgentId()))
	}
	if !agent.held {
		b.auditLocalTransferRefused(transferReasonRefused, open.GetOfferId(), "", agent.address, caller.Username, agent.address)
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"agent %q is held by another adapter", open.GetAgentId()))
	}

	callerView, ok := b.lookupAgent(agent.local)
	if !ok {
		b.auditLocalTransferRefused(transferReasonRefused, open.GetOfferId(), "", agent.address, caller.Username, agent.address)
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"agent %q is no longer registered", open.GetAgentId()))
	}
	peer, result := b.transferPeerAddress(open.GetPeerAddress(), viewOf(callerView))
	switch result {
	case transferRosterUnavailable:
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			"the other agent's Broker roster is not available for %q", open.GetPeerAddress()))
	case transferAddressRefused:
		b.auditLocalTransferRefused(transferReasonRefused, open.GetOfferId(), "", agent.address, caller.Username, agent.address)
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"peer address %q does not name an agent", open.GetPeerAddress()))
	}
	entry, ok := b.offers.acceptedFor(agent.local, peer, open.GetOfferId())
	if !ok {
		b.auditLocalTransferRefused(transferReasonRefused, open.GetOfferId(), "", agent.address, caller.Username, agent.address)
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"no accepted offer %s between these agents", open.GetOfferId()))
	}
	return b.serveTransfer(ctx, stream, entry, open.GetDirectTransport(), caller)
}

// rosterAvailability is the part of the topic table that reports whether a
// peer's roster can be read.
type rosterAvailability interface {
	// RosterReady returns a channel closed once the peer's roster arrived on
	// its current link, or nil when no link is established.
	RosterReady(peer peerID) <-chan struct{}
	// HasRetainedRoster reports whether a roster kept from a link that went
	// down is still held.
	HasRetainedRoster(peer peerID) bool
}

// transferResolution is what resolving peer_address found.
type transferResolution uint8

const (
	// transferAddressResolved selected one agent.
	transferAddressResolved transferResolution = iota
	// transferRosterUnavailable failed because a matching peer's roster is not
	// available.
	transferRosterUnavailable
	// transferAddressRefused failed because to refuses the address.
	transferAddressRefused
)

// transferRosterAvailable reports whether peer's roster can be read: its
// current link's roster is ready, or no link is up and a retained roster is
// still held. A link reconnected before RosterReady is not available even when
// a retained roster remains.
func (b *Broker) transferRosterAvailable(peer peerID) bool {
	ra, ok := b.deps.Topics.(rosterAvailability)
	if !ok {
		return true
	}
	ready := ra.RosterReady(peer)
	if ready == nil {
		return ra.HasRetainedRoster(peer)
	}
	return channelClosed(ready)
}

// transferPeerAddress resolves peer_address as a send resolves its to against
// this Broker's roster, then returns the selected agent's unique address with
// its Broker's full fingerprint. A failure because a matching peer's roster is
// not available is reported apart from a refusal.
func (b *Broker) transferPeerAddress(peerAddress string, caller agentView) (string, transferResolution) {
	addr, err := parseTargetAddress(peerAddress)
	if err != nil {
		return "", transferAddressRefused
	}
	matches := b.matchBrokers(addr.Broker)
	if len(matches) == 0 || namesSeveralBrokers(matches) {
		return "", transferAddressRefused
	}
	var available []brokerMatch
	unavailable := false
	for _, m := range matches {
		if !m.Self && !b.transferRosterAvailable(m.Fingerprint) {
			unavailable = true
			continue
		}
		available = append(available, m)
	}
	if len(available) == 0 {
		return "", transferRosterUnavailable
	}
	failed := func() (string, transferResolution) {
		if unavailable {
			return "", transferRosterUnavailable
		}
		return "", transferAddressRefused
	}
	if len(available) == 1 {
		m := available[0]
		cands, refMatch := b.transferCandidates(m, caller)
		idx, perr := pickTarget(addr, cands, refMatch, "on Broker "+m.Alias)
		if perr != nil {
			return failed()
		}
		return FormatUniqueFull(cands[idx].Name, cands[idx].Ref, [32]byte(m.Fingerprint)), transferAddressResolved
	}
	var selected []selectedTarget
	for _, m := range available {
		cands, refMatch := b.transferCandidates(m, caller)
		r := selectAgents(addr, cands, refMatch)
		for _, i := range r.selected {
			selected = append(selected, selectedTarget{cand: cands[i], fp: m.Fingerprint, self: m.Self, alias: m.Alias})
		}
	}
	if len(selected) != 1 {
		return failed()
	}
	s := selected[0]
	return FormatUniqueFull(s.cand.Name, s.cand.Ref, [32]byte(s.fp)), transferAddressResolved
}

// transferCandidates builds the candidates a send would consider for one
// matching Broker, with visibility judged for caller.
func (b *Broker) transferCandidates(m brokerMatch, caller agentView) ([]candidate, func(candidate, string) bool) {
	if m.Self {
		snaps := b.allAgents()
		views := make([]agentView, len(snaps))
		for i, s := range snaps {
			views[i] = viewOf(s)
		}
		cands := localCandidates(views, func(a agentView) bool {
			_, visible := b.deps.Topics.Visible(AgentID(caller.ID), VisibleAgent{Local: AgentID(a.ID)})
			return visible
		}, uniqueAddressFunc(m.Fingerprint))
		return cands, localRefMatch
	}
	members := b.deps.Topics.RemoteMembers(m.Fingerprint)
	remote := make([]remoteMember, len(members))
	for i, member := range members {
		remote[i] = remoteMember{
			Name:        member.Name,
			Ref:         member.Ref,
			PrevName:    member.PrevName,
			Account:     member.Account,
			RefRequired: member.RefRequired,
		}
	}
	cands := remoteCandidates(remote, func(member remoteMember) bool {
		_, visible := b.deps.Topics.Visible(AgentID(caller.ID), VisibleAgent{
			Peer:   m.Fingerprint,
			Member: Member{Name: member.Name, Ref: member.Ref},
		})
		return visible
	}, uniqueAddressFunc(m.Fingerprint))
	return cands, remoteRefMatch
}

// serveTransfer hands an accepted stream to the peer path or, when both agents
// are on this Broker, to the local splice or direct handoff.
func (b *Broker) serveTransfer(ctx context.Context, stream transferStream, entry *offerEntry, directTransport bool, caller Caller) error {
	if entry.key.side == localOfferSide {
		return b.beginLocalTransferWith(ctx, stream, entry, directTransport, caller)
	}
	return b.beginPeerTransfer(ctx, stream, entry)
}

// transferAgent resolves the agent a Transfer stream names for the caller's
// process. own reports an agent of the caller's account; held reports that one
// of its registrations is the caller's process.
type transferAgent struct {
	local   AgentID
	account string
	address string
	own     bool
	held    bool
}

// transferAgent reports the agent agentID names for caller.
func (b *Broker) transferAgent(caller Caller, agentID string) transferAgent {
	out := transferAgent{account: caller.Username}
	b.mu.Lock()
	defer b.mu.Unlock()
	a, ok := b.agents[AgentID(agentID)]
	if !ok || a.caller.UID != caller.UID {
		return out
	}
	out.local = a.id
	out.address = b.uniqueAddressOf(a)
	out.own = true
	for _, r := range a.regs {
		if r.caller.UID == caller.UID && r.caller.PID == caller.PID {
			out.held = true
			break
		}
	}
	return out
}

// auditLocalTransferRefused records a file_transfer_refused for a Transfer
// stream the caller's own adapter opened. actor and target name the local agent
// when the stream named one of the caller's account.
func (b *Broker) auditLocalTransferRefused(reason, offerID, member, actor, account, target string) {
	e := config.Event{
		Event:    config.EventFileTransferRefused,
		MergeKey: reason,
		Detail:   fileRefusalDetail(reason, offerID, member),
		Actor:    actor,
		Account:  account,
	}
	if target != "" {
		e.Target = &config.TargetRef{Address: target, Account: account}
	}
	b.deps.Config.Audit(e)
}

// auditPeerTransferRefused records a file_transfer_refused for a peer's
// file-transfer connection, naming the local agent when the entry names one.
func (b *Broker) auditPeerTransferRefused(fp pairing.Fingerprint, offerID string, entry *offerEntry, reason string) {
	e := config.Event{
		Event:    config.EventFileTransferRefused,
		MergeKey: reason,
		Detail:   fileRefusalDetail(reason, offerID, ""),
		Peer:     &config.PeerRef{Fingerprint: fp},
	}
	if b.deps.Pairing != nil {
		alias, _ := b.deps.Pairing.Alias(fp)
		e.Peer.Alias = alias
	}
	if entry != nil {
		account := ""
		if snap, ok := b.lookupAgent(entry.local); ok {
			account = snap.Caller.Username
		}
		e.Target = &config.TargetRef{Address: entry.localAddress, Account: account}
	}
	b.deps.Config.Audit(e)
}
