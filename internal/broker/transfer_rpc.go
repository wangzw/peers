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

	entry, ok := b.offers.acceptedFor(agent.local, open.GetPeerAddress(), open.GetOfferId())
	if !ok {
		b.auditLocalTransferRefused(transferReasonRefused, open.GetOfferId(), "", agent.address, caller.Username, agent.address)
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
			"no accepted offer %s between these agents", open.GetOfferId()))
	}
	return b.serveTransfer(ctx, stream, entry)
}

// serveTransfer hands an accepted stream to the peer path or, when both agents
// are on this Broker, to the local splice.
func (b *Broker) serveTransfer(ctx context.Context, stream transferStream, entry *offerEntry) error {
	if entry.key.side == localOfferSide {
		return b.beginLocalTransfer(ctx, stream, entry)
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

// beginPeerTransfer serves a stream whose other agent is on a peer.
func (b *Broker) beginPeerTransfer(context.Context, transferStream, *offerEntry) error {
	return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "peer file transfers are not available"))
}

// beginLocalTransfer splices a stream whose other agent is on this Broker.
func (b *Broker) beginLocalTransfer(context.Context, transferStream, *offerEntry) error {
	return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "local file transfers are not available"))
}
