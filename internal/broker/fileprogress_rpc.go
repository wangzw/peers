package broker

import (
	"context"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// ReportFileProgress records the verified offset a direct-copy receiver has
// written for an accepted offer it holds. The caller must be the adapter that
// holds the receiving agent. While the offer is open it extends the progress
// clocks of the offer's local pair and answers empty; when the offer ended it
// answers with the status that ended a Transfer stream for that entry.
func (b *Broker) ReportFileProgress(ctx context.Context, req *localpb.ReportFileProgressRequest) (*localpb.ReportFileProgressResponse, error) {
	caller, ok := CallerFrom(ctx)
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "no caller identified on this connection"))
	}
	if !canonicalUUID(req.GetOfferId()) {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"offer id %q is not a canonical UUID", req.GetOfferId()))
	}
	id := AgentID(req.GetAgentId())
	if b.agentInTable(id) {
		agent := b.transferAgent(caller, req.GetAgentId())
		if agent.own && agent.held {
			if _, ok := b.lookupAgent(agent.local); ok {
				if err := b.offers.reportProgress(agent.local, req.GetOfferId(), req.GetVerifiedOffset(), caller, b.deps.Clock.Now()); err != nil {
					return nil, err
				}
				return &localpb.ReportFileProgressResponse{}, nil
			}
		}
		if b.agentInTable(id) {
			if !agent.own {
				return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
					"agent %q is not registered for this account", req.GetAgentId()))
			}
			if !agent.held {
				return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
					"agent %q is held by another adapter", req.GetAgentId()))
			}
			return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED,
				"agent %q is no longer registered", req.GetAgentId()))
		}
	}
	if err := b.offers.reportProgressMissing(id, req.GetOfferId(), caller, b.deps.Clock.Now()); err != nil {
		return nil, err
	}
	return &localpb.ReportFileProgressResponse{}, nil
}

// agentInTable reports whether an agent of id is currently registered.
func (b *Broker) agentInTable(id AgentID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.agents[id]
	return ok
}
