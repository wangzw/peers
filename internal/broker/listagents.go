package broker

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

type listAgentEntry struct {
	entry *localpb.AgentEntry
	// broker is the fingerprint of the Broker that hosts the agent.
	broker peerID
	name   string
}

// ListAgents answers a list_agents request with the caller's own address and
// every agent visible to it through a shared topic, local and remote. A remote
// entry whose peer alias is unknown is omitted. The caller must be registered.
func (b *Broker) ListAgents(ctx context.Context, req *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
	self, err := b.agentFor(ctx, req.GetAgentId())
	if err != nil {
		return nil, toStatus(err)
	}
	selfID := self.id

	vis := b.deps.Topics.VisibleAgents(selfID)

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.nameOwnerPushPending || b.expireNameOwnersLocked(b.deps.Clock.Now()) {
		b.recomputeRefsLocked()
		b.nameOwnerPushPending = false
	}

	selfAgent, ok := b.agents[selfID]
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
			"agent %q is not registered for this account", req.GetAgentId()))
	}
	selfFP, _ := b.selfFingerprint()

	items := make([]listAgentEntry, 0, len(vis))
	for _, v := range vis {
		if v.Local != "" {
			if v.Local == selfID {
				continue
			}
			// The agent table, not the roster entry, is authoritative.
			ag, ok := b.agents[v.Local]
			if !ok {
				continue
			}
			items = append(items, listAgentEntry{
				entry: &localpb.AgentEntry{
					Address:       b.addressOf(ag),
					UniqueAddress: b.uniqueAddressOf(ag),
					SharedTopics:  append([]string(nil), v.Shared...),
					Status:        statusToProto(ag.status),
					PreviousName:  ag.prevName,
					Account:       callerAccount(ag.caller),
				},
				broker: selfFP,
				name:   ag.name,
			})
			continue
		}

		// Whether a peer's agents are listed follows this Broker's own
		// reachability record, even before the retained roster is discarded.
		if b.deps.Reachability != nil {
			if rec, ok := b.deps.Reachability.Reachability(v.Peer); ok && rec.State == ReachUnreachable {
				continue
			}
		}
		// A remote agent is listed only when its peer's self-reported alias is
		// known.
		if b.deps.Pairing == nil {
			continue
		}
		alias, ok := b.deps.Pairing.Alias(v.Peer)
		if !ok {
			continue
		}
		// The ref comes from the peer, so it is untrusted: FormatDisplay and
		// FormatUnique panic on a malformed one, so skip the entry and warn.
		if !validRef(v.Member.Ref) {
			b.log.Warn(EvRemoteMemberInvalid, "peer", fmt.Sprintf("%x", v.Peer))
			continue
		}
		// A member whose publisher requires a ref always shows one; other
		// members of the same name count only among themselves, so a
		// ref-required collider does not add a ref to the owner's address.
		plainDuplicates := 0
		for _, m := range b.deps.Topics.RemoteMembers(v.Peer) {
			if m.Name == v.Member.Name && !m.RefRequired {
				plainDuplicates++
			}
		}
		needRef := v.Member.RefRequired || plainDuplicates > 1
		items = append(items, listAgentEntry{
			entry: &localpb.AgentEntry{
				Address:       FormatDisplay(v.Member.Name, v.Member.Ref, alias, needRef),
				UniqueAddress: FormatUnique(v.Member.Name, v.Member.Ref, [32]byte(v.Peer)),
				SharedTopics:  append([]string(nil), v.Shared...),
				Status:        statusToProto(v.Member.Status),
				PreviousName:  v.Member.PrevName,
				Account:       v.Member.Account,
			},
			broker: v.Peer,
			name:   envelope.NormalizeName(v.Member.Name),
		})
	}

	// The Broker filter is a Broker reference read as an alias or a lowercase
	// fingerprint prefix; a prefix shared by several Brokers is ambiguous, while
	// an alias several peers share lists all of them.
	var allowed map[peerID]bool
	filterBroker := req.GetBroker() != ""
	if filterBroker {
		matches := b.matchBrokers(BrokerRef{Text: req.GetBroker()})
		prefixMatches := 0
		for _, m := range matches {
			if m.ByPrefix {
				prefixMatches++
			}
		}
		if prefixMatches >= 2 {
			return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
				"%q matches several Brokers: %s", req.GetBroker(), brokerLabels(matches)))
		}
		allowed = make(map[peerID]bool, len(matches))
		for _, m := range matches {
			allowed[m.Fingerprint] = true
		}
	}

	// The name filter compares normalized names; a field that normalizes to the
	// empty string is still a filter and matches no agent, whose names are never
	// empty.
	nameFilter := req.GetName() != ""
	filterName := ""
	if nameFilter {
		filterName = envelope.NormalizeName(req.GetName())
	}
	agents := make([]*localpb.AgentEntry, 0, len(items))
	for _, it := range items {
		if topic := req.GetTopic(); topic != "" && !slices.Contains(it.entry.SharedTopics, topic) {
			continue
		}
		if filterBroker && !allowed[it.broker] {
			continue
		}
		if nameFilter && it.name != filterName {
			continue
		}
		agents = append(agents, it.entry)
	}
	sort.Slice(agents, func(i, j int) bool { return agents[i].Address < agents[j].Address })

	return &localpb.ListAgentsResponse{
		SelfAddress:       b.addressOf(selfAgent),
		SelfUniqueAddress: b.uniqueAddressOf(selfAgent),
		SelfSenderField:   b.senderFieldOf(selfAgent),
		Agents:            agents,
	}, nil
}
