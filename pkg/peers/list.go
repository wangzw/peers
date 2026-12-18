package peers

import (
	"context"
	"fmt"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// AgentFilter narrows a listing. An empty field places no condition on it.
type AgentFilter struct {
	Topic  string
	Broker string
	Name   string
}

// AgentList is the answer to ListAgents.
type AgentList struct {
	Self       string
	SelfUnique string
	// SelfSender is the agent's own sender field from the Broker, empty when
	// the Broker does not report it.
	SelfSender string
	Agents     []AgentInfo
}

// AgentInfo is one listed agent.
type AgentInfo struct {
	Address       string
	UniqueAddress string
	PreviousName  string
	Account       string
	SharedTopics  []string
	Status        Status
}

// PublicTopic mirrors one entry of localpb.PublicTopic.
type PublicTopic struct {
	Name                 string
	Description          string
	PublisherFingerprint string
	PublisherAlias       string
	Declarers            uint32
}

// TopicList is the answer to ListTopics.
type TopicList struct {
	Joined []string
	Public []PublicTopic
}

// ListAgents lists the agents visible to this one, narrowed by f. It adds no
// timeout of its own. While the agent is not registered it returns an error
// matching ErrNotRegistered, and a context that has already ended returns the
// context's error without calling the Broker.
func (a *Agent) ListAgents(ctx context.Context, f AgentFilter) (AgentList, error) {
	agentID, local, ok := a.registered()
	if !ok {
		return AgentList{}, notRegisteredSDKError()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return AgentList{}, fmt.Errorf("the listing was not made: %w", ctxErr)
	}
	resp, err := local.ListAgents(ctx, &localpb.ListAgentsRequest{
		AgentId: agentID,
		Topic:   f.Topic,
		Broker:  f.Broker,
		Name:    f.Name,
	})
	if err != nil {
		return AgentList{}, mapBrokerError(err)
	}
	out := AgentList{
		Self:       resp.GetSelfAddress(),
		SelfUnique: resp.GetSelfUniqueAddress(),
		SelfSender: resp.GetSelfSenderField(),
	}
	for _, entry := range resp.GetAgents() {
		status := entry.GetStatus()
		out.Agents = append(out.Agents, AgentInfo{
			Address:       entry.GetAddress(),
			UniqueAddress: entry.GetUniqueAddress(),
			PreviousName:  entry.GetPreviousName(),
			Account:       entry.GetAccount(),
			SharedTopics:  entry.GetSharedTopics(),
			Status:        statusFromProto(&status),
		})
	}
	return out, nil
}

// ListTopics lists the topics this agent is in and the public topics it can
// see. It adds no timeout of its own. While the agent is not registered it
// returns an error matching ErrNotRegistered, and a context that has already
// ended returns the context's error without calling the Broker.
func (a *Agent) ListTopics(ctx context.Context) (TopicList, error) {
	agentID, local, ok := a.registered()
	if !ok {
		return TopicList{}, notRegisteredSDKError()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return TopicList{}, fmt.Errorf("the listing was not made: %w", ctxErr)
	}
	resp, err := local.ListTopics(ctx, &localpb.ListTopicsRequest{AgentId: agentID})
	if err != nil {
		return TopicList{}, mapBrokerError(err)
	}
	out := TopicList{Joined: resp.GetJoinedTopics()}
	for _, topic := range resp.GetPublicTopics() {
		out.Public = append(out.Public, PublicTopic{
			Name:                 topic.GetName(),
			Description:          topic.GetDescription(),
			PublisherFingerprint: topic.GetPublisherFingerprint(),
			PublisherAlias:       topic.GetPublisherAlias(),
			Declarers:            topic.GetDeclarers(),
		})
	}
	return out, nil
}
