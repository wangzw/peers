package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// topicRPCTimeout bounds every Broker call a topic tool call makes, including
// the calls a nameless call makes for its default topics, which share one
// deadline.
const topicRPCTimeout = 10 * time.Second

func topicPartialError(tool, handledVerb, failedVerb, failed string, handled []string, err error) error {
	phrase := openingPhrase(tool, callGeneric) + ": "
	parts := make([]string, 0, 2)
	if len(handled) > 0 {
		names := make([]string, len(handled))
		for i, name := range handled {
			names[i] = fmt.Sprintf("%q", name)
		}
		parts = append(parts, handledVerb+" "+strings.Join(names, ", "))
	}
	parts = append(parts, failedVerb+" "+fmt.Sprintf("%q", failed)+" failed")
	return errors.New(phrase + strings.Join(parts, "; ") + ": " + strings.TrimPrefix(err.Error(), phrase))
}

func (h *handlers) ListTopics(ctx context.Context, _ NoArgs) (ListTopicsOut, error) {
	st, err := h.preflight(ctx, "list_topics", callGeneric, true)
	if err != nil {
		return ListTopicsOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, topicRPCTimeout)
	defer cancel()
	resp, err := st.Client.ListTopics(ctx, &localpb.ListTopicsRequest{AgentId: st.AgentID})
	if err != nil {
		return ListTopicsOut{}, rpcError("list_topics", callGeneric, permNone, err)
	}

	out := ListTopicsOut{
		Joined: append([]string{}, resp.GetJoinedTopics()...),
		Public: make([]PublicTopicOut, 0, len(resp.GetPublicTopics())),
	}
	for _, t := range resp.GetPublicTopics() {
		out.Public = append(out.Public, PublicTopicOut{
			Name:        t.GetName(),
			Description: t.GetDescription(),
		})
	}
	return out, nil
}

func (h *handlers) JoinTopic(ctx context.Context, in JoinTopicIn) (TopicsOut, error) {
	if _, err := h.preflight(ctx, "join_topic", callGeneric, true); err != nil {
		return TopicsOut{}, err
	}
	access := h.accessFor(ctx)
	if access == nil {
		return TopicsOut{}, toolError(openingPhrase("join_topic", callGeneric), textStarting, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	}
	if in.Name == "" {
		return h.joinDefaultTopics(ctx, access, in.Public, in.Description)
	}
	ctx, cancel := context.WithTimeout(ctx, topicRPCTimeout)
	defer cancel()
	topics, err := access.Join(ctx, in.Name, in.Public, in.Description)
	if err != nil {
		return TopicsOut{}, rpcError("join_topic", callGeneric, permNone, err)
	}
	return TopicsOut{Topics: topics}, nil
}

// joinDefaultTopics joins every default topic in one deadline, stopping at the
// first failure; the topics already joined stay joined.
func (h *handlers) joinDefaultTopics(ctx context.Context, access registrationAccess, public bool, description string) (TopicsOut, error) {
	names, err := h.defaultTopicNames(ctx, "join_topic")
	if err != nil {
		return TopicsOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, topicRPCTimeout)
	defer cancel()
	var topics, joined []string
	for _, name := range names {
		next, err := access.Join(ctx, name, public, description)
		if err != nil {
			return TopicsOut{}, topicPartialError("join_topic", "joined", "joining", name, joined,
				rpcError("join_topic", callGeneric, permNone, err))
		}
		topics = next
		joined = append(joined, name)
	}
	return TopicsOut{Topics: topics}, nil
}

func (h *handlers) LeaveTopic(ctx context.Context, in LeaveTopicIn) (TopicsOut, error) {
	st, err := h.preflight(ctx, "leave_topic", callGeneric, true)
	if err != nil {
		return TopicsOut{}, err
	}
	access := h.accessFor(ctx)
	if access == nil {
		return TopicsOut{}, toolError(openingPhrase("leave_topic", callGeneric), textStarting, localpb.ErrorCode_ERROR_CODE_INTERNAL)
	}
	if in.Name == "" {
		return h.leaveDefaultTopics(ctx, access, st)
	}
	ctx, cancel := context.WithTimeout(ctx, topicRPCTimeout)
	defer cancel()
	topics, err := access.Leave(ctx, in.Name)
	if err != nil {
		return TopicsOut{}, rpcError("leave_topic", callGeneric, permNone, err)
	}
	return TopicsOut{Topics: topics}, nil
}

// leaveDefaultTopics leaves the joined default topics and skips the rest; it
// stops at the first failure, so only the topics left before it are left.
func (h *handlers) leaveDefaultTopics(ctx context.Context, access registrationAccess, st Status) (TopicsOut, error) {
	names, err := h.defaultTopicNames(ctx, "leave_topic")
	if err != nil {
		return TopicsOut{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, topicRPCTimeout)
	defer cancel()
	list, err := st.Client.ListTopics(ctx, &localpb.ListTopicsRequest{AgentId: st.AgentID})
	if err != nil {
		return TopicsOut{}, rpcError("leave_topic", callGeneric, permNone, err)
	}
	topics := list.GetJoinedTopics()
	joined := make(map[string]bool, len(topics))
	for _, name := range topics {
		joined[name] = true
	}
	var left []string
	for _, name := range names {
		if !joined[name] {
			continue
		}
		next, err := access.Leave(ctx, name)
		if err != nil {
			return TopicsOut{}, topicPartialError("leave_topic", "left", "leaving", name, left,
				rpcError("leave_topic", callGeneric, permNone, err))
		}
		topics = next
		left = append(left, name)
	}
	return TopicsOut{Topics: topics}, nil
}

func (h *handlers) defaultTopicNames(ctx context.Context, tool string) ([]string, error) {
	var names []string
	if h.sessionTopics != nil {
		names = h.sessionTopics(ctx)
	}
	if len(names) == 0 {
		return nil, toolError(openingPhrase(tool, callGeneric), textNoDefaultTopic,
			localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	}
	return names, nil
}
