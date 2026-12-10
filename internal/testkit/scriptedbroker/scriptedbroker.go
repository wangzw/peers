// Package scriptedbroker provides a fake Broker for chat tests: it answers the
// local interface calls a chat session makes and records the topic calls and
// sends.
package scriptedbroker

import (
	"context"
	"sync"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// Broker answers the Broker RPCs a session performs and records the topic calls
// and sends.
type Broker struct {
	mu     sync.Mutex
	joins  []string
	leaves []string
	sends  []*localpb.SendRequest
	joined []string

	// SendFn, AgentsFn, TopicsFn and JoinFn, when set, answer the matching call
	// instead of the default response.
	SendFn   func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error)
	AgentsFn func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error)
	TopicsFn func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error)
	JoinFn   func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error)
}

// Handlers returns the Broker's handlers for peerstest.Start.
func (b *Broker) Handlers() peerstest.Handlers {
	return peerstest.Handlers{
		Send:       b.Send,
		JoinTopic:  b.JoinTopic,
		LeaveTopic: b.LeaveTopic,
		ListAgents: b.ListAgents,
		ListTopics: b.ListTopics,
	}
}

// Send answers one send and records it.
func (b *Broker) Send(ctx context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
	b.mu.Lock()
	b.sends = append(b.sends, req)
	fn := b.SendFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &localpb.SendResponse{}, nil
}

// JoinTopic answers one join and records it.
func (b *Broker) JoinTopic(ctx context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
	b.mu.Lock()
	b.joins = append(b.joins, req.GetName())
	fn := b.JoinFn
	if fn == nil && !contains(b.joined, req.GetName()) {
		b.joined = append(b.joined, req.GetName())
	}
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	b.mu.Lock()
	topics := append([]string(nil), b.joined...)
	b.mu.Unlock()
	return &localpb.JoinTopicResponse{Topics: topics}, nil
}

// LeaveTopic answers one leave and records it.
func (b *Broker) LeaveTopic(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
	b.mu.Lock()
	b.leaves = append(b.leaves, req.GetName())
	b.joined = remove(b.joined, req.GetName())
	topics := append([]string(nil), b.joined...)
	b.mu.Unlock()
	return &localpb.LeaveTopicResponse{Topics: topics}, nil
}

// ListAgents answers one listing.
func (b *Broker) ListAgents(ctx context.Context, req *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
	b.mu.Lock()
	fn := b.AgentsFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &localpb.ListAgentsResponse{}, nil
}

// ListTopics answers one topic listing.
func (b *Broker) ListTopics(ctx context.Context, req *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
	b.mu.Lock()
	fn := b.TopicsFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &localpb.ListTopicsResponse{}, nil
}

// JoinNames returns the names of the joins received, in order.
func (b *Broker) JoinNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.joins...)
}

// LeaveNames returns the names of the leaves received, in order.
func (b *Broker) LeaveNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.leaves...)
}

// SendRequests returns the sends received, in order.
func (b *Broker) SendRequests() []*localpb.SendRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*localpb.SendRequest(nil), b.sends...)
}

// JoinCount returns how many times name was joined.
func (b *Broker) JoinCount(name string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, got := range b.joins {
		if got == name {
			n++
		}
	}
	return n
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func remove(values []string, drop string) []string {
	out := values[:0]
	for _, v := range values {
		if v != drop {
			out = append(out, v)
		}
	}
	return out
}
