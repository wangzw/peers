package peers

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// TestListAgentsMapsRequestAndResponse checks that every filter field reaches
// the Broker and every answer field is mapped.
func TestListAgentsMapsRequestAndResponse(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{
				SelfAddress:       "bot@hostB",
				SelfUniqueAddress: "bot[1]@ff",
				SelfSenderField:   "bot@hostB#111111111111",
				Agents: []*localpb.AgentEntry{{
					Address:       "a@hostB",
					UniqueAddress: "a[1]@ff",
					SharedTopics:  []string{"t1", "t2"},
					Status:        localpb.AgentStatus_AGENT_STATUS_IDLE,
					PreviousName:  "old",
					Account:       "u",
				}},
			}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	list, err := r.ListAgents(context.Background(), AgentFilter{Topic: "t1", Broker: "hostB", Name: "a"})
	if err != nil {
		t.Fatalf("ListAgents: %v", err)
	}
	var req *localpb.ListAgentsRequest
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" {
			req = call.Request.(*localpb.ListAgentsRequest)
		}
	}
	if req == nil || req.GetAgentId() != "agent-1" || req.GetTopic() != "t1" || req.GetBroker() != "hostB" || req.GetName() != "a" {
		t.Fatalf("ListAgents request = %+v, want agent-1 t1 hostB a", req)
	}

	if list.Self != "bot@hostB" || list.SelfUnique != "bot[1]@ff" || list.SelfSender != "bot@hostB#111111111111" {
		t.Fatalf("self = %q %q %q", list.Self, list.SelfUnique, list.SelfSender)
	}
	want := AgentInfo{
		Address:       "a@hostB",
		UniqueAddress: "a[1]@ff",
		PreviousName:  "old",
		Account:       "u",
		SharedTopics:  []string{"t1", "t2"},
		Status:        StatusIdle,
	}
	if len(list.Agents) != 1 || !reflect.DeepEqual(list.Agents[0], want) {
		t.Fatalf("agents = %+v, want %+v", list.Agents, want)
	}
}

// TestListAgentsSelfSenderEmptyWhenAbsent checks that an answer without
// self_sender_field leaves SelfSender empty.
func TestListAgentsSelfSenderEmptyWhenAbsent(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "bot@hostB", SelfUniqueAddress: "bot[1]@ff"}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	list, err := r.ListAgents(context.Background(), AgentFilter{})
	if err != nil {
		t.Fatalf("ListAgents: %v", err)
	}
	if list.SelfSender != "" {
		t.Fatalf("SelfSender = %q, want empty from a Broker that does not report it", list.SelfSender)
	}
}

// TestListAgentsMapsEachStatus checks the status mapping of every wire value.
func TestListAgentsMapsEachStatus(t *testing.T) {
	cases := []struct {
		proto localpb.AgentStatus
		want  Status
	}{
		{localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED, StatusUnknown},
		{localpb.AgentStatus_AGENT_STATUS_IDLE, StatusIdle},
		{localpb.AgentStatus_AGENT_STATUS_BUSY, StatusBusy},
		{localpb.AgentStatus_AGENT_STATUS_WAITING, StatusWaiting},
		{localpb.AgentStatus_AGENT_STATUS_SHELL, StatusShell},
	}
	var entries []*localpb.AgentEntry
	for i, tc := range cases {
		entries = append(entries, &localpb.AgentEntry{
			Address:       "a" + string(rune('0'+i)),
			UniqueAddress: "a" + string(rune('0'+i)) + "@ff",
			Status:        tc.proto,
		})
	}
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{Agents: entries}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	list, err := r.ListAgents(context.Background(), AgentFilter{})
	if err != nil {
		t.Fatalf("ListAgents: %v", err)
	}
	if len(list.Agents) != len(cases) {
		t.Fatalf("agents = %d, want %d", len(list.Agents), len(cases))
	}
	for i, tc := range cases {
		if got := list.Agents[i].Status; got != tc.want {
			t.Errorf("%v maps to %v, want %v", tc.proto, got, tc.want)
		}
	}
}

// TestListTopicsMapsEverything checks that the joined topics and every public
// topic field are mapped.
func TestListTopicsMapsEverything(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{
				JoinedTopics: []string{"t1"},
				PublicTopics: []*localpb.PublicTopic{{
					Name:                 "p1",
					Description:          "the topic",
					PublisherFingerprint: "ff",
					PublisherAlias:       "hostB",
					Declarers:            3,
				}},
			}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	list, err := r.ListTopics(context.Background())
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if !reflect.DeepEqual(list.Joined, []string{"t1"}) {
		t.Fatalf("joined = %v, want [t1]", list.Joined)
	}
	want := PublicTopic{Name: "p1", Description: "the topic", PublisherFingerprint: "ff", PublisherAlias: "hostB", Declarers: 3}
	if len(list.Public) != 1 || list.Public[0] != want {
		t.Fatalf("public = %+v, want %+v", list.Public, want)
	}
}

// TestListCallsFailFastWhenNotRegistered checks that both listings refuse
// before the registration completes, without reaching the Broker.
func TestListCallsFailFastWhenNotRegistered(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{}, nil
		},
	})
	c := newFakeClient(t, s.Path(), fastWait)
	r := register(t, c, AgentOptions{Name: "bot", StableID: "room-7"}, &testHandler{})
	t.Cleanup(r.Close)
	_ = nextAgent(t, s)

	if _, err := r.ListAgents(context.Background(), AgentFilter{}); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("ListAgents before registration = %v, want ErrNotRegistered", err)
	}
	if _, err := r.ListTopics(context.Background()); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("ListTopics before registration = %v, want ErrNotRegistered", err)
	}
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" || call.Method == "ListTopics" {
			t.Fatalf("a listing reached the Broker while not registered: %s", call.Method)
		}
	}
}

// TestListCallsRefuseAnEndedContext checks that both listings return the
// context's error and reach no Broker when the context has already ended.
func TestListCallsRefuseAnEndedContext(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{}, nil
		},
	})
	r, _ := registeredAgent(t, s)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.ListAgents(ctx, AgentFilter{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ListAgents with an ended context = %v, want context.Canceled", err)
	}
	if _, err := r.ListTopics(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ListTopics with an ended context = %v, want context.Canceled", err)
	}
	for _, call := range s.Calls() {
		if call.Method == "ListAgents" || call.Method == "ListTopics" {
			t.Fatalf("a listing reached the Broker with an ended context: %s", call.Method)
		}
	}
}

// TestListAgentsMapsBrokerError checks that a Broker refusal becomes *Error.
func TestListAgentsMapsBrokerError(t *testing.T) {
	sock := peerstest.SocketPath(t)
	s := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				Message: "no such topic",
			})
		},
	})
	r, _ := registeredAgent(t, s)

	_, err := r.ListAgents(context.Background(), AgentFilter{Topic: "nope"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("ListAgents error = %v, want ErrNotFound", err)
	}
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeNotFound || e.Message != "no such topic" {
		t.Fatalf("ListAgents error = %v, want *Error not_found", err)
	}
}
