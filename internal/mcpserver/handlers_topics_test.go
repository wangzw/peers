package mcpserver

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// directAccess is a registrationAccess that forwards topic calls to a Local
// client directly, as the runtime does with its registration's agent ID.
type directAccess struct {
	client  localpb.LocalClient
	agentID string
}

func (a *directAccess) Status() Status {
	return Status{Phase: PhaseConnected, Client: a.client, AgentID: a.agentID}
}

func (a *directAccess) Refresh() {}

func (a *directAccess) Client(context.Context) (localpb.LocalClient, error) {
	return a.client, nil
}

func (a *directAccess) Join(ctx context.Context, name string, public bool, description string) ([]string, error) {
	resp, err := a.client.JoinTopic(ctx, &localpb.JoinTopicRequest{
		AgentId:     a.agentID,
		Name:        name,
		IsPublic:    public,
		Description: description,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetTopics(), nil
}

func (a *directAccess) Leave(ctx context.Context, name string) ([]string, error) {
	resp, err := a.client.LeaveTopic(ctx, &localpb.LeaveTopicRequest{AgentId: a.agentID, Name: name})
	if err != nil {
		return nil, err
	}
	return resp.GetTopics(), nil
}

func newTopicsHandlers(t *testing.T, h fakelocal.Handlers, agentID string) (*handlers, *fakelocal.Server) {
	t.Helper()
	path := fakelocal.SocketPath(t)
	srv := fakelocal.Start(t, path, h)

	cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing the fake Local service: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	client := localpb.NewLocalClient(cc)
	st := &statusStore{}
	st.Update(func(s *Status) {
		s.Phase = PhaseConnected
		s.Client = client
		s.AgentID = agentID
		s.Address = "peer@hostA"
	})
	return &handlers{st: st, access: &directAccess{client: client, agentID: agentID}}, srv
}

func lastTopicCall(t *testing.T, srv *fakelocal.Server) fakelocal.Call {
	t.Helper()
	calls := srv.Calls()
	if len(calls) != 1 {
		t.Fatalf("fake server received %d calls, want 1: %v", len(calls), calls)
	}
	return calls[0]
}

func topicsJoinRequests(srv *fakelocal.Server) []*localpb.JoinTopicRequest {
	var out []*localpb.JoinTopicRequest
	for _, call := range srv.Calls() {
		if call.Method == "JoinTopic" {
			out = append(out, call.Request.(*localpb.JoinTopicRequest))
		}
	}
	return out
}

// TestJoinTopic checks that join_topic forwards the request.
func TestJoinTopic(t *testing.T) {
	t.Run("forwards the request", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return &localpb.JoinTopicResponse{Topics: []string{"t", "u"}}, nil
			},
		}, "agent-1")

		out, err := h.JoinTopic(context.Background(), JoinTopicIn{Name: "t", Public: true, Description: "d"})
		if err != nil {
			t.Fatalf("JoinTopic: %v", err)
		}
		if want := []string{"t", "u"}; !reflect.DeepEqual(out.Topics, want) {
			t.Errorf("Topics = %v, want %v", out.Topics, want)
		}

		call := lastTopicCall(t, srv)
		if call.Method != "JoinTopic" {
			t.Fatalf("method = %q, want JoinTopic", call.Method)
		}
		req, ok := call.Request.(*localpb.JoinTopicRequest)
		if !ok {
			t.Fatalf("request type %T, want *localpb.JoinTopicRequest", call.Request)
		}
		if req.GetAgentId() != "agent-1" {
			t.Errorf("agent_id = %q, want agent-1", req.GetAgentId())
		}
		if req.GetName() != "t" {
			t.Errorf("name = %q, want t", req.GetName())
		}
		if !req.GetIsPublic() {
			t.Error("is_public = false, want true")
		}
		if req.GetDescription() != "d" {
			t.Errorf("description = %q, want d", req.GetDescription())
		}
	})

	t.Run("a failed public join reports the Broker's message", func(t *testing.T) {
		h, _ := newTopicsHandlers(t, fakelocal.Handlers{
			JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, fakelocal.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
					Message: "this Broker is not public; make it public first",
				})
			},
		}, "agent-1")

		_, err := h.JoinTopic(context.Background(), JoinTopicIn{Name: "t", Public: true, Description: "d"})
		if err == nil {
			t.Fatal("JoinTopic returned no error, want one")
		}
		if !strings.HasPrefix(err.Error(), "join_topic failed:") {
			t.Errorf("error = %q, want the prefix %q", err, "join_topic failed:")
		}
		if !strings.Contains(err.Error(), "this Broker is not public; make it public first") {
			t.Errorf("error = %q, want the Broker's message verbatim", err)
		}
	})

	t.Run("not registered", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{}, "")

		_, err := h.JoinTopic(context.Background(), JoinTopicIn{Name: "t"})
		if err == nil {
			t.Fatal("JoinTopic returned no error, want not_registered")
		}
		if !strings.Contains(err.Error(), "(code: not_registered)") {
			t.Errorf("error = %q, want code not_registered", err)
		}
		if calls := srv.Calls(); len(calls) != 0 {
			t.Errorf("fake server received %d calls, want none: %v", len(calls), calls)
		}
	})
}

// TestLeaveTopic checks that leave_topic forwards the request.
func TestLeaveTopic(t *testing.T) {
	t.Run("forwards the request", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
				return &localpb.LeaveTopicResponse{Topics: []string{"u"}}, nil
			},
		}, "agent-1")

		out, err := h.LeaveTopic(context.Background(), LeaveTopicIn{Name: "t"})
		if err != nil {
			t.Fatalf("LeaveTopic: %v", err)
		}
		if want := []string{"u"}; !reflect.DeepEqual(out.Topics, want) {
			t.Errorf("Topics = %v, want %v", out.Topics, want)
		}

		call := lastTopicCall(t, srv)
		if call.Method != "LeaveTopic" {
			t.Fatalf("method = %q, want LeaveTopic", call.Method)
		}
		req, ok := call.Request.(*localpb.LeaveTopicRequest)
		if !ok {
			t.Fatalf("request type %T, want *localpb.LeaveTopicRequest", call.Request)
		}
		if req.GetAgentId() != "agent-1" {
			t.Errorf("agent_id = %q, want agent-1", req.GetAgentId())
		}
		if req.GetName() != "t" {
			t.Errorf("name = %q, want t", req.GetName())
		}
	})

	t.Run("a failed leave reports the Broker's message", func(t *testing.T) {
		h, _ := newTopicsHandlers(t, fakelocal.Handlers{
			LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
				return nil, fakelocal.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
					Message: "no such topic",
				})
			},
		}, "agent-1")

		_, err := h.LeaveTopic(context.Background(), LeaveTopicIn{Name: "t"})
		if err == nil {
			t.Fatal("LeaveTopic returned no error, want one")
		}
		if !strings.HasPrefix(err.Error(), "leave_topic failed:") {
			t.Errorf("error = %q, want the prefix %q", err, "leave_topic failed:")
		}
	})

	t.Run("not registered", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{}, "")

		_, err := h.LeaveTopic(context.Background(), LeaveTopicIn{Name: "t"})
		if err == nil {
			t.Fatal("LeaveTopic returned no error, want not_registered")
		}
		if !strings.Contains(err.Error(), "(code: not_registered)") {
			t.Errorf("error = %q, want code not_registered", err)
		}
		if calls := srv.Calls(); len(calls) != 0 {
			t.Errorf("fake server received %d calls, want none: %v", len(calls), calls)
		}
	})
}

func defaultTopicSession(names ...string) func(context.Context) []string {
	return func(context.Context) []string { return names }
}

// TestJoinDefaultTopics checks that a nameless join_topic joins its default
// topics with the declaration.
func TestJoinDefaultTopics(t *testing.T) {
	t.Run("joins every default topic with the declaration", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
			},
		}, "agent-1")
		h.sessionTopics = defaultTopicSession("a", "b")

		out, err := h.JoinTopic(context.Background(), JoinTopicIn{Public: true, Description: "d"})
		if err != nil {
			t.Fatalf("JoinTopic: %v", err)
		}
		if want := []string{"b"}; !reflect.DeepEqual(out.Topics, want) {
			t.Errorf("Topics = %v, want %v", out.Topics, want)
		}

		calls := srv.Calls()
		if len(calls) != 2 {
			t.Fatalf("fake server received %d calls, want 2: %v", len(calls), calls)
		}
		for i, name := range []string{"a", "b"} {
			req, ok := calls[i].Request.(*localpb.JoinTopicRequest)
			if !ok {
				t.Fatalf("call %d request type %T, want *localpb.JoinTopicRequest", i, calls[i].Request)
			}
			if req.GetName() != name {
				t.Errorf("call %d name = %q, want %q", i, req.GetName(), name)
			}
			if !req.GetIsPublic() || req.GetDescription() != "d" {
				t.Errorf("call %d is_public = %v, description = %q; want true, d",
					i, req.GetIsPublic(), req.GetDescription())
			}
			if req.GetAgentId() != "agent-1" {
				t.Errorf("call %d agent_id = %q, want agent-1", i, req.GetAgentId())
			}
		}
	})

	t.Run("stops at the first failure and reports what was joined", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if req.GetName() == "b" {
					return nil, fakelocal.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
						Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
						Message: "bad topic",
					})
				}
				return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
			},
		}, "agent-1")
		h.sessionTopics = defaultTopicSession("a", "b", "c")

		_, err := h.JoinTopic(context.Background(), JoinTopicIn{})
		if err == nil {
			t.Fatal("JoinTopic returned no error, want one")
		}
		if !strings.Contains(err.Error(), "bad topic") {
			t.Errorf("error = %q, want the Broker's message", err)
		}
		if !strings.Contains(err.Error(), `joined "a"`) {
			t.Errorf("error = %q, want the topics already joined", err)
		}
		if !strings.Contains(err.Error(), `joining "b" failed`) {
			t.Errorf("error = %q, want the failing topic b", err)
		}
		if calls := srv.Calls(); len(calls) != 2 {
			t.Errorf("fake server received %d calls, want 2 (stop at b)", len(calls))
		}
	})

	t.Run("no default topic", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{}, "agent-1")
		h.sessionTopics = defaultTopicSession()

		_, err := h.JoinTopic(context.Background(), JoinTopicIn{})
		if err == nil {
			t.Fatal("JoinTopic returned no error, want invalid_argument")
		}
		if !strings.Contains(err.Error(), "(code: invalid_argument)") {
			t.Errorf("error = %q, want code invalid_argument", err)
		}
		if !strings.Contains(err.Error(), "default topic") {
			t.Errorf("error = %q, want the default-topic explanation", err)
		}
		if calls := srv.Calls(); len(calls) != 0 {
			t.Errorf("fake server received %d calls, want none: %v", len(calls), calls)
		}
	})

	t.Run("preflight runs before the default-topic check", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{}, "")
		h.sessionTopics = defaultTopicSession()

		_, err := h.JoinTopic(context.Background(), JoinTopicIn{})
		if err == nil {
			t.Fatal("JoinTopic returned no error, want not_registered")
		}
		if !strings.Contains(err.Error(), "(code: not_registered)") {
			t.Errorf("error = %q, want code not_registered", err)
		}
		if calls := srv.Calls(); len(calls) != 0 {
			t.Errorf("fake server received %d calls, want none: %v", len(calls), calls)
		}
	})

	t.Run("a whitespace-only name is passed to the Broker", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return &localpb.JoinTopicResponse{Topics: []string{"x"}}, nil
			},
		}, "agent-1")
		h.sessionTopics = defaultTopicSession("a")

		if _, err := h.JoinTopic(context.Background(), JoinTopicIn{Name: " "}); err != nil {
			t.Fatalf("JoinTopic: %v", err)
		}
		calls := srv.Calls()
		if len(calls) != 1 {
			t.Fatalf("fake server received %d calls, want 1", len(calls))
		}
		req := calls[0].Request.(*localpb.JoinTopicRequest)
		if req.GetName() != " " {
			t.Errorf("name = %q, want a single space", req.GetName())
		}
	})
}

// TestLeaveDefaultTopics checks that a nameless leave_topic leaves the joined
// defaults and skips the rest.
func TestLeaveDefaultTopics(t *testing.T) {
	t.Run("leaves the joined defaults", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
				return &localpb.ListTopicsResponse{JoinedTopics: []string{"a", "x"}}, nil
			},
			LeaveTopic: func(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
				return &localpb.LeaveTopicResponse{Topics: []string{"x"}}, nil
			},
		}, "agent-1")
		h.sessionTopics = defaultTopicSession("a", "b")

		out, err := h.LeaveTopic(context.Background(), LeaveTopicIn{})
		if err != nil {
			t.Fatalf("LeaveTopic: %v", err)
		}
		if want := []string{"x"}; !reflect.DeepEqual(out.Topics, want) {
			t.Errorf("Topics = %v, want %v", out.Topics, want)
		}

		calls := srv.Calls()
		if len(calls) != 2 {
			t.Fatalf("fake server received %d calls, want ListTopics then LeaveTopic: %v", len(calls), calls)
		}
		if calls[0].Method != "ListTopics" || calls[1].Method != "LeaveTopic" {
			t.Fatalf("call methods = %q, %q; want ListTopics, LeaveTopic", calls[0].Method, calls[1].Method)
		}
		req := calls[1].Request.(*localpb.LeaveTopicRequest)
		if req.GetName() != "a" {
			t.Errorf("left name = %q, want a", req.GetName())
		}
	})

	t.Run("a default topic the session has not joined is skipped", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
				return &localpb.ListTopicsResponse{JoinedTopics: []string{"x"}}, nil
			},
		}, "agent-1")
		h.sessionTopics = defaultTopicSession("a", "b")

		out, err := h.LeaveTopic(context.Background(), LeaveTopicIn{})
		if err != nil {
			t.Fatalf("LeaveTopic: %v", err)
		}
		if want := []string{"x"}; !reflect.DeepEqual(out.Topics, want) {
			t.Errorf("Topics = %v, want %v", out.Topics, want)
		}
		if calls := srv.Calls(); len(calls) != 1 || calls[0].Method != "ListTopics" {
			t.Errorf("calls = %v, want only ListTopics", calls)
		}
	})

	t.Run("a failed leave stops and reports what was left", func(t *testing.T) {
		h, _ := newTopicsHandlers(t, fakelocal.Handlers{
			ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
				return &localpb.ListTopicsResponse{JoinedTopics: []string{"a", "b"}}, nil
			},
			LeaveTopic: func(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
				if req.GetName() == "b" {
					return nil, fakelocal.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
						Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
						Message: "no such topic",
					})
				}
				return &localpb.LeaveTopicResponse{Topics: []string{"b"}}, nil
			},
		}, "agent-1")
		h.sessionTopics = defaultTopicSession("a", "b")

		_, err := h.LeaveTopic(context.Background(), LeaveTopicIn{})
		if err == nil {
			t.Fatal("LeaveTopic returned no error, want one")
		}
		if !strings.Contains(err.Error(), "no such topic") {
			t.Errorf("error = %q, want the Broker's message", err)
		}
		if !strings.Contains(err.Error(), `left "a"`) {
			t.Errorf("error = %q, want the topics already left", err)
		}
		if !strings.Contains(err.Error(), `leaving "b" failed`) {
			t.Errorf("error = %q, want the failing topic b", err)
		}
	})

	t.Run("no default topic", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{}, "agent-1")
		h.sessionTopics = defaultTopicSession()

		_, err := h.LeaveTopic(context.Background(), LeaveTopicIn{})
		if err == nil {
			t.Fatal("LeaveTopic returned no error, want invalid_argument")
		}
		if !strings.Contains(err.Error(), "(code: invalid_argument)") {
			t.Errorf("error = %q, want code invalid_argument", err)
		}
		if calls := srv.Calls(); len(calls) != 0 {
			t.Errorf("fake server received %d calls, want none: %v", len(calls), calls)
		}
	})
}

// TestListTopics checks that list_topics returns its joined and public groups or
// reports why it cannot.
func TestListTopics(t *testing.T) {
	t.Run("forwards both groups", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{
			ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
				return &localpb.ListTopicsResponse{
					JoinedTopics: []string{"a", "b"},
					PublicTopics: []*localpb.PublicTopic{
						{Name: "p", Description: "public one"},
						{Name: "q"},
					},
				}, nil
			},
		}, "agent-1")

		out, err := h.ListTopics(context.Background(), NoArgs{})
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if want := []string{"a", "b"}; !reflect.DeepEqual(out.Joined, want) {
			t.Errorf("Joined = %v, want %v", out.Joined, want)
		}
		want := []PublicTopicOut{{Name: "p", Description: "public one"}, {Name: "q"}}
		if !reflect.DeepEqual(out.Public, want) {
			t.Errorf("Public = %+v, want %+v", out.Public, want)
		}

		call := lastTopicCall(t, srv)
		if call.Method != "ListTopics" {
			t.Fatalf("method = %q, want ListTopics", call.Method)
		}
		req, ok := call.Request.(*localpb.ListTopicsRequest)
		if !ok {
			t.Fatalf("request type %T, want *localpb.ListTopicsRequest", call.Request)
		}
		if req.GetAgentId() != "agent-1" {
			t.Errorf("agent_id = %q, want agent-1", req.GetAgentId())
		}
	})

	t.Run("nil groups become empty arrays", func(t *testing.T) {
		h, _ := newTopicsHandlers(t, fakelocal.Handlers{
			ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
				return &localpb.ListTopicsResponse{}, nil
			},
		}, "agent-1")

		out, err := h.ListTopics(context.Background(), NoArgs{})
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if out.Joined == nil || len(out.Joined) != 0 {
			t.Errorf("Joined = %#v, want a non-nil empty slice", out.Joined)
		}
		if out.Public == nil || len(out.Public) != 0 {
			t.Errorf("Public = %#v, want a non-nil empty slice", out.Public)
		}
	})

	t.Run("not registered", func(t *testing.T) {
		h, srv := newTopicsHandlers(t, fakelocal.Handlers{}, "")

		_, err := h.ListTopics(context.Background(), NoArgs{})
		if err == nil {
			t.Fatal("ListTopics returned no error, want not_registered")
		}
		if !strings.Contains(err.Error(), "(code: not_registered)") {
			t.Errorf("error = %q, want code not_registered", err)
		}
		if calls := srv.Calls(); len(calls) != 0 {
			t.Errorf("fake server received %d calls, want none: %v", len(calls), calls)
		}
	})

	t.Run("a Broker that does not answer does not hold the call open", func(t *testing.T) {
		h, _ := newTopicsHandlers(t, fakelocal.Handlers{
			ListTopics: func(ctx context.Context, _ *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
				<-ctx.Done()
				return nil, fakelocal.ErrorStatus(codes.DeadlineExceeded, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_INTERNAL,
					Message: "the Broker did not answer",
				})
			},
		}, "agent-1")

		const backstop = topicRPCTimeout + 5*time.Second
		start := time.Now()
		done := make(chan error, 1)
		go func() {
			_, err := h.ListTopics(context.Background(), NoArgs{})
			done <- err
		}()
		select {
		case err := <-done:
			elapsed := time.Since(start)
			if err == nil {
				t.Fatal("ListTopics succeeded although the Broker never answered")
			}
			if elapsed < topicRPCTimeout-time.Second {
				t.Fatalf("ListTopics returned after %s, want about %s", elapsed, topicRPCTimeout)
			}
			if !strings.Contains(err.Error(), "(code: internal)") {
				t.Errorf("error = %q, want a tool error carrying code internal", err)
			}
		case <-time.After(backstop):
			t.Fatalf("ListTopics did not return within %s although topicRPCTimeout is %s; the call is not bounded", backstop, topicRPCTimeout)
		}
	})
}

// TestLeaveDefaultTopicsReportsListError reports a failed ListTopics during a
// nameless leave with the leave_topic opening phrase.
func TestLeaveDefaultTopicsReportsListError(t *testing.T) {
	h, _ := newTopicsHandlers(t, fakelocal.Handlers{
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return nil, status.Error(codes.Unavailable, "list unavailable")
		},
	}, "agent-1")
	h.sessionTopics = func(context.Context) []string { return []string{"x"} }

	_, err := h.LeaveTopic(t.Context(), LeaveTopicIn{})
	if err == nil || !strings.Contains(err.Error(), "leave_topic failed") {
		t.Fatalf("LeaveTopic error = %v, want the leave_topic failure", err)
	}
	if !strings.Contains(err.Error(), "list unavailable") {
		t.Fatalf("LeaveTopic error = %v, want the listing failure", err)
	}
}

// TestJoinTopicActsForCallRegistration checks that join_topic joins through the
// registration the calling tool carries, not the process's other one.
func TestJoinTopicActsForCallRegistration(t *testing.T) {
	join := func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
		return &localpb.JoinTopicResponse{}, nil
	}
	caller, srvCaller := newTopicsHandlers(t, fakelocal.Handlers{JoinTopic: join}, "agent-1")
	fallback, srvFallback := newTopicsHandlers(t, fakelocal.Handlers{JoinTopic: join}, "agent-2")

	ctx := withCallAccess(context.Background(), caller.access)
	if _, err := fallback.JoinTopic(ctx, JoinTopicIn{Name: "team"}); err != nil {
		t.Fatalf("JoinTopic: %v", err)
	}
	joins := topicsJoinRequests(srvCaller)
	if len(joins) != 1 || joins[0].GetAgentId() != "agent-1" {
		t.Fatalf("the caller's Broker saw joins %v, want one as agent-1", joins)
	}
	if got := topicsJoinRequests(srvFallback); len(got) != 0 {
		t.Fatalf("the fallback Broker saw %d joins, want none", len(got))
	}
}
