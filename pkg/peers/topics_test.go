package peers

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

func topicsTestClient(t *testing.T, sock string) localpb.LocalClient {
	t.Helper()
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	cc, err := conn.Connect(context.Background())
	if err != nil {
		t.Fatalf("dialing the fake Broker: %v", err)
	}
	t.Cleanup(func() { _ = cc.CC.Close() })
	return cc.Client
}

func topicsJoinRequests(srv *peerstest.Server) []*localpb.JoinTopicRequest {
	var out []*localpb.JoinTopicRequest
	for _, call := range srv.Calls() {
		if call.Method == "JoinTopic" {
			out = append(out, call.Request.(*localpb.JoinTopicRequest))
		}
	}
	return out
}

func topicsLeaveRequests(srv *peerstest.Server) []*localpb.LeaveTopicRequest {
	var out []*localpb.LeaveTopicRequest
	for _, call := range srv.Calls() {
		if call.Method == "LeaveTopic" {
			out = append(out, call.Request.(*localpb.LeaveTopicRequest))
		}
	}
	return out
}

func topicsQuotaError() error {
	return peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		Message: "too many topics",
	})
}

func topicsDetailError(code localpb.ErrorCode, message string) error {
	return peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
		Code:    code,
		Message: message,
	})
}

type topicsLogRecord struct {
	level slog.Level
	msg   string
}

type topicsLogHandler struct {
	mu      sync.Mutex
	records []topicsLogRecord
}

func (h *topicsLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *topicsLogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, topicsLogRecord{level: r.Level, msg: r.Message})
	h.mu.Unlock()
	return nil
}

func (h *topicsLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *topicsLogHandler) WithGroup(string) slog.Handler { return h }

func (h *topicsLogHandler) warnings() []topicsLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []topicsLogRecord
	for _, r := range h.records {
		if r.level >= slog.LevelWarn {
			out = append(out, r)
		}
	}
	return out
}

// TestTopicMemoryInitialAndList checks that the constructor copies the initial
// topics and that list returns a copy.
func TestTopicMemoryInitialAndList(t *testing.T) {
	initial := []Topic{{Name: "a", Public: true, Description: "d"}}
	m := newTopicMemory(initial, nil, nil, nil)

	initial[0].Name = "changed"
	want := []Topic{{Name: "a", Public: true, Description: "d"}}
	if got := m.list(); !reflect.DeepEqual(got, want) {
		t.Fatalf("initial memory = %+v, want %+v", got, want)
	}

	got := m.list()
	got[0].Name = "changed"
	if m.list()[0].Name != "a" {
		t.Fatal("list returned the internal slice")
	}
}

// TestTopicJoinAndLeave checks that join and leave send the agent ID and the
// declaration to the Broker, pass its topic list back, and change the memory
// and notify membership only on success.
func TestTopicJoinAndLeave(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{"a", "t1"}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{Topics: []string{"a"}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	var snapshots [][]Topic
	m := newTopicMemory(nil, func(_ context.Context, topics []Topic) {
		snapshots = append(snapshots, topics)
	}, nil, nil)

	topics, err := m.join(context.Background(), client, "agent-1", "t1", true, "d")
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if want := []string{"a", "t1"}; !reflect.DeepEqual(topics, want) {
		t.Fatalf("join topics = %v, want %v", topics, want)
	}
	wantMemory := []Topic{{Name: "t1", Public: true, Description: "d"}}
	if got := m.list(); !reflect.DeepEqual(got, wantMemory) {
		t.Fatalf("memory after join = %+v, want %+v", got, wantMemory)
	}
	if len(snapshots) != 1 || !reflect.DeepEqual(snapshots[0], wantMemory) {
		t.Fatalf("membership after join = %+v, want one snapshot %+v", snapshots, wantMemory)
	}
	joins := topicsJoinRequests(srv)
	if len(joins) != 1 {
		t.Fatalf("JoinTopic calls = %d, want 1", len(joins))
	}
	if q := joins[0]; q.GetAgentId() != "agent-1" || q.GetName() != "t1" || !q.GetIsPublic() || q.GetDescription() != "d" {
		t.Fatalf("join request = %+v, want agent-1 t1 public d", q)
	}

	topics, err = m.leave(context.Background(), client, "agent-1", "t1")
	if err != nil {
		t.Fatalf("leave: %v", err)
	}
	if want := []string{"a"}; !reflect.DeepEqual(topics, want) {
		t.Fatalf("leave topics = %v, want %v", topics, want)
	}
	if got := m.list(); len(got) != 0 {
		t.Fatalf("memory after leave = %+v, want empty", got)
	}
	if len(snapshots) != 2 || len(snapshots[1]) != 0 {
		t.Fatalf("membership after leave = %+v, want a second empty snapshot", snapshots)
	}
	leaves := topicsLeaveRequests(srv)
	if len(leaves) != 1 {
		t.Fatalf("LeaveTopic calls = %d, want 1", len(leaves))
	}
	if q := leaves[0]; q.GetAgentId() != "agent-1" || q.GetName() != "t1" {
		t.Fatalf("leave request = %+v, want agent-1 t1", q)
	}
}

// TestTopicJoinIfCondition checks that the conditional join consults its
// condition before reaching the Broker: false skips the call and leaves the
// memory untouched, true joins as join does.
func TestTopicJoinIfCondition(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	var snapshots [][]Topic
	m := newTopicMemory([]Topic{{Name: "a"}}, func(_ context.Context, topics []Topic) {
		snapshots = append(snapshots, topics)
	}, nil, nil)

	_, joined, err := m.joinIf(context.Background(), client, "agent-1", "t1", false, "", func() bool { return false })
	if err != nil {
		t.Fatalf("joinIf with a false condition: %v", err)
	}
	if joined {
		t.Fatal("joinIf reported a join while its condition was false")
	}
	if got := len(topicsJoinRequests(srv)); got != 0 {
		t.Fatalf("JoinTopic calls with a false condition = %d, want 0", got)
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "a"}}) {
		t.Fatalf("memory after a skipped join = %+v, want the initial topic only", got)
	}
	if len(snapshots) != 0 {
		t.Fatalf("membership was notified after a skipped join: %+v", snapshots)
	}

	_, joined, err = m.joinIf(context.Background(), client, "agent-1", "t1", false, "", func() bool { return true })
	if err != nil {
		t.Fatalf("joinIf with a true condition: %v", err)
	}
	if !joined {
		t.Fatal("joinIf did not report a join while its condition was true")
	}
	if got := len(topicsJoinRequests(srv)); got != 1 {
		t.Fatalf("JoinTopic calls with a true condition = %d, want 1", got)
	}
	want := []Topic{{Name: "a"}, {Name: "t1"}}
	if got := m.list(); !reflect.DeepEqual(got, want) {
		t.Fatalf("memory after a joined topic = %+v, want %+v", got, want)
	}
	if len(snapshots) != 1 || !reflect.DeepEqual(snapshots[0], want) {
		t.Fatalf("membership after a joined topic = %+v, want one snapshot %+v", snapshots, want)
	}
}

// TestTopicJoinIfConditionUnderOpsLock checks that the condition runs while the
// topic-operation lock is held, so a leave started with the condition running
// waits for it rather than reaching the Broker first.
func TestTopicJoinIfConditionUnderOpsLock(t *testing.T) {
	sock := peerstest.SocketPath(t)
	leaveReached := make(chan struct{})
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			close(leaveReached)
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	client := topicsTestClient(t, sock)
	m := newTopicMemory(nil, nil, nil, nil)

	conditionEntered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCondition := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseCondition)
	joinDone := make(chan error, 1)
	go func() {
		_, _, err := m.joinIf(context.Background(), client, "agent-1", "t1", false, "", func() bool {
			close(conditionEntered)
			<-release
			return true
		})
		joinDone <- err
	}()
	select {
	case <-conditionEntered:
	case <-time.After(testTimeout):
		t.Fatal("the condition never ran")
	}

	leaveDone := make(chan error, 1)
	go func() {
		_, err := m.leave(context.Background(), client, "agent-1", "t1")
		leaveDone <- err
	}()
	select {
	case <-leaveReached:
		t.Fatal("a leave reached the Broker while the join's condition held the topic-operation lock")
	case <-time.After(50 * time.Millisecond):
	}

	releaseCondition()
	select {
	case err := <-joinDone:
		if err != nil {
			t.Fatalf("joinIf: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the conditional join never returned")
	}
	select {
	case err := <-leaveDone:
		if err != nil {
			t.Fatalf("leave: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the leave never returned")
	}
	if got := m.list(); len(got) != 0 {
		t.Fatalf("memory after the join and leave = %+v, want empty", got)
	}
}

// TestTopicJoinLeaveFailureNotRemembered checks that a refused join or leave
// leaves the memory and the membership callback untouched.
func TestTopicJoinLeaveFailureNotRemembered(t *testing.T) {
	sock := peerstest.SocketPath(t)
	failure := topicsDetailError(localpb.ErrorCode_ERROR_CODE_INTERNAL, "boom")
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, failure
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return nil, failure
		},
	})
	client := topicsTestClient(t, sock)

	notified := false
	m := newTopicMemory([]Topic{{Name: "a"}}, func(context.Context, []Topic) { notified = true }, nil, nil)

	if _, err := m.join(context.Background(), client, "agent-1", "b", false, ""); err == nil {
		t.Fatal("join with a refused Broker call returned nil error")
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "a"}}) {
		t.Fatalf("memory after refused join = %+v", got)
	}
	if notified {
		t.Fatal("membership was notified after a refused join")
	}

	if _, err := m.leave(context.Background(), client, "agent-1", "a"); err == nil {
		t.Fatal("leave with a refused Broker call returned nil error")
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "a"}}) {
		t.Fatalf("memory after refused leave = %+v", got)
	}
	if notified {
		t.Fatal("membership was notified after a refused leave")
	}
}

// TestTopicRestoreRejoins checks that restore rejoins every remembered topic
// with its declaration and description, one Broker call at a time.
func TestTopicRestoreRejoins(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{"joined"}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	initial := []Topic{
		{Name: "a", Public: true, Description: "da"},
		{Name: "b", Public: false, Description: "db"},
	}
	m := newTopicMemory(initial, nil, nil, nil)
	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	joins := topicsJoinRequests(srv)
	if len(joins) != 2 {
		t.Fatalf("JoinTopic calls = %d, want 2", len(joins))
	}
	for i, want := range initial {
		q := joins[i]
		if q.GetAgentId() != "agent-1" || q.GetName() != want.Name ||
			q.GetIsPublic() != want.Public || q.GetDescription() != want.Description {
			t.Fatalf("join request %d = %+v, want agent-1 %+v", i, q, want)
		}
	}
	if got := m.list(); !reflect.DeepEqual(got, initial) {
		t.Fatalf("memory after restore = %+v, want %+v", got, initial)
	}
}

// TestTopicRestoreSequential checks that restore never has two Broker calls in
// flight at once.
func TestTopicRestoreSequential(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var active, maxActive int32
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			n := atomic.AddInt32(&active, 1)
			defer atomic.AddInt32(&active, -1)
			for {
				m := atomic.LoadInt32(&maxActive)
				if n <= m || atomic.CompareAndSwapInt32(&maxActive, m, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			return &localpb.JoinTopicResponse{}, nil
		},
	})
	client := topicsTestClient(t, sock)

	m := newTopicMemory([]Topic{{Name: "a"}, {Name: "b"}, {Name: "c"}}, nil, nil, nil)
	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	if got := atomic.LoadInt32(&maxActive); got != 1 {
		t.Fatalf("maximum concurrent JoinTopic calls = %d, want 1", got)
	}
}

// TestTopicRestoreDropsPublicDeclaration checks that a refused public
// declaration is retried without it and remembered without it.
func TestTopicRestoreDropsPublicDeclaration(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			if req.GetIsPublic() {
				return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the topic is not public")
			}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	var snapshots [][]Topic
	m := newTopicMemory([]Topic{{Name: "a", Public: true, Description: "d"}}, func(_ context.Context, topics []Topic) {
		snapshots = append(snapshots, topics)
	}, nil, nil)
	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	joins := topicsJoinRequests(srv)
	if len(joins) != 2 {
		t.Fatalf("JoinTopic calls = %d, want the public attempt and the private fallback", len(joins))
	}
	if !joins[0].GetIsPublic() || joins[1].GetIsPublic() {
		t.Fatalf("join requests = %+v, want public then private", joins)
	}
	if joins[0].GetDescription() != "d" || joins[1].GetDescription() != "d" {
		t.Fatalf("join requests lost the description: %+v", joins)
	}
	want := []Topic{{Name: "a", Public: false, Description: "d"}}
	if got := m.list(); !reflect.DeepEqual(got, want) {
		t.Fatalf("memory = %+v, want %+v", got, want)
	}
	if len(snapshots) != 1 || !reflect.DeepEqual(snapshots[0], want) {
		t.Fatalf("membership = %+v, want one snapshot %+v", snapshots, want)
	}
}

// TestTopicRestorePublicFallbackOutcomes checks how a restore handles a refused
// public declaration followed by each outcome of the private retry.
func TestTopicRestorePublicFallbackOutcomes(t *testing.T) {
	tests := []struct {
		name     string
		fallback func(call int32) error
		want     []Topic
		wantWarn bool
	}{
		{
			name: "quota then success",
			fallback: func(call int32) error {
				if call == 1 {
					return topicsQuotaError()
				}
				return nil
			},
			want: []Topic{{Name: "a", Public: false, Description: "d"}},
		},
		{
			name: "not_registered",
			fallback: func(int32) error {
				return topicsDetailError(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED, "registration gone")
			},
			want: []Topic{{Name: "a", Public: true, Description: "d"}},
		},
		{
			name: "definite refusal",
			fallback: func(int32) error {
				return topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "bad topic")
			},
			wantWarn: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			var fallbackCalls int32
			peerstest.Start(t, sock, peerstest.Handlers{
				JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
					if req.GetIsPublic() {
						return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the topic is not public")
					}
					if err := tt.fallback(atomic.AddInt32(&fallbackCalls, 1)); err != nil {
						return nil, err
					}
					return &localpb.JoinTopicResponse{}, nil
				},
			})
			client := topicsTestClient(t, sock)

			logs := &topicsLogHandler{}
			m := newTopicMemory([]Topic{{Name: "a", Public: true, Description: "d"}}, nil, nil, slog.New(logs))
			m.wait = func(context.Context, time.Duration) error { return nil }
			m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

			if got := m.list(); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("memory = %+v, want %+v", got, tt.want)
			}
			if gotWarn := len(logs.warnings()) == 1; gotWarn != tt.wantWarn {
				t.Fatalf("one warning = %v, want %v", gotWarn, tt.wantWarn)
			}
		})
	}
}

// TestTopicRestoreQuotaDefersAndOthersProceed checks that a quota refusal
// defers its topic to a later round while the other topics join, and that the
// waits between rounds stay within the restore bounds.
func TestTopicRestoreQuotaDefersAndOthersProceed(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var slowCalls int32
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			if req.GetName() == "slow" && atomic.AddInt32(&slowCalls, 1) < 3 {
				return nil, topicsQuotaError()
			}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	var waits []time.Duration
	m := newTopicMemory([]Topic{{Name: "slow"}, {Name: "fast"}}, nil, nil, nil)
	m.wait = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}

	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	var slow, fast int
	for _, q := range topicsJoinRequests(srv) {
		switch q.GetName() {
		case "slow":
			slow++
		case "fast":
			fast++
		}
	}
	if slow != 3 || fast != 1 {
		t.Fatalf("JoinTopic calls = slow %d, fast %d; want slow 3, fast 1", slow, fast)
	}
	if len(waits) != 2 {
		t.Fatalf("waits = %v, want two waits between the three rounds", waits)
	}
	for _, d := range waits {
		if d < topicRestoreBackoffInitial || d > topicRestoreBackoffMax {
			t.Fatalf("wait %v outside the restore bounds [%v, %v]", d, topicRestoreBackoffInitial, topicRestoreBackoffMax)
		}
	}
}

// TestTopicRestoreDefiniteRefusalForgetsAndWarns checks that a definite refusal
// removes the topic and logs one warning.
func TestTopicRestoreDefiniteRefusalForgetsAndWarns(t *testing.T) {
	sock := peerstest.SocketPath(t)
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "unknown topic")
		},
	})
	client := topicsTestClient(t, sock)

	logs := &topicsLogHandler{}
	m := newTopicMemory([]Topic{{Name: "a"}}, nil, nil, slog.New(logs))
	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	if got := m.list(); len(got) != 0 {
		t.Fatalf("memory = %+v, want the topic removed", got)
	}
	warnings := logs.warnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0].msg, "dropping") {
		t.Fatalf("warnings = %+v, want one about dropping the topic", warnings)
	}
}

// TestTopicRestoreKeepsTopicOnUncertainEnd checks that not_registered and an
// error without an ErrorDetail stop the round and keep the topic.
func TestTopicRestoreKeepsTopicOnUncertainEnd(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "not_registered",
			err:  topicsDetailError(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED, "registration gone"),
		},
		{
			name: "no detail",
			err:  status.Error(codes.Unavailable, "connection lost"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			srv := peerstest.Start(t, sock, peerstest.Handlers{
				JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
					return nil, tt.err
				},
			})
			client := topicsTestClient(t, sock)

			memory := []Topic{{Name: "a"}, {Name: "b"}}
			m := newTopicMemory(memory, nil, nil, nil)
			m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

			if got := m.list(); !reflect.DeepEqual(got, memory) {
				t.Fatalf("memory = %+v, want %+v", got, memory)
			}
			if calls := len(topicsJoinRequests(srv)); calls != 1 {
				t.Fatalf("JoinTopic calls = %d, want the round to stop after the first topic", calls)
			}
		})
	}
}

// TestTopicRestoreWarnsOnceAfterThreeQuotaRefusals checks that the restore logs
// one warning after three consecutive quota refusals of a topic.
func TestTopicRestoreWarnsOnceAfterThreeQuotaRefusals(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var calls int32
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			atomic.AddInt32(&calls, 1)
			return nil, topicsQuotaError()
		},
	})
	client := topicsTestClient(t, sock)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logs := &topicsLogHandler{}
	m := newTopicMemory([]Topic{{Name: "a"}}, nil, nil, slog.New(logs))
	waited := 0
	m.wait = func(context.Context, time.Duration) error {
		waited++
		if waited == 3 {
			cancel()
		}
		return nil
	}

	m.restore(ctx, client, "agent-1", topicNames(m.list()))

	warnings := logs.warnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0].msg, "quota") {
		t.Fatalf("warnings = %+v, want exactly one about quota", warnings)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("JoinTopic calls = %d, want 3", got)
	}
}

// TestTopicRestoreContextCancel checks that ctx cancellation ends a restore
// that is waiting on the Broker and keeps the topic.
func TestTopicRestoreContextCancel(t *testing.T) {
	sock := peerstest.SocketPath(t)
	entered := make(chan struct{})
	var once sync.Once
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(ctx context.Context, _ *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			once.Do(func() { close(entered) })
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	client := topicsTestClient(t, sock)

	memory := []Topic{{Name: "a"}}
	m := newTopicMemory(memory, nil, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.restore(ctx, client, "agent-1", topicNames(m.list()))
	}()

	<-entered
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("restore did not end after its context was cancelled")
	}
	if got := m.list(); !reflect.DeepEqual(got, memory) {
		t.Fatalf("memory = %+v, want %+v", got, memory)
	}
}

// TestTopicRestoreLeaveDuringRound checks that a leave during a restoring round
// is not undone by the round.
func TestTopicRestoreLeaveDuringRound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	bEntered := make(chan struct{})
	releaseB := make(chan struct{})
	var once sync.Once
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			if req.GetName() == "b" {
				once.Do(func() { close(bEntered) })
				<-releaseB
			}
			return &localpb.JoinTopicResponse{}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	client := topicsTestClient(t, sock)

	m := newTopicMemory([]Topic{{Name: "a"}, {Name: "b"}}, nil, nil, nil)
	restoreDone := make(chan struct{})
	go func() {
		defer close(restoreDone)
		m.restore(context.Background(), client, "agent-1", topicNames(m.list()))
	}()
	<-bEntered

	leaveDone := make(chan error, 1)
	go func() {
		_, err := m.leave(context.Background(), client, "agent-1", "b")
		leaveDone <- err
	}()
	close(releaseB)

	<-restoreDone
	if err := <-leaveDone; err != nil {
		t.Fatalf("leave: %v", err)
	}
	for _, topic := range m.list() {
		if topic.Name == "b" {
			t.Fatal("the restore rejoined b after a leave removed it")
		}
	}
}

// TestTopicRestoreOnDroppedReport checks that each topic restoration removes on
// a definite refusal is reported to OnDropped with the Broker's error, before
// OnMembership reports the removal.
func TestTopicRestoreOnDroppedReport(t *testing.T) {
	sock := peerstest.SocketPath(t)
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			if req.GetName() == "t1" {
				return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "unknown topic")
			}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	var events, dropped []string
	m := newTopicMemory([]Topic{{Name: "t1"}, {Name: "t2"}},
		func(_ context.Context, topics []Topic) {
			events = append(events, "membership:"+strings.Join(topicNames(topics), ","))
		},
		func(name string, err error) {
			events = append(events, "dropped:"+name)
			dropped = append(dropped, name)
			d := topicErrorDetail(err)
			if d == nil {
				t.Errorf("OnDropped error %v carries no ErrorDetail", err)
				return
			}
			if d.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT || d.GetMessage() != "unknown topic" {
				t.Errorf("OnDropped error = %v %q, want invalid_argument unknown topic", d.GetCode(), d.GetMessage())
			}
		},
		nil)

	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	if !reflect.DeepEqual(dropped, []string{"t1"}) {
		t.Fatalf("OnDropped names = %v, want t1", dropped)
	}
	if want := []string{"dropped:t1", "membership:t2"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

// TestTopicRestoreOnDroppedErrorIsSDKError checks that OnDropped receives the
// Broker's refusal as an *Error carrying its code and text and matching the
// code's sentinel, for a refused non-public topic and for a public topic
// refused with and then without its declaration.
func TestTopicRestoreOnDroppedErrorIsSDKError(t *testing.T) {
	tests := []struct {
		name  string
		topic Topic
		join  func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error)
	}{
		{
			name:  "non-public topic",
			topic: Topic{Name: "t1"},
			join: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "unknown topic")
			},
		},
		{
			name:  "public topic refused with and without its declaration",
			topic: Topic{Name: "t1", Public: true, Description: "d"},
			join: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				message := "unknown topic"
				if req.GetIsPublic() {
					message = "the topic is no longer public"
				}
				return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, message)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			peerstest.Start(t, sock, peerstest.Handlers{JoinTopic: tt.join})
			client := topicsTestClient(t, sock)

			var droppedErr error
			m := newTopicMemory([]Topic{tt.topic}, nil, func(_ string, err error) { droppedErr = err }, nil)
			m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

			var sdkErr *Error
			if !errors.As(droppedErr, &sdkErr) {
				t.Fatalf("OnDropped error = %T %v, want *peers.Error", droppedErr, droppedErr)
			}
			if sdkErr.Code != CodeInvalidArgument || sdkErr.Message != "unknown topic" {
				t.Errorf("OnDropped error = %v %q, want invalid_argument unknown topic", sdkErr.Code, sdkErr.Message)
			}
			if !errors.Is(droppedErr, ErrInvalidArgument) {
				t.Errorf("OnDropped error %v does not match ErrInvalidArgument", droppedErr)
			}
		})
	}
}

// TestTopicRestoreOnDroppedSecondRefusal checks that a public topic refused
// with its declaration and then without it is reported with the second
// refusal's error.
func TestTopicRestoreOnDroppedSecondRefusal(t *testing.T) {
	sock := peerstest.SocketPath(t)
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			message := "unknown topic"
			if req.GetIsPublic() {
				message = "the topic is no longer public"
			}
			return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, message)
		},
	})
	client := topicsTestClient(t, sock)

	var events []string
	var droppedErr error
	m := newTopicMemory([]Topic{{Name: "a", Public: true, Description: "d"}},
		func(_ context.Context, topics []Topic) {
			events = append(events, "membership:"+strings.Join(topicNames(topics), ","))
		},
		func(name string, err error) {
			events = append(events, "dropped:"+name)
			droppedErr = err
		},
		nil)

	m.restore(context.Background(), client, "agent-1", topicNames(m.list()))

	if want := []string{"dropped:a", "membership:"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("hook calls = %v, want %v", events, want)
	}
	if d := topicErrorDetail(droppedErr); d == nil || d.GetMessage() != "unknown topic" {
		t.Fatalf("OnDropped error = %v, want the second refusal's detail", droppedErr)
	}
	if got := m.list(); len(got) != 0 {
		t.Fatalf("memory = %+v, want the topic removed", got)
	}
}

// TestTopicRestoreOnDroppedOnlyForDefiniteRefusals checks that OnDropped is not
// called for a quota deferral, not_registered, an error without ErrorDetail or a
// successful retry without the declaration.
func TestTopicRestoreOnDroppedOnlyForDefiniteRefusals(t *testing.T) {
	tests := []struct {
		name string
		join func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error)
	}{
		{
			name: "quota deferral",
			join: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, topicsQuotaError()
			},
		},
		{
			name: "not_registered",
			join: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED, "registration gone")
			},
		},
		{
			name: "no detail",
			join: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return nil, status.Error(codes.Unavailable, "connection lost")
			},
		},
		{
			name: "successful retry without the declaration",
			join: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if req.GetIsPublic() {
					return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the topic is no longer public")
				}
				return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
			},
		},
		{
			name: "retry meets quota",
			join: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if req.GetIsPublic() {
					return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the topic is no longer public")
				}
				return nil, topicsQuotaError()
			},
		},
		{
			name: "retry meets not_registered",
			join: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if req.GetIsPublic() {
					return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the topic is no longer public")
				}
				return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED, "registration gone")
			},
		},
		{
			name: "retry has no detail",
			join: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if req.GetIsPublic() {
					return nil, topicsDetailError(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the topic is no longer public")
				}
				return nil, status.Error(codes.Unavailable, "connection lost")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			peerstest.Start(t, sock, peerstest.Handlers{JoinTopic: tt.join})
			client := topicsTestClient(t, sock)

			called := false
			m := newTopicMemory([]Topic{{Name: "a", Public: true}}, nil, func(string, error) { called = true }, nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m.wait = func(ctx context.Context, _ time.Duration) error {
				cancel()
				return ctx.Err()
			}
			m.restore(ctx, client, "agent-1", topicNames(m.list()))

			if called {
				t.Fatal("OnDropped was called for a topic the restore kept")
			}
		})
	}
}

// TestTopicRestoreBackoffSequence checks the waits between restoring rounds
// item by item: 250 ms, 500 ms, 1 s and so on up to the 30 s cap, each jittered
// within [d/2, 3d/2) before being clamped to the restore bounds.
func TestTopicRestoreBackoffSequence(t *testing.T) {
	sock := peerstest.SocketPath(t)
	peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return nil, topicsQuotaError()
		},
	})
	client := topicsTestClient(t, sock)

	bases := []time.Duration{
		topicRestoreBackoffInitial, 500 * time.Millisecond, time.Second,
		2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
		topicRestoreBackoffMax,
	}
	d := topicRestoreBackoffInitial
	for i, want := range bases {
		if d != want {
			t.Fatalf("backoff[%d] = %v, want %v", i, d, want)
		}
		d = nextTopicRestoreBackoff(d)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	var waits []time.Duration
	m := newTopicMemory([]Topic{{Name: "slow"}}, nil, nil, nil)
	m.wait = func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		waits = append(waits, d)
		last := len(waits) >= len(bases)
		mu.Unlock()
		if last {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	m.restore(ctx, client, "agent-1", topicNames(m.list()))

	mu.Lock()
	got := append([]time.Duration(nil), waits...)
	mu.Unlock()
	if len(got) != len(bases) {
		t.Fatalf("waits = %v, want %d waits", got, len(bases))
	}
	for i, base := range bases {
		lower := base / 2
		if lower < topicRestoreBackoffInitial {
			lower = topicRestoreBackoffInitial
		}
		upper := 3 * base / 2
		if upper > topicRestoreBackoffMax {
			upper = topicRestoreBackoffMax
		}
		w := got[i]
		if w < lower || w > upper {
			t.Fatalf("wait[%d] = %v, want within [%v, %v] for base %v", i, w, lower, upper, base)
		}
		if 3*base/2 < topicRestoreBackoffMax && w >= 3*base/2 {
			t.Fatalf("wait[%d] = %v, want below %v for base %v", i, w, 3*base/2, base)
		}
	}
}

// TestTopicLeaveJoinedSkipsUnheldAndSortsWhenEmpty checks that leaveJoined
// calls the Broker only for names the memory holds, returns its topic list,
// and with nothing to leave returns the sorted memory names without a call.
func TestTopicLeaveJoinedSkipsUnheldAndSortsWhenEmpty(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		LeaveTopic: func(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{Topics: []string{"b"}}, nil
		},
	})
	client := topicsTestClient(t, sock)

	var snapshots [][]Topic
	m := newTopicMemory([]Topic{{Name: "b"}, {Name: "a"}}, func(_ context.Context, topics []Topic) {
		snapshots = append(snapshots, topics)
	}, nil, nil)

	topics, err := m.leaveJoined(context.Background(), client, "agent-1", []string{"x", "y"})
	if err != nil {
		t.Fatalf("leaveJoined with nothing to leave: %v", err)
	}
	if want := []string{"a", "b"}; !reflect.DeepEqual(topics, want) {
		t.Fatalf("topics with nothing to leave = %v, want the sorted memory names %v", topics, want)
	}
	if got := len(topicsLeaveRequests(srv)); got != 0 {
		t.Fatalf("LeaveTopic calls with nothing to leave = %d, want 0", got)
	}
	if len(snapshots) != 0 {
		t.Fatalf("membership with nothing to leave = %+v, want none", snapshots)
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "b"}, {Name: "a"}}) {
		t.Fatalf("memory with nothing to leave = %+v, want both topics", got)
	}

	topics, err = m.leaveJoined(context.Background(), client, "agent-1", []string{"x", "a"})
	if err != nil {
		t.Fatalf("leaveJoined: %v", err)
	}
	if want := []string{"b"}; !reflect.DeepEqual(topics, want) {
		t.Fatalf("topics after the leave = %v, want the Broker's list %v", topics, want)
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "b"}}) {
		t.Fatalf("memory after the leave = %+v, want b only", got)
	}
	if len(snapshots) != 1 || !reflect.DeepEqual(snapshots[0], []Topic{{Name: "b"}}) {
		t.Fatalf("membership after the leave = %+v, want one snapshot with b", snapshots)
	}
	leaves := topicsLeaveRequests(srv)
	if len(leaves) != 1 || leaves[0].GetAgentId() != "agent-1" || leaves[0].GetName() != "a" {
		t.Fatalf("LeaveTopic calls = %+v, want one for agent-1 a", leaves)
	}
}

// TestTopicLeaveJoinedRefusedKeepsMemory checks that a refused first leave
// returns the Broker's error unchanged and leaves the memory and the
// membership callback untouched.
func TestTopicLeaveJoinedRefusedKeepsMemory(t *testing.T) {
	sock := peerstest.SocketPath(t)
	failure := topicsDetailError(localpb.ErrorCode_ERROR_CODE_INTERNAL, "boom")
	peerstest.Start(t, sock, peerstest.Handlers{
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return nil, failure
		},
	})
	client := topicsTestClient(t, sock)

	notified := false
	m := newTopicMemory([]Topic{{Name: "a"}}, func(context.Context, []Topic) { notified = true }, nil, nil)

	_, err := m.leaveJoined(context.Background(), client, "agent-1", []string{"a"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("leaveJoined error = %v, want the Broker's refusal", err)
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "a"}}) {
		t.Fatalf("memory after a refused leave = %+v, want a kept", got)
	}
	if notified {
		t.Fatal("membership was notified after a refused leave")
	}
}

// TestTopicLeaveJoinedFailureKeepsEarlierLeaves checks that a later refused
// leave stops the call and keeps the leaves it made before it.
func TestTopicLeaveJoinedFailureKeepsEarlierLeaves(t *testing.T) {
	sock := peerstest.SocketPath(t)
	failure := topicsDetailError(localpb.ErrorCode_ERROR_CODE_INTERNAL, "boom")
	peerstest.Start(t, sock, peerstest.Handlers{
		LeaveTopic: func(_ context.Context, req *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			if req.GetName() == "a" {
				return &localpb.LeaveTopicResponse{Topics: []string{"b"}}, nil
			}
			return nil, failure
		},
	})
	client := topicsTestClient(t, sock)

	var snapshots [][]Topic
	m := newTopicMemory([]Topic{{Name: "a"}, {Name: "b"}}, func(_ context.Context, topics []Topic) {
		snapshots = append(snapshots, topics)
	}, nil, nil)

	_, err := m.leaveJoined(context.Background(), client, "agent-1", []string{"a", "b"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("leaveJoined error = %v, want the Broker's refusal", err)
	}
	if got := m.list(); !reflect.DeepEqual(got, []Topic{{Name: "b"}}) {
		t.Fatalf("memory after the refused second leave = %+v, want only b", got)
	}
	if len(snapshots) != 1 || !reflect.DeepEqual(snapshots[0], []Topic{{Name: "b"}}) {
		t.Fatalf("membership after the refused second leave = %+v, want one snapshot with b", snapshots)
	}
}

// TestTopicMemoryReplace checks that replace swaps the full topic list without
// notifying membership and copies the given slice.
func TestTopicMemoryReplace(t *testing.T) {
	var notifications int
	m := newTopicMemory([]Topic{{Name: "old"}}, func(context.Context, []Topic) {
		notifications++
	}, nil, nil)

	topics := []Topic{
		{Name: "a", Public: true, Description: "first"},
		{Name: "b"},
	}
	m.replace(topics)
	want := []Topic{
		{Name: "a", Public: true, Description: "first"},
		{Name: "b"},
	}
	if got := m.list(); !reflect.DeepEqual(got, want) {
		t.Fatalf("memory after replace = %+v, want %+v", got, want)
	}
	topics[0].Name = "changed"
	if got := m.list(); !reflect.DeepEqual(got, want) {
		t.Fatalf("replace kept the caller's slice: %+v", got)
	}
	if notifications != 0 {
		t.Fatalf("replace notified membership %d times, want 0", notifications)
	}
}

// TestSessionBoundTopicCallsRefuseEmptyName checks that Join, JoinIf and Leave
// of a session-bound agent refuse an empty topic name locally, before any
// Broker call (REQ-sdk-008).
func TestSessionBoundTopicCallsRefuseEmptyName(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var topicCalls atomic.Int32
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			topicCalls.Add(1)
			return &localpb.JoinTopicResponse{}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			topicCalls.Add(1)
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	c := newFakeClient(t, srv.Path(), fastWait)
	h := &testHandler{}
	r := register(t, c, AgentOptions{
		Name:     "bot",
		StableID: "room-7",
		Session:  func(context.Context) SessionReport { return sessionTestValidReport() },
	}, h)
	t.Cleanup(r.Close)
	conn := nextAgent(t, srv)
	if err := conn.Complete("agent-1", "bot@hostB", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	wantLastState(t, h, func(st State) bool { return st.Phase == Registered }, "the registered state")

	calls := []struct {
		name string
		call func() error
	}{
		{"Join", func() error {
			_, err := r.Join(context.Background(), Topic{})
			return err
		}},
		{"JoinIf", func() error {
			_, err := r.JoinIf(context.Background(), Topic{}, func() bool { return true })
			return err
		}},
		{"Leave", func() error {
			_, err := r.Leave(context.Background(), "")
			return err
		}},
	}
	const noTopicNameText = "this agent has no default topic; pass a topic name"
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			assertSessionLocalError(t, err, noTopicNameText)
		})
	}
	if got := topicCalls.Load(); got != 0 {
		t.Fatalf("topic calls reached the Broker: %d", got)
	}
}
