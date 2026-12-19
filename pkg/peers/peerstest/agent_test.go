package peerstest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func agentStream(t *testing.T, cc *grpc.ClientConn) localpb.Local_RegisterAgentClient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream, err := localpb.NewLocalClient(cc).RegisterAgent(ctx)
	if err != nil {
		t.Fatalf("RegisterAgent: %v", err)
	}
	return stream
}

func sendRegistration(t *testing.T, stream localpb.Local_RegisterAgentClient, reg *localpb.Registration) *localpb.AgentUp {
	t.Helper()
	up := &localpb.AgentUp{Event: &localpb.AgentUp_Registration{Registration: reg}}
	if err := stream.Send(up); err != nil {
		t.Fatalf("sending the registration: %v", err)
	}
	return up
}

func recvAgent(t *testing.T, stream localpb.Local_RegisterAgentClient) (*localpb.AgentDown, error) {
	t.Helper()
	type result struct {
		ev  *localpb.AgentDown
		err error
	}
	ch := make(chan result, 1)
	go func() {
		ev, err := stream.Recv()
		ch <- result{ev: ev, err: err}
	}()
	select {
	case r := <-ch:
		return r.ev, r.err
	case <-time.After(eventTimeout):
		t.Fatal("timed out receiving a RegisterAgent frame")
		return nil, nil
	}
}

func recvAgentError(t *testing.T, stream localpb.Local_RegisterAgentClient) error {
	t.Helper()
	ev, err := recvAgent(t, stream)
	if err == nil {
		t.Fatalf("received %v, want an error", ev)
	}
	return err
}

// TestNextAgentReturnsFirstFrame checks that NextAgent returns the stream with
// the first frame as sent and that Calls records it as a RegisterAgent call.
func TestNextAgentReturnsFirstFrame(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))

	reg := &localpb.Registration{Name: "alice", StableId: "stable-1", InboxSocketPath: "/tmp/inbox.sock"}
	first := sendRegistration(t, stream, reg)

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	if !proto.Equal(conn.First, first) {
		t.Fatalf("First = %v, want %v", conn.First, first)
	}

	var found bool
	for _, call := range s.Calls() {
		if call.Method != "RegisterAgent" {
			continue
		}
		up, ok := call.Request.(*localpb.AgentUp)
		if ok && proto.Equal(up, first) {
			found = true
		}
	}
	if !found {
		t.Fatalf("Calls = %v, want the RegisterAgent first frame", s.Calls())
	}
}

// TestNextAgentReturnsStreamsInArrivalOrder checks that NextAgent hands out
// streams in the order their first frames arrive.
func TestNextAgentReturnsStreamsInArrivalOrder(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	cc := dial(t, path)
	first := agentStream(t, cc)
	second := agentStream(t, cc)

	ctx, cancel := waitContext(t)
	defer cancel()

	sendRegistration(t, first, &localpb.Registration{Name: "first"})
	conn1, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent first: %v", err)
	}
	sendRegistration(t, second, &localpb.Registration{Name: "second"})
	conn2, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent second: %v", err)
	}
	if got, want := conn1.First.GetRegistration().GetName(), "first"; got != want {
		t.Fatalf("first stream name = %q, want %q", got, want)
	}
	if got, want := conn2.First.GetRegistration().GetName(), "second"; got != want {
		t.Fatalf("second stream name = %q, want %q", got, want)
	}
}

// TestAgentRecvReturnsLaterFrames checks that Recv returns the client's later
// frames in order and io.EOF after the client closes its sending side.
func TestAgentRecvReturnsLaterFrames(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	name := &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: "bob"}}}
	statusUp := &localpb.AgentUp{Event: &localpb.AgentUp_StatusReport{StatusReport: &localpb.StatusReport{Status: localpb.AgentStatus_AGENT_STATUS_BUSY}}}
	if err := stream.Send(name); err != nil {
		t.Fatalf("sending the name report: %v", err)
	}
	if err := stream.Send(statusUp); err != nil {
		t.Fatalf("sending the status report: %v", err)
	}

	got1, err := conn.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv first: %v", err)
	}
	if !proto.Equal(got1, name) {
		t.Fatalf("Recv first = %v, want %v", got1, name)
	}
	got2, err := conn.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv second: %v", err)
	}
	if !proto.Equal(got2, statusUp) {
		t.Fatalf("Recv second = %v, want %v", got2, statusUp)
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if _, err := conn.Recv(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv after CloseSend = %v, want io.EOF", err)
	}
}

// TestAgentDownstreamEvents checks that each downstream helper's event reaches
// a RegisterAgent client.
func TestAgentDownstreamEvents(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	steps := []struct {
		name string
		send func() error
		get  func(*localpb.AgentDown) proto.Message
		want proto.Message
	}{
		{
			name: "Complete",
			send: func() error { return conn.Complete("agent-1", "alice@hostB", true) },
			get:  func(ev *localpb.AgentDown) proto.Message { return ev.GetRegistrationComplete() },
			want: &localpb.RegistrationComplete{
				AgentId:          "agent-1",
				AgentAddress:     "alice@hostB",
				AgentSenderField: SenderField("alice@hostB", "alice@hostB"),
				AutoJoin:         true,
			},
		},
		{
			name: "CompleteWithSender",
			send: func() error {
				return conn.CompleteWithSender("agent-2", "alice@hostB", "alice [1]@ff", "alice@hostB#111111111111", false)
			},
			get: func(ev *localpb.AgentDown) proto.Message { return ev.GetRegistrationComplete() },
			want: &localpb.RegistrationComplete{
				AgentId:            "agent-2",
				AgentAddress:       "alice@hostB",
				AgentUniqueAddress: "alice [1]@ff",
				AgentSenderField:   "alice@hostB#111111111111",
				AutoJoin:           false,
			},
		},
		{
			name: "NotRegistered",
			send: func() error {
				return conn.NotRegistered(localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED, "degraded")
			},
			get: func(ev *localpb.AgentDown) proto.Message { return ev.GetNotRegistered() },
			want: &localpb.RegistrationProblem{
				Reason: localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED,
				Detail: "degraded",
			},
		},
		{
			name: "Changed",
			send: func() error {
				return conn.Changed(&localpb.AgentChangedEvent{AgentId: "agent-1", AgentAddress: "alice@hostC", PreviousName: "old"})
			},
			get:  func(ev *localpb.AgentDown) proto.Message { return ev.GetAgentChanged() },
			want: &localpb.AgentChangedEvent{AgentId: "agent-1", AgentAddress: "alice@hostC", PreviousName: "old"},
		},
		{
			name: "Deliver",
			send: func() error {
				return conn.Deliver(&localpb.Delivery{DeliveryId: 7, MessageId: "m-1", Sender: "bob@hostB", Text: "hi", TimeLimitMs: 500})
			},
			get:  func(ev *localpb.AgentDown) proto.Message { return ev.GetDelivery() },
			want: &localpb.Delivery{DeliveryId: 7, MessageId: "m-1", Sender: "bob@hostB", Text: "hi", TimeLimitMs: 500},
		},
		{
			name: "Send",
			send: func() error {
				return conn.Send(&localpb.AgentDown{Event: &localpb.AgentDown_Delivery{Delivery: &localpb.Delivery{DeliveryId: 8}}})
			},
			get:  func(ev *localpb.AgentDown) proto.Message { return ev.GetDelivery() },
			want: &localpb.Delivery{DeliveryId: 8},
		},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			if err := step.send(); err != nil {
				t.Fatalf("%s: %v", step.name, err)
			}
			ev, err := recvAgent(t, stream)
			if err != nil {
				t.Fatalf("receiving the %s event: %v", step.name, err)
			}
			if got := step.get(ev); !proto.Equal(got, step.want) {
				t.Fatalf("%s event = %v, want %v", step.name, got, step.want)
			}
		})
	}
}

// TestAgentRefuse checks that Refuse ends the stream with the given code and,
// when a detail is given, exactly that ErrorDetail.
func TestAgentRefuse(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	cc := dial(t, path)

	t.Run("with detail", func(t *testing.T) {
		stream := agentStream(t, cc)
		sendRegistration(t, stream, &localpb.Registration{Name: "alice"})
		ctx, cancel := waitContext(t)
		defer cancel()
		conn, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent: %v", err)
		}

		detail := &localpb.ErrorDetail{Code: localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE, Message: "not visible"}
		conn.Refuse(codes.PermissionDenied, detail)

		err = recvAgentError(t, stream)
		st, ok := status.FromError(err)
		if !ok {
			t.Fatalf("status.FromError(%v) did not recognize a status error", err)
		}
		if st.Code() != codes.PermissionDenied {
			t.Fatalf("code = %v, want %v", st.Code(), codes.PermissionDenied)
		}
		details := st.Details()
		if len(details) != 1 {
			t.Fatalf("details = %v, want exactly one ErrorDetail", details)
		}
		got, ok := details[0].(*localpb.ErrorDetail)
		if !ok {
			t.Fatalf("detail type = %T, want *localpb.ErrorDetail", details[0])
		}
		if !proto.Equal(got, detail) {
			t.Fatalf("detail = %v, want %v", got, detail)
		}
		waitDone(t, conn.Done(), "Done to close after Refuse")
	})

	t.Run("without detail", func(t *testing.T) {
		stream := agentStream(t, cc)
		sendRegistration(t, stream, &localpb.Registration{Name: "alice"})
		ctx, cancel := waitContext(t)
		defer cancel()
		conn, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent: %v", err)
		}

		conn.Refuse(codes.Unimplemented, nil)

		err = recvAgentError(t, stream)
		st, ok := status.FromError(err)
		if !ok {
			t.Fatalf("status.FromError(%v) did not recognize a status error", err)
		}
		if st.Code() != codes.Unimplemented {
			t.Fatalf("code = %v, want %v", st.Code(), codes.Unimplemented)
		}
		if details := st.Details(); len(details) != 0 {
			t.Fatalf("details = %v, want none", details)
		}
		waitDone(t, conn.Done(), "Done to close after Refuse")
	})
}

// TestAgentEndClosesStream checks that End ends the stream with
// codes.Unavailable and closes Done, and that it is safe to call twice.
func TestAgentEndClosesStream(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	conn.End()
	conn.End()

	err = recvAgentError(t, stream)
	if got := status.Code(err); got != codes.Unavailable {
		t.Fatalf("code = %v, want %v", got, codes.Unavailable)
	}
	waitDone(t, conn.Done(), "Done to close after End")
}

// TestStopEndsAgentStreams checks that Stop ends an open RegisterAgent stream
// with codes.Unavailable and closes Done.
func TestStopEndsAgentStreams(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	s.Stop()

	err = recvAgentError(t, stream)
	if got := status.Code(err); got != codes.Unavailable {
		t.Fatalf("code = %v, want %v", got, codes.Unavailable)
	}
	waitDone(t, conn.Done(), "Done to close after Stop")
}

// TestRestartEndsAgentStreams checks that Restart ends an open RegisterAgent
// stream and then serves again on the same path.
func TestRestartEndsAgentStreams(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	s.Restart()

	err = recvAgentError(t, stream)
	if got := status.Code(err); got != codes.Unavailable {
		t.Fatalf("code = %v, want %v", got, codes.Unavailable)
	}
	waitDone(t, conn.Done(), "Done to close after Restart")

	helloCtx, helloCancel := waitContext(t)
	defer helloCancel()
	if _, err := localpb.NewLocalClient(dial(t, path)).Hello(helloCtx, &localpb.HelloRequest{}); err != nil {
		t.Fatalf("Hello after Restart: %v", err)
	}
}

// TestClientCancellingWithUnreadFramesDoesNotHangStop checks that a client
// that ends its stream while the server holds frames the test never took with
// Recv does not wedge the RegisterAgent handler, so Stop returns.
func TestClientCancellingWithUnreadFramesDoesNotHangStop(t *testing.T) {
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := localpb.NewLocalClient(dial(t, path)).RegisterAgent(ctx)
	if err != nil {
		t.Fatalf("RegisterAgent: %v", err)
	}
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	waitCtx, waitCancel := waitContext(t)
	defer waitCancel()
	conn, err := s.NextAgent(waitCtx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	const unread = 64
	for i := range unread {
		up := &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: fmt.Sprintf("name-%d", i)}}}
		if err := stream.Send(up); err != nil {
			t.Fatalf("sending frame %d: %v", i, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn.recvMu.Lock()
		queued := len(conn.recvQueue)
		conn.recvMu.Unlock()
		if queued >= unread {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the reader queued %d of %d unread frames", queued, unread)
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop hung after the client cancelled with unread frames")
	}
	waitDone(t, conn.Done(), "Done to close after the client cancelled and Stop")
}

// TestAgentConnID checks that streams on one client connection share a ConnID
// and streams on different connections do not.
func TestAgentConnID(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	shared := dial(t, path)
	one := agentStream(t, shared)
	two := agentStream(t, shared)
	other := agentStream(t, dial(t, path))

	ctx, cancel := waitContext(t)
	defer cancel()

	sendRegistration(t, one, &localpb.Registration{Name: "one"})
	first, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent one: %v", err)
	}
	sendRegistration(t, two, &localpb.Registration{Name: "two"})
	second, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent two: %v", err)
	}
	sendRegistration(t, other, &localpb.Registration{Name: "other"})
	third, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent other: %v", err)
	}

	if got, want := first.ConnID(), second.ConnID(); got != want {
		t.Fatalf("streams on one connection have ConnID %d and %d, want the same", got, want)
	}
	if got, want := first.ConnID(), third.ConnID(); got == want {
		t.Fatalf("streams on two connections share ConnID %d", got)
	}
}

// TestCompleteWithScanInterval checks that the scan interval is absent for zero
// and sent as given for positive and negative values.
func TestCompleteWithScanInterval(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	cases := []struct {
		name     string
		interval time.Duration
		want     *durationpb.Duration
	}{
		{"zero", 0, nil},
		{"positive", 1500 * time.Millisecond, durationpb.New(1500 * time.Millisecond)},
		{"negative", -1500 * time.Millisecond, durationpb.New(-1500 * time.Millisecond)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := conn.CompleteWithScanInterval("agent-1", "alice@hostB", true, tc.interval); err != nil {
				t.Fatalf("CompleteWithScanInterval: %v", err)
			}
			ev, err := recvAgent(t, stream)
			if err != nil {
				t.Fatalf("receiving the completion: %v", err)
			}
			want := &localpb.RegistrationComplete{
				AgentId:             "agent-1",
				AgentAddress:        "alice@hostB",
				AgentSenderField:    SenderField("alice@hostB", "alice@hostB"),
				AutoJoin:            true,
				SessionScanInterval: tc.want,
			}
			got := ev.GetRegistrationComplete()
			if !proto.Equal(got, want) {
				t.Fatalf("completion = %v, want %v", got, want)
			}
			if tc.interval == 0 && got.GetSessionScanInterval() != nil {
				t.Fatalf("session_scan_interval = %v, want absent", got.GetSessionScanInterval())
			}
		})
	}
}

// TestSendSessionValue checks that a session value reaches the client
// unchanged.
func TestSendSessionValue(t *testing.T) {
	t.Parallel()
	path := SocketPath(t)
	s := Start(t, path, Handlers{})
	stream := agentStream(t, dial(t, path))
	sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

	ctx, cancel := waitContext(t)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}

	v := &localpb.SessionValue{
		SessionId: "S1",
		Name:      "alice",
		Topics: []*localpb.SessionTopic{
			{Name: "t1", IsPublic: true, Description: "first"},
			{Name: "t2"},
		},
		UpdatedAtMs: 1700000000123,
	}
	if err := conn.SendSessionValue(v); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	ev, err := recvAgent(t, stream)
	if err != nil {
		t.Fatalf("receiving the session value: %v", err)
	}
	got := ev.GetSessionValue()
	if got == nil {
		t.Fatalf("event = %v, want a session_value", ev)
	}
	if !proto.Equal(got, v) {
		t.Fatalf("session value = %v, want %v", got, v)
	}
}

// TestSessionReports checks that session reports are recorded in arrival order
// with their memory, without consuming Recv frames, and remain available after
// the stream ends.
func TestSessionReports(t *testing.T) {
	t.Parallel()

	t.Run("order, memory and Recv", func(t *testing.T) {
		path := SocketPath(t)
		s := Start(t, path, Handlers{})
		stream := agentStream(t, dial(t, path))

		first := &localpb.SessionReport{
			Pid:           42,
			StartedAtMs:   1700000000000,
			SessionId:     "S1",
			DefaultTopics: []string{"t0"},
			Memory: &localpb.SessionValue{
				SessionId:   "S0",
				Name:        "alice",
				Topics:      []*localpb.SessionTopic{{Name: "t0", IsPublic: true, Description: "first"}},
				UpdatedAtMs: 100,
			},
		}
		sendRegistration(t, stream, &localpb.Registration{Name: "alice", Session: first})

		ctx, cancel := waitContext(t)
		defer cancel()
		conn, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent: %v", err)
		}

		nameUp := &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: "bob"}}}
		second := &localpb.SessionReport{
			Pid:           42,
			StartedAtMs:   1700000000000,
			SessionId:     "S2",
			ContinuedFrom: "S1",
			Memory: &localpb.SessionValue{
				SessionId:   "S1",
				Name:        "alice",
				Topics:      []*localpb.SessionTopic{{Name: "t1"}, {Name: "t2", IsPublic: true, Description: "second"}},
				UpdatedAtMs: 200,
			},
		}
		third := &localpb.SessionReport{
			Pid:         42,
			StartedAtMs: 1700000000000,
			SessionId:   "S3",
			Memory: &localpb.SessionValue{
				SessionId:   "S2",
				Name:        "alice",
				UpdatedAtMs: 300,
			},
		}
		secondUp := &localpb.AgentUp{Event: &localpb.AgentUp_SessionReport{SessionReport: second}}
		thirdUp := &localpb.AgentUp{Event: &localpb.AgentUp_SessionReport{SessionReport: third}}
		for _, up := range []*localpb.AgentUp{nameUp, secondUp, thirdUp} {
			if err := stream.Send(up); err != nil {
				t.Fatalf("sending %v: %v", up, err)
			}
		}

		want := []*localpb.SessionReport{first, second, third}
		deadline := time.Now().Add(eventTimeout)
		var reports []*localpb.SessionReport
		for {
			reports = conn.SessionReports()
			if len(reports) >= len(want) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("SessionReports has %d reports, want %d", len(reports), len(want))
			}
			time.Sleep(time.Millisecond)
		}
		if len(reports) != len(want) {
			t.Fatalf("SessionReports has %d reports, want %d", len(reports), len(want))
		}
		for i := range want {
			if !proto.Equal(reports[i], want[i]) {
				t.Fatalf("SessionReports[%d] = %v, want %v", i, reports[i], want[i])
			}
			if !proto.Equal(reports[i].GetMemory(), want[i].GetMemory()) {
				t.Fatalf("SessionReports[%d] memory = %v, want %v", i, reports[i].GetMemory(), want[i].GetMemory())
			}
		}

		reports[0].SessionId = "changed"
		reports[0].GetMemory().Name = "changed"
		again := conn.SessionReports()
		if len(again) != len(want) || !proto.Equal(again[0], first) {
			t.Fatalf("SessionReports after mutating a copy = %v, want the original reports", again)
		}

		for i, up := range []*localpb.AgentUp{nameUp, secondUp, thirdUp} {
			got, err := conn.Recv(ctx)
			if err != nil {
				t.Fatalf("Recv %d: %v", i, err)
			}
			if !proto.Equal(got, up) {
				t.Fatalf("Recv %d = %v, want %v", i, got, up)
			}
			if report := got.GetSessionReport(); report != nil {
				report.SessionId = "changed through Recv"
				if report.GetMemory() != nil {
					report.GetMemory().Name = "changed through Recv"
				}
				for j, r := range conn.SessionReports() {
					if !proto.Equal(r, want[j]) {
						t.Fatalf("SessionReports after mutating a Recv frame [%d] = %v, want %v", j, r, want[j])
					}
				}
			}
		}

		conn.End()
		waitDone(t, conn.Done(), "Done to close after End")
		after := conn.SessionReports()
		if len(after) != len(want) {
			t.Fatalf("SessionReports after the stream ended has %d reports, want %d", len(after), len(want))
		}
		for i := range want {
			if !proto.Equal(after[i], want[i]) {
				t.Fatalf("SessionReports after the stream ended [%d] = %v, want %v", i, after[i], want[i])
			}
		}
	})

	t.Run("recorded without Recv", func(t *testing.T) {
		path := SocketPath(t)
		s := Start(t, path, Handlers{})
		stream := agentStream(t, dial(t, path))
		sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

		ctx, cancel := waitContext(t)
		defer cancel()
		conn, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent: %v", err)
		}

		const names = 17
		sent := make([]*localpb.AgentUp, 0, names+1)
		for i := range names {
			up := &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: fmt.Sprintf("name-%d", i)}}}
			if err := stream.Send(up); err != nil {
				t.Fatalf("sending name report %d: %v", i, err)
			}
			sent = append(sent, up)
		}
		report := &localpb.SessionReport{
			Pid:         42,
			StartedAtMs: 1700000000000,
			SessionId:   "S1",
			Memory: &localpb.SessionValue{
				SessionId:   "S0",
				Name:        "alice",
				UpdatedAtMs: 100,
			},
		}
		reportUp := &localpb.AgentUp{Event: &localpb.AgentUp_SessionReport{SessionReport: report}}
		if err := stream.Send(reportUp); err != nil {
			t.Fatalf("sending the session report: %v", err)
		}
		sent = append(sent, reportUp)

		deadline := time.Now().Add(eventTimeout)
		for {
			reports := conn.SessionReports()
			if len(reports) > 0 {
				if len(reports) != 1 || !proto.Equal(reports[0], report) {
					t.Fatalf("SessionReports = %v, want [%v]", reports, report)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the session report sent after 17 name reports was not recorded without Recv")
			}
			time.Sleep(time.Millisecond)
		}

		for i, up := range sent {
			got, err := conn.Recv(ctx)
			if err != nil {
				t.Fatalf("Recv %d: %v", i, err)
			}
			if !proto.Equal(got, up) {
				t.Fatalf("Recv %d = %v, want %v", i, got, up)
			}
		}
	})

	t.Run("registration without report", func(t *testing.T) {
		path := SocketPath(t)
		s := Start(t, path, Handlers{})
		stream := agentStream(t, dial(t, path))
		sendRegistration(t, stream, &localpb.Registration{Name: "alice"})

		ctx, cancel := waitContext(t)
		defer cancel()
		conn, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent: %v", err)
		}
		if got := conn.SessionReports(); len(got) != 0 {
			t.Fatalf("SessionReports = %v, want none", got)
		}

		nameUp := &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: "bob"}}}
		if err := stream.Send(nameUp); err != nil {
			t.Fatalf("sending the name report: %v", err)
		}
		if _, err := conn.Recv(ctx); err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if got := conn.SessionReports(); len(got) != 0 {
			t.Fatalf("SessionReports after a frame without a report = %v, want none", got)
		}
	})

	t.Run("concurrent callers", func(t *testing.T) {
		path := SocketPath(t)
		s := Start(t, path, Handlers{})
		stream := agentStream(t, dial(t, path))
		first := &localpb.SessionReport{Pid: 1, StartedAtMs: 1000, SessionId: "S0"}
		sendRegistration(t, stream, &localpb.Registration{Name: "alice", Session: first})

		ctx, cancel := waitContext(t)
		defer cancel()
		conn, err := s.NextAgent(ctx)
		if err != nil {
			t.Fatalf("NextAgent: %v", err)
		}

		second := &localpb.SessionReport{Pid: 1, StartedAtMs: 1000, SessionId: "S1", ContinuedFrom: "S0"}
		const readers = 8
		const rounds = 100
		start := make(chan struct{})
		errCh := make(chan error, readers)
		var wg sync.WaitGroup
		for range readers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range rounds {
					got := conn.SessionReports()
					if len(got) == 0 {
						errCh <- errors.New("SessionReports returned no reports")
						return
					}
					if got[0].GetSessionId() != "S0" {
						errCh <- fmt.Errorf("first report = %q, want S0", got[0].GetSessionId())
						return
					}
					if len(got) > 2 || (len(got) == 2 && got[1].GetSessionId() != "S1") {
						errCh <- fmt.Errorf("SessionReports = %v, want [S0] or [S0 S1]", got)
						return
					}
				}
			}()
		}
		close(start)
		if err := stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_SessionReport{SessionReport: second}}); err != nil {
			t.Fatalf("sending the session report: %v", err)
		}
		deadline := time.Now().Add(eventTimeout)
		for len(conn.SessionReports()) < 2 {
			if time.Now().After(deadline) {
				t.Fatal("the session report was not recorded")
			}
			time.Sleep(time.Millisecond)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		got := conn.SessionReports()
		if len(got) != 2 || !proto.Equal(got[0], first) || !proto.Equal(got[1], second) {
			t.Fatalf("SessionReports = %v, want [%v %v]", got, first, second)
		}
	})
}
