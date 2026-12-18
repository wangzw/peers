package peerstest

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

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

// TestClientCancellingWithFullRecvBufferDoesNotHangStop checks that a client
// that ends its stream while the server holds a full buffer of unread frames
// does not wedge the RegisterAgent handler, so Stop returns.
func TestClientCancellingWithFullRecvBufferDoesNotHangStop(t *testing.T) {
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

	for i := range agentRecvBuffer {
		up := &localpb.AgentUp{Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: "name-" + string(rune('a'+i))}}}
		if err := stream.Send(up); err != nil {
			t.Fatalf("sending frame %d: %v", i, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(conn.recvCh) < cap(conn.recvCh) {
		if time.Now().After(deadline) {
			t.Fatal("the reader did not fill its buffer")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	// Wait for the handler to take the client-cancelled branch before Stop can
	// end the stream through c.end, which would let it return without waiting
	// for the reader and mask the deadlock this test checks for.
	select {
	case <-conn.clientEnded:
	case <-time.After(2 * time.Second):
		t.Fatal("the handler did not take the client-cancelled branch")
	}

	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop hung after the client cancelled with a full receive buffer")
	}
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
