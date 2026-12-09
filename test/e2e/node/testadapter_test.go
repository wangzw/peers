package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/envelope"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

const testAdapterWait = 5 * time.Second

func discardTestLog() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func startTestAdapter(t *testing.T, path string) *TestAdapter {
	t.Helper()
	set := NewTestAdapters(TestAdapterSpec{BrokerSocket: path}, discardTestLog())
	t.Cleanup(set.Close)
	id := set.Start(TestAdapterSpec{})
	if id == "" {
		t.Fatal("Start returned an empty adapter ID")
	}
	a, err := set.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	return a
}

func nextAdapterStream(t *testing.T, s *fakelocal.Server) *fakelocal.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testAdapterWait)
	defer cancel()
	conn, err := s.NextAgent(ctx)
	if err != nil {
		t.Fatalf("NextAgent: %v", err)
	}
	return conn
}

func openRegisteredAdapter(t *testing.T, a *TestAdapter, s *fakelocal.Server, spec AdapterAgentSpec, agentID, address string) (string, *fakelocal.AgentConn) {
	t.Helper()
	handle, err := a.Open(spec)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	conn := nextAdapterStream(t, s)
	if err := conn.Complete(agentID, address, true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	state, ok, err := a.WaitState(handle, AdapterStateMatch{Phase: "registered"}, testAdapterWait)
	if err != nil || !ok {
		t.Fatalf("WaitState registered = %+v, %v, %v", state, ok, err)
	}
	return handle, conn
}

func recvAdapterUp(t *testing.T, c *fakelocal.AgentConn) *localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testAdapterWait)
	defer cancel()
	up, err := c.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	return up
}

func recvDeliveryReport(t *testing.T, c *fakelocal.AgentConn) *localpb.DeliveryReport {
	t.Helper()
	rep := recvAdapterUp(t, c).GetDeliveryReport()
	if rep == nil {
		t.Fatalf("frame is not a delivery report")
	}
	return rep
}

func waitAdapterState(t *testing.T, a *TestAdapter, handle, what string, cond func(AdapterState) bool) AdapterState {
	t.Helper()
	deadline := time.Now().Add(testAdapterWait)
	for {
		state, err := a.State(handle)
		if err != nil {
			t.Fatalf("State: %v", err)
		}
		if cond(state) {
			return state
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; latest state %+v", what, state)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitDeliveryOutcome(t *testing.T, a *TestAdapter, handle string, index int, want string) AdapterDelivery {
	t.Helper()
	deadline := time.Now().Add(testAdapterWait)
	for {
		got, err := a.Deliveries(handle, 0, 0)
		if err != nil {
			t.Fatalf("Deliveries: %v", err)
		}
		if index < len(got.Deliveries) && got.Deliveries[index].Outcome == want {
			return got.Deliveries[index]
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for delivery %d outcome %q; deliveries %+v", index, want, got.Deliveries)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testAdapterWait):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func findCall(calls []fakelocal.Call, method string) (fakelocal.Call, bool) {
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == method {
			return calls[i], true
		}
	}
	return fakelocal.Call{}, false
}

func hasCall(calls []fakelocal.Call, method string) bool {
	_, ok := findCall(calls, method)
	return ok
}

func statusValue(s localpb.AgentStatus) *localpb.AgentStatus { return &s }

func completeDelivery(id uint64, text string, timeLimitMS uint32) *localpb.Delivery {
	return &localpb.Delivery{
		DeliveryId:  id,
		MessageId:   "msg-" + text,
		Sender:      "alice@hostB",
		Text:        text,
		TimeLimitMs: timeLimitMS,
	}
}

// TestTestAdapterOpenSendsStatement checks that Open sends the name, stable
// identifier, an empty inbox socket path and the status, absent for an empty
// status.
func TestTestAdapterOpenSendsStatement(t *testing.T) {
	cases := []struct {
		name    string
		status  string
		want    *localpb.AgentStatus
		present bool
	}{
		{name: "without status", status: ""},
		{name: "idle", status: "idle", want: statusValue(localpb.AgentStatus_AGENT_STATUS_IDLE), present: true},
		{name: "busy", status: "busy", want: statusValue(localpb.AgentStatus_AGENT_STATUS_BUSY), present: true},
		{name: "waiting", status: "waiting", want: statusValue(localpb.AgentStatus_AGENT_STATUS_WAITING), present: true},
		{name: "shell", status: "shell", want: statusValue(localpb.AgentStatus_AGENT_STATUS_SHELL), present: true},
		{name: "unspecified", status: "unspecified", want: statusValue(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED), present: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := fakelocal.SocketPath(t)
			s := fakelocal.Start(t, path, fakelocal.Handlers{})
			a := startTestAdapter(t, path)
			if _, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7", Status: tc.status}); err != nil {
				t.Fatalf("Open: %v", err)
			}
			reg := nextAdapterStream(t, s).First.GetRegistration()
			if reg == nil {
				t.Fatal("first frame carries no registration")
			}
			if reg.GetName() != "bot" || reg.GetStableId() != "room-7" {
				t.Errorf("registration = %+v, want name bot and stable room-7", reg)
			}
			if reg.GetInboxSocketPath() != "" {
				t.Errorf("inbox socket path = %q, want the plain form", reg.GetInboxSocketPath())
			}
			if tc.present {
				if reg.Status == nil || reg.GetStatus() != *tc.want {
					t.Errorf("status = %v, want present %v", reg.Status, *tc.want)
				}
			} else if reg.Status != nil {
				t.Errorf("status = %v, want absent", reg.Status)
			}
		})
	}
}

// TestTestAdapterStateFollowsRegistration checks the states the runtime
// reports for registration, refusals, a degraded Broker and a lost stream.
func TestTestAdapterStateFollowsRegistration(t *testing.T) {
	t.Run("registered", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, _ := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")
		state, err := a.State(handle)
		if err != nil {
			t.Fatalf("State: %v", err)
		}
		if state.AgentID != "agent-1" || state.Address != "bot@hostB" || !state.AutoJoin {
			t.Errorf("registered state = %+v, want agent-1 at bot@hostB with auto-join", state)
		}
		if state.Changes < 1 {
			t.Errorf("changes = %d, want at least 1", state.Changes)
		}
	})

	t.Run("invalid_argument refuses", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7"})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		conn := nextAdapterStream(t, s)
		conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			Message: "the name is unusable",
		})
		state, ok, err := a.WaitState(handle, AdapterStateMatch{Phase: "refused", RefusalCode: "invalid_argument"}, testAdapterWait)
		if err != nil || !ok {
			t.Fatalf("WaitState refused = %+v, %v, %v", state, ok, err)
		}
		if state.RefusalMessage != "the name is unusable" {
			t.Errorf("refusal message = %q, want the Broker's text", state.RefusalMessage)
		}
	})

	t.Run("quota_exceeded stays connecting", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7"})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		conn := nextAdapterStream(t, s)
		conn.Refuse(codes.ResourceExhausted, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Message: "too many agents",
		})
		state, ok, err := a.WaitState(handle, AdapterStateMatch{Phase: "connecting", RefusalCode: "quota_exceeded"}, testAdapterWait)
		if err != nil || !ok {
			t.Fatalf("WaitState connecting with quota_exceeded = %+v, %v, %v", state, ok, err)
		}
		if state.RefusalMessage != "too many agents" {
			t.Errorf("refusal message = %q", state.RefusalMessage)
		}
	})

	t.Run("not_registered waits", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7"})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		conn := nextAdapterStream(t, s)
		if err := conn.NotRegistered(localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED, "diagnostics only"); err != nil {
			t.Fatalf("NotRegistered: %v", err)
		}
		state, ok, err := a.WaitState(handle, AdapterStateMatch{Phase: "waiting"}, testAdapterWait)
		if err != nil || !ok {
			t.Fatalf("WaitState waiting = %+v, %v, %v", state, ok, err)
		}
		if state.ProblemReason != "NOT_REGISTERED_REASON_BROKER_DEGRADED" || state.ProblemDetail != "diagnostics only" {
			t.Errorf("problem = %q %q, want the Broker's reason and detail", state.ProblemReason, state.ProblemDetail)
		}
	})

	t.Run("end reconnects", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7"})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		conn := nextAdapterStream(t, s)
		conn.End()
		state := waitAdapterState(t, a, handle, "connecting with an unavailable reason", func(st AdapterState) bool {
			return st.Phase == "connecting" && st.Unavailable != ""
		})
		if state.Unavailable == "" {
			t.Errorf("unavailable = empty, want a reason")
		}
	})
}

// TestTestAdapterWaitStateTimeout checks that WaitState returns false with the
// latest state at its timeout.
func TestTestAdapterWaitStateTimeout(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = nextAdapterStream(t, s)
	state, ok, err := a.WaitState(handle, AdapterStateMatch{Phase: "registered"}, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitState: %v", err)
	}
	if ok {
		t.Fatalf("WaitState = %+v, true, want false before registration", state)
	}
	if state.Phase != "connecting" {
		t.Errorf("phase = %q, want connecting", state.Phase)
	}
}

// TestTestAdapterDeliveryRecordedBeforeAnswered checks that a held delivery is
// recorded before the handler answers it.
func TestTestAdapterDeliveryRecordedBeforeAnswered(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{
		Name: "bot", StableID: "room-7", Mode: DeliveryMode{Outcome: "accepted", Hold: true},
	}, "agent-1", "bot@hostB")

	if err := conn.Deliver(completeDelivery(1, "hello", 5000)); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	got, err := a.Deliveries(handle, 1, testAdapterWait)
	if err != nil {
		t.Fatalf("Deliveries: %v", err)
	}
	if !got.OK || len(got.Deliveries) != 1 {
		t.Fatalf("deliveries = %+v, want one recorded", got)
	}
	rec := got.Deliveries[0]
	if rec.ID != 1 || rec.MessageID != "msg-hello" || rec.Sender != "alice@hostB" || rec.Text != "hello" {
		t.Errorf("recorded delivery = %+v", rec)
	}
	if rec.Outcome != "" {
		t.Errorf("outcome = %q, want empty while held", rec.Outcome)
	}

	released, err := a.Release(handle)
	if err != nil || !released {
		t.Fatalf("Release = %v, %v, want true", released, err)
	}
	waitDeliveryOutcome(t, a, handle, 0, "accepted")
	if rep := recvDeliveryReport(t, conn); rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Errorf("report outcome = %v, want ACCEPTED", rep.GetOutcome())
	}
}

// TestTestAdapterDeliveryOutcomes checks that the mode answers each delivery
// with the outcome the Broker receives.
func TestTestAdapterDeliveryOutcomes(t *testing.T) {
	cases := []struct {
		mode string
		want localpb.DeliveryOutcome
		name string
	}{
		{mode: "", name: "default accepted", want: localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
		{mode: "accepted", name: "accepted", want: localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
		{mode: "not_accepted", name: "not accepted", want: localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED},
		{mode: "uncertain", name: "uncertain", want: localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := fakelocal.SocketPath(t)
			s := fakelocal.Start(t, path, fakelocal.Handlers{})
			a := startTestAdapter(t, path)
			handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{
				Name: "bot", StableID: "room-7", Mode: DeliveryMode{Outcome: tc.mode},
			}, "agent-1", "bot@hostB")

			if err := conn.Deliver(completeDelivery(1, "hello", 5000)); err != nil {
				t.Fatalf("Deliver: %v", err)
			}
			if rep := recvDeliveryReport(t, conn); rep.GetOutcome() != tc.want {
				t.Errorf("report outcome = %v, want %v", rep.GetOutcome(), tc.want)
			}
			waitDeliveryOutcome(t, a, handle, 0, wantOutcomeName(tc.want))
		})
	}
}

func wantOutcomeName(outcome localpb.DeliveryOutcome) string {
	switch outcome {
	case localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED:
		return "not_accepted"
	case localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN:
		return "uncertain"
	default:
		return "accepted"
	}
}

// TestTestAdapterDeliveryDelay checks that DelayMS holds the report back by at
// least the delay.
func TestTestAdapterDeliveryDelay(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	_, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{
		Name: "bot", StableID: "room-7", Mode: DeliveryMode{Outcome: "accepted", DelayMS: 100},
	}, "agent-1", "bot@hostB")

	start := time.Now()
	if err := conn.Deliver(completeDelivery(1, "hello", 5000)); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	recvDeliveryReport(t, conn)
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Errorf("report arrived after %v, want at least 100ms", elapsed)
	}
}

// TestTestAdapterDeliveryHoldAndRelease checks that the deliveries of one
// registration reach the handler one at a time in order: the second stays
// queued until the first is released, and one whose time limit passes while it
// waits is reported not accepted without reaching the handler.
func TestTestAdapterDeliveryHoldAndRelease(t *testing.T) {
	t.Run("the next delivery waits for the release", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{
			Name: "bot", StableID: "room-7", Mode: DeliveryMode{Outcome: "accepted", Hold: true},
		}, "agent-1", "bot@hostB")

		if err := conn.Deliver(completeDelivery(1, "first", 5000)); err != nil {
			t.Fatalf("Deliver first: %v", err)
		}
		if got, err := a.Deliveries(handle, 1, testAdapterWait); err != nil || !got.OK {
			t.Fatalf("Deliveries = %+v, %v, want the first handed and held", got, err)
		}

		if err := conn.Deliver(completeDelivery(2, "second", 5000)); err != nil {
			t.Fatalf("Deliver second: %v", err)
		}
		// While the first is held the second stays queued, so the handle records
		// only the first; a handed-off second would appear at once.
		got, err := a.Deliveries(handle, 2, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("Deliveries: %v", err)
		}
		if got.OK || len(got.Deliveries) != 1 {
			t.Fatalf("deliveries while the first is held = %+v, want only the first", got)
		}

		if released, err := a.Release(handle); err != nil || !released {
			t.Fatalf("first Release = %v, %v, want true", released, err)
		}
		if rep := recvDeliveryReport(t, conn); rep.GetDeliveryId() != 1 || rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
			t.Errorf("first report = %+v, want delivery 1 ACCEPTED", rep)
		}
		got, err = a.Deliveries(handle, 2, testAdapterWait)
		if err != nil || !got.OK {
			t.Fatalf("Deliveries after the first Release = %+v, %v, want the second handed", got, err)
		}
		if got.Deliveries[1].Text != "second" || got.Deliveries[1].Outcome != "" {
			t.Errorf("second delivery = %+v, want it handed and held after the first Release", got.Deliveries[1])
		}

		if released, err := a.Release(handle); err != nil || !released {
			t.Fatalf("second Release = %v, %v, want true", released, err)
		}
		if rep := recvDeliveryReport(t, conn); rep.GetDeliveryId() != 2 || rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
			t.Errorf("second report = %+v, want delivery 2 ACCEPTED", rep)
		}
		waitDeliveryOutcome(t, a, handle, 1, "accepted")

		if released, err := a.Release(handle); err != nil || released {
			t.Fatalf("third Release = %v, %v, want false with none held", released, err)
		}
	})

	t.Run("a delivery that waited past its time limit is not accepted", func(t *testing.T) {
		path := fakelocal.SocketPath(t)
		s := fakelocal.Start(t, path, fakelocal.Handlers{})
		a := startTestAdapter(t, path)
		handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{
			Name: "bot", StableID: "room-7", Mode: DeliveryMode{Outcome: "accepted", Hold: true},
		}, "agent-1", "bot@hostB")

		if err := conn.Deliver(completeDelivery(1, "first", 5000)); err != nil {
			t.Fatalf("Deliver first: %v", err)
		}
		if got, err := a.Deliveries(handle, 1, testAdapterWait); err != nil || !got.OK {
			t.Fatalf("Deliveries = %+v, %v, want the first handed and held", got, err)
		}

		// A zero time limit has already passed when the dispatcher reaches the
		// queued delivery, so the outcome does not depend on a clock.
		if err := conn.Deliver(completeDelivery(2, "late", 0)); err != nil {
			t.Fatalf("Deliver late: %v", err)
		}

		if released, err := a.Release(handle); err != nil || !released {
			t.Fatalf("Release = %v, %v, want true", released, err)
		}
		if rep := recvDeliveryReport(t, conn); rep.GetDeliveryId() != 1 || rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
			t.Errorf("first report = %+v, want delivery 1 ACCEPTED", rep)
		}
		rep := recvDeliveryReport(t, conn)
		if rep.GetDeliveryId() != 2 || rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
			t.Errorf("late report = %+v, want delivery 2 NOT_ACCEPTED", rep)
		}
		if detail := rep.GetDetail(); !strings.Contains(detail, "waited past its time limit") {
			t.Errorf("late report detail = %q, want it to say the delivery waited past its time limit", detail)
		}

		got, err := a.Deliveries(handle, 0, 0)
		if err != nil {
			t.Fatalf("Deliveries: %v", err)
		}
		if len(got.Deliveries) != 1 || got.Deliveries[0].ID != 1 {
			t.Errorf("the handler saw %+v, want only the first delivery", got.Deliveries)
		}
	})
}

// TestTestAdapterDeliveryTimeLimit checks that a hold past the delivery's time
// limit gives the outcome time_limit.
func TestTestAdapterDeliveryTimeLimit(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{
		Name: "bot", StableID: "room-7", Mode: DeliveryMode{Outcome: "accepted", Hold: true},
	}, "agent-1", "bot@hostB")

	if err := conn.Deliver(completeDelivery(1, "held", 150)); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	waitDeliveryOutcome(t, a, handle, 0, "time_limit")
	if rep := recvDeliveryReport(t, conn); rep.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN {
		t.Errorf("report outcome = %v, want UNCERTAIN at the time limit", rep.GetOutcome())
	}
}

// TestTestAdapterDeliveriesTimeout checks that Deliveries reports OK false when
// the requested count does not arrive in time.
func TestTestAdapterDeliveriesTimeout(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, _ := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")

	got, err := a.Deliveries(handle, 1, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("Deliveries: %v", err)
	}
	if got.OK {
		t.Fatalf("Deliveries = %+v, want OK false", got)
	}
	if len(got.Deliveries) != 0 {
		t.Errorf("deliveries = %+v, want none", got.Deliveries)
	}
}

// TestTestAdapterHandlesReceiveOwnDeliveries checks that two handles of one
// adapter receive only their own deliveries.
func TestTestAdapterHandlesReceiveOwnDeliveries(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)

	first, firstConn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "one", StableID: "s1"}, "agent-1", "one@hostB")
	second, _ := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "two", StableID: "s2"}, "agent-2", "two@hostB")

	if err := firstConn.Deliver(completeDelivery(1, "for-one", 5000)); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	got, err := a.Deliveries(first, 1, testAdapterWait)
	if err != nil || !got.OK {
		t.Fatalf("first Deliveries = %+v, %v", got, err)
	}
	if got.Deliveries[0].Text != "for-one" {
		t.Errorf("first delivery = %+v", got.Deliveries[0])
	}
	other, err := a.Deliveries(second, 0, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("second Deliveries: %v", err)
	}
	if len(other.Deliveries) != 0 {
		t.Errorf("second handle recorded %+v, want none", other.Deliveries)
	}
}

// TestTestAdapterReportNameAndStatus checks that the reports reach the stream
// and that a non-compliant name is refused without sending anything.
func TestTestAdapterReportNameAndStatus(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")

	if err := a.ReportName(handle, "renamed"); err != nil {
		t.Fatalf("ReportName: %v", err)
	}
	if name := recvAdapterUp(t, conn).GetNameReport().GetName(); name != "renamed" {
		t.Errorf("name report = %q, want renamed", name)
	}

	if err := a.ReportStatus(handle, "busy"); err != nil {
		t.Fatalf("ReportStatus: %v", err)
	}
	if st := recvAdapterUp(t, conn).GetStatusReport().GetStatus(); st != localpb.AgentStatus_AGENT_STATUS_BUSY {
		t.Errorf("status report = %v, want busy", st)
	}

	err := a.ReportName(handle, "bad name")
	var nameErr *envelope.NameError
	if !errors.As(err, &nameErr) {
		t.Fatalf("ReportName(bad name) = %v, want *envelope.NameError", err)
	}
	if err.Error() != envelope.CheckName("bad name").Error() {
		t.Errorf("error = %q, want %q", err, envelope.CheckName("bad name"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if up, err := conn.Recv(ctx); err == nil {
		t.Errorf("a refused name sent %v, want nothing", up)
	}
}

// TestTestAdapterCallsUseAgentID checks that Join, Leave, ListTopics and Send
// reach the Broker with the handle's agent ID and return its answer.
func TestTestAdapterCallsUseAgentID(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{
		JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{"t1", "t2"}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{Topics: []string{"t2"}}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{JoinedTopics: []string{"t1"}}, nil
		},
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	a := startTestAdapter(t, path)
	handle, _ := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-7", "bot@hostB")

	joined, err := a.Join(handle, "t1", true, "the first topic")
	if err != nil {
		t.Fatalf("Join: %v", err)
	}
	if strings.Join(joined.Topics, ",") != "t1,t2" {
		t.Errorf("Join topics = %v, want t1,t2", joined.Topics)
	}
	call, ok := findCall(s.Calls(), "JoinTopic")
	if !ok {
		t.Fatal("no JoinTopic call reached the Broker")
	}
	joinReq := call.Request.(*localpb.JoinTopicRequest)
	if joinReq.GetAgentId() != "agent-7" || joinReq.GetName() != "t1" || !joinReq.GetIsPublic() || joinReq.GetDescription() != "the first topic" {
		t.Errorf("JoinTopic request = %+v", joinReq)
	}

	left, err := a.Leave(handle, "t1")
	if err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if strings.Join(left.Topics, ",") != "t2" {
		t.Errorf("Leave topics = %v, want t2", left.Topics)
	}
	call, _ = findCall(s.Calls(), "LeaveTopic")
	if req := call.Request.(*localpb.LeaveTopicRequest); req.GetAgentId() != "agent-7" || req.GetName() != "t1" {
		t.Errorf("LeaveTopic request = %+v", req)
	}

	listed, err := a.ListTopics(handle)
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if strings.Join(listed.Topics, ",") != "t1" {
		t.Errorf("ListTopics = %v, want t1", listed.Topics)
	}
	call, _ = findCall(s.Calls(), "ListTopics")
	if req := call.Request.(*localpb.ListTopicsRequest); req.GetAgentId() != "agent-7" {
		t.Errorf("ListTopics request = %+v", req)
	}

	if _, err := a.Send(handle, "bob@hostB", "hello bob"); err != nil {
		t.Fatalf("Send: %v", err)
	}
	call, _ = findCall(s.Calls(), "Send")
	if req := call.Request.(*localpb.SendRequest); req.GetAgentId() != "agent-7" || req.GetToAddress() != "bob@hostB" || req.GetMessage() != "hello bob" {
		t.Errorf("Send request = %+v", req)
	}
}

// TestTestAdapterCallsWithoutRegistration checks that the calls return
// not_registered before registration and reach no Broker call.
func TestTestAdapterCallsWithoutRegistration(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: "room-7"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = nextAdapterStream(t, s)

	calls := []struct {
		name string
		call func() (AdapterCallResult, error)
	}{
		{"Join", func() (AdapterCallResult, error) { return a.Join(handle, "t1", false, "") }},
		{"Leave", func() (AdapterCallResult, error) { return a.Leave(handle, "t1") }},
		{"ListTopics", func() (AdapterCallResult, error) { return a.ListTopics(handle) }},
		{"Send", func() (AdapterCallResult, error) { return a.Send(handle, "bob@hostB", "hi") }},
	}
	for _, c := range calls {
		result, err := c.call()
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if result.Code != "not_registered" {
			t.Errorf("%s code = %q, want not_registered", c.name, result.Code)
		}
	}
	for _, method := range []string{"JoinTopic", "LeaveTopic", "ListTopics", "Send"} {
		if hasCall(s.Calls(), method) {
			t.Errorf("%s reached the Broker before registration", method)
		}
	}
}

// TestTestAdapterCallErrorDetail checks that an ErrorDetail from the Broker is
// returned as the result's code and message, and an error without one as the
// method's error.
func TestTestAdapterCallErrorDetail(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE,
				Message: "the inbox is not writable",
			})
		},
	})
	a := startTestAdapter(t, path)
	handle, _ := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")

	result, err := a.Send(handle, "bob@hostB", "hi")
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if result.Code != "inbox_unwritable" || result.Message != "the inbox is not writable" {
		t.Errorf("result = %+v, want inbox_unwritable and the Broker's message", result)
	}

	s2 := fakelocal.Start(t, fakelocal.SocketPath(t), fakelocal.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return nil, status.Error(codes.Internal, "boom")
		},
	})
	a2 := startTestAdapter(t, s2.Path())
	handle2, _ := openRegisteredAdapter(t, a2, s2, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")
	if _, err := a2.Send(handle2, "bob@hostB", "hi"); err == nil {
		t.Error("Send without an ErrorDetail returned nil error")
	}
}

// TestTestAdapterCloseEndsStream checks that Close ends the handle's stream and
// that later calls fail.
func TestTestAdapterCloseEndsStream(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	a := startTestAdapter(t, path)
	handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")

	if err := a.Close(handle); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitClosed(t, conn.Done(), "the handle's stream to end")
	if _, err := a.State(handle); err == nil {
		t.Error("State after Close returned no error")
	}
	if _, err := a.Send(handle, "bob@hostB", "hi"); err == nil {
		t.Error("Send after Close returned no error")
	}
	if err := a.Close(handle); err != nil {
		t.Errorf("second Close = %v, want nil", err)
	}
}

// TestTestAdapterStopEndsEveryStream checks that Stop ends every stream of the
// adapter and that later calls fail.
func TestTestAdapterStopEndsEveryStream(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{})
	set := NewTestAdapters(TestAdapterSpec{BrokerSocket: path}, discardTestLog())
	t.Cleanup(set.Close)
	id := set.Start(TestAdapterSpec{})
	a, err := set.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	first, firstConn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "one", StableID: "s1"}, "agent-1", "one@hostB")
	_, secondConn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "two", StableID: "s2"}, "agent-2", "two@hostB")

	if err := set.Stop(id); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	waitClosed(t, firstConn.Done(), "the first stream to end")
	waitClosed(t, secondConn.Done(), "the second stream to end")
	if _, err := a.State(first); err == nil {
		t.Error("State on a stopped adapter returned no error")
	}
	if err := set.Stop(id); err != nil {
		t.Errorf("second Stop = %v, want nil", err)
	}
}

// TestTestAdapterSetKeepsAdaptersApart checks that each adapter registers with
// its own Broker and that closing the set stops them all.
func TestTestAdapterSetKeepsAdaptersApart(t *testing.T) {
	path1 := fakelocal.SocketPath(t)
	path2 := fakelocal.SocketPath(t)
	server1 := fakelocal.Start(t, path1, fakelocal.Handlers{})
	server2 := fakelocal.Start(t, path2, fakelocal.Handlers{})

	set := NewTestAdapters(TestAdapterSpec{}, discardTestLog())
	t.Cleanup(set.Close)
	id1 := set.Start(TestAdapterSpec{BrokerSocket: path1})
	id2 := set.Start(TestAdapterSpec{BrokerSocket: path2})
	if id1 == id2 || id1 == "" || id2 == "" {
		t.Fatalf("adapter IDs = %q, %q, want distinct non-empty IDs", id1, id2)
	}
	first, err := set.Get(id1)
	if err != nil {
		t.Fatalf("Get first: %v", err)
	}
	second, err := set.Get(id2)
	if err != nil {
		t.Fatalf("Get second: %v", err)
	}

	_, firstConn := openRegisteredAdapter(t, first, server1, AdapterAgentSpec{Name: "one", StableID: "s1"}, "agent-1", "one@hostB")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if conn, err := server2.NextAgent(ctx); err == nil {
		t.Fatalf("the second Broker received a stream from the first adapter: %v", conn.First)
	}

	_, secondConn := openRegisteredAdapter(t, second, server2, AdapterAgentSpec{Name: "two", StableID: "s2"}, "agent-2", "two@hostB")
	set.Close()
	waitClosed(t, firstConn.Done(), "the first adapter's stream to end")
	waitClosed(t, secondConn.Done(), "the second adapter's stream to end")
}

// TestTestAdapterConcurrentCalls checks that the handle's methods are safe for
// concurrent use.
func TestTestAdapterConcurrentCalls(t *testing.T) {
	path := fakelocal.SocketPath(t)
	s := fakelocal.Start(t, path, fakelocal.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
		ListTopics: func(context.Context, *localpb.ListTopicsRequest) (*localpb.ListTopicsResponse, error) {
			return &localpb.ListTopicsResponse{}, nil
		},
	})
	a := startTestAdapter(t, path)
	handle, conn := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "room-7"}, "agent-1", "bot@hostB")

	for i := uint64(1); i <= 5; i++ {
		if err := conn.Deliver(completeDelivery(i, "concurrent", 5000)); err != nil {
			t.Fatalf("Deliver %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				if _, err := a.State(handle); err != nil {
					t.Errorf("State: %v", err)
					return
				}
				if _, err := a.Deliveries(handle, 0, 0); err != nil {
					t.Errorf("Deliveries: %v", err)
					return
				}
				if _, err := a.Send(handle, "bob@hostB", "hi"); err != nil {
					t.Errorf("Send: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	got, err := a.Deliveries(handle, 5, testAdapterWait)
	if err != nil || !got.OK {
		t.Fatalf("Deliveries = %+v, %v, want five", got, err)
	}
}

// TestTestAdapterConcurrentOpenAndClose checks that an Open racing a Stop is
// safe: no handle may be seen by the stop before its registration is set.
func TestTestAdapterConcurrentOpenAndClose(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{})
	set := NewTestAdapters(TestAdapterSpec{BrokerSocket: path}, discardTestLog())
	t.Cleanup(set.Close)
	id := set.Start(TestAdapterSpec{})
	a, err := set.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handle, err := a.Open(AdapterAgentSpec{Name: "bot", StableID: fmt.Sprintf("open-%d", i)})
			if err != nil {
				return
			}
			_ = a.Close(handle)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = set.Stop(id)
	}()
	wg.Wait()
}

// TestTestAdapterSendIsBounded checks that a Broker call that never answers
// returns at the call bound instead of hanging the caller.
func TestTestAdapterSendIsBounded(t *testing.T) {
	path := fakelocal.SocketPath(t)
	release := make(chan struct{})
	s := fakelocal.Start(t, path, fakelocal.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			<-release
			return &localpb.SendResponse{}, nil
		},
	})
	t.Cleanup(func() { close(release) })
	a := startTestAdapter(t, path)
	handle, _ := openRegisteredAdapter(t, a, s, AdapterAgentSpec{Name: "bot", StableID: "bound-7"}, "agent-7", "bot@hostB")

	done := make(chan error, 1)
	go func() {
		_, err := a.Send(handle, "bob@hostB", "hi")
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Send against a handler that never answers returned nil error")
		}
	case <-time.After(callTimeout + 2*time.Second):
		t.Fatalf("Send did not return within %s", callTimeout+2*time.Second)
	}
}
