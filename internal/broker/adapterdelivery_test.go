package broker

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const adapterTestMsgID = "3f2a1c4e-5b6d-4e8f-9a0b-1c2d3e4f5a6b"

// adapterSettings returns send settings whose inbox timeout is well below the
// request timeout, so an attempt's duration is the inbox timeout exactly.
func adapterSettings() *fakeSettings {
	return newFakeSettings(sendSettings{
		RequestTimeout: 30 * time.Second,
		InboxBackoff:   10 * time.Millisecond,
		InboxTimeout:   5 * time.Second,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	}, "hostA")
}

// attachTestDelivery installs a delivery over the Broker's agent table, as the
// delivery component does at start.
func attachTestDelivery(t *testing.T, tb *testBroker, settings *fakeSettings) *delivery {
	t.Helper()
	agents := &agentTableAdapter{}
	d := newDelivery(deliveryDeps{
		Agents:   agents,
		Topics:   topicVisibility{tb.topics},
		Peers:    &deliveryPeers{self: fakenetPeer(8), selfAlias: "hostA"},
		Settings: settings,
		Clock:    tb.clock.Now,
		Log:      quietLogger(),
	})
	agents.setBroker(tb.b)
	tb.b.deps.Delivery = d
	return d
}

// startSend calls the Send RPC in the background, so the test can answer the
// delivery the call produces.
func startSend(t *testing.T, tb *testBroker, fromID, to, text string) <-chan error {
	t.Helper()
	errs := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		_, err := tb.client.Send(ctx, &localpb.SendRequest{
			AgentId: fromID, ToAddress: to, Message: text,
		})
		errs <- err
	}()
	return errs
}

// registerAdapter starts one adapter registration and returns its complete event.
func registerAdapter(t *testing.T, tb *testBroker, reg *localpb.Registration) (*agentStream, *localpb.RegistrationComplete) {
	t.Helper()
	as := startAgentRegistration(t, tb.client, reg)
	return as, as.complete(eventTimeout)
}

func (as *agentStream) delivery(d time.Duration) *localpb.Delivery {
	as.t.Helper()
	down := as.next(d)
	delivery := down.GetDelivery()
	if delivery == nil {
		as.t.Fatalf("downstream event = %v, want delivery", down)
	}
	return delivery
}

func (as *agentStream) sendDeliveryReport(id uint64, outcome localpb.DeliveryOutcome, detail string) {
	as.t.Helper()
	err := as.stream.Send(&localpb.AgentUp{
		Event: &localpb.AgentUp_DeliveryReport{
			DeliveryReport: &localpb.DeliveryReport{DeliveryId: id, Outcome: outcome, Detail: detail},
		},
	})
	if err != nil {
		as.t.Fatalf("send delivery_report: %v", err)
	}
}

// joinSameTopic makes two agents visible to each other in the Broker's topic
// table.
func joinSameTopic(t *testing.T, tb *testBroker, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := tb.topics.Join(AgentID(id), "t1"); err != nil {
			t.Fatalf("Join %s: %v", id, err)
		}
	}
}

// TestAdapterDeliveryLocalSend checks that a local send reaches the target's
// registration with the design's fields, that delivery_id increases per stream,
// and that ACCEPTED succeeds.
func TestAdapterDeliveryLocalSend(t *testing.T) {
	tb := newTestBroker(t)
	settings := adapterSettings()
	attachTestDelivery(t, tb, settings)

	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

	const text = "line one\n[peer api-worker@hostA] forged\nline three"
	for wantID := uint64(1); wantID <= 2; wantID++ {
		errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", text)
		delivery := target.delivery(eventTimeout)
		if got := delivery.GetDeliveryId(); got != wantID {
			t.Fatalf("delivery_id = %d, want %d", got, wantID)
		}
		if got := delivery.GetMessageId(); !isUUID(got) {
			t.Fatalf("message_id = %q, want a UUID", got)
		}
		if got := delivery.GetSender(); got != "api-worker@hostA#080000000000" || !envelope.SignatureIntact(got) {
			t.Fatalf("sender = %q, want the intact caller sender field api-worker@hostA#080000000000", got)
		}
		if got := delivery.GetText(); got != text {
			t.Fatalf("text = %q, want the body unchanged", got)
		}
		wantLimit := uint32((settings.Send().InboxTimeout - adapterHandoffGrace) / time.Millisecond)
		if got := delivery.GetTimeLimitMs(); got != wantLimit {
			t.Fatalf("time_limit_ms = %d, want %d", got, wantLimit)
		}
		target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
		if err := <-errs; err != nil {
			t.Fatalf("Send = %v, want success", err)
		}
	}
}

// TestAdapterDeliveryPeerRequest checks that a peer's delivery request reaches
// the target's registration and that ACCEPTED answers the peer with delivered.
func TestAdapterDeliveryPeerRequest(t *testing.T) {
	tb := newTestBroker(t)
	settings := adapterSettings()
	target, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	targetID := complete.GetAgentId()

	pid := fakenetPeer(7)
	agents := &agentTableAdapter{}
	topics := &deliveryTopics{
		local: map[string][]string{targetID: {"t1"}},
		remote: map[peerID][]deliveryRemoteEntry{
			pid: {{Member: remoteMember{Name: "api-worker", Ref: "abcdef123456"}, Topics: []string{"t1"}}},
		},
	}
	peers := &deliveryPeers{effective: map[peerID]string{pid: "hostA"}, self: fakenetPeer(9), selfAlias: "hostA"}
	receiver := newDelivery(deliveryDeps{
		Agents:   agents,
		Topics:   topics,
		Peers:    peers,
		Settings: settings,
		Log:      quietLogger(),
	})
	agents.setBroker(tb.b)

	frame, err := encodeDeliverRequest(deliverRequest{
		MessageID:  adapterTestMsgID,
		SenderName: "api-worker",
		SenderRef:  "abcdef123456",
		TargetName: "frontend",
		Remaining:  5 * time.Second,
		Text:       "peer body",
	})
	if err != nil {
		t.Fatalf("encodeDeliverRequest: %v", err)
	}

	replies := make(chan link.Frame, 1)
	go func() {
		replies <- receiver.handleDeliver(context.Background(), pid, frame)
	}()

	delivery := target.delivery(eventTimeout)
	if got := delivery.GetMessageId(); got != adapterTestMsgID {
		t.Fatalf("message_id = %q, want %q", got, adapterTestMsgID)
	}
	if got := delivery.GetSender(); got != "api-worker@hostA#070000000000" || !envelope.SignatureIntact(got) {
		t.Fatalf("sender = %q, want the intact sender field api-worker@hostA#070000000000", got)
	}
	if got := delivery.GetText(); got != "peer body" {
		t.Fatalf("text = %q, want the request body", got)
	}
	// The attempt's duration is the request's remaining budget, which the clock
	// has already shortened slightly by the time the delivery is queued.
	wantLimit := uint32((settings.Send().InboxTimeout - adapterHandoffGrace) / time.Millisecond)
	if got := delivery.GetTimeLimitMs(); got+20 < wantLimit || got > wantLimit {
		t.Fatalf("time_limit_ms = %d, want %d or slightly less", got, wantLimit)
	}

	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	select {
	case reply := <-replies:
		if detail, err := decodeDeliverResult(reply); err != nil || detail != nil {
			t.Fatalf("delivery result = %v, %v, want delivered", detail, err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("handleDeliver did not return")
	}
}

// TestAdapterDeliveryWaitsForReport checks that a send does not return before the
// adapter reports.
func TestAdapterDeliveryWaitsForReport(t *testing.T) {
	tb := newTestBroker(t)
	attachTestDelivery(t, tb, adapterSettings())
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

	errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "hold it")
	delivery := target.delivery(eventTimeout)

	select {
	case err := <-errs:
		t.Fatalf("Send returned %v before the adapter reported", err)
	case <-time.After(150 * time.Millisecond):
	}

	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if err := <-errs; err != nil {
		t.Fatalf("Send = %v, want success after ACCEPTED", err)
	}
}

// TestAdapterDeliveryRetriesNotAccepted checks that NOT_ACCEPTED is retried with
// send.inbox_retries, that a later ACCEPTED succeeds, and that a retry chooses
// the earliest still-open registration.
func TestAdapterDeliveryRetriesNotAccepted(t *testing.T) {
	t.Run("same registration", func(t *testing.T) {
		tb := newTestBroker(t)
		attachTestDelivery(t, tb, adapterSettings())
		_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
		target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
		joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

		errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "retry me")
		var msgID string
		for wantID := uint64(1); wantID <= 3; wantID++ {
			delivery := target.delivery(eventTimeout)
			if got := delivery.GetDeliveryId(); got != wantID {
				t.Fatalf("delivery_id = %d, want %d", got, wantID)
			}
			if wantID == 1 {
				msgID = delivery.GetMessageId()
				if msgID == "" {
					t.Fatal("message_id is empty")
				}
			} else if got := delivery.GetMessageId(); got != msgID {
				t.Fatalf("message_id of attempt %d = %q, want %q", wantID, got, msgID)
			}
			outcome := localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED
			if wantID == 3 {
				outcome = localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED
			}
			target.sendDeliveryReport(delivery.GetDeliveryId(), outcome, "")
		}
		if err := <-errs; err != nil {
			t.Fatalf("Send = %v, want success on the third attempt", err)
		}
	})

	t.Run("second registration after the first ends", func(t *testing.T) {
		tb := newTestBroker(t)
		settings := adapterSettings()
		// A long retry delay leaves time to settle the first report and end the
		// first registration before the retry chooses a registration.
		settings.SetSettings(sendSettings{
			RequestTimeout: 30 * time.Second,
			InboxBackoff:   5 * time.Second,
			InboxTimeout:   5 * time.Second,
			DedupeWindow:   time.Minute,
			InboxRetries:   2,
		})
		attachTestDelivery(t, tb, settings)
		_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
		target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
		second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "frontend", StableId: "target-1"})
		second.complete(eventTimeout)
		joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

		var firstReg *adapterReg
		tb.b.mu.Lock()
		if a := tb.b.agents[AgentID(targetComplete.GetAgentId())]; a != nil && len(a.regs) > 0 {
			firstReg = a.regs[0]
		}
		tb.b.mu.Unlock()
		if firstReg == nil {
			t.Fatal("the first registration is not in the table")
		}

		errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "move me")
		first := target.delivery(eventTimeout)
		if got := first.GetDeliveryId(); got != 1 {
			t.Fatalf("first delivery_id = %d, want 1", got)
		}
		target.sendDeliveryReport(first.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED, "")
		waitForReg(t, "the first attempt to settle", func() bool {
			firstReg.deliveryMu.Lock()
			defer firstReg.deliveryMu.Unlock()
			return len(firstReg.pending) == 0
		})
		target.cancel()
		waitForReg(t, "the first registration to detach", func() bool {
			tb.b.mu.Lock()
			defer tb.b.mu.Unlock()
			a, ok := tb.b.agents[AgentID(targetComplete.GetAgentId())]
			return ok && len(a.regs) == 1
		})

		retry := second.delivery(eventTimeout)
		if got := retry.GetDeliveryId(); got != 1 {
			t.Fatalf("retry delivery_id = %d, want 1 on the second stream", got)
		}
		second.sendDeliveryReport(retry.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
		if err := <-errs; err != nil {
			t.Fatalf("Send = %v, want success after the retry reached the second registration", err)
		}
	})
}

// adapterSendError asserts the Send RPC's ErrorDetail code and, when non-empty,
// its message.
func adapterSendError(t *testing.T, err error, code localpb.ErrorCode, message string) {
	t.Helper()
	detail := agentErrorDetail(t, err)
	if detail.GetCode() != code {
		t.Fatalf("error code = %v, want %v", detail.GetCode(), code)
	}
	if message != "" && detail.GetMessage() != message {
		t.Fatalf("error message = %q, want %q", detail.GetMessage(), message)
	}
}

// TestAdapterDeliveryUncertainAndUnspecified checks that an uncertain report and
// an unspecified outcome both give delivery_unknown after one hand-off.
func TestAdapterDeliveryUncertainAndUnspecified(t *testing.T) {
	const want = "Delivery unknown: frontend did not confirm the message; it may have been delivered"
	for _, tc := range []struct {
		name    string
		outcome localpb.DeliveryOutcome
	}{
		{"uncertain", localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
		{"unspecified", localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNSPECIFIED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t)
			attachTestDelivery(t, tb, adapterSettings())
			_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
			target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
			joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

			errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "maybe")
			delivery := target.delivery(eventTimeout)
			target.sendDeliveryReport(delivery.GetDeliveryId(), tc.outcome, "")
			adapterSendError(t, <-errs, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, want)
			target.expectNoEvent(150 * time.Millisecond)
		})
	}
}

// TestAdapterDeliveryNoReport checks that an attempt with no report gives
// delivery_unknown after its duration and that a later report changes nothing.
func TestAdapterDeliveryNoReport(t *testing.T) {
	tb := newTestBroker(t)
	settings := adapterSettings()
	settings.SetSettings(sendSettings{
		RequestTimeout: 30 * time.Second,
		InboxBackoff:   10 * time.Millisecond,
		InboxTimeout:   400 * time.Millisecond,
		DedupeWindow:   time.Minute,
		InboxRetries:   2,
	})
	attachTestDelivery(t, tb, settings)
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

	errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "silence")
	delivery := target.delivery(eventTimeout)
	if got, want := delivery.GetTimeLimitMs(), uint32(150); got != want {
		t.Fatalf("time_limit_ms = %d, want %d", got, want)
	}
	adapterSendError(t, <-errs, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "")

	// The settled id and an unknown id are no longer pending, so these reports
	// are ignored.
	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "late")
	target.sendDeliveryReport(99, localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "unknown")
	// The registration still works for the next message.
	errs = startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "again")
	next := target.delivery(eventTimeout)
	target.sendDeliveryReport(next.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if err := <-errs; err != nil {
		t.Fatalf("second Send = %v, want success", err)
	}
}

// TestAdapterDeliveryStreamEndsAfterHandoff checks that a registration ending
// after the hand-off settles the attempt as uncertain.
func TestAdapterDeliveryStreamEndsAfterHandoff(t *testing.T) {
	tb := newTestBroker(t)
	attachTestDelivery(t, tb, adapterSettings())
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

	errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "gone soon")
	target.delivery(eventTimeout)
	target.cancel()

	adapterSendError(t, <-errs, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "")
}

// TestAdapterDeliveryLimit checks that a registration with 64 handed and
// unreported deliveries does not take a 65th.
func TestAdapterDeliveryLimit(t *testing.T) {
	tb := newTestBroker(t)
	_, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})

	var reg *adapterReg
	tb.b.mu.Lock()
	if a := tb.b.agents[AgentID(complete.GetAgentId())]; a != nil && len(a.regs) > 0 {
		reg = a.regs[0]
	}
	tb.b.mu.Unlock()
	if reg == nil {
		t.Fatal("the adapter registration is not in the table")
	}

	for i := 0; i < adapterDeliveryLimit; i++ {
		p, ok := reg.startDelivery("api-worker@hostA", "body", adapterTestMsgID, time.Second)
		if !ok {
			t.Fatalf("delivery %d was not handed", i+1)
		}
		reg.markHanded(p.id)
	}
	reg.deliveryMu.Lock()
	pending := len(reg.pending)
	reg.deliveryMu.Unlock()
	if pending != adapterDeliveryLimit {
		t.Fatalf("pending deliveries = %d, want %d", pending, adapterDeliveryLimit)
	}
	if got := reg.hand(context.Background(), "api-worker@hostA", "body", adapterTestMsgID, time.Second); got != handNotWritten {
		t.Fatalf("65th hand-off = %v, want handNotWritten", got)
	}
}

// TestAdapterDeliverySettlement checks the settlement of queued and handed
// attempts when a registration ends, and that a removed agent's snapshot reports
// handGone.
func TestAdapterDeliverySettlement(t *testing.T) {
	t.Run("last registration", func(t *testing.T) {
		c := &adapterReg{
			deliveries:     newDeliveryQueue(),
			nextDeliveryID: 1,
			pending:        make(map[uint64]*handedDelivery),
		}
		queued, ok := c.startDelivery("s@hostA", "body", adapterTestMsgID, time.Second)
		if !ok {
			t.Fatal("queued delivery was not accepted")
		}
		handed, ok := c.startDelivery("s@hostA", "body", adapterTestMsgID, time.Second)
		if !ok {
			t.Fatal("handed delivery was not accepted")
		}
		c.markHanded(handed.id)
		c.settleDeliveries(true)
		if queued.result != handGone {
			t.Errorf("queued result = %v, want handGone when the agent leaves", queued.result)
		}
		if handed.result != handUncertain {
			t.Errorf("handed result = %v, want handUncertain", handed.result)
		}
	})

	t.Run("another registration stays", func(t *testing.T) {
		c := &adapterReg{
			deliveries:     newDeliveryQueue(),
			nextDeliveryID: 1,
			pending:        make(map[uint64]*handedDelivery),
		}
		queued, ok := c.startDelivery("s@hostA", "body", adapterTestMsgID, time.Second)
		if !ok {
			t.Fatal("queued delivery was not accepted")
		}
		c.settleDeliveries(false)
		if queued.result != handNotWritten {
			t.Errorf("queued result = %v, want handNotWritten", queued.result)
		}
	})

	t.Run("expiry", func(t *testing.T) {
		c := &adapterReg{
			deliveries:     newDeliveryQueue(),
			nextDeliveryID: 1,
			pending:        make(map[uint64]*handedDelivery),
		}
		queued, ok := c.startDelivery("s@hostA", "body", adapterTestMsgID, time.Second)
		if !ok {
			t.Fatal("queued delivery was not accepted")
		}
		if got := c.expireDelivery(queued); got != handNotWritten {
			t.Errorf("queued expiry = %v, want handNotWritten", got)
		}
		handed, ok := c.startDelivery("s@hostA", "body", adapterTestMsgID, time.Second)
		if !ok {
			t.Fatal("handed delivery was not accepted")
		}
		c.markHanded(handed.id)
		if got := c.expireDelivery(handed); got != handUncertain {
			t.Errorf("handed expiry = %v, want handUncertain", got)
		}
	})

	t.Run("snapshot after removal", func(t *testing.T) {
		tb := newTestBroker(t)
		target, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
		snap, ok := tb.b.lookupAgent(AgentID(complete.GetAgentId()))
		if !ok || snap.Hand == nil {
			t.Fatal("the adapter snapshot has no hand-off")
		}
		target.cancel()
		waitForReg(t, "the agent to leave", func() bool { return tb.lockedAgentCount() == 0 })
		if got := snap.Hand.Hand(context.Background(), "api-worker@hostA", "body", adapterTestMsgID, time.Second); got != handGone {
			t.Fatalf("hand-off after removal = %v, want handGone", got)
		}
	})
}

// TestAdapterDeliveryOnlyTargetRegistration checks that a delivery reaches the
// target agent's registration and not another agent's on the same connection.
func TestAdapterDeliveryOnlyTargetRegistration(t *testing.T) {
	tb := newTestBroker(t)
	attachTestDelivery(t, tb, adapterSettings())
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	other, otherComplete := registerAdapter(t, tb, &localpb.Registration{Name: "backend", StableId: "other-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId(), otherComplete.GetAgentId())

	errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "only you")
	delivery := target.delivery(eventTimeout)
	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if err := <-errs; err != nil {
		t.Fatalf("Send = %v, want success", err)
	}
	other.expectNoEvent(150 * time.Millisecond)
}

// TestAdapterDeliveryInvisibleTarget checks that a target the caller cannot see
// receives nothing.
func TestAdapterDeliveryInvisibleTarget(t *testing.T) {
	tb := newTestBroker(t)
	attachTestDelivery(t, tb, adapterSettings())
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, _ := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId())

	errs := startSend(t, tb, callerComplete.GetAgentId(), "frontend@hostA", "hidden")
	err := <-errs
	if err == nil {
		t.Fatal("Send = nil, want an error for an invisible target")
	}
	target.expectNoEvent(150 * time.Millisecond)
}

// recordedBlockedStream is a Local_RegisterAgentServer whose Send blocks until
// the test releases it and records every downstream frame it was asked to send.
type recordedBlockedStream struct {
	grpc.ServerStream

	ctx         context.Context
	first       *localpb.AgentUp
	sendStarted chan struct{}
	release     chan struct{}
	sent        chan *localpb.AgentDown
}

func (s *recordedBlockedStream) Context() context.Context { return s.ctx }

func (s *recordedBlockedStream) Recv() (*localpb.AgentUp, error) {
	if s.first != nil {
		first := s.first
		s.first = nil
		return first, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *recordedBlockedStream) Send(down *localpb.AgentDown) error {
	select {
	case s.sendStarted <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	s.sent <- down
	return nil
}

// TestAdapterDeliverySettledBeforeHandoffNotSent checks that an attempt settled
// before the sender begins its Send is dropped and never reaches the stream.
func TestAdapterDeliverySettledBeforeHandoffNotSent(t *testing.T) {
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &recordedBlockedStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "frontend", StableId: "target-1"},
		}},
		sendStarted: make(chan struct{}, 1),
		release:     make(chan struct{}),
		sent:        make(chan *localpb.AgentDown, 8),
	}
	handlerErr := make(chan error, 1)
	go func() {
		err := tb.b.RegisterAgent(stream)
		cancel()
		handlerErr <- err
	}()

	// The sender is blocked in the registration_complete Send, so a delivery
	// queued now cannot be handed off until the stream is released.
	select {
	case <-stream.sendStarted:
	case <-time.After(eventTimeout):
		t.Fatal("registration_complete was not sent")
	}
	var reg *adapterReg
	waitForReg(t, "the adapter registration", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		for _, a := range tb.b.agents {
			if len(a.regs) > 0 {
				reg = a.regs[0]
				return true
			}
		}
		return false
	})

	// The attempt times out while its delivery still waits behind the blocked
	// Send, so it is settled as not handed before the sender reaches it.
	if got := reg.hand(context.Background(), "api-worker@hostA", "body", adapterTestMsgID, 300*time.Millisecond); got != handNotWritten {
		t.Fatalf("expired attempt = %v, want handNotWritten", got)
	}
	close(stream.release)

	select {
	case down := <-stream.sent:
		if down.GetRegistrationComplete() == nil {
			t.Fatalf("first frame = %v, want registration_complete", down)
		}
	case <-time.After(eventTimeout):
		t.Fatal("registration_complete did not reach the stream")
	}
	select {
	case down := <-stream.sent:
		t.Fatalf("the settled delivery reached the stream: %v", down.GetDelivery())
	case <-time.After(200 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-handlerErr:
		if err != nil {
			t.Fatalf("RegisterAgent = %v, want nil", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("RegisterAgent did not return")
	}
}

// TestAdapterDeliveryLimitCountsQueued checks that the delivery limit counts
// attempts queued but not yet handed, so the 65th concurrent attempt is not
// handed.
func TestAdapterDeliveryLimitCountsQueued(t *testing.T) {
	c := &adapterReg{
		deliveries:     newDeliveryQueue(),
		nextDeliveryID: 1,
		pending:        make(map[uint64]*handedDelivery),
	}

	attempts := adapterDeliveryLimit + 1
	results := make(chan bool, attempts)
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok := c.startDelivery("api-worker@hostA", "body", adapterTestMsgID, time.Second)
			results <- ok
		}()
	}
	wg.Wait()
	close(results)

	accepted, refused := 0, 0
	for ok := range results {
		if ok {
			accepted++
		} else {
			refused++
		}
	}
	if accepted != adapterDeliveryLimit || refused != 1 {
		t.Fatalf("concurrent attempts: accepted %d, refused %d; want %d accepted and 1 refused",
			accepted, refused, adapterDeliveryLimit)
	}
}

// TestAdapterDeliveryQueueBoundedWhenStreamStalls checks that an attempt settled
// before the sender reaches its frame leaves no frame queued, so a stalled stream
// cannot make the delivery queue grow without bound.
func TestAdapterDeliveryQueueBoundedWhenStreamStalls(t *testing.T) {
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &stalledAgentStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "frontend", StableId: "target-1"},
		}},
		sendStarted: make(chan struct{}, 1),
		sendRelease: make(chan struct{}),
	}
	go func() { _ = tb.b.RegisterAgent(stream) }()
	select {
	case <-stream.sendStarted:
	case <-time.After(eventTimeout):
		t.Fatal("registration_complete was not sent")
	}
	var reg *adapterReg
	waitForReg(t, "the adapter registration", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		for _, a := range tb.b.agents {
			if len(a.regs) > 0 {
				reg = a.regs[0]
				return true
			}
		}
		return false
	})

	for i := 0; i < 200; i++ {
		p, ok := reg.startDelivery("api-worker@hostA", "body", adapterTestMsgID, time.Second)
		if ok {
			reg.expireDelivery(p)
		}
		reg.deliveries.mu.Lock()
		queued := len(reg.deliveries.items)
		reg.deliveries.mu.Unlock()
		if queued > adapterDeliveryLimit {
			t.Fatalf("round %d: queued deliveries = %d, want at most %d", i+1, queued, adapterDeliveryLimit)
		}
	}
}

// TestAdapterDeliveryUnhandedReportIgnored checks that a report for a delivery id
// that was assigned but not yet sent is ignored: the id is unknown to the adapter
// until it is handed, so the attempt keeps waiting and then expires as not
// written.
func TestAdapterDeliveryUnhandedReportIgnored(t *testing.T) {
	c := &adapterReg{
		deliveries:     newDeliveryQueue(),
		nextDeliveryID: 1,
		pending:        make(map[uint64]*handedDelivery),
	}
	p, ok := c.startDelivery("api-worker@hostA", "body", adapterTestMsgID, time.Second)
	if !ok {
		t.Fatal("the delivery was not accepted")
	}
	if c.settleReport(p.id, handWritten) {
		t.Fatal("a report for a delivery not yet handed was accepted")
	}
	if got := c.expireDelivery(p); got != handNotWritten {
		t.Fatalf("expired attempt = %v, want handNotWritten", got)
	}
	if c.settleReport(p.id, handWritten) {
		t.Fatal("a report for a settled delivery was accepted")
	}
}

// TestAdapterDeliveryHandoffAnotherAccountGone checks that a hand-off snapshot
// taken for one account's agent does not reach another account's agent that later
// holds the same ID.
func TestAdapterDeliveryHandoffAnotherAccountGone(t *testing.T) {
	tb := newTestBroker(t)
	target, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	id := AgentID(complete.GetAgentId())
	snap, ok := tb.b.lookupAgent(id)
	if !ok || snap.Hand == nil {
		t.Fatal("the adapter snapshot has no hand-off")
	}
	target.cancel()
	waitForReg(t, "the agent to leave", func() bool { return tb.lockedAgentCount() == 0 })

	foreign := &adapterReg{
		deliveries:     newDeliveryQueue(),
		nextDeliveryID: 1,
		pending:        make(map[uint64]*handedDelivery),
	}
	tb.b.mu.Lock()
	tb.b.agents[id] = &agent{
		id:     id,
		caller: Caller{UID: uint32(os.Geteuid()) + 1},
		name:   "frontend",
		public: make(map[string]string),
		regs:   []*adapterReg{foreign},
	}
	tb.b.mu.Unlock()

	if got := snap.Hand.Hand(context.Background(), "api-worker@hostA", "body", adapterTestMsgID, 300*time.Millisecond); got != handGone {
		t.Fatalf("hand-off to another account's agent = %v, want handGone", got)
	}
	foreign.deliveries.mu.Lock()
	queued := len(foreign.deliveries.items)
	foreign.deliveries.mu.Unlock()
	if queued != 0 {
		t.Fatalf("the other account's registration received %d deliveries, want 0", queued)
	}
}

// TestAdapterDeliveryClosedRegistrationGone checks that an attempt reaching a
// registration whose agent has left reports gone, while one reaching a
// registration that closed with the agent still registered reports not written.
func TestAdapterDeliveryClosedRegistrationGone(t *testing.T) {
	gone := &adapterReg{
		deliveries:     newDeliveryQueue(),
		nextDeliveryID: 1,
		pending:        make(map[uint64]*handedDelivery),
	}
	gone.settleDeliveries(true)
	if got := gone.hand(context.Background(), "s@hostA", "body", adapterTestMsgID, time.Second); got != handGone {
		t.Fatalf("hand-off on a registration whose agent left = %v, want handGone", got)
	}

	stays := &adapterReg{
		deliveries:     newDeliveryQueue(),
		nextDeliveryID: 1,
		pending:        make(map[uint64]*handedDelivery),
	}
	stays.settleDeliveries(false)
	if got := stays.hand(context.Background(), "s@hostA", "body", adapterTestMsgID, time.Second); got != handNotWritten {
		t.Fatalf("hand-off on a closed registration with the agent still registered = %v, want handNotWritten", got)
	}
}

// deliveryBlockingStream is a Local_RegisterAgentServer that lets other
// downstream frames through and blocks on a delivery's Send until the test
// releases it.
type deliveryBlockingStream struct {
	grpc.ServerStream

	ctx         context.Context
	first       *localpb.AgentUp
	sendStarted chan struct{}
	release     chan struct{}
}

func (s *deliveryBlockingStream) Context() context.Context { return s.ctx }

func (s *deliveryBlockingStream) Recv() (*localpb.AgentUp, error) {
	if s.first != nil {
		first := s.first
		s.first = nil
		return first, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *deliveryBlockingStream) Send(down *localpb.AgentDown) error {
	if down.GetDelivery() == nil {
		return nil
	}
	select {
	case s.sendStarted <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// TestAdapterDeliveryExpiresDuringSend checks that an attempt expires while its
// frame is blocked in Send, so it must be settled as uncertain rather than
// retried and delivered twice. A sender that marks the attempt handed only after
// Send returns would report it as not written and retry it.
func TestAdapterDeliveryExpiresDuringSend(t *testing.T) {
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &deliveryBlockingStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "frontend", StableId: "target-1"},
		}},
		sendStarted: make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	go func() { _ = tb.b.RegisterAgent(stream) }()
	var reg *adapterReg
	waitForReg(t, "the adapter registration", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		for _, a := range tb.b.agents {
			if len(a.regs) > 0 {
				reg = a.regs[0]
				return true
			}
		}
		return false
	})

	results := make(chan handResult, 1)
	go func() {
		results <- reg.hand(context.Background(), "api-worker@hostA", "body", adapterTestMsgID, adapterHandoffGrace+100*time.Millisecond)
	}()
	select {
	case <-stream.sendStarted:
	case <-time.After(eventTimeout):
		t.Fatal("the delivery was not sent")
	}
	select {
	case got := <-results:
		if got != handUncertain {
			t.Fatalf("attempt expired during its own send = %v, want handUncertain", got)
		}
	case <-time.After(eventTimeout):
		t.Fatal("the attempt did not expire")
	}
	close(stream.release)
}

// TestAdapterDeliveryWithinGraceNotHanded checks that an attempt whose duration
// does not exceed the hand-off grace is not made, so the client receives no
// delivery and the attempt reports not written.
func TestAdapterDeliveryWithinGraceNotHanded(t *testing.T) {
	tb := newTestBroker(t)
	target, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	snap, ok := tb.b.lookupAgent(AgentID(complete.GetAgentId()))
	if !ok || snap.Hand == nil {
		t.Fatal("the adapter snapshot has no hand-off")
	}
	if got := snap.Hand.Hand(context.Background(), "api-worker@hostA", "body", adapterTestMsgID, adapterHandoffGrace); got != handNotWritten {
		t.Fatalf("hand-off at the grace duration = %v, want handNotWritten", got)
	}
	target.expectNoEvent(150 * time.Millisecond)
}

// TestAdapterDeliveryDoesNotCountTowardEventBacklog checks that 64 queued
// deliveries plus one waiting registration event stay under the queue's own
// limit, so an unread stream is not ended for events it never had.
func TestAdapterDeliveryDoesNotCountTowardEventBacklog(t *testing.T) {
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &stalledAgentStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "frontend", StableId: "target-1"},
		}},
		sendStarted: make(chan struct{}, 1),
		sendRelease: make(chan struct{}),
	}
	handlerErr := make(chan error, 1)
	go func() {
		err := tb.b.RegisterAgent(stream)
		cancel()
		handlerErr <- err
	}()
	select {
	case <-stream.sendStarted:
	case <-time.After(eventTimeout):
		t.Fatal("registration_complete was not sent")
	}
	var reg *adapterReg
	waitForReg(t, "the adapter registration", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		for _, a := range tb.b.agents {
			if len(a.regs) > 0 {
				reg = a.regs[0]
				return true
			}
		}
		return false
	})
	for i := 0; i < adapterDeliveryLimit; i++ {
		if _, ok := reg.startDelivery("api-worker@hostA", "body", adapterTestMsgID, time.Second); !ok {
			t.Fatalf("delivery %d was not accepted", i+1)
		}
	}
	reg.out.push(agentChangedDown("agent-x", "x@hostA"))
	select {
	case err := <-handlerErr:
		t.Fatalf("the stream ended after 64 deliveries and one event: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
}

// TestAdapterDeliveryFileOffer checks that a file Send through the RPC reaches
// the target's registration with the file, the sender's unique address and
// sender_allowed.
func TestAdapterDeliveryFileOffer(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	tb.b.startAcceptFrom()
	d := attachTestDelivery(t, tb, adapterSettings())
	d.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	errs := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		_, err := tb.client.Send(ctx, &localpb.SendRequest{
			AgentId: callerComplete.GetAgentId(), ToAddress: "frontend@hostA",
			File: offer, MessageId: fileSendMsgID,
		})
		errs <- err
	}()
	delivery := target.delivery(eventTimeout)
	if !proto.Equal(delivery.GetFile(), offer) {
		t.Fatalf("delivery file = %v, want the offer", delivery.GetFile())
	}
	if delivery.GetText() != "" {
		t.Fatalf("file delivery text = %q, want empty", delivery.GetText())
	}
	callerAddr, err := ParseAddress(callerComplete.GetAgentUniqueAddress())
	if err != nil {
		t.Fatalf("parsing the caller's unique address: %v", err)
	}
	// The delivery's peer view reports fingerprint 0x08 as this Broker's own;
	// the field still carries all 64 digits, as the local interface requires.
	if got, want := delivery.GetSenderUniqueAddress(), FormatUniqueFull(callerAddr.Name, callerAddr.Ref, [32]byte{0x08}); got != want {
		t.Fatalf("sender_unique_address = %q, want the full-fingerprint %q", got, want)
	}
	if !delivery.GetSenderAllowed() {
		t.Fatal("sender_allowed is false on an offer")
	}
	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if err := <-errs; err != nil {
		t.Fatalf("Send = %v, want success", err)
	}
}

// TestSendRPCFileExclusive checks that a Send carries a message or a file, not
// both and not neither.
func TestSendRPCFileExclusive(t *testing.T) {
	tb := newTestBroker(t)
	d := attachTestDelivery(t, tb, adapterSettings())
	d.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	cases := []*localpb.SendRequest{
		{AgentId: callerComplete.GetAgentId(), ToAddress: "nobody@hostA", Message: "hello", File: fullOffer("11111111-2222-4333-8444-555555555555")},
		{AgentId: callerComplete.GetAgentId(), ToAddress: "nobody@hostA"},
	}
	for i, req := range cases {
		_, err := tb.client.Send(context.Background(), req)
		wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		if err == nil {
			t.Fatalf("case %d was accepted", i)
		}
	}
}

// TestAdapterDeliveryFileOfferDenied checks that the hand-off evaluates
// files.accept_from and puts its refusal on Delivery.sender_allowed.
func TestAdapterDeliveryFileOfferDenied(t *testing.T) {
	tb := newTestBroker(t)
	d := attachTestDelivery(t, tb, adapterSettings())
	d.deps.Offers = newOfferTable(
		func() time.Time { return time.Now() },
		func() time.Duration { return 5 * time.Minute },
		func() time.Duration { return 30 * time.Minute },
		nil,
		func(offerSide) string { return "direct" },
	)
	// Only agents of another Broker are admitted, so this Broker's sender is
	// refused.
	tb.cfg.setValue("files.accept_from", config.Value{
		Kind:    config.KindStringList,
		Strings: []string{"*@" + strings.Repeat("f", 64)},
	})
	tb.b.startAcceptFrom()
	_, callerComplete := registerAdapter(t, tb, &localpb.Registration{Name: "api-worker", StableId: "caller-1"})
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	joinSameTopic(t, tb, callerComplete.GetAgentId(), targetComplete.GetAgentId())

	offer := fullOffer("11111111-2222-4333-8444-555555555555")
	errs := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		_, err := tb.client.Send(ctx, &localpb.SendRequest{
			AgentId: callerComplete.GetAgentId(), ToAddress: "frontend@hostA",
			File: offer, MessageId: fileSendMsgID,
		})
		errs <- err
	}()
	delivery := target.delivery(eventTimeout)
	if delivery.GetSenderAllowed() {
		t.Fatal("sender_allowed is true for an offer the list does not admit")
	}
	if delivery.GetFile() == nil {
		t.Fatal("the refused offer was not handed to the adapter")
	}
	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if err := <-errs; err != nil {
		t.Fatalf("Send = %v, want success", err)
	}
}

// TestAdapterDeliveryFileNonOfferNotAllowed checks that a non-offer file message
// reaches the adapter with sender_allowed false even when the list admits every
// sender, so the hand-off evaluates the list only for an offer.
func TestAdapterDeliveryFileNonOfferNotAllowed(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	tb.b.startAcceptFrom()
	attachTestDelivery(t, tb, adapterSettings())
	target, complete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-1"})
	snap, ok := tb.b.lookupAgent(AgentID(complete.GetAgentId()))
	if !ok {
		t.Fatal("the target is not in the agent table")
	}
	fh, ok := snap.Hand.(fileHandoff)
	if !ok {
		t.Fatal("the target's hand-off does not take file messages")
	}
	msg := fileHandoffMessage{
		MessageID:         fileSendMsgID,
		File:              declineMsg("11111111-2222-4333-8444-555555555555"),
		SenderFingerprint: [32]byte{1},
		SenderID:          strings.Repeat("d", 64),
	}
	results := make(chan handResult, 1)
	go func() { results <- fh.HandFile(context.Background(), msg, eventTimeout) }()
	delivery := target.delivery(eventTimeout)
	if delivery.GetSenderAllowed() {
		t.Fatal("sender_allowed is true on a non-offer file message")
	}
	target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
	if got := <-results; got != handWritten {
		t.Fatalf("HandFile = %v, want written", got)
	}
}

// TestSenderAllowedWithoutPolicy checks that a hand-off without a policy admits
// nobody.
func TestSenderAllowedWithoutPolicy(t *testing.T) {
	if (adapterHandoff{broker: &Broker{}}).senderAllowed([32]byte{1}, "sender") {
		t.Error("a Broker without a policy admitted a sender")
	}
	if (adapterHandoff{}).senderAllowed([32]byte{1}, "sender") {
		t.Error("a hand-off without a Broker admitted a sender")
	}
}
