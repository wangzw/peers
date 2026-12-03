package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/envelope"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

// testAdapterSeq keeps the default stable identifier of a test adapter unique
// within the test binary.
var testAdapterSeq atomic.Uint64

// testAdapterOption changes the statement registerAgentAs sends.
type testAdapterOption func(*testAdapterStatement)

// testAdapterStatement is the registration statement a test adapter opens with.
type testAdapterStatement struct {
	stableID   string
	socketPath string
	status     *localpb.AgentStatus
}

// withStableID states the plain form's stable identifier string.
func withStableID(id string) testAdapterOption {
	return func(s *testAdapterStatement) { s.stableID = id }
}

// withInboxSocket states the socket form: the stable identifier string and the
// inbox socket path are both path.
func withInboxSocket(path string) testAdapterOption {
	return func(s *testAdapterStatement) {
		s.stableID = path
		s.socketPath = path
	}
}

// withStatus states the status the registration carries.
func withStatus(status localpb.AgentStatus) testAdapterOption {
	return func(s *testAdapterStatement) { s.status = &status }
}

// testAdapter is one adapter registration driven from a test: a pump is the only
// Recv caller, routes each downstream frame, and answers deliveries from the
// current answer.
type testAdapter struct {
	t      *testing.T
	tb     *testBroker
	stream localpb.Local_RegisterAgentClient
	cancel context.CancelFunc

	id      AgentID
	address string

	mu                 sync.Mutex
	answer             localpb.DeliveryOutcome
	detail             string
	recordedDeliveries []*localpb.Delivery
	deliveryRead       int
	changes            []*localpb.AgentChangedEvent
	changeRead         int

	wakeDelivery chan struct{}
	wakeChange   chan struct{}
	complete     chan *localpb.RegistrationComplete
	sendMu       sync.Mutex
	errs         chan error
}

// registerAgentAs opens one RegisterAgent stream, sends a registration and
// waits for registration_complete. client may be nil for tb.client; the
// connection's account is the caller's, as Deps.ReadPeerCred gives it.
func registerAgentAs(t *testing.T, tb *testBroker, client localpb.LocalClient, name string, opts ...testAdapterOption) *testAdapter {
	t.Helper()
	if client == nil {
		client = tb.client
	}
	statement := testAdapterStatement{
		stableID: fmt.Sprintf("adapter-%d", testAdapterSeq.Add(1)),
	}
	for _, opt := range opts {
		opt(&statement)
	}
	reg := &localpb.Registration{
		Name:            name,
		StableId:        statement.stableID,
		InboxSocketPath: statement.socketPath,
		Status:          statement.status,
	}

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.RegisterAgent(ctx)
	if err != nil {
		cancel()
		t.Fatalf("RegisterAgent: %v", err)
	}
	if err := stream.Send(&localpb.AgentUp{
		Event: &localpb.AgentUp_Registration{Registration: reg},
	}); err != nil {
		cancel()
		t.Fatalf("send the registration: %v", err)
	}

	a := &testAdapter{
		t:            t,
		tb:           tb,
		stream:       stream,
		cancel:       cancel,
		answer:       localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED,
		wakeDelivery: make(chan struct{}, 1),
		wakeChange:   make(chan struct{}, 1),
		complete:     make(chan *localpb.RegistrationComplete, 1),
		errs:         make(chan error, 1),
	}
	go a.pump(ctx)
	t.Cleanup(cancel)

	select {
	case complete := <-a.complete:
		a.id = AgentID(complete.GetAgentId())
		a.address = complete.GetAgentAddress()
	case err := <-a.errs:
		t.Fatalf("registration stream ended before registration_complete: %v", err)
	case <-time.After(eventTimeout):
		t.Fatalf("no registration_complete within %s", eventTimeout)
	}
	return a
}

// pump is the only Recv caller: it records deliveries and answers them, and
// routes agent_changed events and the stream's end to the test.
func (a *testAdapter) pump(ctx context.Context) {
	for {
		down, err := a.stream.Recv()
		if err != nil {
			select {
			case a.errs <- err:
			default:
			}
			return
		}
		switch {
		case down.GetRegistrationComplete() != nil:
			select {
			case a.complete <- down.GetRegistrationComplete():
			default:
			}
		case down.GetDelivery() != nil:
			delivery := down.GetDelivery()
			a.mu.Lock()
			a.recordedDeliveries = append(a.recordedDeliveries, delivery)
			outcome, detail := a.answer, a.detail
			a.mu.Unlock()
			notify(a.wakeDelivery)
			if outcome == localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNSPECIFIED {
				continue
			}
			// A send failure means the stream is ending, which Recv reports; the
			// report is not worth a fatal call from this goroutine.
			_ = a.send(&localpb.AgentUp{
				Event: &localpb.AgentUp_DeliveryReport{
					DeliveryReport: &localpb.DeliveryReport{
						DeliveryId: delivery.GetDeliveryId(),
						Outcome:    outcome,
						Detail:     detail,
					},
				},
			})
		case down.GetAgentChanged() != nil:
			a.mu.Lock()
			a.changes = append(a.changes, down.GetAgentChanged())
			a.mu.Unlock()
			notify(a.wakeChange)
		}
	}
}

// send writes one upstream frame, serialized with the pump's reports.
func (a *testAdapter) send(up *localpb.AgentUp) error {
	a.sendMu.Lock()
	defer a.sendMu.Unlock()
	return a.stream.Send(up)
}

// rename sends a name report.
func (a *testAdapter) rename(name string) {
	a.t.Helper()
	if err := a.send(&localpb.AgentUp{
		Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: name}},
	}); err != nil {
		a.t.Fatalf("send name_report: %v", err)
	}
}

// setStatus sends a status report.
func (a *testAdapter) setStatus(status localpb.AgentStatus) {
	a.t.Helper()
	if err := a.send(&localpb.AgentUp{
		Event: &localpb.AgentUp_StatusReport{StatusReport: &localpb.StatusReport{Status: status}},
	}); err != nil {
		a.t.Fatalf("send status_report: %v", err)
	}
}

// changed returns the next agent_changed event within d.
func (a *testAdapter) changed(d time.Duration) *localpb.AgentChangedEvent {
	a.t.Helper()
	deadline := time.Now().Add(d)
	for {
		a.mu.Lock()
		if a.changeRead < len(a.changes) {
			event := a.changes[a.changeRead]
			a.changeRead++
			a.mu.Unlock()
			return event
		}
		a.mu.Unlock()
		wait := time.Until(deadline)
		if wait <= 0 {
			a.t.Fatalf("no agent_changed event within %s", d)
		}
		select {
		case <-a.wakeChange:
		case err := <-a.errs:
			a.t.Fatalf("registration stream ended: %v", err)
		case <-time.After(wait):
			a.t.Fatalf("no agent_changed event within %s", d)
		}
	}
}

// expectNoChange fails when an agent_changed event arrives within d.
func (a *testAdapter) expectNoChange(d time.Duration) {
	a.t.Helper()
	deadline := time.Now().Add(d)
	for {
		a.mu.Lock()
		pending := len(a.changes) - a.changeRead
		a.mu.Unlock()
		if pending > 0 {
			a.t.Fatalf("unexpected agent_changed event")
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return
		}
		select {
		case <-a.wakeChange:
		case err := <-a.errs:
			a.t.Fatalf("registration stream ended unexpectedly: %v", err)
		case <-time.After(wait):
			return
		}
	}
}

// answerWith changes how later deliveries are answered. UNSPECIFIED sends no
// report.
func (a *testAdapter) answerWith(outcome localpb.DeliveryOutcome, detail string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answer = outcome
	a.detail = detail
}

// waitDelivery returns the next unread delivery within d.
func (a *testAdapter) waitDelivery(d time.Duration) *localpb.Delivery {
	a.t.Helper()
	deadline := time.Now().Add(d)
	for {
		a.mu.Lock()
		if a.deliveryRead < len(a.recordedDeliveries) {
			delivery := a.recordedDeliveries[a.deliveryRead]
			a.deliveryRead++
			a.mu.Unlock()
			return delivery
		}
		a.mu.Unlock()
		wait := time.Until(deadline)
		if wait <= 0 {
			a.t.Fatalf("no delivery within %s", d)
		}
		select {
		case <-a.wakeDelivery:
		case err := <-a.errs:
			a.t.Fatalf("registration stream ended: %v", err)
		case <-time.After(wait):
			a.t.Fatalf("no delivery within %s", d)
		}
	}
}

// deliveries returns every delivery recorded so far.
func (a *testAdapter) deliveries() []*localpb.Delivery {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]*localpb.Delivery(nil), a.recordedDeliveries...)
}

// close ends the stream and returns once this registration has detached, which
// is at once when another registration still holds the agent.
func (a *testAdapter) close() {
	a.t.Helper()
	attached := a.registrationCount()
	a.cancel()
	waitForReg(a.t, "the registration to detach", func() bool {
		a.tb.b.mu.Lock()
		defer a.tb.b.mu.Unlock()
		agent, ok := a.tb.b.agents[a.id]
		return !ok || len(agent.regs) < attached
	})
}

// registrationCount returns how many streams the agent holds.
func (a *testAdapter) registrationCount() int {
	a.tb.b.mu.Lock()
	defer a.tb.b.mu.Unlock()
	agent, ok := a.tb.b.agents[a.id]
	if !ok {
		return 0
	}
	return len(agent.regs)
}

// notify wakes a waiter without blocking.
func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// testInboxSocket returns a listening Unix socket owned by the test's account,
// closed at cleanup.
func testInboxSocket(t *testing.T) string {
	t.Helper()
	path := socktest.Path(t, "inbox.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen on %s: %v", path, err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return path
}

// handTestAgent returns a delivery test's agent view for an adapter registered
// with the plain statement: its ID, normalized name, six-character ref, account
// and hand-off.
func handTestAgent(name, stableID string, uid uint32, hand handoff) agentView {
	id, _, err := checkStatement(uid, name, stableID, "")
	if err != nil {
		panic("handTestAgent: " + err.Error())
	}
	return agentView{
		ID:   string(id),
		Name: envelope.NormalizeName(name),
		Ref:  string(id)[:6],
		UID:  uid,
		Hand: hand,
	}
}

func waitForReg(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	return socktest.Dir(t)
}

func mustAgentID(t *testing.T, socketPath string) AgentID {
	t.Helper()
	id, _, err := AgentIDFor(socketPath)
	if err != nil {
		t.Fatalf("AgentIDFor(%q): %v", socketPath, err)
	}
	return id
}

func errorCode(err error) localpb.ErrorCode {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return localpb.ErrorCode_ERROR_CODE_UNSPECIFIED
}

func (tb *testBroker) lockedAgentCount() int {
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	return len(tb.b.agents)
}

func (tb *testBroker) lockedConnCount(id AgentID) int {
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	a, ok := tb.b.agents[id]
	if !ok {
		return 0
	}
	return len(a.conns)
}

func drainNotify(ch chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// TestAgentRegHelperRegistration checks that a plain registration completes and
// its agent is in the table with the stated status and address.
func TestAgentRegHelperRegistration(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "bot", withStableID("room-7"), withStatus(localpb.AgentStatus_AGENT_STATUS_BUSY))

	if got := tb.lockedAgentCount(); got != 1 {
		t.Fatalf("agent count = %d, want 1", got)
	}
	tb.b.mu.Lock()
	tableAgent, ok := tb.b.agents[a.id]
	name := ""
	if ok {
		name = tableAgent.name
	}
	tb.b.mu.Unlock()
	if !ok {
		t.Fatalf("agent %s is not in the table", a.id)
	}
	if got := name; got != "bot" {
		t.Errorf("table name = %q, want bot", got)
	}
	if got := a.address; got != "bot@hostA" {
		t.Errorf("address = %q, want bot@hostA", got)
	}
	entry := statusEntry(t, tb, string(a.id))
	if entry == nil {
		t.Fatal("Status lists no entry for the agent")
	}
	if got := entry.GetStatus(); got != localpb.AgentStatus_AGENT_STATUS_BUSY {
		t.Errorf("status = %v, want busy", got)
	}
}

// TestAgentRegHelperSocketForm checks that the socket form registers with the ID
// the socket path derives and that testInboxSocket provides an owned socket.
func TestAgentRegHelperSocketForm(t *testing.T) {
	tb := newTestBroker(t)
	socket := testInboxSocket(t)
	a := registerAgentAs(t, tb, nil, "bot", withInboxSocket(socket))

	if want := mustAgentID(t, socket); a.id != want {
		t.Errorf("agent id = %q, want %q", a.id, want)
	}
	if got := tb.lockedAgentCount(); got != 1 {
		t.Fatalf("agent count = %d, want 1", got)
	}
}

// TestAgentRegHelperAnswers checks that answerWith reaches the Broker: ACCEPTED
// succeeds, NOT_ACCEPTED ends as inbox_unwritable and UNCERTAIN as
// delivery_unknown.
func TestAgentRegHelperAnswers(t *testing.T) {
	cases := []struct {
		name    string
		outcome localpb.DeliveryOutcome
		code    localpb.ErrorCode
		ok      bool
	}{
		{"accepted", localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, localpb.ErrorCode_ERROR_CODE_UNSPECIFIED, true},
		{"not accepted", localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED, localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, false},
		{"uncertain", localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN, localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t)
			attachTestDelivery(t, tb, adapterSettings())
			caller := registerAgentAs(t, tb, nil, "api-worker", withStableID("caller-1"))
			target := registerAgentAs(t, tb, nil, "frontend", withStableID("target-1"))
			joinSameTopic(t, tb, string(caller.id), string(target.id))

			target.answerWith(tc.outcome, "")
			errs := startSend(t, tb, string(caller.id), "frontend@hostA", "hello")
			delivery := target.waitDelivery(eventTimeout)
			if got := delivery.GetText(); got != "hello" {
				t.Errorf("delivery text = %q, want hello", got)
			}
			err := <-errs
			if tc.ok {
				if err != nil {
					t.Fatalf("Send = %v, want success", err)
				}
				return
			}
			adapterSendError(t, err, tc.code, "")
		})
	}
}

// TestAgentRegHelperClose checks that close returns with the agent gone, and at
// once when another registration still holds it.
func TestAgentRegHelperClose(t *testing.T) {
	t.Run("last registration", func(t *testing.T) {
		tb := newTestBroker(t)
		a := registerAgentAs(t, tb, nil, "bot", withStableID("room-1"))
		a.close()
		if got := tb.lockedAgentCount(); got != 0 {
			t.Fatalf("agent count after close = %d, want 0", got)
		}
	})

	t.Run("another registration holds the agent", func(t *testing.T) {
		tb := newTestBroker(t)
		first := registerAgentAs(t, tb, nil, "bot", withStableID("room-1"))
		second := registerAgentAs(t, tb, nil, "bot", withStableID("room-1"))
		first.close()
		if got := tb.lockedAgentCount(); got != 1 {
			t.Fatalf("agent count after one close = %d, want 1", got)
		}
		second.close()
		if got := tb.lockedAgentCount(); got != 0 {
			t.Fatalf("agent count after both closes = %d, want 0", got)
		}
	})
}

// TestAgentRegHelperChanged checks that a rename reaches agent_changed and a
// status report sends no agent_changed.
func TestAgentRegHelperChanged(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "bot", withStableID("room-1"))

	a.rename("renamed")
	changed := a.changed(eventTimeout)
	if got := changed.GetAgentAddress(); got != "renamed@hostA" {
		t.Errorf("agent_changed address = %q, want renamed@hostA", got)
	}
	if got := changed.GetPreviousName(); got != "bot" {
		t.Errorf("agent_changed previous_name = %q, want bot", got)
	}

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	a.expectNoChange(150 * time.Millisecond)
}

// TestAgentRegHelperHandTestAgentID checks that handTestAgent derives the
// registration_complete ID for the same name, stable identifier and account.
func TestAgentRegHelperHandTestAgentID(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "bot", withStableID("room-7"))

	hand := newScriptedHandoff(handWritten)
	view := handTestAgent("bot", "room-7", uint32(os.Geteuid()), hand)
	if view.ID != string(a.id) {
		t.Errorf("handTestAgent ID = %q, want %q", view.ID, a.id)
	}
	if got, want := view.Name, "bot"; got != want {
		t.Errorf("handTestAgent name = %q, want %q", got, want)
	}
	if got, want := view.Ref, string(a.id)[:6]; got != want {
		t.Errorf("handTestAgent ref = %q, want %q", got, want)
	}
	if got, want := view.UID, uint32(os.Geteuid()); got != want {
		t.Errorf("handTestAgent UID = %d, want %d", got, want)
	}
	if view.Hand != hand {
		t.Errorf("handTestAgent hand = %v, want the given hand-off", view.Hand)
	}
}

func assertOverflowLog(t *testing.T, tb *testBroker, id AgentID) {
	t.Helper()
	var overflow map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == overflowEventName {
			overflow = rec
		}
	}
	if overflow == nil {
		t.Fatalf("no %s record in the runtime log", overflowEventName)
	}
	if got := overflow["uid"]; got != float64(os.Geteuid()) {
		t.Fatalf("log uid = %v, want %d", got, os.Geteuid())
	}
	if got := overflow["agent"]; got != shortID(id) {
		t.Fatalf("log agent = %v, want %q", got, shortID(id))
	}
	if got := overflow["level"]; got != "WARN" {
		t.Fatalf("log level = %v, want WARN", got)
	}
}
