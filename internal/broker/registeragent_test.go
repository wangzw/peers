package broker

import (
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const protocolRefusalText = "a registration stream starts with one registration and carries no other"

// agentStream is one open RegisterAgent stream with a pump that is the only Recv
// caller, so tests can bound each wait independently.
type agentStream struct {
	t      *testing.T
	stream localpb.Local_RegisterAgentClient
	cancel context.CancelFunc
	events chan *localpb.AgentDown
	errs   chan error
}

func startAgentRegistration(t *testing.T, client localpb.LocalClient, reg *localpb.Registration) *agentStream {
	t.Helper()
	return startAgentFirstFrame(t, client, &localpb.AgentUp{
		Event: &localpb.AgentUp_Registration{Registration: reg},
	})
}

func startAgentFirstFrame(t *testing.T, client localpb.LocalClient, first *localpb.AgentUp) *agentStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.RegisterAgent(ctx)
	if err != nil {
		cancel()
		t.Fatalf("RegisterAgent: %v", err)
	}
	if err := stream.Send(first); err != nil {
		cancel()
		t.Fatalf("send the first registration frame: %v", err)
	}
	as := &agentStream{
		t:      t,
		stream: stream,
		cancel: cancel,
		events: make(chan *localpb.AgentDown, 32),
		errs:   make(chan error, 1),
	}
	go func() {
		for {
			down, err := stream.Recv()
			if err != nil {
				select {
				case as.errs <- err:
				default:
				}
				return
			}
			select {
			case as.events <- down:
			case <-ctx.Done():
				return
			}
		}
	}()
	t.Cleanup(cancel)
	return as
}

func (as *agentStream) next(d time.Duration) *localpb.AgentDown {
	as.t.Helper()
	select {
	case down := <-as.events:
		return down
	case err := <-as.errs:
		as.t.Fatalf("registration stream ended: %v", err)
	case <-time.After(d):
		as.t.Fatalf("no downstream event within %s", d)
	}
	return nil
}

func (as *agentStream) complete(d time.Duration) *localpb.RegistrationComplete {
	as.t.Helper()
	down := as.next(d)
	complete := down.GetRegistrationComplete()
	if complete == nil {
		as.t.Fatalf("downstream event = %v, want registration_complete", down)
	}
	return complete
}

func (as *agentStream) changed(d time.Duration) *localpb.AgentChangedEvent {
	as.t.Helper()
	down := as.next(d)
	changed := down.GetAgentChanged()
	if changed == nil {
		as.t.Fatalf("downstream event = %v, want agent_changed", down)
	}
	return changed
}

func (as *agentStream) expectNoEvent(d time.Duration) {
	as.t.Helper()
	select {
	case down := <-as.events:
		as.t.Fatalf("unexpected downstream event %v", down)
	case err := <-as.errs:
		as.t.Fatalf("registration stream ended unexpectedly: %v", err)
	case <-time.After(d):
	}
}

func (as *agentStream) closeErr(d time.Duration) error {
	as.t.Helper()
	select {
	case err := <-as.errs:
		return err
	case down := <-as.events:
		as.t.Fatalf("unexpected downstream event %v, want the stream to end", down)
	case <-time.After(d):
		as.t.Fatalf("the registration stream did not end within %s", d)
	}
	return nil
}

func (as *agentStream) sendName(name string) {
	as.t.Helper()
	if err := as.stream.Send(&localpb.AgentUp{
		Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: name}},
	}); err != nil {
		as.t.Fatalf("send name_report: %v", err)
	}
}

func (as *agentStream) sendStatus(value localpb.AgentStatus) {
	as.t.Helper()
	if err := as.stream.Send(&localpb.AgentUp{
		Event: &localpb.AgentUp_StatusReport{StatusReport: &localpb.StatusReport{Status: value}},
	}); err != nil {
		as.t.Fatalf("send status_report: %v", err)
	}
}

func testSessionReport(pid uint32, startedAtMs int64, sessionID string) *localpb.SessionReport {
	return &localpb.SessionReport{
		Pid:         pid,
		StartedAtMs: startedAtMs,
		SessionId:   sessionID,
	}
}

func agentErrorDetail(t *testing.T, err error) *localpb.ErrorDetail {
	t.Helper()
	if err == nil {
		t.Fatal("the stream ended without an error")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("error %v is not a gRPC status", err)
	}
	var detail *localpb.ErrorDetail
	for _, d := range st.Details() {
		if ed, ok := d.(*localpb.ErrorDetail); ok {
			detail = ed
		}
	}
	if detail == nil {
		t.Fatalf("status %v carries no ErrorDetail", st)
	}
	return detail
}

func assertAgentRefusal(t *testing.T, err error, code localpb.ErrorCode, message string) {
	t.Helper()
	detail := agentErrorDetail(t, err)
	if detail.GetCode() != code {
		t.Errorf("error code = %v, want %v", detail.GetCode(), code)
	}
	if detail.GetMessage() != message {
		t.Errorf("error message = %q, want %q", detail.GetMessage(), message)
	}
}

// TestRegisterAgentCompletesPlainForm checks that a plain-form statement
// completes with the derived identity and the local alias, and that the agent
// lists as idle to a same-account agent in a shared topic.
func TestRegisterAgentCompletesPlainForm(t *testing.T) {
	tb := newTestBroker(t)
	const stable = "room-7"
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: stable})
	complete := as.complete(eventTimeout)

	wantID, _, _ := checkStatement(uint32(os.Geteuid()), "bot", stable, "")
	if got := complete.GetAgentId(); got != string(wantID) {
		t.Errorf("agent_id = %q, want %q", got, wantID)
	}
	if got := complete.GetAgentAddress(); got != "bot@hostA" {
		t.Errorf("agent_address = %q, want bot@hostA", got)
	}
	if !complete.GetAutoJoin() {
		t.Error("auto_join = false, want true")
	}
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agent count = %d, want 1", n)
	}
}

// TestRegisterAgentRefusesFirstFrameNotRegistration checks the protocol refusal
// for a first frame that is not a registration.
func TestRegisterAgentRefusesFirstFrameNotRegistration(t *testing.T) {
	tb := newTestBroker(t)
	as := startAgentFirstFrame(t, tb.client, &localpb.AgentUp{
		Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: "bot"}},
	})
	assertAgentRefusal(t, as.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, protocolRefusalText)
	if n := tb.lockedAgentCount(); n != 0 {
		t.Fatalf("agent count = %d after a refused first frame, want 0", n)
	}
}

// TestRegisterAgentRefusesStatements covers every statement refusal of the
// design's table except the agent limit and the stream count.
func TestRegisterAgentRefusesStatements(t *testing.T) {
	cases := []struct {
		name    string
		reg     *localpb.Registration
		code    localpb.ErrorCode
		message string
	}{
		{
			name:    "empty stable identifier",
			reg:     &localpb.Registration{Name: "bot"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters",
		},
		{
			name:    "long stable identifier",
			reg:     &localpb.Registration{Name: "bot", StableId: strings.Repeat("a", 513)},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters",
		},
		{
			name:    "stable identifier with a control character",
			reg:     &localpb.Registration{Name: "bot", StableId: "a\x01b"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters",
		},
		{
			name:    "stable identifier with a format character",
			reg:     &localpb.Registration{Name: "bot", StableId: "a\u200bb"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters",
		},
		{
			name:    "relative inbox socket path",
			reg:     &localpb.Registration{Name: "bot", StableId: "rel/path", InboxSocketPath: "rel/path"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the inbox socket path must be absolute, contain no \"..\", and equal the stable identifier string",
		},
		{
			name:    "inbox socket path with a parent element",
			reg:     &localpb.Registration{Name: "bot", StableId: "/tmp/../x.sock", InboxSocketPath: "/tmp/../x.sock"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the inbox socket path must be absolute, contain no \"..\", and equal the stable identifier string",
		},
		{
			name:    "inbox socket path differs from the stable identifier",
			reg:     &localpb.Registration{Name: "bot", StableId: "stable-1", InboxSocketPath: "/tmp/x.sock"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the inbox socket path must be absolute, contain no \"..\", and equal the stable identifier string",
		},
		{
			name:    "non-compliant name",
			reg:     &localpb.Registration{Name: "Bad Name", StableId: "stable-1"},
			code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			message: "the name contains whitespace",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t)
			as := startAgentRegistration(t, tb.client, tc.reg)
			assertAgentRefusal(t, as.closeErr(eventTimeout), tc.code, tc.message)
			if n := tb.lockedAgentCount(); n != 0 {
				t.Fatalf("agent count = %d after refusal, want 0", n)
			}
		})
	}
}

// TestRegisterAgentRefusesUnownedInboxSocket checks the socket ownership checks:
// a regular file, and a socket owned by another uid than the caller's.
func TestRegisterAgentRefusesUnownedInboxSocket(t *testing.T) {
	t.Run("not a socket", func(t *testing.T) {
		tb := newTestBroker(t)
		path := filepath.Join(socktest.Dir(t), "not.sock")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}
		as := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "bot", StableId: path, InboxSocketPath: path,
		})
		assertAgentRefusal(t, as.closeErr(eventTimeout),
			localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "the inbox socket does not belong to this account")
	})

	t.Run("socket owned by another uid", func(t *testing.T) {
		socket := testInboxSocket(t)
		tb := newTestBroker(t, func(d *Deps) {
			d.AllowCaller = allowEveryCaller
			d.ReadPeerCred = func(net.Conn) (Caller, error) {
				return Caller{UID: 4004, Username: "nobody"}, nil
			}
		})
		as := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "bot", StableId: socket, InboxSocketPath: socket,
		})
		assertAgentRefusal(t, as.closeErr(eventTimeout),
			localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "the inbox socket does not belong to this account")
	})
}

// TestRegisterAgentRefusesAnotherAccountsID checks that an ID held by another
// account's agent is refused with permission_denied.
func TestRegisterAgentRefusesAnotherAccountsID(t *testing.T) {
	tb := newTestBroker(t)
	socket := testInboxSocket(t)
	id := mustAgentID(t, socket)

	tb.b.mu.Lock()
	tb.b.agents[id] = &agent{
		id:     id,
		caller: Caller{UID: uint32(os.Geteuid()) + 1},
		name:   "owned-elsewhere",
		public: make(map[string]string),
	}
	tb.b.mu.Unlock()

	as := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "bot", StableId: socket, InboxSocketPath: socket,
	})
	assertAgentRefusal(t, as.closeErr(eventTimeout),
		localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "the inbox socket does not belong to this account")
}

// TestRegisterAgentRefusesFailedAccountLookup checks the internal refusal when
// the caller's account cannot be looked up. It calls the handler directly,
// because the connection handshake performs the same lookup and would refuse
// the connection first.
func TestRegisterAgentRefusesFailedAccountLookup(t *testing.T) {
	resetUsernameCache(t)
	lookupUsername = func(uint32) (accountdb.User, error) {
		return accountdb.User{}, errors.New("lookup failed")
	}
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: 4100}},
	})
	stream := &stalledAgentStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "bot", StableId: "stable-1"},
		}},
		sendStarted: make(chan struct{}, 1),
		sendRelease: make(chan struct{}),
	}
	assertAgentRefusal(t, tb.b.RegisterAgent(stream), localpb.ErrorCode_ERROR_CODE_INTERNAL,
		"cannot register: looking up account 4100: lookup failed")
}

// TestRegisterAgentAttachesAndRenames checks that two registrations with one
// statement are one agent, that the second's name renames it, and that the agent
// leaves only when the last stream ends.
func TestRegisterAgentAttachesAndRenames(t *testing.T) {
	tb := newTestBroker(t)
	reg := &localpb.Registration{Name: "alpha", StableId: "room-1"}
	first := startAgentRegistration(t, tb.client, reg)
	firstComplete := first.complete(eventTimeout)

	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "beta", StableId: "room-1"})
	secondComplete := second.complete(eventTimeout)
	if got, want := secondComplete.GetAgentId(), firstComplete.GetAgentId(); got != want {
		t.Fatalf("second agent_id = %q, want the first's %q", got, want)
	}
	if got := secondComplete.GetAgentAddress(); got != "beta@hostA" {
		t.Errorf("second agent_address = %q, want beta@hostA", got)
	}
	changed := first.changed(eventTimeout)
	if got := changed.GetAgentAddress(); got != "beta@hostA" {
		t.Errorf("agent_changed address = %q, want beta@hostA", got)
	}
	if got := changed.GetPreviousName(); got != "alpha" {
		t.Errorf("agent_changed previous_name = %q, want alpha", got)
	}

	second.cancel()
	waitForReg(t, "the first registration to stay", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		a, ok := tb.b.agents[AgentID(firstComplete.GetAgentId())]
		return ok && len(a.regs) == 1
	})

	first.cancel()
	waitForReg(t, "the agent to leave after its last registration", func() bool {
		return tb.lockedAgentCount() == 0
	})

	again := startAgentRegistration(t, tb.client, reg)
	if got := again.complete(eventTimeout).GetAgentId(); got != firstComplete.GetAgentId() {
		t.Errorf("re-registered agent_id = %q, want %q", got, firstComplete.GetAgentId())
	}
}

// TestRegisterAgentOneConnectionSeveralAgents checks that one connection holding
// several registrations gets each its own agent, with a distinct disambiguator
// when two strings share one name.
func TestRegisterAgentOneConnectionSeveralAgents(t *testing.T) {
	tb := newTestBroker(t)
	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "s1"})
	firstComplete := first.complete(eventTimeout)
	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "s2"})
	secondComplete := second.complete(eventTimeout)

	if firstComplete.GetAgentId() == secondComplete.GetAgentId() {
		t.Fatal("two stable identifiers share one agent_id, want two agents")
	}
	// The first agent's address gains a disambiguator when the second agent with
	// the same name attaches, which reaches it as agent_changed.
	firstAddr := first.changed(eventTimeout).GetAgentAddress()
	secondAddr := secondComplete.GetAgentAddress()
	if firstAddr == secondAddr {
		t.Fatalf("two agents of one name share the address %q, want disambiguators", firstAddr)
	}
	if !strings.Contains(firstAddr, " [") || !strings.Contains(secondAddr, " [") {
		t.Errorf("addresses %q and %q do not carry a disambiguator", firstAddr, secondAddr)
	}
	if n := tb.lockedAgentCount(); n != 2 {
		t.Fatalf("agent count = %d, want 2", n)
	}
}

// TestRegisterAgentNameReportRenamesEveryRegistration checks that a name report
// renames the agent and reaches every registration.
func TestRegisterAgentNameReportRenamesEveryRegistration(t *testing.T) {
	tb := newTestBroker(t)
	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	first.complete(eventTimeout)
	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	second.complete(eventTimeout)

	first.sendName("renamed")
	for i, s := range []*agentStream{first, second} {
		changed := s.changed(eventTimeout)
		if got := changed.GetAgentAddress(); got != "renamed@hostA" {
			t.Errorf("registration %d address = %q, want renamed@hostA", i, got)
		}
		if got := changed.GetPreviousName(); got != "bot" {
			t.Errorf("registration %d previous_name = %q, want bot", i, got)
		}
	}
}

// TestRegisterAgentNonCompliantNameReportRemovesAgent checks that a
// non-compliant name report ends every registration with the name refusal and
// removes the agent.
func TestRegisterAgentNonCompliantNameReportRemovesAgent(t *testing.T) {
	tb := newTestBroker(t)
	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	first.complete(eventTimeout)
	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	second.complete(eventTimeout)

	first.sendName("Bad Name")
	for _, s := range []*agentStream{first, second} {
		assertAgentRefusal(t, s.closeErr(eventTimeout),
			localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "the name contains whitespace")
	}
	waitForReg(t, "the agent to leave after the refused name report", func() bool {
		return tb.lockedAgentCount() == 0
	})
}

// TestRegisterAgentStatusReports checks that a status report changes the listed
// status without sending agent_changed, and that UNSPECIFIED lists no status.
func TestRegisterAgentStatusReports(t *testing.T) {
	tb := newTestBroker(t)
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	complete := as.complete(eventTimeout)
	id := complete.GetAgentId()

	as.sendStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the busy status to be listed", func() bool {
		entry := statusEntry(t, tb, id)
		return entry != nil && entry.GetStatus() == localpb.AgentStatus_AGENT_STATUS_BUSY
	})
	as.expectNoEvent(150 * time.Millisecond)

	as.sendStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED)
	waitForReg(t, "the unspecified status to be listed", func() bool {
		entry := statusEntry(t, tb, id)
		return entry != nil && entry.GetStatus() == localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	})
	as.expectNoEvent(150 * time.Millisecond)
}

func statusEntry(t *testing.T, tb *testBroker, id string) *localpb.AgentStatusEntry {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	resp, err := tb.client.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	for _, entry := range resp.GetAgents() {
		if entry.GetAgentId() == id {
			return entry
		}
	}
	return nil
}

// TestRegisterAgentSecondRegistrationEndsTheStream checks the protocol refusal
// for a second registration frame.
func TestRegisterAgentSecondRegistrationEndsTheStream(t *testing.T) {
	tb := newTestBroker(t)
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	as.complete(eventTimeout)

	if err := as.stream.Send(&localpb.AgentUp{
		Event: &localpb.AgentUp_Registration{Registration: &localpb.Registration{Name: "bot", StableId: "room-1"}},
	}); err != nil {
		t.Fatalf("send second registration: %v", err)
	}
	assertAgentRefusal(t, as.closeErr(eventTimeout),
		localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, protocolRefusalText)
	waitForReg(t, "the agent to leave with its only stream", func() bool {
		return tb.lockedAgentCount() == 0
	})
}

// TestRegisterAgentLocalAliasChange checks that a local alias change reaches an
// adapter registration as an agent_changed event with the new address.
func TestRegisterAgentLocalAliasChange(t *testing.T) {
	tb := newTestBroker(t)
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "room-1"})
	as.complete(eventTimeout)

	tb.cfg.setValue("broker.alias", stringValue("hostB"))
	tb.b.localAliasChanged()

	if got := as.changed(eventTimeout).GetAgentAddress(); got != "bot@hostB" {
		t.Errorf("agent_changed address = %q, want bot@hostB", got)
	}
}

// TestRegisterAgentRemovalClearsTableTopicsAndRoster checks that the last
// registration ending removes the agent from the table, its topics and the
// roster, and that the Broker keeps running.
func TestRegisterAgentRemovalClearsTableTopicsAndRoster(t *testing.T) {
	tb := newTestBroker(t)
	reg := &localpb.Registration{Name: "bot", StableId: "room-1"}
	as := startAgentRegistration(t, tb.client, reg)
	id := AgentID(as.complete(eventTimeout).GetAgentId())

	if err := tb.topics.Join(id, "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	as.cancel()

	waitForReg(t, "the agent to leave", func() bool {
		return tb.lockedAgentCount() == 0
	})
	if calls := tb.topics.LeaveAllCalls(); !containsAgent(calls, id) {
		t.Errorf("LeaveAll was not called for %s: %v", id, calls)
	}
	if topics := tb.topics.TopicsOf(id); len(topics) != 0 {
		t.Errorf("the agent still holds topics %v, want none", topics)
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if resp, err := tb.client.Status(ctx, &localpb.StatusRequest{}); err != nil {
		t.Fatalf("Status after removal: %v", err)
	} else if len(resp.GetAgents()) != 0 {
		t.Errorf("Status lists %d agents after removal, want 0", len(resp.GetAgents()))
	}

	again := startAgentRegistration(t, tb.client, reg)
	if got := again.complete(eventTimeout).GetAgentId(); got != string(id) {
		t.Errorf("re-registered agent_id = %q, want %q", got, id)
	}
}

func containsAgent(calls []topicCall, id AgentID) bool {
	for _, call := range calls {
		if call.Agent == id {
			return true
		}
	}
	return false
}

// stalledAgentStream is a Local_RegisterAgentServer whose Send blocks until the
// test releases it, so events pushed while a Send is in flight pile up in the
// downstream queue.
type stalledAgentStream struct {
	grpc.ServerStream

	ctx         context.Context
	first       *localpb.AgentUp
	sendStarted chan struct{}
	sendRelease chan struct{}
}

func (s *stalledAgentStream) Context() context.Context { return s.ctx }

func (s *stalledAgentStream) Recv() (*localpb.AgentUp, error) {
	if s.first != nil {
		first := s.first
		s.first = nil
		return first, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *stalledAgentStream) Send(*localpb.AgentDown) error {
	select {
	case s.sendStarted <- struct{}{}:
	default:
	}
	select {
	case <-s.sendRelease:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// TestRegisterAgentEndsStreamWhenEventBacklogExceedsLimit checks that an unread
// stream ends with quota_exceeded and one warning once its backlog passes the
// limit.
func TestRegisterAgentEndsStreamWhenEventBacklogExceedsLimit(t *testing.T) {
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &stalledAgentStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "bot", StableId: "room-1"},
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

	for i := 0; i < registrationEventLimit; i++ {
		reg.out.push(agentChangedDown(fmt.Sprintf("agent-%02d", i), "x@hostA"))
	}
	reg.out.push(agentChangedDown("agent-overflow", "x@hostA"))

	select {
	case err := <-handlerErr:
		if err == nil {
			t.Fatal("RegisterAgent returned nil, want quota_exceeded")
		}
		st, _ := status.FromError(err)
		if st.Code() != codes.ResourceExhausted {
			t.Fatalf("status code = %v (%v), want ResourceExhausted", st.Code(), err)
		}
		detail := agentErrorDetail(t, err)
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
			t.Fatalf("error code = %v, want quota_exceeded", detail.GetCode())
		}
		want := "cannot send registration events: more than 64 are waiting to be read"
		if got := detail.GetMessage(); got != want {
			t.Fatalf("message = %q, want %q", got, want)
		}
	case <-time.After(eventTimeout):
		t.Fatal("RegisterAgent did not end after the event backlog exceeded its limit")
	}
	assertOverflowLog(t, tb, reg.id)
}

func agentChangedDown(id, address string) *localpb.AgentDown {
	return &localpb.AgentDown{
		Event: &localpb.AgentDown_AgentChanged{
			AgentChanged: &localpb.AgentChangedEvent{AgentId: id, AgentAddress: address},
		},
	}
}

// tableProbeAgentStream is a Local_RegisterAgentServer that, inside Send, checks
// whether the agent named by registration_complete is already in the agent
// table. The check runs on the sender goroutine before Send returns, so it
// observes the table at the moment the completion is sent.
type tableProbeAgentStream struct {
	grpc.ServerStream

	ctx    context.Context
	first  *localpb.AgentUp
	broker *Broker
	probes chan tableProbe
}

type tableProbe struct {
	id      AgentID
	present bool
}

func (s *tableProbeAgentStream) Context() context.Context { return s.ctx }

func (s *tableProbeAgentStream) Recv() (*localpb.AgentUp, error) {
	if s.first != nil {
		first := s.first
		s.first = nil
		return first, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *tableProbeAgentStream) Send(down *localpb.AgentDown) error {
	if down.GetRegistrationComplete() == nil {
		return nil
	}
	id := AgentID(down.GetRegistrationComplete().GetAgentId())
	s.broker.mu.Lock()
	_, present := s.broker.agents[id]
	s.broker.mu.Unlock()
	select {
	case s.probes <- tableProbe{id: id, present: present}:
	default:
	}
	return nil
}

// TestRegisterAgentAgentInTableBeforeRegistrationComplete checks that the agent
// is already in the agent table when registration_complete is sent, so a
// receiver that looks the agent up on that event finds it without waiting.
func TestRegisterAgentAgentInTableBeforeRegistrationComplete(t *testing.T) {
	tb := newTestBroker(t)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctx := peer.NewContext(base, &peer.Peer{
		AuthInfo: &callerAuthInfo{caller: Caller{UID: uint32(os.Geteuid()), Username: "alice"}},
	})
	stream := &tableProbeAgentStream{
		ctx: ctx,
		first: &localpb.AgentUp{Event: &localpb.AgentUp_Registration{
			Registration: &localpb.Registration{Name: "bot", StableId: "table-probe-1"},
		}},
		broker: tb.b,
		probes: make(chan tableProbe, 1),
	}

	handlerErr := make(chan error, 1)
	go func() {
		err := tb.b.RegisterAgent(stream)
		cancel()
		handlerErr <- err
	}()

	select {
	case probe := <-stream.probes:
		if !probe.present {
			t.Fatalf("agent %s is not in the agent table when registration_complete is sent", probe.id)
		}
	case <-time.After(eventTimeout):
		t.Fatal("registration_complete was not sent")
	}

	cancel()
	select {
	case err := <-handlerErr:
		if err != nil {
			t.Fatalf("RegisterAgent = %v, want nil", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("RegisterAgent did not return after the stream ended")
	}
}

// TestAgentIDStableAcrossRestartReq037 checks that the same registration
// statement after a Broker restart gets the same agent ID, in both the plain and
// the socket form, and that the socket form's ID is derived from the socket path.
func TestAgentIDStableAcrossRestartReq037(t *testing.T) {
	t.Run("plain form", func(t *testing.T) {
		first := newTestBroker(t)
		a := registerAgentAs(t, first, nil, "stable", withStableID("room-7"))
		id1 := string(a.id)
		if id1 == "" {
			t.Fatal("the first Broker returned an empty agent id")
		}

		first.b.Stop()

		second := newTestBroker(t)
		b := registerAgentAs(t, second, nil, "stable", withStableID("room-7"))
		if got := string(b.id); got != id1 {
			t.Fatalf("agent id after the Broker restart = %q, want %q", got, id1)
		}

		other := registerAgentAs(t, second, nil, "other", withStableID("room-8"))
		if got := string(other.id); got == id1 {
			t.Fatalf("a different statement got the same agent id %q", got)
		}
	})

	t.Run("socket form", func(t *testing.T) {
		socket := testInboxSocket(t)

		first := newTestBroker(t)
		a := registerAgentAs(t, first, nil, "stable", withInboxSocket(socket))
		id1 := string(a.id)
		if id1 == "" {
			t.Fatal("the first Broker returned an empty agent id")
		}
		if want := string(mustAgentID(t, socket)); id1 != want {
			t.Fatalf("agent id = %q, want the ID derived from the socket path, %q", id1, want)
		}

		first.b.Stop()

		second := newTestBroker(t)
		b := registerAgentAs(t, second, nil, "stable", withInboxSocket(socket))
		if got := string(b.id); got != id1 {
			t.Fatalf("agent id after the Broker restart = %q, want %q", got, id1)
		}

		other := registerAgentAs(t, second, nil, "other", withInboxSocket(testInboxSocket(t)))
		if got := string(other.id); got == id1 {
			t.Fatalf("a different socket got the same agent id %q", got)
		}
	})
}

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
	session    *localpb.SessionReport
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

// withSession states the session report the registration carries.
func withSession(report *localpb.SessionReport) testAdapterOption {
	return func(s *testAdapterStatement) { s.session = report }
}

// testAdapter is one adapter registration driven from a test: a pump is the only
// Recv caller, routes each downstream frame, and answers deliveries from the
// current answer.
type testAdapter struct {
	t      *testing.T
	tb     *testBroker
	stream localpb.Local_RegisterAgentClient
	cancel context.CancelFunc

	id            AgentID
	address       string
	uniqueAddress string

	mu                 sync.Mutex
	answer             localpb.DeliveryOutcome
	detail             string
	recordedDeliveries []*localpb.Delivery
	deliveryRead       int
	changes            []*localpb.AgentChangedEvent
	changeRead         int
	sessionValues      []*localpb.SessionValue
	sessionValueRead   int

	wakeDelivery chan struct{}
	wakeChange   chan struct{}
	wakeSession  chan struct{}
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
		Session:         statement.session,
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
		wakeSession:  make(chan struct{}, 1),
		complete:     make(chan *localpb.RegistrationComplete, 1),
		errs:         make(chan error, 1),
	}
	go a.pump(ctx)
	t.Cleanup(cancel)

	select {
	case complete := <-a.complete:
		a.id = AgentID(complete.GetAgentId())
		a.address = complete.GetAgentAddress()
		a.uniqueAddress = complete.GetAgentUniqueAddress()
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
		case down.GetSessionValue() != nil:
			a.mu.Lock()
			a.sessionValues = append(a.sessionValues, down.GetSessionValue())
			a.mu.Unlock()
			notify(a.wakeSession)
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

// sendSessionReport sends a session_report frame.
func (a *testAdapter) sendSessionReport(report *localpb.SessionReport) {
	a.t.Helper()
	if err := a.send(&localpb.AgentUp{
		Event: &localpb.AgentUp_SessionReport{SessionReport: report},
	}); err != nil {
		a.t.Fatalf("send session_report: %v", err)
	}
}

// nextSessionValue returns the next unread session_value event within d.
func (a *testAdapter) nextSessionValue(d time.Duration) *localpb.SessionValue {
	a.t.Helper()
	deadline := time.Now().Add(d)
	for {
		a.mu.Lock()
		if a.sessionValueRead < len(a.sessionValues) {
			value := a.sessionValues[a.sessionValueRead]
			a.sessionValueRead++
			a.mu.Unlock()
			return value
		}
		a.mu.Unlock()
		wait := time.Until(deadline)
		if wait <= 0 {
			a.t.Fatalf("no session_value within %s", d)
		}
		select {
		case <-a.wakeSession:
		case err := <-a.errs:
			a.t.Fatalf("registration stream ended: %v", err)
		case <-time.After(wait):
			a.t.Fatalf("no session_value within %s", d)
		}
	}
}

// expectNoSessionValue fails when a session_value event arrives within d.
func (a *testAdapter) expectNoSessionValue(d time.Duration) {
	a.t.Helper()
	deadline := time.Now().Add(d)
	for {
		a.mu.Lock()
		pending := len(a.sessionValues) - a.sessionValueRead
		a.mu.Unlock()
		if pending > 0 {
			a.t.Fatalf("unexpected session_value event")
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return
		}
		select {
		case <-a.wakeSession:
		case err := <-a.errs:
			a.t.Fatalf("registration stream ended unexpectedly: %v", err)
		case <-time.After(wait):
			return
		}
	}
}

// closeErr waits for the stream to end and returns its error, failing when an
// event arrives instead or the stream does not end within d.
func (a *testAdapter) closeErr(d time.Duration) error {
	a.t.Helper()
	select {
	case err := <-a.errs:
		return err
	case <-time.After(d):
		a.t.Fatalf("the registration stream did not end within %s", d)
	}
	return nil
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
		if rec["event"] == EvRegisterEventsOverflow {
			overflow = rec
		}
	}
	if overflow == nil {
		t.Fatalf("no %s record in the runtime log", EvRegisterEventsOverflow)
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

func adapterLimitMessage(account string, count int) string {
	return fmt.Sprintf("cannot register: account %s already holds %d agents, the limit set by broker.max_agents_per_account", account, count)
}

// TestRegisterAgentLimitRefusesNewAdapterAgent checks that a new adapter agent
// past the account's limit is refused with the shared text and one Warn.
func TestRegisterAgentLimitRefusesNewAdapterAgent(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)
	uid := uint32(os.Geteuid())

	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "first", StableId: "stable-1"})
	first.complete(eventTimeout)

	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "second", StableId: "stable-2"})
	err := second.closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("refusal: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	assertAgentRefusal(t, err, localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, adapterLimitMessage(usernameFor(uid), 1))
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents after the refusal = %d, want 1", n)
	}

	records := limitLogRecords(t, tb, registerLimitEventName)
	if len(records) != 1 {
		t.Fatalf("%s records = %d, want 1", registerLimitEventName, len(records))
	}
	rec := records[0]
	if got := rec["level"]; got != "WARN" {
		t.Errorf("record level = %v, want WARN", got)
	}
	if got := rec["uid"]; got != float64(uid) {
		t.Errorf("record uid = %v, want %d", got, uid)
	}
	if got := rec["limit"]; got != float64(1) {
		t.Errorf("record limit = %v, want 1", got)
	}
}

// TestRegisterAgentLimitAttachesAtLimit checks that a registration attaching to
// an agent the account already holds succeeds when the account is at its limit.
func TestRegisterAgentLimitAttachesAtLimit(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)

	reg := &localpb.Registration{Name: "bot", StableId: "stable-1"}
	first := startAgentRegistration(t, tb.client, reg)
	want := first.complete(eventTimeout).GetAgentId()

	second := startAgentRegistration(t, tb.client, reg)
	if got := second.complete(eventTimeout).GetAgentId(); got != want {
		t.Fatalf("second registration agent = %q, want %q", got, want)
	}
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want 1", n)
	}
}

// TestRegisterAgentLimitUnknownAccountsShareCount checks that uids without an
// account entry count under the shared unknown-account bucket.
func TestRegisterAgentLimitUnknownAccountsShareCount(t *testing.T) {
	stubAccountDB(t, map[uint32]string{})
	tb := newTestBroker(t, func(d *Deps) {
		d.AllowCaller = allowEveryCaller
		d.ReadPeerCred = credSequence(t, 6001, 6002)
	})
	setAgentLimit(tb, 1)

	first := startAgentRegistration(t, tb.newClient(t), &localpb.Registration{Name: "first", StableId: "stable-1"})
	first.complete(eventTimeout)

	second := startAgentRegistration(t, tb.newClient(t), &localpb.Registration{Name: "second", StableId: "stable-2"})
	assertAgentRefusal(t, second.closeErr(eventTimeout),
		localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, adapterLimitMessage("6002", 1))
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want the first agent only", n)
	}
}

// TestRegisterAgentLimitLoweringAndRemoval checks that lowering the limit below
// the current count keeps the agents and refuses only the next new one, and that
// a freed slot admits a new agent.
func TestRegisterAgentLimitLoweringAndRemoval(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 3)
	uid := uint32(os.Geteuid())

	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "first", StableId: "stable-1"})
	first.complete(eventTimeout)
	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "second", StableId: "stable-2"})
	second.complete(eventTimeout)

	setAgentLimit(tb, 1)
	first.expectNoEvent(50 * time.Millisecond)
	second.expectNoEvent(50 * time.Millisecond)
	if n := tb.lockedAgentCount(); n != 2 {
		t.Fatalf("agents after lowering = %d, want 2", n)
	}

	third := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "third", StableId: "stable-3"})
	err := third.closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("next new agent: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	if got := agentErrorDetail(t, err).GetMessage(); got != adapterLimitMessage(usernameFor(uid), 2) {
		t.Fatalf("message = %q, want it to name the count 2", got)
	}

	first.cancel()
	second.cancel()
	waitForReg(t, "the agents to leave", func() bool { return tb.lockedAgentCount() == 0 })

	fourth := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "fourth", StableId: "stable-4"})
	fourth.complete(eventTimeout)
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents after a freed slot = %d, want 1", n)
	}
}

// TestRegisterAgentRenameUpdatesAddressAndPrevName checks that a name report
// moves the stream address and the topic table to the new name while keeping
// the previous one.
func TestRegisterAgentRenameUpdatesAddressAndPrevName(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "api-worker",
		withStableID("api-1"), withStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED))
	drainNotify(tb.topics.notify)

	a.rename("api-v2")

	event := a.changed(eventTimeout)
	if got := event.GetAgentAddress(); got != "api-v2@hostA" {
		t.Fatalf("agent_address = %q, want api-v2@hostA", got)
	}
	if got := event.GetPreviousName(); got != "api-worker" {
		t.Fatalf("previous_name = %q, want api-worker", got)
	}
	if got := event.GetAgentId(); got != string(a.id) {
		t.Fatalf("agent_id = %q, want %q", got, a.id)
	}

	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok {
		t.Fatal("the topic table did not see the rename")
	}
	if call.Name != "api-v2" || call.PrevName != "api-worker" || call.Status != "" {
		t.Fatalf("AgentChanged = %+v, want name api-v2, prev api-worker, empty status", call)
	}
}

// TestRegisterAgentRenameUpdatesTopicBeforeStreamEvent checks that the topic
// table is updated with the rename before a registration can observe its
// agent_changed: while the table's update is held back, no event arrives.
func TestRegisterAgentRenameUpdatesTopicBeforeStreamEvent(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "api-worker",
		withStableID("api-1"), withStatus(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED))
	drainNotify(tb.topics.notify)

	gate := make(chan struct{})
	entered := make(chan struct{}, 2)
	tb.topics.blockAgentChanged = gate
	tb.topics.agentChangedEntered = entered
	release := sync.OnceFunc(func() { close(gate) })
	defer release()

	a.rename("api-v2")

	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the topic table never saw the rename")
	}
	// The table's update is still in progress, so the event that announces it
	// must not have been sent.
	a.expectNoChange(200 * time.Millisecond)
	release()

	event := a.changed(eventTimeout)
	if got := event.GetAgentAddress(); got != "api-v2@hostA" {
		t.Fatalf("agent_address = %q, want api-v2@hostA", got)
	}
	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.Name != "api-v2" || call.PrevName != "api-worker" {
		t.Fatalf("AgentChanged = %+v, want name api-v2, prev api-worker", call)
	}
}

// TestRegisterAgentPrevNameExpiresAfterTenMinutes checks that the previous name
// is cleared and announced after the ten-minute retention window.
func TestRegisterAgentPrevNameExpiresAfterTenMinutes(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "api-worker", withStableID("api-1"))
	drainNotify(tb.topics.notify)

	a.rename("api-v2")
	a.changed(eventTimeout)

	tb.clock.Advance(10*time.Minute - time.Nanosecond)
	if snap, ok := tb.b.lookupAgent(a.id); !ok || snap.PrevName != "api-worker" {
		t.Fatalf("previous name before the retention window ended = %q (present %v), want api-worker",
			snap.PrevName, ok)
	}

	tb.clock.Advance(time.Nanosecond)
	event := a.changed(eventTimeout)
	if got := event.GetPreviousName(); got != "" {
		t.Fatalf("previous_name after expiry = %q, want empty", got)
	}
	if got := event.GetAgentAddress(); got != "api-v2@hostA" {
		t.Fatalf("agent_address after expiry = %q, want api-v2@hostA", got)
	}

	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.PrevName != "" {
		t.Fatalf("AgentChanged after expiry = %+v, want an empty previous name", call)
	}
}

// TestRegisterAgentSecondRenameRestartsPrevNameTimer checks that a second rename
// replaces the previous name and restarts its retention timer.
func TestRegisterAgentSecondRenameRestartsPrevNameTimer(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "a", withStableID("api-1"))

	a.rename("b")
	a.changed(eventTimeout)
	tb.clock.Advance(5 * time.Minute)

	a.rename("c")
	event := a.changed(eventTimeout)
	if got := event.GetPreviousName(); got != "b" {
		t.Fatalf("previous_name = %q, want b", got)
	}

	// The timer of the first rename would fire here; the second must stop it.
	tb.clock.Advance(5 * time.Minute)
	if snap, ok := tb.b.lookupAgent(a.id); !ok || snap.PrevName != "b" {
		t.Fatalf("previous name ten minutes after the first rename = %q, want b", snap.PrevName)
	}
	a.expectNoChange(200 * time.Millisecond)

	tb.clock.Advance(5 * time.Minute)
	if event := a.changed(eventTimeout); event.GetPreviousName() != "" {
		t.Fatalf("previous_name after the second timer expired = %q, want empty", event.GetPreviousName())
	}
}

// TestRegisterAgentIDAndRefStableAcrossRename checks that a rename leaves the
// agent ID, ref, topic membership and status report path unchanged.
func TestRegisterAgentIDAndRefStableAcrossRename(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))

	if err := tb.topics.Join(a.id, "t1"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	tb.b.mu.Lock()
	ref := tb.b.agents[a.id].ref
	tb.b.mu.Unlock()

	a.rename("worker2")
	a.changed(eventTimeout)
	drainNotify(tb.topics.notify)

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)

	select {
	case <-tb.topics.notify:
	case <-time.After(eventTimeout):
		t.Fatal("the status change did not reach the topic table")
	}
	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.Status != "busy" {
		t.Fatalf("AgentChanged after a rename and a status change = %+v, want status busy", call)
	}

	// A status change alone moves neither the address nor the roster.
	a.expectNoChange(300 * time.Millisecond)

	snap, ok := tb.b.lookupAgent(a.id)
	if !ok {
		t.Fatal("the agent left the table")
	}
	if snap.ID != a.id {
		t.Fatalf("agent id = %s, want %s", snap.ID, a.id)
	}
	if snap.Ref != ref {
		t.Fatalf("ref = %q, want %q", snap.Ref, ref)
	}
	if snap.Name != "worker2" || snap.Address != "worker2@hostA" {
		t.Fatalf("snapshot = name %q address %q, want worker2 and worker2@hostA", snap.Name, snap.Address)
	}
	if topics := tb.topics.TopicsOf(a.id); len(topics) != 1 || topics[0] != "t1" {
		t.Fatalf("topics = %v, want [t1]", topics)
	}
}

// TestRegisterAgentRenameNotifiesTopicOnce checks that a rename reaches the
// topic table exactly once. A second notification would arrive after the
// agent_changed event that announces the same rename, so a reader that waits for
// the next notification could take the rename for a later status change.
func TestRegisterAgentRenameNotifiesTopicOnce(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))
	tb.topics.ResetCalls()

	a.rename("worker2")
	a.changed(eventTimeout)

	// One stream handles its reports in order, so once this status change
	// reaches the table every notification of the earlier rename has been
	// recorded.
	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status change to reach the topic table", func() bool {
		call, ok := tb.topics.LastAgentChanged(a.id)
		return ok && call.Status == "busy"
	})

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 2 {
		t.Fatalf("a rename and a status change made %d AgentChanged calls, want 2: %+v", len(calls), calls)
	}
	if calls[0].Name != "worker2" || calls[0].PrevName != "worker" {
		t.Fatalf("rename AgentChanged = %+v, want name worker2 and previous name worker", calls[0])
	}
	if calls[1].Status != "busy" {
		t.Fatalf("status AgentChanged = %+v, want status busy", calls[1])
	}
}

// TestRegisterAgentRenameAndStatusChangeNotifyOnce checks that one update that
// changes both the name and the status reaches the topic table once, carrying
// the new name and the new status.
func TestRegisterAgentRenameAndStatusChangeNotifyOnce(t *testing.T) {
	tb := newTestBroker(t)
	registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))
	tb.topics.ResetCalls()

	// Re-registering the same stable identifier attaches to the same agent and
	// applies the stated name and status as one update.
	registerAgentAs(t, tb, nil, "worker2",
		withStableID("api-1"), withStatus(localpb.AgentStatus_AGENT_STATUS_BUSY))

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 1 {
		t.Fatalf("one update changing name and status made %d AgentChanged calls, want 1: %+v", len(calls), calls)
	}
	if calls[0].Name != "worker2" || calls[0].PrevName != "worker" || calls[0].Status != "busy" {
		t.Fatalf("AgentChanged = %+v, want name worker2, previous name worker, status busy", calls[0])
	}
}

// TestRegisterAgentRenameWithUnchangedAddressNotifiesTopic checks that a rename
// whose rendered display address is unchanged, because two long names shorten
// to the same address, still reaches the topic table once with the full new name
// and the previous name.
func TestRegisterAgentRenameWithUnchangedAddressNotifiesTopic(t *testing.T) {
	tb := newTestBroker(t)
	prefix := strings.Repeat("a", 60)
	oldName := prefix + "-one"
	newName := prefix + "-two"
	a := registerAgentAs(t, tb, nil, oldName, withStableID("api-1"))

	before, ok := tb.b.lookupAgent(a.id)
	if !ok {
		t.Fatal("the agent is not in the table")
	}
	tb.topics.ResetCalls()

	a.rename(newName)
	a.changed(eventTimeout)

	// One stream handles its reports in order, so once this status change
	// reaches the table every notification of the earlier rename has been
	// recorded.
	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status change to reach the topic table", func() bool {
		call, ok := tb.topics.LastAgentChanged(a.id)
		return ok && call.Status == "busy"
	})

	after, ok := tb.b.lookupAgent(a.id)
	if !ok {
		t.Fatal("the agent left the table")
	}
	if after.Address != before.Address {
		t.Fatalf("address after the rename = %q, want the unchanged %q", after.Address, before.Address)
	}

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 2 {
		t.Fatalf("the rename and the status change made %d AgentChanged calls, want 2: %+v", len(calls), calls)
	}
	if calls[0].Name != newName || calls[0].PrevName != oldName {
		t.Fatalf("rename AgentChanged = %+v, want name %q and previous name %q", calls[0], newName, oldName)
	}
	if calls[1].Status != "busy" {
		t.Fatalf("status AgentChanged = %+v, want status busy", calls[1])
	}
}

// TestRegisterAgentStatusChangeNotifiesTopicOnce checks that a status change
// alone reaches the topic table once.
func TestRegisterAgentStatusChangeNotifiesTopicOnce(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "worker", withStableID("api-1"))
	tb.topics.ResetCalls()

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	waitForReg(t, "the status change to reach the topic table", func() bool {
		call, ok := tb.topics.LastAgentChanged(a.id)
		return ok && call.Status == "busy"
	})

	calls := tb.topics.AgentChangedCalls()
	if len(calls) != 1 {
		t.Fatalf("a status change made %d AgentChanged calls, want 1: %+v", len(calls), calls)
	}
	if calls[0].Status != "busy" {
		t.Fatalf("AgentChanged = %+v, want status busy", calls[0])
	}
}

// TestRegisterAgentStatusChangeReachesTopic checks that a status report reaches
// the topic table and that an unknown status becomes empty.
func TestRegisterAgentStatusChangeReachesTopic(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "status", withStableID("api-1"))
	drainNotify(tb.topics.notify)

	a.setStatus(localpb.AgentStatus_AGENT_STATUS_BUSY)
	select {
	case <-tb.topics.notify:
	case <-time.After(eventTimeout):
		t.Fatal("the status change did not reach the topic table")
	}
	call, ok := tb.topics.LastAgentChanged(a.id)
	if !ok || call.Status != "busy" {
		t.Fatalf("AgentChanged = %+v, want status busy", call)
	}
	// A status change alone does not move the address, so no agent_changed.
	a.expectNoChange(300 * time.Millisecond)

	a.setStatus(localpb.AgentStatus(99))
	select {
	case <-tb.topics.notify:
	case <-time.After(eventTimeout):
		t.Fatal("the second status change did not reach the topic table")
	}
	if call, _ := tb.topics.LastAgentChanged(a.id); call.Status != "" {
		t.Fatalf("AgentChanged status = %q, want empty for an unknown status", call.Status)
	}
}

// TestRegisterAgentRenameChangesSiblingRefs checks that renaming one of two
// same-named agents drops the sibling's ref and announces both changes.
func TestRegisterAgentRenameChangesSiblingRefs(t *testing.T) {
	tb := newTestBroker(t)
	first := registerAgentAs(t, tb, nil, "w", withStableID("sibling-1"))
	second := registerAgentAs(t, tb, nil, "w", withStableID("sibling-2"))

	firstSnap, ok := tb.b.lookupAgent(first.id)
	if !ok {
		t.Fatal("the first agent is not in the table")
	}
	if firstSnap.Address == "w@hostA" {
		t.Fatalf("first address = %q, want a ref because both agents are named w", firstSnap.Address)
	}
	secondSnap, ok := tb.b.lookupAgent(second.id)
	if !ok {
		t.Fatal("the second agent is not in the table")
	}
	if secondSnap.Address == "w@hostA" {
		t.Fatalf("second address = %q, want a ref because both agents are named w", secondSnap.Address)
	}

	if event := first.changed(eventTimeout); event.GetAgentAddress() != firstSnap.Address {
		t.Fatalf("agent_changed at the second registration = %q, want %q",
			event.GetAgentAddress(), firstSnap.Address)
	}

	first.rename("v")

	event := first.changed(eventTimeout)
	if event.GetAgentAddress() != "v@hostA" || event.GetPreviousName() != "w" {
		t.Fatalf("renamed event = address %q previous %q, want v@hostA and w",
			event.GetAgentAddress(), event.GetPreviousName())
	}

	sibling := second.changed(eventTimeout)
	if sibling.GetAgentAddress() != "w@hostA" {
		t.Fatalf("sibling address = %q, want w@hostA after the other agent was renamed",
			sibling.GetAgentAddress())
	}
	if sibling.GetPreviousName() != "" {
		t.Fatalf("sibling previous_name = %q, want empty", sibling.GetPreviousName())
	}
}

// TestRegisterAgentConcurrentRenamesAndDisconnect checks that a rename reaches
// the adapter while a stream of further renames is still arriving and that
// disconnecting mid-stream leaves no agent and drops its topics once.
func TestRegisterAgentConcurrentRenamesAndDisconnect(t *testing.T) {
	tb := newTestBroker(t)
	a := registerAgentAs(t, tb, nil, "racing", withStableID("race-1"))

	done := make(chan struct{})
	go func() {
		defer close(done)
		// The disconnect ends the stream under this loop; the failed send is how
		// the loop learns the stream is gone.
		for i := 0; ; i++ {
			err := a.send(&localpb.AgentUp{
				Event: &localpb.AgentUp_NameReport{NameReport: &localpb.NameReport{Name: fmt.Sprintf("racing-%d", i)}},
			})
			if err != nil {
				return
			}
		}
	}()

	// Wait for a rename to reach the adapter while the loop is still sending.
	// Once the client cancels, the Broker discards the registration's unsent
	// events, so an agent_changed raised around the disconnect need not arrive.
	event := a.changed(eventTimeout)
	if event.GetAgentId() != string(a.id) {
		t.Fatalf("agent_changed agent_id = %q, want %q", event.GetAgentId(), a.id)
	}
	if event.GetPreviousName() == "" {
		t.Fatalf("agent_changed after the renames began carries no previous name: %+v", event)
	}

	a.cancel()
	<-done

	waitForReg(t, "the agent to unregister under concurrent renames", func() bool {
		return tb.lockedAgentCount() == 0
	})
	if calls := tb.topics.LeaveAllCalls(); len(calls) != 1 || calls[0].Agent != a.id {
		t.Fatalf("LeaveAll calls = %v, want one for %s", calls, a.id)
	}
}

// TestRegisterAgentRefusesSymlinkedInboxSocket checks that the socket ownership
// check does not follow a symlink to a socket the caller's account owns.
func TestRegisterAgentRefusesSymlinkedInboxSocket(t *testing.T) {
	tb := newTestBroker(t)
	target := testInboxSocket(t)
	link := socktest.Path(t, "inbox.sock")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s -> %s: %v", link, target, err)
	}

	as := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "bot", StableId: link, InboxSocketPath: link,
	})
	assertAgentRefusal(t, as.closeErr(eventTimeout),
		localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "the inbox socket does not belong to this account")
}

// TestRegistrationCompleteCarriesSessionScanInterval checks that
// registration_complete carries the configured scan interval for each
// registration and that a change applies only to later completions.
func TestRegistrationCompleteCarriesSessionScanInterval(t *testing.T) {
	tb := newTestBroker(t)

	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "scan-1"})
	if got := first.complete(eventTimeout).GetSessionScanInterval(); got == nil || got.AsDuration() != 30*time.Second {
		t.Fatalf("session_scan_interval = %v, want 30s", got)
	}

	tb.cfg.setValue("broker.session_scan_interval", config.Value{Kind: config.KindDuration, Duration: 5 * time.Second})

	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "scan-1"})
	if got := second.complete(eventTimeout).GetSessionScanInterval(); got == nil || got.AsDuration() != 5*time.Second {
		t.Fatalf("later registration's session_scan_interval = %v, want 5s", got)
	}
	third := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "other", StableId: "scan-2"})
	if got := third.complete(eventTimeout).GetSessionScanInterval(); got == nil || got.AsDuration() != 5*time.Second {
		t.Fatalf("new agent's session_scan_interval = %v, want 5s", got)
	}
	first.expectNoEvent(150 * time.Millisecond)
}

// TestRegistrationCompleteSessionScanIntervalReadError checks that a failed
// config read leaves the interval absent and logs a Warn.
func TestRegistrationCompleteSessionScanIntervalReadError(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.getErrs["broker.session_scan_interval"] = errors.New("boom")

	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "bot", StableId: "scan-error"})
	if got := as.complete(eventTimeout).GetSessionScanInterval(); got != nil {
		t.Fatalf("session_scan_interval = %v on a config read error, want absent", got)
	}

	var warning map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == EvAgentRegistered && rec["level"] == "WARN" && rec["key"] == "broker.session_scan_interval" {
			warning = rec
		}
	}
	if warning == nil {
		t.Fatal("no WARN agent_registered record for broker.session_scan_interval")
	}
	if got := warning["error"]; got == nil || !strings.Contains(fmt.Sprint(got), "boom") {
		t.Fatalf("warn error = %v, want the Get error", got)
	}
}

// TestRegisterAgentAutoJoinFromConfig checks that topics.auto_join sets the
// registration_complete auto-join value of an adapter registration.
func TestRegisterAgentAutoJoinFromConfig(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setValue("topics.auto_join", config.Value{Kind: config.KindBool, Bool: false})

	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "manual", StableId: "manual-1"})
	if as.complete(eventTimeout).GetAutoJoin() {
		t.Fatal("auto_join = true, want false")
	}
}

// TestRegisterAgentConcurrentAttachAndDisconnect checks that concurrent
// registrations with one statement share one agent and that only the last one
// ending removes it and leaves its topics once.
func TestRegisterAgentConcurrentAttachAndDisconnect(t *testing.T) {
	const n = 20
	tb := newTestBroker(t)
	streams := make([]*agentStream, n)
	for i := range streams {
		streams[i] = startAgentRegistration(t, tb.client, &localpb.Registration{Name: "crowd", StableId: "crowd-1"})
	}

	var id AgentID
	for i, as := range streams {
		complete := as.complete(eventTimeout)
		if i == 0 {
			id = AgentID(complete.GetAgentId())
		}
		if got := AgentID(complete.GetAgentId()); got != id {
			t.Fatalf("registration %d agent id = %s, want %s", i, got, id)
		}
	}
	if got := tb.lockedAgentCount(); got != 1 {
		t.Fatalf("agent count with %d registrations = %d, want 1", n, got)
	}
	registrationCount := func() int {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		a, ok := tb.b.agents[id]
		if !ok {
			return 0
		}
		return len(a.regs)
	}
	waitForReg(t, "every registration to attach", func() bool { return registrationCount() == n })

	streams[0].cancel()
	waitForReg(t, "one registration to detach", func() bool { return registrationCount() == n-1 })
	if got := tb.lockedAgentCount(); got != 1 {
		t.Fatalf("agent count after one registration ended = %d, want 1", got)
	}
	if calls := tb.topics.LeaveAllCalls(); len(calls) != 0 {
		t.Fatalf("LeaveAll calls while a registration holds the agent = %d, want 0", len(calls))
	}

	for _, as := range streams[1:] {
		as.cancel()
	}
	waitForReg(t, "every registration to detach", func() bool { return tb.lockedAgentCount() == 0 })
	if calls := tb.topics.LeaveAllCalls(); len(calls) != 1 {
		t.Fatalf("LeaveAll calls = %d, want 1", len(calls))
	}
}

// TestRegistrationCompleteCarriesUniqueAddress checks that a registering agent
// receives its unique address next to the display address.
func TestRegistrationCompleteCarriesUniqueAddress(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-unique-complete"})

	complete := as.complete(eventTimeout)
	snap, ok := tb.b.lookupAgent(AgentID(complete.GetAgentId()))
	if !ok {
		t.Fatal("the registered agent is not in the table")
	}
	if want := FormatUnique("api-worker", snap.Ref, [32]byte(fp(0x01))); complete.GetAgentUniqueAddress() != want {
		t.Fatalf("agent_unique_address = %q, want %q", complete.GetAgentUniqueAddress(), want)
	}
}

// TestAgentChangedCarriesNewUniqueAddress checks that a rename sends the new
// unique address.
func TestAgentChangedCarriesNewUniqueAddress(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-unique-change"})
	as.complete(eventTimeout)

	as.sendName("api-v2")
	event := as.changed(eventTimeout)

	snap, ok := tb.b.lookupAgent(AgentID(event.GetAgentId()))
	if !ok {
		t.Fatal("the renamed agent is not in the table")
	}
	if want := FormatUnique("api-v2", snap.Ref, [32]byte(fp(0x01))); event.GetAgentUniqueAddress() != want {
		t.Fatalf("agent_unique_address = %q, want %q", event.GetAgentUniqueAddress(), want)
	}
}

// TestRegistrationCompleteCarriesSenderField checks that a registering agent
// receives its sender field under this Broker's alias and fingerprint.
func TestRegistrationCompleteCarriesSenderField(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-sender-complete"})

	complete := as.complete(eventTimeout)
	snap, ok := tb.b.lookupAgent(AgentID(complete.GetAgentId()))
	if !ok {
		t.Fatal("the registered agent is not in the table")
	}
	want, ok := FormatSender("api-worker", snap.Ref, "hostA", snap.RefMandatory, [32]byte(fp(0x01)))
	if !ok {
		t.Fatal("FormatSender reported not ok for the registered agent")
	}
	if got := complete.GetAgentSenderField(); got != want {
		t.Fatalf("agent_sender_field = %q, want %q", got, want)
	}
	if want != "api-worker@hostA#010101010101" {
		t.Fatalf("FormatSender = %q, want api-worker@hostA#010101010101", want)
	}
}

// TestSenderFieldMatchesDeliverySender checks that a registration's sender
// field equals byte for byte the sender of a local delivery, without a
// disambiguator and with one.
func TestSenderFieldMatchesDeliverySender(t *testing.T) {
	tb := newTestBroker(t, withPairingPeers([32]byte(fakenetPeer(8))))
	attachTestDelivery(t, tb, adapterSettings())
	target, targetComplete := registerAdapter(t, tb, &localpb.Registration{Name: "frontend", StableId: "target-sender-field"})
	joinSameTopic(t, tb, targetComplete.GetAgentId())

	cases := []struct {
		name    string
		share   bool
		sender  string
		stable  string
		wantRef bool
	}{
		{name: "unique name", sender: "api-worker", stable: "sender-unique"},
		{name: "shared name", share: true, sender: "worker", stable: "sender-shared", wantRef: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.share {
				registerAdapter(t, tb, &localpb.Registration{Name: tc.sender, StableId: "sender-sibling"})
			}
			_, complete := registerAdapter(t, tb, &localpb.Registration{Name: tc.sender, StableId: tc.stable})
			joinSameTopic(t, tb, complete.GetAgentId())

			errs := startSend(t, tb, complete.GetAgentId(), "frontend@hostA", "hello")
			delivery := target.delivery(eventTimeout)
			if got := delivery.GetSender(); got != complete.GetAgentSenderField() {
				t.Fatalf("delivery sender = %q, registration_complete agent_sender_field = %q",
					got, complete.GetAgentSenderField())
			}
			if tc.wantRef && !strings.Contains(complete.GetAgentSenderField(), " [") {
				t.Fatalf("agent_sender_field = %q, want a disambiguator", complete.GetAgentSenderField())
			}
			target.sendDeliveryReport(delivery.GetDeliveryId(), localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED, "")
			if err := <-errs; err != nil {
				t.Fatalf("Send = %v, want success", err)
			}
		})
	}
}

// TestAgentChangedCarriesNewSenderFieldOnRename checks that a rename sends the
// new sender field.
func TestAgentChangedCarriesNewSenderFieldOnRename(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-sender-rename"})
	as.complete(eventTimeout)

	as.sendName("api-v2")
	event := as.changed(eventTimeout)

	snap, ok := tb.b.lookupAgent(AgentID(event.GetAgentId()))
	if !ok {
		t.Fatal("the renamed agent is not in the table")
	}
	want, ok := FormatSender("api-v2", snap.Ref, "hostA", snap.RefMandatory, [32]byte(fp(0x01)))
	if !ok {
		t.Fatal("FormatSender reported not ok for the renamed agent")
	}
	if got := event.GetAgentSenderField(); got != want {
		t.Fatalf("agent_sender_field = %q, want %q", got, want)
	}
	if want != "api-v2@hostA#010101010101" {
		t.Fatalf("FormatSender = %q, want api-v2@hostA#010101010101", want)
	}
}

// TestAgentChangedCarriesNewSenderFieldOnSameNameArrival checks that a second
// agent of the same name makes the first agent's event carry the disambiguator.
func TestAgentChangedCarriesNewSenderFieldOnSameNameArrival(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "worker", StableId: "stable-sender-first"})
	firstComplete := first.complete(eventTimeout)
	if got := firstComplete.GetAgentSenderField(); got != "worker@hostA#010101010101" {
		t.Fatalf("first agent_sender_field = %q, want worker@hostA#010101010101", got)
	}

	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "worker", StableId: "stable-sender-second"})
	second.complete(eventTimeout)

	event := first.changed(eventTimeout)
	snap, ok := tb.b.lookupAgent(AgentID(firstComplete.GetAgentId()))
	if !ok {
		t.Fatal("the first agent is not in the table")
	}
	want, ok := FormatSender("worker", snap.Ref, "hostA", snap.RefMandatory, [32]byte(fp(0x01)))
	if !ok {
		t.Fatal("FormatSender reported not ok for the first agent")
	}
	if got := event.GetAgentSenderField(); got != want {
		t.Fatalf("agent_sender_field = %q, want %q", got, want)
	}
	if !strings.Contains(want, " [") {
		t.Fatalf("agent_sender_field = %q, want a disambiguator", want)
	}
}

// TestAgentChangedCarriesNewSenderFieldOnCleanedName checks that a rename to a
// name that signature cleaning changes sends the cleaned sender field.
func TestAgentChangedCarriesNewSenderFieldOnCleanedName(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-sender-clean"})
	as.complete(eventTimeout)

	const cleaned = `api"worker`
	as.sendName(cleaned)
	event := as.changed(eventTimeout)

	snap, ok := tb.b.lookupAgent(AgentID(event.GetAgentId()))
	if !ok {
		t.Fatal("the renamed agent is not in the table")
	}
	want, ok := FormatSender(cleaned, snap.Ref, "hostA", snap.RefMandatory, [32]byte(fp(0x01)))
	if !ok {
		t.Fatal("FormatSender reported not ok for the cleaned name")
	}
	if got := event.GetAgentSenderField(); got != want {
		t.Fatalf("agent_sender_field = %q, want %q", got, want)
	}
	if !strings.HasPrefix(want, "apiworker [") {
		t.Fatalf("agent_sender_field = %q, want the cleaned name and a disambiguator", want)
	}
}

// TestAgentChangedCarriesShortenedSenderFieldForLongName checks that a name too
// long for the sender field gives the shortened value with the full ref.
func TestAgentChangedCarriesShortenedSenderFieldForLongName(t *testing.T) {
	tb := newTestBroker(t, withSelfPairing())
	as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "api-worker", StableId: "stable-sender-long"})
	as.complete(eventTimeout)

	longName := strings.Repeat("a", 60)
	as.sendName(longName)
	event := as.changed(eventTimeout)

	snap, ok := tb.b.lookupAgent(AgentID(event.GetAgentId()))
	if !ok {
		t.Fatal("the renamed agent is not in the table")
	}
	if len(snap.Ref) != 12 {
		t.Fatalf("ref = %q (length %d), want the full 12-character ref", snap.Ref, len(snap.Ref))
	}
	want, ok := FormatSender(longName, snap.Ref, "hostA", snap.RefMandatory, [32]byte(fp(0x01)))
	if !ok {
		t.Fatal("FormatSender reported not ok for the long name")
	}
	if got := event.GetAgentSenderField(); got != want {
		t.Fatalf("agent_sender_field = %q, want %q", got, want)
	}
	if expected := strings.Repeat("a", 30) + " [" + snap.Ref + "]@hostA#010101010101"; want != expected {
		t.Fatalf("FormatSender = %q, want %q", want, expected)
	}
}

// newSessionBrokerWithClock builds a test Broker using clock, so a restart
// test can keep the injected time across two Broker instances.
func newSessionBrokerWithClock(t *testing.T, clock *fakeClock) *testBroker {
	t.Helper()
	tb := newTestBroker(t, func(d *Deps) { d.Clock = clock })
	tb.clock = clock
	return tb
}

// registerSessionAgent opens one session-bound registration and waits for its
// first session_value, which also waits for the key change to finish.
func registerSessionAgent(t *testing.T, tb *testBroker, client localpb.LocalClient, name, stable string, report *localpb.SessionReport) (*testAdapter, *localpb.SessionValue) {
	t.Helper()
	if client == nil {
		client = tb.client
	}
	a := registerAgentAs(t, tb, client, name, withStableID(stable), withSession(report))
	return a, a.nextSessionValue(eventTimeout)
}

// attachSessionRegistration attaches another registration to an existing
// session-bound agent and waits for the session value it receives.
func attachSessionRegistration(t *testing.T, tb *testBroker, client localpb.LocalClient, name, stable string, report *localpb.SessionReport) (*testAdapter, *localpb.SessionValue) {
	t.Helper()
	if client == nil {
		client = tb.client
	}
	a := registerAgentAs(t, tb, client, name, withStableID(stable), withSession(report))
	return a, a.nextSessionValue(eventTimeout)
}

func sessionJoinTopic(t *testing.T, tb *testBroker, client localpb.LocalClient, a *testAdapter, topic string) *localpb.SessionValue {
	t.Helper()
	if client == nil {
		client = tb.client
	}
	if _, err := client.JoinTopic(topicCallContext(t), &localpb.JoinTopicRequest{AgentId: string(a.id), Name: topic}); err != nil {
		t.Fatalf("JoinTopic(%s): %v", topic, err)
	}
	return a.nextSessionValue(eventTimeout)
}

func sessionJoinPublicTopic(t *testing.T, tb *testBroker, client localpb.LocalClient, a *testAdapter, topic, description string) *localpb.SessionValue {
	t.Helper()
	if client == nil {
		client = tb.client
	}
	if _, err := client.JoinTopic(topicCallContext(t), &localpb.JoinTopicRequest{
		AgentId: string(a.id), Name: topic, IsPublic: true, Description: description,
	}); err != nil {
		t.Fatalf("JoinTopic(%s, public): %v", topic, err)
	}
	return a.nextSessionValue(eventTimeout)
}

func sessionLeaveTopic(t *testing.T, tb *testBroker, client localpb.LocalClient, a *testAdapter, topic string) *localpb.SessionValue {
	t.Helper()
	if client == nil {
		client = tb.client
	}
	if _, err := client.LeaveTopic(topicCallContext(t), &localpb.LeaveTopicRequest{AgentId: string(a.id), Name: topic}); err != nil {
		t.Fatalf("LeaveTopic(%s): %v", topic, err)
	}
	return a.nextSessionValue(eventTimeout)
}

func sessionValueTopicNames(v *localpb.SessionValue) []string {
	names := make([]string, 0, len(v.GetTopics()))
	for _, t := range v.GetTopics() {
		names = append(names, t.GetName())
	}
	return names
}

func lockedSessionKey(t *testing.T, tb *testBroker, id AgentID) (sessionKey, *sessionEntry) {
	t.Helper()
	tb.b.mu.Lock()
	defer tb.b.mu.Unlock()
	a := tb.b.agents[id]
	if a == nil || a.session == nil {
		return sessionKey{}, nil
	}
	return a.session.key, a.session
}

// TestRegisterAgentSessionReportPresence checks that a statement of one kind
// attached to an agent of the other ends with the presence refusal and leaves
// the agent and its registrations unchanged.
func TestRegisterAgentSessionReportPresence(t *testing.T) {
	t.Run("report attached to plain agent", func(t *testing.T) {
		tb := newTestBroker(t)
		plain := registerAgentAs(t, tb, nil, "plain", withStableID("presence-plain"))
		uid := uint32(os.Geteuid())
		busy := localpb.AgentStatus_AGENT_STATUS_BUSY
		report := &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S",
			Memory: &localpb.SessionValue{SessionId: "M1", Name: "mem"},
		}
		refused := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "renamed", StableId: "presence-plain", Status: &busy, Session: report,
		})
		assertAgentRefusal(t, refused.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportPresenceText)
		plain.expectNoChange(100 * time.Millisecond)

		tb.b.mu.Lock()
		a := tb.b.agents[plain.id]
		regs := len(a.regs)
		sess := a.session
		name := a.name
		status := a.status
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(10, 100, "M1")}]
		tableLen := len(tb.b.sessions.byKey)
		tb.b.mu.Unlock()
		if regs != 1 || sess != nil || name != "plain" || status != "idle" {
			t.Fatalf("plain agent after refusal = regs %d session %v name %q status %q, want 1, nil, plain, idle", regs, sess, name, status)
		}
		if memEntry || tableLen != 0 {
			t.Fatalf("refused report inserted session state: mem %v, entries %d", memEntry, tableLen)
		}
		if n := tb.lockedAgentCount(); n != 1 {
			t.Fatalf("agent count = %d, want 1", n)
		}
	})

	t.Run("statement without report attached to session agent", func(t *testing.T) {
		tb := newTestBroker(t)
		first, _ := registerSessionAgent(t, tb, nil, "session-agent", "presence-session", testSessionReport(10, 100, "S"))
		tb.b.mu.Lock()
		a := tb.b.agents[first.id]
		beforeRegs := len(a.regs)
		beforeSession := a.session
		tb.b.mu.Unlock()

		busy := localpb.AgentStatus_AGENT_STATUS_BUSY
		refused := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "renamed", StableId: "presence-session", Status: &busy,
		})
		assertAgentRefusal(t, refused.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportPresenceText)
		first.expectNoChange(100 * time.Millisecond)

		tb.b.mu.Lock()
		a = tb.b.agents[first.id]
		afterRegs := len(a.regs)
		afterSession := a.session
		name := a.name
		status := a.status
		tb.b.mu.Unlock()
		if afterRegs != beforeRegs || afterSession != beforeSession || name != "session-agent" || status != "idle" {
			t.Fatalf("session agent after refusal = regs %d session %p name %q status %q, want %d, %p, session-agent, idle",
				afterRegs, afterSession, name, status, beforeRegs, beforeSession)
		}
		if n := tb.lockedAgentCount(); n != 1 {
			t.Fatalf("agent count = %d, want 1", n)
		}
	})
}

// TestRegisterAgentSessionReportRefusals covers E1's refusals through the
// registration stream and checks that a refused frame applies nothing,
// including the agent-limit refusal inserting no memory.
func TestRegisterAgentSessionReportRefusals(t *testing.T) {
	t.Run("invalid report form", func(t *testing.T) {
		tb := newTestBroker(t)
		report := testSessionReport(10, 100, "")
		refused := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "worker", StableId: "e1-form", Session: report,
		})
		assertAgentRefusal(t, refused.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportInvalidSessionIDText)
		if n := tb.lockedAgentCount(); n != 0 {
			t.Fatalf("agent count after a refused report = %d, want 0", n)
		}
	})

	t.Run("process differs from other open registrations", func(t *testing.T) {
		tb := newTestBroker(t)
		uid := uint32(os.Geteuid())
		const stable = "e1-process"
		first, _ := registerSessionAgent(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S0"))
		second, _ := attachSessionRegistration(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S0"))

		third := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "renamed", StableId: stable,
			Session: &localpb.SessionReport{
				Pid: 20, StartedAtMs: 200, SessionId: "S1",
				Memory: &localpb.SessionValue{SessionId: "M", Name: "mem"},
			},
		})
		assertAgentRefusal(t, third.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportSameProcessText)

		tb.b.mu.Lock()
		a := tb.b.agents[first.id]
		regs := len(a.regs)
		name := a.name
		key := a.session.key
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(20, 200, "M")}]
		tb.b.mu.Unlock()
		if regs != 2 || name != "worker" || key != testSessionKey(10, 100, "S0") {
			t.Fatalf("agent after refusal = regs %d name %q key %+v, want 2, worker, S0", regs, name, key)
		}
		if memEntry {
			t.Fatal("refused registration inserted its memory")
		}
		if second.id != first.id {
			t.Fatalf("second registration agent = %s, want %s", second.id, first.id)
		}
	})

	t.Run("key live under another agent", func(t *testing.T) {
		tb := newTestBroker(t)
		uid := uint32(os.Geteuid())
		holder, holderValue := registerSessionAgent(t, tb, nil, "holder", "e1-holder", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "Held", DefaultTopics: []string{"t1"},
		})
		if got := sessionValueTopicNames(holderValue); len(got) != 1 || got[0] != "t1" {
			t.Fatalf("holder initial topics = %v, want [t1]", got)
		}
		refused := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "intruder", StableId: "e1-intruder",
			Session: &localpb.SessionReport{
				Pid: 10, StartedAtMs: 100, SessionId: "Held",
				Memory: &localpb.SessionValue{SessionId: "M", Name: "mem"},
			},
		})
		assertAgentRefusal(t, refused.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportKeyLiveText)
		if n := tb.lockedAgentCount(); n != 1 {
			t.Fatalf("agent count = %d, want only the holder", n)
		}
		holderKey, holderEntry := lockedSessionKey(t, tb, holder.id)
		if holderKey != testSessionKey(10, 100, "Held") || holderEntry == nil {
			t.Fatalf("holder session key = %+v entry = %v, want Held live", holderKey, holderEntry)
		}
		if got := tb.topics.TopicsOf(holder.id); len(got) != 1 || got[0] != "t1" {
			t.Fatalf("holder membership = %v, want [t1]", got)
		}
		tb.b.mu.Lock()
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(10, 100, "M")}]
		tb.b.mu.Unlock()
		if memEntry {
			t.Fatal("refused registration inserted its memory")
		}
	})

	t.Run("existing agent attaches key live under another agent", func(t *testing.T) {
		tb := newTestBroker(t)
		uid := uint32(os.Geteuid())
		const stable = "e1-existing"
		existing, _ := registerSessionAgent(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S1"))
		holder, _ := registerSessionAgent(t, tb, nil, "holder", "e1-existing-holder", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "Held", DefaultTopics: []string{"t1"},
		})

		refused := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "renamed", StableId: stable,
			Session: &localpb.SessionReport{
				Pid: 10, StartedAtMs: 100, SessionId: "Held",
				Memory: &localpb.SessionValue{SessionId: "M", Name: "mem"},
			},
		})
		assertAgentRefusal(t, refused.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportKeyLiveText)

		tb.b.mu.Lock()
		a := tb.b.agents[existing.id]
		regs := len(a.regs)
		name := a.name
		key := a.session.key
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(10, 100, "M")}]
		tb.b.mu.Unlock()
		if regs != 1 || name != "worker" || key != testSessionKey(10, 100, "S1") {
			t.Fatalf("existing agent after refusal = regs %d name %q key %+v, want 1, worker, S1", regs, name, key)
		}
		if memEntry {
			t.Fatal("refused attachment inserted its memory")
		}
		holderKey, holderEntry := lockedSessionKey(t, tb, holder.id)
		if holderKey != testSessionKey(10, 100, "Held") || holderEntry == nil {
			t.Fatalf("holder session key = %+v entry = %v, want Held live", holderKey, holderEntry)
		}
		if got := tb.topics.TopicsOf(holder.id); len(got) != 1 || got[0] != "t1" {
			t.Fatalf("holder membership = %v, want [t1]", got)
		}
	})

	t.Run("agent limit inserts no memory", func(t *testing.T) {
		tb := newTestBroker(t)
		setAgentLimit(tb, 1)
		uid := uint32(os.Geteuid())
		registerAgentAs(t, tb, nil, "filler", withStableID("e1-filler"))

		refused := startAgentRegistration(t, tb.client, &localpb.Registration{
			Name: "worker", StableId: "e1-limited",
			Session: &localpb.SessionReport{
				Pid: 10, StartedAtMs: 100, SessionId: "S",
				Memory: &localpb.SessionValue{SessionId: "M", Name: "mem"},
			},
		})
		assertAgentRefusal(t, refused.closeErr(eventTimeout),
			localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, adapterLimitMessage(usernameFor(uid), 1))
		if n := tb.lockedAgentCount(); n != 1 {
			t.Fatalf("agent count = %d, want only the filler", n)
		}
		tb.b.mu.Lock()
		tableLen := len(tb.b.sessions.byKey)
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(10, 100, "M")}]
		tb.b.mu.Unlock()
		if tableLen != 0 || memEntry {
			t.Fatalf("agent-limit refusal inserted session state: entries %d, memory %v", tableLen, memEntry)
		}
	})
}

// TestRegisterAgentSessionReportFrameRefusals covers E3's refusals of a
// session_report and checks that a refused frame ends its stream and applies
// nothing.
func TestRegisterAgentSessionReportFrameRefusals(t *testing.T) {
	t.Run("plain registration", func(t *testing.T) {
		tb := newTestBroker(t)
		first := registerAgentAs(t, tb, nil, "plain", withStableID("e3-plain"))
		registerAgentAs(t, tb, nil, "plain", withStableID("e3-plain"))
		first.sendSessionReport(testSessionReport(10, 100, "S"))
		assertAgentRefusal(t, first.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportPresenceText)
		waitForReg(t, "the first plain registration to detach", func() bool {
			tb.b.mu.Lock()
			defer tb.b.mu.Unlock()
			a := tb.b.agents[first.id]
			return a != nil && len(a.regs) == 1
		})
		tb.b.mu.Lock()
		tableLen := len(tb.b.sessions.byKey)
		a := tb.b.agents[first.id]
		sess := a.session
		tb.b.mu.Unlock()
		if tableLen != 0 || sess != nil {
			t.Fatalf("refused session_report created session state: entries %d session %v", tableLen, sess)
		}
	})

	t.Run("different process", func(t *testing.T) {
		tb := newTestBroker(t)
		uid := uint32(os.Geteuid())
		const stable = "e3-process"
		first, _ := registerSessionAgent(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S"))
		second, _ := attachSessionRegistration(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S"))
		keyBefore, entryBefore := lockedSessionKey(t, tb, first.id)
		updatedBefore := entryBefore.updatedAt

		second.sendSessionReport(&localpb.SessionReport{
			Pid: 20, StartedAtMs: 200, SessionId: "S2",
			Memory: &localpb.SessionValue{SessionId: "M", Name: "mem"},
		})
		assertAgentRefusal(t, second.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportSameProcessText)
		waitForReg(t, "the refused registration to detach", func() bool {
			tb.b.mu.Lock()
			defer tb.b.mu.Unlock()
			a := tb.b.agents[first.id]
			return a != nil && len(a.regs) == 1
		})

		keyAfter, entryAfter := lockedSessionKey(t, tb, first.id)
		if keyAfter != keyBefore || entryAfter != entryBefore || !entryAfter.updatedAt.Equal(updatedBefore) {
			t.Fatalf("agent changed after a refused session_report: key %+v entry %p updated %s", keyAfter, entryAfter, entryAfter.updatedAt)
		}
		tb.b.mu.Lock()
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(20, 200, "M")}]
		tb.b.mu.Unlock()
		if memEntry {
			t.Fatal("refused session_report inserted its memory")
		}
	})

	t.Run("key live under another agent", func(t *testing.T) {
		tb := newTestBroker(t)
		uid := uint32(os.Geteuid())
		const targetStable = "e3-target"
		first, _ := registerSessionAgent(t, tb, nil, "target", targetStable, testSessionReport(10, 100, "S1"))
		second, _ := attachSessionRegistration(t, tb, nil, "target", targetStable, testSessionReport(10, 100, "S1"))
		holder, _ := registerSessionAgent(t, tb, nil, "holder", "e3-holder", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "Held", DefaultTopics: []string{"t1"},
		})
		keyBefore, entryBefore := lockedSessionKey(t, tb, first.id)

		second.sendSessionReport(&localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "Held",
			Memory: &localpb.SessionValue{SessionId: "M", Name: "mem"},
		})
		assertAgentRefusal(t, second.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportKeyLiveText)
		waitForReg(t, "the refused registration to detach", func() bool {
			tb.b.mu.Lock()
			defer tb.b.mu.Unlock()
			a := tb.b.agents[first.id]
			return a != nil && len(a.regs) == 1
		})

		keyAfter, entryAfter := lockedSessionKey(t, tb, first.id)
		if keyAfter != keyBefore || entryAfter != entryBefore {
			t.Fatalf("target changed after a refused session_report: key %+v entry %p, want %+v %p", keyAfter, entryAfter, keyBefore, entryBefore)
		}
		holderKey, _ := lockedSessionKey(t, tb, holder.id)
		if holderKey != testSessionKey(10, 100, "Held") {
			t.Fatalf("holder key = %+v, want Held", holderKey)
		}
		if got := tb.topics.TopicsOf(holder.id); len(got) != 1 || got[0] != "t1" {
			t.Fatalf("holder membership = %v, want [t1]", got)
		}
		tb.b.mu.Lock()
		_, memEntry := tb.b.sessions.byKey[sessionTableKey{uid: uid, key: testSessionKey(10, 100, "M")}]
		tb.b.mu.Unlock()
		if memEntry {
			t.Fatal("refused session_report inserted its memory")
		}
	})

	t.Run("invalid report form", func(t *testing.T) {
		tb := newTestBroker(t)
		const stable = "e3-form"
		first, _ := registerSessionAgent(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S"))
		second, _ := attachSessionRegistration(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S"))
		keyBefore, entryBefore := lockedSessionKey(t, tb, first.id)

		second.sendSessionReport(testSessionReport(10, 100, ""))
		assertAgentRefusal(t, second.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportInvalidSessionIDText)
		waitForReg(t, "the refused registration to detach", func() bool {
			tb.b.mu.Lock()
			defer tb.b.mu.Unlock()
			a := tb.b.agents[first.id]
			return a != nil && len(a.regs) == 1
		})
		keyAfter, entryAfter := lockedSessionKey(t, tb, first.id)
		if keyAfter != keyBefore || entryAfter != entryBefore {
			t.Fatalf("agent changed after invalid session_report: key %+v entry %p", keyAfter, entryAfter)
		}
	})
}

// TestSessionKeyRecomputedLiveUnderAnotherAgent checks E4: when a registration
// ends and the remaining ones agree on a key live under another agent, the
// remaining streams end with the key-live refusal, nothing is applied, and the
// other agent keeps the key and its topics.
func TestSessionKeyRecomputedLiveUnderAnotherAgent(t *testing.T) {
	tb := newTestBroker(t)
	const targetStable = "recompute-target"
	first, _ := registerSessionAgent(t, tb, nil, "target", targetStable, testSessionReport(10, 100, "S1"))
	second, _ := attachSessionRegistration(t, tb, nil, "target", targetStable, testSessionReport(10, 100, "S2"))
	holder, holderValue := registerSessionAgent(t, tb, nil, "holder", "recompute-holder", &localpb.SessionReport{
		Pid: 10, StartedAtMs: 100, SessionId: "S2", DefaultTopics: []string{"h1"},
	})
	if got := sessionValueTopicNames(holderValue); len(got) != 1 || got[0] != "h1" {
		t.Fatalf("holder initial topics = %v, want [h1]", got)
	}
	holderKey, holderEntry := lockedSessionKey(t, tb, holder.id)
	if holderKey != testSessionKey(10, 100, "S2") {
		t.Fatalf("holder key = %+v, want S2", holderKey)
	}

	first.close()
	assertAgentRefusal(t, second.closeErr(eventTimeout), localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, sessionReportKeyLiveText)
	waitForReg(t, "the target agent to be removed", func() bool {
		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		_, ok := tb.b.agents[first.id]
		return !ok
	})

	holderKeyAfter, holderEntryAfter := lockedSessionKey(t, tb, holder.id)
	if holderKeyAfter != holderKey || holderEntryAfter != holderEntry {
		t.Fatalf("holder changed: key %+v entry %p, want %+v %p", holderKeyAfter, holderEntryAfter, holderKey, holderEntry)
	}
	if got := tb.topics.TopicsOf(holder.id); len(got) != 1 || got[0] != "h1" {
		t.Fatalf("holder membership = %v, want [h1]", got)
	}
	if got := tb.topics.TopicsOf(first.id); len(got) != 0 {
		t.Fatalf("target membership after removal = %v, want none", got)
	}
	if key, _ := lockedSessionKey(t, tb, first.id); key != (sessionKey{}) {
		t.Fatalf("removed target still has session key %+v", key)
	}
}

// TestSessionRegistrationsChangeKeyOnlyWhenTheyAgree checks that two
// registrations change the key only when they agree; continued_from is the
// first non-empty in opened order and default_topics the earliest
// registration's.
func TestSessionRegistrationsChangeKeyOnlyWhenTheyAgree(t *testing.T) {
	t.Run("continued_from in opened order", func(t *testing.T) {
		tb := newTestBroker(t)
		uid := uint32(os.Geteuid())
		const stable = "agree-continued"
		first, firstValue := registerSessionAgent(t, tb, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S0", DefaultTopics: []string{"d-first"},
		})
		if got := sessionValueTopicNames(firstValue); len(got) != 1 || got[0] != "d-first" {
			t.Fatalf("initial topics = %v, want [d-first]", got)
		}
		second, secondValue := attachSessionRegistration(t, tb, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", ContinuedFrom: "second-c", DefaultTopics: []string{"d-second"},
		})
		if got := secondValue.GetSessionId(); got != "S0" {
			t.Fatalf("second registration's initial value session id = %q, want S0", got)
		}
		if key, _ := lockedSessionKey(t, tb, first.id); key != testSessionKey(10, 100, "S0") {
			t.Fatalf("key before agreement = %+v, want S0", key)
		}

		now := tb.clock.Now()
		addEndedSessionSource(t, tb, uid, testSessionKey(40, 400, "first-c"), []sessionTopic{{name: "first-src"}}, now.Add(-2*time.Hour), now.Add(-time.Hour))
		addEndedSessionSource(t, tb, uid, testSessionKey(50, 500, "second-c"), []sessionTopic{{name: "second-src"}}, now.Add(-2*time.Hour), now.Add(-time.Hour))

		first.sendSessionReport(&localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S2", ContinuedFrom: "first-c", DefaultTopics: []string{"d-first-latest"},
		})
		first.expectNoSessionValue(150 * time.Millisecond)
		second.expectNoSessionValue(50 * time.Millisecond)
		if key, _ := lockedSessionKey(t, tb, first.id); key != testSessionKey(10, 100, "S0") {
			t.Fatalf("key after one report changed = %+v, want S0 while registrations disagree", key)
		}

		second.sendSessionReport(&localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S2", ContinuedFrom: "second-c", DefaultTopics: []string{"d-second-latest"},
		})
		for name, a := range map[string]*testAdapter{"first": first, "second": second} {
			value := a.nextSessionValue(eventTimeout)
			if got := value.GetSessionId(); got != "S2" {
				t.Fatalf("%s session value session id = %q, want S2", name, got)
			}
			if got := sessionValueTopicNames(value); len(got) != 1 || got[0] != "first-src" {
				t.Fatalf("%s session value topics = %v, want [first-src] from the first registration's continued_from", name, got)
			}
		}
		if key, _ := lockedSessionKey(t, tb, first.id); key != testSessionKey(10, 100, "S2") {
			t.Fatalf("key after agreement = %+v, want S2", key)
		}
		assertMembership(t, tb, tb.b.agents[first.id], "first-src")
	})

	t.Run("default_topics of earliest registration", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		tb.b.sessions.endedLimit = 0
		tb.b.mu.Unlock()
		const stable = "agree-defaults"
		first, firstValue := registerSessionAgent(t, tb, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S0", DefaultTopics: []string{"early"},
		})
		if got := sessionValueTopicNames(firstValue); len(got) != 1 || got[0] != "early" {
			t.Fatalf("initial topics = %v, want [early]", got)
		}
		second, secondValue := attachSessionRegistration(t, tb, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", ContinuedFrom: "unknown-second", DefaultTopics: []string{"late"},
		})
		if got := secondValue.GetSessionId(); got != "S0" {
			t.Fatalf("second registration value session id = %q, want S0", got)
		}

		first.sendSessionReport(&localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S2", DefaultTopics: []string{"earliest-latest"},
		})
		first.expectNoSessionValue(100 * time.Millisecond)
		second.sendSessionReport(&localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S2", DefaultTopics: []string{"latest-latest"},
		})
		for name, a := range map[string]*testAdapter{"first": first, "second": second} {
			value := a.nextSessionValue(eventTimeout)
			if got := value.GetSessionId(); got != "S2" {
				t.Fatalf("%s session value session id = %q, want S2", name, got)
			}
			if got := sessionValueTopicNames(value); len(got) != 1 || got[0] != "earliest-latest" {
				t.Fatalf("%s session value topics = %v, want [earliest-latest] from the earliest-opened registration", name, got)
			}
		}
		assertMembership(t, tb, tb.b.agents[first.id], "earliest-latest")
	})
}

// TestSessionBoundNameAndEndWaitForAccountTopicMu checks that a session-bound
// agent's name_report and its last registration's end both wait for
// accountTopicMu.
func TestSessionBoundNameAndEndWaitForAccountTopicMu(t *testing.T) {
	t.Run("name report", func(t *testing.T) {
		tb := newTestBroker(t)
		a, _ := registerSessionAgent(t, tb, nil, "oldname", "lock-name", testSessionReport(10, 100, "S"))
		key, entry := lockedSessionKey(t, tb, a.id)
		oldUpdatedAt := entry.updatedAt

		nameWaiting := make(chan struct{}, 1)
		accountTopicWaitHook = func(path string) {
			if path == "name" {
				select {
				case nameWaiting <- struct{}{}:
				default:
				}
			}
		}
		t.Cleanup(func() { accountTopicWaitHook = nil })
		tb.b.accountTopicMu.Lock()
		a.rename("newname")
		select {
		case <-nameWaiting:
		case <-time.After(eventTimeout):
			tb.b.accountTopicMu.Unlock()
			t.Fatal("the name report did not reach accountTopicMu")
		}
		tb.b.mu.Lock()
		nameWhileHeld := tb.b.agents[a.id].name
		tb.b.mu.Unlock()
		if nameWhileHeld != "oldname" {
			tb.b.accountTopicMu.Unlock()
			t.Fatalf("name while accountTopicMu was held = %q, want oldname", nameWhileHeld)
		}
		tb.b.accountTopicMu.Unlock()

		changed := a.changed(eventTimeout)
		if got := changed.GetAgentAddress(); got != "newname@hostA" {
			t.Fatalf("agent_changed address = %q, want newname@hostA", got)
		}
		value := a.nextSessionValue(eventTimeout)
		if value.GetName() != "newname" {
			t.Fatalf("session value name = %q, want newname", value.GetName())
		}
		if got := value.GetUpdatedAtMs(); got != oldUpdatedAt.UnixMilli() {
			t.Fatalf("updated_at_ms = %d, want unchanged %d", got, oldUpdatedAt.UnixMilli())
		}
		if gotKey, _ := lockedSessionKey(t, tb, a.id); gotKey != key {
			t.Fatalf("session key = %+v, want %+v", gotKey, key)
		}
	})

	t.Run("last registration end", func(t *testing.T) {
		tb := newTestBroker(t)
		now := tb.clock.Now()
		a, value := registerSessionAgent(t, tb, nil, "worker", "lock-end", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S", DefaultTopics: []string{"t1"},
		})
		if got := sessionValueTopicNames(value); len(got) != 1 || got[0] != "t1" {
			t.Fatalf("initial topics = %v, want [t1]", got)
		}
		key, entry := lockedSessionKey(t, tb, a.id)

		dropWaiting := make(chan struct{}, 1)
		accountTopicWaitHook = func(path string) {
			if path == "drop" {
				select {
				case dropWaiting <- struct{}{}:
				default:
				}
			}
		}
		t.Cleanup(func() { accountTopicWaitHook = nil })
		tb.b.accountTopicMu.Lock()
		a.cancel()
		select {
		case <-dropWaiting:
		case <-time.After(eventTimeout):
			tb.b.accountTopicMu.Unlock()
			t.Fatal("the last registration end did not reach accountTopicMu")
		}
		// Let an implementation that skipped accountTopicMu finish removing the
		// agent before checking that it stayed while the mutex was held.
		<-time.After(100 * time.Millisecond)
		tb.b.mu.Lock()
		agentWhileHeld := tb.b.agents[a.id]
		var entryWhileHeld *sessionEntry
		if agentWhileHeld != nil {
			entryWhileHeld = agentWhileHeld.session
		}
		tb.b.mu.Unlock()
		if agentWhileHeld == nil || entryWhileHeld != entry {
			tb.b.accountTopicMu.Unlock()
			t.Fatalf("agent left the table while accountTopicMu was held: agent %v entry %v", agentWhileHeld, entryWhileHeld)
		}
		if got := tb.topics.TopicsOf(a.id); len(got) != 1 || got[0] != "t1" {
			tb.b.accountTopicMu.Unlock()
			t.Fatalf("membership while accountTopicMu was held = %v, want [t1]", got)
		}
		tb.b.accountTopicMu.Unlock()

		waitForReg(t, "the agent to leave after its last registration ended", func() bool {
			return tb.lockedAgentCount() == 0
		})
		tb.b.mu.Lock()
		ended := tb.b.sessions.byKey[sessionTableKey{uid: uint32(os.Geteuid()), key: key}]
		tb.b.mu.Unlock()
		if ended == nil || ended != entry || ended.agent != nil {
			t.Fatalf("ended entry after last registration end = %v, want ended %v", ended, entry)
		}
		if !ended.endedAt.Equal(now) {
			t.Fatalf("endedAt = %s, want %s", ended.endedAt, now)
		}
		if len(ended.topics) != 1 || ended.topics[0].name != "t1" {
			t.Fatalf("ended topics = %+v, want [t1]", ended.topics)
		}
	})
}

// TestPlainRegistrationsDoNotWaitForAccountTopicMu checks that a plain
// registration's attach, name_report and last-registration end do not take
// accountTopicMu.
func TestPlainRegistrationsDoNotWaitForAccountTopicMu(t *testing.T) {
	tb := newTestBroker(t)
	tb.b.accountTopicMu.Lock()
	defer tb.b.accountTopicMu.Unlock()

	a := registerAgentAs(t, tb, nil, "plain", withStableID("plain-lock"))
	a.rename("renamed")
	if changed := a.changed(eventTimeout); changed.GetAgentAddress() != "renamed@hostA" {
		t.Fatalf("agent_changed address = %q, want renamed@hostA", changed.GetAgentAddress())
	}
	a.cancel()
	waitForReg(t, "the plain agent to leave after its last registration ended", func() bool {
		return tb.lockedAgentCount() == 0
	})
}

// TestSessionReportKeyChangeTakesNoToken checks that a key change through a
// session_report consumes no topic-change token.
func TestSessionReportKeyChangeTakesNoToken(t *testing.T) {
	tb := newTestBroker(t)
	uid := uint32(os.Geteuid())
	a, _ := registerSessionAgent(t, tb, nil, "worker", "stream-token", testSessionReport(10, 100, "S1"))
	base := tb.clock.Now()
	for i := 0; i < topicRateBurst-1; i++ {
		if !tb.b.topicRate.allow(uid, base) {
			t.Fatalf("token %d before the key change was refused", i+1)
		}
	}

	a.sendSessionReport(testSessionReport(10, 100, "S2"))
	if got := a.nextSessionValue(eventTimeout).GetSessionId(); got != "S2" {
		t.Fatalf("session value after the stream key change = %q, want S2", got)
	}
	if !tb.b.topicRate.allow(uid, base) {
		t.Fatal("the token after the stream key change was refused; the key change consumed a token")
	}
	if tb.b.topicRate.allow(uid, base) {
		t.Fatal("the rate limiter granted a token past its burst after the key change")
	}
}

// TestAttachedSessionRegistrationGetsCompleteBeforeSessionValue checks that a
// session-bound registration attaching to an existing agent receives
// registration_complete before session_value.
func TestAttachedSessionRegistrationGetsCompleteBeforeSessionValue(t *testing.T) {
	tb := newTestBroker(t)
	const stable = "attach-order"
	registerSessionAgent(t, tb, nil, "worker", stable, testSessionReport(10, 100, "S"))
	second := startAgentRegistration(t, tb.client, &localpb.Registration{
		Name: "worker", StableId: stable, Session: testSessionReport(10, 100, "S"),
	})
	complete := second.complete(eventTimeout)
	if complete.GetAgentId() == "" {
		t.Fatal("registration_complete carries no agent id")
	}
	down := second.next(eventTimeout)
	value := down.GetSessionValue()
	if value == nil || value.GetSessionId() != "S" {
		t.Fatalf("second event = %v, want session_value for S", down)
	}
}

func assertValueTopics(t *testing.T, what string, value *localpb.SessionValue, want ...string) {
	t.Helper()
	got := sessionValueTopics(value)
	if len(got) != len(want) {
		t.Fatalf("%s topics = %v, want %v", what, sessionValueTopicNames(value), want)
	}
	for _, name := range want {
		if _, ok := got[name]; !ok {
			t.Fatalf("%s topics = %v, want %v", what, sessionValueTopicNames(value), want)
		}
	}
}

func assertMembershipSet(t *testing.T, tb *testBroker, id AgentID, want ...string) {
	t.Helper()
	got := tb.topics.TopicsOf(id)
	if len(got) != len(want) {
		t.Fatalf("membership of %s = %v, want %v", id, got, want)
	}
	set := make(map[string]struct{}, len(got))
	for _, name := range got {
		set[name] = struct{}{}
	}
	for _, name := range want {
		if _, ok := set[name]; !ok {
			t.Fatalf("membership of %s = %v, want %v", id, got, want)
		}
	}
}

// TestSessionEntryExpiresSevenDaysAfterItEnded checks REQ-topics-042 with an
// injected clock: an ended entry is kept one second before seven days and
// expired at seven days; an entry a registration brought back is dated from
// when the Broker took it, not from its topics' old updatedAt.
func TestSessionEntryExpiresSevenDaysAfterItEnded(t *testing.T) {
	const sevenDays = 7 * 24 * time.Hour

	setupEnded := func(t *testing.T, advance time.Duration) *testBroker {
		t.Helper()
		tb := newTestBroker(t)
		a, _ := registerSessionAgent(t, tb, nil, "worker", "expiry-agent", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		sessionLeaveTopic(t, tb, nil, a, "repo")
		a.close()
		tb.clock.Advance(advance)
		return tb
	}

	for _, tc := range []struct {
		name    string
		advance time.Duration
		want    []string
	}{
		{"seven days less one second", sevenDays - time.Second, []string{"t1"}},
		{"seven days", sevenDays, []string{"repo"}},
		{"seven days and one second", sevenDays + time.Second, []string{"repo"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tb := setupEnded(t, tc.advance)
			_, value := registerSessionAgent(t, tb, nil, "resumed", "expiry-resumed", &localpb.SessionReport{
				Pid: 20, StartedAtMs: 200, SessionId: "S", DefaultTopics: []string{"repo"},
			})
			assertValueTopics(t, "resumed", value, tc.want...)
		})
	}

	t.Run("brought back entry dated from when the Broker took it", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			advance time.Duration
			want    []string
		}{
			{"seven days less one second after take", sevenDays - time.Second, []string{"t1"}},
			{"seven days after take", sevenDays, []string{"repo"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				clock := newFakeClock(base)
				first := newSessionBrokerWithClock(t, clock)
				a, _ := registerSessionAgent(t, first, nil, "worker", "expiry-memory", &localpb.SessionReport{
					Pid: 10, StartedAtMs: 100, SessionId: "S-old", DefaultTopics: []string{"repo"},
				})
				sessionJoinTopic(t, first, nil, a, "t1")
				memory := sessionLeaveTopic(t, first, nil, a, "repo")
				a.close()
				first.b.Stop()

				// The topics last changed eight days before the restart.
				clock.Advance(8 * 24 * time.Hour)
				restarted := newSessionBrokerWithClock(t, clock)
				worker, value := registerSessionAgent(t, restarted, nil, "worker", "expiry-memory", &localpb.SessionReport{
					Pid: 10, StartedAtMs: 100, SessionId: "S-new", Memory: memory,
				})
				assertValueTopics(t, "restarted worker", value, "t1")
				_ = worker

				clock.Advance(tc.advance)
				_, resumed := registerSessionAgent(t, restarted, nil, "resumed", "expiry-memory-resumed", &localpb.SessionReport{
					Pid: 20, StartedAtMs: 200, SessionId: "S-old", DefaultTopics: []string{"repo"},
				})
				assertValueTopics(t, "resumed", resumed, tc.want...)
			})
		}
	})
}

// TestSessionMemoryRestoresAKeyWithoutEntry checks REQ-topics-045: a memory
// restores a key with no held entry after expiry or eviction and takes
// precedence over another process's entry with the same session id.
func TestSessionMemoryRestoresAKeyWithoutEntry(t *testing.T) {
	const sevenDays = 7 * 24 * time.Hour

	t.Run("after expiry", func(t *testing.T) {
		tb := newTestBroker(t)
		a, _ := registerSessionAgent(t, tb, nil, "worker", "restore-expiry", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		memory := sessionLeaveTopic(t, tb, nil, a, "repo")
		a.close()
		tb.clock.Advance(sevenDays)

		_, value := registerSessionAgent(t, tb, nil, "restored", "restore-expiry-new", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"}, Memory: memory,
		})
		assertValueTopics(t, "restored", value, "t1")
	})

	t.Run("no memory in the same steps", func(t *testing.T) {
		tb := newTestBroker(t)
		a, _ := registerSessionAgent(t, tb, nil, "worker", "restore-nomem", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		sessionLeaveTopic(t, tb, nil, a, "repo")
		a.close()
		tb.clock.Advance(sevenDays)

		_, value := registerSessionAgent(t, tb, nil, "resumed", "restore-nomem-new", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		assertValueTopics(t, "resumed", value, "repo")
	})

	t.Run("after eviction", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		tb.b.sessions.endedPerUIDLimit = 1
		tb.b.mu.Unlock()

		a, _ := registerSessionAgent(t, tb, nil, "worker", "restore-edit", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		memory := sessionLeaveTopic(t, tb, nil, a, "repo")
		a.close()

		other, _ := registerSessionAgent(t, tb, nil, "other", "restore-edit-other", testSessionReport(20, 200, "S2"))
		other.close()

		_, value := registerSessionAgent(t, tb, nil, "restored", "restore-edit-new", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"}, Memory: memory,
		})
		assertValueTopics(t, "restored", value, "t1")
	})

	t.Run("memory precedes another process with the same session id", func(t *testing.T) {
		tb := newTestBroker(t)
		a, _ := registerSessionAgent(t, tb, nil, "worker", "restore-other", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		memory := sessionLeaveTopic(t, tb, nil, a, "repo")
		a.close()
		tb.clock.Advance(sevenDays)

		other, otherValue := registerSessionAgent(t, tb, nil, "other", "restore-other-process", testSessionReport(20, 200, "S1"))
		if got := sessionValueTopicNames(otherValue); len(got) != 0 {
			t.Fatalf("other process initial topics = %v, want none", got)
		}
		sessionJoinTopic(t, tb, nil, other, "t2")

		restored, value := registerSessionAgent(t, tb, nil, "restored", "restore-other-new", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"}, Memory: memory,
		})
		assertValueTopics(t, "restored", value, "t1")
		assertMembershipSet(t, tb, restored.id, "t1")
		if got := tb.topics.TopicsOf(other.id); len(got) != 1 || got[0] != "t2" {
			t.Fatalf("other process membership = %v, want [t2]", got)
		}
	})
}

// TestSessionEntryCapsForgetTheEntryEndedFirst checks REQ-topics-043: each
// ended-entry cap forgets the entry that ended first, an entry brought back by
// memory is dated from when the Broker took it, and unknown uids keep separate
// tables.
func TestSessionEntryCapsForgetTheEntryEndedFirst(t *testing.T) {
	capCases := []struct {
		name  string
		lower func(*Broker)
	}{
		{"per uid", func(b *Broker) { b.sessions.endedPerUIDLimit = 2 }},
		{"broker total", func(b *Broker) { b.sessions.endedLimit = 2 }},
		{"memberships", func(b *Broker) { b.sessions.membershipLimit = 2 }},
	}
	for _, tc := range capCases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t)
			tb.b.mu.Lock()
			tc.lower(tb.b)
			tb.b.mu.Unlock()

			const firstStable = "cap-first"
			second, _ := registerSessionAgent(t, tb, nil, "second", "cap-second", testSessionReport(20, 200, "S-second"))
			sessionJoinTopic(t, tb, nil, second, "topic-second")
			tb.clock.Advance(time.Second)
			third, _ := registerSessionAgent(t, tb, nil, "third", "cap-third", testSessionReport(30, 300, "S-third"))
			sessionJoinTopic(t, tb, nil, third, "topic-third")
			tb.clock.Advance(time.Second)
			first, _ := registerSessionAgent(t, tb, nil, "first", firstStable, testSessionReport(10, 100, "S-first"))
			sessionJoinTopic(t, tb, nil, first, "topic-first")

			// All three end at the same instant, in the order first, second,
			// third; first's topics changed most recently.
			tb.clock.Advance(time.Second)
			first.close()
			second.close()
			third.close()

			_, firstResumed := registerSessionAgent(t, tb, nil, "resume-first", "cap-resume-first", testSessionReport(110, 1100, "S-first"))
			assertValueTopics(t, "first resumed", firstResumed)
			_, secondResumed := registerSessionAgent(t, tb, nil, "resume-second", "cap-resume-second", testSessionReport(120, 1200, "S-second"))
			assertValueTopics(t, "second resumed", secondResumed, "topic-second")
			_, thirdResumed := registerSessionAgent(t, tb, nil, "resume-third", "cap-resume-third", testSessionReport(130, 1300, "S-third"))
			assertValueTopics(t, "third resumed", thirdResumed, "topic-third")
		})
	}

	t.Run("per uid after restart with memory", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.b.mu.Lock()
		tb.b.sessions.endedPerUIDLimit = 2
		tb.b.mu.Unlock()

		firstLeft, _ := registerSessionAgent(t, tb, nil, "left-a", "cap28-a", testSessionReport(10, 100, "S-A"))
		sessionJoinTopic(t, tb, nil, firstLeft, "topic-A")
		firstLeft.close()
		tb.clock.Advance(time.Second)

		secondLeft, _ := registerSessionAgent(t, tb, nil, "left-b", "cap28-b", testSessionReport(20, 200, "S-B"))
		sessionJoinTopic(t, tb, nil, secondLeft, "topic-B")
		secondLeft.close()
		tb.clock.Advance(time.Second)

		memory := &localpb.SessionValue{
			SessionId:   "S-old",
			Name:        "old",
			UpdatedAtMs: tb.clock.Now().Add(-time.Hour).UnixMilli(),
			Topics:      []*localpb.SessionTopic{{Name: "topic-old"}},
		}
		_, cValue := registerSessionAgent(t, tb, nil, "changed", "cap28-c", &localpb.SessionReport{
			Pid: 30, StartedAtMs: 300, SessionId: "S-new", Memory: memory,
		})
		assertValueTopics(t, "changed session", cValue, "topic-old")

		_, dValue := registerSessionAgent(t, tb, nil, "first-left-again", "cap28-d", testSessionReport(40, 400, "S-A"))
		assertValueTopics(t, "first key left resumed", dValue)

		_, eValue := registerSessionAgent(t, tb, nil, "brought-back", "cap28-e", testSessionReport(50, 500, "S-old"))
		assertValueTopics(t, "brought-back session id", eValue, "topic-old")
	})

	t.Run("unknown uids keep separate tables", func(t *testing.T) {
		stubAccountDB(t, map[uint32]string{})
		tb := newTestBroker(t, func(d *Deps) {
			d.AllowCaller = allowEveryCaller
			d.ReadPeerCred = credSequence(t, 6001, 6002)
		})
		tb.b.mu.Lock()
		tb.b.sessions.endedPerUIDLimit = 2
		tb.b.mu.Unlock()
		client2 := tb.newClient(t)

		// Closing through the stream handler ends each session entry.
		endEntry := func(client localpb.LocalClient, name, stable string, pid uint32, start int64, sid string) (uint32, sessionKey) {
			t.Helper()
			a, _ := registerSessionAgent(t, tb, client, name, stable, testSessionReport(pid, start, sid))
			key, _ := lockedSessionKey(t, tb, a.id)
			tb.b.mu.Lock()
			uid := tb.b.agents[a.id].caller.UID
			tb.b.mu.Unlock()
			a.close()
			return uid, key
		}

		uid1First, key1First := endEntry(tb.client, "u1-first", "uid1-first", 10, 100, "U1-S1")
		if uid1First != 6001 {
			t.Fatalf("first connection uid = %d, want 6001", uid1First)
		}
		uid1Second, key1Second := endEntry(tb.client, "u1-second", "uid1-second", 11, 110, "U1-S2")
		if uid1Second != 6001 {
			t.Fatalf("second registration uid = %d, want 6001", uid1Second)
		}
		uid2First, key2First := endEntry(client2, "u2-first", "uid2-first", 20, 200, "U2-S1")
		if uid2First != 6002 {
			t.Fatalf("second connection uid = %d, want 6002", uid2First)
		}
		uid2Second, key2Second := endEntry(client2, "u2-second", "uid2-second", 21, 210, "U2-S2")
		if uid2Second != 6002 {
			t.Fatalf("fourth registration uid = %d, want 6002", uid2Second)
		}

		// A third ended entry of uid 6001 evicts its own first entry only.
		_, key1Third := endEntry(tb.client, "u1-third", "uid1-third", 12, 120, "U1-S3")

		tb.b.mu.Lock()
		defer tb.b.mu.Unlock()
		_, firstPresent := tb.b.sessions.byKey[sessionTableKey{uid: 6001, key: key1First}]
		_, secondPresent := tb.b.sessions.byKey[sessionTableKey{uid: 6001, key: key1Second}]
		_, thirdPresent := tb.b.sessions.byKey[sessionTableKey{uid: 6001, key: key1Third}]
		_, u2FirstPresent := tb.b.sessions.byKey[sessionTableKey{uid: 6002, key: key2First}]
		_, u2SecondPresent := tb.b.sessions.byKey[sessionTableKey{uid: 6002, key: key2Second}]
		if firstPresent || !secondPresent || !thirdPresent {
			t.Fatalf("uid 6001 entries = first %v second %v third %v, want the first evicted", firstPresent, secondPresent, thirdPresent)
		}
		if !u2FirstPresent || !u2SecondPresent {
			t.Fatalf("uid 6002 entries = first %v second %v, want both kept", u2FirstPresent, u2SecondPresent)
		}
		if got := tb.b.sessions.endedByUID[6001]; got != 2 {
			t.Fatalf("endedByUID[6001] = %d, want 2", got)
		}
		if got := tb.b.sessions.endedByUID[6002]; got != 2 {
			t.Fatalf("endedByUID[6002] = %d, want 2", got)
		}
	})
}

// TestSessionRegistrationResumesEndedSessionReq036 checks the Broker side of
// REQ-topics-036: a new process with an ended session's id takes its most
// recently updated entry, with public flags and descriptions, even when
// another entry of that session ended later.
func TestSessionRegistrationResumesEndedSessionReq036(t *testing.T) {
	t.Run("public flags and descriptions", func(t *testing.T) {
		tb := newTestBroker(t)
		makePublicBroker(t, tb)
		a, _ := registerSessionAgent(t, tb, nil, "session-a", "req036-a", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		sessionJoinPublicTopic(t, tb, nil, a, "t2", "nightly builds")
		sessionLeaveTopic(t, tb, nil, a, "repo")
		a.close()
		tb.dir.ResetCalls()

		b, value := registerSessionAgent(t, tb, nil, "session-b", "req036-b", testSessionReport(20, 200, "S1"))
		assertValueTopics(t, "resumed session", value, "t1", "t2")
		topics := sessionValueTopics(value)
		if t2 := topics["t2"]; t2 == nil || !t2.GetIsPublic() || t2.GetDescription() != "nightly builds" {
			t.Fatalf("resumed t2 = %+v, want public with nightly builds", t2)
		}
		if t1 := topics["t1"]; t1 == nil || t1.GetIsPublic() {
			t.Fatalf("resumed t1 = %+v, want non-public", t1)
		}
		assertMembershipSet(t, tb, b.id, "t1", "t2")
		tb.b.mu.Lock()
		desc := tb.b.agents[b.id].public["t2"]
		tb.b.mu.Unlock()
		if desc != "nightly builds" {
			t.Fatalf("PublicTopics[t2] = %q, want nightly builds", desc)
		}
		declares := directoryCallsOf(tb.dir, "declare")
		if len(declares) != 1 || declares[0].Name != "t2" || declares[0].Description != "nightly builds" {
			t.Fatalf("declare calls = %+v, want one for t2 with nightly builds", declares)
		}
	})

	t.Run("most recently updated although another ended last", func(t *testing.T) {
		tb := newTestBroker(t)
		p1, _ := registerSessionAgent(t, tb, nil, "p1", "req036-p1", testSessionReport(10, 100, "S1"))
		sessionJoinTopic(t, tb, nil, p1, "t1")
		p2, p2Value := registerSessionAgent(t, tb, nil, "p2", "req036-p2", testSessionReport(20, 200, "S1"))
		assertValueTopics(t, "p2 initial", p2Value, "t1")
		tb.clock.Advance(time.Second)
		sessionJoinTopic(t, tb, nil, p2, "t3")
		p2.close()
		p1.close()

		_, p3Value := registerSessionAgent(t, tb, nil, "p3", "req036-p3", testSessionReport(30, 300, "S1"))
		assertValueTopics(t, "p3", p3Value, "t1", "t3")
	})
}

// TestSessionRegistrationContinuedFromReq037And040 checks REQ-topics-037 and
// the default-topic outcome of an unknown continued_from in REQ-topics-040.
func TestSessionRegistrationContinuedFromReq037And040(t *testing.T) {
	tb := newTestBroker(t)
	a, _ := registerSessionAgent(t, tb, nil, "session-a", "req037-a", testSessionReport(10, 100, "S1"))
	sessionJoinTopic(t, tb, nil, a, "t1")

	_, bValue := registerSessionAgent(t, tb, nil, "background", "req037-b", &localpb.SessionReport{
		Pid: 20, StartedAtMs: 200, SessionId: "S2", ContinuedFrom: "S1", DefaultTopics: []string{"default-topic"},
	})
	assertValueTopics(t, "background session", bValue, "t1")

	_, cValue := registerSessionAgent(t, tb, nil, "unknown", "req037-c", &localpb.SessionReport{
		Pid: 30, StartedAtMs: 300, SessionId: "S3", ContinuedFrom: "missing", DefaultTopics: []string{"default-topic"},
	})
	assertValueTopics(t, "unknown continued_from", cValue, "default-topic")
}

// TestSessionRegistrationClearAndResumeReq039 checks REQ-topics-039: an
// in-process session id change keeps the topics of the key it left, or takes
// the ended session it resumes, and a later clear keeps the key it left last
// even when that key's topics changed earlier.
func TestSessionRegistrationClearAndResumeReq039(t *testing.T) {
	t.Run("fresh session id keeps topics", func(t *testing.T) {
		tb := newTestBroker(t)
		a, _ := registerSessionAgent(t, tb, nil, "session-a", "req039-fresh", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, tb, nil, a, "t1")
		sessionLeaveTopic(t, tb, nil, a, "repo")

		a.sendSessionReport(testSessionReport(10, 100, "S2"))
		value := a.nextSessionValue(eventTimeout)
		if got := value.GetSessionId(); got != "S2" {
			t.Fatalf("session value session id = %q, want S2", got)
		}
		assertValueTopics(t, "fresh session id", value, "t1")
	})

	t.Run("resume another ended session", func(t *testing.T) {
		tb := newTestBroker(t)
		x, _ := registerSessionAgent(t, tb, nil, "x", "req039-x", testSessionReport(5, 500, "SX"))
		sessionJoinTopic(t, tb, nil, x, "t2")
		x.close()
		a, _ := registerSessionAgent(t, tb, nil, "a", "req039-a", testSessionReport(10, 100, "SA"))
		sessionJoinTopic(t, tb, nil, a, "t1")

		a.sendSessionReport(testSessionReport(10, 100, "SX"))
		value := a.nextSessionValue(eventTimeout)
		if got := value.GetSessionId(); got != "SX" {
			t.Fatalf("session value session id = %q, want SX", got)
		}
		assertValueTopics(t, "resumed session", value, "t2")
	})

	t.Run("last key left decides a later clear", func(t *testing.T) {
		tb := newTestBroker(t)
		x, _ := registerSessionAgent(t, tb, nil, "x", "req039-last-x", testSessionReport(5, 500, "SX"))
		sessionJoinTopic(t, tb, nil, x, "t2")
		x.close()
		tb.clock.Advance(time.Second)

		a, _ := registerSessionAgent(t, tb, nil, "a", "req039-last-a", testSessionReport(10, 100, "SA"))
		sessionJoinTopic(t, tb, nil, a, "t1")
		a.sendSessionReport(testSessionReport(10, 100, "SX"))
		value := a.nextSessionValue(eventTimeout)
		assertValueTopics(t, "resumed X", value, "t2")

		a.sendSessionReport(testSessionReport(10, 100, "Sfresh"))
		fresh := a.nextSessionValue(eventTimeout)
		if got := fresh.GetSessionId(); got != "Sfresh" {
			t.Fatalf("fresh session value session id = %q, want Sfresh", got)
		}
		assertValueTopics(t, "fresh after resume", fresh, "t2")
	})
}

// TestSessionRegistrationReusedPIDReq041 checks REQ-topics-041: a reused pid
// with another start time is another process, and with the same session id it
// still resumes that session's entry.
func TestSessionRegistrationReusedPIDReq041(t *testing.T) {
	t.Run("fresh session id starts in default topics", func(t *testing.T) {
		tb := newTestBroker(t)
		old, _ := registerSessionAgent(t, tb, nil, "old", "req041-old", testSessionReport(10, 100, "S1"))
		sessionJoinTopic(t, tb, nil, old, "t1")
		old.close()

		_, value := registerSessionAgent(t, tb, nil, "new", "req041-new", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 200, SessionId: "S2", DefaultTopics: []string{"repo"},
		})
		assertValueTopics(t, "reused pid fresh session", value, "repo")
	})

	t.Run("same session id resumes the entry", func(t *testing.T) {
		tb := newTestBroker(t)
		old, _ := registerSessionAgent(t, tb, nil, "old", "req041-same-old", testSessionReport(10, 100, "S1"))
		sessionJoinTopic(t, tb, nil, old, "t1")
		old.close()

		_, value := registerSessionAgent(t, tb, nil, "new", "req041-same-new", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 200, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		assertValueTopics(t, "reused pid same session id", value, "t1")
	})
}

// TestSessionTwoAgentsSameSessionReq147 checks the Broker side of
// REQ-agent-messaging-147: two processes sharing a session id are two agents
// that start in the same topics and whose later changes stay apart.
func TestSessionTwoAgentsSameSessionReq147(t *testing.T) {
	tb := newTestBroker(t)
	p1, _ := registerSessionAgent(t, tb, nil, "p1", "req147-p1", testSessionReport(10, 100, "S1"))
	sessionJoinTopic(t, tb, nil, p1, "t1")
	p2, p2Value := registerSessionAgent(t, tb, nil, "p2", "req147-p2", testSessionReport(20, 200, "S1"))
	assertValueTopics(t, "p2 initial", p2Value, "t1")
	if p1.id == p2.id {
		t.Fatal("two processes of one session share an agent id")
	}
	assertMembershipSet(t, tb, p1.id, "t1")
	assertMembershipSet(t, tb, p2.id, "t1")

	sessionJoinTopic(t, tb, nil, p2, "t2")
	p1.expectNoSessionValue(100 * time.Millisecond)
	assertMembershipSet(t, tb, p1.id, "t1")
	assertMembershipSet(t, tb, p2.id, "t1", "t2")

	sessionLeaveTopic(t, tb, nil, p1, "t1")
	sessionJoinTopic(t, tb, nil, p1, "t3")
	p2.expectNoSessionValue(100 * time.Millisecond)
	assertMembershipSet(t, tb, p1.id, "t3")
	assertMembershipSet(t, tb, p2.id, "t1", "t2")
}

// TestSessionRestartCasesReq022And027 checks the restart cases of
// REQ-topics-022 and REQ-topics-027: a memory first restores the value, a
// changed session id during the downtime copies the key the process left, and
// a memory-less registration first makes a later memory ignored.
func TestSessionRestartCasesReq022And027(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	firstBrokerWithMemory := func(t *testing.T, clock *fakeClock, stable string) *localpb.SessionValue {
		t.Helper()
		first := newSessionBrokerWithClock(t, clock)
		a, _ := registerSessionAgent(t, first, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		sessionJoinTopic(t, first, nil, a, "t1")
		memory := sessionLeaveTopic(t, first, nil, a, "repo")
		a.close()
		first.b.Stop()
		return memory
	}

	t.Run("memory first", func(t *testing.T) {
		clock := newFakeClock(base)
		memory := firstBrokerWithMemory(t, clock, "restart-022")
		restarted := newSessionBrokerWithClock(t, clock)
		_, value := registerSessionAgent(t, restarted, nil, "worker", "restart-022", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"}, Memory: memory,
		})
		assertValueTopics(t, "restarted worker", value, "t1")
	})

	t.Run("changed session id during downtime", func(t *testing.T) {
		clock := newFakeClock(base)
		memory := firstBrokerWithMemory(t, clock, "restart-022-id")
		restarted := newSessionBrokerWithClock(t, clock)
		_, value := registerSessionAgent(t, restarted, nil, "worker", "restart-022-id", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S2", DefaultTopics: []string{"repo"}, Memory: memory,
		})
		assertValueTopics(t, "changed session id", value, "t1")
	})

	t.Run("memory-less first, later memory ignored", func(t *testing.T) {
		clock := newFakeClock(base)
		memory := firstBrokerWithMemory(t, clock, "restart-027")
		restarted := newSessionBrokerWithClock(t, clock)
		const stable = "restart-027"
		first, firstValue := registerSessionAgent(t, restarted, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"},
		})
		assertValueTopics(t, "memory-less first", firstValue, "repo")

		second, secondValue := attachSessionRegistration(t, restarted, nil, "worker", stable, &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S1", DefaultTopics: []string{"repo"}, Memory: memory,
		})
		assertValueTopics(t, "later memory ignored", secondValue, "repo")
		first.expectNoSessionValue(150 * time.Millisecond)
		assertMembershipSet(t, restarted, first.id, "repo")
		_ = second
	})
}

// TestSessionUIDSeparationReq148 checks REQ-agent-messaging-148: two uids
// without an account keep separate session tables, so one never copies or
// changes the other's entry.
func TestSessionUIDSeparationReq148(t *testing.T) {
	stubAccountDB(t, map[uint32]string{})
	tb := newTestBroker(t, func(d *Deps) {
		d.AllowCaller = allowEveryCaller
		d.ReadPeerCred = credSequence(t, 6001, 6002)
	})
	const shared = "S-shared"

	firstAccount, _ := registerSessionAgent(t, tb, tb.client, "alice", "req148-a1", &localpb.SessionReport{
		Pid: 10, StartedAtMs: 100, SessionId: shared, DefaultTopics: []string{"repo"},
	})
	sessionJoinTopic(t, tb, tb.client, firstAccount, "t1")
	sessionLeaveTopic(t, tb, tb.client, firstAccount, "repo")
	client2 := tb.newClient(t)
	secondAccount, secondValue := registerSessionAgent(t, tb, client2, "bob", "req148-b2", &localpb.SessionReport{
		Pid: 20, StartedAtMs: 200, SessionId: shared, DefaultTopics: []string{"repo"},
	})
	assertValueTopics(t, "second account", secondValue, "repo")
	assertMembershipSet(t, tb, secondAccount.id, "repo")

	tb.b.mu.Lock()
	uidFirst := tb.b.agents[firstAccount.id].caller.UID
	uidSecond := tb.b.agents[secondAccount.id].caller.UID
	tb.b.mu.Unlock()
	if uidFirst != 6001 || uidSecond != 6002 {
		t.Fatalf("account uids = %d and %d, want 6001 and 6002", uidFirst, uidSecond)
	}

	sessionJoinTopic(t, tb, client2, secondAccount, "t2")
	assertMembershipSet(t, tb, firstAccount.id, "t1")
	assertMembershipSet(t, tb, secondAccount.id, "repo", "t2")

	firstAccount.close()
	secondAccount.close()
	_, resumedFirst := registerSessionAgent(t, tb, tb.client, "alice-resumed", "req148-r1", &localpb.SessionReport{
		Pid: 30, StartedAtMs: 300, SessionId: shared, DefaultTopics: []string{"repo"},
	})
	assertValueTopics(t, "first account resumed", resumedFirst, "t1")
	_, resumedSecond := registerSessionAgent(t, tb, client2, "bob-resumed", "req148-r2", &localpb.SessionReport{
		Pid: 40, StartedAtMs: 400, SessionId: shared, DefaultTopics: []string{"repo"},
	})
	assertValueTopics(t, "second account resumed", resumedSecond, "repo", "t2")
}

// TestSessionDefaultTopicsAutoJoin checks REQ-sdk-009's empty default topics
// and the topics.auto_join switch for defaults reported by a session.
func TestSessionDefaultTopicsAutoJoin(t *testing.T) {
	t.Run("empty default topics auto-join on", func(t *testing.T) {
		tb := newTestBroker(t)
		a, value := registerSessionAgent(t, tb, nil, "worker", "sdk009-empty", testSessionReport(10, 100, "S"))
		assertValueTopics(t, "empty defaults", value)
		if got := tb.topics.TopicsOf(a.id); len(got) != 0 {
			t.Fatalf("membership = %v, want none", got)
		}
	})

	t.Run("topics.auto_join switch", func(t *testing.T) {
		tb := newTestBroker(t)
		tb.cfg.setValue("topics.auto_join", config.Value{Kind: config.KindBool, Bool: false})
		_, offValue := registerSessionAgent(t, tb, nil, "off", "sdk009-off", &localpb.SessionReport{
			Pid: 10, StartedAtMs: 100, SessionId: "S-off", DefaultTopics: []string{"repo"},
		})
		assertValueTopics(t, "auto-join off", offValue)

		tb.cfg.setValue("topics.auto_join", config.Value{Kind: config.KindBool, Bool: true})
		_, onValue := registerSessionAgent(t, tb, nil, "on", "sdk009-on", &localpb.SessionReport{
			Pid: 20, StartedAtMs: 200, SessionId: "S-on", DefaultTopics: []string{"repo"},
		})
		assertValueTopics(t, "auto-join on", onValue, "repo")
	})
}
