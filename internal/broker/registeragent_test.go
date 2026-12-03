package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/socktest"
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
