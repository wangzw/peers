package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// eventTimeout is the package-wide fallback for a wait on an event the test
// cannot force.
const eventTimeout = 30 * time.Second

func waitConnDone(t *testing.T, conn *peerstest.AgentConn, what string) {
	t.Helper()
	select {
	case <-conn.Done():
	case <-time.After(eventTimeout):
		t.Fatalf("%s: the RegisterAgent stream stayed open (%s)", what, eventTimeout)
	}
}

// noticeWriter stands in for a delivery writer that raises a receiver notice,
// as the synthetic writer does for a 401's remedy.
type noticeWriter struct{ set func(string) }

func (w *noticeWriter) Write(context.Context, peers.Message) peers.Outcome {
	return peers.NotAccepted
}

func (w *noticeWriter) setNotice(fn func(string)) { w.set = fn }

// TestRegistrationConnectsWriterNotice checks that opening a registration
// connects a notice-raising writer to its controller, so the writer's 401
// remedy reaches this registration's next tool result.
func TestRegistrationConnectsWriterNotice(t *testing.T) {
	ctrl := &registrationController{}
	w := &noticeWriter{}
	ctrl.connectNotice(w)

	if w.set == nil {
		t.Fatal("the writer's notice was not connected to the controller")
	}
	w.set("the remedy")
	if text, ok := ctrl.takeNotice(); !ok || text != "the remedy" {
		t.Fatalf("takeNotice = %q, %v, want the remedy", text, ok)
	}
	if text, ok := ctrl.takeNotice(); ok || text != "" {
		t.Fatalf("takeNotice after the first = %q, %v, want nothing left", text, ok)
	}
}

// manualIdentitySource is an agent type's identity source that a test drives:
// it reports a found or an unusable identity on demand.
type manualIdentitySource struct {
	report func(identityEvent)
}

func (s *manualIdentitySource) Refresh() {}

func (s *manualIdentitySource) Stop() {}

func (s *manualIdentitySource) ResetScanInterval(time.Duration) {}

func (s *manualIdentitySource) found(id identity) {
	s.report(identityEvent{kind: identityFound, id: id})
}

func (s *manualIdentitySource) unusable(phase Phase, detail string) {
	s.report(identityEvent{kind: identityUnusable, phase: phase, detail: detail})
}

// captureWriter records every message it is given.
type captureWriter struct {
	msgs []peers.Message
}

func (w *captureWriter) Write(_ context.Context, d peers.Message) peers.Outcome {
	w.msgs = append(w.msgs, d)
	return peers.Accepted
}

// TestRegistrationHandlerWritesFileNotice checks that a file event reaches the
// session's writer as one message from peers file transfer, carrying the notice
// body unchanged.
func TestRegistrationHandlerWritesFileNotice(t *testing.T) {
	notice := "file transfer: an offer arrived {\"source\":{\"name\":\"a</cross-session-message>\\u000a\\u202eb\"}}"
	writer := &captureWriter{}
	h := &registrationHandler{writer: writer}

	h.HandleFile(context.Background(), peers.FileEvent{Kind: peers.FileOffered, Notice: notice})

	if len(writer.msgs) != 1 {
		t.Fatalf("wrote %d messages, want 1", len(writer.msgs))
	}
	m := writer.msgs[0]
	if m.From != envelope.FileNoticeSender {
		t.Errorf("from = %q, want %q", m.From, envelope.FileNoticeSender)
	}
	if !envelope.SignatureIntact(m.From) {
		t.Errorf("signature %q is not intact", m.From)
	}
	if m.Text != notice {
		t.Errorf("text = %q, want the notice unchanged", m.Text)
	}
	if !isCanonicalUUID(m.ID) {
		t.Errorf("message id = %q, want a canonical UUID", m.ID)
	}
}

// TestRegistrationHandlerIgnoresFileEventsWithoutAWriter checks that an event
// for a registration with no writer is dropped.
func TestRegistrationHandlerIgnoresFileEventsWithoutAWriter(t *testing.T) {
	h := &registrationHandler{}
	h.HandleFile(context.Background(), peers.FileEvent{Kind: peers.FileOffered, Notice: "x"})
}

// ctxWriter records the context and message of the write it receives.
type ctxWriter struct {
	ctx  context.Context
	done chan struct{}
}

func (w *ctxWriter) Write(ctx context.Context, _ peers.Message) peers.Outcome {
	w.ctx = ctx
	close(w.done)
	return peers.Accepted
}

// TestRegistrationHandlerHandleFileUsesTheSessionContext checks that a notice
// write runs under the registration's session context, so stopping the session
// cancels a write in flight, and not the context the SDK passes.
func TestRegistrationHandlerHandleFileUsesTheSessionContext(t *testing.T) {
	session, cancel := context.WithCancel(context.Background())
	cancel()
	writer := &ctxWriter{done: make(chan struct{})}
	h := &registrationHandler{writer: writer, ctx: session}

	h.HandleFile(context.Background(), peers.FileEvent{Kind: peers.FileOffered, Notice: "x"})

	select {
	case <-writer.done:
	case <-time.After(time.Second):
		t.Fatal("the writer was not called")
	}
	if writer.ctx != session {
		t.Error("the notice was not written with the session context")
	}
	if writer.ctx.Err() != context.Canceled {
		t.Errorf("session context error = %v, want canceled", writer.ctx.Err())
	}
}

// noticeTestWriter is a delivery writer whose Write a test provides. It
// records every write on wrote, so a test can wait until a notice is raised.
type noticeTestWriter struct {
	write func(context.Context, peers.Message) peers.Outcome
	wrote chan struct{}
	set   func(string)
}

func (w *noticeTestWriter) Write(ctx context.Context, d peers.Message) peers.Outcome {
	outcome := peers.Accepted
	if w.write != nil {
		outcome = w.write(ctx, d)
	}
	if w.wrote != nil {
		w.wrote <- struct{}{}
	}
	return outcome
}

func (w *noticeTestWriter) setNotice(fn func(string)) { w.set = fn }

// countText returns how many of texts equal want.
func countText(texts []string, want string) int {
	count := 0
	for _, text := range texts {
		if text == want {
			count++
		}
	}
	return count
}

// noticeTestSpec returns the spec of an agent type outside the table that
// registers at start: start hands the test its identity source, and newWriter
// hands it every writer it builds.
func noticeTestSpec(sources chan<- *manualIdentitySource, writers chan<- *noticeTestWriter) agentTypeSpec {
	return agentTypeSpec{
		name:         "notice-test",
		timing:       registerAtStart,
		instructions: func(bool) string { return "notice test instructions" },
		start: func(_ typeEnv, _ *slog.Logger, report func(identityEvent)) identitySource {
			source := &manualIdentitySource{report: report}
			sources <- source
			return source
		},
		newWriter: func(typeEnv, identity, *slog.Logger) deliveryWriter {
			writer := &noticeTestWriter{wrote: make(chan struct{}, 4)}
			writers <- writer
			return writer
		},
	}
}

// TestCloseRegistrationClearsANoticeRaisedDuringClose checks that a delivery
// still running when the registration closes cannot leave its notice for the
// next registration: the notice is cleared after Close returns, once the
// delivery has raised it.
func TestCloseRegistrationClearsANoticeRaisedDuringClose(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	sources := make(chan *manualIdentitySource, 1)
	writers := make(chan *noticeTestWriter, 1)
	spec := noticeTestSpec(sources, writers)
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Settled: true}
		}},
		spec:     spec,
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	ctrl.openRegistration(identity{name: "notice-agent", stableID: "test:notice"})
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "notice-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	writer := <-writers
	started := make(chan struct{})
	release := make(chan struct{})
	writer.write = func(context.Context, peers.Message) peers.Outcome {
		close(started)
		<-release
		writer.set("the remedy")
		return peers.Accepted
	}
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 1, MessageId: "11111111-1111-4111-8111-111111111111",
		Sender: "bob@hostB", Text: "hi", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	<-started

	closed := make(chan struct{})
	go func() {
		ctrl.closeRegistration()
		close(closed)
	}()
	// Once closeRegistration has taken the registration the old code has
	// already cleared the notice, and the writer raises it only after that.
	deadline := time.Now().Add(eventTimeout)
	for {
		ctrl.mu.Lock()
		reg := ctrl.reg
		ctrl.mu.Unlock()
		if reg == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("closeRegistration did not take the registration")
		}
		runtime.Gosched()
	}
	close(release)
	<-closed

	if text, ok := ctrl.takeNotice(); ok {
		t.Fatalf("the closed registration's notice survived Close: %q", text)
	}
}

// connRecvUntil returns the first frame from conn that matches want.
func connRecvUntil(t *testing.T, conn *peerstest.AgentConn, what string, want func(*localpb.AgentUp) bool) *localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	for {
		ev, err := conn.Recv(ctx)
		if err != nil {
			t.Fatalf("%s: Recv: %v", what, err)
		}
		if want(ev) {
			return ev
		}
	}
}

// recvUntilFrames returns every frame conn sent up to and including the first
// one that matches want, so a caller checking all frames does not lose the ones
// it did not expect.
func recvUntilFrames(t *testing.T, conn *peerstest.AgentConn, what string, want func(*localpb.AgentUp) bool) []*localpb.AgentUp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	var frames []*localpb.AgentUp
	for {
		up, err := conn.Recv(ctx)
		if err != nil {
			t.Fatalf("%s: Recv: %v", what, err)
		}
		frames = append(frames, up)
		if want(up) {
			return frames
		}
	}
}

// bufferedFrames returns every frame conn received that no Recv has taken yet.
func bufferedFrames(conn *peerstest.AgentConn) []*localpb.AgentUp {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var frames []*localpb.AgentUp
	for {
		up, err := conn.Recv(ctx)
		if err != nil {
			return frames
		}
		frames = append(frames, up)
	}
}

func registrationOf(up *localpb.AgentUp) *localpb.Registration { return up.GetRegistration() }

func waitJoinWithAgent(t *testing.T, srv *peerstest.Server, name, agentID string) *localpb.JoinTopicRequest {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		for _, req := range topicsJoinRequests(srv) {
			if req.GetName() == name && req.GetAgentId() == agentID {
				return req
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no JoinTopic for %q as %q", name, agentID)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func joinNamesAfter(srv *peerstest.Server, skip int) []string {
	reqs := topicsJoinRequests(srv)
	if skip > len(reqs) {
		skip = len(reqs)
	}
	var out []string
	for _, req := range reqs[skip:] {
		out = append(out, req.GetName())
	}
	return out
}

func sessionValueMsg(sessionID, name string, topics ...*localpb.SessionTopic) *localpb.SessionValue {
	return &localpb.SessionValue{
		SessionId:   sessionID,
		Name:        name,
		Topics:      topics,
		UpdatedAtMs: time.Now().UnixMilli(),
	}
}

func sessionTopicMsg(name string, public bool, description string) *localpb.SessionTopic {
	return &localpb.SessionTopic{Name: name, IsPublic: public, Description: description}
}

func waitSessionReports(t *testing.T, conn *peerstest.AgentConn, n int) []*localpb.SessionReport {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		reports := conn.SessionReports()
		if len(reports) >= n {
			return reports
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d session reports, want %d", len(reports), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// sendSessionValueAndWait sends value and waits until the SDK has applied it by
// forcing session reports through a session-id probe and back to sessionID, and
// checking that one of those reports carries value as its memory.
func sendSessionValueAndWait(t *testing.T, conn *peerstest.AgentConn, f *fakesession.Fake, sessionID string, value *localpb.SessionValue) {
	t.Helper()
	before := len(conn.SessionReports())
	if err := conn.SendSessionValue(value); err != nil {
		t.Fatalf("SendSessionValue: %v", err)
	}
	f.SetSessionID(sessionID + "-probe")
	reports := waitSessionReports(t, conn, before+1)
	f.SetSessionID(sessionID)
	reports = waitSessionReports(t, conn, len(reports)+1)
	deadline := time.Now().Add(eventTimeout)
	for {
		for _, report := range reports[min(before, len(reports)):] {
			if proto.Equal(report.GetMemory(), value) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no session report after value %v carries its memory within %s; reports: %v", value, eventTimeout, reports)
		}
		// A report may have been sent before the SDK read the value; probe again.
		f.SetSessionID(sessionID + "-probe")
		reports = waitSessionReports(t, conn, len(reports)+1)
		f.SetSessionID(sessionID)
		reports = waitSessionReports(t, conn, len(reports)+1)
	}
}

// checkSessionReport checks the process and session fields of a session report
// against the simulated session's record.
func checkSessionReport(t *testing.T, report *localpb.SessionReport, f *fakesession.Fake, sessionID string, wantContinuedFrom string) {
	t.Helper()
	if report == nil {
		t.Fatal("the registration carries no session report")
	}
	if got, want := report.GetPid(), uint32(f.PID()); got != want {
		t.Errorf("session report pid = %d, want %d", got, want)
	}
	if got, want := report.GetStartedAtMs(), f.StartedAt().UnixMilli(); got != want {
		t.Errorf("session report started_at_ms = %d, want %d", got, want)
	}
	if got := report.GetSessionId(); got != sessionID {
		t.Errorf("session report session_id = %q, want %q", got, sessionID)
	}
	if got := report.GetContinuedFrom(); got != wantContinuedFrom {
		t.Errorf("session report continued_from = %q, want %q", got, wantContinuedFrom)
	}
}

func defaultSessionID(f *fakesession.Fake) string {
	return fmt.Sprintf("session-%d", f.PID())
}

func checkSessionTopic(t *testing.T, topic *localpb.SessionTopic, name string, public bool, description string) {
	t.Helper()
	if topic.GetName() != name || topic.GetIsPublic() != public || topic.GetDescription() != description {
		t.Errorf("session topic = {name %q public %v description %q}, want {%q %v %q}",
			topic.GetName(), topic.GetIsPublic(), topic.GetDescription(), name, public, description)
	}
}

func checkSessionMemory(t *testing.T, memory *localpb.SessionValue, sessionID string, want ...*localpb.SessionTopic) {
	t.Helper()
	if memory == nil {
		t.Fatal("the session report carries no memory")
	}
	if got := memory.GetSessionId(); got != sessionID {
		t.Errorf("memory session id = %q, want %q", got, sessionID)
	}
	if len(memory.GetTopics()) != len(want) {
		t.Fatalf("memory topics = %v, want %v", memory.GetTopics(), want)
	}
	for i, topic := range want {
		checkSessionTopic(t, memory.GetTopics()[i], topic.GetName(), topic.GetIsPublic(), topic.GetDescription())
	}
}

// TestRegistrationStatement checks the first frame: the normalized name, the
// cleaned socket path as both the stable identifier string and the inbox socket
// path, and the mapped status.
func TestRegistrationStatement(t *testing.T) {
	tests := []struct {
		name   string
		status string
		want   localpb.AgentStatus
	}{
		{"API Worker", "idle", localpb.AgentStatus_AGENT_STATUS_IDLE},
		{"API Worker", "busy", localpb.AgentStatus_AGENT_STATUS_BUSY},
		{"API Worker", "compacting", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
	}
	for _, tt := range tests {
		t.Run(tt.status, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			f := fakesession.New(t, fakesession.Options{Name: tt.name, Status: tt.status})
			env := map[string]string{
				"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
				"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
			}
			opts := runTestOptions(t, env)
			opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

			srv := peerstest.Start(t, sock, peerstest.Handlers{})
			startRunClient(t, opts)
			conn := runNextAgent(t, srv)

			reg := registrationOf(conn.First)
			if reg.GetName() != "api-worker" {
				t.Errorf("name = %q, want api-worker", reg.GetName())
			}
			if got, want := reg.GetStableId(), filepath.Clean(f.SocketPath()); got != want {
				t.Errorf("stable_id = %q, want the cleaned socket path %q", got, want)
			}
			if got, want := reg.GetInboxSocketPath(), filepath.Clean(f.SocketPath()); got != want {
				t.Errorf("inbox_socket_path = %q, want %q", got, want)
			}
			if got := reg.GetStatus(); got != tt.want {
				t.Errorf("status = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestRegistrationWorkedExample follows the design's worked example: status
// report, delivery written into the fake session, name report on rename, and
// the stream closed when the record is deleted.
func TestRegistrationWorkedExample(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
	})
	h := startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	f.SetStatus("busy")
	connRecvUntil(t, conn, "status report", func(up *localpb.AgentUp) bool {
		return up.GetStatusReport().GetStatus() == localpb.AgentStatus_AGENT_STATUS_BUSY
	})

	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId:  1,
		MessageId:   "11111111-1111-1111-1111-111111111111",
		Sender:      "bob@hostB",
		Text:        "ping",
		TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	frame, ok := f.WaitFrame(eventTimeout)
	if !ok {
		t.Fatal("the message frame never reached the fake session")
	}
	if !strings.Contains(frame.Content, "ping") {
		t.Errorf("frame content = %q, want the message body", frame.Content)
	}
	report := connRecvUntil(t, conn, "delivery report", func(up *localpb.AgentUp) bool {
		return up.GetDeliveryReport().GetDeliveryId() == 1
	}).GetDeliveryReport()
	if report.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED {
		t.Errorf("delivery outcome = %v, want ACCEPTED", report.GetOutcome())
	}

	f.Rename("api-v2")
	nameReport := connRecvUntil(t, conn, "name report", func(up *localpb.AgentUp) bool {
		return up.GetNameReport() != nil
	}).GetNameReport()
	if nameReport.GetName() != "api-v2" {
		t.Errorf("name report = %q, want api-v2", nameReport.GetName())
	}

	f.RemoveRecord()
	waitConnDone(t, conn, "record deletion")
	res := callTool(t, h.cs, "list_agents", nil)
	if !res.IsError || !strings.Contains(textContent(t, res), textSessionEnded) {
		t.Fatalf("list_agents after the session ended = %q, want %q", textContent(t, res), textSessionEnded)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := srv.NextAgent(ctx); err == nil {
		t.Fatal("a new RegisterAgent stream opened after the session ended")
	}
}

// TestRegistrationTokenAndAuthLine checks that a delivery carries exactly the
// child token on the auth line, that no frame or Broker request carries it, and
// that without the variable no auth line is written.
func TestRegistrationTokenAndAuthLine(t *testing.T) {
	const token = "tok-5f1c2a7e-delivery"

	t.Run("with the token", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
			"CLAUDE_CODE_MESSAGING_TOKEN":  token,
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		logs := &recordHandler{}
		opts.Logger = slog.New(logs)

		srv := peerstest.Start(t, sock, peerstest.Handlers{})
		startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "api-worker@hostA", false); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		if err := conn.Deliver(&localpb.Delivery{
			DeliveryId: 1, MessageId: "11111111-1111-1111-1111-111111111111",
			Sender: "bob@hostB", Text: "ping", TimeLimitMs: 5000,
		}); err != nil {
			t.Fatalf("Deliver: %v", err)
		}
		frame, ok := f.WaitFrame(eventTimeout)
		if !ok {
			t.Fatal("no frame reached the fake session")
		}
		if !frame.Auth {
			t.Fatal("the frame carried no auth line")
		}
		var auth struct {
			Type  string `json:"type"`
			Token string `json:"token"`
		}
		if err := json.Unmarshal(frame.AuthRaw, &auth); err != nil {
			t.Fatalf("auth line %q is not JSON: %v", frame.AuthRaw, err)
		}
		if auth.Type != "auth" || auth.Token != token {
			t.Fatalf("auth line = %+v, want type auth with the token", auth)
		}
		frames := append([]*localpb.AgentUp{conn.First}, recvUntilFrames(t, conn, "delivery report", func(up *localpb.AgentUp) bool {
			return up.GetDeliveryReport().GetDeliveryId() == 1
		})...)
		frames = append(frames, bufferedFrames(conn)...)
		assertNoToken(t, token, frames, srv, logs)
	})

	t.Run("without the token", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

		srv := peerstest.Start(t, sock, peerstest.Handlers{})
		startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "api-worker@hostA", false); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		if err := conn.Deliver(&localpb.Delivery{
			DeliveryId: 1, MessageId: "11111111-1111-1111-1111-111111111111",
			Sender: "bob@hostB", Text: "ping", TimeLimitMs: 5000,
		}); err != nil {
			t.Fatalf("Deliver: %v", err)
		}
		frame, ok := f.WaitFrame(eventTimeout)
		if !ok {
			t.Fatal("no frame reached the fake session")
		}
		if frame.Auth {
			t.Fatalf("the frame carried an auth line %q without a token", frame.AuthRaw)
		}
	})
}

// assertNoToken checks that every frame the adapter sent, every unary request
// the fake Broker recorded and every log record are free of token.
func assertNoToken(t *testing.T, token string, frames []*localpb.AgentUp, srv *peerstest.Server, logs *recordHandler) {
	t.Helper()
	for _, up := range frames {
		if up == nil {
			continue
		}
		raw, err := proto.Marshal(up)
		if err != nil {
			t.Fatalf("marshal a RegisterAgent frame: %v", err)
		}
		if strings.Contains(string(raw), token) {
			t.Fatal("the token appears in a RegisterAgent frame")
		}
	}
	for _, call := range srv.Calls() {
		raw, err := proto.Marshal(call.Request)
		if err != nil {
			t.Fatalf("marshal a %s request: %v", call.Method, err)
		}
		if strings.Contains(string(raw), token) {
			t.Fatalf("the token appears in a %s request", call.Method)
		}
	}
	for _, message := range logs.messages() {
		if strings.Contains(message, token) {
			t.Fatalf("the token appears in a log record %q", message)
		}
	}
}

// TestRegistrationTokenNotInherited checks that the default-topic lookup's git
// command does not see the child token.
func TestRegistrationTokenNotInherited(t *testing.T) {
	const token = "tok-9b2d4f-inherit"
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	dir := t.TempDir()
	envOut := filepath.Join(t.TempDir(), "git-env.txt")

	gitDir := t.TempDir()
	script := "#!/bin/sh\nenv > " + envOut + "\nexit 1\n"
	if err := os.WriteFile(filepath.Join(gitDir, "git"), []byte(script), 0o755); err != nil {
		t.Fatalf("writing the fake git: %v", err)
	}

	t.Setenv("PATH", gitDir+":"+os.Getenv("PATH"))
	t.Setenv("CLAUDE_CODE_MESSAGING_SOCKET", f.SocketPath())
	t.Setenv("CLAUDE_CONFIG_DIR", f.ConfigDir())
	t.Setenv("CLAUDE_CODE_MESSAGING_TOKEN", token)

	opts := runTestOptions(t, nil)
	opts.getenv = nil
	opts.defaultTopics = nil
	opts.getwd = func() (string, error) { return dir, nil }
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	deadline := time.Now().Add(eventTimeout)
	for {
		raw, err := os.ReadFile(envOut)
		if err == nil {
			if strings.Contains(string(raw), token) {
				t.Fatalf("the git child saw the token in its environment")
			}
			if strings.Contains(string(raw), "CLAUDE_CODE_MESSAGING_TOKEN") {
				t.Fatalf("the git child saw CLAUDE_CODE_MESSAGING_TOKEN in its environment")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the fake git never ran: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestRegistrationDeliveryToRemovedSocket reports NOT_ACCEPTED when the
// session's socket is gone.
func TestRegistrationDeliveryToRemovedSocket(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	f.RemoveSocket()
	if err := conn.Deliver(&localpb.Delivery{
		DeliveryId: 2, MessageId: "22222222-2222-2222-2222-222222222222",
		Sender: "bob@hostB", Text: "ping", TimeLimitMs: 5000,
	}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	report := connRecvUntil(t, conn, "delivery report", func(up *localpb.AgentUp) bool {
		return up.GetDeliveryReport().GetDeliveryId() == 2
	}).GetDeliveryReport()
	if report.GetOutcome() != localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED {
		t.Errorf("delivery outcome = %v, want NOT_ACCEPTED", report.GetOutcome())
	}
}

// TestRegistrationUnusableNameAndRenameBack checks that an unusable name ends
// the registration, the tool error names the rule, and a later usable name
// registers again with the same statement and rejoins the remembered topics.
func TestRegistrationUnusableNameAndRenameBack(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitJoinWithAgent(t, srv, "team", "agent-1")
	runWaitRegistered(t, h.cs)

	res := callTool(t, h.cs, "join_topic", map[string]any{"name": "x"})
	if res.IsError {
		t.Fatalf("join_topic x failed: %s", textContent(t, res))
	}
	runWaitJoinTopic(t, srv, "x")
	res = callTool(t, h.cs, "leave_topic", map[string]any{"name": "x"})
	if res.IsError {
		t.Fatalf("leave_topic x failed: %s", textContent(t, res))
	}

	f.Rename("a@b")
	waitConnDone(t, conn, "unusable name")
	res = callTool(t, h.cs, "list_agents", nil)
	if !res.IsError {
		t.Fatal("list_agents succeeded with an unusable name")
	}
	text := textContent(t, res)
	if !strings.Contains(text, `this session cannot register because the session name contains "@"`) {
		t.Errorf("list_agents error = %q, want the name rule", text)
	}
	if !strings.Contains(text, "(code: not_registered)") {
		t.Errorf("list_agents error = %q, want code not_registered", text)
	}

	skip := len(topicsJoinRequests(srv))
	f.Rename("API Worker")
	conn2 := runNextAgent(t, srv)
	reg := registrationOf(conn2.First)
	if reg.GetName() != "api-worker" {
		t.Errorf("re-registration name = %q, want api-worker", reg.GetName())
	}
	if got, want := reg.GetStableId(), filepath.Clean(f.SocketPath()); got != want {
		t.Errorf("re-registration stable_id = %q, want %q", got, want)
	}
	if err := conn2.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitJoinTopic(t, srv, "team")
	time.Sleep(150 * time.Millisecond)
	for _, name := range joinNamesAfter(srv, skip) {
		if name == "x" {
			t.Fatal("the left topic x was rejoined")
		}
	}
}

// TestRegistrationSessionParkedAndUnparked checks that a parked session leaves
// the Broker and reports the parked text, and that clearing the mark registers
// it again with the same identity and its remembered topics.
func TestRegistrationSessionParkedAndUnparked(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil

	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitJoinWithAgent(t, srv, "team", "agent-1")
	runWaitRegistered(t, h.cs)

	res := callTool(t, h.cs, "join_topic", map[string]any{"name": "t1"})
	if res.IsError {
		t.Fatalf("join_topic t1 failed: %s", textContent(t, res))
	}
	waitJoinWithAgent(t, srv, "t1", "agent-1")
	first := registrationOf(conn.First)

	skip := len(topicsJoinRequests(srv))
	f.SetParkedJobID("8705e2bf")

	res = callTool(t, h.cs, "list_agents", nil)
	if !res.IsError {
		t.Fatal("list_agents succeeded while the session is parked")
	}
	text := textContent(t, res)
	const parkedText = "Claude Code moved this session's conversation to a background session"
	if !strings.Contains(text, parkedText) {
		t.Errorf("list_agents error = %q, want it to say %q", text, parkedText)
	}
	if !strings.Contains(text, "(code: not_registered)") {
		t.Errorf("list_agents error = %q, want code not_registered", text)
	}
	waitConnDone(t, conn, "parked session")

	f.ClearParkedJobID()
	conn2 := runNextAgent(t, srv)
	reg := registrationOf(conn2.First)
	if reg.GetName() != first.GetName() {
		t.Errorf("re-registration name = %q, want %q", reg.GetName(), first.GetName())
	}
	if reg.GetStableId() != first.GetStableId() {
		t.Errorf("re-registration stable_id = %q, want %q", reg.GetStableId(), first.GetStableId())
	}
	if reg.GetInboxSocketPath() != first.GetInboxSocketPath() {
		t.Errorf("re-registration inbox_socket_path = %q, want %q", reg.GetInboxSocketPath(), first.GetInboxSocketPath())
	}
	if err := conn2.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete after clearing the parked mark: %v", err)
	}
	runWaitJoinTopicAfter(t, srv, "team", skip)
	runWaitJoinTopicAfter(t, srv, "t1", skip)
	runWaitRegistered(t, h.cs)
}

// TestRegistrationParkedAtFirstLookup checks that a session already parked when
// the adapter starts registers nothing and answers with the parked text.
func TestRegistrationParkedAtFirstLookup(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	f.SetParkedJobID("8705e2bf")
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	h := startRunClient(t, opts)

	res := callTool(t, h.cs, "list_agents", nil)
	if !res.IsError {
		t.Fatal("list_agents succeeded while the session is parked")
	}
	text := textContent(t, res)
	if !strings.Contains(text, textSessionParked) {
		t.Errorf("list_agents error = %q, want %q", text, textSessionParked)
	}
	if !strings.Contains(text, "(code: not_registered)") {
		t.Errorf("list_agents error = %q, want code not_registered", text)
	}
	for _, call := range srv.Calls() {
		if call.Method == "RegisterAgent" {
			t.Fatal("the adapter registered an agent while the session was parked")
		}
	}
}

// TestRegistrationRecordNamesAnotherSocket ends the registration when the
// record names a different socket.
func TestRegistrationRecordNamesAnotherSocket(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
	})
	h := startRunClient(t, opts)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	fakesession.New(t, fakesession.Options{
		ConfigDir: f.ConfigDir(), PID: f.PID(), Name: "API Worker",
		NoBind: true, SocketPath: filepath.Join(t.TempDir(), "other.sock"),
	})
	waitConnDone(t, conn, "another socket path")
	res := callTool(t, h.cs, "list_agents", nil)
	if !res.IsError || !strings.Contains(textContent(t, res), textSessionEnded) {
		t.Fatalf("list_agents after the record named another socket = %q, want %q", textContent(t, res), textSessionEnded)
	}
}

// TestRegistrationDefaultTopicQuotaAndPending checks that a quota refusal is
// retried within the completion and that a join cut off without a refusal is
// joined at the next completion.
func TestRegistrationDefaultTopicQuotaAndPending(t *testing.T) {
	t.Run("quota refusal is retried in the same completion", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [team]\n")
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.getwd = func() (string, error) { return dir, nil }
		opts.defaultTopics = nil

		var attempts atomic.Int32
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if attempts.Add(1) <= 2 {
					return nil, peerstest.ErrorStatus(codes.ResourceExhausted, &localpb.ErrorDetail{
						Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
						Message: "topic rate limit",
					})
				}
				return &localpb.JoinTopicResponse{}, nil
			},
		})
		startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		deadline := time.Now().Add(eventTimeout)
		for attempts.Load() < 3 && time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
		}
		if got := attempts.Load(); got < 3 {
			t.Fatalf("JoinTopic was attempted %d times, want the quota retried after two refusals", got)
		}
		waitJoinWithAgent(t, srv, "team", "agent-1")
	})

	t.Run("a join cut off without a refusal is joined at the next completion", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [team]\n")
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.getwd = func() (string, error) { return dir, nil }
		opts.defaultTopics = nil

		var attempts atomic.Int32
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			JoinTopic: func(context.Context, *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				if attempts.Add(1) == 1 {
					return nil, status.Error(codes.Unavailable, "the stream was lost")
				}
				return &localpb.JoinTopicResponse{}, nil
			},
		})
		startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		deadline := time.Now().Add(eventTimeout)
		for attempts.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("second Complete: %v", err)
		}
		waitJoinWithAgent(t, srv, "team", "agent-1")
	})

	t.Run("a topic left is not rejoined after a restart", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [team]\n")
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		opts.getwd = func() (string, error) { return dir, nil }
		opts.defaultTopics = nil

		handlers := peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
			},
			JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
				return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
			},
			LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
				return &localpb.LeaveTopicResponse{}, nil
			},
		}
		srv := peerstest.Start(t, sock, handlers)
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		waitJoinWithAgent(t, srv, "team", "agent-1")
		runWaitRegistered(t, h.cs)

		res := callTool(t, h.cs, "leave_topic", map[string]any{"name": "team"})
		if res.IsError {
			t.Fatalf("leave_topic team failed: %s", textContent(t, res))
		}
		waitCall(t, srv, "LeaveTopic")

		srv.Stop()
		srv = peerstest.Start(t, sock, handlers)
		conn2 := runNextAgent(t, srv)
		skip := len(topicsJoinRequests(srv))
		if err := conn2.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("Complete after restart: %v", err)
		}
		time.Sleep(150 * time.Millisecond)
		for _, name := range joinNamesAfter(srv, skip) {
			if name == "team" {
				t.Fatal("the left topic team was rejoined after the restart")
			}
		}
	})
}

// TestRegistrationTwoProcessesStateTheSameStatement checks that two MCP server
// processes of one session state the same registration.
func TestRegistrationTwoProcessesStateTheSameStatement(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	startRunClient(t, opts)
	startRunClient(t, opts)

	first := registrationOf(runNextAgent(t, srv).First)
	second := registrationOf(runNextAgent(t, srv).First)
	if !proto.Equal(first, second) {
		t.Fatalf("the two statements differ: %v and %v", first, second)
	}
}

// TestRegistrationUpdateHintQueriesBroker checks the update hint reaches the
// Broker with a registered session and with no inbox socket.
func TestRegistrationUpdateHintQueriesBroker(t *testing.T) {
	t.Run("registered", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
			},
			UpdateStatus: peerstest.UpdateStatusAnswer("0.1.0"),
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "api-worker@hostA", false); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)
		waitCall(t, srv, "UpdateStatus")
	})

	t.Run("no inbox socket", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		opts := runTestOptions(t, nil)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}

		srv := peerstest.Start(t, sock, peerstest.Handlers{
			UpdateStatus: peerstest.UpdateStatusAnswer("0.1.0"),
		})
		h := startRunClient(t, opts)
		res := callTool(t, h.cs, "list_agents", nil)
		if !res.IsError || !strings.Contains(textContent(t, res), textNoInboxSocket) {
			t.Fatalf("list_agents = %q, want the no-inbox-socket text", textContent(t, res))
		}
		waitCall(t, srv, "UpdateStatus")
	})
}

func waitCall(t *testing.T, srv *peerstest.Server, method string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		for _, call := range srv.Calls() {
			if call.Method == method {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("the fake Broker never received %s", method)
}

// TestRegistrationGetConfigReachesTheBrokerInEveryState checks that a tool that
// needs no agent identity reaches the Broker in the adapter states.
func TestRegistrationGetConfigReachesTheBrokerInEveryState(t *testing.T) {
	t.Run("no inbox socket", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		opts := runTestOptions(t, nil)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			GetConfig: emptyGetConfig,
		})
		h := startRunClient(t, opts)
		res := callTool(t, h.cs, "get_config", nil)
		if res.IsError {
			t.Fatalf("get_config failed without an inbox socket: %s", textContent(t, res))
		}
		waitCall(t, srv, "GetConfig")
	})

	t.Run("no record", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": filepath.Join(t.TempDir(), "s.sock"),
			"CLAUDE_CONFIG_DIR":            t.TempDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			GetConfig: emptyGetConfig,
		})
		h := startRunClient(t, opts)
		res := callTool(t, h.cs, "get_config", nil)
		if res.IsError {
			t.Fatalf("get_config failed with no record: %s", textContent(t, res))
		}
		waitCall(t, srv, "GetConfig")
	})

	t.Run("waiting", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		opts := runTestOptions(t, map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		})
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{}, nil
			},
			GetConfig: emptyGetConfig,
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.NotRegistered(localpb.NotRegisteredReason_NOT_REGISTERED_REASON_BROKER_DEGRADED, "config parse failed"); err != nil {
			t.Fatalf("NotRegistered: %v", err)
		}
		waitToolError(t, h.cs, "list_agents", "(code: broker_degraded)")
		res := callTool(t, h.cs, "get_config", nil)
		if res.IsError {
			t.Fatalf("get_config failed while waiting: %s", textContent(t, res))
		}
		waitCall(t, srv, "GetConfig")
	})

	t.Run("refused", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		opts := runTestOptions(t, map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		})
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{}, nil
			},
			GetConfig: emptyGetConfig,
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		conn.Refuse(codes.PermissionDenied, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
			Message: "the inbox socket does not belong to this account",
		})
		waitToolError(t, h.cs, "list_agents", "(code: permission_denied)")
		res := callTool(t, h.cs, "get_config", nil)
		if res.IsError {
			t.Fatalf("get_config failed while refused: %s", textContent(t, res))
		}
		waitCall(t, srv, "GetConfig")
	})

	t.Run("connecting after an unimplemented registration", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		opts := runTestOptions(t, map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		})
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{}, nil
			},
			GetConfig: emptyGetConfig,
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		conn.Refuse(codes.Unimplemented, nil)
		waitToolError(t, h.cs, "list_agents", "(code: version_mismatch)")
		res := callTool(t, h.cs, "get_config", nil)
		if res.IsError {
			t.Fatalf("get_config failed while connecting: %s", textContent(t, res))
		}
		waitCall(t, srv, "GetConfig")
	})

	t.Run("connecting after a quota refusal", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
		opts := runTestOptions(t, map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		})
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{}, nil
			},
			GetConfig: emptyGetConfig,
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		conn.Refuse(codes.ResourceExhausted, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Message: "cannot register: account u already holds 256 agents",
		})
		waitToolError(t, h.cs, "list_agents", "(code: quota_exceeded)")
		res := callTool(t, h.cs, "get_config", nil)
		if res.IsError {
			t.Fatalf("get_config failed after a quota refusal: %s", textContent(t, res))
		}
		waitCall(t, srv, "GetConfig")
	})
}

func emptyGetConfig(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
	return &localpb.GetConfigResponse{}, nil
}

func waitToolError(t *testing.T, cs *mcp.ClientSession, tool, want string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		res := callTool(t, cs, tool, nil)
		if res.IsError && strings.Contains(textContent(t, res), want) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("%s never reported %q", tool, want)
}

// TestOpenRegistrationLocalRefusalIsBrokerRefusal checks that a stored
// statement the SDK refuses locally is reported as the Broker's refusal, not as
// an unavailable Broker.
func TestOpenRegistrationLocalRefusalIsBrokerRefusal(t *testing.T) {
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: filepath.Join(t.TempDir(), "unused.sock"), Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
	}
	ctrl.openRegistration(identity{name: "bot", stableID: ""})
	st := ctrl.st.Get()
	if st.Phase != PhaseBrokerRejected || st.RejectCode != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("status = %+v, want PhaseBrokerRejected with invalid_argument", st)
	}
	ctrl.mu.Lock()
	opening := ctrl.opening
	ctrl.mu.Unlock()
	if opening {
		t.Fatal("opening is still set after a refused statement")
	}
}

// TestRegistrationStateReplayOrder checks that attaching a handle never
// publishes a state older than the last one State recorded: 10,000 concurrent
// attachments race 10,000 state deliveries, and the final store state is the
// state State delivered.
func TestRegistrationStateReplayOrder(t *testing.T) {
	old := peers.State{Phase: peers.Connecting}
	last := peers.State{Phase: peers.Connecting, Err: &localclient.Unavailable{Phase: localclient.PhaseNoBroker}}

	st := &statusStore{}
	ctrl := &registrationController{st: st}
	reg := &peers.Agent{}
	ctrl.reg = reg
	h := &registrationHandler{ctrl: ctrl, state: old, haveState: true}

	const rounds = 10000
	for i := 0; i < rounds; i++ {
		h.mu.Lock()
		h.state = old
		h.haveState = true
		h.mu.Unlock()

		// Hold the store so both publishes wait on it: the attachment has read
		// the old state by then, and the order the two wake in is up to the
		// scheduler, which is the order the bug turns on.
		st.mu.Lock()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			h.setRegistration(reg)
		}()
		runtime.Gosched()
		go func() {
			defer wg.Done()
			h.onState(last)
		}()
		runtime.Gosched()
		st.mu.Unlock()
		wg.Wait()

		if got := st.Get().Phase; got != PhaseNoBroker {
			t.Fatalf("round %d: final phase = %v, want %v, the state State delivered", i, got, PhaseNoBroker)
		}
	}
}

// TestRegistrationOnCompleteBeforeHandle checks that a completion that arrives
// before the handle is attached still joins the automatic default topics once
// the handle is attached, instead of losing them until a reconnect.
func TestRegistrationOnCompleteBeforeHandle(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	// Complete the registration while Open has not returned, so the completion
	// arrives before openRegistration attaches the handle.
	ctrl.mu.Lock()
	ctrl.opening = true
	ctrl.mu.Unlock()
	ctrl.onComplete(context.Background(), &peers.Agent{}, true, true)

	status := localpb.AgentStatus_AGENT_STATUS_IDLE
	ctrl.openRegistration(identity{
		name:            "api-worker",
		stableID:        filepath.Clean(sock),
		inboxSocketPath: filepath.Clean(sock),
		status:          &status,
	})
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	waitJoinWithAgent(t, srv, "team", "agent-1")
}

// TestRegistrationOnCompleteReportFollowsIdentityChange checks that a
// completion's session report cannot overwrite a report a concurrent identity
// change sends: after the interleaving, the last report is the record's current
// session id.
func TestRegistrationOnCompleteReportFollowsIdentityChange(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "A"})
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.begin()
	t.Cleanup(ctrl.stop)

	ticker := newFakeScanTicker()
	watch := newSessionWatch(f.ConfigDir(), f.SocketPath(), runTestLogger(), func(ev sessionEvent) {
		ctrl.onIdentityEvent(claudeCodeIdentityEvent(filepath.Clean(f.SocketPath()), ev, ""))
	}, sessionWatchOptions{
		install:   func(string, func(int)) (func(), error) { return func() {}, nil },
		newTicker: func(time.Duration) scanTicker { return ticker },
	})
	t.Cleanup(watch.Stop)
	ctrl.setSource(watch)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	releaseNow := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseNow)
	reportWaiting := make(chan struct{})
	var reportWaitingOnce sync.Once
	ctrl.beforeSessionReport = func() {
		enterOnce.Do(func() { close(entered) })
		<-release
	}
	ctrl.beforeSendSessionReport = func() {
		reportWaitingOnce.Do(func() { close(reportWaiting) })
	}

	conn := runNextAgent(t, srv)
	checkSessionReport(t, registrationOf(conn.First).GetSession(), f, "A", "")
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("onComplete never reached the session report")
	}

	var reg *peers.Agent
	deadline := time.Now().Add(eventTimeout)
	for {
		ctrl.mu.Lock()
		reg = ctrl.reg
		ctrl.mu.Unlock()
		if reg != nil && reg.State().Phase == peers.Registered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the registration did not reach Registered")
		}
		time.Sleep(2 * time.Millisecond)
	}

	changeDone := make(chan struct{})
	go func() {
		defer close(changeDone)
		f.SetSessionID("B")
		watch.Refresh()
	}()
	select {
	case <-reportWaiting:
	case <-time.After(eventTimeout):
		releaseNow()
		t.Fatal("the identity change did not reach the session report send")
	}
	// With reportMu held by onComplete's hook, the identity change must wait on
	// it: give the waiter time to send B if the lock did not serialize them.
	waitDeadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(waitDeadline) {
		reports := conn.SessionReports()
		for _, report := range reports {
			if report.GetSessionId() == "B" {
				releaseNow()
				t.Fatalf("session report B arrived while onComplete held reportMu: %v", reports)
			}
		}
		time.Sleep(2 * time.Millisecond)
	}

	releaseNow()
	select {
	case <-changeDone:
	case <-time.After(eventTimeout):
		t.Fatal("the identity change did not finish after the hook released")
	}
	// Send a later frame and wait for it, so every report onComplete sent has
	// reached the server before the reports are checked.
	if err := reg.SetStatus(peers.StatusBusy); err != nil {
		t.Fatalf("SetStatus: %v", err)
	}
	recvCtx, recvCancel := context.WithTimeout(context.Background(), eventTimeout)
	defer recvCancel()
	for {
		up, err := conn.Recv(recvCtx)
		if err != nil {
			t.Fatalf("waiting for the status report: %v", err)
		}
		if up.GetStatusReport() != nil {
			break
		}
	}
	reports := conn.SessionReports()
	if len(reports) == 0 || reports[len(reports)-1].GetSessionId() != "B" {
		t.Fatalf("last session report = %v, want session id B", reports)
	}
}

// TestRegistrationScanIntervalResetBeforeSource checks that a completion that
// arrives before the identity source is attached applies its scan interval once
// the source is set.
func TestRegistrationScanIntervalResetBeforeSource(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	releaseNow := func() { releaseOnce.Do(func() { close(release) }) }
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			enterOnce.Do(func() { close(entered) })
			<-release
			return adapter.DefaultTopicsResult{Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.begin()
	t.Cleanup(ctrl.stop)
	t.Cleanup(releaseNow)

	status := localpb.AgentStatus_AGENT_STATUS_IDLE
	ctrl.openRegistration(identity{
		name:            "api-worker",
		stableID:        filepath.Clean(sock),
		inboxSocketPath: filepath.Clean(sock),
		status:          &status,
	})
	conn := runNextAgent(t, srv)
	if err := conn.CompleteWithScanInterval("agent-1", "api-worker@hostA", true, 5*time.Second); err != nil {
		t.Fatalf("CompleteWithScanInterval: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("onComplete never reached the default-topic lookup")
	}

	ticker := newFakeScanTicker()
	watch := newSessionWatch(t.TempDir(), filepath.Join(t.TempDir(), "inbox.sock"), runTestLogger(), func(sessionEvent) {}, sessionWatchOptions{
		install:      func(string, func(int)) (func(), error) { return func() {}, nil },
		scanInterval: 7 * time.Second,
		newTicker:    func(time.Duration) scanTicker { return ticker },
	})
	t.Cleanup(watch.Stop)
	ctrl.setSource(watch)
	if resets := ticker.resetsCopy(); len(resets) != 1 || resets[0] != 5*time.Second {
		t.Fatalf("ticker resets after the source was set = %v, want [5s]", resets)
	}
	releaseNow()
}

// TestRegistrationKindFixedAtFirstRegistration checks that the kind is chosen
// when the first registration opens, from the record then in effect, not from
// the first record the watch reads.
func TestRegistrationKindFixedAtFirstRegistration(t *testing.T) {
	t.Run("session fields gained while parked before the first registration", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1", NoStartedAt: true})
		f.SetParkedJobID("job-1")
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
			},
		})
		h := startRunClient(t, opts)
		waitSessionParked(t, h.cs)

		f.SetStartedAt(time.UnixMilli(1766200009000))
		f.ClearParkedJobID()
		conn := runNextAgent(t, srv)
		report := registrationOf(conn.First).GetSession()
		if report == nil {
			t.Fatal("the first registration carries no session report")
		}
		checkSessionReport(t, report, f, "s1", "")
		if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("session fields lost while parked before the first registration", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s2"})
		f.SetParkedJobID("job-1")
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
			},
		})
		h := startRunClient(t, opts)
		waitSessionParked(t, h.cs)

		f.ClearStartedAt()
		f.ClearParkedJobID()
		conn := runNextAgent(t, srv)
		if report := registrationOf(conn.First).GetSession(); report != nil {
			t.Fatalf("the first registration carries a session report %v, want none", report)
		}
		if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})
}

func waitSessionParked(t *testing.T, cs *mcp.ClientSession) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		res := callTool(t, cs, "list_agents", nil)
		if res.IsError && strings.Contains(textContent(t, res), textSessionParked) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("list_agents never reported the parked session: %+v", res)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRegistrationPendingJoinSurvivesAttachAttempt forces the order in which
// the goroutine joining a topic recorded before the handle attached runs its
// Join before the completion is in effect, so the join ends as not_registered
// and that goroutine parks while the topic is still the completion's to join.
// The completion must join the topic whichever order the two run in; only it
// can join while the attach goroutine is parked.
func TestRegistrationPendingJoinSurvivesAttachAttempt(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	// Record the default topic before the handle exists, as a completion that
	// arrives while Open is in flight does.
	ctrl.mu.Lock()
	ctrl.opening = true
	ctrl.mu.Unlock()
	ctrl.onComplete(context.Background(), &peers.Agent{}, true, true)

	// Park the attach goroutine once its join has ended as not_registered, so a
	// completion arrives in the window a lost join would open.
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	ctrl.beforePendingEnded = func() {
		enterOnce.Do(func() { close(entered) })
		<-release
	}
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	status := localpb.AgentStatus_AGENT_STATUS_IDLE
	ctrl.openRegistration(identity{
		name:            "api-worker",
		stableID:        filepath.Clean(sock),
		inboxSocketPath: filepath.Clean(sock),
		status:          &status,
	})
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the attach goroutine never attempted the pending join")
	}

	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	// The attach goroutine is still parked, so a join here can only have come
	// from the completion.
	waitJoinWithAgent(t, srv, "team", "agent-1")
}

// TestRegistrationPendingJoinIsNotRepeatedAfterLeave checks the quota backoff
// of the attach goroutine: while it waits, a completion joins the same pending
// default topic and the user then leaves it. When the backoff ends the attach
// goroutine must not join the topic again, which would re-add a topic the user
// left and record it in memory.
func TestRegistrationPendingJoinIsNotRepeatedAfterLeave(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var attempts atomic.Int32
	joined := make(chan struct{})
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			switch attempts.Add(1) {
			case 1:
				return nil, peerstest.ErrorStatus(codes.ResourceExhausted, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
					Message: "topic rate limit",
				})
			case 2:
				close(joined)
			}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	parked := make(chan struct{})
	release := make(chan struct{})
	var parkOnce sync.Once
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
		wait: func(ctx context.Context, _ time.Duration) error {
			parkOnce.Do(func() { close(parked) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	// Complete a registration before the handle is attached, then attach it
	// with the default topic a completion in that window would have recorded.
	// The attach goroutine's join therefore reaches a registered handle.
	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}

	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.pending = []string{"team"}
	stopCtx := ctrl.stopCtx
	ctrl.mu.Unlock()
	ctrl.pendingWG.Add(1)
	go func() {
		defer ctrl.pendingWG.Done()
		ctrl.joinPending(stopCtx, reg, []string{"team"})
	}()
	select {
	case <-parked:
	case <-time.After(eventTimeout):
		t.Fatal("the attach goroutine never parked in the quota backoff")
	}

	// The completion joins the topic and forgets it while the attach goroutine
	// waits.
	ctrl.onComplete(context.Background(), reg, false, true)
	select {
	case <-joined:
	default:
		t.Fatal("the completion did not join the pending default topic")
	}

	// The user leaves the topic the completion joined.
	if _, err := ctrl.Leave(context.Background(), "team"); err != nil {
		t.Fatalf("Leave: %v", err)
	}

	before := len(topicsJoinRequests(srv))
	close(release)
	ctrl.pendingWG.Wait()

	if after := len(topicsJoinRequests(srv)); after != before {
		t.Errorf("the attach goroutine sent %d JoinTopic calls after the user left the topic", after-before)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	for _, topic := range membership {
		if topic.Name == "team" {
			t.Errorf("the left topic %q is back in the controller's memory", topic.Name)
		}
	}
}

// TestRegistrationPendingJoinAfterLeaveInWindow checks that a pending join
// sends nothing after a completion joined and forgot the topic and the user
// left it.
func TestRegistrationPendingJoinAfterLeaveInWindow(t *testing.T) {
	sock := peerstest.SocketPath(t)
	joined := make(chan struct{}, 8)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			joined <- struct{}{}
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}

	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.pending = []string{"team"}
	stopCtx := ctrl.stopCtx
	ctrl.mu.Unlock()

	// Hold the attach goroutine after its pending check. Only the first join
	// parks, so the completion's own join runs.
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseJoin := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseJoin)
	var park atomic.Bool
	park.Store(true)
	ctrl.beforePendingJoin = func() {
		if park.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
	}
	done := make(chan struct{})
	ctrl.pendingWG.Add(1)
	go func() {
		defer ctrl.pendingWG.Done()
		defer close(done)
		ctrl.joinPending(stopCtx, reg, []string{"team"})
	}()
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the attach goroutine never reached its join after the pending check")
	}

	// The completion joins the topic and forgets it while the attach goroutine
	// is held.
	ctrl.onComplete(context.Background(), reg, false, true)
	select {
	case <-joined:
	case <-time.After(eventTimeout):
		t.Fatal("the completion did not join the pending default topic")
	}

	// The user leaves the topic the completion joined.
	if _, err := ctrl.Leave(context.Background(), "team"); err != nil {
		t.Fatalf("Leave: %v", err)
	}

	before := len(topicsJoinRequests(srv))
	releaseJoin()
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the attach goroutine never finished")
	}

	if after := len(topicsJoinRequests(srv)); after != before {
		t.Errorf("the attach goroutine sent %d JoinTopic calls after the user left the topic", after-before)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	for _, topic := range membership {
		if topic.Name == "team" {
			t.Errorf("the left topic %q is back in the controller's memory", topic.Name)
		}
	}
}

// TestRegistrationPendingJoinAfterLeftBeforeForget checks that a pending join
// does not re-add a topic the user left after another join succeeded but
// before that join removed the topic from the pending list.
func TestRegistrationPendingJoinAfterLeftBeforeForget(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}

	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.pending = []string{"team"}
	stopCtx := ctrl.stopCtx
	ctrl.mu.Unlock()

	// Path A parks after its pending check, before the adapter's join.
	aEntered := make(chan struct{})
	aRelease := make(chan struct{})
	var aReleaseOnce sync.Once
	releaseA := func() { aReleaseOnce.Do(func() { close(aRelease) }) }
	t.Cleanup(releaseA)
	var parkA atomic.Bool
	parkA.Store(true)
	ctrl.beforePendingJoin = func() {
		if parkA.CompareAndSwap(true, false) {
			close(aEntered)
			<-aRelease
		}
	}
	// Path B parks after its successful join, before the pending removal.
	bEntered := make(chan struct{})
	bRelease := make(chan struct{})
	var bReleaseOnce sync.Once
	releaseB := func() { bReleaseOnce.Do(func() { close(bRelease) }) }
	t.Cleanup(releaseB)
	var parkB atomic.Bool
	parkB.Store(true)
	ctrl.beforePendingForget = func() {
		if parkB.CompareAndSwap(true, false) {
			close(bEntered)
			<-bRelease
		}
	}

	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		ctrl.joinPending(stopCtx, reg, []string{"team"})
	}()
	select {
	case <-aEntered:
	case <-time.After(eventTimeout):
		t.Fatal("path A never reached its join after the pending check")
	}

	bDone := make(chan struct{})
	go func() {
		defer close(bDone)
		ctrl.onComplete(context.Background(), reg, false, true)
	}()
	select {
	case <-bEntered:
	case <-time.After(eventTimeout):
		t.Fatal("path B never finished its join before removing the pending topic")
	}

	// Path B has joined at the Broker and released the adapter lock, but its
	// topic is still pending. The user leaves it in that gap.
	if _, err := ctrl.Leave(context.Background(), "team"); err != nil {
		t.Fatalf("Leave: %v", err)
	}

	before := len(topicsJoinRequests(srv))
	releaseA()
	select {
	case <-aDone:
	case <-time.After(eventTimeout):
		t.Fatal("path A never finished")
	}
	releaseB()
	select {
	case <-bDone:
	case <-time.After(eventTimeout):
		t.Fatal("path B never finished")
	}

	if after := len(topicsJoinRequests(srv)); after != before {
		t.Errorf("path A sent %d JoinTopic calls after the user left the topic", after-before)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	for _, topic := range membership {
		if topic.Name == "team" {
			t.Errorf("the left topic %q is back in the controller's memory", topic.Name)
		}
	}
}

// TestRegistrationFailedLeaveDropsPending checks that a leave the Broker
// refuses still removes its topic from the pending defaults, so a pending join
// sends nothing afterwards.
func TestRegistrationFailedLeaveDropsPending(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var joins atomic.Int32
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			joins.Add(1)
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_INTERNAL,
				Message: "leave refused",
			})
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}

	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.pending = []string{"team"}
	stopCtx := ctrl.stopCtx
	ctrl.mu.Unlock()

	if _, err := ctrl.Leave(context.Background(), "team"); err == nil {
		t.Fatal("Leave succeeded against a refusing Broker")
	}

	ctrl.joinPending(stopCtx, reg, []string{"team"})
	if got := joins.Load(); got != 0 {
		t.Errorf("a pending join sent %d JoinTopic calls after a refused leave", got)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	for _, topic := range membership {
		if topic.Name == "team" {
			t.Errorf("the left topic %q is back in the controller's memory", topic.Name)
		}
	}
}

// TestRegistrationDefaultLookupDoesNotRejoinUserLeftTopic checks that a default
// lookup completing after the user left a topic does not record it as a default
// or join it again.
func TestRegistrationDefaultLookupDoesNotRejoinUserLeftTopic(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	lookupEntered := make(chan struct{})
	lookupRelease := make(chan struct{})
	var lookupEnterOnce, lookupReleaseOnce sync.Once
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			lookupEnterOnce.Do(func() { close(lookupEntered) })
			<-lookupRelease
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}
	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		ctrl.onComplete(context.Background(), reg, false, true)
	}()
	t.Cleanup(func() {
		lookupReleaseOnce.Do(func() { close(lookupRelease) })
		select {
		case <-done:
		case <-time.After(eventTimeout):
		}
	})

	select {
	case <-lookupEntered:
	case <-time.After(eventTimeout):
		t.Fatal("the completion never reached the default lookup")
	}

	// The user joins the topic the held lookup is about to return, then leaves
	// it, before the lookup settles.
	if _, err := ctrl.Join(context.Background(), "team", false, ""); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if _, err := ctrl.Leave(context.Background(), "team"); err != nil {
		t.Fatalf("Leave: %v", err)
	}

	before := len(topicsJoinRequests(srv))
	lookupReleaseOnce.Do(func() { close(lookupRelease) })
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the completion never finished after the default lookup settled")
	}

	if after := len(topicsJoinRequests(srv)); after != before {
		t.Errorf("the default lookup sent %d JoinTopic calls for a topic the user left", after-before)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	for _, topic := range membership {
		if topic.Name == "team" {
			t.Errorf("the left topic %q is back in the controller's memory", topic.Name)
		}
	}
}

// TestRegistrationPendingDefaultJoinKeepsUserDeclaration checks that a default
// join of a pending topic sends nothing once the user joined that topic, and
// keeps the user's public declaration and description.
func TestRegistrationPendingDefaultJoinKeepsUserDeclaration(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.beforePendingJoin = func() {
		enterOnce.Do(func() { close(entered) })
		<-release
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}
	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.pending = []string{"team"}
	stopCtx := ctrl.stopCtx
	ctrl.mu.Unlock()

	done := make(chan struct{})
	ctrl.pendingWG.Add(1)
	go func() {
		defer ctrl.pendingWG.Done()
		defer close(done)
		ctrl.joinPending(stopCtx, reg, []string{"team"})
	}()
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		select {
		case <-done:
		case <-time.After(eventTimeout):
		}
	})

	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the default join never reached its conditional join")
	}

	if _, err := ctrl.Join(context.Background(), "team", true, "the user's declaration"); err != nil {
		t.Fatalf("Join: %v", err)
	}
	before := len(topicsJoinRequests(srv))
	releaseOnce.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("the default join never finished")
	}

	if after := len(topicsJoinRequests(srv)); after != before {
		t.Errorf("the default join sent %d JoinTopic calls after the user joined the topic", after-before)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	var found *peers.Topic
	for i := range membership {
		if membership[i].Name == "team" {
			found = &membership[i]
		}
	}
	if found == nil {
		t.Fatal("the topic the user joined is not in the controller's memory")
	}
	if !found.Public || found.Description != "the user's declaration" {
		t.Errorf("the memory entry = {Public: %v, Description: %q}, want the user's {true, %q}",
			found.Public, found.Description, "the user's declaration")
	}
}

// TestRegistrationLateDefaultDoesNotRejoinUserLeftTopic checks that a
// completion settling a default after the user left that topic does not join
// it.
func TestRegistrationLateDefaultDoesNotRejoinUserLeftTopic(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		JoinTopic: func(_ context.Context, req *localpb.JoinTopicRequest) (*localpb.JoinTopicResponse, error) {
			return &localpb.JoinTopicResponse{Topics: []string{req.GetName()}}, nil
		},
		LeaveTopic: func(context.Context, *localpb.LeaveTopicRequest) (*localpb.LeaveTopicResponse, error) {
			return &localpb.LeaveTopicResponse{}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	var lookups atomic.Int32
	ctrl := &registrationController{
		log:    runTestLogger(),
		client: peers.NewClient(peers.ClientOptions{Connector: connector, Logger: runTestLogger()}),
		st:     &statusStore{},
		topics: &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			if lookups.Add(1) == 1 {
				return adapter.DefaultTopicsResult{Settled: false}
			}
			return adapter.DefaultTopicsResult{Topics: []string{"team"}, Settled: true}
		}},
		onDemand: &onDemandConn{connector: connector},
	}
	ctrl.stopCtx, ctrl.stopCancel = context.WithCancel(context.Background())
	t.Cleanup(ctrl.stop)

	cleaned := filepath.Clean(sock)
	reg, err := ctrl.client.Register(peers.AgentOptions{
		Name:            "api-worker",
		StableID:        cleaned,
		InboxSocketPath: cleaned,
		OnMembership:    ctrl.setMembership,
	}, &registrationHandler{ctrl: ctrl})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(reg.Close)
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for reg.State().AgentID == "" {
		if time.Now().After(deadline) {
			t.Fatal("the registration never completed")
		}
		time.Sleep(2 * time.Millisecond)
	}
	ctrl.mu.Lock()
	ctrl.reg = reg
	ctrl.mu.Unlock()

	// The first completion's lookup cannot settle the default topics.
	ctrl.onComplete(context.Background(), reg, false, true)
	if lookups.Load() != 1 {
		t.Fatalf("the first completion made %d lookups, want 1", lookups.Load())
	}

	// The user joins and leaves the topic before a later completion settles it.
	if _, err := ctrl.Join(context.Background(), "team", false, ""); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if _, err := ctrl.Leave(context.Background(), "team"); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	before := len(topicsJoinRequests(srv))

	// The later completion settles the topic as a default.
	ctrl.onComplete(context.Background(), reg, false, true)
	if lookups.Load() != 2 {
		t.Fatalf("the second completion made %d lookups, want 2", lookups.Load())
	}

	if after := len(topicsJoinRequests(srv)); after != before {
		t.Errorf("the settled default sent %d JoinTopic calls for a topic the user left", after-before)
	}
	ctrl.mu.Lock()
	membership := append([]peers.Topic(nil), ctrl.membership...)
	ctrl.mu.Unlock()
	for _, topic := range membership {
		if topic.Name == "team" {
			t.Errorf("the left topic %q is back in the controller's memory", topic.Name)
		}
	}
}

// TestOnDemandConnectionSurvivesInFlightRequest checks that releasing the
// on-demand connection does not cancel a Broker request already in flight; it
// closes once that request finishes.
func TestOnDemandConnectionSurvivesInFlightRequest(t *testing.T) {
	sock := peerstest.SocketPath(t)
	entered := make(chan struct{})
	answer := make(chan struct{})
	peerstest.Start(t, sock, peerstest.Handlers{
		GetConfig: func(ctx context.Context, _ *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			close(entered)
			select {
			case <-answer:
				return &localpb.GetConfigResponse{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	o := &onDemandConn{connector: connector}
	defer o.close()
	client, err := o.client(context.Background())
	if err != nil {
		t.Fatalf("opening the on-demand connection: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := client.GetConfig(context.Background(), &localpb.GetConfigRequest{})
		done <- err
	}()
	<-entered

	o.release()
	close(answer)

	if err := <-done; err != nil {
		t.Fatalf("the in-flight request failed after release: %v", err)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.conn != nil {
		t.Fatal("the on-demand connection is still open after its last request finished")
	}
}

// TestOnDemandBorrowWithoutCallCloses checks that a client borrowed from the
// on-demand connection and never called does not hold the connection open: a
// release after the borrow closes it.
func TestOnDemandBorrowWithoutCallCloses(t *testing.T) {
	sock := peerstest.SocketPath(t)
	peerstest.Start(t, sock, peerstest.Handlers{})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	o := &onDemandConn{connector: connector}
	defer o.close()

	if _, err := o.client(context.Background()); err != nil {
		t.Fatalf("opening the on-demand connection: %v", err)
	}
	o.release()

	o.mu.Lock()
	defer o.mu.Unlock()
	if o.conn != nil {
		t.Fatal("the on-demand connection is still open after a release with no call")
	}
}

// TestOnDemandClientReconnectsAfterRelease checks that a call whose client was
// handed the on-demand connection before a release reconnects instead of
// failing on the closed connection.
func TestOnDemandClientReconnectsAfterRelease(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var calls atomic.Int64
	peerstest.Start(t, sock, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			calls.Add(1)
			return &localpb.GetConfigResponse{}, nil
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	o := &onDemandConn{connector: connector}
	defer o.close()

	client, err := o.client(context.Background())
	if err != nil {
		t.Fatalf("opening the on-demand connection: %v", err)
	}
	o.release()
	o.mu.Lock()
	closed := o.conn == nil
	o.mu.Unlock()
	if !closed {
		t.Fatal("the on-demand connection is still open after release")
	}

	if _, err := client.GetConfig(context.Background(), &localpb.GetConfigRequest{}); err != nil {
		t.Fatalf("GetConfig after release: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("the Broker received %d GetConfig calls, want 1", got)
	}
}

// TestOnDemandConnectHonorsALaterCallersDeadline checks that a Connect waiting
// for Hello does not make a later caller wait past its own deadline.
func TestOnDemandConnectHonorsALaterCallersDeadline(t *testing.T) {
	sock := peerstest.SocketPath(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	peerstest.Start(t, sock, peerstest.Handlers{
		Hello: func(ctx context.Context, _ *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			close(entered)
			select {
			case <-release:
				return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	})
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	o := &onDemandConn{connector: connector}
	t.Cleanup(unblock)
	t.Cleanup(o.close)

	first := make(chan error, 1)
	go func() {
		_, err := o.client(context.Background())
		first <- err
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	second := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := o.client(ctx)
		second <- err
	}()
	select {
	case err := <-second:
		if err != context.DeadlineExceeded {
			t.Fatalf("the second call returned %v, want its context's deadline", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the second call did not return on its own deadline")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("the second call took %s, want at most 100ms", elapsed)
	}

	unblock()
	if err := <-first; err != nil {
		t.Fatalf("the first call failed after Hello answered: %v", err)
	}
}

func TestRegistrationTransportEndClosesStream(t *testing.T) {
	sock := peerstest.SocketPath(t)
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	_ = h.cs.Close()
	if err := h.wait(t, eventTimeout); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	waitConnDone(t, conn, "transport end")
}

const versionRejectText = "local protocol version 1 is not supported by this Broker (version 2); restart the Broker"

func versionOptions(t *testing.T, userSocket string) Options {
	t.Helper()
	_, env := runSession(t, "API Worker", "idle")
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: userSocket, Kind: localclient.KindUser}
	return opts
}

func versionMismatchRejecter(hellos *atomic.Int64) peerstest.Handlers {
	return peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			hellos.Add(1)
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: versionRejectText,
			})
		},
	}
}

func versionWaitMismatch(t *testing.T, cs *mcp.ClientSession) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		res := callTool(t, cs, "list_agents", nil)
		text := textContent(t, res)
		if res.IsError && strings.Contains(text, "(code: version_mismatch)") {
			return text
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("list_agents never reported a version mismatch")
	return ""
}

func versionAssertNoRegister(t *testing.T, srv *peerstest.Server, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if conn, err := srv.NextAgent(ctx); err == nil {
		_ = conn
		t.Fatalf("%s received a RegisterAgent stream after a version mismatch", what)
	}
}

// TestMismatchDoesNotRegister checks that a version mismatch does not register.
func TestMismatchDoesNotRegister(t *testing.T) {
	userSock := peerstest.SocketPath(t)

	var userHellos atomic.Int64
	userSrv := peerstest.Start(t, userSock, versionMismatchRejecter(&userHellos))

	opts := versionOptions(t, userSock)
	h := startRunClient(t, opts)
	versionWaitMismatch(t, h.cs)

	for i := 0; i < 3; i++ {
		res := callTool(t, h.cs, "list_agents", nil)
		if !res.IsError {
			t.Fatalf("list_agents %d succeeded against a mismatched Broker", i+1)
		}
		text := textContent(t, res)
		if !strings.Contains(text, "restart the Broker") {
			t.Errorf("list_agents %d error = %q, want a \"restart the Broker\" hint", i+1, text)
		}
		if !strings.HasSuffix(text, " (code: version_mismatch)") {
			t.Errorf("list_agents %d error = %q, want the version_mismatch code suffix", i+1, text)
		}
	}

	versionAssertNoRegister(t, userSrv, "the user Broker")
	if h.finished() {
		t.Fatalf("Run returned after a version mismatch: %v", h.errValue())
	}
}

// TestMismatchBrokerOlder checks that the mismatch text names the Broker's
// protocol version.
func TestMismatchBrokerOlder(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})

	opts := versionOptions(t, sock)
	opts.LocalProtocolVersion = 2
	h := startRunClient(t, opts)

	text := versionWaitMismatch(t, h.cs)
	if !strings.Contains(text, "speaks local protocol version 1") {
		t.Errorf("list_agents error = %q, want the Broker's reported version 1", text)
	}
	if !strings.Contains(text, "restart the Broker") {
		t.Errorf("list_agents error = %q, want a \"restart the Broker\" hint", text)
	}
	if !strings.HasSuffix(text, " (code: version_mismatch)") {
		t.Errorf("list_agents error = %q, want the version_mismatch code suffix", text)
	}
	versionAssertNoRegister(t, srv, "the user Broker")
}

// TestMismatchNoHelloPolling checks that the adapter sends no further Hello and
// does not reconnect while the mismatched connection is up.
func TestMismatchNoHelloPolling(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var hellos atomic.Int64
	peerstest.Start(t, sock, versionMismatchRejecter(&hellos))

	opts := versionOptions(t, sock)
	h := startRunClient(t, opts)
	versionWaitMismatch(t, h.cs)

	time.Sleep(300 * time.Millisecond)
	if got := hellos.Load(); got != 1 {
		t.Errorf("the Broker received %d Hello calls after the mismatch; the adapter must not poll", got)
	}
}

func startMismatchBroker(t *testing.T, path string) {
	t.Helper()
	peerstest.Start(t, path, versionMismatchRejecter(new(atomic.Int64)))
}

// TestMismatchRejectionNamesNoBrokerVersion checks that a rejection without a
// Broker version names no version 0.
func TestMismatchRejectionNamesNoBrokerVersion(t *testing.T) {
	sock := peerstest.SocketPath(t)
	startMismatchBroker(t, sock)

	opts := versionOptions(t, sock)
	h := startRunClient(t, opts)

	text := versionWaitMismatch(t, h.cs)
	if strings.Contains(text, "version 0") {
		t.Errorf("list_agents error = %q, must not report a broker version the Broker never sent", text)
	}
	want := fmt.Sprintf("the running Broker speaks a different local protocol version; this MCP server speaks version %d",
		localpb.ProtocolVersion)
	if !strings.Contains(text, want) {
		t.Errorf("list_agents error = %q, want %q", text, want)
	}
	if !strings.Contains(text, "restart the Broker") {
		t.Errorf("list_agents error = %q, want a \"restart the Broker\" hint", text)
	}
	if !strings.HasSuffix(text, " (code: version_mismatch)") {
		t.Errorf("list_agents error = %q, want the version_mismatch code suffix", text)
	}
}

// TestMismatchOnDemandDoesNotBlock checks that a second on-demand connection
// opening while a mismatched connection is held returns the version-mismatch
// error at once instead of waiting for the mismatch to end.
func TestMismatchOnDemandDoesNotBlock(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var hellos atomic.Int64
	srv := peerstest.Start(t, sock, versionMismatchRejecter(&hellos))
	connector := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
	})
	o := &onDemandConn{connector: connector}
	t.Cleanup(func() {
		srv.Stop()
		_ = connector.WaitMismatchEnd(context.Background())
	})

	if _, err := o.client(context.Background()); err == nil {
		t.Fatal("the on-demand connection succeeded against a mismatched Broker")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	_, err := o.client(ctx)
	elapsed := time.Since(start)

	var u *localclient.Unavailable
	if !errors.As(err, &u) || u.Phase != localclient.PhaseVersionMismatch {
		t.Fatalf("second on-demand call error = %v, want the version mismatch", err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("second on-demand call waited %s for the mismatch to end, want it at once", elapsed)
	}
	if got := hellos.Load(); got != 1 {
		t.Fatalf("Hello calls while the mismatch is held = %d, want 1", got)
	}
}

// blockingAccess fails every connection request with its context's error and
// records the deadline it was given.
type blockingAccess struct {
	deadlineSet atomic.Bool
	remaining   atomic.Int64
}

func (a *blockingAccess) Status() Status { return Status{} }

func (a *blockingAccess) Refresh() {}

func (a *blockingAccess) Client(ctx context.Context) (localpb.LocalClient, error) {
	if d, ok := ctx.Deadline(); ok {
		a.deadlineSet.Store(true)
		a.remaining.Store(int64(time.Until(d)))
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (a *blockingAccess) Join(context.Context, string, bool, string) ([]string, error) {
	return nil, errors.New("unexpected Join")
}

func (a *blockingAccess) Leave(context.Context, string) ([]string, error) {
	return nil, errors.New("unexpected Leave")
}

// TestToolCallBoundsOnDemandConnect checks that every tool that opens the
// on-demand connection applies its RPC time limit before connecting.
func TestToolCallBoundsOnDemandConnect(t *testing.T) {
	cases := []struct {
		name string
		call func(*handlers) error
	}{
		{"list_brokers", func(h *handlers) error {
			_, err := h.ListBrokers(context.Background(), NoArgs{})
			return err
		}},
		{"connect_broker", func(h *handlers) error {
			_, err := h.ConnectBroker(context.Background(), ConnectBrokerIn{})
			return err
		}},
		{"disconnect_broker", func(h *handlers) error {
			_, err := h.DisconnectBroker(context.Background(), DisconnectBrokerIn{})
			return err
		}},
		{"create_pairing_key", func(h *handlers) error {
			_, err := h.CreatePairingKey(context.Background(), CreatePairingKeyIn{})
			return err
		}},
		{"get_config", func(h *handlers) error {
			_, err := h.GetConfig(context.Background(), GetConfigIn{})
			return err
		}},
		{"set_config", func(h *handlers) error {
			_, err := h.SetConfig(context.Background(), SetConfigIn{})
			return err
		}},
		{"set_broker_online", func(h *handlers) error {
			_, err := h.SetBrokerOnline(context.Background(), SetBrokerOnlineIn{})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			access := &blockingAccess{}
			h := &handlers{
				st:             &statusStore{},
				access:         access,
				log:            runTestLogger(),
				rpcTimeout:     handlerTimeoutSeam,
				connectTimeout: handlerTimeoutSeam,
			}
			elapsed, err := waitBoundedCall(t, tc.name, func() error { return tc.call(h) })
			checkBoundedError(t, tc.name, err, elapsed)
			if !access.deadlineSet.Load() {
				t.Fatal("the on-demand connection request had no deadline")
			}
			if remaining := time.Duration(access.remaining.Load()); remaining > handlerTimeoutSeam {
				t.Fatalf("the connection deadline was %s away, want at most %s", remaining, handlerTimeoutSeam)
			}
		})
	}
}

// TestMismatchRecoversAfterBrokerRestart checks that the session registers once
// the Broker runs a compatible version.
func TestMismatchRecoversAfterBrokerRestart(t *testing.T) {
	sock := peerstest.SocketPath(t)
	var version atomic.Uint32
	version.Store(2)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			v := version.Load()
			if v == localpb.ProtocolVersion {
				return &localpb.HelloResponse{ProtocolVersion: v}, nil
			}
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: versionRejectText,
			})
		},
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
		},
	})

	opts := versionOptions(t, sock)
	h := startRunClient(t, opts)
	versionWaitMismatch(t, h.cs)

	version.Store(localpb.ProtocolVersion)
	srv.Restart()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	conn, err := srv.NextAgent(ctx)
	if err != nil {
		t.Fatalf("the MCP server did not register after the Broker restarted: %v", err)
	}
	if err := conn.Complete("agent-1", "me@b", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)
}

// TestPublishUnavailableEmbeddedFailed checks the state recorded for a failed
// embedded startup.
func TestPublishUnavailableEmbeddedFailed(t *testing.T) {
	const detail = "the embedded Broker did not start: the persistence directory is in use"
	ctrl := &registrationController{st: &statusStore{}}
	ctrl.publishUnavailable(&localclient.Unavailable{
		Phase:  localclient.PhaseEmbeddedFailed,
		Detail: detail,
	})
	st := ctrl.st.Get()
	if st.Phase != PhaseEmbeddedFailed || st.Detail != detail || st.Remedy != "" {
		t.Fatalf("status = %+v, want the embedded failure with its detail and no remedy", st)
	}
}

// TestRegistrationUnusableAfterEndKeepsPhase checks that an unusable identity
// event after the session ended changes nothing.
func TestRegistrationUnusableAfterEndKeepsPhase(t *testing.T) {
	ctrl := &registrationController{
		log: runTestLogger(),
		st:  &statusStore{},
	}
	ctrl.endSession(PhaseSessionEnded)
	ctrl.onIdentityEvent(identityEvent{kind: identityUnusable, phase: PhaseNameUnusable, detail: `contains "@"`})
	if got := ctrl.st.Get().Phase; got != PhaseSessionEnded {
		t.Fatalf("phase = %v, want %v", got, PhaseSessionEnded)
	}
}

// TestRegistrationAwaitRegistration checks that the wait ends as soon as the
// registration attempt has an outcome, long before its own limit.
func TestRegistrationAwaitRegistration(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec("test sent no session id with this tool call"))

	ctrl, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	waited := make(chan struct{})
	go func() {
		// The limit is far above the bound this test allows, so returning proves
		// the completion woke the wait rather than the limit.
		ctrl.awaitRegistration(context.Background(), time.Hour)
		close(waited)
	}()
	conn := runNextAgent(t, srv)
	if err := conn.Complete("agent-1", "test-agent@hostA", false); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case <-waited:
	case <-time.After(eventTimeout):
		t.Fatal("awaitRegistration did not return after the registration completed")
	}
}

// TestRegistrationAwaitRegistrationCancelled checks that a cancelled call
// context ends the wait at once, long before its own limit.
func TestRegistrationAwaitRegistrationCancelled(t *testing.T) {
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	set := newTestRegistrationSet(t, srv, callIdentityControllerSpec("test sent no session id with this tool call"))

	ctrl, err := set.resolve(identity{name: "test-agent", stableID: "test:s1"})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	ctrl.awaitRegistration(ctx, time.Hour)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("awaitRegistration on a cancelled context returned after %s, want at once", elapsed)
	}
}

// TestRegistrationUnusableNameAndRenameBackSessionBound checks that a
// session-bound agent whose name becomes unusable registers again after the
// rename with no Topics of its own, its last session report and the held
// memory, also when the Broker restarts in between.
func TestRegistrationUnusableNameAndRenameBackSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "sess-rename"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil
	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	checkSessionReport(t, registrationOf(conn.First).GetSession(), f, "sess-rename", "")
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	memory := sessionValueMsg("sess-rename", "api-worker", sessionTopicMsg("t1", false, ""))
	sendSessionValueAndWait(t, conn, f, "sess-rename", memory)

	f.Rename("a@b")
	waitConnDone(t, conn, "unusable name")
	res := callTool(t, h.cs, "list_agents", nil)
	if !res.IsError || !strings.Contains(textContent(t, res), `the session name contains "@"`) {
		t.Fatalf("list_agents with an unusable name = %q, want the name rule", textContent(t, res))
	}

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)
	f.Rename("API Worker")
	conn2 := runNextAgent(t, srv)
	reg := registrationOf(conn2.First)
	report := reg.GetSession()
	checkSessionReport(t, report, f, "sess-rename", "")
	checkSessionMemory(t, report.GetMemory(), "sess-rename", sessionTopicMsg("t1", false, ""))
	if err := conn2.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete after rename: %v", err)
	}
	runWaitRegistered(t, h.cs)
	waitNoJoinTopicFor(t, srv, 0, 200*time.Millisecond)
}

// TestRegistrationSessionParkedAndUnparkedSessionBound checks that a parked
// session-bound agent unregisters and registers again when the mark clears with
// its last report and held memory, also when the Broker restarts in between.
func TestRegistrationSessionParkedAndUnparkedSessionBound(t *testing.T) {
	sock := peerstest.SocketPath(t)
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [team]\n")
	f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "sess-park"})
	env := map[string]string{
		"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
		"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
	}
	opts := runTestOptions(t, env)
	opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
	opts.getwd = func() (string, error) { return dir, nil }
	opts.defaultTopics = nil
	handlers := peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{SelfAddress: "api-worker@hostA"}, nil
		},
	}
	srv := peerstest.Start(t, sock, handlers)
	h := startRunClient(t, opts)

	conn := runNextAgent(t, srv)
	first := registrationOf(conn.First)
	checkSessionReport(t, first.GetSession(), f, "sess-park", "")
	if err := conn.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	runWaitRegistered(t, h.cs)

	value := sessionValueMsg("sess-park", "api-worker",
		sessionTopicMsg("team", false, ""),
		sessionTopicMsg("x", true, "d"),
	)
	sendSessionValueAndWait(t, conn, f, "sess-park", value)

	f.SetParkedJobID("8705e2bf")
	waitConnDone(t, conn, "parked session")
	res := callTool(t, h.cs, "list_agents", nil)
	if !res.IsError || !strings.Contains(textContent(t, res), textSessionParked) {
		t.Fatalf("list_agents while parked = %q, want %q", textContent(t, res), textSessionParked)
	}

	srv.Stop()
	srv = peerstest.Start(t, sock, handlers)
	f.ClearParkedJobID()
	conn2 := runNextAgent(t, srv)
	reg := registrationOf(conn2.First)
	if reg.GetName() != first.GetName() || reg.GetStableId() != first.GetStableId() || reg.GetInboxSocketPath() != first.GetInboxSocketPath() {
		t.Fatalf("re-registration = {%q, %q, %q}, want {%q, %q, %q}", reg.GetName(), reg.GetStableId(), reg.GetInboxSocketPath(),
			first.GetName(), first.GetStableId(), first.GetInboxSocketPath())
	}
	report := reg.GetSession()
	checkSessionReport(t, report, f, "sess-park", "")
	checkSessionMemory(t, report.GetMemory(), "sess-park",
		sessionTopicMsg("team", false, ""), sessionTopicMsg("x", true, "d"))
	if err := conn2.Complete("agent-1", "api-worker@hostA", true); err != nil {
		t.Fatalf("Complete after clearing the parked mark: %v", err)
	}
	runWaitRegistered(t, h.cs)
	waitNoJoinTopicFor(t, srv, 0, 200*time.Millisecond)
}

// TestRegistrationContinuedInScan checks that the continued-in scan runs once
// per process, before the first Registration, only when the first record
// carries jobId, and that the id leaves the report once the session id changes.
func TestRegistrationContinuedInScan(t *testing.T) {
	t.Run("first record with jobId", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		configDir := filepath.Join(t.TempDir(), ".claude")
		f := fakesession.New(t, fakesession.Options{
			Name:      "API Worker",
			Status:    "idle",
			ConfigDir: configDir,
			SessionID: "S2",
			JobID:     "job-1",
		})
		f.AppendContinuedIn("proj", "S1", "S2", time.Now().Add(-time.Second))
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)

		conn := runNextAgent(t, srv)
		report := registrationOf(conn.First).GetSession()
		checkSessionReport(t, report, f, "S2", "S1")
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.AppendContinuedIn("proj", "S4", "S3", time.Now())
		f.SetSessionID("S3")
		reports := waitSessionReports(t, conn, 2)
		changed := reports[len(reports)-1]
		if got := changed.GetSessionId(); got != "S3" {
			t.Errorf("session report session id = %q, want S3", got)
		}
		if got := changed.GetContinuedFrom(); got != "" {
			t.Errorf("session report continued_from = %q, want empty after the session id changed", got)
		}
	})

	t.Run("first record without jobId", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		configDir := filepath.Join(t.TempDir(), ".claude")
		f := fakesession.New(t, fakesession.Options{
			Name:      "API Worker",
			Status:    "idle",
			ConfigDir: configDir,
			SessionID: "S2",
		})
		f.AppendContinuedIn("proj", "S1", "S2", time.Now().Add(-time.Second))
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)

		conn := runNextAgent(t, srv)
		report := registrationOf(conn.First).GetSession()
		checkSessionReport(t, report, f, "S2", "")
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.AppendContinuedIn("proj", "S4", "S3", time.Now())
		f.SetJobID("job-1")
		f.SetSessionID("S3")
		reports := waitSessionReports(t, conn, 2)
		changed := reports[len(reports)-1]
		if got := changed.GetSessionId(); got != "S3" {
			t.Errorf("session report session id = %q, want S3", got)
		}
		if got := changed.GetContinuedFrom(); got != "" {
			t.Errorf("session report continued_from = %q, want empty, because the first record carried no jobId", got)
		}
	})
}

// TestRegistrationUnusableRecordKeepsLastReport checks that a record that
// loses its start time or session id while registered calls no ReportSession,
// and the next Registration after a parked mark carries the last valid report.
func TestRegistrationUnusableRecordKeepsLastReport(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remove func(*fakesession.Fake)
	}{
		{name: "startedAt", remove: func(f *fakesession.Fake) { f.ClearStartedAt() }},
		{name: "sessionId", remove: func(f *fakesession.Fake) { f.ClearSessionID() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sock := peerstest.SocketPath(t)
			f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1"})
			started := f.StartedAt()
			env := map[string]string{
				"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
				"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
			}
			opts := runTestOptions(t, env)
			opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
			handlers := peerstest.Handlers{
				ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
					return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
				},
			}
			srv := peerstest.Start(t, sock, handlers)
			h := startRunClient(t, opts)
			conn := runNextAgent(t, srv)
			checkSessionReport(t, registrationOf(conn.First).GetSession(), f, "s1", "")
			if err := conn.Complete("agent-1", "me@b", true); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			runWaitRegistered(t, h.cs)

			tc.remove(f)
			res := callTool(t, h.cs, "list_agents", nil)
			if res.IsError {
				t.Fatalf("list_agents after an unusable record failed: %s", textContent(t, res))
			}
			if got := len(conn.SessionReports()); got != 1 {
				t.Fatalf("session reports after an unusable record = %d, want 1", got)
			}

			f.SetParkedJobID("job-1")
			waitConnDone(t, conn, "parked after an unusable record")
			f.ClearParkedJobID()
			conn2 := runNextAgent(t, srv)
			report := registrationOf(conn2.First).GetSession()
			if report == nil {
				t.Fatal("the rebuilt agent carries no session report")
			}
			if report.GetSessionId() != "s1" || report.GetStartedAtMs() != started.UnixMilli() || report.GetPid() != uint32(f.PID()) {
				t.Fatalf("re-registration report = {pid %d started %d session %q}, want {%d %d s1}",
					report.GetPid(), report.GetStartedAtMs(), report.GetSessionId(), f.PID(), started.UnixMilli())
			}
			if err := conn2.Complete("agent-1", "me@b", true); err != nil {
				t.Fatalf("Complete after clearing parked: %v", err)
			}
			runWaitRegistered(t, h.cs)
		})
	}
}

// TestRegistrationKindKeptAcrossUnusableRecord checks that a record that gains
// or loses sessionId or startedAt while the name is not usable or the record
// is parked leaves the kind the process had and, for a session-bound agent, its
// last valid report; a plain agent that gains them still reports no session.
func TestRegistrationKindKeptAcrossUnusableRecord(t *testing.T) {
	t.Run("session-bound loses startedAt while name unusable", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1"})
		started := f.StartedAt()
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.Rename("a@b")
		waitConnDone(t, conn, "unusable name")
		f.ClearStartedAt()
		f.Rename("API Worker")
		conn2 := runNextAgent(t, srv)
		report := registrationOf(conn2.First).GetSession()
		if report == nil {
			t.Fatal("the rebuilt agent carries no session report")
		}
		if report.GetSessionId() != "s1" || report.GetStartedAtMs() != started.UnixMilli() {
			t.Fatalf("re-registration report = {started %d session %q}, want {%d s1}",
				report.GetStartedAtMs(), report.GetSessionId(), started.UnixMilli())
		}
		if err := conn2.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete after rename back: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("session-bound loses sessionId while parked", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.SetParkedJobID("job-1")
		waitConnDone(t, conn, "parked")
		f.ClearSessionID()
		f.ClearParkedJobID()
		conn2 := runNextAgent(t, srv)
		report := registrationOf(conn2.First).GetSession()
		checkSessionReport(t, report, f, "s1", "")
		if err := conn2.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete after clearing parked: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("plain gains session fields while name unusable", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if report := registrationOf(conn.First).GetSession(); report != nil {
			t.Fatalf("plain registration carries a session report: %v", report)
		}
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.Rename("a@b")
		waitConnDone(t, conn, "unusable name")
		f.SetStartedAt(time.UnixMilli(1766200009000))
		f.SetSessionID("gained-session")
		f.Rename("API Worker")
		conn2 := runNextAgent(t, srv)
		if report := registrationOf(conn2.First).GetSession(); report != nil {
			t.Fatalf("re-registration after gaining session fields carries a session report: %v", report)
		}
		if err := conn2.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete after rename back: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("plain gains startedAt while registered", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", NoStartedAt: true})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.SetStartedAt(time.UnixMilli(1766200009000))
		f.Rename("renamed-plain")
		res := callTool(t, h.cs, "list_agents", nil)
		if res.IsError {
			t.Fatalf("list_agents after the record gained a start time failed: %s", textContent(t, res))
		}
		up := connRecvUntil(t, conn, "name report after the record gained a start time", func(up *localpb.AgentUp) bool {
			return up.GetNameReport() != nil
		})
		if got := up.GetNameReport().GetName(); got != "renamed-plain" {
			t.Errorf("name report = %q, want renamed-plain", got)
		}
		waitNoAgentFrame(t, conn, 100*time.Millisecond)
		if got := len(conn.SessionReports()); got != 0 {
			t.Fatalf("plain agent sent %d session reports, want 0", got)
		}
	})
}

// TestRegistrationSessionReportRefusals checks the states a Broker refusal and
// a local check failure give the session report.
func TestRegistrationSessionReportRefusals(t *testing.T) {
	t.Run("registration invalid_argument refusal retries after backoff", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if report := registrationOf(conn.First).GetSession(); report == nil {
			t.Fatal("the registration carries no session report")
		}
		conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			Message: "another agent of this user id runs this process and session id",
		})
		waitToolError(t, h.cs, "list_agents", "(code: invalid_argument)")
		res := callTool(t, h.cs, "list_agents", nil)
		if text := textContent(t, res); !strings.Contains(text, "another agent of this user id runs this process and session id") {
			t.Fatalf("list_agents error = %q, want the Broker's refusal text", text)
		}

		conn2 := runNextAgent(t, srv)
		if report := registrationOf(conn2.First).GetSession(); report == nil {
			t.Fatal("the retried registration carries no session report")
		}
		if err := conn2.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete after retry: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("session_report invalid_argument refusal retries after backoff", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.SetSessionID("s2")
		waitSessionReports(t, conn, 2)
		conn.Refuse(codes.InvalidArgument, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			Message: "every registration of this agent must report the same process",
		})
		waitToolError(t, h.cs, "list_agents", "every registration of this agent must report the same process")
		conn2 := runNextAgent(t, srv)
		report := registrationOf(conn2.First).GetSession()
		if got := report.GetSessionId(); got != "s2" {
			t.Fatalf("retried registration session id = %q, want s2", got)
		}
		if err := conn2.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete after retry: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("local check failure before registration sends no frame", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: strings.Repeat("s", 257)})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		waitToolError(t, h.cs, "list_agents", "the session id must be 1 to 256 bytes of UTF-8 without control or format characters")
		res := callTool(t, h.cs, "list_agents", nil)
		if text := textContent(t, res); !strings.Contains(text, "(code: invalid_argument)") {
			t.Fatalf("list_agents error = %q, want code invalid_argument", text)
		}
		for _, call := range srv.Calls() {
			if call.Method == "RegisterAgent" {
				t.Fatal("a locally refused session report was sent")
			}
		}

		f.SetSessionID("s-recovered")
		conn := runNextAgent(t, srv)
		if report := registrationOf(conn.First).GetSession(); report == nil {
			t.Fatal("the recovered registration carries no session report")
		}
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete after recovery: %v", err)
		}
		runWaitRegistered(t, h.cs)
	})

	t.Run("ReportSession local check failure leaves the registration", func(t *testing.T) {
		sock := peerstest.SocketPath(t)
		f := fakesession.New(t, fakesession.Options{Name: "API Worker", Status: "idle", SessionID: "s1"})
		env := map[string]string{
			"CLAUDE_CODE_MESSAGING_SOCKET": f.SocketPath(),
			"CLAUDE_CONFIG_DIR":            f.ConfigDir(),
		}
		opts := runTestOptions(t, env)
		opts.target = &localclient.Target{Path: sock, Kind: localclient.KindUser}
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
				return &localpb.ListAgentsResponse{SelfAddress: "me@b"}, nil
			},
		})
		h := startRunClient(t, opts)
		conn := runNextAgent(t, srv)
		if err := conn.Complete("agent-1", "me@b", true); err != nil {
			t.Fatalf("Complete: %v", err)
		}
		runWaitRegistered(t, h.cs)

		f.SetSessionID(strings.Repeat("x", 257))
		res := callTool(t, h.cs, "list_agents", nil)
		if res.IsError {
			t.Fatalf("list_agents after a locally refused ReportSession failed: %s", textContent(t, res))
		}
		if got := len(conn.SessionReports()); got != 1 {
			t.Fatalf("session reports after a locally refused ReportSession = %d, want 1", got)
		}

		f.SetSessionID("s-ok")
		res = callTool(t, h.cs, "list_agents", nil)
		if res.IsError {
			t.Fatalf("list_agents after the session id became valid failed: %s", textContent(t, res))
		}
		reports := waitSessionReports(t, conn, 2)
		if got := reports[len(reports)-1].GetSessionId(); got != "s-ok" {
			t.Fatalf("session report session id = %q, want s-ok", got)
		}
	})
}
