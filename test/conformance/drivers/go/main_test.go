package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// TestMainImportsOnlyTheSDK checks that the driver imports only the public SDK
// packages from this module, its local interface messages for raw_transfer,
// and the shared transfer test support, so it exercises the SDK as a program
// outside the module would.
func TestMainImportsOnlyTheSDK(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "main.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parsing main.go: %v", err)
	}
	allowed := map[string]bool{
		"github.com/wangzw/peers/pkg/peers":                     true,
		"github.com/wangzw/peers/pkg/peers/envelope":            true,
		"github.com/wangzw/peers/pkg/peers/localclient":         true,
		"github.com/wangzw/peers/pkg/peers/localpb":             true,
		"github.com/wangzw/peers/internal/testkit/transfertest": true,
	}
	for _, imp := range file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("reading an import path: %v", err)
		}
		if strings.HasPrefix(path, "github.com/wangzw/peers") && !allowed[path] {
			t.Errorf("main.go imports %q; the driver may import only pkg/peers, pkg/peers/localclient, pkg/peers/envelope, pkg/peers/localpb and internal/testkit/transfertest from this module", path)
		}
	}
}

// TestDriverCommands registers an agent, reads its state and sends, checking
// that every command is answered by exactly one result with its own id.
func TestDriverCommands(t *testing.T) {
	bin := buildDriver(t)
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	d := startDriver(t, bin, sock)

	d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept"})
	agent := nextAgentNamed(t, srv, "worker")
	first := agent.First.GetRegistration()
	if first == nil || first.GetName() != "worker" || first.GetStableId() != "stable-1" {
		t.Fatalf("the registration carried %+v, want name worker and stable id stable-1", first)
	}
	if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	d.expect(func(ev testEvent) bool { return ev.Event == "registered" && ev.Agent == "a" }, 10*time.Second)

	state := d.do(testCommand{Cmd: "state", ID: "state-1"})
	if !state.OK || state.Phase != "registered" || state.Address != "worker@hostA#abc" {
		t.Fatalf("state result = %+v, want ok, registered and the address", state)
	}

	send := d.do(testCommand{Cmd: "send", ID: "send-1", To: "boss@hostB#def", Text: "hi", TimeoutMS: 5000})
	if !send.OK {
		t.Fatalf("send result = %+v, want ok", send)
	}
	var sent *localpb.SendRequest
	for _, call := range srv.Calls() {
		if call.Method == "Send" {
			sent = call.Request.(*localpb.SendRequest)
		}
	}
	if sent == nil || sent.GetToAddress() != "boss@hostB#def" || sent.GetMessage() != "hi" || sent.GetAgentId() != "agent-1" {
		t.Fatalf("the Broker saw %+v, want a send of hi to boss@hostB#def from agent-1", sent)
	}
}

// TestDriverHandlerModes delivers one message through every handler mode and
// checks the message event and the delivery report each produces.
func TestDriverHandlerModes(t *testing.T) {
	tests := []struct {
		mode    string
		outcome localpb.DeliveryOutcome
	}{
		{"accept", localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
		{"refuse", localpb.DeliveryOutcome_DELIVERY_OUTCOME_NOT_ACCEPTED},
		{"uncertain", localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
		{"slow", localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED},
		{"late", localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
		{"raise", localpb.DeliveryOutcome_DELIVERY_OUTCOME_UNCERTAIN},
	}
	for _, tt := range tests {
		t.Run(tt.mode, func(t *testing.T) {
			bin := buildDriver(t)
			sock := peerstest.SocketPath(t)
			srv := peerstest.Start(t, sock, peerstest.Handlers{})
			d := startDriver(t, bin, sock)

			d.do(testCommand{Cmd: "register", ID: "r-" + tt.mode, Name: "worker", StableID: "stable-" + tt.mode, Handler: tt.mode, HandlerMS: 10})
			agent := nextAgentNamed(t, srv, "worker")
			if err := agent.Complete("agent-"+tt.mode, "worker@hostA#abc", false); err != nil {
				t.Fatalf("completing the registration: %v", err)
			}
			d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)

			limit := uint32(5000)
			if tt.mode == "late" {
				limit = 1500
			}
			if err := agent.Deliver(&localpb.Delivery{
				DeliveryId:  1,
				MessageId:   "11111111-1111-1111-1111-111111111111",
				Sender:      "sender@hostB#def",
				Text:        "hi",
				TimeLimitMs: limit,
			}); err != nil {
				t.Fatalf("delivering: %v", err)
			}

			msg := d.expect(func(ev testEvent) bool { return ev.Event == "message" }, 10*time.Second)
			if msg.Handler != tt.mode || msg.From != "sender@hostB#def" || msg.Text != "hi" {
				t.Fatalf("message event = %+v, want handler %q from sender@hostB#def with hi", msg, tt.mode)
			}

			report := nextDeliveryReport(t, agent)
			if report.Outcome != tt.outcome {
				t.Errorf("delivery outcome = %v, want %v", report.Outcome, tt.outcome)
			}
		})
	}
}

// TestDriverFatalAndExit checks the exit statuses: 2 after a fatal event for a
// line the driver cannot parse, and 0 on exit and on end of input.
func TestDriverFatalAndExit(t *testing.T) {
	t.Run("fatal", func(t *testing.T) {
		d := startDriver(t, buildDriver(t), filepath.Join(t.TempDir(), "missing.sock"))
		if _, err := io.WriteString(d.stdin, "this is not json\n"); err != nil {
			t.Fatalf("writing the bad line: %v", err)
		}
		fatal := d.expect(func(ev testEvent) bool { return ev.Event == "fatal" }, 10*time.Second)
		if fatal.Error == "" {
			t.Errorf("the fatal event names no error")
		}
		if code := d.waitExit(t, 10*time.Second); code != 2 {
			t.Errorf("exit status = %d, want 2", code)
		}
	})

	t.Run("exit", func(t *testing.T) {
		d := startDriver(t, buildDriver(t), filepath.Join(t.TempDir(), "missing.sock"))
		d.do(testCommand{Cmd: "exit", ID: "exit-1"})
		if code := d.waitExit(t, 10*time.Second); code != 0 {
			t.Errorf("exit status = %d, want 0", code)
		}
	})

	t.Run("end of input", func(t *testing.T) {
		d := startDriver(t, buildDriver(t), filepath.Join(t.TempDir(), "missing.sock"))
		if err := d.stdin.Close(); err != nil {
			t.Fatalf("closing standard input: %v", err)
		}
		if code := d.waitExit(t, 10*time.Second); code != 0 {
			t.Errorf("exit status = %d, want 0", code)
		}
	})
}

// TestDriverFileStore sends a message through a file store and checks the
// document the driver leaves.
func TestDriverFileStore(t *testing.T) {
	bin := buildDriver(t)
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	d := startDriver(t, bin, sock)
	storePath := filepath.Join(t.TempDir(), "store.json")

	d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Store: "file", StorePath: storePath})
	agent := nextAgentNamed(t, srv, "worker")
	if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)

	if send := d.do(testCommand{Cmd: "send", ID: "send-1", To: "boss@hostB#def", Text: "hello", TimeoutMS: 5000}); !send.OK {
		t.Fatalf("send result = %+v, want ok", send)
	}

	data, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("reading the store document: %v", err)
	}
	var doc testStoreDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding the store document %q: %v", data, err)
	}
	if len(doc.Records) != 1 {
		t.Fatalf("the store holds %d records, want 1: %+v", len(doc.Records), doc)
	}
	want := testStoreRecord{Dir: "outgoing", Peer: "boss@hostB#def", Text: "hello", Result: "sent"}
	got := doc.Records[0]
	if got.Dir != want.Dir || got.Peer != want.Peer || got.Text != want.Text || got.Result != want.Result || got.ID != "" || got.Error != "" {
		t.Errorf("record = %+v, want %+v with an empty id and error", got, want)
	}
	if _, err := time.Parse(time.RFC3339Nano, got.At); err != nil {
		t.Errorf("record time %q is not RFC 3339: %v", got.At, err)
	}
}

// TestDriverDeliveryUnknownForms checks that the driver names the Broker's
// delivery-unknown answer by its code and leaves a delivery unknown the SDK
// produced itself without a sentinel, as the protocol says.
func TestDriverDeliveryUnknownForms(t *testing.T) {
	t.Run("broker", func(t *testing.T) {
		bin := buildDriver(t)
		sock := peerstest.SocketPath(t)
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
				return nil, peerstest.ErrorStatus(codes.Unknown, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN,
					Message: "the Broker could not confirm the message",
				})
			},
		})
		d := startDriver(t, bin, sock)
		registerAndWait(t, d, srv)
		result := d.do(testCommand{Cmd: "send", ID: "send-1", To: "boss@hostB#def", Text: "hi", TimeoutMS: 5000})
		if result.OK || result.Sentinel != "delivery_unknown" {
			t.Errorf("a Broker delivery unknown = %+v, want the delivery_unknown code", result)
		}
		if !strings.HasPrefix(result.Error, "delivery_unknown: ") {
			t.Errorf("the Broker delivery unknown's text = %q, want the code form", result.Error)
		}
	})

	t.Run("local", func(t *testing.T) {
		bin := buildDriver(t)
		sock := peerstest.SocketPath(t)
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			Send: func(ctx context.Context, _ *localpb.SendRequest) (*localpb.SendResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		d := startDriver(t, bin, sock)
		registerAndWait(t, d, srv)
		result := d.do(testCommand{Cmd: "send", ID: "send-1", To: "boss@hostB#def", Text: "hi", TimeoutMS: 100})
		if result.OK || result.Sentinel != "" {
			t.Errorf("an SDK delivery unknown = %+v, want no sentinel", result)
		}
		if !strings.HasPrefix(result.Error, "the send ended without the Broker's answer") {
			t.Errorf("the SDK delivery unknown's text = %q, want the SDK's sentence", result.Error)
		}
	})
}

// registerAndWait registers one agent on the fake Broker and completes it.
func registerAndWait(t *testing.T, d *driverProc, srv *peerstest.Server) {
	t.Helper()
	d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept"})
	agent := nextAgentNamed(t, srv, "worker")
	if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
}

func buildDriver(t *testing.T) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "driver")
	cmd := exec.Command("go", "build", "-trimpath", "-o", out, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building the driver: %v\n%s", err, data)
	}
	return out
}

// testCommand is the input line the test writes.
type testCommand struct {
	Cmd         string   `json:"cmd"`
	ID          string   `json:"id"`
	Agent       string   `json:"agent,omitempty"`
	Name        string   `json:"name,omitempty"`
	StableID    string   `json:"stable_id,omitempty"`
	Topics      []string `json:"topics,omitempty"`
	Handler     string   `json:"handler,omitempty"`
	HandlerMS   int      `json:"handler_ms,omitempty"`
	Store       string   `json:"store,omitempty"`
	StorePath   string   `json:"store_path,omitempty"`
	To          string   `json:"to,omitempty"`
	Text        string   `json:"text,omitempty"`
	TimeoutMS   int      `json:"timeout_ms,omitempty"`
	FileHandler string   `json:"file_handler,omitempty"`
	Path        string   `json:"path,omitempty"`
	Note        string   `json:"note,omitempty"`
	OfferID     string   `json:"offer_id,omitempty"`
	Peer        string   `json:"peer,omitempty"`
	Plan        string   `json:"plan,omitempty"`
	DropAfter   int64    `json:"drop_after,omitempty"`
	PauseMS     int      `json:"pause_ms,omitempty"`

	Session       *sessionReportJSON `json:"session,omitempty"`
	SessionMemory *sessionValueJSON  `json:"session_memory,omitempty"`
}

// testEvent is the part of an output line the test reads.
type testEvent struct {
	Event                 string             `json:"event"`
	ID                    string             `json:"id"`
	OK                    bool               `json:"ok"`
	Sentinel              string             `json:"sentinel"`
	Error                 string             `json:"error"`
	Agent                 string             `json:"agent"`
	Phase                 string             `json:"phase"`
	Address               string             `json:"address"`
	SenderField           string             `json:"sender_field"`
	Self                  string             `json:"self"`
	SelfUnique            string             `json:"self_unique"`
	SelfSender            string             `json:"self_sender"`
	First                 bool               `json:"first"`
	AutoJoin              bool               `json:"auto_join"`
	SessionScanIntervalMS *int64             `json:"session_scan_interval_ms"`
	SessionID             string             `json:"session_id"`
	UpdatedAtMS           *int64             `json:"updated_at_ms"`
	Topics                json.RawMessage    `json:"topics"`
	Memory                json.RawMessage    `json:"memory"`
	Handler               string             `json:"handler"`
	From                  string             `json:"from"`
	Text                  string             `json:"text"`
	MessageID             string             `json:"message_id"`
	OfferID               string             `json:"offer_id"`
	Delivery              string             `json:"delivery"`
	Directory             string             `json:"directory"`
	Kind                  string             `json:"kind"`
	Peer                  string             `json:"peer"`
	Name                  string             `json:"name"`
	SHA256                string             `json:"sha256"`
	Size                  int64              `json:"size"`
	Bytes                 int64              `json:"bytes"`
	State                 string             `json:"state"`
	Reason                string             `json:"reason"`
	LocalPath             string             `json:"local_path"`
	SecurityWarning       bool               `json:"security_warning"`
	Notice                string             `json:"notice"`
	Incoming              []testTransferInfo `json:"incoming"`
	Outgoing              []testTransferInfo `json:"outgoing"`
}

type testTransferInfo struct {
	OfferID         string `json:"offer_id"`
	Peer            string `json:"peer"`
	Name            string `json:"name"`
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	Bytes           int64  `json:"bytes"`
	State           string `json:"state"`
	Reason          string `json:"reason"`
	LocalPath       string `json:"local_path"`
	SecurityWarning bool   `json:"security_warning"`
}

func (e testEvent) String() string {
	data, _ := json.Marshal(e)
	return string(data)
}

type testStoreDocument struct {
	Records    []testStoreRecord `json:"records"`
	TopicCalls *int64            `json:"topic_calls"`
}

type testStoreRecord struct {
	Dir    string `json:"dir"`
	At     string `json:"at"`
	ID     string `json:"id"`
	Peer   string `json:"peer"`
	Text   string `json:"text"`
	Result string `json:"result"`
	Error  string `json:"error"`
}

// driverProc is one running driver process with its output collected.
type driverProc struct {
	t     *testing.T
	bin   string
	stdin io.WriteCloser

	mu       sync.Mutex
	events   []testEvent
	raws     []string
	results  map[string]testEvent
	readErr  error
	exited   bool
	exitCode int
}

func startDriver(t *testing.T, bin, socket string) *driverProc {
	t.Helper()
	return startDriverWith(t, bin, nil, "--socket", socket)
}

// startDriverForward starts the driver with --forward target and TMPDIR dir.
func startDriverForward(t *testing.T, bin, target, dir string) *driverProc {
	t.Helper()
	return startDriverWith(t, bin, []string{"TMPDIR=" + dir}, "--forward", target)
}

// envWith returns the process environment with extra entries replacing any
// entry of the same name.
func envWith(extra ...string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		drop := false
		for _, add := range extra {
			key, _, _ := strings.Cut(add, "=")
			if strings.HasPrefix(kv, key+"=") {
				drop = true
				break
			}
		}
		if !drop {
			out = append(out, kv)
		}
	}
	return append(out, extra...)
}

func startDriverWith(t *testing.T, bin string, extraEnv []string, args ...string) *driverProc {
	t.Helper()
	cmd := exec.Command(bin, args...)
	if len(extraEnv) > 0 {
		cmd.Env = envWith(extraEnv...)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("opening the driver's standard input: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("opening the driver's standard output: %v", err)
	}
	stderr := &strings.Builder{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the driver: %v", err)
	}
	p := &driverProc{t: t, bin: bin, stdin: stdin, results: map[string]testEvent{}}
	t.Cleanup(func() {
		_ = stdin.Close()
		if !p.waitFor(p.finished, 5*time.Second) {
			_ = cmd.Process.Kill()
			p.waitFor(p.finished, 5*time.Second)
		}
		if t.Failed() {
			t.Logf("driver stderr:\n%s", stderr.String())
			t.Logf("driver events:\n%s", p.log())
		}
	})

	go p.read(stdout)
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.exited = true
		if err != nil {
			if exitErr, ok := err.(*exec.ExitError); ok {
				p.exitCode = exitErr.ExitCode()
			} else {
				p.exitCode = -1
			}
		}
		p.mu.Unlock()
	}()
	return p
}

func (p *driverProc) finished() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exited
}

func (p *driverProc) read(stdout io.Reader) {
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for scanner.Scan() {
		line := append([]byte(nil), scanner.Bytes()...)
		var ev testEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			p.mu.Lock()
			p.readErr = err
			p.mu.Unlock()
			return
		}
		p.mu.Lock()
		p.events = append(p.events, ev)
		p.raws = append(p.raws, string(line))
		if ev.Event == "result" {
			p.results[ev.ID] = ev
		}
		p.mu.Unlock()
	}
}

// rawEvent returns the raw JSON line of the first event matching pred.
func (p *driverProc) rawEvent(pred func(testEvent) bool) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, ev := range p.events {
		if pred(ev) {
			return p.raws[i]
		}
	}
	return ""
}

// log returns the events received so far, one per line.
func (p *driverProc) log() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	lines := make([]string, len(p.events))
	for i, ev := range p.events {
		lines[i] = ev.String()
	}
	return strings.Join(lines, "\n")
}

func (p *driverProc) do(c testCommand) testEvent {
	p.t.Helper()
	data, err := json.Marshal(c)
	if err != nil {
		p.t.Fatalf("marshalling %q: %v", c.Cmd, err)
	}
	if _, err := p.stdin.Write(append(data, '\n')); err != nil {
		p.t.Fatalf("writing %q: %v", c.Cmd, err)
	}
	return p.waitResult(c.ID, 30*time.Second)
}

func (p *driverProc) waitResult(id string, timeout time.Duration) testEvent {
	p.t.Helper()
	var result testEvent
	p.waitFor(func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.readErr != nil {
			return true
		}
		ev, ok := p.results[id]
		result = ev
		return ok || p.exited
	}, timeout)
	p.mu.Lock()
	readErr := p.readErr
	p.mu.Unlock()
	if readErr != nil {
		p.t.Fatalf("the driver wrote a line that is not a JSON object: %v\n%s", readErr, p.log())
	}
	if result.Event != "result" || result.ID != id {
		p.t.Fatalf("no result for command %q; events:\n%s", id, p.log())
	}
	return result
}

func (p *driverProc) expect(pred func(testEvent) bool, timeout time.Duration) testEvent {
	p.t.Helper()
	var found testEvent
	ok := p.waitFor(func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, ev := range p.events {
			if pred(ev) {
				found = ev
				return true
			}
		}
		return false
	}, timeout)
	if !ok {
		p.t.Fatalf("the expected event did not arrive within %s; events:\n%s", timeout, p.log())
	}
	return found
}

// waitFor polls cond until it is true or the timeout passes.
func (p *driverProc) waitFor(cond func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (p *driverProc) waitExit(t *testing.T, timeout time.Duration) int {
	t.Helper()
	if !p.waitFor(p.finished, timeout) {
		t.Fatalf("the driver did not exit within %s", timeout)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exitCode
}

// nextAgentNamed waits for the next RegisterAgent stream whose registration
// names name.
func nextAgentNamed(t *testing.T, srv *peerstest.Server, name string) *peerstest.AgentConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for {
		agent, err := srv.NextAgent(ctx)
		if err != nil {
			t.Fatalf("waiting for the registration of %q: %v", name, err)
		}
		if reg := agent.First.GetRegistration(); reg != nil && reg.GetName() == name {
			return agent
		}
	}
}

// nextDeliveryReport reads frames from the agent stream until the delivery
// report arrives.
func nextDeliveryReport(t *testing.T, agent *peerstest.AgentConn) *localpb.DeliveryReport {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for {
		up, err := agent.Recv(ctx)
		if err != nil {
			t.Fatalf("waiting for the delivery report: %v", err)
		}
		if report := up.GetDeliveryReport(); report != nil {
			return report
		}
	}
}

// TestDriverRefusesUnknownStore checks that a store the protocol does not name
// fails the command instead of registering.
func TestDriverRefusesUnknownStore(t *testing.T) {
	d := startDriver(t, buildDriver(t), filepath.Join(t.TempDir(), "missing.sock"))
	result := d.do(testCommand{Cmd: "register", ID: "r1", Name: "worker", StableID: "sid", Store: "bogus"})
	if result.OK || !strings.Contains(result.Error, "unknown store") {
		t.Errorf("result = %+v, want a refusal naming the store", result)
	}
}

// TestDriverCheckName checks that a name refusal carries the invalid_name
// sentinel and envelope's text.
func TestDriverCheckName(t *testing.T) {
	d := startDriver(t, buildDriver(t), filepath.Join(t.TempDir(), "missing.sock"))
	result := d.do(testCommand{Cmd: "check_name", ID: "c1", Name: "Bad Name"})
	if result.OK || result.Sentinel != "invalid_name" || !strings.Contains(result.Error, "the name ") {
		t.Errorf("result = %+v, want invalid_name and the name rule's text", result)
	}
}

// sendRecorder collects the file messages the fake Broker's Send receives.
type sendRecorder struct {
	mu    sync.Mutex
	calls []*localpb.SendRequest
}

func (r *sendRecorder) add(req *localpb.SendRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, req)
}

func (r *sendRecorder) waitFile(t *testing.T, timeout time.Duration, what string, match func(*localpb.FileMessage) bool) *localpb.FileMessage {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r.mu.Lock()
		for _, req := range r.calls {
			if fm := req.GetFile(); fm != nil && match(fm) {
				r.mu.Unlock()
				return fm
			}
		}
		r.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatalf("the Broker saw no %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// testOffer builds a valid incoming inline offer of five bytes.
func testOffer(offerID string) *localpb.FileMessage {
	content := []byte("hello")
	sum := sha256.Sum256(content)
	return &localpb.FileMessage{
		OfferId: offerID,
		Kind: &localpb.FileMessage_Offer{Offer: &localpb.FileOffer{
			Path:        "/tmp/driver-offer/report.txt",
			RealPath:    "/tmp/driver-offer/report.txt",
			Name:        "report.txt",
			PathType:    "file",
			Size:        uint64(len(content)),
			Sha256:      hex.EncodeToString(sum[:]),
			Mode:        0o600,
			Owner:       &localpb.FileOwner{Uid: uint32(os.Geteuid())},
			Modified:    "2026-12-14T00:00:00Z",
			Delivery:    "inline",
			ExpiresInMs: 1_800_000,
			MediaType:   "text/plain",
		}},
	}
}

func deliverTestOffer(t *testing.T, agent *peerstest.AgentConn, deliveryID uint64, messageID, offerID string) {
	t.Helper()
	if err := agent.Deliver(&localpb.Delivery{
		DeliveryId:          deliveryID,
		MessageId:           messageID,
		Sender:              "sender@hostA",
		TimeLimitMs:         30_000,
		File:                testOffer(offerID),
		SenderUniqueAddress: peerstest.UniqueAddress("sender", "driver-sender"),
		SenderAllowed:       true,
	}); err != nil {
		t.Fatalf("delivering the offer: %v", err)
	}
}

// TestDriverFileCommandsMappingChecks runs send_file, transfers,
// cancel_transfer, accept_file, decline_file and the file_handler modes
// against a fake Broker, checking the answer and the file message each sends.
func TestDriverFileCommandsMapping(t *testing.T) {
	bin := buildDriver(t)
	sock := peerstest.SocketPath(t)
	policy := peerstest.DefaultFilePolicy()
	policy.NoWriteDirs = nil
	policy.NeverSend = nil
	policy.ReceiveDir = filepath.Join(t.TempDir(), "inbox")
	rec := &sendRecorder{}
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		GetFilePolicy:   peerstest.FilePolicyAnswer(policy),
		ReportFileEvent: peerstest.FileEventAnswer(),
		Send: func(_ context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
			rec.add(req)
			return &localpb.SendResponse{}, nil
		},
		Transfer: peerstest.TransferSplice(),
	})
	d := startDriver(t, bin, sock)
	senderUnique := peerstest.UniqueAddress("sender", "driver-sender")

	content := []byte("hello file")
	sum := sha256.Sum256(content)
	source := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(source, content, 0o600); err != nil {
		t.Fatalf("writing the source file: %v", err)
	}

	d.do(testCommand{Cmd: "register", ID: "register", Name: "sender", StableID: "sender-1", Handler: "accept", FileHandler: "record"})
	agent := nextAgentNamed(t, srv, "sender")
	if err := agent.CompleteAt("agent-sender", senderUnique, false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
	if r := d.do(testCommand{Cmd: "wait_registered", ID: "wait", TimeoutMS: 10000}); !r.OK {
		t.Fatalf("wait_registered = %+v, want ok", r)
	}

	sent := d.do(testCommand{Cmd: "send_file", ID: "send-file", To: "boss@hostB#def", Path: source, Note: "the note", TimeoutMS: 10000})
	if !sent.OK || sent.OfferID == "" || sent.Delivery != "inline" || sent.Size != int64(len(content)) || sent.State != "hashing" {
		t.Fatalf("send_file = %+v, want ok with the offer id, inline delivery, size and hashing state", sent)
	}
	offerSent := d.expect(func(ev testEvent) bool { return ev.Event == "file" && ev.Kind == "offer_sent" }, 10*time.Second)
	if offerSent.Agent != "a" || offerSent.OfferID != sent.OfferID || offerSent.Peer != "boss@hostB#def" ||
		offerSent.Name != "report.txt" || offerSent.SHA256 != hex.EncodeToString(sum[:]) ||
		offerSent.Size != int64(len(content)) || offerSent.State != "offered" ||
		!strings.Contains(offerSent.Notice, "file transfer: this agent's offer was sent;") {
		t.Errorf("offer_sent event = %+v, want the offer's fields and its notice", offerSent)
	}
	offerFile := rec.waitFile(t, 10*time.Second, "offer", func(fm *localpb.FileMessage) bool {
		return fm.GetOfferId() == sent.OfferID && fm.GetOffer() != nil
	})
	offer := offerFile.GetOffer()
	if offer.GetPath() != source || offer.GetName() != "report.txt" || offer.GetNote() != "the note" ||
		offer.GetDelivery() != "inline" || offer.GetSize() != uint64(len(content)) ||
		offer.GetSha256() != hex.EncodeToString(sum[:]) || offer.GetMode() != 0o600 ||
		offer.GetMediaType() != "text/plain" || offer.GetOwner().GetUid() != uint32(os.Geteuid()) {
		t.Errorf("the offer sent to the Broker = %+v, want the file's values", offer)
	}

	transfers := d.do(testCommand{Cmd: "transfers", ID: "transfers"})
	if !transfers.OK || len(transfers.Incoming) != 0 || len(transfers.Outgoing) != 1 {
		t.Fatalf("transfers = %+v, want one outgoing transfer", transfers)
	}
	out := transfers.Outgoing[0]
	if out.OfferID != sent.OfferID || out.Peer != "boss@hostB#def" || out.Name != "report.txt" ||
		out.SHA256 != hex.EncodeToString(sum[:]) || out.Size != int64(len(content)) ||
		out.State != "offered" || out.Reason != "" || out.LocalPath != "" || out.SecurityWarning {
		t.Errorf("outgoing transfer = %+v, want the offered transfer's fields", out)
	}

	if r := d.do(testCommand{Cmd: "cancel_transfer", ID: "cancel", OfferID: sent.OfferID, TimeoutMS: 10000}); !r.OK {
		t.Fatalf("cancel_transfer = %+v, want ok", r)
	}
	rec.waitFile(t, 10*time.Second, "cancelled result", func(fm *localpb.FileMessage) bool {
		return fm.GetOfferId() == sent.OfferID && fm.GetResult().GetOutcome() == "cancelled"
	})
	cancelled := d.expect(func(ev testEvent) bool {
		return ev.Event == "file" && ev.Kind == "cancelled" && ev.OfferID == sent.OfferID
	}, 10*time.Second)
	if cancelled.State != "cancelled" || cancelled.Reason != "cancelled" {
		t.Errorf("cancelled event = %+v, want state and reason cancelled", cancelled)
	}

	// An incoming offer reaches the record handler, and accept_file sends the accept.
	offerID := "11111111-1111-4111-8111-111111111111"
	deliverTestOffer(t, agent, 1, "00000000-0000-4000-8000-000000000001", offerID)
	offered := d.expect(func(ev testEvent) bool { return ev.Event == "file" && ev.Kind == "offered" && ev.OfferID == offerID }, 10*time.Second)
	if offered.Agent != "a" || offered.Peer != senderUnique || offered.Name != "report.txt" ||
		offered.Size != 5 || offered.State != "offered" ||
		!strings.Contains(offered.Notice, "file transfer: the other agent offers a file;") ||
		!strings.Contains(offered.Notice, `"event":"offered"`) {
		t.Errorf("offered event = %+v, want the offer's fields and its notice", offered)
	}
	accepted := d.do(testCommand{Cmd: "accept_file", ID: "accept", OfferID: offerID, TimeoutMS: 10000})
	if !accepted.OK || accepted.Directory != policy.ReceiveDir {
		t.Fatalf("accept_file = %+v, want ok and the receiving directory %q", accepted, policy.ReceiveDir)
	}
	acceptFile := rec.waitFile(t, 10*time.Second, "accept", func(fm *localpb.FileMessage) bool {
		return fm.GetOfferId() == offerID && fm.GetAccept() != nil
	})
	if len(acceptFile.GetAccept().GetToken()) != 32 {
		t.Errorf("accept token = %d bytes, want 32", len(acceptFile.GetAccept().GetToken()))
	}
	afterAccept := d.do(testCommand{Cmd: "transfers", ID: "transfers-after-accept"})
	if len(afterAccept.Incoming) != 1 || afterAccept.Incoming[0].OfferID != offerID || afterAccept.Incoming[0].State != "accepted" {
		t.Errorf("incoming transfers after accept_file = %+v, want the offer accepted", afterAccept.Incoming)
	}

	// Decline carries the note and ends the transfer declined.
	declineID := "22222222-2222-4222-8222-222222222222"
	deliverTestOffer(t, agent, 2, "00000000-0000-4000-8000-000000000002", declineID)
	d.expect(func(ev testEvent) bool { return ev.Event == "file" && ev.Kind == "offered" && ev.OfferID == declineID }, 10*time.Second)
	if r := d.do(testCommand{Cmd: "decline_file", ID: "decline", OfferID: declineID, Note: "no thanks", TimeoutMS: 10000}); !r.OK {
		t.Fatalf("decline_file = %+v, want ok", r)
	}
	declineFile := rec.waitFile(t, 10*time.Second, "decline", func(fm *localpb.FileMessage) bool {
		return fm.GetOfferId() == declineID && fm.GetDecline() != nil
	})
	if declineFile.GetDecline().GetReason() != "declined" || declineFile.GetDecline().GetNote() != "no thanks" {
		t.Errorf("decline = %+v, want declined with the note", declineFile.GetDecline())
	}
	afterDecline := d.do(testCommand{Cmd: "transfers", ID: "transfers-after-decline"})
	declinedEntry := -1
	for i, entry := range afterDecline.Incoming {
		if entry.OfferID == declineID {
			declinedEntry = i
		}
	}
	if declinedEntry < 0 || afterDecline.Incoming[declinedEntry].State != "declined" || afterDecline.Incoming[declinedEntry].Reason != "declined" {
		t.Errorf("incoming transfers after decline_file = %+v, want the offer declined with reason declined", afterDecline.Incoming)
	}

	// raw_transfer refuses a file that does not exist.
	missing := d.do(testCommand{Cmd: "raw_transfer", ID: "raw-missing", OfferID: "33333333-3333-4333-8333-333333333333",
		Peer: senderUnique, Path: filepath.Join(t.TempDir(), "missing.bin"), Plan: "honest"})
	if missing.OK || !strings.Contains(missing.Error, "no such file") {
		t.Errorf("raw_transfer on a missing file = %+v, want a read refusal", missing)
	}

	// A program without a file handler declines every offer not_supported.
	none := startDriver(t, bin, sock)
	none.do(testCommand{Cmd: "register", ID: "register", Name: "nohandler", StableID: "nohandler-1", Handler: "accept", FileHandler: "none"})
	noneAgent := nextAgentNamed(t, srv, "nohandler")
	if err := noneAgent.CompleteAt("agent-none", peerstest.UniqueAddress("nohandler", "driver-none"), false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	none.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
	if r := none.do(testCommand{Cmd: "wait_registered", ID: "wait", TimeoutMS: 10000}); !r.OK {
		t.Fatalf("wait_registered = %+v, want ok", r)
	}
	noneID := "44444444-4444-4444-8444-444444444444"
	deliverTestOffer(t, noneAgent, 1, "00000000-0000-4000-8000-000000000003", noneID)
	noneDecline := rec.waitFile(t, 10*time.Second, "not_supported decline", func(fm *localpb.FileMessage) bool {
		return fm.GetOfferId() == noneID && fm.GetDecline() != nil
	})
	if noneDecline.GetDecline().GetReason() != "not_supported" {
		t.Errorf("decline without a file handler = %+v, want reason not_supported", noneDecline.GetDecline())
	}
	none.mu.Lock()
	noneEvents := append([]testEvent(nil), none.events...)
	none.mu.Unlock()
	for _, ev := range noneEvents {
		if ev.Event == "file" {
			t.Errorf("a program with file_handler none wrote a file event %+v", ev)
		}
	}

	// A program with the accept file handler writes the offered event and
	// accepts the offer without an accept_file command.
	accept := startDriver(t, bin, sock)
	accept.do(testCommand{Cmd: "register", ID: "register", Name: "accepter", StableID: "accepter-1", Handler: "accept", FileHandler: "accept"})
	acceptAgent := nextAgentNamed(t, srv, "accepter")
	if err := acceptAgent.CompleteAt("agent-accept", peerstest.UniqueAddress("accepter", "driver-accept"), false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	accept.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
	if r := accept.do(testCommand{Cmd: "wait_registered", ID: "wait", TimeoutMS: 10000}); !r.OK {
		t.Fatalf("wait_registered = %+v, want ok", r)
	}
	acceptID := "55555555-5555-4555-8555-555555555555"
	deliverTestOffer(t, acceptAgent, 1, "00000000-0000-4000-8000-000000000004", acceptID)
	acceptOffered := accept.expect(func(ev testEvent) bool {
		return ev.Event == "file" && ev.Kind == "offered" && ev.OfferID == acceptID
	}, 10*time.Second)
	if acceptOffered.Agent != "a" || acceptOffered.Peer != senderUnique || acceptOffered.Name != "report.txt" ||
		acceptOffered.Size != 5 || acceptOffered.State != "offered" ||
		!strings.Contains(acceptOffered.Notice, "file transfer: the other agent offers a file;") ||
		!strings.Contains(acceptOffered.Notice, `"event":"offered"`) {
		t.Errorf("offered event = %+v, want the offer's fields and its notice", acceptOffered)
	}
	autoAccept := rec.waitFile(t, 10*time.Second, "automatic accept", func(fm *localpb.FileMessage) bool {
		return fm.GetOfferId() == acceptID && fm.GetAccept() != nil
	})
	if len(autoAccept.GetAccept().GetToken()) != 32 {
		t.Errorf("accept token = %d bytes, want 32", len(autoAccept.GetAccept().GetToken()))
	}
}

// TestDriverRawTransferRefusals checks the argument refusals that happen
// before raw_transfer reaches the Broker.
func TestDriverRawTransferRefusals(t *testing.T) {
	d := startDriver(t, buildDriver(t), filepath.Join(t.TempDir(), "missing.sock"))
	const offerID = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
	tests := []struct {
		name string
		cmd  testCommand
		want string
	}{
		{"unknown plan", testCommand{Cmd: "raw_transfer", ID: "r1", OfferID: offerID, Peer: "peer@hostB", Path: "/work/x", Plan: "bogus"}, "unknown plan"},
		{"missing offer", testCommand{Cmd: "raw_transfer", ID: "r2", Peer: "peer@hostB", Path: "/work/x", Plan: "honest"}, "offer_id"},
		{"missing path", testCommand{Cmd: "raw_transfer", ID: "r3", OfferID: offerID, Peer: "peer@hostB", Plan: "honest"}, "path"},
		{"missing peer", testCommand{Cmd: "raw_transfer", ID: "r4", OfferID: offerID, Path: "/work/x", Plan: "honest"}, "peer"},
	}
	for _, tt := range tests {
		result := d.do(tt.cmd)
		if result.OK || !strings.Contains(result.Error, tt.want) {
			t.Errorf("%s = %+v, want a refusal naming %q", tt.name, result, tt.want)
		}
	}
}

// TestWaitRawAck checks that waiting for an Ack that does not arrive or whose
// stream ends short of it is an error, never a silent return, and that an Ack
// recorded before the stream ended is accepted.
func TestWaitRawAck(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		w := &rawWatch{done: make(chan struct{})}
		if err := waitRawAck(w, 4<<20, context.Background(), 20*time.Millisecond); err == nil {
			t.Error("waitRawAck returned no error when the Ack did not arrive")
		}
	})
	t.Run("closed short of the Ack", func(t *testing.T) {
		w := &rawWatch{done: make(chan struct{})}
		close(w.done)
		if err := waitRawAck(w, 4<<20, context.Background(), time.Second); err == nil {
			t.Error("waitRawAck returned no error when the stream ended before the Ack")
		}
	})
	t.Run("closed after the Ack", func(t *testing.T) {
		w := &rawWatch{done: make(chan struct{})}
		w.acked = 4 << 20
		close(w.done)
		if err := waitRawAck(w, 4<<20, context.Background(), time.Second); err != nil {
			t.Errorf("waitRawAck = %v, want nil for an Ack recorded before the stream ended", err)
		}
	})
}

// TestDriverSentinels checks that the error code names include the file
// transfer codes the line protocol may report.
func TestDriverSentinels(t *testing.T) {
	for _, tt := range []struct {
		code peers.Code
		want string
	}{
		{peers.CodeConnectionLost, "connection_lost"},
		{peers.CodeRefused, "refused"},
		{peers.CodeBusy, "busy"},
	} {
		got, phase := sentinelOf(&peers.Error{Code: tt.code})
		if got != tt.want || phase != "" {
			t.Errorf("sentinelOf(%v) = %q, %q; want %q and no phase", tt.code, got, phase, tt.want)
		}
	}
}

// TestDriverSenderField checks that the state event and result carry the
// agent's sender field and that list_agents carries the same value as
// self_sender.
func TestDriverSenderField(t *testing.T) {
	const senderField = "worker@hostA#0123456789ab"
	unique := peerstest.UniqueAddress("worker", "driver-sender-field")
	bin := buildDriver(t)
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{
		ListAgents: func(context.Context, *localpb.ListAgentsRequest) (*localpb.ListAgentsResponse, error) {
			return &localpb.ListAgentsResponse{
				SelfAddress:       "worker@hostA#abc",
				SelfUniqueAddress: unique,
				SelfSenderField:   senderField,
			}, nil
		},
	})
	d := startDriver(t, bin, sock)
	d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept"})
	agent := nextAgentNamed(t, srv, "worker")
	if err := agent.CompleteWithSender("agent-1", "worker@hostA#abc", unique, senderField, false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	stateEvent := d.expect(func(ev testEvent) bool { return ev.Event == "state" && ev.Phase == "registered" }, 10*time.Second)
	if stateEvent.SenderField != senderField {
		t.Errorf("state event sender_field = %q, want %q", stateEvent.SenderField, senderField)
	}
	state := d.do(testCommand{Cmd: "state", ID: "state-1"})
	if !state.OK || state.SenderField != senderField {
		t.Errorf("state result = %+v, want the sender field %q", state, senderField)
	}
	listing := d.do(testCommand{Cmd: "list_agents", ID: "list-1", TimeoutMS: 5000})
	if !listing.OK || listing.SelfSender != senderField || listing.Self != "worker@hostA#abc" || listing.SelfUnique != unique {
		t.Errorf("list_agents result = %+v, want self %q, self_unique %q and self_sender %q", listing, "worker@hostA#abc", unique, senderField)
	}
	d.do(testCommand{Cmd: "exit", ID: "exit-1"})
}

// TestDriverRegisteredEvent checks that OnRegistered reports first and
// auto_join as the Broker stated them.
func TestDriverRegisteredEvent(t *testing.T) {
	bin := buildDriver(t)
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	d := startDriver(t, bin, sock)
	d.do(testCommand{Cmd: "register", ID: "r1", Name: "worker", StableID: "sid"})
	agent := nextAgentNamed(t, srv, "worker")
	if err := agent.Complete("agent-1", "worker@hostA#abc", true); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	ev := d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
	if ev.Agent != "a" {
		t.Errorf("registered event names agent %q, want a", ev.Agent)
	}
	if !ev.First || !ev.AutoJoin {
		t.Errorf("registered event = %+v, want first and auto_join as the Broker stated them", ev)
	}
}

// TestDriverForward checks that --forward listens at $TMPDIR/fwd.sock and
// carries the SDK's traffic through it, and that a TMPDIR making that path
// longer than 103 bytes fails at startup.
func TestDriverForward(t *testing.T) {
	t.Run("listens and forwards", func(t *testing.T) {
		bin := buildDriver(t)
		target := peerstest.SocketPath(t)
		srv := peerstest.Start(t, target, peerstest.Handlers{})
		dir := peerstest.SocketDir(t)
		d := startDriverForward(t, bin, target, dir)

		socket := filepath.Join(dir, "fwd.sock")
		if !d.waitFor(func() bool {
			_, err := os.Stat(socket)
			return err == nil
		}, 10*time.Second) {
			t.Fatalf("the driver did not create %s; events:\n%s", socket, d.log())
		}
		if info, err := os.Stat(socket); err != nil || info.Mode()&os.ModeSocket == 0 {
			t.Errorf("stat %s = %v, %v; want a Unix socket", socket, info, err)
		}
		registerAndWait(t, d, srv)
		state := d.do(testCommand{Cmd: "state", ID: "state-1"})
		if !state.OK || state.Phase != "registered" {
			t.Errorf("state through the forwarder = %+v, want ok and registered", state)
		}
	})

	t.Run("socket path too long", func(t *testing.T) {
		bin := buildDriver(t)
		dir := filepath.Join(t.TempDir(), strings.Repeat("x", 90))
		if got := len(filepath.Join(dir, "fwd.sock")); got <= 103 {
			t.Fatalf("the test directory %q gives a socket path of %d bytes, want over 103", dir, got)
		}
		d := startDriverForward(t, bin, filepath.Join(t.TempDir(), "target.sock"), dir)
		fatal := d.expect(func(ev testEvent) bool { return ev.Event == "fatal" }, 10*time.Second)
		if fatal.Error == "" {
			t.Errorf("the fatal event names no error")
		}
		if code := d.waitExit(t, 10*time.Second); code != 2 {
			t.Errorf("exit status = %d, want 2", code)
		}
	})
}

// forwardDriverWithSession starts a forwarding driver, registers the session
// report, completes the registration and returns the driver, fake Broker and
// agent.
func forwardDriverWithSession(t *testing.T, report sessionReportJSON) (*driverProc, *peerstest.Server, *peerstest.AgentConn) {
	t.Helper()
	bin := buildDriver(t)
	target := peerstest.SocketPath(t)
	srv := peerstest.Start(t, target, peerstest.Handlers{})
	dir := peerstest.SocketDir(t)
	d := startDriverForward(t, bin, target, dir)
	first := report
	if result := d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept", Session: &first}); !result.OK {
		t.Fatalf("register = %+v, want ok", result)
	}
	agent := nextAgentNamed(t, srv, "worker")
	if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
	return d, srv, agent
}

// cutStreamAndNextSession checks that cut_stream ends the stream and that the
// next Registration frame reports want.
func cutStreamAndNextSession(t *testing.T, d *driverProc, srv *peerstest.Server, agent *peerstest.AgentConn, want sessionReportJSON) {
	t.Helper()
	if result := d.do(testCommand{Cmd: "cut_stream", ID: "cut-1"}); !result.OK {
		t.Fatalf("cut_stream = %+v, want ok", result)
	}
	select {
	case <-agent.Done():
	case <-time.After(10 * time.Second):
		t.Fatalf("the fake's stream did not end after cut_stream; events:\n%s", d.log())
	}
	next := nextAgentNamed(t, srv, "worker")
	reg := next.First.GetRegistration()
	if reg == nil {
		t.Fatalf("the next frame is %+v, want a Registration", next.First)
	}
	got := reg.GetSession()
	if got == nil {
		t.Fatalf("the next registration carries no session report")
	}
	if int64(got.GetPid()) != want.PID || got.GetStartedAtMs() != want.StartedAtMS ||
		got.GetSessionId() != want.SessionID || got.GetContinuedFrom() != want.ContinuedFrom {
		t.Errorf("next registration session = %+v, want pid %d, started_at_ms %d, session id %q and continued from %q", got, want.PID, want.StartedAtMS, want.SessionID, want.ContinuedFrom)
	}
	if len(got.GetDefaultTopics()) != 0 {
		t.Errorf("default_topics = %v, want empty", got.GetDefaultTopics())
	}
}

// TestDriverCutStream checks that cut_stream ends the forwarded stream and the
// next registration carries the report cut_stream set, how the callback's
// report changes after report_session and a refused register, that an unknown
// agent is refused, and that a driver started without --forward refuses
// cut_stream.
func TestDriverCutStream(t *testing.T) {
	t.Run("without forward", func(t *testing.T) {
		bin := buildDriver(t)
		sock := peerstest.SocketPath(t)
		srv := peerstest.Start(t, sock, peerstest.Handlers{})
		d := startDriver(t, bin, sock)
		registerAndWait(t, d, srv)
		result := d.do(testCommand{Cmd: "cut_stream", ID: "cut-1"})
		if result.OK || result.Error == "" {
			t.Errorf("cut_stream without --forward = %+v, want ok false and an error", result)
		}
	})

	t.Run("cuts and reports the new session", func(t *testing.T) {
		first := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-1"}
		d, srv, agent := forwardDriverWithSession(t, first)
		second := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-2", ContinuedFrom: "sess-1"}
		if result := d.do(testCommand{Cmd: "cut_stream", ID: "cut-1", Session: &second}); !result.OK {
			t.Fatalf("cut_stream = %+v, want ok", result)
		}
		select {
		case <-agent.Done():
		case <-time.After(10 * time.Second):
			t.Fatalf("the fake's stream did not end after cut_stream; events:\n%s", d.log())
		}
		next := nextAgentNamed(t, srv, "worker")
		got := next.First.GetRegistration().GetSession()
		if got == nil {
			t.Fatalf("the next registration carries no session report")
		}
		if got.GetPid() != 4242 || got.GetStartedAtMs() != 1700000000420 ||
			got.GetSessionId() != "sess-2" || got.GetContinuedFrom() != "sess-1" {
			t.Errorf("next registration session = %+v, want the cut_stream session", got)
		}
		if len(got.GetDefaultTopics()) != 0 {
			t.Errorf("default_topics = %v, want empty", got.GetDefaultTopics())
		}
	})

	t.Run("unknown agent", func(t *testing.T) {
		first := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-1"}
		d, _, agent := forwardDriverWithSession(t, first)
		result := d.do(testCommand{Cmd: "cut_stream", ID: "cut-missing", Agent: "missing"})
		if result.OK || !strings.Contains(result.Error, "no agent") || !strings.Contains(result.Error, "missing") {
			t.Errorf("cut_stream for an unknown agent = %+v, want ok false and a no-agent error naming missing", result)
		}
		select {
		case <-agent.Done():
			t.Error("cut_stream for an unknown agent cut the registered agent's stream")
		case <-time.After(200 * time.Millisecond):
		}
	})

	t.Run("report_session replaces the report", func(t *testing.T) {
		first := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-1"}
		d, srv, agent := forwardDriverWithSession(t, first)
		second := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-2", ContinuedFrom: "sess-1"}
		if result := d.do(testCommand{Cmd: "report_session", ID: "report-1", Session: &second}); !result.OK {
			t.Fatalf("report_session = %+v, want ok", result)
		}
		cutStreamAndNextSession(t, d, srv, agent, second)
	})

	t.Run("refused report_session keeps the report", func(t *testing.T) {
		first := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-1"}
		d, srv, agent := forwardDriverWithSession(t, first)
		refused := sessionReportJSON{PID: 4243, StartedAtMS: 1700000000420, SessionID: "sess-refused"}
		result := d.do(testCommand{Cmd: "report_session", ID: "report-refused", Session: &refused})
		if result.OK || result.Sentinel != "invalid_argument" || !strings.Contains(result.Error, "every registration of this agent must report the same process") {
			t.Fatalf("report_session naming another process = %+v, want a local invalid_argument refusal", result)
		}
		cutStreamAndNextSession(t, d, srv, agent, first)
	})

	t.Run("refused register keeps the report", func(t *testing.T) {
		first := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-1"}
		d, srv, agent := forwardDriverWithSession(t, first)
		other := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-other"}
		result := d.do(testCommand{Cmd: "register", ID: "register-refused", Name: "worker", StableID: "stable-2", Handler: "accept", Topics: []string{"t1"}, Session: &other})
		if result.OK || result.Sentinel != "invalid_argument" || !strings.Contains(result.Error, "an agent registered with its session takes its topics from the Broker") {
			t.Fatalf("register with session and topics = %+v, want a local invalid_argument refusal", result)
		}
		cutStreamAndNextSession(t, d, srv, agent, first)
	})
}

// TestDriverSessionRegistration checks that register passes session and
// session_memory to the SDK and refuses a session with topics and a memory
// without a session with the SDK's texts.
func TestDriverSessionRegistration(t *testing.T) {
	const (
		pid             = 9876
		startedAtMS     = 1700000000123
		memoryUpdatedMS = 1700000000456
	)
	report := sessionReportJSON{PID: pid, StartedAtMS: startedAtMS, SessionID: "sess-1", ContinuedFrom: "sess-0"}
	memory := sessionValueJSON{
		SessionID: "sess-1",
		Name:      "worker",
		Topics: []sessionTopicJSON{
			{Name: "t1", Public: true, Description: "first topic"},
			{Name: "t2", Public: false, Description: ""},
		},
		UpdatedAtMS: memoryUpdatedMS,
	}

	bin := buildDriver(t)
	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	d := startDriver(t, bin, sock)

	result := d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept", Session: &report, SessionMemory: &memory})
	if !result.OK {
		t.Fatalf("register with session and memory = %+v, want ok", result)
	}
	agent := nextAgentNamed(t, srv, "worker")
	reg := agent.First.GetRegistration()
	if reg == nil {
		t.Fatalf("the first frame is %+v, want a Registration", agent.First)
	}
	if reg.GetName() != "worker" || reg.GetStableId() != "stable-1" {
		t.Errorf("registration = %+v, want name worker and stable id stable-1", reg)
	}
	got := reg.GetSession()
	if got == nil {
		t.Fatalf("the registration carries no session report")
	}
	if got.GetPid() != pid || got.GetStartedAtMs() != startedAtMS ||
		got.GetSessionId() != "sess-1" || got.GetContinuedFrom() != "sess-0" {
		t.Errorf("registration session = %+v, want pid %d, started_at_ms %d, session id sess-1 and continued from sess-0", got, pid, startedAtMS)
	}
	if len(got.GetDefaultTopics()) != 0 {
		t.Errorf("registration default_topics = %v, want empty", got.GetDefaultTopics())
	}
	gotMemory := got.GetMemory()
	if gotMemory == nil {
		t.Fatalf("the registration session carries no memory")
	}
	if gotMemory.GetSessionId() != memory.SessionID || gotMemory.GetName() != memory.Name || gotMemory.GetUpdatedAtMs() != memoryUpdatedMS {
		t.Errorf("registration memory = %+v, want session %q, name %q and updated_at_ms %d", gotMemory, memory.SessionID, memory.Name, memoryUpdatedMS)
	}
	if len(gotMemory.GetTopics()) != len(memory.Topics) {
		t.Fatalf("registration memory has %d topics, want %d", len(gotMemory.GetTopics()), len(memory.Topics))
	}
	for i, want := range memory.Topics {
		gotTopic := gotMemory.GetTopics()[i]
		if gotTopic.GetName() != want.Name || gotTopic.GetIsPublic() != want.Public || gotTopic.GetDescription() != want.Description {
			t.Errorf("registration memory topic %d = %+v, want %+v", i, gotTopic, want)
		}
	}

	sm := d.do(testCommand{Cmd: "session_memory", ID: "memory-1"})
	if !sm.OK {
		t.Fatalf("session_memory = %+v, want ok", sm)
	}
	assertSessionValueJSON(t, "initial session_memory", sm.Memory, memory)

	if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
		t.Fatalf("completing the registration: %v", err)
	}
	d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)
}

// TestDriverSessionRefusals checks the SDK's refusals of a session with topics
// and of a session memory without a session at register.
func TestDriverSessionRefusals(t *testing.T) {
	bin := buildDriver(t)
	d := startDriver(t, bin, filepath.Join(t.TempDir(), "missing.sock"))
	report := sessionReportJSON{PID: 123, StartedAtMS: 1700000000000, SessionID: "sess-1"}
	memory := sessionValueJSON{SessionID: "sess-1", Name: "worker", UpdatedAtMS: 1}

	withTopics := d.do(testCommand{Cmd: "register", ID: "r1", Name: "worker", StableID: "s1", Topics: []string{"t1"}, Session: &report})
	const topicsText = "an agent registered with its session takes its topics from the Broker; give it no topics to join"
	if withTopics.OK || withTopics.Sentinel != "invalid_argument" || withTopics.Error != "invalid_argument: "+topicsText {
		t.Errorf("register with session and topics = %+v, want invalid_argument with %q", withTopics, topicsText)
	}

	memoryOnly := d.do(testCommand{Cmd: "register", ID: "r2", Name: "worker", StableID: "s2", SessionMemory: &memory})
	const memoryText = "an agent registered without its session takes no session memory"
	if memoryOnly.OK || memoryOnly.Sentinel != "invalid_argument" || memoryOnly.Error != "invalid_argument: "+memoryText {
		t.Errorf("register with session_memory and no session = %+v, want invalid_argument with %q", memoryOnly, memoryText)
	}
}

// TestDriverSessionCommands checks report_session, session_memory and the
// session_value event.
func TestDriverSessionCommands(t *testing.T) {
	t.Run("report_session", func(t *testing.T) {
		bin := buildDriver(t)
		sock := peerstest.SocketPath(t)
		srv := peerstest.Start(t, sock, peerstest.Handlers{})
		d := startDriver(t, bin, sock)

		first := sessionReportJSON{PID: 5555, StartedAtMS: 1700000000555, SessionID: "sess-1"}
		if result := d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept", Session: &first}); !result.OK {
			t.Fatalf("register = %+v, want ok", result)
		}
		agent := nextAgentNamed(t, srv, "worker")
		if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
			t.Fatalf("completing the registration: %v", err)
		}
		d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)

		second := sessionReportJSON{PID: 5555, StartedAtMS: 1700000000555, SessionID: "sess-2"}
		if result := d.do(testCommand{Cmd: "report_session", ID: "report-1", Session: &second}); !result.OK {
			t.Fatalf("report_session = %+v, want ok", result)
		}
		var reports []*localpb.SessionReport
		if !d.waitFor(func() bool {
			reports = agent.SessionReports()
			return len(reports) >= 2
		}, 10*time.Second) {
			t.Fatalf("the fake saw %d session reports, want the registration and the session_report", len(reports))
		}
		got := reports[1]
		if got.GetPid() != 5555 || got.GetStartedAtMs() != 1700000000555 || got.GetSessionId() != "sess-2" || got.GetContinuedFrom() != "" {
			t.Errorf("session_report = %+v, want the report_session report", got)
		}
	})

	t.Run("memory and session_value", func(t *testing.T) {
		bin := buildDriver(t)
		sock := peerstest.SocketPath(t)
		srv := peerstest.Start(t, sock, peerstest.Handlers{})
		d := startDriver(t, bin, sock)

		report := sessionReportJSON{PID: 6666, StartedAtMS: 1700000000666, SessionID: "sess-1"}
		if result := d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept", Session: &report}); !result.OK {
			t.Fatalf("register = %+v, want ok", result)
		}
		agent := nextAgentNamed(t, srv, "worker")
		if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
			t.Fatalf("completing the registration: %v", err)
		}
		d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)

		none := d.do(testCommand{Cmd: "session_memory", ID: "memory-1"})
		if !none.OK || string(none.Memory) != "null" {
			t.Fatalf("session_memory before a value = %+v, want ok with memory null", none)
		}

		first := sessionValueJSON{
			SessionID: "sess-9",
			Name:      "worker",
			Topics: []sessionTopicJSON{
				{Name: "t1", Public: true, Description: "first topic"},
				{Name: "t2", Public: false, Description: ""},
			},
			UpdatedAtMS: 1700000000789,
		}
		if err := agent.SendSessionValue(&localpb.SessionValue{
			SessionId: first.SessionID,
			Name:      first.Name,
			Topics: []*localpb.SessionTopic{
				{Name: "t1", IsPublic: true, Description: "first topic"},
				{Name: "t2", IsPublic: false, Description: ""},
			},
			UpdatedAtMs: first.UpdatedAtMS,
		}); err != nil {
			t.Fatalf("sending the first session value: %v", err)
		}
		firstPred := func(ev testEvent) bool { return ev.Event == "session_value" && ev.SessionID == first.SessionID }
		d.expect(firstPred, 10*time.Second)
		assertSessionValueEvent(t, d.rawEvent(firstPred), "a", first)
		got := d.do(testCommand{Cmd: "session_memory", ID: "memory-2"})
		if !got.OK {
			t.Fatalf("session_memory after a value = %+v, want ok", got)
		}
		assertSessionValueJSON(t, "session_memory after a value", got.Memory, first)

		second := sessionValueJSON{SessionID: "sess-10", Name: "", Topics: []sessionTopicJSON{}, UpdatedAtMS: 0}
		if err := agent.SendSessionValue(&localpb.SessionValue{SessionId: second.SessionID}); err != nil {
			t.Fatalf("sending the second session value: %v", err)
		}
		secondPred := func(ev testEvent) bool { return ev.Event == "session_value" && ev.SessionID == second.SessionID }
		d.expect(secondPred, 10*time.Second)
		assertSessionValueEvent(t, d.rawEvent(secondPred), "a", second)
		emptied := d.do(testCommand{Cmd: "session_memory", ID: "memory-3"})
		if !emptied.OK {
			t.Fatalf("session_memory after the second value = %+v, want ok", emptied)
		}
		assertSessionValueJSON(t, "session_memory after the second value", emptied.Memory, second)
	})
}

// TestDriverSessionScanInterval checks that the state event and the state
// command result both carry session_scan_interval_ms, 5000 for a 5 s scan
// interval and 0 when the completion carries none.
func TestDriverSessionScanInterval(t *testing.T) {
	tests := []struct {
		name   string
		with5s bool
		wantMS int64
	}{
		{"with interval", true, 5000},
		{"without interval", false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bin := buildDriver(t)
			sock := peerstest.SocketPath(t)
			srv := peerstest.Start(t, sock, peerstest.Handlers{})
			d := startDriver(t, bin, sock)
			d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept"})
			agent := nextAgentNamed(t, srv, "worker")
			if tt.with5s {
				if err := agent.CompleteWithScanInterval("agent-1", "worker@hostA#abc", false, 5*time.Second); err != nil {
					t.Fatalf("completing with a scan interval: %v", err)
				}
			} else {
				if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
					t.Fatalf("completing the registration: %v", err)
				}
			}
			stateEv := d.expect(func(ev testEvent) bool { return ev.Event == "state" && ev.Agent == "a" && ev.Phase == "registered" }, 10*time.Second)
			if stateEv.SessionScanIntervalMS == nil {
				t.Fatalf("state event omits session_scan_interval_ms: %s", stateEv)
			}
			if *stateEv.SessionScanIntervalMS != tt.wantMS {
				t.Errorf("state event session_scan_interval_ms = %d, want %d", *stateEv.SessionScanIntervalMS, tt.wantMS)
			}
			state := d.do(testCommand{Cmd: "state", ID: "state-1"})
			if !state.OK || state.SessionScanIntervalMS == nil {
				t.Fatalf("state result = %+v, want ok with session_scan_interval_ms", state)
			}
			if *state.SessionScanIntervalMS != tt.wantMS {
				t.Errorf("state result session_scan_interval_ms = %d, want %d", *state.SessionScanIntervalMS, tt.wantMS)
			}
			if *state.SessionScanIntervalMS != *stateEv.SessionScanIntervalMS {
				t.Errorf("state result interval %d differs from the event's %d", *state.SessionScanIntervalMS, *stateEv.SessionScanIntervalMS)
			}
		})
	}
}

// TestDriverLoadFailingStore checks that a load_failing store writes
// topic_calls 0 at a session-bound registration, keeps it 0 while recording
// messages, and counts the topic calls a plain agent makes.
func TestDriverLoadFailingStore(t *testing.T) {
	t.Run("session-bound", func(t *testing.T) {
		bin := buildDriver(t)
		sock := peerstest.SocketPath(t)
		srv := peerstest.Start(t, sock, peerstest.Handlers{
			Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
				return &localpb.SendResponse{}, nil
			},
		})
		d := startDriver(t, bin, sock)
		storePath := filepath.Join(t.TempDir(), "store.json")
		session := sessionReportJSON{PID: 4242, StartedAtMS: 1700000000420, SessionID: "sess-1"}

		result := d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Handler: "accept", Store: "load_failing", StorePath: storePath, Session: &session})
		if !result.OK {
			t.Fatalf("register = %+v, want ok", result)
		}
		doc, err := readTestStoreDoc(storePath)
		if err != nil {
			t.Fatalf("reading the store document: %v", err)
		}
		if doc.TopicCalls == nil || *doc.TopicCalls != 0 {
			t.Fatalf("topic_calls after a session-bound registration = %v, want 0", doc.TopicCalls)
		}

		agent := nextAgentNamed(t, srv, "worker")
		if err := agent.Complete("agent-1", "worker@hostA#abc", false); err != nil {
			t.Fatalf("completing the registration: %v", err)
		}
		d.expect(func(ev testEvent) bool { return ev.Event == "registered" }, 10*time.Second)

		if send := d.do(testCommand{Cmd: "send", ID: "send-1", To: "boss@hostB#def", Text: "hello", TimeoutMS: 5000}); !send.OK {
			t.Fatalf("send = %+v, want ok", send)
		}
		if err := agent.Deliver(&localpb.Delivery{
			DeliveryId:  1,
			MessageId:   "11111111-1111-1111-1111-111111111111",
			Sender:      "sender@hostB#def",
			Text:        "hi",
			TimeLimitMs: 5000,
		}); err != nil {
			t.Fatalf("delivering: %v", err)
		}
		d.expect(func(ev testEvent) bool { return ev.Event == "message" }, 10*time.Second)

		deadline := time.Now().Add(10 * time.Second)
		for {
			doc, err = readTestStoreDoc(storePath)
			if err == nil && len(doc.Records) == 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the store holds %d records (err %v), want 2: %+v", len(doc.Records), err, doc)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if doc.TopicCalls == nil || *doc.TopicCalls != 0 {
			t.Errorf("topic_calls after messages = %v, want 0", doc.TopicCalls)
		}
		out := doc.Records[0]
		if out.Dir != "outgoing" || out.Peer != "boss@hostB#def" || out.Text != "hello" || out.Result != "sent" {
			t.Errorf("outgoing record = %+v, want the send", out)
		}
		if _, err := time.Parse(time.RFC3339Nano, out.At); err != nil {
			t.Errorf("outgoing record time %q is not RFC 3339: %v", out.At, err)
		}
		incoming := doc.Records[1]
		if incoming.Dir != "incoming" || incoming.ID != "11111111-1111-1111-1111-111111111111" ||
			incoming.Peer != "sender@hostB#def" || incoming.Text != "hi" || incoming.Result != "" {
			t.Errorf("incoming record = %+v, want the accepted message", incoming)
		}
	})

	t.Run("plain agent counts calls", func(t *testing.T) {
		bin := buildDriver(t)
		d := startDriver(t, bin, filepath.Join(t.TempDir(), "missing.sock"))
		storePath := filepath.Join(t.TempDir(), "store.json")
		result := d.do(testCommand{Cmd: "register", ID: "register-1", Name: "worker", StableID: "stable-1", Store: "load_failing", StorePath: storePath})
		if result.OK {
			t.Fatalf("register with a load_failing store = %+v, want the loader's refusal", result)
		}
		if !strings.Contains(result.Error, "load_failing store refuses LoadTopics") {
			t.Errorf("result error = %q, want the load_failing refusal", result.Error)
		}
		doc, err := readTestStoreDoc(storePath)
		if err != nil {
			t.Fatalf("reading the store document: %v", err)
		}
		if doc.TopicCalls == nil || *doc.TopicCalls != 1 {
			t.Errorf("topic_calls after a plain agent registered = %v, want 1", doc.TopicCalls)
		}
	})
}

func readTestStoreDoc(path string) (testStoreDocument, error) {
	var doc testStoreDocument
	data, err := os.ReadFile(path)
	if err != nil {
		return doc, err
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return doc, err
	}
	return doc, nil
}

// assertSessionValueEvent checks that raw is a session_value event carrying
// every member and the value want.
func assertSessionValueEvent(t *testing.T, raw string, wantAgent string, want sessionValueJSON) {
	t.Helper()
	if raw == "" {
		t.Fatalf("no raw session_value event found")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		t.Fatalf("decoding the session_value event: %v (%s)", err, raw)
	}
	for _, key := range []string{"event", "agent", "session_id", "name", "topics", "updated_at_ms"} {
		if _, ok := obj[key]; !ok {
			t.Errorf("session_value event lacks member %q: %s", key, raw)
		}
	}
	assertSessionValueJSON(t, "session_value event", []byte(raw), want)
	if got := string(obj["agent"]); got == "" {
		t.Errorf("session_value event agent is empty: %s", raw)
	}
	var ev testEvent
	if err := json.Unmarshal([]byte(raw), &ev); err != nil {
		t.Fatalf("decoding the session_value event: %v", err)
	}
	if ev.Event != "session_value" || ev.Agent != wantAgent {
		t.Errorf("session_value event = %s, want event session_value for agent %q", raw, wantAgent)
	}
}

// assertSessionValueJSON checks that raw is a session value object that carries
// every member, including a false public flag and an empty description, and
// that its values equal want.
func assertSessionValueJSON(t *testing.T, what string, raw []byte, want sessionValueJSON) {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("%s: decoding %s: %v", what, raw, err)
	}
	for _, key := range []string{"session_id", "name", "topics", "updated_at_ms"} {
		if _, ok := obj[key]; !ok {
			t.Errorf("%s: lacks member %q: %s", what, key, raw)
		}
	}
	if len(want.Topics) == 0 && string(obj["topics"]) == "null" {
		t.Errorf("%s: topics is null, want an empty array: %s", what, raw)
	}
	var got sessionValueJSON
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%s: decoding %s: %v", what, raw, err)
	}
	if got.SessionID != want.SessionID || got.Name != want.Name || got.UpdatedAtMS != want.UpdatedAtMS {
		t.Errorf("%s = %+v, want session_id %q, name %q and updated_at_ms %d", what, got, want.SessionID, want.Name, want.UpdatedAtMS)
	}
	if len(got.Topics) != len(want.Topics) {
		t.Fatalf("%s has %d topics, want %d: %s", what, len(got.Topics), len(want.Topics), raw)
	}
	var rawTopics []map[string]json.RawMessage
	if err := json.Unmarshal(obj["topics"], &rawTopics); err != nil {
		t.Fatalf("%s: decoding topics: %v (%s)", what, err, raw)
	}
	for i, wantTopic := range want.Topics {
		gotTopic := got.Topics[i]
		if gotTopic.Name != wantTopic.Name || gotTopic.Public != wantTopic.Public || gotTopic.Description != wantTopic.Description {
			t.Errorf("%s topic %d = %+v, want %+v", what, i, gotTopic, wantTopic)
		}
		for _, key := range []string{"name", "public", "description"} {
			if _, ok := rawTopics[i][key]; !ok {
				t.Errorf("%s topic %d lacks member %q: %s", what, i, key, raw)
			}
		}
	}
}
