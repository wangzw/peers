package main

import (
	"bufio"
	"context"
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

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// TestMainImportsOnlyTheSDK checks that the driver imports only the three
// public SDK packages from this module, so it exercises the SDK as a program
// outside the module would.
func TestMainImportsOnlyTheSDK(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "main.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parsing main.go: %v", err)
	}
	allowed := map[string]bool{
		"github.com/wangzw/peers/pkg/peers":             true,
		"github.com/wangzw/peers/pkg/peers/envelope":    true,
		"github.com/wangzw/peers/pkg/peers/localclient": true,
	}
	for _, imp := range file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("reading an import path: %v", err)
		}
		if strings.HasPrefix(path, "github.com/wangzw/peers") && !allowed[path] {
			t.Errorf("main.go imports %q; the driver may import only pkg/peers, pkg/peers/localclient and pkg/peers/envelope from this module", path)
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
	Cmd       string `json:"cmd"`
	ID        string `json:"id"`
	Name      string `json:"name,omitempty"`
	StableID  string `json:"stable_id,omitempty"`
	Handler   string `json:"handler,omitempty"`
	HandlerMS int    `json:"handler_ms,omitempty"`
	Store     string `json:"store,omitempty"`
	StorePath string `json:"store_path,omitempty"`
	To        string `json:"to,omitempty"`
	Text      string `json:"text,omitempty"`
	TimeoutMS int    `json:"timeout_ms,omitempty"`
}

// testEvent is the part of an output line the test reads.
type testEvent struct {
	Event     string `json:"event"`
	ID        string `json:"id"`
	OK        bool   `json:"ok"`
	Sentinel  string `json:"sentinel"`
	Error     string `json:"error"`
	Agent     string `json:"agent"`
	Phase     string `json:"phase"`
	Address   string `json:"address"`
	First     bool   `json:"first"`
	AutoJoin  bool   `json:"auto_join"`
	Handler   string `json:"handler"`
	From      string `json:"from"`
	Text      string `json:"text"`
	MessageID string `json:"message_id"`
}

func (e testEvent) String() string {
	data, _ := json.Marshal(e)
	return string(data)
}

type testStoreDocument struct {
	Records []testStoreRecord `json:"records"`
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
	results  map[string]testEvent
	readErr  error
	exited   bool
	exitCode int
}

func startDriver(t *testing.T, bin, socket string) *driverProc {
	t.Helper()
	cmd := exec.Command(bin, "--socket", socket)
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
		var ev testEvent
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			p.mu.Lock()
			p.readErr = err
			p.mu.Unlock()
			return
		}
		p.mu.Lock()
		p.events = append(p.events, ev)
		if ev.Event == "result" {
			p.results[ev.ID] = ev
		}
		p.mu.Unlock()
	}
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
