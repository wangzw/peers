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
	Cmd         string `json:"cmd"`
	ID          string `json:"id"`
	Name        string `json:"name,omitempty"`
	StableID    string `json:"stable_id,omitempty"`
	Handler     string `json:"handler,omitempty"`
	HandlerMS   int    `json:"handler_ms,omitempty"`
	Store       string `json:"store,omitempty"`
	StorePath   string `json:"store_path,omitempty"`
	To          string `json:"to,omitempty"`
	Text        string `json:"text,omitempty"`
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
	FileHandler string `json:"file_handler,omitempty"`
	Path        string `json:"path,omitempty"`
	Note        string `json:"note,omitempty"`
	OfferID     string `json:"offer_id,omitempty"`
	Peer        string `json:"peer,omitempty"`
	Plan        string `json:"plan,omitempty"`
	DropAfter   int64  `json:"drop_after,omitempty"`
	PauseMS     int    `json:"pause_ms,omitempty"`
}

// testEvent is the part of an output line the test reads.
type testEvent struct {
	Event           string             `json:"event"`
	ID              string             `json:"id"`
	OK              bool               `json:"ok"`
	Sentinel        string             `json:"sentinel"`
	Error           string             `json:"error"`
	Agent           string             `json:"agent"`
	Phase           string             `json:"phase"`
	Address         string             `json:"address"`
	SenderField     string             `json:"sender_field"`
	Self            string             `json:"self"`
	SelfUnique      string             `json:"self_unique"`
	SelfSender      string             `json:"self_sender"`
	First           bool               `json:"first"`
	AutoJoin        bool               `json:"auto_join"`
	Handler         string             `json:"handler"`
	From            string             `json:"from"`
	Text            string             `json:"text"`
	MessageID       string             `json:"message_id"`
	OfferID         string             `json:"offer_id"`
	Delivery        string             `json:"delivery"`
	Directory       string             `json:"directory"`
	Kind            string             `json:"kind"`
	Peer            string             `json:"peer"`
	Name            string             `json:"name"`
	SHA256          string             `json:"sha256"`
	Size            int64              `json:"size"`
	Bytes           int64              `json:"bytes"`
	State           string             `json:"state"`
	Reason          string             `json:"reason"`
	LocalPath       string             `json:"local_path"`
	SecurityWarning bool               `json:"security_warning"`
	Notice          string             `json:"notice"`
	Incoming        []testTransferInfo `json:"incoming"`
	Outgoing        []testTransferInfo `json:"outgoing"`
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
