package harness

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	dialProxyHelperSocket  = "HARNESS_DIAL_PROXY_HELPER_SOCKET"
	dialProxyHelperTarget  = "HARNESS_DIAL_PROXY_HELPER_TARGET"
	dialProxyHelperWrite   = "HARNESS_DIAL_PROXY_HELPER_WRITE"
	dialProxyHelperPurpose = "HARNESS_DIAL_PROXY_HELPER_PURPOSE"
)

// TestDialProxyHelperProcess is the child dialer the unit tests spawn. It exits
// at once unless the parent names the proxy socket, so it is a no-op in an
// ordinary run.
func TestDialProxyHelperProcess(t *testing.T) {
	socket := os.Getenv(dialProxyHelperSocket)
	if socket == "" {
		t.Skip("helper process only")
	}
	target := os.Getenv(dialProxyHelperTarget)
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatalf("connecting to the dial proxy: %v", err)
	}
	defer func() { _ = conn.Close() }()
	line := "DIAL tcp " + target
	if purpose := os.Getenv(dialProxyHelperPurpose); purpose != "" {
		line += " " + purpose
	}
	if _, err := fmt.Fprintf(conn, "%s\n", line); err != nil {
		t.Fatalf("sending the DIAL line: %v", err)
	}
	reader := bufio.NewReader(conn)
	reply, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading the reply: %v", err)
	}
	switch os.Getenv(dialProxyHelperWrite) {
	case "hello":
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = fmt.Fprint(conn, "hello")
	case "tls":
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = conn.Write([]byte{0x16, 0x03, 0x03, 0x00, 0x00})
	case "hold":
		_ = conn.SetReadDeadline(time.Now().Add(EventTimeout))
		_, _ = io.Copy(io.Discard, reader)
	}
	fmt.Print(reply)
}

// dialProxyFixture is a real node agent and dial proxy served over a temporary
// control socket, with an echo target, and no docker.
type dialProxyFixture struct {
	cluster *Cluster
	proxy   *DialProxy
	agent   *node.Agent
	socket  string
	target  string
}

func newDialProxyFixture(t *testing.T) *dialProxyFixture {
	t.Helper()

	socket := socktest.Path(t, "dial.sock")
	env := node.BaseEnv{
		Home:  t.TempDir(),
		Path:  os.Getenv("PATH"),
		Extra: map[string]string{node.DialProxyEnv: socket},
	}
	tb := node.NewTB("harness-dialproxy", t.TempDir())
	agent := node.NewAgent(tb, env, "", t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	proxy, err := node.StartDialProxy(socket)
	if err != nil {
		t.Fatalf("starting the dial proxy: %v", err)
	}
	agent.SetDialProxy(proxy)

	ctlSocket := socktest.Path(t, "ctl.sock")
	listener, err := net.Listen("unix", ctlSocket)
	if err != nil {
		t.Fatalf("listening on the control socket: %v", err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	client := ctl.Dial(ctlSocket)
	t.Cleanup(client.Close)

	c := &Cluster{
		t:        t,
		project:  "dialproxy-unit",
		clients:  map[string]*ctl.Client{"hostA": client},
		hookless: map[string]bool{},
		ctlDirs:  map[string]string{"hostA": t.TempDir()},
		nodes:    map[string]*Node{},
	}
	return &dialProxyFixture{
		cluster: c,
		proxy:   c.DialProxy(t, "hostA"),
		agent:   agent,
		socket:  socket,
		target:  startEchoTarget(t),
	}
}

// startEchoTarget accepts TCP connections on loopback and echoes them.
func startEchoTarget(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on loopback: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

// dialFromChild dials the proxy socket from a separate process, so the proxy
// records the attempt as origin "product".
func dialFromChild(t *testing.T, socket, target, write string) {
	t.Helper()
	dialFromPurposeChild(t, socket, target, "", write)
}

// dialFromPurposeChild is dialFromChild for a dial that carries purpose.
func dialFromPurposeChild(t *testing.T, socket, target, purpose, write string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDialProxyHelperProcess$")
	cmd.Env = append(os.Environ(),
		dialProxyHelperSocket+"="+socket,
		dialProxyHelperTarget+"="+target,
		dialProxyHelperWrite+"="+write,
		dialProxyHelperPurpose+"="+purpose,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the child dialer to %s: %v\n%s", target, err, out)
	}
}

// startChildDialer starts the child dialer and returns the wait function.
func startChildDialer(t *testing.T, socket, target, write string) func() {
	t.Helper()
	return startPurposeChildDialer(t, socket, target, "", write)
}

// startPurposeChildDialer is startChildDialer for a dial that carries purpose.
func startPurposeChildDialer(t *testing.T, socket, target, purpose, write string) func() {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDialProxyHelperProcess$")
	cmd.Env = append(os.Environ(),
		dialProxyHelperSocket+"="+socket,
		dialProxyHelperTarget+"="+target,
		dialProxyHelperWrite+"="+write,
		dialProxyHelperPurpose+"="+purpose,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the child dialer: %v", err)
	}
	return func() {
		if err := cmd.Wait(); err != nil {
			t.Fatalf("the child dialer to %s: %v", target, err)
		}
	}
}

// eventuallyConns polls the dial proxy until cond is true, and fails the test
// after a bound.
func eventuallyConns(t *testing.T, dp *DialProxy, includeAgent bool, description string, cond func([]DialConn) bool) []DialConn {
	t.Helper()
	deadline := time.Now().Add(EventTimeout)
	var conns []DialConn
	for {
		if includeAgent {
			conns = dp.AttemptsIncludingAgent()
		} else {
			conns = dp.Attempts()
		}
		if cond(conns) {
			return conns
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; attempts: %+v", description, conns)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func findDialConn(conns []DialConn, target, origin, outcome, closeBy string) (DialConn, bool) {
	for _, conn := range conns {
		if conn.Target != target {
			continue
		}
		if origin != "" && conn.Origin != origin {
			continue
		}
		if outcome != "" && conn.Outcome != outcome {
			continue
		}
		if closeBy != "" && conn.CloseBy != closeBy {
			continue
		}
		return conn, true
	}
	return DialConn{}, false
}

// TestDialProxyProductDialsAndRefuse checks that a dial from another process is
// recorded as a product attempt carrying its pid, and that a refuse rule makes
// it fail.
func TestDialProxyProductDialsAndRefuse(t *testing.T) {
	f := newDialProxyFixture(t)

	dialFromChild(t, f.socket, f.target, "")
	conns := eventuallyConns(t, f.proxy, false, "the product dial", func(conns []DialConn) bool {
		conn, ok := findDialConn(conns, f.target, "product", "", "")
		return ok && conn.PID != 0
	})
	conn, _ := findDialConn(conns, f.target, "product", "", "")
	if conn.PID == os.Getpid() {
		t.Fatalf("the product attempt pid = %d, want the child's pid", conn.PID)
	}

	id := f.proxy.AddRule(DialRule{Targets: []string{f.target}, Action: "refuse"})
	if id == "" {
		t.Fatal("AddRule returned an empty id")
	}
	dialFromChild(t, f.socket, f.target, "")
	eventuallyConns(t, f.proxy, false, "the refused attempt", func(conns []DialConn) bool {
		_, ok := findDialConn(conns, f.target, "product", "refused", "")
		return ok
	})

	f.proxy.RemoveRule(id)
	dialFromChild(t, f.socket, f.target, "")
	eventuallyConns(t, f.proxy, false, "the attempt after removing the rule", func(conns []DialConn) bool {
		found := 0
		for _, conn := range conns {
			if conn.Target == f.target && conn.Origin == "product" && conn.Outcome == "connected" {
				found++
			}
		}
		return found >= 2
	})
}

// TestDialProxyHidesAgentDials checks that the agent's own dials are hidden by
// default and shown when asked.
func TestDialProxyHidesAgentDials(t *testing.T) {
	f := newDialProxyFixture(t)
	if _, err := f.agent.OpenConn(f.target, 5*time.Second); err != nil {
		t.Fatalf("the agent's OpenConn through the proxy: %v", err)
	}

	eventuallyConns(t, f.proxy, true, "the agent dial", func(conns []DialConn) bool {
		_, ok := findDialConn(conns, f.target, "agent", "", "")
		return ok
	})
	for _, conn := range f.proxy.Attempts() {
		if conn.Origin == "agent" {
			t.Fatalf("Attempts showed an agent dial: %+v", conn)
		}
	}
	if len(f.proxy.Conns(f.target, true)) != 0 {
		t.Fatalf("Conns showed an agent dial: %+v", f.proxy.Conns(f.target, true))
	}
	if len(f.proxy.ConnsIncludingAgent(f.target, true)) == 0 {
		t.Fatal("ConnsIncludingAgent hid the agent dial")
	}
}

// TestDialProxySetHostsReplaces checks that SetHosts replaces the whole name
// table rather than merging into it.
func TestDialProxySetHostsReplaces(t *testing.T) {
	f := newDialProxyFixture(t)

	// The first table sends localhost to the echo target, so localhost:1
	// connects even though port 1 is closed.
	f.proxy.SetHosts(map[string]string{"localhost": f.target})
	dialFromChild(t, f.socket, "localhost:1", "")
	eventuallyConns(t, f.proxy, false, "the dial through the first host table", func(conns []DialConn) bool {
		_, ok := findDialConn(conns, "localhost:1", "product", "connected", "")
		return ok
	})

	// The second table does not name localhost, so its localhost:1 must fall
	// back to the system resolver and be refused. A merge would keep the first
	// mapping and connect.
	f.proxy.SetHosts(map[string]string{"elsewhere.test": "127.0.0.1:1"})
	dialFromChild(t, f.socket, "localhost:1", "")
	eventuallyConns(t, f.proxy, false, "the dial after the table was replaced", func(conns []DialConn) bool {
		_, ok := findDialConn(conns, "localhost:1", "product", "refused", "")
		return ok
	})
}

// TestDialProxyAddRuleRejectsUnknownAction checks that an action the node does
// not accept fails the test instead of returning an empty id.
func TestDialProxyAddRuleRejectsUnknownAction(t *testing.T) {
	f := newDialProxyFixture(t)
	tb := &recordTB{}
	d := &DialProxy{t: tb, node: "hostA", client: f.cluster.clients["hostA"]}
	captureFatal(t, tb, func() { d.AddRule(DialRule{Targets: []string{f.target}, Action: "bogus"}) })
	if tb.lastFatal() == "" {
		t.Fatal("AddRule with an unknown action did not fail the test")
	}
}

// TestDialProxyHold checks that a hold rule answers nothing until it is
// removed.
func TestDialProxyHold(t *testing.T) {
	f := newDialProxyFixture(t)

	id := f.proxy.AddRule(DialRule{Targets: []string{f.target}, Action: "hold"})
	wait := startChildDialer(t, f.socket, f.target, "")
	eventuallyConns(t, f.proxy, false, "the held dial", func(conns []DialConn) bool {
		for _, conn := range conns {
			if conn.Target == f.target && conn.State == "held" {
				return true
			}
		}
		return false
	})
	f.proxy.RemoveRule(id)
	wait()
	eventuallyConns(t, f.proxy, false, "the released dial", func(conns []DialConn) bool {
		_, ok := findDialConn(conns, f.target, "product", "connected", "")
		return ok
	})
}

// TestDialProxyResetOnData checks that a reset_on_data rule resets an open
// connection at its next byte.
func TestDialProxyResetOnData(t *testing.T) {
	f := newDialProxyFixture(t)

	f.proxy.AddRule(DialRule{Targets: []string{f.target}, Action: "reset_on_data"})
	wait := startChildDialer(t, f.socket, f.target, "hello")
	wait()
	eventuallyConns(t, f.proxy, false, "the reset connection", func(conns []DialConn) bool {
		_, ok := findDialConn(conns, f.target, "product", "connected", "proxy")
		return ok
	})
}

// TestDialProxyStallResetUnstall checks that Stall, Unstall and Reset reach an
// open connection.
func TestDialProxyStallResetUnstall(t *testing.T) {
	f := newDialProxyFixture(t)
	if _, err := f.agent.OpenConn(f.target, 5*time.Second); err != nil {
		t.Fatalf("the agent's OpenConn through the proxy: %v", err)
	}
	eventuallyConns(t, f.proxy, true, "the open agent connection", func(conns []DialConn) bool {
		for _, conn := range conns {
			if conn.Target == f.target && conn.State == "open" {
				return true
			}
		}
		return false
	})

	stall := f.proxy.Stall(DialMatch{Target: f.target})
	if stall == "" {
		t.Fatal("Stall returned an empty id")
	}
	f.proxy.Unstall(stall)
	if count := f.proxy.Reset(DialMatch{Target: f.target}); count < 1 {
		t.Fatalf("Reset reset %d connections, want at least 1", count)
	}
}

// TestDialProxyRecordScanTLSRecords checks that Record, Scan and TLSRecords see
// the bytes a product dial carries.
func TestDialProxyRecordScanTLSRecords(t *testing.T) {
	f := newDialProxyFixture(t)
	f.proxy.Record(f.target, 0)

	dialFromChild(t, f.socket, f.target, "tls")
	var recorded DialConn
	eventuallyConns(t, f.proxy, false, "the recorded connection", func(conns []DialConn) bool {
		conn, ok := findDialConn(conns, f.target, "product", "connected", "")
		if !ok || conn.BytesUp < 5 {
			return false
		}
		recorded = conn
		return true
	})

	found := f.proxy.Scan(recorded.ID, [][]byte{{0x16, 0x03, 0x03}, []byte("absent")})
	if len(found) != 2 || !found[0] || found[1] {
		t.Fatalf("Scan = %v, want [true false]", found)
	}
	records := f.proxy.TLSRecords(recorded.ID, "up")
	if len(records) != 1 {
		t.Fatalf("TLSRecords up = %+v, want one record", records)
	}
	if records[0].Type != 0x16 || records[0].Version != 0x0303 || records[0].Length != 0 {
		t.Fatalf("TLSRecords up = %+v, want {22 0x0303 0}", records[0])
	}
}

// TestDialProxyFailsForHooklessAndMissingNodes checks that the wrapper fails at
// once for a hookless node and for a node the cluster does not have.
func TestDialProxyFailsForHooklessAndMissingNodes(t *testing.T) {
	c := &Cluster{
		t:        t,
		project:  "dialproxy-unit",
		clients:  map[string]*ctl.Client{"hostA": nil, "hostB": nil},
		hookless: map[string]bool{"hostB": true},
	}

	tb := &recordTB{}
	captureFatal(t, tb, func() { c.DialProxy(tb, "hostB") })
	if !strings.Contains(tb.lastFatal(), "older release") {
		t.Fatalf("hookless node fatal = %q, want a message about the older release", tb.lastFatal())
	}

	missing := &recordTB{}
	captureFatal(t, missing, func() { c.DialProxy(missing, "hostZ") })
	if !strings.Contains(missing.lastFatal(), "no node") {
		t.Fatalf("missing node fatal = %q, want a message about the absent node", missing.lastFatal())
	}
}

// findDialConnPurpose returns the first attempt to target with purpose and
// outcome.
func findDialConnPurpose(conns []DialConn, target, purpose, outcome string) (DialConn, bool) {
	for _, conn := range conns {
		if conn.Target == target && conn.Purpose == purpose && conn.Outcome == outcome {
			return conn, true
		}
	}
	return DialConn{}, false
}

// TestDialProxyPurposeRule checks that AddRule passes the purpose and a rule
// naming a purpose refuses only a product dial carrying it, while the recorded
// attempt keeps the purpose.
func TestDialProxyPurposeRule(t *testing.T) {
	f := newDialProxyFixture(t)
	id := f.proxy.AddRule(DialRule{Targets: []string{f.target}, Action: "refuse", Purpose: "relay-stream"})
	if id == "" {
		t.Fatal("AddRule returned an empty id")
	}
	dialFromPurposeChild(t, f.socket, f.target, "relay-stream", "")
	eventuallyConns(t, f.proxy, false, "the refused purpose dial", func(conns []DialConn) bool {
		_, ok := findDialConnPurpose(conns, f.target, "relay-stream", "refused")
		return ok
	})

	dialFromChild(t, f.socket, f.target, "")
	eventuallyConns(t, f.proxy, false, "the dial with no purpose", func(conns []DialConn) bool {
		_, ok := findDialConnPurpose(conns, f.target, "", "connected")
		return ok
	})
	f.proxy.RemoveRule(id)
}

// TestDialProxyMatchByPurpose checks that DialMatch.Purpose selects only the
// open connection dialed with it for Reset and Stall.
func TestDialProxyMatchByPurpose(t *testing.T) {
	f := newDialProxyFixture(t)

	waitStream := startPurposeChildDialer(t, f.socket, f.target, "relay-stream", "hold")
	eventuallyConns(t, f.proxy, false, "the open purposed connection", func(conns []DialConn) bool {
		for _, conn := range conns {
			if conn.Target == f.target && conn.State == "open" && conn.Purpose == "relay-stream" {
				return true
			}
		}
		return false
	})
	waitData := startPurposeChildDialer(t, f.socket, f.target, "relay-data", "hold")
	eventuallyConns(t, f.proxy, false, "the open second connection", func(conns []DialConn) bool {
		var streamOpen, dataOpen bool
		for _, conn := range conns {
			if conn.State != "open" {
				continue
			}
			switch conn.Purpose {
			case "relay-stream":
				streamOpen = true
			case "relay-data":
				dataOpen = true
			}
		}
		return streamOpen && dataOpen
	})

	stall := f.proxy.Stall(DialMatch{Target: f.target, Purpose: "relay-stream"})
	if stall == "" {
		t.Fatal("Stall returned an empty id")
	}
	f.proxy.Unstall(stall)
	if n := f.proxy.Reset(DialMatch{Target: f.target, Purpose: "relay-absent"}); n != 0 {
		t.Fatalf("Reset with an absent purpose reset %d connections, want 0", n)
	}
	if n := f.proxy.Reset(DialMatch{Target: f.target, Purpose: "relay-stream"}); n != 1 {
		t.Fatalf("Reset(purpose relay-stream) = %d, want 1", n)
	}
	waitStream()
	if n := f.proxy.Reset(DialMatch{Target: f.target, Purpose: "relay-data"}); n != 1 {
		t.Fatalf("Reset(purpose relay-data) = %d, want 1", n)
	}
	waitData()
}

// TestOneOpenConnCountsOnlyItsPurpose checks that OneOpenConn returns the one
// open connection of the purpose it names, while an idle control connection to
// the same target stays open beside it. Counting every open connection to the
// target would see two.
func TestOneOpenConnCountsOnlyItsPurpose(t *testing.T) {
	f := newDialProxyFixture(t)

	waitData := startPurposeChildDialer(t, f.socket, f.target, "relay-data", "hold")
	waitRequest := startPurposeChildDialer(t, f.socket, f.target, "relay-request", "hold")
	eventuallyConns(t, f.proxy, false, "the data and control connections open", func(conns []DialConn) bool {
		var dataOpen, requestOpen bool
		for _, conn := range conns {
			if conn.State != "open" {
				continue
			}
			switch conn.Purpose {
			case "relay-data":
				dataOpen = true
			case "relay-request":
				requestOpen = true
			}
		}
		return dataOpen && requestOpen
	})

	if n := len(f.proxy.Conns(f.target, false)); n != 2 {
		t.Fatalf("%d open connections to the target, want the data and control connections", n)
	}
	conn := f.cluster.OneOpenConn(t, "hostA", f.target, "relay-data")
	if conn.Purpose != "relay-data" || conn.State != "open" {
		t.Fatalf("OneOpenConn returned purpose %q state %q, want one open relay-data connection", conn.Purpose, conn.State)
	}
	if conn.Local == "" || conn.Remote == "" {
		t.Fatalf("OneOpenConn returned a connection with no endpoints: %+v", conn)
	}

	if n := f.proxy.Reset(DialMatch{Target: f.target, Purpose: "relay-data"}); n != 1 {
		t.Fatalf("Reset(purpose relay-data) = %d, want 1", n)
	}
	waitData()
	if n := f.proxy.Reset(DialMatch{Target: f.target, Purpose: "relay-request"}); n != 1 {
		t.Fatalf("Reset(purpose relay-request) = %d, want 1", n)
	}
	waitRequest()
}
