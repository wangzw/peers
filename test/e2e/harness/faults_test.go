package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestConnsRejectsNonIPRemote checks that Conns refuses a remote that is not an
// IP literal instead of returning no connections, which would read as "none".
func TestConnsRejectsNonIPRemote(t *testing.T) {
	if err := connsRemoteError("hostA", "relay.example:17444"); err == nil {
		t.Fatal("connsRemoteError accepted a remote whose host is not an IP literal")
	}
	for _, remote := range []string{"10.0.0.1:17444", "[fe80::1%eth0]:17444"} {
		if err := connsRemoteError("hostA", remote); err != nil {
			t.Errorf("connsRemoteError(%q) = %v, want nil", remote, err)
		}
	}
}

// TestBlockPairRequiresSharedNetwork checks that BlockPair's precondition fails
// the test when two nodes share no network, instead of doing nothing.
func TestBlockPairRequiresSharedNetwork(t *testing.T) {
	if err := sharedNetworkError("hostA", "hostB", nil); err == nil {
		t.Fatal("sharedNetworkError accepted two nodes with no shared network")
	}
	if err := sharedNetworkError("hostA", "hostB", []string{"net"}); err != nil {
		t.Fatalf("sharedNetworkError rejected a shared network: %v", err)
	}
}

// fakeDockerScript answers the address and network inspections the harness does
// for container nodes: hostA is 10.0.0.1 and hostB is 10.0.0.2, both on net.
const fakeDockerScript = `#!/bin/sh
if [ "$1" = "inspect" ]; then
	case "$3" in
	*range*) printf 'net\n' ;;
	*)
		last=""
		for a in "$@"; do last="$a"; done
		case "$last" in
		*cid-a*) printf '10.0.0.1\n' ;;
		*cid-b*) printf '10.0.0.2\n' ;;
		esac
		;;
	esac
	exit 0
fi
exit 0
`

// installFakeDocker puts fakeDockerScript on PATH as docker.
func installFakeDocker(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(fakeDockerScript), 0o755); err != nil {
		t.Fatalf("writing the fake docker: %v", err)
	}
	t.Setenv("PATH", dir)
}

// fakeCall is one request the fake control server received.
type fakeCall struct {
	Path string
	Body json.RawMessage
}

// fakeDialCtl is a control server stand-in for one node's dial proxy and exec
// routes. It records every request and answers from its own state, so a fault
// helper can be driven without docker, a container or a real proxy.
type fakeDialCtl struct {
	node   string
	client *ctl.Client

	mu          sync.Mutex
	calls       []fakeCall
	conns       []ctl.DialProxyConn
	ruleSeq     int
	failAddAt   int
	ignoreReset bool
	stallSeq    int
	execFn      func() (string, int)
	// dialingOnce names connections reported as dialing on their next listing
	// and open from the one after, modeling a dial still in flight when a fault
	// call starts.
	dialingOnce map[string]bool
	// redialEachList appends a fresh connection in the dialing state before
	// every listing after the first, each refused on its next listing, modeling
	// a client that redials a refused target in a tight loop.
	redialEachList bool
	// redialTarget is the Target the redials ask for.
	redialTarget string
	// listed records whether list has answered a request yet.
	listed bool
	// redialSeq numbers the redials redialEachList adds.
	redialSeq int
	// refuseDialing names connections left dialing for one listing and refused,
	// not opened, when they next appear.
	refuseDialing map[string]bool
	// redialOnReset lists connections to add after the first successful reset,
	// modeling a client that redials the target while ResetConnsTo waits.
	redialOnReset []ctl.DialProxyConn
	// dropAfterList names connections removed after the next listing, modeling
	// a proxy that forgets a closed attempt so a count by length undercounts.
	dropAfterList []string
}

func newFakeDialCtl(t *testing.T, node string) *fakeDialCtl {
	t.Helper()
	socket := socktest.Path(t, node+"-ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	f := &fakeDialCtl{node: node, dialingOnce: map[string]bool{}, refuseDialing: map[string]bool{}}
	server := &http.Server{Handler: f}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	f.client = ctl.Dial(socket)
	t.Cleanup(f.client.Close)
	return f
}

func (f *fakeDialCtl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.calls = append(f.calls, fakeCall{Path: r.URL.Path, Body: append(json.RawMessage(nil), body...)})
	f.mu.Unlock()

	result, err := f.handle(r.URL.Path, body)
	envelope := ctl.Envelope{}
	if err != nil {
		envelope.Error = err.Error()
	} else {
		data, err := json.Marshal(result)
		if err != nil {
			envelope.Error = err.Error()
		} else {
			envelope.OK = true
			envelope.Result = data
		}
	}
	data, err := json.Marshal(envelope)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func (f *fakeDialCtl) handle(path string, body []byte) (any, error) {
	switch path {
	case "/v1/dialproxy/rule/add":
		var req ctl.DialProxyAddRuleRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.ruleSeq++
		if f.failAddAt == f.ruleSeq {
			return nil, errors.New("fake: rule insertion failed")
		}
		return ctl.DialProxyAddRuleResult{ID: fmt.Sprintf("rule-%d", f.ruleSeq)}, nil

	case "/v1/dialproxy/rule/remove":
		return ctl.DialProxyRemoveRuleResult{}, nil

	case "/v1/dialproxy/conns":
		var req ctl.DialProxyConnsRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		return ctl.DialProxyConnsResult{Conns: f.list(req)}, nil

	case "/v1/dialproxy/reset":
		var req ctl.DialProxyResetRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		return ctl.DialProxyResetResult{Count: f.reset(req.Match)}, nil

	case "/v1/dialproxy/stall":
		var req ctl.DialProxyStallRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		id, err := f.stall(req.Match)
		if err != nil {
			return nil, err
		}
		return ctl.DialProxyStallResult{ID: id}, nil

	case "/v1/dialproxy/unstall":
		return ctl.DialProxyUnstallResult{}, nil

	case "/v1/exec":
		return f.exec(), nil
	}
	return nil, fmt.Errorf("fake: unsupported route %s", path)
}

func (f *fakeDialCtl) list(req ctl.DialProxyConnsRequest) []ctl.DialProxyConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listed && f.redialEachList {
		f.redialSeq++
		id := fmt.Sprintf("redial-%d", f.redialSeq)
		f.conns = append(f.conns, ctl.DialProxyConn{ID: id, Target: f.redialTarget, State: "dialing", Origin: "product"})
		// The redial is refused before it can connect: it stays dialing for this
		// listing and is closed on the next one.
		f.dialingOnce[id] = true
		f.refuseDialing[id] = true
	}
	f.listed = true
	for i := range f.conns {
		conn := &f.conns[i]
		if f.dialingOnce[conn.ID] {
			delete(f.dialingOnce, conn.ID)
			continue
		}
		if conn.State == "dialing" {
			if f.refuseDialing[conn.ID] {
				conn.State = "closed"
				conn.Outcome = "refused"
			} else {
				conn.State = "open"
			}
		}
	}
	out := make([]ctl.DialProxyConn, 0, len(f.conns))
	for _, conn := range f.conns {
		if !req.IncludeAgent && conn.Origin == "agent" {
			continue
		}
		if !req.IncludeClosed && conn.State == "closed" {
			continue
		}
		if !fakeTargetMatches(req.Target, conn) {
			continue
		}
		out = append(out, conn)
	}
	if len(f.dropAfterList) > 0 {
		drop := make(map[string]bool, len(f.dropAfterList))
		for _, id := range f.dropAfterList {
			drop[id] = true
		}
		kept := f.conns[:0]
		for _, conn := range f.conns {
			if !drop[conn.ID] {
				kept = append(kept, conn)
			}
		}
		f.conns = kept
		f.dropAfterList = nil
	}
	return out
}

func (f *fakeDialCtl) reset(match ctl.DialProxyMatch) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for i := range f.conns {
		conn := &f.conns[i]
		if conn.State != "open" || !fakeConnMatches(match, *conn) {
			continue
		}
		count++
		if !f.ignoreReset {
			conn.State = "closed"
		}
	}
	if count > 0 && len(f.redialOnReset) > 0 {
		f.conns = append(f.conns, f.redialOnReset...)
		f.redialOnReset = nil
	}
	return count
}

func (f *fakeDialCtl) stall(match ctl.DialProxyMatch) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, conn := range f.conns {
		if conn.State == "open" && fakeConnMatches(match, conn) {
			f.stallSeq++
			return fmt.Sprintf("stall-%d", f.stallSeq), nil
		}
	}
	return "", errors.New("fake: no open connection matches")
}

func (f *fakeDialCtl) exec() ctl.ExecResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.execFn != nil {
		stdout, exit := f.execFn()
		return ctl.ExecResult{ExitCode: exit, Stdout: stdout}
	}
	var b strings.Builder
	for _, conn := range f.conns {
		if conn.State == "open" {
			fmt.Fprintf(&b, "%s %s\n", conn.Local, conn.Remote)
		}
	}
	return ctl.ExecResult{Stdout: b.String()}
}

func fakeTargetMatches(filter string, conn ctl.DialProxyConn) bool {
	if filter == "" {
		return true
	}
	if filter == conn.Target || filter == conn.Remote {
		return true
	}
	if ip, _, err := net.SplitHostPort(conn.Remote); err == nil && filter == ip {
		return true
	}
	if host, _, err := net.SplitHostPort(conn.Target); err == nil && filter == host {
		return true
	}
	return false
}

func fakeConnMatches(match ctl.DialProxyMatch, conn ctl.DialProxyConn) bool {
	if match.ID != "" && match.ID != conn.ID {
		return false
	}
	if match.Target != "" && match.Target != conn.Target {
		return false
	}
	if match.Local != "" && match.Local != conn.Local && match.Local != conn.Remote {
		return false
	}
	if match.Remote != "" && match.Remote != conn.Remote && match.Remote != conn.Local {
		return false
	}
	return true
}

func (f *fakeDialCtl) seed(conns ...ctl.DialProxyConn) {
	f.mu.Lock()
	f.conns = append(f.conns, conns...)
	f.mu.Unlock()
}

func (f *fakeDialCtl) addBytes(id string, up, down int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.conns {
		if f.conns[i].ID == id {
			f.conns[i].BytesUp += up
			f.conns[i].BytesDown += down
		}
	}
}

func (f *fakeDialCtl) callsTo(path string) []json.RawMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	var bodies []json.RawMessage
	for _, call := range f.calls {
		if call.Path == path {
			bodies = append(bodies, call.Body)
		}
	}
	return bodies
}

func (f *fakeDialCtl) addedRules() []ctl.DialProxyAddRuleRequest {
	var rules []ctl.DialProxyAddRuleRequest
	for _, body := range f.callsTo("/v1/dialproxy/rule/add") {
		var req ctl.DialProxyAddRuleRequest
		_ = json.Unmarshal(body, &req)
		rules = append(rules, req)
	}
	return rules
}

func (f *fakeDialCtl) removedRules() []string {
	var ids []string
	for _, body := range f.callsTo("/v1/dialproxy/rule/remove") {
		var req ctl.DialProxyRemoveRuleRequest
		_ = json.Unmarshal(body, &req)
		ids = append(ids, req.ID)
	}
	return ids
}

func (f *fakeDialCtl) resets() []ctl.DialProxyMatch {
	var matches []ctl.DialProxyMatch
	for _, body := range f.callsTo("/v1/dialproxy/reset") {
		var req ctl.DialProxyResetRequest
		_ = json.Unmarshal(body, &req)
		matches = append(matches, req.Match)
	}
	return matches
}

func (f *fakeDialCtl) resetIDs() []string {
	var ids []string
	for _, match := range f.resets() {
		ids = append(ids, match.ID)
	}
	return ids
}

func (f *fakeDialCtl) stalls() []ctl.DialProxyMatch {
	var matches []ctl.DialProxyMatch
	for _, body := range f.callsTo("/v1/dialproxy/stall") {
		var req ctl.DialProxyStallRequest
		_ = json.Unmarshal(body, &req)
		matches = append(matches, req.Match)
	}
	return matches
}

func (f *fakeDialCtl) unstalls() []string {
	var ids []string
	for _, body := range f.callsTo("/v1/dialproxy/unstall") {
		var req ctl.DialProxyUnstallRequest
		_ = json.Unmarshal(body, &req)
		ids = append(ids, req.ID)
	}
	return ids
}

func (f *fakeDialCtl) execs() []ctl.ExecRequest {
	var reqs []ctl.ExecRequest
	for _, body := range f.callsTo("/v1/exec") {
		var req ctl.ExecRequest
		_ = json.Unmarshal(body, &req)
		reqs = append(reqs, req)
	}
	return reqs
}

// faultFixture is a cluster of two fake container nodes addressed 10.0.0.1 and
// 10.0.0.2 on net, each with a fake control server and no docker.
type faultFixture struct {
	c     *Cluster
	hostA *fakeDialCtl
	hostB *fakeDialCtl
}

func newFaultFixture(t *testing.T) *faultFixture {
	t.Helper()
	installFakeDocker(t)
	c := &Cluster{
		t:            t,
		project:      "ape2e-fault",
		composeFiles: []string{"compose.yaml"},
		env:          os.Environ(),
		containerIDs: map[string]string{"hostA": "cid-a", "hostB": "cid-b"},
		ctlDirs:      map[string]string{"hostA": t.TempDir(), "hostB": t.TempDir()},
		order:        []string{"hostA", "hostB"},
		nodes:        map[string]*Node{},
		clients:      map[string]*ctl.Client{},
		hookless:     map[string]bool{},
	}
	a := newFakeDialCtl(t, "hostA")
	b := newFakeDialCtl(t, "hostB")
	c.clients["hostA"] = a.client
	c.clients["hostB"] = b.client
	return &faultFixture{c: c, hostA: a, hostB: b}
}

// eachDirection makes hostA's targets reach hostB at 10.0.0.2 and hostB's
// reach hostA at 10.0.0.1.
func eachDirection() faultPlan {
	return faultPlan{targets: func(from, to string) []string {
		switch from {
		case "hostA":
			return []string{"10.0.0.2"}
		case "hostB":
			return []string{"10.0.0.1"}
		}
		return nil
	}}
}

// TestCutAddsRulesAndResets checks that Cut refuses the plan's targets on both
// proxies and resets the connections already open to them.
func TestCutAddsRulesAndResets(t *testing.T) {
	f := newFaultFixture(t)
	registerFaults(f.c, faultPlan{targets: func(from, to string) []string {
		switch from {
		case "hostA":
			return []string{"10.0.0.2"}
		case "hostB":
			return []string{"10.0.0.1", "10.0.0.9"}
		}
		return nil
	}})
	f.hostA.seed(
		ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443", State: "open", Origin: "product"},
		ctl.DialProxyConn{ID: "a-agent", Target: "10.0.0.2:17443", Local: "10.0.0.1:40001", Remote: "10.0.0.2:17443", State: "open", Origin: "agent"},
	)
	f.hostB.seed(ctl.DialProxyConn{ID: "b1", Target: "10.0.0.1:17443", Local: "10.0.0.2:40000", Remote: "10.0.0.1:17443", State: "open", Origin: "product"})

	f.c.Cut(t, "hostA", "hostB")

	if rules := f.hostA.addedRules(); len(rules) != 1 || rules[0].Action != "refuse" || !slices.Equal(rules[0].Targets, []string{"10.0.0.2"}) {
		t.Fatalf("hostA added rules %+v, want one refuse rule for 10.0.0.2", rules)
	}
	if rules := f.hostB.addedRules(); len(rules) != 1 || rules[0].Action != "refuse" || !slices.Equal(rules[0].Targets, []string{"10.0.0.1", "10.0.0.9"}) {
		t.Fatalf("hostB added rules %+v, want one refuse rule for 10.0.0.1 and 10.0.0.9", rules)
	}
	if ids := f.hostA.resetIDs(); !slices.Equal(ids, []string{"a1", "a-agent"}) {
		t.Fatalf("hostA reset %v, want the open product and agent connections", ids)
	}
	if ids := f.hostB.resetIDs(); !slices.Equal(ids, []string{"b1"}) {
		t.Fatalf("hostB reset %v, want the open connection b1", ids)
	}
}

// TestCutResetsConnectionStillDialing checks that a connection still dialing
// when the refuse rules go in is reset once it opens, instead of carrying data
// through the cut.
func TestCutResetsConnectionStillDialing(t *testing.T) {
	f := newFaultFixture(t)
	registerFaults(f.c, eachDirection())
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443", State: "dialing", Origin: "product"})
	f.hostA.dialingOnce["a1"] = true

	f.c.Cut(t, "hostA", "hostB")

	if ids := f.hostA.resetIDs(); !slices.Equal(ids, []string{"a1"}) {
		t.Fatalf("hostA reset %v, want the connection that was dialing when the cut started", ids)
	}
}

// TestResetDialConnsToDoesNotWaitForARedialRefusedAfterTheFirstListing checks
// that a connection the proxy registers after the first listing, which the
// refuse rules stop before it can open, does not keep the reset polling.
func TestResetDialConnsToDoesNotWaitForARedialRefusedAfterTheFirstListing(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", State: "dialing", Origin: "product"})
	f.hostA.dialingOnce["a1"] = true
	f.hostA.redialEachList = true
	f.hostA.redialTarget = "10.0.0.2:17443"
	restore := shortenConnGoneBound(t, 300*time.Millisecond)
	defer restore()

	ids := resetDialConnsTo(t, f.c.DialProxy(t, "hostA"), []string{"10.0.0.2"})

	if !slices.Equal(ids, []string{"a1"}) {
		t.Fatalf("reset %v, want only the connection dialing at the first listing", ids)
	}
}

// TestCutTwiceFails checks that one cluster carries at most one Cut.
func TestCutTwiceFails(t *testing.T) {
	f := newFaultFixture(t)
	registerFaults(f.c, eachDirection())
	f.c.Cut(t, "hostA", "hostB")

	tb := &recordTB{}
	msg := captureFatal(t, tb, func() { f.c.Cut(tb, "hostA", "hostB") })
	if !strings.Contains(msg, "already active") {
		t.Fatalf("second Cut failed with %q, want an already-active message", msg)
	}
}

// TestRestoreRemovesOnlyItsRulesAndIsIdempotent checks that Restore removes the
// rules Cut added, once.
func TestRestoreRemovesOnlyItsRulesAndIsIdempotent(t *testing.T) {
	f := newFaultFixture(t)
	registerFaults(f.c, eachDirection())
	f.c.Cut(t, "hostA", "hostB")

	rules := f.hostA.addedRules()
	f.c.Restore(t)
	if removed := f.hostA.removedRules(); len(removed) != 1 {
		t.Fatalf("hostA removed %v, want the one rule Cut added (%+v)", removed, rules)
	}
	if removed := f.hostB.removedRules(); len(removed) != 1 {
		t.Fatalf("hostB removed %v, want the one rule Cut added", removed)
	}
	f.c.Restore(t)
	if removed := f.hostA.removedRules(); len(removed) != 1 {
		t.Fatalf("a second Restore removed more rules: %v", removed)
	}
}

// TestBlockPairCleanupRemovesOnlyInsertedRules checks that when BlockPair's
// second rule fails to add, its cleanup removes the rule already added and not
// the one that never went in.
func TestBlockPairCleanupRemovesOnlyInsertedRules(t *testing.T) {
	f := newFaultFixture(t)
	f.hostB.failAddAt = 1
	tb := node.NewTB("blockpair", t.TempDir())

	err := node.Guard(func() { f.c.BlockPair(tb, "hostA", "hostB") })
	if err == nil {
		t.Fatal("BlockPair returned; the second rule insertion should have failed the test")
	}
	tb.Close()

	if added := f.hostA.addedRules(); len(added) != 1 {
		t.Fatalf("hostA added %d rules, want the one inserted before the failure", len(added))
	}
	if removed := f.hostA.removedRules(); !slices.Equal(removed, []string{"rule-1"}) {
		t.Fatalf("hostA removed %v, want only rule-1", removed)
	}
	if removed := f.hostB.removedRules(); len(removed) != 0 {
		t.Fatalf("hostB removed %v, but no rule of its insertion succeeded", removed)
	}
}

// TestBlockPairAndCutUndoIndependently checks that undoing a BlockPair leaves
// an active Cut in place, and restoring the Cut leaves the BlockPair's rule.
func TestBlockPairAndCutUndoIndependently(t *testing.T) {
	f := newFaultFixture(t)
	registerFaults(f.c, eachDirection())
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443", State: "open", Origin: "product"})
	f.hostB.seed(ctl.DialProxyConn{ID: "b1", Target: "10.0.0.1:17443", Local: "10.0.0.2:40000", Remote: "10.0.0.1:17443", State: "open", Origin: "product"})
	undoPair := f.c.BlockPair(t, "hostA", "hostB")

	// BlockPair resets the connections itself, so assert that before Cut runs:
	// Cut refuses the same targets and would reset them too, hiding a BlockPair
	// that skipped its own reset.
	if ids := f.hostA.resetIDs(); !slices.Equal(ids, []string{"a1"}) {
		t.Fatalf("hostA reset %v, want the pair's connection a1", ids)
	}
	if ids := f.hostB.resetIDs(); !slices.Equal(ids, []string{"b1"}) {
		t.Fatalf("hostB reset %v, want the pair's connection b1", ids)
	}

	f.c.Cut(t, "hostA", "hostB")

	added := f.hostA.addedRules()
	if len(added) != 2 {
		t.Fatalf("hostA added %d rules, want the pair's and the cut's", len(added))
	}
	if !slices.Equal(added[0].Targets, []string{"10.0.0.2"}) || !slices.Equal(added[1].Targets, []string{"10.0.0.2"}) {
		t.Fatalf("hostA's rules target %v and %v, want 10.0.0.2 for the pair and the cut", added[0].Targets, added[1].Targets)
	}
	addedB := f.hostB.addedRules()
	if len(addedB) != 2 || !slices.Equal(addedB[0].Targets, []string{"10.0.0.1"}) || !slices.Equal(addedB[1].Targets, []string{"10.0.0.1"}) {
		t.Fatalf("hostB's rules are %+v, want 10.0.0.1 for the pair and the cut", addedB)
	}
	undoPair()
	removed := f.hostA.removedRules()
	if !slices.Equal(removed, []string{"rule-1"}) {
		t.Fatalf("undoing the pair removed %v, want only rule-1", removed)
	}
	f.c.Restore(t)
	if removed = f.hostA.removedRules(); !slices.Equal(removed, []string{"rule-1", "rule-2"}) {
		t.Fatalf("restoring the cut removed %v, want rule-2 after the pair's rule", removed)
	}
}

// TestBlockUndoAndUnblockRemoveOnlyTheirRules checks that Block adds a refuse
// and a reset_on_data rule and that its undo, or Unblock, removes exactly those.
func TestBlockUndoAndUnblockRemoveOnlyTheirRules(t *testing.T) {
	f := newFaultFixture(t)

	undo := f.c.Block(t, "hostB", "10.0.0.1")
	rules := f.hostB.addedRules()
	if len(rules) != 2 || rules[0].Action != "refuse" || rules[1].Action != "reset_on_data" {
		t.Fatalf("Block added %+v, want a refuse and a reset_on_data rule", rules)
	}
	if !slices.Equal(rules[0].Targets, []string{"10.0.0.1"}) || !slices.Equal(rules[1].Targets, []string{"10.0.0.1"}) {
		t.Fatalf("Block's rules target %v and %v, want 10.0.0.1", rules[0].Targets, rules[1].Targets)
	}
	undo()
	if removed := f.hostB.removedRules(); !slices.Equal(removed, []string{"rule-2", "rule-1"}) {
		t.Fatalf("Block's undo removed %v, want both rules in reverse order", removed)
	}
	undo()
	if removed := f.hostB.removedRules(); len(removed) != 2 {
		t.Fatalf("a second undo removed more rules: %v", removed)
	}

	f.c.Block(t, "hostB", "10.0.0.1")
	f.c.Unblock(t, "hostB", "10.0.0.1")
	if removed := f.hostB.removedRules(); !slices.Equal(removed, []string{"rule-2", "rule-1", "rule-4", "rule-3"}) {
		t.Fatalf("Unblock removed %v, want the second block's two rules", removed)
	}
	f.c.Unblock(t, "hostB", "10.0.0.1")
	if removed := f.hostB.removedRules(); len(removed) != 4 {
		t.Fatalf("a second Unblock removed more rules: %v", removed)
	}
}

// TestStallConnFindsTheRemoteOwnersProxy checks that a connection listed on the
// accepting node is stalled through the dialer's proxy, and that the undo is
// idempotent.
func TestStallConnFindsTheRemoteOwnersProxy(t *testing.T) {
	f := newFaultFixture(t)
	conn := TCPConn{Local: "10.0.0.1:17443", Remote: "10.0.0.2:40000"}
	f.hostB.seed(ctl.DialProxyConn{ID: "b1", Target: "10.0.0.1:17443", Local: "10.0.0.2:40000", Remote: "10.0.0.1:17443", State: "open", Origin: "agent"})

	undo := f.c.StallConn(t, "hostA", conn)

	if asked := f.hostA.stalls(); len(asked) != 0 {
		t.Fatalf("hostA's proxy was asked to stall: %+v", asked)
	}
	if asked := f.hostB.stalls(); len(asked) != 1 || asked[0].Local != conn.Local || asked[0].Remote != conn.Remote {
		t.Fatalf("hostB's proxy stall requests = %+v, want Local %s and Remote %s", asked, conn.Local, conn.Remote)
	}
	undo()
	if unstalled := f.hostB.unstalls(); !slices.Equal(unstalled, []string{"stall-1"}) {
		t.Fatalf("unstalled %v, want stall-1", unstalled)
	}
	undo()
	if unstalled := f.hostB.unstalls(); len(unstalled) != 1 {
		t.Fatalf("a second undo unstalled more: %v", unstalled)
	}
}

// TestResetConnFailsWhenTheFourTupleSurvives checks that ResetConn fails the
// test when the dial proxy reports a reset but the four-tuple is still
// established.
func TestResetConnFailsWhenTheFourTupleSurvives(t *testing.T) {
	f := newFaultFixture(t)
	conn := TCPConn{Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443"}
	f.hostA.seed(ctl.DialProxyConn{ID: "a1", Target: "10.0.0.2:17443", Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443", State: "open", Origin: "product"})
	f.hostA.ignoreReset = true
	f.hostA.execFn = func() (string, int) { return "10.0.0.1:40000 10.0.0.2:17443\n", 0 }
	restore := shortenConnGoneBound(t, 300*time.Millisecond)
	defer restore()

	tb := node.NewTB("resetconn", t.TempDir())
	err := node.Guard(func() { f.c.ResetConn(tb, "hostA", conn) })
	tb.Close()
	if err == nil {
		t.Fatal("ResetConn returned; it should have failed the test when the four-tuple survived the reset")
	}
	if !strings.Contains(err.Error(), "still established after its dial proxy reset it") {
		t.Fatalf("ResetConn failed with %q, want the four-tuple still established", err)
	}
}

// TestResetConnFailsWhenNoProxyHoldsTheConnection checks that ResetConn fails
// the test rather than falling back to a direct socket operation.
func TestResetConnFailsWhenNoProxyHoldsTheConnection(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.execFn = func() (string, int) { return "10.0.0.1:40000 10.0.0.2:17443\n", 0 }
	tb := node.NewTB("resetconn", t.TempDir())

	err := node.Guard(func() {
		f.c.ResetConn(tb, "hostA", TCPConn{Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443"})
	})
	tb.Close()
	if err == nil || !strings.Contains(err.Error(), "no dial proxy holds") {
		t.Fatalf("ResetConn failed with %v, want a no-proxy-holds message", err)
	}
}

// TestConnsReadsTheTableWithoutRoot checks that Conns runs ss through the
// node's ordinary exec route.
func TestConnsReadsTheTableWithoutRoot(t *testing.T) {
	f := newFaultFixture(t)
	f.hostA.execFn = func() (string, int) { return "10.0.0.1:40000 10.0.0.2:17443\n", 0 }

	conns := f.c.Conns(t, "hostA", "10.0.0.2:17443")
	want := TCPConn{Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443"}
	if len(conns) != 1 || conns[0] != want {
		t.Fatalf("Conns = %+v, want %+v", conns, want)
	}
	execs := f.hostA.execs()
	if len(execs) != 1 || !slices.Equal(execs[0].Argv, []string{"ss", "-Htn", "state", "established"}) {
		t.Fatalf("exec requests = %+v, want one ss -Htn state established", execs)
	}
}

// TestFaultCallsFailForHooklessNode checks that every fault call naming a node
// without a dial proxy fails the test.
func TestFaultCallsFailForHooklessNode(t *testing.T) {
	conn := TCPConn{Local: "10.0.0.1:40000", Remote: "10.0.0.2:17443"}
	cases := []struct {
		name string
		call func(c *Cluster, tb testing.TB)
	}{
		{"Cut", func(c *Cluster, tb testing.TB) { c.Cut(tb, "hostA", "hostB") }},
		{"Block", func(c *Cluster, tb testing.TB) { c.Block(tb, "hostB", "10.0.0.1") }},
		{"Unblock", func(c *Cluster, tb testing.TB) { c.Unblock(tb, "hostB", "10.0.0.1") }},
		{"BlockPair", func(c *Cluster, tb testing.TB) { c.BlockPair(tb, "hostA", "hostB") }},
		{"Conns", func(c *Cluster, tb testing.TB) { c.Conns(tb, "hostB", "10.0.0.1:1") }},
		{"ResetConn", func(c *Cluster, tb testing.TB) { c.ResetConn(tb, "hostB", conn) }},
		{"StallConn", func(c *Cluster, tb testing.TB) { c.StallConn(tb, "hostB", conn) }},
		{"DialCounter", func(c *Cluster, tb testing.TB) { c.DialCounter(tb, "hostB", "10.0.0.1") }},
		{"DialBytes", func(c *Cluster, tb testing.TB) { c.DialBytes(tb, "hostB", "10.0.0.1") }},
		{"ResetConnsTo", func(c *Cluster, tb testing.TB) { c.ResetConnsTo(tb, "hostB", "10.0.0.1") }},
	}
	for _, tc := range cases {
		f := newFaultFixture(t)
		registerFaults(f.c, eachDirection())
		f.c.hookless["hostB"] = true
		tb := node.NewTB(tc.name, t.TempDir())
		err := node.Guard(func() { tc.call(f.c, tb) })
		tb.Close()
		if err == nil {
			t.Errorf("%s on a hookless node returned, want a failed test", tc.name)
		}
	}
}

// shortenConnGoneBound lowers the wait for a reset connection to leave the
// table and returns the restore function.
func shortenConnGoneBound(t *testing.T, bound time.Duration) func() {
	t.Helper()
	previous := connGoneBound
	connGoneBound = bound
	return func() { connGoneBound = previous }
}

// TestTopologyFaultPlans checks the dial targets each topology registers with
// Cut.
func TestTopologyFaultPlans(t *testing.T) {
	addr := func(node, network string) string { return node + "/" + network }
	cases := []struct {
		name string
		topo Topology
		from string
		to   string
		want []string
	}{
		{"TopoFlat", TopoFlat(3), "hostA", "hostB", []string{"hostB/net"}},
		{"TopoRelay", TopoRelay(2, 1), "relay1", "hostA", []string{"hostA/net"}},
		{"TopoNAT", TopoNAT, "hostB", "hostA", []string{"router/lanb", "router/lanb2"}},
		{"TopoMITM", TopoMITM, "hostB", "hostA", []string{"router/lanb"}},
		{"TopoPortForward", TopoPortForward, "hostB", "hostA", []string{"router/wan"}},
	}
	for _, tc := range cases {
		if tc.topo.faults == nil {
			t.Errorf("%s registers no fault plan", tc.name)
			continue
		}
		got := tc.topo.faults(addr).targets(tc.from, tc.to)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: %s -> %s targets = %v, want %v", tc.name, tc.from, tc.to, got, tc.want)
		}
	}

	if got := TopoNAT.faults(addr).targets("hostA", "hostB"); len(got) != 0 {
		t.Errorf("TopoNAT: hostA -> hostB targets = %v, want none", got)
	}
	if got := TopoMITM.faults(addr).targets("hostA", "hostB"); len(got) != 0 {
		t.Errorf("TopoMITM: hostA -> hostB targets = %v, want none", got)
	}
	if got := TopoPortForward.faults(addr).targets("hostA", "hostB"); len(got) != 0 {
		t.Errorf("TopoPortForward: hostA -> hostB targets = %v, want none", got)
	}
}
