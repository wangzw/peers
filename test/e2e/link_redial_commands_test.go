//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	lrcPeers = "/usr/local/bin/peers"

	// lrcGrace, lrcRedialFor and lrcReconnectMax are the acceptance's
	// link.reconnect_grace, link.redial_for and link.reconnect_max values for
	// REQ-broker-pairing-082.
	lrcGrace        = 10 * time.Second
	lrcRedialFor    = 20 * time.Second
	lrcReconnectMax = 10 * time.Second
	// lrcDialTimeout is the default link.dial_timeout that the acceptance adds
	// to the redial window.
	lrcDialTimeout = 5 * time.Second
	lrcQuiet       = 60 * time.Second
	lrcSlack       = time.Second
	// lrcStartBound is the one second within which a redial's first attempt
	// starts, plus measurement slack for starting the command or tool call.
	lrcStartBound = time.Second + 250*time.Millisecond

	lrcAliasA = "hostA.peer"
	lrcAliasB = "hostB.peer"
	lrcAliasC = "hostC.peer"

	lrcDialerNotEstablishedSuffix   = "; this Broker keeps trying, and peers broker list shows when it is up."
	lrcAcceptorNotEstablishedSuffix = "; this Broker tries twice more within 2 minutes, and the link returns when the peer connects."
)

func lrcLinkConfig(grace, redial, max time.Duration) string {
	return harness.ConfigYAML(fmt.Sprintf("link:\n  reconnect_grace: %s\n  redial_for: %s\n  reconnect_max: %s\n", grace, redial, max))
}

func lrcStartBroker(t *testing.T, node *harness.Node, config string, env map[string]string) {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, Env: env})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func lrcRunPeers(t *testing.T, node *harness.Node, args ...string) harness.ExecResult {
	t.Helper()
	return node.Exec(t, append([]string{lrcPeers}, args...), nil)
}

func lrcStoppedDetail(alias string, redialFor time.Duration) string {
	return fmt.Sprintf("this Broker stopped redialing after link.redial_for (%s) without a link; it reconnects when the peer connects, or run peers broker connect %s", redialFor, alias)
}

// lrcWaitToolBroker polls list_brokers through op until alias's entry passes
// check, and returns that entry.
func lrcWaitToolBroker(t *testing.T, op *harness.Session, alias string, bound time.Duration, what string, check func(mcpserver.BrokerOut) string) mcpserver.BrokerOut {
	t.Helper()
	var entry mcpserver.BrokerOut
	harness.EventuallyPoll(t, bound, what, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, op, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, b := range out.Brokers {
			if b.Alias != alias {
				continue
			}
			if why := check(b); why != "" {
				return false, why
			}
			entry = b
			return true, ""
		}
		return false, alias + " is not listed"
	})
	return entry
}

func lrcWaitConnectedTool(t *testing.T, op *harness.Session, alias string, bound time.Duration) mcpserver.BrokerOut {
	t.Helper()
	return lrcWaitToolBroker(t, op, alias, bound, "list_brokers shows "+alias+" connected", func(b mcpserver.BrokerOut) string {
		if b.Status != "connected" {
			return "status is " + b.Status
		}
		return ""
	})
}

func lrcWaitStopped(t *testing.T, op *harness.Session, alias string, bound time.Duration) mcpserver.BrokerOut {
	t.Helper()
	return lrcWaitToolBroker(t, op, alias, bound, "list_brokers shows "+alias+" stopped", func(b mcpserver.BrokerOut) string {
		if b.LinkState != "stopped" {
			return "link_state is " + b.LinkState
		}
		if b.LocalRole != "dialer" {
			return "role is " + b.LocalRole
		}
		if want := lrcStoppedDetail(alias, lrcRedialFor); !strings.Contains(b.StatusDetail, want) {
			return fmt.Sprintf("status_detail %q does not contain %q", b.StatusDetail, want)
		}
		return ""
	})
}

func lrcAttemptsSince(t *testing.T, proxy *harness.DialProxy, target string, since time.Time) []harness.DialConn {
	t.Helper()
	var out []harness.DialConn
	for _, conn := range proxy.Attempts() {
		if conn.Target != target && target != "" {
			continue
		}
		if conn.At.Before(since) {
			continue
		}
		out = append(out, conn)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out
}

func lrcAssertAttemptWithin(t *testing.T, proxy *harness.DialProxy, target string, since time.Time, bound time.Duration) harness.DialConn {
	t.Helper()
	attempts := lrcAttemptsSince(t, proxy, target, since)
	if len(attempts) == 0 {
		t.Fatalf("no attempt to %s after %s", target, since.Format(time.RFC3339Nano))
	}
	first := attempts[0]
	if elapsed := first.At.Sub(since); elapsed > bound {
		t.Fatalf("the first attempt to %s started %s after the call, want within %s", target, elapsed, bound)
	}
	return first
}

func lrcAssertNoAttempts(t *testing.T, proxy *harness.DialProxy, since time.Time, what string) {
	t.Helper()
	harness.Consistently(t, lrcSlack, what, func() (bool, string) {
		if attempts := lrcAttemptsSince(t, proxy, "", since); len(attempts) != 0 {
			return false, fmt.Sprintf("%d attempts started, first to %s", len(attempts), attempts[0].Target)
		}
		return true, ""
	})
}

func lrcSleepUntil(at time.Time) {
	if d := time.Until(at); d > 0 {
		time.Sleep(d)
	}
}

func lrcAssertTerminalLink(t *testing.T, res harness.ExecResult, wantLine string) {
	t.Helper()
	if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != wantLine {
		t.Fatalf("peers broker connect exited %d\nstdout: %q, want %q\nstderr: %q", res.ExitCode, res.Stdout, wantLine, res.Stderr)
	}
}

func lrcAssertTerminalNotEstablished(t *testing.T, res harness.ExecResult, acceptor bool) {
	t.Helper()
	if res.ExitCode != 1 || res.Stderr != "" {
		t.Fatalf("peers broker connect exited %d, want 1 with empty standard error\nstdout: %q\nstderr: %q", res.ExitCode, res.Stdout, res.Stderr)
	}
	if n := strings.Count(res.Stdout, "\n"); n != 1 {
		t.Fatalf("peers broker connect wrote %d lines, want one:\n%s", n, res.Stdout)
	}
	line := strings.TrimSuffix(res.Stdout, "\n")
	suffix := lrcDialerNotEstablishedSuffix
	if acceptor {
		suffix = lrcAcceptorNotEstablishedSuffix
	}
	if !strings.HasPrefix(line, "Link not established yet") || !strings.HasSuffix(line, suffix) {
		t.Fatalf("peers broker connect line = %q, want a not-established line ending %q", line, suffix)
	}
}

func lrcToolRedial(t *testing.T, op *harness.Session, broker string) harness.Result {
	t.Helper()
	return op.Call(t, "connect_broker", map[string]any{"broker": broker})
}

func lrcConnectOut(t *testing.T, r harness.Result) mcpserver.ConnectBrokerOut {
	t.Helper()
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	return out
}

func lrcExportCard(t *testing.T, node *harness.Node) string {
	t.Helper()
	res := lrcRunPeers(t, node, "broker", "card")
	if res.ExitCode != 0 {
		t.Fatalf("peers broker card exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	card := strings.TrimSpace(res.Stdout)
	if card == "" || strings.Contains(card, "\n") || !strings.HasPrefix(card, "pcard1.") {
		t.Fatalf("peers broker card printed %q, want one pcard1 card", res.Stdout)
	}
	return card
}

func lrcAddCard(t *testing.T, node *harness.Node, card, role string, extra ...string) harness.ExecResult {
	t.Helper()
	args := append([]string{"broker", "add", card, "--role", role}, extra...)
	return lrcRunPeers(t, node, args...)
}

func lrcDialerAddLine(alias string) string {
	return fmt.Sprintf("On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect %s dials it again.", alias)
}

const lrcAcceptorAddLine = "On the other side, add this side's card with --role dialer."

// lrcObserveStopWindow waits through the quiet period after a dialer's link
// went down and checks REQ-broker-pairing-082 (a)'s attempt pattern: attempts
// within 2 seconds of one another through the 10-second grace period, one in
// [12s, 20s], none later than 20s plus link.dial_timeout, none in the 60
// seconds after that, and the peer listed stopped.
func lrcObserveStopWindow(t *testing.T, op *harness.Session, proxy *harness.DialProxy, target, alias string, downAt time.Time) {
	t.Helper()
	quietStart := downAt.Add(lrcRedialFor + lrcDialTimeout)
	quietEnd := quietStart.Add(lrcQuiet)
	lrcSleepUntil(quietEnd)

	attempts := lrcAttemptsSince(t, proxy, target, downAt)
	if len(attempts) == 0 {
		t.Fatalf("no attempt to %s after the link went down", target)
	}
	graceEnd := downAt.Add(lrcGrace)
	var graceAttempts []harness.DialConn
	for _, a := range attempts {
		if a.At.Before(graceEnd) {
			graceAttempts = append(graceAttempts, a)
		}
	}
	if len(graceAttempts) < 4 {
		t.Fatalf("only %d attempts during the %s grace period, want attempts following one another within 2s", len(graceAttempts), lrcGrace)
	}
	if d := graceAttempts[0].At.Sub(downAt); d > 2*time.Second+lrcSlack {
		t.Fatalf("the first attempt after the link went down came %s later, want within 2s", d)
	}
	for i := 1; i < len(graceAttempts); i++ {
		if gap := graceAttempts[i].At.Sub(graceAttempts[i-1].At); gap > 2*time.Second+lrcSlack {
			t.Fatalf("attempts during the grace period were %s apart, want within 2s", gap)
		}
	}
	sawMiddle := false
	for _, a := range attempts {
		rel := a.At.Sub(downAt)
		if rel >= 12*time.Second && rel <= lrcRedialFor+lrcSlack {
			sawMiddle = true
		}
		if rel > lrcRedialFor+lrcDialTimeout+lrcSlack {
			t.Fatalf("an attempt started %s after the link went down, later than %s", rel, lrcRedialFor+lrcDialTimeout)
		}
	}
	if !sawMiddle {
		t.Fatalf("no attempt started between 12s and %s after the link went down", lrcRedialFor)
	}
	for _, a := range attempts {
		if a.At.After(quietStart.Add(lrcSlack)) {
			t.Fatalf("an attempt started %s after the link went down, inside the %s quiet period", a.At.Sub(downAt), lrcQuiet)
		}
	}
	lrcWaitStopped(t, op, alias, harness.ToolWaitBound("list_brokers"))
}

// TestREQBrokerPairing082_RedialStoppedDialer covers REQ-broker-pairing-082
// (a): after A, the dialer B's peer, stops and then restarts while A's startup
// dial to B is refused at the dial proxy, peers broker connect and connect_broker
// each redial from the stopped state, reach A within 1 second, establish the
// link with no pairing key, and after a second loss B's attempts stop as the
// bounded window specifies.
func TestREQBrokerPairing082_RedialStoppedDialer(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	srStartBroker(t, aNode, "")
	srStartBroker(t, bNode, lrcLinkConfig(lrcGrace, lrcRedialFor, lrcReconnectMax))
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	keyA := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, keyA))
	keyB := srCreateKey(t, opB)
	bAddr := ebInnerAddress(rstDirectAddress(t, keyB))
	srConnect(t, opB, aAddr, keyA.Key).MustOK(t)
	srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
	srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

	aProxy := c.DialProxy(t, "hostA")
	bProxy := c.DialProxy(t, "hostB")

	// A is B's acceptor; stopping A's Broker makes B redial until it stops.
	opA.End(t)
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}
	lrcWaitStopped(t, opB, lrcAliasA, 45*time.Second)

	// Restart A while its startup dial to B is refused, so only B's redial can
	// establish the link.
	aRule := aProxy.AddRule(harness.DialRule{Targets: []string{bAddr}, Action: "refuse"})
	defer aProxy.RemoveRule(aRule)
	restartAt := time.Now()
	lrcStartBroker(t, aNode, "", nil)
	harness.Eventually(t, 10*time.Second, "A's startup dial to B reaches A's dial proxy", func() (bool, string) {
		if len(lrcAttemptsSince(t, aProxy, bAddr, restartAt)) == 0 {
			return false, "no attempt from A to B yet"
		}
		return true, ""
	})

	callStart := time.Now()
	res := lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA)
	lrcAssertTerminalLink(t, res, "Link established, direct.\n")
	lrcAssertAttemptWithin(t, bProxy, aAddr, callStart, lrcStartBound)
	srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
	srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

	// Bring the link down and check B's attempts stop after the window.
	bRule := bProxy.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})
	downAt := time.Now()
	if n := bProxy.Reset(harness.DialMatch{Target: aAddr}); n == 0 {
		t.Fatal("B's dial proxy reset matched no link connection")
	}
	lrcObserveStopWindow(t, opB, bProxy, aAddr, lrcAliasA, downAt)
	bProxy.RemoveRule(bRule)

	// The same with connect_broker given broker alone.
	callStart = time.Now()
	r := lrcToolRedial(t, opB, lrcAliasA)
	out := lrcConnectOut(t, r)
	if out.LinkOutcome != "established" || out.LinkPath != "direct" || out.Host != "" || out.Alias != lrcAliasA {
		t.Fatalf("connect_broker result = %+v, want established direct without shown_host", out)
	}
	lrcAssertAttemptWithin(t, bProxy, aAddr, callStart, lrcStartBound)
	srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
	srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

	bRule = bProxy.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})
	downAt = time.Now()
	if n := bProxy.Reset(harness.DialMatch{Target: aAddr}); n == 0 {
		t.Fatal("B's dial proxy reset matched no link connection")
	}
	lrcObserveStopWindow(t, opB, bProxy, aAddr, lrcAliasA, downAt)
	bProxy.RemoveRule(bRule)
}

// TestREQBrokerPairing082_RedialAcceptor covers REQ-broker-pairing-082 (b):
// B, the dialer, stops redialing A while A, the acceptor, waits; A's peers
// broker connect reaches B within 1 second and establishes the link with no
// pairing key.
func TestREQBrokerPairing082_RedialAcceptor(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	srStartBroker(t, aNode, "")
	srStartBroker(t, bNode, lrcLinkConfig(lrcGrace, lrcRedialFor, lrcReconnectMax))
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	keyA := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, keyA))
	keyB := srCreateKey(t, opB)
	bAddr := ebInnerAddress(rstDirectAddress(t, keyB))
	srConnect(t, opB, aAddr, keyA.Key).MustOK(t)
	srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
	srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

	aProxy := c.DialProxy(t, "hostA")
	bProxy := c.DialProxy(t, "hostB")
	bRule := bProxy.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})
	defer bProxy.RemoveRule(bRule)
	if n := bProxy.Reset(harness.DialMatch{Target: aAddr}); n == 0 {
		t.Fatal("B's dial proxy reset matched no link connection")
	}
	lrcWaitStopped(t, opB, lrcAliasA, 45*time.Second)

	lrcWaitToolBroker(t, opA, lrcAliasB, harness.ToolWaitBound("list_brokers"), "A waits for B", func(b mcpserver.BrokerOut) string {
		if b.LocalRole != "acceptor" {
			return "role is " + b.LocalRole
		}
		if b.LinkState != "waiting" {
			return "link_state is " + b.LinkState
		}
		return ""
	})

	callStart := time.Now()
	res := lrcRunPeers(t, aNode, "broker", "connect", lrcAliasB)
	lrcAssertTerminalLink(t, res, "Link established, direct.\n")
	lrcAssertAttemptWithin(t, aProxy, bAddr, callStart, lrcStartBound)
	srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)
	srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
}

// TestREQBrokerPairing082_PeerNamesAndForms covers REQ-broker-pairing-082 (c)
// and (d): an alias two peers report is refused listing both candidates and C's
// fingerprint prefix dials C only; an unknown name and an address without --key
// fail without an attempt, and each invalid connect_broker combination returns
// invalid_argument naming the two forms without an attempt.
func TestREQBrokerPairing082_PeerNamesAndForms(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(4))
	bNode, cNode, dNode := c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	srStartBroker(t, bNode, "")
	srStartBroker(t, cNode, "broker:\n  alias: hostC\n")
	srStartBroker(t, dNode, "broker:\n  alias: hostC\n")
	opB, opC, opD := srOperator(t, bNode), srOperator(t, cNode), srOperator(t, dNode)

	keyB := srCreateKey(t, opB)
	bAddr := ebInnerAddress(rstDirectAddress(t, keyB))
	// C and D initiate pairing with B, so B is their acceptor and holds their
	// advertised addresses.
	keyC := srCreateKey(t, opC)
	cAddr := ebInnerAddress(rstDirectAddress(t, keyC))
	keyD := srCreateKey(t, opD)
	dAddr := ebInnerAddress(rstDirectAddress(t, keyD))
	fpC := pkIdentityFingerprint(t, cNode)
	fpD := pkIdentityFingerprint(t, dNode)

	keyForC := srCreateKey(t, opB)
	srConnect(t, opC, bAddr, keyForC.Key).MustOK(t)
	keyForD := srCreateKey(t, opB)
	srConnect(t, opD, bAddr, keyForD.Key).MustOK(t)
	harness.EventuallyPoll(t, harness.EventTimeout, "B lists both hostC peers connected", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, opB, deadline)
		if err != nil {
			return false, err.Error()
		}
		found := 0
		for _, b := range out.Brokers {
			if b.Alias != "hostC" || (b.Fingerprint != fpC && b.Fingerprint != fpD) {
				continue
			}
			if b.Status != "connected" {
				return false, fmt.Sprintf("%s status is %s", b.Fingerprint[:8], b.Status)
			}
			found++
		}
		if found != 2 {
			return false, fmt.Sprintf("found %d hostC peers connected, want 2", found)
		}
		return true, ""
	})
	opC.End(t)
	opD.End(t)

	if code := cNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostC's Broker exited %d", code)
	}
	if code := dNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostD's Broker exited %d", code)
	}
	harness.EventuallyPoll(t, harness.EventTimeout, "B lists C and D aliased hostC waiting", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, opB, deadline)
		if err != nil {
			return false, err.Error()
		}
		found := 0
		for _, b := range out.Brokers {
			if b.Alias != "hostC" || (b.Fingerprint != fpC && b.Fingerprint != fpD) {
				continue
			}
			if b.LinkState != "waiting" {
				return false, fmt.Sprintf("%s link_state is %s", b.Fingerprint[:8], b.LinkState)
			}
			found++
		}
		if found != 2 {
			return false, fmt.Sprintf("found %d hostC peers waiting, want 2", found)
		}
		return true, ""
	})

	bProxy := c.DialProxy(t, "hostB")

	// (c) an alias two peers report is refused and makes no attempt.
	since := time.Now()
	res := lrcRunPeers(t, bNode, "broker", "connect", "hostC")
	if res.ExitCode != 1 || res.Stdout != "" {
		t.Fatalf("ambiguous redial exited %d\nstdout: %q\nstderr: %q, want exit 1 and empty stdout", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"ambiguous", "hostC", fpC, fpD} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("ambiguous redial stderr = %q, want it to contain %q", res.Stderr, want)
		}
	}
	if strings.Contains(res.Stderr, "unpaired") {
		t.Errorf("ambiguous redial stderr = %q, want it not to mention unpairing", res.Stderr)
	}

	// (d) unknown peer and an address without --key make no attempt.
	res = lrcRunPeers(t, bNode, "broker", "connect", "nosuchpeer")
	if res.ExitCode != 1 || res.Stdout != "" || !strings.Contains(res.Stderr, "not_found") || !strings.Contains(res.Stderr, "nosuchpeer") {
		t.Fatalf("redial of an unknown peer exited %d\nstdout: %q\nstderr: %q, want exit 1 with not_found", res.ExitCode, res.Stdout, res.Stderr)
	}
	res = lrcRunPeers(t, bNode, "broker", "connect", "203.0.113.10:17443")
	if res.ExitCode != 2 || res.Stdout != "" || !strings.Contains(res.Stderr, "a pairing key is needed to pair with an address; pass --key <key>") {
		t.Fatalf("address without --key exited %d\nstdout: %q\nstderr: %q, want exit 2 naming the needed key", res.ExitCode, res.Stdout, res.Stderr)
	}
	const wantFormError = "Not connected: connect_broker takes either address with key, to pair, or broker alone, to reach a paired peer (code: invalid_argument)"
	for _, args := range []struct {
		name string
		args map[string]any
	}{
		{"address alone", map[string]any{"address": "203.0.113.10:17443"}},
		{"key alone", map[string]any{"key": "K"}},
		{"broker and key", map[string]any{"broker": "hostC", "key": "K"}},
		{"broker and address", map[string]any{"broker": "hostC", "address": "203.0.113.10:17443"}},
	} {
		r := opB.Call(t, "connect_broker", args.args)
		if !r.IsError || !strings.Contains(r.Text, wantFormError) {
			t.Errorf("connect_broker with %s = %q, want error %q", args.name, r.Text, wantFormError)
		}
	}
	lrcAssertNoAttempts(t, bProxy, since, "ambiguous and invalid forms make no attempt")

	// (c) C's 8-digit fingerprint prefix dials C only, as the acceptor B.
	pref := fpC[:8]
	callStart := time.Now()
	res = lrcRunPeers(t, bNode, "broker", "connect", pref)
	lrcAssertTerminalNotEstablished(t, res, true)
	callAttempts := lrcAttemptsSince(t, bProxy, "", callStart)
	if len(lrcAttemptsSince(t, bProxy, cAddr, callStart)) == 0 {
		t.Fatalf("redial by C's prefix made no attempt to C at %s; attempts: %v", cAddr, callAttempts)
	}
	if got := lrcAttemptsSince(t, bProxy, dAddr, callStart); len(got) != 0 {
		t.Fatalf("redial by C's prefix attempted D at %s %d times", dAddr, len(got))
	}
	if got := lrcAttemptsSince(t, bProxy, cAddr, callStart); got[0].At.Sub(callStart) > lrcStartBound {
		t.Fatalf("redial by C's prefix first attempted C %s after the call, want within %s", got[0].At.Sub(callStart), lrcStartBound)
	}
}

// TestREQBrokerPairing083_RedialOutcomes covers REQ-broker-pairing-083 beyond
// case (a)'s direct results: an established relayed link reports established
// through the relay and makes no attempt, a stopped peer gives not established
// within 20 seconds, and an acceptor that knows no address of its dialer gets
// peer_unreachable.
func TestREQBrokerPairing083_RedialOutcomes(t *testing.T) {
	t.Parallel()

	t.Run("relayed established makes no attempt", func(t *testing.T) {
		c := harness.Up(t, harness.TopoRelay(2, 1))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "443")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: relayAddr, Listen: relayAddr})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		apiKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		noListen := "broker:\n  listen: \"\"\n"
		cfg := harness.ConfigYAML(harness.FastTimers, noListen)
		relays := harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "r", Address: relayAddr, APIKey: apiKey, Register: true})
		rstStartBroker(t, aNode, cfg, relays)
		rstStartBroker(t, bNode, cfg, relays)
		opA, opB := rstOperator(t, aNode), rstOperator(t, bNode)
		defer opA.End(t)
		defer opB.End(t)
		rsWaitRegistered(t, relay, 2)

		keyA := srCreateKey(t, opA)
		address := rstRelayAddress(t, keyA)
		srConnect(t, opB, address, keyA.Key).MustOK(t)
		rweWaitConnected(t, aNode, lrcAliasB)
		rweWaitConnected(t, bNode, lrcAliasA)
		rpkWaitPath(t, harness.EventTimeout, opB, lrcAliasA, "relayed", relayAddr)

		dials := c.DialCounter(t, "hostB", "")
		res := lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA)
		lrcAssertTerminalLink(t, res, fmt.Sprintf("Link established through relay %s.\n", relayaddr.Display(relayAddr)))

		r := lrcToolRedial(t, opB, lrcAliasA)
		out := lrcConnectOut(t, r)
		if out.LinkOutcome != "established" || out.LinkPath != "relayed" || out.RelayAddress != relayAddr || out.Host != "" {
			t.Fatalf("connect_broker result = %+v, want established relayed through %s without shown_host", out, relayAddr)
		}
		harness.Consistently(t, lrcSlack, "an established link makes no attempt", func() (bool, string) {
			if got := dials(); got != 0 {
				return false, fmt.Sprintf("%d attempts", got)
			}
			return true, ""
		})
	})

	t.Run("stopped Broker gives not established within 20 seconds", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		srStartBroker(t, aNode, "")
		srStartBroker(t, bNode, "")
		opA, opB := srOperator(t, aNode), srOperator(t, bNode)
		defer opB.End(t)
		keyA := srCreateKey(t, opA)
		aAddr := ebInnerAddress(rstDirectAddress(t, keyA))
		srConnect(t, opB, aAddr, keyA.Key).MustOK(t)
		srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
		srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

		opA.End(t)
		if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping hostA's Broker exited %d", code)
		}
		lrcWaitToolBroker(t, opB, lrcAliasA, harness.EventTimeout, "B notices A is down", func(b mcpserver.BrokerOut) string {
			if b.Status == "connected" {
				return "status is still connected"
			}
			return ""
		})
		start := time.Now()
		res := lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA)
		elapsed := time.Since(start)
		lrcAssertTerminalNotEstablished(t, res, false)
		if elapsed > 20*time.Second {
			t.Fatalf("B's redial returned after %s, want within 20 seconds", elapsed)
		}

		// Stop B's Broker and restart A: A, the acceptor, calls for its dialer B.
		opB.End(t)
		if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping hostB's Broker exited %d", code)
		}
		lrcStartBroker(t, aNode, "", nil)
		start = time.Now()
		res = lrcRunPeers(t, aNode, "broker", "connect", lrcAliasB)
		elapsed = time.Since(start)
		lrcAssertTerminalNotEstablished(t, res, true)
		if elapsed > 20*time.Second {
			t.Fatalf("A's redial returned after %s, want within 20 seconds", elapsed)
		}
	})

	t.Run("acceptor knows no address of its dialer", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		srStartBroker(t, aNode, "")
		lrcStartBroker(t, bNode, harness.ConfigYAML("broker:\n  listen: \"\"\n"), nil)
		opA, opB := srOperator(t, aNode), srOperator(t, bNode)
		defer opA.End(t)
		keyA := srCreateKey(t, opA)
		aAddr := ebInnerAddress(rstDirectAddress(t, keyA))
		// B dials A as the dialer and advertises no address, so A, the
		// acceptor, holds none.
		srConnect(t, opB, aAddr, keyA.Key).MustOK(t)
		srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
		srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

		opB.End(t)
		if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping hostB's Broker exited %d", code)
		}
		lrcWaitToolBroker(t, opA, lrcAliasB, harness.EventTimeout, "A waits for B", func(b mcpserver.BrokerOut) string {
			if b.Status == "connected" {
				return "status is still connected"
			}
			return ""
		})
		want := "no address of hostB.peer is known to this Broker; the link returns when hostB.peer connects to it"
		res := lrcRunPeers(t, aNode, "broker", "connect", lrcAliasB)
		if res.ExitCode != 1 || res.Stdout != "" || !strings.Contains(res.Stderr, "peer_unreachable: "+want) {
			t.Fatalf("redial with no address exited %d\nstdout: %q\nstderr: %q, want peer_unreachable naming no known address", res.ExitCode, res.Stdout, res.Stderr)
		}
		r := lrcToolRedial(t, opA, lrcAliasB)
		if !r.IsError || !strings.HasPrefix(r.Text, "Not connected: ") || !strings.Contains(r.Text, want) || !strings.Contains(r.Text, "(code: peer_unreachable)") {
			t.Fatalf("connect_broker with no address = %q, want Not connected with peer_unreachable", r.Text)
		}
	})
}

// TestREQBrokerPairing084_RedialJSON covers REQ-broker-pairing-084: the JSON
// document of a direct or relayed redial, one that is not established with exit
// 1, an unknown name with empty standard output, and no shown_host member.
func TestREQBrokerPairing084_RedialJSON(t *testing.T) {
	t.Parallel()

	t.Run("direct and not established", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		srStartBroker(t, aNode, "")
		srStartBroker(t, bNode, "")
		opA, opB := srOperator(t, aNode), srOperator(t, bNode)
		defer opA.End(t)
		defer opB.End(t)
		keyA := srCreateKey(t, opA)
		aAddr := ebInnerAddress(rstDirectAddress(t, keyA))
		srConnect(t, opB, aAddr, keyA.Key).MustOK(t)
		srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
		srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

		res := lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA, "--json")
		if res.ExitCode != 0 || res.Stderr != "" {
			t.Fatalf("direct redial --json exited %d\nstdout: %s\nstderr: %q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, `"shown_host"`) || strings.Contains(res.Stdout, `"role"`) {
			t.Fatalf("--json document carries shown_host or role: %s", res.Stdout)
		}
		doc := decodeOneLineJSON[brokerConnectJSONDoc](t, "peers broker connect --json", res.Stdout)
		if doc.Format != 1 || doc.Level != "user" || doc.Alias != lrcAliasA || !pairIsFingerprint(doc.Fingerprint) {
			t.Fatalf("document = %+v, want format 1, level user, alias %s and a fingerprint", doc, lrcAliasA)
		}
		if doc.LinkOutcome != "established" || doc.LinkPath != "direct" || doc.RelayAddress != "" || doc.Host != "" {
			t.Fatalf("document = %+v, want established direct without shown_host or relay_address", doc)
		}

		opA.End(t)
		if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping hostA's Broker exited %d", code)
		}
		lrcWaitToolBroker(t, opB, lrcAliasA, harness.EventTimeout, "B notices A is down", func(b mcpserver.BrokerOut) string {
			if b.Status == "connected" {
				return "status is still connected"
			}
			return ""
		})
		res = lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA, "--json")
		if res.ExitCode != 1 || res.Stderr != "" {
			t.Fatalf("not-established redial --json exited %d\nstdout: %s\nstderr: %q, want exit 1 with empty stderr", res.ExitCode, res.Stdout, res.Stderr)
		}
		doc = decodeOneLineJSON[brokerConnectJSONDoc](t, "peers broker connect --json", res.Stdout)
		if doc.LinkOutcome != "not_established" || doc.LinkPath != "" || doc.RelayAddress != "" || doc.Host != "" {
			t.Fatalf("document = %+v, want not_established without link_path, relay_address or shown_host", doc)
		}
		if strings.Contains(res.Stdout, `"shown_host"`) || strings.Contains(res.Stdout, `"role"`) {
			t.Fatalf("--json document carries shown_host or role: %s", res.Stdout)
		}

		plain := lrcRunPeers(t, bNode, "broker", "connect", "nosuchpeer")
		js := lrcRunPeers(t, bNode, "broker", "connect", "nosuchpeer", "--json")
		if plain.ExitCode != 1 || js.ExitCode != 1 || js.Stdout != "" || js.Stderr != plain.Stderr || plain.Stdout != "" {
			t.Fatalf("unknown name: plain exit %d stdout %q stderr %q; json exit %d stdout %q stderr %q",
				plain.ExitCode, plain.Stdout, plain.Stderr, js.ExitCode, js.Stdout, js.Stderr)
		}
		if !strings.Contains(plain.Stderr, "not_found") {
			t.Fatalf("unknown name stderr = %q, want not_found", plain.Stderr)
		}
	})

	t.Run("relayed keeps the 443 port", func(t *testing.T) {
		c := harness.Up(t, harness.TopoRelay(2, 1))
		aNode, bNode := c.Node("hostA"), c.Node("hostB")
		relayAddr := net.JoinHostPort(c.Addr("relay1", "net"), "443")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: relayAddr, Listen: relayAddr})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		apiKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		noListen := "broker:\n  listen: \"\"\n"
		cfg := harness.ConfigYAML(harness.FastTimers, noListen)
		relays := harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "r", Address: relayAddr, APIKey: apiKey, Register: true})
		rstStartBroker(t, aNode, cfg, relays)
		rstStartBroker(t, bNode, cfg, relays)
		opA, opB := rstOperator(t, aNode), rstOperator(t, bNode)
		defer opA.End(t)
		defer opB.End(t)
		rsWaitRegistered(t, relay, 2)

		keyA := srCreateKey(t, opA)
		address := rstRelayAddress(t, keyA)
		srConnect(t, opB, address, keyA.Key).MustOK(t)
		rweWaitConnected(t, aNode, lrcAliasB)
		rweWaitConnected(t, bNode, lrcAliasA)
		rpkWaitPath(t, harness.EventTimeout, opB, lrcAliasA, "relayed", relayAddr)

		res := lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA, "--json")
		if res.ExitCode != 0 || res.Stderr != "" {
			t.Fatalf("relayed redial --json exited %d\nstdout: %s\nstderr: %q", res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, `"shown_host"`) || strings.Contains(res.Stdout, `"role"`) {
			t.Fatalf("--json document carries shown_host or role: %s", res.Stdout)
		}
		doc := decodeOneLineJSON[brokerConnectJSONDoc](t, "peers broker connect --json", res.Stdout)
		if doc.LinkOutcome != "established" || doc.LinkPath != "relayed" || doc.RelayAddress != relayAddr || doc.Host != "" {
			t.Fatalf("document = %+v, want established relayed through %s keeping its :443 port", doc, relayAddr)
		}
	})
}

// TestREQBrokerPairing093_RedialAfterRejection covers REQ-broker-pairing-093:
// a rejected dialer's redial makes one attempt, is rejected again, and then
// waits out the 60-second quiet window; a refused card-added peer is retried by
// peers broker connect once the other side adds this side's card.
func TestREQBrokerPairing093_RedialAfterRejection(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	srStartBroker(t, aNode, "")
	lrcStartBroker(t, bNode, "link:\n  reconnect_max: 10s\n", nil)
	srStartBroker(t, cNode, "")
	opA, opB, opC := srOperator(t, aNode), srOperator(t, bNode), srOperator(t, cNode)
	defer opA.End(t)
	defer opB.End(t)
	defer opC.End(t)

	keyA := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, keyA))
	srConnect(t, opB, aAddr, keyA.Key).MustOK(t)
	srWaitConnected(t, bNode, lrcAliasA, harness.EventTimeout)
	srWaitConnected(t, aNode, lrcAliasB, harness.EventTimeout)

	opA.Call(t, "disconnect_broker", map[string]any{"broker": lrcAliasB}).MustOK(t)
	lrcWaitToolBroker(t, opB, lrcAliasA, harness.EventTimeout, "B lists A rejected and unpaired", func(b mcpserver.BrokerOut) string {
		if b.LinkState != "rejected" {
			return "link_state is " + b.LinkState
		}
		if !strings.Contains(b.StatusDetail, "unpaired") {
			return "status_detail is " + b.StatusDetail
		}
		return ""
	})

	bProxy := c.DialProxy(t, "hostB")
	dials := c.DialCounter(t, "hostB", "")
	start := time.Now()
	res := lrcRunPeers(t, bNode, "broker", "connect", lrcAliasA)
	if res.ExitCode != 1 || res.Stderr != "" || !strings.HasPrefix(res.Stdout, "Link failed:") || !strings.Contains(res.Stdout, "unpaired") {
		t.Fatalf("redial to unpaired A exited %d\nstdout: %q\nstderr: %q, want Link failed naming the unpaired peer", res.ExitCode, res.Stdout, res.Stderr)
	}
	if len(lrcAttemptsSince(t, bProxy, aAddr, start)) == 0 {
		t.Fatal("redial on B made no attempt to A")
	}
	afterRedial := dials()
	harness.Consistently(t, lrcQuiet, "B makes no further attempt to A for 60 seconds", func() (bool, string) {
		if got := dials(); got != afterRedial {
			return false, fmt.Sprintf("B made %d further attempts", got-afterRedial)
		}
		return true, ""
	})
	lrcWaitToolBroker(t, opB, lrcAliasA, harness.ToolWaitBound("list_brokers"), "B still lists A rejected and unpaired", func(b mcpserver.BrokerOut) string {
		if b.LinkState != "rejected" || !strings.Contains(b.StatusDetail, "unpaired") {
			return fmt.Sprintf("link_state %q, status_detail %q", b.LinkState, b.StatusDetail)
		}
		return ""
	})

	// B adds C's card as dialer before C has added B's card; B's attempt is
	// refused and stops.
	cardC := lrcExportCard(t, cNode)
	add := lrcAddCard(t, bNode, cardC, "dialer")
	if add.ExitCode != 0 {
		t.Fatalf("peers broker add C's card exited %d\nstdout: %s\nstderr: %s", add.ExitCode, add.Stdout, add.Stderr)
	}
	if !strings.Contains(add.Stdout, lrcDialerAddLine(lrcAliasC)) {
		t.Fatalf("peers broker add dialer output = %q, want the dialer order line naming %s", add.Stdout, lrcAliasC)
	}
	lrcWaitToolBroker(t, opB, lrcAliasC, harness.EventTimeout, "B lists C rejected as not holding B's card", func(b mcpserver.BrokerOut) string {
		if b.LinkState != "rejected" {
			return "link_state is " + b.LinkState
		}
		if !strings.Contains(b.StatusDetail, "does not hold this Broker as its peer") {
			return "status_detail is " + b.StatusDetail
		}
		return ""
	})

	// C adds B's card as acceptor; B's redial establishes the link with no
	// further card add.
	cardB := lrcExportCard(t, bNode)
	add = lrcAddCard(t, cNode, cardB, "acceptor")
	if add.ExitCode != 0 {
		t.Fatalf("peers broker add B's card exited %d\nstdout: %s\nstderr: %s", add.ExitCode, add.Stdout, add.Stderr)
	}
	if !strings.Contains(add.Stdout, lrcAcceptorAddLine) {
		t.Fatalf("peers broker add acceptor output = %q, want %q", add.Stdout, lrcAcceptorAddLine)
	}
	res = lrcRunPeers(t, bNode, "broker", "connect", lrcAliasC)
	lrcAssertTerminalLink(t, res, "Link established, direct.\n")
	lrcWaitConnectedTool(t, opB, lrcAliasC, harness.EventTimeout)
	lrcWaitConnectedTool(t, opC, lrcAliasB, harness.EventTimeout)
}

// TestREQBrokerPairing035_CardPeerRemedy covers the card part of
// REQ-broker-pairing-035: a peer added from its card with this side as dialer
// that refuses the dial is listed as not holding this Broker as its peer, with
// the card-again and peer-form remedies and without saying it unpaired; once it
// adds this side's card, peers broker connect retries and links.
func TestREQBrokerPairing035_CardPeerRemedy(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	bNode, cNode := c.Node("hostA"), c.Node("hostB")
	lrcStartBroker(t, bNode, "link:\n  reconnect_max: 10s\n", nil)
	srStartBroker(t, cNode, "")
	opB := srOperator(t, bNode)
	defer opB.End(t)

	cardC := lrcExportCard(t, cNode)
	add := lrcAddCard(t, bNode, cardC, "dialer")
	if add.ExitCode != 0 {
		t.Fatalf("peers broker add exited %d\nstdout: %s\nstderr: %s", add.ExitCode, add.Stdout, add.Stderr)
	}
	if !strings.Contains(add.Stdout, lrcDialerAddLine(lrcAliasB)) {
		t.Fatalf("peers broker add output = %q, want the dialer order line naming %s", add.Stdout, lrcAliasB)
	}
	wantDetail := lrcAliasB + " does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect " + lrcAliasB
	entry := lrcWaitToolBroker(t, opB, lrcAliasB, harness.EventTimeout, "B lists C not holding it as a peer", func(b mcpserver.BrokerOut) string {
		if b.LinkState != "rejected" {
			return "link_state is " + b.LinkState
		}
		if b.StatusDetail != wantDetail {
			return fmt.Sprintf("status_detail %q, want %q", b.StatusDetail, wantDetail)
		}
		return ""
	})
	if strings.Contains(entry.StatusDetail, "unpaired") {
		t.Fatalf("status_detail = %q, want no unpaired wording", entry.StatusDetail)
	}
	res := lrcRunPeers(t, bNode, "broker", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		t.Fatalf("peers broker list is not a table:\n%s", res.Stdout)
	}
	detailAt := sdColumnIndex(header, "DETAIL")
	if detailAt < 0 {
		t.Fatalf("peers broker list has no DETAIL column: %v", header)
	}
	row := sdRowByAlias(header, rows, lrcAliasB)
	if row == nil {
		t.Fatalf("peers broker list has no row for %s:\n%s", lrcAliasB, res.Stdout)
	}
	if row[detailAt] != wantDetail {
		t.Fatalf("peers broker list DETAIL = %q, want %q", row[detailAt], wantDetail)
	}

	cardB := lrcExportCard(t, bNode)
	add = lrcAddCard(t, cNode, cardB, "acceptor")
	if add.ExitCode != 0 {
		t.Fatalf("peers broker add B's card exited %d\nstdout: %s\nstderr: %s", add.ExitCode, add.Stdout, add.Stderr)
	}
	res = lrcRunPeers(t, bNode, "broker", "connect", lrcAliasB)
	lrcAssertTerminalLink(t, res, "Link established, direct.\n")
	srWaitConnected(t, bNode, lrcAliasB, harness.EventTimeout)
	srWaitConnected(t, cNode, "hostA.peer", harness.EventTimeout)
}

// TestREQBrokerPairing075_AddLines covers REQ-broker-pairing-075: the acceptor
// and dialer lines of peers broker add on a running Broker and the dialer line
// with --dir.
func TestREQBrokerPairing075_AddLines(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	bNode, cNode := c.Node("hostA"), c.Node("hostB")
	srStartBroker(t, bNode, "")
	srStartBroker(t, cNode, "")
	cardC := lrcExportCard(t, cNode)

	accept := lrcAddCard(t, bNode, cardC, "acceptor")
	if accept.ExitCode != 0 {
		t.Fatalf("peers broker add --role acceptor exited %d\nstdout: %s\nstderr: %s", accept.ExitCode, accept.Stdout, accept.Stderr)
	}
	if !strings.Contains(accept.Stdout, lrcAcceptorAddLine) {
		t.Fatalf("peers broker add --role acceptor output = %q, want %q", accept.Stdout, lrcAcceptorAddLine)
	}

	dialer := lrcAddCard(t, bNode, cardC, "dialer")
	if dialer.ExitCode != 0 {
		t.Fatalf("peers broker add --role dialer exited %d\nstdout: %s\nstderr: %s", dialer.ExitCode, dialer.Stdout, dialer.Stderr)
	}
	if !strings.Contains(dialer.Stdout, lrcDialerAddLine(lrcAliasB)) {
		t.Fatalf("peers broker add --role dialer output = %q, want the dialer order line naming %s", dialer.Stdout, lrcAliasB)
	}

	dir := filepath.Join(bNode.AccountHome(), "pd-075")
	initRes := bNode.ExecProgram(t, []string{lrcPeers, "init", "--dir", dir, "--alias", "ci-runner"}, progname.Broker, nil)
	if initRes.ExitCode != 0 {
		t.Fatalf("peers-broker init --dir exited %d\nstdout: %s\nstderr: %s", initRes.ExitCode, initRes.Stdout, initRes.Stderr)
	}
	dirDialer := lrcAddCard(t, bNode, cardC, "dialer", "--dir", dir)
	if dirDialer.ExitCode != 0 {
		t.Fatalf("peers broker add --role dialer --dir exited %d\nstdout: %s\nstderr: %s", dirDialer.ExitCode, dirDialer.Stdout, dirDialer.Stderr)
	}
	if !strings.Contains(dirDialer.Stdout, "Broker of persistence directory") {
		t.Fatalf("peers broker add --dir output = %q, want the persistence directory phrase", dirDialer.Stdout)
	}
	if !strings.Contains(dirDialer.Stdout, lrcDialerAddLine(lrcAliasB)) {
		t.Fatalf("peers broker add --dir output = %q, want the dialer order line naming %s", dirDialer.Stdout, lrcAliasB)
	}
}
