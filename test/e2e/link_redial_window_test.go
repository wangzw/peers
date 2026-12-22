//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// lrwGrace, lrwRedialFor and lrwReconnectMax are the acceptance's
	// link.reconnect_grace, link.redial_for and link.reconnect_max values.
	lrwGrace        = 20 * time.Second
	lrwRedialFor    = time.Minute
	lrwReconnectMax = 10 * time.Second
	// lrwDialTimeout is the default link.dial_timeout, which the acceptances
	// add to the redial window.
	lrwDialTimeout = 5 * time.Second
	// lrwQuiet is the 60 seconds of quiet the acceptances observe after the
	// window and dial timeout.
	lrwQuiet = 60 * time.Second
	// lrwMeasureSlack is the tolerance for the time between the test's stop or
	// start call and the product's own clock reading, plus scheduler delay.
	lrwMeasureSlack = time.Second
	// lrwStartBound is the one second within which a restarted dialer starts its
	// first attempt, plus measurement slack for starting the process.
	lrwStartBound = time.Second + 250*time.Millisecond
	// lrwPoll paces observation of a running window.
	lrwPoll = 250 * time.Millisecond

	lrwAliasA = "hostA.peer"
	lrwAliasB = "hostB.peer"
)

func lrwLinkConfig(grace, redial time.Duration) string {
	return harness.ConfigYAML(fmt.Sprintf("link:\n  reconnect_grace: %s\n  redial_for: %s\n  reconnect_max: %s\n", grace, redial, lrwReconnectMax))
}

func lrwStoppedDetail(alias string, redialFor time.Duration) string {
	return fmt.Sprintf("this Broker stopped redialing after link.redial_for (%s) without a link; it reconnects when the peer connects, or run peers broker connect %s", redialFor, alias)
}

func lrwStoppedSuffix(alias string) string {
	return "; this Broker stopped redialing; run peers broker connect " + alias
}

func lrwSleepUntil(at time.Time) {
	if d := time.Until(at); d > 0 {
		time.Sleep(d)
	}
}

// lrwListBroker calls list_brokers and returns alias's entry.
func lrwListBroker(t *testing.T, op *harness.Session, alias string) (mcpserver.BrokerOut, error) {
	t.Helper()
	out, err := rsListBrokers(t, op, time.Now().Add(harness.EventTimeout))
	if err != nil {
		return mcpserver.BrokerOut{}, err
	}
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker, nil
		}
	}
	return mcpserver.BrokerOut{}, fmt.Errorf("%s is not listed", alias)
}

// lrwWaitStopped waits until list_brokers shows alias stopped with the stopped
// status detail and B as the dialer.
func lrwWaitStopped(t *testing.T, bound time.Duration, op *harness.Session, alias string, redialFor time.Duration) mcpserver.BrokerOut {
	t.Helper()
	var entry mcpserver.BrokerOut
	harness.EventuallyPoll(t, bound, "list_brokers shows "+alias+" as stopped", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, op, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != alias {
				continue
			}
			if broker.LinkState != "stopped" {
				return false, "link_state is " + broker.LinkState
			}
			if broker.LocalRole != "dialer" {
				return false, "role is " + broker.LocalRole
			}
			if !strings.Contains(broker.StatusDetail, lrwStoppedDetail(alias, redialFor)) {
				return false, fmt.Sprintf("status_detail %q does not contain the stopped text", broker.StatusDetail)
			}
			entry = broker
			return true, ""
		}
		return false, alias + " is not listed"
	})
	return entry
}

// lrwCheckTerminalList checks peers broker list shows alias with LINK stopped
// and the stopped detail.
func lrwCheckTerminalList(t *testing.T, host *harness.Node, alias string, redialFor time.Duration) {
	t.Helper()
	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		t.Fatalf("peers broker list output is not a table:\n%s", res.Stdout)
	}
	linkAt := sdColumnIndex(header, "LINK")
	detailAt := sdColumnIndex(header, "DETAIL")
	if linkAt < 0 || detailAt < 0 {
		t.Fatalf("peers broker list has no LINK or DETAIL column: %v", header)
	}
	row := sdRowByAlias(header, rows, alias)
	if row == nil {
		t.Fatalf("peers broker list has no row for %s:\n%s", alias, res.Stdout)
	}
	if row[linkAt] != "stopped" {
		t.Fatalf("peers broker list LINK for %s is %q, want stopped:\n%s", alias, row[linkAt], res.Stdout)
	}
	if !strings.Contains(row[detailAt], lrwStoppedDetail(alias, redialFor)) {
		t.Fatalf("peers broker list DETAIL for %s is %q, want the stopped text:\n%s", alias, row[detailAt], res.Stdout)
	}
	jsonRes := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list", "--json"}, nil)
	if jsonRes.ExitCode != 0 {
		t.Fatalf("peers broker list --json exited %d: %s", jsonRes.ExitCode, jsonRes.Stderr)
	}
	var doc struct {
		Brokers []struct {
			Alias        string `json:"alias"`
			LinkState    string `json:"link_state"`
			StatusDetail string `json:"status_detail"`
		} `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(jsonRes.Stdout), &doc); err != nil {
		t.Fatalf("decoding peers broker list --json: %v\n%s", err, jsonRes.Stdout)
	}
	found := false
	for _, b := range doc.Brokers {
		if b.Alias != alias {
			continue
		}
		found = true
		if b.LinkState != "stopped" || !strings.Contains(b.StatusDetail, lrwStoppedDetail(alias, redialFor)) {
			t.Fatalf("peers broker list --json entry = %+v, want stopped with the stopped text", b)
		}
	}
	if !found {
		t.Fatalf("peers broker list --json does not list %s", alias)
	}
}

// lrwConfigGet runs peers-broker config get for key and returns the value.
func lrwConfigGet(t *testing.T, node *harness.Node, key string) string {
	t.Helper()
	bin := progname.Path("/usr/local/bin/peers", progname.Broker)
	res := node.Exec(t, []string{bin, "config", "get", key}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker config get %s exited %d: %s", key, res.ExitCode, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if value, ok := strings.CutPrefix(line, key+" = "); ok {
			return value
		}
	}
	t.Fatalf("peers-broker config get %s printed no line for the key", key)
	return ""
}

// lrwAttemptsTo returns the dial proxy attempts to target at or after since, in
// time order.
func lrwAttemptsTo(t *testing.T, proxy *harness.DialProxy, target string, since time.Time) []harness.DialConn {
	t.Helper()
	var out []harness.DialConn
	for _, conn := range proxy.Attempts() {
		if conn.Target == target && !conn.At.Before(since) {
			out = append(out, conn)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out
}

func lrwRelayDialCount(t *testing.T, relay *harness.RelayNode) int {
	t.Helper()
	lines, err := relay.Gateway().RequestLinesOK()
	if err != nil {
		t.Fatalf("reading the relay gateway's request lines: %v", err)
	}
	prefix := "POST " + relayproto.PathDials + " "
	n := 0
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

func lrwRelayRegistrationCount(t *testing.T, relay *harness.RelayNode) int {
	t.Helper()
	lines, err := relay.Gateway().RequestLinesOK()
	if err != nil {
		t.Fatalf("reading the relay gateway's request lines: %v", err)
	}
	prefix := "POST " + relayproto.PathRegistrations + " "
	n := 0
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

// lrwBrokerLogStart returns the earliest time in node's latest Broker run log.
func lrwBrokerLogStart(t *testing.T, node *harness.Node) time.Time {
	t.Helper()
	var earliest time.Time
	for _, line := range strings.Split(string(node.BrokerLog(t)), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var rec struct {
			Time string `json:"time"`
		}
		if json.Unmarshal([]byte(line), &rec) != nil || rec.Time == "" {
			continue
		}
		ts, err := time.Parse(time.RFC3339Nano, rec.Time)
		if err != nil {
			continue
		}
		if earliest.IsZero() || ts.Before(earliest) {
			earliest = ts
		}
	}
	return earliest
}

// lrwStartRelayCluster starts a two-node relay topology with relay1 and two
// issued keys, one for each node.
func lrwStartRelayCluster(t *testing.T) (*harness.Cluster, *harness.RelayNode, string, string) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)
	return c, relay, keyA, keyB
}

// lrwPairRelayed starts A (not listening, registered at relay) and B (holding a
// relay key, not registering), pairs B to A through the relay and waits for the
// relayed link.
func lrwPairRelayed(t *testing.T, c *harness.Cluster, relay *harness.RelayNode, keyA, keyB string, cfgB, relaysB string) (*harness.Node, *harness.Node, *harness.Session, *harness.Session) {
	t.Helper()
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	start := aNode.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML("broker:\n  listen: \"\"\n"),
		RelaysYAML: harness.RelayEntriesYAML(relay.Entry("r", keyA, true)),
	})
	if !start.Running {
		t.Fatalf("hostA Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	start = bNode.StartBroker(t, harness.BrokerSpec{ConfigYAML: cfgB, RelaysYAML: relaysB})
	if !start.Running {
		t.Fatalf("hostB Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	rsWaitRegistered(t, relay, 1)
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	key := srCreateKey(t, opA)
	address := rstRelayAddress(t, key)
	opB.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key}).MustOK(t)
	rweWaitConnected(t, aNode, lrwAliasB)
	rweWaitConnected(t, bNode, lrwAliasA)
	rpkWaitPath(t, harness.EventTimeout, opB, lrwAliasA, "relayed", relay.Address())
	return aNode, bNode, opA, opB
}

// TestLinkRedialWindowStops checks REQ-broker-pairing-080's direct case, the
// stopped listing and status detail, and REQ-agent-messaging-152's stopped send
// error.
func TestLinkRedialWindowStops(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	cfgB := lrwLinkConfig(lrwGrace, lrwRedialFor)
	srStartBroker(t, aNode, "")
	srStartBroker(t, bNode, cfgB)
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)
	a1 := srSession(t, aNode, "a1")
	b1 := srSession(t, bNode, "b1")
	defer a1.End(t)
	defer b1.End(t)

	key := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, key))
	srConnect(t, opB, aAddr, key.Key).MustOK(t)
	srWaitConnected(t, bNode, lrwAliasA, srRelinkBound)
	srWaitConnected(t, aNode, lrwAliasB, srRelinkBound)
	srWaitRoster(t, a1, "a1", b1, "b1")

	bProxy := c.DialProxy(t, "hostB")
	downAt := time.Now()
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}

	// During the grace period the peer is not stopped; check twice inside the
	// first minute.
	lrwSleepUntil(downAt.Add(25 * time.Second))
	entry, err := lrwListBroker(t, opB, lrwAliasA)
	if err != nil {
		t.Fatalf("list_brokers during grace: %v", err)
	}
	if entry.LinkState == "stopped" {
		t.Fatal("hostA is shown stopped during the first minute")
	}
	if entry.LocalRole != "dialer" {
		t.Fatalf("hostA role = %q, want dialer throughout", entry.LocalRole)
	}
	// Before B stops, a send to the unreachable peer states that B keeps trying.
	early, _ := srSendWithin(t, b1, "a1@hostA.peer", srMark("stopped-early-"))
	early.MustCode(t, "peer_unreachable")
	if !strings.Contains(early.Text, "; this Broker keeps trying to reconnect") {
		t.Fatalf("send before B stops = %q, want the keeps-trying suffix", early.Text)
	}
	lrwSleepUntil(downAt.Add(55 * time.Second))
	if entry, err = lrwListBroker(t, opB, lrwAliasA); err != nil {
		t.Fatalf("list_brokers before the first minute: %v", err)
	}
	if entry.LinkState == "stopped" {
		t.Fatal("hostA is shown stopped before the first minute has passed")
	}

	// From one minute plus twice link.dial_timeout the peer is stopped.
	stoppedAt := downAt.Add(lrwRedialFor + 2*lrwDialTimeout)
	lrwSleepUntil(stoppedAt)
	entry, err = lrwListBroker(t, opB, lrwAliasA)
	if err != nil {
		t.Fatalf("list_brokers at %s: %v", stoppedAt, err)
	}
	if entry.LinkState != "stopped" {
		t.Fatalf("list_brokers at %s shows link_state %q, want stopped", stoppedAt, entry.LinkState)
	}
	if entry.LocalRole != "dialer" {
		t.Fatalf("stopped hostA role = %q, want dialer", entry.LocalRole)
	}
	if !strings.Contains(entry.StatusDetail, lrwStoppedDetail(lrwAliasA, lrwRedialFor)) {
		t.Fatalf("stopped hostA status_detail = %q, want %q", entry.StatusDetail, lrwStoppedDetail(lrwAliasA, lrwRedialFor))
	}
	lrwCheckTerminalList(t, bNode, lrwAliasA, lrwRedialFor)

	attempts := lrwAttemptsTo(t, bProxy, aAddr, downAt)
	// During the first grace period, attempts follow one another within two
	// seconds.
	graceEnd := downAt.Add(lrwGrace)
	var graceAttempts []harness.DialConn
	for _, a := range attempts {
		if a.At.Before(graceEnd) {
			graceAttempts = append(graceAttempts, a)
		}
	}
	if len(graceAttempts) < 5 {
		t.Fatalf("only %d attempts during the %s grace period, want attempts following within 2s; attempts: %v", len(graceAttempts), lrwGrace, lrwAttemptTimes(attempts))
	}
	if first := graceAttempts[0].At.Sub(downAt); first > 2*time.Second+lrwMeasureSlack {
		t.Fatalf("first attempt after the link went down came %s later, want within 2s; attempts: %v", first, lrwAttemptTimes(attempts))
	}
	for i := 1; i < len(graceAttempts); i++ {
		const maxGap = 2*time.Second + lrwMeasureSlack
		if gap := graceAttempts[i].At.Sub(graceAttempts[i-1].At); gap > maxGap {
			t.Fatalf("attempts during grace were %s apart, want within 2s: %v", gap, lrwAttemptTimes(graceAttempts))
		}
	}
	if tail := graceEnd.Sub(graceAttempts[len(graceAttempts)-1].At); tail > 2*time.Second+lrwMeasureSlack {
		t.Fatalf("the last attempt during grace came %s before grace ended, want within 2s: %v", tail, lrwAttemptTimes(graceAttempts))
	}
	// One attempt starts between 30 seconds and one minute after the link went
	// down, and none starts later than the window plus link.dial_timeout.
	sawMiddle := false
	for _, a := range attempts {
		rel := a.At.Sub(downAt)
		if rel >= 30*time.Second && rel <= lrwRedialFor+lrwMeasureSlack {
			sawMiddle = true
		}
		if rel > lrwRedialFor+lrwDialTimeout+lrwMeasureSlack {
			t.Fatalf("an attempt started %s after the link went down, later than %s", rel, lrwRedialFor+lrwDialTimeout)
		}
	}
	if !sawMiddle {
		t.Fatalf("no attempt started between 30s and %s; attempts: %v", lrwRedialFor, lrwAttemptTimes(attempts))
	}

	// During the quiet 60 seconds a send fails at once naming the stopped
	// state and peers broker connect, and starts no attempt.
	beforeSend := len(lrwAttemptsTo(t, bProxy, aAddr, downAt))
	res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("stopped-send-"))
	res.MustCode(t, "peer_unreachable")
	if elapsed > 2*time.Second+lrwMeasureSlack {
		t.Fatalf("send to a stopped peer returned after %s, want at once", elapsed)
	}
	if !strings.HasPrefix(res.Text, "Not sent: Broker hostA.peer has been unreachable since ") ||
		!strings.Contains(res.Text, lrwStoppedSuffix(lrwAliasA)) {
		t.Fatalf("send error = %q, want the stopped suffix %q", res.Text, lrwStoppedSuffix(lrwAliasA))
	}
	time.Sleep(2 * time.Second)
	if got := len(lrwAttemptsTo(t, bProxy, aAddr, downAt)); got != beforeSend {
		t.Fatalf("a failed send to the stopped peer started an attempt: %d -> %d", beforeSend, got)
	}

	quietStart := downAt.Add(lrwRedialFor + lrwDialTimeout)
	quietEnd := quietStart.Add(lrwQuiet)
	lrwSleepUntil(quietEnd)
	finalAttempts := lrwAttemptsTo(t, bProxy, aAddr, downAt)
	if len(finalAttempts) != len(attempts) {
		t.Fatalf("%d attempts after the quiet window, want %d: %v", len(finalAttempts), len(attempts), lrwAttemptTimes(finalAttempts))
	}
	for _, a := range finalAttempts {
		if a.At.After(quietStart.Add(lrwMeasureSlack)) {
			t.Fatalf("an attempt started %s after the link went down, inside the quiet window", a.At.Sub(downAt))
		}
	}
	if entry, err = lrwListBroker(t, opB, lrwAliasA); err != nil {
		t.Fatalf("list_brokers at the end of the quiet window: %v", err)
	}
	if entry.LinkState != "stopped" || entry.LocalRole != "dialer" {
		t.Fatalf("hostA at the end of the quiet window = %+v, want stopped with B as dialer", entry)
	}
}

// TestLinkRedialWindowRestart checks REQ-broker-pairing-080's restart case: a
// restarted dialer starts its attempts within one second and stops one minute
// later without attempts in the quiet 60 seconds.
func TestLinkRedialWindowRestart(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	cfgB := lrwLinkConfig(lrwGrace, lrwRedialFor)
	srStartBroker(t, aNode, "")
	srStartBroker(t, bNode, cfgB)
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	key := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, key))
	srConnect(t, opB, aAddr, key.Key).MustOK(t)
	srWaitConnected(t, bNode, lrwAliasA, srRelinkBound)
	srWaitConnected(t, aNode, lrwAliasB, srRelinkBound)

	bProxy := c.DialProxy(t, "hostB")
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}
	opB.End(t)
	if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostB's Broker exited %d", code)
	}
	startWall := time.Now()
	srStartBroker(t, bNode, cfgB)
	start := lrwBrokerLogStart(t, bNode)
	if start.IsZero() {
		start = startWall
	}
	var first harness.DialConn
	harness.Eventually(t, 10*time.Second, "a restarted B dials A", func() (bool, string) {
		restarted := lrwAttemptsTo(t, bProxy, aAddr, startWall)
		if len(restarted) == 0 {
			return false, "no attempt after B restarted"
		}
		first = restarted[0]
		return true, ""
	})
	if d := first.At.Sub(start); d > lrwStartBound {
		t.Fatalf("the first attempt after B restarted came %s after B's start, want within 1s", d)
	}
	restartBound := start.Add(lrwRedialFor + lrwDialTimeout + lrwMeasureSlack)
	lrwSleepUntil(restartBound.Add(2 * time.Second))
	restartedAttempts := lrwAttemptsTo(t, bProxy, aAddr, startWall)
	sawLate := false
	for _, a := range restartedAttempts {
		rel := a.At.Sub(start)
		if rel > lrwRedialFor+lrwDialTimeout+lrwMeasureSlack {
			t.Fatalf("an attempt after restart started %s after B's start, later than %s", rel, lrwRedialFor+lrwDialTimeout)
		}
		if rel >= 30*time.Second && rel <= lrwRedialFor+lrwMeasureSlack {
			sawLate = true
		}
	}
	if !sawLate {
		t.Fatalf("no attempt after restart started between 30s and %s; attempts: %v", lrwRedialFor, lrwAttemptTimes(restartedAttempts))
	}
	quietStart := start.Add(lrwRedialFor + lrwDialTimeout)
	quietEnd := quietStart.Add(lrwQuiet)
	lrwSleepUntil(quietEnd)
	finalAttempts := lrwAttemptsTo(t, bProxy, aAddr, startWall)
	if len(finalAttempts) != len(restartedAttempts) {
		t.Fatalf("%d attempts after the quiet 60 seconds, want %d: %v", len(finalAttempts), len(restartedAttempts), lrwAttemptTimes(finalAttempts))
	}
	for _, a := range finalAttempts {
		if a.At.After(quietStart.Add(lrwMeasureSlack)) {
			t.Fatalf("an attempt started %s after B's start, inside the quiet 60 seconds", a.At.Sub(start))
		}
	}
	resp, detail := bNode.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("list_brokers after restart: %s", detail.GetMessage())
	}
	foundStopped := false
	for _, broker := range resp.GetBrokers() {
		if broker.GetAlias() == lrwAliasA {
			foundStopped = broker.GetLinkState() == localpb.LinkState_LINK_STATE_STOPPED
		}
	}
	if !foundStopped {
		t.Fatal("B does not show A stopped after its restarted window ended")
	}
}

func lrwAttemptTimes(attempts []harness.DialConn) []string {
	out := make([]string, len(attempts))
	for i, a := range attempts {
		out[i] = a.At.Format("15:04:05.000")
	}
	return out
}

// TestLinkRedialRelayWindow checks REQ-broker-pairing-080's relay case: B's
// attempts to A's relay address reach R during the first minute and none in the
// 60 seconds after.
func TestLinkRedialRelayWindow(t *testing.T) {
	t.Parallel()

	c, relay, keyA, keyB := lrwStartRelayCluster(t)
	cfgB := lrwLinkConfig(lrwGrace, lrwRedialFor)
	relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, false))
	aNode, bNode, opA, opB := lrwPairRelayed(t, c, relay, keyA, keyB, cfgB, relaysB)
	defer opA.End(t)
	defer opB.End(t)
	_ = aNode

	baseline := lrwRelayDialCount(t, relay)
	downAt := time.Now()
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}

	// Attempts reach the relay during the first minute, including after the
	// grace period; the cutoff allows the last round started before the window's
	// end to finish its dial.
	at30 := downAt.Add(30 * time.Second)
	lrwSleepUntil(at30)
	before30 := lrwRelayDialCount(t, relay)
	cutoff := downAt.Add(lrwRedialFor + lrwDialTimeout)
	lrwSleepUntil(cutoff)
	reached := lrwRelayDialCount(t, relay)
	if reached <= baseline {
		t.Fatal("B's attempts did not reach the relay during the first minute")
	}
	if reached <= before30 {
		t.Fatalf("no attempt of B reached the relay after 30 seconds; dials went from %d to %d", before30, reached)
	}
	if got := len(lrwAttemptsTo(t, c.DialProxy(t, "hostB"), relay.Address(), downAt)); got == 0 {
		t.Fatal("B's dial proxy recorded no attempt to the relay during the window")
	}
	lrwSleepUntil(cutoff.Add(lrwQuiet))
	if after := lrwRelayDialCount(t, relay); after != reached {
		t.Fatalf("%d new dials reached the relay in the 60 seconds after the window, want none", after-reached)
	}
	if state := lkStatus(t, bNode, lrwAliasA); state == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
		t.Fatal("the link is connected though A's Broker is stopped")
	}
}

// TestLinkRelayStartsStoppedDialer checks REQ-broker-pairing-092(a): a stopped
// dialer with no relay entry for R begins a new window and connects when a relay
// entry for R is added that does not register.
func TestLinkRelayStartsStoppedDialer(t *testing.T) {
	t.Parallel()

	c, relay, keyA, keyB := lrwStartRelayCluster(t)
	cfgB := lrwLinkConfig(lrwGrace, lrwRedialFor)
	relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, false))
	aNode, bNode, opA, opB := lrwPairRelayed(t, c, relay, keyA, keyB, cfgB, relaysB)
	defer opA.End(t)

	// Clear B's relay entry and restart B: A keeps running and registered at R,
	// B has no entry for R, and the link is down. B's window begins at startup
	// with no address it can try through R, and stops after one minute.
	bNode.WriteRelays(t, "relays: {}\n")
	harness.EventuallyPoll(t, harness.EventTimeout, "B adopts the removed relay entry", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, opB, deadline)
		if err != nil {
			return false, err.Error()
		}
		if len(out.Relays) != 0 {
			return false, fmt.Sprintf("%d relay entries remain", len(out.Relays))
		}
		return true, ""
	})
	opB.End(t)
	if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostB's Broker exited %d", code)
	}
	start := bNode.StartBroker(t, harness.BrokerSpec{ConfigYAML: cfgB, RelaysYAML: "relays: {}\n"})
	if !start.Running {
		t.Fatalf("hostB Broker did not start again: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	opB = srOperator(t, bNode)
	defer func() { opB.End(t) }()
	lrwWaitStopped(t, lrwRedialFor+lrwDialTimeout+15*time.Second, opB, lrwAliasA, lrwRedialFor)

	// Add the entry back with registration off: within ten seconds an attempt
	// reaches the relay and both links are established.
	dialsBefore := lrwRelayDialCount(t, relay)
	added := time.Now()
	bNode.WriteRelays(t, harness.RelayEntriesYAML(relay.Entry("r", keyB, false)))
	const entryBound = 10*time.Second + lrwMeasureSlack
	harness.Eventually(t, entryBound, "an attempt of B reaches A through R and both links connect within 10s", func() (bool, string) {
		if lrwRelayDialCount(t, relay) <= dialsBefore {
			return false, "no dial reached the relay"
		}
		if st := lkStatus(t, bNode, lrwAliasA); st != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, fmt.Sprintf("B sees A as %s", st)
		}
		if st := lkStatus(t, aNode, lrwAliasB); st != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, fmt.Sprintf("A sees B as %s", st)
		}
		return true, ""
	})
	if elapsed := time.Since(added); elapsed > entryBound {
		t.Fatalf("the attempt and link establishment took %s after the entry was added, want within 10s", elapsed)
	}
}

// TestLinkRelayRegistrationRestartsStopped checks REQ-broker-pairing-092(b):
// after the relay restarts and B's registration there is live again, B redials
// A's relay address for one minute and makes no attempt in the 60 seconds
// after.
func TestLinkRelayRegistrationRestartsStopped(t *testing.T) {
	t.Parallel()

	c, relay, keyA, keyB := lrwStartRelayCluster(t)
	cfgB := lrwLinkConfig(lrwGrace, lrwRedialFor)
	relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, true))
	aNode, bNode, opA, opB := lrwPairRelayed(t, c, relay, keyA, keyB, cfgB, relaysB)
	defer opA.End(t)
	defer opB.End(t)
	_ = aNode

	// Stop A: B redials for one minute and then lists A stopped.
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}
	lrwWaitStopped(t, lrwRedialFor+lrwDialTimeout+10*time.Second, opB, lrwAliasA, lrwRedialFor)
	dialsBefore := lrwRelayDialCount(t, relay)
	regsBefore := lrwRelayRegistrationCount(t, relay)

	// Restart the relay and wait for B's new registration.
	relay.Restart(t)
	harness.Eventually(t, 30*time.Second, "B registers at the relay again", func() (bool, string) {
		if lrwRelayRegistrationCount(t, relay) <= regsBefore {
			return false, "no new registration reached the relay"
		}
		return true, ""
	})
	liveAt := time.Now()
	cutoff := liveAt.Add(lrwRedialFor + 2*time.Second)
	lastDial := liveAt
	lastCount := dialsBefore
	sawAfter30 := false
	for time.Now().Before(cutoff) {
		if count := lrwRelayDialCount(t, relay); count > lastCount {
			now := time.Now()
			lastDial = now
			lastCount = count
			if rel := now.Sub(liveAt); rel >= 30*time.Second && rel <= lrwRedialFor {
				sawAfter30 = true
			}
		}
		time.Sleep(lrwPoll)
	}
	// Count new dials exactly at the cutoff.
	cutoffCount := lrwRelayDialCount(t, relay)
	if cutoffCount <= dialsBefore {
		t.Fatal("B made no attempt through the relay after its registration returned")
	}
	if !sawAfter30 {
		t.Fatalf("no dial reached the relay between 30s and %s after its registration; last at %s", lrwRedialFor, lastDial.Sub(liveAt))
	}
	lrwSleepUntil(cutoff.Add(lrwQuiet))
	if after := lrwRelayDialCount(t, relay); after != cutoffCount {
		t.Fatalf("%d new dials reached the relay in the 60 seconds after the window, want none", after-cutoffCount)
	}
	if state := lkStatus(t, bNode, lrwAliasA); state == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
		t.Fatal("the link is connected though A's Broker is stopped")
	}
}

// TestLinkRedialForKey checks REQ-broker-config-178: link.redial_for defaults to
// ten minutes, 40 seconds set through set_config bounds B's attempts, and 60
// seconds edited into B's configuration file takes effect without restarting B.
func TestLinkRedialForKey(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	if start := aNode.StartBroker(t, harness.BrokerSpec{
		RelaysYAML: harness.RelayEntriesYAML(relay.Entry("r", keyA, true)),
	}); !start.Running {
		t.Fatalf("hostA Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	if start := bNode.StartBroker(t, harness.BrokerSpec{}); !start.Running {
		t.Fatalf("hostB Broker did not start: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	rsWaitRegistered(t, relay, 1)
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	key := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, key))
	srConnect(t, opB, aAddr, key.Key).MustOK(t)
	srWaitConnected(t, bNode, lrwAliasA, srRelinkBound)
	srWaitConnected(t, aNode, lrwAliasB, srRelinkBound)
	if out, err := rsListBrokers(t, opB, time.Now().Add(harness.EventTimeout)); err == nil {
		for _, broker := range out.Brokers {
			if broker.Alias == lrwAliasA && broker.LinkPath != "direct" {
				t.Fatalf("the link to A is %q, want direct", broker.LinkPath)
			}
		}
	}

	// Default value read through get_config and peers-broker config get.
	resp, detail := bNode.Oracle().GetConfig(t, "link.redial_for")
	if detail != nil {
		t.Fatalf("get_config link.redial_for: %s", detail.GetMessage())
	}
	if got := resp.GetEntries()[0].GetValue().GetDurationValue().AsDuration(); got != 10*time.Minute {
		t.Fatalf("default link.redial_for = %s, want 10m", got)
	}
	if got := lrwConfigGet(t, bNode, "link.redial_for"); got != "10m0s" {
		t.Fatalf("peers-broker config get link.redial_for = %q, want 10m", got)
	}

	for _, setting := range []struct{ key, value string }{
		{"link.reconnect_grace", "20s"},
		{"link.reconnect_max", "10s"},
		{"link.redial_for", "40s"},
	} {
		if err := lrwSetConfigValue(t, opB, setting.key, setting.value); err != nil {
			t.Fatalf("set_config %s %s: %v", setting.key, setting.value, err)
		}
	}
	if got := lrwConfigGet(t, bNode, "link.redial_for"); got != "40s" {
		t.Fatalf("peers-broker config get link.redial_for after set = %q, want 40s", got)
	}

	bProxy := c.DialProxy(t, "hostB")
	downAt := time.Now()
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}
	bound := downAt.Add(40*time.Second + lrwDialTimeout)
	lrwSleepUntil(bound.Add(lrwMeasureSlack + time.Second))
	attempts := lrwAttemptsTo(t, bProxy, aAddr, downAt)
	graceEnd := downAt.Add(lrwGrace)
	var graceAttempts []harness.DialConn
	for _, a := range attempts {
		rel := a.At.Sub(downAt)
		if a.At.Before(graceEnd) {
			graceAttempts = append(graceAttempts, a)
		}
		if rel > 40*time.Second+lrwDialTimeout+lrwMeasureSlack {
			t.Fatalf("an attempt started %s after the link went down, later than %s", rel, 40*time.Second+lrwDialTimeout)
		}
	}
	if len(graceAttempts) < 10 {
		t.Fatalf("only %d attempts during the 20s grace period, want attempts following within 2s; attempts: %v", len(graceAttempts), lrwAttemptTimes(attempts))
	}
	if first := attempts[0].At.Sub(downAt); first > 2*time.Second+lrwMeasureSlack {
		t.Fatalf("first attempt after the link went down came %s later, want within 2s; attempts: %v", first, lrwAttemptTimes(attempts))
	}
	for i := 1; i < len(graceAttempts); i++ {
		if gap := graceAttempts[i].At.Sub(graceAttempts[i-1].At); gap > 2*time.Second+lrwMeasureSlack {
			t.Fatalf("attempts during the 20s grace period were %s apart, want within 2s", gap)
		}
	}
	if tail := graceEnd.Sub(graceAttempts[len(graceAttempts)-1].At); tail > 2*time.Second+lrwMeasureSlack {
		t.Fatalf("the last attempt during the 20s grace period came %s before it ended, want within 2s: %v", tail, lrwAttemptTimes(graceAttempts))
	}
	quietStart := downAt.Add(40*time.Second + lrwDialTimeout)
	lrwSleepUntil(quietStart.Add(lrwQuiet))
	afterQuiet := lrwAttemptsTo(t, bProxy, aAddr, downAt)
	if len(afterQuiet) != len(attempts) {
		t.Fatalf("%d attempts after the quiet 60 seconds, want %d", len(afterQuiet), len(attempts))
	}
	for _, a := range afterQuiet {
		if a.At.After(quietStart.Add(lrwMeasureSlack)) {
			t.Fatalf("an attempt started %s after the link went down, inside the quiet 60 seconds", a.At.Sub(downAt))
		}
	}

	// Edit the configuration file to 60 seconds without restarting B, restore
	// the link, then stop A again: no attempt starts later than 1m plus
	// link.dial_timeout and one starts later than 45s.
	bNode.WriteConfig(t, harness.ConfigYAML("link:\n  reconnect_grace: 20s\n  reconnect_max: 10s\n  redial_for: 60s\n"))
	harness.Eventually(t, harness.EventTimeout, "B adopts link.redial_for 60s from its configuration file", func() (bool, string) {
		resp, detail := bNode.Oracle().GetConfig(t, "link.redial_for")
		if detail != nil {
			return false, detail.GetMessage()
		}
		d := resp.GetEntries()[0].GetValue().GetDurationValue().AsDuration()
		return d == time.Minute, fmt.Sprintf("link.redial_for is %s", d)
	})
	aNode = c.Node("hostA")
	if start := aNode.StartBroker(t, harness.BrokerSpec{}); !start.Running {
		t.Fatalf("hostA Broker did not start again: exit %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	// B's stopped record begins a new window when a relay entry for R is added;
	// B then reaches A directly at its listen address.
	bNode.WriteRelays(t, harness.RelayEntriesYAML(harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyB, Register: false}))
	srWaitConnected(t, bNode, lrwAliasA, 15*time.Second)
	srWaitConnected(t, aNode, lrwAliasB, 15*time.Second)
	// Remove the temporary relay entry so the second window's attempts are the
	// direct address alone.
	bNode.WriteRelays(t, "relays: {}\n")
	harness.EventuallyPoll(t, harness.EventTimeout, "B adopts the removed relay entry", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, opB, deadline)
		if err != nil {
			return false, err.Error()
		}
		if len(out.Relays) != 0 {
			return false, fmt.Sprintf("%d relay entries remain", len(out.Relays))
		}
		return true, ""
	})
	srWaitConnected(t, bNode, lrwAliasA, 10*time.Second)

	downAt2 := time.Now()
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker the second time exited %d", code)
	}
	bound2 := downAt2.Add(time.Minute + lrwDialTimeout)
	lrwSleepUntil(bound2.Add(lrwMeasureSlack + time.Second))
	attempts2 := lrwAttemptsTo(t, bProxy, aAddr, downAt2)
	sawAfter45 := false
	for _, a := range attempts2 {
		rel := a.At.Sub(downAt2)
		if rel > time.Minute+lrwDialTimeout+lrwMeasureSlack {
			t.Fatalf("an attempt started %s after the link went down, later than %s", rel, time.Minute+lrwDialTimeout)
		}
		if rel > 45*time.Second {
			sawAfter45 = true
		}
	}
	if !sawAfter45 {
		t.Fatalf("no attempt started later than 45 seconds after the link went down; attempts: %v", lrwAttemptTimes(attempts2))
	}
}

// lrwSetConfigValue sets key through set_config and returns the error result's
// text when the call failed.
func lrwSetConfigValue(t *testing.T, s *harness.Session, key, value string) error {
	t.Helper()
	r := s.Call(t, "set_config", map[string]any{"key": key, "value": value})
	if !r.IsError {
		return nil
	}
	return fmt.Errorf("%s", r.Text)
}

// TestLinkRedialForKeyConstraint checks REQ-broker-config-179: a value below
// link.reconnect_grace is refused on either key through the tool and terminal,
// a violating file edit is not adopted, and the dialer keeps the default
// ten-minute window past one minute plus link.dial_timeout.
func TestLinkRedialForKeyConstraint(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	srStartBroker(t, aNode, "")
	srStartBroker(t, bNode, "")
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

	key := srCreateKey(t, opA)
	aAddr := ebInnerAddress(rstDirectAddress(t, key))
	srConnect(t, opB, aAddr, key.Key).MustOK(t)
	srWaitConnected(t, bNode, lrwAliasA, srRelinkBound)
	srWaitConnected(t, aNode, lrwAliasB, srRelinkBound)

	readDuration := func(node *harness.Node, key string) time.Duration {
		t.Helper()
		resp, detail := node.Oracle().GetConfig(t, key)
		if detail != nil {
			t.Fatalf("get_config %s: %s", key, detail.GetMessage())
		}
		return resp.GetEntries()[0].GetValue().GetDurationValue().AsDuration()
	}
	checkUnchanged := func() {
		t.Helper()
		if got := readDuration(bNode, "link.redial_for"); got != 10*time.Minute {
			t.Fatalf("link.redial_for = %s, want 10m", got)
		}
		if got := readDuration(bNode, "link.reconnect_grace"); got != 2*time.Minute {
			t.Fatalf("link.reconnect_grace = %s, want 2m", got)
		}
	}
	checkUnchanged()

	// set_config refuses a redial_for below the grace period and names both keys.
	r := opB.Call(t, "set_config", map[string]any{"key": "link.redial_for", "value": "1m"})
	if !r.IsError {
		t.Fatal("set_config link.redial_for 1m succeeded, want invalid_argument")
	}
	for _, want := range []string{"link.redial_for", "link.reconnect_grace"} {
		if !strings.Contains(r.Text, want) {
			t.Fatalf("set_config error %q does not name %s", r.Text, want)
		}
	}
	checkUnchanged()

	// The terminal refuses the same value and names both keys.
	bin := progname.Path("/usr/local/bin/peers", progname.Broker)
	if res := bNode.Exec(t, []string{bin, "config", "set", "link.redial_for", "1m"}, nil); res.ExitCode == 0 {
		t.Fatal("peers-broker config set link.redial_for 1m succeeded")
	} else {
		combined := res.Stdout + res.Stderr
		for _, want := range []string{"link.redial_for", "link.reconnect_grace"} {
			if !strings.Contains(combined, want) {
				t.Fatalf("peers-broker config set error %q does not name %s", combined, want)
			}
		}
	}
	checkUnchanged()

	// A grace period above redial_for is refused the same way.
	r = opB.Call(t, "set_config", map[string]any{"key": "link.reconnect_grace", "value": "11m"})
	if !r.IsError {
		t.Fatal("set_config link.reconnect_grace 11m succeeded, want invalid_argument")
	}
	for _, want := range []string{"link.redial_for", "link.reconnect_grace"} {
		if !strings.Contains(r.Text, want) {
			t.Fatalf("set_config grace error %q does not name %s", r.Text, want)
		}
	}
	if res := bNode.Exec(t, []string{bin, "config", "set", "link.reconnect_grace", "11m"}, nil); res.ExitCode == 0 {
		t.Fatal("peers-broker config set link.reconnect_grace 11m succeeded")
	} else {
		combined := res.Stdout + res.Stderr
		for _, want := range []string{"link.redial_for", "link.reconnect_grace"} {
			if !strings.Contains(combined, want) {
				t.Fatalf("peers-broker config set grace error %q does not name %s", combined, want)
			}
		}
	}
	checkUnchanged()

	// Editing the running Broker's configuration file to 1m is not adopted.
	bNode.WriteConfig(t, harness.ConfigYAML("link:\n  redial_for: 1m\n"))
	harness.Eventually(t, harness.EventTimeout, "the invalid cross-key reload is logged", func() (bool, string) {
		log := string(bNode.BrokerLog(t))
		if !strings.Contains(log, "keeping a cross-key group; the combination is invalid") {
			return false, "the reload rejection is not in the run log"
		}
		return true, ""
	})
	checkUnchanged()
	if got := lrwConfigGet(t, bNode, "link.redial_for"); got != "10m0s" {
		t.Fatalf("peers-broker config get link.redial_for after the refused edit = %q, want 10m0s", got)
	}

	// The dialer keeps its default ten-minute window: it still starts an attempt
	// later than one minute plus link.dial_timeout after the link went down.
	bProxy := c.DialProxy(t, "hostB")
	downAt := time.Now()
	if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping hostA's Broker exited %d", code)
	}
	lrwSleepUntil(downAt.Add(time.Minute + lrwDialTimeout + 3*time.Second))
	attempts := lrwAttemptsTo(t, bProxy, aAddr, downAt)
	sawAfterLimit := false
	for _, a := range attempts {
		if a.At.Sub(downAt) > time.Minute+lrwDialTimeout {
			sawAfterLimit = true
		}
	}
	if !sawAfterLimit {
		t.Fatalf("no attempt started later than 1m plus link.dial_timeout after the link went down; attempts: %v", lrwAttemptTimes(attempts))
	}
}
