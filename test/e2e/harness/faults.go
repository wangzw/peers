package harness

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// Direction selects the netfilter chain a counter watches.
type Direction int

const (
	// Inbound counts packets entering the node: the INPUT chain, SYNs from
	// peerAddr to the watched port.
	Inbound Direction = iota + 1
	// Outbound counts packets leaving the node: the OUTPUT chain, SYNs to
	// peerAddr and the watched port, excluding loopback.
	Outbound
)

// faultPlan tells Cut which dial targets reach the other endpoint. A topology
// registers one after Up has created the cluster. The targets are the
// addresses the dialing side asks its proxy for, not the addresses the far
// side sees: a masquerading router or a forwarded port changes only the latter.
type faultPlan struct {
	// targets returns the targets on from's proxy that reach to. An endpoint
	// with no route to the other has none.
	targets func(from, to string) []string
}

var (
	// faultPlanMu guards faultPlans, activeCuts and activeBlocks.
	faultPlanMu  sync.Mutex
	faultPlans   = map[*Cluster]*faultPlan{}
	activeCuts   = map[*Cluster]*cutState{}
	activeBlocks = map[*Cluster]map[string][]*blockState{}

	// counterSeq numbers the counter rules of one test process, so a read
	// cannot pick up another rule in the same chain.
	counterSeq atomic.Uint64
)

// registerFaults records how Cut and Restore should treat c; a topology's init
// function calls it once Up has created the cluster.
func registerFaults(c *Cluster, plan faultPlan) {
	faultPlanMu.Lock()
	faultPlans[c] = &plan
	faultPlanMu.Unlock()
}

func faultPlanOf(t testing.TB, c *Cluster) *faultPlan {
	t.Helper()
	faultPlanMu.Lock()
	plan := faultPlans[c]
	faultPlanMu.Unlock()
	if plan == nil || plan.targets == nil {
		t.Fatalf("harness: cluster %s: no fault plan; Cut needs a topology that registers one", c.project)
		return nil
	}
	return plan
}

// connGoneBound bounds the wait for a reset connection to leave the table; a
// variable so the harness self-tests can shorten it.
var connGoneBound = EventTimeout

// ruleRef names one dial proxy rule a fault call added.
type ruleRef struct {
	node string
	id   string
}

// removeRuleRefs removes refs in reverse order.
func (c *Cluster) removeRuleRefs(t testing.TB, refs []ruleRef) {
	t.Helper()
	for i := len(refs) - 1; i >= 0; i-- {
		c.DialProxy(t, refs[i].node).RemoveRule(refs[i].id)
	}
}

type cutState struct {
	refs []ruleRef
}

// Cut makes node a and node b unreachable from each other. On each side's dial
// proxy it refuses the targets that reach the other side, and it resets the
// connections already open to them. The test cleanup restores the network even
// when the test does not call Restore.
func (c *Cluster) Cut(t testing.TB, a, b string) {
	t.Helper()
	plan := faultPlanOf(t, c)

	faultPlanMu.Lock()
	if _, active := activeCuts[c]; active {
		faultPlanMu.Unlock()
		t.Fatalf("harness: cluster %s: Cut is already active", c.project)
		return
	}
	st := &cutState{}
	activeCuts[c] = st
	faultPlanMu.Unlock()

	// Register the teardown before adding rules, so a failure midway leaves
	// none behind.
	t.Cleanup(func() { c.restore(t) })

	// Ask for both proxies before adding anything, so a Cut naming a hookless
	// node fails even when that side has no targets.
	proxies := map[string]*DialProxy{a: c.DialProxy(t, a), b: c.DialProxy(t, b)}
	for _, side := range []struct {
		node    string
		targets []string
	}{{a, plan.targets(a, b)}, {b, plan.targets(b, a)}} {
		if len(side.targets) == 0 {
			continue
		}
		id := proxies[side.node].AddRule(DialRule{Targets: side.targets, Action: "refuse"})
		st.refs = append(st.refs, ruleRef{node: side.node, id: id})
	}
	// Refuse rules are in place first, so a connection redialed during the
	// reset is refused rather than opened.
	resetDialConnsTo(t, proxies[a], plan.targets(a, b))
	resetDialConnsTo(t, proxies[b], plan.targets(b, a))
}

// Restore removes the rules Cut inserted. It is idempotent and also runs from
// the test cleanup.
func (c *Cluster) Restore(t testing.TB) {
	t.Helper()
	c.restore(t)
}

func (c *Cluster) restore(t testing.TB) {
	t.Helper()
	faultPlanMu.Lock()
	st := activeCuts[c]
	delete(activeCuts, c)
	faultPlanMu.Unlock()
	if st == nil {
		return
	}
	c.removeRuleRefs(t, st.refs)
	st.refs = nil
}

// blockState is the rules one Block call added.
type blockState struct {
	refs []ruleRef
	once sync.Once
}

func blockKey(from, toAddr string) string {
	return from + "\x00" + toAddr
}

// Block refuses every dial from node to toAddr on the node's dial proxy, and
// resets the node's existing connections to it at their next byte. The block is
// one-directional and covers the node's own dials only: the peer can still
// reach the node. The returned function removes the rules and is idempotent.
func (c *Cluster) Block(t testing.TB, from, toAddr string) (undo func()) {
	t.Helper()
	proxy := c.DialProxy(t, from)
	st := &blockState{}
	faultPlanMu.Lock()
	if activeBlocks[c] == nil {
		activeBlocks[c] = map[string][]*blockState{}
	}
	activeBlocks[c][blockKey(from, toAddr)] = append(activeBlocks[c][blockKey(from, toAddr)], st)
	faultPlanMu.Unlock()

	undo = func() { c.removeBlock(t, from, toAddr, st) }
	// Register the teardown before adding rules, so a failure midway leaves
	// none behind.
	t.Cleanup(undo)
	st.refs = append(st.refs, ruleRef{node: from, id: proxy.AddRule(DialRule{Targets: []string{toAddr}, Action: "refuse"})})
	st.refs = append(st.refs, ruleRef{node: from, id: proxy.AddRule(DialRule{Targets: []string{toAddr}, Action: "reset_on_data"})})
	return undo
}

func (c *Cluster) removeBlock(t testing.TB, from, toAddr string, st *blockState) {
	t.Helper()
	st.once.Do(func() {
		c.removeRuleRefs(t, st.refs)
		st.refs = nil
		faultPlanMu.Lock()
		states := activeBlocks[c][blockKey(from, toAddr)]
		kept := states[:0]
		for _, other := range states {
			if other != st {
				kept = append(kept, other)
			}
		}
		if len(kept) == 0 {
			delete(activeBlocks[c], blockKey(from, toAddr))
		} else {
			activeBlocks[c][blockKey(from, toAddr)] = kept
		}
		faultPlanMu.Unlock()
	})
}

// Unblock removes the rules Block inserted for the pair. The function Block
// returns is the usual way to undo it; Unblock exists for the case where the
// caller did not keep that function. It removes every block for the pair and is
// idempotent.
func (c *Cluster) Unblock(t testing.TB, from, toAddr string) {
	t.Helper()
	// Ask for the proxy even when nothing is tracked, so Unblock on a hookless
	// node fails like every other fault call.
	c.DialProxy(t, from)
	faultPlanMu.Lock()
	states := activeBlocks[c][blockKey(from, toAddr)]
	delete(activeBlocks[c], blockKey(from, toAddr))
	faultPlanMu.Unlock()
	for _, st := range states {
		c.removeBlock(t, from, toAddr, st)
	}
}

// TCPConn is one established TCP connection: its local and remote endpoints, as
// host:port, on the node that lists it.
type TCPConn struct {
	Local  string
	Remote string
}

// BlockPair makes nodes a and b unreachable from each other on every network
// they share: on each node's dial proxy it refuses the other's address on each
// shared network, and it resets the connections already open between them. The
// returned function removes exactly the rules this call added, is idempotent
// and also runs from the test cleanup. Several pairs may be blocked at once,
// and an active Cut is unaffected.
func (c *Cluster) BlockPair(t testing.TB, a, b string) (undo func()) {
	t.Helper()
	shared := sharedNetworks(c.Networks(a), c.Networks(b))
	if err := sharedNetworkError(a, b, shared); err != nil {
		t.Fatalf("%v", err)
		return func() {}
	}
	// Ask for both proxies before adding anything, so a BlockPair naming a
	// hookless node fails.
	proxies := map[string]*DialProxy{a: c.DialProxy(t, a), b: c.DialProxy(t, b)}
	var targetsA, targetsB []string
	for _, network := range shared {
		targetsA = append(targetsA, c.Addr(b, network))
		targetsB = append(targetsB, c.Addr(a, network))
	}
	var refs []ruleRef
	var once sync.Once
	undo = func() {
		once.Do(func() {
			c.removeRuleRefs(t, refs)
			refs = nil
		})
	}
	// Register the teardown before adding rules, so a failure midway leaves
	// none behind.
	t.Cleanup(undo)
	refs = append(refs, ruleRef{node: a, id: proxies[a].AddRule(DialRule{Targets: targetsA, Action: "refuse"})})
	refs = append(refs, ruleRef{node: b, id: proxies[b].AddRule(DialRule{Targets: targetsB, Action: "refuse"})})
	resetDialConnsTo(t, proxies[a], targetsA)
	resetDialConnsTo(t, proxies[b], targetsB)
	return undo
}

// resetDialConnsTo resets the open connections of p whose requested target
// matches one of targets and returns the ids it reset. Agent dials are
// included: connections the test opened through the node agent must be torn
// down too. A dial can be in flight when the refuse rules go in, because the
// proxy checks the rules once before it connects upstream; a connection that is
// dialing in the first listing can open after it and then carry data past the
// cut. The loop therefore keeps polling while such a connection is still
// dialing, and resets it when it opens. A connection the proxy registers after
// the first listing is not waited for: a fault call has already put its refuse
// rules in place, so the rule check refuses it before it can open, and without
// a refuse rule it is a dial started after the call, which this reset does not
// cover.
func resetDialConnsTo(t testing.TB, p *DialProxy, targets []string) []string {
	t.Helper()
	var resetIDs []string
	// initial marks the connections the first listing showed. Only those are
	// waited for or reset again; a later registration is not this reset's.
	initial := map[string]bool{}
	first := true
	deadline := time.Now().Add(connGoneBound)
	for {
		dialing := false
		for _, target := range targets {
			for _, conn := range p.ConnsIncludingAgent(target, false) {
				switch conn.State {
				case "open":
					if first || initial[conn.ID] {
						initial[conn.ID] = true
						if p.Reset(DialMatch{ID: conn.ID}) > 0 {
							resetIDs = append(resetIDs, conn.ID)
						}
					}
				case "dialing":
					if first || initial[conn.ID] {
						initial[conn.ID] = true
						dialing = true
					}
				}
			}
		}
		first = false
		if !dialing {
			return resetIDs
		}
		if time.Now().After(deadline) {
			t.Fatalf("harness: node %s: connections to %v are still dialing after %s; they would open past the reset", p.node, targets, connGoneBound)
		}
		time.Sleep(PollInterval)
	}
}

// sharedNetworkError reports two nodes with no network in common, which
// BlockPair would otherwise silently do nothing about.
func sharedNetworkError(a, b string, shared []string) error {
	if len(shared) == 0 {
		return fmt.Errorf("harness: nodes %s and %s share no network; BlockPair cannot separate them", a, b)
	}
	return nil
}

// Conns returns the established TCP connections on node whose remote end is
// remote, each as host:port with an IPv4-mapped IPv6 address written as plain
// IPv4. remote's host must be an IP literal; it returns no connections when
// there are none. It reads the table as the node's ordinary account.
func (c *Cluster) Conns(t testing.TB, node, remote string) []TCPConn {
	t.Helper()
	if err := connsRemoteError(node, remote); err != nil {
		t.Fatalf("%v", err)
	}
	if c.Hookless(node) {
		t.Fatalf("harness: node %s runs without a dial proxy; the connection table it reports cannot be tied to one", node)
	}
	want, ok := normalizeHostPort(remote)
	if !ok {
		t.Fatalf("harness: node %s: bad remote address %q", node, remote)
	}
	out := c.Node(node).Exec(t, []string{"ss", "-Htn", "state", "established"}, nil)
	if out.ExitCode != 0 {
		t.Fatalf("harness: node %s: listing established connections: exit %d: %s", node, out.ExitCode, strings.TrimSpace(out.Stderr))
	}
	var conns []TCPConn
	for _, line := range strings.Split(out.Stdout, "\n") {
		conn, ok := parseSSConn(line)
		if ok && conn.Remote == want {
			conns = append(conns, conn)
		}
	}
	return conns
}

// connsRemoteError validates the remote end Conns may query: ss lists IP
// endpoints, so a host name would silently match nothing.
func connsRemoteError(node, remote string) error {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		return fmt.Errorf("harness: node %s: bad remote address %q: %v", node, remote, err)
	}
	// An IPv6 zone is part of an IP literal but not of net.ParseIP's input.
	ip := host
	if i := strings.IndexByte(ip, '%'); i >= 0 {
		ip = ip[:i]
	}
	if net.ParseIP(ip) == nil {
		return fmt.Errorf("harness: node %s: remote %q is not an IP literal; ss lists IP endpoints only", node, remote)
	}
	return nil
}

// ResetConn ends the established connection conn on node with a reset, which
// the far end sees; other connections are unaffected. It acts through the
// dial proxy that holds the connection, so it fails the test when conn is not
// established on node or no proxy holds it.
func (c *Cluster) ResetConn(t testing.TB, node string, conn TCPConn) {
	t.Helper()
	conn = normalizeTCPConn(t, node, conn)
	if _, ok := findConn(c.Conns(t, node, conn.Remote), conn.Local); !ok {
		t.Fatalf("harness: node %s: connection %s -> %s is not established", node, conn.Local, conn.Remote)
	}
	holder := c.dialProxyHolding(t, node, conn)
	if count := holder.Reset(DialMatch{Local: conn.Local, Remote: conn.Remote}); count == 0 {
		t.Fatalf("harness: node %s: the dial proxy of %s holds no open connection %s -> %s", node, holder.node, conn.Local, conn.Remote)
	}
	// The proxy resets its upstream leg; the four-tuple on node disappears once
	// the process there sees the reset. Recheck it rather than trust the count.
	deadline := time.Now().Add(connGoneBound)
	for {
		if _, ok := findConn(c.Conns(t, node, conn.Remote), conn.Local); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("harness: node %s: connection %s -> %s is still established after its dial proxy reset it", node, conn.Local, conn.Remote)
		}
		time.Sleep(PollInterval)
	}
}

// StallConn holds delivery on conn in both directions at the dial proxy that
// carries it, so the connection stops carrying data without either end
// receiving a reset; other connections are unaffected. The returned function
// releases the hold, is idempotent and also runs from the test cleanup.
func (c *Cluster) StallConn(t testing.TB, node string, conn TCPConn) (undo func()) {
	t.Helper()
	conn = normalizeTCPConn(t, node, conn)
	holder := c.dialProxyHolding(t, node, conn)
	id := holder.Stall(DialMatch{Local: conn.Local, Remote: conn.Remote})
	var once sync.Once
	undo = func() {
		once.Do(func() { holder.Unstall(id) })
	}
	t.Cleanup(undo)
	return undo
}

// dialProxyHolding returns the dial proxy that carries conn. The connection may
// be listed on the node that accepted it, so it asks node's proxy first and
// then the proxy of the node owning conn.Remote.
func (c *Cluster) dialProxyHolding(t testing.TB, node string, conn TCPConn) *DialProxy {
	t.Helper()
	if proxy := c.proxyHolding(t, node, conn); proxy != nil {
		return proxy
	}
	host, _, err := net.SplitHostPort(conn.Remote)
	if err != nil {
		t.Fatalf("harness: node %s: bad remote address %q: %v", node, conn.Remote, err)
	}
	owner, ok := c.nodeOwning(t, host)
	if !ok || owner == node {
		t.Fatalf("harness: node %s: no dial proxy holds connection %s -> %s", node, conn.Local, conn.Remote)
	}
	if proxy := c.proxyHolding(t, owner, conn); proxy != nil {
		return proxy
	}
	t.Fatalf("harness: node %s: no dial proxy holds connection %s -> %s", node, conn.Local, conn.Remote)
	return nil
}

// proxyHolding returns node's dial proxy when it carries conn.
func (c *Cluster) proxyHolding(t testing.TB, node string, conn TCPConn) *DialProxy {
	t.Helper()
	proxy := c.DialProxy(t, node)
	for _, dc := range proxy.ConnsIncludingAgent("", false) {
		if dc.State != "open" {
			continue
		}
		if (dc.Local == conn.Local && dc.Remote == conn.Remote) || (dc.Local == conn.Remote && dc.Remote == conn.Local) {
			return proxy
		}
	}
	return nil
}

// nodeOwning returns the node that holds host as one of its addresses.
func (c *Cluster) nodeOwning(t testing.TB, host string) (string, bool) {
	t.Helper()
	for _, node := range c.order {
		for _, network := range c.Networks(node) {
			if c.Addr(node, network) == host {
				return node, true
			}
		}
	}
	return "", false
}

// sharedNetworks returns the names common to a and b, in b's order.
func sharedNetworks(a, b []string) []string {
	inA := make(map[string]bool, len(a))
	for _, network := range a {
		inA[network] = true
	}
	var shared []string
	for _, network := range b {
		if inA[network] {
			shared = append(shared, network)
		}
	}
	return shared
}

func findConn(conns []TCPConn, local string) (TCPConn, bool) {
	for _, conn := range conns {
		if conn.Local == local {
			return conn, true
		}
	}
	return TCPConn{}, false
}

func normalizeTCPConn(t testing.TB, node string, conn TCPConn) TCPConn {
	t.Helper()
	local, ok := normalizeHostPort(conn.Local)
	if !ok {
		t.Fatalf("harness: node %s: bad local address %q", node, conn.Local)
	}
	remote, ok := normalizeHostPort(conn.Remote)
	if !ok {
		t.Fatalf("harness: node %s: bad remote address %q", node, conn.Remote)
	}
	return TCPConn{Local: local, Remote: remote}
}

// parseSSConn parses one line of ss -Htn without a state column: the first
// field holding host:port is the local endpoint and the next the remote one.
func parseSSConn(line string) (TCPConn, bool) {
	fields := strings.Fields(line)
	at := -1
	for i, field := range fields {
		if strings.Contains(field, ":") {
			at = i
			break
		}
	}
	if at < 0 || at+1 >= len(fields) {
		return TCPConn{}, false
	}
	local, ok := normalizeHostPort(fields[at])
	if !ok {
		return TCPConn{}, false
	}
	remote, ok := normalizeHostPort(fields[at+1])
	if !ok {
		return TCPConn{}, false
	}
	return TCPConn{Local: local, Remote: remote}, true
}

func normalizeHostPort(addr string) (string, bool) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", false
	}
	return net.JoinHostPort(normalizeHost(host), port), true
}

// normalizeHost writes an IPv4-mapped IPv6 address as plain IPv4: a dual-stack
// listener reports its end that way while the dialing side reports plain IPv4.
func normalizeHost(host string) string {
	ip := net.ParseIP(host)
	if ip == nil {
		return host
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.String()
	}
	return ip.String()
}

// SYNCounter inserts a counting rule for TCP SYNs on node and returns a
// function that reads the packet count. port 0 watches every destination port.
// The counter is not removed when the test ends; the container goes away with
// the project.
func (c *Cluster) SYNCounter(t testing.TB, node string, dir Direction, peerAddr string, port int) func() int64 {
	t.Helper()
	var (
		chain string
		spec  []string
	)
	switch dir {
	case Inbound:
		chain = "INPUT"
		spec = []string{"-p", "tcp", "--syn"}
		if peerAddr != "" {
			spec = append(spec, "-s", peerAddr)
		}
	case Outbound:
		chain = "OUTPUT"
		spec = []string{"-p", "tcp", "--syn", "!", "-o", "lo"}
		if peerAddr != "" {
			spec = append(spec, "-d", peerAddr)
		}
	default:
		t.Fatalf("harness: node %s: unknown direction %d", node, dir)
		return nil
	}
	if port > 0 {
		spec = append(spec, "--dport", strconv.Itoa(port))
	}
	return c.addCounter(t, node, chain, spec, true)
}

// ByteCounter inserts a counting rule for the bytes node receives from
// fromAddr on port and returns a function that reads the byte count. An empty
// fromAddr counts every source; port 0 counts every destination port.
func (c *Cluster) ByteCounter(t testing.TB, node string, fromAddr string, port int) func() int64 {
	t.Helper()
	spec := []string{"-p", "tcp"}
	if fromAddr != "" {
		spec = append(spec, "-s", fromAddr)
	}
	if port > 0 {
		spec = append(spec, "--dport", strconv.Itoa(port))
	}
	return c.addCounter(t, node, "INPUT", spec, false)
}

// addCounter inserts one counting rule with a unique comment, which is what
// counter matches, so a rule that ACCEPTs other traffic in the same chain cannot
// be read by mistake.
func (c *Cluster) addCounter(t testing.TB, node, chain string, spec []string, packets bool) func() int64 {
	t.Helper()
	comment := fmt.Sprintf("ape2e-counter-%d-%d", os.Getpid(), counterSeq.Add(1))
	full := append([]string(nil), spec...)
	full = append(full, "-m", "comment", "--comment", comment, "-j", "ACCEPT")
	c.iptables(t, node, append([]string{"-I", chain, "1"}, full...)...)
	return func() int64 { return c.counter(t, node, chain, comment, packets) }
}

// counter reads the packets or bytes of the one rule on chain carrying comment;
// a listing without it means the rule was lost, not that the count is zero.
func (c *Cluster) counter(t testing.TB, node, chain, comment string, packets bool) int64 {
	t.Helper()
	out := c.Root(t, node, "iptables", "-nvx", "-L", chain)
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, comment) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 || !allDigits(fields[0]) || !allDigits(fields[1]) {
			t.Fatalf("harness: node %s: rule %q has no packet and byte columns: %q", node, comment, line)
		}
		column := fields[1]
		if packets {
			column = fields[0]
		}
		value, err := strconv.ParseInt(column, 10, 64)
		if err != nil {
			t.Fatalf("harness: node %s: parsing counter %q: %v", node, column, err)
		}
		return value
	}
	t.Fatalf("harness: node %s: no counter rule with comment %q in %s: %q", node, comment, chain, out)
	return 0
}

const captureBound = EventTimeout

// Capture starts tcpdump on node for TCP port and returns a function that
// stops it and returns the pcap bytes. The capture file lives in the
// container's /tmp and is read back through the node agent.
func (c *Cluster) Capture(t testing.TB, node string, port int) (stop func() []byte) {
	t.Helper()
	path := fmt.Sprintf("/tmp/e2e-capture-%d.pcap", port)
	logPath := fmt.Sprintf("/tmp/e2e-capture-%d.log", port)
	pidPath := fmt.Sprintf("/tmp/e2e-capture-%d.pid", port)
	// The pid file lets stop address this tcpdump and no other one on the node.
	// Redirecting both output streams lets the exec return while tcpdump keeps
	// running under the container's init process.
	script := fmt.Sprintf("rm -f %s %s %s; nohup tcpdump -i any -w %s -U tcp port %d >%s 2>&1 & echo $! > %s",
		path, logPath, pidPath, path, port, logPath, pidPath)
	c.Root(t, node, "sh", "-c", script)

	// tcpdump prints "listening on <device>" only after it has opened the
	// capture device. The process existing is not enough: a capture started a
	// moment later would miss the first packets.
	Eventually(t, captureBound, "tcpdump on "+node+" to attach", func() (bool, string) {
		out, err := c.RootOK(t, node, "cat", logPath)
		if err != nil {
			return false, fmt.Sprintf("reading %s: %v", logPath, err)
		}
		if !strings.Contains(out, "listening on") {
			return false, strings.TrimSpace(out)
		}
		return true, ""
	})

	pidText := strings.TrimSpace(c.Root(t, node, "cat", pidPath))
	pid, err := strconv.Atoi(pidText)
	if err != nil || pid <= 0 {
		t.Fatalf("harness: node %s: tcpdump wrote no usable pid (%q): %v", node, pidText, err)
	}

	var (
		once sync.Once
		data []byte
	)
	return func() []byte {
		once.Do(func() {
			if _, err := c.RootOK(t, node, "kill", "-INT", strconv.Itoa(pid)); err != nil {
				t.Logf("harness: node %s: stopping tcpdump %d: %v", node, pid, err)
			}
			Eventually(t, captureBound, fmt.Sprintf("tcpdump %d on %s to stop", pid, node), func() (bool, string) {
				if _, err := c.RootOK(t, node, "kill", "-0", strconv.Itoa(pid)); err == nil {
					return false, "tcpdump is still running"
				}
				return true, ""
			})
			data = c.Node(node).ReadFile(t, path)
		})
		return data
	}
}

// HoldPort asks the node agent to listen on addr for the rest of the project
// and returns the identifier ReleasePort takes. Container nodes use this in
// place of a listener on the test host.
func (c *Cluster) HoldPort(t testing.TB, node, addr string) string {
	t.Helper()
	res, err := c.control(node).HoldPort(context.Background(), ctl.PortHoldRequest{Addr: addr})
	if err != nil {
		t.Fatalf("harness: node %s: holding %s: %v", node, addr, err)
		return ""
	}
	return res.ID
}

// ReleasePort closes a port HoldPort took.
func (c *Cluster) ReleasePort(t testing.TB, node, id string) {
	t.Helper()
	if err := c.control(node).ReleasePort(context.Background(), ctl.PortReleaseRequest{ID: id}); err != nil {
		t.Fatalf("harness: node %s: releasing port %s: %v", node, id, err)
	}
}

// tcpProbeAnswerMargin keeps the control request alive longer than the TCP
// probe it carries, so a blackhole probe answers false instead of the request
// being cancelled as the answer is written.
const tcpProbeAnswerMargin = 5 * time.Second

// TCPReachable reports whether a TCP connection from node to addr succeeds
// within timeout.
func (c *Cluster) TCPReachable(t testing.TB, node, addr string, timeout time.Duration) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout+tcpProbeAnswerMargin)
	defer cancel()
	res, err := c.control(node).ProbeTCP(ctx, ctl.ProbeTCPRequest{
		Addr:      addr,
		TimeoutMS: timeout.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("harness: node %s: probing %s: %v", node, addr, err)
		return false
	}
	return res.OK
}

// OpenConn opens a TCP connection from node to addr and returns the identifier
// ConnAlive takes.
func (c *Cluster) OpenConn(t testing.TB, node, addr string) string {
	t.Helper()
	res, err := c.control(node).OpenConn(context.Background(), ctl.ConnOpenRequest{Addr: addr})
	if err != nil {
		t.Fatalf("harness: node %s: opening a connection to %s: %v", node, addr, err)
		return ""
	}
	return res.ID
}

// ConnAlive reports whether the connection OpenConn made still carries data.
func (c *Cluster) ConnAlive(t testing.TB, node, id string) bool {
	t.Helper()
	res, err := c.control(node).ConnAlive(context.Background(), ctl.ConnAliveRequest{ID: id})
	if err != nil {
		t.Fatalf("harness: node %s: checking connection %s: %v", node, id, err)
		return false
	}
	return res.Alive
}

// WriteConn writes data on the connection OpenConn made.
func (c *Cluster) WriteConn(t testing.TB, node, id string, data []byte) {
	t.Helper()
	if _, err := c.control(node).WriteConn(context.Background(), ctl.ConnWriteRequest{ID: id, Data: data}); err != nil {
		t.Fatalf("harness: node %s: writing %d bytes on connection %s: %v", node, len(data), id, err)
	}
}

// StartFlood starts a flood of bare TCP connections from node to req.Addr. The
// node holds Sources times PerSource connections at once and redials them as
// the listener closes them.
func (c *Cluster) StartFlood(t testing.TB, node string, req ctl.FloodStartRequest) {
	t.Helper()
	if err := c.control(node).FloodStart(context.Background(), req); err != nil {
		t.Fatalf("harness: node %s: starting a flood to %s: %v", node, req.Addr, err)
	}
}

// FloodStats reports the counters of the flood running on node.
func (c *Cluster) FloodStats(t testing.TB, node string) ctl.FloodStatsResult {
	t.Helper()
	res, err := c.control(node).FloodStats(context.Background(), struct{}{})
	if err != nil {
		t.Fatalf("harness: node %s: reading flood stats: %v", node, err)
		return ctl.FloodStatsResult{}
	}
	return res
}

// StopFlood stops the flood running on node.
func (c *Cluster) StopFlood(t testing.TB, node string) {
	t.Helper()
	if err := c.control(node).FloodStop(context.Background(), struct{}{}); err != nil {
		t.Fatalf("harness: node %s: stopping the flood: %v", node, err)
	}
}

// SetDefaultRoute replaces node's IPv4 default route. An empty gateway routes
// over the node's first interface; otherwise the gateway is used.
func (c *Cluster) SetDefaultRoute(t testing.TB, node, gateway string) {
	t.Helper()
	if gateway == "" {
		c.setDefaultRouteOn(t, node, "eth0")
		return
	}
	c.Root(t, node, "ip", "route", "replace", "default", "via", gateway)
}

func (c *Cluster) setDefaultRouteOn(t testing.TB, node, dev string) {
	t.Helper()
	c.Root(t, node, "ip", "route", "replace", "default", "dev", dev)
}

// DelDefaultRoute removes node's IPv4 default route.
func (c *Cluster) DelDefaultRoute(t testing.TB, node string) {
	t.Helper()
	c.Root(t, node, "ip", "route", "del", "default")
}

// AddDefaultRoute6 adds an IPv6 default route over the interface that carries
// node's address on net.
func (c *Cluster) AddDefaultRoute6(t testing.TB, node string) {
	t.Helper()
	addr := c.Addr6(node, "net")
	out := c.Root(t, node, "ip", "-o", "-6", "addr", "show", "to", addr)
	fields := strings.Fields(out)
	if len(fields) < 2 {
		t.Fatalf("harness: node %s: no interface carries %s: %q", node, addr, out)
	}
	dev := strings.TrimSuffix(fields[1], ":")
	c.Root(t, node, "ip", "-6", "route", "add", "default", "dev", dev)
}

func (c *Cluster) iptables(t testing.TB, node string, args ...string) string {
	t.Helper()
	return c.Root(t, node, append([]string{"iptables"}, args...)...)
}

func (c *Cluster) control(node string) *ctl.Client {
	c.mu.Lock()
	client := c.clients[node]
	c.mu.Unlock()
	if client == nil {
		c.t.Fatalf("harness: cluster %s has no control client for node %q", c.project, node)
	}
	return client
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
