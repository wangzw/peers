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

// faultPlan describes how a topology is cut: a router topology inserts the
// reject rules on the router's FORWARD chain, a flat topology on both
// endpoints. peer maps each endpoint to the far end of its established
// connection as that endpoint sees it, so ss -K can tear the socket down;
// masquerading and DNAT make that address differ from either host's own.
type faultPlan struct {
	router  string
	network string
	peer    map[string]string
}

var (
	// faultPlanMu guards faultPlans and activeCuts.
	faultPlanMu sync.Mutex
	faultPlans  = map[*Cluster]*faultPlan{}
	activeCuts  = map[*Cluster]*cutState{}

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
	if plan == nil {
		t.Fatalf("harness: cluster %s: no fault plan; Cut needs a topology that registers one", c.project)
		return nil
	}
	return plan
}

type cutRule struct {
	node  string
	chain string
	spec  []string
}

type cutState struct {
	rules []cutRule
}

// Cut makes node a and node b unreachable from each other. On a router topology
// it rejects all forwarded traffic at the router; on a flat topology it rejects
// the peer address in both directions on both endpoints. Established
// connections are torn down with ss -K, and the test cleanup restores the
// network even when the test does not call Restore.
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

	// Register the teardown before inserting rules, so a failure midway leaves
	// none behind.
	t.Cleanup(func() { c.restore(t) })

	insert := func(node, chain string, spec ...string) {
		c.iptables(t, node, append([]string{"-I", chain, "1"}, spec...)...)
		st.rules = append(st.rules, cutRule{node: node, chain: chain, spec: spec})
	}

	if plan.router != "" {
		// The TCP reject comes first so a connection fails with a reset
		// rather than with the ICMP unreachable of the second rule.
		insert(plan.router, "FORWARD", "-j", "REJECT", "--reject-with", "icmp-host-unreachable")
		insert(plan.router, "FORWARD", "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset")
	} else {
		for _, pair := range []struct {
			node, peer string
		}{
			{a, c.Addr(b, plan.network)},
			{b, c.Addr(a, plan.network)},
		} {
			insert(pair.node, "INPUT", "-s", pair.peer, "-j", "REJECT", "--reject-with", "icmp-host-unreachable")
			insert(pair.node, "INPUT", "-s", pair.peer, "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset")
			insert(pair.node, "OUTPUT", "-d", pair.peer, "-j", "REJECT", "--reject-with", "icmp-host-unreachable")
			insert(pair.node, "OUTPUT", "-d", pair.peer, "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset")
		}
	}

	// Break the connections that are already established. gRPC keepalive alone
	// would take up to its ten-second minimum to notice the cut.
	for _, node := range []string{a, b} {
		peer := plan.peer[node]
		if peer == "" {
			if node == a {
				peer = c.Addr(b, plan.network)
			} else {
				peer = c.Addr(a, plan.network)
			}
		}
		for _, selector := range []string{"dst", "src"} {
			if _, err := c.RootOK(t, node, "ss", "-K", selector, peer); err != nil {
				t.Logf("harness: node %s: ss -K %s %s: %v", node, selector, peer, err)
			}
		}
	}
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
	for i := len(st.rules) - 1; i >= 0; i-- {
		rule := st.rules[i]
		c.iptables(t, rule.node, append([]string{"-D", rule.chain}, rule.spec...)...)
	}
}

// Block rejects all traffic from node toAddr in the node's OUTPUT chain and
// returns a function that removes the rules. The block is one-directional: the
// peer can still reach the node.
func (c *Cluster) Block(t testing.TB, from, toAddr string) (undo func()) {
	t.Helper()
	specs := [][]string{
		{"-d", toAddr, "-j", "REJECT", "--reject-with", "icmp-host-unreachable"},
		{"-d", toAddr, "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset"},
	}
	for _, spec := range specs {
		c.iptables(t, from, append([]string{"-I", "OUTPUT", "1"}, spec...)...)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for i := len(specs) - 1; i >= 0; i-- {
				c.iptables(t, from, append([]string{"-D", "OUTPUT"}, specs[i]...)...)
			}
		})
	}
}

// Unblock removes the rules Block inserted for the pair. The function Block
// returns is the usual way to undo it; Unblock exists for the case where the
// caller did not keep that function.
func (c *Cluster) Unblock(t testing.TB, from, toAddr string) {
	t.Helper()
	specs := [][]string{
		{"-d", toAddr, "-j", "REJECT", "--reject-with", "icmp-host-unreachable"},
		{"-d", toAddr, "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset"},
	}
	for i := len(specs) - 1; i >= 0; i-- {
		c.iptables(t, from, append([]string{"-D", "OUTPUT"}, specs[i]...)...)
	}
}

// TCPConn is one established TCP connection: its local and remote endpoints, as
// host:port, on the node that lists it.
type TCPConn struct {
	Local  string
	Remote string
}

// faultSeq numbers the rules of one BlockPair or StallConn call, so undo
// removes exactly the rules of that call.
var faultSeq atomic.Uint64

// BlockPair makes nodes a and b unreachable from each other on every network
// they share: it rejects the peer address in both directions on both nodes and
// ends the TCP connections already established between them. The returned
// function removes exactly the rules this call inserted, is idempotent and also
// runs from the test cleanup. Several pairs may be blocked at once, and an
// active Cut is unaffected.
func (c *Cluster) BlockPair(t testing.TB, a, b string) (undo func()) {
	t.Helper()
	shared := sharedNetworks(c.Networks(a), c.Networks(b))
	if err := sharedNetworkError(a, b, shared); err != nil {
		t.Fatalf("%v", err)
		return func() {}
	}
	comment := fmt.Sprintf("ape2e-blockpair-%d-%d", os.Getpid(), faultSeq.Add(1))
	type rule struct {
		node, chain string
		spec        []string
	}
	var rules []rule
	var once sync.Once
	undo = func() {
		once.Do(func() {
			for i := len(rules) - 1; i >= 0; i-- {
				rule := rules[i]
				if _, err := c.RootOK(t, rule.node, append([]string{"iptables", "-D", rule.chain}, rule.spec...)...); err != nil {
					t.Logf("harness: node %s: removing a BlockPair rule from %s: %v", rule.node, rule.chain, err)
				}
			}
		})
	}
	// Register the teardown before inserting rules, so a failure midway leaves
	// none behind.
	t.Cleanup(undo)

	insert := func(node, chain string, match []string, rejectWith string) {
		spec := append(append([]string(nil), match...),
			"-m", "comment", "--comment", comment,
			"-j", "REJECT", "--reject-with", rejectWith)
		c.iptables(t, node, append([]string{"-I", chain, "1"}, spec...)...)
		rules = append(rules, rule{node: node, chain: chain, spec: spec})
	}
	// The TCP reject goes in last so it sits above the ICMP rule, as Cut
	// orders them.
	for _, network := range shared {
		aAddr := c.Addr(a, network)
		bAddr := c.Addr(b, network)
		for _, pair := range []struct {
			node, peer string
		}{{a, bAddr}, {b, aAddr}} {
			insert(pair.node, "INPUT", []string{"-s", pair.peer}, "icmp-host-unreachable")
			insert(pair.node, "INPUT", []string{"-s", pair.peer, "-p", "tcp"}, "tcp-reset")
			insert(pair.node, "OUTPUT", []string{"-d", pair.peer}, "icmp-host-unreachable")
			insert(pair.node, "OUTPUT", []string{"-d", pair.peer, "-p", "tcp"}, "tcp-reset")
		}
	}
	for _, network := range shared {
		c.endConnsTo(t, a, c.Addr(b, network))
		c.endConnsTo(t, b, c.Addr(a, network))
	}
	return undo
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
// there are none.
func (c *Cluster) Conns(t testing.TB, node, remote string) []TCPConn {
	t.Helper()
	if err := connsRemoteError(node, remote); err != nil {
		t.Fatalf("%v", err)
	}
	want, ok := normalizeHostPort(remote)
	if !ok {
		t.Fatalf("harness: node %s: bad remote address %q", node, remote)
	}
	var conns []TCPConn
	for _, line := range strings.Split(c.Root(t, node, "ss", "-Htn", "state", "established"), "\n") {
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
// the far end sees; other connections are unaffected. It fails the test when
// conn is not established on node.
func (c *Cluster) ResetConn(t testing.TB, node string, conn TCPConn) {
	t.Helper()
	conn = normalizeTCPConn(t, node, conn)
	if _, ok := findConn(c.Conns(t, node, conn.Remote), conn.Local); !ok {
		t.Fatalf("harness: node %s: connection %s -> %s is not established", node, conn.Local, conn.Remote)
	}
	localHost, localPort := splitHostPort(t, node, conn.Local)
	remoteHost, remotePort := splitHostPort(t, node, conn.Remote)
	c.Root(t, node, "ss", "-K", fmt.Sprintf("src %s sport = :%s dst %s dport = :%s",
		localHost, localPort, remoteHost, remotePort))
	// ss -K can report success without removing the socket; recheck the
	// four-tuple rather than trust it.
	deadline := time.Now().Add(EventTimeout)
	for {
		if _, ok := findConn(c.Conns(t, node, conn.Remote), conn.Local); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("harness: node %s: connection %s -> %s is still established after ss -K", node, conn.Local, conn.Remote)
		}
		time.Sleep(PollInterval)
	}
}

// StallConn drops silently every packet of conn in both directions on node, so
// the connection stops carrying data without either end receiving a reset;
// other connections are unaffected. The returned function removes the rules,
// is idempotent and also runs from the test cleanup.
func (c *Cluster) StallConn(t testing.TB, node string, conn TCPConn) (undo func()) {
	t.Helper()
	conn = normalizeTCPConn(t, node, conn)
	localHost, localPort := splitHostPort(t, node, conn.Local)
	remoteHost, remotePort := splitHostPort(t, node, conn.Remote)
	comment := fmt.Sprintf("ape2e-stallconn-%d-%d", os.Getpid(), faultSeq.Add(1))
	rules := stallConnRules(localHost, localPort, remoteHost, remotePort, comment)
	var inserted []stallRule
	var once sync.Once
	undo = func() {
		once.Do(func() {
			for i := len(inserted) - 1; i >= 0; i-- {
				rule := inserted[i]
				if _, err := c.RootOK(t, node, append([]string{"iptables", "-D", rule.chain}, rule.spec...)...); err != nil {
					t.Logf("harness: node %s: removing a StallConn rule from %s: %v", node, rule.chain, err)
				}
			}
		})
	}
	// Register the teardown before inserting rules, so a failure midway leaves
	// none behind.
	t.Cleanup(undo)
	for _, rule := range rules {
		c.iptables(t, node, append([]string{"-I", rule.chain, "1"}, rule.spec...)...)
		inserted = append(inserted, rule)
	}
	return undo
}

// stallRule is one DROP rule StallConn inserts.
type stallRule struct {
	chain string
	spec  []string
}

// stallConnRules returns the two DROP rules that stop a connection in both
// directions: one in OUTPUT for the node's own sends and one in INPUT for the
// peer's.
func stallConnRules(localHost, localPort, remoteHost, remotePort, comment string) []stallRule {
	return []stallRule{
		{"OUTPUT", []string{"-p", "tcp", "-s", localHost, "--sport", localPort,
			"-d", remoteHost, "--dport", remotePort,
			"-m", "comment", "--comment", comment, "-j", "DROP"}},
		{"INPUT", []string{"-p", "tcp", "-s", remoteHost, "--sport", remotePort,
			"-d", localHost, "--dport", localPort,
			"-m", "comment", "--comment", comment, "-j", "DROP"}},
	}
}

func (c *Cluster) endConnsTo(t testing.TB, node, peer string) {
	t.Helper()
	for _, selector := range []string{"dst", "src"} {
		if _, err := c.RootOK(t, node, "ss", "-K", selector, peer); err != nil {
			t.Logf("harness: node %s: ss -K %s %s: %v", node, selector, peer, err)
		}
	}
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

func splitHostPort(t testing.TB, node, addr string) (host, port string) {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("harness: node %s: bad address %q: %v", node, addr, err)
	}
	return host, port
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
