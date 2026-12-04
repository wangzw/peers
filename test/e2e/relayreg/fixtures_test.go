//go:build e2e

package relayreg

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/test/e2e/harness"
)

// relayClusterSpec describes the relays and Brokers one test brings up.
type relayClusterSpec struct {
	// Brokers and Relays are the counts TopoRelay takes: 2 to 4 Brokers and 1
	// to 2 relays.
	Brokers int
	Relays  int
	// RelayConfig holds extra configuration YAML for the relay whose node name
	// is the key.
	RelayConfig map[string]string
	// RelaySpec overrides the whole RelayNodeSpec of the relay whose node name
	// is the key; RelayConfig is still merged into its ConfigYAML.
	RelaySpec map[string]harness.RelayNodeSpec
	// BrokerConfig holds extra configuration YAML for the Broker on the node
	// whose name is the key.
	BrokerConfig map[string]string
	// Entries holds the relay entries of the Broker on the node whose name is
	// the key.
	Entries map[string][]harness.RelayEntry
	// UserEntries holds relay entries the cluster resolves after it issues the
	// users' keys, per Broker node name.
	UserEntries map[string][]relayUserEntry
	// Users lists, per relay node name, the relay users to create with one
	// issued key each.
	Users map[string][]string
	// NoTrust skips trusting the cluster's test certificate authority on the
	// Broker nodes.
	NoTrust bool
}

// relayUserEntry is a relay entry that names the relay, the user and the entry
// name; the cluster fills in the user's issued key once the relay has it.
type relayUserEntry struct {
	Relay, User, Name string
	Register, Pin     bool
}

// relayCluster is a started relay topology: the cluster, the product relays,
// the Broker nodes and the keys issued for the users.
type relayCluster struct {
	c       *harness.Cluster
	relays  map[string]*harness.RelayNode
	paths   map[string]relay.Paths
	brokers map[string]*harness.Node
	entries map[string][]harness.RelayEntry
	keys    map[string]map[string]string
}

// startRelayCluster starts the relay topology spec names and, unless disabled,
// a Broker on every Broker node. The relays are started first so the Brokers
// can register, and the test certificate authority is trusted on every Broker
// node before its Broker starts.
func startRelayCluster(t *testing.T, spec relayClusterSpec) *relayCluster {
	t.Helper()
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(spec.Brokers, spec.Relays))

	rc := &relayCluster{
		c:       c,
		relays:  map[string]*harness.RelayNode{},
		paths:   map[string]relay.Paths{},
		brokers: map[string]*harness.Node{},
		entries: spec.Entries,
		keys:    map[string]map[string]string{},
	}

	relayNames := []string{"relay1", "relay2"}[:spec.Relays]
	brokerNames := []string{"hostA", "hostB", "hostC", "hostD"}[:spec.Brokers]

	for _, name := range relayNames {
		rspec := spec.RelaySpec[name]
		rspec.ConfigYAML = harness.ConfigYAML(rspec.ConfigYAML, spec.RelayConfig[name])
		rn := c.StartRelayNode(t, name, rspec)
		rc.relays[name] = rn
		rc.paths[name] = relayPaths(t, name, c.Node(name), rspec.Env)
		rc.keys[name] = map[string]string{}
		for _, user := range spec.Users[name] {
			rn.AddUser(t, user)
			key, _ := rn.IssueKey(t, user)
			rc.keys[name][user] = key
		}
	}

	if !spec.NoTrust {
		for _, name := range brokerNames {
			c.TrustCA(t, name, c.CA(t).CertPEM())
		}
	}
	for _, name := range brokerNames {
		node := c.Node(name)
		rc.brokers[name] = node
		entries := append([]harness.RelayEntry(nil), spec.Entries[name]...)
		for _, ref := range spec.UserEntries[name] {
			entries = append(entries, rc.relay(t, ref.Relay).Entry(ref.Name, rc.key(t, ref.Relay, ref.User), ref.Register, ref.Pin))
		}
		config := harness.ConfigYAML(spec.BrokerConfig[name], harness.RelayEntriesYAML(entries...))
		start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
		if !start.Running {
			t.Fatalf("the Broker on %s did not start: exit code %d: %s", name, start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
	}
	return rc
}

// relay returns the started relay on the named node.
func (rc *relayCluster) relay(t *testing.T, name string) *harness.RelayNode {
	t.Helper()
	rn, ok := rc.relays[name]
	if !ok {
		t.Fatalf("no relay named %q", name)
	}
	return rn
}

// broker returns the Broker node named name.
func (rc *relayCluster) broker(t *testing.T, name string) *harness.Node {
	t.Helper()
	node, ok := rc.brokers[name]
	if !ok {
		t.Fatalf("no Broker node named %q", name)
	}
	return node
}

// key returns the first key issued to user on the named relay.
func (rc *relayCluster) key(t *testing.T, relayName, user string) string {
	t.Helper()
	key := rc.keys[relayName][user]
	if key == "" {
		t.Fatalf("no key was issued to user %q on relay %q", user, relayName)
	}
	return key
}

// relayTopic is the shared topic every relayreg session joins, so the agents of
// two paired Brokers see each other.
const relayTopic = "relayreg"

// peer starts a session on the named Broker, joins the shared topic and returns
// it with the node.
func (rc *relayCluster) peer(t *testing.T, brokerName, sessionName string) *relayPeer {
	t.Helper()
	node := rc.broker(t, brokerName)
	sess := node.StartSession(t, harness.SessionSpec{Name: sessionName, StartMCP: true})
	harness.WaitConnected(t, sess, harness.EventTimeout)
	sess.CallUntilOK(t, harness.EventTimeout, "join_topic", map[string]any{"name": relayTopic})
	return &relayPeer{name: brokerName, node: node, sess: sess}
}

// waitAgentVisible waits until sess lists the agent name.
func waitAgentVisible(t *testing.T, sess *harness.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent "+name+" to be visible", func(deadline time.Time) (bool, string) {
		r, err := sess.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
		if err != nil {
			return false, err.Error()
		}
		for _, agent := range out.Agents {
			got, _, _ := strings.Cut(agent.Address, "@")
			if got == name {
				return true, ""
			}
		}
		return false, fmt.Sprintf("visible agents are %v", out.Agents)
	})
}

// relayPeer is a Broker node with one connected session on it.
type relayPeer struct {
	name string
	node *harness.Node
	sess *harness.Session
}

// relayPaths returns the relay files the node's account resolves.
func relayPaths(t *testing.T, nodeName string, node *harness.Node, env map[string]string) relay.Paths {
	t.Helper()
	res := node.Exec(t, []string{"id", "-u"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("node %s: id -u: exit code %d: %s%s", nodeName, res.ExitCode, res.Stdout, res.Stderr)
	}
	uid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		t.Fatalf("node %s: id -u printed %q: %v", nodeName, res.Stdout, err)
	}
	runtimeDir := "/tmp/peers-" + strconv.Itoa(uid)
	if root := env["PEERS_TEST_RUNTIME_ROOT"]; root != "" {
		runtimeDir = filepath.Join(root, strconv.Itoa(uid))
	}
	return relay.PathsFor(uid, node.AccountHome(), runtimeDir)
}

// issueKeyWithNote issues a key to user with a note and returns the key and its
// id, read from the command's output.
func issueKeyWithNote(t *testing.T, rn *harness.RelayNode, user, note string) (key, id string) {
	t.Helper()
	res := rn.Command(t, "key", "issue", user, "--note", note)
	if res.ExitCode != 0 {
		t.Fatalf("node %s: peers relay key issue %s --note: exit code %d: %s%s", rn.Node(), user, res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(line, "Issued relay API key "); ok {
			id, _, _ = strings.Cut(rest, " ")
			continue
		}
		if strings.HasPrefix(line, "prk_") {
			key = line
		}
	}
	if key == "" || id == "" {
		t.Fatalf("node %s: peers relay key issue %s --note printed no key and id: %q", rn.Node(), user, res.Stdout)
	}
	return key, id
}

// setRelayEntry rewrites the Broker's configuration file with entries while
// keeping its other keys; a running Broker reloads the file.
func setRelayEntry(t *testing.T, broker *harness.Node, entries ...harness.RelayEntry) {
	t.Helper()
	config := harness.ConfigYAML(string(broker.ReadConfig(t)), harness.RelayEntriesYAML(entries...))
	broker.WriteConfig(t, config)
}

// waitRelayState waits until the Broker reports the relay entry name in state.
// A non-empty detailContains must occur in the state's detail; an empty one
// requires an empty detail.
func waitRelayState(t *testing.T, broker *harness.Node, name, state, detailContains string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("relay %s to be %s", name, state), func() (bool, string) {
		resp, detail := broker.Oracle().Status(t)
		if detail != nil {
			return false, fmt.Sprintf("status failed: %s", detail.GetMessage())
		}
		for _, info := range resp.GetRelays() {
			if info.GetName() != name {
				continue
			}
			got := localpb.RelayStateName(info.GetState())
			if got != state {
				return false, fmt.Sprintf("state is %s (%s)", got, info.GetDetail())
			}
			text := info.GetDetail()
			if detailContains == "" && text != "" {
				return false, fmt.Sprintf("detail is %q, want none", text)
			}
			if detailContains != "" && !strings.Contains(text, detailContains) {
				return false, fmt.Sprintf("detail is %q, want it to contain %q", text, detailContains)
			}
			return true, ""
		}
		return false, "the relay entry is missing"
	})
}

// relayAddressOf returns the Broker's relay address at the relay entry name,
// from its advertised address list.
func relayAddressOf(t *testing.T, broker *harness.Node, name string) string {
	t.Helper()
	resp, detail := broker.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status failed: %s", detail.GetMessage())
	}
	var address string
	for _, info := range resp.GetRelays() {
		if info.GetName() == name {
			address = info.GetAddress()
			break
		}
	}
	if address == "" {
		t.Fatalf("the Broker has no relay entry named %q", name)
	}
	prefix := "relay://" + address + "/"
	for _, item := range resp.GetAdvertisedAddresses() {
		if item.GetKind() == "relay" && strings.HasPrefix(item.GetAddr(), prefix) {
			return item.GetAddr()
		}
	}
	t.Fatalf("the advertised address list holds no relay address at %s: %v", address, resp.GetAdvertisedAddresses())
	return ""
}

// pairThroughRelay pairs dialer with target through targetRelay, with the two
// Broker nodes unable to reach each other directly, and waits until the dialer
// reports the link relayed. It returns the undo of the block.
func pairThroughRelay(t *testing.T, c *harness.Cluster, dialer, target *relayPeer, targetRelay *harness.RelayNode) (undo func()) {
	t.Helper()
	undo = c.BlockPair(t, dialer.name, target.name)
	t.Cleanup(undo)

	res := target.sess.Call(t, "create_pairing_key", map[string]any{})
	res.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(res.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayAddressIn(t, out.Addresses, targetRelay.Address())
	connect := dialer.sess.Call(t, "connect_broker", map[string]any{"address": address, "key": out.Key})
	connect.MustOK(t)
	connected, err := harness.Decode[mcpserver.ConnectBrokerOut](string(connect.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}

	harness.Eventually(t, harness.EventTimeout, "the link to "+connected.Alias+" is relayed", func() (bool, string) {
		resp, detail := dialer.node.Oracle().ListBrokers(t)
		if detail != nil {
			return false, fmt.Sprintf("list_brokers failed: %s", detail.GetMessage())
		}
		for _, peer := range resp.GetBrokers() {
			if peer.GetAlias() != connected.Alias {
				continue
			}
			if peer.GetLinkPath() != localpb.LinkPath_LINK_PATH_RELAYED {
				return false, fmt.Sprintf("link path is %s", localpb.LinkPathName(peer.GetLinkPath()))
			}
			return true, ""
		}
		return false, "the peer is missing"
	})
	return undo
}

// relayAddressIn returns the shown address that names the relay relay, either
// bare or wrapped in a hostname(...) form.
func relayAddressIn(t *testing.T, addresses []string, relay string) string {
	t.Helper()
	prefix := "relay://" + relay + "/"
	for _, address := range addresses {
		inner := address
		if open := strings.Index(address, "("); open >= 0 && strings.HasSuffix(address, ")") {
			inner = address[open+1 : len(address)-1]
		}
		if strings.HasPrefix(inner, prefix) {
			return address
		}
	}
	t.Fatalf("the shown addresses hold no relay address at %s: %v", relay, addresses)
	return ""
}

// synRejectSeq numbers the SYN-reject rules so an undo deletes exactly its own.
var synRejectSeq atomic.Uint64

// rejectRelaySYNs rejects inbound TCP SYNs to the relay's port with a TCP
// reset, so a Broker sees the relay as unreachable while established legs stay
// up. The undo is idempotent and also runs from the test cleanup.
func rejectRelaySYNs(t *testing.T, c *harness.Cluster, rn *harness.RelayNode) (undo func()) {
	t.Helper()
	_, port, err := net.SplitHostPort(rn.Address())
	if err != nil {
		t.Fatalf("relay address %q: %v", rn.Address(), err)
	}
	comment := fmt.Sprintf("e2e-relayreg-reject-syn-%d", synRejectSeq.Add(1))
	c.Root(t, rn.Node(), "iptables", "-I", "INPUT", "1", "-p", "tcp", "--dport", port, "--syn",
		"-m", "comment", "--comment", comment, "-j", "REJECT", "--reject-with", "tcp-reset")

	var once sync.Once
	undo = func() {
		once.Do(func() {
			_, _ = c.RootOK(t, rn.Node(), "iptables", "-D", "INPUT", "-p", "tcp", "--dport", port, "--syn",
				"-m", "comment", "--comment", comment, "-j", "REJECT", "--reject-with", "tcp-reset")
		})
	}
	t.Cleanup(undo)
	return undo
}

// usersFilePath returns the relay's users and keys file.
func (rc *relayCluster) usersFilePath(t *testing.T, relayName string) string {
	t.Helper()
	paths, ok := rc.paths[relayName]
	if !ok {
		t.Fatalf("no relay named %q", relayName)
	}
	return paths.UsersFile
}

// editUsersFile rewrites the relay's users and keys file with edit, saving it
// the way an editor does: a temporary file in the same directory, renamed over
// the original. The relay reloads the file without a restart.
func editUsersFile(t *testing.T, rc *relayCluster, relayName string, edit func([]byte) []byte) {
	t.Helper()
	node := rc.c.Node(rc.relay(t, relayName).Node())
	path := rc.usersFilePath(t, relayName)
	data := node.ReadFile(t, path)
	replaced := edit(append([]byte(nil), data...))
	if replaced == nil {
		t.Fatalf("editUsersFile: the edit returned nil")
	}
	replaceFileAsAccount(t, node.Exec, path, replaced, 0o600)
}

// execRunner runs one command on a node.
type execRunner func(t testing.TB, argv []string, env map[string]string) harness.ExecResult

// replaceFileAsAccount writes data to path through base64 and a rename, so the
// replacement is complete when the path changes and the file keeps mode.
func replaceFileAsAccount(t testing.TB, run execRunner, path string, data []byte, mode uint32) {
	t.Helper()
	payload := base64.StdEncoding.EncodeToString(data)
	script := `t="$2.tmp.$$"; if ! printf %s "$1" | base64 -d > "$t"; then rm -f "$t"; exit 1; fi; chmod "$3" "$t" && mv -f "$t" "$2"`
	res := run(t, []string{"sh", "-c", script, "sh", payload, path, fmt.Sprintf("%o", mode)}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("writing %s: exit code %d: %s%s", path, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// linkTypeLinuxSLL and linkTypeLinuxSLL2 are the pcap link types synArrivals
// reads, as tcpdump -i any writes them.
const (
	linkTypeLinuxSLL  = 113
	linkTypeLinuxSLL2 = 276
)

// synArrivals returns the capture times of inbound SYNs from address from to
// port in the pcap bytes, in packet order. It reads the classic pcap format
// with link type LINUX_SLL or LINUX_SLL2 and fails on any other.
func synArrivals(t testing.TB, pcapData []byte, from string, port int) []time.Time {
	t.Helper()
	if len(pcapData) < 24 {
		t.Fatalf("the capture is %d bytes, too short for a pcap header", len(pcapData))
	}
	var order binary.ByteOrder
	var nano bool
	switch binary.BigEndian.Uint32(pcapData[:4]) {
	case 0xa1b2c3d4:
		order, nano = binary.BigEndian, false
	case 0xd4c3b2a1:
		order, nano = binary.LittleEndian, false
	case 0xa1b23c4d:
		order, nano = binary.BigEndian, true
	case 0x4d3cb2a1:
		order, nano = binary.LittleEndian, true
	default:
		t.Fatalf("the capture has magic %#x, not a classic pcap format", binary.BigEndian.Uint32(pcapData[:4]))
	}
	linkType := order.Uint32(pcapData[20:24])
	if linkType != linkTypeLinuxSLL && linkType != linkTypeLinuxSLL2 {
		t.Fatalf("the capture has link type %d, want %d or %d", linkType, linkTypeLinuxSLL, linkTypeLinuxSLL2)
	}

	var arrivals []time.Time
	for offset := 24; offset+16 <= len(pcapData); {
		secs := order.Uint32(pcapData[offset : offset+4])
		frac := order.Uint32(pcapData[offset+4 : offset+8])
		incl := int(order.Uint32(pcapData[offset+8 : offset+12]))
		offset += 16
		if incl < 0 || offset+incl > len(pcapData) {
			t.Fatalf("the capture packet at offset %d claims %d bytes, past the end", offset, incl)
		}
		packet := pcapData[offset : offset+incl]
		offset += incl

		at := time.Unix(int64(secs), 0)
		if nano {
			at = at.Add(time.Duration(frac))
		} else {
			at = at.Add(time.Duration(frac) * time.Microsecond)
		}

		var ip []byte
		switch linkType {
		case linkTypeLinuxSLL:
			if len(packet) < 16 {
				continue
			}
			if order.Uint16(packet[14:16]) != 0x0800 {
				continue
			}
			ip = packet[16:]
		case linkTypeLinuxSLL2:
			if len(packet) < 20 {
				continue
			}
			if order.Uint16(packet[0:2]) != 0x0800 {
				continue
			}
			ip = packet[20:]
		}
		if len(ip) < 20 || ip[0]>>4 != 4 || ip[9] != 6 {
			continue
		}
		ihl := int(ip[0]&0x0f) * 4
		if ihl < 20 || len(ip) < ihl+20 {
			continue
		}
		if net.IP(ip[12:16]).String() != from {
			continue
		}
		tcp := ip[ihl:]
		if int(order.Uint16(tcp[2:4])) != port {
			continue
		}
		flags := tcp[13]
		if flags&0x02 != 0 && flags&0x10 == 0 {
			arrivals = append(arrivals, at)
		}
	}
	return arrivals
}

// pcapPacket is one packet of a capture built by buildPCAP.
type pcapPacket struct {
	sec, usec uint32
	payload   []byte
}

// buildPCAP returns a classic pcap capture holding packets under linkType.
func buildPCAP(t testing.TB, linkType uint32, packets []pcapPacket) []byte {
	t.Helper()
	var data []byte
	header := make([]byte, 24)
	binary.BigEndian.PutUint32(header[0:4], 0xa1b2c3d4)
	binary.BigEndian.PutUint16(header[4:6], 2)
	binary.BigEndian.PutUint16(header[6:8], 4)
	binary.BigEndian.PutUint32(header[16:20], 65535)
	binary.BigEndian.PutUint32(header[20:24], linkType)
	data = append(data, header...)
	for _, packet := range packets {
		record := make([]byte, 16)
		binary.BigEndian.PutUint32(record[0:4], packet.sec)
		binary.BigEndian.PutUint32(record[4:8], packet.usec)
		binary.BigEndian.PutUint32(record[8:12], uint32(len(packet.payload)))
		binary.BigEndian.PutUint32(record[12:16], uint32(len(packet.payload)))
		data = append(data, record...)
		data = append(data, packet.payload...)
	}
	return data
}

// sllSYNPacket returns one LINUX_SLL packet holding a TCP packet with flags.
func sllSYNPacket(src, dst net.IP, sport, dport int, flags byte) []byte {
	var packet []byte
	sll := make([]byte, 16)
	binary.BigEndian.PutUint16(sll[0:2], 0)        // packet type: to us
	binary.BigEndian.PutUint16(sll[2:4], 1)        // ARPHRD_ETHER
	binary.BigEndian.PutUint16(sll[4:6], 6)        // address length
	binary.BigEndian.PutUint16(sll[14:16], 0x0800) // IPv4
	packet = append(packet, sll...)

	ip := make([]byte, 20)
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], 40)
	binary.BigEndian.PutUint16(ip[4:6], 1)
	ip[8] = 64
	ip[9] = 6
	copy(ip[12:16], src.To4())
	copy(ip[16:20], dst.To4())
	packet = append(packet, ip...)

	tcp := make([]byte, 20)
	binary.BigEndian.PutUint16(tcp[0:2], uint16(sport))
	binary.BigEndian.PutUint16(tcp[2:4], uint16(dport))
	tcp[12] = 5 << 4
	tcp[13] = flags
	packet = append(packet, tcp...)
	return packet
}

// TestSynArrivalsReadsInboundSYNs checks that synArrivals keeps only the SYNs
// from the named source to the named port and reports their capture times.
func TestSynArrivalsReadsInboundSYNs(t *testing.T) {
	src, dst := net.ParseIP("10.0.0.2"), net.ParseIP("10.0.0.3")
	other := net.ParseIP("10.0.0.4")
	pcapData := buildPCAP(t, linkTypeLinuxSLL, []pcapPacket{
		{sec: 100, usec: 500, payload: sllSYNPacket(src, dst, 40000, 17444, 0x02)},
		{sec: 101, usec: 0, payload: sllSYNPacket(src, dst, 40000, 17444, 0x12)},
		{sec: 102, usec: 250, payload: sllSYNPacket(other, dst, 40001, 17444, 0x02)},
		{sec: 103, usec: 0, payload: sllSYNPacket(src, dst, 40002, 17443, 0x02)},
		{sec: 104, usec: 750000, payload: sllSYNPacket(src, dst, 40000, 17444, 0x02)},
	})
	got := synArrivals(t, pcapData, "10.0.0.2", 17444)
	want := []time.Time{
		time.Unix(100, 500*int64(time.Microsecond)),
		time.Unix(104, 750000*int64(time.Microsecond)),
	}
	if len(got) != len(want) {
		t.Fatalf("synArrivals returned %d arrivals, want %d: %v", len(got), len(want), got)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Errorf("arrival %d = %v, want %v", i, got[i], want[i])
		}
	}
}

// TestReplaceFileAsAccountWritesTemporaryFile checks the editor-style write on
// a temporary file: the contents change and the file keeps its mode.
func TestReplaceFileAsAccountWritesTemporaryFile(t *testing.T) {
	run := func(t testing.TB, argv []string, _ map[string]string) harness.ExecResult {
		t.Helper()
		cmd := exec.Command(argv[0], argv[1:]...)
		out, err := cmd.CombinedOutput()
		res := harness.ExecResult{Stdout: string(out)}
		if err != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				res.ExitCode = exit.ExitCode()
			} else {
				t.Fatalf("running %v: %v", argv, err)
			}
		}
		return res
	}
	path := filepath.Join(t.TempDir(), "users.yaml")
	replaceFileAsAccount(t, run, path, []byte("users: {}\n"), 0o600)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if string(data) != "users: {}\n" {
		t.Errorf("contents = %q, want %q", data, "users: {}\n")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("statting %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode = %o, want 600", got)
	}
}
