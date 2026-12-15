//go:build e2e

package relayreg

import (
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/pkg/peers/localpb"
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
	// BrokerEnv adds to or overrides the environment of every Broker the cluster
	// starts, for example a peers_testenv test hook.
	BrokerEnv map[string]string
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
	// RelayMode runs the relay nodes in this mode; the zero value is the
	// gateway. In self-signed mode a UserEntries entry defaults to not
	// trusting the self-signed certificate, while a RelayNode.Entry defaults
	// to trusting it.
	RelayMode harness.RelayMode
	// RelayClockOffset sets PEERS_TEST_RELAY_CLOCK_OFFSET_FILE on every relay
	// to a file under its account's ~/.peers directory, so a test can move the
	// relay's clock with setRelayClockAt. RelayClockStart gives the UTC time
	// the file holds before the relay starts, for a relay whose clock starts
	// at a fixed time; the zero or absent entry starts at the system clock.
	RelayClockOffset bool
	RelayClockStart  map[string]time.Time
}

// unissuedKey is a relay API key of the valid form that no relay issues, for a
// configuration that the load must accept and a relay must refuse.
const unissuedKey = "prk_0123456789abcdefghjkmnpqrstvwxyz0123456789abcdefghjk"

// relayUserEntry is a relay entry that names the relay, the user and the entry
// name; the cluster fills in the user's issued key once the relay has it.
type relayUserEntry struct {
	Relay, User, Name         string
	Register, TrustSelfSigned bool
}

// relayCluster is a started relay topology: the cluster, the product relays,
// the Broker nodes and the keys issued for the users.
type relayCluster struct {
	c            *harness.Cluster
	relays       map[string]*harness.RelayNode
	paths        map[string]relay.Paths
	brokers      map[string]*harness.Node
	entries      map[string][]harness.RelayEntry
	keys         map[string]map[string]string
	keyIDs       map[string]map[string]string
	clockOffsets map[string]string
}

// startRelayCluster starts the relay topology spec names and, unless disabled,
// a Broker on every Broker node. The relays are started first so the Brokers
// can register, and the test certificate authority is trusted on every Broker
// node before its Broker starts.
func startRelayCluster(t *testing.T, spec relayClusterSpec) *relayCluster {
	t.Helper()
	t.Parallel()
	topology := harness.TopoRelay(spec.Brokers, spec.Relays)
	if spec.RelayMode == harness.RelayModeSelfSigned {
		topology = harness.TopoRelaySelfSigned(spec.Brokers, spec.Relays)
	}
	c := harness.Up(t, topology)

	rc := &relayCluster{
		c:            c,
		relays:       map[string]*harness.RelayNode{},
		paths:        map[string]relay.Paths{},
		brokers:      map[string]*harness.Node{},
		entries:      spec.Entries,
		keys:         map[string]map[string]string{},
		keyIDs:       map[string]map[string]string{},
		clockOffsets: map[string]string{},
	}

	relayNames := []string{"relay1", "relay2"}[:spec.Relays]
	brokerNames := []string{"hostA", "hostB", "hostC", "hostD"}[:spec.Brokers]

	for _, name := range relayNames {
		rspec := spec.RelaySpec[name]
		rspec.ConfigYAML = harness.ConfigYAML(rspec.ConfigYAML, spec.RelayConfig[name])
		if spec.RelayClockOffset {
			offsetPath := filepath.Join(c.Node(name).AccountHome(), ".peers", "relay-clock-offset")
			env := make(map[string]string, len(rspec.Env)+1)
			for key, value := range rspec.Env {
				env[key] = value
			}
			env["PEERS_TEST_RELAY_CLOCK_OFFSET_FILE"] = offsetPath
			rspec.Env = env
			rc.clockOffsets[name] = offsetPath
			if at, ok := spec.RelayClockStart[name]; ok && !at.IsZero() {
				c.Node(name).WriteFile(t, offsetPath, []byte(time.Until(at).String()+"\n"), 0o600)
			}
		}
		rn := c.StartRelayNode(t, name, rspec)
		rc.relays[name] = rn
		rc.paths[name] = relayPaths(t, name, c.Node(name), rspec.Env)
		rc.keys[name] = map[string]string{}
		rc.keyIDs[name] = map[string]string{}
		for _, user := range spec.Users[name] {
			rn.AddUser(t, user)
			key, id := rn.IssueKey(t, user)
			rc.keys[name][user] = key
			rc.keyIDs[name][user] = id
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
			entry := rc.relay(t, ref.Relay).Entry(ref.Name, rc.key(t, ref.Relay, ref.User), ref.Register)
			entry.TrustSelfSigned = ref.TrustSelfSigned
			entries = append(entries, entry)
		}
		config := harness.ConfigYAML(spec.BrokerConfig[name])
		relays := harness.RelayEntriesYAML(entries...)
		start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: relays, Env: spec.BrokerEnv})
		if !start.Running {
			t.Fatalf("the Broker on %s did not start: exit code %d: %s", name, start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
	}
	return rc
}

// fastReconnect is the Broker timer profile of the tests that observe a wait:
// a wait with base b lies in [b - 100ms, 1.5b + max(1s, 0.25b)], and a
// no-connection period is 1.5 times the longest wait plus 2s.
const fastReconnect = `link:
  reconnect_min: 1s
  reconnect_max: 4s
`

// reconnectMax is link.reconnect_max in fastReconnect.
const reconnectMax = 4 * time.Second

// noConnectionPeriod is the period no connection may reach the relay, from the
// timing rule in the plan.
const noConnectionPeriod = 3*reconnectMax/2 + 2*time.Second

// relay returns the started relay on the named node.
func (rc *relayCluster) relay(t *testing.T, name string) *harness.RelayNode {
	t.Helper()
	rn, ok := rc.relays[name]
	if !ok {
		t.Fatalf("no relay named %q", name)
	}
	return rn
}

// setRelayClockAt moves the named relay's test-build clock to at by writing
// the Go duration it adds to Now, as PEERS_TEST_RELAY_CLOCK_OFFSET_FILE names
// it. The harness writes the file atomically, so a relay rereading it sees
// either the old offset or the new one.
func (rc *relayCluster) setRelayClockAt(t *testing.T, relayName string, at time.Time) {
	t.Helper()
	path, ok := rc.clockOffsets[relayName]
	if !ok {
		t.Fatalf("relay %q has no clock offset file: start the cluster with RelayClockOffset", relayName)
	}
	rc.c.Node(relayName).WriteFile(t, path, []byte(time.Until(at).String()+"\n"), 0o600)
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

// keyID returns the id of the first key issued to user on the named relay.
func (rc *relayCluster) keyID(t *testing.T, relayName, user string) string {
	t.Helper()
	id := rc.keyIDs[relayName][user]
	if id == "" {
		t.Fatalf("no key id was recorded for user %q on relay %q", user, relayName)
	}
	return id
}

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

// brokerFingerprint returns the Broker's 32-byte identity fingerprint.
func brokerFingerprint(t testing.TB, broker *harness.Node) [32]byte {
	t.Helper()
	resp, detail := broker.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status failed: %s", detail.GetMessage())
	}
	var fp [32]byte
	if len(resp.GetFingerprint()) != len(fp) {
		t.Fatalf("the Broker fingerprint is %d bytes, want %d", len(resp.GetFingerprint()), len(fp))
	}
	copy(fp[:], resp.GetFingerprint())
	return fp
}

// mustStartBroker starts a Broker on node with config and fails the test when it
// does not run.
func mustStartBroker(t testing.TB, node *harness.Node, config string, relays ...string) {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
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
	level := relay.LevelUser
	if uid == 0 {
		level = relay.LevelSystem
	}
	return relay.PathsFor(level, node.AccountHome(), runtimeDir)
}

// parseIssueKeyOutput reads the key and id from peers-relay key issue output.
func parseIssueKeyOutput(t *testing.T, node, user, stdout string) (key, id string) {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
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
		t.Fatalf("node %s: peers-relay key issue %s printed no key and id: %q", node, user, stdout)
	}
	return key, id
}

// issueKeyWithNote issues a key to user with a note and returns the key and its
// id, read from the command's output.
func issueKeyWithNote(t *testing.T, rn *harness.RelayNode, user, note string) (key, id string) {
	t.Helper()
	res := rn.Command(t, "key", "issue", user, "--note", note)
	if res.ExitCode != 0 {
		t.Fatalf("node %s: peers-relay key issue %s --note: exit code %d: %s%s", rn.Node(), user, res.ExitCode, res.Stdout, res.Stderr)
	}
	return parseIssueKeyOutput(t, rn.Node(), user, res.Stdout)
}

// issueKeyNoWait issues a key to user and returns the key, its id and the
// command's output, without probing the relay: the command itself waits for the
// adoption, so a test can check that the relay accepts the key as soon as the
// command returns.
func issueKeyNoWait(t *testing.T, rn *harness.RelayNode, user string) (key, id, stdout string) {
	t.Helper()
	res := rn.Command(t, "key", "issue", user)
	if res.ExitCode != 0 {
		t.Fatalf("node %s: peers-relay key issue %s: exit code %d: %s%s", rn.Node(), user, res.ExitCode, res.Stdout, res.Stderr)
	}
	key, id = parseIssueKeyOutput(t, rn.Node(), user, res.Stdout)
	return key, id, res.Stdout
}

// setRelayEntry writes entries into the Broker's relays file, keeping the
// entries already there; a running Broker reloads the file. With no entries it
// writes an empty relays file, which leaves no relay entry.
func setRelayEntry(t *testing.T, broker *harness.Node, entries ...harness.RelayEntry) {
	t.Helper()
	if len(entries) == 0 {
		broker.WriteRelays(t, "")
		return
	}
	relays := harness.ConfigYAML(string(broker.ReadRelays(t)), harness.RelayEntriesYAML(entries...))
	broker.WriteRelays(t, relays)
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
