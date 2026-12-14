package harness

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// relayNodeDefaultPort is the port a relay node listens on when RelayNodeSpec
// names none, the product's relay.listen default.
const relayNodeDefaultPort = "17444"

// relayGatewayUpstream is the loopback address the product relay listens on in
// gateway mode; the test gateway in front of it dials this address.
const relayGatewayUpstream = "127.0.0.1:17444"

// relayModeEnv is the topology environment key that carries a topology's relay
// mode. TopoRelay leaves it at gateway and TopoRelaySelfSigned sets it to
// self_signed; compose ignores the variable.
const relayModeEnv = "E2E_RELAY_MODE"

// RelayMode is how a relay node serves: behind a test gateway, which is the
// only way a Broker reaches it, or with a self-signed certificate it generates
// itself.
type RelayMode string

const (
	// RelayModeGateway runs the relay in plain HTTP behind a test gateway.
	RelayModeGateway RelayMode = "gateway"
	// RelayModeSelfSigned runs the relay with a self-signed certificate.
	RelayModeSelfSigned RelayMode = "self_signed"
)

// clusterCAs holds the test certificate authority of each cluster, created on
// first use so every leaf a test issues is signed by one authority.
var clusterCAs sync.Map // map[*Cluster]*node.TestCA

// CA returns the cluster's test certificate authority, creating it on first
// use.
func (c *Cluster) CA(t testing.TB) *node.TestCA {
	t.Helper()
	if ca, ok := clusterCAs.Load(c); ok {
		return ca.(*node.TestCA)
	}
	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("harness: creating the test certificate authority: %v", err)
	}
	actual, _ := clusterCAs.LoadOrStore(c, ca)
	return actual.(*node.TestCA)
}

// RelayNodePaths are the user-level files of a product relay on a node.
type RelayNodePaths struct {
	// ConfigFile is the relay's configuration file.
	ConfigFile string
	// UsersFile is the relay users and keys file.
	UsersFile string
	// DataDir is the relay's data directory.
	DataDir string
	// UsageFile is the usage file the relay keeps in DataDir.
	UsageFile string
	// StatusFile is the status record in the account's runtime directory.
	StatusFile string
}

// RelayNodeSpec describes the product relay to start on a node.
type RelayNodeSpec struct {
	// Mode is how the relay serves; empty takes the topology's mode.
	Mode RelayMode
	// Address is relay.address, the canonical address Brokers write; empty
	// uses the node's address on net with the listen port.
	Address string
	// Listen is the address Brokers connect to: the gateway's in gateway mode,
	// relay.listen in self-signed mode; empty uses port 17444 on the node's
	// address on net for the gateway and :17444 for the relay.
	Listen string
	// ConfigYAML holds more relay configuration keys, merged last.
	ConfigYAML string
	// DataDir names the relay's data directory, a path under the node account's
	// home or absolute; empty uses the level's default. When set, the harness
	// creates it with mode 0700 as the node's account before the relay's first
	// start and adds relay.data_dir to the configuration.
	DataDir string
	// Hosts lists further certificate names for the gateway's leaf beyond the
	// node's address on net, its service name and the host of Address.
	Hosts []string
	// Leaf, when non-nil, is the certificate the gateway presents instead of
	// one issued by Cluster.CA. It is refused in self-signed mode.
	Leaf *node.Leaf
	// GatewayRecordLimit bounds the test gateway's recorded upstream prefix in
	// bytes; zero uses the gateway's default.
	GatewayRecordLimit int
	// Env adds variables to the relay's environment, on top of the node's base
	// environment.
	Env map[string]string
	// Bound bounds the readiness wait; zero uses 20 seconds.
	Bound time.Duration
}

// RelayNode is a product relay running on a container node, behind a test
// gateway in gateway mode or with a self-signed certificate in self-signed
// mode.
type RelayNode struct {
	cluster *Cluster
	t       testing.TB
	node    string
	mode    RelayMode
	paths   RelayNodePaths
	spec    RelayNodeSpec

	listen  string
	address string
	pid     int
	gateway *TestGateway
	// dataDir is the directory relay.data_dir names, empty when the spec sets
	// none.
	dataDir string
}

// StartRelayNode provisions the product relay on node and starts it: it writes
// the configuration and, when absent, the users and keys file, starts the relay
// process, waits until its status record names the process and a listen
// address, and in gateway mode starts the test gateway in front of it. A relay
// that does not start fails the test with its last failure line.
func (c *Cluster) StartRelayNode(t testing.TB, nodeName string, spec RelayNodeSpec) *RelayNode {
	t.Helper()
	mode := resolveRelayNodeMode(spec.Mode, relayModeOfTopology(c.topology))
	if err := validateRelayNodeSpec(spec, mode); err != nil {
		t.Fatalf("harness: node %s: %v", nodeName, err)
	}
	uid := c.nodeUID(t, nodeName)
	home := c.Node(nodeName).AccountHome()
	runtimeDir := runtimeDirFor(t, uid, spec.Env)
	paths := relayNodePaths(home, runtimeDir)
	dataDir := ""
	if spec.DataDir != "" {
		dataDir = spec.DataDir
		if !filepath.IsAbs(dataDir) {
			dataDir = filepath.Join(home, dataDir)
		}
		paths.DataDir = dataDir
		paths.UsageFile = filepath.Join(dataDir, "usage.json")
	}
	nodeAddr := c.Addr(nodeName, "net")
	address, listen, err := relayNodeAddrs(nodeAddr, mode, spec)
	if err != nil {
		t.Fatalf("harness: node %s: %v", nodeName, err)
	}

	r := &RelayNode{
		cluster: c,
		t:       t,
		node:    nodeName,
		mode:    mode,
		paths:   paths,
		spec:    spec,
		listen:  listen,
		address: address,
		dataDir: dataDir,
	}
	if dataDir != "" {
		c.ensureRelayDataDir(t, nodeName, dataDir)
	}
	if _, missing, err := r.readFileMaybe(t, paths.UsersFile); err != nil {
		t.Fatalf("harness: node %s: reading the relay users file: %v", nodeName, err)
	} else if missing {
		r.writeFile(t, paths.UsersFile, relayusers.Template(), 0o600)
	}
	r.writeConfig(t, spec.ConfigYAML)

	start := c.StartRelayProc(t, nodeName, RelayProcSpec{
		Env:        spec.Env,
		StatusFile: paths.StatusFile,
		Bound:      spec.Bound,
	})
	if !start.Running {
		t.Fatalf("harness: node %s: the relay did not start: exit code %d: %s", nodeName, start.ExitCode, start.StderrLast)
	}
	r.pid = start.PID
	r.awaitServing(t)

	if mode == RelayModeGateway {
		leaf := spec.Leaf
		if leaf == nil {
			issued, err := c.CA(t).Issue(node.LeafOptions{Hosts: relayGatewayHosts(nodeAddr, nodeName, address, spec.Hosts)})
			if err != nil {
				t.Fatalf("harness: node %s: issuing the gateway certificate: %v", nodeName, err)
			}
			leaf = &issued
		}
		r.gateway = c.StartTestGateway(t, nodeName, "relay", relayGatewaySpec(listen, leaf, spec.GatewayRecordLimit))
	}
	return r
}

// relayGatewaySpec builds the test gateway spec for a relay node.
func relayGatewaySpec(listen string, leaf *node.Leaf, recordLimit int) TestGatewaySpec {
	return TestGatewaySpec{
		Listen:      listen,
		Upstream:    relayGatewayUpstream,
		Leaf:        leaf,
		RecordLimit: recordLimit,
	}
}

// relayModeOfTopology returns the relay mode a topology runs its relay nodes
// in: gateway unless the topology sets relayModeEnv, as TopoRelaySelfSigned
// does.
func relayModeOfTopology(topo Topology) RelayMode {
	if mode := RelayMode(topo.env[relayModeEnv]); mode != "" {
		return mode
	}
	return RelayModeGateway
}

// resolveRelayNodeMode returns the mode a relay node runs in: the spec's mode
// when set, else the topology's, else gateway.
func resolveRelayNodeMode(specMode, topoMode RelayMode) RelayMode {
	if specMode != "" {
		return specMode
	}
	if topoMode != "" {
		return topoMode
	}
	return RelayModeGateway
}

// validateRelayNodeSpec rejects a spec the mode cannot honour. A leaf is the
// gateway's certificate, so it has no place in self-signed mode.
func validateRelayNodeSpec(spec RelayNodeSpec, mode RelayMode) error {
	if mode == RelayModeSelfSigned && spec.Leaf != nil {
		return fmt.Errorf("the spec sets Leaf, which is the gateway's certificate, but the relay runs in self-signed mode")
	}
	return nil
}

// relayNodeAddrs resolves relay.address and the address Brokers connect to. In
// gateway mode listen is the gateway's address and the relay itself listens on
// relayGatewayUpstream; in self-signed mode listen is relay.listen.
func relayNodeAddrs(nodeAddr string, mode RelayMode, spec RelayNodeSpec) (address, listen string, err error) {
	listen = spec.Listen
	if listen == "" {
		if mode == RelayModeSelfSigned {
			listen = ":" + relayNodeDefaultPort
		} else {
			listen = net.JoinHostPort(nodeAddr, relayNodeDefaultPort)
		}
	}
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", "", fmt.Errorf("listen %q is not host:port: %w", listen, err)
	}
	if port == "" {
		return "", "", fmt.Errorf("listen %q names no port", listen)
	}
	address = spec.Address
	if address == "" {
		address = net.JoinHostPort(nodeAddr, port)
	}
	return address, listen, nil
}

// relayNodeConfigBase returns the configuration keys of the node's mode.
func relayNodeConfigBase(mode RelayMode, address, listen string) string {
	if mode == RelayModeSelfSigned {
		return fmt.Sprintf("relay:\n  address: %q\n  tls: self_signed\n  listen: %q\n", address, listen)
	}
	return fmt.Sprintf("relay:\n  address: %q\n  tls: off\n  listen: %q\n  trusted_gateways: [\"127.0.0.1\"]\n", address, relayGatewayUpstream)
}

// relayNodeConfigYAML returns the relay's configuration file: the base keys of
// the node's mode, then configYAML.
func relayNodeConfigYAML(mode RelayMode, address, listen, configYAML string) string {
	return ConfigYAML(relayNodeConfigBase(mode, address, listen), configYAML)
}

// relayGatewayHosts returns the names the gateway's leaf carries: the node's
// address on net, its service name, the host of Address and the spec's Hosts.
func relayGatewayHosts(nodeAddr, nodeName, address string, extra []string) []string {
	host := address
	if h, _, err := net.SplitHostPort(address); err == nil {
		host = h
	}
	hosts := []string{nodeAddr, nodeName, host}
	return append(hosts, extra...)
}

// relayNodePaths returns the user-level files of a relay on a node.
func relayNodePaths(home, runtimeDir string) RelayNodePaths {
	peers := filepath.Join(home, ".peers")
	dataDir := filepath.Join(peers, "relay")
	return RelayNodePaths{
		ConfigFile: filepath.Join(peers, "relay.yaml"),
		UsersFile:  filepath.Join(peers, "relay-users.yaml"),
		DataDir:    dataDir,
		UsageFile:  filepath.Join(dataDir, "usage.json"),
		StatusFile: filepath.Join(runtimeDir, "relay-status.json"),
	}
}

// Node returns the node the relay runs on.
func (r *RelayNode) Node() string { return r.node }

// Mode returns how the relay serves.
func (r *RelayNode) Mode() RelayMode { return r.mode }

// Paths returns the relay's user-level files.
func (r *RelayNode) Paths() RelayNodePaths { return r.paths }

// Address returns the relay.address the started relay reported: the canonical
// address Brokers write.
func (r *RelayNode) Address() string { return r.address }

// Gateway returns the test gateway in front of the relay, or nil in
// self-signed mode.
func (r *RelayNode) Gateway() *TestGateway { return r.gateway }

// Entry returns a Broker relay entry pointing at this relay. In self-signed
// mode the entry trusts the relay's self-signed certificate.
func (r *RelayNode) Entry(name, apiKey string, register bool) RelayEntry {
	entry := RelayEntry{Name: name, Address: r.address, APIKey: apiKey, Register: register}
	if r.mode == RelayModeSelfSigned {
		entry.TrustSelfSigned = true
	}
	return entry
}

// AddUser creates a relay user with peers-relay user add.
func (r *RelayNode) AddUser(t testing.TB, user string) {
	t.Helper()
	res := r.Command(t, "user", "add", user)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: peers-relay user add %s: exit code %d: %s%s", r.node, user, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// IssueKey issues a relay API key to user and returns the key and its id, read
// from the command's output. The command returns once the running relay has
// adopted the key, and the probe confirms over the relay protocol that the
// relay accepts the key the command reported in effect.
//
// The wait polls at most once a second, under the per-key rate of GET /v2/me.
// An answer ok adds no line to the connection log; a key_unknown answer while
// waiting is counted on the unauthenticated line under the relay node's own
// address as its source.
func (r *RelayNode) IssueKey(t testing.TB, user string) (key, id string) {
	t.Helper()
	res := r.Command(t, "key", "issue", user)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: peers-relay key issue %s: exit code %d: %s%s", r.node, user, res.ExitCode, res.Stdout, res.Stderr)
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
		t.Fatalf("harness: node %s: peers-relay key issue %s printed no key and id: %q", r.node, user, res.Stdout)
	}
	waitKeyAdopted(t, EventTimeout, time.Second, func() RelayProbeResult {
		return r.cluster.ProbeRelay(t, r.node, RelayProbe{
			Addr:            r.address,
			RootCAsPEM:      r.relayRoots(t),
			TrustSelfSigned: r.mode == RelayModeSelfSigned,
			KeyOnly:         true,
			APIKey:          key,
			Timeout:         10 * time.Second,
		})
	})
	return key, id
}

// relayRoots returns the roots a probe of this relay verifies against: the
// cluster's test authority through the gateway's leaf in gateway mode, and none
// in self-signed mode, where the probe trusts the relay's own certificate.
func (r *RelayNode) relayRoots(t testing.TB) []byte {
	t.Helper()
	if r.mode == RelayModeSelfSigned {
		return nil
	}
	return r.cluster.CA(t).CertPEM()
}

// waitKeyAdopted waits until probe reports the relay accepts the key it sends.
// It asks about GET /v2/me with the key, not about a count: a revoke the relay
// has not adopted yet leaves every count unchanged while the new key is still
// unknown. It probes at most every poll.
func waitKeyAdopted(t testing.TB, bound, poll time.Duration, probe func() RelayProbeResult) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		ok, state := relayKeyAdopted(probe())
		if ok {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("harness: the relay adopts the issued key: not within %s (last state: %s)", bound, state)
		}
		time.Sleep(poll)
	}
}

// relayKeyAdopted reports whether a key-only probe's answer proves the relay
// knows the key: GET /v2/me answers ok for a key the relay accepts and
// key_unknown for one it does not, and any other answer proves nothing.
func relayKeyAdopted(res RelayProbeResult) (bool, string) {
	switch {
	case res.HandshakeErr != "":
		return false, res.HandshakeErr
	case res.Answer == "ok":
		return true, res.Answer
	case res.Answer == "key_unknown":
		return false, "the relay still does not know the key"
	default:
		return false, "the relay did not confirm the key: " + res.Answer
	}
}

// Command runs peers-relay <args> on the node as its account.
func (r *RelayNode) Command(t testing.TB, args ...string) ExecResult {
	t.Helper()
	n := r.cluster.Node(r.node)
	return n.ExecProgram(t, append([]string{n.binaryPath()}, args...), progname.Relay, nil)
}

// WriteConfig rewrites the relay configuration file: the base keys of the
// node's mode, then configYAML. Reloading is left to the relay.
func (r *RelayNode) WriteConfig(t testing.TB, configYAML string) {
	t.Helper()
	r.writeConfig(t, configYAML)
}

// Status reads the relay's status record. It reports false when there is none.
func (r *RelayNode) Status(t testing.TB) (RelayStatus, bool) {
	t.Helper()
	data, missing, err := r.readFileMaybe(t, r.paths.StatusFile)
	if err != nil {
		t.Fatalf("harness: node %s: reading the relay status record: %v", r.node, err)
	}
	if missing {
		return RelayStatus{}, false
	}
	status, err := ParseRelayStatus(data)
	if err != nil {
		t.Fatalf("harness: node %s: %v", r.node, err)
	}
	return status, true
}

// ConnLog parses the relay's connection log from its run log.
func (r *RelayNode) ConnLog(t testing.TB) ([]RelayConnRecord, []RelayUnauthRecord) {
	t.Helper()
	records, unauth, err := ParseRelayConnLog(r.Log(t))
	if err != nil {
		t.Fatalf("harness: node %s: %v", r.node, err)
	}
	return records, unauth
}

// Log returns every relay process log on the node in start order.
func (r *RelayNode) Log(t testing.TB) []byte {
	t.Helper()
	return r.cluster.RelayProcLog(t, r.node)
}

// Stop signals the relay, waits for it to exit and returns its exit code. The
// gateway, when there is one, keeps running.
func (r *RelayNode) Stop(t testing.TB, sig syscall.Signal) int {
	t.Helper()
	r.cluster.SignalRelayProc(t, r.node, sig)
	return r.cluster.WaitRelayProc(t, r.node, 0)
}

// Start starts the relay again on the current files and returns the result
// without judging it. The gateway, when there is one, keeps running.
func (r *RelayNode) Start(t testing.TB) RelayProcStart {
	t.Helper()
	start := r.cluster.StartRelayProc(t, r.node, RelayProcSpec{
		Env:        r.spec.Env,
		StatusFile: r.paths.StatusFile,
		Bound:      r.spec.Bound,
	})
	if start.Running {
		r.pid = start.PID
	}
	return start
}

// Restart stops the relay with SIGTERM, starts it again and fails the test
// unless it runs with a new pid.
func (r *RelayNode) Restart(t testing.TB) {
	t.Helper()
	old := r.pid
	r.Stop(t, syscall.SIGTERM)
	start := r.Start(t)
	if !start.Running {
		t.Fatalf("harness: node %s: the relay did not start again: exit code %d: %s", r.node, start.ExitCode, start.StderrLast)
	}
	if start.PID == old {
		t.Fatalf("harness: node %s: the restarted relay kept pid %d", r.node, old)
	}
}

// awaitServing waits until the status record names a listen address and adopts
// the address the record reports.
func (r *RelayNode) awaitServing(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(EventTimeout)
	for {
		status, ok := r.Status(t)
		if ok && status.Listen != "" {
			r.address = status.Address
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("harness: node %s: the relay reported no listen address within %s", r.node, EventTimeout)
		}
		time.Sleep(PollInterval)
	}
}

// writeConfig writes the base relay keys of the node's mode merged with
// configYAML, and relay.data_dir when the spec names a directory. A key in
// configYAML overrides the spec's directory.
func (r *RelayNode) writeConfig(t testing.TB, configYAML string) {
	t.Helper()
	extra := configYAML
	if r.dataDir != "" {
		extra = ConfigYAML(fmt.Sprintf("relay:\n  data_dir: %q\n", r.dataDir), configYAML)
	}
	r.writeFile(t, r.paths.ConfigFile, []byte(relayNodeConfigYAML(r.mode, r.address, r.listen, extra)), 0o600)
}

// ensureRelayDataDir creates dir as the node's account with mode 0700 before
// the relay's first start.
func (c *Cluster) ensureRelayDataDir(t testing.TB, nodeName, dir string) {
	t.Helper()
	res := c.Node(nodeName).Exec(t, []string{"mkdir", "-p", "-m", "0700", "--", dir}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: creating the relay data directory %s: exit code %d: %s%s", nodeName, dir, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// writeFile writes path as the node account.
func (r *RelayNode) writeFile(t testing.TB, path string, data []byte, mode uint32) {
	t.Helper()
	if err := r.cluster.control(r.node).WriteFile(context.Background(), ctl.FileWriteRequest{
		Path: path,
		Data: data,
		Mode: mode,
	}); err != nil {
		t.Fatalf("harness: node %s: writing %s: %v", r.node, path, err)
	}
}

// readFileMaybe reads path as the node account, reporting whether it is
// missing.
func (r *RelayNode) readFileMaybe(t testing.TB, path string) (data []byte, missing bool, err error) {
	t.Helper()
	res, err := r.cluster.control(r.node).ReadFile(context.Background(), ctl.FileReadRequest{Path: path})
	if err != nil {
		return nil, false, err
	}
	return res.Data, res.Missing, nil
}

// nodeUID returns the node account's uid.
func (c *Cluster) nodeUID(t testing.TB, nodeName string) int {
	t.Helper()
	res := c.Node(nodeName).Exec(t, []string{"id", "-u"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: id -u: exit code %d: %s%s", nodeName, res.ExitCode, res.Stdout, res.Stderr)
	}
	uid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		t.Fatalf("harness: node %s: id -u printed %q: %v", nodeName, res.Stdout, err)
	}
	return uid
}

// runtimeDirFor returns the runtime directory the product resolves: the
// account's default /tmp/peers-<uid>, or the root PEERS_TEST_RUNTIME_ROOT
// names when the node environment sets one.
func runtimeDirFor(t testing.TB, uid int, env map[string]string) string {
	t.Helper()
	preferred := "/tmp/peers-" + strconv.Itoa(uid)
	root := env["PEERS_TEST_RUNTIME_ROOT"]
	if root == "" {
		return preferred
	}
	if !filepath.IsAbs(root) {
		t.Fatalf("harness: PEERS_TEST_RUNTIME_ROOT %q is not absolute", root)
	}
	return filepath.Join(root, runtimeDirName(uid))
}
