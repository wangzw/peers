package harness

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// relayNodeDefaultPort is the port the relay listens on when RelayNodeSpec
// names none, the product's relay.listen default.
const relayNodeDefaultPort = "17444"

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

// RelayNodeSpec describes the product relay to start on a node.
type RelayNodeSpec struct {
	// Listen is relay.listen; empty writes no relay.listen key and the
	// product's default :17444 applies.
	Listen string
	// ConfigYAML holds more relay configuration keys, merged last.
	ConfigYAML string
	// Hosts lists further certificate names beyond the node's address on net
	// and its service name.
	Hosts []string
	// Leaf, when non-nil, is the certificate the relay presents instead of one
	// issued by Cluster.CA.
	Leaf *node.Leaf
	// Env adds variables to the relay's environment, on top of the node's base
	// environment.
	Env map[string]string
	// Bound bounds the readiness wait; zero uses 20 seconds.
	Bound time.Duration
}

// RelayNode is a product relay running on a container node.
type RelayNode struct {
	cluster *Cluster
	node    string
	paths   relay.Paths
	spec    RelayNodeSpec

	listen   string
	certPath string
	keyPath  string

	fingerprint string
	address     string
	pid         int
}

// StartRelayNode provisions the product relay on node and starts it: it writes
// the certificate, the configuration file and, when absent, the users and keys
// file, then waits until the relay reports ready. A relay that does not start
// fails the test with its last failure line.
func (c *Cluster) StartRelayNode(t testing.TB, nodeName string, spec RelayNodeSpec) *RelayNode {
	t.Helper()
	uid := c.nodeUID(t, nodeName)
	home := c.Node(nodeName).AccountHome()
	runtimeDir := runtimeDirFor(t, uid, spec.Env)
	paths := relay.PathsFor(uid, home, runtimeDir)

	hosts := append([]string{c.Addr(nodeName, "net"), nodeName}, spec.Hosts...)
	leaf := node.Leaf{}
	if spec.Leaf != nil {
		leaf = *spec.Leaf
	} else {
		issued, err := c.CA(t).Issue(node.LeafOptions{Hosts: hosts})
		if err != nil {
			t.Fatalf("harness: node %s: issuing the relay certificate: %v", nodeName, err)
		}
		leaf = issued
	}

	r := &RelayNode{
		cluster:     c,
		node:        nodeName,
		paths:       paths,
		spec:        spec,
		listen:      spec.Listen,
		certPath:    filepath.Join(home, ".peers", "relay.crt"),
		keyPath:     filepath.Join(home, ".peers", "relay.key"),
		fingerprint: relayNodeFingerprint(t, nodeName, leaf),
	}
	r.writeFile(t, r.certPath, leaf.CertPEM, 0o644)
	r.writeFile(t, r.keyPath, leaf.KeyPEM, 0o600)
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
	r.address = net.JoinHostPort(c.Addr(nodeName, "net"), relayNodePort(t, spec.Listen))
	return r
}

// relayNodeFingerprint returns the fingerprint of the certificate the relay
// presents. A leaf built outside Cluster.CA may carry only its PEM, so the
// fingerprint is computed from the certificate then.
func relayNodeFingerprint(t testing.TB, nodeName string, leaf node.Leaf) string {
	t.Helper()
	if leaf.Fingerprint != "" {
		return leaf.Fingerprint
	}
	block, _ := pem.Decode(leaf.CertPEM)
	if block == nil {
		t.Fatalf("harness: node %s: the relay certificate PEM holds no certificate", nodeName)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("harness: node %s: parsing the relay certificate: %v", nodeName, err)
	}
	return node.SPKIFingerprint(cert)
}

// Node returns the node the relay runs on.
func (r *RelayNode) Node() string { return r.node }

// Address returns the relay's canonical host:port: the node's IPv4 address on
// net and the listen port.
func (r *RelayNode) Address() string { return r.address }

// Fingerprint returns the SubjectPublicKeyInfo fingerprint of the certificate
// the relay presents.
func (r *RelayNode) Fingerprint() string { return r.fingerprint }

// Entry returns a Broker relay entry pointing at this relay.
func (r *RelayNode) Entry(name, apiKey string, register, pin bool) RelayEntry {
	entry := RelayEntry{Name: name, Address: r.address, APIKey: apiKey, Register: register}
	if pin {
		entry.Fingerprint = r.fingerprint
	}
	return entry
}

// AddUser creates a relay user with peers relay user add.
func (r *RelayNode) AddUser(t testing.TB, user string) {
	t.Helper()
	res := r.Command(t, "user", "add", user)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: peers relay user add %s: exit code %d: %s%s", r.node, user, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// IssueKey issues a relay API key to user and returns the key and its id, read
// from the command's output. It waits until the relay accepts that key: the
// relay reloads the users file asynchronously, and a Broker started from a key
// it has not loaded yet is refused as a rejected key for good. Waiting on the
// key itself, not on a count, also survives a revoke the relay has not adopted
// yet, which leaves the count unchanged while the new key is still unknown.
//
// The wait ends on the requestless probe the relay refuses a bad request, so
// every IssueKey leaves one refused_bad_request line from the relay node itself
// in the relay connection log. Such a line does not describe a Broker attempt.
func (r *RelayNode) IssueKey(t testing.TB, user string) (key, id string) {
	t.Helper()
	res := r.Command(t, "key", "issue", user)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: peers relay key issue %s: exit code %d: %s%s", r.node, user, res.ExitCode, res.Stdout, res.Stderr)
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
		t.Fatalf("harness: node %s: peers relay key issue %s printed no key and id: %q", r.node, user, res.Stdout)
	}
	waitKeyAdopted(t, func() RelayProbeResult {
		return r.cluster.ProbeRelay(t, r.node, RelayProbe{
			Addr:        r.address,
			Fingerprint: r.fingerprint,
			KeyOnly:     true,
			APIKey:      key,
			Timeout:     10 * time.Second,
		})
	})
	return key, id
}

// waitKeyAdopted waits until probe reports the relay accepts the key it sends.
// It asks about the key itself, not about a count: a revoke the relay has not
// adopted yet leaves every count unchanged while the new key is still unknown.
func waitKeyAdopted(t testing.TB, probe func() RelayProbeResult) {
	Eventually(t, EventTimeout, "the relay adopts the issued key", func() (bool, string) {
		return keyAdopted(probe())
	})
}

// keyAdopted reports whether a key-only probe's answer proves the relay knows
// the key. The relay authenticates the key before it looks for the request, so
// a known key is refused as a bad request and an unknown one as a rejected key;
// any other answer proves nothing and is retried.
func keyAdopted(res RelayProbeResult) (bool, string) {
	switch {
	case res.HandshakeErr != "":
		return false, res.HandshakeErr
	case res.Answer == relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST.String():
		return true, res.Answer
	case res.Answer == relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String():
		return false, "the relay still rejects the key"
	default:
		return false, "the relay did not authenticate the key: " + res.Answer
	}
}

// Command runs peers relay <args> on the node as its account.
func (r *RelayNode) Command(t testing.TB, args ...string) ExecResult {
	t.Helper()
	return r.cluster.Node(r.node).Exec(t, append([]string{"peers", "relay"}, args...), nil)
}

// WriteConfig rewrites the relay configuration file: the base keys, then
// configYAML. Reloading is left to the relay.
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

// Stop signals the relay, waits for it to exit and returns its exit code.
func (r *RelayNode) Stop(t testing.TB, sig syscall.Signal) int {
	t.Helper()
	r.cluster.SignalRelayProc(t, r.node, sig)
	return r.cluster.WaitRelayProc(t, r.node, 0)
}

// Start starts the relay again on the current files and returns the result
// without judging it.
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

// writeConfig writes the base relay keys merged with configYAML.
func (r *RelayNode) writeConfig(t testing.TB, configYAML string) {
	t.Helper()
	base := fmt.Sprintf("relay:\n  tls_cert_file: %q\n  tls_key_file: %q\n", r.certPath, r.keyPath)
	if r.listen != "" {
		base += fmt.Sprintf("  listen: %q\n", r.listen)
	}
	r.writeFile(t, r.paths.ConfigFile, []byte(ConfigYAML(base, configYAML)), 0o600)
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
	return filepath.Join(root, strconv.Itoa(uid))
}

// relayNodePort returns the port of listen, or the product default.
func relayNodePort(t testing.TB, listen string) string {
	t.Helper()
	if listen == "" {
		return relayNodeDefaultPort
	}
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		t.Fatalf("harness: relay listen %q is not host:port: %v", listen, err)
	}
	if port == "" {
		t.Fatalf("harness: relay listen %q names no port", listen)
	}
	return port
}
