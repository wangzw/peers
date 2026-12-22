//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// brokerDataFilesWait bounds the settle of a write the Broker makes after it
// starts; no product timer governs the name-owner flush.
const brokerDataFilesWait = harness.EventTimeout

// bdBrokerDataDir returns a node's user-level Broker data directory.
func bdBrokerDataDir(node *harness.Node) string {
	return filepath.Join(node.AccountHome(), ".peers")
}

// bdQuotePath wraps p in single quotes for a sh command.
func bdQuotePath(p string) string {
	return "'" + strings.ReplaceAll(p, "'", `'\''`) + "'"
}

// bdWriteFiles creates dir with mode 0700 and writes content to each name in it,
// running as the node's account.
func bdWriteFiles(t *testing.T, node *harness.Node, dir string, names []string, content string) {
	t.Helper()
	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString("mkdir -p -m 700 " + bdQuotePath(dir) + "\n")
	for _, name := range names {
		b.WriteString("printf %s " + bdQuotePath(content) + " > " + bdQuotePath(filepath.Join(dir, name)) + "\n")
	}
	if res := node.Exec(t, []string{"sh", "-c", b.String()}, nil); res.ExitCode != 0 {
		t.Fatalf("planting files in %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
}

// bdMakeDir creates path with mode 0700 as the node's account.
func bdMakeDir(t *testing.T, node *harness.Node, path string) {
	t.Helper()
	if res := node.Exec(t, []string{"sh", "-c", "mkdir -p -m 700 " + bdQuotePath(path)}, nil); res.ExitCode != 0 {
		t.Fatalf("creating %s: exit %d: %s", path, res.ExitCode, res.Stderr)
	}
}

// bdListNames returns the sorted entries of dir, hidden ones included, as the
// node's account.
func bdListNames(t *testing.T, node *harness.Node, dir string) []string {
	t.Helper()
	res := node.Exec(t, []string{"sh", "-c", "ls -1a " + bdQuotePath(dir)}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	var names []string
	for _, line := range strings.Split(res.Stdout, "\n") {
		if line = strings.TrimSpace(line); line != "" && line != "." && line != ".." {
			names = append(names, line)
		}
	}
	sort.Strings(names)
	return names
}

// bdListRegularNames returns the sorted regular-file entries of dir from one
// listing, as the node's account; a directory entry is left out.
func bdListRegularNames(t *testing.T, node *harness.Node, dir string) []string {
	t.Helper()
	res := node.Exec(t, []string{"sh", "-c", "ls -1ap " + bdQuotePath(dir)}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	var names []string
	for _, line := range strings.Split(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasSuffix(line, "/") {
			continue
		}
		names = append(names, line)
	}
	sort.Strings(names)
	return names
}

// bdHasName reports whether names holds want.
func bdHasName(names []string, want string) bool {
	for _, name := range names {
		if name == want {
			return true
		}
	}
	return false
}

// bdReadMaybe returns the bytes of path and whether it exists.
func bdReadMaybe(t *testing.T, node *harness.Node, path string) ([]byte, bool) {
	t.Helper()
	res := node.Exec(t, []string{"sh", "-c", "cat " + bdQuotePath(path)}, nil)
	if res.ExitCode != 0 {
		return nil, false
	}
	return []byte(res.Stdout), true
}

// bdPeerFingerprints returns the sorted peer fingerprints in peers.json and
// fails when the file does not exist.
func bdPeerFingerprints(t *testing.T, node *harness.Node, path string) []string {
	t.Helper()
	data, ok := bdReadMaybe(t, node, path)
	if !ok {
		t.Fatalf("%s does not exist", path)
	}
	var file struct {
		Peers []struct {
			Fingerprint string `json:"fingerprint"`
		} `json:"peers"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	fps := make([]string, 0, len(file.Peers))
	for _, peer := range file.Peers {
		fps = append(fps, peer.Fingerprint)
	}
	sort.Strings(fps)
	return fps
}

// TestBrokerKeepsThreeNewestNameOwnerSetAsides checks REQ-broker-config-140: a
// corrupt name-owner table is set aside and only the three newest set-asides
// are kept.
func TestBrokerKeepsThreeNewestNameOwnerSetAsides(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoSingle)
	host := c.Node("hostA")
	dir := bdBrokerDataDir(host)
	stateDir := filepath.Join(dir, "state")

	older := []string{
		"name-owners.json.corrupt-20200101T000000.000000000Z",
		"name-owners.json.corrupt-20200102T000000.000000000Z",
		"name-owners.json.corrupt-20200103T000000.000000000Z",
		"name-owners.json.corrupt-20200104T000000.000000000Z",
	}
	bdWriteFiles(t, host, stateDir, older, "x")
	bdWriteFiles(t, host, stateDir, []string{"name-owners.json"}, "not json")
	// A matching directory whose name is newer than every planted file must be
	// neither counted among the three set-asides nor removed.
	dirAsSetAside := filepath.Join(stateDir, "name-owners.json.corrupt-20250101T000000.000000000Z")
	bdMakeDir(t, host, dirAsSetAside)

	start := host.StartBroker(t, harness.BrokerSpec{})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	session := host.StartSession(t, harness.SessionSpec{Name: "owner", StartMCP: true})
	defer session.End(t)

	harness.EventuallyPoll(t, brokerDataFilesWait, "the corrupt table is set aside and pruned", func(time.Time) (bool, string) {
		// name-owners.json is the flush's last write: a valid file means the
		// rename and the prune before it are done, so one listing is stable.
		data, ok := bdReadMaybe(t, host, filepath.Join(stateDir, "name-owners.json"))
		if !ok || !json.Valid(data) {
			return false, "name-owners.json is not valid JSON yet"
		}
		var setAsides []string
		for _, name := range bdListRegularNames(t, host, stateDir) {
			if strings.HasPrefix(name, "name-owners.json.corrupt-") {
				setAsides = append(setAsides, name)
			}
		}
		if len(setAsides) != 3 {
			return false, fmt.Sprintf("set-asides = %v", setAsides)
		}
		for _, name := range older[:2] {
			if bdHasName(setAsides, name) {
				return false, fmt.Sprintf("the older set-aside %s remains: %v", name, setAsides)
			}
		}
		for _, name := range older[2:] {
			if !bdHasName(setAsides, name) {
				return false, fmt.Sprintf("the planted set-aside %s is gone: %v", name, setAsides)
			}
		}
		fresh := 0
		for _, name := range setAsides {
			if !bdHasName(older, name) {
				fresh++
			}
		}
		if fresh != 1 {
			return false, fmt.Sprintf("%d new set-asides written, want 1: %v", fresh, setAsides)
		}
		return true, ""
	})

	if res := host.Exec(t, []string{"sh", "-c", "test -d " + bdQuotePath(dirAsSetAside)}, nil); res.ExitCode != 0 {
		t.Errorf("the start removed the matching directory %s", dirAsSetAside)
	}
}

// TestBrokerSweepsStaleTemporariesAtStart checks REQ-broker-config-141: a start
// removes the temporary files an interrupted write left and removes nothing
// else, leaving the identity and the peers unchanged.
func TestBrokerSweepsStaleTemporariesAtStart(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlat(2))
	host := c.Node("hostA")
	peer := c.Node("hostB")
	dir := bdBrokerDataDir(host)
	stateDir := filepath.Join(dir, "state")

	first := host.StartBroker(t, harness.BrokerSpec{})
	if !first.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", first.ExitCode, strings.TrimSpace(first.StderrLast))
	}
	if started := peer.StartBroker(t, harness.BrokerSpec{}); !started.Running {
		t.Fatalf("the peer Broker did not start: exit code %d: %s", started.ExitCode, strings.TrimSpace(started.StderrLast))
	}

	// Pair the two Brokers first, so peers.json exists and the sweep's "peers
	// unchanged" check runs against a real file instead of a missing one.
	opHost := alOperator(t, host)
	opPeer := alOperator(t, peer)
	defer opPeer.End(t)
	key := alCreateKey(t, opPeer)
	alConnect(t, opHost, alShownAddress(t, c, "hostB", key.Addresses), key.Key).MustOK(t)
	alWaitPeerCount(t, host, 1, alRelinkBound)

	identityBefore := host.ReadFile(t, filepath.Join(dir, "identity.crt"))
	peersPath := filepath.Join(dir, "peers.json")
	peersBefore := bdPeerFingerprints(t, host, peersPath)
	if len(peersBefore) != 1 {
		t.Fatalf("peers.json before the sweep names %d peers, want the one pairing", len(peersBefore))
	}

	opHost.End(t)
	if code := host.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("the Broker exited %d on SIGTERM, want 0", code)
	}

	dataStale := []string{
		".peers.json.tmp-0123456789abcdef",
		".identity.key-123456",
		".identity.crt-123456",
	}
	stateStale := []string{
		"directory.json.tmp-0123456789abcdef",
		".name-owners.json.tmp-123456",
	}
	dataKept := []string{
		".peers-config-123456",
		".peers-install-123456",
		".session-abc.json",
	}
	stateKept := []string{
		"directory.json.tmp-0123456789abcdeZ",
		"directory.json.tmp-0123",
		".name-owners.json.tmp-",
	}
	bdWriteFiles(t, host, dir, dataStale, "x")
	bdWriteFiles(t, host, dir, dataKept, "x")
	bdWriteFiles(t, host, stateDir, stateStale, "x")
	bdWriteFiles(t, host, stateDir, stateKept, "x")

	second := host.StartBroker(t, harness.BrokerSpec{})
	if !second.Running {
		t.Fatalf("the Broker did not restart: exit code %d: %s", second.ExitCode, strings.TrimSpace(second.StderrLast))
	}

	dataNames := bdListNames(t, host, dir)
	for _, name := range dataStale {
		if bdHasName(dataNames, name) {
			t.Errorf("the start sweep left the stale temporary %s", name)
		}
	}
	for _, name := range dataKept {
		if !bdHasName(dataNames, name) {
			t.Errorf("the start sweep removed the near-miss %s", name)
		}
	}
	stateNames := bdListNames(t, host, stateDir)
	for _, name := range stateStale {
		if bdHasName(stateNames, name) {
			t.Errorf("the start sweep left the stale temporary %s in the state directory", name)
		}
	}
	for _, name := range stateKept {
		if !bdHasName(stateNames, name) {
			t.Errorf("the start sweep removed the near-miss %s from the state directory", name)
		}
	}
	if after := host.ReadFile(t, filepath.Join(dir, "identity.crt")); !bytes.Equal(after, identityBefore) {
		t.Error("the start sweep changed the identity certificate")
	}
	if peersAfter := bdPeerFingerprints(t, host, peersPath); !slices.Equal(peersBefore, peersAfter) {
		t.Errorf("the start sweep changed the peer table: before %v, after %v", peersBefore, peersAfter)
	}
}
