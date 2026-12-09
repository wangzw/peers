package harness

import (
	"encoding/json"
	"go/parser"
	"go/token"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestRelayNodeCommandRunsUnderItsProgramName checks that RelayNode.Command
// builds the node's exec request with the peers-relay program name.
func TestRelayNodeCommandRunsUnderItsProgramName(t *testing.T) {
	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	var got ctl.ExecRequest
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/exec" {
			http.NotFound(w, r)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		result, err := json.Marshal(ctl.ExecResult{})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(ctl.Envelope{OK: true, Result: result})
	})
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := ctl.Dial(socket)
	t.Cleanup(client.Close)

	cluster := &Cluster{t: t, nodes: map[string]*Node{"n": {impl: &remoteNode{t: t, name: "n", client: client, homeDir: t.TempDir()}}}}
	relay := &RelayNode{cluster: cluster, t: t, node: "n"}

	if res := relay.Command(t, "user", "list"); res.ExitCode != 0 {
		t.Fatalf("Command exit code = %d, want 0", res.ExitCode)
	}
	if got.Program != "peers-relay" {
		t.Fatalf("exec request program = %q, want peers-relay", got.Program)
	}
	if !slices.Equal(got.Argv, []string{containerPeersBinary, "user", "list"}) {
		t.Fatalf("exec request argv = %q, want [%s user list]", got.Argv, containerPeersBinary)
	}
}

// relayNodeConfigDoc is the part of relay.yaml the relay node tests read.
type relayNodeConfigDoc struct {
	Relay struct {
		Address         string   `yaml:"address"`
		TLS             string   `yaml:"tls"`
		Listen          string   `yaml:"listen"`
		TrustedGateways []string `yaml:"trusted_gateways"`
		Log             struct {
			Level string `yaml:"level"`
		} `yaml:"log"`
	} `yaml:"relay"`
}

func parseRelayNodeConfig(t *testing.T, data string) relayNodeConfigDoc {
	t.Helper()
	var doc relayNodeConfigDoc
	if err := yaml.Unmarshal([]byte(data), &doc); err != nil {
		t.Fatalf("parsing relay.yaml %q: %v", data, err)
	}
	return doc
}

// TestRelayNodeCommandRunsTheNodesBinary checks that RelayNode.Command runs the
// node's peers binary rather than a peers found on the host PATH: a fake peers
// placed first on PATH prints a marker, and the command must not print it.
func TestRelayNodeCommandRunsTheNodesBinary(t *testing.T) {
	const marker = "fake-peers-from-the-host-path"

	fakeDir := t.TempDir()
	fake := filepath.Join(fakeDir, "peers")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho "+marker+"\n"), 0o755); err != nil {
		t.Fatalf("writing the fake peers binary: %v", err)
	}
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	host := NewLocalHost(t, LocalOptions{Name: "relay-command"})
	c := &Cluster{t: t, nodes: map[string]*Node{"local": host}}
	r := &RelayNode{cluster: c, t: t, node: "local"}

	res := r.Command(t, "--help")
	if res.ExitCode != 0 {
		t.Fatalf("peers relay --help: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(res.Stdout, marker) || strings.Contains(res.Stderr, marker) {
		t.Fatalf("RelayNode.Command ran the peers on the host PATH instead of the node's binary: %s%s", res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "Manage the relay users") {
		t.Fatalf("RelayNode.Command did not run the node's peers binary: %q", res.Stdout)
	}
}

// TestRelayNodeConfigGateway checks the relay.yaml of gateway mode: the relay
// listens on loopback for the gateway, the trusted gateway is loopback, and
// the address, listen and later keys follow the spec.
func TestRelayNodeConfigGateway(t *testing.T) {
	const nodeAddr = "10.0.0.2"

	address, listen, err := relayNodeAddrs(nodeAddr, RelayModeGateway, RelayNodeSpec{})
	if err != nil {
		t.Fatalf("relayNodeAddrs defaults: %v", err)
	}
	if address != "10.0.0.2:17444" || listen != "10.0.0.2:17444" {
		t.Fatalf("gateway defaults = address %q listen %q, want 10.0.0.2:17444 for both", address, listen)
	}
	doc := parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeGateway, address, listen, ""))
	if doc.Relay.Address != "10.0.0.2:17444" {
		t.Errorf("relay.address = %q, want 10.0.0.2:17444", doc.Relay.Address)
	}
	if doc.Relay.TLS != "off" {
		t.Errorf("relay.tls = %q, want off", doc.Relay.TLS)
	}
	if doc.Relay.Listen != "127.0.0.1:17444" {
		t.Errorf("relay.listen = %q, want 127.0.0.1:17444", doc.Relay.Listen)
	}
	if !slices.Equal(doc.Relay.TrustedGateways, []string{"127.0.0.1"}) {
		t.Errorf("relay.trusted_gateways = %v, want [127.0.0.1]", doc.Relay.TrustedGateways)
	}

	address, listen, err = relayNodeAddrs(nodeAddr, RelayModeGateway, RelayNodeSpec{Address: "relay.example:17444"})
	if err != nil {
		t.Fatalf("relayNodeAddrs with Address: %v", err)
	}
	if address != "relay.example:17444" {
		t.Errorf("address with Address = %q, want relay.example:17444", address)
	}
	doc = parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeGateway, address, listen, ""))
	if doc.Relay.Address != "relay.example:17444" {
		t.Errorf("relay.address with Address = %q, want relay.example:17444", doc.Relay.Address)
	}

	address, listen, err = relayNodeAddrs(nodeAddr, RelayModeGateway, RelayNodeSpec{Listen: "10.0.0.2:24444"})
	if err != nil {
		t.Fatalf("relayNodeAddrs with Listen: %v", err)
	}
	if listen != "10.0.0.2:24444" || address != "10.0.0.2:24444" {
		t.Errorf("gateway with Listen = address %q listen %q, want 10.0.0.2:24444 for both", address, listen)
	}
	doc = parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeGateway, address, listen, ""))
	if doc.Relay.Listen != "127.0.0.1:17444" {
		t.Errorf("relay.listen with the gateway Listen override = %q, want the loopback upstream 127.0.0.1:17444", doc.Relay.Listen)
	}

	doc = parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeGateway, "10.0.0.2:17444", "10.0.0.2:17444", "relay:\n  log:\n    level: debug\n"))
	if doc.Relay.Log.Level != "debug" {
		t.Errorf("relay.log.level after ConfigYAML = %q, want debug", doc.Relay.Log.Level)
	}
	if doc.Relay.TLS != "off" {
		t.Errorf("relay.tls after ConfigYAML = %q, want off", doc.Relay.TLS)
	}
}

// TestRelayNodeConfigSelfSigned checks the relay.yaml of self-signed mode: the
// relay listens on relay.listen, states no trusted gateway, and the address,
// listen and later keys follow the spec.
func TestRelayNodeConfigSelfSigned(t *testing.T) {
	const nodeAddr = "10.0.0.2"

	address, listen, err := relayNodeAddrs(nodeAddr, RelayModeSelfSigned, RelayNodeSpec{})
	if err != nil {
		t.Fatalf("relayNodeAddrs defaults: %v", err)
	}
	if address != "10.0.0.2:17444" || listen != ":17444" {
		t.Fatalf("self-signed defaults = address %q listen %q, want 10.0.0.2:17444 and :17444", address, listen)
	}
	doc := parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeSelfSigned, address, listen, ""))
	if doc.Relay.Address != "10.0.0.2:17444" {
		t.Errorf("relay.address = %q, want 10.0.0.2:17444", doc.Relay.Address)
	}
	if doc.Relay.TLS != "self_signed" {
		t.Errorf("relay.tls = %q, want self_signed", doc.Relay.TLS)
	}
	if doc.Relay.Listen != ":17444" {
		t.Errorf("relay.listen = %q, want :17444", doc.Relay.Listen)
	}
	if doc.Relay.TrustedGateways != nil {
		t.Errorf("relay.trusted_gateways = %v, want none", doc.Relay.TrustedGateways)
	}

	address, listen, err = relayNodeAddrs(nodeAddr, RelayModeSelfSigned, RelayNodeSpec{Listen: ":24444"})
	if err != nil {
		t.Fatalf("relayNodeAddrs with Listen: %v", err)
	}
	if address != "10.0.0.2:24444" || listen != ":24444" {
		t.Errorf("self-signed with Listen = address %q listen %q, want 10.0.0.2:24444 and :24444", address, listen)
	}
	doc = parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeSelfSigned, address, listen, ""))
	if doc.Relay.Listen != ":24444" {
		t.Errorf("relay.listen with Listen = %q, want :24444", doc.Relay.Listen)
	}

	address, listen, err = relayNodeAddrs(nodeAddr, RelayModeSelfSigned, RelayNodeSpec{Address: "relay.example:17444"})
	if err != nil {
		t.Fatalf("relayNodeAddrs with Address: %v", err)
	}
	if address != "relay.example:17444" {
		t.Errorf("address with Address = %q, want relay.example:17444", address)
	}
	doc = parseRelayNodeConfig(t, relayNodeConfigYAML(RelayModeSelfSigned, address, listen, "relay:\n  log:\n    level: debug\n"))
	if doc.Relay.Address != "relay.example:17444" || doc.Relay.Log.Level != "debug" {
		t.Errorf("self-signed with Address and ConfigYAML = address %q level %q, want relay.example:17444 and debug", doc.Relay.Address, doc.Relay.Log.Level)
	}
}

// TestRelayNodePaths checks the user-level files of a relay on a node for an
// account's uid, home and runtime root.
func TestRelayNodePaths(t *testing.T) {
	for _, tc := range []struct {
		uid  int
		root string
		home string
	}{
		{1000, "/run/user", "/home/peer"},
		{1001, "", "/home/other"},
	} {
		env := map[string]string{}
		if tc.root != "" {
			env["PEERS_TEST_RUNTIME_ROOT"] = tc.root
		}
		runtimeDir := runtimeDirFor(t, tc.uid, env)
		wantRuntime := "/tmp/peers-" + strconv.Itoa(tc.uid)
		if tc.root != "" {
			wantRuntime = filepath.Join(tc.root, strconv.Itoa(tc.uid))
		}
		if runtimeDir != wantRuntime {
			t.Errorf("uid %d root %q: runtime dir = %q, want %q", tc.uid, tc.root, runtimeDir, wantRuntime)
		}
		want := RelayNodePaths{
			ConfigFile: filepath.Join(tc.home, ".peers", "relay.yaml"),
			UsersFile:  filepath.Join(tc.home, ".peers", "relay-users.yaml"),
			DataDir:    filepath.Join(tc.home, ".peers", "relay"),
			UsageFile:  filepath.Join(tc.home, ".peers", "relay", "usage.json"),
			StatusFile: filepath.Join(runtimeDir, "relay-status.json"),
		}
		if got := relayNodePaths(tc.home, runtimeDir); got != want {
			t.Errorf("uid %d: paths = %+v, want %+v", tc.uid, got, want)
		}
	}
}

// TestRelayGatewayHosts checks that the gateway's leaf names the node's
// address on net, its service name, the host of the relay address and the
// spec's extra hosts.
func TestRelayGatewayHosts(t *testing.T) {
	hosts := relayGatewayHosts("10.0.0.2", "relay1", "relay.example:17444", []string{"extra.test"})
	want := []string{"10.0.0.2", "relay1", "relay.example", "extra.test"}
	if !slices.Equal(hosts, want) {
		t.Fatalf("relayGatewayHosts = %v, want %v", hosts, want)
	}
	hosts = relayGatewayHosts("10.0.0.2", "relay1", "10.0.0.2:17444", nil)
	want = []string{"10.0.0.2", "relay1", "10.0.0.2"}
	if !slices.Equal(hosts, want) {
		t.Fatalf("relayGatewayHosts with the node's own address = %v, want %v", hosts, want)
	}
}

// TestRelayNodeSpecLeafInSelfSignedMode checks that a gateway leaf is refused
// in self-signed mode and accepted in gateway mode.
func TestRelayNodeSpecLeafInSelfSignedMode(t *testing.T) {
	leaf := &node.Leaf{}
	if err := validateRelayNodeSpec(RelayNodeSpec{Leaf: leaf}, RelayModeSelfSigned); err == nil {
		t.Fatal("validateRelayNodeSpec accepted a Leaf in self-signed mode")
	}
	if err := validateRelayNodeSpec(RelayNodeSpec{Leaf: leaf}, RelayModeGateway); err != nil {
		t.Fatalf("validateRelayNodeSpec refused a Leaf in gateway mode: %v", err)
	}
	if err := validateRelayNodeSpec(RelayNodeSpec{}, RelayModeSelfSigned); err != nil {
		t.Fatalf("validateRelayNodeSpec refused a leaf-less self-signed spec: %v", err)
	}
}

// TestRelayKeyAdopted checks that only the answer a known key gets from GET
// /v2/me ends the wait: an unknown key, an unanswered probe, a closed
// connection and a handshake failure keep it going.
func TestRelayKeyAdopted(t *testing.T) {
	if ok, state := relayKeyAdopted(RelayProbeResult{Answer: "ok"}); !ok {
		t.Fatalf("relayKeyAdopted(ok) = false (%s), want true", state)
	}
	for _, res := range []RelayProbeResult{
		{Answer: "key_unknown"},
		{Answer: "closed"},
		{},
		{Answer: "timeout"},
		{Answer: "bad answer"},
		{Answer: "joined"},
		{HandshakeErr: "unknown authority"},
	} {
		if ok, _ := relayKeyAdopted(res); ok {
			t.Errorf("relayKeyAdopted(%+v) = true, want false", res)
		}
	}
}

// TestWaitKeyAdoptedKeepsWaitingOnAnUnknownKey checks that the wait keeps
// probing a key the relay does not know until it is accepted instead of
// stopping on the first answer.
func TestWaitKeyAdoptedKeepsWaitingOnAnUnknownKey(t *testing.T) {
	calls := 0
	waitKeyAdopted(t, 500*time.Millisecond, 5*time.Millisecond, func() RelayProbeResult {
		calls++
		if calls < 3 {
			return RelayProbeResult{Answer: "key_unknown"}
		}
		return RelayProbeResult{Answer: "ok"}
	})
	if calls != 3 {
		t.Fatalf("the wait probed %d times, want it to keep probing the unknown key then stop", calls)
	}
}

// TestRelayNodeEntryTrustSelfSigned checks that an entry trusts the relay's
// self-signed certificate in self-signed mode only.
func TestRelayNodeEntryTrustSelfSigned(t *testing.T) {
	gateway := &RelayNode{mode: RelayModeGateway, address: "10.0.0.2:17444"}
	if entry := gateway.Entry("r", "prk_key", true); entry.TrustSelfSigned {
		t.Error("a gateway-mode entry trusts a self-signed certificate")
	}
	signed := &RelayNode{mode: RelayModeSelfSigned, address: "10.0.0.2:17444"}
	entry := signed.Entry("r", "prk_key", false)
	if !entry.TrustSelfSigned {
		t.Error("a self-signed-mode entry does not trust the self-signed certificate")
	}
	if entry.Address != "10.0.0.2:17444" || entry.APIKey != "prk_key" || entry.Register {
		t.Errorf("self-signed entry = %+v, want the relay's address and key with register false", entry)
	}
}

// TestRelayModeFromTopologyAndSpec checks that the mode comes from the spec
// when set, else from the topology, else gateway.
func TestRelayModeFromTopologyAndSpec(t *testing.T) {
	if got := relayModeOfTopology(TopoRelay(2, 1)); got != RelayModeGateway {
		t.Errorf("TopoRelay mode = %q, want gateway", got)
	}
	if got := relayModeOfTopology(TopoRelaySelfSigned(2, 1)); got != RelayModeSelfSigned {
		t.Errorf("TopoRelaySelfSigned mode = %q, want self_signed", got)
	}
	for _, tc := range []struct {
		spec, topo, want RelayMode
	}{
		{RelayModeSelfSigned, RelayModeGateway, RelayModeSelfSigned},
		{RelayModeGateway, RelayModeSelfSigned, RelayModeGateway},
		{"", RelayModeSelfSigned, RelayModeSelfSigned},
		{"", "", RelayModeGateway},
	} {
		if got := resolveRelayNodeMode(tc.spec, tc.topo); got != tc.want {
			t.Errorf("resolveRelayNodeMode(%q, %q) = %q, want %q", tc.spec, tc.topo, got, tc.want)
		}
	}
}

// TestHarnessImportsNoRelayEngine checks that the harness reads the relay's
// files by format and imports no package of the relay engine; relayusers stays.
func TestHarnessImportsNoRelayEngine(t *testing.T) {
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing the harness sources: %v", err)
	}
	if len(names) == 0 {
		t.Fatal("listed no harness sources")
	}
	for _, name := range names {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquoting %s in %s: %v", imp.Path.Value, name, err)
			}
			if path == "github.com/wangzw/peers/internal/relay" {
				t.Errorf("%s imports %s; the harness reads the relay's files by format", name, path)
			}
		}
	}
}
