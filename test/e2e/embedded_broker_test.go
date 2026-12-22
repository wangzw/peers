//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	peerconfig "github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// ebMCPBinary is the peers binary the end-to-end image installs.
const ebMCPBinary = "/usr/local/bin/peers"

// ebRelayName is the --relay entry name every scenario uses unless it needs two.
const ebRelayName = "r"

// ebObserveWindow is how long a negative property is observed to hold.
const ebObserveWindow = 2 * time.Second

// ebSpec describes one embedded session to start.
type ebSpec struct {
	// Name is the simulated session name and the agent name.
	Name string
	// Workdir is the MCP server's working directory; empty means the account home.
	Workdir string
	// ConfigDir is the Claude configuration directory; empty means $HOME/.claude.
	ConfigDir string
	// ExportConfigDir exports ConfigDir to the MCP server process.
	ExportConfigDir bool
	// Binary overrides the peers binary the MCP server runs.
	Binary string
	// Args are the options after --embedded-broker, for example --relay.
	Args []string
	// Env adds environment variables to the MCP server process.
	Env map[string]string
}

// ebFlat starts a flat-network cluster of hosts nodes.
func ebFlat(t *testing.T, hosts int) *harness.Cluster {
	t.Helper()
	return harness.Up(t, harness.TopoFlat(hosts))
}

// ebRelayTopo starts a relay topology of brokers hosts and relays relays.
func ebRelayTopo(t *testing.T, brokers, relays int) *harness.Cluster {
	t.Helper()
	return harness.Up(t, harness.TopoRelay(brokers, relays))
}

// ebTrust has hosts trust the cluster's test certificate authority.
func ebTrust(t *testing.T, c *harness.Cluster, hosts ...string) {
	t.Helper()
	ca := c.CA(t)
	for _, host := range hosts {
		c.TrustCA(t, host, ca.CertPEM())
	}
}

// ebStartBroker starts a long-running Broker on node with config and fails the
// test when it does not become ready.
func ebStartBroker(t *testing.T, node *harness.Node, config string, relays ...string) harness.BrokerStart {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

// ebOperator starts a session that drives a long-running Broker without an
// inbox socket.
func ebOperator(t *testing.T, node *harness.Node) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

// ebAgent starts a session that registers an agent and can receive messages.
func ebAgent(t *testing.T, node *harness.Node, name, workdir string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Workdir: workdir})
	harness.WaitRegistered(t, s, harness.EventTimeout)
	return s
}

// ebStart starts an embedded session without waiting for its Broker.
func ebStart(t *testing.T, node *harness.Node, spec ebSpec) *harness.Session {
	t.Helper()
	args := append([]string{"--embedded-broker"}, spec.Args...)
	return node.StartSession(t, harness.SessionSpec{
		Name:            spec.Name,
		StartMCP:        true,
		Workdir:         spec.Workdir,
		ConfigDir:       spec.ConfigDir,
		ExportConfigDir: spec.ExportConfigDir,
		Path:            spec.Binary,
		ExtraMCPArgs:    args,
		Env:             spec.Env,
	})
}

// ebStartReady starts an embedded session and waits until its agent is
// registered on the embedded Broker.
func ebStartReady(t *testing.T, node *harness.Node, spec ebSpec) *harness.Session {
	t.Helper()
	s := ebStart(t, node, spec)
	harness.WaitRegistered(t, s, harness.EventTimeout)
	return s
}

// ebRelayOption renders a --relay option for the named entry.
func ebRelayOption(name, address string, register bool) string {
	if register {
		return name + "=" + address
	}
	return name + "=" + address + ",register=false"
}

// ebRelayKeyEnv returns the environment variable that carries the relay API key
// of the named entry.
func ebRelayKeyEnv(name string) string {
	return peerconfig.RelayKeyVariable(name)
}

// ebConfigValue returns one configuration value as get_config reports it.
func ebConfigValue(t *testing.T, s *harness.Session, key string) string {
	t.Helper()
	r := s.Call(t, "get_config", map[string]any{"key": key})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config %s: %v", key, err)
	}
	if len(out.Entries) != 1 || out.Entries[0].Key != key {
		t.Fatalf("get_config %s returned %+v", key, out.Entries)
	}
	return out.Entries[0].Value
}

// ebSetConfig calls set_config and returns the result.
func ebSetConfig(t *testing.T, s *harness.Session, key, value string) harness.Result {
	t.Helper()
	return s.Call(t, "set_config", map[string]any{"key": key, "value": value})
}

// ebListBrokers returns list_brokers or the error text.
func ebListBrokers(t *testing.T, s *harness.Session) (mcpserver.ListBrokersOut, string) {
	t.Helper()
	r := s.Call(t, "list_brokers", nil)
	if r.IsError {
		return mcpserver.ListBrokersOut{}, r.Text
	}
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		return mcpserver.ListBrokersOut{}, "decoding list_brokers: " + err.Error()
	}
	return out, ""
}

// ebPeer returns the list_brokers entry for alias, and whether it is listed.
func ebPeer(out mcpserver.ListBrokersOut, alias string) (mcpserver.BrokerOut, bool) {
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// ebWaitPeerStatus waits until list_brokers shows alias with want.
func ebWaitPeerStatus(t *testing.T, s *harness.Session, alias, status string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer "+alias+" is "+status, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		broker, ok := ebPeer(out, alias)
		if !ok {
			return false, "the peer is not listed"
		}
		if broker.Status != status {
			return false, "status is " + broker.Status
		}
		return true, ""
	})
}

// ebCheckDialer fails unless list_brokers reports this Broker as the dialer of
// its link to alias.
func ebCheckDialer(t *testing.T, s *harness.Session, alias string) {
	t.Helper()
	out, state := ebListBrokers(t, s)
	if state != "" {
		t.Fatalf("list_brokers: %s", state)
	}
	broker, ok := ebPeer(out, alias)
	if !ok {
		t.Fatalf("list_brokers does not list %s", alias)
	}
	if broker.LocalRole != "dialer" {
		t.Fatalf("the link to %s has role %q, want dialer", alias, broker.LocalRole)
	}
}

// ebWaitPeerEphemeral waits until list_brokers shows alias as a peer with the
// wanted ephemeral mark and returns its fingerprint.
func ebWaitPeerEphemeral(t *testing.T, s *harness.Session, alias string, ephemeral bool) string {
	t.Helper()
	var fingerprint string
	harness.EventuallyPoll(t, harness.EventTimeout, fmt.Sprintf("the peer %s is ephemeral=%v", alias, ephemeral), func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		broker, ok := ebPeer(out, alias)
		if !ok {
			return false, "the peer is not listed"
		}
		if !broker.IsPeer {
			return false, "it is not a peer"
		}
		if broker.Ephemeral != ephemeral {
			return false, fmt.Sprintf("ephemeral is %v", broker.Ephemeral)
		}
		fingerprint = broker.Fingerprint
		return true, ""
	})
	return fingerprint
}

// ebListBrokersPoll calls list_brokers inside a wait.
func ebListBrokersPoll(t *testing.T, deadline time.Time, s *harness.Session) (mcpserver.ListBrokersOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListBrokersOut](t, deadline, s, "list_brokers", nil)
}

// ebListAgentsPoll calls list_agents inside a wait.
func ebListAgentsPoll(t *testing.T, deadline time.Time, s *harness.Session) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListAgentsOut](t, deadline, s, "list_agents", nil)
}

// ebAgentAddress waits until list_agents shows an agent named name and returns
// its display address.
func ebAgentAddress(t *testing.T, s *harness.Session, name string) string {
	t.Helper()
	var address string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "agent "+name+" is visible", func(deadline time.Time) (bool, string) {
		out, state := ebListAgentsPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if strings.HasPrefix(agent.Address, name+"@") {
				address = agent.Address
				return true, ""
			}
		}
		return false, "the agent is not listed"
	})
	return address
}

// ebExchange sends body from one session's agent to address and waits for the
// receiving session's inbox frame.
func ebExchange(t *testing.T, from, to *harness.Session, address, body string) {
	t.Helper()
	r := from.Call(t, "send_message", map[string]any{"to": address, "message": body})
	r.MustOK(t)
	frame := to.WaitFrame(t, harness.EventTimeout)
	if !strings.Contains(frame.Content, body) {
		t.Fatalf("the frame content %q does not carry %q", frame.Content, body)
	}
}

// ebWaitRegistrations waits until the relay reports want registrations.
func ebWaitRegistrations(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the relay holds %d registrations", want), func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations == want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

// ebMCPProcs lists the MCP server processes of a container node.
func ebMCPProcs(t *testing.T, c *harness.Cluster, node string) []bpProc {
	t.Helper()
	return bpContainerProcs(t, c, node, "mcp")
}

// ebEmbeddedPID returns the MCP server process whose command line names marker.
func ebEmbeddedPID(t *testing.T, c *harness.Cluster, node, marker string) int {
	t.Helper()
	procs := ebMCPProcs(t, c, node)
	var found []int
	for _, proc := range procs {
		if bpContainsString(proc.Args, marker) {
			found = append(found, proc.PID)
		}
	}
	if len(found) != 1 {
		t.Fatalf("the node has %d MCP server processes naming %q, want 1: %+v", len(found), marker, procs)
	}
	return found[0]
}

// ebListeningTCP returns the listening TCP sockets of pid inside its container,
// one per line.
func ebListeningTCP(t *testing.T, host *harness.Node, pid int) string {
	t.Helper()
	script := fmt.Sprintf(`pid=%d
list=$(ls -l /proc/$pid/fd 2>/dev/null | sed -n 's/.*socket:\[\([0-9]*\)\].*/\1/p' | sort -u | tr '\n' ' ')
if [ -z "$list" ]; then exit 0; fi
awk -v list="$list" 'BEGIN{n=split(list,a," ")} FNR>1 && $4=="0A" { for(i=1;i<=n;i++) if($10==a[i]) print FILENAME": "$0 }' /proc/$pid/net/tcp /proc/$pid/net/tcp6
`, pid)
	res := host.Exec(t, []string{"sh", "-c", script}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("reading the listening sockets of process %d: exit %d: %s", pid, res.ExitCode, res.Stderr)
	}
	return res.Stdout
}

// ebMCPLog returns the standard error log of the session's first MCP server
// process.
func ebMCPLog(t *testing.T, host *harness.Node, s *harness.Session) string {
	t.Helper()
	path := filepath.Join(host.AccountHome(), fmt.Sprintf("mcp-%d-1.log", s.Fake().PID()))
	data := host.ReadFile(t, path)
	return string(data)
}

// ebDirListing lists the files under dir inside a container node, with size and
// modification time.
func ebDirListing(t *testing.T, host *harness.Node, dir string) string {
	t.Helper()
	res := host.Exec(t, []string{"find", dir, "-mindepth", "1", "-printf", "%P\t%s\t%T@\n"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	lines := strings.Split(strings.TrimSpace(res.Stdout), "\n")
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// ebMkdir creates dir inside a container node with mode 0700.
func ebMkdir(t *testing.T, host *harness.Node, dir string) {
	t.Helper()
	res := host.Exec(t, []string{"mkdir", "-p", "-m", "0700", "--", dir}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("creating %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
}

// ebHostnameAccount returns the container hostname's first label and the account
// name.
func ebHostnameAccount(t *testing.T, host *harness.Node) (hostname, account string) {
	t.Helper()
	res := host.Exec(t, []string{"hostname"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("hostname: exit %d: %s", res.ExitCode, res.Stderr)
	}
	hostname = strings.TrimSpace(res.Stdout)
	if dot := strings.IndexByte(hostname, '.'); dot >= 0 {
		hostname = hostname[:dot]
	}
	res = host.Exec(t, []string{"id", "-un"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("id -un: exit %d: %s", res.ExitCode, res.Stderr)
	}
	return hostname, strings.TrimSpace(res.Stdout)
}

// ebWriteFile writes data to path in the node's control directory and copies it
// to land inside the container at mode 0755.
func ebWriteFile(t *testing.T, c *harness.Cluster, node, land string, data []byte) {
	t.Helper()
	dir := filepath.Join(c.CTLDir(t, node), "upload")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	mounted := filepath.Join(dir, "peers-old")
	if err := os.WriteFile(mounted, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", mounted, err)
	}
	res := c.Node(node).Exec(t, []string{"cp", "/ctl/upload/peers-old", land}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("copying the upload to %s: exit %d: %s", land, res.ExitCode, res.Stderr)
	}
	res = c.Node(node).Exec(t, []string{"chmod", "0755", land}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("marking %s executable: exit %d: %s", land, res.ExitCode, res.Stderr)
	}
}

// ebSelfFingerprint returns the fingerprint in a self unique address.
func ebSelfFingerprint(t *testing.T, s *harness.Session) string {
	t.Helper()
	out := ebListAgents(t, s)
	at := strings.LastIndexByte(out.SelfUniqueAddress, '@')
	if at < 0 || at == len(out.SelfUniqueAddress)-1 {
		t.Fatalf("self unique address %q carries no fingerprint", out.SelfUniqueAddress)
	}
	return out.SelfUniqueAddress[at+1:]
}

// ebListAgents returns list_agents directly.
func ebListAgents(t *testing.T, s *harness.Session) mcpserver.ListAgentsOut {
	t.Helper()
	r := s.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_agents: %v", err)
	}
	return out
}

// TestEmbeddedBroker covers the embedded Broker end to end.
func TestEmbeddedBroker(t *testing.T) {
	t.Parallel()

	t.Run("REQ-embedded-broker-001 runs inside the MCP process", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")

		emb := ebStartReady(t, host, ebSpec{Name: "emb"})
		if got := ebConfigValue(t, emb, "broker.listen"); got != "" {
			t.Fatalf("broker.listen = %q, want empty", got)
		}
		if got := ebConfigValue(t, emb, "broker.alias"); got == "" {
			t.Fatalf("broker.alias is empty")
		}

		plain := host.StartSession(t, harness.SessionSpec{Name: "plain", StartMCP: true})
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a session without an embedded Broker reports no Broker", func(deadline time.Time) (bool, string) {
			r, err := plain.PollCall(t, deadline, "list_agents", nil)
			if err != nil {
				return false, err.Error()
			}
			if r.IsError && strings.Contains(r.Text, "no Broker is available") {
				return true, ""
			}
			return false, r.Text
		})

		ebStartBroker(t, host, harness.ConfigYAML(harness.FastTimers))
		ebOperator(t, host)
		ub := ebAgent(t, host, "ub", "")
		userBrokerFP := ebSelfFingerprint(t, ub)

		// This session starts after the user Broker, so a session that
		// selected it would register there.
		late := ebStartReady(t, host, ebSpec{Name: "emb-late"})
		if got := ebSelfFingerprint(t, late); got == userBrokerFP {
			t.Fatalf("the embedded session's self address carries the user Broker's fingerprint %q: it registered with the user Broker", got)
		}

		res := host.ExecProgram(t, []string{ebMCPBinary, "status"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker status: exit %d: %s", res.ExitCode, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "ub@") {
			t.Fatalf("peers-broker status does not list the user Broker's agent:\n%s", res.Stdout)
		}
		for _, agent := range []string{"emb@", "emb-late@"} {
			if strings.Contains(res.Stdout, agent) {
				t.Fatalf("peers-broker status lists the embedded session's agent %q:\n%s", agent, res.Stdout)
			}
		}
	})

	t.Run("REQ-embedded-broker-002 no other process reaches it", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")

		// A user Broker and a session of the same account run on the same host
		// as the embedded session.
		ebStartBroker(t, host, harness.ConfigYAML(harness.FastTimers))
		ebOperator(t, host)
		ebAgent(t, host, "ub", "")

		emb := ebStartReady(t, host, ebSpec{Name: "emb"})
		alias := ebConfigValue(t, emb, "broker.alias")

		// The other session's agent is registered on the user Broker and never
		// appears on the embedded Broker.
		harness.ConsistentlyPoll(t, ebObserveWindow, harness.HandlerRPCPollBound, "the other session's agent stays off the embedded Broker", nil, func(deadline time.Time) harness.Observation {
			out, state := ebListAgentsPoll(t, deadline, emb)
			if state != "" {
				return harness.Unobservable(state)
			}
			for _, agent := range out.Agents {
				if strings.HasPrefix(agent.Address, "ub@") {
					return harness.Observed(false, "the agent "+agent.Address+" is listed")
				}
			}
			return harness.Observed(true, "")
		})

		// Commands that talk to the user Broker never name the embedded Broker.
		for _, command := range []struct {
			program string
			args    []string
		}{
			{progname.Client, []string{"broker", "list"}},
			{progname.Broker, []string{"status"}},
		} {
			argv := append([]string{ebMCPBinary}, command.args...)
			res := host.ExecProgram(t, argv, command.program, nil)
			if res.ExitCode != 0 {
				t.Fatalf("%v: exit %d: %s", argv, res.ExitCode, res.Stderr)
			}
			combined := res.Stdout + res.Stderr
			if strings.Contains(combined, alias) {
				t.Fatalf("%v names the embedded Broker's alias %q:\n%s", argv, alias, combined)
			}
		}
	})

	t.Run("REQ-embedded-broker-003 no listening TCP socket", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)

		emb := ebStartReady(t, hostA, ebSpec{Name: "emb"})
		key := pairCreateKey(t, bop)
		direct := rstDirectAddress(t, key)
		connected := pairConnect(t, emb, direct, key.Key)
		ebWaitPeerStatus(t, emb, connected.Alias, "connected")

		pid := ebEmbeddedPID(t, c, "hostA", "--embedded-broker")
		if got := ebListeningTCP(t, hostA, pid); got != "" {
			t.Fatalf("the embedded Broker's process listens on a TCP address:\n%s", got)
		}

		r := ebSetConfig(t, emb, "broker.listen", "127.0.0.1:0")
		if !r.IsError {
			t.Fatalf("set_config broker.listen succeeded: %s", r.Text)
		}
		r.MustCode(t, "invalid_argument")
		if !strings.Contains(r.Text, "an embedded Broker listens on no address and has no local socket") {
			t.Fatalf("set_config broker.listen refused with %q", r.Text)
		}
		if got := ebListeningTCP(t, hostA, pid); got != "" {
			t.Fatalf("the embedded Broker's process listens on a TCP address after the refusal:\n%s", got)
		}
	})

	t.Run("REQ-embedded-broker-007 no configuration file", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		emb := ebStartReady(t, hostA, ebSpec{Name: "emb"})
		key := pairCreateKey(t, bop)
		direct := rstDirectAddress(t, key)
		connected := pairConnect(t, emb, direct, key.Key)
		ebWaitPeerStatus(t, emb, connected.Alias, "connected")

		const topic = "embedded-no-config"
		ebJoin(t, emb, topic)
		ebJoin(t, bagent, topic)
		toPeer := ebAgentAddress(t, emb, "bagent")
		ebExchange(t, emb, bagent, toPeer, "embedded to the direct peer")
		toEmbedded := ebAgentAddress(t, bagent, "emb")
		ebExchange(t, bagent, emb, toEmbedded, "the direct peer to the embedded")

		if res := hostA.Exec(t, []string{"test", "-e", "/home/peer/.peers/config.yaml"}, nil); res.ExitCode == 0 {
			t.Fatalf("the embedded Broker wrote a configuration file")
		}
	})

	t.Run("REQ-embedded-broker-008 configuration change applies without restart", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)

		emb := ebStartReady(t, hostA, ebSpec{Name: "emb"})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, emb, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, emb, connected.Alias, "connected")
		fingerprint := ebWaitPeers(t, bop, 1)[0]

		r := ebSetConfig(t, emb, "broker.alias", "renamed")
		r.MustOK(t)
		out, err := harness.Decode[mcpserver.SetConfigOut](string(r.Structured))
		if err != nil {
			t.Fatalf("decoding set_config: %v", err)
		}
		if out.New != "renamed" {
			t.Fatalf("set_config new value is %q, want renamed", out.New)
		}
		if got := ebConfigValue(t, emb, "broker.alias"); got != "renamed" {
			t.Fatalf("broker.alias = %q after the change, want renamed", got)
		}
		ebWaitPeerAlias(t, bop, fingerprint, "renamed")
	})

	t.Run("REQ-embedded-broker-009 management operations need no permission", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)

		emb := ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)
		if res := hostA.Exec(t, []string{"test", "-e", "/home/peer/.peers/config.yaml"}, nil); res.ExitCode == 0 {
			t.Fatalf("the embedded Broker started from a configuration file")
		}

		for name, call := range map[string]func() harness.Result{
			"create_pairing_key": func() harness.Result { return emb.Call(t, "create_pairing_key", nil) },
			"set_config":         func() harness.Result { return ebSetConfig(t, emb, "broker.alias", "managed") },
		} {
			if r := call(); r.IsError {
				t.Fatalf("%s failed: %s", name, r.Text)
			}
		}

		key := pairCreateKey(t, bop)
		connected := pairConnect(t, emb, rstDirectAddress(t, key), key.Key)
		r := emb.Call(t, "disconnect_broker", map[string]any{"broker": connected.Alias})
		r.MustOK(t)
	})

	t.Run("REQ-broker-config-159 reaches the relay through HTTPS_PROXY", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		// The proxy runs on hostB, and hostA cannot reach the relay directly, so
		// a registration proves the MCP server process dialed through the proxy
		// its environment names.
		proxy := c.StartTestConnectProxy(t, "hostB", "p", harness.TestConnectProxySpec{
			Listen: net.JoinHostPort(c.Addr("hostB", "net"), "0"),
		})
		c.Block(t, "hostA", relay.Address())

		env := relayProxyEnv("http://" + proxy.Addr())
		env[ebRelayKeyEnv(ebRelayName)] = keyEmb
		ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  env,
		})
		rsWaitRegistered(t, relay, 1)
		harness.Eventually(t, harness.EventTimeout, "the proxy sees the CONNECT to the relay", func() (bool, string) {
			n := relayProxyConnectCount(t, proxy, relay.Address())
			return n > 0, fmt.Sprintf("%d CONNECTs to the relay", n)
		})
	})

	t.Run("REQ-embedded-broker-010 writes no file", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		freshHome := "/home/peer/eb-home"
		freshWork := "/home/peer/eb-work"
		freshTmp := "/home/peer/eb-tmp"
		for _, dir := range []string{freshHome, freshWork, freshTmp} {
			ebMkdir(t, hostA, dir)
		}
		before := map[string]string{}
		for _, dir := range []string{freshHome, freshWork, freshTmp} {
			before[dir] = ebDirListing(t, hostA, dir)
		}

		emb := ebStartReady(t, hostA, ebSpec{
			Name:            "emb",
			Workdir:         freshWork,
			ConfigDir:       "/home/peer/.claude",
			ExportConfigDir: true,
			Env:             map[string]string{"HOME": freshHome, "TMPDIR": freshTmp},
		})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, emb, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, emb, connected.Alias, "connected")
		const topic = "embedded-no-file"
		ebJoin(t, emb, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, emb, bagent, ebAgentAddress(t, emb, "bagent"), "a message then the session ends")

		socket := emb.Fake().SocketPath()
		configDir := emb.Fake().ConfigDir()
		for _, path := range []string{socket, configDir} {
			for _, dir := range []string{freshHome, freshWork, freshTmp} {
				if strings.HasPrefix(path, dir+"/") || path == dir {
					t.Fatalf("%s lies under the watched directory %s", path, dir)
				}
			}
		}

		emb.StopMCP(t, syscall.SIGTERM)
		for _, dir := range []string{freshHome, freshWork, freshTmp} {
			if got := ebDirListing(t, hostA, dir); got != before[dir] {
				t.Fatalf("%s changed:\nbefore:\n%s\nafter:\n%s", dir, before[dir], got)
			}
		}
	})

	t.Run("REQ-embedded-broker-011 new identity each start", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)

		first := ebStartReady(t, hostA, ebSpec{Name: "first"})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, first, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, first, connected.Alias, "connected")
		firstFP := ebWaitPeers(t, bop, 1)[0]
		first.End(t)

		second := ebStartReady(t, hostA, ebSpec{Name: "second"})
		key = pairCreateKey(t, bop)
		connected = pairConnect(t, second, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, second, connected.Alias, "connected")

		peers := ebWaitPeers(t, bop, 2)
		if peers[0] == peers[1] {
			t.Fatalf("two starts share the fingerprint %s", peers[0])
		}
		seen := map[string]bool{peers[0]: true, peers[1]: true}
		if !seen[firstFP] {
			t.Fatalf("the first fingerprint %s is not among the listed peers %v", ebShort(firstFP), peers)
		}
	})

	t.Run("REQ-embedded-broker-014 default alias", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		hostname, account := ebHostnameAccount(t, host)

		first := ebStartReady(t, host, ebSpec{Name: "first"})
		second := ebStartReady(t, host, ebSpec{Name: "second"})

		pattern := regexp.MustCompile(`^` + regexp.QuoteMeta(hostname+"."+account+"-") + `[0-9a-f]{6}$`)
		aliases := map[string]bool{}
		for _, s := range []*harness.Session{first, second} {
			alias := ebConfigValue(t, s, "broker.alias")
			if !pattern.MatchString(alias) {
				t.Fatalf("the default alias %q does not match %s", alias, pattern)
			}
			fingerprint := ebSelfFingerprint(t, s)
			if alias[len(alias)-6:] != fingerprint[:6] {
				t.Fatalf("alias %q does not end with the fingerprint prefix %s", alias, fingerprint[:6])
			}
			aliases[alias] = true
		}
		if len(aliases) != 2 {
			t.Fatalf("two embedded Brokers share an alias: %v", aliases)
		}
	})

	t.Run("REQ-embedded-broker-004 pairs at direct and relay addresses", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 3, 1)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		relay, fwd := ebRelayWithForwarder(t, c)
		ebTrust(t, c, "hostA", "hostC")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "carl")
		keyCarl, _ := relay.IssueKey(t, "carl")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")
		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyCarl, true)))
		cop := ebOperator(t, hostC)
		cagent := ebAgent(t, hostC, "cagent", "")
		rsWaitRegistered(t, relay, 1)

		emb := ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		ebSetConfig(t, emb, "link.reconnect_min", "100ms").MustOK(t)
		ebSetConfig(t, emb, "link.reconnect_max", "400ms").MustOK(t)

		bkey := pairCreateKey(t, bop)
		direct := rstDirectAddress(t, bkey)
		bConnected := pairConnect(t, emb, direct, bkey.Key)
		ebWaitPeerStatus(t, emb, bConnected.Alias, "connected")
		ebCheckDialer(t, emb, bConnected.Alias)

		ckey := pairCreateKey(t, cop)
		cConnected := pairConnect(t, emb, rstRelayAddress(t, ckey), ckey.Key)
		ebWaitRelayed(t, emb, cConnected.Alias, relay.Address())
		ebCheckDialer(t, emb, cConnected.Alias)

		const topic = "embedded-pairing"
		for _, s := range []*harness.Session{emb, bagent, cagent} {
			ebJoin(t, s, topic)
		}
		ebExchange(t, emb, bagent, ebAgentAddress(t, emb, "bagent"), "to the direct peer")
		ebExchange(t, bagent, emb, ebAgentAddress(t, bagent, "emb"), "from the direct peer")
		ebExchange(t, emb, cagent, ebAgentAddress(t, emb, "cagent"), "to the relayed peer")
		ebExchange(t, cagent, emb, ebAgentAddress(t, cagent, "emb"), "from the relayed peer")

		directConnAddr := ebInnerAddress(direct)
		old := rstOneConn(t, c, "hostA", directConnAddr)
		c.ResetConn(t, "hostA", old)
		ebWaitNewConn(t, c, "hostA", directConnAddr, old.Local)
		ebWaitPeerStatus(t, emb, bConnected.Alias, "connected")

		before := time.Now()
		if n := fwd.Reset(t); n == 0 {
			t.Fatalf("the forwarder carried no connection to reset")
		}
		ebWaitForwardConn(t, fwd, c.Addr("hostA", "net"), before)
		ebWaitPeerStatus(t, emb, cConnected.Alias, "connected")
	})

	t.Run("REQ-embedded-broker-005 accepts through its relay registration", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, false)))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		emb := ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)

		key := pairCreateKey(t, emb)
		address := rstRelayAddress(t, key)
		if !strings.Contains(address, relay.Address()) {
			t.Fatalf("the pairing key shows %q, want the relay address %s", address, relay.Address())
		}
		connected := pairConnect(t, bop, address, key.Key)
		ebWaitRelayed(t, bop, connected.Alias, relay.Address())
		ebWaitRelayed(t, emb, ebSinglePeerAlias(t, emb), relay.Address())

		const topic = "embedded-accept"
		ebJoin(t, emb, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, emb, bagent, ebAgentAddress(t, emb, "bagent"), "embedded to the acceptor")
		ebExchange(t, bagent, emb, ebAgentAddress(t, bagent, "emb"), "the acceptor to the embedded")
	})

	t.Run("REQ-embedded-broker-006 relay entries and keys", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 2)
		host := c.Node("hostA")
		relayR := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relayS := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relayR.AddUser(t, "emb")
		keyR, _ := relayR.IssueKey(t, "emb")
		relayS.AddUser(t, "emb")
		keyS, _ := relayS.IssueKey(t, "emb")
		rsWaitKeys(t, relayR, 1)
		rsWaitKeys(t, relayS, 1)

		end := func(s *harness.Session) {
			t.Helper()
			s.StopMCP(t, syscall.SIGTERM)
		}

		optionR := ebRelayOption(ebRelayName, relayR.Address(), true)
		noP := ebStartReady(t, host, ebSpec{
			Name: "no-p",
			Args: []string{"--relay", optionR},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyR},
		})
		rsWaitRegistered(t, relayR, 1)
		for key, want := range map[string]string{
			"relays.r.address":  relayR.Address(),
			"relays.r.api_key":  "(set)",
			"relays.r.register": "true",
		} {
			if got := ebConfigValue(t, noP, key); got != want {
				t.Fatalf("%s = %q, want %q", key, got, want)
			}
		}
		end(noP)
		ebWaitRegistrations(t, relayR, 0)

		p1 := "/home/peer/eb-p1"
		ebMkdir(t, host, p1)
		first := ebStartReady(t, host, ebSpec{
			Name: "persist-first",
			Args: []string{"--persist-dir", p1, "--relay", optionR},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyR},
		})
		rsWaitRegistered(t, relayR, 1)
		// The entries the --relay options gave are stored in the persistence
		// directory's relays.yaml, and config.yaml carries no relays section.
		if got := host.ReadFile(t, p1+"/relays.yaml"); !strings.Contains(string(got), "address: "+relayR.Address()) {
			t.Fatalf("the persistence directory's relays.yaml does not hold the entry:\n%s", got)
		}
		if got := host.Exec(t, []string{"sh", "-c", "cat " + p1 + "/config.yaml 2>/dev/null"}, nil); strings.Contains(got.Stdout, "relays:") {
			t.Fatalf("the persistence directory's config.yaml holds a relays section:\n%s", got.Stdout)
		}
		end(first)
		ebWaitRegistrations(t, relayR, 0)

		second := ebStartReady(t, host, ebSpec{
			Name: "persist-second",
			Args: []string{"--persist-dir", p1},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyR},
		})
		rsWaitRegistered(t, relayR, 1)
		for key, want := range map[string]string{
			"relays.r.address": relayR.Address(),
			"relays.r.api_key": "(set)",
		} {
			if got := ebConfigValue(t, second, key); got != want {
				t.Fatalf("%s = %q from the persistence directory, want %q", key, got, want)
			}
		}
		end(second)
		ebWaitRegistrations(t, relayR, 0)

		p2 := "/home/peer/eb-p2"
		ebMkdir(t, host, p2)
		third := ebStartReady(t, host, ebSpec{
			Name: "replace-first",
			Args: []string{"--persist-dir", p2, "--relay", optionR},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyR},
		})
		rsWaitRegistered(t, relayR, 1)
		end(third)
		ebWaitRegistrations(t, relayR, 0)

		fourth := ebStartReady(t, host, ebSpec{
			Name: "replace-second",
			Args: []string{"--persist-dir", p2, "--relay", ebRelayOption("s", relayS.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv("s"): keyS},
		})
		rsWaitRegistered(t, relayS, 1)
		entries := ebConfigEntries(t, fourth)
		if got := entries["relays.s.address"]; got != relayS.Address() {
			t.Fatalf("relays.s.address = %q, want %q", got, relayS.Address())
		}
		for key := range entries {
			if strings.HasPrefix(key, "relays.r.") {
				t.Fatalf("the replaced entry r is still listed as %s", key)
			}
		}
		// The new --relay options replaced the stored entries in relays.yaml.
		if got := host.ReadFile(t, p2+"/relays.yaml"); !strings.Contains(string(got), "  s:") || strings.Contains(string(got), "  r:") {
			t.Fatalf("the persistence directory's relays.yaml does not hold only the replacement entry:\n%s", got)
		}

		res := host.Exec(t, []string{ebMCPBinary, "mcp", "--agent-type", "claude-code", "--embedded-broker",
			"--relay", "r=127.0.0.1:1,api_key=prk_thehiddenvalue"}, nil)
		if res.ExitCode != 2 {
			t.Fatalf("peers mcp with a key in --relay exited %d, want 2: %s", res.ExitCode, res.Stderr)
		}
		if !strings.Contains(res.Stderr, "--relay") {
			t.Fatalf("the usage error does not name --relay: %s", res.Stderr)
		}
		if strings.Contains(res.Stderr, "prk_thehiddenvalue") {
			t.Fatalf("the usage error repeats the key value: %s", res.Stderr)
		}
	})

	t.Run("REQ-embedded-broker-012 ends with the MCP server", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, false)))
		bop := ebOperator(t, hostB)

		emb := ebStartReady(t, hostA, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)

		key := pairCreateKey(t, emb)
		connected := pairConnect(t, bop, rstRelayAddress(t, key), key.Key)
		ebWaitRelayed(t, bop, connected.Alias, relay.Address())

		emb.StopMCP(t, syscall.SIGTERM)

		ebWaitRegistrations(t, relay, 0)
		ebWaitPeerNotStatus(t, bop, connected.Alias, "connected")
	})

	t.Run("REQ-embedded-broker-015 persistence directory", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, false)))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		persistDir := ebPersistDir(t, hostA, "eb-persist")
		first := ebStartReady(t, hostA, ebSpec{
			Name: "persist",
			Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)
		// The stored entries live in the persistence directory's relays.yaml; the
		// next session without --relay reads them from there.
		if got := hostA.ReadFile(t, persistDir+"/relays.yaml"); !strings.Contains(string(got), "address: "+relay.Address()) {
			t.Fatalf("the persistence directory's relays.yaml does not hold the entry:\n%s", got)
		}

		key := pairCreateKey(t, first)
		connected := pairConnect(t, bop, rstRelayAddress(t, key), key.Key)
		ebWaitRelayed(t, bop, connected.Alias, relay.Address())
		bAlias := ebSinglePeerAlias(t, first)
		fingerprint := ebWaitPeers(t, bop, 1)[0]
		ebSetConfig(t, first, "broker.alias", "persisted").MustOK(t)

		const topic = "embedded-persistence"
		ebJoin(t, first, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, first, bagent, ebAgentAddress(t, first, "bagent"), "before the restart")
		first.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 0)

		second := ebStartReady(t, hostA, ebSpec{
			Name: "persist-again",
			Args: []string{"--persist-dir", persistDir},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)
		if got := ebConfigValue(t, second, "broker.alias"); got != "persisted" {
			t.Fatalf("broker.alias = %q after the restart, want persisted", got)
		}
		if got := ebConfigValue(t, second, "relays.r.address"); got != relay.Address() {
			t.Fatalf("relays.r.address = %q after the restart, want %q", got, relay.Address())
		}
		if got := ebConfigValue(t, second, "relays.r.api_key"); got != "(set)" {
			t.Fatalf("relays.r.api_key = %q after the restart, want (set)", got)
		}
		// The restarted embedded Broker dials B at startup as well as B
		// redialing through R, so the link may come up on either path.
		ebWaitPeerStatus(t, second, bAlias, "connected")
		if got := ebWaitPeers(t, bop, 1)[0]; got != fingerprint {
			t.Fatalf("the peer fingerprint changed from %s to %s", ebShort(fingerprint), ebShort(got))
		}
		if res := hostA.Exec(t, []string{"test", "-d", filepath.Join(persistDir, "state")}, nil); res.ExitCode != 0 {
			t.Fatalf("the persistence directory has no state directory: %s", res.Stderr)
		}
		ebCheckPrivate(t, hostA, persistDir)
	})

	t.Run("REQ-embedded-broker-017 ephemeral mark", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 4, 1)
		hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostC")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, false)))
		cop := ebOperator(t, hostC)
		ebStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers))
		dop := ebOperator(t, hostD)

		initiator := ebStartReady(t, hostA, ebSpec{Name: "initiator"})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, initiator, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, initiator, connected.Alias, "connected")
		ebWaitPeerEphemeral(t, bop, ebSinglePeerAlias(t, bop), true)

		acceptor := ebStartReady(t, hostA, ebSpec{
			Name: "acceptor",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)
		key = pairCreateKey(t, acceptor)
		connected = pairConnect(t, cop, rstRelayAddress(t, key), key.Key)
		ebWaitRelayed(t, cop, connected.Alias, relay.Address())
		ebWaitPeerEphemeral(t, cop, connected.Alias, true)

		persistDir := ebPersistDir(t, hostA, "eb-ephemeral")
		persistent := ebStartReady(t, hostA, ebSpec{Name: "persistent", Args: []string{"--persist-dir", persistDir}})
		key = pairCreateKey(t, dop)
		connected = pairConnect(t, persistent, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, persistent, connected.Alias, "connected")
		persistentAlias := ebSinglePeerAlias(t, dop)
		ebWaitPeerEphemeral(t, dop, persistentAlias, false)

		hostD.StopBroker(t, syscall.SIGTERM)
		ebStartBroker(t, hostD, "")
		dop2 := ebOperator(t, hostD)
		ebWaitPeerEphemeral(t, dop2, persistentAlias, false)
	})

	t.Run("REQ-embedded-broker-018 no registration no pairing key", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		base := []string{
			"get a pairing key from the other host's user",
			"Do not ask another agent for a pairing key",
		}
		const relayPhrase = "start the session with a relay set to register (--relay)"
		check := func(name string, s *harness.Session) {
			t.Helper()
			r := s.Call(t, "create_pairing_key", nil)
			if !r.IsError {
				t.Fatalf("%s generated a pairing key: %s", name, r.Text)
			}
			r.MustCode(t, "invalid_argument")
			if !strings.Contains(r.Text, "holds no relay registration") {
				t.Fatalf("%s: the error %q does not state that no relay registration is held", name, r.Text)
			}
			relayAt := strings.Index(r.Text, relayPhrase)
			if relayAt < 0 {
				t.Fatalf("%s: the error %q does not state %q", name, r.Text, relayPhrase)
			}
			for _, phrase := range base {
				at := strings.Index(r.Text, phrase)
				if at < 0 {
					t.Fatalf("%s: the error %q does not state %q", name, r.Text, phrase)
				}
				if relayAt < at {
					t.Fatalf("%s: the error %q states the --relay sentence before %q", name, r.Text, phrase)
				}
			}
		}

		noRelay := ebStartReady(t, host, ebSpec{Name: "no-relay"})
		check("no relay", noRelay)

		unreachable := ebStartReady(t, host, ebSpec{
			Name: "unreachable",
			Args: []string{"--relay", ebRelayOption(ebRelayName, "127.0.0.1:1", true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): relayKeyOf("unreachable")},
		})
		check("an unreachable relay", unreachable)
	})

	t.Run("REQ-embedded-broker-019 relay entries read only", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		emb := ebStartReady(t, host, ebSpec{
			Name: "emb",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 1)
		before, state := ebListBrokers(t, emb)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}

		for _, call := range []struct{ key, value string }{
			{"relays.r.address", "127.0.0.1:1"},
			{"relays.r.trust_self_signed", "true"},
			{"relays.r.register", "false"},
			{"relays.r.api_key", relayKeyOf("other")},
			{"relays.s.address", "127.0.0.1:1"},
			{"relays.r.address", ""},
		} {
			r := ebSetConfig(t, emb, call.key, call.value)
			if !r.IsError {
				t.Fatalf("set_config %s succeeded: %s", call.key, r.Text)
			}
			r.MustCode(t, "invalid_argument")
			if !strings.Contains(r.Text, "--relay") {
				t.Fatalf("set_config %s refused with %q, which does not name --relay", call.key, r.Text)
			}
		}

		after, state := ebListBrokers(t, emb)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}
		if len(after.Relays) != 1 || after.Relays[0].Name != before.Relays[0].Name ||
			after.Relays[0].Address != before.Relays[0].Address || after.Relays[0].State != before.Relays[0].State {
			t.Fatalf("the relays changed from %+v to %+v", before.Relays, after.Relays)
		}
	})

	t.Run("REQ-embedded-broker-021 relay address forms", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")

		// R has the canonical address 127.0.0.1:443 and listens there. The entry
		// leaves the port out, so the embedded Broker must reach R at 443 and its
		// pairing key must carry the port.
		relay := c.StartRelayNode(t, "hostA", harness.RelayNodeSpec{
			Address: "127.0.0.1:443",
			Listen:  "127.0.0.1:443",
		})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		key, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		registered := ebStartReady(t, host, ebSpec{
			Name: "registered",
			Args: []string{"--relay", ebRelayOption(ebRelayName, "127.0.0.1", true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): key},
		})
		rsWaitRegistered(t, relay, 1)
		if got := ebConfigValue(t, registered, "relays.r.address"); got != "127.0.0.1:443" {
			t.Fatalf("relays.r.address = %q, want 127.0.0.1:443", got)
		}
		pairing := pairCreateKey(t, registered)
		shown := rstRelayAddress(t, pairing)
		if want := "relay://" + relay.Address() + "/"; !strings.Contains(shown, want) {
			t.Fatalf("the pairing key shows %q, want it to carry %q", shown, want)
		}

		bracketed := ebStartReady(t, host, ebSpec{
			Name: "bracketed",
			Args: []string{"--relay", "r=[::1]"},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): relayKeyOf("bracketed")},
		})
		if got := ebConfigValue(t, bracketed, "relays.r.address"); got != "[::1]:443" {
			t.Fatalf("relays.r.address = %q, want [::1]:443", got)
		}

		bare := ebStart(t, host, ebSpec{
			Name: "bare",
			Args: []string{"--relay", "r=::1"},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): relayKeyOf("bare")},
		})
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the bare IPv6 entry fails the startup", func(deadline time.Time) (bool, string) {
			r, err := bare.PollCall(t, deadline, "list_agents", nil)
			if err != nil {
				return false, err.Error()
			}
			if r.IsError && strings.Contains(r.Text, "brackets") && strings.Contains(r.Text, "--relay r") {
				return true, ""
			}
			return false, r.Text
		})
	})

	t.Run("REQ-embedded-broker-013 user Broker and two embedded Brokers at once", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 4, 1)
		hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")

		ebStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
		ua := ebAgent(t, hostA, "ua-agent", "")
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")
		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers))
		cop := ebOperator(t, hostC)
		cagent := ebAgent(t, hostC, "cagent", "")
		ebStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers))
		dop := ebOperator(t, hostD)
		dagent := ebAgent(t, hostD, "dagent", "")

		emb1 := ebStartReady(t, hostA, ebSpec{Name: "emb-one"})
		emb2 := ebStartReady(t, hostA, ebSpec{Name: "emb-two"})

		key := pairCreateKey(t, bop)
		connected := pairConnect(t, emb1, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, emb1, connected.Alias, "connected")
		key = pairCreateKey(t, cop)
		connected = pairConnect(t, emb2, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, emb2, connected.Alias, "connected")
		key = pairCreateKey(t, dop)
		userPeer := pairConnect(t, ua, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, ua, userPeer.Alias, "connected")

		const topic = "embedded-beside-user"
		for _, s := range []*harness.Session{emb1, emb2, ua, bagent, cagent, dagent} {
			ebJoin(t, s, topic)
		}
		ebExchange(t, emb1, bagent, ebAgentAddress(t, emb1, "bagent"), "the first embedded session")
		ebExchange(t, emb2, cagent, ebAgentAddress(t, emb2, "cagent"), "the second embedded session")
		ebExchange(t, ua, dagent, ebAgentAddress(t, ua, "dagent"), "the user Broker")

		emb1.End(t)

		harness.ConsistentlyPoll(t, ebObserveWindow, harness.HandlerRPCPollBound, "the other session's and the user Broker's links stay connected", nil, func(deadline time.Time) harness.Observation {
			out, state := ebListBrokersPoll(t, deadline, emb2)
			if state != "" {
				return harness.Unobservable(state)
			}
			if broker, ok := ebPeer(out, connected.Alias); !ok {
				return harness.Observed(false, "the second embedded session no longer lists its peer")
			} else if broker.Status != "connected" {
				return harness.Observed(false, "the second embedded session's peer is "+broker.Status)
			}
			out, state = ebListBrokersPoll(t, deadline, ua)
			if state != "" {
				return harness.Unobservable(state)
			}
			if broker, ok := ebPeer(out, userPeer.Alias); !ok {
				return harness.Observed(false, "the user Broker's session no longer lists its peer")
			} else if broker.Status != "connected" {
				return harness.Observed(false, "the user Broker's session's peer is "+broker.Status)
			}
			return harness.Observed(true, "")
		})
	})

	t.Run("REQ-embedded-broker-016 persistence directory in use", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)

		persistDir := ebPersistDir(t, hostA, "eb-lock")
		first := ebStartReady(t, hostA, ebSpec{Name: "first", Args: []string{"--persist-dir", persistDir}})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, first, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, first, connected.Alias, "connected")

		pid := ebEmbeddedPID(t, c, "hostA", persistDir)
		second := ebStart(t, hostA, ebSpec{Name: "second", Args: []string{"--persist-dir", persistDir}})

		want := []string{persistDir, strconv.Itoa(pid)}
		harness.EventuallyPoll(t, harness.EventTimeout, "the second session reports the directory in use", func(deadline time.Time) (bool, string) {
			r, err := second.PollCall(t, deadline, "list_brokers", nil)
			if err != nil {
				return false, err.Error()
			}
			if !r.IsError {
				return false, "list_brokers succeeded"
			}
			for _, part := range want {
				if !strings.Contains(r.Text, part) {
					return false, r.Text
				}
			}
			return true, ""
		})
		for _, tool := range []string{"get_config", "list_agents", "create_pairing_key"} {
			r := second.Call(t, tool, nil)
			if !r.IsError {
				t.Fatalf("%s succeeded on the second session: %s", tool, r.Text)
			}
			for _, part := range want {
				if !strings.Contains(r.Text, part) {
					t.Fatalf("%s error %q does not name %q", tool, r.Text, part)
				}
			}
		}
		ebWaitPeerStatus(t, first, connected.Alias, "connected")
	})

	t.Run("REQ-embedded-broker-020 update check", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		old := harness.BuildBinaryVersion(t, "0.0.1", "linux", runtime.GOARCH, "peers_testenv")
		data, err := os.ReadFile(old)
		if err != nil {
			t.Fatalf("reading the old binary: %v", err)
		}
		const oldBinary = "/home/peer/peers-old"
		ebWriteFile(t, c, "hostA", oldBinary, data)

		const fakeUpdate = "/home/peer/fakeupdate"
		ebWriteFile(t, c, "hostA", fakeUpdate, ebBuildFakeUpdate(t))
		reqlog := "/home/peer/fake-github-requests"
		ebStartFakeUpdate(t, hostA, "18777", fakeUpdate, reqlog)
		env := map[string]string{
			"PEERS_TEST_UPDATE_API":           "http://127.0.0.1:18777",
			"PEERS_TEST_UPDATE_INITIAL_DELAY": "20ms",
		}

		base := ebRequestCount(t, hostA, reqlog)
		session := ebStart(t, hostA, ebSpec{Name: "update", Binary: oldBinary, Env: env})
		ebWaitUpdateRequest(t, hostA, reqlog, base)
		ebWaitHint(t, session, "9.9.9")
		ebSetConfig(t, session, "update.check_interval", "1h").MustOK(t)
		if got := ebConfigValue(t, session, "update.check_interval"); got != "1h" {
			t.Fatalf("update.check_interval = %q after the change, want 1h", got)
		}
		ebSetConfig(t, session, "update.check", "false").MustOK(t)
		session.StopMCP(t, syscall.SIGTERM)

		persistDir := ebPersistDir(t, hostA, "eb-update")
		base = ebRequestCount(t, hostA, reqlog)
		persisted := ebStart(t, hostA, ebSpec{Name: "update-persist", Binary: oldBinary, Args: []string{"--persist-dir", persistDir}, Env: env})
		ebWaitUpdateRequest(t, hostA, reqlog, base)
		ebWaitHint(t, persisted, "9.9.9")
		ebSetConfig(t, persisted, "update.check", "false").MustOK(t)
		persisted.StopMCP(t, syscall.SIGTERM)
		base = ebRequestCount(t, hostA, reqlog)

		later := ebStartReady(t, hostA, ebSpec{Name: "update-later", Binary: oldBinary, Args: []string{"--persist-dir", persistDir}, Env: env})
		harness.Consistently(t, time.Second, "the persisted session sends no update request", func() (bool, string) {
			after := ebRequestCount(t, hostA, reqlog)
			return after == base, fmt.Sprintf("%d requests, was %d", after, base)
		})
		later.StopMCP(t, syscall.SIGTERM)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")
		failing := ebStartReady(t, hostA, ebSpec{
			Name:   "update-failing",
			Binary: oldBinary,
			Env: map[string]string{
				"PEERS_TEST_UPDATE_API":           "http://127.0.0.1:1",
				"PEERS_TEST_UPDATE_INITIAL_DELAY": "20ms",
			},
		})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, failing, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, failing, connected.Alias, "connected")
		const topic = "embedded-update-failure"
		ebJoin(t, failing, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, failing, bagent, ebAgentAddress(t, failing, "bagent"), "sending while the check fails")
	})

	t.Run("REQ-embedded-broker-022 offline state", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		emb := ebStartReady(t, hostA, ebSpec{Name: "emb"})
		key := pairCreateKey(t, bop)
		connected := pairConnect(t, emb, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, emb, connected.Alias, "connected")
		const topic = "embedded-offline"
		ebJoin(t, emb, topic)
		ebJoin(t, bagent, topic)
		toEmb := ebAgentAddress(t, bagent, "emb")
		ebExchange(t, bagent, emb, toEmb, "online before the change")

		ebSetConfig(t, emb, "broker.offline", "true").MustOK(t)
		r := bagent.Call(t, "send_message", map[string]any{"to": toEmb, "message": "offline"})
		if !r.IsError {
			t.Fatalf("a send to an offline embedded Broker succeeded: %s", r.Text)
		}
		r.MustCode(t, "broker_offline")

		ebSetConfig(t, emb, "broker.offline", "false").MustOK(t)
		ebExchange(t, bagent, emb, toEmb, "online again")
		emb.StopMCP(t, syscall.SIGTERM)

		plain := ebStartReady(t, hostA, ebSpec{Name: "online-again"})
		out, state := ebListBrokers(t, plain)
		if state != "" {
			t.Fatalf("list_brokers: %s", state)
		}
		if out.Local == nil || out.Local.Offline {
			t.Fatalf("a later session without a persistence directory is offline: %+v", out.Local)
		}

		persistDir := ebPersistDir(t, hostA, "eb-offline")
		first := ebStartReady(t, hostA, ebSpec{Name: "offline-first", Args: []string{"--persist-dir", persistDir}})
		key = pairCreateKey(t, bop)
		connected = pairConnect(t, first, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, first, connected.Alias, "connected")
		ebSetConfig(t, first, "broker.offline", "true").MustOK(t)
		first.StopMCP(t, syscall.SIGTERM)

		second := ebStartReady(t, hostA, ebSpec{Name: "offline-second", Args: []string{"--persist-dir", persistDir}})
		if got := ebConfigValue(t, second, "broker.offline"); got != "true" {
			t.Fatalf("broker.offline = %q after the restart, want true", got)
		}
		ebJoin(t, second, topic)
		ebWaitPeerStatus(t, second, connected.Alias, "connected")
		r = bagent.Call(t, "send_message", map[string]any{"to": ebAgentAddress(t, bagent, "offline-second"), "message": "still offline"})
		if !r.IsError {
			t.Fatalf("a send to the offline persisted Broker succeeded: %s", r.Text)
		}
		r.MustCode(t, "broker_offline")
	})

	t.Run("REQ-embedded-broker-023 audit on standard error", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")

		emb := ebStartReady(t, host, ebSpec{Name: "audited"})
		oldAlias := ebConfigValue(t, emb, "broker.alias")
		ebSetConfig(t, emb, "log.level", "error").MustOK(t)
		ebSetConfig(t, emb, "broker.alias", "audited").MustOK(t)

		log := ebMCPLog(t, host, emb)
		var record string
		for _, line := range strings.Split(log, "\n") {
			if strings.Contains(line, `"audit_event":"config_set"`) && strings.Contains(line, `"key":"broker.alias"`) {
				record = line
			}
		}
		if record == "" {
			t.Fatalf("the MCP server log holds no config_set audit record for broker.alias:\n%s", log)
		}
		if !strings.Contains(record, oldAlias) || !strings.Contains(record, "audited") {
			t.Fatalf("the audit record does not carry the old and new alias: %s", record)
		}
	})

	t.Run("REQ-embedded-broker-033 options equal stored entries keep relays.yaml", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 2)
		host := c.Node("hostA")
		relayR := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relayS := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relayR.AddUser(t, "emb")
		keyR, _ := relayR.IssueKey(t, "emb")
		relayS.AddUser(t, "emb")
		keyS, _ := relayS.IssueKey(t, "emb")
		rsWaitKeys(t, relayR, 1)
		rsWaitKeys(t, relayS, 1)

		p := ebPersistDir(t, host, "eb-keep")
		args := []string{"--persist-dir", p, "--relay", ebRelayOption("r", relayR.Address(), true), "--relay", ebRelayOption("s", relayS.Address(), true)}
		env := map[string]string{ebRelayKeyEnv("r"): keyR, ebRelayKeyEnv("s"): keyS}
		first := ebStartReady(t, host, ebSpec{Name: "keep-first", Args: args, Env: env})
		rsWaitRegistered(t, relayR, 1)
		rsWaitRegistered(t, relayS, 1)
		first.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relayR, 0)
		ebWaitRegistrations(t, relayS, 0)

		path := p + "/relays.yaml"
		contentBefore := string(host.ReadFile(t, path))
		for _, want := range []string{"api_key_env: " + ebRelayKeyEnv("r"), "api_key_env: " + ebRelayKeyEnv("s")} {
			if !strings.Contains(contentBefore, want) {
				t.Fatalf("P/relays.yaml does not hold %q:\n%s", want, contentBefore)
			}
		}
		ebRequireNoRelayKey(t, "P/relays.yaml", contentBefore, keyR, keyS)
		stat := func() string {
			res := host.Exec(t, []string{"stat", "-c", "%i %y", path}, nil)
			if res.ExitCode != 0 {
				t.Fatalf("stat %s: exit %d: %s", path, res.ExitCode, res.Stderr)
			}
			return strings.TrimSpace(res.Stdout)
		}
		statBefore := stat()

		second := ebStartReady(t, host, ebSpec{Name: "keep-second", Args: args, Env: env})
		rsWaitRegistered(t, relayR, 1)
		rsWaitRegistered(t, relayS, 1)
		second.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relayR, 0)
		ebWaitRegistrations(t, relayS, 0)
		if got := string(host.ReadFile(t, path)); got != contentBefore {
			t.Fatalf("an equal second load changed P/relays.yaml:\nbefore:\n%s\nafter:\n%s", contentBefore, got)
		}
		if got := stat(); got != statBefore {
			t.Fatalf("an equal second load changed P/relays.yaml's inode or modification time: before %q, after %q", statBefore, got)
		}

		rOnly := ebStartReady(t, host, ebSpec{
			Name: "keep-r-only",
			Args: []string{"--persist-dir", p, "--relay", ebRelayOption("r", relayR.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyR},
		})
		rsWaitRegistered(t, relayR, 1)
		rOnly.StopMCP(t, syscall.SIGTERM)
		got := string(host.ReadFile(t, path))
		if !strings.Contains(got, "  r:") || strings.Contains(got, "  s:") {
			t.Fatalf("a session with only R did not leave P/relays.yaml listing R only:\n%s", got)
		}
		ebRequireNoRelayKey(t, "P/relays.yaml after the R-only session", got, keyR)
	})

	t.Run("REQ-embedded-broker-041 relay keys only from the entry's variable", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		key, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		emb := ebStartReady(t, host, ebSpec{
			Name: "env-only",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): key},
		})
		rsWaitRegistered(t, relay, 1)
		entries := ebConfigEntries(t, emb)
		if got := entries["relays.r.api_key"]; got != "(set)" {
			t.Fatalf("relays.r.api_key = %q, want (set)", got)
		}
		if got := entries["relays.r.api_key_env"]; got != ebRelayKeyEnv(ebRelayName) {
			t.Fatalf("relays.r.api_key_env = %q, want %q", got, ebRelayKeyEnv(ebRelayName))
		}
		for k, v := range entries {
			if strings.Contains(v, key) {
				t.Fatalf("get_config %s returned the relay API key's value", k)
			}
		}
		emb.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 0)

		// A --relay option carrying a key is a usage error whose standard error
		// does not carry the key.
		const hidden = "prk_thehiddenvalue041"
		res := host.Exec(t, []string{ebMCPBinary, "mcp", "--agent-type", "claude-code", "--embedded-broker",
			"--relay", ebRelayOption(ebRelayName, relay.Address(), true) + ",api_key=" + hidden}, nil)
		if res.ExitCode != 2 {
			t.Fatalf("peers mcp with a key in --relay exited %d, want 2: %s", res.ExitCode, res.Stderr)
		}
		if !strings.Contains(res.Stderr, "--relay") {
			t.Errorf("the usage error does not name --relay: %s", res.Stderr)
		}
		if strings.Contains(res.Stdout+res.Stderr, hidden) {
			t.Error("the usage error repeats the key value")
		}

		// A stored entry reads the variable its api_key_env names.
		p := ebPersistDir(t, host, "eb-ci-key")
		body := "relays:\n  r:\n    address: " + relay.Address() + "\n    api_key_env: CI_RELAY_KEY\n"
		host.WriteFile(t, p+"/relays.yaml", []byte(body), 0o600)
		stored := ebStartReady(t, host, ebSpec{
			Name: "stored-ci-key",
			Args: []string{"--persist-dir", p},
			Env:  map[string]string{"CI_RELAY_KEY": key},
		})
		rsWaitRegistered(t, relay, 1)
		entries = ebConfigEntries(t, stored)
		if got := entries["relays.r.api_key"]; got != "(set)" {
			t.Fatalf("stored entry relays.r.api_key = %q, want (set)", got)
		}
		if got := entries["relays.r.api_key_env"]; got != "CI_RELAY_KEY" {
			t.Fatalf("stored entry relays.r.api_key_env = %q, want CI_RELAY_KEY", got)
		}
		for k, v := range entries {
			if strings.Contains(v, key) {
				t.Fatalf("stored entry get_config %s returned the relay API key's value", k)
			}
		}
		ebRequireNoRelayKey(t, "P/relays.yaml", string(host.ReadFile(t, p+"/relays.yaml")), key)
		ebRequireNoRelayKey(t, "the MCP server log", ebMCPLog(t, host, stored), key)
		stored.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 0)
	})

	t.Run("REQ-broker-config-170 stored entry naming CI_RELAY_KEY registers", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA")
		relay.AddUser(t, "emb")
		key, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 1)

		p := ebPersistDir(t, host, "eb-ci-relay-key")
		body := "relays:\n  r:\n    address: " + relay.Address() + "\n    api_key_env: CI_RELAY_KEY\n"
		host.WriteFile(t, p+"/relays.yaml", []byte(body), 0o600)
		emb := ebStartReady(t, host, ebSpec{
			Name: "stored-ci-relay-key",
			Args: []string{"--persist-dir", p},
			Env:  map[string]string{"CI_RELAY_KEY": key},
		})
		rsWaitRegistered(t, relay, 1)
		if got := ebConfigValue(t, emb, "relays.r.api_key_env"); got != "CI_RELAY_KEY" {
			t.Fatalf("relays.r.api_key_env = %q, want CI_RELAY_KEY", got)
		}
		if got := ebConfigValue(t, emb, "relays.r.api_key"); got != "(set)" {
			t.Fatalf("relays.r.api_key = %q, want (set)", got)
		}
		ebRequireNoRelayKey(t, "P/relays.yaml", string(host.ReadFile(t, p+"/relays.yaml")), key)
		emb.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 0)
	})

	t.Run("REQ-broker-config-171 stored entry variable error reaches tool calls", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		host := c.Node("hostA")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})

		p := ebPersistDir(t, host, "eb-missing-var")
		body := "relays:\n  r:\n    address: " + relay.Address() + "\n    api_key_env: PEERS_RELAY_API_KEY_R\n"
		host.WriteFile(t, p+"/relays.yaml", []byte(body), 0o600)
		sess := ebStart(t, host, ebSpec{Name: "missing-variable", Args: []string{"--persist-dir", p}})
		t.Cleanup(func() { sess.StopMCP(t, syscall.SIGTERM) })
		for _, tc := range []struct {
			tool string
			args map[string]any
		}{
			{"get_config", map[string]any{"key": "relays.r.address"}},
			{"list_agents", nil},
			{"create_pairing_key", map[string]any{}},
		} {
			harness.EventuallyPoll(t, harness.EventTimeout, tc.tool+" reports the missing variable", func(deadline time.Time) (bool, string) {
				var r harness.Result
				var err error
				switch tc.tool {
				case "get_config":
					r, err = sess.PollCall(t, deadline, "get_config", tc.args)
				case "list_agents":
					r, err = sess.PollCall(t, deadline, "list_agents", tc.args)
				case "create_pairing_key":
					r, err = sess.PollCall(t, deadline, "create_pairing_key", tc.args)
				default:
					return false, "unexpected tool " + tc.tool
				}
				if err != nil {
					return false, err.Error()
				}
				if !r.IsError {
					return false, tc.tool + " succeeded"
				}
				for _, want := range []string{"relays.r", "PEERS_RELAY_API_KEY_R"} {
					if !strings.Contains(r.Text, want) {
						return false, r.Text
					}
				}
				return true, ""
			})
		}

		for _, tc := range []struct {
			name   string
			dir    string
			fields string
		}{
			{"both forms", "eb-both", "    api_key: " + relayKeyOf("both") + "\n    api_key_env: PEERS_KEY_HOME\n"},
			{"malformed variable name", "eb-badname", "    api_key_env: PEERS-KEY\n"},
			{"too long variable name", "eb-longname", "    api_key_env: \"" + strings.Repeat("A", 129) + "\"\n"},
		} {
			p := ebPersistDir(t, host, tc.dir)
			body := "relays:\n  r:\n    address: " + relay.Address() + "\n" + tc.fields
			host.WriteFile(t, p+"/relays.yaml", []byte(body), 0o600)
			s := ebStart(t, host, ebSpec{Name: tc.dir, Args: []string{"--persist-dir", p}})
			harness.EventuallyPoll(t, harness.EventTimeout, tc.name+" fails the startup naming the entry", func(deadline time.Time) (bool, string) {
				r, err := s.PollCall(t, deadline, "list_agents", nil)
				if err != nil {
					return false, err.Error()
				}
				if !r.IsError {
					return false, "list_agents succeeded"
				}
				if !strings.Contains(r.Text, "relays.r") {
					return false, r.Text
				}
				return true, ""
			})
			s.StopMCP(t, syscall.SIGTERM)
		}
	})
}

// ebRelayWithForwarder starts relay1 with its canonical address at a forwarder
// in front of the gateway and returns the relay and the forwarder.
func ebRelayWithForwarder(t *testing.T, c *harness.Cluster) (*harness.RelayNode, *harness.Forward) {
	t.Helper()
	addr := net.JoinHostPort(c.Addr("relay1", "net"), "17445")
	gateway := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: addr})
	fwd := c.StartForward(t, "relay1", "relay-fwd", harness.ForwardSpec{Listen: addr, Upstream: gateway})
	return relay, fwd
}

// ebFakeUpdateSource is a tiny HTTP server that answers every request with the
// latest release v9.9.9 and appends each request line to the file it is given.
const ebFakeUpdateSource = `package main

import (
	"fmt"
	"net/http"
	"os"
)

func main() {
	log, err := os.OpenFile(os.Args[2], os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		panic(err)
	}
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(log, "%s %s\n", r.Method, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, "{\"tag_name\":\"v9.9.9\",\"html_url\":\"https://example.test/releases/v9.9.9\"}")
	})
	if err := http.ListenAndServe("127.0.0.1:"+os.Args[1], nil); err != nil {
		panic(err)
	}
}
`

// ebBuildFakeUpdate builds the fake update server for the containers and
// returns its bytes.
func ebBuildFakeUpdate(t *testing.T) []byte {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "main.go")
	if err := os.WriteFile(src, []byte(ebFakeUpdateSource), 0o600); err != nil {
		t.Fatalf("writing the fake update server source: %v", err)
	}
	out := filepath.Join(dir, "fakeupdate")
	cmd := exec.Command("go", "build", "-o", out, src)
	cmd.Env = append(os.Environ(), "GO111MODULE=off", "GOOS=linux", "GOARCH="+runtime.GOARCH)
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building the fake update server: %v\n%s", err, data)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("reading the fake update server: %v", err)
	}
	return data
}

// ebStartFakeUpdate starts the fake update server on port, recording each
// request in log.
func ebStartFakeUpdate(t *testing.T, host *harness.Node, port, binary, log string) {
	t.Helper()
	script := fmt.Sprintf("nohup %s %s %s >/dev/null 2>&1 &", binary, port, log)
	res := host.Exec(t, []string{"sh", "-c", script}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("starting the fake update server: exit %d: %s", res.ExitCode, res.Stderr)
	}
	harness.Eventually(t, harness.EventTimeout, "the fake update server listens", func() (bool, string) {
		probe := host.Exec(t, []string{"nc", "-z", "127.0.0.1", port}, nil)
		return probe.ExitCode == 0, fmt.Sprintf("nc -z exited %d", probe.ExitCode)
	})
	res = host.Exec(t, []string{"sh", "-c", ": > " + log}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("resetting the request log: exit %d: %s", res.ExitCode, res.Stderr)
	}
}

// ebRequestCount returns the number of HTTP requests the fake update server
// recorded in log.
func ebRequestCount(t *testing.T, host *harness.Node, log string) int {
	t.Helper()
	res := host.Exec(t, []string{"sh", "-c", "grep -c '^GET ' " + log + " 2>/dev/null || true"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("reading %s: exit %d: %s", log, res.ExitCode, res.Stderr)
	}
	n, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		t.Fatalf("reading the request count from %q: %v", res.Stdout, err)
	}
	return n
}

// ebWaitUpdateRequest waits until the embedded Broker has made an update
// request beyond base; the waits that read the hint observe the learned
// version.
func ebWaitUpdateRequest(t *testing.T, host *harness.Node, log string, base int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the embedded Broker requests the fake update server", func() (bool, string) {
		n := ebRequestCount(t, host, log)
		return n > base, fmt.Sprintf("%d requests", n)
	})
}

// ebWaitHint waits until a tool result carries the update hint for version.
func ebWaitHint(t *testing.T, s *harness.Session, version string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the update hint names "+version, func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "list_agents", nil)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		if strings.Contains(r.Text, version+" is available") && strings.Contains(r.Text, "peers update") {
			if strings.Contains(r.Text, "sudo peers update") {
				return false, "the hint names sudo: " + r.Text
			}
			return true, ""
		}
		return false, "no update hint yet"
	})
}

// ebRequireNoRelayKey fails when text carries one of the keys.
func ebRequireNoRelayKey(t *testing.T, what, text string, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if strings.Contains(text, key) {
			t.Fatalf("%s contains a relay API key", what)
		}
	}
}

// ebPersistDir creates an embedded Broker persistence directory under the
// account home and returns its path.
func ebPersistDir(t *testing.T, host *harness.Node, name string) string {
	t.Helper()
	dir := filepath.Join(host.AccountHome(), name)
	ebMkdir(t, host, dir)
	return dir
}

// ebCheckPrivate fails when an entry under dir carries group or other
// permissions or is owned by another account.
func ebCheckPrivate(t *testing.T, host *harness.Node, dir string) {
	t.Helper()
	_, account := ebHostnameAccount(t, host)
	res := host.Exec(t, []string{"find", dir, "-mindepth", "1", "-perm", "/077", "-print"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	if out := strings.TrimSpace(res.Stdout); out != "" {
		t.Fatalf("the embedded Broker wrote entries readable by group or other:\n%s", out)
	}
	res = host.Exec(t, []string{"find", dir, "-mindepth", "1", "!", "-user", account, "-print"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	if out := strings.TrimSpace(res.Stdout); out != "" {
		t.Fatalf("the embedded Broker wrote entries owned by another account:\n%s", out)
	}
}

// ebWaitPeerNotStatus waits until list_brokers lists alias with a status other
// than notStatus.
func ebWaitPeerNotStatus(t *testing.T, s *harness.Session, alias, notStatus string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer "+alias+" is not "+notStatus, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		broker, ok := ebPeer(out, alias)
		if !ok {
			return false, "the peer is not listed"
		}
		if broker.Status == notStatus {
			return false, "status is still " + broker.Status
		}
		return true, ""
	})
}

// ebInnerAddress returns the host:port inside a hostname(addr) pairing address.
func ebInnerAddress(address string) string {
	if i := strings.IndexByte(address, '('); i >= 0 && strings.HasSuffix(address, ")") {
		return address[i+1 : len(address)-1]
	}
	return address
}

// ebWaitRelayed waits until list_brokers shows the peer connected and relayed
// through relayAddr.
func ebWaitRelayed(t *testing.T, s *harness.Session, alias, relayAddr string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the link to "+alias+" is relayed through "+relayAddr, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		broker, ok := ebPeer(out, alias)
		if !ok {
			return false, "the peer is not listed"
		}
		if broker.Status != "connected" {
			return false, "status is " + broker.Status
		}
		if broker.LinkPath != "relayed" {
			return false, "link_path is " + broker.LinkPath
		}
		if relayAddr != "" && broker.RelayAddress != relayAddr {
			return false, "relay_address is " + broker.RelayAddress
		}
		return true, ""
	})
}

// ebSinglePeerAlias waits until exactly one peer is listed and returns its
// alias.
func ebSinglePeerAlias(t *testing.T, s *harness.Session) string {
	t.Helper()
	var alias string
	harness.EventuallyPoll(t, harness.EventTimeout, "the Broker lists one peer", func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		var peers []mcpserver.BrokerOut
		for _, broker := range out.Brokers {
			if broker.IsPeer {
				peers = append(peers, broker)
			}
		}
		if len(peers) != 1 {
			return false, fmt.Sprintf("%d peers", len(peers))
		}
		alias = peers[0].Alias
		return true, ""
	})
	return alias
}

// ebConfigEntries returns every configuration entry get_config reports.
func ebConfigEntries(t *testing.T, s *harness.Session) map[string]string {
	t.Helper()
	r := s.Call(t, "get_config", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config: %v", err)
	}
	entries := make(map[string]string, len(out.Entries))
	for _, entry := range out.Entries {
		entries[entry.Key] = entry.Value
	}
	return entries
}

// ebWaitNewConn waits until the node holds exactly one established connection to
// remote with a local address other than oldLocal.
func ebWaitNewConn(t *testing.T, c *harness.Cluster, node, remote, oldLocal string) harness.TCPConn {
	t.Helper()
	var conn harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "a new connection to "+remote, func() (bool, string) {
		conns := c.Conns(t, node, remote)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d connections", len(conns))
		}
		if conns[0].Local == oldLocal {
			return false, "the reset connection is still listed"
		}
		conn = conns[0]
		return true, ""
	})
	return conn
}

// ebWaitForwardConn waits until the forwarder accepts a connection from remote
// after since.
func ebWaitForwardConn(t *testing.T, fwd *harness.Forward, remote string, since time.Time) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the forwarder accepts a new connection from "+remote, func() (bool, string) {
		for _, conn := range fwd.Conns(t) {
			if !conn.Accepted.After(since) {
				continue
			}
			if host, _, err := net.SplitHostPort(conn.Remote); err == nil && host == remote {
				return true, ""
			}
		}
		return false, "no new connection from " + remote
	})
}

// ebJoin joins a shared topic so the peers' agents become visible to each
// other.
func ebJoin(t *testing.T, s *harness.Session, topic string) {
	t.Helper()
	pairJoin(t, s, topic)
}

// ebWaitPeerAlias waits until list_brokers shows the peer with fingerprint
// under alias.
func ebWaitPeerAlias(t *testing.T, s *harness.Session, fingerprint, alias string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer "+ebShort(fingerprint)+" is renamed to "+alias, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint == fingerprint {
				if broker.Alias != alias {
					return false, "the alias is " + broker.Alias
				}
				return true, ""
			}
		}
		return false, "the peer is not listed"
	})
}

// ebShort abbreviates a fingerprint for a failure message.
func ebShort(fingerprint string) string {
	if len(fingerprint) > 8 {
		return fingerprint[:8]
	}
	return fingerprint
}

// ebWaitPeers waits until list_brokers shows want peer Brokers and returns
// their fingerprints.
func ebWaitPeers(t *testing.T, s *harness.Session, want int) []string {
	t.Helper()
	var fingerprints []string
	harness.EventuallyPoll(t, harness.EventTimeout, fmt.Sprintf("the Broker lists %d peers", want), func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		peers := make([]string, 0, want)
		for _, broker := range out.Brokers {
			if broker.IsPeer {
				peers = append(peers, broker.Fingerprint)
			}
		}
		fingerprints = peers
		if len(peers) != want {
			return false, fmt.Sprintf("%d peers", len(peers))
		}
		return true, ""
	})
	return fingerprints
}
