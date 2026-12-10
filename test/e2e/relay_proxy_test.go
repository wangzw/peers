//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestRelayThroughHTTPProxy covers reaching a relay through an HTTP CONNECT
// proxy named by HTTPS_PROXY: registration, a relayed link and messages through
// the proxy, the proxy named in peers-broker status, a NO_PROXY bypass, a proxy
// that requires authentication, a pairing failure whose reason carries the
// proxy sentence, and the relay's certificate check inside the tunnel.
func TestRelayThroughHTTPProxy(t *testing.T) {
	t.Parallel()

	t.Run("registration, relayed link and messages", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(3, 2))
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

		proxy := c.StartTestConnectProxy(t, "hostC", "p", harness.TestConnectProxySpec{
			Listen: net.JoinHostPort(c.Addr("hostC", "net"), "0"),
		})
		proxyURL := "http://" + proxy.Addr()

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		// A cannot dial the relay directly; its Broker reaches it through the
		// proxy on hostC.
		c.Block(t, "hostA", relay.Address())
		relayProxyStartBroker(t, hostA, rstEntryConfig(relay.Entry(relayProxyName, keyA, true)), relayProxyEnv(proxyURL), rstEntryRelays(relay.Entry(relayProxyName, keyA, true)))
		rstStartBroker(t, hostB, rstEntryConfig(relay.Entry(relayProxyName, keyB, false)), rstEntryRelays(relay.Entry(relayProxyName, keyB, false)))
		rsWaitRegistered(t, relay, 1)

		// peers-broker status names the proxy the relay is reached through.
		harness.Eventually(t, harness.EventTimeout, "the status names the proxy", func() (bool, string) {
			out, ok := relayProxyStatusOutput(t, hostA)
			if !ok {
				return false, "peers-broker status failed"
			}
			want := "relay " + relayProxyName + ": reached through proxy " + proxy.Addr()
			return strings.Contains(out, want), out
		})

		// The --json document gives the relay's proxy member as the proxy's
		// host:port (REQ-relay-130).
		res := hostA.ExecProgram(t, []string{"/usr/local/bin/peers", "status", "--json"}, progname.Broker, nil)
		doc := jsonStatusDoc(t, res, 0)
		var items []map[string]json.RawMessage
		if err := json.Unmarshal(doc["relays"], &items); err != nil {
			t.Fatalf("decoding relays: %v", err)
		}
		item := relayProxyItem(items, relayProxyName)
		if item == nil {
			t.Fatalf("the document lists no relay %s", relayProxyName)
		}
		var gotProxy string
		if err := json.Unmarshal(item["proxy"], &gotProxy); err != nil {
			t.Fatalf("decoding the relay's proxy: %v", err)
		}
		if gotProxy != proxy.Addr() {
			t.Errorf("the relay's proxy = %q, want %q", gotProxy, proxy.Addr())
		}

		c.BlockPair(t, "hostA", "hostB")
		alice := rjAgent(t, hostA, "alice")
		defer alice.End(t)
		bob := rjAgent(t, hostB, "bob")
		defer bob.End(t)
		pairJoin(t, alice, "topic")
		pairJoin(t, bob, "topic")
		key := pairCreateKey(t, alice)
		connected := pairConnect(t, bob, rjRelayAddress(t, key.Addresses), key.Key)
		if connected.LinkOutcome != "established" || connected.LinkPath != "relayed" {
			t.Fatalf("link_outcome = %q, link_path = %q, want established and relayed", connected.LinkOutcome, connected.LinkPath)
		}
		rjWaitRelayed(t, alice, "hostB.peer", relay.Address())
		rjWaitRelayed(t, bob, "hostA.peer", relay.Address())

		// The proxy carries the relayed link's data connection, more than the two
		// HTTP clients account for.
		harness.Eventually(t, harness.EventTimeout, "the proxy carries the relay's data connection", func() (bool, string) {
			n := relayProxyConnectCount(t, proxy, relay.Address())
			return n > 2, fmt.Sprintf("%d CONNECTs to the relay", n)
		})
		// No other connection of the Broker reaches the proxy: every CONNECT it
		// recorded names this relay.
		for _, record := range proxy.Connects(t) {
			if record.Target != relay.Address() {
				t.Fatalf("the proxy saw a CONNECT to %q, want only the relay %q", record.Target, relay.Address())
			}
		}

		const toBob = "hello through the proxy"
		r := alice.Call(t, "send_message", map[string]any{"to": "bob@hostB.peer", "message": toBob})
		r.MustOK(t)
		if frame := bob.WaitFrame(t, harness.EventTimeout); !strings.Contains(frame.Content, toBob) {
			t.Fatalf("bob received %q, want %q", frame.Content, toBob)
		}
		const toAlice = "hello back through the proxy"
		r = bob.Call(t, "send_message", map[string]any{"to": "alice@hostA.peer", "message": toAlice})
		r.MustOK(t)
		if frame := alice.WaitFrame(t, harness.EventTimeout); !strings.Contains(frame.Content, toAlice) {
			t.Fatalf("alice received %q, want %q", frame.Content, toAlice)
		}
	})

	t.Run("NO_PROXY bypass", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(3, 2))
		ca := c.CA(t)
		c.TrustCA(t, "hostA", ca.CertPEM())
		relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
		relay1.AddUser(t, "alice")
		key1, _ := relay1.IssueKey(t, "alice")
		relay2.AddUser(t, "alice")
		key2, _ := relay2.IssueKey(t, "alice")
		rsWaitKeys(t, relay1, 1)
		rsWaitKeys(t, relay2, 1)

		proxy := c.StartTestConnectProxy(t, "hostC", "p", harness.TestConnectProxySpec{
			Listen: net.JoinHostPort(c.Addr("hostC", "net"), "0"),
		})
		proxyURL := "http://" + proxy.Addr()
		// The second relay's host is excluded, so its connections go direct.
		relay2Host, _, err := net.SplitHostPort(relay2.Address())
		if err != nil {
			t.Fatalf("splitting the second relay's address %q: %v", relay2.Address(), err)
		}

		hostA := c.Node("hostA")
		// The first relay cannot be dialed directly; only the second is exempt.
		c.Block(t, "hostA", relay1.Address())
		config := harness.ConfigYAML(harness.FastTimers)
		env := relayProxyEnv(proxyURL)
		env["NO_PROXY"] = relay2Host
		relayProxyStartBroker(t, hostA, config, env, harness.RelayEntriesYAML(
			relay1.Entry("r1", key1, true),
			relay2.Entry("r2", key2, true),
		))
		rsWaitRegistered(t, relay1, 1)
		rsWaitRegistered(t, relay2, 1)

		// The first relay is reached through the proxy; the second is not.
		if n := relayProxyConnectCount(t, proxy, relay1.Address()); n == 0 {
			t.Fatal("the proxy received no CONNECT for the first relay")
		}
		harness.Consistently(t, 2*time.Second, "the second relay is never reached through the proxy", func() (bool, string) {
			n := relayProxyConnectCount(t, proxy, relay2.Address())
			return n == 0, fmt.Sprintf("%d CONNECTs to the excluded relay", n)
		})

		// The --json document gives the proxied relay its proxy and omits the
		// member for the directly reached relay (REQ-relay-130).
		res := hostA.ExecProgram(t, []string{"/usr/local/bin/peers", "status", "--json"}, progname.Broker, nil)
		doc := jsonStatusDoc(t, res, 0)
		var items []map[string]json.RawMessage
		if err := json.Unmarshal(doc["relays"], &items); err != nil {
			t.Fatalf("decoding relays: %v", err)
		}
		proxied := relayProxyItem(items, "r1")
		if proxied == nil {
			t.Fatalf("the document lists no relay r1")
		}
		var gotProxy string
		if err := json.Unmarshal(proxied["proxy"], &gotProxy); err != nil {
			t.Fatalf("decoding r1's proxy: %v", err)
		}
		if gotProxy != proxy.Addr() {
			t.Errorf("r1's proxy = %q, want %q", gotProxy, proxy.Addr())
		}
		direct := relayProxyItem(items, "r2")
		if direct == nil {
			t.Fatalf("the document lists no relay r2")
		}
		if raw, ok := direct["proxy"]; ok {
			t.Errorf("the directly reached r2 carries proxy = %s, want it left out", raw)
		}
	})

	t.Run("407 authentication required", func(t *testing.T) {
		t.Parallel()
		const (
			user     = "alice"
			password = "secret-relay-proxy-password"
			wrong    = "wrong-relay-proxy-password"
		)
		c := harness.Up(t, harness.TopoRelay(3, 2))
		ca := c.CA(t)
		c.TrustCA(t, "hostA", ca.CertPEM())
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)

		proxy := c.StartTestConnectProxy(t, "hostC", "p", harness.TestConnectProxySpec{
			Listen:      net.JoinHostPort(c.Addr("hostC", "net"), "0"),
			RequireAuth: user + ":" + password,
		})
		hostA := c.Node("hostA")
		c.Block(t, "hostA", relay.Address())

		entry := relay.Entry(relayProxyName, keyA, true)
		relayProxyStartBroker(t, hostA, rstEntryConfig(entry), relayProxyEnv("http://"+user+":"+wrong+"@"+proxy.Addr()), rstEntryRelays(entry))

		// The relay stays registering with the 407 detail, and neither the status
		// nor the run log carries the password.
		harness.Eventually(t, harness.EventTimeout, "the relay shows the 407 detail", func() (bool, string) {
			out, ok := relayProxyStatusOutput(t, hostA)
			if !ok {
				return false, "peers-broker status failed"
			}
			return strings.Contains(out, "requires authentication"), out
		})
		if out, _ := relayProxyStatusOutput(t, hostA); strings.Contains(out, wrong) || strings.Contains(out, password) {
			t.Fatal("peers-broker status contains the proxy password")
		}
		// The --json document gives the relay's proxy member as the proxy's
		// host:port, never the credentials.
		jsonRes := hostA.ExecProgram(t, []string{"/usr/local/bin/peers", "status", "--json"}, progname.Broker, nil)
		jsonDoc := jsonStatusDoc(t, jsonRes, 0)
		var jsonItems []map[string]json.RawMessage
		if err := json.Unmarshal(jsonDoc["relays"], &jsonItems); err != nil {
			t.Fatalf("decoding relays: %v", err)
		}
		item := relayProxyItem(jsonItems, relayProxyName)
		if item == nil {
			t.Fatalf("the document lists no relay %s", relayProxyName)
		}
		var gotProxy string
		if err := json.Unmarshal(item["proxy"], &gotProxy); err != nil {
			t.Fatalf("decoding the relay's proxy: %v", err)
		}
		if gotProxy != proxy.Addr() {
			t.Errorf("the relay's proxy = %q, want %q", gotProxy, proxy.Addr())
		}
		if strings.Contains(jsonRes.Stdout, wrong) || strings.Contains(jsonRes.Stdout, password) {
			t.Fatal("peers-broker status --json contains the proxy password")
		}

		// list_brokers carries the same failure in its relays item, with the
		// relay registering and neither password.
		alice := rjAgent(t, hostA, "alice")
		defer alice.End(t)
		harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers shows the 407 detail with the relay registering", func(deadline time.Time) (bool, string) {
			r, err := alice.PollCall(t, deadline, "list_brokers", nil)
			if err != nil {
				return false, "list_brokers failed: " + err.Error()
			}
			out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
			if err != nil {
				return false, "decoding list_brokers: " + err.Error()
			}
			for _, entry := range out.Relays {
				if entry.Name != relayProxyName {
					continue
				}
				if entry.State != "registering" {
					return false, "the relay state is " + entry.State
				}
				if !strings.Contains(entry.Detail, "requires authentication") {
					return false, "the relay detail is " + entry.Detail
				}
				return true, entry.Detail
			}
			return false, "list_brokers does not list the relay " + relayProxyName
		})
		r := alice.Call(t, "list_brokers", nil)
		r.MustOK(t)
		brokers, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
		if err != nil {
			t.Fatalf("decoding list_brokers: %v", err)
		}
		for _, entry := range brokers.Relays {
			if entry.Name == relayProxyName && (strings.Contains(entry.Detail, wrong) || strings.Contains(entry.Detail, password)) {
				t.Fatalf("list_brokers' relay detail contains a proxy password: %q", entry.Detail)
			}
		}

		log := hostA.BrokerLog(t)
		if bytes.Contains(log, []byte(wrong)) || bytes.Contains(log, []byte(password)) {
			t.Fatal("the Broker's run log contains the proxy password")
		}
		// The run log names the reach through the proxy, with the entry and the
		// proxy's host:port as fields and the fixed message; no credential.
		wantEvent := []byte(`"event":"relay_proxy_reached"`)
		wantMessage := []byte(`"message":"relay ` + relayProxyName + `: reached through proxy ` + proxy.Addr() + `"`)
		if got := bytes.Count(log, wantEvent); got != 1 {
			t.Fatalf("the run log has %d relay_proxy_reached lines, want 1:\n%s", got, log)
		}
		for _, want := range [][]byte{wantMessage, []byte(`"level":"INFO"`), []byte(`"relay":"` + relayProxyName + `"`), []byte(`"proxy":"` + proxy.Addr() + `"`)} {
			if !bytes.Contains(log, want) {
				t.Fatalf("the run log has no %s:\n%s", want, log)
			}
		}

		// Restart with the right password; the Broker registers.
		hostA.StopBroker(t, syscall.SIGTERM)
		relayProxyStartBroker(t, hostA, rstEntryConfig(entry), relayProxyEnv("http://"+user+":"+password+"@"+proxy.Addr()), rstEntryRelays(entry))
		rsWaitRegistered(t, relay, 1)
	})

	t.Run("pairing failure carries the proxy reason", func(t *testing.T) {
		t.Parallel()
		const (
			user     = "alice"
			password = "secret-pairing-proxy-password"
			wrong    = "wrong-pairing-proxy-password"
		)
		c := harness.Up(t, harness.TopoRelay(3, 2))
		ca := c.CA(t)
		c.TrustCA(t, "hostA", ca.CertPEM())
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		relay.AddUser(t, "bob")
		keyB, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		proxy := c.StartTestConnectProxy(t, "hostC", "p", harness.TestConnectProxySpec{
			Listen:      net.JoinHostPort(c.Addr("hostC", "net"), "0"),
			RequireAuth: user + ":" + password,
		})
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		// The target registers directly; the dialing Broker reaches the relay
		// only through a proxy that rejects its credentials.
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry(relayProxyName, keyA, true)), rstEntryRelays(relay.Entry(relayProxyName, keyA, true)))
		rsWaitRegistered(t, relay, 1)
		relayProxyStartBroker(t, hostB, rstEntryConfig(relay.Entry(relayProxyName, keyB, false)), relayProxyEnv("http://"+user+":"+wrong+"@"+proxy.Addr()), rstEntryRelays(relay.Entry(relayProxyName, keyB, false)))

		alice := rjAgent(t, hostA, "alice")
		defer alice.End(t)
		bob := rjAgent(t, hostB, "bob")
		defer bob.End(t)
		key := pairCreateKey(t, alice)
		res := bob.Call(t, "connect_broker", map[string]any{"address": rjRelayAddress(t, key.Addresses), "key": key.Key})

		// The pairing through the relay fails with the proxy sentence in its
		// reason, and no proxy password.
		if !res.IsError {
			t.Fatalf("the pairing through the failing proxy succeeded: %s", res.Text)
		}
		want := "the proxy at " + proxy.Addr() + " requires authentication"
		if !strings.Contains(res.Text, want) {
			t.Fatalf("the pairing reason %q does not state %q", res.Text, want)
		}
		if strings.Contains(res.Text, wrong) || strings.Contains(res.Text, password) {
			t.Fatalf("the pairing reason carries the proxy password: %q", res.Text)
		}
	})

	t.Run("certificate inside the tunnel", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(3, 2))
		ca := c.CA(t)
		c.TrustCA(t, "hostA", ca.CertPEM())
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relay.AddUser(t, "alice")
		keyA, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)

		// An endpoint with the cluster authority's certificate for another host
		// stands in for the relay behind the proxy.
		leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"other-host.invalid"}})
		if err != nil {
			t.Fatalf("issuing the other host's certificate: %v", err)
		}
		endpoint := c.StartTestGateway(t, "hostC", "other", harness.TestGatewaySpec{
			Listen:   net.JoinHostPort(c.Addr("hostC", "net"), "0"),
			Upstream: net.JoinHostPort("127.0.0.1", "1"),
			Leaf:     &node.Leaf{CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM},
		})
		proxy := c.StartTestConnectProxy(t, "hostC", "p", harness.TestConnectProxySpec{
			Listen:   net.JoinHostPort(c.Addr("hostC", "net"), "0"),
			Redirect: map[string]string{relay.Address(): endpoint.Addr()},
		})

		hostA := c.Node("hostA")
		c.Block(t, "hostA", relay.Address())
		relayProxyStartBroker(t, hostA, rstEntryConfig(relay.Entry(relayProxyName, keyA, true)), relayProxyEnv("http://"+proxy.Addr()), rstEntryRelays(relay.Entry(relayProxyName, keyA, true)))

		// The relay stays registering with the certificate detail, and no request
		// line reached the endpoint behind the tunnel.
		harness.Eventually(t, harness.EventTimeout, "the relay shows the certificate detail", func() (bool, string) {
			out, ok := relayProxyStatusOutput(t, hostA)
			if !ok {
				return false, "peers-broker status failed"
			}
			return strings.Contains(out, "certificate could not be verified"), out
		})
		if lines := endpoint.RequestLines(t); len(lines) != 0 {
			t.Fatalf("the endpoint behind the tunnel received request lines: %v", lines)
		}
	})

	t.Run("direct dials stay direct", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(3, 2))
		proxy := c.StartTestConnectProxy(t, "hostC", "p", harness.TestConnectProxySpec{
			Listen: net.JoinHostPort(c.Addr("hostC", "net"), "0"),
		})
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		// Both Brokers have HTTPS_PROXY set and no relay entry, so the proxy
		// could only see a dial that is not a connection to a relay.
		config := harness.ConfigYAML(harness.FastTimers)
		relayProxyStartBroker(t, hostA, config, relayProxyEnv("http://"+proxy.Addr()))
		relayProxyStartBroker(t, hostB, config, relayProxyEnv("http://"+proxy.Addr()))
		alice := rjAgent(t, hostA, "alice")
		defer alice.End(t)
		bob := rjAgent(t, hostB, "bob")
		defer bob.End(t)

		key := pairCreateKey(t, alice)
		connected := pairConnect(t, bob, rstDirectAddress(t, key), key.Key)
		if connected.LinkOutcome != "established" || connected.LinkPath != "direct" {
			t.Fatalf("link_outcome = %q, link_path = %q, want established and direct", connected.LinkOutcome, connected.LinkPath)
		}
		harness.Consistently(t, 2*time.Second, "the proxy sees no direct dial", func() (bool, string) {
			n := len(proxy.Connects(t))
			return n == 0, fmt.Sprintf("%d CONNECTs to the proxy", n)
		})
	})
}

// relayProxyName is the relay entry name the proxy tests use.
const relayProxyName = "r"

// relayProxyEnv returns a Broker environment that reaches every relay through
// proxyURL, with the exclusions cleared.
func relayProxyEnv(proxyURL string) map[string]string {
	return map[string]string{"HTTPS_PROXY": proxyURL, "NO_PROXY": "", "no_proxy": ""}
}

// relayProxyStartBroker starts a Broker with env and the given relays.yaml
// written before it starts, and fails the test unless it runs.
func relayProxyStartBroker(t *testing.T, host *harness.Node, config string, env map[string]string, relays ...string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, ""), Env: env})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// relayProxyConnectCount returns how many CONNECTs to target the proxy recorded.
func relayProxyConnectCount(t *testing.T, proxy *harness.TestConnectProxy, target string) int {
	t.Helper()
	n := 0
	for _, record := range proxy.Connects(t) {
		if record.Target == target {
			n++
		}
	}
	return n
}

// relayProxyItem returns the relays item of the document named name, or nil
// when the document lists no such relay.
func relayProxyItem(items []map[string]json.RawMessage, name string) map[string]json.RawMessage {
	for _, item := range items {
		var got string
		if json.Unmarshal(item["name"], &got) == nil && got == name {
			return item
		}
	}
	return nil
}

// relayProxyStatusOutput runs peers-broker status on host and returns its
// standard output; ok is false when the command failed.
func relayProxyStatusOutput(t *testing.T, host *harness.Node) (string, bool) {
	t.Helper()
	res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status"}, progname.Broker, nil)
	if res.ExitCode != 0 {
		return res.Stdout + res.Stderr, false
	}
	return res.Stdout, true
}
