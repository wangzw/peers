//go:build e2e

package e2e

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pdceAuditValue is the old or new value of an audit event in either the
// audit file's or the command's JSON form.
type pdceAuditValue struct {
	Kind  string          `json:"kind"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
}

// pdceAuditEvent is one audit record.
type pdceAuditEvent struct {
	Time    string `json:"time"`
	Event   string `json:"event"`
	Actor   string `json:"actor"`
	Account string `json:"account"`
	Peer    *struct {
		Alias       string `json:"alias"`
		Fingerprint string `json:"fingerprint"`
	} `json:"peer"`
	Key      string          `json:"key"`
	Old      *pdceAuditValue `json:"old"`
	New      *pdceAuditValue `json:"new"`
	OldValue *pdceAuditValue `json:"old_value"`
	NewValue *pdceAuditValue `json:"new_value"`
	Detail   string          `json:"detail"`
	Count    uint64          `json:"count"`
}

// pdceAuditCLI reads the audit records of the running Broker on node through
// peers-broker audit --json.
func pdceAuditCLI(t *testing.T, node *harness.Node) ([]pdceAuditEvent, string) {
	t.Helper()
	res := pdCommand(t, node, progname.Broker, nil, "audit", "--json")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker audit --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	var doc struct {
		Format int              `json:"format"`
		Events []pdceAuditEvent `json:"events"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &doc); err != nil {
		t.Fatalf("decoding peers-broker audit --json: %v\n%s", err, res.Stdout)
	}
	return doc.Events, res.Stdout
}

// pdceFileAudit reads audit records from a JSON lines audit file.
func pdceFileAudit(t *testing.T, node *harness.Node, path string) ([]pdceAuditEvent, string) {
	t.Helper()
	raw := string(node.ReadFile(t, path))
	var events []pdceAuditEvent
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev pdceAuditEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("decoding audit line %q of %s: %v", line, path, err)
		}
		events = append(events, ev)
	}
	return events, raw
}

// pdceListBrokers runs peers broker list --json on node, with --dir dir when
// dir is not empty.
func pdceListBrokers(t *testing.T, node *harness.Node, dir string) []mcpserver.BrokerOut {
	t.Helper()
	args := []string{"broker", "list", "--json"}
	if dir != "" {
		args = append(args, "--dir", dir)
	}
	res := pdCommand(t, node, progname.Client, nil, args...)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list %v exited %d: %s", args, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	var doc struct {
		Format  int                   `json:"format"`
		Brokers []mcpserver.BrokerOut `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &doc); err != nil {
		t.Fatalf("decoding broker list --json: %v\n%s", err, res.Stdout)
	}
	return doc.Brokers
}

// pdcePeerByFingerprint returns the listed Broker with fingerprint.
func pdcePeerByFingerprint(brokers []mcpserver.BrokerOut, fingerprint string) (mcpserver.BrokerOut, bool) {
	for _, broker := range brokers {
		if broker.Fingerprint == fingerprint {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// pdceSameAddresses fails unless got holds the kind and address of every item
// of want, in order.
func pdceSameAddresses(t *testing.T, what string, got []mcpserver.AddressOut, want []pdCardAddr) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s addresses = %+v, want %+v", what, got, want)
	}
	for i := range want {
		if got[i].Kind != want[i].Kind || got[i].Addr != want[i].Addr {
			t.Fatalf("%s address %d = %+v, want %+v", what, i, got[i], want[i])
		}
	}
}

// pdceSameCardAddrs fails unless got holds the kind and address of every item
// of want, in order.
func pdceSameCardAddrs(t *testing.T, what string, got, want []pdCardAddr) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s addresses = %+v, want %+v", what, got, want)
	}
	for i := range want {
		if got[i].Kind != want[i].Kind || got[i].Addr != want[i].Addr {
			t.Fatalf("%s address %d = %+v, want %+v", what, i, got[i], want[i])
		}
	}
}

// pdceCardParts parses a broker card text and returns its fingerprint, alias
// and advertised addresses.
func pdceCardParts(t *testing.T, card string) (string, string, []pdCardAddr) {
	t.Helper()
	info := ceParseCard(t, card)
	addrs := make([]pdCardAddr, 0, len(info.Addresses))
	for _, a := range info.Addresses {
		addrs = append(addrs, pdCardAddr{Kind: a.Kind, Addr: a.Addr})
	}
	return info.Fingerprint.String(), info.Alias, addrs
}

// pdceRecorded returns the recorded addresses peers.json holds for fp, in the
// running Broker's data directory, or in dir's when dir is not empty.
func pdceRecorded(t *testing.T, node *harness.Node, dir, fp string) []pdCardAddr {
	t.Helper()
	path := filepath.Join(node.AccountHome(), ".peers", "peers.json")
	if dir != "" {
		path = filepath.Join(dir, "peers.json")
	}
	var doc struct {
		Peers []struct {
			Fingerprint string `json:"fingerprint"`
			Addresses   *struct {
				Recorded []pdCardAddr `json:"recorded"`
			} `json:"addresses"`
		} `json:"peers"`
	}
	if err := json.Unmarshal(node.ReadFile(t, path), &doc); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	for _, peer := range doc.Peers {
		if peer.Fingerprint != fp {
			continue
		}
		if peer.Addresses == nil {
			return nil
		}
		return peer.Addresses.Recorded
	}
	t.Fatalf("%s holds no peer with fingerprint %s", path, fp)
	return nil
}

// pdceWaitPairingOutcome waits until the session's run log holds one
// embedded_broker_pairing event with outcome and fails on any other outcome.
func pdceWaitPairingOutcome(t *testing.T, host *harness.Node, s *harness.Session, outcome string) {
	t.Helper()
	var outcomes []string
	harness.Eventually(t, harness.EventTimeout, "the run log reports embedded_broker_pairing "+outcome, func() (bool, string) {
		outcomes = nil
		found := false
		for _, line := range strings.Split(ebMCPLog(t, host, s), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				continue
			}
			if record["event"] != "embedded_broker_pairing" {
				continue
			}
			got, _ := record["outcome"].(string)
			outcomes = append(outcomes, got)
			if got == outcome {
				found = true
			}
		}
		if !found {
			return false, "no event with outcome " + outcome + " yet"
		}
		return true, ""
	})
	for _, got := range outcomes {
		if got != outcome {
			t.Fatalf("the run log reports embedded_broker_pairing outcome %q, want %q", got, outcome)
		}
	}
	if len(outcomes) != 1 {
		t.Fatalf("the run log reports %d embedded_broker_pairing events %v, want one %q", len(outcomes), outcomes, outcome)
	}
}

// pdceHasAddress reports whether addresses holds an item of kind whose addr
// begins with prefix.
func pdceHasAddress(addresses []pdCardAddr, kind, prefix string) bool {
	for _, addr := range addresses {
		if addr.Kind == kind && strings.HasPrefix(addr.Addr, prefix) {
			return true
		}
	}
	return false
}

// pdceWaitBrokerPeer waits until session s lists a peer with fingerprint and
// alias whose connection status is connected, and returns it.
func pdceWaitBrokerPeer(t *testing.T, s *harness.Session, fingerprint, alias string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the Broker lists peer "+alias+" connected", func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if broker.Fingerprint != fingerprint {
				continue
			}
			if alias != "" && broker.Alias != alias {
				return false, "the alias is " + broker.Alias
			}
			if !broker.IsPeer {
				return false, "the entry is not a peer"
			}
			if broker.Ephemeral {
				return false, "the peer is ephemeral"
			}
			if broker.Status != "connected" {
				return false, "status is " + broker.Status
			}
			found = broker
			return true, ""
		}
		return false, "the peer is not listed"
	})
	return found
}

// pdceNewPairingEvents returns the events appended to before since it was
// taken.
func pdceNewPairingEvents(before, after []pdceAuditEvent) []pdceAuditEvent {
	if len(after) <= len(before) {
		return nil
	}
	var fresh []pdceAuditEvent
	for _, ev := range after[len(before):] {
		if strings.HasPrefix(ev.Event, "pairing_") {
			fresh = append(fresh, ev)
		}
	}
	return fresh
}

// TestPersistDirCardExchange covers card exchange on running Brokers and
// through a persistence directory.
func TestPersistDirCardExchange(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-pairing-072 cards added on a directory", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "emb2")
		keyEmb2, _ := relay.IssueKey(t, "emb2")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 3)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		P := filepath.Join(hostA.AccountHome(), "pd-072-p")
		fp := pdInit(t, hostA, P, "emb-p")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardP := pdCard(t, hostA, P)
		if cardP.Fingerprint != fp || cardP.Alias != "emb-p" {
			t.Fatalf("P's card = fingerprint %s alias %q, want %s and emb-p", cardP.Fingerprint, cardP.Alias, fp)
		}
		if !pdceHasAddress(cardP.Addresses, "relay", "relay://"+relay.Address()+"/") {
			t.Fatalf("P's card has no relay address at %s: %+v", relay.Address(), cardP.Addresses)
		}
		cardB := pdCard(t, hostB, "")
		beforeConns := pdRelayConns(t, relay)
		beforeEvents, _ := pdceAuditCLI(t, hostB)

		out, addRes := pdAdd(t, hostA, P, cardB.Card, "dialer")
		if addRes.ExitCode != 0 {
			t.Fatalf("broker add <B's card> --role dialer --dir P exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
		}
		if out.Fingerprint != cardB.Fingerprint || out.Alias != cardB.Alias || out.Role != "dialer" || out.OtherRole != "acceptor" || out.Replaced || !out.Usable {
			t.Fatalf("broker add --json on P = %+v, want B as dialer, usable, not replaced", out)
		}

		res := pdCommand(t, hostB, progname.Client, nil, "broker", "add", cardP.Card, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add <P's card> --role acceptor on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "On the other side, add this side's card with --role dialer") {
			t.Fatalf("the acceptor add output does not state the other side's --role dialer:\n%s", res.Stdout)
		}

		if afterConns := pdRelayConns(t, relay); afterConns != beforeConns {
			t.Fatalf("the adds added %d relay connection log records, want unchanged %d", afterConns-beforeConns, beforeConns)
		}
		afterEvents, _ := pdceAuditCLI(t, hostB)
		if len(afterEvents) < len(beforeEvents) {
			t.Fatalf("B's audit records decreased from %d to %d", len(beforeEvents), len(afterEvents))
		}
		for _, ev := range afterEvents[len(beforeEvents):] {
			if ev.Event != "peer_added" {
				t.Fatalf("adding a card wrote an audit event %q on B, want only peer_added", ev.Event)
			}
		}

		listed := pdceListBrokers(t, hostA, P)
		if len(listed) != 1 {
			t.Fatalf("broker list --dir P lists %+v, want B only", listed)
		}
		if listed[0].Fingerprint != cardB.Fingerprint || listed[0].Alias != cardB.Alias || !listed[0].IsPeer || listed[0].LocalRole != "dialer" {
			t.Fatalf("broker list --dir P entry = %+v, want B as dialer", listed[0])
		}
		pdceSameAddresses(t, "broker list --dir P B", listed[0].Addresses, cardB.Addresses)

		s1 := ebStart(t, hostA, ebSpec{
			Name: "pd-072-s1",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb},
		})
		peerOnB := pdceWaitBrokerPeer(t, bop, fp, "emb-p")
		if peerOnB.LocalRole != "acceptor" {
			t.Fatalf("B lists the embedded Broker with its role %q, want acceptor", peerOnB.LocalRole)
		}
		harness.WaitRegistered(t, s1, harness.EventTimeout)
		const topic = "pd-072"
		ebJoin(t, s1, topic)
		ebJoin(t, bagent, topic)
		ebExchange(t, s1, bagent, ebAgentAddress(t, s1, "bagent"), "from P to B")
		ebExchange(t, bagent, s1, ebAgentAddress(t, bagent, "pd-072-s1"), "from B to P")

		P2 := filepath.Join(hostA.AccountHome(), "pd-072-p2")
		fp2 := pdInit(t, hostA, P2, "emb-p2")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P2); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P2 exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		out2, res2 := pdAdd(t, hostA, P2, cardB.Card, "acceptor")
		if res2.ExitCode != 0 {
			t.Fatalf("broker add --role acceptor --dir P2 exited %d: %s", res2.ExitCode, strings.TrimSpace(res2.Stderr))
		}
		if out2.Role != "acceptor" || out2.OtherRole != "dialer" {
			t.Fatalf("broker add --json on P2 = %+v, want role acceptor other_role dialer", out2)
		}
		listed2 := pdceListBrokers(t, hostA, P2)
		if len(listed2) != 1 || listed2[0].LocalRole != "acceptor" {
			t.Fatalf("broker list --dir P2 = %+v, want B as acceptor", listed2)
		}
		pdceSameAddresses(t, "broker list --dir P2 B", listed2[0].Addresses, cardB.Addresses)

		cardP2 := pdCard(t, hostA, P2)
		res = pdCommand(t, hostB, progname.Client, nil, "broker", "add", cardP2.Card, "--role", "dialer")
		if res.ExitCode != 0 {
			t.Fatalf("broker add <P2's card> --role dialer on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout, "--role acceptor") {
			t.Fatalf("the dialer add output does not state the other side's --role acceptor:\n%s", res.Stdout)
		}
		s2 := ebStart(t, hostA, ebSpec{
			Name: "pd-072-s2",
			Args: []string{"--persist-dir", P2},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyEmb2},
		})
		peer2OnB := pdceWaitBrokerPeer(t, bop, fp2, "emb-p2")
		if peer2OnB.LocalRole != "dialer" {
			t.Fatalf("B lists P2 with its role %q, want dialer", peer2OnB.LocalRole)
		}

		hostB.StopBroker(t, syscall.SIGTERM)
		ebStartBroker(t, hostB, "")
		bop2 := ebOperator(t, hostB)
		harness.EventuallyPoll(t, harness.EventTimeout, "B lists both embedded peers after the restart", func(deadline time.Time) (bool, string) {
			out, state := ebListBrokersPoll(t, deadline, bop2)
			if state != "" {
				return false, state
			}
			for _, want := range []struct {
				fp    string
				alias string
			}{{fp, "emb-p"}, {fp2, "emb-p2"}} {
				var found bool
				for _, broker := range out.Brokers {
					if broker.Fingerprint == want.fp && broker.Alias == want.alias && broker.IsPeer && !broker.Ephemeral {
						found = true
					}
				}
				if !found {
					return false, "the peer " + want.alias + " is not listed"
				}
			}
			return true, ""
		})
		// Keep the sessions referenced so their cleanup runs after the restart
		// assertions.
		_ = s1
		_ = s2
	})

	t.Run("REQ-broker-pairing-071 card of a running Broker and of a directory", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 3, 1)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB", "hostC")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "ci")
		keyCi, _ := relay.IssueKey(t, "ci")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		aliasB := ebConfigValue(t, bop, "broker.alias")
		fpB := rsIdentityFingerprint(t, hostB)

		res := pdCommand(t, hostB, progname.Client, nil, "broker", "card")
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		line := strings.TrimSpace(res.Stdout)
		if line == "" || strings.Contains(line, "\n") || !strings.HasPrefix(line, "pcard1.") {
			t.Fatalf("peers broker card printed %q, want one pcard1 line", res.Stdout)
		}
		cardFP, cardAlias, cardAddrs := pdceCardParts(t, line)
		if cardFP != fpB || cardAlias != aliasB {
			t.Fatalf("the card B printed = fingerprint %s alias %q, want %s and %q", cardFP, cardAlias, fpB, aliasB)
		}
		var directOK, relayOK bool
		for _, addr := range cardAddrs {
			if addr.Kind == "direct" && addr.Addr != "" {
				directOK = true
			}
			if addr.Kind == "relay" && strings.HasPrefix(addr.Addr, "relay://"+relay.Address()+"/") {
				relayOK = true
			}
		}
		if !directOK || !relayOK {
			t.Fatalf("the card B printed holds no usable direct and relay address: %+v", cardAddrs)
		}

		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers))
		res = pdCommand(t, hostC, progname.Client, nil, "broker", "add", line, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add of B's card on C exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		listedC := pdceListBrokers(t, hostC, "")
		cardOnC, ok := pdcePeerByFingerprint(listedC, fpB)
		if !ok || cardOnC.Alias != aliasB || !cardOnC.IsPeer || cardOnC.LocalRole != "acceptor" {
			t.Fatalf("C lists %+v after adding B's card, want alias %s fingerprint %s as acceptor", listedC, aliasB, fpB)
		}

		P := filepath.Join(hostA.AccountHome(), "pd-071")
		fpP := pdInit(t, hostA, P, "ci-card")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		beforeConns := pdRelayConns(t, relay)

		res = pdCommand(t, hostA, progname.Client, nil, "broker", "card", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		lineP := strings.TrimSpace(res.Stdout)
		if lineP == "" || strings.Contains(lineP, "\n") || !strings.HasPrefix(lineP, "pcard1.") {
			t.Fatalf("peers broker card --dir P printed %q, want one pcard1 line", res.Stdout)
		}
		cardPFP, cardPAlias, cardPAddrs := pdceCardParts(t, lineP)
		if cardPFP != fpP || cardPAlias != "ci-card" || !pdceHasAddress(cardPAddrs, "relay", "relay://"+relay.Address()+"/") {
			t.Fatalf("the card --dir P printed = fingerprint %s alias %q addresses %+v, want %s, ci-card and relay %s",
				cardPFP, cardPAlias, cardPAddrs, fpP, relay.Address())
		}
		cardP := pdCard(t, hostA, P)
		if cardP.Fingerprint != fpP || cardP.Alias != "ci-card" {
			t.Fatalf("card --dir P = fingerprint %s alias %q, want %s and ci-card", cardP.Fingerprint, cardP.Alias, fpP)
		}
		if len(cardP.Addresses) == 0 {
			t.Fatalf("card --dir P holds no address")
		}
		relayAddrP := ""
		for _, addr := range cardP.Addresses {
			if addr.Kind != "relay" || !strings.HasPrefix(addr.Addr, "relay://"+relay.Address()+"/") {
				t.Fatalf("card --dir P holds unexpected address %+v, want a relay item at %s", addr, relay.Address())
			}
			relayAddrP = addr.Addr
		}
		if after := pdRelayConns(t, relay); after != beforeConns {
			t.Fatalf("peers broker card --dir P made %d relay connection log records, want none", after-beforeConns)
		}

		cardB := pdCard(t, hostB, "")
		if _, addRes := pdAdd(t, hostA, P, cardB.Card, "dialer"); addRes.ExitCode != 0 {
			t.Fatalf("broker add B's card --role dialer --dir P exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
		}
		res = pdCommand(t, hostB, progname.Client, nil, "broker", "add", lineP, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add P's card --role acceptor on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		session := ebStartReady(t, hostA, ebSpec{
			Name: "pd-071-session",
			Args: []string{"--persist-dir", P},
			Env:  map[string]string{ebRelayKeyEnv("r"): keyCi},
		})
		rsWaitRegistered(t, relay, 2)
		if registered := ebInnerAddress(rstRelayAddress(t, pairCreateKey(t, session))); registered != relayAddrP {
			t.Fatalf("the session with P registers at relay address %s, want the card's %s", registered, relayAddrP)
		}
		peerOnB := pdceWaitBrokerPeer(t, bop, fpP, "ci-card")
		foundAddr := false
		for _, addr := range peerOnB.Addresses {
			if addr.Addr == relayAddrP {
				foundAddr = true
			}
		}
		if !foundAddr {
			t.Fatalf("B lists P's addresses as %+v, want the card relay address %s", peerOnB.Addresses, relayAddrP)
		}
	})

	t.Run("REQ-broker-pairing-078 card JSON", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 3)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		fpB := rsIdentityFingerprint(t, hostB)
		aliasB := ebConfigValue(t, bop, "broker.alias")

		res := pdCommand(t, hostB, progname.Client, nil, "broker", "card")
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card on B exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		line := strings.TrimSpace(res.Stdout)
		if line == "" || strings.Contains(line, "\n") || !strings.HasPrefix(line, "pcard1.") {
			t.Fatalf("peers broker card printed %q, want one pcard1 line", res.Stdout)
		}
		doc := pdCard(t, hostB, "")
		if doc.Format != 1 || doc.Fingerprint != fpB || doc.Alias != aliasB || !strings.HasPrefix(doc.Card, "pcard1.") {
			t.Fatalf("card --json = format %d fingerprint %s alias %q, want format 1, %s and %q",
				doc.Format, doc.Fingerprint, doc.Alias, fpB, aliasB)
		}
		if len(doc.Addresses) == 0 {
			t.Fatalf("card --json addresses is empty")
		}
		// Each export signs a fresh version time, so the text line and the JSON
		// card carry the same contents in separate signed texts.
		lineFP, lineAlias, lineAddrs := pdceCardParts(t, line)
		docFP, docAlias, docAddrs := pdceCardParts(t, doc.Card)
		if docFP != fpB || docAlias != aliasB || lineFP != docFP || lineAlias != docAlias {
			t.Fatalf("text card = fingerprint %s alias %q, JSON card parses as %s and %q, want %s and %q",
				lineFP, lineAlias, docFP, docAlias, fpB, aliasB)
		}
		pdceSameCardAddrs(t, "the JSON card text", docAddrs, doc.Addresses)
		pdceSameCardAddrs(t, "the text output card", lineAddrs, doc.Addresses)

		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers))
		res = pdCommand(t, hostC, progname.Client, nil, "broker", "add", doc.Card, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add of B's card JSON on C exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		listed := pdceListBrokers(t, hostC, "")
		peer, ok := pdcePeerByFingerprint(listed, doc.Fingerprint)
		if !ok || peer.Alias != doc.Alias {
			t.Fatalf("C lists %+v after adding B's card JSON, want alias %q fingerprint %s", listed, doc.Alias, doc.Fingerprint)
		}
		pdceSameCardAddrs(t, "B recorded on C", pdceRecorded(t, hostC, "", doc.Fingerprint), doc.Addresses)

		P := filepath.Join(hostA.AccountHome(), "pd-078")
		fpP := pdInit(t, hostA, P, "ci-dir")
		const relayAddr = "198.51.100.9:17444"
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relayAddr, "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		res = pdCommand(t, hostA, progname.Client, nil, "broker", "card", "--dir", P)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		lineP := strings.TrimSpace(res.Stdout)
		if lineP == "" || strings.Contains(lineP, "\n") || !strings.HasPrefix(lineP, "pcard1.") {
			t.Fatalf("peers broker card --dir P printed %q, want one pcard1 line", res.Stdout)
		}
		docP := pdCard(t, hostA, P)
		if docP.Format != 1 || docP.Fingerprint != fpP || docP.Alias != "ci-dir" || !strings.HasPrefix(docP.Card, "pcard1.") {
			t.Fatalf("card --dir P --json = format %d fingerprint %s alias %q",
				docP.Format, docP.Fingerprint, docP.Alias)
		}
		if len(docP.Addresses) == 0 || docP.Addresses[0].Kind != "relay" || !strings.HasPrefix(docP.Addresses[0].Addr, "relay://"+relayAddr+"/") {
			t.Fatalf("card --dir P addresses = %+v, want a relay item at %s", docP.Addresses, relayAddr)
		}
		linePFP, linePAlias, linePAddrs := pdceCardParts(t, lineP)
		docPFP, docPAlias, docPAddrs := pdceCardParts(t, docP.Card)
		if linePFP != fpP || linePAlias != "ci-dir" || docPFP != fpP || docPAlias != "ci-dir" {
			t.Fatalf("text card = fingerprint %s alias %q, JSON card parses as %s and %q, want %s and ci-dir",
				linePFP, linePAlias, docPFP, docPAlias, fpP)
		}
		pdceSameCardAddrs(t, "the directory JSON card text", docPAddrs, docP.Addresses)
		pdceSameCardAddrs(t, "the directory text output card", linePAddrs, docP.Addresses)

		res = pdCommand(t, hostC, progname.Client, nil, "broker", "add", docP.Card, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add of P's card JSON on C exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		listed = pdceListBrokers(t, hostC, "")
		peerP, ok := pdcePeerByFingerprint(listed, docP.Fingerprint)
		if !ok || peerP.Alias != docP.Alias {
			t.Fatalf("C lists %+v after adding P's card JSON, want alias %q fingerprint %s", listed, docP.Alias, docP.Fingerprint)
		}
		pdceSameCardAddrs(t, "P recorded on C", pdceRecorded(t, hostC, "", docP.Fingerprint), docP.Addresses)
	})

	t.Run("REQ-broker-config-175 addition audited", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		_, accountA := ebHostnameAccount(t, hostA)
		_, accountB := ebHostnameAccount(t, hostB)
		P2 := filepath.Join(hostA.AccountHome(), "pd-175-source")
		pdInit(t, hostA, P2, "card-src")
		card := pdCard(t, hostA, P2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		before, _ := pdceAuditCLI(t, hostB)
		res := pdCommand(t, hostB, progname.Client, nil, "broker", "add", card.Card, "--role", "acceptor")
		if res.ExitCode != 0 {
			t.Fatalf("broker add --role acceptor on the user Broker exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		after, rawUser := pdceAuditCLI(t, hostB)
		if len(after) < len(before) {
			t.Fatalf("the user Broker's audit records decreased from %d to %d", len(before), len(after))
		}
		if strings.Contains(rawUser, card.Card) {
			t.Fatalf("peers-broker audit output contains the card text")
		}
		added := 0
		for _, ev := range after[len(before):] {
			if ev.Event != "peer_added" {
				continue
			}
			added++
			if ev.Peer == nil || ev.Peer.Fingerprint != card.Fingerprint || ev.Peer.Alias != card.Alias {
				t.Fatalf("peer_added record peer = %+v, want fingerprint %s alias %s", ev.Peer, card.Fingerprint, card.Alias)
			}
			if ev.Detail != "acceptor" || ev.Account != accountB || ev.Time == "" {
				t.Fatalf("peer_added record = %+v, want detail acceptor, account %s and a time", ev, accountB)
			}
		}
		if added != 1 {
			t.Fatalf("the user Broker gained %d peer_added records for the add, want 1", added)
		}

		P := filepath.Join(hostA.AccountHome(), "pd-175")
		pdInit(t, hostA, P, "pd-175")
		if _, addRes := pdAdd(t, hostA, P, card.Card, "dialer"); addRes.ExitCode != 0 {
			t.Fatalf("broker add --role dialer --dir P exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
		}
		events, rawFile := pdceFileAudit(t, hostA, filepath.Join(P, "state", "audit.log"))
		if strings.Contains(rawFile, card.Card) {
			t.Fatalf("P/state/audit.log contains the card text")
		}
		added = 0
		for _, ev := range events {
			if ev.Event != "peer_added" {
				continue
			}
			added++
			if ev.Peer == nil || ev.Peer.Fingerprint != card.Fingerprint || ev.Peer.Alias != card.Alias {
				t.Fatalf("P peer_added record peer = %+v, want fingerprint %s alias %s", ev.Peer, card.Fingerprint, card.Alias)
			}
			if ev.Detail != "dialer" || ev.Account != accountA || ev.Time == "" {
				t.Fatalf("P peer_added record = %+v, want detail dialer, account %s and a time", ev, accountA)
			}
		}
		if added != 1 {
			t.Fatalf("P/state/audit.log holds %d peer_added records for the add, want 1", added)
		}
	})

	t.Run("REQ-embedded-broker-035 skip and the card-only case", func(t *testing.T) {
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
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		fpB := rsIdentityFingerprint(t, hostB)

		P := filepath.Join(hostA.AccountHome(), "pd-035")
		fpP := pdInit(t, hostA, P, "ci-p")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		key1 := pairCreateKey(t, bop)
		addr1 := rstRelayAddress(t, key1)
		s1 := ebStart(t, hostA, ebSpec{
			Name: "pd-035-s1",
			Args: []string{"--persist-dir", P},
			Env: map[string]string{
				ebRelayKeyEnv("r"):   keyEmb,
				"PEERS_PAIR_ADDRESS": addr1,
				"PEERS_PAIR_KEY":     key1.Key,
			},
		})
		pdceWaitBrokerPeer(t, bop, fpP, "ci-p")
		rsWaitRegistered(t, relay, 2)
		s1.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)
		baseline1, _ := pdceAuditCLI(t, hostB)

		s2 := ebStart(t, hostA, ebSpec{
			Name: "pd-035-s2",
			Args: []string{"--persist-dir", P},
			Env: map[string]string{
				ebRelayKeyEnv("r"):   keyEmb,
				"PEERS_PAIR_ADDRESS": addr1,
				"PEERS_PAIR_KEY":     key1.Key,
			},
		})
		pdceWaitBrokerPeer(t, bop, fpP, "ci-p")
		pdceWaitPairingOutcome(t, hostA, s2, "skipped")
		after2, _ := pdceAuditCLI(t, hostB)
		if fresh := pdceNewPairingEvents(baseline1, after2); len(fresh) != 0 {
			t.Fatalf("the session with the spent key made B write pairing events: %+v", fresh)
		}
		s2.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		key2 := pairCreateKey(t, bop)
		addr2 := rstRelayAddress(t, key2)
		baseline2, _ := pdceAuditCLI(t, hostB)
		s3 := ebStart(t, hostA, ebSpec{
			Name: "pd-035-s3",
			Args: []string{"--persist-dir", P},
			Env: map[string]string{
				ebRelayKeyEnv("r"):   keyEmb,
				"PEERS_PAIR_ADDRESS": addr2,
				"PEERS_PAIR_KEY":     key2.Key,
			},
		})
		pdceWaitBrokerPeer(t, bop, fpP, "ci-p")
		pdceWaitPairingOutcome(t, hostA, s3, "skipped")
		after3, _ := pdceAuditCLI(t, hostB)
		if fresh := pdceNewPairingEvents(baseline2, after3); len(fresh) != 0 {
			t.Fatalf("the session with a fresh key made B write pairing events: %+v", fresh)
		}
		s3.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 1)

		other := ebStartReady(t, hostA, ebSpec{
			Name: "pd-035-other",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		connected := pairConnect(t, other, addr2, key2.Key)
		if connected.Fingerprint != fpB {
			t.Fatalf("pairing another Broker with the fresh key reached %s, want B's fingerprint %s", connected.Fingerprint, fpB)
		}
		ebWaitPeerStatus(t, other, connected.Alias, "connected")
		other.StopMCP(t, syscall.SIGTERM)

		P2 := filepath.Join(hostA.AccountHome(), "pd-035-p2")
		fpP2 := pdInit(t, hostA, P2, "ci-cardonly")
		if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--dir", P2); res.ExitCode != 0 {
			t.Fatalf("relay add --dir P2 exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardB := pdCard(t, hostB, "")
		if _, addRes := pdAdd(t, hostA, P2, cardB.Card, "dialer"); addRes.ExitCode != 0 {
			t.Fatalf("broker add B's card --role dialer --dir P2 exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
		}
		key3 := pairCreateKey(t, bop)
		addr3 := rstRelayAddress(t, key3)
		baseline3, _ := pdceAuditCLI(t, hostB)
		s4 := ebStart(t, hostA, ebSpec{
			Name: "pd-035-cardonly",
			Args: []string{"--persist-dir", P2},
			Env: map[string]string{
				ebRelayKeyEnv("r"):   keyEmb,
				"PEERS_PAIR_ADDRESS": addr3,
				"PEERS_PAIR_KEY":     key3.Key,
			},
		})
		harness.Eventually(t, harness.EventTimeout, "B's audit log gains the pairing record from the card-only directory", func() (bool, string) {
			events, _ := pdceAuditCLI(t, hostB)
			if len(events) < len(baseline3) {
				return false, "B's audit records decreased"
			}
			for _, ev := range events[len(baseline3):] {
				if ev.Event == "pairing_succeeded" {
					if ev.Peer != nil && ev.Peer.Fingerprint != fpP2 {
						return false, "pairing_succeeded names peer " + ev.Peer.Fingerprint
					}
					return true, ""
				}
				if ev.Event == "pairing_failed" {
					return true, ""
				}
			}
			return false, "no pairing record yet"
		})
		harness.Eventually(t, harness.EventTimeout, "the run log reports embedded_broker_pairing", func() (bool, string) {
			log := ebMCPLog(t, hostA, s4)
			for _, line := range strings.Split(log, "\n") {
				if strings.TrimSpace(line) == "" {
					continue
				}
				var record map[string]any
				if err := json.Unmarshal([]byte(line), &record); err != nil {
					continue
				}
				if record["event"] != "embedded_broker_pairing" {
					continue
				}
				outcome, _ := record["outcome"].(string)
				switch outcome {
				case "paired":
					return true, ""
				case "failed":
					if reason, _ := record["error"].(string); reason != "" {
						return true, ""
					}
					return false, "failed outcome carries no reason"
				default:
					return false, "outcome is " + outcome
				}
			}
			return false, "no embedded_broker_pairing event yet"
		})
	})
}
