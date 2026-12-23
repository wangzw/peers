//go:build e2e

package e2e

import (
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// ehpNoRetryWindow is how long after B starts the test observes that the
// session sends no second pairing attempt; it exceeds the shortened
// link.reconnect_max of 400ms configured on the session.
const ehpNoRetryWindow = 2 * time.Second

func ehpProblemNotice(problem string) string {
	return "peers: no pairing was attempted from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY: " + problem
}

func ehpPairedNotice(alias, fingerprint, address, linkLine string) string {
	return fmt.Sprintf("peers: paired with %s (%s) at %s from PEERS_PAIR_ADDRESS; %s",
		alias, fingerprint, address, linkLine)
}

func ehpSkipNotice(alias, fingerprint, address string) string {
	return fmt.Sprintf("peers: this Broker is already paired at %s with %s (%s), so the pairing key in PEERS_PAIR_KEY was not used",
		address, alias, fingerprint)
}

func ehpFailedNotice(address, description string) string {
	return fmt.Sprintf("peers: not paired with the Broker at %s from PEERS_PAIR_ADDRESS: %s", address, description)
}

func ehpInProgressNotice(address string) string {
	return fmt.Sprintf("peers: pairing with the Broker at %s from PEERS_PAIR_ADDRESS is still in progress; its outcome comes with a later tool result", address)
}

func ehpRelayAddress(t *testing.T, addresses []string) string {
	t.Helper()
	for _, address := range addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no relay address: %v", addresses)
	return ""
}

func ehpCreateKeyCLI(t *testing.T, host *harness.Node) pairingKeyJSONDoc {
	t.Helper()
	res := host.Exec(t, []string{ebMCPBinary, "key", "create", "--json"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers key create --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	return decodeOneLineJSON[pairingKeyJSONDoc](t, "peers key create --json", res.Stdout)
}

func ehpCLIBrokerList(t *testing.T, host *harness.Node) []mcpserver.BrokerOut {
	t.Helper()
	res := host.Exec(t, []string{ebMCPBinary, "broker", "list", "--json"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker list --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	doc := decodeOneLineJSON[brokerListJSONDoc](t, "peers broker list --json", res.Stdout)
	return doc.Brokers
}

func ehpFindBroker(brokers []mcpserver.BrokerOut, fingerprint string) (mcpserver.BrokerOut, bool) {
	for _, broker := range brokers {
		if broker.Fingerprint == fingerprint {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// ehpWaitPeerOn waits until a peer Brokers entry matches pred.
func ehpWaitPeerOn(t *testing.T, s *harness.Session, desc string, pred func(mcpserver.BrokerOut) bool) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, desc, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		for _, broker := range out.Brokers {
			if pred(broker) {
				found = broker
				return true, ""
			}
		}
		return false, "no matching Broker listed yet"
	})
	return found
}

// ehpWaitNotice polls get_config until its result carries want, once, as the
// last text block, and fails when a later tool result carries it again.
func ehpWaitNotice(t *testing.T, s *harness.Session, want string) harness.Result {
	t.Helper()
	args := map[string]any{"key": "broker.alias"}
	var got harness.Result
	harness.EventuallyPoll(t, harness.EventTimeout, "a tool result carries the pairing notice", func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "get_config", args)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		if !strings.Contains(r.Text, want) {
			return false, "no notice yet"
		}
		got = r
		return true, ""
	})
	if n := strings.Count(got.Text, want); n != 1 {
		t.Fatalf("the tool result carries the notice %d times, want once:\n%s", n, got.Text)
	}
	if !strings.HasSuffix(got.Text, want) {
		t.Fatalf("the notice is not the last text block:\n%s\nwant suffix:\n%s", got.Text, want)
	}
	later := s.Call(t, "get_config", args)
	later.MustOK(t)
	if strings.Contains(later.Text, want) {
		t.Fatalf("a later tool result carries the notice again:\n%s", later.Text)
	}
	return got
}

// ehpWaitNoticePrefix is ehpWaitNotice for a notice whose tail is the
// Broker's error text, asserting that prefix once in the result and in no
// later result.
func ehpWaitNoticePrefix(t *testing.T, s *harness.Session, prefix string) harness.Result {
	t.Helper()
	args := map[string]any{"key": "broker.alias"}
	var got harness.Result
	harness.EventuallyPoll(t, harness.EventTimeout, "a tool result carries the failed pairing notice", func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "get_config", args)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		if !strings.Contains(r.Text, prefix) {
			return false, "no failed pairing notice yet"
		}
		got = r
		return true, ""
	})
	if n := strings.Count(got.Text, prefix); n != 1 {
		t.Fatalf("the tool result carries the failed notice %d times, want once:\n%s", n, got.Text)
	}
	later := s.Call(t, "get_config", args)
	later.MustOK(t)
	if strings.Contains(later.Text, prefix) {
		t.Fatalf("a later tool result carries the failed notice again:\n%s", later.Text)
	}
	return got
}

// ehpRequireNoNotices fails when text contains any of notices.
func ehpRequireNoNotices(t *testing.T, what, text string, notices ...string) {
	t.Helper()
	for _, notice := range notices {
		if strings.Contains(text, notice) {
			t.Fatalf("%s carries a pairing notice:\n%s\nnotice:\n%s", what, text, notice)
		}
	}
}

// ehpRequireNoticeOnce fails unless text carries want once as its last text
// block and none of absent.
func ehpRequireNoticeOnce(t *testing.T, what, text, want string, absent ...string) {
	t.Helper()
	if n := strings.Count(text, want); n != 1 {
		t.Fatalf("%s carries the notice %d times, want once:\n%s", what, n, text)
	}
	if !strings.HasSuffix(text, want) {
		t.Fatalf("%s does not end with the notice:\n%s\nwant suffix:\n%s", what, text, want)
	}
	ehpRequireNoNotices(t, what, text, absent...)
}

// ehpWaitNoticeThenAbsent polls get_config until a result carries want once as
// its last text block and none of absent, then checks that a later result
// carries neither want nor any of absent.
func ehpWaitNoticeThenAbsent(t *testing.T, s *harness.Session, want string, absent ...string) harness.Result {
	t.Helper()
	args := map[string]any{"key": "broker.alias"}
	var got harness.Result
	harness.EventuallyPoll(t, harness.EventTimeout, "a tool result carries the pairing notice", func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "get_config", args)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		if !strings.Contains(r.Text, want) {
			return false, "no notice yet"
		}
		got = r
		return true, ""
	})
	ehpRequireNoticeOnce(t, "the tool result", got.Text, want, absent...)
	later := s.Call(t, "get_config", args)
	later.MustOK(t)
	ehpRequireNoNotices(t, "a later tool result", later.Text, append([]string{want}, absent...)...)
	return got
}

func ehpListAgentsSucceeds(t *testing.T, s *harness.Session) harness.Result {
	t.Helper()
	var got harness.Result
	harness.EventuallyPoll(t, harness.EventTimeout, "list_agents succeeds", func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "list_agents", nil)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		got = r
		return true, ""
	})
	return got
}

func ehpRequireNoKey(t *testing.T, what, text, key string) {
	t.Helper()
	if key != "" && strings.Contains(text, key) {
		t.Fatalf("%s contains the pairing key", what)
	}
}

func ehpMCPLogWithPairing(t *testing.T, host *harness.Node, s *harness.Session) string {
	t.Helper()
	log := ebMCPLog(t, host, s)
	if !strings.Contains(log, `"event":"embedded_broker_pairing"`) {
		t.Fatalf("the MCP server's standard error log holds no embedded_broker_pairing event:\n%s", log)
	}
	return log
}

// ehpWaitEmbeddedStarted waits until the session's MCP server log reports that
// its embedded Broker started and returns the log.
func ehpWaitEmbeddedStarted(t *testing.T, host *harness.Node, s *harness.Session) string {
	t.Helper()
	var log string
	harness.Eventually(t, harness.EventTimeout, "the session's MCP server log reports the embedded Broker started", func() (bool, string) {
		log = ebMCPLog(t, host, s)
		if !strings.Contains(log, `"event":"embedded_broker_started"`) {
			return false, "no embedded_broker_started event yet"
		}
		return true, ""
	})
	return log
}

// ehpAsyncCall is a tool call made from another goroutine.
type ehpAsyncCall struct {
	res        harness.Result
	err        error
	elapsed    time.Duration
	returnedAt time.Time
}

// ehpOrderDelay lets a waiting tool call reach the MCP server before a second
// call starts, so the second call does not take the wait.
const ehpOrderDelay = 1500 * time.Millisecond

// ehpHeldPairing is a session whose embedded Broker startup or headless
// pairing attempt is held until holdPath exists.
type ehpHeldPairing struct {
	hostA        *harness.Node
	session      *harness.Session
	relayAddr    string
	bAlias       string
	bFP          string
	pairKey      string
	holdPath     string
	pairedNotice string
}

// ehpStartHeldSession starts B registered at a relay and starts P with
// link.dial_timeout and the holdEnv variable naming the hold path, which does
// not exist yet; it returns without waiting for the hold to end.
func ehpStartHeldSession(t *testing.T, name string, dialTimeout time.Duration, holdEnv string) *ehpHeldPairing {
	t.Helper()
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
	bAlias := ebConfigValue(t, bop, "broker.alias")
	bFP := rsIdentityFingerprint(t, hostB)

	key := ehpCreateKeyCLI(t, hostB)
	relayAddr := ehpRelayAddress(t, key.ShownAddresses)
	persistDir := ebPersistDir(t, hostA, name)
	hostA.WriteFile(t, filepath.Join(persistDir, "config.yaml"),
		[]byte(harness.ConfigYAML(harness.FastTimers, fmt.Sprintf("link:\n  dial_timeout: %s\n", dialTimeout))), 0o600)
	holdPath := filepath.Join(hostA.AccountHome(), name+"-hold")
	if pdcExists(t, hostA, holdPath) {
		t.Fatalf("the hold path %s already exists", holdPath)
	}
	session := ebStart(t, hostA, ebSpec{
		Name: name,
		Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
		Env: map[string]string{
			ebRelayKeyEnv(ebRelayName): keyEmb,
			"PEERS_PAIR_ADDRESS":       relayAddr,
			"PEERS_PAIR_KEY":           key.Key,
			holdEnv:                    holdPath,
		},
	})
	return &ehpHeldPairing{
		hostA:        hostA,
		session:      session,
		relayAddr:    relayAddr,
		bAlias:       bAlias,
		bFP:          bFP,
		pairKey:      key.Key,
		holdPath:     holdPath,
		pairedNotice: ehpPairedNotice(bAlias, bFP, relayAddr, "Link established through relay "+relay.Address()+"."),
	}
}

// ehpStartHeldPairing starts B registered at a relay, starts P with
// link.dial_timeout and a headless pairing attempt held before its pairing
// call, and waits until P's MCP server log reports its embedded Broker started.
func ehpStartHeldPairing(t *testing.T, name string, dialTimeout time.Duration) *ehpHeldPairing {
	t.Helper()
	h := ehpStartHeldSession(t, name, dialTimeout, "PEERS_TEST_HEADLESS_PAIR_HOLD")
	ehpWaitEmbeddedStarted(t, h.hostA, h.session)
	return h
}

func ehpAuditEventsSince(t *testing.T, host *harness.Node, since time.Time) []*localpb.AuditEvent {
	t.Helper()
	events, detail := host.Oracle().Audit(t, since, 0)
	if detail != nil {
		t.Fatalf("reading the Broker audit log: %s", detail.GetMessage())
	}
	return events
}

func ehpAuditText(t *testing.T, events []*localpb.AuditEvent) string {
	t.Helper()
	var b strings.Builder
	for _, event := range events {
		data, err := protojson.Marshal(event)
		if err != nil {
			t.Fatalf("marshaling audit event: %v", err)
		}
		b.Write(data)
		b.WriteByte('\n')
	}
	return b.String()
}

func ehpPairingAuditCount(t *testing.T, host *harness.Node) int {
	t.Helper()
	events, detail := host.Oracle().Audit(t, time.Time{}, 0)
	if detail != nil {
		t.Fatalf("reading the Broker audit log: %s", detail.GetMessage())
	}
	n := 0
	for _, event := range events {
		switch event.GetEvent() {
		case localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_FAILED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_SUCCEEDED:
			n++
		}
	}
	return n
}

func ehpWaitAuditKind(t *testing.T, host *harness.Node, since time.Time, kind localpb.AuditEventKind) *localpb.AuditEvent {
	t.Helper()
	var found *localpb.AuditEvent
	harness.Eventually(t, harness.EventTimeout, "the Broker's audit log records "+kind.String(), func() (bool, string) {
		events, detail := host.Oracle().Audit(t, since, 0)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, event := range events {
			if event.GetEvent() == kind {
				found = event
				return true, ""
			}
		}
		return false, "no record yet"
	})
	return found
}

func ehpNoPairingAuditSince(t *testing.T, host *harness.Node, since time.Time) {
	t.Helper()
	events := ehpAuditEventsSince(t, host, since)
	for _, event := range events {
		switch event.GetEvent() {
		case localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_FAILED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_SUCCEEDED:
			t.Fatalf("the Broker's audit log gained a pairing record: %s", event.GetDetail())
		}
	}
}

// ehpEmptyPairKeyBinary writes an executable wrapper that starts the peers
// binary with PEERS_PAIR_KEY present and empty.
func ehpEmptyPairKeyBinary(t *testing.T, host *harness.Node) string {
	t.Helper()
	path := filepath.Join(host.AccountHome(), "peers-empty-pair-key")
	script := "#!/bin/sh\nexport PEERS_PAIR_KEY=\nexec " + ebMCPBinary + " \"$@\"\n"
	host.WriteFile(t, path, []byte(script), 0o755)
	return path
}

// TestEmbeddedBrokerHeadlessPairing covers headless pairing from
// PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY end to end.
func TestEmbeddedBrokerHeadlessPairing(t *testing.T) {
	t.Parallel()

	t.Run("REQ-embedded-broker-034 pairs headless after start", func(t *testing.T) {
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

		// With a persistence directory the embedded Broker is not ephemeral.
		keyP := ehpCreateKeyCLI(t, hostB)
		relayAddrP := ehpRelayAddress(t, keyP.ShownAddresses)
		persistDir := ebPersistDir(t, hostA, "p034")
		ebStart(t, hostA, ebSpec{
			Name: "p034-persistent",
			Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddrP,
				"PEERS_PAIR_KEY":           keyP.Key,
			},
		})
		peerP := ehpWaitPeerOn(t, bop, "B lists the persistent embedded Broker connected as its acceptor", func(b mcpserver.BrokerOut) bool {
			return b.IsPeer && b.Status == "connected" && !b.Ephemeral && b.LocalRole == "acceptor"
		})
		cli := ehpCLIBrokerList(t, hostB)
		cliPeerP, ok := ehpFindBroker(cli, peerP.Fingerprint)
		if !ok {
			t.Fatalf("peers broker list on B lacks the embedded peer %s", ebShort(peerP.Fingerprint))
		}
		if !cliPeerP.IsPeer || cliPeerP.Ephemeral || cliPeerP.Status != "connected" || cliPeerP.LocalRole != "acceptor" {
			t.Fatalf("peers broker list on B shows %+v, want a connected, not ephemeral peer with B as acceptor", cliPeerP)
		}

		// Without a persistence directory the embedded Broker is ephemeral.
		keyNP := ehpCreateKeyCLI(t, hostB)
		relayAddrNP := ehpRelayAddress(t, keyNP.ShownAddresses)
		ebStart(t, hostA, ebSpec{
			Name: "p034-ephemeral",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddrNP,
				"PEERS_PAIR_KEY":           keyNP.Key,
			},
		})
		peerNP := ehpWaitPeerOn(t, bop, "B lists the second embedded Broker connected and ephemeral", func(b mcpserver.BrokerOut) bool {
			return b.IsPeer && b.Status == "connected" && b.Ephemeral && b.LocalRole == "acceptor"
		})
		if peerNP.Fingerprint == peerP.Fingerprint {
			t.Fatalf("both embedded sessions have fingerprint %s, want distinct identities", ebShort(peerNP.Fingerprint))
		}
		cli = ehpCLIBrokerList(t, hostB)
		cliPeerNP, ok := ehpFindBroker(cli, peerNP.Fingerprint)
		if !ok {
			t.Fatalf("peers broker list on B lacks the ephemeral embedded peer %s", ebShort(peerNP.Fingerprint))
		}
		if !cliPeerNP.IsPeer || !cliPeerNP.Ephemeral || cliPeerNP.Status != "connected" || cliPeerNP.LocalRole != "acceptor" {
			t.Fatalf("peers broker list on B shows %+v, want a connected, ephemeral peer with B as acceptor", cliPeerNP)
		}
	})

	t.Run("REQ-embedded-broker-037 reports the pairing outcome once", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 3, 1)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB", "hostC")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "carl")
		keyCarl, _ := relay.IssueKey(t, "carl")
		rsWaitKeys(t, relay, 3)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		bop := ebOperator(t, hostB)
		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyCarl, false)))
		cop := ebOperator(t, hostC)
		rsWaitRegistered(t, relay, 1)

		bAlias := ebConfigValue(t, bop, "broker.alias")
		bFP := rsIdentityFingerprint(t, hostB)
		cFP := rsIdentityFingerprint(t, hostC)
		auditStart := time.Now().Add(-time.Second)

		// A paired session reports the peer, its fingerprint and the relayed link.
		key1 := ehpCreateKeyCLI(t, hostB)
		relayAddr := ehpRelayAddress(t, key1.ShownAddresses)
		persistDir := ebPersistDir(t, hostA, "p037")
		paired := ebStart(t, hostA, ebSpec{
			Name: "p037-paired",
			Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddr,
				"PEERS_PAIR_KEY":           key1.Key,
			},
		})
		wantPaired := ehpPairedNotice(bAlias, bFP, relayAddr, "Link established through relay "+relay.Address()+".")
		pairedResult := ehpWaitNotice(t, paired, wantPaired)
		ehpRequireNoKey(t, "the paired notice", pairedResult.Text, key1.Key)
		ehpRequireNoKey(t, "the paired session's MCP server log", ehpMCPLogWithPairing(t, hostA, paired), key1.Key)
		ehpWaitAuditKind(t, hostB, auditStart, localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_SUCCEEDED)
		if events := ehpAuditEventsSince(t, hostB, auditStart); strings.Contains(ehpAuditText(t, events), key1.Key) {
			t.Fatalf("B's audit log contains the pairing key")
		}
		embPeer := ehpWaitPeerOn(t, bop, "B lists the paired embedded Broker connected", func(b mcpserver.BrokerOut) bool {
			return b.IsPeer && b.Status == "connected" && !b.Ephemeral && b.LocalRole == "acceptor"
		})
		paired.StopMCP(t, syscall.SIGTERM)

		// A second session with the spent key skips pairing and reports the skip.
		beforeSpent := ehpPairingAuditCount(t, hostB)
		spent := ebStart(t, hostA, ebSpec{
			Name: "p037-spent-key",
			Args: []string{"--persist-dir", persistDir},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddr,
				"PEERS_PAIR_KEY":           key1.Key,
			},
		})
		wantSkip := ehpSkipNotice(bAlias, bFP, relayAddr)
		spentResult := ehpWaitNotice(t, spent, wantSkip)
		ehpRequireNoKey(t, "the spent-key notice", spentResult.Text, key1.Key)
		ehpRequireNoKey(t, "the spent-key session's MCP server log", ehpMCPLogWithPairing(t, hostA, spent), key1.Key)
		ebWaitPeerStatus(t, bop, embPeer.Alias, "connected")
		if got := ehpPairingAuditCount(t, hostB); got != beforeSpent {
			t.Fatalf("B's pairing records after the spent-key session = %d, want %d", got, beforeSpent)
		}
		spent.StopMCP(t, syscall.SIGTERM)

		// A fresh key is not used by the skipped session and still pairs C with B.
		key2 := ehpCreateKeyCLI(t, hostB)
		key2RelayAddr := ehpRelayAddress(t, key2.ShownAddresses)
		beforeFresh := ehpPairingAuditCount(t, hostB)
		fresh := ebStart(t, hostA, ebSpec{
			Name: "p037-fresh-key",
			Args: []string{"--persist-dir", persistDir},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddr,
				"PEERS_PAIR_KEY":           key2.Key,
			},
		})
		freshResult := ehpWaitNotice(t, fresh, wantSkip)
		ehpRequireNoKey(t, "the fresh-key notice", freshResult.Text, key2.Key)
		ehpRequireNoKey(t, "the fresh-key session's MCP server log", ehpMCPLogWithPairing(t, hostA, fresh), key2.Key)
		if got := ehpPairingAuditCount(t, hostB); got != beforeFresh {
			t.Fatalf("B's pairing records after the fresh-key session = %d, want %d", got, beforeFresh)
		}
		fresh.StopMCP(t, syscall.SIGTERM)

		connectedC := pairConnect(t, cop, key2RelayAddr, key2.Key)
		if connectedC.Alias != bAlias || connectedC.Fingerprint != bFP {
			t.Fatalf("C paired with %s (%s), want B %s (%s)", connectedC.Alias, ebShort(connectedC.Fingerprint), bAlias, ebShort(bFP))
		}
		if connectedC.LinkOutcome != "established" || connectedC.LinkPath != "relayed" {
			t.Fatalf("C's pairing link outcome %q path %q, want established relayed", connectedC.LinkOutcome, connectedC.LinkPath)
		}
		ehpWaitPeerOn(t, bop, "B lists C connected as its acceptor", func(b mcpserver.BrokerOut) bool {
			return b.IsPeer && b.Fingerprint == cFP && b.Status == "connected" && b.LocalRole == "acceptor"
		})

		// A key B refuses reports B's reason once.
		const badKey = "WRNG-WRNG-WRNG-WRNG"
		refusedSince := time.Now().Add(-time.Second)
		refused := ebStart(t, hostA, ebSpec{
			Name: "p037-refused",
			Args: []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddr,
				"PEERS_PAIR_KEY":           badKey,
			},
		})
		wantFailed := ehpFailedNotice(relayAddr, "pairing key is invalid")
		refusedResult := ehpWaitNotice(t, refused, wantFailed)
		ehpRequireNoKey(t, "the refused-key notice", refusedResult.Text, badKey)
		ehpRequireNoKey(t, "the refused-key session's MCP server log", ehpMCPLogWithPairing(t, hostA, refused), badKey)
		failedEvent := ehpWaitAuditKind(t, hostB, refusedSince, localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_FAILED)
		if !strings.Contains(failedEvent.GetDetail(), "key invalid") {
			t.Fatalf("B's pairing_failed detail = %q, want it to state key invalid", failedEvent.GetDetail())
		}
		if events := ehpAuditEventsSince(t, hostB, auditStart); strings.Contains(ehpAuditText(t, events), key1.Key) ||
			strings.Contains(ehpAuditText(t, events), key2.Key) ||
			strings.Contains(ehpAuditText(t, events), badKey) {
			t.Fatalf("B's audit log contains a pairing key")
		}
		refused.StopMCP(t, syscall.SIGTERM)
	})

	t.Run("REQ-embedded-broker-037 in-progress notice then the outcome", func(t *testing.T) {
		t.Parallel()
		h := ehpStartHeldPairing(t, "p037-in-progress", 3*time.Second)
		wantInProgress := ehpInProgressNotice(h.relayAddr)
		args := map[string]any{"key": "broker.alias"}

		getConfigCh := make(chan ehpAsyncCall, 1)
		started := make(chan struct{})
		go func() {
			close(started)
			res, err := h.session.CallErr("get_config", args)
			getConfigCh <- ehpAsyncCall{res: res, err: err}
		}()
		<-started
		time.Sleep(ehpOrderDelay)

		agents := h.session.Call(t, "list_agents", nil)
		if agents.Elapsed >= time.Second {
			t.Fatalf("list_agents started while the wait was in flight returned after %s, want less than 1s", agents.Elapsed)
		}
		agents.MustOK(t)
		ehpRequireNoNotices(t, "list_agents started while the wait was in flight", agents.Text, wantInProgress, h.pairedNotice)

		got := <-getConfigCh
		if got.err != nil {
			t.Fatalf("get_config: %v", got.err)
		}
		if got.res.Elapsed < 3*time.Second || got.res.Elapsed >= 5*time.Second {
			t.Fatalf("the waiting get_config returned after %s, want no sooner than 3s and less than 5s", got.res.Elapsed)
		}
		got.res.MustOK(t)
		out, err := harness.Decode[mcpserver.GetConfigOut](string(got.res.Structured))
		if err != nil {
			t.Fatalf("decoding get_config: %v", err)
		}
		if len(out.Entries) != 1 || out.Entries[0].Key != "broker.alias" {
			t.Fatalf("get_config returned %+v, want its own entry", out.Entries)
		}
		ehpRequireNoticeOnce(t, "the waiting get_config result", got.res.Text, wantInProgress, h.pairedNotice)
		ehpRequireNoKey(t, "the in-progress notice", got.res.Text, h.pairKey)

		after := h.session.Call(t, "get_config", args)
		if after.Elapsed >= time.Second {
			t.Fatalf("get_config after the waiting call returned in %s, want less than 1s", after.Elapsed)
		}
		after.MustOK(t)
		ehpRequireNoNotices(t, "get_config after the waiting call", after.Text, wantInProgress, h.pairedNotice)

		h.hostA.WriteFile(t, h.holdPath, nil, 0o600)
		paired := ehpWaitNoticeThenAbsent(t, h.session, h.pairedNotice, wantInProgress)
		ehpRequireNoKey(t, "the paired notice", paired.Text, h.pairKey)
		ehpRequireNoKey(t, "the session's MCP server log", ehpMCPLogWithPairing(t, h.hostA, h.session), h.pairKey)
		h.session.StopMCP(t, syscall.SIGTERM)
	})

	t.Run("REQ-embedded-broker-037 first call waits for the outcome", func(t *testing.T) {
		t.Parallel()
		h := ehpStartHeldPairing(t, "p037-first-call-wait", 10*time.Second)
		wantInProgress := ehpInProgressNotice(h.relayAddr)

		brokersCh := make(chan ehpAsyncCall, 1)
		started := make(chan time.Time, 1)
		go func() {
			start := time.Now()
			started <- start
			res, err := h.session.CallErr("list_brokers", nil)
			brokersCh <- ehpAsyncCall{res: res, err: err, elapsed: time.Since(start)}
		}()
		callStart := <-started
		time.Sleep(time.Second)
		h.hostA.WriteFile(t, h.holdPath, nil, 0o600)

		got := <-brokersCh
		if got.err != nil {
			t.Fatalf("list_brokers: %v", got.err)
		}
		if got.elapsed >= 10*time.Second || time.Since(callStart) >= 10*time.Second {
			t.Fatalf("list_brokers returned after %s, want less than 10s", got.elapsed)
		}
		got.res.MustOK(t)
		ehpRequireNoticeOnce(t, "the list_brokers result", got.res.Text, h.pairedNotice, wantInProgress)
		ehpRequireNoKey(t, "the paired notice", got.res.Text, h.pairKey)
		ehpRequireNoKey(t, "the in-progress notice", wantInProgress, h.pairKey)

		out, err := harness.Decode[mcpserver.ListBrokersOut](string(got.res.Structured))
		if err != nil {
			t.Fatalf("decoding list_brokers: %v", err)
		}
		b, ok := ebPeer(out, h.bAlias)
		if !ok {
			t.Fatalf("list_brokers does not list B alias %q: %+v", h.bAlias, out.Brokers)
		}
		if !b.IsPeer || b.Status != "connected" || b.Fingerprint != h.bFP {
			t.Fatalf("list_brokers lists B as %+v, want a connected peer with fingerprint %s", b, ebShort(h.bFP))
		}

		later := h.session.Call(t, "get_config", map[string]any{"key": "broker.alias"})
		later.MustOK(t)
		ehpRequireNoNotices(t, "a later tool result", later.Text, h.pairedNotice, wantInProgress)
		h.session.StopMCP(t, syscall.SIGTERM)
	})

	t.Run("REQ-embedded-broker-037 first call during startup waits for the outcome", func(t *testing.T) {
		t.Parallel()
		h := ehpStartHeldSession(t, "p037-startup-hold", 10*time.Second, "PEERS_TEST_EMBEDDED_START_HOLD")
		wantInProgress := ehpInProgressNotice(h.relayAddr)

		brokersCh := make(chan ehpAsyncCall, 1)
		started := make(chan struct{})
		go func() {
			close(started)
			res, err := h.session.CallErr("list_brokers", nil)
			brokersCh <- ehpAsyncCall{res: res, err: err, returnedAt: time.Now()}
		}()
		<-started
		time.Sleep(time.Second)
		beforeRelease := ebMCPLog(t, h.hostA, h.session)
		if strings.Contains(beforeRelease, `"event":"embedded_broker_started"`) {
			t.Fatalf("the embedded Broker logged embedded_broker_started before the hold was released:\n%s", beforeRelease)
		}
		releaseAt := time.Now()
		h.hostA.WriteFile(t, h.holdPath, nil, 0o600)

		got := <-brokersCh
		if got.err != nil {
			t.Fatalf("list_brokers: %v", got.err)
		}
		callStart := got.returnedAt.Add(-got.res.Elapsed)
		if !callStart.Before(releaseAt) {
			t.Fatalf("list_brokers started at %s, want before the hold was released at %s (returned at %s, elapsed %s)", callStart, releaseAt, got.returnedAt, got.res.Elapsed)
		}
		if got.res.Elapsed < 900*time.Millisecond {
			t.Fatalf("list_brokers returned after %s, want the 1-second release delay to elapse first", got.res.Elapsed)
		}
		if got.res.Elapsed >= 10*time.Second {
			t.Fatalf("list_brokers returned after %s, want less than 10s", got.res.Elapsed)
		}
		got.res.MustOK(t)
		ehpRequireNoticeOnce(t, "the list_brokers result", got.res.Text, h.pairedNotice, wantInProgress)
		ehpRequireNoKey(t, "the paired notice", got.res.Text, h.pairKey)
		ehpRequireNoKey(t, "the in-progress notice", wantInProgress, h.pairKey)

		out, err := harness.Decode[mcpserver.ListBrokersOut](string(got.res.Structured))
		if err != nil {
			t.Fatalf("decoding list_brokers: %v", err)
		}
		b, ok := ebPeer(out, h.bAlias)
		if !ok {
			t.Fatalf("list_brokers does not list B alias %q: %+v", h.bAlias, out.Brokers)
		}
		if !b.IsPeer || b.Status != "connected" || b.Fingerprint != h.bFP {
			t.Fatalf("list_brokers lists B as %+v, want a connected peer with fingerprint %s", b, ebShort(h.bFP))
		}

		later := h.session.Call(t, "get_config", map[string]any{"key": "broker.alias"})
		later.MustOK(t)
		ehpRequireNoNotices(t, "a later tool result", later.Text, h.pairedNotice, wantInProgress)
		ehpRequireNoKey(t, "the session's MCP server log", ehpMCPLogWithPairing(t, h.hostA, h.session), h.pairKey)
		h.session.StopMCP(t, syscall.SIGTERM)
	})

	t.Run("REQ-embedded-broker-038 failed or unset pairing keeps Broker and links", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 3, 1)
		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB", "hostC")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "carl")
		keyCarl, _ := relay.IssueKey(t, "carl")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 3)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		bop := ebOperator(t, hostB)
		ebStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyCarl, true)))
		cop := ebOperator(t, hostC)
		rsWaitRegistered(t, relay, 2)

		bAlias := ebConfigValue(t, bop, "broker.alias")
		bFP := rsIdentityFingerprint(t, hostB)
		cAlias := ebConfigValue(t, cop, "broker.alias")

		// An earlier session with --relay stores P's entry naming the variable
		// and pairs P with C through its relay address at R.
		persistDir := ebPersistDir(t, hostA, "p038")
		earlier := ebStartReady(t, hostA, ebSpec{
			Name: "p038-earlier",
			Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), true)},
			Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyEmb},
		})
		rsWaitRegistered(t, relay, 3)
		if got := ebConfigValue(t, earlier, "relays."+ebRelayName+".register"); got != "true" {
			t.Fatalf("relays.%s.register = %q, want true", ebRelayName, got)
		}
		relaysYAML := string(hostA.ReadFile(t, filepath.Join(persistDir, "relays.yaml")))
		if !strings.Contains(relaysYAML, "api_key_env: "+ebRelayKeyEnv(ebRelayName)) {
			t.Fatalf("P's relays.yaml does not name %s:\n%s", ebRelayKeyEnv(ebRelayName), relaysYAML)
		}
		ehpRequireNoKey(t, "P's relays.yaml", relaysYAML, keyEmb)

		cKey := pairCreateKey(t, cop)
		cRelayAddr := rstRelayAddress(t, cKey)
		connectedC := pairConnect(t, earlier, cRelayAddr, cKey.Key)
		if connectedC.Alias != cAlias {
			t.Fatalf("P paired with C alias %q, want %q", connectedC.Alias, cAlias)
		}
		ebWaitPeerStatus(t, earlier, cAlias, "connected")
		ebCheckDialer(t, earlier, cAlias)
		earlier.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 2)

		bKey := ehpCreateKeyCLI(t, hostB)
		bRelayAddr := ehpRelayAddress(t, bKey.ShownAddresses)
		const badKey = "WRNG-WRNG-WRNG-WRNG"
		auditSince := time.Now().Add(-time.Second)
		first := ebStart(t, hostA, ebSpec{
			Name: "p038-failed",
			Args: []string{"--persist-dir", persistDir},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       bRelayAddr,
				"PEERS_PAIR_KEY":           badKey,
			},
		})
		wantFailed := ehpFailedNotice(bRelayAddr, "pairing key is invalid")
		failedResult := ehpWaitNotice(t, first, wantFailed)
		ehpRequireNoKey(t, "the failed notice", failedResult.Text, badKey)
		ehpRequireNoKey(t, "the first session's MCP server log", ehpMCPLogWithPairing(t, hostA, first), badKey)
		ehpListAgentsSucceeds(t, first)
		firstConfig := first.Call(t, "get_config", map[string]any{"key": "broker.alias"})
		firstConfig.MustOK(t)
		if strings.Contains(firstConfig.Text, wantFailed) {
			t.Fatalf("a later get_config result carries the pairing notice again:\n%s", firstConfig.Text)
		}

		// A valid key of B pairs P with B after the failed attempt.
		connectedB := pairConnect(t, first, bRelayAddr, bKey.Key)
		if connectedB.Alias != bAlias || connectedB.Fingerprint != bFP {
			t.Fatalf("P paired with %s (%s), want B %s (%s)", connectedB.Alias, ebShort(connectedB.Fingerprint), bAlias, ebShort(bFP))
		}
		if connectedB.LinkOutcome != "established" {
			t.Fatalf("P's link to B outcome %q path %q, want established", connectedB.LinkOutcome, connectedB.LinkPath)
		}
		ebWaitPeerStatus(t, first, bAlias, "connected")
		ebCheckDialer(t, first, bAlias)
		ebWaitPeerStatus(t, first, cAlias, "connected")
		ebCheckDialer(t, first, cAlias)
		if events := ehpAuditEventsSince(t, hostB, auditSince); strings.Contains(ehpAuditText(t, events), badKey) {
			t.Fatalf("B's audit log contains the refused pairing key")
		}
		first.StopMCP(t, syscall.SIGTERM)
		ebWaitRegistrations(t, relay, 2)

		// With PEERS_PAIR_KEY still set and PEERS_PAIR_ADDRESS unset, the next
		// session reports the not-attempted notice, keeps both links and keeps
		// the tools working.
		second := ebStart(t, hostA, ebSpec{
			Name: "p038-unset",
			Args: []string{"--persist-dir", persistDir},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_KEY":           bKey.Key,
			},
		})
		wantNotAttempted := ehpProblemNotice("PEERS_PAIR_ADDRESS is not set")
		notAttempted := ehpWaitNotice(t, second, wantNotAttempted)
		ehpRequireNoKey(t, "the not-attempted notice", notAttempted.Text, bKey.Key)
		ehpRequireNoKey(t, "the second session's MCP server log", ehpMCPLogWithPairing(t, hostA, second), bKey.Key)
		agents := ehpListAgentsSucceeds(t, second)
		if strings.Contains(agents.Text, wantNotAttempted) {
			t.Fatalf("a later list_agents result carries the notice again:\n%s", agents.Text)
		}
		secondConfig := second.Call(t, "get_config", map[string]any{"key": "broker.alias"})
		secondConfig.MustOK(t)
		ebWaitPeerStatus(t, second, bAlias, "connected")
		ebCheckDialer(t, second, bAlias)
		ebWaitPeerStatus(t, second, cAlias, "connected")
		ebCheckDialer(t, second, cAlias)
	})

	t.Run("REQ-embedded-broker-039 at most one attempt without retry", func(t *testing.T) {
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

		key := ehpCreateKeyCLI(t, hostB)
		relayAddr := ehpRelayAddress(t, key.ShownAddresses)
		if code := hostB.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping B exited %d", code)
		}
		ebWaitRegistrations(t, relay, 0)

		// The persistence directory's configuration uses FastTimers so the
		// observation window after B starts is a couple of seconds.
		persistDir := ebPersistDir(t, hostA, "p039")
		hostA.WriteFile(t, filepath.Join(persistDir, "config.yaml"),
			[]byte(harness.ConfigYAML(harness.FastTimers)), 0o600)
		session := ebStart(t, hostA, ebSpec{
			Name: "p039-attempt",
			Args: []string{"--persist-dir", persistDir, "--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Env: map[string]string{
				ebRelayKeyEnv(ebRelayName): keyEmb,
				"PEERS_PAIR_ADDRESS":       relayAddr,
				"PEERS_PAIR_KEY":           key.Key,
			},
		})
		prefix := "peers: not paired with the Broker at " + relayAddr + " from PEERS_PAIR_ADDRESS: "
		failed := ehpWaitNoticePrefix(t, session, prefix)
		ehpRequireNoKey(t, "the failed notice", failed.Text, key.Key)
		ehpRequireNoKey(t, "the session's MCP server log", ehpMCPLogWithPairing(t, hostA, session), key.Key)

		// B starts again; no pairing attempt reaches it afterwards, and its audit
		// log gains no pairing record.
		restartSince := time.Now().Add(-time.Second)
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		harness.Consistently(t, ehpNoRetryWindow, "B receives no pairing attempt after it starts", func() (bool, string) {
			events := ehpAuditEventsSince(t, hostB, restartSince)
			for _, event := range events {
				switch event.GetEvent() {
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_FAILED,
					localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_SUCCEEDED:
					return false, "the audit log gained " + event.GetEvent().String()
				}
			}
			return true, ""
		})
		ehpNoPairingAuditSince(t, hostB, restartSince)
		bop := ebOperator(t, hostB)
		if fingerprints := ebWaitPeers(t, bop, 0); len(fingerprints) != 0 {
			t.Fatalf("B lists %d peers after the session's single attempt, want none", len(fingerprints))
		}
	})

	t.Run("REQ-embedded-broker-042 missing or empty variable is reported", func(t *testing.T) {
		t.Parallel()
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		key := ehpCreateKeyCLI(t, hostB)
		relayAddr := ehpRelayAddress(t, key.ShownAddresses)
		auditSince := time.Now().Add(-time.Second)
		beforeCount := ehpPairingAuditCount(t, hostB)
		relayArgs := []string{"--relay", ebRelayOption(ebRelayName, relay.Address(), false)}

		t.Run("only PEERS_PAIR_ADDRESS", func(t *testing.T) {
			s := ebStart(t, hostA, ebSpec{
				Name: "p042-only-address",
				Args: relayArgs,
				Env: map[string]string{
					ebRelayKeyEnv(ebRelayName): keyEmb,
					"PEERS_PAIR_ADDRESS":       relayAddr,
				},
			})
			result := ehpWaitNotice(t, s, ehpProblemNotice("PEERS_PAIR_KEY is not set"))
			if !strings.Contains(result.Text, "PEERS_PAIR_KEY") {
				t.Fatalf("the notice does not name PEERS_PAIR_KEY:\n%s", result.Text)
			}
			s.StopMCP(t, syscall.SIGTERM)
		})

		t.Run("PEERS_PAIR_KEY empty", func(t *testing.T) {
			wrapper := ehpEmptyPairKeyBinary(t, hostA)
			s := ebStart(t, hostA, ebSpec{
				Name:   "p042-empty-key",
				Binary: wrapper,
				Args:   relayArgs,
				Env: map[string]string{
					ebRelayKeyEnv(ebRelayName): keyEmb,
					"PEERS_PAIR_ADDRESS":       relayAddr,
				},
			})
			result := ehpWaitNotice(t, s, ehpProblemNotice("PEERS_PAIR_KEY is empty"))
			if !strings.Contains(result.Text, "PEERS_PAIR_KEY") {
				t.Fatalf("the notice does not name PEERS_PAIR_KEY:\n%s", result.Text)
			}
			s.StopMCP(t, syscall.SIGTERM)
		})

		t.Run("only PEERS_PAIR_KEY", func(t *testing.T) {
			const pairingKey = "K7QF-2M9X-HT4C-PWZ3"
			s := ebStart(t, hostA, ebSpec{
				Name: "p042-only-key",
				Args: relayArgs,
				Env: map[string]string{
					ebRelayKeyEnv(ebRelayName): keyEmb,
					"PEERS_PAIR_KEY":           pairingKey,
				},
			})
			result := ehpWaitNotice(t, s, ehpProblemNotice("PEERS_PAIR_ADDRESS is not set"))
			if !strings.Contains(result.Text, "PEERS_PAIR_ADDRESS") {
				t.Fatalf("the notice does not name PEERS_PAIR_ADDRESS:\n%s", result.Text)
			}
			ehpRequireNoKey(t, "the notice", result.Text, pairingKey)
			ehpRequireNoKey(t, "the session's MCP server log", ehpMCPLogWithPairing(t, hostA, s), pairingKey)
			s.StopMCP(t, syscall.SIGTERM)
		})

		if got := ehpPairingAuditCount(t, hostB); got != beforeCount {
			t.Fatalf("B's pairing records after the incomplete sessions = %d, want %d", got, beforeCount)
		}
		ehpNoPairingAuditSince(t, hostB, auditSince)
		if fingerprints := ebWaitPeers(t, bop, 0); len(fingerprints) != 0 {
			t.Fatalf("B lists %d peers after the incomplete sessions, want none", len(fingerprints))
		}
	})
}
