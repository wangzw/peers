//go:build e2e

package e2e

import (
	"bytes"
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

// pawaAliasWhenAdded returns the alias_when_added value peers.json holds for
// fp, and fails the test when the file or the peer is missing.
func pawaAliasWhenAdded(t *testing.T, node *harness.Node, dir, fp string) string {
	t.Helper()
	path := filepath.Join(node.AccountHome(), ".peers", "peers.json")
	if dir != "" {
		path = filepath.Join(dir, "peers.json")
	}
	var doc struct {
		Peers []struct {
			Fingerprint    string `json:"fingerprint"`
			AliasWhenAdded string `json:"alias_when_added"`
		} `json:"peers"`
	}
	if err := json.Unmarshal(node.ReadFile(t, path), &doc); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	for _, peer := range doc.Peers {
		if peer.Fingerprint == fp {
			return peer.AliasWhenAdded
		}
	}
	t.Fatalf("%s holds no peer with fingerprint %s", path, fp)
	return ""
}

// pawaWaitSessionPeer waits until session s lists the peer with fingerprint fp
// under alias and returns it.
func pawaWaitSessionPeer(t *testing.T, s *harness.Session, fp, alias string) mcpserver.BrokerOut {
	t.Helper()
	var found mcpserver.BrokerOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the session lists the peer as "+alias, func(deadline time.Time) (bool, string) {
		out, state := ebListBrokersPoll(t, deadline, s)
		if state != "" {
			return false, state
		}
		broker, ok := pdcePeerByFingerprint(out.Brokers, fp)
		if !ok {
			return false, "the peer is not listed"
		}
		if broker.Alias != alias {
			return false, "the alias is " + broker.Alias
		}
		found = broker
		return true, ""
	})
	return found
}

// TestREQBrokerPairing096_AliasWhenAdded covers REQ-broker-pairing-096 on an
// embedded Broker whose state directory was removed and a peer that is stopped
// and later renamed.
func TestREQBrokerPairing096_AliasWhenAdded(t *testing.T) {
	t.Parallel()

	c := ebRelayTopo(t, 2, 1)
	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ebTrust(t, c, "hostA", "hostB")
	relay.AddUser(t, "bob")
	keyBob, _ := relay.IssueKey(t, "bob")
	relay.AddUser(t, "ci")
	keyCi, _ := relay.IssueKey(t, "ci")
	rsWaitKeys(t, relay, 2)

	bConfig := func(alias string) string {
		return harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: "+alias+"\n")
	}
	ebStartBroker(t, hostB, bConfig("b-side"),
		harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
	rsWaitRegistered(t, relay, 1)
	fpB := rsIdentityFingerprint(t, hostB)
	cardB := pdCard(t, hostB, "")
	if cardB.Fingerprint != fpB || cardB.Alias != "b-side" {
		t.Fatalf("B's card = fingerprint %s alias %q, want %s and b-side", cardB.Fingerprint, cardB.Alias, fpB)
	}

	P := filepath.Join(hostA.AccountHome(), "pawa-p")
	fpP := pdInit(t, hostA, P, "p-side")
	if res := pdCommand(t, hostA, progname.Client, nil, "relay", "add", "r", "--address", relay.Address(), "--register=false", "--dir", P); res.ExitCode != 0 {
		t.Fatalf("relay add r --register=false --dir P exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	cardP := pdCard(t, hostA, P)
	if cardP.Fingerprint != fpP || cardP.Alias != "p-side" {
		t.Fatalf("P's card = fingerprint %s alias %q, want %s and p-side", cardP.Fingerprint, cardP.Alias, fpP)
	}

	if _, addRes := pdAdd(t, hostA, P, cardB.Card, "dialer"); addRes.ExitCode != 0 {
		t.Fatalf("broker add B's card --role dialer --dir P exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
	}
	if got := pawaAliasWhenAdded(t, hostA, P, fpB); got != "b-side" {
		t.Fatalf("P/peers.json alias_when_added for B = %q, want b-side", got)
	}
	if _, addRes := pdAdd(t, hostB, "", cardP.Card, "acceptor"); addRes.ExitCode != 0 {
		t.Fatalf("broker add P's card --role acceptor on B exited %d: %s", addRes.ExitCode, strings.TrimSpace(addRes.Stderr))
	}
	if got := pawaAliasWhenAdded(t, hostB, "", fpP); got != "p-side" {
		t.Fatalf("B's ~/.peers/peers.json alias_when_added for P = %q, want p-side", got)
	}

	if code := hostB.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping B exited %d", code)
	}
	hostB.WriteConfig(t, bConfig("b-new"))
	ebWaitRegistrations(t, relay, 0)

	pdMoveAside(t, hostA, filepath.Join(P, "state"))
	beforePeers := hostA.ReadFile(t, filepath.Join(P, "peers.json"))
	listedP := pdceListBrokers(t, hostA, P)
	if len(listedP) != 1 || listedP[0].Fingerprint != fpB || listedP[0].Alias != "b-side" {
		t.Fatalf("broker list --dir P = %+v, want B %s as b-side", listedP, fpB)
	}

	session := ebStart(t, hostA, ebSpec{
		Name: "pawa-session",
		Args: []string{"--persist-dir", P},
		Env:  map[string]string{ebRelayKeyEnv(ebRelayName): keyCi},
	})
	if peer := pawaWaitSessionPeer(t, session, fpB, "b-side"); !peer.IsPeer || peer.LocalRole != "dialer" {
		t.Fatalf("list_brokers lists B as %+v, want a peer where this side is the dialer", peer)
	}

	r := session.Call(t, "connect_broker", map[string]any{"broker": "b-side"})
	if r.IsError {
		t.Fatalf("connect_broker b-side while B is stopped returned an error: %s", r.Text)
	}
	stopped, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	if stopped.Fingerprint != fpB {
		t.Fatalf("connect_broker b-side returned fingerprint %q, want %s", stopped.Fingerprint, fpB)
	}
	if stopped.LinkOutcome == "" || stopped.LinkOutcome == "established" {
		t.Fatalf("connect_broker b-side while B is stopped returned link_outcome %q, want not established", stopped.LinkOutcome)
	}

	ebStartBroker(t, hostB, "", harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
	rsWaitRegistered(t, relay, 1)

	r = session.Call(t, "connect_broker", map[string]any{"broker": fpB[:12]})
	r.MustOK(t)
	connected, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	if connected.Fingerprint != fpB || connected.LinkOutcome != "established" {
		t.Fatalf("connect_broker %s = fingerprint %q link_outcome %q, want %s and established", fpB[:12], connected.Fingerprint, connected.LinkOutcome, fpB)
	}

	out, state := ebListBrokers(t, session)
	if state != "" {
		t.Fatalf("list_brokers: %s", state)
	}
	entry, ok := pdcePeerByFingerprint(out.Brokers, fpB)
	if !ok || entry.Alias != "b-new" {
		t.Fatalf("list_brokers = %+v, want B %s as b-new", out.Brokers, fpB)
	}

	r = session.Call(t, "connect_broker", map[string]any{"broker": "b-side"})
	r.MustCode(t, "not_found")

	session.StopMCP(t, syscall.SIGTERM)

	afterList := pdceListBrokers(t, hostA, P)
	if len(afterList) != 1 || afterList[0].Fingerprint != fpB || afterList[0].Alias != "b-new" {
		t.Fatalf("broker list --dir P after the session = %+v, want B %s as b-new", afterList, fpB)
	}
	afterPeers := hostA.ReadFile(t, filepath.Join(P, "peers.json"))
	if !bytes.Equal(beforePeers, afterPeers) {
		t.Fatalf("P/peers.json changed during the session:\nbefore: %s\nafter: %s", beforePeers, afterPeers)
	}
}
