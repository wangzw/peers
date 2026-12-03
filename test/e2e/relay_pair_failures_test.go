//go:build e2e

package e2e

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	rpfRelayName = "r1"
	// rpfWaitedKeyLength is the length of a well-formed relay API key the relay
	// never issued, so it is refused for its value rather than its shape.
	rpfUnissuedKeyLength = 52
)

// TestRelayPairingFailureReasons checks the failure reasons a pairing through a
// relay reports: a relay that cannot be reached or verified, a relay that
// refuses the key, an address that names a relay the Broker holds no key for,
// an id registered only at another relay, and a pairing key that is simply
// wrong. Each case runs through connect_broker and through peers broker
// connect and must state its own reason.
func TestRelayPairingFailureReasons(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(4, 2))
	clusterCA := c.CA(t)
	secondCA, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the second test certificate authority: %v", err)
	}
	// relay2 presents a certificate no Broker node trusts except A, so a dial
	// from B fails verification while A can still register there.
	secondLeaf, err := secondCA.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the relay2 certificate: %v", err)
	}
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{Leaf: &secondLeaf})

	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, clusterCA.CertPEM())
	}
	c.TrustCA(t, "hostA", secondCA.CertPEM())

	relay1.AddUser(t, "alice")
	keyA1, _ := relay1.IssueKey(t, "alice")
	relay1.AddUser(t, "bob")
	keyB1, _ := relay1.IssueKey(t, "bob")
	relay2.AddUser(t, "alice")
	keyA2, _ := relay2.IssueKey(t, "alice")
	rpfWaitKeys(t, relay1, 2)
	rpfWaitKeys(t, relay2, 1)

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	rpfStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rpfRelayName, Address: relay1.Address(), APIKey: keyA1, Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyA2, Register: true},
	)))
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rpfRelayName, Address: relay1.Address(), APIKey: keyB1, Register: false},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: rpfUnissuedKey("a"), Register: false},
	)))
	rpfStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rpfRelayName, Address: relay1.Address(), APIKey: rpfUnissuedKey("b"), Register: false},
	)))
	rpfStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers))
	rpfWaitRegistered(t, relay1, 1)
	rpfWaitRegistered(t, relay2, 1)

	opA := rpfOperator(t, hostA)
	defer opA.End(t)
	opB := rpfOperator(t, hostB)
	defer opB.End(t)
	opC := rpfOperator(t, hostC)
	defer opC.End(t)
	opD := rpfOperator(t, hostD)
	defer opD.End(t)

	cases := make([]rpfCase, 0, 6)

	t.Run("REQ-relay-016 relay unreachable", func(t *testing.T) {
		key := rpfCreateKey(t, opA)
		address := rpfAddressAt(t, key, relay1.Address())
		undo := c.Block(t, "hostB", c.Addr("relay1", "net"))
		defer undo()
		cases = append(cases, rpfCheck(t, "relay unreachable", hostB, opB, address, key.Key,
			"relay unreachable", "relay_failed"))
	})

	t.Run("REQ-relay-016 relay certificate could not be verified", func(t *testing.T) {
		key := rpfCreateKey(t, opA)
		address := rpfAddressAt(t, key, relay2.Address())
		cases = append(cases, rpfCheck(t, "relay certificate could not be verified", hostB, opB, address, key.Key,
			"relay certificate could not be verified", "relay_failed"))
	})

	t.Run("REQ-relay-016 relay rejected the API key", func(t *testing.T) {
		key := rpfCreateKey(t, opA)
		address := rpfAddressAt(t, key, relay1.Address())
		cases = append(cases, rpfCheck(t, "relay rejected the API key", hostC, opC, address, key.Key,
			"relay rejected the API key", "relay_failed"))
	})

	t.Run("REQ-broker-pairing-046 no API key for the relay", func(t *testing.T) {
		key := rpfCreateKey(t, opA)
		address := rpfAddressAt(t, key, relay1.Address())
		got := rpfCheck(t, "no API key for the relay", hostD, opD, address, key.Key,
			"no API key for the relay named in the address", "relay_failed")
		cases = append(cases, got)
		if aFingerprint, dFingerprint := rpfIdentityFingerprint(t, hostA), rpfIdentityFingerprint(t, hostD); aFingerprint != "" && dFingerprint != "" {
			if rpfLists(t, hostA, dFingerprint) {
				t.Fatalf("A lists D after a pairing that failed for want of a relay key")
			}
			if rpfLists(t, hostD, aFingerprint) {
				t.Fatalf("D lists A after a pairing that failed for want of a relay key")
			}
		}
	})

	t.Run("REQ-relay-013 id registered only at another relay", func(t *testing.T) {
		key := rpfCreateKey(t, opA)
		fingerprint := rpfIdentityFingerprint(t, hostA)
		var fp [32]byte
		copy(fp[:], rpfDecodeFingerprint(t, fingerprint))
		id, err := relayaddr.ID(relay2.Address(), fp)
		if err != nil {
			t.Fatalf("deriving A's rendezvous id at relay2: %v", err)
		}
		address := relayaddr.Format(relay1.Address(), id)
		syns := c.SYNCounter(t, "relay1", harness.Outbound, c.Addr("relay2", "net"), 17444)
		before := syns()
		cases = append(cases, rpfCheck(t, "target not registered at the relay", hostB, opB, address, key.Key,
			"target not registered at the relay", "relay_failed"))
		if after := syns(); after != before {
			t.Fatalf("relay1 opened %d TCP connections towards relay2 while refusing an id it does not hold; want none", after-before)
		}
	})

	t.Run("REQ-broker-pairing-011 wrong pairing key is not a relay failure", func(t *testing.T) {
		key := rpfCreateKey(t, opA)
		address := rpfAddressAt(t, key, relay1.Address())
		got := rpfCheck(t, "wrong pairing key", hostB, opB, address, "definitely-not-the-key", "invalid", "pairing_rejected")
		cases = append(cases, got)
		aFingerprint, bFingerprint := rpfIdentityFingerprint(t, hostA), rpfIdentityFingerprint(t, hostB)
		if rpfLists(t, hostA, bFingerprint) {
			t.Fatalf("A lists B after a pairing with a wrong key")
		}
		if rpfLists(t, hostB, aFingerprint) {
			t.Fatalf("B lists A after a pairing with a wrong key")
		}
	})

	rpfDistinguishable(t, cases)
}

// rpfCase is one reported reason and the phrase it must carry.
type rpfCase struct {
	name string
	want string
	tool string
}

// rpfCheck runs one case through connect_broker and through peers broker
// connect, requiring code and want in both results, and returns the tool
// result text for the pairwise comparison.
func rpfCheck(t *testing.T, name string, host *harness.Node, session *harness.Session, address, key, want, code string) rpfCase {
	t.Helper()

	tool := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	if !tool.IsError {
		t.Fatalf("%s: connect_broker succeeded: %s", name, tool.Text)
	}
	tool.MustCode(t, code)
	if !strings.Contains(tool.Text, want) {
		t.Fatalf("%s: the tool result %q does not state %q", name, tool.Text, want)
	}

	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", address, "--key", key}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("%s: peers broker connect succeeded: %s", name, res.Stdout)
	}
	combined := res.Stdout + res.Stderr
	if !strings.Contains(combined, code) {
		t.Fatalf("%s: peers broker connect printed %q, want the code %q", name, combined, code)
	}
	if !strings.Contains(combined, want) {
		t.Fatalf("%s: peers broker connect printed %q, want it to state %q", name, combined, want)
	}
	return rpfCase{name: name, want: want, tool: tool.Text}
}

// rpfDistinguishable checks that no case's text carries another case's reason.
func rpfDistinguishable(t *testing.T, cases []rpfCase) {
	t.Helper()
	for i := range cases {
		for j := range cases {
			if i == j {
				continue
			}
			if strings.Contains(cases[i].tool, cases[j].want) {
				t.Errorf("%s: the reason %q also reads as %s", cases[i].name, cases[i].want, cases[j].name)
			}
		}
	}
}

func rpfUnissuedKey(letter string) string {
	return "prk_" + strings.Repeat(letter, rpfUnissuedKeyLength)
}

func rpfStartBroker(t *testing.T, host *harness.Node, config string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func rpfOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rpfCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

// rpfAddressAt returns the shown address that names relayAddr.
func rpfAddressAt(t *testing.T, key mcpserver.CreatePairingKeyOut, relayAddr string) string {
	t.Helper()
	want := "relay://" + relayAddr + "/"
	for _, address := range key.Addresses {
		if strings.Contains(address, want) {
			return address
		}
	}
	t.Fatalf("the pairing key shows no address at %s: %v", relayAddr, key.Addresses)
	return ""
}

func rpfWaitKeys(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts its issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
}

func rpfWaitRegistered(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

// rpfIdentityFingerprint returns the Broker's identity fingerprint in lowercase
// hex, read from the certificate the account stores.
func rpfIdentityFingerprint(t *testing.T, host *harness.Node) string {
	t.Helper()
	path := filepath.Join(host.AccountHome(), ".peers", "identity.crt")
	data := host.ReadFile(t, path)
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("%s is not a PEM certificate", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

func rpfDecodeFingerprint(t *testing.T, text string) []byte {
	t.Helper()
	out, err := hex.DecodeString(text)
	if err != nil || len(out) != 32 {
		t.Fatalf("fingerprint %q is not 32 bytes of hex: %v", text, err)
	}
	return out
}

// rpfLists reports whether the Broker's peer list holds fingerprint.
func rpfLists(t *testing.T, host *harness.Node, fingerprint string) bool {
	t.Helper()
	resp, detail := host.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if hex.EncodeToString(broker.GetFingerprint()) == fingerprint {
			return true
		}
	}
	return false
}
