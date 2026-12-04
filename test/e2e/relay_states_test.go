//go:build e2e

package e2e

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// The words the relay state takes in both outputs; no other value may appear.
const (
	rsRegistered        = "registered"
	rsRegistering       = "registering"
	rsRegistrationFail  = "registration failed"
	rsRegistrationOff   = "registration off"
	rsUnissuedKeyLength = 52
)

// rsCellSeparator splits a table line the way writeTable pads it: two or more
// spaces, a width no cell value in these tables reaches.
var rsCellSeparator = regexp.MustCompile(`\s{2,}`)

// TestRelayStatesShown checks REQ-broker-discovery-020: five relays on one
// Broker show exactly the four relay states in list_brokers and in the Relays
// table of peers service status, and a restart still shows the unreachable
// relay as registering.
func TestRelayStatesShown(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 2))
	ca := c.CA(t)
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
	faultyLeaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39998"),
		CertPEM: faultyLeaf.CertPEM,
		KeyPEM:  faultyLeaf.KeyPEM,
	})
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}

	relay1.AddUser(t, "alice")
	key, _ := relay1.IssueKey(t, "alice")
	rsWaitKeys(t, relay1, 1)

	hostA := c.Node("hostA")
	unreachable := net.JoinHostPort(c.Addr("relay1", "net"), "39997")
	off := net.JoinHostPort(c.Addr("relay2", "net"), "39990")
	config := harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: key, Register: true},
		harness.RelayEntry{Name: "r2", Address: unreachable, APIKey: key, Register: true},
		harness.RelayEntry{Name: "r3", Address: relay2.Address(), APIKey: rsUnissuedKey("a"), Register: true},
		harness.RelayEntry{Name: "r4", Address: faulty.Addr(), APIKey: "faulty-key", Register: true},
		harness.RelayEntry{Name: "r5", Address: off, APIKey: key, Register: false},
	))
	rsStartBroker(t, hostA, config)
	rsWaitKeys(t, relay1, 1)
	rsWaitRegistered(t, relay1, 1)
	rsSupersede(t, faulty, c, hostA)

	op := rsOperator(t, hostA)
	defer op.End(t)

	want := map[string]string{
		"r1": rsRegistered,
		"r2": rsRegistering,
		"r3": rsRegistrationFail,
		"r4": rsRegistrationFail,
		"r5": rsRegistrationOff,
	}
	rsWaitAllStates(t, op, want)
	rsWaitAllStatusStates(t, hostA, want)
	rsAssertNoOtherStates(t, op, hostA)

	// Restart with R2 still unreachable: it is registering again, not failed.
	if code := hostA.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping the Broker exited %d", code)
	}
	rsStartBroker(t, hostA, config)
	rsWaitRegistered(t, relay1, 1)
	rsSupersede(t, faulty, c, hostA)
	op = rsOperator(t, hostA)
	defer op.End(t)

	rsWaitState(t, op, "r2", rsRegistering)
	rsWaitState(t, op, "r3", rsRegistrationFail)
	rsWaitStatusState(t, hostA, "r2", rsRegistering)
}

// rsDetailPhrases are the five registration failure reasons; each case's detail
// must state its own and none of the others.
var rsDetailPhrases = []string{
	"relay unreachable",
	"relay certificate could not be verified",
	"relay rejected the API key",
	"relay refused: limit exceeded",
	"registration superseded by another registration under the same identity",
}

type rsDetailCase struct {
	name, state, detail string
}

// TestRelayRegistrationFailureDetails checks REQ-broker-discovery-022: for each
// reason a registration fails, the state and a separate, distinguishable detail
// appear in list_brokers and in the Relays table of peers service status. A
// Broker refuses more than four registering relays, so each case runs alone.
func TestRelayRegistrationFailureDetails(t *testing.T) {
	t.Parallel()

	cases := []rsDetailCase{
		{name: "unreachable", state: rsRegistering, detail: rsDetailPhrases[0]},
		{name: "unverified", state: rsRegistering, detail: rsDetailPhrases[1]},
		{name: "rejected", state: rsRegistrationFail, detail: rsDetailPhrases[2]},
		{name: "limited", state: rsRegistering, detail: rsDetailPhrases[3]},
		{name: "superseded", state: rsRegistrationFail, detail: rsDetailPhrases[4]},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rsRunRegistrationCase(t, tc)
		})
	}
}

func rsRunRegistrationCase(t *testing.T, tc rsDetailCase) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	hostA := c.Node("hostA")
	apiKey := rsUnissuedKey("z")
	address := net.JoinHostPort(c.Addr("relay1", "net"), "39995")
	var faulty *harness.FaultyRelay

	switch tc.name {
	case "unreachable":
		// No listener on that port.
	case "unverified":
		secondCA, err := node.NewTestCA()
		if err != nil {
			t.Fatalf("creating the second certificate authority: %v", err)
		}
		leaf, err := secondCA.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
		if err != nil {
			t.Fatalf("issuing the untrusted relay certificate: %v", err)
		}
		f := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
			Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39991"),
			CertPEM: leaf.CertPEM,
			KeyPEM:  leaf.KeyPEM,
		})
		address = f.Addr()
	case "rejected":
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		address = relay.Address()
	case "limited":
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
			ConfigYAML: "user_limits:\n  alice:\n    registrations: 1\n",
		})
		relay.AddUser(t, "alice")
		key, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		// Host B occupies the only registration slot of alice.
		hostB := c.Node("hostB")
		rsStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "occupier", Address: relay.Address(), APIKey: key, Register: true},
		)))
		rsWaitRegistered(t, relay, 1)
		address = relay.Address()
		apiKey = key
	case "superseded":
		leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
		if err != nil {
			t.Fatalf("issuing the faulty relay certificate: %v", err)
		}
		faulty = c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
			Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39996"),
			CertPEM: leaf.CertPEM,
			KeyPEM:  leaf.KeyPEM,
		})
		address = faulty.Addr()
	}

	rsStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: address, APIKey: apiKey, Register: true})))
	if faulty != nil {
		rsSupersede(t, faulty, c, hostA)
	}

	op := rsOperator(t, hostA)
	defer op.End(t)
	rsWaitRelay(t, op, "r", tc.state, tc.detail)
	rsWaitStatusRelay(t, hostA, "r", tc.state, tc.detail)
	rsAssertDetailOnly(t, op, hostA, "r", tc.detail)
}

// rsAssertDetailOnly checks that the relay's detail states phrase and none of
// the other cases' phrases, in both outputs.
func rsAssertDetailOnly(t *testing.T, session *harness.Session, host *harness.Node, name, phrase string) {
	t.Helper()
	r := session.Call(t, "list_brokers", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	var detail string
	for _, relay := range out.Relays {
		if relay.Name == name {
			detail = relay.Detail
		}
	}
	if !strings.Contains(detail, phrase) {
		t.Fatalf("list_brokers detail is %q, want it to state %q", detail, phrase)
	}
	for _, other := range rsDetailPhrases {
		if other != phrase && strings.Contains(detail, other) {
			t.Fatalf("list_brokers detail %q also reads as %q", detail, other)
		}
	}
	relays, err := rsStatusRelays(t, host)
	if err != nil {
		t.Fatalf("%v", err)
	}
	statusDetail := relays[name].Detail
	if !strings.Contains(statusDetail, phrase) {
		t.Fatalf("peers service status detail is %q, want it to state %q", statusDetail, phrase)
	}
	for _, other := range rsDetailPhrases {
		if other != phrase && strings.Contains(statusDetail, other) {
			t.Fatalf("peers service status detail %q also reads as %q", statusDetail, other)
		}
	}
}

func rsUnissuedKey(letter string) string {
	return "prk_" + strings.Repeat(letter, rsUnissuedKeyLength)
}

func rsStartBroker(t *testing.T, host *harness.Node, config string) harness.BrokerStart {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

func rsOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rsWaitKeys(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts its issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
}

func rsWaitRegistered(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

// rsSupersede makes the faulty relay supersede the Broker's current
// registration there, waiting for that registration to arrive first.
func rsSupersede(t *testing.T, faulty *harness.FaultyRelay, c *harness.Cluster, host *harness.Node) {
	t.Helper()
	id := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, host))
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the faulty relay", func() (bool, string) {
		return faulty.Registered(t, id), "no registration"
	})
	if !faulty.Supersede(t, id) {
		t.Fatalf("the faulty relay has no registration %s to supersede", id)
	}
}

// rsRendezvousID derives the id a Broker with fingerprint fp registers under at
// relayAddr.
func rsRendezvousID(t *testing.T, relayAddr, fingerprint string) string {
	t.Helper()
	raw, err := hex.DecodeString(fingerprint)
	if err != nil || len(raw) != 32 {
		t.Fatalf("fingerprint %q is not 32 bytes of hex: %v", fingerprint, err)
	}
	var fp [32]byte
	copy(fp[:], raw)
	id, err := relayaddr.ID(relayAddr, fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id at %s: %v", relayAddr, err)
	}
	return id
}

// rsIdentityFingerprint returns the Broker identity fingerprint in lowercase
// hex, read from the certificate the account stores.
func rsIdentityFingerprint(t *testing.T, host *harness.Node) string {
	t.Helper()
	path := filepath.Join(host.AccountHome(), ".peers", "identity.crt")
	block, _ := pem.Decode(host.ReadFile(t, path))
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

// rsWaitState waits until list_brokers shows the named relay in state.
func rsWaitState(t *testing.T, session *harness.Session, name, state string) {
	t.Helper()
	rsWaitRelay(t, session, name, state, "")
}

// rsWaitRelay waits until list_brokers shows the named relay in state with a
// detail containing detail (when non-empty).
func rsWaitRelay(t *testing.T, session *harness.Session, name, state, detail string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "relay "+name+" is "+state, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, relay := range out.Relays {
			if relay.Name != name {
				continue
			}
			if relay.State != state {
				return false, fmt.Sprintf("state is %q (%s), want %q", relay.State, relay.Detail, state)
			}
			if detail != "" && !strings.Contains(relay.Detail, detail) {
				return false, fmt.Sprintf("detail is %q, want it to state %q", relay.Detail, detail)
			}
			return true, ""
		}
		return false, "the relay is not listed"
	})
}

// rsListBrokers calls list_brokers within deadline.
func rsListBrokers(t *testing.T, session *harness.Session, deadline time.Time) (mcpserver.ListBrokersOut, error) {
	t.Helper()
	r, err := session.PollCall(t, deadline, "list_brokers", nil)
	if err != nil {
		return mcpserver.ListBrokersOut{}, err
	}
	if r.IsError {
		return mcpserver.ListBrokersOut{}, fmt.Errorf("%s", r.Text)
	}
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		return mcpserver.ListBrokersOut{}, fmt.Errorf("decoding list_brokers: %w", err)
	}
	return out, nil
}

func rsWaitAllStates(t *testing.T, session *harness.Session, want map[string]string) {
	t.Helper()
	for name, state := range want {
		rsWaitState(t, session, name, state)
	}
}

// rsWaitStatusState waits until peers service status shows the relay in state.
func rsWaitStatusState(t *testing.T, host *harness.Node, name, state string) {
	t.Helper()
	rsWaitStatusRelay(t, host, name, state, "")
}

func rsWaitStatusRelay(t *testing.T, host *harness.Node, name, state, detail string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers service status shows "+name+" as "+state, func() (bool, string) {
		relays, err := rsStatusRelays(t, host)
		if err != nil {
			return false, err.Error()
		}
		got, ok := relays[name]
		if !ok {
			return false, "the relay is not in the Relays table"
		}
		if got.State != state {
			return false, fmt.Sprintf("state is %q (%s), want %q", got.State, got.Detail, state)
		}
		if detail != "" && !strings.Contains(got.Detail, detail) {
			return false, fmt.Sprintf("detail is %q, want it to state %q", got.Detail, detail)
		}
		return true, ""
	})
}

func rsWaitAllStatusStates(t *testing.T, host *harness.Node, want map[string]string) {
	t.Helper()
	for name, state := range want {
		rsWaitStatusState(t, host, name, state)
	}
}

// rsStatusRelay is one row of the Relays table.
type rsStatusRelay struct {
	State  string
	Detail string
}

// rsStatusRelays runs peers service status and parses its Relays table.
func rsStatusRelays(t *testing.T, host *harness.Node) (map[string]rsStatusRelay, error) {
	t.Helper()
	res := host.Exec(t, []string{"/usr/local/bin/peers", "service", "status"}, nil)
	if res.ExitCode != 0 {
		return nil, fmt.Errorf("peers service status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	lines := strings.Split(res.Stdout, "\n")
	out := map[string]rsStatusRelay{}
	for i := 0; i < len(lines); i++ {
		if !strings.HasPrefix(strings.TrimSpace(lines[i]), "Relays (") {
			continue
		}
		if i+1 >= len(lines) {
			return nil, fmt.Errorf("the Relays heading has no table")
		}
		header := rsCellSeparator.Split(strings.TrimSpace(lines[i+1]), -1)
		stateAt, detailAt := rsColumn(header, "STATE"), rsColumn(header, "DETAIL")
		if stateAt < 0 || detailAt < 0 {
			return nil, fmt.Errorf("the Relays table header has no STATE or DETAIL: %v", header)
		}
		for _, line := range lines[i+2:] {
			if strings.TrimSpace(line) == "" {
				break
			}
			cells := rsCellSeparator.Split(strings.TrimSpace(line), -1)
			if len(cells) <= detailAt {
				return nil, fmt.Errorf("the Relays row %q has %d cells, want at least %d", line, len(cells), detailAt+1)
			}
			out[cells[0]] = rsStatusRelay{State: cells[stateAt], Detail: cells[detailAt]}
		}
		break
	}
	return out, nil
}

func rsColumn(header []string, name string) int {
	for i, cell := range header {
		if cell == name {
			return i
		}
	}
	return -1
}

// rsAssertNoOtherStates checks that neither output carries a state word outside
// the four the requirement names.
func rsAssertNoOtherStates(t *testing.T, session *harness.Session, host *harness.Node) {
	t.Helper()
	allowed := map[string]bool{
		rsRegistered: true, rsRegistering: true, rsRegistrationFail: true, rsRegistrationOff: true,
	}
	r := session.Call(t, "list_brokers", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	for _, relay := range out.Relays {
		if !allowed[relay.State] {
			t.Errorf("list_brokers shows relay %s in state %q, not one of the four", relay.Name, relay.State)
		}
	}
	relays, err := rsStatusRelays(t, host)
	if err != nil {
		t.Fatalf("%v", err)
	}
	for name, relay := range relays {
		if !allowed[relay.State] {
			t.Errorf("peers service status shows relay %s in state %q, not one of the four", name, relay.State)
		}
	}
}
