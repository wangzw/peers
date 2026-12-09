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
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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
// table of peers-broker status, and a restart still shows the unreachable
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
	config := harness.ConfigYAML(harness.FastTimers)
	relays := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: key, Register: true},
		harness.RelayEntry{Name: "r2", Address: unreachable, APIKey: key, Register: true},
		harness.RelayEntry{Name: "r3", Address: relay2.Address(), APIKey: rsUnissuedKey("a"), Register: true},
		harness.RelayEntry{Name: "r4", Address: faulty.Addr(), APIKey: relayKeyOf("faulty"), Register: true},
		harness.RelayEntry{Name: "r5", Address: off, APIKey: key, Register: false},
	)
	rsStartBroker(t, hostA, config, relays)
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
	rsStartBroker(t, hostA, config, relays)
	rsWaitRegistered(t, relay1, 1)
	rsSupersede(t, faulty, c, hostA)
	op = rsOperator(t, hostA)
	defer op.End(t)

	rsWaitState(t, op, "r2", rsRegistering)
	rsWaitState(t, op, "r3", rsRegistrationFail)
	rsWaitStatusState(t, hostA, "r2", rsRegistering)
}

// rsDetailCase is one registration failure reason: the state it leaves, the
// phrases its detail must state, the phrase that tells it from every other case,
// and whether the detail must also state when the next attempt is.
type rsDetailCase struct {
	name     string
	state    string
	phrases  []string
	distinct string
	waiting  bool
}

// rsDetailCases are the eleven reasons of REQ-broker-discovery-022. The three
// "relay unreachable" and the two certificate causes share a leading phrase and
// are told apart by the cause each sentence names.
var rsDetailCases = []rsDetailCase{
	{name: "unreachable", state: rsRegistering, waiting: true,
		phrases:  []string{"relay unreachable", "the connection to the relay failed"},
		distinct: "the connection to the relay failed"},
	{name: "not version 2", state: rsRegistering, waiting: true,
		phrases:  []string{"relay unreachable", "does not speak relay protocol version 2"},
		distinct: "does not speak relay protocol version 2"},
	{name: "unverified", state: rsRegistering, waiting: true,
		phrases:  []string{"relay certificate could not be verified", "untrusted authority"},
		distinct: "untrusted authority"},
	{name: "self-signed", state: rsRegistering, waiting: true,
		phrases: []string{"relay certificate could not be verified", "self-signed certificate",
			"peers relay change r --trust-self-signed", "relays.r.trust_self_signed"},
		distinct: "peers relay change r --trust-self-signed"},
	{name: "key unknown", state: rsRegistrationFail,
		phrases:  []string{"relay rejected the API key", "the relay does not know this key"},
		distinct: "the relay does not know this key"},
	{name: "key revoked", state: rsRegistrationFail,
		phrases:  []string{"relay rejected the API key", "the key was revoked"},
		distinct: "the key was revoked"},
	{name: "user disabled", state: rsRegistrationFail,
		phrases:  []string{"relay rejected the API key", "the relay user of this key is disabled"},
		distinct: "the relay user of this key is disabled"},
	{name: "limit", state: rsRegistering, waiting: true,
		phrases:  []string{"relay refused: this relay user exceeded a limit", "registrations (1)"},
		distinct: "registrations (1)"},
	{name: "superseded", state: rsRegistrationFail,
		phrases:  []string{"superseded by another registration under the same identity"},
		distinct: "superseded by another registration under the same identity"},
	{name: "address mismatch", state: rsRegistrationFail,
		phrases:  []string{"must match"},
		distinct: "must match"},
	{name: "invalid value", state: rsRegistering, waiting: true,
		phrases:  []string{"relay unreachable", "protocol error (user)"},
		distinct: "protocol error (user)"},
}

// TestRelayRegistrationFailureDetails checks REQ-broker-discovery-022: for each
// reason a registration fails, the state and a separate, distinguishable detail
// appear in list_brokers and in the Relays table of peers-broker status, and
// while the Broker waits the detail states until when. A Broker refuses more
// than four registering relays, so each case runs alone.
func TestRelayRegistrationFailureDetails(t *testing.T) {
	t.Parallel()

	for _, tc := range rsDetailCases {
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
	phrases := append([]string(nil), tc.phrases...)
	var faulty *harness.FaultyRelay
	supersede := false
	linkProfile := ""

	switch tc.name {
	case "unreachable":
		// No listener on that port.
	case "not version 2":
		faulty = rsScriptedRelay(t, c, "relay1", "39994", "")
		faulty.RefuseEndpoint(t, "all", harness.FaultyRefusal{
			Code:      string(relayproto.CodeUnsupportedVersion),
			Supported: []int{3},
		})
		address = faulty.Addr()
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
	case "self-signed":
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Mode: harness.RelayModeSelfSigned})
		address = relay.Address()
	case "key unknown":
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		address = relay.Address()
	case "key revoked":
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relay.AddUser(t, "alice")
		key, id := relay.IssueKey(t, "alice")
		if res := relay.Command(t, "key", "revoke", id); res.ExitCode != 0 {
			t.Fatalf("peers-relay key revoke exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		address = relay.Address()
		apiKey = key
	case "user disabled":
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		relay.AddUser(t, "alice")
		key, _ := relay.IssueKey(t, "alice")
		if res := relay.Command(t, "user", "disable", "alice"); res.ExitCode != 0 {
			t.Fatalf("peers-relay user disable exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		address = relay.Address()
		apiKey = key
	case "limit":
		// The relay answers user_limit throughout the wait because the Broker's
		// 30-second reconnect waits keep its retries below the relay's per-key
		// rate, which is derived from the user's registration limit; a faster
		// retry loop exhausts it, after which the relay answers rate_limited,
		// whose text names no limit.
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
			ConfigYAML: "user_limits:\n  alice:\n    registrations: 1\n",
		})
		relay.AddUser(t, "alice")
		key, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)
		// Host B occupies the only registration slot of alice.
		hostB := c.Node("hostB")
		rsStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
			harness.RelayEntry{Name: "occupier", Address: relay.Address(), APIKey: key, Register: true},
		))
		rsWaitRegistered(t, relay, 1)
		address = relay.Address()
		apiKey = key
		linkProfile = "link:\n  reconnect_min: 30s\n  reconnect_max: 30s\n  reconnect_grace: 30s\n"
	case "superseded":
		faulty = rsScriptedRelay(t, c, "relay1", "39996", "")
		address = faulty.Addr()
		supersede = true
	case "address mismatch":
		stated := net.JoinHostPort(c.Addr("relay1", "net"), "39993")
		faulty = rsScriptedRelay(t, c, "relay1", "39992", stated)
		address = faulty.Addr()
		phrases = append(phrases, stated, address)
	case "invalid value":
		faulty = rsScriptedRelay(t, c, "relay1", "39990", "")
		faulty.StateValues(t, harness.FaultyValues{User: "bad\nuser"})
		address = faulty.Addr()
	}

	parts := []string{harness.FastTimers}
	if linkProfile != "" {
		parts = append(parts, linkProfile)
	}
	relays := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: address, APIKey: apiKey, Register: true})
	rsStartBroker(t, hostA, harness.ConfigYAML(parts...), relays)
	if supersede {
		rsSupersede(t, faulty, c, hostA)
	}

	op := rsOperator(t, hostA)
	defer op.End(t)
	rsWaitRelay(t, op, "r", tc.state, tc.distinct)
	rsWaitStatusRelay(t, hostA, "r", tc.state, tc.distinct)
	rsAssertDetailOnly(t, op, hostA, "r", tc, phrases)
}

// rsScriptedRelay starts a scripted relay on nodeName at port presenting a
// cluster certificate for the node's address; a non-empty stated address is the
// canonical address it reports in place of its own.
func rsScriptedRelay(t *testing.T, c *harness.Cluster, nodeName, port, stated string) *harness.FaultyRelay {
	t.Helper()
	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{c.Addr(nodeName, "net")}})
	if err != nil {
		t.Fatalf("issuing the scripted relay certificate on %s: %v", nodeName, err)
	}
	return c.StartFaultyRelay(t, nodeName, harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr(nodeName, "net"), port),
		Address: stated,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
}

// rsAssertDetailOnly checks that the relay's detail states every phrase of the
// case and none of the other cases' distinguishing phrases, in both outputs, and
// while the Broker waits, until when it waits.
func rsAssertDetailOnly(t *testing.T, session *harness.Session, host *harness.Node, name string, tc rsDetailCase, phrases []string) {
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
	rsAssertDetailPhrases(t, "list_brokers detail", detail, tc, phrases)
	relays, err := rsStatusRelays(t, host)
	if err != nil {
		t.Fatalf("%v", err)
	}
	rsAssertDetailPhrases(t, "peers-broker status detail", relays[name].Detail, tc, phrases)
	if tc.waiting {
		rsWaitWaiting(t, session, host, name)
	}
}

// rsAssertDetailPhrases checks that detail states every phrase and none of the
// other cases' distinguishing phrases.
func rsAssertDetailPhrases(t *testing.T, what, detail string, tc rsDetailCase, phrases []string) {
	t.Helper()
	for _, phrase := range phrases {
		if !strings.Contains(detail, phrase) {
			t.Fatalf("%s is %q, want it to state %q", what, detail, phrase)
		}
	}
	for _, other := range rsDetailCases {
		if other.name == tc.name {
			continue
		}
		if strings.Contains(detail, other.distinct) {
			t.Fatalf("%s %q also reads as %s (%q)", what, detail, other.name, other.distinct)
		}
	}
}

// rsWaitWaiting waits until both outputs state when the next attempt is, and
// that time parses and is not in the past beyond the poll bound.
func rsWaitWaiting(t *testing.T, session *harness.Session, host *harness.Node, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the relay detail states when the next attempt is", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		var detail string
		for _, relay := range out.Relays {
			if relay.Name == name {
				detail = relay.Detail
			}
		}
		if err := rsCheckNextAttempt(detail); err != nil {
			return false, "list_brokers detail: " + err.Error()
		}
		relays, statusErr := rsStatusRelays(t, host)
		if statusErr != nil {
			return false, statusErr.Error()
		}
		if err := rsCheckNextAttempt(relays[name].Detail); err != nil {
			return false, "peers-broker status detail: " + err.Error()
		}
		return true, ""
	})
}

// rsCheckNextAttempt checks that detail states a next attempt time that parses
// as RFC3339 and is not before the poll time minus the poll bound.
func rsCheckNextAttempt(detail string) error {
	const marker = "next attempt at "
	at := strings.Index(detail, marker)
	if at < 0 {
		return fmt.Errorf("detail is %q, want %q", detail, marker)
	}
	rest := strings.TrimSpace(detail[at+len(marker):])
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return fmt.Errorf("detail is %q, want a time after %q", detail, marker)
	}
	next, err := time.Parse(time.RFC3339, fields[0])
	if err != nil {
		return fmt.Errorf("detail states %q after %q, which is not a time: %v", fields[0], marker, err)
	}
	if next.Before(time.Now().Add(-harness.EventTimeout)) {
		return fmt.Errorf("detail states the next attempt at %s, in the past by more than %s", next.Format(time.RFC3339), harness.EventTimeout)
	}
	return nil
}

func rsUnissuedKey(letter string) string {
	return "prk_" + strings.Repeat(letter, rsUnissuedKeyLength)
}

func rsStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) harness.BrokerStart {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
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
func rsWaitRelay(t *testing.T, session *harness.Session, name, state string, details ...string) {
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
			for _, want := range details {
				if !strings.Contains(relay.Detail, want) {
					return false, fmt.Sprintf("detail is %q, want it to state %q", relay.Detail, want)
				}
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

// rsWaitStatusState waits until peers-broker status shows the relay in state.
func rsWaitStatusState(t *testing.T, host *harness.Node, name, state string) {
	t.Helper()
	rsWaitStatusRelay(t, host, name, state, "")
}

func rsWaitStatusRelay(t *testing.T, host *harness.Node, name, state string, details ...string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers-broker status shows "+name+" as "+state, func() (bool, string) {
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
		for _, want := range details {
			if !strings.Contains(got.Detail, want) {
				return false, fmt.Sprintf("detail is %q, want it to state %q", got.Detail, want)
			}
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

// rsStatusRelays runs peers-broker status and parses its Relays table.
func rsStatusRelays(t *testing.T, host *harness.Node) (map[string]rsStatusRelay, error) {
	t.Helper()
	res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status"}, progname.Broker, nil)
	if res.ExitCode != 0 {
		return nil, fmt.Errorf("peers-broker status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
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
			t.Errorf("peers-broker status shows relay %s in state %q, not one of the four", name, relay.State)
		}
	}
}
