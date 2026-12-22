//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"net"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// jsonStatusFingerprintPattern matches a Broker fingerprint.
var jsonStatusFingerprintPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// pairingKeyJSONDoc is the `peers key create --json` document. Note is a pointer
// so a stray member is visible.
type pairingKeyJSONDoc struct {
	Format         int      `json:"format"`
	Level          string   `json:"level"`
	Key            string   `json:"key"`
	ExpiresAt      string   `json:"expires_at"`
	ShownAddresses []string `json:"shown_addresses"`
	ConnectPrompt  string   `json:"connect_prompt"`
	Note           *string  `json:"note"`
}

// brokerConnectJSONDoc is the `peers broker connect --json` document.
type brokerConnectJSONDoc struct {
	Format int    `json:"format"`
	Level  string `json:"level"`
	mcpserver.ConnectBrokerOut
}

// brokerListJSONDoc is the `peers broker list --json` document.
type brokerListJSONDoc struct {
	Format  int                   `json:"format"`
	Brokers []mcpserver.BrokerOut `json:"brokers"`
}

// decodeOneLineJSON parses one compact JSON document on one line and checks
// that format is its first member.
func decodeOneLineJSON[T any](t *testing.T, what, out string) T {
	t.Helper()
	if n := strings.Count(out, "\n"); n != 1 {
		t.Fatalf("%s wrote %d newlines, want one document on one line:\n%s", what, n, out)
	}
	body := strings.TrimSuffix(out, "\n")
	if !strings.HasPrefix(body, `{"format":1,`) {
		t.Fatalf("%s does not begin with format 1:\n%s", what, out)
	}
	var v T
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("%s does not parse: %v\n%s", what, err, out)
	}
	return v
}

// assertAbsent fails when data contains any of secrets.
func assertAbsent(t *testing.T, what string, data []byte, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		if secret != "" && bytes.Contains(data, []byte(secret)) {
			t.Fatalf("%s contains %q", what, secret)
		}
	}
}

// assertExpiresAt checks that expires is the run's start plus lifetime, allowing
// for the second the document truncates to and the run's own latency.
func assertExpiresAt(t *testing.T, what string, expires, start time.Time, lifetime time.Duration) {
	t.Helper()
	if d := expires.Sub(start.Add(lifetime)); d < -2*time.Second || d > 5*time.Second {
		t.Fatalf("%s = %s, want the run's start plus %s (%s to %s)",
			what, expires.Format(time.RFC3339), lifetime,
			start.Add(lifetime).Add(-2*time.Second).Format(time.RFC3339),
			start.Add(lifetime).Add(5*time.Second).Format(time.RFC3339))
	}
}

func findBrokerOut(entries []mcpserver.BrokerOut, alias string) (mcpserver.BrokerOut, bool) {
	for _, b := range entries {
		if b.Alias == alias {
			return b, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// stableBrokerOutJSON is the part of a broker list entry that does not change
// over time, for comparing the document with the list_brokers result.
func stableBrokerOutJSON(t *testing.T, b mcpserver.BrokerOut) string {
	t.Helper()
	subset := struct {
		Alias        string                 `json:"alias"`
		Fingerprint  string                 `json:"fingerprint"`
		Addresses    []mcpserver.AddressOut `json:"advertised_addresses"`
		IsPeer       bool                   `json:"is_peer"`
		Ephemeral    bool                   `json:"ephemeral"`
		Status       string                 `json:"status"`
		Role         string                 `json:"role"`
		LinkPath     string                 `json:"link_path"`
		RelayAddress string                 `json:"relay_address"`
	}{
		Alias:        b.Alias,
		Fingerprint:  b.Fingerprint,
		Addresses:    b.Addresses,
		IsPeer:       b.IsPeer,
		Ephemeral:    b.Ephemeral,
		Status:       b.Status,
		Role:         b.LocalRole,
		LinkPath:     b.LinkPath,
		RelayAddress: b.RelayAddress,
	}
	data, err := json.Marshal(subset)
	if err != nil {
		t.Fatalf("marshal the stable broker entry: %v", err)
	}
	return string(data)
}

// TestJSONOutputPairing covers the JSON output of the pairing commands end to
// end on two user Brokers: peers key create --json on A, peers broker connect
// --json on B with those values, peers broker list --json on both, a refused
// key, and the no-Broker failure.
func TestJSONOutputPairing(t *testing.T) {
	t.Parallel()
	const peers = "/usr/local/bin/peers"
	c := harness.Up(t, harness.TopoFlat(2))
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	lkStartBroker(t, aNode, lkConfig())
	lkStartBroker(t, bNode, lkConfig())

	opA := lkOperator(t, aNode)
	defer opA.End(t)
	opB := lkOperator(t, bNode)
	defer opB.End(t)

	var key, keyAddr, promptLine string

	t.Run("REQ-broker-pairing-069 key create --json", func(t *testing.T) {
		start := time.Now()
		res := aNode.Exec(t, []string{peers, "key", "create", "--json"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers key create --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		doc := decodeOneLineJSON[pairingKeyJSONDoc](t, "peers key create --json", res.Stdout)
		if doc.Format != 1 {
			t.Errorf("format = %d, want 1", doc.Format)
		}
		if doc.Level != "user" {
			t.Errorf("level = %q, want user", doc.Level)
		}
		if doc.Key == "" {
			t.Error("the document carries no key")
		}
		expires, err := time.Parse(time.RFC3339, doc.ExpiresAt)
		if err != nil || !strings.HasSuffix(doc.ExpiresAt, "Z") {
			t.Errorf("expires_at = %q, want RFC 3339 UTC", doc.ExpiresAt)
		} else {
			assertExpiresAt(t, "expires_at", expires, start, 10*time.Minute)
		}
		if len(doc.ShownAddresses) == 0 {
			t.Error("the document carries no shown address")
		}
		if doc.ConnectPrompt == "" {
			t.Error("the document carries no connect prompt")
		}
		if doc.Note != nil {
			t.Errorf("the document carries a note: %q", *doc.Note)
		}

		// A chosen lifetime reaches the expiry, in RFC 3339 UTC to the second.
		chosenStart := time.Now()
		chosen := aNode.Exec(t, []string{peers, "key", "create", "--expires-in", "30m", "--json"}, nil)
		if chosen.ExitCode != 0 {
			t.Fatalf("peers key create --expires-in 30m --json exited %d\nstdout: %s\nstderr: %s",
				chosen.ExitCode, chosen.Stdout, chosen.Stderr)
		}
		chosenDoc := decodeOneLineJSON[pairingKeyJSONDoc](t, "peers key create --expires-in 30m --json", chosen.Stdout)
		chosenExpires, err := time.Parse(time.RFC3339, chosenDoc.ExpiresAt)
		if err != nil || !strings.HasSuffix(chosenDoc.ExpiresAt, "Z") {
			t.Errorf("the chosen expires_at = %q, want RFC 3339 UTC", chosenDoc.ExpiresAt)
		} else {
			assertExpiresAt(t, "the chosen expires_at", chosenExpires, chosenStart, 30*time.Minute)
		}

		// The key and the connect prompt reach neither the run log nor the audit.
		promptLine = strings.SplitN(doc.ConnectPrompt, "\n", 2)[0]
		runLog := aNode.BrokerLog(t)
		if len(runLog) == 0 {
			t.Fatal("A's run log is empty; the absence check proves nothing")
		}
		assertAbsent(t, "A's run log", runLog, doc.Key, promptLine)
		events, detail := aNode.Oracle().Audit(t, start, 0)
		if detail != nil {
			t.Fatalf("reading A's audit: %s", detail.GetMessage())
		}
		created := false
		for _, event := range events {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_KEY_CREATED {
				created = true
			}
			data, err := protojson.Marshal(event)
			if err != nil {
				t.Fatalf("marshal audit event: %v", err)
			}
			assertAbsent(t, "A's audit log", data, doc.Key, promptLine)
		}
		if !created {
			t.Fatal("A's audit holds no pairing_key_created record; the absence check proves nothing")
		}

		key = doc.Key
		direct := net.JoinHostPort(c.Addr("hostA", "net"), "17443")
		keyAddr = direct
		for _, addr := range doc.ShownAddresses {
			if addr == direct {
				return
			}
		}
		if len(doc.ShownAddresses) > 0 {
			keyAddr = doc.ShownAddresses[0]
		}
	})
	if key == "" || keyAddr == "" {
		t.Fatal("key create --json produced no key or address")
	}

	t.Run("REQ-broker-pairing-070 broker connect --json", func(t *testing.T) {
		// A refused key exits 1 with empty standard output and the text's
		// standard error, with and without --json.
		plainReject := bNode.Exec(t, []string{peers, "broker", "connect", keyAddr, "--key", "not-the-key"}, nil)
		jsonReject := bNode.Exec(t, []string{peers, "broker", "connect", keyAddr, "--key", "not-the-key", "--json"}, nil)
		if plainReject.ExitCode != 1 || jsonReject.ExitCode != 1 {
			t.Fatalf("a refused key exits %d (%d with --json), want 1\nstdout: %s\nstderr: %s",
				plainReject.ExitCode, jsonReject.ExitCode, jsonReject.Stdout, jsonReject.Stderr)
		}
		if jsonReject.Stdout != "" {
			t.Errorf("a refused key with --json wrote %q, want nothing", jsonReject.Stdout)
		}
		if jsonReject.Stderr == "" || jsonReject.Stderr != plainReject.Stderr {
			t.Errorf("standard error with --json = %q, want the text's %q", jsonReject.Stderr, plainReject.Stderr)
		}

		auditStart := time.Now()
		res := bNode.Exec(t, []string{peers, "broker", "connect", keyAddr, "--key", key, "--json"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker connect --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		doc := decodeOneLineJSON[brokerConnectJSONDoc](t, "peers broker connect --json", res.Stdout)
		if doc.Format != 1 {
			t.Errorf("format = %d, want 1", doc.Format)
		}
		if doc.Level != "user" {
			t.Errorf("level = %q, want user", doc.Level)
		}
		if doc.LinkOutcome != "established" {
			t.Errorf("link_outcome = %q, want established", doc.LinkOutcome)
		}
		if doc.LinkPath != "direct" {
			t.Errorf("link_path = %q, want direct", doc.LinkPath)
		}
		if doc.Alias != "hostA.peer" {
			t.Errorf("alias = %q, want hostA.peer", doc.Alias)
		}
		if len(doc.Fingerprint) != 64 {
			t.Errorf("fingerprint = %q, want 64 hex digits", doc.Fingerprint)
		}
		for _, stream := range []string{res.Stdout, res.Stderr} {
			if strings.Contains(stream, key) {
				t.Fatalf("the --key value appears in a stream:\n%s", stream)
			}
		}

		// B receives the key; neither it nor the prompt reaches its logs.
		bLog := bNode.BrokerLog(t)
		if len(bLog) == 0 {
			t.Fatal("B's run log is empty; the absence check proves nothing")
		}
		assertAbsent(t, "B's run log", bLog, key, promptLine)
		bEvents, detail := bNode.Oracle().Audit(t, auditStart, 0)
		if detail != nil {
			t.Fatalf("reading B's audit: %s", detail.GetMessage())
		}
		for _, event := range bEvents {
			data, err := protojson.Marshal(event)
			if err != nil {
				t.Fatalf("marshal audit event: %v", err)
			}
			assertAbsent(t, "B's audit log", data, key, promptLine)
		}

		lkWaitConnected(t, bNode, "hostA.peer", lkWaitBound)
		lkWaitConnected(t, aNode, "hostB.peer", lkWaitBound)
	})

	t.Run("REQ-broker-discovery-038 broker list --json", func(t *testing.T) {
		for _, tc := range []struct {
			node  *harness.Node
			op    *harness.Session
			other string
		}{
			{bNode, opB, "hostA.peer"},
			{aNode, opA, "hostB.peer"},
		} {
			res := tc.node.Exec(t, []string{peers, "broker", "list", "--json"}, nil)
			if res.ExitCode != 0 {
				t.Fatalf("peers broker list --json exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
			doc := decodeOneLineJSON[brokerListJSONDoc](t, "peers broker list --json", res.Stdout)
			if doc.Format != 1 {
				t.Errorf("format = %d, want 1", doc.Format)
			}
			var top map[string]json.RawMessage
			if err := json.Unmarshal([]byte(strings.TrimSuffix(res.Stdout, "\n")), &top); err != nil {
				t.Fatalf("the document does not parse: %v", err)
			}
			if len(top) != 2 {
				t.Errorf("the document has %d members, want format and brokers: %s", len(top), res.Stdout)
			}
			if _, ok := top["brokers"]; !ok {
				t.Errorf("the document has no brokers member: %s", res.Stdout)
			}
			entry, ok := findBrokerOut(doc.Brokers, tc.other)
			if !ok {
				t.Fatalf("the document does not list %s: %s", tc.other, res.Stdout)
			}
			if !entry.IsPeer {
				t.Errorf("the entry for %s is not a peer", tc.other)
			}
			if entry.LinkPath != "direct" {
				t.Errorf("the entry for %s has link_path %q, want direct", tc.other, entry.LinkPath)
			}

			r := tc.op.Call(t, "list_brokers", nil)
			r.MustOK(t)
			toolOut, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
			if err != nil {
				t.Fatalf("decoding list_brokers: %v", err)
			}
			toolEntry, ok := findBrokerOut(toolOut.Brokers, tc.other)
			if !ok {
				t.Fatalf("list_brokers does not list %s", tc.other)
			}
			if got, want := stableBrokerOutJSON(t, entry), stableBrokerOutJSON(t, toolEntry); got != want {
				t.Errorf("the document entry for %s = %s, want the list_brokers entry %s", tc.other, got, want)
			}
		}
	})

	t.Run("REQ-broker-config-142 no Broker running", func(t *testing.T) {
		bNode.StopBroker(t, syscall.SIGTERM)
		plain := bNode.Exec(t, []string{peers, "broker", "list"}, nil)
		asJSON := bNode.Exec(t, []string{peers, "broker", "list", "--json"}, nil)
		if plain.ExitCode != 1 || asJSON.ExitCode != 1 {
			t.Fatalf("peers broker list exits %d (%d with --json) with no Broker, want 1",
				plain.ExitCode, asJSON.ExitCode)
		}
		if asJSON.Stdout != "" {
			t.Errorf("peers broker list --json wrote %q, want nothing", asJSON.Stdout)
		}
		if asJSON.Stderr != plain.Stderr {
			t.Errorf("standard error with --json = %q, want the text's %q", asJSON.Stderr, plain.Stderr)
		}
	})
}

// jsonStatusDoc decodes one --json document of peers-broker status and checks
// that it is one object on one line whose first member is format 1, with the
// exit code and standard error the caller expects.
func jsonStatusDoc(t *testing.T, res harness.ExecResult, wantCode int) map[string]json.RawMessage {
	t.Helper()
	if res.ExitCode != wantCode {
		t.Fatalf("peers-broker status --json exited %d, want %d\nstdout: %s\nstderr: %s",
			res.ExitCode, wantCode, res.Stdout, res.Stderr)
	}
	if res.Stderr != "" {
		t.Fatalf("peers-broker status --json wrote to standard error: %q", res.Stderr)
	}
	if !strings.HasSuffix(res.Stdout, "\n") || strings.Count(res.Stdout, "\n") != 1 {
		t.Fatalf("peers-broker status --json did not write exactly one line:\n%q", res.Stdout)
	}
	if !strings.HasPrefix(res.Stdout, `{"format":1,`) {
		t.Fatalf("peers-broker status --json does not begin with format 1:\n%s", res.Stdout)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("decoding the document %q: %v", res.Stdout, err)
	}
	return doc
}

func jsonStatusString(t *testing.T, doc map[string]json.RawMessage, member string) string {
	t.Helper()
	var value string
	if raw, ok := doc[member]; ok {
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatalf("decoding %q: %v", member, err)
		}
	}
	return value
}

func jsonStatusBool(t *testing.T, doc map[string]json.RawMessage, member string) bool {
	t.Helper()
	var value bool
	if raw, ok := doc[member]; ok {
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatalf("decoding %q: %v", member, err)
		}
	}
	return value
}

// TestJSONOutputServiceStatus covers the Broker and the states without an
// answering Broker of peers-broker status --json (REQ-broker-config-143).
func TestJSONOutputServiceStatus(t *testing.T) {
	t.Parallel()
	t.Run("REQ-broker-config-143 Broker with an agent and a relay", func(t *testing.T) {
		relayEntry := "relays:\n  home:\n    address: 198.51.100.9:17444\n    api_key: " +
			relayKeyOf("json-status") + "\n    register: false\nupdate:\n  check: false"
		b := discNewNodeRelays(t, "json-status", "", relayEntry, false)
		agent := discAgent(t, b, "json-status-agent", t.TempDir())
		harness.WaitRegistered(t, agent, harness.EventTimeout)
		op := discOperator(t, b)
		defer op.End(t)
		offSetOnline(t, op, false)

		res := sdRunProgram(t, b, progname.Broker, "status", "--json")
		doc := jsonStatusDoc(t, res, 0)
		for member, want := range map[string]string{
			"service": "broker",
			"level":   "user",
			"state":   "running",
		} {
			if got := jsonStatusString(t, doc, member); got != want {
				t.Errorf("%s = %q, want %q", member, got, want)
			}
		}
		if !jsonStatusBool(t, doc, "offline") {
			t.Errorf("offline = false, want true")
		}
		if got := jsonStatusString(t, doc, "fingerprint"); !jsonStatusFingerprintPattern.MatchString(got) {
			t.Errorf("fingerprint = %q, want 64 lowercase hex digits", got)
		}
		var addresses []struct {
			Kind string `json:"kind"`
			Addr string `json:"addr"`
		}
		if err := json.Unmarshal(doc["advertised_addresses"], &addresses); err != nil {
			t.Fatalf("decoding advertised_addresses: %v", err)
		}
		if len(addresses) == 0 {
			t.Errorf("advertised_addresses is empty")
		}
		for _, address := range addresses {
			if address.Kind != "direct" && address.Kind != "relay" {
				t.Errorf("advertised address kind = %q, want direct or relay", address.Kind)
			}
			if address.Addr == "" {
				t.Errorf("advertised address %+v has no addr", address)
			}
		}

		var agents []struct {
			Address      string   `json:"address"`
			Account      string   `json:"account"`
			Status       *string  `json:"status"`
			Topics       []string `json:"topics"`
			PreviousName *string  `json:"previous_name"`
		}
		if err := json.Unmarshal(doc["agents"], &agents); err != nil {
			t.Fatalf("decoding agents: %v", err)
		}
		found := false
		for _, a := range agents {
			if !strings.HasPrefix(a.Address, "json-status-agent@") {
				continue
			}
			found = true
			if a.Account == "" {
				t.Errorf("agent account is empty: %+v", a)
			}
			if a.Topics == nil {
				t.Errorf("agent topics is null, want a list: %+v", a)
			}
			if a.Status != nil {
				t.Errorf("agent status = %q, want it left out for an agent that reported none", *a.Status)
			}
			if a.PreviousName != nil {
				t.Errorf("agent previous_name = %q, want it left out for an agent never renamed", *a.PreviousName)
			}
		}
		if !found {
			t.Errorf("agents = %+v, want the connected agent", agents)
		}

		var relays []struct {
			Name            string  `json:"name"`
			Address         string  `json:"address"`
			State           string  `json:"state"`
			Detail          *string `json:"detail"`
			User            *string `json:"user"`
			Connections     *int64  `json:"connections"`
			ConnectionLimit *int64  `json:"connection_limit"`
			BytesSent       *int64  `json:"bytes_sent"`
			Notice          *string `json:"notice"`
		}
		if err := json.Unmarshal(doc["relays"], &relays); err != nil {
			t.Fatalf("decoding relays: %v", err)
		}
		if len(relays) != 1 || relays[0].Name != "home" || relays[0].Address != "198.51.100.9:17444" {
			t.Errorf("relays = %+v, want the configured home entry", relays)
		} else {
			entry := relays[0]
			states := map[string]bool{
				"registered": true, "registering": true, "registration failed": true,
				"registration off": true, "unspecified": true,
			}
			if !states[entry.State] {
				t.Errorf("relay state = %q, want one of the requirement's states", entry.State)
			}
			if entry.Detail == nil {
				t.Errorf("relay entry has no detail member")
			}
			if entry.User != nil || entry.Connections != nil || entry.ConnectionLimit != nil ||
				entry.BytesSent != nil {
				t.Errorf("relay entry carries relay-user members before a relay answers: %+v", entry)
			}
		}
		var obsolete []string
		if err := json.Unmarshal(doc["obsolete_keys"], &obsolete); err != nil || obsolete == nil {
			t.Errorf("obsolete_keys = %s, want a list: %v", doc["obsolete_keys"], err)
		}
		if raw, ok := doc["available_version"]; ok {
			t.Errorf("available_version is present without a newer release: %s", raw)
		}

		text := sdRunProgram(t, b, progname.Broker, "status")
		if text.ExitCode != 0 {
			t.Fatalf("peers-broker status exited %d\nstdout: %s\nstderr: %s",
				text.ExitCode, text.Stdout, text.Stderr)
		}
		for _, want := range []string{"Agents (", "json-status-agent@", "Relays (", "home", "Broker: offline"} {
			if !strings.Contains(text.Stdout, want) {
				t.Errorf("the text run does not print %q:\n%s", want, text.Stdout)
			}
		}
	})

	t.Run("REQ-broker-config-143 no Broker service installed", func(t *testing.T) {
		c := harness.Up(t, harness.TopoSingle)
		host := c.Node("hostA")
		res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status", "--json"}, progname.Broker, nil)
		doc := jsonStatusDoc(t, res, 1)
		if got := jsonStatusString(t, doc, "state"); got != "not_installed" {
			t.Errorf("state = %q, want not_installed", got)
		}
		if got := jsonStatusString(t, doc, "service"); got != "broker" {
			t.Errorf("service = %q, want broker", got)
		}
		if got := jsonStatusString(t, doc, "level"); got != "user" {
			t.Errorf("level = %q, want user", got)
		}
	})

	t.Run("REQ-broker-config-143 local only", func(t *testing.T) {
		c := harness.Up(t, harness.TopoSingle)
		host := c.Node("hostA")
		host.WriteConfig(t, harness.ConfigYAML("broker:\n  listen: \":17443\""))
		held := c.HoldPort(t, "hostA", ":17443")
		defer c.ReleasePort(t, "hostA", held)

		start := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the local-only Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		harness.Eventually(t, 10*time.Second, "the Broker reports local only", func() (bool, string) {
			resp, detail := host.Oracle().Status(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			if resp.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY {
				return false, "degraded = " + resp.GetDegraded().String()
			}
			return true, ""
		})

		res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status", "--json"}, progname.Broker, nil)
		doc := jsonStatusDoc(t, res, 0)
		if got := jsonStatusString(t, doc, "state"); got != "running" {
			t.Errorf("state = %q, want running", got)
		}
		var degraded struct {
			Level string `json:"level"`
		}
		if err := json.Unmarshal(doc["degraded"], &degraded); err != nil {
			t.Fatalf("decoding degraded: %v", err)
		}
		if degraded.Level != "local_only" {
			t.Errorf("degraded.level = %q, want local_only", degraded.Level)
		}
	})

	t.Run("REQ-broker-config-143 diagnostics only", func(t *testing.T) {
		c := harness.Up(t, harness.TopoSingle)
		host := c.Node("hostA")
		audit := host.AccountHome() + "/.peers/state/audit.log"
		if res := host.Exec(t, []string{"mkdir", "-p", host.AccountHome() + "/.peers"}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the data directory: %s", res.Stderr)
		}
		if res := host.Exec(t, []string{"mkdir", "-m", "700", "-p", filepath.Dir(audit)}, nil); res.ExitCode != 0 {
			t.Fatalf("creating the state directory: %s", res.Stderr)
		}
		if res := host.Exec(t, []string{"mkdir", audit}, nil); res.ExitCode != 0 {
			t.Fatalf("replacing the audit log with a directory: %s", res.Stderr)
		}
		host.WriteConfig(t, harness.ConfigYAML("broker:\n  listen: \":17443\""))

		start := host.StartBroker(t, harness.BrokerSpec{Args: []string{"--allow-degraded"}})
		if !start.Running {
			t.Fatalf("the degraded Broker did not answer: exit %d: %s", start.ExitCode, start.StderrLast)
		}
		harness.Eventually(t, 10*time.Second, "the Broker reports diagnostics only", func() (bool, string) {
			resp, detail := host.Oracle().Status(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			if resp.GetDegraded().GetLevel() != localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
				return false, "degraded = " + resp.GetDegraded().String()
			}
			return true, ""
		})

		res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status", "--json"}, progname.Broker, nil)
		doc := jsonStatusDoc(t, res, 1)
		if got := jsonStatusString(t, doc, "state"); got != "running" {
			t.Errorf("state = %q, want running", got)
		}
		var degraded struct {
			Level string `json:"level"`
		}
		if err := json.Unmarshal(doc["degraded"], &degraded); err != nil {
			t.Fatalf("decoding degraded: %v", err)
		}
		if degraded.Level != "diagnostics_only" {
			t.Errorf("degraded.level = %q, want diagnostics_only", degraded.Level)
		}
		if _, ok := doc["agents"]; ok {
			t.Errorf("a diagnostics-only document carries an agents member")
		}
	})
}
