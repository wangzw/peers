package termcmd

import (
	"bytes"
	"encoding/json"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// statusFingerprint is a Broker fingerprint of 32 bytes 0x00 to 0x1f, whose hex
// form is 64 lowercase digits.
func statusFingerprint() []byte {
	fp := make([]byte, 32)
	for i := range fp {
		fp[i] = byte(i)
	}
	return fp
}

const statusFingerprintHex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

// statusGoldenResponse is the reply the main golden document renders: two
// agents, a relay with and one without relay-user data, a notice, an obsolete
// key and the offline flag.
func statusGoldenResponse() *localpb.StatusResponse {
	return &localpb.StatusResponse{
		CurrentVersion:   "0.10.0",
		AvailableVersion: "0.11.0",
		Alias:            "host-a",
		Fingerprint:      statusFingerprint(),
		AdvertisedAddresses: []*localpb.AdvertisedAddress{
			{Kind: "direct", Addr: "host-a.example:17443"},
			{Kind: "relay", Addr: "relay.example.com:443"},
		},
		Offline: true,
		Agents: []*localpb.AgentStatusEntry{
			{
				AgentId:      "b",
				Address:      "bob@host-a",
				Account:      "bob-acct",
				Status:       localpb.AgentStatus_AGENT_STATUS_BUSY,
				Topics:       []string{"team-b", "team-a"},
				PreviousName: "robert",
			},
			{
				AgentId: "a",
				Address: "alice@host-a",
				Account: "wangzw",
				Status:  localpb.AgentStatus_AGENT_STATUS_IDLE,
				Topics:  []string{"team-a"},
			},
		},
		Relays: []*localpb.RelayInfo{
			{
				Name:    "r1",
				Address: "relay.example.com:443",
				State:   localpb.RelayState_RELAY_STATE_REGISTERED,
				RelayUser: &localpb.RelayUser{
					Name:   "alice",
					Limits: &localpb.RelayLimits{RelayedConnections: 32},
					Usage:  &localpb.RelayUsage{RelayedConnections: 3, BytesSent: 2048},
				},
			},
			{
				Name:    "r2",
				Address: "relay2.example.com:17444",
				State:   localpb.RelayState_RELAY_STATE_REGISTERING,
				Detail:  "connecting",
				Notice:  "a dial to this Broker was refused at 2026-12-09T10:00:00Z because this relay user is at its relayed connections limit",
			},
		},
		ObsoleteKeys: []string{"relays.r1.fingerprint"},
		FileSecurityEvents: &localpb.FileSecurityEvents{
			Count: 4,
			Since: timestamppb.New(time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)),
		},
	}
}

// statusGoldenDocument is the document writeStatusDocument writes for
// statusGoldenResponse at the user level.
const statusGoldenDocument = `{"format":1,"service":"broker","level":"user","state":"running","version":"0.10.0","alias":"host-a",` +
	`"fingerprint":"` + statusFingerprintHex + `",` +
	`"advertised_addresses":[{"kind":"direct","addr":"host-a.example:17443"},{"kind":"relay","addr":"relay.example.com:443"}],` +
	`"offline":true,` +
	`"agents":[` +
	`{"address":"alice@host-a","account":"wangzw","status":"idle","topics":["team-a"]},` +
	`{"address":"bob@host-a","account":"bob-acct","status":"busy","topics":["team-a","team-b"],"previous_name":"robert"}` +
	`],` +
	`"relays":[` +
	`{"name":"r1","address":"relay.example.com:443","state":"registered","detail":"","user":"alice","connections":3,"connection_limit":32,"bytes_sent":2048,"notice":""},` +
	`{"name":"r2","address":"relay2.example.com:17444","state":"registering","detail":"connecting","notice":"a dial to this Broker was refused at 2026-12-09T10:00:00Z because this relay user is at its relayed connections limit"}` +
	`],` +
	`"obsolete_keys":["relays.r1.fingerprint"],` +
	`"file_security_events":{"count":4,"since":"2026-12-13T10:00:00Z"},` +
	`"available_version":"0.11.0"}` + "\n"

// TestWriteStatusDocumentGolden checks the document of a Broker with agents, a
// relay with and without relay-user data, a notice, an obsolete key, the
// offline flag and an available version.
func TestWriteStatusDocumentGolden(t *testing.T) {
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, statusGoldenResponse()); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	if got.String() != statusGoldenDocument {
		t.Errorf("document:\ngot  %s\nwant %s", got.String(), statusGoldenDocument)
	}
	if n := strings.Count(got.String(), "\n"); n != 1 {
		t.Errorf("document holds %d newlines, want 1", n)
	}
}

// TestWriteStatusDocumentFileSecurityEvents checks the file security count
// member and that the diagnostics-only document leaves it out.
func TestWriteStatusDocumentFileSecurityEvents(t *testing.T) {
	since := timestamppb.New(time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC))
	resp := &localpb.StatusResponse{
		FileSecurityEvents: &localpb.FileSecurityEvents{Count: 7, Since: since, AllAccounts: true},
	}
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	var doc struct {
		FileSecurityEvents struct {
			Count uint64 `json:"count"`
			Since string `json:"since"`
		} `json:"file_security_events"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document %q: %v", got.String(), err)
	}
	if doc.FileSecurityEvents.Count != 7 || doc.FileSecurityEvents.Since != "2026-12-13T10:00:00Z" {
		t.Errorf("file_security_events = %+v, want count 7 and the RFC 3339 since", doc.FileSecurityEvents)
	}

	resp.Degraded = &localpb.DegradedState{Level: localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY}
	got.Reset()
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(got.Bytes(), &members); err != nil {
		t.Fatalf("decode document %q: %v", got.String(), err)
	}
	if _, ok := members["file_security_events"]; ok {
		t.Errorf("diagnostics-only document carries file_security_events")
	}
}

// TestWriteStatusDocumentAnsweredWithoutUser checks that a relay that answered
// with an empty user name still carries the relay-user members, zero values
// included, which is what tells a reader it answered.
func TestWriteStatusDocumentAnsweredWithoutUser(t *testing.T) {
	resp := &localpb.StatusResponse{Relays: []*localpb.RelayInfo{{
		Name:      "home",
		Address:   "relay.example.net:17444",
		State:     localpb.RelayState_RELAY_STATE_REGISTERED,
		RelayUser: &localpb.RelayUser{},
	}}}
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	var doc struct {
		Relays []struct {
			User            *string `json:"user"`
			Connections     *int64  `json:"connections"`
			ConnectionLimit *int64  `json:"connection_limit"`
		} `json:"relays"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v\n%s", err, got.String())
	}
	if len(doc.Relays) != 1 {
		t.Fatalf("relays = %+v, want one", doc.Relays)
	}
	relay := doc.Relays[0]
	if relay.User == nil || *relay.User != "" {
		t.Errorf("user = %v, want a present empty name", relay.User)
	}
	if relay.Connections == nil || *relay.Connections != 0 {
		t.Errorf("connections = %v, want a present zero", relay.Connections)
	}
	if relay.ConnectionLimit == nil || *relay.ConnectionLimit != 0 {
		t.Errorf("connection_limit = %v, want a present zero", relay.ConnectionLimit)
	}
}

// TestWriteStatusDocumentLocalOnlyDegraded checks the document of a local-only
// degraded Broker: the degraded object is present and the agents, relays and
// offline flag are still reported.
func TestWriteStatusDocumentLocalOnlyDegraded(t *testing.T) {
	resp := &localpb.StatusResponse{
		CurrentVersion: "0.10.0",
		Degraded: &localpb.DegradedState{
			Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
			Reason: "the listen address is in use",
			Fix:    "choose another listen address",
		},
	}
	const want = `{"format":1,"service":"broker","level":"user","state":"running","version":"0.10.0","alias":"",` +
		`"advertised_addresses":[],"offline":false,` +
		`"degraded":{"level":"local_only","reason":"the listen address is in use","fix":"choose another listen address"},` +
		`"agents":[],"relays":[],"obsolete_keys":[]}` + "\n"
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	if got.String() != want {
		t.Errorf("document:\ngot  %s\nwant %s", got.String(), want)
	}
}

// TestWriteStatusDocumentDiagnosticsOnly checks the identity-only document of a
// diagnostics-only Broker: the degraded object is present and no offline,
// agents or relays are reported.
func TestWriteStatusDocumentDiagnosticsOnly(t *testing.T) {
	resp := &localpb.StatusResponse{
		CurrentVersion: "0.10.0",
		Alias:          "host-a",
		Degraded: &localpb.DegradedState{
			Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
			Reason: "the configuration file cannot be parsed",
			Fix:    "fix the configuration file",
		},
	}
	const want = `{"format":1,"service":"broker","level":"user","state":"running","version":"0.10.0","alias":"host-a",` +
		`"advertised_addresses":[],` +
		`"degraded":{"level":"diagnostics_only","reason":"the configuration file cannot be parsed","fix":"fix the configuration file"}}` + "\n"
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	if got.String() != want {
		t.Errorf("document:\ngot  %s\nwant %s", got.String(), want)
	}
}

// TestWriteStatusDocumentLeavesOutAnUnnamedLevel checks that a Broker that
// names no level gives a document without the level member.
func TestWriteStatusDocumentLeavesOutAnUnnamedLevel(t *testing.T) {
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, &localpb.StatusResponse{}); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v", err)
	}
	if _, ok := doc["level"]; ok {
		t.Errorf("document carries level = %s, want it left out", doc["level"])
	}
}

// TestWriteStatusDocumentMembers checks that the document carries all and only
// the members the requirement lists, for an answering Broker and for one running
// diagnostics only.
func TestWriteStatusDocumentMembers(t *testing.T) {
	tests := []struct {
		name string
		resp *localpb.StatusResponse
		want []string
	}{
		{
			name: "answering",
			resp: &localpb.StatusResponse{FileSecurityEvents: &localpb.FileSecurityEvents{}},
			want: []string{
				"advertised_addresses", "agents", "alias", "file_security_events", "format", "level",
				"obsolete_keys", "offline", "relays", "service", "state", "version",
			},
		},
		{
			name: "diagnostics only",
			resp: &localpb.StatusResponse{Degraded: &localpb.DegradedState{
				Level: localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
			}},
			want: []string{
				"advertised_addresses", "alias", "degraded", "format", "level",
				"service", "state", "version",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got bytes.Buffer
			if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, tc.resp); err != nil {
				t.Fatalf("writeStatusDocument: %v", err)
			}
			var doc map[string]json.RawMessage
			if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
				t.Fatalf("decode document: %v", err)
			}
			if len(doc) != len(tc.want) {
				t.Errorf("document members = %v, want %v", sortedKeys(doc), tc.want)
			}
			for _, name := range tc.want {
				if _, ok := doc[name]; !ok {
					t.Errorf("document has no member %q", name)
				}
			}
		})
	}
}

func sortedKeys(m map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// TestWriteStatusDocumentRoundTripsControlCharacters checks that a degraded
// reason, a relay detail, an agent's previous name and a relay notice holding a
// C0, a C1, U+2028 and a format character decode back to the exact text, and
// that no raw such character reaches the document.
func TestWriteStatusDocumentRoundTripsControlCharacters(t *testing.T) {
	nasty := "a" + string(rune(0x00)) + "b" + string(rune(0x1f)) + "c" + string(rune(0x85)) +
		"d" + string(rune(0x2028)) + "e" + string(rune(0x200b)) + "f"
	resp := &localpb.StatusResponse{
		Degraded: &localpb.DegradedState{
			Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
			Reason: "reason:" + nasty,
		},
		Agents: []*localpb.AgentStatusEntry{{
			Address:      "alice@host-a",
			PreviousName: "previous:" + nasty,
		}},
		Relays: []*localpb.RelayInfo{{
			Name:   "r1",
			Detail: "detail:" + nasty,
			Notice: "notice:" + nasty,
		}},
	}
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}

	var doc struct {
		Degraded struct {
			Reason string `json:"reason"`
		} `json:"degraded"`
		Agents []struct {
			PreviousName string `json:"previous_name"`
		} `json:"agents"`
		Relays []struct {
			Detail string `json:"detail"`
			Notice string `json:"notice"`
		} `json:"relays"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v", err)
	}
	if want := "reason:" + nasty; doc.Degraded.Reason != want {
		t.Errorf("degraded.reason = %q, want %q", doc.Degraded.Reason, want)
	}
	if want := "previous:" + nasty; len(doc.Agents) != 1 || doc.Agents[0].PreviousName != want {
		t.Errorf("agents = %v, want previous_name %q", doc.Agents, want)
	}
	if want := "detail:" + nasty; len(doc.Relays) != 1 || doc.Relays[0].Detail != want {
		t.Errorf("relays = %v, want detail %q", doc.Relays, want)
	}
	if want := "notice:" + nasty; len(doc.Relays) != 1 || doc.Relays[0].Notice != want {
		t.Errorf("relays = %v, want notice %q", doc.Relays, want)
	}

	body := strings.TrimSuffix(got.String(), "\n")
	for _, r := range body {
		if r == 0x2028 || r == 0x2029 || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			t.Fatalf("document carries the raw character U+%04X", r)
		}
	}
}

// TestWriteStatusDocumentRelayProxy checks the document's proxy member: the
// host:port of a relay reached through a proxy, and no member for a relay
// reached directly.
func TestWriteStatusDocumentRelayProxy(t *testing.T) {
	resp := &localpb.StatusResponse{
		Relays: []*localpb.RelayInfo{
			{Name: "proxied", Address: "relay.example.com:443", Proxy: "proxy.example.net:3128"},
			{Name: "direct", Address: "relay2.example.com:17444"},
		},
	}
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	var doc struct {
		Relays []map[string]json.RawMessage `json:"relays"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document %q: %v", got.String(), err)
	}
	if len(doc.Relays) != 2 {
		t.Fatalf("document lists %d relays, want 2", len(doc.Relays))
	}
	var proxy string
	if err := json.Unmarshal(doc.Relays[0]["proxy"], &proxy); err != nil {
		t.Fatalf("decoding the proxied relay's proxy: %v", err)
	}
	if want := "proxy.example.net:3128"; proxy != want {
		t.Errorf("the proxied relay's proxy = %q, want %q", proxy, want)
	}
	if raw, ok := doc.Relays[1]["proxy"]; ok {
		t.Errorf("the directly reached relay carries proxy = %s, want it left out", raw)
	}
}

// TestWriteStatusDocumentUnknownEnums checks the JSON form of the enum values:
// an agent status the Broker did not report is left out, a previous name
// appears only when the agent has one, a relay state outside the enum and a
// degraded level outside the enum are decimal strings, and the unset relay
// state keeps its requirement word.
func TestWriteStatusDocumentUnknownEnums(t *testing.T) {
	resp := &localpb.StatusResponse{
		Degraded: &localpb.DegradedState{Level: localpb.DegradedLevel(99)},
		Agents: []*localpb.AgentStatusEntry{
			{Address: "unset@host-a", Status: localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED},
			{Address: "unknown@host-a", Status: localpb.AgentStatus(99)},
		},
		Relays: []*localpb.RelayInfo{
			{Name: "unset", State: localpb.RelayState_RELAY_STATE_UNSPECIFIED},
			{Name: "unknown", State: localpb.RelayState(99)},
		},
	}
	var got bytes.Buffer
	if err := writeStatusDocument(&got, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("writeStatusDocument: %v", err)
	}
	var doc struct {
		Degraded struct {
			Level string `json:"level"`
		} `json:"degraded"`
		Agents []map[string]json.RawMessage `json:"agents"`
		Relays []struct {
			State string `json:"state"`
		} `json:"relays"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document %q: %v", got.String(), err)
	}
	if doc.Degraded.Level != "99" {
		t.Errorf("degraded.level = %q, want the decimal string 99", doc.Degraded.Level)
	}
	agents := map[string]map[string]json.RawMessage{}
	for _, a := range doc.Agents {
		var address string
		if err := json.Unmarshal(a["address"], &address); err != nil {
			t.Fatalf("decoding an agent address: %v", err)
		}
		agents[address] = a
	}
	unsetAgent := agents["unset@host-a"]
	if unsetAgent == nil {
		t.Fatalf("the document does not list the agent with no reported status")
	}
	if _, ok := unsetAgent["status"]; ok {
		t.Errorf("the agent with no reported status carries status = %s, want it left out", unsetAgent["status"])
	}
	if _, ok := unsetAgent["previous_name"]; ok {
		t.Errorf("the agent with no previous name carries previous_name, want it left out")
	}
	if raw := string(agents["unknown@host-a"]["status"]); raw != `"99"` {
		t.Errorf("the agent with unknown status carries %s, want \"99\"", raw)
	}
	if got := doc.Relays[0].State; got != "unspecified" {
		t.Errorf("the unset relay state = %q, want unspecified", got)
	}
	if got := doc.Relays[1].State; got != "99" {
		t.Errorf("the unknown relay state = %q, want the decimal string 99", got)
	}
}
