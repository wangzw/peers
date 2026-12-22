package termcmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver/pairingprompt"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestWriteStatusLayout checks the header, the agents table, the update line and
// the absent peers section at each level.
func TestWriteStatusLayout(t *testing.T) {
	fingerprint := make([]byte, 32)
	for i := range fingerprint {
		fingerprint[i] = byte(i + 1)
	}

	agents := []*localpb.AgentStatusEntry{
		{
			AgentId: "bob",
			Address: "bob@h",
			Account: "wangzw",
			Topics:  []string{"t2"},
			Status:  localpb.AgentStatus_AGENT_STATUS_BUSY,
		},
		{
			AgentId: "alice",
			Address: "alice@h",
			Account: "wangzw",
			Topics:  []string{"t1", "t0"},
			Status:  localpb.AgentStatus_AGENT_STATUS_IDLE,
		},
	}
	addresses := []*localpb.AdvertisedAddress{
		{Kind: "direct", Addr: "10.0.0.2:17443"},
		{Kind: "direct", Addr: "10.0.0.4:17443"},
	}

	cases := []struct {
		name  string
		level localpb.ServiceLevel
		resp  *localpb.StatusResponse
		want  string
	}{
		{
			name:  "user level",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp: &localpb.StatusResponse{
				CurrentVersion:      "0.7.0",
				AvailableVersion:    "0.7.1",
				Alias:               "host-a",
				Fingerprint:         fingerprint,
				AdvertisedAddresses: addresses,
				Agents:              agents,
			},
			want: "Broker service, user level\n" +
				"  version:      peers 0.7.0\n" +
				"  alias:        host-a\n" +
				"  fingerprint:  0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20\n" +
				"  addresses:    direct 10.0.0.2:17443, direct 10.0.0.4:17443\n" +
				"\n" +
				"Agents (2):\n" +
				"  ADDRESS  ACCOUNT  STATUS  TOPICS  PREVIOUS NAME\n" +
				"  alice@h  wangzw   idle    t0,t1   -\n" +
				"  bob@h    wangzw   busy    t2      -\n" +
				"\n" +
				"Relays: none\n" +
				"\n" +
				"Update: 0.7.1 available (running 0.7.0); run peers update\n",
		},
		{
			name:  "system level uses sudo",
			level: localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM,
			resp: &localpb.StatusResponse{
				CurrentVersion:   "0.7.0",
				AvailableVersion: "0.7.1",
			},
			want: "Broker service, system level\n" +
				"  version:      peers 0.7.0\n" +
				"  alias:        -\n" +
				"  fingerprint:  -\n" +
				"  addresses:    -\n" +
				"\n" +
				"Agents: none\n" +
				"\n" +
				"Relays: none\n" +
				"\n" +
				"Update: 0.7.1 available (running 0.7.0); run sudo peers update\n",
		},
		{
			name:  "no level named",
			level: localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED,
			resp: &localpb.StatusResponse{
				CurrentVersion:   "0.7.0",
				AvailableVersion: "0.7.1",
			},
			want: "Broker service\n" +
				"  version:      peers 0.7.0\n" +
				"  alias:        -\n" +
				"  fingerprint:  -\n" +
				"  addresses:    -\n" +
				"\n" +
				"Agents: none\n" +
				"\n" +
				"Relays: none\n" +
				"\n" +
				"Update: 0.7.1 available (running 0.7.0); run peers update\n",
		},
		{
			name:  "unknown level names none",
			level: localpb.ServiceLevel(7),
			resp: &localpb.StatusResponse{
				CurrentVersion:   "0.7.0",
				AvailableVersion: "0.7.1",
			},
			want: "Broker service\n" +
				"  version:      peers 0.7.0\n" +
				"  alias:        -\n" +
				"  fingerprint:  -\n" +
				"  addresses:    -\n" +
				"\n" +
				"Agents: none\n" +
				"\n" +
				"Relays: none\n" +
				"\n" +
				"Update: 0.7.1 available (running 0.7.0); run peers update\n",
		},
		{
			name:  "no update line",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp: &localpb.StatusResponse{
				CurrentVersion: "0.7.0",
			},
			want: "Broker service, user level\n" +
				"  version:      peers 0.7.0\n" +
				"  alias:        -\n" +
				"  fingerprint:  -\n" +
				"  addresses:    -\n" +
				"\n" +
				"Agents: none\n" +
				"\n" +
				"Relays: none\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteStatus(&buf, tc.level, tc.resp); err != nil {
				t.Fatalf("WriteStatus: %v", err)
			}
			if got := buf.String(); got != tc.want {
				t.Errorf("WriteStatus output =\n%q\nwant\n%q", got, tc.want)
			}
			if strings.Contains(buf.String(), "Peers") {
				t.Errorf("WriteStatus output names a Peers section: %q", buf.String())
			}
		})
	}
}

// TestWriteStatusIgnoredRelaysSection checks the line for a relays section left
// in the configuration file, written after the Relays table, and that no line
// appears when the Broker reports none.
func TestWriteStatusIgnoredRelaysSection(t *testing.T) {
	resp := &localpb.StatusResponse{
		CurrentVersion:       "0.9.0",
		IgnoredRelaysSection: "/etc/peers/config.yaml",
	}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	line := "ignored: the relays section of /etc/peers/config.yaml; relay entries are read only from /etc/peers/relays.yaml; move the entries there and remove the section from /etc/peers/config.yaml\n"
	want := "Broker service, user level\n" +
		"  version:      peers 0.9.0\n" +
		"  alias:        -\n" +
		"  fingerprint:  -\n" +
		"  addresses:    -\n" +
		"\n" +
		"Agents: none\n" +
		"\n" +
		"Relays: none\n" +
		line
	if got := buf.String(); got != want {
		t.Errorf("WriteStatus output =\n%q\nwant\n%q", got, want)
	}

	var empty bytes.Buffer
	if err := WriteStatus(&empty, localpb.ServiceLevel_SERVICE_LEVEL_USER, &localpb.StatusResponse{CurrentVersion: "0.9.0"}); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	if strings.Contains(empty.String(), "ignored:") {
		t.Errorf("WriteStatus wrote an ignored line with no ignored section: %q", empty.String())
	}
}

// TestWriteStatusFileSecurityLine checks the count line's two endings, its
// place after the ignored lines and before the update line, and its absence in
// diagnostics only.
func TestWriteStatusFileSecurityLine(t *testing.T) {
	since := timestamppb.New(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC))
	cases := []struct {
		name string
		resp *localpb.StatusResponse
		line string
	}{
		{
			name: "all accounts",
			resp: &localpb.StatusResponse{
				CurrentVersion:     "1.0.0",
				AvailableVersion:   "1.1.0",
				ObsoleteKeys:       []string{"relays.home.fingerprint"},
				FileSecurityEvents: &localpb.FileSecurityEvents{Count: 3, Since: since, AllAccounts: true},
			},
			line: "file transfer: 3 security events in the last 24 hours; see peers-broker audit",
		},
		{
			name: "own account only",
			resp: &localpb.StatusResponse{
				CurrentVersion:     "1.0.0",
				FileSecurityEvents: &localpb.FileSecurityEvents{Count: 2, Since: since, AllAccounts: false},
			},
			line: "file transfer: 2 security events in the last 24 hours; ask the Broker's administrator for the audit records",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, tc.resp); err != nil {
				t.Fatalf("WriteStatus: %v", err)
			}
			out := buf.String()
			fileAt := strings.Index(out, tc.line)
			if fileAt < 0 {
				t.Fatalf("output = %q, want it to contain %q", out, tc.line)
			}
			if ignoredAt := strings.Index(out, "ignored"); ignoredAt >= 0 && ignoredAt > fileAt {
				t.Errorf("the file transfer line precedes the ignored lines: %q", out)
			}
			if updateAt := strings.Index(out, "Update: "); updateAt >= 0 && updateAt < fileAt {
				t.Errorf("the file transfer line follows the update line: %q", out)
			}
		})
	}

	var diagnostics bytes.Buffer
	resp := &localpb.StatusResponse{
		FileSecurityEvents: &localpb.FileSecurityEvents{Count: 3, Since: since, AllAccounts: true},
		Degraded:           &localpb.DegradedState{Level: localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY, Reason: "x", Fix: "y"},
	}
	if err := WriteStatus(&diagnostics, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	if strings.Contains(diagnostics.String(), "file transfer:") {
		t.Errorf("diagnostics-only output = %q, want no file transfer line", diagnostics.String())
	}

	var missing bytes.Buffer
	if err := WriteStatus(&missing, localpb.ServiceLevel_SERVICE_LEVEL_USER, &localpb.StatusResponse{CurrentVersion: "1.0.0"}); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	if strings.Contains(missing.String(), "file transfer:") {
		t.Errorf("output without file_security_events = %q, want no line, as the JSON document omits the member", missing.String())
	}
}

// TestWriteStatusRelays checks the relays table: its position between the agents
// section and the update line, the seven columns in reply order, the state
// spellings, the relay user with its connections and bytes sent, the empty
// detail, one "reached through proxy" line for each proxied relay below the
// table and before the notice lines, and the notice lines below the table in
// table order before the ignored lines.
func TestWriteStatusRelays(t *testing.T) {
	relays := []*localpb.RelayInfo{
		{
			Name:    "primary",
			Address: "relay.example.net:17444",
			State:   localpb.RelayState_RELAY_STATE_REGISTERED,
			RelayUser: &localpb.RelayUser{
				Name:   "alice",
				Limits: &localpb.RelayLimits{RelayedConnections: 32},
				Usage:  &localpb.RelayUsage{RelayedConnections: 1, BytesSent: 1536},
			},
			Proxy:  "proxy.example.net:3128",
			Notice: "a dial to this Broker was refused at 2026-12-06T09:00:00Z because this relay user is at its relayed connections limit",
		},
		{Name: "backup", Address: "relay2.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTRATION_FAILED, Detail: "key rejected", Proxy: "proxy2.example.net:8193"},
		{Name: "spare", Address: "relay3.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTRATION_OFF, Notice: "another notice"},
	}
	resp := &localpb.StatusResponse{
		CurrentVersion:   "0.8.0",
		AvailableVersion: "0.8.1",
		Fingerprint:      bytes.Repeat([]byte{0xcd}, 32),
		AdvertisedAddresses: []*localpb.AdvertisedAddress{
			{Kind: "direct", Addr: "host-a:17443"},
			{Kind: "relay", Addr: "relay://relay.example.net:17444/zz"},
		},
		Agents: []*localpb.AgentStatusEntry{{
			Address: "alice@host-a",
			Account: "wangzw",
			Status:  localpb.AgentStatus_AGENT_STATUS_IDLE,
		}},
		Relays:       relays,
		ObsoleteKeys: []string{"relays.primary.fingerprint"},
	}

	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	out := buf.String()

	if want := "  addresses:    direct host-a:17443, relay relay://relay.example.net:17444/zz\n"; !strings.Contains(out, want) {
		t.Errorf("WriteStatus output = %q, want it to contain %q", out, want)
	}

	agentsAt := strings.Index(out, "Agents (1):")
	relaysAt := strings.Index(out, "Relays (3):")
	updateAt := strings.Index(out, "Update: ")
	if agentsAt < 0 || relaysAt < 0 || updateAt < 0 {
		t.Fatalf("WriteStatus output = %q, want the agents, relays and update sections", out)
	}
	if agentsAt >= relaysAt || relaysAt >= updateAt {
		t.Errorf("section order: agents at %d, relays at %d, update at %d; want agents, relays, update", agentsAt, relaysAt, updateAt)
	}
	if !strings.Contains(out, "\n\nRelays (3):\n") {
		t.Errorf("WriteStatus output = %q, want a blank line before the relays heading", out)
	}

	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	headerLine := -1
	for i, line := range lines {
		if strings.HasPrefix(line, "  NAME") {
			headerLine = i
			break
		}
	}
	if headerLine < 0 {
		t.Fatalf("WriteStatus output = %q, want the relays table header", out)
	}
	if got, want := strings.Join(tableCells(lines[headerLine]), "|"), "NAME|ADDRESS|STATE|USER|CONNECTIONS|SENT|DETAIL"; got != want {
		t.Errorf("relays header = %q, want %q", got, want)
	}

	wantRows := []string{
		"primary|relay.example.net:17444|registered|alice|1/32|1.5 KiB|-",
		"backup|relay2.example.net:17444|registration failed|-|-|-|key rejected",
		"spare|relay3.example.net:17444|registration off|-|-|-|-",
	}
	for i, want := range wantRows {
		if got := strings.Join(tableCells(lines[headerLine+1+i]), "|"); got != want {
			t.Errorf("relays row %d = %q, want %q", i, got, want)
		}
	}
	wantProxies := []string{
		"relay primary: reached through proxy proxy.example.net:3128",
		"relay backup: reached through proxy proxy2.example.net:8193",
	}
	proxyAt := headerLine + 1 + len(wantRows)
	for i, want := range wantProxies {
		at := proxyAt + i
		if at >= len(lines) {
			t.Errorf("proxy line %d is missing, want %q", i, want)
			continue
		}
		if got := lines[at]; got != want {
			t.Errorf("proxy line %d = %q, want %q", i, got, want)
		}
	}
	wantNotices := []string{
		"relay primary: " + relays[0].GetNotice(),
		"relay spare: another notice",
	}
	noticeAt := proxyAt + len(wantProxies)
	for i, want := range wantNotices {
		at := noticeAt + i
		if at >= len(lines) {
			t.Errorf("notice line %d is missing, want %q", i, want)
			continue
		}
		if got := lines[at]; got != want {
			t.Errorf("notice line %d = %q, want %q", i, got, want)
		}
	}
	wantIgnored := []string{
		"ignored: relays.primary.fingerprint is no longer used; remove it with peers relay change primary",
	}
	ignoredAt := noticeAt + len(wantNotices)
	for i, want := range wantIgnored {
		at := ignoredAt + i
		got := ""
		if at < len(lines) {
			got = lines[at]
		}
		if got != want {
			t.Errorf("ignored line %d = %q, want %q", i, got, want)
		}
	}
	if at := ignoredAt + len(wantIgnored); at < len(lines) {
		if got := lines[at]; got != "" {
			t.Errorf("line after the ignored lines = %q, want the blank line before the update line", got)
		}
	} else {
		t.Errorf("WriteStatus output = %q, want a blank line after the ignored lines", out)
	}
}

// TestRelayUserCells checks the USER and CONNECTIONS cells the status table and
// the relay entry list share: the user's name and used/limit, "-" when the
// relay has not answered, and "-" for the name but the used/limit when it
// answered with no user name.
func TestRelayUserCells(t *testing.T) {
	if got := RelayUserCell("alice"); got != "alice" {
		t.Errorf("RelayUserCell(alice) = %q, want alice", got)
	}
	if got := RelayUserCell(""); got != "-" {
		t.Errorf("RelayUserCell(empty) = %q, want -", got)
	}
	if got := RelayConnectionsCell(true, 1, 32); got != "1/32" {
		t.Errorf("RelayConnectionsCell(answered, 1, 32) = %q, want 1/32", got)
	}
	if got := RelayConnectionsCell(true, 0, 0); got != "0/0" {
		t.Errorf("RelayConnectionsCell(answered, 0, 0) = %q, want 0/0", got)
	}
	if got := RelayConnectionsCell(false, 0, 0); got != "-" {
		t.Errorf("RelayConnectionsCell(not answered) = %q, want -", got)
	}

	resp := &localpb.StatusResponse{Relays: []*localpb.RelayInfo{
		{
			Name:    "primary",
			Address: "relay.example.net:17444",
			State:   localpb.RelayState_RELAY_STATE_REGISTERED,
			RelayUser: &localpb.RelayUser{
				Name:   "alice",
				Limits: &localpb.RelayLimits{RelayedConnections: 32},
				Usage:  &localpb.RelayUsage{RelayedConnections: 1},
			},
		},
		{
			Name:      "empty",
			Address:   "relay.example.net:17445",
			State:     localpb.RelayState_RELAY_STATE_REGISTERED,
			RelayUser: &localpb.RelayUser{},
		},
	}}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	rows := make(map[string][]string)
	for _, line := range strings.Split(buf.String(), "\n") {
		if cells := tableCells(line); len(cells) > 0 && (cells[0] == "primary" || cells[0] == "empty") {
			rows[cells[0]] = cells
		}
	}
	if rows["primary"] == nil || rows["empty"] == nil {
		t.Fatalf("WriteStatus output = %q, want the primary and empty relay rows", buf.String())
	}
	if got, want := rows["primary"][3], RelayUserCell("alice"); got != want {
		t.Errorf("status USER cell = %q, want the shared helper's %q", got, want)
	}
	if got, want := rows["primary"][4], RelayConnectionsCell(true, 1, 32); got != want {
		t.Errorf("status CONNECTIONS cell = %q, want the shared helper's %q", got, want)
	}
	if got := rows["empty"][3]; got != "-" {
		t.Errorf("answered without a user name USER cell = %q, want -", got)
	}
	if got := rows["empty"][4]; got != "0/0" {
		t.Errorf("answered without a user name CONNECTIONS cell = %q, want 0/0", got)
	}
}

// TestWriteStatusRelayDefaultPort checks that the ADDRESS cell drops the port
// of a relay on port 443 and keeps the port of one on another port.
func TestWriteStatusRelayDefaultPort(t *testing.T) {
	resp := &localpb.StatusResponse{Relays: []*localpb.RelayInfo{
		{Name: "default", Address: "relay.example.net:443", State: localpb.RelayState_RELAY_STATE_REGISTERED},
		{Name: "other", Address: "relay.example.net:17444", State: localpb.RelayState_RELAY_STATE_REGISTERED},
	}}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	addresses := make(map[string]string)
	for _, line := range strings.Split(strings.TrimRight(buf.String(), "\n"), "\n") {
		if cells := tableCells(line); len(cells) >= 2 {
			addresses[cells[0]] = cells[1]
		}
	}
	if got := addresses["default"]; got != "relay.example.net" {
		t.Errorf("default ADDRESS = %q, want relay.example.net", got)
	}
	if got := addresses["other"]; got != "relay.example.net:17444" {
		t.Errorf("other ADDRESS = %q, want relay.example.net:17444", got)
	}
}

// TestBrokerPathDefaultPort checks the PATH cell for a relayed link on port 443
// and on another port.
func TestBrokerPathDefaultPort(t *testing.T) {
	b := &localpb.BrokerInfo{LinkPath: localpb.LinkPath_LINK_PATH_RELAYED, RelayAddress: "relay.example.net:443"}
	if got, want := brokerPath(b), "relay relay.example.net"; got != want {
		t.Errorf("PATH = %q, want %q", got, want)
	}
	b.RelayAddress = "relay.example.net:17444"
	if got, want := brokerPath(b), "relay relay.example.net:17444"; got != want {
		t.Errorf("PATH = %q, want %q", got, want)
	}
}

// TestFormatBytes checks the byte counts the Relays table writes: below 1 KiB
// in bytes, otherwise one decimal in IEC units, moving up a unit when the value
// would print as 1024.0.
func TestFormatBytes(t *testing.T) {
	cases := []struct {
		in   int64
		want string
	}{
		{0, "0 B"},
		{1, "1 B"},
		{1023, "1023 B"},
		{1024, "1.0 KiB"},
		{1536, "1.5 KiB"},
		{1<<20 - 1, "1.0 MiB"},
		{1 << 20, "1.0 MiB"},
		{1<<30 - (1 << 10), "1.0 GiB"},
		{3<<30 + 1<<29, "3.5 GiB"},
		{1 << 40, "1.0 TiB"},
		{1 << 50, "1.0 PiB"},
		{1 << 60, "1.0 EiB"},
	}
	for _, tc := range cases {
		if got := formatBytes(tc.in); got != tc.want {
			t.Errorf("formatBytes(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestWriteStatusObsoleteKeys checks the ignored lines that follow the relays
// section, one per obsolete key in the reply's order, and their cleaning.
func TestWriteStatusObsoleteKeys(t *testing.T) {
	write := func(t *testing.T, resp *localpb.StatusResponse) string {
		t.Helper()
		var buf bytes.Buffer
		if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
			t.Fatalf("WriteStatus: %v", err)
		}
		return buf.String()
	}

	t.Run("two keys follow the relays table", func(t *testing.T) {
		out := write(t, &localpb.StatusResponse{
			Relays: []*localpb.RelayInfo{{
				Name:    "home",
				Address: "relay.example.net:17444",
				State:   localpb.RelayState_RELAY_STATE_REGISTERED,
			}},
			ObsoleteKeys: []string{"relays.home.fingerprint", "relays.office.fingerprint"},
		})
		lines := strings.Split(out, "\n")
		row := -1
		for i, line := range lines {
			if strings.HasPrefix(line, "  home") {
				row = i
				break
			}
		}
		if row < 0 {
			t.Fatalf("WriteStatus output = %q, want the relays row", out)
		}
		want := []string{
			"ignored: relays.home.fingerprint is no longer used; remove it with peers relay change home",
			"ignored: relays.office.fingerprint is no longer used; remove it with peers relay change office",
		}
		if row+len(want) >= len(lines) {
			t.Fatalf("WriteStatus output = %q, want %d lines after the relays row", out, len(want))
		}
		for i, wantLine := range want {
			if got := lines[row+1+i]; got != wantLine {
				t.Errorf("line after the relays table %d = %q, want %q", i, got, wantLine)
			}
		}
	})

	t.Run("none without obsolete keys", func(t *testing.T) {
		out := write(t, &localpb.StatusResponse{Relays: []*localpb.RelayInfo{{
			Name:    "home",
			Address: "relay.example.net:17444",
			State:   localpb.RelayState_RELAY_STATE_REGISTERED,
		}}})
		if strings.Contains(out, "ignored:") {
			t.Errorf("WriteStatus output = %q, want no ignored line", out)
		}
	})

	t.Run("a key after Relays: none", func(t *testing.T) {
		out := write(t, &localpb.StatusResponse{ObsoleteKeys: []string{"relays.home.fingerprint"}})
		want := "Relays: none\nignored: relays.home.fingerprint is no longer used; remove it with peers relay change home\n"
		if !strings.Contains(out, want) {
			t.Errorf("WriteStatus output = %q, want it to contain %q", out, want)
		}
	})

	t.Run("strings are cleaned", func(t *testing.T) {
		out := write(t, &localpb.StatusResponse{ObsoleteKeys: []string{"relays.home.fingerprint\tforge"}})
		if strings.Contains(out, "\t") {
			t.Errorf("WriteStatus output = %q, carries a tab from the key", out)
		}
		if !strings.Contains(out, "relays.home.fingerprint forge is no longer used") {
			t.Errorf("WriteStatus output = %q, want the cleaned key in one line", out)
		}
	})
}

// TestWriteStatusBrokerState checks the degraded and offline lines before the
// agents section for each combination.
func TestWriteStatusBrokerState(t *testing.T) {
	const reason = "listen address :17443 is unavailable: address already in use"
	const fix = "peers-broker config set broker.listen <free address>"
	const header = "Broker service, user level\n" +
		"  version:      peers 0.7.0\n" +
		"  alias:        -\n" +
		"  fingerprint:  -\n" +
		"  addresses:    -\n"
	const degradedLocal = "Broker: degraded (local only): " + reason + "\nFix: " + fix + "\n"
	const degradedDiagnostics = "Broker: degraded (diagnostics only): " + reason + "\nFix: " + fix + "\n"
	const offline = "Broker: offline; messages from other hosts are refused. Run peers-broker online to accept them.\n"
	const agents = "\nAgents: none\n\nRelays: none\n"

	cases := []struct {
		name string
		resp *localpb.StatusResponse
		want string
	}{
		{
			name: "local only",
			resp: &localpb.StatusResponse{CurrentVersion: "0.7.0", Degraded: &localpb.DegradedState{
				Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
				Reason: reason,
				Fix:    fix,
			}},
			want: header + degradedLocal + agents,
		},
		{
			name: "diagnostics only",
			resp: &localpb.StatusResponse{CurrentVersion: "0.7.0", Degraded: &localpb.DegradedState{
				Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
				Reason: reason,
				Fix:    fix,
			}},
			want: header + degradedDiagnostics,
		},
		{
			name: "offline",
			resp: &localpb.StatusResponse{CurrentVersion: "0.7.0", Offline: true},
			want: header + offline + agents,
		},
		{
			name: "local only and offline",
			resp: &localpb.StatusResponse{
				CurrentVersion: "0.7.0",
				Offline:        true,
				Degraded: &localpb.DegradedState{
					Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
					Reason: reason,
					Fix:    fix,
				},
			},
			want: header + degradedLocal + offline + agents,
		},
		{
			name: "normal",
			resp: &localpb.StatusResponse{CurrentVersion: "0.7.0"},
			want: header + agents,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, tc.resp); err != nil {
				t.Fatalf("WriteStatus: %v", err)
			}
			if got := buf.String(); got != tc.want {
				t.Errorf("WriteStatus output = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestWriteStatusDiagnosticsOnlyKeepsUpdateLineOut checks that a diagnostics
// only Broker prints the header and the degraded lines and nothing else.
func TestWriteStatusDiagnosticsOnlyKeepsUpdateLineOut(t *testing.T) {
	resp := &localpb.StatusResponse{
		CurrentVersion:   "0.2.0",
		AvailableVersion: "0.3.0",
		Alias:            "host-a",
		Offline:          true,
		Degraded: &localpb.DegradedState{
			Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
			Reason: "config parse failed",
			Fix:    "fix the config",
		},
	}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	want := "Broker service, user level\n" +
		"  version:      peers 0.2.0\n" +
		"  alias:        host-a\n" +
		"  fingerprint:  -\n" +
		"  addresses:    -\n" +
		"Broker: degraded (diagnostics only): config parse failed\n" +
		"Fix: fix the config\n"
	if got := buf.String(); got != want {
		t.Errorf("WriteStatus output = %q, want %q", got, want)
	}
}

// TestWriteStatusFingerprintFullHex checks that a fingerprint is written as its
// full lowercase hex.
func TestWriteStatusFingerprintFullHex(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xab}, 32)
	resp := &localpb.StatusResponse{Fingerprint: fingerprint}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	want := strings.Repeat("ab", 32)
	if !strings.Contains(buf.String(), want) {
		t.Errorf("WriteStatus output = %q, want it to contain the full lowercase fingerprint %q", buf.String(), want)
	}
}

// TestWriteAuditEventFields checks the audit line's time, name and fields for a
// configuration change.
func TestWriteAuditEventFields(t *testing.T) {
	ev := &localpb.AuditEvent{
		Time:     timestamppb.New(time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)),
		Event:    localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_SET,
		Actor:    "alice@h",
		Account:  "wangzw",
		Key:      "send.request_timeout",
		OldValue: &localpb.ConfigValue{Value: &localpb.ConfigValue_DurationValue{DurationValue: durationpb.New(30 * time.Second)}},
		NewValue: &localpb.ConfigValue{Value: &localpb.ConfigValue_DurationValue{DurationValue: durationpb.New(time.Minute)}},
	}

	var buf bytes.Buffer
	if err := WriteAuditEvent(&buf, ev); err != nil {
		t.Fatalf("WriteAuditEvent: %v", err)
	}
	want := "2026-11-18T10:00:00Z config_set actor=alice@h account=wangzw key=send.request_timeout old=30s new=1m0s\n"
	if got := buf.String(); got != want {
		t.Errorf("WriteAuditEvent output = %q, want %q", got, want)
	}
}

// TestWriteAuditEventQuotingAndCount checks that a quoted detail and a non-zero
// count are written and a zero count is omitted.
func TestWriteAuditEventQuotingAndCount(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	ev := &localpb.AuditEvent{
		Time:   timestamppb.New(time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)),
		Event:  localpb.AuditEventKind_AUDIT_EVENT_KIND_PAIRING_FAILED,
		Peer:   &localpb.PeerRef{Alias: "host-b", Fingerprint: fingerprint},
		Count:  3,
		Detail: `bad key "x"`,
	}

	var buf bytes.Buffer
	if err := WriteAuditEvent(&buf, ev); err != nil {
		t.Fatalf("WriteAuditEvent: %v", err)
	}
	got := buf.String()

	peer := "peer=host-b(" + strings.Repeat("cd", 32) + ")"
	for _, want := range []string{peer, "count=3", `detail="bad key \"x\""`} {
		if !strings.Contains(got, want) {
			t.Errorf("WriteAuditEvent output = %q, want it to contain %q", got, want)
		}
	}

	ev.Count = 0
	buf.Reset()
	if err := WriteAuditEvent(&buf, ev); err != nil {
		t.Fatalf("WriteAuditEvent: %v", err)
	}
	if strings.Contains(buf.String(), "count=") {
		t.Errorf("WriteAuditEvent output = %q, want no count field when the count is zero", buf.String())
	}
}

// TestWriteAuditEventRefusalKinds checks that the refusal audit events are
// written with their event names, peer and count fields.
func TestWriteAuditEventRefusalKinds(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	cases := []struct {
		name string
		ev   *localpb.AuditEvent
		want string
	}{
		{
			name: "address_list_refused",
			ev: &localpb.AuditEvent{
				Time:   timestamppb.New(time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)),
				Event:  localpb.AuditEventKind_AUDIT_EVENT_KIND_ADDRESS_LIST_REFUSED,
				Peer:   &localpb.PeerRef{Alias: "host-b", Fingerprint: fingerprint},
				Count:  100,
				Detail: "advertised address list exceeds 8 direct or 4 relay items",
			},
			want: "2026-11-18T10:00:00Z address_list_refused peer=host-b(" + strings.Repeat("cd", 32) +
				`) count=100 detail="advertised address list exceeds 8 direct or 4 relay items"` + "\n",
		},
		{
			name: "card_invalid",
			ev: &localpb.AuditEvent{
				Time:   timestamppb.New(time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)),
				Event:  localpb.AuditEventKind_AUDIT_EVENT_KIND_CARD_INVALID,
				Peer:   &localpb.PeerRef{Fingerprint: fingerprint},
				Detail: "card advertised address list exceeds 8 direct or 4 relay items",
			},
			want: "2026-11-18T10:00:00Z card_invalid peer=" + strings.Repeat("cd", 32) +
				` detail="card advertised address list exceeds 8 direct or 4 relay items"` + "\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteAuditEvent(&buf, tc.ev); err != nil {
				t.Fatalf("WriteAuditEvent: %v", err)
			}
			if got := buf.String(); got != tc.want {
				t.Errorf("WriteAuditEvent output = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestWriteAuditEventTarget checks that a file event's target follows the peer
// as <address>(<account>), is quoted when the address holds a space, and is
// left out when the event has none.
func TestWriteAuditEventTarget(t *testing.T) {
	ev := &localpb.AuditEvent{
		Time:   timestamppb.New(time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)),
		Event:  localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
		Peer:   &localpb.PeerRef{Alias: "hostB", Fingerprint: bytes.Repeat([]byte{0xcd}, 32)},
		Target: &localpb.TargetRef{Address: "hostA.bob/bob-1", Account: "bob"},
	}
	var buf bytes.Buffer
	if err := WriteAuditEvent(&buf, ev); err != nil {
		t.Fatalf("WriteAuditEvent: %v", err)
	}
	got := buf.String()
	if want := "target=hostA.bob/bob-1(bob)"; !strings.Contains(got, want) {
		t.Errorf("output = %q, want it to contain %q", got, want)
	}
	peerAt, targetAt := strings.Index(got, "peer="), strings.Index(got, "target=")
	if peerAt < 0 || targetAt < 0 || peerAt > targetAt {
		t.Errorf("output = %q, want the target after the peer", got)
	}

	ev.Target = &localpb.TargetRef{Address: "host A/bob-1", Account: "bob"}
	buf.Reset()
	if err := WriteAuditEvent(&buf, ev); err != nil {
		t.Fatalf("WriteAuditEvent: %v", err)
	}
	if want := `target="host A/bob-1(bob)"`; !strings.Contains(buf.String(), want) {
		t.Errorf("output = %q, want the addressed quoted as %q", buf.String(), want)
	}

	ev.Target = nil
	buf.Reset()
	if err := WriteAuditEvent(&buf, ev); err != nil {
		t.Fatalf("WriteAuditEvent: %v", err)
	}
	if strings.Contains(buf.String(), "target=") {
		t.Errorf("output = %q, want no target field without a target", buf.String())
	}
}

// TestWriteConfigEntries checks that entries are sorted by key, a description
// follows its value line indented four spaces, a key without one writes its
// value line only, a secret shows "set" and an unset value shows "-".
func TestWriteConfigEntries(t *testing.T) {
	entries := []*localpb.ConfigEntry{
		{Key: "topics.auto_join", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}},
		{Key: "pairing.static_key", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_SecretIsSet{SecretIsSet: true}}},
		{Key: "broker.advertise"},
		{Key: "broker.alias", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "hostA"}}},
	}
	doc := func(key string) string {
		switch key {
		case "broker.alias":
			return "Alias this Broker reports."
		case "topics.auto_join":
			return "Whether to join the default topic automatically."
		}
		return ""
	}

	var buf bytes.Buffer
	if err := WriteConfigEntries(&buf, entries, doc); err != nil {
		t.Fatalf("WriteConfigEntries: %v", err)
	}

	want := "broker.advertise = -\n" +
		"broker.alias = hostA\n" +
		"    Alias this Broker reports.\n" +
		"pairing.static_key = set\n" +
		"topics.auto_join = true\n" +
		"    Whether to join the default topic automatically.\n"
	if got := buf.String(); got != want {
		t.Errorf("WriteConfigEntries output = %q, want %q", got, want)
	}
}

// TestWriteConfigEntriesSecretUnset checks that an unset secret is written as
// "unset"; a nil doc adds no description line.
func TestWriteConfigEntriesSecretUnset(t *testing.T) {
	entries := []*localpb.ConfigEntry{
		{Key: "pairing.static_key", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_SecretIsSet{SecretIsSet: false}}},
	}

	var buf bytes.Buffer
	if err := WriteConfigEntries(&buf, entries, nil); err != nil {
		t.Fatalf("WriteConfigEntries: %v", err)
	}
	if got, want := buf.String(), "pairing.static_key = unset\n"; got != want {
		t.Errorf("WriteConfigEntries output = %q, want %q", got, want)
	}
}

// TestWriteConfigEntriesEmpty checks that no entries write nothing.
func TestWriteConfigEntriesEmpty(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteConfigEntries(&buf, nil, nil); err != nil {
		t.Fatalf("WriteConfigEntries: %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("WriteConfigEntries wrote %q, want nothing", buf.String())
	}
}

// TestWriteConfigChange checks the change line for a previous value, an unset
// old value and each level.
func TestWriteConfigChange(t *testing.T) {
	levels := []struct {
		name   string
		level  localpb.ServiceLevel
		broker string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "user-level Broker"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "system-level Broker"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Broker"},
	}
	cases := []struct {
		name     string
		key      string
		oldValue *localpb.ConfigValue
		newValue *localpb.ConfigValue
		oldText  string
		newText  string
	}{
		{
			name:     "from a previous value",
			key:      "topics.auto_join",
			oldValue: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: false}},
			newValue: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}},
			oldText:  "false",
			newText:  "true",
		},
		{
			name:     "from unset",
			key:      "broker.alias",
			oldValue: nil,
			newValue: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "hostA"}},
			oldText:  "-",
			newText:  "hostA",
		},
	}
	for _, lv := range levels {
		for _, tt := range cases {
			t.Run(lv.name+"/"+tt.name, func(t *testing.T) {
				var buf bytes.Buffer
				if err := writeConfigChange(&buf, brokerLabel{level: lv.level}, tt.key, tt.oldValue, tt.newValue); err != nil {
					t.Fatalf("WriteConfigChange: %v", err)
				}
				want := fmt.Sprintf("Changed %s on the %s: %s -> %s\n", tt.key, lv.broker, tt.oldText, tt.newText)
				if got := buf.String(); got != want {
					t.Errorf("WriteConfigChange output = %q, want %q", got, want)
				}
			})
		}
	}
}

// TestBrokerLabelPhrase checks the phrase naming the Broker a command acted on,
// including the socket path of an embedded Broker's persistence directory.
func TestBrokerLabelPhrase(t *testing.T) {
	cases := []struct {
		name  string
		label brokerLabel
		want  string
	}{
		{"user", brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, "user-level Broker"},
		{"system", brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM}, "system-level Broker"},
		{"no level", brokerLabel{}, "Broker"},
		{"embedded", brokerLabel{
			level:      localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED,
			socketPath: "/srv/peers-dir",
		}, "Broker of persistence directory /srv/peers-dir"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.label.phrase(); got != tc.want {
				t.Errorf("phrase() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestWritePairingKey checks the key, expiry, addresses and multi-address
// connect prompt.
func TestWritePairingKey(t *testing.T) {
	resp := &localpb.CreatePairingKeyResponse{
		Key:            "one-time-key",
		ExpiresAt:      timestamppb.New(time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)),
		ShownAddresses: []string{"hostA:17443", "10.0.0.2:17443"},
	}

	var buf bytes.Buffer
	if err := writePairingKey(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, resp); err != nil {
		t.Fatalf("WritePairingKey: %v", err)
	}

	want := "One-time pairing key of the user-level Broker:\n" +
		"Key: one-time-key\n" +
		"Expires: 2026-11-18T10:15:00Z\n" +
		"Addresses:\n" +
		"  hostA:17443\n" +
		"  10.0.0.2:17443\n" +
		"\n" +
		"To pair, paste this into a Claude Code session on the other host:\n" +
		"  Connect to the peers Broker at hostA:17443 or 10.0.0.2:17443 using the one-time pairing key one-time-key, choosing whichever address is reachable from this host.\n" +
		"Or run this on the other host:\n" +
		"  peers broker connect hostA:17443 --key one-time-key\n" +
		"  If that address is not reachable from the other host, use 10.0.0.2:17443 instead.\n"
	if got := buf.String(); got != want {
		t.Errorf("WritePairingKey output = %q, want %q", got, want)
	}
}

// TestWritePairingKeySingleAddress checks the connect prompt for a single
// address.
func TestWritePairingKeySingleAddress(t *testing.T) {
	resp := &localpb.CreatePairingKeyResponse{
		Key:            "one-time-key",
		ExpiresAt:      timestamppb.New(time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)),
		ShownAddresses: []string{"laptop(10.12.72.11:17443)"},
	}

	var buf bytes.Buffer
	if err := writePairingKey(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, resp); err != nil {
		t.Fatalf("WritePairingKey: %v", err)
	}

	want := "One-time pairing key of the user-level Broker:\n" +
		"Key: one-time-key\n" +
		"Expires: 2026-11-18T10:15:00Z\n" +
		"Addresses:\n" +
		"  laptop(10.12.72.11:17443)\n" +
		"\n" +
		"To pair, paste this into a Claude Code session on the other host:\n" +
		"  Connect to the peers Broker at laptop(10.12.72.11:17443) using the one-time pairing key one-time-key.\n" +
		"Or run this on the other host:\n" +
		"  peers broker connect 'laptop(10.12.72.11:17443)' --key one-time-key\n"
	if got := buf.String(); got != want {
		t.Errorf("WritePairingKey output = %q, want %q", got, want)
	}
}

// TestWritePairingKeyUsesSharedConnectPrompt checks that WritePairingKey appends
// the prompt pairingprompt.ConnectPrompt returns.
func TestWritePairingKeyUsesSharedConnectPrompt(t *testing.T) {
	resp := &localpb.CreatePairingKeyResponse{
		Key:            "one-time-key",
		ShownAddresses: []string{"hostA:17443", "10.0.0.2:17443"},
	}

	var buf bytes.Buffer
	if err := writePairingKey(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, resp); err != nil {
		t.Fatalf("WritePairingKey: %v", err)
	}

	prompt := pairingprompt.ConnectPrompt(resp.GetShownAddresses(), resp.GetKey())
	if prompt == "" {
		t.Fatal("ConnectPrompt returned nothing for two addresses")
	}
	if got := buf.String(); !strings.HasSuffix(got, "\n\n"+prompt+"\n") {
		t.Errorf("WritePairingKey output = %q, want it to end with the shared prompt %q", got, prompt)
	}
}

// TestWritePairingKeyEmpty checks the output for a nil response.
func TestWritePairingKeyEmpty(t *testing.T) {
	var buf bytes.Buffer
	if err := writePairingKey(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED}, nil); err != nil {
		t.Fatalf("WritePairingKey: %v", err)
	}
	want := "One-time pairing key of the Broker:\nKey: -\nExpires: -\nAddresses:\n"
	if got := buf.String(); got != want {
		t.Errorf("WritePairingKey output = %q, want %q", got, want)
	}
}

// TestWritePairingKeyNoAddressNoPrompt checks that a response without an address
// prints no prompt.
func TestWritePairingKeyNoAddressNoPrompt(t *testing.T) {
	resp := &localpb.CreatePairingKeyResponse{Key: "one-time-key"}

	var buf bytes.Buffer
	if err := writePairingKey(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, resp); err != nil {
		t.Fatalf("WritePairingKey: %v", err)
	}

	want := "One-time pairing key of the user-level Broker:\nKey: one-time-key\nExpires: -\nAddresses:\n"
	if got := buf.String(); got != want {
		t.Errorf("WritePairingKey output = %q, want %q", got, want)
	}
}

// TestWriteBrokerList checks the columns, the kept server order and the
// non-peer, link and detail cells.
func TestWriteBrokerList(t *testing.T) {
	fingerprint := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	brokers := []*localpb.BrokerInfo{
		{
			Alias:       "hostB",
			Fingerprint: fingerprint(0xcd),
			IsPeer:      true,
			Ephemeral:   true,
			Status:      localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE,
			Role:        localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			LinkState:   localpb.LinkState_LINK_STATE_ESTABLISHED,
			LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
			AdvertisedAddresses: []*localpb.AdvertisedAddress{
				{Kind: "direct", Addr: "hostb.example:17443"},
			},
			StatusDetail: "link reset",
		},
		{
			Alias:       "hostC",
			Fingerprint: fingerprint(0x01),
			IsPeer:      false,
			Status:      localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE,
			LinkState:   localpb.LinkState_LINK_STATE_BACKOFF,
		},
		{
			Alias:       "hostA",
			Fingerprint: fingerprint(0xab),
			IsPeer:      true,
			Status:      localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			LinkState:   localpb.LinkState_LINK_STATE_BACKOFF,
			AdvertisedAddresses: []*localpb.AdvertisedAddress{
				{Kind: "direct", Addr: "hosta.example:17443"},
			},
		},
	}

	var buf bytes.Buffer
	if err := WriteBrokerList(&buf, brokers); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	wantHeader := []string{"ALIAS", "FINGERPRINT", "PEER", "EPHEMERAL", "STATUS", "REACHABILITY", "SINCE", "DIRECTION", "LINK", "PATH", "ADDRESSES", "DETAIL"}
	if got := tableCells(lines[0]); strings.Join(got, "|") != strings.Join(wantHeader, "|") {
		t.Fatalf("broker list header = %q, want %q", got, wantHeader)
	}
	wantRows := [][]string{
		{"hostB", strings.Repeat("cd", 32), "yes", "yes", "connectable", "-", "-", "acceptor", "established", "direct", "direct hostb.example:17443", "link reset"},
		{"hostC", strings.Repeat("01", 32), "no", "-", "not_directly_reachable", "-", "-", "-", "-", "-", "-", "-"},
		{"hostA", strings.Repeat("ab", 32), "yes", "no", "connected", "-", "-", "dialer", "backoff", "-", "direct hosta.example:17443", "-"},
	}
	if len(lines) != len(wantRows)+1 {
		t.Fatalf("got %d lines, want %d", len(lines), len(wantRows)+1)
	}
	for i, want := range wantRows {
		if got := tableCells(lines[i+1]); strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("row %d = %q, want %q", i, got, want)
		}
	}
}

// TestWriteBrokerListEphemeral checks the EPHEMERAL column after PEER: yes for
// an ephemeral peer, no for a non-ephemeral peer and - for a Broker that is not
// a peer.
func TestWriteBrokerListEphemeral(t *testing.T) {
	brokers := []*localpb.BrokerInfo{
		{Alias: "ephemeral", IsPeer: true, Ephemeral: true},
		{Alias: "durable", IsPeer: true},
		{Alias: "card", IsPeer: false},
	}

	var buf bytes.Buffer
	if err := WriteBrokerList(&buf, brokers); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	header := tableCells(lines[0])
	peerAt, ephemeralAt := indexOf(header, "PEER"), indexOf(header, "EPHEMERAL")
	if peerAt < 0 || ephemeralAt != peerAt+1 {
		t.Fatalf("broker list header = %q, want EPHEMERAL after PEER", header)
	}
	want := []string{"yes", "no", "-"}
	for i, wantCell := range want {
		cells := tableCells(lines[i+1])
		if got := cells[ephemeralAt]; got != wantCell {
			t.Errorf("%s EPHEMERAL = %q, want %q", brokers[i].Alias, got, wantCell)
		}
	}
}

// TestWriteBrokerListEmpty checks that no Brokers write "Brokers: none".
func TestWriteBrokerListEmpty(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteBrokerList(&buf, nil); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	if got, want := buf.String(), "Brokers: none\n"; got != want {
		t.Errorf("WriteBrokerList output = %q, want %q", got, want)
	}
}

// TestWriteBrokerListPathColumn checks the PATH column between LINK and ADDRESSES
// and the value for a relayed peer, a direct peer, a peer in backoff and a
// non-peer.
func TestWriteBrokerListPathColumn(t *testing.T) {
	brokers := []*localpb.BrokerInfo{
		{
			Alias:        "relayed",
			IsPeer:       true,
			LinkState:    localpb.LinkState_LINK_STATE_ESTABLISHED,
			LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
			RelayAddress: "relay.example.net:17444",
			StatusDetail: "relay relay.example.net:17444 refused: this relay user exceeded a limit",
		},
		{
			Alias:     "direct",
			IsPeer:    true,
			LinkState: localpb.LinkState_LINK_STATE_ESTABLISHED,
			LinkPath:  localpb.LinkPath_LINK_PATH_DIRECT,
		},
		{
			Alias:     "backoff",
			IsPeer:    true,
			LinkState: localpb.LinkState_LINK_STATE_BACKOFF,
		},
		{Alias: "plain", IsPeer: false},
	}

	var buf bytes.Buffer
	if err := WriteBrokerList(&buf, brokers); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	header := tableCells(lines[0])
	linkAt, pathAt, addressesAt := indexOf(header, "LINK"), indexOf(header, "PATH"), indexOf(header, "ADDRESSES")
	if linkAt < 0 || pathAt != linkAt+1 || addressesAt != pathAt+1 {
		t.Fatalf("broker list header = %q, want PATH between LINK and ADDRESSES", header)
	}

	wantPaths := []string{
		"relay relay.example.net:17444",
		"direct",
		"-",
		"-",
	}
	for i, want := range wantPaths {
		cells := tableCells(lines[i+1])
		if pathAt >= len(cells) {
			t.Fatalf("row %d has %d cells, want a PATH cell", i, len(cells))
		}
		if got := cells[pathAt]; got != want {
			t.Errorf("row %d PATH = %q, want %q", i, got, want)
		}
	}
	cells := tableCells(lines[1])
	if got, want := cells[len(cells)-1], brokers[0].GetStatusDetail(); got != want {
		t.Errorf("relayed peer DETAIL = %q, want the relay text %q", got, want)
	}
}

// TestWriteBrokerListReachability checks the REACHABILITY and SINCE columns:
// the state name and the time in UTC to the second, "-" for a connected peer's
// time, a non-peer and an unspecified value, and a control character cleaned in
// an alias.
func TestWriteBrokerListReachability(t *testing.T) {
	since := timestamppb.New(time.Date(2026, 12, 5, 10, 30, 15, 987000000, time.FixedZone("UTC+8", 8*60*60)))
	brokers := []*localpb.BrokerInfo{
		{Alias: "connected", IsPeer: true, Reachability: localpb.PeerReachability_PEER_REACHABILITY_CONNECTED},
		{Alias: "reconnecting", IsPeer: true, Reachability: localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING, ReachabilitySince: since},
		{Alias: "unreachable", IsPeer: true, Reachability: localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE, ReachabilitySince: since},
		{Alias: "far", IsPeer: false, Reachability: localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE, ReachabilitySince: since},
		{Alias: "unspecified", IsPeer: true, Reachability: localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED, ReachabilitySince: since},
		{Alias: "bad\x01alias", IsPeer: true, Reachability: localpb.PeerReachability_PEER_REACHABILITY_CONNECTED},
	}

	var buf bytes.Buffer
	if err := WriteBrokerList(&buf, brokers); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	header := tableCells(lines[0])
	reachAt, sinceAt := indexOf(header, "REACHABILITY"), indexOf(header, "SINCE")
	if reachAt < 0 || sinceAt != reachAt+1 {
		t.Fatalf("broker list header = %q, want REACHABILITY then SINCE", header)
	}
	wantAlias := []string{"connected", "reconnecting", "unreachable", "far", "unspecified", "bad\\x01alias"}
	wantReach := []string{"connected", "reconnecting", "unreachable", "-", "-", "connected"}
	wantSince := []string{"-", "2026-12-05T02:30:15Z", "2026-12-05T02:30:15Z", "-", "-", "-"}
	for i := range wantAlias {
		cells := tableCells(lines[i+1])
		if got := cells[0]; got != wantAlias[i] {
			t.Errorf("row %d ALIAS = %q, want %q", i, got, wantAlias[i])
		}
		if got := cells[reachAt]; got != wantReach[i] {
			t.Errorf("row %d REACHABILITY = %q, want %q", i, got, wantReach[i])
		}
		if got := cells[sinceAt]; got != wantSince[i] {
			t.Errorf("row %d SINCE = %q, want %q", i, got, wantSince[i])
		}
	}
}

// TestWritePairingResult checks the pairing result line with alias and
// fingerprint for each level.
func TestWritePairingResult(t *testing.T) {
	levels := []struct {
		name   string
		level  localpb.ServiceLevel
		broker string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "user-level Broker"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "system-level Broker"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Broker"},
	}
	resp := &localpb.ConnectResponse{
		Alias:       "hostB",
		Fingerprint: bytes.Repeat([]byte{0xcd}, 32),
	}
	for _, tc := range levels {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := writePairingResult(&buf, brokerLabel{level: tc.level}, resp); err != nil {
				t.Fatalf("WritePairingResult: %v", err)
			}
			want := "Paired the " + tc.broker + " with hostB (" + strings.Repeat("cd", 32) + ").\n"
			if got := buf.String(); got != want {
				t.Errorf("WritePairingResult output = %q, want %q", got, want)
			}
		})
	}
}

// TestWritePairingResultLink checks the link line WritePairingResult adds for
// each outcome and level, and that the first line stays as it was.
func TestWritePairingResultLink(t *testing.T) {
	levels := []struct {
		name   string
		level  localpb.ServiceLevel
		broker string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "user-level Broker"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "system-level Broker"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Broker"},
	}
	cases := []struct {
		name string
		resp *localpb.ConnectResponse
		want string
	}{
		{
			name: "established direct",
			resp: &localpb.ConnectResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
			},
			want: "Link established, direct.\n",
		},
		{
			name: "established through a relay",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:17444",
			},
			want: "Link established through relay relay.example.net:17444.\n",
		},
		{
			name: "established through a relay on the default port",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:443",
			},
			want: "Link established through relay relay.example.net.\n",
		},
		{
			name: "failed",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			},
			want: "Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.\n",
		},
		{
			name: "failed without a detail",
			resp: &localpb.ConnectResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
			},
			want: "Link failed.\n",
		},
		{
			name: "not established yet",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "relay relay.example.net:17444 cannot join the connection at this time",
			},
			want: "Link not established yet: relay relay.example.net:17444 cannot join the connection at this time; this Broker keeps trying, and peers broker list shows when it is up.\n",
		},
		{
			name: "not established yet without a detail",
			resp: &localpb.ConnectResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
			},
			want: "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up.\n",
		},
		{
			name: "unspecified",
			resp: &localpb.ConnectResponse{},
			want: "",
		},
		{
			name: "control character in the relay address",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay\x01.example:17444",
			},
			want: `Link established through relay relay\x01.example:17444.` + "\n",
		},
		{
			name: "control character in the detail",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "reason\x02",
			},
			want: `Link failed: reason\x02.` + "\n",
		},
	}
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	for _, tc := range cases {
		for _, level := range levels {
			t.Run(tc.name+"/"+level.name, func(t *testing.T) {
				resp := &localpb.ConnectResponse{
					Alias:        "hostB",
					Fingerprint:  fingerprint,
					LinkOutcome:  tc.resp.GetLinkOutcome(),
					LinkPath:     tc.resp.GetLinkPath(),
					RelayAddress: tc.resp.GetRelayAddress(),
					StatusDetail: tc.resp.GetStatusDetail(),
				}
				var buf bytes.Buffer
				if err := writePairingResult(&buf, brokerLabel{level: level.level}, resp); err != nil {
					t.Fatalf("WritePairingResult: %v", err)
				}
				want := "Paired the " + level.broker + " with hostB (" + strings.Repeat("cd", 32) + ").\n" + tc.want
				if got := buf.String(); got != want {
					t.Errorf("WritePairingResult output = %q, want %q", got, want)
				}
			})
		}
	}
}

// TestWriteRedialResult checks the single line WriteRedialResult writes for
// each outcome and role, including sanitizing the status detail.
func TestWriteRedialResult(t *testing.T) {
	cases := []struct {
		name string
		resp *localpb.RedialResponse
		want string
	}{
		{
			name: "nil response",
			resp: nil,
			want: "",
		},
		{
			name: "established direct",
			resp: &localpb.RedialResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
			},
			want: "Link established, direct.\n",
		},
		{
			name: "established through a relay",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:17444",
			},
			want: "Link established through relay relay.example.net:17444.\n",
		},
		{
			name: "failed",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "the peer no longer recognizes this Broker as its peer",
			},
			want: "Link failed: the peer no longer recognizes this Broker as its peer.\n",
		},
		{
			name: "failed without a detail",
			resp: &localpb.RedialResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
			},
			want: "Link failed.\n",
		},
		{
			name: "not established dialer",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
				Role:         localpb.PeerRole_PEER_ROLE_DIALER,
			},
			want: "Link not established yet: none of its addresses could be reached; this Broker keeps trying, and peers broker list shows when it is up.\n",
		},
		{
			name: "not established acceptor",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			want: "Link not established yet: none of its addresses could be reached; this Broker tries twice more within 2 minutes, and the link returns when the peer connects.\n",
		},
		{
			name: "not established unspecified role",
			resp: &localpb.RedialResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
			},
			want: "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up.\n",
		},
		{
			name: "control character in the detail",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "bad\x1bdetail",
			},
			want: `Link failed: bad\x1bdetail.` + "\n",
		},
		{
			name: "unspecified outcome",
			resp: &localpb.RedialResponse{},
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteRedialResult(&buf, tc.resp); err != nil {
				t.Fatalf("WriteRedialResult: %v", err)
			}
			if got := buf.String(); got != tc.want {
				t.Errorf("WriteRedialResult output = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestUnknownLevelNamesNoLevel checks that a level this binary does not know
// names no level: every line is the one written for SERVICE_LEVEL_UNSPECIFIED.
func TestUnknownLevelNamesNoLevel(t *testing.T) {
	const unknown = localpb.ServiceLevel(99)
	oldValue := &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: false}}
	newValue := &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}
	keyResp := &localpb.CreatePairingKeyResponse{Key: "one-time-key"}
	pairResp := &localpb.ConnectResponse{
		Alias:       "hostB",
		Fingerprint: bytes.Repeat([]byte{0xcd}, 32),
	}

	lines := []struct {
		name  string
		write func(level localpb.ServiceLevel) (string, error)
	}{
		{"WriteConfigChange", func(level localpb.ServiceLevel) (string, error) {
			var buf bytes.Buffer
			err := writeConfigChange(&buf, brokerLabel{level: level}, "topics.auto_join", oldValue, newValue)
			return buf.String(), err
		}},
		{"WritePairingKey", func(level localpb.ServiceLevel) (string, error) {
			var buf bytes.Buffer
			err := writePairingKey(&buf, brokerLabel{level: level}, keyResp)
			return buf.String(), err
		}},
		{"WritePairingResult", func(level localpb.ServiceLevel) (string, error) {
			var buf bytes.Buffer
			err := writePairingResult(&buf, brokerLabel{level: level}, pairResp)
			return buf.String(), err
		}},
	}
	for _, tc := range lines {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.write(unknown)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			want, err := tc.write(localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got != want {
				t.Errorf("%s with an unknown level = %q, want the line without a level %q", tc.name, got, want)
			}
		})
	}

	t.Run("brokerStateLine", func(t *testing.T) {
		for _, online := range []bool{false, true} {
			for _, changed := range []bool{false, true} {
				got := brokerStateLine(brokerLabel{level: unknown}, online, changed)
				want := brokerStateLine(brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED}, online, changed)
				if got != want {
					t.Errorf("brokerStateLine(unknown, %t, %t) = %q, want %q", online, changed, got, want)
				}
			}
		}
	})
}

// TestFormatConfigValueKinds checks the rendering of every ConfigValue kind and
// the empty forms.
func TestFormatConfigValueKinds(t *testing.T) {
	cases := []struct {
		name  string
		value *localpb.ConfigValue
		want  string
	}{
		{"nil", nil, ""},
		{"no oneof", &localpb.ConfigValue{}, ""},
		{"string", &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "hello"}}, "hello"},
		{"bool true", &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}, "true"},
		{"bool false", &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: false}}, "false"},
		{"int", &localpb.ConfigValue{Value: &localpb.ConfigValue_IntValue{IntValue: -42}}, "-42"},
		{"duration", &localpb.ConfigValue{Value: &localpb.ConfigValue_DurationValue{DurationValue: durationpb.New(90 * time.Second)}}, "1m30s"},
		{"string list", &localpb.ConfigValue{Value: &localpb.ConfigValue_StringListValue{StringListValue: &localpb.StringList{Values: []string{"a", "b"}}}}, "[a, b]"},
		{"string list with an alias indicator", &localpb.ConfigValue{Value: &localpb.ConfigValue_StringListValue{StringListValue: &localpb.StringList{Values: []string{"*"}}}}, `["*"]`},
		{"string list with a space", &localpb.ConfigValue{Value: &localpb.ConfigValue_StringListValue{StringListValue: &localpb.StringList{Values: []string{"name [abcdef]@aaaaaaaaaaaa"}}}}, `["name [abcdef]@aaaaaaaaaaaa"]`},
		{"secret set", &localpb.ConfigValue{Value: &localpb.ConfigValue_SecretIsSet{SecretIsSet: true}}, "<set>"},
		{"secret unset", &localpb.ConfigValue{Value: &localpb.ConfigValue_SecretIsSet{SecretIsSet: false}}, "<unset>"},
	}
	for _, tc := range cases {
		if got := FormatConfigValue(tc.value); got != tc.want {
			t.Errorf("FormatConfigValue(%s) = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestWriteStatusShowsAvailableUpdate checks that an available version adds the
// update line after the agents section.
func TestWriteStatusShowsAvailableUpdate(t *testing.T) {
	resp := &localpb.StatusResponse{
		CurrentVersion:   "0.1.1",
		AvailableVersion: "0.1.2",
	}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	want := "Broker service\n" +
		"  version:      peers 0.1.1\n" +
		"  alias:        -\n" +
		"  fingerprint:  -\n" +
		"  addresses:    -\n" +
		"\n" +
		"Agents: none\n" +
		"\n" +
		"Relays: none\n" +
		"\n" +
		"Update: 0.1.2 available (running 0.1.1); run peers update\n"
	if got := buf.String(); got != want {
		t.Errorf("WriteStatus output = %q, want %q", got, want)
	}
}

// TestWriteStatusOmitsUpdateLineWithoutAvailableVersion checks that no update
// line is written without an available version.
func TestWriteStatusOmitsUpdateLineWithoutAvailableVersion(t *testing.T) {
	resp := &localpb.StatusResponse{CurrentVersion: "0.1.1"}
	var buf bytes.Buffer
	if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	if got := buf.String(); strings.Contains(got, "Update:") {
		t.Errorf("WriteStatus output = %q, want no update line", got)
	}
}

func escapeForTest(r rune) string {
	if r < 0x100 {
		return fmt.Sprintf(`\x%02x`, r)
	}
	return fmt.Sprintf(`\u%04x`, r)
}

func assertNoControlCharacters(t *testing.T, out string, chars ...rune) {
	t.Helper()
	for _, r := range chars {
		if strings.ContainsRune(out, r) {
			t.Errorf("output carries the raw character U+%04X: %q", r, out)
		}
		if want := escapeForTest(r); !strings.Contains(out, want) {
			t.Errorf("output is missing the escaped form %q: %q", want, out)
		}
	}
}

// TestTerminalOutputNeutralizesControlCharacters checks that control and format
// characters in strings from the Broker are escaped in the list, status,
// degraded, audit and pairing key output.
func TestTerminalOutputNeutralizesControlCharacters(t *testing.T) {
	esc, bel, bidi := rune(0x1b), rune(0x07), rune(0x202e)
	evil := string(esc) + "]52;c;AAAA" + string(bel) + "x" + string(bidi) + "y"

	t.Run("WriteBrokerList address and detail", func(t *testing.T) {
		brokers := []*localpb.BrokerInfo{{
			Alias:               "peer",
			AdvertisedAddresses: []*localpb.AdvertisedAddress{{Kind: "direct", Addr: evil}},
			StatusDetail:        "line\nnext" + string(esc),
		}}
		var buf bytes.Buffer
		if err := WriteBrokerList(&buf, brokers); err != nil {
			t.Fatalf("WriteBrokerList: %v", err)
		}
		out := buf.String()
		assertNoControlCharacters(t, out, esc, bel, bidi)
		if want := "line next" + escapeForTest(esc); !strings.Contains(out, want) {
			t.Errorf("status detail = %q, want %q", out, want)
		}
	})

	t.Run("WriteBrokerList relay path", func(t *testing.T) {
		brokers := []*localpb.BrokerInfo{{
			Alias:        "peer",
			LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
			RelayAddress: evil,
		}}
		var buf bytes.Buffer
		if err := WriteBrokerList(&buf, brokers); err != nil {
			t.Fatalf("WriteBrokerList: %v", err)
		}
		assertNoControlCharacters(t, buf.String(), esc, bel, bidi)
	})

	t.Run("WriteStatus alias and addresses", func(t *testing.T) {
		resp := &localpb.StatusResponse{
			Alias:               "host" + string(esc),
			AdvertisedAddresses: []*localpb.AdvertisedAddress{{Kind: "direct", Addr: evil}},
		}
		var buf bytes.Buffer
		if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
			t.Fatalf("WriteStatus: %v", err)
		}
		assertNoControlCharacters(t, buf.String(), esc, bel, bidi)
	})

	t.Run("WriteStatus relay detail", func(t *testing.T) {
		resp := &localpb.StatusResponse{Relays: []*localpb.RelayInfo{{
			Name:    "primary" + evil,
			Address: "relay.example.net:17444" + evil,
			State:   localpb.RelayState_RELAY_STATE_REGISTERING,
			Detail:  "line\nnext\ttab" + string(bidi),
			Proxy:   "proxy.example.net:3128" + evil,
			Notice:  "notice" + string(esc) + string(bel),
			RelayUser: &localpb.RelayUser{
				Name: "user" + evil,
			},
		}}}
		var buf bytes.Buffer
		if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
			t.Fatalf("WriteStatus: %v", err)
		}
		out := buf.String()
		assertNoControlCharacters(t, out, esc, bel, bidi)
		if want := "line next tab" + escapeForTest(bidi); !strings.Contains(out, want) {
			t.Errorf("relay detail = %q, want %q", out, want)
		}
		if want := "relay primary" + escapeForTest(esc) + "]52;c;AAAA" + escapeForTest(bel) + "x" + escapeForTest(bidi) + "y: reached through proxy proxy.example.net:3128" + escapeForTest(esc) + "]52;c;AAAA" + escapeForTest(bel) + "x" + escapeForTest(bidi) + "y"; !strings.Contains(out, want) {
			t.Errorf("relay proxy line = %q, want %q", out, want)
		}
		if want := "relay primary" + escapeForTest(esc) + "]52;c;AAAA" + escapeForTest(bel) + "x" + escapeForTest(bidi) + "y: notice" + escapeForTest(esc) + escapeForTest(bel); !strings.Contains(out, want) {
			t.Errorf("relay notice line = %q, want %q", out, want)
		}
	})

	t.Run("WriteDegraded", func(t *testing.T) {
		var buf bytes.Buffer
		if err := WriteDegraded(&buf, localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY, "reason "+evil, "fix "+string(bel)); err != nil {
			t.Fatalf("WriteDegraded: %v", err)
		}
		assertNoControlCharacters(t, buf.String(), esc, bel, bidi)
	})

	t.Run("WriteAuditEvent unquoted detail", func(t *testing.T) {
		var buf bytes.Buffer
		if err := WriteAuditEvent(&buf, &localpb.AuditEvent{Detail: "x" + string(esc)}); err != nil {
			t.Fatalf("WriteAuditEvent: %v", err)
		}
		out := buf.String()
		assertNoControlCharacters(t, out, esc)
		if want := "detail=x" + escapeForTest(esc); !strings.Contains(out, want) {
			t.Errorf("audit line = %q, want %q", out, want)
		}
	})

	t.Run("WriteStatus update line versions", func(t *testing.T) {
		resp := &localpb.StatusResponse{
			CurrentVersion:   "0.1.1" + string(esc),
			AvailableVersion: "0.1.2" + string(bel),
		}
		var buf bytes.Buffer
		if err := WriteStatus(&buf, localpb.ServiceLevel_SERVICE_LEVEL_USER, resp); err != nil {
			t.Fatalf("WriteStatus: %v", err)
		}
		out := buf.String()
		if !strings.Contains(out, "Update: ") {
			t.Fatalf("output has no update line: %q", out)
		}
		assertNoControlCharacters(t, out, esc, bel)
	})

	t.Run("WritePairingKey address line", func(t *testing.T) {
		resp := &localpb.CreatePairingKeyResponse{Key: "k", ShownAddresses: []string{"host(10.0.0.1:1)" + string(esc)}}
		var buf bytes.Buffer
		if err := writePairingKey(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED}, resp); err != nil {
			t.Fatalf("WritePairingKey: %v", err)
		}
		for _, line := range strings.Split(buf.String(), "\n") {
			if !strings.Contains(line, "host(10.0.0.1:1)") {
				continue
			}
			assertNoControlCharacters(t, line, esc)
			return
		}
		t.Fatal("WritePairingKey printed no address line")
	})
}

// tableCellGap is the padding writeTable leaves between two cells.
var tableCellGap = regexp.MustCompile(`\s{2,}`)

// tableCells splits one table line written by writeTable into its cells.
func tableCells(line string) []string {
	return tableCellGap.Split(strings.TrimPrefix(line, "  "), -1)
}

// indexOf returns the position of want in items, or -1.
func indexOf(items []string, want string) int {
	for i, item := range items {
		if item == want {
			return i
		}
	}
	return -1
}

// TestSanitizeText checks how sanitizeText renders control, format and invalid
// UTF-8 input.
func TestSanitizeText(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"plain text", "host(10.0.0.1:1)", "host(10.0.0.1:1)"},
		{"multi-byte text", "节点一", "节点一"},
		{"tab newline carriage return", "a\tb\nc\rd", "a b c d"},
		{"C0 escape", "\x1b[31m", `\x1b[31m`},
		{"DEL", "a\x7fb", `a\x7fb`},
		{"C1 next line", "a\u0085b", `a\x85b`},
		{"bidi override", "a" + string(rune(0x202e)) + "b", "a" + "\x5c" + "u202eb"},
		{"format character above U+FFFF", "a" + string(rune(0xE0041)) + "b", `a\U000e0041b`},
		{"line separator", "a" + string(rune(0x2028)) + "b", "a b"},
		{"paragraph separator", "a" + string(rune(0x2029)) + "b", "a b"},
		{"invalid UTF-8", "a\xffb", `a\xffb`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sanitizeText(tc.in); got != tc.want {
				t.Errorf("sanitizeText(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

var errWriter = errors.New("terminal write failed")

type failWriter struct {
	allow int
	calls int
}

func (w *failWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.allow >= 0 && w.calls > w.allow {
		return 0, errWriter
	}
	return len(p), nil
}

// TestWriteErrorsArePropagated returns the writer's error from every write each
// reporter makes.
func TestWriteErrorsArePropagated(t *testing.T) {
	status := &localpb.StatusResponse{
		Agents:      []*localpb.AgentStatusEntry{{Address: "alice@host-a", Account: "a", Status: localpb.AgentStatus_AGENT_STATUS_IDLE}},
		Alias:       "host-a",
		Fingerprint: []byte{0xab},
		AdvertisedAddresses: []*localpb.AdvertisedAddress{
			{Kind: "direct", Addr: "host-a:17443"},
		},
		AvailableVersion: "0.2.0",
		CurrentVersion:   "0.1.0",
	}
	brokers := []*localpb.BrokerInfo{{Alias: "peer1"}}
	auditEvent := &localpb.AuditEvent{Event: localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_SET, Actor: "a"}
	configEntries := []*localpb.ConfigEntry{
		{Key: "a", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "1"}}},
		{Key: "b", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}},
	}
	pairingKey := &localpb.CreatePairingKeyResponse{
		Key:            "one-time",
		ExpiresAt:      timestamppb.New(time.Unix(0, 0)),
		ShownAddresses: []string{"host-a:1234"},
	}

	reporters := []struct {
		name string
		fn   func(io.Writer) error
	}{
		{"WriteStatus", func(w io.Writer) error {
			return WriteStatus(w, localpb.ServiceLevel_SERVICE_LEVEL_USER, status)
		}},
		{"WriteStatusEmpty", func(w io.Writer) error {
			return WriteStatus(w, localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, &localpb.StatusResponse{})
		}},
		{"WriteStatusState", func(w io.Writer) error {
			return WriteStatus(w, localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, &localpb.StatusResponse{
				Degraded: &localpb.DegradedState{Level: localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY, Reason: "r", Fix: "f"},
				Offline:  true,
			})
		}},
		{"WriteDegraded", func(w io.Writer) error {
			return WriteDegraded(w, localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY, "r", "f")
		}},
		{"WriteAuditEvent", func(w io.Writer) error { return WriteAuditEvent(w, auditEvent) }},
		{"WriteConfigEntries", func(w io.Writer) error {
			return WriteConfigEntries(w, configEntries, func(string) string { return "description" })
		}},
		{"WriteConfigChange", func(w io.Writer) error {
			return writeConfigChange(w, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, "k", configEntries[0].GetValue(), configEntries[1].GetValue())
		}},
		{"WritePairingKey", func(w io.Writer) error {
			return writePairingKey(w, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, pairingKey)
		}},
		{"WriteBrokerList", func(w io.Writer) error { return WriteBrokerList(w, brokers) }},
		{"WritePairingResult", func(w io.Writer) error {
			return writePairingResult(w, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, &localpb.ConnectResponse{Alias: "peer1"})
		}},
	}

	for _, reporter := range reporters {
		t.Run(reporter.name, func(t *testing.T) {
			var count failWriter
			count.allow = -1
			if err := reporter.fn(&count); err != nil {
				t.Fatalf("unlimited writes failed: %v", err)
			}
			if count.calls == 0 {
				t.Fatal("the reporter made no write")
			}
			for allow := 0; allow < count.calls; allow++ {
				w := &failWriter{allow: allow}
				err := reporter.fn(w)
				if !errors.Is(err, errWriter) {
					t.Fatalf("with writes 1..%d allowed and write %d failing, error = %v, want %v",
						allow, allow+1, err, errWriter)
				}
			}
		})
	}
}

// TestStatusEntriesSortsByAgentIDWithinAddress orders agents by agent id inside
// one address.
func TestStatusEntriesSortsByAgentIDWithinAddress(t *testing.T) {
	resp := &localpb.StatusResponse{Agents: []*localpb.AgentStatusEntry{
		{Address: "same@host", AgentId: "b"},
		{Address: "same@host", AgentId: "a"},
	}}
	agents := statusEntries(resp)
	if len(agents) != 2 || agents[0].GetAgentId() != "a" || agents[1].GetAgentId() != "b" {
		t.Fatalf("statusEntries order = %v, want agent ids a then b", agents)
	}
}

// TestFormatAddressesVariants checks how an address renders when it has a kind,
// an address, both or neither.
func TestFormatAddressesVariants(t *testing.T) {
	tests := []struct {
		name string
		in   []*localpb.AdvertisedAddress
		want string
	}{
		{"none", nil, "-"},
		{"both empty", []*localpb.AdvertisedAddress{{}}, "-"},
		{"address only", []*localpb.AdvertisedAddress{{Addr: "host:1"}}, "host:1"},
		{"kind only", []*localpb.AdvertisedAddress{{Kind: "ssh"}}, "ssh"},
		{"kind and address", []*localpb.AdvertisedAddress{{Kind: "ssh", Addr: "host:1"}}, "ssh host:1"},
		{"relay address keeps its port", []*localpb.AdvertisedAddress{{Kind: "relay", Addr: "relay://relay.example.net:443/zz"}}, "relay relay://relay.example.net:443/zz"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatAddresses(tt.in); got != tt.want {
				t.Fatalf("formatAddresses = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestFormatPeerRefVariants joins the alias and fingerprint of a peer reference.
func TestFormatPeerRefVariants(t *testing.T) {
	tests := []struct {
		name string
		in   *localpb.PeerRef
		want string
	}{
		{"nil", nil, ""},
		{"alias and fingerprint", &localpb.PeerRef{Alias: "a", Fingerprint: []byte{0x01}}, "a(01)"},
		{"alias only", &localpb.PeerRef{Alias: "a"}, "a"},
		{"fingerprint only", &localpb.PeerRef{Fingerprint: []byte{0x02}}, "02"},
		{"neither", &localpb.PeerRef{}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatPeerRef(tt.in); got != tt.want {
				t.Fatalf("formatPeerRef = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestEnumLabelUnknownValue prints an unknown value as its number and a known one
// without its prefix.
func TestEnumLabelUnknownValue(t *testing.T) {
	if got := enumLabel(map[int32]string{}, "X_", 7); got != "7" {
		t.Fatalf("enumLabel(unknown) = %q, want 7", got)
	}
	if got := enumLabel(map[int32]string{1: "X_ONE"}, "X_", 1); got != "one" {
		t.Fatalf("enumLabel(known) = %q, want one", got)
	}
}

// TestAgentStatusNameUnspecified renders an unspecified agent status as the empty
// cell.
func TestAgentStatusNameUnspecified(t *testing.T) {
	if got := agentStatusName(localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED); got != emptyCell {
		t.Fatalf("agentStatusName(unspecified) = %q, want %q", got, emptyCell)
	}
}

// TestWriteConfigChangeRendersDuration renders a duration value on the change
// line.
func TestWriteConfigChangeRendersDuration(t *testing.T) {
	var buf bytes.Buffer
	old := &localpb.ConfigValue{Value: &localpb.ConfigValue_DurationValue{DurationValue: durationpb.New(90 * time.Minute)}}
	newValue := &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "x"}}
	if err := writeConfigChange(&buf, brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_USER}, "k", old, newValue); err != nil {
		t.Fatalf("WriteConfigChange: %v", err)
	}
	if got, want := buf.String(), "Changed k on the user-level Broker: 1h30m0s -> x\n"; got != want {
		t.Fatalf("WriteConfigChange = %q, want %q", got, want)
	}
}

// TestWriteCardTextWritesOneLine checks that a card is written on one line.
func TestWriteCardTextWritesOneLine(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteCardText(&buf, "pcard1.raw.sig"); err != nil {
		t.Fatalf("WriteCardText: %v", err)
	}
	if want := "pcard1.raw.sig\n"; buf.String() != want {
		t.Errorf("WriteCardText = %q, want %q", buf.String(), want)
	}
}

// TestWritePeerAddLines checks the lines `peers broker add` prints for an added
// or replaced peer, both roles, each level word, and a card with no usable
// address for either role, with and without relay addresses.
func TestWritePeerAddLines(t *testing.T) {
	head := "Added hostB (" + cardTestFingerprint + ") as a peer of the user-level Broker; this side is the "
	replacedHead := "Replaced the peer hostB (" + cardTestFingerprint + ") as a peer of the user-level Broker; this side is the "
	dialerNext := "On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect hostB dials it again.\n"
	acceptorNext := "On the other side, add this side's card with --role dialer.\n"
	noRelaysLine := "No address in the card is usable from this side: the card holds none; this side cannot dial hostB until it learns an address of hostB, from a card of it added here or when hostB dials this side.\n"

	cases := []struct {
		name  string
		level localpb.ServiceLevel
		resp  *localpb.AddPeerResponse
		role  string
		want  string
	}{
		{
			name:  "acceptor added",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp:  &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Usable: true},
			role:  "acceptor",
			want:  head + "acceptor.\n" + acceptorNext,
		},
		{
			name:  "dialer added at system level",
			level: localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM,
			resp:  &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Usable: true},
			role:  "dialer",
			want:  "Added hostB (" + cardTestFingerprint + ") as a peer of the system-level Broker; this side is the dialer.\n" + dialerNext,
		},
		{
			name:  "replaced dialer with no level reported",
			level: localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED,
			resp:  &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Replaced: true, Usable: true},
			role:  "dialer",
			want:  "Replaced the peer hostB (" + cardTestFingerprint + ") as a peer of the Broker; this side is the dialer.\n" + dialerNext,
		},
		{
			name:  "replaced acceptor",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp:  &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Replaced: true, Usable: true},
			role:  "acceptor",
			want:  replacedHead + "acceptor.\n" + acceptorNext,
		},
		{
			name:  "dialer with relays without entry",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp: &localpb.AddPeerResponse{
				Fingerprint:        cardTestFingerprint,
				Alias:              "hostB",
				Usable:             false,
				RelaysWithoutEntry: []string{"relay.example:17443", "other.example:17444"},
			},
			role: "dialer",
			want: head + "dialer.\n" + dialerNext +
				"No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for relay.example:17443, other.example:17444 or the link cannot be dialed.\n",
		},
		{
			name:  "dialer with no address",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp:  &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Usable: false},
			role:  "dialer",
			want:  head + "dialer.\n" + dialerNext + noRelaysLine,
		},
		{
			name:  "acceptor with a relay without entry",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp: &localpb.AddPeerResponse{
				Fingerprint:        cardTestFingerprint,
				Alias:              "hostB",
				Usable:             false,
				RelaysWithoutEntry: []string{"relay.example:17443"},
			},
			role: "acceptor",
			want: head + "acceptor.\n" + acceptorNext +
				"No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for relay.example:17443, or this side cannot dial hostB and the link returns only when hostB dials this side.\n",
		},
		{
			name:  "acceptor with no address",
			level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
			resp:  &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Usable: false},
			role:  "acceptor",
			want:  head + "acceptor.\n" + acceptorNext + noRelaysLine,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := writePeerAdd(&buf, brokerLabel{level: tc.level}, tc.resp, tc.role, "hostB"); err != nil {
				t.Fatalf("writePeerAdd: %v", err)
			}
			if buf.String() != tc.want {
				t.Errorf("WritePeerAdd output =\n%q\nwant\n%q", buf.String(), tc.want)
			}
		})
	}
}

// TestWritePeerAddEmbeddedPhrase checks that the first line of a card-added
// peer names the persistence directory Broker when Hello reports the embedded
// level.
func TestWritePeerAddEmbeddedPhrase(t *testing.T) {
	var buf bytes.Buffer
	label := brokerLabel{level: localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED, socketPath: "/srv/peers-dir"}
	resp := &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB", Usable: true}
	if err := writePeerAdd(&buf, label, resp, "acceptor", ""); err != nil {
		t.Fatalf("writePeerAdd: %v", err)
	}
	first := "Added hostB (" + cardTestFingerprint + ") as a peer of the Broker of persistence directory /srv/peers-dir; this side is the acceptor.\n"
	if got := buf.String(); !strings.HasPrefix(got, first) {
		t.Errorf("writePeerAdd output = %q, want it to start with %q", got, first)
	}
}
