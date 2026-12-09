//go:build e2e

package e2e

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const statusByAccountSystemAlias = "sys"

var statusFingerprintPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// TestServiceStatusByAccount checks that the terminal status commands act on
// the Broker the caller's account selects, and that the status header carries
// this Broker's identity by level for every account.
func TestServiceStatusByAccount(t *testing.T) {
	if !srInit(t) {
		return
	}

	syscontainer.StartSystemService(t, "broker:\n  alias: "+statusByAccountSystemAlias+"\n")
	srWriteAccountConfig(t, "peer", "broker:\n  listen: \":17444\"\n")
	syscontainer.StartUserBroker(t, "peer", "--listen", ":17444")

	version := strings.TrimSpace(syscontainer.RunAs(t, "root", nil, "--version").Stdout)
	if !strings.HasPrefix(version, "peers ") {
		t.Fatalf("peers --version printed %q", version)
	}

	t.Run("REQ-broker-config-108", func(t *testing.T) {
		for _, tc := range []struct {
			account string
			first   string
		}{
			{"peer", "Broker service, user level"},
			{"other", "Broker service, system level"},
			{"root", "Broker service, system level"},
		} {
			res := syscontainer.RunAsProgram(t, tc.account, nil, brokerProgram, "status")
			if res.ExitCode != 0 {
				t.Fatalf("status as %s: exit %d\nstdout: %s\nstderr: %s",
					tc.account, res.ExitCode, res.Stdout, res.Stderr)
			}
			if first, _, _ := strings.Cut(res.Stdout, "\n"); first != tc.first {
				t.Errorf("status as %s starts with %q, want %q", tc.account, first, tc.first)
			}
		}
	})

	t.Run("REQ-broker-config-109", func(t *testing.T) {
		denied := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "config", "get", "broker.alias")
		if denied.ExitCode == 0 {
			t.Fatalf("config get as other without read permission succeeded: %s", denied.Stdout)
		}
		if !strings.Contains(denied.Stderr, "permission_denied") {
			t.Fatalf("config get as other without read permission does not name permission_denied: %s", denied.Stderr)
		}

		other := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
		root := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		for _, res := range []syscontainer.Result{other, root} {
			if res.ExitCode != 0 {
				t.Fatalf("status: exit %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
		}
		for _, label := range []string{"  alias:        ", "  fingerprint:  ", "  addresses:    "} {
			without := statusHeaderValue(t, other.Stdout, label)
			with := statusHeaderValue(t, root.Stdout, label)
			if without != with {
				t.Errorf("status %q without read permission is %q, with it %q", strings.TrimSpace(label), without, with)
			}
		}
		if got := statusHeaderValue(t, root.Stdout, "  fingerprint:  "); !statusFingerprintPattern.MatchString(got) {
			t.Errorf("system Broker fingerprint = %q, want 64 lowercase hex digits", got)
		}
		if got := statusHeaderValue(t, root.Stdout, "  alias:        "); got != statusByAccountSystemAlias {
			t.Errorf("system Broker alias = %q, want %q", got, statusByAccountSystemAlias)
		}
	})

	t.Run("REQ-update-019", func(t *testing.T) {
		want := "  version:      " + version
		for _, account := range []string{"peer", "other"} {
			res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status")
			if res.ExitCode != 0 {
				t.Fatalf("status as %s: exit %d\nstdout: %s\nstderr: %s",
					account, res.ExitCode, res.Stdout, res.Stderr)
			}
			if !statusHasLine(res.Stdout, want) {
				t.Errorf("status as %s has no %q line:\n%s", account, want, res.Stdout)
			}
		}
	})

	t.Run("REQ-broker-config-099", func(t *testing.T) {
		permGrantAdmins(t, "0660")

		if res := syscontainer.RunAsProgram(t, "adminmember", nil, brokerProgram, "offline"); res.ExitCode != 0 {
			t.Fatalf("service offline as adminmember: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		} else if want := "The system-level Broker is now offline.\n"; res.Stdout != want {
			t.Errorf("service offline as adminmember printed %q, want %q", res.Stdout, want)
		}
		statusByAccountRequireOffline(t, "adminmember", true)
		statusByAccountRequireOffline(t, "peer", false)
		statusByAccountRunOfflineCommand(t, "adminmember")
		statusByAccountRequireOffline(t, "adminmember", false)

		if res := syscontainer.RunAsProgram(t, "peer", nil, brokerProgram, "offline"); res.ExitCode != 0 {
			t.Fatalf("service offline as peer: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		} else if want := "The user-level Broker is now offline.\n"; res.Stdout != want {
			t.Errorf("service offline as peer printed %q, want %q", res.Stdout, want)
		}
		statusByAccountRequireOffline(t, "peer", true)
		statusByAccountRequireOffline(t, "adminmember", false)
		statusByAccountRunOfflineCommand(t, "peer")
		statusByAccountRequireOffline(t, "peer", false)

		if res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "offline"); res.ExitCode != 0 {
			t.Fatalf("service offline as root: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		} else if want := "The system-level Broker is now offline.\n"; res.Stdout != want {
			t.Errorf("service offline as root printed %q, want %q", res.Stdout, want)
		}
		statusByAccountRequireOffline(t, "root", true)
		statusByAccountRequireOffline(t, "peer", false)
		statusByAccountRunOfflineCommand(t, "root")
		statusByAccountRequireOffline(t, "root", false)

		// Each Broker records its own changes; a distinct alias per Broker keeps
		// the audit logs apart.
		for _, tc := range []struct{ account, alias string }{
			{"adminmember", "sysaudit"},
			{"peer", "peeraudit"},
		} {
			res := syscontainer.RunAsProgram(t, tc.account, nil, brokerProgram, "config", "set", "broker.alias", tc.alias)
			if res.ExitCode != 0 {
				t.Fatalf("config set broker.alias as %s: exit %d\nstdout: %s\nstderr: %s",
					tc.account, res.ExitCode, res.Stdout, res.Stderr)
			}
		}
		for _, tc := range []struct{ account, want, unwanted string }{
			{"adminmember", "sysaudit", "peeraudit"},
			{"root", "sysaudit", "peeraudit"},
			{"peer", "peeraudit", "sysaudit"},
		} {
			res := syscontainer.RunAsProgram(t, tc.account, nil, brokerProgram, "audit")
			if res.ExitCode != 0 {
				t.Fatalf("service audit as %s: exit %d\nstdout: %s\nstderr: %s",
					tc.account, res.ExitCode, res.Stdout, res.Stderr)
			}
			if !strings.Contains(res.Stdout, "new="+tc.want) {
				t.Errorf("audit as %s does not record new=%s:\n%s", tc.account, tc.want, res.Stdout)
			}
			if strings.Contains(res.Stdout, "new="+tc.unwanted) {
				t.Errorf("audit as %s records new=%s from the other Broker:\n%s", tc.account, tc.unwanted, res.Stdout)
			}
		}
	})
}

// TestServiceStatusStoppedSystemService checks the no-Broker form when the
// system service is installed but stopped: the caller sees the system-level
// state and is told how to start it.
func TestServiceStatusStoppedSystemService(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	syscontainer.StartSystemService(t, "")
	stop := syscontainer.Command("root", nil, "systemctl", "stop", "peers.service")
	if out, err := stop.CombinedOutput(); err != nil {
		t.Fatalf("syscontainer: systemctl stop peers.service: %v\n%s", err, strings.TrimSpace(string(out)))
	}

	res := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
	if res.ExitCode != 1 {
		t.Fatalf("status as other: exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	want := "Broker service, system level\n" +
		"  state:        installed, not running; start it with sudo peers-broker start\n"
	if res.Stdout != want {
		t.Errorf("status as other printed %q, want %q", res.Stdout, want)
	}
	if res.Stderr != "" {
		t.Errorf("status as other wrote to standard error: %q", res.Stderr)
	}

	asJSON := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status", "--json")
	if asJSON.ExitCode != res.ExitCode {
		t.Fatalf("status --json as other exited %d, the text %d", asJSON.ExitCode, res.ExitCode)
	}
	doc := brokerStatusJSONDoc(t, asJSON, 1)
	for member, want := range map[string]string{"service": "broker", "level": "system", "state": "not_running"} {
		if got := brokerStatusJSONMemberString(t, doc, member); got != want {
			t.Errorf("status --json as other: %s = %q, want %q", member, got, want)
		}
	}
}

// brokerStatusJSONDoc decodes one peers-broker status --json document of the
// Broker, checking its exit code, its empty standard error and its one-line
// format-1 form.
func brokerStatusJSONDoc(t *testing.T, res syscontainer.Result, wantCode int) map[string]json.RawMessage {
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

// brokerStatusJSONMemberString returns a string member of a decoded Broker
// status document, or "" when the member is absent.
func brokerStatusJSONMemberString(t *testing.T, doc map[string]json.RawMessage, member string) string {
	t.Helper()
	var value string
	if raw, ok := doc[member]; ok {
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatalf("decoding %q: %v", member, err)
		}
	}
	return value
}

// brokerStatusJSONAgent is one item of a Broker status document's agents. The
// optional members are pointers so a stray one is visible.
type brokerStatusJSONAgent struct {
	Address      string   `json:"address"`
	Account      string   `json:"account"`
	Status       *string  `json:"status"`
	Topics       []string `json:"topics"`
	PreviousName *string  `json:"previous_name"`
}

// brokerStatusJSONAddress is one item of a Broker status document's
// advertised_addresses.
type brokerStatusJSONAddress struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

// brokerStatusJSONRelay is one item of a Broker status document's relays.
type brokerStatusJSONRelay struct {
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

// brokerStatusJSONAgents decodes the agents member of a Broker status document.
func brokerStatusJSONAgents(t *testing.T, doc map[string]json.RawMessage) []brokerStatusJSONAgent {
	t.Helper()
	var agents []brokerStatusJSONAgent
	if err := json.Unmarshal(doc["agents"], &agents); err != nil {
		t.Fatalf("decoding agents: %v", err)
	}
	return agents
}

// brokerStatusJSONRelays decodes the relays member of a Broker status document.
func brokerStatusJSONRelays(t *testing.T, doc map[string]json.RawMessage) []brokerStatusJSONRelay {
	t.Helper()
	var relays []brokerStatusJSONRelay
	if err := json.Unmarshal(doc["relays"], &relays); err != nil {
		t.Fatalf("decoding relays: %v", err)
	}
	return relays
}

// findStatusAgent returns the agent whose address begins with prefix, or nil
// when none does.
func findStatusAgent(agents []brokerStatusJSONAgent, prefix string) *brokerStatusJSONAgent {
	for i := range agents {
		if strings.HasPrefix(agents[i].Address, prefix) {
			return &agents[i]
		}
	}
	return nil
}

// findStatusRelay returns the relay entry of relays named name, or nil when
// none is.
func findStatusRelay(relays []brokerStatusJSONRelay, name string) *brokerStatusJSONRelay {
	for i := range relays {
		if relays[i].Name == name {
			return &relays[i]
		}
	}
	return nil
}

func statusHeaderValue(t *testing.T, stdout, label string) string {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		if value, ok := strings.CutPrefix(line, label); ok {
			return value
		}
	}
	t.Fatalf("status output has no %q line:\n%s", strings.TrimSpace(label), stdout)
	return ""
}

func statusHasLine(stdout, want string) bool {
	for _, line := range strings.Split(stdout, "\n") {
		if line == want {
			return true
		}
	}
	return false
}

func statusByAccountRequireOffline(t *testing.T, account string, want bool) {
	t.Helper()
	res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status")
	if res.ExitCode != 0 {
		t.Fatalf("status as %s: exit %d\nstdout: %s\nstderr: %s", account, res.ExitCode, res.Stdout, res.Stderr)
	}
	if got := strings.Contains(res.Stdout, "Broker: offline;"); got != want {
		t.Errorf("status as %s shows the offline line: %v, want %v\n%s", account, got, want, res.Stdout)
	}
}

// statusByAccountRunOfflineCommand runs, as the same account, the command the
// status offline line prints, so the line names a command that works.
func statusByAccountRunOfflineCommand(t *testing.T, account string) {
	t.Helper()
	res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status")
	if res.ExitCode != 0 {
		t.Fatalf("status as %s: exit %d\nstdout: %s\nstderr: %s", account, res.ExitCode, res.Stdout, res.Stderr)
	}
	const prefix = "Broker: offline; messages from other hosts are refused. Run "
	const suffix = " to accept them."
	var command []string
	for _, line := range strings.Split(res.Stdout, "\n") {
		rest, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		printed, ok := strings.CutSuffix(rest, suffix)
		if !ok {
			t.Fatalf("status as %s: offline line = %q, want it to end with %q", account, line, suffix)
		}
		words := strings.Fields(printed)
		if len(words) < 2 || words[0] != brokerProgram {
			t.Fatalf("status as %s: offline line prints %q, want a peers-broker command", account, printed)
		}
		command = words[1:]
	}
	if command == nil {
		t.Fatalf("status as %s shows no offline line:\n%s", account, res.Stdout)
	}
	if out := syscontainer.RunAsProgram(t, account, nil, brokerProgram, command...); out.ExitCode != 0 {
		t.Fatalf("the offline line's command %q as %s: exit %d\nstdout: %s\nstderr: %s",
			strings.Join(command, " "), account, out.ExitCode, out.Stdout, out.Stderr)
	}
}

// TestREQBrokerConfig143_NoPermissionJSON checks the no_permission document:
// an account the system socket refuses, although another account's agent is
// registered, gets exit 1 and a document that lists no agent. The socket
// group and mode are the ones REQ-broker-config-027 restricts its use with.
func TestREQBrokerConfig143_NoPermissionJSON(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t,
		"broker:\n  local_socket_group: peers-users\n  local_socket_mode: \"0660\"\n")
	syscontainer.WaitFor(t, "the system socket to be 0660 peers-users", func() bool {
		mode, gid := sgSocketModeGID(t, sgSocketPath)
		return mode == 0o660 && gid == sgUsersGID
	})

	peer := syscontainer.NewSession(t, "peer", "alpha")
	sgWaitRegistered(t, peer)
	syscontainer.WaitFor(t, "the system Broker to list peer's agent", func() bool {
		res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
		return res.ExitCode == 0 && strings.Contains(res.Stdout, "alpha@")
	})

	text := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
	res := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status", "--json")
	if res.ExitCode != 1 || res.ExitCode != text.ExitCode {
		t.Fatalf("status --json as other: exit %d, text exit %d, want 1\nstdout: %s\nstderr: %s",
			res.ExitCode, text.ExitCode, res.Stdout, res.Stderr)
	}
	if res.Stderr != "" || text.Stderr != "" {
		t.Errorf("status as other wrote %q to standard error, text wrote %q, want none", res.Stderr, text.Stderr)
	}
	if !strings.HasSuffix(res.Stdout, "\n") || strings.Count(res.Stdout, "\n") != 1 {
		t.Fatalf("status --json as other did not write exactly one line:\n%q", res.Stdout)
	}
	want := `{"format":1,"service":"broker","level":"system","state":"no_permission"}` + "\n"
	if res.Stdout != want {
		t.Errorf("status --json as other wrote %q, want %q", res.Stdout, want)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("decoding the document %q: %v", res.Stdout, err)
	}
	if _, ok := doc["agents"]; ok {
		t.Errorf("the no_permission document lists an agent: %s", res.Stdout)
	}
}
