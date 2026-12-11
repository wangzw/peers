//go:build e2e

package e2e

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay115_RelayConfigCommands checks the acceptance of REQ-relay-115,
// REQ-relay-116 and REQ-relay-117 at user level: config list and get show the
// relay configuration file's keys and values in text and JSON, every JSON entry
// gives a value and none carries set, get shows the canonical address, set
// validates the whole file before writing and refuses an invalid value and an
// unknown key with the file unchanged, a file without read or write permission
// fails naming the file, set keeps the file's comments, key order, owner and
// mode, reports a key that applies at the next start, and the running relay
// adopts the change through its watch without restarting.
func TestREQRelay115_RelayConfigCommands(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		Mode:       harness.RelayModeSelfSigned,
		Listen:     ":17444",
		ConfigYAML: "relay:\n  max_connections: 1024\n",
	})
	node := c.Node("relay1")
	paths := rn.Paths()
	address := rn.Address()
	ownerBefore := rccFileOwner(t, node, paths.ConfigFile)

	list := rn.Command(t, "config", "list")
	if list.ExitCode != 0 {
		t.Fatalf("peers-relay config list: exit %d\nstdout: %s\nstderr: %s", list.ExitCode, list.Stdout, list.Stderr)
	}
	for _, want := range []string{
		"relay.address = " + address,
		"relay.max_connections = 1024",
		"relay.tls = self_signed",
		"relay.data_dir = " + paths.DataDir,
		"log.level = info",
	} {
		if !strings.Contains(list.Stdout, want+"\n") {
			t.Errorf("peers-relay config list does not show %q:\n%s", want, list.Stdout)
		}
	}

	for _, tc := range []struct{ key, value string }{
		{"relay.max_connections", "1024"},
		{"relay.address", address},
	} {
		got := rn.Command(t, "config", "get", tc.key)
		if got.ExitCode != 0 {
			t.Fatalf("peers-relay config get %s = exit %d, stderr %q", tc.key, got.ExitCode, got.Stderr)
		}
		lines := strings.Split(strings.TrimSuffix(got.Stdout, "\n"), "\n")
		if len(lines) != 2 || lines[0] != tc.key+" = "+tc.value || !strings.HasPrefix(lines[1], "    ") || strings.TrimSpace(lines[1]) == "" {
			t.Errorf("peers-relay config get %s printed %q, want %q and an indented description",
				tc.key, got.Stdout, tc.key+" = "+tc.value)
		}
	}

	// The JSON document gives format 1 and entries sorted by key, each with its
	// key, type and value.
	var listDoc struct {
		Format  int            `json:"format"`
		Entries []rccJSONEntry `json:"entries"`
	}
	jsonList := rn.Command(t, "config", "list", "--json")
	if jsonList.ExitCode != 0 {
		t.Fatalf("peers-relay config list --json: exit %d\nstdout: %s\nstderr: %s", jsonList.ExitCode, jsonList.Stdout, jsonList.Stderr)
	}
	if err := json.Unmarshal([]byte(jsonList.Stdout), &listDoc); err != nil {
		t.Fatalf("peers-relay config list --json printed no document: %v\n%s", err, jsonList.Stdout)
	}
	if listDoc.Format != 1 {
		t.Errorf("the JSON document's format = %d, want 1", listDoc.Format)
	}
	keys := make([]string, len(listDoc.Entries))
	for i, entry := range listDoc.Entries {
		keys[i] = entry.Key
	}
	if !sort.StringsAreSorted(keys) {
		t.Errorf("the JSON entries are not sorted by key: %v", keys)
	}
	rccJSONEntryValue(t, listDoc.Entries, "relay.address", "string", `"`+address+`"`)
	rccJSONEntryValue(t, listDoc.Entries, "relay.max_connections", "int", "1024")
	rccJSONEntryValue(t, listDoc.Entries, "log.level", "string", `"info"`)

	var getDoc struct {
		Format  int            `json:"format"`
		Entries []rccJSONEntry `json:"entries"`
	}
	jsonGet := rn.Command(t, "config", "get", "relay.address", "--json")
	if jsonGet.ExitCode != 0 {
		t.Fatalf("peers-relay config get relay.address --json: exit %d\nstdout: %s\nstderr: %s", jsonGet.ExitCode, jsonGet.Stdout, jsonGet.Stderr)
	}
	if err := json.Unmarshal([]byte(jsonGet.Stdout), &getDoc); err != nil {
		t.Fatalf("peers-relay config get --json printed no document: %v\n%s", err, jsonGet.Stdout)
	}
	if getDoc.Format != 1 || len(getDoc.Entries) != 1 || getDoc.Entries[0].Key != "relay.address" {
		t.Errorf("peers-relay config get --json = %+v, want format 1 and one relay.address entry", getDoc)
	}

	// The relay configuration file holds no secret key, so every entry gives a
	// value and none carries set.
	rccJSONEntryValuesOnly(t, listDoc.Entries)
	rccJSONEntryValuesOnly(t, getDoc.Entries)

	// Rewrite the file with comments, keeping the values the relay runs with.
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay wrote no status record")
	}
	pid := status.PID
	commentConfig := fmt.Sprintf("# relay configuration, edited by hand\nrelay:\n  address: %q\n  tls: self_signed\n  listen: %q\n  # the connection cap\n  max_connections: 1024\n", address, ":17444")
	rccWriteFile(t, node, paths.ConfigFile, []byte(commentConfig), "0600")

	// Changing a key the relay adopts while it runs keeps every comment and
	// every key order, enables the debug log level and is adopted without a
	// restart.
	set := rn.Command(t, "config", "set", "log.level", "debug")
	wantSet := "Changed log.level in the user-level relay configuration file " + paths.ConfigFile + ": info -> debug\n" +
		fmt.Sprintf("The running user-level relay (pid %d) has adopted the change.\n", pid)
	if set.ExitCode != 0 {
		t.Fatalf("peers-relay config set log.level debug: exit %d\nstdout: %s\nstderr: %s", set.ExitCode, set.Stdout, set.Stderr)
	}
	if set.Stdout != wantSet {
		t.Errorf("peers-relay config set log.level debug printed %q, want %q", set.Stdout, wantSet)
	}
	edited := string(node.ReadFile(t, paths.ConfigFile))
	for _, line := range strings.Split(commentConfig, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") && !strings.Contains(edited, line) {
			t.Errorf("the set dropped the comment line %q:\n%s", line, edited)
		}
	}
	for _, want := range []struct{ before, after string }{
		{"address:", "max_connections:"},
		{"max_connections:", "log:"},
	} {
		if strings.Index(edited, want.before) > strings.Index(edited, want.after) {
			t.Errorf("the set changed the order of %q and %q:\n%s", want.before, want.after, edited)
		}
	}
	harness.Eventually(t, harness.EventTimeout, "the running relay to reload the configuration", func() (bool, string) {
		if strings.Contains(string(rn.Log(t)), "relay: configuration reloaded") {
			return true, ""
		}
		return false, "the run log holds no reload line"
	})
	if after, ok := rn.Status(t); !ok || after.PID != pid {
		t.Errorf("the relay process id changed from %d across the adopted change", pid)
	}

	// A key that applies only at the next start says so and appears in the
	// status record's pending restart list; after the restart it takes effect.
	newListen := net.JoinHostPort(c.Addr("relay1", "net"), "17445")
	nextStart := rn.Command(t, "config", "set", "relay.listen", newListen)
	if nextStart.ExitCode != 0 {
		t.Fatalf("peers-relay config set relay.listen %s: exit %d\nstdout: %s\nstderr: %s",
			newListen, nextStart.ExitCode, nextStart.Stdout, nextStart.Stderr)
	}
	nextStartLines := strings.Split(strings.TrimRight(nextStart.Stdout, "\n"), "\n")
	if len(nextStartLines) != 2 {
		t.Fatalf("peers-relay config set relay.listen printed %d lines, want the change and the next-start line:\n%s",
			len(nextStartLines), nextStart.Stdout)
	}
	if !strings.HasPrefix(nextStartLines[0], "Changed relay.listen in the user-level relay configuration file "+paths.ConfigFile+": ") ||
		!strings.HasSuffix(nextStartLines[0], " -> "+newListen) {
		t.Errorf("the change line %q does not name the key, the file and %q", nextStartLines[0], newListen)
	}
	const nextStartLine = "The change applies at the next start of the relay service; restart it with peers-relay restart."
	if nextStartLines[1] != nextStartLine {
		t.Errorf("the next-start line = %q, want %q", nextStartLines[1], nextStartLine)
	}
	harness.Eventually(t, harness.EventTimeout, "relay.listen to be pending a restart", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, key := range status.PendingRestart {
			if key == "relay.listen" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("pending_restart is %v", status.PendingRestart)
	})
	rn.Restart(t)
	harness.Eventually(t, harness.EventTimeout, "the relay to listen on the next-start address", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		if status.Listen == newListen {
			return true, ""
		}
		return false, fmt.Sprintf("listen is %q, want %q", status.Listen, newListen)
	})

	// An invalid value and an unknown key each fail naming the cause and write
	// nothing.
	unchanged := node.ReadFile(t, paths.ConfigFile)
	invalidListen := rn.Command(t, "config", "set", "relay.listen", "nonsense")
	if invalidListen.ExitCode != 1 || invalidListen.Stdout != "" {
		t.Errorf("peers-relay config set relay.listen nonsense = exit %d, stdout %q; want exit 1 and empty standard output",
			invalidListen.ExitCode, invalidListen.Stdout)
	}
	for _, phrase := range []string{"relay.listen", "host:port"} {
		if !strings.Contains(invalidListen.Stderr, phrase) {
			t.Errorf("the refusal of an invalid relay.listen does not name %q: %s", phrase, invalidListen.Stderr)
		}
	}
	if after := node.ReadFile(t, paths.ConfigFile); !bytes.Equal(unchanged, after) {
		t.Errorf("an invalid relay.listen changed the configuration file:\nbefore: %s\nafter: %s", unchanged, after)
	}
	invalid := rn.Command(t, "config", "set", "relay.max_unauthenticated", "100000")
	if invalid.ExitCode != 1 || invalid.Stdout != "" {
		t.Errorf("peers-relay config set relay.max_unauthenticated 100000 = exit %d, stdout %q; want exit 1 and empty standard output",
			invalid.ExitCode, invalid.Stdout)
	}
	for _, key := range []string{"relay.max_unauthenticated", "relay.max_connections"} {
		if !strings.Contains(invalid.Stderr, key) {
			t.Errorf("the refusal of relay.max_unauthenticated does not name %q: %s", key, invalid.Stderr)
		}
	}
	if after := node.ReadFile(t, paths.ConfigFile); !bytes.Equal(unchanged, after) {
		t.Errorf("an invalid set changed the configuration file:\nbefore: %s\nafter: %s", unchanged, after)
	}
	unknown := rn.Command(t, "config", "set", "relay.nosuch", "1")
	if unknown.ExitCode != 1 || unknown.Stdout != "" {
		t.Errorf("peers-relay config set relay.nosuch 1 = exit %d, stdout %q; want exit 1 and empty standard output",
			unknown.ExitCode, unknown.Stdout)
	}
	if !strings.Contains(unknown.Stderr, "relay.nosuch") {
		t.Errorf("the refusal of an unknown key does not name it: %s", unknown.Stderr)
	}
	if after := node.ReadFile(t, paths.ConfigFile); !bytes.Equal(unchanged, after) {
		t.Errorf("setting an unknown key changed the configuration file:\nbefore: %s\nafter: %s", unchanged, after)
	}

	// Every successful set kept the file's owner, group and mode.
	if got := rccFileOwner(t, node, paths.ConfigFile); got != ownerBefore {
		t.Errorf("the configuration file's owner and mode changed from %q to %q across the sets", ownerBefore, got)
	}

	// A file without write permission refuses a set, and one without read
	// permission refuses list and get, each naming the file and the cause.
	rccChmod(t, node, paths.ConfigFile, "0444")
	readOnly := node.ReadFile(t, paths.ConfigFile)
	refusedWrite := rn.Command(t, "config", "set", "relay.max_connections", "256")
	rccRefusal(t, "config set on a read-only file", refusedWrite, paths.ConfigFile)
	if after := node.ReadFile(t, paths.ConfigFile); !bytes.Equal(readOnly, after) {
		t.Errorf("a refused set changed the read-only configuration file:\nbefore: %s\nafter: %s", readOnly, after)
	}
	rccChmod(t, node, paths.ConfigFile, "0000")
	for _, args := range [][]string{
		{"config", "get", "relay.max_connections"},
		{"config", "list"},
	} {
		refusedRead := rn.Command(t, args...)
		rccRefusal(t, strings.Join(args, " ")+" on an unreadable file", refusedRead, paths.ConfigFile)
	}
	rccChmod(t, node, paths.ConfigFile, "0600")
}

// rccJSONEntry is one entry of the relay configuration document.
type rccJSONEntry struct {
	Key   string          `json:"key"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
	Set   json.RawMessage `json:"set"`
}

// rccJSONEntryValuesOnly checks that every entry gives a value and none carries
// set, which the relay configuration file never needs because it holds no secret
// key.
func rccJSONEntryValuesOnly(t *testing.T, entries []rccJSONEntry) {
	t.Helper()
	for _, entry := range entries {
		if len(entry.Value) == 0 {
			t.Errorf("the JSON entry %s gives no value", entry.Key)
		}
		if len(entry.Set) != 0 {
			t.Errorf("the JSON entry %s carries set %s, want a value and no set", entry.Key, entry.Set)
		}
	}
}

// rccJSONEntryValue checks that entries holds key with the given type and value
// spelling.
func rccJSONEntryValue(t *testing.T, entries []rccJSONEntry, key, wantType, wantValue string) {
	t.Helper()
	for _, entry := range entries {
		if entry.Key != key {
			continue
		}
		if entry.Type != wantType {
			t.Errorf("the JSON entry %s has type %q, want %q", key, entry.Type, wantType)
		}
		if string(entry.Value) != wantValue {
			t.Errorf("the JSON entry %s has value %s, want %s", key, entry.Value, wantValue)
		}
		return
	}
	t.Errorf("the JSON document has no entry for %s", key)
}

// rccRefusal checks that a command refused a file named path with exit 1, empty
// standard output and a message naming the file and the missing permission.
func rccRefusal(t *testing.T, what string, res harness.ExecResult, path string) {
	t.Helper()
	if res.ExitCode != 1 {
		t.Errorf("%s exited %d, want 1\nstdout: %s\nstderr: %s", what, res.ExitCode, res.Stdout, res.Stderr)
	}
	if res.Stdout != "" {
		t.Errorf("%s printed %q on standard output, want nothing", what, res.Stdout)
	}
	for _, phrase := range []string{path, "permission denied"} {
		if !strings.Contains(res.Stderr, phrase) {
			t.Errorf("%s printed %q, which does not name %q", what, res.Stderr, phrase)
		}
	}
}

// rccWriteFile writes data to path as the node's account, keeping mode, through
// base64 so the bytes survive the shell.
func rccWriteFile(t *testing.T, node *harness.Node, path string, data []byte, mode string) {
	t.Helper()
	payload := base64.StdEncoding.EncodeToString(data)
	script := `tmp="$2.tmp.$$"; printf %s "$1" | base64 -d > "$tmp" && chmod "$3" "$tmp" && mv -f "$tmp" "$2"`
	res := node.Exec(t, []string{"sh", "-c", script, "sh", payload, path, mode}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("writing %s: exit %d: %s%s", path, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// rccChmod sets path's mode as the node's account.
func rccChmod(t *testing.T, node *harness.Node, path, mode string) {
	t.Helper()
	if res := node.Exec(t, []string{"chmod", mode, "--", path}, nil); res.ExitCode != 0 {
		t.Fatalf("chmod %s %s: exit %d: %s%s", mode, path, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// rccFileOwner returns path's owner, group and mode as stat prints them.
func rccFileOwner(t *testing.T, node *harness.Node, path string) string {
	t.Helper()
	res := node.Exec(t, []string{"stat", "-c", "%u:%g %a", "--", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("stat %s: exit %d: %s%s", path, res.ExitCode, res.Stdout, res.Stderr)
	}
	return strings.TrimSpace(res.Stdout)
}
