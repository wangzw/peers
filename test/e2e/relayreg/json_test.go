//go:build e2e

package relayreg

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/test/e2e/harness"
)

// decodeSingleJSONDocument decodes a --json command's standard output as
// exactly one JSON object on one line and returns its members. A document is
// complete when nothing follows it but its one newline.
func decodeSingleJSONDocument(t *testing.T, what, stdout string) map[string]any {
	t.Helper()
	if !strings.HasSuffix(stdout, "\n") {
		t.Fatalf("%s: the document does not end with a newline: %q", what, stdout)
	}
	body := strings.TrimSuffix(stdout, "\n")
	if strings.Contains(body, "\n") {
		t.Fatalf("%s: more than one line was written: %q", what, stdout)
	}
	dec := json.NewDecoder(strings.NewReader(body))
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("%s: decoding the document: %v: %q", what, err, stdout)
	}
	if dec.More() {
		t.Fatalf("%s: more than one JSON value follows: %q", what, stdout)
	}
	return doc
}

// checkMembers checks that obj's members are exactly want, so a member the
// document must not carry fails the check.
func checkMembers(t *testing.T, what string, obj map[string]any, want ...string) {
	t.Helper()
	got := make([]string, 0, len(obj))
	for name := range obj {
		got = append(got, name)
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("%s: members are %v, want %v", what, got, want)
	}
}

// jsonObject returns the object member name of doc.
func jsonObject(t *testing.T, what string, doc map[string]any, name string) map[string]any {
	t.Helper()
	obj, ok := doc[name].(map[string]any)
	if !ok {
		t.Fatalf("%s: member %q is %v, want an object", what, name, doc[name])
	}
	return obj
}

// jsonArray returns the array member name of doc.
func jsonArray(t *testing.T, what string, doc map[string]any, name string) []any {
	t.Helper()
	list, ok := doc[name].([]any)
	if !ok {
		t.Fatalf("%s: member %q is %v, want an array", what, name, doc[name])
	}
	return list
}

// jsonNumber returns the number member value as an int64.
func jsonNumber(t *testing.T, what string, value any) int64 {
	t.Helper()
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("%s: %v is not a number", what, value)
	}
	return int64(number)
}

// jsonTime parses a time member as RFC 3339 UTC.
func jsonTime(t *testing.T, what string, value any) time.Time {
	t.Helper()
	text, ok := value.(string)
	if !ok {
		t.Fatalf("%s: %v is not a string", what, value)
	}
	parsed, err := time.Parse(time.RFC3339, text)
	if err != nil {
		t.Fatalf("%s: %q is not RFC 3339: %v", what, text, err)
	}
	return parsed
}

// usageRecordOf returns the status record's usage entry for user.
func usageRecordOf(status harness.RelayStatus, user string) (harness.RelayUsageRecord, bool) {
	for _, record := range status.Usage {
		if record.User == user {
			return record, true
		}
	}
	return harness.RelayUsageRecord{}, false
}

// userEntryList indexes a user list document's users by name and keeps their
// order.
func userEntryList(t *testing.T, doc map[string]any) (map[string]map[string]any, []string) {
	t.Helper()
	list := jsonArray(t, "the user list document", doc, "users")
	byName := make(map[string]map[string]any, len(list))
	order := make([]string, 0, len(list))
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("a user entry is %v, want an object", item)
		}
		name, _ := entry["name"].(string)
		if name == "" {
			t.Fatalf("a user entry has no name: %v", entry)
		}
		if _, dup := byName[name]; dup {
			t.Fatalf("user %q is listed twice", name)
		}
		byName[name] = entry
		order = append(order, name)
	}
	return byName, order
}

// TestREQRelay113_UserListJSON checks the document of peers relay user list
// --json against the status record of a running relay and against the saved
// usage of a stopped one, and that the text output is unchanged.
func TestREQRelay113_UserListJSON(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	dialer := rc.peer(t, "hostA", "json113dialer")
	target := rc.peer(t, "hostB", "json113target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	alias := relayedPeerAlias(t, dialer.node)
	waitAgentVisible(t, dialer.sess, "json113target")
	payload := strings.Repeat("x", 4096)
	dialer.sess.Call(t, "send_message", map[string]any{
		"to":      "json113target@" + alias,
		"message": payload,
	}).MustOK(t)

	var alice harness.RelayUsageRecord
	harness.Eventually(t, harness.EventTimeout, "the status record to show alice's usage", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, record := range status.Usage {
			if record.User == "alice" {
				alice = record
				return record.BytesSent >= int64(len(payload)) && record.RelayedConnections >= 1,
					fmt.Sprintf("alice sent %d bytes over %d connections", record.BytesSent, record.RelayedConnections)
			}
		}
		return false, "no usage entry for alice"
	})
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	alice, ok = usageRecordOf(status, "alice")
	if !ok {
		t.Fatalf("the status record does not list alice")
	}
	bob, bobListed := usageRecordOf(status, "bob")

	wantLevel := "user"
	if rc.paths["relay1"].Level == relay.LevelSystem {
		wantLevel = "system"
	}
	usersFile := rc.paths["relay1"].UsersFile

	run := rn.Command(t, "user", "list", "--json")
	if run.ExitCode != 0 {
		t.Fatalf("peers relay user list --json: exit code %d: %s%s", run.ExitCode, run.Stdout, run.Stderr)
	}
	doc := decodeSingleJSONDocument(t, "peers relay user list --json", run.Stdout)
	checkMembers(t, "the user list document", doc, "format", "level", "users_file", "usage", "users")
	if got := jsonNumber(t, "format", doc["format"]); got != 1 {
		t.Errorf("format = %d, want 1", got)
	}
	if doc["level"] != wantLevel {
		t.Errorf("level = %v, want %q", doc["level"], wantLevel)
	}
	if doc["users_file"] != usersFile {
		t.Errorf("users_file = %v, want %q", doc["users_file"], usersFile)
	}
	usage := jsonObject(t, "the user list document", doc, "usage")
	checkMembers(t, "the usage member while the relay runs", usage, "source")
	if usage["source"] != "running" {
		t.Errorf("usage.source = %v, want running", usage["source"])
	}

	users, order := userEntryList(t, doc)
	if strings.Join(order, ",") != "alice,bob" {
		t.Errorf("users are ordered %v, want alice then bob", order)
	}
	aliceEntry := users["alice"]
	checkMembers(t, "alice's entry while the relay runs", aliceEntry,
		"name", "state", "keys", "note", "registrations", "relayed_connections", "bytes_sent")
	if aliceEntry["state"] != "enabled" {
		t.Errorf("alice's state = %v, want enabled", aliceEntry["state"])
	}
	if got := jsonNumber(t, "alice's keys", aliceEntry["keys"]); got != 1 {
		t.Errorf("alice's keys = %d, want 1", got)
	}
	if aliceEntry["note"] != "" {
		t.Errorf("alice's note = %v, want empty", aliceEntry["note"])
	}
	if got := jsonNumber(t, "alice's registrations", aliceEntry["registrations"]); got != int64(alice.Registrations) {
		t.Errorf("alice's registrations = %d, want the status record's %d", got, alice.Registrations)
	}
	if got := jsonNumber(t, "alice's relayed_connections", aliceEntry["relayed_connections"]); got != int64(alice.RelayedConnections) || got < 1 {
		t.Errorf("alice's relayed_connections = %d, want the status record's %d, at least 1", got, alice.RelayedConnections)
	}
	if got := jsonNumber(t, "alice's bytes_sent", aliceEntry["bytes_sent"]); got < int64(len(payload)) {
		t.Errorf("alice's bytes_sent = %d, want at least %d", got, len(payload))
	}

	bobEntry := users["bob"]
	if !bobListed {
		t.Fatalf("the status record does not list bob, whom the running relay should count at zero")
	}
	checkMembers(t, "bob's entry while the relay runs", bobEntry,
		"name", "state", "keys", "note", "registrations", "relayed_connections", "bytes_sent")
	for _, field := range []struct {
		name string
		want int64
	}{
		{"registrations", int64(bob.Registrations)},
		{"relayed_connections", int64(bob.RelayedConnections)},
		{"bytes_sent", bob.BytesSent},
	} {
		if got := jsonNumber(t, "bob's "+field.name, bobEntry[field.name]); got != field.want {
			t.Errorf("bob's %s = %d, want the status record's %d", field.name, got, field.want)
		}
	}

	// The document carries no relay API key and no key hash from the users file.
	usersData := string(rc.c.Node(rn.Node()).ReadFile(t, usersFile))
	hashes := regexp.MustCompile(`sha256:[0-9a-fA-F]{64}`).FindAllString(usersData, -1)
	if len(hashes) == 0 {
		t.Fatalf("the users file holds no stored hash to check:\n%s", usersData)
	}
	if strings.Contains(run.Stdout, "prk_") {
		t.Fatalf("the user list output holds a relay API key:\n%s", run.Stdout)
	}
	for _, hash := range hashes {
		if strings.Contains(run.Stdout, hash) {
			t.Fatalf("the user list output holds a stored key hash %s:\n%s", hash, run.Stdout)
		}
	}

	// The text output is unchanged: the first line names the users file and the
	// table still holds one row per user.
	text := rn.Command(t, "user", "list")
	if text.ExitCode != 0 {
		t.Fatalf("peers relay user list: exit code %d: %s%s", text.ExitCode, text.Stdout, text.Stderr)
	}
	if !strings.Contains(text.Stdout, "Relay users in the ") {
		t.Errorf("the text output lacks its first line:\n%s", text.Stdout)
	}
	if row := rowWithField(text.Stdout, "alice"); row == "" || !strings.Contains(row, "enabled") {
		t.Errorf("the text output lacks alice's row or its state:\n%s", text.Stdout)
	}
	if row := rowWithField(text.Stdout, "bob"); row == "" || !strings.Contains(row, "enabled") {
		t.Errorf("the text output lacks bob's row or its state:\n%s", text.Stdout)
	}

	// With the relay stopped the counters come from the saved usage: alice keeps
	// her bytes with no current counts, and bob, absent from the saved usage,
	// reads bytes_sent 0.
	rn.Stop(t, syscall.SIGTERM)
	stopped := rn.Command(t, "user", "list", "--json")
	if stopped.ExitCode != 0 {
		t.Fatalf("peers relay user list --json with no relay running: exit code %d: %s%s", stopped.ExitCode, stopped.Stdout, stopped.Stderr)
	}
	doc = decodeSingleJSONDocument(t, "peers relay user list --json with no relay running", stopped.Stdout)
	checkMembers(t, "the user list document with no relay running", doc, "format", "level", "users_file", "usage", "users")
	usage = jsonObject(t, "the user list document", doc, "usage")
	checkMembers(t, "the usage member with no relay running", usage, "source", "saved_at")
	if usage["source"] != "saved" {
		t.Errorf("usage.source = %v, want saved", usage["source"])
	}
	jsonTime(t, "usage.saved_at", usage["saved_at"])

	users, _ = userEntryList(t, doc)
	aliceEntry = users["alice"]
	checkMembers(t, "alice's entry with no relay running", aliceEntry,
		"name", "state", "keys", "note", "bytes_sent")
	if got := jsonNumber(t, "alice's bytes_sent", aliceEntry["bytes_sent"]); got < int64(len(payload)) {
		t.Errorf("alice's bytes_sent = %d, want at least the %d sent", got, len(payload))
	}
	bobEntry = users["bob"]
	checkMembers(t, "bob's entry with no relay running", bobEntry,
		"name", "state", "keys", "note", "bytes_sent")
	if got := jsonNumber(t, "bob's bytes_sent", bobEntry["bytes_sent"]); got != 0 {
		t.Errorf("bob's bytes_sent = %d, want 0", got)
	}
}

// TestREQRelay114_KeyListJSON checks the document of peers relay key list
// --json: the keys, their states and times, that no key or hash appears, the
// user member, the failure for an unknown user and the unchanged text output.
func TestREQRelay114_KeyListJSON(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	rn.AddUser(t, "alice")
	activeKey, activeID := rn.IssueKey(t, "alice")
	notedKey, notedID := issueKeyWithNote(t, rn, "alice", "laptop")

	revoke := rn.Command(t, "key", "revoke", activeID)
	if revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke %s: exit code %d: %s%s", activeID, revoke.ExitCode, revoke.Stdout, revoke.Stderr)
	}

	wantLevel := "user"
	if rc.paths["relay1"].Level == relay.LevelSystem {
		wantLevel = "system"
	}
	usersFile := rc.paths["relay1"].UsersFile

	run := rn.Command(t, "key", "list", "--json")
	if run.ExitCode != 0 {
		t.Fatalf("peers relay key list --json: exit code %d: %s%s", run.ExitCode, run.Stdout, run.Stderr)
	}
	doc := decodeSingleJSONDocument(t, "peers relay key list --json", run.Stdout)
	checkMembers(t, "the key list document", doc, "format", "level", "users_file", "keys")
	if got := jsonNumber(t, "format", doc["format"]); got != 1 {
		t.Errorf("format = %d, want 1", got)
	}
	if doc["level"] != wantLevel {
		t.Errorf("level = %v, want %q", doc["level"], wantLevel)
	}
	if doc["users_file"] != usersFile {
		t.Errorf("users_file = %v, want %q", doc["users_file"], usersFile)
	}

	list := jsonArray(t, "the key list document", doc, "keys")
	if len(list) != 2 {
		t.Fatalf("the document lists %d keys, want 2", len(list))
	}
	byID := make(map[string]map[string]any, len(list))
	for _, item := range list {
		entry, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("a key entry is %v, want an object", item)
		}
		id, _ := entry["id"].(string)
		byID[id] = entry
	}
	revokedEntry := byID[activeID]
	if revokedEntry == nil {
		t.Fatalf("the document lacks the revoked key %s", activeID)
	}
	checkMembers(t, "the revoked key's entry", revokedEntry,
		"id", "user", "state", "revoked_at", "note", "created_at")
	if revokedEntry["state"] != "revoked" {
		t.Errorf("the revoked key's state = %v, want revoked", revokedEntry["state"])
	}
	if revokedEntry["user"] != "alice" {
		t.Errorf("the revoked key's user = %v, want alice", revokedEntry["user"])
	}
	jsonTime(t, "the revoked key's revoked_at", revokedEntry["revoked_at"])
	jsonTime(t, "the revoked key's created_at", revokedEntry["created_at"])

	activeEntry := byID[notedID]
	if activeEntry == nil {
		t.Fatalf("the document lacks the active key %s", notedID)
	}
	checkMembers(t, "the active key's entry", activeEntry,
		"id", "user", "state", "note", "created_at")
	if activeEntry["state"] != "active" {
		t.Errorf("the active key's state = %v, want active", activeEntry["state"])
	}
	if activeEntry["user"] != "alice" {
		t.Errorf("the active key's user = %v, want alice", activeEntry["user"])
	}
	if activeEntry["note"] != "laptop" {
		t.Errorf("the active key's note = %v, want laptop", activeEntry["note"])
	}
	jsonTime(t, "the active key's created_at", activeEntry["created_at"])

	// No relay API key and no key hash appears on the stream.
	for _, key := range []string{activeKey, notedKey} {
		if strings.Contains(run.Stdout, key) || strings.Contains(run.Stderr, key) {
			t.Fatalf("the key list output holds a key value:\n%s%s", run.Stdout, run.Stderr)
		}
	}
	if strings.Contains(run.Stdout, "prk_") {
		t.Fatalf("the key list output holds a relay API key:\n%s", run.Stdout)
	}
	usersData := string(rc.c.Node(rn.Node()).ReadFile(t, usersFile))
	hashes := regexp.MustCompile(`sha256:[0-9a-fA-F]{64}`).FindAllString(usersData, -1)
	if len(hashes) == 0 {
		t.Fatalf("the users file holds no stored hash to check:\n%s", usersData)
	}
	for _, hash := range hashes {
		if strings.Contains(run.Stdout, hash) {
			t.Fatalf("the key list output holds a stored key hash %s:\n%s", hash, run.Stdout)
		}
	}

	// A user argument sets the user member.
	byUser := rn.Command(t, "key", "list", "alice", "--json")
	if byUser.ExitCode != 0 {
		t.Fatalf("peers relay key list alice --json: exit code %d: %s%s", byUser.ExitCode, byUser.Stdout, byUser.Stderr)
	}
	userDoc := decodeSingleJSONDocument(t, "peers relay key list alice --json", byUser.Stdout)
	checkMembers(t, "the key list document of one user", userDoc, "format", "level", "users_file", "user", "keys")
	if userDoc["user"] != "alice" {
		t.Errorf("user = %v, want alice", userDoc["user"])
	}
	if got := len(jsonArray(t, "the key list document of one user", userDoc, "keys")); got != 2 {
		t.Errorf("alice's document lists %d keys, want 2", got)
	}

	// An unknown user exits 1 with empty standard output and the same standard
	// error as without the flag.
	withJSON := rn.Command(t, "key", "list", "nosuchuser", "--json")
	withoutJSON := rn.Command(t, "key", "list", "nosuchuser")
	if withJSON.ExitCode != 1 || withoutJSON.ExitCode != 1 {
		t.Fatalf("an unknown user exits %d with --json and %d without, want 1 and 1: %s%s",
			withJSON.ExitCode, withoutJSON.ExitCode, withJSON.Stderr, withoutJSON.Stderr)
	}
	if withJSON.Stdout != "" {
		t.Errorf("an unknown user wrote to standard output with --json: %q", withJSON.Stdout)
	}
	if withJSON.Stderr != withoutJSON.Stderr {
		t.Errorf("the standard error differs with --json:\nwith:    %q\nwithout: %q", withJSON.Stderr, withoutJSON.Stderr)
	}

	// An argument shaped like a relay API key is refused without echoing it.
	keyShaped := rn.Command(t, "key", "list", unissuedKey, "--json")
	if keyShaped.ExitCode != 1 {
		t.Fatalf("a key-shaped argument exits %d, want 1: %s%s", keyShaped.ExitCode, keyShaped.Stdout, keyShaped.Stderr)
	}
	if !strings.Contains(keyShaped.Stderr, "a relay API key is not a user name") {
		t.Errorf("the refusal does not name the key-shaped argument: %s", keyShaped.Stderr)
	}
	if strings.Contains(keyShaped.Stdout, unissuedKey) || strings.Contains(keyShaped.Stderr, unissuedKey) {
		t.Errorf("the refusal echoes the argument:\n%s%s", keyShaped.Stdout, keyShaped.Stderr)
	}

	// The text output without --json is unchanged: the first line names the
	// users file and the table still holds both keys with their states.
	text := rn.Command(t, "key", "list")
	if text.ExitCode != 0 {
		t.Fatalf("peers relay key list: exit code %d: %s%s", text.ExitCode, text.Stdout, text.Stderr)
	}
	if !strings.Contains(text.Stdout, "Relay API keys in the ") {
		t.Errorf("the text output lacks its first line:\n%s", text.Stdout)
	}
	if row := rowWithField(text.Stdout, activeID); !strings.Contains(row, "revoked ") {
		t.Errorf("the text output lacks the revoked key %s with its state:\n%s", activeID, text.Stdout)
	}
	if row := rowWithField(text.Stdout, notedID); !strings.Contains(row, "active") || !strings.Contains(row, "laptop") {
		t.Errorf("the text output lacks the active key %s with its note:\n%s", notedID, text.Stdout)
	}
}
