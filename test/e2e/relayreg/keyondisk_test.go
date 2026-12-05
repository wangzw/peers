//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay023_KeyIsNotStoredOnDisk checks that a relay stores only a hash of
// an issued key: the value occurs in none of the relay's files nor in its run
// log, and a Broker configured with it registers.
func TestREQRelay023_KeyIsNotStoredOnDisk(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")

	paths := rc.paths["relay1"]
	search := []string{paths.ConfigFile, paths.UsersFile, paths.DataDir, paths.LockFile, paths.StatusFile}
	// The files that must hold data have to exist, or the search would pass
	// without reading them.
	for _, path := range []string{paths.UsersFile, paths.ConfigFile} {
		if res := rc.c.Node("relay1").Exec(t, []string{"test", "-e", path}, nil); res.ExitCode != 0 {
			t.Fatalf("the relay file %s does not exist", path)
		}
	}
	res := rc.c.Node("relay1").Exec(t, append([]string{"sh", "-c",
		`key=$1; shift; for p in "$@"; do [ -e "$p" ] || continue; grep -rqF -- "$key" "$p" 2>/dev/null; rc=$?; case $rc in 0) echo "$p"; exit 0;; 1) ;; *) echo "grep on $p exited $rc" >&2; exit 2;; esac; done; exit 1`,
		"sh", key}, search...), nil)
	switch res.ExitCode {
	case 0:
		t.Fatalf("the relay key occurs in %s", strings.TrimSpace(res.Stdout))
	case 1:
	default:
		t.Fatalf("searching the relay files failed with exit %d: %s", res.ExitCode, res.Stderr)
	}
	if strings.Contains(string(rn.Log(t)), key) {
		t.Fatalf("the relay run log holds the key value")
	}

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
}

// TestREQRelay044_KeyNeverListed checks that an issued key appears in no listing
// output after the Broker registers and relays a link with it, and nowhere in
// the relay log, and that revoking it prints no key value.
func TestREQRelay044_KeyNeverListed(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	for _, args := range [][]string{
		{"user", "list"},
		{"key", "list"},
		{"key", "list", "alice"},
	} {
		res := rn.Command(t, args...)
		if res.ExitCode != 0 {
			t.Fatalf("peers relay %v: exit code %d: %s%s", args, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, key) || strings.Contains(res.Stderr, key) {
			t.Fatalf("the output of peers relay %v holds the key value:\n%s", args, res.Stdout)
		}
	}

	dialer := rc.peer(t, "hostA", "relay44dialer")
	target := rc.peer(t, "hostB", "relay44target")
	pairThroughRelay(t, rc.c, dialer, target, rn)

	revoke := rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))
	if revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke: exit code %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
	}
	if strings.Contains(revoke.Stdout, key) || strings.Contains(revoke.Stderr, key) {
		t.Fatalf("the revoke output holds the key value:\n%s", revoke.Stdout)
	}
	for _, args := range [][]string{
		{"key", "list"},
		{"key", "list", "alice"},
	} {
		res := rn.Command(t, args...)
		if res.ExitCode != 0 {
			t.Fatalf("peers relay %v: exit code %d: %s%s", args, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, key) {
			t.Fatalf("the listing of a revoked key holds the key value:\n%s", res.Stdout)
		}
	}

	rn.AddUser(t, "bob")
	keyFile := rc.c.Node(rn.Node()).AccountHome() + "/neverlisted.key"
	fileRes := rn.Command(t, "key", "issue", "bob", "--key-file", keyFile)
	if fileRes.ExitCode != 0 {
		t.Fatalf("peers relay key issue --key-file: exit code %d: %s%s", fileRes.ExitCode, fileRes.Stdout, fileRes.Stderr)
	}
	fileKey := strings.TrimSpace(string(rc.c.Node(rn.Node()).ReadFile(t, keyFile)))
	if fileKey == "" {
		t.Fatalf("the key file is empty")
	}
	if strings.Contains(fileRes.Stdout, fileKey) || strings.Contains(fileRes.Stderr, fileKey) {
		t.Fatalf("the key-file output holds the key value:\n%s%s", fileRes.Stdout, fileRes.Stderr)
	}

	harness.Eventually(t, harness.EventTimeout, "the relay to log the revoked leg", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.CloseReason == "key_invalid" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d connection records", len(records))
	})
	// A later attempt with the revoked key is refused, and any relay that logged
	// the received key would write it now; the log is checked only after the
	// revocation took effect and after that attempt.
	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: "relay44revoked", Timeout: harness.EventTimeout,
	})
	if probe.Answer != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String() {
		t.Errorf("a dial with the revoked key answered %q, want %q", probe.Answer, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
	}
	harness.Consistently(t, time.Second, "the relay log to hold no key value", func() (bool, string) {
		if strings.Contains(string(rn.Log(t)), key) {
			return false, "the relay log holds the key value"
		}
		return true, ""
	})
}
