//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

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

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true))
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
		// The log records more at debug level, so a secret that only a verbose
		// path writes still fails the check below.
		RelayConfig: map[string]string{"relay1": "log:\n  level: debug\n"},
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
			t.Fatalf("peers-relay %v: exit code %d: %s%s", args, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, key) || strings.Contains(res.Stderr, key) {
			t.Fatalf("the output of peers-relay %v holds the key value:\n%s", args, res.Stdout)
		}
	}

	dialer := rc.peer(t, "hostA", "relay44dialer")
	target := rc.peer(t, "hostB", "relay44target")
	pairThroughRelay(t, rc.c, dialer, target, rn)

	// A scripted registration and dial under the key obtain a nonce and a relay
	// token. At debug level the run log must hold neither.
	scriptedTarget := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "relay44scripted", Addr: rn.Address(), Kind: "register", APIKey: key,
		AutoAccept: true, Bound: harness.EventTimeout,
	})
	if scriptedTarget.Answer.Kind != "registered" {
		t.Fatalf("the scripted registration answered %q (%s), want registered", scriptedTarget.Answer.Kind, scriptedTarget.Answer.Reason)
	}
	scriptedID := rcRendezvousID(t, rc.c, "hostA", "relay44scripted", rn.Address())
	scriptedDial := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: scriptedID, NoData: true, Bound: harness.EventTimeout,
	})
	if scriptedDial.Answer.Kind != "dialed" || scriptedDial.Answer.Token == "" {
		t.Fatalf("the scripted dial answered %q (%s) with token %q, want dialed with a token",
			scriptedDial.Answer.Kind, scriptedDial.Answer.Reason, scriptedDial.Answer.Token)
	}
	nonces := rc.c.RelayClientSecrets(t, "hostA", scriptedTarget.Leg).Nonces
	tokens := rc.c.RelayClientSecrets(t, "hostA", scriptedDial.Leg).Tokens
	if len(nonces) == 0 {
		t.Fatalf("the scripted registration obtained no nonce to check")
	}
	if len(tokens) == 0 {
		t.Fatalf("the scripted dial obtained no token to check")
	}
	// The target's AutoAccept opens an accept leg once the relay notifies it of
	// the dial; that leg presents the target-side token to /v2/connect, which
	// must stay out of the log too. The accept waits for the dialer's data
	// connection, which this NoData dial never opens, so it need not join.
	var acceptLeg string
	harness.Eventually(t, harness.EventTimeout, "the scripted target to open an accept leg", func() (bool, string) {
		for _, event := range rc.c.RelayClientEvents(t, "hostA", scriptedTarget.Leg).Events {
			if event.Kind == "dial" && event.AcceptLeg != "" {
				acceptLeg = event.AcceptLeg
				return true, ""
			}
		}
		return false, "no accept leg"
	})
	acceptTokens := rc.c.RelayClientSecrets(t, "hostA", acceptLeg).Tokens
	if len(acceptTokens) == 0 {
		t.Fatalf("the accept leg obtained no token to check")
	}
	secrets := append(append(append([]string(nil), nonces...), tokens...), acceptTokens...)

	revoke := rn.Command(t, "key", "revoke", rc.keyID(t, "relay1", "alice"))
	if revoke.ExitCode != 0 {
		t.Fatalf("peers-relay key revoke: exit code %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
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
			t.Fatalf("peers-relay %v: exit code %d: %s%s", args, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, key) {
			t.Fatalf("the listing of a revoked key holds the key value:\n%s", res.Stdout)
		}
	}

	rn.AddUser(t, "bob")
	keyFile := rc.c.Node(rn.Node()).AccountHome() + "/neverlisted.key"
	fileRes := rn.Command(t, "key", "issue", "bob", "--key-file", keyFile)
	if fileRes.ExitCode != 0 {
		t.Fatalf("peers-relay key issue --key-file: exit code %d: %s%s", fileRes.ExitCode, fileRes.Stdout, fileRes.Stderr)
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
	if probe.Answer != "key_revoked" {
		t.Errorf("a dial with the revoked key answered %q, want key_revoked", probe.Answer)
	}
	// The scripted legs have ended, so every log record the relay writes for them
	// exists; none may carry a nonce or a token the test client saw, nor the key.
	for _, leg := range []string{scriptedTarget.Leg, acceptLeg, scriptedDial.Leg} {
		harness.Eventually(t, harness.EventTimeout, "the scripted leg to end", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", leg).Closed, "the leg is open"
		})
	}
	harness.Consistently(t, time.Second, "the debug-level relay log to hold no nonce or token after the legs ended", func() (bool, string) {
		log := string(rn.Log(t))
		for _, secret := range secrets {
			if strings.Contains(log, secret) {
				return false, "the run log holds a relay secret " + secret
			}
		}
		if strings.Contains(log, key) {
			return false, "the relay log holds the key value"
		}
		return true, ""
	})
}
