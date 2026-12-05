//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// relayStatusRewriteBound is how long a test waits for the relay's status
// record to show a users-file change. design-relay "Status Record File" says
// the relay rewrites a changed record at most once a second and at least every
// 10 seconds, so the removed user and key are counted within 10 seconds;
// EventTimeout is margin.
const relayStatusRewriteBound = 10*time.Second + harness.EventTimeout

// TestREQRelay038_AdministeringRunningRelay checks each peers relay command
// against a running relay: listing, disabling, enabling, revoking and removing,
// with the effect each has on authentication and registration.
func TestREQRelay038_AdministeringRunningRelay(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")

	rn.AddUser(t, "alice")
	key, id := rn.IssueKey(t, "alice")
	setRelayEntry(t, hostA, rn.Entry("home", key, true, false))
	waitRelayState(t, hostA, "home", "registered", "")

	users := rn.Command(t, "user", "list")
	if users.ExitCode != 0 {
		t.Fatalf("peers relay user list: exit code %d: %s%s", users.ExitCode, users.Stdout, users.Stderr)
	}
	if !strings.Contains(users.Stdout, "alice") || !strings.Contains(users.Stdout, "enabled") {
		t.Errorf("the user listing does not show alice enabled:\n%s", users.Stdout)
	}
	keys := rn.Command(t, "key", "list", "alice")
	if !strings.Contains(keys.Stdout, id) {
		t.Errorf("the key listing does not show %s:\n%s", id, keys.Stdout)
	}

	mustCommand(t, rn.Command(t, "user", "disable", "alice"), "user disable alice")
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	if out := rn.Command(t, "user", "list").Stdout; !strings.Contains(rowWithField(out, "alice"), "disabled") {
		t.Errorf("the user listing does not show alice disabled:\n%s", out)
	}
	probeRefused(t, rc, rn, key)

	mustCommand(t, rn.Command(t, "user", "enable", "alice"), "user enable alice")
	if out := rn.Command(t, "user", "list").Stdout; !strings.Contains(rowWithField(out, "alice"), "enabled") {
		t.Errorf("the user listing does not show alice enabled again:\n%s", out)
	}
	probeAuthenticatesAtOnce(t, rc, rn, key)

	mustCommand(t, rn.Command(t, "key", "revoke", id), "key revoke")
	if line := rowWithField(rn.Command(t, "key", "list", "alice").Stdout, id); !strings.Contains(line, "revoked ") {
		t.Errorf("the key listing does not show the revoked key %s with its state:\n%s", id, line)
	}
	probeRefused(t, rc, rn, key)

	newKey, _ := rn.IssueKey(t, "alice")
	setRelayEntry(t, hostA, rn.Entry("home", newKey, true, false))
	waitRelayState(t, hostA, "home", "registered", "")

	mustCommand(t, rn.Command(t, "user", "remove", "alice"), "user remove alice")
	waitRelayState(t, hostA, "home", "registration failed", "relay rejected the API key")
	if out := rn.Command(t, "user", "list").Stdout; strings.Contains(out, "alice") {
		t.Errorf("the user listing still shows the removed user:\n%s", out)
	}
	probeRefused(t, rc, rn, newKey)
	harness.Eventually(t, relayStatusRewriteBound, "the status record to count no users or keys", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Users == 0 && status.Keys == 0, fmt.Sprintf("users = %d, keys = %d", status.Users, status.Keys)
	})
}

// TestREQRelay039_UsersFileEditDisablesWithoutRestart checks that disabling a
// user by editing the users and keys file closes its registrations and relayed
// connections, that a key issued through peers relay registers a Broker, and
// that the relay's pid does not change.
func TestREQRelay039_UsersFileEditDisablesWithoutRestart(t *testing.T) {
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

	dialer := rc.peer(t, "hostA", "admin39dialer")
	target := rc.peer(t, "hostB", "admin39target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	peerAlias := relayedPeerAlias(t, dialer.node)

	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	editUsersFile(t, rc, "relay1", func(data []byte) []byte {
		return setUserDisabled(t, data, "alice", true)
	})

	for _, node := range []string{"hostA", "hostB"} {
		waitRelayState(t, rc.broker(t, node), "home", "registration failed", "relay rejected the API key")
	}
	waitLinkNotConnected(t, dialer.node, peerAlias)
	waitCloseReason(t, rn, "registration", "key_invalid")
	waitCloseReason(t, rn, "relayed", "key_invalid")
	probeRefused(t, rc, rn, key)

	after, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the edit")
	}
	if after.PID != before.PID {
		t.Errorf("the relay pid changed from %d to %d", before.PID, after.PID)
	}

	rn.AddUser(t, "bob")
	bobKey, _, issueOut := issueKeyNoWait(t, rn, "bob")
	if !strings.Contains(issueOut, "has adopted the key; it is in effect now.") {
		t.Errorf("peers relay key issue did not report the adoption:\n%s", issueOut)
	}
	probeKeyAcceptedAtOnce(t, rc, rn, bobKey)
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", bobKey, true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

	final, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after issuing the key")
	}
	if final.PID != before.PID {
		t.Errorf("the relay pid changed from %d to %d after issuing a key", before.PID, final.PID)
	}
}

// TestREQRelay039_ChangesWaitForAdoption checks that each changing command
// returns only once its effect holds at the running relay and the pid is
// unchanged.
func TestREQRelay039_ChangesWaitForAdoption(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{Brokers: 2, Relays: 1})
	rn := rc.relay(t, "relay1")
	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}

	rn.AddUser(t, "bob")
	bobKey, bobID, _ := issueKeyNoWait(t, rn, "bob")
	probeKeyAcceptedAtOnce(t, rc, rn, bobKey)

	mustCommand(t, rn.Command(t, "key", "revoke", bobID), "key revoke")
	probeRefusedAtOnce(t, rc, rn, bobKey)

	res := rn.Command(t, "user", "add", "carol", "--issue-key", "--key-note", "laptop")
	if res.ExitCode != 0 {
		t.Fatalf("peers relay user add --issue-key: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	carolKey, carolID := parseIssueKeyOutput(t, rn.Node(), "carol", res.Stdout)
	probeKeyAcceptedAtOnce(t, rc, rn, carolKey)
	if line := rowWithField(rn.Command(t, "key", "list", "carol").Stdout, carolID); !strings.Contains(line, "laptop") {
		t.Errorf("the issued key's row does not show its note: %q", line)
	}

	mustCommand(t, rn.Command(t, "user", "disable", "carol"), "user disable carol")
	probeRefusedAtOnce(t, rc, rn, carolKey)
	mustCommand(t, rn.Command(t, "user", "enable", "carol"), "user enable carol")
	probeAuthenticatesAtOnce(t, rc, rn, carolKey)
	mustCommand(t, rn.Command(t, "user", "remove", "carol"), "user remove carol")
	probeRefusedAtOnce(t, rc, rn, carolKey)

	after, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the changes")
	}
	if after.PID != before.PID {
		t.Errorf("the relay pid changed from %d to %d", before.PID, after.PID)
	}

	// With no relay running, each changing command succeeds and states that no
	// relay is running.
	rn.Stop(t, syscall.SIGTERM)
	noKeyRelay := "No user-level relay is running; the key takes effect when the relay starts."
	noChangeRelay := "No user-level relay is running; the change takes effect when the relay starts."
	issueRes := rn.Command(t, "key", "issue", "bob")
	if issueRes.ExitCode != 0 {
		t.Fatalf("peers relay key issue bob with no relay running: exit code %d: %s%s", issueRes.ExitCode, issueRes.Stdout, issueRes.Stderr)
	}
	if !strings.Contains(issueRes.Stdout, noKeyRelay) {
		t.Errorf("peers relay key issue with no relay running printed %q, want %q", issueRes.Stdout, noKeyRelay)
	}
	_, freshID := parseIssueKeyOutput(t, rn.Node(), "bob", issueRes.Stdout)
	for _, step := range []struct {
		args []string
		line string
	}{
		{[]string{"key", "revoke", freshID}, noChangeRelay},
		{[]string{"user", "disable", "bob"}, noChangeRelay},
		{[]string{"user", "enable", "bob"}, noChangeRelay},
		{[]string{"user", "remove", "bob"}, noChangeRelay},
		{[]string{"user", "add", "dave", "--issue-key"}, noKeyRelay},
	} {
		res := rn.Command(t, step.args...)
		if res.ExitCode != 0 {
			t.Fatalf("peers relay %v with no relay running: exit code %d: %s%s", step.args, res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, step.line) {
			t.Errorf("peers relay %v with no relay running printed %q, want %q", step.args, res.Stdout, step.line)
		}
	}
}

// TestREQRelay039_AdoptionNotConfirmed checks that a stopped relay makes a
// changing command exit 1 within 15 seconds while the file holds the change.
func TestREQRelay039_AdoptionNotConfirmed(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	id := rc.keyID(t, "relay1", "alice")

	rc.c.SignalRelayProc(t, rn.Node(), syscall.SIGSTOP)
	res := rc.c.Node(rn.Node()).ExecTimeout(t,
		[]string{"peers", "relay", "key", "revoke", id}, nil, 15*time.Second)
	rc.c.SignalRelayProc(t, rn.Node(), syscall.SIGCONT)
	if res.ExitCode != 1 {
		t.Fatalf("peers relay key revoke at a stopped relay: exit code %d, want 1: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stderr, "cannot confirm") {
		t.Errorf("the failure does not state that the adoption was not confirmed: %s", res.Stderr)
	}
	data := rc.c.Node(rn.Node()).ReadFile(t, rc.paths["relay1"].UsersFile)
	if !strings.Contains(string(data), "revoked:") {
		t.Errorf("the users file does not hold the revocation:\n%s", data)
	}
	probeRefused(t, rc, rn, key)
}

// TestREQRelay101_DigestCheckFindsSilentChange checks that a change the watch
// does not report is adopted at the next digest comparison within 70 seconds.
func TestREQRelay101_DigestCheckFindsSilentChange(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: map[string]string{"PEERS_TEST_RELAY_USERS_WATCH": "silent"}},
		},
	})
	rn := rc.relay(t, "relay1")
	// With no relay running the issuing command does not wait, so the user and
	// its key are in the file when the silent relay starts and loads it.
	rn.Stop(t, syscall.SIGTERM)
	rn.AddUser(t, "alice")
	key, _, _ := issueKeyNoWait(t, rn, "alice")
	if start := rn.Start(t); !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true, false))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

	editUsersFile(t, rc, "relay1", func(data []byte) []byte {
		return setUserDisabled(t, data, "alice", true)
	})
	harness.Eventually(t, 70*time.Second, "the digest check to adopt the silent change", func() (bool, string) {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: key, DialID: "digest101", Timeout: harness.EventTimeout,
		})
		return res.Answer == relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String(), res.Answer
	})
	// The silent injection reports a working watch that delivers no event, so a
	// refusal can only follow the digest comparison; its Warn line proves that
	// comparison ran rather than a watch event.
	if log := string(rn.Log(t)); !strings.Contains(log, "relay: users file change found by the digest check") {
		t.Errorf("the change was adopted without the digest check's log line:\n%s", log)
	}
}

// TestREQRelay101_WatchFailureFallsBack checks that a failed watch shows in the
// status record and that a change is adopted within 10 seconds.
func TestREQRelay101_WatchFailureFallsBack(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: map[string]string{"PEERS_TEST_RELAY_USERS_WATCH": "fail"}},
		},
		Users: map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	id := rc.keyID(t, "relay1", "alice")

	harness.Eventually(t, harness.EventTimeout, "the failed watch to appear in the status record", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return strings.HasPrefix(status.UsersWatch, "failed: ") && !status.UsersWatchFailedSince.IsZero(),
			status.UsersWatch
	})
	started := time.Now()
	res := rc.c.Node(rn.Node()).ExecTimeout(t, []string{"peers", "relay", "key", "revoke", id}, nil, 10*time.Second)
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Errorf("peers relay key revoke while the watch fails took %s, want within 10 seconds", elapsed)
	}
	if res.ExitCode != 0 {
		t.Fatalf("peers relay key revoke while the watch fails: exit code %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	probeRefusedAtOnce(t, rc, rn, key)
	status, ok := rn.Status(t)
	if !ok {
		t.Fatal("the relay has no status record")
	}
	if !strings.HasPrefix(status.UsersWatch, "failed: ") {
		t.Errorf("users_watch = %q, want it to report the failure", status.UsersWatch)
	}

	// The acceptance also disables a user by editing the file while the watch
	// fails: the 2-second reading refuses its keys within 10 seconds.
	rn.AddUser(t, "bob")
	bobKey, _, _ := issueKeyNoWait(t, rn, "bob")
	editUsersFile(t, rc, "relay1", func(data []byte) []byte {
		return setUserDisabled(t, data, "bob", true)
	})
	harness.Eventually(t, 10*time.Second, "the edited user's key to be refused while the watch fails", func() (bool, string) {
		probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: bobKey, DialID: "failedwatch101", Timeout: harness.EventTimeout,
		})
		return probe.Answer == relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String(), probe.Answer
	})
}

// TestREQRelay102_ReplacementUnderLoad executes the user-level acceptance of
// REQ-relay-102: 200 peers relay changes in a loop while a Broker registers
// again and again with a key present throughout, and the file keeps its owner,
// group and mode.
func TestREQRelay102_ReplacementUnderLoad(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		// The loop makes 200 registration attempts within a minute; the default
		// attempts_per_minute would refuse some of them.
		RelayConfig: map[string]string{"relay1": "user_limits:\n  alice:\n    attempts_per_minute: 1000\n"},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	path := rc.paths["relay1"].UsersFile
	beforeMode, beforeUID, beforeGID := fileModeOwnerGroup(t, rc.c.Node(rn.Node()), path)
	rc.c.RelayClientIdentity(t, "hostA", "load102")

	for i := 0; i < 200; i++ {
		rn.AddUser(t, fmt.Sprintf("load%03d", i))
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Identity: "load102", Addr: rn.Address(), Fingerprint: rn.Fingerprint(), Kind: "register", APIKey: key,
		})
		if leg.Answer.Kind != "registered" {
			t.Fatalf("registration after change %d answered %q %q, want registered", i, leg.Answer.Kind, leg.Answer.Reason)
		}
		rc.c.RelayClientClose(t, "hostA", leg.Leg)
	}
	if log := string(rn.Log(t)); strings.Contains(log, "users and keys reload failed") {
		t.Errorf("the relay log holds a users file read failure:\n%s", log)
	}
	afterMode, afterUID, afterGID := fileModeOwnerGroup(t, rc.c.Node(rn.Node()), path)
	if afterMode != beforeMode || afterUID != beforeUID || afterGID != beforeGID {
		t.Errorf("the users file's mode, owner and group changed from %s %s:%s to %s %s:%s",
			beforeMode, beforeUID, beforeGID, afterMode, afterUID, afterGID)
	}
}

// probeRefusedAtOnce checks that a dial with key is refused as a rejected key
// at the first probe, without retrying.
func probeRefusedAtOnce(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	want := relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()
	res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: "adminprobe", Timeout: harness.EventTimeout,
	})
	if res.Answer != want {
		t.Fatalf("a dial with key after the command returned answered %q, want %q", res.Answer, want)
	}
}

// probeKeyAcceptedAtOnce checks that a key-only probe is accepted as soon as
// peers relay key issue has returned, retrying only answers that prove neither
// acceptance nor rejection.
func probeKeyAcceptedAtOnce(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	accepted := relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST.String()
	rejected := relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()
	harness.Eventually(t, harness.EventTimeout, "the key the command reported in effect to be accepted", func() (bool, string) {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr:        rn.Address(),
			Fingerprint: rn.Fingerprint(),
			KeyOnly:     true,
			APIKey:      key,
			Timeout:     harness.EventTimeout,
		})
		if res.HandshakeErr != "" {
			return false, res.HandshakeErr
		}
		switch res.Answer {
		case accepted:
			return true, ""
		case rejected:
			t.Fatalf("the relay rejected a key the command reported in effect: %s", res.Answer)
			return false, res.Answer
		default:
			return false, "the relay did not authenticate or reject the key: " + res.Answer
		}
	})
}

// probeRefused checks that a dial with key is refused as a rejected key.
func probeRefused(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	want := relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED.String()
	harness.Eventually(t, harness.EventTimeout, "a dial with the rejected key to be refused", func() (bool, string) {
		res := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: key, DialID: "adminprobe", Timeout: harness.EventTimeout,
		})
		return res.Answer == want, res.Answer
	})
}

// probeAuthenticates checks that a registration with key is accepted: the relay
// answers registered.
func probeAuthenticates(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	rc.c.RelayClientIdentity(t, "hostA", "adminenabled")
	harness.Eventually(t, harness.EventTimeout, "the enabled key to authenticate", func() (bool, string) {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Identity: "adminenabled", Addr: rn.Address(), Fingerprint: rn.Fingerprint(), Kind: "register", APIKey: key,
		})
		if leg.Answer.Kind == "registered" {
			rc.c.RelayClientClose(t, "hostA", leg.Leg)
			return true, ""
		}
		return false, leg.Answer.Kind + " " + leg.Answer.Reason
	})
}

// probeAuthenticatesAtOnce checks that a key is accepted at the first
// registration after the enabling command returned: a refusal fails at once,
// and only an answer that proves neither acceptance nor refusal is retried.
func probeAuthenticatesAtOnce(t *testing.T, rc *relayCluster, rn *harness.RelayNode, key string) {
	t.Helper()
	rc.c.RelayClientIdentity(t, "hostA", "adminenabled")
	harness.Eventually(t, harness.EventTimeout, "the enabled key to authenticate at once", func() (bool, string) {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Identity: "adminenabled", Addr: rn.Address(), Fingerprint: rn.Fingerprint(), Kind: "register", APIKey: key,
		})
		switch leg.Answer.Kind {
		case "registered":
			rc.c.RelayClientClose(t, "hostA", leg.Leg)
			return true, ""
		case "refused":
			t.Fatalf("the relay refused a key the enabling command reported accepted: %s", leg.Answer.Reason)
			return false, leg.Answer.Reason
		default:
			return false, leg.Answer.Kind + " " + leg.Answer.Reason
		}
	})
}

// mustCommand fails the test when res is nonzero.
func mustCommand(t testing.TB, res harness.ExecResult, what string) {
	t.Helper()
	if res.ExitCode != 0 {
		t.Fatalf("peers relay %s: exit code %d: %s%s", what, res.ExitCode, res.Stdout, res.Stderr)
	}
}
