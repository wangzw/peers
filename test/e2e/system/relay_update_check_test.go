//go:build e2e

package e2e

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQUpdate012_RelayLearnsNewRelease checks that the relay's status record
// learns the newer release within the scaled check interval.
func TestREQUpdate012_RelayLearnsNewRelease(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	r := relayStatusStartRelayAt(t, updateStagedOldBinary(), relayUpdateEnv(fake, "3600"),
		"update:\n  check_interval: 1h\n")

	// The first check and the 1h interval are both divided by 3600, so the
	// first result is well inside ten seconds.
	harness.Eventually(t, 10*time.Second, "the relay to learn the newer release", func() (bool, string) {
		status, err := relay.ReadStatus(r.paths.StatusFile)
		if err != nil {
			return false, err.Error()
		}
		return status.AvailableVersion == updateNewVersion, "available version is " + status.AvailableVersion
	})
	if fake.Requests() == 0 {
		t.Errorf("the fake API received no request from the relay")
	}
}

// TestREQUpdate033_CheckOffSendsNothing checks that turning the relay's check
// off in its configuration file and restarting it stops every request.
func TestREQUpdate033_CheckOffSendsNothing(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	r := relayStatusStartRelayAt(t, updateStagedOldBinary(), relayUpdateEnv(fake, "3600"),
		"update:\n  check_interval: 1h\n")
	harness.Eventually(t, 10*time.Second, "the relay's first check", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})

	r.stop()
	data, err := os.ReadFile(r.paths.ConfigFile)
	if err != nil {
		t.Fatalf("reading %s: %v", r.paths.ConfigFile, err)
	}
	relayStatusWrite(t, "peer", r.paths.ConfigFile, []byte(harness.ConfigYAML(string(data), "update:\n  check: false\n")), 0o600)
	restartedAt := time.Now()
	r.start()
	relayUpdateWaitStatusRecord(t, r.paths.StatusFile, restartedAt)

	fake.ResetRequests()
	harness.Consistently(t, 4*time.Second, "no check request while the check is off", func() (bool, string) {
		n := fake.Requests()
		return n == 0, fmt.Sprintf("the fake API received %d requests", n)
	})
}

// TestREQUpdate034_IntervalChange checks that consecutive check requests are
// spaced by the configured interval and by the shorter one after a restart.
func TestREQUpdate034_IntervalChange(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain)
		return
	}
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	r := relayStatusStartRelayAt(t, updateStagedOldBinary(), relayUpdateEnv(fake, "1800"),
		"update:\n  check_interval: 2h\n")

	// 2h / 1800 = 4s between checks.
	relayUpdateCheckSpacings(t, "the 2h interval", relayUpdateRequestTimes(t, fake, 10*time.Second), 4*time.Second)

	r.stop()
	data, err := os.ReadFile(r.paths.ConfigFile)
	if err != nil {
		t.Fatalf("reading %s: %v", r.paths.ConfigFile, err)
	}
	relayStatusWrite(t, "peer", r.paths.ConfigFile, []byte(harness.ConfigYAML(string(data), "update:\n  check_interval: 1h\n")), 0o600)
	restartedAt := time.Now()
	r.start()
	relayUpdateWaitStatusRecord(t, r.paths.StatusFile, restartedAt)
	fake.ResetRequests()

	// 1h / 1800 = 2s between checks.
	relayUpdateCheckSpacings(t, "the 1h interval", relayUpdateRequestTimes(t, fake, 7*time.Second), 2*time.Second)
}

// TestREQUpdate032_FailedCheckKeepsRelaying checks that a failing version check
// does not affect registration at the relay or a relayed link.
func TestREQUpdate032_FailedCheckKeepsRelaying(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	fake.SetFailure(true)
	r := relayStatusStartRelayAt(t, updateStagedOldBinary(), relayUpdateEnv(fake, "3600"),
		"update:\n  check_interval: 1h\n")
	harness.Eventually(t, 10*time.Second, "at least one failed check request", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})

	secondKey := relayStatusIssueKey(t, "alice")
	relayStatusWaitAdopted(t, r.paths.StatusFile, 1, 2)
	for _, broker := range []struct{ account, key string }{
		{"peer", r.key},
		{"other", secondKey},
	} {
		config := fmt.Sprintf(`broker:
  listen: ""
relays:
  home:
    address: %q
    api_key: %q
    fingerprint: %q
    register: true
update:
  check: false
`, r.addr, broker.key, r.fingerprint)
		writeAccountFile(t, broker.account, "/home/"+broker.account+"/.peers/config.yaml", config)
	}
	syscontainer.StartUserBroker(t, "peer")
	syscontainer.StartUserBroker(t, "other")

	peerSess := syscontainer.NewSession(t, "peer", "upd032peer")
	otherSess := syscontainer.NewSession(t, "other", "upd032other")
	relayStatusWaitRelayStates(t, peerSess, map[string]string{"home": "registered"})
	relayStatusWaitRelayStates(t, otherSess, map[string]string{"home": "registered"})
	e2eSysWaitRegistered(t, peerSess)
	e2eSysWaitRegistered(t, otherSess)

	pairing, isError := peerSess.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key: %s", pairing)
	}
	var pair mcpserver.CreatePairingKeyOut
	if err := json.Unmarshal([]byte(pairing), &pair); err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayStatusAddressIn(t, pair.Addresses, r.addr)
	if text, isError := otherSess.Call(t, "connect_broker", map[string]any{"address": address, "key": pair.Key}); isError {
		t.Fatalf("connect_broker through the relay: %s", text)
	}
	relayStatusWaitPeer(t, otherSess)

	e2eSysWaitRegistered(t, peerSess)
	e2eSysWaitRegistered(t, otherSess)
	const topic = "e2e/update-check-failure-relay"
	e2eSysJoinTopic(t, peerSess, topic)
	e2eSysJoinTopic(t, otherSess, topic)
	peerSelf := e2eSysSelfAddress(t, peerSess)
	otherSelf := e2eSysSelfAddress(t, otherSess)
	e2eSysWaitVisible(t, peerSess, topic, otherSelf)
	e2eSysWaitVisible(t, otherSess, topic, peerSelf)

	if text, isError := peerSess.Call(t, "send_message", map[string]any{"to": otherSelf, "message": "still-relaying"}); isError {
		t.Fatalf("send_message after a failed check reported an error: %s", text)
	}
	if frame, ok := otherSess.Fake.WaitFrame(harness.EventTimeout); !ok {
		t.Fatalf("the message did not reach the other agent within %s", harness.EventTimeout)
	} else if !strings.Contains(frame.Content, "still-relaying") {
		t.Fatalf("the other agent received %q, want the message sent after the failed check", frame.Content)
	}
}

// relayUpdateEnv returns the relay's environment for the fake release server and
// the divisor that shortens its waits.
func relayUpdateEnv(fake *harness.FakeGitHub, divisor string) []string {
	return []string{
		"PEERS_TEST_UPDATE_API=" + fake.URL(),
		"PEERS_TEST_RELAY_UPDATE_DIVISOR=" + divisor,
	}
}

// relayUpdateWaitStatusRecord waits until the restarted relay wrote its own
// status record: one whose started_at is later than the restart, not a record
// the killed process left behind.
func relayUpdateWaitStatusRecord(t *testing.T, statusFile string, since time.Time) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the restarted relay's status record", func() (bool, string) {
		status, err := relay.ReadStatus(statusFile)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return false, "no status record yet"
			}
			return false, err.Error()
		}
		if !status.StartedAt.After(since) {
			return false, fmt.Sprintf("the record started at %s, before the restart at %s", status.StartedAt, since)
		}
		return true, ""
	})
}

// relayUpdateRequestTimes samples the fake server's request count and returns
// the time it rose, one entry per request.
func relayUpdateRequestTimes(t *testing.T, fake *harness.FakeGitHub, window time.Duration) []time.Time {
	t.Helper()
	last := fake.Requests()
	var times []time.Time
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		n := fake.Requests()
		for i := last; i < n; i++ {
			times = append(times, time.Now())
		}
		last = n
		time.Sleep(20 * time.Millisecond)
	}
	return times
}

// relayUpdateCheckSpacings checks that consecutive request times are spaced by
// at least 0.8 and at most 1.5 times the scaled interval plus one second.
func relayUpdateCheckSpacings(t *testing.T, what string, times []time.Time, interval time.Duration) {
	t.Helper()
	if len(times) < 2 {
		t.Fatalf("%s: the fake API received %d requests, want at least 2", what, len(times))
	}
	low := interval * 8 / 10
	high := interval*3/2 + time.Second
	for i := 1; i < len(times); i++ {
		if gap := times[i].Sub(times[i-1]); gap < low || gap > high {
			t.Errorf("%s: request %d came after %s, want within [%s, %s]", what, i, gap, low, high)
		}
	}
}
