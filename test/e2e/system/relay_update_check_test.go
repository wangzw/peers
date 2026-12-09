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

// relay032InfoFile carries the relay address and other's key; relay032PairFile
// carries the pairing address and key; relay032PeerSelfFile and
// relay032OtherSelfFile carry each role's agent address.
const (
	relay032InfoFile      = "relay-032-info"
	relay032PairFile      = "relay-032-pair"
	relay032PeerSelfFile  = "relay-032-peer-self"
	relay032OtherSelfFile = "relay-032-other-self"
	relay032BReadyFile    = "relay-032-b-ready"
	relay032ASentFile     = "relay-032-a-sent"
	relay032BDoneFile     = "relay-032-b-done"
)

const (
	// relay032InfoBound bounds host B's wait for host A's relay info. Before host
	// A writes it, the relay start waits at EventTimeout for its status record,
	// then again at EventTimeout for the users file to be adopted, host A waits
	// ten seconds for the failed check request, and the second key's adoption
	// waits at EventTimeout; one EventTimeout is margin.
	relay032InfoBound = 3*harness.EventTimeout + 10*time.Second + harness.EventTimeout
	// relay032OtherSelfBound bounds host A's wait for host B's agent address.
	// Host A writes the relay info and the pairing file before it waits, so host
	// B reads both at once; before it writes its address it starts its Broker at
	// EventTimeout, opens its session at EventTimeout, waits at EventTimeout for
	// the relay states and once for the peer link, connects and joins the topic
	// (single calls, each at most EventTimeout) and waits ListAgentsWaitBound for
	// each of its two registrations and for its own address; one EventTimeout is
	// margin.
	relay032OtherSelfBound = 6*harness.EventTimeout + 3*harness.ListAgentsWaitBound + harness.EventTimeout
	// relay032ReadyBound bounds host A's wait for host B's ready marker. After A
	// sees B, B still runs its own visibility wait, bounded by ListAgentsWaitBound,
	// before it writes the marker; one EventTimeout is margin.
	relay032ReadyBound = harness.ListAgentsWaitBound + harness.EventTimeout
	// relay032DoneBound bounds host A's wait for host B's done marker after the
	// single send. It covers B's WaitFrame, bounded by EventTimeout, plus margin.
	relay032DoneBound = harness.EventTimeout + harness.EventTimeout
	// relay032ASentBound bounds host B's wait for host A's sent marker. Host A
	// writes it as soon as its send_message call returns, and that call is a
	// session tool call bounded by 15 seconds in syscontainer; one EventTimeout
	// is margin.
	relay032ASentBound = 15*time.Second + harness.EventTimeout
)

// TestREQUpdate032_FailedCheckKeepsRelaying checks that a failing version check
// does not affect registration at the relay or a relayed link. It runs as peer
// on role A, which owns the relay and its Broker, and as other on role B, which
// runs the paired Broker.
func TestREQUpdate032_FailedCheckKeepsRelaying(t *testing.T) {
	if !syscontainer.InContainer() {
		updateStageAssets(t)
		syscontainer.RunAccountPair(t, syscontainer.Plain, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		relayUpdate032HostA(t)
	case syscontainer.RoleB:
		relayUpdate032HostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

func relayUpdate032HostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, updateNewVersion, updateGoodReleaseArtifact, updateGoodChecksumsArtifact))
	fake.SetFailure(true)
	r := relayStatusStartRelayAt(t, updateStagedOldBinary(), relayUpdateEnv(fake, "3600"),
		"update:\n  check_interval: 1h\n")
	harness.Eventually(t, 10*time.Second, "at least one failed check request", func() (bool, string) {
		return fake.Requests() > 0, fmt.Sprintf("requests: %d", fake.Requests())
	})

	secondKey := relayStatusIssueKey(t, "alice")
	relayStatusWaitAdopted(t, r.paths.StatusFile, 1, 2)
	config := `broker:
  listen: ""
update:
  check: false
`
	relays := fmt.Sprintf(`relays:
  home:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
`, r.addr, r.key)
	writeAccountFile(t, "peer", "/home/peer/.peers/config.yaml", config)
	writeAccountFile(t, "peer", "/home/peer/.peers/relays.yaml", relays)
	syscontainer.PairWrite(t, relay032InfoFile, []byte(r.addr+"\n"+secondKey+"\n"))
	syscontainer.StartUserBroker(t, "peer")

	peerSess := syscontainer.NewSession(t, "peer", "upd032peer")
	relayStatusWaitRelayStates(t, peerSess, map[string]string{"home": "registered"})
	e2eSysWaitRegistered(t, peerSess)

	pairing, isError := peerSess.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key: %s", pairing)
	}
	var pair mcpserver.CreatePairingKeyOut
	if err := json.Unmarshal([]byte(pairing), &pair); err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayStatusAddressIn(t, pair.Addresses, r.addr)
	syscontainer.PairWrite(t, relay032PairFile, []byte(address+"\n"+pair.Key+"\n"))

	const topic = "e2e/update-check-failure-relay"
	e2eSysJoinTopic(t, peerSess, topic)
	peerSelf := e2eSysSelfAddress(t, peerSess)
	syscontainer.PairWrite(t, relay032PeerSelfFile, []byte(peerSelf+"\n"))
	otherSelf := strings.TrimSpace(string(syscontainer.PairAwait(t, relay032OtherSelfFile, relay032OtherSelfBound)))
	e2eSysWaitVisible(t, peerSess, topic, otherSelf)

	// Send only once B has seen A, so the one send below happens after B is
	// waiting for it on its own Broker across the relay; a send that errors fails
	// the test at once, as the two-account split must not need a retry.
	syscontainer.PairAwait(t, relay032BReadyFile, relay032ReadyBound)
	text, isError := peerSess.Call(t, "send_message", map[string]any{"to": otherSelf, "message": "still-relaying"})
	// Tell B the send has returned before asserting on it, so B holds its
	// session and Broker open until the result is in.
	syscontainer.PairWrite(t, relay032ASentFile, []byte("sent\n"))
	if isError {
		t.Fatalf("relayed send_message: %s", text)
	}

	// Hold the relay until B received the message and recorded that it did, so
	// cleanup does not stop the relay while B still waits.
	syscontainer.PairAwait(t, relay032BDoneFile, relay032DoneBound)
}

func relayUpdate032HostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	info := strings.Split(strings.TrimRight(string(syscontainer.PairAwait(t, relay032InfoFile, relay032InfoBound)), "\n"), "\n")
	if len(info) != 2 || info[0] == "" || info[1] == "" {
		t.Fatalf("the relay info is %q, want an address line and a key line", info)
	}
	relayAddr, otherKey := info[0], info[1]
	config := `broker:
  listen: ""
update:
  check: false
`
	relays := fmt.Sprintf(`relays:
  home:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: true
`, relayAddr, otherKey)
	writeAccountFile(t, "other", "/home/other/.peers/config.yaml", config)
	writeAccountFile(t, "other", "/home/other/.peers/relays.yaml", relays)
	syscontainer.StartUserBroker(t, "other")

	otherSess := syscontainer.NewSession(t, "other", "upd032other")
	relayStatusWaitRelayStates(t, otherSess, map[string]string{"home": "registered"})
	e2eSysWaitRegistered(t, otherSess)

	pairing := strings.Split(strings.TrimRight(string(syscontainer.PairAwait(t, relay032PairFile, harness.EventTimeout)), "\n"), "\n")
	if len(pairing) != 2 || pairing[0] == "" || pairing[1] == "" {
		t.Fatalf("the pairing info is %q, want an address line and a key line", pairing)
	}
	if text, isError := otherSess.Call(t, "connect_broker", map[string]any{"address": pairing[0], "key": pairing[1]}); isError {
		t.Fatalf("connect_broker through the relay: %s", text)
	}
	relayStatusWaitPeer(t, otherSess)

	e2eSysWaitRegistered(t, otherSess)
	const topic = "e2e/update-check-failure-relay"
	e2eSysJoinTopic(t, otherSess, topic)
	otherSelf := e2eSysSelfAddress(t, otherSess)
	syscontainer.PairWrite(t, relay032OtherSelfFile, []byte(otherSelf+"\n"))
	peerSelf := strings.TrimSpace(string(syscontainer.PairAwait(t, relay032PeerSelfFile, harness.EventTimeout)))
	e2eSysWaitVisible(t, otherSess, topic, peerSelf)

	// Tell A that B has seen it and is about to wait for the one send.
	syscontainer.PairWrite(t, relay032BReadyFile, []byte("ready\n"))

	if frame, ok := otherSess.Fake.WaitFrame(harness.EventTimeout); !ok {
		t.Fatalf("the message did not reach the other agent within %s", harness.EventTimeout)
	} else if !strings.Contains(frame.Content, "still-relaying") {
		t.Fatalf("the other agent received %q, want the message sent after the failed check", frame.Content)
	}
	// Stay until A's send has returned, so this session and Broker do not end
	// while the adapter's confirmation of the frame is still on its way.
	syscontainer.PairAwait(t, relay032ASentFile, relay032ASentBound)
	syscontainer.PairWrite(t, relay032BDoneFile, []byte("done\n"))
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
