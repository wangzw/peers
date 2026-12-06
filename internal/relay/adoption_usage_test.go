package relay

import (
	"bytes"
	"testing"
	"time"
)

// TestRunAdoptionDropsRemovedUserCounts checks that adopting a users file that
// no longer holds a relay user drops that user's counters at the adoption, so
// adding the user back starts from zero while the users the file still holds
// keep theirs.
func TestRunAdoptionDropsRemovedUserCounts(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, true)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	client := newV2Client(t, run.addr, "off")

	// alice and bob are both targets, so each sends a payload and both hold
	// counters.
	alicePub, alicePriv := testBrokerIdentity(t)
	aliceTarget := client.register(aliceKey, alicePub, alicePriv)
	expectRegistered(t, aliceTarget)
	bobPub, bobPriv := testBrokerIdentity(t)
	bobTarget := client.register(bobKey, bobPub, bobPriv)
	expectRegistered(t, bobTarget)
	payload := bytes.Repeat([]byte("payload"), 256)
	forwardThroughRelay(t, client, run.addr, bobKey, aliceKey, aliceTarget, alicePub, payload)
	forwardThroughRelay(t, client, run.addr, aliceKey, bobKey, bobTarget, bobPub, payload)
	waitFor(t, 5*time.Second, "bob's and alice's bytes sent in the record", func() bool {
		var bob, alice bool
		for _, u := range readStatusNoFail(paths.StatusFile).Usage {
			if u.BytesSent < int64(len(payload)) {
				continue
			}
			switch u.User {
			case "bob":
				bob = true
			case "alice":
				alice = true
			}
		}
		return bob && alice
	})

	// Removing bob adopts a file that does not hold him; adding him back must
	// not return the counters the meter held for him.
	usersFileWith(t, dir, false)
	waitFor(t, 5*time.Second, "the relay to adopt the file without bob", func() bool {
		status, _ := client.me(bobKey)
		return status == 401 || status == 403
	})
	usersFileWith(t, dir, true)
	waitFor(t, 5*time.Second, "the relay to adopt the file with bob again", func() bool {
		status, _ := client.me(bobKey)
		return status == 200
	})
	waitFor(t, 5*time.Second, "bob's counters to start at zero again", func() bool {
		for _, u := range readStatusNoFail(paths.StatusFile).Usage {
			if u.User == "bob" {
				return u.BytesSent == 0
			}
		}
		return false
	})
	// alice stays through the adoption, so her bytes sent must still be at
	// least the payload she forwarded.
	aliceBytes := int64(-1)
	for _, u := range readStatusNoFail(paths.StatusFile).Usage {
		if u.User == "alice" {
			aliceBytes = u.BytesSent
		}
	}
	if aliceBytes < int64(len(payload)) {
		t.Fatalf("alice's bytes sent = %d after the adoption, want at least %d", aliceBytes, len(payload))
	}
	run.stop(t)
}
