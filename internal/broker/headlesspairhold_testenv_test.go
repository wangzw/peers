//go:build peers_testenv

package broker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// TestHeadlessPairHoldWaitsForPath checks that a headless pairing attempt does
// not call Connect while PEERS_TEST_HEADLESS_PAIR_HOLD names a missing path,
// stays in progress meanwhile, and calls Connect once after the path exists.
func TestHeadlessPairHoldWaitsForPath(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	holdPath := filepath.Join(t.TempDir(), "hold")
	t.Setenv(testHoldHeadlessPairEnv, holdPath)
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: address, Key: key}, p, links, nil)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	if text, pending := e.PairPending(); !pending || text != wantHeadlessInProgressText(address) {
		t.Fatalf("PairPending while the hold path is missing = (%q, %v), want the in-progress notice", text, pending)
	}
	time.Sleep(100 * time.Millisecond)
	if n := countPairingConnectCalls(p); n != 0 {
		t.Fatalf("Connect calls while the hold path is missing = %d, want 0", n)
	}

	if err := os.WriteFile(holdPath, nil, 0o600); err != nil {
		t.Fatalf("write hold path: %v", err)
	}
	if got := waitHeadlessPairNotice(t, e); !strings.HasPrefix(got, "peers: paired with hostA") {
		t.Errorf("PairNotice after the hold = %q, want the paired notice", got)
	}
	waitForReg(t, "the Connect call after the hold", func() bool {
		return countPairingConnectCalls(p) == 1
	})
	if n := countPairingConnectCalls(p); n != 1 {
		t.Errorf("Connect calls after the hold = %d, want 1", n)
	}
}

// TestHeadlessPairHoldStopEndsAttempt checks that Stop during the hold ends the
// attempt without calling Connect and without setting a notice.
func TestHeadlessPairHoldStopEndsAttempt(t *testing.T) {
	holdPath := filepath.Join(t.TempDir(), "hold")
	t.Setenv(testHoldHeadlessPairEnv, holdPath)
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: "192.0.2.10:17443", Key: "K"}, p, &fakePeerLinks{}, nil)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	time.Sleep(50 * time.Millisecond)

	stopped := make(chan struct{})
	go func() {
		e.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(embeddedWait):
		if err := os.WriteFile(holdPath, nil, 0o600); err != nil {
			t.Fatalf("write hold path: %v", err)
		}
		t.Fatal("Stop did not return after the headless pairing hold")
	}
	if text, ok := e.PairNotice(); ok || text != "" {
		t.Errorf("PairNotice after Stop during the hold = (%q, %v), want (\"\", false)", text, ok)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after Stop during the hold = (%q, %v), want (\"\", false)", text, pending)
	}
	if n := countPairingConnectCalls(p); n != 0 {
		t.Errorf("Connect calls after Stop during the hold = %d, want 0", n)
	}
}

// TestHeadlessPairHoldAfterSkipCheck checks that an attempt skipped because the
// Broker is already paired posts its notice without waiting for the hold path.
func TestHeadlessPairHoldAfterSkipCheck(t *testing.T) {
	const address = "192.0.2.10:17443"
	t.Setenv(testHoldHeadlessPairEnv, filepath.Join(t.TempDir(), "hold"))
	p := &fakePairing{peerAtAddress: map[string]pairing.Peer{
		address: {Fingerprint: fp(7), Alias: "hostA"},
	}}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: address, Key: "K"}, p, &fakePeerLinks{}, nil)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	if got := waitHeadlessPairNotice(t, e); !strings.HasPrefix(got, "peers: this Broker is already paired at "+address) {
		t.Errorf("PairNotice = %q, want the skip notice", got)
	}
	if n := countPairingConnectCalls(p); n != 0 {
		t.Errorf("Connect calls = %d, want 0", n)
	}
}

// TestHeadlessPairHoldUnsetDoesNotWait checks that an empty
// PEERS_TEST_HEADLESS_PAIR_HOLD lets the attempt reach Connect without waiting.
func TestHeadlessPairHoldUnsetDoesNotWait(t *testing.T) {
	const address = "192.0.2.10:17443"
	t.Setenv(testHoldHeadlessPairEnv, "")
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: address, Key: "K"}, p, links, nil)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	if got := waitHeadlessPairNotice(t, e); !strings.HasPrefix(got, "peers: paired with hostA") {
		t.Errorf("PairNotice = %q, want the paired notice", got)
	}
	if n := countPairingConnectCalls(p); n != 1 {
		t.Errorf("Connect calls = %d, want 1", n)
	}
}
