package relay

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// writeWorkedUsers writes a users and keys file with alice's and bob's keys.
func writeWorkedUsers(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "relay-users.yaml")
	body := fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: %q
  bob:
    keys:
      - id: %s
        hash: %q
`, aliceKeyID, relayusers.HashKey(aliceKey), bobKeyID, relayusers.HashKey(bobKey))
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
	return path
}

// newWorkedRelay starts a relay through Run with alice and bob in its users
// file and returns it with its run log.
func newWorkedRelay(t *testing.T) (*startedRun, *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeWorkedUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	logs := new(bytes.Buffer)
	run := startTestRun(t, Options{
		Paths:  Paths{ConfigFile: configPath, UsersFile: usersPath},
		Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})
	return run, logs
}

// registrationCount returns the relay's registrations.
func registrationCount(t *testing.T, s *server) int {
	t.Helper()
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	return len(s.registrations)
}

// userCounts returns a relay user's live registrations, relayed connections
// and recorded attempts.
func userCounts(t *testing.T, s *server, user string) (registrations, relayed, attempts int) {
	t.Helper()
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	u := s.limits.user(user)
	return u.registrations, u.relayedConnections, len(u.attempts.times)
}

// relayedCount returns the relay's joined relayed connections.
func relayedCount(t *testing.T, s *server) int {
	t.Helper()
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	return len(s.relayed)
}

// TestWorkedExample runs design-relay's worked example through Run and checks
// the relay state and the log lines after each step.
func TestWorkedExample(t *testing.T) {
	run, logs := newWorkedRelay(t)
	pubA, privA := testBrokerIdentity(t)

	// Step 1: A registers.
	leg1 := dialTestClient(t, run.addr)
	regA := registrationFor(t, leg1, run.addr, pubA, privA)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: regA}
	leg1.sendHello(hello)
	expectRegistered(t, leg1.readMessage())
	if got := registrationCount(t, run.srv); got != 1 {
		t.Fatalf("step 1: registrations = %d, want 1", got)
	}
	if regs, relayed, attempts := userCounts(t, run.srv, "alice"); regs != 1 || relayed != 0 || attempts != 1 {
		t.Errorf("step 1: alice = %d registrations, %d relayed, %d attempts; want 1, 0, 1", regs, relayed, attempts)
	}

	// Step 2: B dials idA.
	dial := sendDial(t, run.addr, bobKey, regA.RendezvousId)
	joinID := readJoinOffer(t, leg1)
	if regs, relayed, attempts := userCounts(t, run.srv, "bob"); regs != 0 || relayed != 1 || attempts != 1 {
		t.Errorf("step 2: bob = %d registrations, %d relayed, %d attempts; want 0, 1, 1", regs, relayed, attempts)
	}
	if _, relayed, _ := userCounts(t, run.srv, "alice"); relayed != 1 {
		t.Errorf("step 2: alice has %d relayed connections, want 1", relayed)
	}

	// Step 3: A accepts.
	accept := sendAccept(t, run.addr, aliceKey, joinID)
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("step 3: dial leg answer = %v, want Joined", msg)
	}
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("step 3: accept leg answer = %v, want Joined", msg)
	}
	if got := relayedCount(t, run.srv); got != 1 {
		t.Errorf("step 3: relayed connections = %d, want 1", got)
	}

	// Step 4: bytes flow both ways.
	payload := []byte("worked example bytes")
	dial.writeBytes(payload)
	if got := accept.readBytes(len(payload)); !bytes.Equal(got, payload) {
		t.Errorf("step 4: accept side read %q, want %q", got, payload)
	}
	accept.writeBytes(payload)
	if got := dial.readBytes(len(payload)); !bytes.Equal(got, payload) {
		t.Errorf("step 4: dial side read %q, want %q", got, payload)
	}

	// Step 5: A registers again on a new leg.
	leg2 := dialTestClient(t, run.addr)
	hello = testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, leg2, run.addr, pubA, privA)}
	leg2.sendHello(hello)
	expectRegistered(t, leg2.readMessage())
	if msg := leg1.readMessage(); msg.GetSuperseded() == nil {
		t.Fatalf("step 5: old registration leg got %v, want Superseded", msg)
	}
	leg1.expectClosed()
	if got := registrationCount(t, run.srv); got != 1 {
		t.Errorf("step 5: registrations = %d, want 1", got)
	}
	if regs, relayed, _ := userCounts(t, run.srv, "alice"); regs != 1 || relayed != 1 {
		t.Errorf("step 5: alice = %d registrations, %d relayed; want 1, 1", regs, relayed)
	}
	dial.writeBytes(payload)
	if got := accept.readBytes(len(payload)); !bytes.Equal(got, payload) {
		t.Errorf("step 5: the relayed connection stopped carrying bytes")
	}

	// Step 6: B shuts down.
	_ = dial.conn.Close()
	accept.expectClosed()
	waitRelayedClosed(t, &testRelay{srv: run.srv})
	if _, relayed, _ := userCounts(t, run.srv, "bob"); relayed != 0 {
		t.Errorf("step 6: bob has %d relayed connections, want 0", relayed)
	}
	if _, relayed, _ := userCounts(t, run.srv, "alice"); relayed != 0 {
		t.Errorf("step 6: alice has %d relayed connections, want 0", relayed)
	}

	run.stop(t)
	raw := logs.String()

	for _, secret := range []string{aliceKey, bobKey, relayusers.HashKey(aliceKey), relayusers.HashKey(bobKey), string(payload)} {
		if strings.Contains(raw, secret) {
			t.Errorf("the run log contains %q", secret)
		}
	}
	line := findLogLine(t, &testRelay{log: logs}, "relay: connection closed", map[string]string{
		"kind":          string(connKindRelayed),
		"user":          "bob",
		"peer_user":     "alice",
		"rendezvous_id": regA.RendezvousId,
		"close_reason":  closePeerClosed,
	})
	if line == nil {
		t.Error("no relayed line with peer_closed after step 6")
	}
}

// TestRefusedRegistrationDoesNotTakeAdialer checks that after a registration
// under A's id is refused, a dial naming A's id is joined to A.
func TestRefusedRegistrationDoesNotTakeAdialer(t *testing.T) {
	run, _ := newWorkedRelay(t)
	pubA, privA := testBrokerIdentity(t)
	legA, regA := registerTarget(t, run.addr, aliceKey, pubA, privA)

	pubB, privB := testBrokerIdentity(t)
	wrong := dialTestClient(t, run.addr)
	regB := registrationFor(t, wrong, run.addr, pubB, privB)
	regB.RendezvousId = regA.RendezvousId
	hello := testHello(relaypb.ProtocolVersion, bobKey)
	hello.Request = &relaypb.ClientHello_Register{Register: regB}
	wrong.sendHello(hello)
	expectRefused(t, wrong.readMessage(), relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION)

	dial := sendDial(t, run.addr, bobKey, regA.RendezvousId)
	joinID := readJoinOffer(t, legA)
	accept := sendAccept(t, run.addr, aliceKey, joinID)
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}
	payload := []byte("joined to A")
	dial.writeBytes(payload)
	if got := accept.readBytes(len(payload)); !bytes.Equal(got, payload) {
		t.Errorf("accept side read %q, want %q", got, payload)
	}
}

// TestSupersessionMovesJoinOffers checks that after A's registration is
// superseded, a dial gets its JoinOffer on the second leg only.
func TestSupersessionMovesJoinOffers(t *testing.T) {
	run, _ := newWorkedRelay(t)
	pubA, privA := testBrokerIdentity(t)
	first, reg := registerTarget(t, run.addr, aliceKey, pubA, privA)

	second := dialTestClient(t, run.addr)
	hello := testHello(relaypb.ProtocolVersion, aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, second, run.addr, pubA, privA)}
	second.sendHello(hello)
	expectRegistered(t, second.readMessage())
	if msg := first.readMessage(); msg.GetSuperseded() == nil {
		t.Fatalf("first registration leg got %v, want Superseded", msg)
	}
	first.expectClosed()

	dial := sendDial(t, run.addr, bobKey, reg.RendezvousId)
	joinID := readJoinOffer(t, second)
	accept := sendAccept(t, run.addr, aliceKey, joinID)
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}
}
