package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// usersRelay is one Run with a users file whose keys and ids the test knows.
type usersRelay struct {
	run       *startedRun
	usersPath string
	logs      *syncBuffer
	aliceID   string
	aliceKey  string
	bobID     string
	bobKey    string
}

// newUsersRelay starts a relay whose users file holds alice and bob, each with
// one key. extra is appended to the configuration file.
func newUsersRelay(t *testing.T, extra string) *usersRelay {
	t.Helper()
	dir := t.TempDir()
	usersPath := filepath.Join(dir, "relay-users.yaml")
	if err := os.WriteFile(usersPath, relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users template: %v", err)
	}
	if _, err := relayusers.AddUser(usersPath, "alice", "", nil); err != nil {
		t.Fatalf("add alice: %v", err)
	}
	aliceIssued, err := relayusers.IssueKey(usersPath, "alice", "", "")
	if err != nil {
		t.Fatalf("issue alice's key: %v", err)
	}
	aliceID, aliceKey := aliceIssued.ID, aliceIssued.Key
	if _, err := relayusers.AddUser(usersPath, "bob", "", nil); err != nil {
		t.Fatalf("add bob: %v", err)
	}
	bobIssued, err := relayusers.IssueKey(usersPath, "bob", "", "")
	if err != nil {
		t.Fatalf("issue bob's key: %v", err)
	}
	bobID, bobKey := bobIssued.ID, bobIssued.Key
	_, certPath, keyPath := writeTestCertificate(t, dir)
	configPath := filepath.Join(dir, "relay.yaml")
	body := fmt.Sprintf("relay:\n  listen: \"127.0.0.1:0\"\n  tls_cert_file: %q\n  tls_key_file: %q\n%s",
		certPath, keyPath, extra)
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	logs := new(syncBuffer)
	run := startTestRun(t, Options{
		Paths:  testPaths(dir, configPath, usersPath),
		Logger: slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	return &usersRelay{run: run, usersPath: usersPath, logs: logs, aliceID: aliceID, aliceKey: aliceKey, bobID: bobID, bobKey: bobKey}
}

// keySetHas reports whether the relay's current key set holds key.
func keySetHas(s *server, key string) bool {
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	owner, ok := s.keys.keys[keyHash(key)]
	return ok && owner.State == relayusers.KeyValid
}

// decodedLines decodes the JSON lines in data without consuming the buffer.
func decodedLines(data []byte) []map[string]any {
	var lines []map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	for {
		var line map[string]any
		if err := dec.Decode(&line); err != nil {
			return lines
		}
		lines = append(lines, line)
	}
}

// countLines returns how many decoded lines carry msg and every want attribute.
func countLines(lines []map[string]any, msg string, want map[string]string) int {
	n := 0
	for _, line := range lines {
		if got, _ := line["msg"].(string); got != msg {
			continue
		}
		match := true
		for key, value := range want {
			if got, _ := line[key].(string); got != value {
				match = false
				break
			}
		}
		if match {
			n++
		}
	}
	return n
}

// TestUsersReloadRevokesKey checks that revoking a key closes a registration
// leg, a pending dial and a relayed connection under it, each logged with
// key_invalid, and that a later leg with it is refused.
func TestUsersReloadRevokesKey(t *testing.T) {
	u := newUsersRelay(t, "")

	pubA, privA := testBrokerIdentity(t)
	legA := dialTestClient(t, u.run.addr)
	hello := testHello(relaypb.ProtocolVersion, u.aliceKey)
	hello.Request = &relaypb.ClientHello_Register{Register: registrationFor(t, legA, u.run.addr, pubA, privA)}
	legA.sendHello(hello)
	expectRegistered(t, legA.readMessage())

	pubB, privB := testBrokerIdentity(t)
	legB, regB := registerTarget(t, u.run.addr, u.bobKey, pubB, privB)

	// A pending dial under alice's key.
	pending := sendDial(t, u.run.addr, u.aliceKey, regB.RendezvousId)
	_ = readJoinOffer(t, legB)

	// A relayed connection under alice's key.
	dial := sendDial(t, u.run.addr, u.aliceKey, regB.RendezvousId)
	joinID := readJoinOffer(t, legB)
	accept := sendAccept(t, u.run.addr, u.bobKey, joinID)
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}

	if _, err := relayusers.RevokeKey(u.usersPath, u.aliceID); err != nil {
		t.Fatalf("revoke key: %v", err)
	}

	legA.expectClosed()
	pending.expectClosed()
	dial.expectClosed()
	accept.expectClosed()

	waitFor(t, 5*time.Second, "the key_invalid log lines", func() bool {
		lines := decodedLines([]byte(u.logs.String()))
		return countLines(lines, "relay: connection closed", map[string]string{"kind": "registration", "close_reason": closeKeyInvalid}) == 1 &&
			countLines(lines, "relay: connection closed", map[string]string{"kind": "refused", "close_reason": closeKeyInvalid}) == 1 &&
			countLines(lines, "relay: connection closed", map[string]string{"kind": "relayed", "close_reason": closeKeyInvalid}) == 1
	})

	_, msg := registerWith(t, u.run.addr, u.aliceKey, pubA, privA)
	expectRefused(t, msg, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED)
}

// TestUsersReloadDisablesUser checks that disabling a user with two keys closes
// both keys' legs and leaves another user's registration and relayed connection
// open.
func TestUsersReloadDisablesUser(t *testing.T) {
	u := newUsersRelay(t, "log:\n  level: debug\n")

	second, err := relayusers.IssueKey(u.usersPath, "alice", "", "")
	if err != nil {
		t.Fatalf("issue alice's second key: %v", err)
	}
	key2 := second.Key
	waitFor(t, 5*time.Second, "alice's second key to be adopted", func() bool {
		return keySetHas(u.run.srv, key2)
	})

	pub1, priv1 := testBrokerIdentity(t)
	leg1, _ := registerTarget(t, u.run.addr, u.aliceKey, pub1, priv1)
	pub2, priv2 := testBrokerIdentity(t)
	leg2, _ := registerTarget(t, u.run.addr, key2, pub2, priv2)

	// Bob's registration and a relayed connection between Bob's two legs.
	pubB, privB := testBrokerIdentity(t)
	legB, regB := registerTarget(t, u.run.addr, u.bobKey, pubB, privB)
	dial := sendDial(t, u.run.addr, u.bobKey, regB.RendezvousId)
	joinID := readJoinOffer(t, legB)
	accept := sendAccept(t, u.run.addr, u.bobKey, joinID)
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}

	if _, _, err := relayusers.SetDisabled(u.usersPath, "alice", true); err != nil {
		t.Fatalf("disable alice: %v", err)
	}
	leg1.expectClosed()
	leg2.expectClosed()

	payload := []byte("bob stays")
	dial.writeBytes(payload)
	if got := accept.readBytes(len(payload)); !bytes.Equal(got, payload) {
		t.Errorf("bob's relayed connection read %q, want %q", got, payload)
	}
}

// TestUsersReloadRevokesAcceptSide checks that a relayed connection whose
// dialer's key stays valid but whose registered side's key is revoked closes.
func TestUsersReloadRevokesAcceptSide(t *testing.T) {
	u := newUsersRelay(t, "")

	pubA, privA := testBrokerIdentity(t)
	legA, regA := registerTarget(t, u.run.addr, u.aliceKey, pubA, privA)

	dial := sendDial(t, u.run.addr, u.bobKey, regA.RendezvousId)
	joinID := readJoinOffer(t, legA)
	accept := sendAccept(t, u.run.addr, u.aliceKey, joinID)
	if msg := accept.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", msg)
	}
	if msg := dial.readMessage(); msg.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", msg)
	}

	if _, err := relayusers.RevokeKey(u.usersPath, u.aliceID); err != nil {
		t.Fatalf("revoke key: %v", err)
	}
	dial.expectClosed()
	accept.expectClosed()
	waitFor(t, 5*time.Second, "the relayed key_invalid line", func() bool {
		return countLines(decodedLines([]byte(u.logs.String())), "relay: connection closed",
			map[string]string{"kind": "relayed", "close_reason": closeKeyInvalid}) == 1
	})
}

// TestUsersReloadRejectsInvalidFile checks that an invalid file is not adopted
// and the previous keys keep working.
func TestUsersReloadRejectsInvalidFile(t *testing.T) {
	u := newUsersRelay(t, "")
	valid, err := os.ReadFile(u.usersPath)
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string]string{
		"bad name":    "users:\n  Bad Name: {}\n",
		"empty file":  "",
		"unknown key": "users: hello\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			before := len(decodedLines([]byte(u.logs.String())))
			if err := os.WriteFile(u.usersPath, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			waitFor(t, 5*time.Second, "the reload warning", func() bool {
				return len(decodedLines([]byte(u.logs.String()))) > before &&
					strings.Contains(u.logs.String(), "users and keys reload failed") &&
					strings.Contains(u.logs.String(), u.usersPath)
			})
			keySetHasBefore := keySetHas(u.run.srv, u.aliceKey)
			if !keySetHasBefore {
				t.Fatal("the previous key set was lost")
			}
			pub, priv := testBrokerIdentity(t)
			_, msg := registerWith(t, u.run.addr, u.aliceKey, pub, priv)
			expectRegistered(t, msg)
		})
	}
	if err := os.WriteFile(u.usersPath, valid, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestUsersReloadAdoptsRenamedFile checks that a file replaced by rename is
// adopted.
func TestUsersReloadAdoptsRenamedFile(t *testing.T) {
	u := newUsersRelay(t, "log:\n  level: debug\n")
	body := fmt.Sprintf(`users:
  bob:
    keys:
      - id: %s
        hash: %q
`, u.bobID, relayusers.HashKey(u.bobKey))
	tmp := filepath.Join(filepath.Dir(u.usersPath), "replacement.yaml")
	if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, u.usersPath); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the renamed file to be adopted", func() bool {
		return !keySetHas(u.run.srv, u.aliceKey) && keySetHas(u.run.srv, u.bobKey)
	})
}

// TestUsersReloadAdoptsIssuedKey checks that a key issued with IssueKey
// registers without a restart.
func TestUsersReloadAdoptsIssuedKey(t *testing.T) {
	u := newUsersRelay(t, "log:\n  level: debug\n")
	issued, err := relayusers.IssueKey(u.usersPath, "bob", "", "")
	if err != nil {
		t.Fatalf("issue key: %v", err)
	}
	key := issued.Key
	waitFor(t, 5*time.Second, "the issued key to be adopted", func() bool {
		return keySetHas(u.run.srv, key)
	})
	pub, priv := testBrokerIdentity(t)
	_, msg := registerWith(t, u.run.addr, key, pub, priv)
	expectRegistered(t, msg)
}

// TestUsersWatchReadsOnStart checks that a change made after Run's first load
// and before the watch is in place is adopted by the watch's first read.
func TestUsersWatchReadsOnStart(t *testing.T) {
	dir := t.TempDir()
	usersPath := filepath.Join(dir, "relay-users.yaml")
	if err := os.WriteFile(usersPath, relayusers.Template(), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := relayusers.AddUser(usersPath, "alice", "", nil); err != nil {
		t.Fatal(err)
	}
	issued, err := relayusers.IssueKey(usersPath, "alice", "", "")
	if err != nil {
		t.Fatal(err)
	}
	id, key := issued.ID, issued.Key
	f, err := relayusers.Load(usersPath)
	if err != nil {
		t.Fatal(err)
	}
	cert := testRelayCert(t)
	srv := newServer(defaultConfig(), &cert, newKeyState(f.KeySet()), slog.New(slog.NewJSONHandler(new(bytes.Buffer), nil)))
	srv.setUsers(f)

	// Revoke the key after the first load and before the watch exists.
	if _, err := relayusers.RevokeKey(usersPath, id); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	uw := startUsersWatch(ctx, srv, Paths{UsersFile: usersPath}, slog.New(slog.NewJSONHandler(new(bytes.Buffer), nil)))
	defer func() {
		cancel()
		uw.stop()
	}()

	if keySetHas(srv, key) {
		t.Error("the revoked key still authenticates; the watch's first read was not adopted")
	}
}

// TestUsersWatchIgnoresOtherFiles checks that events for another file in the
// directory cause no read.
func TestUsersWatchIgnoresOtherFiles(t *testing.T) {
	u := newUsersRelay(t, "log:\n  level: debug\n")
	waitFor(t, 5*time.Second, "the first reload line", func() bool {
		return countLines(decodedLines([]byte(u.logs.String())), "relay: users and keys reloaded", nil) >= 1
	})
	before := countLines(decodedLines([]byte(u.logs.String())), "relay: users and keys reloaded", nil)
	other := filepath.Join(filepath.Dir(u.usersPath), "other.yaml")
	if err := os.WriteFile(other, []byte("not: a users file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	after := countLines(decodedLines([]byte(u.logs.String())), "relay: users and keys reloaded", nil)
	if after != before {
		t.Errorf("a reload followed a change to another file (%d -> %d)", before, after)
	}
	if strings.Contains(u.logs.String(), "users and keys reload failed") {
		t.Error("another file in the directory was read as the users file")
	}
}

// TestUsersReloadRace checks that after a revocation is adopted no tracked
// connection authenticated with the revoked key remains, while legs keep
// authenticating.
func TestUsersReloadRace(t *testing.T) {
	u := newUsersRelay(t, "log:\n  level: debug\n")
	withAlice := fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: %s\n        hash: %q\n  bob:\n    keys:\n      - id: %s\n        hash: %q\n",
		u.aliceID, relayusers.HashKey(u.aliceKey), u.bobID, relayusers.HashKey(u.bobKey))
	withoutAlice := fmt.Sprintf("users:\n  bob:\n    keys:\n      - id: %s\n        hash: %q\n", u.bobID, relayusers.HashKey(u.bobKey))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	addr := u.run.addr
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				tryRegisterIgnoringErrors(addr, u.aliceKey)
			}
		}()
	}

	hash := keyHash(u.aliceKey)
	for round := 0; round < 5; round++ {
		if err := os.WriteFile(u.usersPath, []byte(withoutAlice), 0o600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, "the revocation to be adopted", func() bool {
			return !keySetHas(u.run.srv, u.aliceKey)
		})
		if tracked := trackedHashes(u.run.srv); tracked[hash] {
			t.Errorf("round %d: a connection authenticated with the revoked key is still tracked", round)
		}
		if err := os.WriteFile(u.usersPath, []byte(withAlice), 0o600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, "the key to be restored", func() bool {
			return keySetHas(u.run.srv, u.aliceKey)
		})
	}
	close(stop)
	wg.Wait()
}

// trackedHashes returns the key hashes of every connection the key state
// tracks, read under its mutex.
func trackedHashes(s *server) map[[32]byte]bool {
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	hashes := make(map[[32]byte]bool)
	for _, e := range s.keys.conns {
		for _, k := range e.keys {
			hashes[k.hash] = true
		}
	}
	return hashes
}

// fakeUsersFileWatcher is a users file watcher a test drives directly.
type fakeUsersFileWatcher struct {
	events chan fsnotify.Event
	errs   chan error
	addErr error
}

func newFakeUsersFileWatcher() *fakeUsersFileWatcher {
	return &fakeUsersFileWatcher{events: make(chan fsnotify.Event), errs: make(chan error)}
}

func (f *fakeUsersFileWatcher) Add(string) error              { return f.addErr }
func (f *fakeUsersFileWatcher) Close() error                  { return nil }
func (f *fakeUsersFileWatcher) Events() <-chan fsnotify.Event { return f.events }
func (f *fakeUsersFileWatcher) Errors() <-chan error          { return f.errs }

// usersWatchSeams holds the tickers a watch test fires on command.
type usersWatchSeams struct {
	digest  chan time.Time
	failure chan time.Time
	retry   chan time.Time
}

// setUsersWatchSeams installs the watcher factory, a fixed clock and fake
// tickers for a test, restoring them afterwards.
func setUsersWatchSeams(t *testing.T, factory func() (usersFileWatcher, error)) *usersWatchSeams {
	t.Helper()
	oldFactory, oldTicker, oldNow := newUsersFileWatcher, newUsersWatchTicker, usersWatchNow
	s := &usersWatchSeams{
		digest:  make(chan time.Time, 8),
		failure: make(chan time.Time, 8),
		retry:   make(chan time.Time, 8),
	}
	digestTicker := fakeRelayTicker{ch: s.digest}
	failureTicker := fakeRelayTicker{ch: s.failure}
	retryTicker := fakeRelayTicker{ch: s.retry}
	minute := 0
	newUsersWatchTicker = func(d time.Duration) relayTicker {
		if d == usersWatchFailureInterval {
			return failureTicker
		}
		minute++
		if minute == 1 {
			return digestTicker
		}
		return retryTicker
	}
	newUsersFileWatcher = factory
	usersWatchNow = func() time.Time { return time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC) }
	t.Cleanup(func() {
		newUsersFileWatcher, newUsersWatchTicker, usersWatchNow = oldFactory, oldTicker, oldNow
	})
	return s
}

// writeUsersAndIssueKey creates a users file with alice and one key and returns
// the path, the key and its id.
func writeUsersAndIssueKey(t *testing.T) (path, key, id string) {
	t.Helper()
	dir := t.TempDir()
	path = filepath.Join(dir, "relay-users.yaml")
	if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := relayusers.AddUser(path, "alice", "", nil); err != nil {
		t.Fatal(err)
	}
	issued, err := relayusers.IssueKey(path, "alice", "", "")
	if err != nil {
		t.Fatal(err)
	}
	return path, issued.Key, issued.ID
}

// startWatchedServer starts a users watch over path with a server that has
// already adopted the file.
func startWatchedServer(t *testing.T, path string, logs *syncBuffer) (*server, *usersWatcher, context.CancelFunc) {
	t.Helper()
	f, err := relayusers.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cert := testRelayCert(t)
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	srv := newServer(defaultConfig(), &cert, newKeyState(f.KeySet()), logger)
	srv.setUsers(f)
	ctx, cancel := context.WithCancel(context.Background())
	uw := startUsersWatch(ctx, srv, Paths{UsersFile: path}, logger)
	return srv, uw, cancel
}

// TestUsersWatchDigestCheckFindsChange checks that a change no event reports is
// adopted at the next digest comparison and logged.
func TestUsersWatchDigestCheckFindsChange(t *testing.T) {
	path, key, id := writeUsersAndIssueKey(t)
	logs := new(syncBuffer)
	fake := newFakeUsersFileWatcher()
	seams := setUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	srv, uw, cancel := startWatchedServer(t, path, logs)
	defer func() { cancel(); uw.stop() }()

	if _, err := relayusers.RevokeKey(path, id); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	seams.digest <- time.Now()
	waitFor(t, 5*time.Second, "the digest check to adopt the revocation", func() bool {
		return !keySetHas(srv, key)
	})
	if !strings.Contains(logs.String(), "relay: users file change found by the digest check") {
		t.Errorf("the digest check logged no warning:\n%s", logs.String())
	}
}

// TestUsersWatchFailureFallsBack checks that a failed watch is reported, reads
// the file every 2 seconds, and is restored on a later retry.
func TestUsersWatchFailureFallsBack(t *testing.T) {
	path, key, id := writeUsersAndIssueKey(t)
	logs := new(syncBuffer)
	fake := newFakeUsersFileWatcher()
	var fail atomic.Bool
	fail.Store(true)
	seams := setUsersWatchSeams(t, func() (usersFileWatcher, error) {
		if fail.Load() {
			return nil, errors.New("injected setup failure")
		}
		return fake, nil
	})
	srv, uw, cancel := startWatchedServer(t, path, logs)
	defer func() { cancel(); uw.stop() }()

	waitFor(t, 5*time.Second, "the failed watch to be recorded", func() bool {
		watch, since, _, _ := srv.usersWatchStatus()
		return strings.HasPrefix(watch, "failed: ") && !since.IsZero()
	})
	if !strings.Contains(logs.String(), "relay: users file watch failed; reading the file every 2 seconds") {
		t.Errorf("the failed watch logged no warning:\n%s", logs.String())
	}

	if _, err := relayusers.RevokeKey(path, id); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	seams.failure <- time.Now()
	waitFor(t, 5*time.Second, "the fallback reading to adopt the revocation", func() bool {
		return !keySetHas(srv, key)
	})

	fail.Store(false)
	seams.retry <- time.Now()
	waitFor(t, 5*time.Second, "the watch to be restored", func() bool {
		watch, since, _, _ := srv.usersWatchStatus()
		return watch == "ok" && since.IsZero()
	})
	if !strings.Contains(logs.String(), "relay: users file watch restored") {
		t.Errorf("the restored watch logged no line:\n%s", logs.String())
	}
}

// TestUsersWatchRuntimeErrorFallsBack checks that an error the watcher reports
// while running fails the watch, and the next 2-second reading adopts a change.
func TestUsersWatchRuntimeErrorFallsBack(t *testing.T) {
	path, key, id := writeUsersAndIssueKey(t)
	logs := new(syncBuffer)
	fake := newFakeUsersFileWatcher()
	seams := setUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	srv, uw, cancel := startWatchedServer(t, path, logs)
	defer func() { cancel(); uw.stop() }()

	go func() { fake.errs <- errors.New("injected runtime failure") }()
	waitFor(t, 5*time.Second, "the runtime error to fail the watch", func() bool {
		watch, since, _, _ := srv.usersWatchStatus()
		return watch == "failed: injected runtime failure" && !since.IsZero()
	})
	if !strings.Contains(logs.String(), "relay: users file watch failed; reading the file every 2 seconds") {
		t.Errorf("the failed watch logged no warning:\n%s", logs.String())
	}

	if _, err := relayusers.RevokeKey(path, id); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	seams.failure <- time.Now()
	waitFor(t, 5*time.Second, "the fallback reading to adopt the revocation", func() bool {
		return !keySetHas(srv, key)
	})
}

// TestUsersWatchAddFailureFallsBack checks that failing to add the directory
// fails the watch with that reason.
func TestUsersWatchAddFailureFallsBack(t *testing.T) {
	path, _, _ := writeUsersAndIssueKey(t)
	logs := new(syncBuffer)
	fake := newFakeUsersFileWatcher()
	fake.addErr = errors.New("injected add failure")
	setUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	srv, uw, cancel := startWatchedServer(t, path, logs)
	defer func() { cancel(); uw.stop() }()

	waitFor(t, 5*time.Second, "the add error to fail the watch", func() bool {
		watch, since, _, _ := srv.usersWatchStatus()
		return watch == "failed: injected add failure" && !since.IsZero()
	})
}

// TestUsersWatchInvalidFileSetsError checks that an invalid file records
// users_error and keeps the adopted content, and that a valid file clears it.
func TestUsersWatchInvalidFileSetsError(t *testing.T) {
	path, key, _ := writeUsersAndIssueKey(t)
	logs := new(syncBuffer)
	fake := newFakeUsersFileWatcher()
	seams := setUsersWatchSeams(t, func() (usersFileWatcher, error) { return fake, nil })
	srv, uw, cancel := startWatchedServer(t, path, logs)
	defer func() { cancel(); uw.stop() }()

	if err := os.WriteFile(path, []byte("users: hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()
	waitFor(t, 5*time.Second, "users_error to be recorded", func() bool {
		_, _, _, usersErr := srv.usersWatchStatus()
		return strings.Contains(usersErr, path)
	})
	if !keySetHas(srv, key) {
		t.Error("an invalid file dropped the adopted key")
	}

	body := fmt.Sprintf("users:\n  bob:\n    keys:\n      - id: 8k2m9x4q\n        hash: %q\n", relayusers.HashKey("prk_bob"))
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	seams.digest <- time.Now()
	waitFor(t, 5*time.Second, "the valid file to be adopted and users_error cleared", func() bool {
		_, _, _, usersErr := srv.usersWatchStatus()
		return usersErr == "" && keySetHas(srv, "prk_bob")
	})
}

// tryRegisterIgnoringErrors opens one leg, sends a registration and closes it,
// ignoring every error so the race test can keep the relay under load.
func tryRegisterIgnoringErrors(addr, key string) {
	raw, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return
	}
	conn := tls.Client(raw, testTLSConfig())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return
	}
	hello := testHello(relaypb.ProtocolVersion, key)
	hello.Request = &relaypb.ClientHello_Register{Register: &relaypb.Register{}}
	_ = relaypb.WriteFrame(conn, hello)
	var msg relaypb.ServerMessage
	_ = relaypb.ReadFrame(conn, &msg)
	_ = conn.Close()
}
