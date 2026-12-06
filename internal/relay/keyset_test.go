package relay

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/relayserver"
)

const (
	aliceKey    = "prk_alice-test-key"
	bobKey      = "prk_bob-test-key"
	carolKey    = "prk_carol-test-key"
	strangerKey = "prk_stranger-test-key"
	revokedKey  = "prk_revoked-test-key"

	aliceKeyID   = "7k2m9x4q"
	bobKeyID     = "8n3n0y5r"
	carolKeyID   = "9p4p1z6s"
	revokedKeyID = "6j1l8w3p"
)

// testKeyedConn stands for a relayed connection; its label keeps the pointers
// distinct.
type testKeyedConn struct {
	label string
}

// testKeyFile returns a users file with a valid key, a revoked key, a disabled
// user's key and another valid key.
func testKeyFile() *relayusers.File {
	return &relayusers.File{Users: []relayusers.User{
		{Name: "alice", Keys: []relayusers.Key{
			{ID: aliceKeyID, Hash: relayusers.HashKey(aliceKey)},
			{ID: revokedKeyID, Hash: relayusers.HashKey(revokedKey), Revoked: testRevokedTime()},
		}},
		{Name: "bob", Keys: []relayusers.Key{{ID: bobKeyID, Hash: relayusers.HashKey(bobKey)}}},
		{Name: "carol", Disabled: true, Keys: []relayusers.Key{{ID: carolKeyID, Hash: relayusers.HashKey(carolKey)}}},
	}}
}

// testRevokedTime returns the revocation time the test key file records.
func testRevokedTime() time.Time {
	return time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
}

// newTestKeyServer returns a server over the test key set for tests that
// authenticate legs directly.
func newTestKeyServer() *server {
	return &server{keys: newKeyState(testKeyFile().KeySet()), limits: newLimitState()}
}

// TestKeySetStates checks that KeySet holds every key with its state and that a
// revoked key of a disabled user is revoked.
func TestKeySetStates(t *testing.T) {
	file := testKeyFile()
	file.Users[2].Keys = append(file.Users[2].Keys,
		relayusers.Key{ID: "5h0k7v2n", Hash: relayusers.HashKey("prk_carol-revoked"), Revoked: testRevokedTime()})
	set := file.KeySet()
	if len(set) != 5 {
		t.Fatalf("KeySet() holds %d entries, want 5", len(set))
	}
	cases := []struct {
		key   string
		state relayusers.KeyState
	}{
		{aliceKey, relayusers.KeyValid},
		{revokedKey, relayusers.KeyRevoked},
		{bobKey, relayusers.KeyValid},
		{carolKey, relayusers.UserDisabled},
		{"prk_carol-revoked", relayusers.KeyRevoked},
	}
	for _, tc := range cases {
		owner, ok := set[keyHash(tc.key)]
		if !ok {
			t.Errorf("KeySet() has no entry for %q", tc.key)
			continue
		}
		if owner.State != tc.state {
			t.Errorf("KeySet()[%q].State = %v, want %v", tc.key, owner.State, tc.state)
		}
	}
}

// TestKeySetAuthenticate checks that a key in the set resolves to its user and
// key id and that the leg is returned by a later swap.
func TestKeySetAuthenticate(t *testing.T) {
	s := newTestKeyServer()
	l := &leg{}

	got, ok := s.authenticate(l, aliceKey)
	if !ok {
		t.Fatalf("authenticate(%q) did not resolve", aliceKey)
	}
	if want := keyHash(aliceKey); got.hash != want {
		t.Errorf("hash = %x, want %x", got.hash, want)
	}
	if got.owner != validOwner("alice", aliceKeyID) {
		t.Errorf("owner = %+v, want alice/%s", got.owner, aliceKeyID)
	}
	if l.key != got || !l.authenticated {
		t.Errorf("leg = %+v, want it recorded with the resolved key", l)
	}
	invalid := s.keys.swapKeySet(map[[32]byte]relayusers.KeyOwner{})
	if len(invalid) != 1 || invalid[0] != l {
		t.Fatalf("swap returned %v, want only the authenticated leg", invalid)
	}
}

// TestKeySetUnknownKey checks that an unknown key, a revoked key, a key of a
// disabled user and a key of a user outside the set do not resolve.
func TestKeySetUnknownKey(t *testing.T) {
	s := newTestKeyServer()
	for _, key := range []string{strangerKey, carolKey, revokedKey} {
		if _, ok := s.authenticate(&leg{}, key); ok {
			t.Errorf("authenticate(%q) resolved a key that is not valid", key)
		}
	}
	if invalid := s.keys.swapKeySet(map[[32]byte]relayusers.KeyOwner{}); len(invalid) != 0 {
		t.Errorf("swap returned %v, want nothing", invalid)
	}

	subset := &server{keys: newKeyState(map[[32]byte]relayusers.KeyOwner{
		keyHash(aliceKey): validOwner("alice", aliceKeyID),
	}), limits: newLimitState()}
	if _, ok := subset.authenticate(&leg{}, bobKey); ok {
		t.Errorf("authenticate(%q) resolved a key of a user outside the set", bobKey)
	}
}

// TestKeySetSwap checks that a swap returns the legs whose key the new set
// lacks or marks revoked and keeps those whose key is still valid.
func TestKeySetSwap(t *testing.T) {
	s := newTestKeyServer()
	aliceLeg, bobLeg := &leg{}, &leg{}
	if _, ok := s.authenticate(aliceLeg, aliceKey); !ok {
		t.Fatal("alice's key did not resolve")
	}
	if _, ok := s.authenticate(bobLeg, bobKey); !ok {
		t.Fatal("bob's key did not resolve")
	}

	next := map[[32]byte]relayusers.KeyOwner{
		keyHash(bobKey):   validOwner("bob", bobKeyID),
		keyHash(aliceKey): {User: "alice", KeyID: aliceKeyID, State: relayusers.KeyRevoked},
	}
	invalid := s.keys.swapKeySet(next)
	if len(invalid) != 1 || invalid[0] != aliceLeg {
		t.Fatalf("swap returned %v, want only the alice leg", invalid)
	}
	if invalid := s.keys.swapKeySet(next); len(invalid) != 0 {
		t.Errorf("second swap returned %v, want nothing", invalid)
	}
}

// TestKeySetTrackRelayed checks that a relayed connection is returned when
// either of its two keys leaves the valid set and kept while both remain.
func TestKeySetTrackRelayed(t *testing.T) {
	file := testKeyFile()
	st := newKeyState(file.KeySet())
	relayed := &testKeyedConn{label: "relayed"}
	dialer := keyedKey{hash: keyHash(aliceKey), owner: validOwner("alice", aliceKeyID)}
	target := keyedKey{hash: keyHash(bobKey), owner: validOwner("bob", bobKeyID)}
	st.mu.Lock()
	st.addLocked(relayed, dialer, target)
	st.mu.Unlock()

	if invalid := st.swapKeySet(file.KeySet()); len(invalid) != 0 {
		t.Fatalf("swap returned %v, want nothing while both keys hold", invalid)
	}
	next := map[[32]byte]relayusers.KeyOwner{target.hash: target.owner}
	invalid := st.swapKeySet(next)
	if len(invalid) != 1 || invalid[0] != relayed {
		t.Fatalf("swap returned %v, want the relayed connection", invalid)
	}
}

// TestKeySetForget checks that a connection forgotten before a swap is not
// returned by it.
func TestKeySetForget(t *testing.T) {
	s := newTestKeyServer()
	l := &leg{}
	if _, ok := s.authenticate(l, aliceKey); !ok {
		t.Fatal("alice's key did not resolve")
	}
	s.keys.forget(l)

	if invalid := s.keys.swapKeySet(map[[32]byte]relayusers.KeyOwner{}); len(invalid) != 0 {
		t.Errorf("swap returned %v after forget, want nothing", invalid)
	}
}

// TestKeySetConcurrentSwap checks that a leg authenticating while the key set
// is swapped either is returned by that swap or is refused by the new set.
func TestKeySetConcurrentSwap(t *testing.T) {
	old := testKeyFile().KeySet()
	next := map[[32]byte]relayusers.KeyOwner{}
	for i := 0; i < 200; i++ {
		s := &server{keys: newKeyState(old), limits: newLimitState()}
		l := &leg{}
		var (
			got     keyedKey
			ok      bool
			invalid []keyedConn
		)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			got, ok = s.authenticate(l, aliceKey)
		}()
		go func() {
			defer wg.Done()
			invalid = s.keys.swapKeySet(next)
		}()
		wg.Wait()

		if ok {
			if len(invalid) != 1 || invalid[0] != l {
				t.Fatalf("iteration %d: leg authenticated but swap returned %v", i, invalid)
			}
			if got.owner.User != "alice" {
				t.Fatalf("iteration %d: owner = %+v, want alice", i, got.owner)
			}
			continue
		}
		if len(invalid) != 0 {
			t.Fatalf("iteration %d: leg refused but swap returned %v", i, invalid)
		}
		if got != (keyedKey{}) {
			t.Fatalf("iteration %d: refused key returned %+v", i, got)
		}
	}
}

// recordingAdopter records the calls the users-file adoption makes on it and
// the source and file it was handed.
type recordingAdopter struct {
	calls  []string
	source relayserver.UserSource
	digest string
}

func (r *recordingAdopter) SetUsers(source relayserver.UserSource) (finish func()) {
	r.calls = append(r.calls, "SetUsers")
	r.source = source
	return func() { r.calls = append(r.calls, "finish") }
}

func (r *recordingAdopter) setUsers(f *relayusers.File) {
	r.calls = append(r.calls, "setUsers")
	r.digest = f.Digest
}

// TestRelayUserSourceLookup checks that the source gives the user, key id and
// state of a valid, a revoked and a disabled user's key, and not found for an
// unknown hash.
func TestRelayUserSourceLookup(t *testing.T) {
	src := newRelayUserSource(testKeyFile())
	cases := []struct {
		key  string
		want relayserver.KeyInfo
	}{
		{aliceKey, relayserver.KeyInfo{User: "alice", KeyID: aliceKeyID, State: relayserver.KeyValid}},
		{revokedKey, relayserver.KeyInfo{User: "alice", KeyID: revokedKeyID, State: relayserver.KeyRevoked}},
		{carolKey, relayserver.KeyInfo{User: "carol", KeyID: carolKeyID, State: relayserver.UserDisabled}},
	}
	for _, tc := range cases {
		got, ok := src.Lookup(keyHash(tc.key))
		if !ok {
			t.Errorf("Lookup(%q) did not find the key", tc.key)
			continue
		}
		if got != tc.want {
			t.Errorf("Lookup(%q) = %+v, want %+v", tc.key, got, tc.want)
		}
	}
	if _, ok := src.Lookup(keyHash(strangerKey)); ok {
		t.Errorf("Lookup(%q) found a key the file does not hold", strangerKey)
	}
}

// TestRelayUserSourceHasUser checks that a user whose keys are all revoked is
// still held and that an absent user is not.
func TestRelayUserSourceHasUser(t *testing.T) {
	f := testKeyFile()
	f.Users[0].Keys = []relayusers.Key{
		{ID: aliceKeyID, Hash: relayusers.HashKey(aliceKey), Revoked: testRevokedTime()},
	}
	src := newRelayUserSource(f)
	if !src.HasUser("alice") {
		t.Error("HasUser(alice) = false, want true while all of alice's keys are revoked")
	}
	if src.HasUser("stranger") {
		t.Error("HasUser(stranger) = true, want false for an absent user")
	}
}

// TestAdoptUsersFileOrder checks that the adoption calls SetUsers before it
// records the file and runs finish after, that it records the file's digest,
// and that the source it hands the engine holds the file's keys.
func TestAdoptUsersFileOrder(t *testing.T) {
	f := testKeyFile()
	f.Digest = "sha256:0123456789abcdef"
	var rec recordingAdopter
	adoptUsersFile(f, &rec)

	if want := []string{"SetUsers", "setUsers", "finish"}; !reflect.DeepEqual(rec.calls, want) {
		t.Fatalf("adoption calls = %v, want %v", rec.calls, want)
	}
	if rec.digest != f.Digest {
		t.Errorf("recorded digest = %q, want %q", rec.digest, f.Digest)
	}
	if rec.source == nil {
		t.Fatal("SetUsers was handed no source")
	}
	if _, ok := rec.source.Lookup(keyHash(aliceKey)); !ok {
		t.Error("the source handed to SetUsers does not hold alice's key")
	}
}

// TestRelayKeyStateRefusesAnUnknownState checks that a state the relay does not
// know is never mapped to valid.
func TestRelayKeyStateRefusesAnUnknownState(t *testing.T) {
	for _, state := range []relayusers.KeyState{relayusers.KeyState(0), relayusers.KeyState(99)} {
		if got := relayKeyState(state); got == relayserver.KeyValid {
			t.Errorf("relayKeyState(%d) = KeyValid, want a refusal", state)
		}
	}
}
