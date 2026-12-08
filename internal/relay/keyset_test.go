package relay

import (
	"crypto/sha256"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
)

// The test keys must have the form relayproto.ValidAPIKey accepts, because the
// engine refuses a presented key of the wrong form before it hashes it.
var (
	aliceKey    = "prk_" + strings.Repeat("a", 52)
	bobKey      = "prk_" + strings.Repeat("b", 52)
	carolKey    = "prk_" + strings.Repeat("c", 52)
	strangerKey = "prk_" + strings.Repeat("d", 52)
	revokedKey  = "prk_" + strings.Repeat("e", 52)
)

const (
	aliceKeyID   = "7k2m9x4q"
	bobKeyID     = "8n3n0y5r"
	carolKeyID   = "9p4p1z6s"
	revokedKeyID = "6j1l8w3p"
)

// keyHash returns the SHA-256 of a key text, which is what a key set is keyed
// by.
func keyHash(key string) [32]byte { return sha256.Sum256([]byte(key)) }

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
