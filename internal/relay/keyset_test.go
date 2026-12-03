package relay

import (
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

const (
	aliceKey    = "prk_alice-test-key"
	bobKey      = "prk_bob-test-key"
	carolKey    = "prk_carol-test-key"
	strangerKey = "prk_stranger-test-key"

	aliceKeyID = "7k2m9x4q"
	bobKeyID   = "8n3n0y5r"
	carolKeyID = "9p4p1z6s"
)

// testKeyedConn stands for a relayed connection; its label keeps the pointers
// distinct.
type testKeyedConn struct {
	label string
}

func testKeyFile() *relayusers.File {
	return &relayusers.File{Users: []relayusers.User{
		{Name: "alice", Keys: []relayusers.Key{{ID: aliceKeyID, Hash: relayusers.HashKey(aliceKey)}}},
		{Name: "bob", Keys: []relayusers.Key{{ID: bobKeyID, Hash: relayusers.HashKey(bobKey)}}},
		{Name: "carol", Disabled: true, Keys: []relayusers.Key{{ID: carolKeyID, Hash: relayusers.HashKey(carolKey)}}},
	}}
}

// newTestKeyServer returns a server over the test key set for tests that
// authenticate legs directly.
func newTestKeyServer() *server {
	return &server{keys: newKeyState(testKeyFile().KeySet()), limits: newLimitState()}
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
	if want := relayusers.HashKey(aliceKey); got.hash != want {
		t.Errorf("hash = %q, want %q", got.hash, want)
	}
	if got.owner.User != "alice" || got.owner.KeyID != aliceKeyID {
		t.Errorf("owner = %+v, want alice/%s", got.owner, aliceKeyID)
	}
	if l.key != got || !l.authenticated {
		t.Errorf("leg = %+v, want it recorded with the resolved key", l)
	}
	invalid := s.keys.swapKeySet(map[string]relayusers.KeyOwner{})
	if len(invalid) != 1 || invalid[0] != l {
		t.Fatalf("swap returned %v, want only the authenticated leg", invalid)
	}
}

// TestKeySetUnknownKey checks that an unknown key, a key of a disabled user
// and a key of a user outside the set do not resolve and register no leg.
func TestKeySetUnknownKey(t *testing.T) {
	s := newTestKeyServer()
	for _, key := range []string{strangerKey, carolKey} {
		if _, ok := s.authenticate(&leg{}, key); ok {
			t.Errorf("authenticate(%q) resolved a key that is not in the set", key)
		}
	}
	if invalid := s.keys.swapKeySet(map[string]relayusers.KeyOwner{}); len(invalid) != 0 {
		t.Errorf("swap returned %v, want nothing", invalid)
	}

	subset := &server{keys: newKeyState(map[string]relayusers.KeyOwner{
		relayusers.HashKey(aliceKey): {User: "alice", KeyID: aliceKeyID},
	}), limits: newLimitState()}
	if _, ok := subset.authenticate(&leg{}, bobKey); ok {
		t.Errorf("authenticate(%q) resolved a key of a user outside the set", bobKey)
	}
}

// TestKeySetSwap checks that a swap returns the legs whose key the new set
// lacks and keeps those whose key it holds.
func TestKeySetSwap(t *testing.T) {
	s := newTestKeyServer()
	aliceLeg, bobLeg := &leg{}, &leg{}
	if _, ok := s.authenticate(aliceLeg, aliceKey); !ok {
		t.Fatal("alice's key did not resolve")
	}
	if _, ok := s.authenticate(bobLeg, bobKey); !ok {
		t.Fatal("bob's key did not resolve")
	}

	next := map[string]relayusers.KeyOwner{
		relayusers.HashKey(bobKey): {User: "bob", KeyID: bobKeyID},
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
// either of its two keys leaves the set and kept while both remain.
func TestKeySetTrackRelayed(t *testing.T) {
	file := testKeyFile()
	st := newKeyState(file.KeySet())
	relayed := &testKeyedConn{label: "relayed"}
	dialer := keyedKey{hash: relayusers.HashKey(aliceKey), owner: relayusers.KeyOwner{User: "alice", KeyID: aliceKeyID}}
	target := keyedKey{hash: relayusers.HashKey(bobKey), owner: relayusers.KeyOwner{User: "bob", KeyID: bobKeyID}}
	st.mu.Lock()
	st.addLocked(relayed, dialer, target)
	st.mu.Unlock()

	if invalid := st.swapKeySet(file.KeySet()); len(invalid) != 0 {
		t.Fatalf("swap returned %v, want nothing while both keys hold", invalid)
	}
	next := map[string]relayusers.KeyOwner{target.hash: target.owner}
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

	if invalid := s.keys.swapKeySet(map[string]relayusers.KeyOwner{}); len(invalid) != 0 {
		t.Errorf("swap returned %v after forget, want nothing", invalid)
	}
}

// TestKeySetConcurrentSwap checks that a leg authenticating while the key set
// is swapped either is returned by that swap or is refused by the new set.
func TestKeySetConcurrentSwap(t *testing.T) {
	old := testKeyFile().KeySet()
	next := map[string]relayusers.KeyOwner{}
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
