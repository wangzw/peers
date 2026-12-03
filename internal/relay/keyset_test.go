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

// testKeyedConn stands for a leg or relayed connection; its label keeps the
// pointers distinct.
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

// TestKeySetAuthenticate checks that a key in the set resolves to its user and
// key id and that the leg is returned by a later swap.
func TestKeySetAuthenticate(t *testing.T) {
	st := newKeyState(testKeyFile().KeySet())
	conn := &testKeyedConn{label: "alice leg"}

	got, ok := st.authenticate(aliceKey, conn)
	if !ok {
		t.Fatalf("authenticate(%q) did not resolve", aliceKey)
	}
	if want := relayusers.HashKey(aliceKey); got.hash != want {
		t.Errorf("hash = %q, want %q", got.hash, want)
	}
	if got.owner.User != "alice" || got.owner.KeyID != aliceKeyID {
		t.Errorf("owner = %+v, want alice/%s", got.owner, aliceKeyID)
	}
	invalid := st.swapKeySet(map[string]relayusers.KeyOwner{})
	if len(invalid) != 1 || invalid[0] != conn {
		t.Fatalf("swap returned %v, want only the authenticated leg", invalid)
	}
}

// TestKeySetUnknownKey checks that an unknown key, a key of a disabled user
// and a key of a user outside the set do not resolve and register no leg.
func TestKeySetUnknownKey(t *testing.T) {
	st := newKeyState(testKeyFile().KeySet())
	for _, key := range []string{strangerKey, carolKey} {
		if _, ok := st.authenticate(key, &testKeyedConn{label: key}); ok {
			t.Errorf("authenticate(%q) resolved a key that is not in the set", key)
		}
	}
	if invalid := st.swapKeySet(map[string]relayusers.KeyOwner{}); len(invalid) != 0 {
		t.Errorf("swap returned %v, want nothing", invalid)
	}

	subset := newKeyState(map[string]relayusers.KeyOwner{
		relayusers.HashKey(aliceKey): {User: "alice", KeyID: aliceKeyID},
	})
	if _, ok := subset.authenticate(bobKey, &testKeyedConn{label: "bob"}); ok {
		t.Errorf("authenticate(%q) resolved a key of a user outside the set", bobKey)
	}
}

// TestKeySetSwap checks that a swap returns the legs whose key the new set
// lacks and keeps those whose key it holds.
func TestKeySetSwap(t *testing.T) {
	st := newKeyState(testKeyFile().KeySet())
	aliceConn := &testKeyedConn{label: "alice"}
	bobConn := &testKeyedConn{label: "bob"}
	if _, ok := st.authenticate(aliceKey, aliceConn); !ok {
		t.Fatal("alice's key did not resolve")
	}
	if _, ok := st.authenticate(bobKey, bobConn); !ok {
		t.Fatal("bob's key did not resolve")
	}

	next := map[string]relayusers.KeyOwner{
		relayusers.HashKey(bobKey): {User: "bob", KeyID: bobKeyID},
	}
	invalid := st.swapKeySet(next)
	if len(invalid) != 1 || invalid[0] != aliceConn {
		t.Fatalf("swap returned %v, want only the alice leg", invalid)
	}
	if invalid := st.swapKeySet(next); len(invalid) != 0 {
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
	st.track(relayed, dialer, target)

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
	st := newKeyState(testKeyFile().KeySet())
	conn := &testKeyedConn{label: "gone"}
	if _, ok := st.authenticate(aliceKey, conn); !ok {
		t.Fatal("alice's key did not resolve")
	}
	st.forget(conn)

	if invalid := st.swapKeySet(map[string]relayusers.KeyOwner{}); len(invalid) != 0 {
		t.Errorf("swap returned %v after forget, want nothing", invalid)
	}
}

// TestKeySetConcurrentSwap checks that a leg authenticating while the key set
// is swapped either is returned by that swap or is refused by the new set.
func TestKeySetConcurrentSwap(t *testing.T) {
	old := testKeyFile().KeySet()
	next := map[string]relayusers.KeyOwner{}
	for i := 0; i < 200; i++ {
		st := newKeyState(old)
		conn := &testKeyedConn{label: "racing"}
		var (
			got     keyedKey
			ok      bool
			invalid []keyedConn
		)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			got, ok = st.authenticate(aliceKey, conn)
		}()
		go func() {
			defer wg.Done()
			invalid = st.swapKeySet(next)
		}()
		wg.Wait()

		if ok {
			if len(invalid) != 1 || invalid[0] != conn {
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
