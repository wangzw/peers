package relay

import (
	"sync"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// keyedKey is one relay key a connection authenticated with: the key's stored
// hash and the relay user and key id it resolved to.
type keyedKey struct {
	hash  string
	owner relayusers.KeyOwner
}

// keyedConn is a leg or relayed connection tracked by the key state so that a
// key set swap can return it.
type keyedConn any

// keyedEntry is one tracked connection with the keys it authenticated with. A
// relayed connection has two.
type keyedEntry struct {
	conn keyedConn
	keys []keyedKey
}

// keyState is the relay's key set and the connections authenticated under it,
// guarded by one mutex. The server embeds it in the state it shares with the
// registration table and the counters.
type keyState struct {
	mu    sync.Mutex
	keys  map[string]relayusers.KeyOwner
	conns map[keyedConn]keyedEntry
}

// newKeyState returns a key state over keys. keys is not copied and must not
// be modified afterwards.
func newKeyState(keys map[string]relayusers.KeyOwner) *keyState {
	return &keyState{keys: keys, conns: make(map[keyedConn]keyedEntry)}
}

// authenticate hashes key, looks it up in the current key set and, when it is
// found, records conn in the same critical section so that a concurrent swap
// cannot miss it.
func (s *keyState) authenticate(key string, conn keyedConn) (keyedKey, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kk, ok := s.lookupLocked(key)
	if !ok {
		return keyedKey{}, false
	}
	s.addLocked(conn, kk)
	return kk, true
}

// lookupLocked returns the owner of key's hash in the current key set. The
// caller holds the state mutex.
func (s *keyState) lookupLocked(key string) (keyedKey, bool) {
	kk := keyedKey{hash: relayusers.HashKey(key)}
	owner, ok := s.keys[kk.hash]
	if !ok {
		return keyedKey{}, false
	}
	kk.owner = owner
	return kk, true
}

// addLocked records conn with the keys it authenticated with. The caller holds
// the state mutex.
func (s *keyState) addLocked(conn keyedConn, keys ...keyedKey) {
	s.conns[conn] = keyedEntry{conn: conn, keys: keys}
}

// track records conn with the keys it authenticated with, for a relayed
// connection whose two legs were authenticated separately.
func (s *keyState) track(conn keyedConn, keys ...keyedKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addLocked(conn, keys...)
}

// forget removes conn from the state, for a connection that closed without a
// swap returning it.
func (s *keyState) forget(conn keyedConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgetLocked(conn)
}

// forgetLocked is forget for a caller that holds the state mutex.
func (s *keyState) forgetLocked(conn keyedConn) {
	delete(s.conns, conn)
}

// swapKeySet installs next and returns, in one critical section, the legs and
// relayed connections one of whose keys next does not hold. Returned
// connections are no longer tracked; the caller closes them outside the mutex.
// next is not copied and must not be modified afterwards.
func (s *keyState) swapKeySet(next map[string]relayusers.KeyOwner) []keyedConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = next
	var invalid []keyedConn
	for conn, e := range s.conns {
		if e.allPresent(next) {
			continue
		}
		invalid = append(invalid, conn)
		delete(s.conns, conn)
	}
	return invalid
}

func (e keyedEntry) allPresent(next map[string]relayusers.KeyOwner) bool {
	for _, k := range e.keys {
		if _, ok := next[k.hash]; !ok {
			return false
		}
	}
	return true
}
