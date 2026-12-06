package relay

import (
	"crypto/sha256"
	"sync"

	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/relayserver"
)

// keyedKey is one relay key a connection authenticated with: the SHA-256 of the
// key text and the relay user and key id it resolved to.
type keyedKey struct {
	hash  [32]byte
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
	keys  map[[32]byte]relayusers.KeyOwner
	conns map[keyedConn]keyedEntry
}

// newKeyState returns a key state over keys. keys is not copied and must not
// be modified afterwards.
func newKeyState(keys map[[32]byte]relayusers.KeyOwner) *keyState {
	return &keyState{keys: keys, conns: make(map[keyedConn]keyedEntry)}
}

// lookupLocked returns the owner of key's hash in the current key set when the
// key is valid. The caller holds the state mutex.
func (s *keyState) lookupLocked(key string) (keyedKey, bool) {
	kk := keyedKey{hash: sha256.Sum256([]byte(key))}
	owner, ok := s.keys[kk.hash]
	if !ok || owner.State != relayusers.KeyValid {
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
// relayed connections one of whose keys next does not hold as valid. Returned
// connections are no longer tracked; the caller closes them outside the mutex.
// next is not copied and must not be modified afterwards.
func (s *keyState) swapKeySet(next map[[32]byte]relayusers.KeyOwner) []keyedConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = next
	var invalid []keyedConn
	for conn, e := range s.conns {
		if e.allValid(next) {
			continue
		}
		invalid = append(invalid, conn)
		delete(s.conns, conn)
	}
	return invalid
}

func (e keyedEntry) allValid(next map[[32]byte]relayusers.KeyOwner) bool {
	for _, k := range e.keys {
		owner, ok := next[k.hash]
		if !ok || owner.State != relayusers.KeyValid {
			return false
		}
	}
	return true
}

// relayUserSource is the engine's UserSource over one users and keys file. Its
// keys map holds the state of every key the file holds; its users map holds
// every name the file names, whatever the state of that user's keys.
type relayUserSource struct {
	keys  map[[32]byte]relayserver.KeyInfo
	users map[string]struct{}
}

func newRelayUserSource(f *relayusers.File) *relayUserSource {
	set := f.KeySet()
	keys := make(map[[32]byte]relayserver.KeyInfo, len(set))
	for hash, owner := range set {
		keys[hash] = relayserver.KeyInfo{
			User:  owner.User,
			KeyID: owner.KeyID,
			State: relayKeyState(owner.State),
		}
	}
	users := make(map[string]struct{}, len(f.Users))
	for _, u := range f.Users {
		users[u.Name] = struct{}{}
	}
	return &relayUserSource{keys: keys, users: users}
}

func relayKeyState(state relayusers.KeyState) relayserver.KeyState {
	switch state {
	case relayusers.KeyValid:
		return relayserver.KeyValid
	case relayusers.KeyRevoked:
		return relayserver.KeyRevoked
	case relayusers.UserDisabled:
		return relayserver.UserDisabled
	default:
		// A state the relay does not know is never valid: the engine refuses a
		// key whose state it does not recognize.
		return relayserver.KeyState(0)
	}
}

func (s *relayUserSource) Lookup(hash [32]byte) (relayserver.KeyInfo, bool) {
	info, ok := s.keys[hash]
	return info, ok
}

func (s *relayUserSource) HasUser(user string) bool {
	_, ok := s.users[user]
	return ok
}

// usersAdopter is what adopting a users and keys file needs from the relay
// program: the engine's SetUsers and the program's record of the adopted file.
type usersAdopter interface {
	// SetUsers adopts source in the engine and returns the function that ends
	// what depends on a key the source no longer holds.
	SetUsers(source relayserver.UserSource) (finish func())
	// setUsers records f as the adopted file, whose digest the status writer
	// reports.
	setUsers(f *relayusers.File)
}

// adoptUsersFile adopts f as the engine's user source: SetUsers, then the
// record of f, then finish. The record must follow SetUsers so the status
// record never names a digest the engine does not authenticate against.
func adoptUsersFile(f *relayusers.File, adopter usersAdopter) {
	finish := adopter.SetUsers(newRelayUserSource(f))
	adopter.setUsers(f)
	if finish != nil {
		finish()
	}
}
