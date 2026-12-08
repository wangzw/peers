package relay

import (
	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
)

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
