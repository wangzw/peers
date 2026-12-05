package relayserver

// UserSource supplies the relay users and keys the engine authenticates
// against. The program owns the file behind it and may replace it while the
// engine runs.
type UserSource interface {
	// Lookup returns the key with the given SHA-256 hash and the state of its
	// relay user. A key the source does not hold is not found.
	Lookup(hash [32]byte) (KeyInfo, bool)
	// HasUser reports whether the source holds the relay user, whatever the
	// state of its keys.
	HasUser(user string) bool
}

// KeyInfo is what a UserSource reports about one key.
type KeyInfo struct {
	// User is the relay user the key belongs to.
	User string
	// KeyID is the key's id.
	KeyID string
	// State is the state of the key and its relay user.
	State KeyState
}

// KeyState is the state of a relay API key.
type KeyState int

const (
	// KeyValid is a key the relay accepts.
	KeyValid KeyState = iota + 1
	// KeyRevoked is a key the relay marks revoked.
	KeyRevoked
	// UserDisabled is a valid key of a disabled relay user.
	UserDisabled
)
