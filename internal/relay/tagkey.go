package relay

import "errors"

// loadOrCreateTagKey returns the relay's dialer tag key from
// <dir>/dialer-tag.key, generating and writing a new 32-byte key when the file
// does not exist. A path that is not a regular file of 32 bytes returns an
// error naming it and is left in place.
func loadOrCreateTagKey(dir string) ([32]byte, error) {
	var key [32]byte
	return key, errors.New("not implemented")
}
