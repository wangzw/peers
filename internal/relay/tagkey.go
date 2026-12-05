package relay

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

const (
	// tagKeyName is the dialer tag key's file name in the data directory.
	tagKeyName = "dialer-tag.key"
	// tagKeySize is the length in bytes of the dialer tag key.
	tagKeySize = 32
)

// loadOrCreateTagKey returns the relay's dialer tag key from
// <dir>/dialer-tag.key, generating and writing a new 32-byte key when the file
// does not exist. A path that is not a regular file of 32 bytes returns an
// error naming it and is left in place.
func loadOrCreateTagKey(dir string) ([32]byte, error) {
	var key [32]byte
	removeTempFiles(dir, tagKeyName)
	path := filepath.Join(dir, tagKeyName)
	data, err := readTagKey(path)
	switch {
	case err == nil:
		copy(key[:], data)
		return key, nil
	case !errors.Is(err, fs.ErrNotExist):
		return key, err
	}
	if _, err := rand.Read(key[:]); err != nil {
		return key, fmt.Errorf("cannot generate %s: %w", path, err)
	}
	if err := writeFileAtomic(path, key[:]); err != nil {
		return key, err
	}
	return key, nil
}

// readTagKey reads the 32-byte key at path without following a symbolic link.
func readTagKey(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, invalidTagKey(path)
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != tagKeySize {
		return nil, invalidTagKey(path)
	}
	data := make([]byte, tagKeySize)
	if _, err := io.ReadFull(f, data); err != nil {
		return nil, invalidTagKey(path)
	}
	return data, nil
}

// invalidTagKey returns the refusal of a dialer tag key path.
func invalidTagKey(path string) error {
	return fmt.Errorf("%s is not a dialer tag key of 32 bytes; remove it to have the relay generate a new key, which changes every dialer tag", path)
}
