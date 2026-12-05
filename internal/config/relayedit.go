package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// errRelayEditorNotImplemented is the declaration's stand-in body; the
// behaviour follows in the next commit.
var errRelayEditorNotImplemented = errors.New("config: the relay entry editor is not implemented")

// The editor's seams. Tests replace them to state the caller's account, to make
// giving the replacement file its owner and group fail, and to change the file
// between the read and the rename; production never replaces them.
var (
	editorEUID         = os.Geteuid
	editorChown        = func(f *os.File, uid, gid int) error { return f.Chown(uid, gid) }
	editorBeforeRename = func() {}
)

// RelayEntries is the relay section of one configuration file, as
// ReadRelayEntries reads it and EditRelayEntries hands to its edit callback. It
// is opaque and keeps the file order of the entries.
type RelayEntries struct {
	path    string
	raw     []byte
	doc     configDocument
	entries []RelayEntry
}

// RelayChange is one change to a relay entry; a nil field keeps the value.
type RelayChange struct {
	Address         *string
	APIKey          *string
	Register        *bool
	TrustSelfSigned *bool
}

// KeepOwnerError reports that EditRelayEntries cannot give the replacement file
// the original owner, group and permission bits.
type KeepOwnerError struct {
	Path  string
	Owner string
	Group string
	Mode  fs.FileMode
}

// Error names the file, its owner, group and mode.
func (e *KeepOwnerError) Error() string {
	return fmt.Sprintf("%s is owned by %s:%s with mode %04o, which cannot be kept when the file is replaced", e.Path, e.Owner, e.Group, e.Mode.Perm())
}

// ReadRelayEntries reads the relay entries of the configuration file at path
// without writing it.
func ReadRelayEntries(path string) (*RelayEntries, error) {
	return nil, errRelayEditorNotImplemented
}

// EditRelayEntries applies edit to the relay entries of the configuration file
// at path and returns the digest of the bytes now in the file.
func EditRelayEntries(path string, edit func(*RelayEntries) error) (digest string, err error) {
	return "", errRelayEditorNotImplemented
}

// Entries returns the entries in file order, API keys included.
func (r *RelayEntries) Entries() []RelayEntry { return nil }

// ObsoleteFields returns the configuration keys of the no-longer-used fields
// the entry named name carries in the file.
func (r *RelayEntries) ObsoleteFields(name string) []string { return nil }

// Add appends entry e to the relays section.
func (r *RelayEntries) Add(e RelayEntry) error {
	return errRelayEditorNotImplemented
}

// Change changes the fields c names on the entry called name.
func (r *RelayEntries) Change(name string, c RelayChange) error {
	return errRelayEditorNotImplemented
}

// Remove removes the entry called name.
func (r *RelayEntries) Remove(name string) error {
	return errRelayEditorNotImplemented
}

// ValidRelayAPIKey reports whether key has the form of a relay API key.
func ValidRelayAPIKey(key string) bool { return false }

// FilePath returns the configuration file a Broker of the mode uses for the
// calling account.
func FilePath(mode Mode) (string, error) {
	return "", errRelayEditorNotImplemented
}
