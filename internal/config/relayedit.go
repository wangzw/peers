package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// The editor's seams. Tests replace them to state the caller's account, to make
// giving the replacement file its owner and group fail, to change the file
// between the read and the rename or before a missing file is created, and to
// make removing the temporary link fail; production never replaces them.
var (
	editorEUID         = os.Geteuid
	editorChown        = func(f *os.File, uid, gid int) error { return f.Chown(uid, gid) }
	editorBeforeRename = func() {}
	editorBeforeCreate = func() {}
	editorSyncDir      = syncEditorDir
	removeRelayFile    = os.Remove
)

// RelayFiles names the files a relay entry command works with: the relays file
// it reads and edits, and the configuration file whose owner, group and mode a
// newly created relays file copies. KeyByVariableOnly is set for a persistence
// directory: an Add or Change that would leave the entry with api_key fails
// with ErrStoredRelayKey and writes nothing.
type RelayFiles struct {
	ConfigFile        string
	RelaysFile        string
	KeyByVariableOnly bool
}

// RelayEntries is the relay section of one relays file, as ReadRelayEntries
// reads it and EditRelayEntries hands to its edit callback. It is opaque and
// keeps the file order of the entries.
type RelayEntries struct {
	path              string
	raw               []byte
	doc               configDocument
	entries           []RelayEntry
	keyByVariableOnly bool
}

// RelayChange is one change to a relay entry; a nil field keeps the value.
// Setting APIKey removes api_key_env and setting APIKeyEnv removes api_key.
type RelayChange struct {
	Address         *string
	APIKey          *string
	APIKeyEnv       *string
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

// relayEntryExistsError reports Add of a name an entry already has.
type relayEntryExistsError struct {
	name string
	path string
}

func (e *relayEntryExistsError) Error() string {
	return fmt.Sprintf("relay entry %q already exists in %s; change it with peers relay change %s", e.name, e.path, e.name)
}

func (e *relayEntryExistsError) Unwrap() error { return ErrRelayEntryExists }

// ReadRelayEntries reads the relay entries of f.RelaysFile without writing it.
// A missing file reads as no entry; the configuration file is not read.
func ReadRelayEntries(f RelayFiles) (*RelayEntries, error) {
	data, _, err := readRelayFile(f.RelaysFile)
	if err != nil {
		return nil, err
	}
	return newRelayEntries(f.RelaysFile, data, f.KeyByVariableOnly)
}

func newRelayEntries(path string, data []byte, keyByVariableOnly bool) (*RelayEntries, error) {
	doc, err := parseRelaysDocument(data)
	if err != nil {
		return nil, err
	}
	return &RelayEntries{
		path:              path,
		raw:               data,
		doc:               doc,
		entries:           copyRelays(doc.relays),
		keyByVariableOnly: keyByVariableOnly,
	}, nil
}

// storedRelayKeyError reports an edit that a persistence directory's
// KeyByVariableOnly rule refuses. It matches ErrStoredRelayKey and
// ErrInvalidValue.
type storedRelayKeyError struct {
	text string
}

func (e *storedRelayKeyError) Error() string { return e.text }

func (e *storedRelayKeyError) Unwrap() []error { return []error{ErrStoredRelayKey, ErrInvalidValue} }

// wouldStoreRelayKeyError reports an add or change that would leave the entry
// with api_key in a KeyByVariableOnly file.
func wouldStoreRelayKeyError(verb, name, address, path string) error {
	dir := filepath.Dir(path)
	var command string
	if verb == "add" {
		if address == "" {
			address = "<host:port>"
		}
		command = fmt.Sprintf("peers relay add %s --address %s --dir %s --key-env <variable>", name, address, dir)
	} else {
		command = fmt.Sprintf("peers relay change %s --dir %s --key-env <variable>", name, dir)
	}
	return &storedRelayKeyError{text: fmt.Sprintf(
		"relay entry %q in %s would store api_key: %s; give it api_key_env naming the variable that holds the key with %s",
		name, path, ErrStoredRelayKey.Error(), command)}
}

// blockedByStoredRelayKeyError reports an edit refused because the entry named
// name still stores api_key in a KeyByVariableOnly file.
func blockedByStoredRelayKeyError(name, path string) error {
	dir := filepath.Dir(path)
	return &storedRelayKeyError{text: fmt.Sprintf(
		"relay entry %q in %s stores its relay API key: %s; change it with peers relay change %s --dir %s --key-env <variable> or remove it with peers relay remove %s --dir %s",
		name, path, ErrStoredRelayKey.Error(), name, dir, name, dir)}
}

// firstStoredRelayKey returns the first entry of entries that stores api_key.
func firstStoredRelayKey(entries []RelayEntry) (RelayEntry, bool) {
	for _, entry := range entries {
		if entry.APIKey != "" {
			return entry, true
		}
	}
	return RelayEntry{}, false
}

// relayEntryNamedIn returns the entry of entries called name.
func relayEntryNamedIn(entries []RelayEntry, name string) (RelayEntry, bool) {
	for _, entry := range entries {
		if entry.Name == name {
			return entry, true
		}
	}
	return RelayEntry{}, false
}

// readRelayFile reads path without following a symbolic link. A missing file
// returns nil data and nil info.
func readRelayFile(path string) ([]byte, os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, nil, symlinkRefusal(path)
	}
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	data, err := readEditorBytes(f)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read %s: %w", path, err)
	}
	finfo, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	return data, finfo, nil
}

func readEditorBytes(f *os.File) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(f, maxConfigFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxConfigFileBytes {
		return nil, errors.New("the file is larger than 1 MiB")
	}
	return data, nil
}

func symlinkRefusal(path string) error {
	return fmt.Errorf("%s is a symbolic link; peers relay changes only a regular file", path)
}

// EditRelayEntries applies edit to the relay entries of f.RelaysFile and
// returns the digest, in ConfigDigest's form, of the bytes now in the file. A
// missing file is created when the edit adds an entry, with f.ConfigFile's
// owner, group and mode, or 0600 and the caller as owner when that file is
// missing. When the bytes are in the file but a later step fails, such as the
// directory sync, it returns their digest together with the error, so a caller
// can report the write it did make.
func EditRelayEntries(f RelayFiles, edit func(*RelayEntries) error) (digest string, err error) {
	path := f.RelaysFile
	info, err := os.Lstat(path)
	missing := false
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		missing = true
	} else if info.Mode()&os.ModeSymlink != 0 {
		return "", symlinkRefusal(path)
	}

	var data []byte
	if !missing {
		f, openErr := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0)
		if openErr != nil {
			return "", fmt.Errorf("cannot open %s: %w", path, openErr)
		}
		defer func() { _ = f.Close() }()
		finfo, statErr := f.Stat()
		if statErr != nil {
			return "", statErr
		}
		if !finfo.Mode().IsRegular() {
			return "", fmt.Errorf("%s is not a regular file", path)
		}
		info = finfo
		data, err = readEditorBytes(f)
		if err != nil {
			return "", fmt.Errorf("cannot read %s: %w", path, err)
		}
	}

	entries, err := newRelayEntries(path, data, f.KeyByVariableOnly)
	if err != nil {
		return "", err
	}
	if err := edit(entries); err != nil {
		return "", err
	}
	next := entries.raw
	if _, err := validateRelayBytes(next); err != nil {
		return "", err
	}
	if bytes.Equal(next, data) {
		return digestString(next), nil
	}
	digest = digestString(next)
	if missing {
		written, err := createRelayFile(path, f.ConfigFile, next)
		if err != nil {
			if written {
				return digest, err
			}
			return "", err
		}
	} else {
		written, err := replaceRelayFile(path, data, info, next)
		if err != nil {
			if written {
				return digest, err
			}
			return "", err
		}
	}
	return digest, nil
}

// encodeRelayDocument encodes a document whose relay nodes were just edited.
// The document's cached relay list is stale, so this skips doc.bytes()'s check
// against it; the result is parsed and checked separately.
func encodeRelayDocument(doc *configDocument) ([]byte, error) {
	if doc.root == nil {
		*doc = emptyDocument()
	}
	var buf bytes.Buffer
	if doc.headComment != "" {
		buf.WriteString(strings.TrimRight(doc.headComment, "\n"))
		buf.WriteString("\n")
	}
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc.document); err != nil {
		return nil, fmt.Errorf("%w: cannot encode config file: %v", ErrFileWrite, err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("%w: cannot encode config file: %v", ErrFileWrite, err)
	}
	out := buf.Bytes()
	if len(out) == 0 || out[len(out)-1] != '\n' {
		out = append(out, '\n')
	}
	return out, nil
}

func validateRelayBytes(data []byte) (configDocument, error) {
	return parseRelaysDocument(data)
}

// apply runs fn on a fresh parse of the entries' bytes, validates the result
// and adopts it only when it changed.
func (r *RelayEntries) apply(fn func(*configDocument) error) error {
	doc, err := parseRelaysDocument(r.raw)
	if err != nil {
		return err
	}
	beforeEntries := copyRelays(doc.relays)
	beforeObsolete := copyStrings(doc.relaysObsolete)
	if err := fn(&doc); err != nil {
		return err
	}
	doc.raw = nil
	after, err := encodeRelayDocument(&doc)
	if err != nil {
		return err
	}
	next, err := validateRelayBytes(after)
	if err != nil {
		return err
	}
	if relaysEqual(beforeEntries, next.relays) && stringsEqual(beforeObsolete, next.relaysObsolete) {
		return nil
	}
	r.raw = after
	r.doc = next
	r.entries = copyRelays(next.relays)
	return nil
}

// Entries returns the entries in file order, API keys included.
func (r *RelayEntries) Entries() []RelayEntry { return copyRelays(r.entries) }

// ObsoleteFields returns the configuration keys of the no-longer-used fields
// the entry named name carries in the file: relays.<name>.fingerprint today.
func (r *RelayEntries) ObsoleteFields(name string) []string {
	_, entry, ok := findRelayEntryNode(r.doc.root, name)
	if !ok {
		return nil
	}
	var out []string
	for i := 0; i+1 < len(entry.Content); i += 2 {
		k := resolveAliasNode(entry.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && k.Value == obsoleteRelayField {
			out = append(out, "relays."+name+"."+obsoleteRelayField)
		}
	}
	return out
}

// Add appends entry e to the relays section with its address in canonical form,
// its API key or api_key_env name, and the two controls.
func (r *RelayEntries) Add(e RelayEntry) error {
	return r.apply(func(doc *configDocument) error {
		if _, _, ok := findRelayEntryNode(doc.root, e.Name); ok {
			return &relayEntryExistsError{name: e.Name, path: r.path}
		}
		if e.APIKey != "" && e.APIKeyEnv != "" {
			return wrapInvalid("relays."+e.Name, "the entry has both api_key and api_key_env; give exactly one")
		}
		if r.keyByVariableOnly {
			if stored, ok := firstStoredRelayKey(doc.relays); ok {
				return blockedByStoredRelayKeyError(stored.Name, r.path)
			}
			if e.APIKey != "" {
				return wouldStoreRelayKeyError("add", e.Name, e.Address, r.path)
			}
		}
		canonical, err := relayaddr.CanonicalInput(e.Address)
		if err != nil {
			return wrapInvalid("relays."+e.Name+".address", err.Error())
		}
		section, ok := relaySectionForAdd(doc.root)
		if !ok {
			return wrapInvalid("relays", "must be a YAML mapping")
		}
		entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		appendRelayField(entry, e.Name, "address", stringValue(canonical))
		if e.APIKeyEnv != "" {
			appendRelayField(entry, e.Name, "api_key_env", stringValue(e.APIKeyEnv))
		} else {
			appendRelayField(entry, e.Name, "api_key", secretValue(e.APIKey))
		}
		appendRelayField(entry, e.Name, "register", boolValue(e.Register))
		appendRelayField(entry, e.Name, "trust_self_signed", boolValue(e.TrustSelfSigned))
		key := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: e.Name}
		section.Content = append(section.Content, key, entry)
		return nil
	})
}

// Change changes the fields c names on the entry called name and removes every
// obsolete field of that entry.
func (r *RelayEntries) Change(name string, c RelayChange) error {
	return r.apply(func(doc *configDocument) error {
		_, entry, ok := findRelayEntryNode(doc.root, name)
		if !ok {
			return &unknownRelayError{name: name, path: r.path}
		}
		if c.APIKey != nil && c.APIKeyEnv != nil {
			return wrapInvalid("relays."+name, "cannot set both api_key and api_key_env; give exactly one")
		}
		if r.keyByVariableOnly {
			stored, hasStored := firstStoredRelayKey(doc.relays)
			if hasStored {
				current, _ := relayEntryNamedIn(doc.relays, name)
				if current.APIKey == "" || c.APIKeyEnv == nil {
					naming := stored.Name
					if current.APIKey != "" {
						naming = name
					}
					return blockedByStoredRelayKeyError(naming, r.path)
				}
			} else if c.APIKey != nil {
				return wouldStoreRelayKeyError("change", name, "", r.path)
			}
		}
		removeObsoleteRelayFields(entry)
		if c.Address != nil {
			canonical, err := relayaddr.CanonicalInput(*c.Address)
			if err != nil {
				return wrapInvalid("relays."+name+".address", err.Error())
			}
			setRelayField(entry, name, "address", stringValue(canonical))
		}
		if c.APIKey != nil {
			setRelayField(entry, name, "api_key", secretValue(*c.APIKey))
			removeRelayField(entry, "api_key_env")
		}
		if c.APIKeyEnv != nil {
			setRelayField(entry, name, "api_key_env", stringValue(*c.APIKeyEnv))
			removeRelayField(entry, "api_key")
		}
		if c.Register != nil {
			setRelayField(entry, name, "register", boolValue(*c.Register))
		}
		if c.TrustSelfSigned != nil {
			setRelayField(entry, name, "trust_self_signed", boolValue(*c.TrustSelfSigned))
		}
		return nil
	})
}

// Remove removes the entry called name.
func (r *RelayEntries) Remove(name string) error {
	return r.apply(func(doc *configDocument) error {
		section, _, ok := findRelayEntryNode(doc.root, name)
		if !ok {
			return &unknownRelayError{name: name, path: r.path}
		}
		if r.keyByVariableOnly {
			stored, hasStored := firstStoredRelayKey(doc.relays)
			current, _ := relayEntryNamedIn(doc.relays, name)
			if hasStored && current.APIKey == "" {
				return blockedByStoredRelayKeyError(stored.Name, r.path)
			}
		}
		for i := 0; i+1 < len(section.Content); i += 2 {
			k := resolveAliasNode(section.Content[i])
			if k != nil && k.Kind == yaml.ScalarNode && k.Value == name {
				section.Content = append(section.Content[:i], section.Content[i+2:]...)
				return nil
			}
		}
		return &unknownRelayError{name: name, path: r.path}
	})
}

// ValidRelayAPIKey reports whether key has the form of a relay API key; the
// form is defined once by relayproto.ValidAPIKey.
func ValidRelayAPIKey(key string) bool { return relayproto.ValidAPIKey(key) }

// RelayFilesForDir returns the relay entry files of persistence directory dir,
// with KeyByVariableOnly set.
func RelayFilesForDir(dir string) RelayFiles {
	return RelayFiles{
		ConfigFile:        filepath.Join(dir, "config.yaml"),
		RelaysFile:        filepath.Join(dir, "relays.yaml"),
		KeyByVariableOnly: true,
	}
}

// RelayFilesFor returns the files a Broker of the mode uses for the calling
// account, computed as Load computes PathSet.ConfigFile and PathSet.RelaysFile.
func RelayFilesFor(mode Mode) (RelayFiles, error) {
	switch mode {
	case ModeUser:
		home, err := userHomeDir(homeDirSource)
		if err != nil {
			return RelayFiles{}, err
		}
		dir := filepath.Join(home, ".peers")
		return RelayFiles{
			ConfigFile: filepath.Join(dir, "config.yaml"),
			RelaysFile: filepath.Join(dir, "relays.yaml"),
		}, nil
	case ModeSystem:
		paths := fixedSystemPaths()
		return RelayFiles{
			ConfigFile: paths.ConfigFile,
			RelaysFile: paths.RelaysFile,
		}, nil
	default:
		return RelayFiles{}, fmt.Errorf("unknown deployment mode %d", mode)
	}
}

func findRelayEntryNode(root *yaml.Node, name string) (section, entry *yaml.Node, ok bool) {
	if root == nil {
		return nil, nil, false
	}
	section, found := findSection(root, "relays")
	if !found || section == nil || section.Kind != yaml.MappingNode {
		return nil, nil, false
	}
	for i := 0; i+1 < len(section.Content); i += 2 {
		k := resolveAliasNode(section.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && k.Value == name {
			return section, resolveAliasNode(section.Content[i+1]), true
		}
	}
	return section, nil, false
}

func relaySectionForAdd(root *yaml.Node) (*yaml.Node, bool) {
	if root == nil || root.Kind != yaml.MappingNode {
		return nil, false
	}
	if section, found := findSection(root, "relays"); found {
		if section == nil || section.Kind != yaml.MappingNode {
			return nil, false
		}
		return section, true
	}
	section := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	key := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "relays"}
	root.Content = append(root.Content, key, section)
	return section, true
}

func appendRelayField(entry *yaml.Node, name, field string, v Value) {
	key := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: field}
	entry.Content = append(entry.Content, key, encodeValueNode(relaySpec("relays."+name+"."+field, field), v))
}

func setRelayField(entry *yaml.Node, name, field string, v Value) {
	setMappingValue(entry, field, encodeValueNode(relaySpec("relays."+name+"."+field, field), v))
}

func removeObsoleteRelayFields(entry *yaml.Node) {
	removeRelayField(entry, obsoleteRelayField)
}

func removeRelayField(entry *yaml.Node, field string) {
	kept := entry.Content[:0]
	for i := 0; i+1 < len(entry.Content); i += 2 {
		k := resolveAliasNode(entry.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && k.Value == field {
			continue
		}
		kept = append(kept, entry.Content[i], entry.Content[i+1])
	}
	entry.Content = kept
}

// createRelayFile writes data to a new file at path, creating its directory,
// with configFile's owner, group and mode, or mode 0600 and the caller as owner
// when configFile is missing. It links the temporary file to path, which fails
// when another writer created the file first, so that writer's bytes are kept.
// written reports that path now holds data.
func createRelayFile(path, configFile string, data []byte) (written bool, err error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, editorDirMode(path)); err != nil {
		return false, fmt.Errorf("cannot create %s: %w", dir, err)
	}
	uid, gid, mode := os.Geteuid(), os.Getegid(), os.FileMode(0o600)
	if cinfo, cerr := statRelaysOwnerFile(configFile); cerr == nil {
		if st, ok := cinfo.Sys().(*syscall.Stat_t); ok {
			uid, gid = int(st.Uid), int(st.Gid)
		}
		mode = cinfo.Mode().Perm()
	}
	tmp, err := os.CreateTemp(dir, ".peers-relays-*")
	if err != nil {
		return false, fmt.Errorf("cannot create a file in %s: %w", dir, err)
	}
	name := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(name)
	}
	if err := editorChown(tmp, uid, gid); err != nil {
		cleanup()
		return false, keepOwnerError(path, uid, gid, mode)
	}
	if err := tmp.Chmod(mode.Perm()); err != nil {
		cleanup()
		return false, err
	}
	if err := writeEditorContents(tmp, data); err != nil {
		cleanup()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return false, err
	}
	editorBeforeCreate()
	if err := os.Link(name, path); err != nil {
		_ = os.Remove(name)
		if errors.Is(err, fs.ErrExist) {
			return false, fmt.Errorf("%s changed while it was being edited; run the command again", path)
		}
		return false, err
	}
	if err := removeRelayFile(name); err != nil {
		return true, fmt.Errorf("%s was written, but the temporary file %s could not be removed and still holds the configuration: %w", path, name, err)
	}
	if err := editorSyncDir(dir); err != nil {
		return true, err
	}
	return true, nil
}

// replaceRelayFile writes data to a temporary file that keeps info's owner,
// group and permission bits, checks that path still holds original and renames
// the temporary file over it. written reports that path now holds data.
func replaceRelayFile(path string, original []byte, info os.FileInfo, data []byte) (written bool, err error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return false, errors.New("the configuration file has no owner information")
	}
	uid, gid := int(st.Uid), int(st.Gid)
	if euid := editorEUID(); euid != 0 && uint32(euid) != st.Uid {
		return false, keepOwnerError(path, uid, gid, info.Mode())
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".peers-config-*")
	if err != nil {
		return false, fmt.Errorf("cannot create a file in %s: %w", dir, err)
	}
	name := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(name)
	}
	if err := editorChown(tmp, uid, gid); err != nil {
		cleanup()
		return false, keepOwnerError(path, uid, gid, info.Mode())
	}
	if err := tmp.Chmod(info.Mode().Perm()); err != nil {
		cleanup()
		return false, keepOwnerError(path, uid, gid, info.Mode())
	}
	if err := writeEditorContents(tmp, data); err != nil {
		cleanup()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return false, err
	}
	editorBeforeRename()
	current, _, err := readRelayFile(path)
	if err != nil {
		_ = os.Remove(name)
		return false, err
	}
	if !bytes.Equal(current, original) {
		_ = os.Remove(name)
		return false, fmt.Errorf("%s changed while it was being edited; run the command again", path)
	}
	if err := os.Rename(name, path); err != nil {
		_ = os.Remove(name)
		return false, err
	}
	if err := editorSyncDir(dir); err != nil {
		return true, err
	}
	return true, nil
}

func writeEditorContents(f *os.File, data []byte) error {
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}

func syncEditorDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// editorDirMode returns the directory mode the Broker's own first write uses for
// path.
func editorDirMode(path string) os.FileMode {
	if filepath.Clean(path) == filepath.Clean(fixedSystemPaths().RelaysFile) {
		return configFileDirMode(ModeSystem)
	}
	return configFileDirMode(ModeUser)
}

func keepOwnerError(path string, uid, gid int, mode fs.FileMode) *KeepOwnerError {
	return &KeepOwnerError{
		Path:  path,
		Owner: ownerName(uid),
		Group: groupName(gid),
		Mode:  mode.Perm(),
	}
}

func ownerName(uid int) string {
	if u, err := user.LookupId(strconv.Itoa(uid)); err == nil && u.Username != "" {
		return u.Username
	}
	return strconv.Itoa(uid)
}

func groupName(gid int) string {
	if g, err := user.LookupGroupId(strconv.Itoa(gid)); err == nil && g.Name != "" {
		return g.Name
	}
	return strconv.Itoa(gid)
}
