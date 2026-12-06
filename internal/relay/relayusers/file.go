// Package relayusers is the relay's users and keys file: the format the relay
// reads and `peers relay` edits.
package relayusers

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

const crockford = "0123456789abcdefghjkmnpqrstvwxyz"

// MaxFileBytes bounds the users and keys file Load and LoadReader read.
const MaxFileBytes = 16 << 20

// File is the content of a users and keys file.
type File struct {
	// Users holds the file's users in file order.
	Users []User
	// Digest is the digest of the bytes Load read; empty for a File not read
	// from disk.
	Digest string
	// doc is the YAML document the file was read from, so edits keep comments
	// and untouched entries in place.
	doc *yaml.Node
}

// Digest returns "sha256:" and the lowercase hexadecimal SHA-256 of data.
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// User is one relay user.
type User struct {
	// Name is the user's name, unique in the file.
	Name string
	// Disabled reports whether the user may not authenticate.
	Disabled bool
	// Note is optional single-line text.
	Note string
	// Keys holds the user's keys in file order.
	Keys []Key
}

// Key is one relay API key, stored as its hash.
type Key struct {
	// ID names the key in listings and revoke.
	ID string
	// Hash is "sha256:" and the lowercase hexadecimal SHA-256 of the key.
	Hash string
	// Note is optional single-line text.
	Note string
	// Created is the issue time, zero when the file does not record it.
	Created time.Time
	// Revoked is the time the key was revoked, zero when it is not revoked.
	Revoked time.Time
}

// KeyState is what a key may do at the relay.
type KeyState int

const (
	// KeyValid means the relay authenticates the key.
	KeyValid KeyState = iota + 1
	// KeyRevoked means the key was revoked; the relay refuses it.
	KeyRevoked
	// UserDisabled means the key's user is disabled; the relay refuses it.
	UserDisabled
)

// KeyOwner identifies the user and key a key hash belongs to and the key's
// state.
type KeyOwner struct {
	User  string
	KeyID string
	State KeyState
}

// KeySet maps the SHA-256 of every key text to its owner and state, revoked
// keys and the keys of disabled users included.
func (f *File) KeySet() map[[32]byte]KeyOwner {
	set := make(map[[32]byte]KeyOwner)
	for _, u := range f.Users {
		for _, k := range u.Keys {
			sum, ok := hashBytes(k.Hash)
			if !ok {
				continue
			}
			state := KeyValid
			switch {
			case !k.Revoked.IsZero():
				state = KeyRevoked
			case u.Disabled:
				state = UserDisabled
			}
			set[sum] = KeyOwner{User: u.Name, KeyID: k.ID, State: state}
		}
	}
	return set
}

// hashBytes converts a stored "sha256:<hex>" value to the 32 bytes it names.
func hashBytes(hash string) ([32]byte, bool) {
	var sum [32]byte
	rest, ok := strings.CutPrefix(hash, "sha256:")
	if !ok || len(rest) != 64 {
		return sum, false
	}
	raw, err := hex.DecodeString(rest)
	if err != nil || len(raw) != len(sum) {
		return sum, false
	}
	copy(sum[:], raw)
	return sum, true
}

// FileError is an invalid users and keys file. Line is 0 when the reason
// concerns no line.
type FileError struct {
	Path   string
	Line   int
	Reason string
}

// Error renders "<path>: line <n>: <reason>", or "<path>: <reason>" without a
// line.
func (e *FileError) Error() string {
	if e.Line > 0 {
		return fmt.Sprintf("%s: line %d: %s", e.Path, e.Line, e.Reason)
	}
	return fmt.Sprintf("%s: %s", e.Path, e.Reason)
}

// Template returns a new users and keys file with no users.
func Template() []byte {
	return []byte("# Relay users and the hashes of their API keys. Managed by `peers relay`;\n" +
		"# edit by hand only for changes that issue no key.\n" +
		"users: {}\n")
}

// Load reads and validates the users and keys file at path. It takes no lock:
// a replacement writes a new file and renames it over the old one, so a reader
// sees the old or the new content in full. An opening error is returned as is,
// so errors.Is finds fs.ErrNotExist and fs.ErrPermission; an invalid file
// returns a *FileError.
func Load(path string) (*File, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return LoadReader(path, f)
}

// LoadReader reads and validates the users and keys file content from r as the
// file at path. It reads at most MaxFileBytes.
func LoadReader(path string, r io.Reader) (*File, error) {
	data, err := io.ReadAll(io.LimitReader(r, MaxFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > MaxFileBytes {
		return nil, &FileError{Path: path, Reason: "the file is too large"}
	}
	return LoadBytes(path, data)
}

// LoadBytes decodes and validates data as the users and keys file at path and
// records its digest.
func LoadBytes(path string, data []byte) (*File, error) {
	_, file, err := decode(path, data)
	if err != nil {
		return nil, err
	}
	file.Digest = Digest(data)
	return file, nil
}

var yamlLinePattern = regexp.MustCompile(`^yaml: line (\d+): (.+)$`)

// decode parses and validates data and returns the YAML document node for a
// rewrite together with the decoded file.
func decode(path string, data []byte) (*yaml.Node, *File, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil, &FileError{Path: path, Reason: "the file is empty"}
		}
		return nil, nil, yamlFileError(path, err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil && extra.Kind != 0 {
		return nil, nil, &FileError{Path: path, Line: extra.Line, Reason: "the file holds more than one YAML document"}
	} else if err != nil && !errors.Is(err, io.EOF) {
		return nil, nil, yamlFileError(path, err)
	}
	root := &doc
	if root.Kind == yaml.DocumentNode {
		if len(root.Content) == 0 {
			return nil, nil, &FileError{Path: path, Reason: "the file is empty"}
		}
		root = root.Content[0]
	}
	if root == nil || root.Kind == 0 || root.Kind == yaml.ScalarNode && root.Tag == "!!null" {
		return nil, nil, &FileError{Path: path, Reason: "the file is empty"}
	}
	if err := checkStructure(root, path); err != nil {
		return nil, nil, err
	}
	file, err := validate(path, root)
	if err != nil {
		return nil, nil, err
	}
	file.doc = &doc
	return &doc, file, nil
}

func yamlFileError(path string, err error) *FileError {
	msg := err.Error()
	if m := yamlLinePattern.FindStringSubmatch(msg); m != nil {
		line, _ := strconv.Atoi(m[1])
		return &FileError{Path: path, Line: line, Reason: m[2]}
	}
	return &FileError{Path: path, Reason: strings.TrimPrefix(msg, "yaml: ")}
}

func checkStructure(n *yaml.Node, path string) error {
	if n == nil {
		return &FileError{Path: path, Reason: "empty node"}
	}
	if n.Kind == yaml.AliasNode || n.Anchor != "" {
		return &FileError{Path: path, Line: n.Line, Reason: "anchors and aliases are not supported"}
	}
	switch n.Kind {
	case yaml.MappingNode:
		seen := make(map[string]bool, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i]
			v := n.Content[i+1]
			if k == nil || v == nil {
				return &FileError{Path: path, Reason: "empty node"}
			}
			if k.Kind == yaml.AliasNode || k.Anchor != "" {
				return &FileError{Path: path, Line: k.Line, Reason: "anchors and aliases are not supported"}
			}
			if k.Kind != yaml.ScalarNode {
				return &FileError{Path: path, Line: k.Line, Reason: "a mapping key is not a scalar"}
			}
			if k.Value == "<<" {
				return &FileError{Path: path, Line: k.Line, Reason: "merge keys are not supported"}
			}
			if seen[k.Value] {
				return &FileError{Path: path, Line: k.Line, Reason: "duplicate key"}
			}
			seen[k.Value] = true
			if err := checkStructure(v, path); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			if err := checkStructure(item, path); err != nil {
				return err
			}
		}
	}
	return nil
}

func validate(path string, root *yaml.Node) (*File, error) {
	if root.Kind != yaml.MappingNode {
		return nil, &FileError{Path: path, Line: root.Line, Reason: "the top level must be a mapping"}
	}
	var usersNode *yaml.Node
	for i := 0; i+1 < len(root.Content); i += 2 {
		k := root.Content[i]
		if k.Value != "users" {
			return nil, &FileError{Path: path, Line: k.Line, Reason: "unknown key"}
		}
		usersNode = root.Content[i+1]
	}
	if usersNode == nil {
		return nil, &FileError{Path: path, Line: root.Line, Reason: `the top level holds no "users" key`}
	}
	if usersNode.Kind != yaml.MappingNode {
		return nil, &FileError{Path: path, Line: usersNode.Line, Reason: `"users" must be a mapping`}
	}
	file := &File{Users: make([]User, 0, len(usersNode.Content)/2)}
	seenIDs := make(map[string]bool)
	seenHashes := make(map[string]bool)
	for i := 0; i+1 < len(usersNode.Content); i += 2 {
		nameNode := usersNode.Content[i]
		userNode := usersNode.Content[i+1]
		if nameNode.Kind != yaml.ScalarNode || !validName(nameNode.Value) {
			return nil, &FileError{Path: path, Line: nameNode.Line, Reason: "invalid relay user name"}
		}
		if userNode.Kind != yaml.MappingNode {
			return nil, &FileError{Path: path, Line: userNode.Line, Reason: "relay user must be a mapping"}
		}
		user := User{Name: nameNode.Value}
		var keysNode *yaml.Node
		for j := 0; j+1 < len(userNode.Content); j += 2 {
			fk := userNode.Content[j]
			fv := userNode.Content[j+1]
			switch fk.Value {
			case "disabled":
				if fv.Kind != yaml.ScalarNode || fv.Tag != "!!bool" {
					return nil, &FileError{Path: path, Line: fv.Line, Reason: "disabled must be a boolean"}
				}
				var disabled bool
				if err := fv.Decode(&disabled); err != nil {
					return nil, &FileError{Path: path, Line: fv.Line, Reason: "disabled must be a boolean"}
				}
				user.Disabled = disabled
			case "note":
				if fv.Kind != yaml.ScalarNode || fv.Tag != "!!str" {
					return nil, &FileError{Path: path, Line: fv.Line, Reason: "note must be a string"}
				}
				if !validNote(fv.Value) {
					return nil, &FileError{Path: path, Line: fv.Line, Reason: "invalid note"}
				}
				user.Note = fv.Value
			case "keys":
				keysNode = fv
			default:
				return nil, &FileError{Path: path, Line: fk.Line, Reason: "unknown key"}
			}
		}
		if keysNode != nil {
			if keysNode.Kind != yaml.SequenceNode {
				return nil, &FileError{Path: path, Line: keysNode.Line, Reason: `"keys" must be a sequence`}
			}
			for _, kn := range keysNode.Content {
				key, err := validateKey(path, kn, seenIDs, seenHashes)
				if err != nil {
					return nil, err
				}
				user.Keys = append(user.Keys, key)
			}
		}
		file.Users = append(file.Users, user)
	}
	return file, nil
}

func validateKey(path string, n *yaml.Node, seenIDs, seenHashes map[string]bool) (Key, error) {
	if n.Kind != yaml.MappingNode {
		return Key{}, &FileError{Path: path, Line: n.Line, Reason: "a key of a relay user must be a mapping"}
	}
	var key Key
	var idNode, hashNode *yaml.Node
	for i := 0; i+1 < len(n.Content); i += 2 {
		fk := n.Content[i]
		fv := n.Content[i+1]
		switch fk.Value {
		case "id":
			if fv.Kind != yaml.ScalarNode || fv.Tag != "!!str" || !validKeyID(fv.Value) {
				return Key{}, &FileError{Path: path, Line: fv.Line, Reason: "invalid key id"}
			}
			idNode = fv
			key.ID = fv.Value
		case "hash":
			if fv.Kind != yaml.ScalarNode || fv.Tag != "!!str" || !validHash(fv.Value) {
				return Key{}, &FileError{Path: path, Line: fv.Line, Reason: "invalid key hash"}
			}
			hashNode = fv
			key.Hash = fv.Value
		case "note":
			if fv.Kind != yaml.ScalarNode || fv.Tag != "!!str" {
				return Key{}, &FileError{Path: path, Line: fv.Line, Reason: "note must be a string"}
			}
			if !validNote(fv.Value) {
				return Key{}, &FileError{Path: path, Line: fv.Line, Reason: "invalid note"}
			}
			key.Note = fv.Value
		case "created", "revoked":
			at, err := keyTime(path, fv, fk.Value)
			if err != nil {
				return Key{}, err
			}
			if fk.Value == "created" {
				key.Created = at
			} else {
				key.Revoked = at
			}
		default:
			return Key{}, &FileError{Path: path, Line: fk.Line, Reason: "unknown key"}
		}
	}
	if idNode == nil {
		return Key{}, &FileError{Path: path, Line: n.Line, Reason: "a key needs an \"id\""}
	}
	if hashNode == nil {
		return Key{}, &FileError{Path: path, Line: n.Line, Reason: "a key needs a \"hash\""}
	}
	if seenIDs[key.ID] {
		return Key{}, &FileError{Path: path, Line: idNode.Line, Reason: "duplicate key id"}
	}
	seenIDs[key.ID] = true
	if seenHashes[key.Hash] {
		return Key{}, &FileError{Path: path, Line: hashNode.Line, Reason: "duplicate key hash"}
	}
	seenHashes[key.Hash] = true
	return key, nil
}

// keyTime parses a key's time field. yaml.v3 resolves an unquoted RFC 3339 time
// to !!timestamp, so that tag is accepted but RFC 3339 text is still required.
func keyTime(path string, n *yaml.Node, field string) (time.Time, error) {
	if n.Kind != yaml.ScalarNode || n.Tag != "!!str" && n.Tag != "!!timestamp" {
		return time.Time{}, &FileError{Path: path, Line: n.Line, Reason: field + " must be an RFC 3339 time"}
	}
	at, err := time.Parse(time.RFC3339, n.Value)
	if err != nil {
		return time.Time{}, &FileError{Path: path, Line: n.Line, Reason: field + " must be an RFC 3339 time"}
	}
	return at, nil
}

func validName(name string) bool {
	if len(name) == 0 || len(name) > 32 {
		return false
	}
	for i, r := range name {
		ok := r >= 'a' && r <= 'z' || r >= '0' && r <= '9'
		if i > 0 && (r == '_' || r == '-') {
			ok = true
		}
		if !ok {
			return false
		}
	}
	return true
}

func validNote(note string) bool {
	if utf8.RuneCountInString(note) > 200 {
		return false
	}
	for _, r := range note {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validKeyID(id string) bool {
	if len(id) != 8 {
		return false
	}
	for _, r := range id {
		if !strings.ContainsRune(crockford, r) {
			return false
		}
	}
	return true
}

func validHash(h string) bool {
	rest, ok := strings.CutPrefix(h, "sha256:")
	if !ok || len(rest) != 64 {
		return false
	}
	for _, r := range rest {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}
