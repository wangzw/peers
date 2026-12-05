package relayusers

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"
)

var (
	// ErrUserExists reports an AddUser whose name is taken.
	ErrUserExists = errors.New("relay user")
	// ErrUnknownUser reports a user the file does not hold.
	ErrUnknownUser = errors.New("no relay user")
	// ErrUnknownKey reports a key id the file does not hold.
	ErrUnknownKey = errors.New("no relay API key")
	// ErrInvalidName reports a user name outside [a-z0-9][a-z0-9_-]{0,31}.
	ErrInvalidName = errors.New("invalid relay user name")
	// ErrInvalidNote reports a note over 200 characters or with a control
	// character.
	ErrInvalidNote = errors.New("invalid note")
)

// IssueRequest asks AddUser to issue the new user a key.
type IssueRequest struct {
	Note    string // the key's note
	KeyFile string // when set, the key is written to this file instead of returned
}

// AddUser appends an enabled user to the file. With k it also issues the user
// one key in the same replacement and returns it; without k it returns nil. When
// the rename succeeded but the directory could not be synced, the user and key
// are in the file and both the issued key and the error are returned.
func AddUser(path, name, note string, k *IssueRequest) (*Issued, error) {
	if err := checkName(path, name); err != nil {
		return nil, err
	}
	if err := checkNote(path, note); err != nil {
		return nil, err
	}
	var key string
	if k != nil {
		if err := checkNote(path, k.Note); err != nil {
			return nil, err
		}
		generated, err := newKey()
		if err != nil {
			return nil, err
		}
		key = generated
		if k.KeyFile != "" {
			if err := writeKeyFile(k.KeyFile, key); err != nil {
				return nil, err
			}
		}
	}
	var issued *Issued
	_, digest, err := editFile(path, func(doc *yaml.Node, file *File) (bool, error) {
		users := usersNode(doc)
		if findPair(users, name) >= 0 {
			return false, fmt.Errorf("%w %s already exists in %s", ErrUserExists, name, path)
		}
		// The template's flow-style users:{} becomes a block mapping once it
		// holds a user.
		if users.Style == yaml.FlowStyle && len(users.Content) == 0 {
			users.Style = 0
		}
		user := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		user.Content = append(user.Content,
			scalar("disabled"), boolNode(false))
		if note != "" {
			user.Content = append(user.Content, scalar("note"), scalar(note))
		}
		users.Content = append(users.Content, scalar(name), user)
		if k != nil {
			id, err := appendKeyEntry(user, file, k.Note, key)
			if err != nil {
				return false, err
			}
			issued = &Issued{ID: id, Hash: HashKey(key), KeyFile: k.KeyFile}
			if k.KeyFile == "" {
				issued.Key = key
			}
		}
		return true, nil
	})
	if err != nil {
		if digest != "" && issued != nil {
			// The rename succeeded and only the directory sync failed: the user
			// and its key are in the file, so the key is kept and reported.
			issued.Digest = digest
			return issued, err
		}
		if k != nil && k.KeyFile != "" {
			_ = os.Remove(k.KeyFile)
		}
		return nil, err
	}
	if issued != nil {
		issued.Digest = digest
	}
	return issued, nil
}

// appendKeyEntry appends a key entry to a user's mapping and returns its id.
func appendKeyEntry(parent *yaml.Node, file *File, note, key string) (string, error) {
	taken := make(map[string]bool)
	for _, u := range file.Users {
		for _, k := range u.Keys {
			taken[k.ID] = true
		}
	}
	var id string
	for {
		generated, err := newKeyID()
		if err != nil {
			return "", err
		}
		if !taken[generated] {
			id = generated
			break
		}
	}
	hash := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: HashKey(key), Style: yaml.DoubleQuotedStyle}
	entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	entry.Content = append(entry.Content,
		scalar("id"), scalar(id),
		scalar("hash"), hash)
	if note != "" {
		entry.Content = append(entry.Content, scalar("note"), scalar(note))
	}
	created := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339)
	entry.Content = append(entry.Content, scalar("created"), scalar(created))
	if at := findPair(parent, "keys"); at >= 0 {
		keys := parent.Content[at+1]
		if keys.Style == yaml.FlowStyle && len(keys.Content) == 0 {
			keys.Style = 0
		}
		keys.Content = append(keys.Content, entry)
	} else {
		parent.Content = append(parent.Content, scalar("keys"),
			&yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{entry}})
	}
	return id, nil
}

// SetDisabled sets a user's disabled state, adding the field when absent. It
// reports whether the file changed and the digest of the content on disk; a
// user already in that state is not written.
func SetDisabled(path, name string, disabled bool) (bool, string, error) {
	if err := checkName(path, name); err != nil {
		return false, "", err
	}
	changed, digest, err := editFile(path, func(doc *yaml.Node, file *File) (bool, error) {
		users := usersNode(doc)
		idx := findPair(users, name)
		if idx < 0 {
			return false, fmt.Errorf("%w %s in %s", ErrUnknownUser, name, path)
		}
		current := false
		for _, u := range file.Users {
			if u.Name == name {
				current = u.Disabled
				break
			}
		}
		if current == disabled {
			return false, nil
		}
		user := users.Content[idx+1]
		value := boolNode(disabled)
		at := findPair(user, "disabled")
		if at >= 0 {
			user.Content[at+1] = value
		} else {
			user.Content = append(user.Content, scalar("disabled"), value)
		}
		return true, nil
	})
	return changed, digest, err
}

// RemoveUser deletes a user and its keys and reports how many keys went with
// it and the digest of the content on disk.
func RemoveUser(path, name string) (int, string, error) {
	if err := checkName(path, name); err != nil {
		return 0, "", err
	}
	removed := 0
	_, digest, err := editFile(path, func(doc *yaml.Node, _ *File) (bool, error) {
		users := usersNode(doc)
		idx := findPair(users, name)
		if idx < 0 {
			return false, fmt.Errorf("%w %s in %s", ErrUnknownUser, name, path)
		}
		if at := findPair(users.Content[idx+1], "keys"); at >= 0 {
			removed = len(users.Content[idx+1].Content[at+1].Content)
		}
		users.Content = append(users.Content[:idx], users.Content[idx+2:]...)
		if len(users.Content) == 0 {
			users.Style = yaml.FlowStyle
		}
		return true, nil
	})
	if err != nil {
		return 0, "", err
	}
	return removed, digest, nil
}

// Issued describes the key IssueKey stored.
type Issued struct {
	ID, Key      string
	Hash         string // the stored "sha256:" form of the key
	Digest       string // Digest of the file content IssueKey wrote
	KeyFile      string // the file the key was written to, empty when it was returned
	UserDisabled bool   // the key's user is disabled, so the key is not in effect until it is enabled
}

// IssueKey creates a key for a user and stores its hash. It returns the key
// text once, or the file the key was written to when keyFile is set, together
// with the digest of the file it wrote and whether the user is disabled. When
// the rename succeeded but the directory could not be synced, the file holds the
// key's hash and both the issued key and the error are returned.
func IssueKey(path, user, note, keyFile string) (Issued, error) {
	if err := checkName(path, user); err != nil {
		return Issued{}, err
	}
	if err := checkNote(path, note); err != nil {
		return Issued{}, err
	}
	key, err := newKey()
	if err != nil {
		return Issued{}, err
	}
	if keyFile != "" {
		if err := writeKeyFile(keyFile, key); err != nil {
			return Issued{}, err
		}
	}
	var issued Issued
	_, digest, err := editFile(path, func(doc *yaml.Node, file *File) (bool, error) {
		users := usersNode(doc)
		idx := findPair(users, user)
		if idx < 0 {
			return false, fmt.Errorf("%w %s in %s", ErrUnknownUser, user, path)
		}
		for _, u := range file.Users {
			if u.Name == user {
				issued.UserDisabled = u.Disabled
				break
			}
		}
		id, err := appendKeyEntry(users.Content[idx+1], file, note, key)
		if err != nil {
			return false, err
		}
		issued.ID = id
		return true, nil
	})
	if err != nil {
		if digest != "" {
			// The rename succeeded and only the directory sync failed: the file
			// holds the new key's hash, so the key is kept and reported.
			issued.Hash = HashKey(key)
			issued.Digest = digest
			if keyFile != "" {
				issued.KeyFile = keyFile
			} else {
				issued.Key = key
			}
			return issued, err
		}
		if keyFile != "" {
			_ = os.Remove(keyFile)
		}
		return Issued{}, err
	}
	issued.Hash = HashKey(key)
	issued.Digest = digest
	if keyFile != "" {
		issued.KeyFile = keyFile
	} else {
		issued.Key = key
	}
	return issued, nil
}

// writeKeyFile creates path with mode 0600 and writes the key and a newline to
// it. An existing path fails without issuing a key.
func writeKeyFile(path, key string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("cannot write the relay API key to %s: the file exists; no key was issued", path)
		}
		return fmt.Errorf("cannot write the relay API key to %s: %v; no key was issued", path, err)
	}
	fail := func(cause error) error {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("cannot write the relay API key to %s: %v; no key was issued", path, cause)
	}
	if err := unix.Fchmod(int(f.Fd()), 0o600); err != nil {
		return fail(err)
	}
	if _, err := f.WriteString(key + "\n"); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("cannot write the relay API key to %s: %v; no key was issued", path, err)
	}
	return nil
}

// looksLikeKey reports whether s has the shape of a relay API key, whose value
// revoke must never echo.
func looksLikeKey(s string) bool {
	return len(s) == len(keyPrefix)+keyEncoding.EncodedLen(keyBytes) &&
		strings.HasPrefix(strings.ToLower(s), keyPrefix)
}

// Revoked describes a key RevokeKey marked revoked.
type Revoked struct {
	User    string // the key's user
	Digest  string // digest of the file content; the content on disk when it changed nothing
	Changed bool   // false when the key was already revoked
}

// RevokeKey marks the key with the given id revoked and keeps its entry. A key
// value in place of an id is refused without naming it.
func RevokeKey(path, id string) (Revoked, error) {
	if looksLikeKey(id) {
		return Revoked{}, fmt.Errorf("a relay API key is not a key id; %s was not changed", path)
	}
	var revoked Revoked
	changed, digest, err := editFile(path, func(doc *yaml.Node, _ *File) (bool, error) {
		users := usersNode(doc)
		for i := 0; i+1 < len(users.Content); i += 2 {
			entry := users.Content[i+1]
			at := findPair(entry, "keys")
			if at < 0 {
				continue
			}
			for _, key := range entry.Content[at+1].Content {
				if field(key, "id") != id {
					continue
				}
				revoked.User = users.Content[i].Value
				if findPair(key, "revoked") >= 0 {
					return false, nil
				}
				value := scalar(time.Now().UTC().Truncate(time.Second).Format(time.RFC3339))
				if created := findPair(key, "created"); created >= 0 {
					rest := append([]*yaml.Node{scalar("revoked"), value}, key.Content[created+2:]...)
					key.Content = append(key.Content[:created+2:created+2], rest...)
				} else {
					key.Content = append(key.Content, scalar("revoked"), value)
				}
				return true, nil
			}
		}
		return false, fmt.Errorf("%w %s in %s", ErrUnknownKey, id, path)
	})
	if err != nil {
		return Revoked{}, err
	}
	revoked.Digest = digest
	revoked.Changed = changed
	return revoked, nil
}

// editFile applies change through Replace and reports whether the content on
// disk changed and the digest it now has. When Replace renamed the new content
// into place and only the directory sync failed, the digest is returned with
// the error, so a caller can keep the key it wrote.
func editFile(path string, change func(doc *yaml.Node, file *File) (bool, error)) (changed bool, digest string, err error) {
	var before string
	digest, err = Replace(path, func(file *File) error {
		before = file.Digest
		_, err := change(file.doc, file)
		return err
	})
	if digest != "" {
		changed = digest != before
	}
	return changed, digest, err
}

func encodeDocument(doc *yaml.Node) ([]byte, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	out := buf.Bytes()
	if len(out) == 0 || out[len(out)-1] != '\n' {
		out = append(out, '\n')
	}
	return out, nil
}

func usersNode(doc *yaml.Node) *yaml.Node {
	root := doc.Content[0]
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value == "users" {
			return root.Content[i+1]
		}
	}
	return nil
}

// findPair returns the index of key's key node in mapping m, or -1.
func findPair(m *yaml.Node, key string) int {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return i
		}
	}
	return -1
}

// field returns the scalar value of key in mapping n, or "".
func field(n *yaml.Node, key string) string {
	if i := findPair(n, key); i >= 0 {
		return n.Content[i+1].Value
	}
	return ""
}

func scalar(value string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
}

func boolNode(value bool) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(value)}
}

func checkName(path, name string) error {
	if !validName(name) {
		return fmt.Errorf("%w %q: a name matches [a-z0-9][a-z0-9_-]{0,31}; %s was not changed", ErrInvalidName, name, path)
	}
	return nil
}

func checkNote(path, note string) error {
	if !validNote(note) {
		return fmt.Errorf("%w: a note has at most 200 characters and no control characters; %s was not changed", ErrInvalidNote, path)
	}
	return nil
}
