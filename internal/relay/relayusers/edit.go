package relayusers

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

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

// AddUser appends an enabled user with no keys to the file.
func AddUser(path, name, note string) error {
	if err := checkName(path, name); err != nil {
		return err
	}
	if err := checkNote(path, note); err != nil {
		return err
	}
	_, _, err := editFile(path, func(doc *yaml.Node, _ *File) (bool, error) {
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
		return true, nil
	})
	return err
}

// SetDisabled sets a user's disabled state, adding the field when absent. It
// reports whether the file changed; a user already in that state is not
// written.
func SetDisabled(path, name string, disabled bool) (bool, error) {
	if err := checkName(path, name); err != nil {
		return false, err
	}
	changed, _, err := editFile(path, func(doc *yaml.Node, file *File) (bool, error) {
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
	return changed, err
}

// RemoveUser deletes a user and its keys and reports how many keys went with
// it.
func RemoveUser(path, name string) (int, error) {
	if err := checkName(path, name); err != nil {
		return 0, err
	}
	removed := 0
	_, _, err := editFile(path, func(doc *yaml.Node, _ *File) (bool, error) {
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
	return removed, err
}

// Issued describes the key IssueKey stored.
type Issued struct {
	ID, Key      string
	Digest       string // Digest of the file content IssueKey wrote
	UserDisabled bool   // the key's user is disabled, so the key is not in effect until it is enabled
}

// IssueKey creates a key for a user, stores its hash and returns the key text
// once, the digest of the file it wrote, and whether the user is disabled.
func IssueKey(path, user, note string) (Issued, error) {
	if err := checkName(path, user); err != nil {
		return Issued{}, err
	}
	if err := checkNote(path, note); err != nil {
		return Issued{}, err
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
		taken := make(map[string]bool)
		for _, u := range file.Users {
			for _, k := range u.Keys {
				taken[k.ID] = true
			}
		}
		for {
			id, err := newKeyID()
			if err != nil {
				return false, err
			}
			if !taken[id] {
				issued.ID = id
				break
			}
		}
		key, err := newKey()
		if err != nil {
			return false, err
		}
		issued.Key = key
		hash := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: HashKey(key), Style: yaml.DoubleQuotedStyle}
		entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		entry.Content = append(entry.Content,
			scalar("id"), scalar(issued.ID),
			scalar("hash"), hash)
		if note != "" {
			entry.Content = append(entry.Content, scalar("note"), scalar(note))
		}
		created := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339)
		entry.Content = append(entry.Content, scalar("created"), scalar(created))
		parent := users.Content[idx+1]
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
		return true, nil
	})
	if err != nil {
		return Issued{}, err
	}
	issued.Digest = digest
	return issued, nil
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
// disk changed and the digest it now has.
func editFile(path string, change func(doc *yaml.Node, file *File) (bool, error)) (changed bool, digest string, err error) {
	var before string
	digest, err = Replace(path, func(file *File) error {
		before = file.Digest
		_, err := change(file.doc, file)
		return err
	})
	if err != nil {
		return false, "", err
	}
	return digest != before, digest, nil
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
