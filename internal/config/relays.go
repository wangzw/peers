package config

import (
	"errors"
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/relayaddr"
)

// relayFields are a relay entry's fields, in the order KeyPatterns reports
// them.
var relayFields = []string{"address", "api_key", "fingerprint", "register"}

// parseRelayKey splits a key of the relay grammar relays.<name>.<field>; ok is
// false for any other key.
func parseRelayKey(key string) (name, field string, ok bool) {
	rest, found := strings.CutPrefix(key, "relays.")
	if !found {
		return "", "", false
	}
	dot := strings.IndexByte(rest, '.')
	if dot < 0 {
		return "", "", false
	}
	name, field = rest[:dot], rest[dot+1:]
	if !validRelayName(name) || !isRelayField(field) {
		return "", "", false
	}
	return name, field, true
}

func isRelayField(field string) bool {
	for _, f := range relayFields {
		if f == field {
			return true
		}
	}
	return false
}

// validRelayName reports whether name matches [a-z0-9][a-z0-9-]{0,31}.
func validRelayName(name string) bool {
	if len(name) == 0 || len(name) > 32 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '-' && i > 0:
		default:
			return false
		}
	}
	return true
}

// relayFieldKind is the ValueKind of a relay field.
func relayFieldKind(field string) ValueKind {
	switch field {
	case "address", "fingerprint":
		return KindString
	case "api_key":
		return KindSecret
	case "register":
		return KindBool
	}
	return KindUnset
}

// relaySpec builds the key specification that decides how ParseValue and
// parseNode read one relay field.
func relaySpec(key, field string) *keySpec {
	spec := &keySpec{Name: key, Secret: field == "api_key"}
	switch relayFieldKind(field) {
	case KindString:
		spec.Kind = keyString
	case KindBool:
		spec.Kind = keyBool
	case KindSecret:
		spec.Kind = keySecret
	}
	return spec
}

// unknownRelayError reports a relay key under a name no entry holds. Its text
// is the design's message and it matches only ErrUnknownRelay.
type unknownRelayError struct {
	name string
	path string
}

func (e *unknownRelayError) Error() string {
	return fmt.Sprintf("relay entry %q does not exist; relay entries are added and removed in the configuration file %s, where their API key is set", e.name, e.path)
}

func (e *unknownRelayError) Unwrap() error { return ErrUnknownRelay }

// parseRelaysSection reads the relays mapping into entries in file order,
// applying every rule of one entry and of the entries together, and returns the
// relay entry keys that are no longer used in file order, which is empty while
// every field is still in use. A nil node means the section is absent.
func parseRelaysSection(n *yaml.Node) ([]RelayEntry, []string, error) {
	if n == nil {
		return nil, nil, nil
	}
	n = resolveAliasNode(n)
	if n == nil || n.Kind != yaml.MappingNode {
		return nil, nil, wrapInvalid("relays", "must be a YAML mapping")
	}
	entries := make([]RelayEntry, 0, len(n.Content)/2)
	for i := 0; i+1 < len(n.Content); i += 2 {
		nameNode := resolveAliasNode(n.Content[i])
		if nameNode == nil || nameNode.Kind != yaml.ScalarNode {
			return nil, nil, wrapInvalid("relays", "entry names must be YAML scalars")
		}
		name := nameNode.Value
		if !validRelayName(name) {
			return nil, nil, wrapInvalid("relays."+name, "the entry name must match [a-z0-9][a-z0-9-]{0,31}")
		}
		entry, err := parseRelayEntry(name, resolveAliasNode(n.Content[i+1]))
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, entry)
	}
	if err := checkRelayEntries(entries); err != nil {
		return nil, nil, err
	}
	return entries, nil, nil
}

func parseRelayEntry(name string, n *yaml.Node) (RelayEntry, error) {
	if n == nil || n.Kind != yaml.MappingNode {
		return RelayEntry{}, wrapInvalid("relays."+name, "the entry must be a YAML mapping")
	}
	entry := RelayEntry{Name: name, Register: true}
	var haveAddress, haveKey bool
	for i := 0; i+1 < len(n.Content); i += 2 {
		fieldNode := resolveAliasNode(n.Content[i])
		if fieldNode == nil || fieldNode.Kind != yaml.ScalarNode {
			return RelayEntry{}, wrapInvalid("relays."+name, "field names must be YAML scalars")
		}
		field := fieldNode.Value
		if !isRelayField(field) {
			continue
		}
		key := "relays." + name + "." + field
		v, err := parseNode(relaySpec(key, field), resolveAliasNode(n.Content[i+1]), false)
		if err != nil {
			return RelayEntry{}, err
		}
		switch field {
		case "address":
			if v.String == "" {
				return RelayEntry{}, wrapInvalid(key, "missing value")
			}
			normalized, err := normalizeRelayField(name, field, v)
			if err != nil {
				return RelayEntry{}, err
			}
			entry.Address = normalized.String
			haveAddress = true
		case "api_key":
			if v.String == "" {
				return RelayEntry{}, wrapInvalid(key, "must not be empty")
			}
			entry.APIKey = v.String
			haveKey = true
		case "fingerprint":
			normalized, err := normalizeRelayField(name, field, v)
			if err != nil {
				return RelayEntry{}, err
			}
			entry.Fingerprint = normalized.String
		case "register":
			entry.Register = v.Bool
		}
	}
	if !haveAddress {
		return RelayEntry{}, wrapInvalid("relays."+name+".address", "missing value")
	}
	if !haveKey {
		return RelayEntry{}, wrapInvalid("relays."+name+".api_key", "missing value")
	}
	return entry, nil
}

// normalizeRelayField checks one field value against its own rule and returns
// the stored form: a canonical address and a lowercase fingerprint. The API key
// is never normalized and is refused.
func normalizeRelayField(name, field string, v Value) (Value, error) {
	key := "relays." + name + "." + field
	switch field {
	case "address":
		if v.Kind != KindString {
			return Value{}, wrapInvalid(key, "must be a YAML string")
		}
		canonical, err := relayaddr.Canonical(v.String)
		if err != nil {
			return Value{}, wrapInvalid(key, err.Error())
		}
		return stringValue(canonical), nil
	case "fingerprint":
		if v.Kind != KindString {
			return Value{}, wrapInvalid(key, "must be a YAML string")
		}
		fingerprint, err := normalizeFingerprint(v.String)
		if err != nil {
			return Value{}, wrapInvalid(key, err.Error())
		}
		return stringValue(fingerprint), nil
	case "register":
		if v.Kind != KindBool {
			return Value{}, wrapInvalid(key, "must be a YAML boolean")
		}
		return boolValue(v.Bool), nil
	case "api_key":
		return Value{}, fmt.Errorf("%w: %s", ErrSecretKey, key)
	}
	return Value{}, wrapInvalid(key, "unknown relay field")
}

// normalizeFingerprint returns s in lowercase, or an error when s is neither
// empty nor 64 hexadecimal digits.
func normalizeFingerprint(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	if len(s) != 64 {
		return "", errors.New("must be empty or 64 hexadecimal digits")
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f', c >= 'A' && c <= 'F':
		default:
			return "", errors.New("must be empty or 64 hexadecimal digits")
		}
	}
	return strings.ToLower(s), nil
}

// checkRelayEntries applies the rules that span entries: distinct canonical
// addresses and at most MaxRelayAdvertised entries set to register.
func checkRelayEntries(entries []RelayEntry) error {
	seen := make(map[string]string, len(entries))
	registering := 0
	for _, entry := range entries {
		if other, ok := seen[entry.Address]; ok {
			return wrapInvalid("relays", fmt.Sprintf("entries %q and %q have the same address %s", other, entry.Name, entry.Address))
		}
		seen[entry.Address] = entry.Name
		if entry.Register {
			registering++
		}
	}
	if registering > MaxRelayAdvertised {
		return fmt.Errorf("%w: relays: %d entries are set to register; at most %d are allowed", ErrTooManyRelayAddresses, registering, MaxRelayAdvertised)
	}
	return nil
}
