package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// relayFields are a relay entry's fields, in the order KeyPatterns reports
// them.
var relayFields = []string{"address", "api_key", "api_key_env", "register", "trust_self_signed"}

// lookupRelayEnv reads an environment variable of a system or user Broker's
// process for an entry's api_key_env; tests replace it.
var lookupRelayEnv = os.LookupEnv

// ValidRelayKeyVariable reports whether name is an api_key_env variable name:
// an ASCII letter or _ followed by up to 127 ASCII letters, digits or _, and
// not the form of a relay API key; the file parser, an embedded Broker's
// loader, RelaysFile editing and cmd/peers share this one check.
func ValidRelayKeyVariable(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '_':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return !relayproto.ValidAPIKey(name)
}

// obsoleteRelayField is the relay field that is no longer used; an entry that
// has it loads and the field is kept in the file, and its full key is reported
// by ObsoleteKeys.
const obsoleteRelayField = "fingerprint"

// relayAPIKeyForm is the error text of a relay API key of another form. It is
// the only place the package states the form; relayproto.ValidAPIKey defines it.
const relayAPIKeyForm = "must be prk_ followed by 52 characters of 0123456789abcdefghjkmnpqrstvwxyz"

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
	if !ValidRelayName(name) || !isRelayField(field) {
		return "", "", false
	}
	return name, field, true
}

// relayEntryName returns the entry name a key beginning with relays. names, and
// false for any other key. The name is the text between relays. and the next
// dot, empty when there is none.
func relayEntryName(key string) (string, bool) {
	rest, found := strings.CutPrefix(key, "relays.")
	if !found {
		return "", false
	}
	if dot := strings.IndexByte(rest, '.'); dot >= 0 {
		rest = rest[:dot]
	}
	return rest, true
}

func isRelayField(field string) bool {
	for _, f := range relayFields {
		if f == field {
			return true
		}
	}
	return false
}

// ValidRelayName reports whether name matches [a-z0-9][a-z0-9-]{0,31}.
func ValidRelayName(name string) bool {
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

// RelayKeyVariable returns the default api_key_env of the relay entry name,
// the variable a --relay option and peers relay add --dir write:
// "PEERS_RELAY_API_KEY_" followed by name in upper case with "-" replaced by
// "_".
func RelayKeyVariable(name string) string {
	return "PEERS_RELAY_API_KEY_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

// relayFieldKind is the ValueKind of a relay field.
func relayFieldKind(field string) ValueKind {
	switch field {
	case "address", "api_key_env":
		return KindString
	case "api_key":
		return KindSecret
	case "register", "trust_self_signed":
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
	return fmt.Sprintf("relay entry %q does not exist in %s; add it with peers relay add %s", e.name, e.path, e.name)
}

func (e *unknownRelayError) Unwrap() error { return ErrUnknownRelay }

// embeddedRelayReadOnlyText refuses every relay key of an embedded Broker; the
// entries are fixed by the --relay options of the MCP server configuration.
const embeddedRelayReadOnlyText = "relay entries of an embedded Broker are set only by the --relay options of the session's MCP server configuration; change them there and restart the session"

// relayEntryReadOnlyError refuses a Set of a relay entry key. add chooses the
// text for a name with no entry; its text names the commands a terminal offers
// and the relay entries file, and matches ErrRelayEntryReadOnly. embedded
// chooses the text of an embedded Broker, whose entries no file or command sets.
type relayEntryReadOnlyError struct {
	name     string
	path     string
	add      bool
	embedded bool
}

func (e *relayEntryReadOnlyError) Error() string {
	if e.embedded {
		return embeddedRelayReadOnlyText
	}
	if e.add {
		return fmt.Sprintf("relay entries cannot be added through set_config or peers-broker config set; add one with peers relay add %s at a terminal, or in the relay entries file %s", e.name, e.path)
	}
	return fmt.Sprintf("relay entries cannot be changed through set_config or peers-broker config set; change this entry with peers relay change %s or remove it with peers relay remove %s at a terminal, or edit the relay entries file %s", e.name, e.name, e.path)
}

func (e *relayEntryReadOnlyError) Unwrap() error { return ErrRelayEntryReadOnly }

// obsoleteKeyWarning returns the one Warn line for a relay entry key that is no
// longer used, naming the key and the trust control in its own entry.
func obsoleteKeyWarning(key string) string {
	name := strings.TrimSuffix(strings.TrimPrefix(key, "relays."), "."+obsoleteRelayField)
	return key + " is no longer used and is ignored; the relay's certificate is verified against public certificate authorities, or, for a self-signed relay, accepted when relays." + name + ".trust_self_signed is true"
}

// parseRelaysSection reads the relays mapping into entries in file order,
// applying every rule of one entry and of the entries together, and returns the
// keys of the fields the entries no longer use in file order. A nil node means
// the section is absent.
func parseRelaysSection(n *yaml.Node) ([]RelayEntry, []string, error) {
	if n == nil {
		return nil, nil, nil
	}
	n = resolveAliasNode(n)
	if n == nil || n.Kind != yaml.MappingNode {
		return nil, nil, wrapInvalid("relays", "must be a YAML mapping")
	}
	entries := make([]RelayEntry, 0, len(n.Content)/2)
	var obsolete []string
	for i := 0; i+1 < len(n.Content); i += 2 {
		nameNode := resolveAliasNode(n.Content[i])
		if nameNode == nil || nameNode.Kind != yaml.ScalarNode {
			return nil, nil, wrapInvalid("relays", "entry names must be YAML scalars")
		}
		name := nameNode.Value
		if !ValidRelayName(name) {
			return nil, nil, wrapInvalid("relays."+name, "the entry name must match [a-z0-9][a-z0-9-]{0,31}")
		}
		entry, hasObsolete, err := parseRelayEntry(name, resolveAliasNode(n.Content[i+1]))
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, entry)
		if hasObsolete {
			obsolete = append(obsolete, "relays."+name+"."+obsoleteRelayField)
		}
	}
	if err := checkRelayEntries(entries); err != nil {
		return nil, nil, err
	}
	return entries, obsolete, nil
}

// parseRelayEntry reads one entry and reports whether it carries the obsolete
// relay field, whose value is ignored and never validated.
func parseRelayEntry(name string, n *yaml.Node) (RelayEntry, bool, error) {
	if n == nil || n.Kind != yaml.MappingNode {
		return RelayEntry{}, false, wrapInvalid("relays."+name, "the entry must be a YAML mapping")
	}
	entry := RelayEntry{Name: name, Register: true}
	var haveAddress, haveKey, haveKeyEnv, hasObsolete bool
	for i := 0; i+1 < len(n.Content); i += 2 {
		fieldNode := resolveAliasNode(n.Content[i])
		if fieldNode == nil || fieldNode.Kind != yaml.ScalarNode {
			return RelayEntry{}, false, wrapInvalid("relays."+name, "field names must be YAML scalars")
		}
		field := fieldNode.Value
		if field == obsoleteRelayField {
			hasObsolete = true
			continue
		}
		if !isRelayField(field) {
			continue
		}
		key := "relays." + name + "." + field
		v, err := parseNode(relaySpec(key, field), resolveAliasNode(n.Content[i+1]), false)
		if err != nil {
			return RelayEntry{}, false, err
		}
		switch field {
		case "address":
			if v.String == "" {
				return RelayEntry{}, false, wrapInvalid(key, "missing value")
			}
			normalized, err := normalizeRelayField(name, field, v)
			if err != nil {
				return RelayEntry{}, false, err
			}
			entry.Address = normalized.String
			haveAddress = true
		case "api_key":
			if v.String == "" {
				return RelayEntry{}, false, wrapInvalid(key, "must not be empty")
			}
			if !relayproto.ValidAPIKey(v.String) {
				return RelayEntry{}, false, wrapInvalid(key, relayAPIKeyForm)
			}
			entry.APIKey = v.String
			haveKey = true
		case "api_key_env":
			if v.String == "" {
				return RelayEntry{}, false, wrapInvalid(key, "must not be empty")
			}
			if !ValidRelayKeyVariable(v.String) {
				return RelayEntry{}, false, wrapInvalid(key, "must match [A-Za-z_][A-Za-z0-9_]{0,127} and must not have the form of a relay API key; give the name of the environment variable that holds the key")
			}
			entry.APIKeyEnv = v.String
			haveKeyEnv = true
		case "register":
			entry.Register = v.Bool
		case "trust_self_signed":
			entry.TrustSelfSigned = v.Bool
		}
	}
	if !haveAddress {
		return RelayEntry{}, false, wrapInvalid("relays."+name+".address", "missing value")
	}
	if haveKey && haveKeyEnv {
		return RelayEntry{}, false, wrapInvalid("relays."+name, "the entry has both api_key and api_key_env; give exactly one")
	}
	if !haveKey && !haveKeyEnv {
		return RelayEntry{}, false, wrapInvalid("relays."+name, "the entry has neither api_key nor api_key_env; give exactly one")
	}
	return entry, hasObsolete, nil
}

// relayKeyVariableError reports an api_key_env whose variable cannot supply a
// key. It names the entry and the variable and never a value, and it matches
// ErrRelayKeyVariable and ErrInvalidValue.
func relayKeyVariableError(key, variable, reason string) error {
	return fmt.Errorf("%w: %w: %s: environment variable %s %s", ErrInvalidValue, ErrRelayKeyVariable, key, variable, reason)
}

// resolveRelayKeyVariables resolves each entry's api_key_env through lookup and
// stores the key in APIKey. An entry that stores api_key is unchanged.
func resolveRelayKeyVariables(entries []RelayEntry, lookup func(string) (string, bool)) ([]RelayEntry, error) {
	out := copyRelays(entries)
	for i := range out {
		if out[i].APIKeyEnv == "" {
			continue
		}
		key, err := resolveRelayKeyVariable(out[i], lookup)
		if err != nil {
			return nil, err
		}
		out[i].APIKey = key
	}
	return out, nil
}

// resolveRelayKeyVariable returns the key the variable an entry names holds.
func resolveRelayKeyVariable(entry RelayEntry, lookup func(string) (string, bool)) (string, error) {
	key := "relays." + entry.Name + ".api_key_env"
	variable := entry.APIKeyEnv
	if lookup == nil {
		return "", relayKeyVariableError(key, variable, "cannot be read: no environment lookup is available")
	}
	value, ok := lookup(variable)
	switch {
	case !ok:
		return "", relayKeyVariableError(key, variable, "is unset")
	case value == "":
		return "", relayKeyVariableError(key, variable, "is empty")
	case !relayproto.ValidAPIKey(value):
		return "", relayKeyVariableError(key, variable, "does not hold a relay API key: it "+relayAPIKeyForm)
	}
	return value, nil
}

// normalizeRelayField checks one field value against its own rule and returns
// the stored form. The API key is never normalized and is refused, and the
// trust control is refused before this point.
func normalizeRelayField(name, field string, v Value) (Value, error) {
	key := "relays." + name + "." + field
	switch field {
	case "address":
		if v.Kind != KindString {
			return Value{}, wrapInvalid(key, "must be a YAML string")
		}
		canonical, err := relayaddr.CanonicalInput(v.String)
		if err != nil {
			return Value{}, wrapInvalid(key, err.Error())
		}
		return stringValue(canonical), nil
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

// normalizeStartupRelayEntries checks the relay entries a session's --relay
// options give an embedded Broker and returns them with canonical addresses in
// option order. A failure names the offending --relay entry and never carries
// the API key's value.
func normalizeStartupRelayEntries(in []RelayEntry) ([]RelayEntry, error) {
	entries := make([]RelayEntry, 0, len(in))
	names := make(map[string]bool, len(in))
	addresses := make(map[string]string, len(in))
	registering := 0
	for _, entry := range in {
		if !ValidRelayName(entry.Name) {
			return nil, fmt.Errorf("%w: --relay %s: the entry name must match [a-z0-9][a-z0-9-]{0,31}", ErrInvalidValue, entry.Name)
		}
		if names[entry.Name] {
			return nil, fmt.Errorf("%w: --relay %s: the name is given by more than one --relay option", ErrInvalidValue, entry.Name)
		}
		names[entry.Name] = true
		if !ValidRelayAPIKey(entry.APIKey) {
			return nil, fmt.Errorf("%w: --relay %s: the relay API key in %s %s", ErrInvalidValue, entry.Name, RelayKeyVariable(entry.Name), relayAPIKeyForm)
		}
		canonical, err := relayaddr.CanonicalInput(entry.Address)
		if err != nil {
			return nil, fmt.Errorf("%w: --relay %s: %v", ErrInvalidValue, entry.Name, err)
		}
		if other, ok := addresses[canonical]; ok {
			return nil, fmt.Errorf("%w: --relay %s: its address %s is also the address of --relay %s", ErrInvalidValue, entry.Name, relayaddr.Display(canonical), other)
		}
		addresses[canonical] = entry.Name
		entry.Address = canonical
		if entry.Register {
			registering++
			if registering > MaxRelayAdvertised {
				return nil, fmt.Errorf("%w: --relay %s: %d entries are set to register; at most %d are allowed", ErrTooManyRelayAddresses, entry.Name, registering, MaxRelayAdvertised)
			}
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// setRelays replaces the document's relays section with entries, in order, and
// records them as the document's relay entries.
func (d *configDocument) setRelays(entries []RelayEntry) {
	d.raw = nil
	section, ok := relaySectionForAdd(d.root)
	if !ok {
		*d = emptyDocument()
		section, _ = relaySectionForAdd(d.root)
	}
	section.Content = section.Content[:0]
	for _, entry := range entries {
		entryNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		appendRelayField(entryNode, entry.Name, "address", stringValue(entry.Address))
		if entry.APIKeyEnv != "" {
			appendRelayField(entryNode, entry.Name, "api_key_env", stringValue(entry.APIKeyEnv))
		} else {
			appendRelayField(entryNode, entry.Name, "api_key", secretValue(entry.APIKey))
		}
		appendRelayField(entryNode, entry.Name, "register", boolValue(entry.Register))
		appendRelayField(entryNode, entry.Name, "trust_self_signed", boolValue(entry.TrustSelfSigned))
		key := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: entry.Name}
		section.Content = append(section.Content, key, entryNode)
	}
	d.relays = copyRelays(entries)
	d.relaysObsolete = nil
	d.relaysParsed = true
}

// checkRelayEntries applies the rules that span entries: distinct canonical
// addresses and at most MaxRelayAdvertised entries set to register.
func checkRelayEntries(entries []RelayEntry) error {
	seen := make(map[string]string, len(entries))
	registering := 0
	for _, entry := range entries {
		if other, ok := seen[entry.Address]; ok {
			return wrapInvalid("relays", fmt.Sprintf("entries %q and %q have the same address %s", other, entry.Name, relayaddr.Display(entry.Address)))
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
