package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/wangzw/peers/internal/config"
)

// mcpEmbeddedOptions is the parsed --embedded-broker configuration of one
// peers mcp invocation.
type mcpEmbeddedOptions struct {
	// Enabled reports --embedded-broker.
	Enabled bool
	// PersistDir is --persist-dir, empty when the option was not given.
	PersistDir string
	// Relays are the --relay entries in option order, with the API keys read
	// from their environment variables.
	Relays []config.RelayEntry
	// Invalid is the startup failure a missing or empty relay API key variable
	// causes, nil when every entry's key is present.
	Invalid error
}

// mcpEnv is the process environment the embedded Broker options read and
// clear; a test substitutes a fake.
type mcpEnv struct {
	environ func() []string
	unset   func(string) error
}

// mcpProcessEnv is the real process environment.
var mcpProcessEnv = mcpEnv{environ: os.Environ, unset: os.Unsetenv}

// persistDirValue records --persist-dir and how often it was given, because
// giving it twice is a usage error the flag package cannot report without
// echoing the value.
type persistDirValue struct {
	value string
	count int
}

func (v *persistDirValue) String() string { return v.value }

func (v *persistDirValue) Set(s string) error {
	v.value = s
	v.count++
	return nil
}

// relaySpecValue collects the repeatable --relay options in the order they
// appear.
type relaySpecValue struct {
	specs []string
}

func (v *relaySpecValue) String() string { return "" }

func (v *relaySpecValue) Set(s string) error {
	v.specs = append(v.specs, s)
	return nil
}

// parseMCPEmbedded validates the embedded Broker options and builds the
// configuration. A usage error names the option and, for --relay, its position
// and the field at fault, and never quotes a value. With enabled set, it reads
// every relay API key variable and removes every PEERS_RELAY_API_KEY_*
// variable from env; a missing or empty key becomes Invalid rather than a
// usage error.
func parseMCPEmbedded(enabled bool, persistDir persistDirValue, specs []string, env mcpEnv) (*mcpEmbeddedOptions, error) {
	if !enabled {
		if persistDir.count > 0 {
			return nil, errors.New("--persist-dir requires --embedded-broker")
		}
		if len(specs) > 0 {
			return nil, errors.New("--relay requires --embedded-broker")
		}
		return &mcpEmbeddedOptions{}, nil
	}
	if persistDir.count > 1 {
		return nil, errors.New("--persist-dir given more than once")
	}
	if persistDir.count == 1 && !filepath.IsAbs(persistDir.value) {
		return nil, errors.New("--persist-dir must be an absolute path")
	}
	relays := make([]config.RelayEntry, 0, len(specs))
	for i, spec := range specs {
		entry, err := parseRelaySpec(i+1, spec)
		if err != nil {
			return nil, err
		}
		relays = append(relays, entry)
	}
	relays, invalid := assignRelayKeys(relays, env)
	return &mcpEmbeddedOptions{
		Enabled:    true,
		PersistDir: persistDir.value,
		Relays:     relays,
		Invalid:    invalid,
	}, nil
}

// parseRelaySpec parses one --relay option; position is its 1-based position
// among the --relay options.
func parseRelaySpec(position int, spec string) (config.RelayEntry, error) {
	prefix := fmt.Sprintf("--relay option %d: ", position)
	name, rest, ok := strings.Cut(spec, "=")
	if !ok {
		return config.RelayEntry{}, fmt.Errorf("%smissing \"=\" between the entry name and the address", prefix)
	}
	if !config.ValidRelayName(name) {
		return config.RelayEntry{}, fmt.Errorf("%sinvalid entry name", prefix)
	}
	address, fields, hasFields := strings.Cut(rest, ",")
	entry := config.RelayEntry{Name: name, Address: address, Register: true}
	if hasFields {
		for _, field := range strings.Split(fields, ",") {
			fieldName, fieldValue, hasValue := strings.Cut(field, "=")
			switch fieldName {
			case "register":
				parsed, ok := false, false
				if hasValue {
					parsed, ok = parseRelayFieldBool(fieldValue)
				}
				if !ok {
					return config.RelayEntry{}, fmt.Errorf("%sregister must be true or false", prefix)
				}
				entry.Register = parsed
			case "trust_self_signed":
				parsed, ok := false, false
				if hasValue {
					parsed, ok = parseRelayFieldBool(fieldValue)
				}
				if !ok {
					return config.RelayEntry{}, fmt.Errorf("%strust_self_signed must be true or false", prefix)
				}
				entry.TrustSelfSigned = parsed
			default:
				return config.RelayEntry{}, fmt.Errorf("%sunknown field", prefix)
			}
		}
	}
	return entry, nil
}

// parseRelayFieldBool accepts only the literal true or false.
func parseRelayFieldBool(s string) (bool, bool) {
	switch s {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

// assignRelayKeys gives each entry the API key its PEERS_RELAY_API_KEY_<NAME>
// variable holds, removes every PEERS_RELAY_API_KEY_* variable from env, and
// returns the first missing or empty key as a startup failure. A variable that
// names no entry is removed and otherwise ignored.
func assignRelayKeys(entries []config.RelayEntry, env mcpEnv) ([]config.RelayEntry, error) {
	const prefix = "PEERS_RELAY_API_KEY_"
	values := make(map[string]string)
	var names []string
	for _, kv := range env.environ() {
		name, value, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(name, prefix) {
			continue
		}
		values[name] = value
		names = append(names, name)
	}
	out := make([]config.RelayEntry, len(entries))
	copy(out, entries)
	var invalid error
	for i := range out {
		variable := config.RelayKeyVariable(out[i].Name)
		value, ok := values[variable]
		if !ok || value == "" {
			if invalid == nil {
				invalid = fmt.Errorf("the relay API key variable %s of --relay %s is unset or empty", variable, out[i].Name)
			}
			continue
		}
		out[i].APIKey = value
	}
	for _, name := range names {
		_ = env.unset(name)
	}
	return out, invalid
}
