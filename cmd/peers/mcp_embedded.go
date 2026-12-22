package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/config"
)

// mcpEmbeddedOptions is the parsed --embedded-broker configuration of one
// peers mcp invocation.
type mcpEmbeddedOptions struct {
	// Enabled reports --embedded-broker.
	Enabled bool
	// PersistDir is --persist-dir, empty when the option was not given.
	PersistDir string
	// Relays are the --relay entries in option order, each with APIKeyEnv set
	// and APIKey empty.
	Relays []config.RelayEntry
	// LookupEnv resolves an api_key_env from the relay API key variables read
	// and removed at start, or for any other name from the process environment,
	// removing the variable it reads.
	LookupEnv func(name string) (string, bool)
	// Pair is the headless pairing from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY;
	// nil when neither variable is set.
	Pair *broker.EmbeddedPair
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
// every relay API key variable and removes every PEERS_RELAY_API_KEY_* variable
// from env; LookupEnv resolves the entries from the values it removed and, for
// any other name, reads the process variable and removes it. A missing or empty
// variable is a config startup failure, not a usage error.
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
	return &mcpEmbeddedOptions{
		Enabled:    true,
		PersistDir: persistDir.value,
		Relays:     relays,
		LookupEnv:  relayVariableLookup(env),
		Pair:       readPairingVariables(env),
	}, nil
}

// readPairingVariables reads PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY once,
// removes each present variable from env, and returns the headless pairing:
// nil when neither is set, Address and Key when both are set and non-empty,
// and otherwise a Problem naming each variable that is missing or empty,
// PEERS_PAIR_ADDRESS first. Address stays set when present and non-empty, so
// the run log can name it; Key is kept only when both are usable.
func readPairingVariables(env mcpEnv) *broker.EmbeddedPair {
	const (
		addressVar = "PEERS_PAIR_ADDRESS"
		keyVar     = "PEERS_PAIR_KEY"
	)
	type variable struct {
		value string
		set   bool
	}
	variables := map[string]variable{}
	for _, kv := range env.environ() {
		name, value, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if name == addressVar || name == keyVar {
			variables[name] = variable{value: value, set: true}
		}
	}
	for _, name := range []string{addressVar, keyVar} {
		if variables[name].set {
			_ = env.unset(name)
		}
	}
	address, key := variables[addressVar], variables[keyVar]
	if !address.set && !key.set {
		return nil
	}
	var problems []string
	for _, item := range []struct {
		name string
		v    variable
	}{{addressVar, address}, {keyVar, key}} {
		switch {
		case !item.v.set:
			problems = append(problems, item.name+" is not set")
		case item.v.value == "":
			problems = append(problems, item.name+" is empty")
		}
	}
	if len(problems) > 0 {
		return &broker.EmbeddedPair{
			Address: address.value,
			Problem: strings.Join(problems, " and "),
		}
	}
	return &broker.EmbeddedPair{Address: address.value, Key: key.value}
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
	entry := config.RelayEntry{Name: name, Address: address, APIKeyEnv: config.RelayKeyVariable(name), Register: true}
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

// relayVariableLookup removes every PEERS_RELAY_API_KEY_* variable from env and
// returns the LookupEnv the embedded Broker's configuration reads: a name among
// the removed relay API key variables answers from the value it had, including
// an empty value, and any other name is read from the process variable and
// removed. A variable that names no entry is removed and otherwise ignored.
func relayVariableLookup(env mcpEnv) func(string) (string, bool) {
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
	for _, name := range names {
		_ = env.unset(name)
	}
	return func(name string) (string, bool) {
		if value, ok := values[name]; ok {
			return value, true
		}
		for _, kv := range env.environ() {
			k, value, ok := strings.Cut(kv, "=")
			if ok && k == name {
				values[name] = value
				_ = env.unset(name)
				return value, true
			}
		}
		return "", false
	}
}
