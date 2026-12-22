package main

import (
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// fakeMCPEnv is an in-memory process environment for the embedded Broker
// option tests.
type fakeMCPEnv struct {
	vars    map[string]string
	removed []string
}

func newFakeMCPEnv(vars map[string]string) *fakeMCPEnv {
	if vars == nil {
		vars = map[string]string{}
	}
	return &fakeMCPEnv{vars: vars}
}

func (e *fakeMCPEnv) environ() []string {
	out := make([]string, 0, len(e.vars))
	for name, value := range e.vars {
		out = append(out, name+"="+value)
	}
	return out
}

func (e *fakeMCPEnv) unset(name string) error {
	delete(e.vars, name)
	e.removed = append(e.removed, name)
	return nil
}

func (e *fakeMCPEnv) mcpEnv() mcpEnv {
	return mcpEnv{environ: e.environ, unset: e.unset}
}

// TestParseMCPEmbeddedUsageErrors checks each malformed invocation, that the
// error names the option and the field at fault, and that no value of the spec
// reaches the message.
func TestParseMCPEmbeddedUsageErrors(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		persist persistDirValue
		specs   []string
		want    []string
		notWant []string
		exact   string
	}{
		{
			name:    "persist-dir without embedded-broker",
			persist: persistDirValue{value: "/p", count: 1},
			want:    []string{"--persist-dir requires --embedded-broker"},
		},
		{
			name:  "relay without embedded-broker",
			specs: []string{"a=h"},
			want:  []string{"--relay requires --embedded-broker"},
		},
		{
			name:    "persist-dir given twice",
			enabled: true,
			persist: persistDirValue{value: "/p", count: 2},
			want:    []string{"--persist-dir", "more than once"},
		},
		{
			name:    "relative persist-dir",
			enabled: true,
			persist: persistDirValue{value: "p", count: 1},
			want:    []string{"--persist-dir", "absolute"},
		},
		{
			name:    "relay without equals",
			enabled: true,
			specs:   []string{"host.example:443"},
			want:    []string{"--relay option 1", "missing"},
		},
		{
			name:    "relay entry name",
			enabled: true,
			specs:   []string{"Bad=h"},
			want:    []string{"--relay option 1", "invalid entry name"},
			notWant: []string{"Bad"},
		},
		{
			name:    "relay unknown field",
			enabled: true,
			specs:   []string{"a=h,apikey=prk_SECRETVALUE"},
			want:    []string{"--relay option 1", "unknown field"},
			notWant: []string{"apikey", "prk_SECRETVALUE"},
		},
		{
			name:    "relay register value",
			enabled: true,
			specs:   []string{"a=h,register=maybe"},
			want:    []string{"--relay option 1", "register must be true or false"},
			notWant: []string{"maybe"},
		},
		{
			name:    "relay bare register field",
			enabled: true,
			specs:   []string{"a=h,register"},
			exact:   "--relay option 1: register must be true or false",
		},
		{
			name:    "relay trust_self_signed value",
			enabled: true,
			specs:   []string{"a=h,trust_self_signed=1"},
			exact:   "--relay option 1: trust_self_signed must be true or false",
		},
		{
			name:    "second relay option position",
			enabled: true,
			specs:   []string{"a=h", "Bad=h"},
			want:    []string{"--relay option 2"},
		},
		{
			name:    "empty field segment",
			enabled: true,
			specs:   []string{"a=h,"},
			want:    []string{"--relay option 1", "unknown field"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts, err := parseMCPEmbedded(tt.enabled, tt.persist, tt.specs, newFakeMCPEnv(nil).mcpEnv())
			if err == nil {
				t.Fatalf("parseMCPEmbedded returned no error, want a usage error")
			}
			if opts != nil {
				t.Fatalf("parseMCPEmbedded returned options %+v with an error, want nil", opts)
			}
			if tt.exact != "" && err.Error() != tt.exact {
				t.Errorf("error = %q, want exactly %q", err.Error(), tt.exact)
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err.Error(), want)
				}
			}
			for _, notWant := range tt.notWant {
				if strings.Contains(err.Error(), notWant) {
					t.Errorf("error %q contains %q, want it omitted", err.Error(), notWant)
				}
			}
		})
	}
}

// TestParseMCPEmbeddedEntries checks the entries and their defaults in option
// order, with the address as typed and each entry naming its API key variable.
func TestParseMCPEmbeddedEntries(t *testing.T) {
	env := newFakeMCPEnv(map[string]string{
		"PEERS_RELAY_API_KEY_CI_RELAY": "prk_ci",
		"PEERS_RELAY_API_KEY_B":        "prk_b",
	})
	opts, err := parseMCPEmbedded(true, persistDirValue{value: "/persist", count: 1}, []string{
		"ci-relay=relay.example.com:7443",
		"b=10.0.0.1,register=false,trust_self_signed=true",
	}, env.mcpEnv())
	if err != nil {
		t.Fatalf("parseMCPEmbedded: %v", err)
	}
	if !opts.Enabled {
		t.Error("Enabled = false, want true")
	}
	if opts.PersistDir != "/persist" {
		t.Errorf("PersistDir = %q, want /persist", opts.PersistDir)
	}
	want := []config.RelayEntry{
		{Name: "ci-relay", Address: "relay.example.com:7443", APIKeyEnv: "PEERS_RELAY_API_KEY_CI_RELAY", Register: true},
		{Name: "b", Address: "10.0.0.1", APIKeyEnv: "PEERS_RELAY_API_KEY_B", Register: false, TrustSelfSigned: true},
	}
	if len(opts.Relays) != len(want) {
		t.Fatalf("len(Relays) = %d, want %d (%+v)", len(opts.Relays), len(want), opts.Relays)
	}
	for i := range want {
		if opts.Relays[i] != want[i] {
			t.Errorf("Relays[%d] = %+v, want %+v", i, opts.Relays[i], want[i])
		}
	}
	if got, ok := opts.LookupEnv("PEERS_RELAY_API_KEY_CI_RELAY"); !ok || got != "prk_ci" {
		t.Errorf("LookupEnv(CI_RELAY) = %q, %v; want prk_ci, true", got, ok)
	}
}

// TestParseMCPEmbeddedLookupEnv checks that an unset or empty key variable is
// returned to config as it is, not as a parse error, and that a variable of a
// stored entry is read from the process environment and removed.
func TestParseMCPEmbeddedLookupEnv(t *testing.T) {
	for _, tt := range []struct {
		name   string
		vars   map[string]string
		want   string
		wantOK bool
	}{
		{"unset", nil, "", false},
		{"empty", map[string]string{"PEERS_RELAY_API_KEY_CI_RELAY": ""}, "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newFakeMCPEnv(tt.vars)
			opts, err := parseMCPEmbedded(true, persistDirValue{}, []string{"ci-relay=h"}, env.mcpEnv())
			if err != nil {
				t.Fatalf("parseMCPEmbedded: %v", err)
			}
			got, ok := opts.LookupEnv("PEERS_RELAY_API_KEY_CI_RELAY")
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("LookupEnv = %q, %v; want %q, %v", got, ok, tt.want, tt.wantOK)
			}
		})
	}

	env := newFakeMCPEnv(map[string]string{"CI_RELAY_KEY": "prk_stored", "PEERS_OTHER": "keep"})
	opts, err := parseMCPEmbedded(true, persistDirValue{}, nil, env.mcpEnv())
	if err != nil {
		t.Fatalf("parseMCPEmbedded: %v", err)
	}
	if got, ok := opts.LookupEnv("CI_RELAY_KEY"); !ok || got != "prk_stored" {
		t.Errorf("LookupEnv(CI_RELAY_KEY) = %q, %v; want prk_stored, true", got, ok)
	}
	if _, ok := env.vars["CI_RELAY_KEY"]; ok {
		t.Error("CI_RELAY_KEY was not removed after LookupEnv read it")
	}
	// A second entry naming the same variable gets the value read once.
	if got, ok := opts.LookupEnv("CI_RELAY_KEY"); !ok || got != "prk_stored" {
		t.Errorf("second LookupEnv(CI_RELAY_KEY) = %q, %v; want prk_stored, true", got, ok)
	}
	if got := env.vars["PEERS_OTHER"]; got != "keep" {
		t.Errorf("PEERS_OTHER = %q, want it untouched", got)
	}
}

// TestParseMCPEmbeddedRemovesVariables checks that every
// PEERS_RELAY_API_KEY_* variable is removed, including one that names no entry,
// that a stored entry's variable is removed when LookupEnv reads it, and that
// other variables stay.
func TestParseMCPEmbeddedRemovesVariables(t *testing.T) {
	env := newFakeMCPEnv(map[string]string{
		"PEERS_RELAY_API_KEY_CI_RELAY": "prk_ci",
		"PEERS_RELAY_API_KEY_UNUSED":   "prk_unused",
		"CI_RELAY_KEY":                 "prk_stored",
		"PEERS_OTHER":                  "keep",
	})
	opts, err := parseMCPEmbedded(true, persistDirValue{}, []string{"ci-relay=h"}, env.mcpEnv())
	if err != nil {
		t.Fatalf("parseMCPEmbedded: %v", err)
	}
	for _, name := range []string{"PEERS_RELAY_API_KEY_CI_RELAY", "PEERS_RELAY_API_KEY_UNUSED"} {
		if _, ok := env.vars[name]; ok {
			t.Errorf("%s was not removed", name)
		}
	}
	if got, ok := opts.LookupEnv("CI_RELAY_KEY"); !ok || got != "prk_stored" {
		t.Errorf("LookupEnv(CI_RELAY_KEY) = %q, %v; want prk_stored, true", got, ok)
	}
	if _, ok := env.vars["CI_RELAY_KEY"]; ok {
		t.Error("CI_RELAY_KEY was not removed")
	}
	if got := env.vars["PEERS_OTHER"]; got != "keep" {
		t.Errorf("PEERS_OTHER = %q, want it untouched", got)
	}
}

// TestParseMCPEmbeddedRemovesVariablesOnMissingKey checks that removal still
// happens when an entry's key is missing.
func TestParseMCPEmbeddedRemovesVariablesOnMissingKey(t *testing.T) {
	env := newFakeMCPEnv(map[string]string{"PEERS_RELAY_API_KEY_UNUSED": "prk_unused"})
	opts, err := parseMCPEmbedded(true, persistDirValue{}, []string{"ci-relay=h"}, env.mcpEnv())
	if err != nil {
		t.Fatalf("parseMCPEmbedded: %v", err)
	}
	if got, ok := opts.LookupEnv("PEERS_RELAY_API_KEY_CI_RELAY"); got != "" || ok {
		t.Errorf("LookupEnv(missing) = %q, %v; want the unset answer", got, ok)
	}
	if _, ok := env.vars["PEERS_RELAY_API_KEY_UNUSED"]; ok {
		t.Error("PEERS_RELAY_API_KEY_UNUSED was not removed")
	}
}

// TestParseMCPEmbeddedWithoutFlag checks that without --embedded-broker no
// variable is read or removed and the options stay empty.
func TestParseMCPEmbeddedWithoutFlag(t *testing.T) {
	env := newFakeMCPEnv(map[string]string{"PEERS_RELAY_API_KEY_X": "keep"})
	opts, err := parseMCPEmbedded(false, persistDirValue{}, nil, env.mcpEnv())
	if err != nil {
		t.Fatalf("parseMCPEmbedded: %v", err)
	}
	if opts.Enabled || opts.PersistDir != "" || len(opts.Relays) != 0 || opts.LookupEnv != nil {
		t.Errorf("opts = %+v, want the zero options", opts)
	}
	if len(env.removed) != 0 {
		t.Errorf("removed %v, want nothing", env.removed)
	}
	if got := env.vars["PEERS_RELAY_API_KEY_X"]; got != "keep" {
		t.Errorf("PEERS_RELAY_API_KEY_X = %q, want it untouched", got)
	}
}
