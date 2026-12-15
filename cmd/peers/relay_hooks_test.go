package main

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/service"
)

// withRelayOptionsEUID makes the options builder report euid, so the relay
// options resolve their paths for that account.
func withRelayOptionsEUID(t *testing.T, euid int) {
	t.Helper()
	previous := defaultOptionsFn
	defaultOptionsFn = func(level service.Level) (service.Options, error) {
		return service.Options{Level: level, EUID: euid}, nil
	}
	t.Cleanup(func() { defaultOptionsFn = previous })
}

// TestRelayServiceOptionsBindTheRelayHooks checks that the relay options carry
// the relay kind, the level, every hook and a readiness probe, and that the
// Paths hook returns the very files the relay run uses.
func TestRelayServiceOptionsBindTheRelayHooks(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cases := []struct {
		name  string
		euid  int
		level service.Level
	}{
		{"user", 1000, service.LevelUser},
		{"root", 0, service.LevelSystem},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withRelayOptionsEUID(t, tc.euid)

			opts, err := relayServiceOptions(tc.level)
			if err != nil {
				t.Fatalf("relayServiceOptions(%v): %v", tc.level, err)
			}
			if opts.Kind != service.KindRelay {
				t.Errorf("Kind = %v, want KindRelay", opts.Kind)
			}
			if opts.Level != tc.level {
				t.Errorf("Level = %v, want %v", opts.Level, tc.level)
			}
			if opts.Ready == nil {
				t.Error("Ready is nil")
			}
			hooks := opts.Relay
			if hooks.Paths == nil {
				t.Fatal("Paths hook is nil")
			}
			if hooks.Account == nil {
				t.Fatal("Account hook is nil")
			}
			if hooks.ConfigTemplate == nil {
				t.Error("ConfigTemplate hook is nil")
			}
			if hooks.UsersTemplate == nil {
				t.Error("UsersTemplate hook is nil")
			}
			if hooks.AddressSet == nil {
				t.Error("AddressSet hook is nil")
			}
			if hooks.Listen == nil {
				t.Error("Listen hook is nil")
			}
			if hooks.DataDir == nil {
				t.Error("DataDir hook is nil")
			}
			if hooks.ReadStatus == nil {
				t.Error("ReadStatus hook is nil")
			}
			if hooks.V1StatusFiles == nil {
				t.Error("V1StatusFiles hook is nil")
			}

			wantUser, wantGroup := relay.Account()
			if user, group := hooks.Account(); user != wantUser || group != wantGroup {
				t.Errorf("Account() = (%q, %q), want (%q, %q)", user, group, wantUser, wantGroup)
			}

			want, err := relayRunPaths(tc.euid)
			if err != nil {
				t.Fatalf("relayRunPaths(%d): %v", tc.euid, err)
			}
			got := hooks.Paths(tc.euid)
			if got.ConfigFile != want.ConfigFile ||
				got.UsersFile != want.UsersFile ||
				got.DataDir != want.DataDir ||
				got.LockFile != want.LockFile ||
				got.StatusFile != want.StatusFile {
				t.Errorf("Paths(%d) = %+v, want %+v", tc.euid, got, want)
			}
		})
	}
}

// TestRelayServiceOptionsBuildReadinessAfterTheHooksAreBound checks that the
// readiness probe closes over the bound hooks: fake options that carry no relay
// hooks must still get a probe that answers from the hook the builder bound,
// not one that fails because it captured the hooks before they were set.
func TestRelayServiceOptionsBuildReadinessAfterTheHooksAreBound(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	root := t.TempDir()
	previous := defaultOptionsFn
	defaultOptionsFn = func(level service.Level) (service.Options, error) {
		return service.Options{Level: level, EUID: 1000, Root: root}, nil
	}
	t.Cleanup(func() { defaultOptionsFn = previous })

	opts, err := relayServiceOptions(service.LevelUser)
	if err != nil {
		t.Fatalf("relayServiceOptions: %v", err)
	}
	if opts.Ready == nil {
		t.Fatal("Ready is nil")
	}
	state, err := opts.Ready(context.Background(), os.Getpid())
	if err != nil {
		t.Fatalf("Ready: %v, want the bound hooks to answer", err)
	}
	if state.Ready {
		t.Errorf("Ready = %+v, want nothing answered yet for an absent status record", state)
	}
}

// TestRelayServiceHooksUseTheRelayModule checks the template, address and
// listen hooks against the relay module's own functions.
func TestRelayServiceHooksUseTheRelayModule(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	withRelayOptionsEUID(t, 1000)
	opts, err := relayServiceOptions(service.LevelUser)
	if err != nil {
		t.Fatalf("relayServiceOptions: %v", err)
	}
	hooks := opts.Relay

	if got, want := hooks.ConfigTemplate(), relay.ConfigTemplate(); !bytes.Equal(got, want) {
		t.Errorf("ConfigTemplate() = %q, want the relay module's template %q", got, want)
	}
	if got, want := hooks.UsersTemplate(), relayusers.Template(); !bytes.Equal(got, want) {
		t.Errorf("UsersTemplate() = %q, want the relay module's template %q", got, want)
	}

	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	template := filepath.Join(dir, "template.yaml")
	if err := os.WriteFile(template, relay.ConfigTemplate(), 0o600); err != nil {
		t.Fatal(err)
	}
	set, err := hooks.AddressSet(template)
	if err != nil {
		t.Fatalf("AddressSet(template): %v", err)
	}
	if set {
		t.Error("AddressSet(template) = true, want false")
	}
	listen, err := hooks.Listen(template)
	if err != nil {
		t.Fatalf("Listen(template): %v", err)
	}
	if listen != ":443" {
		t.Errorf("Listen(template) = %q, want %q", listen, ":443")
	}

	configured := write("configured.yaml", "relay:\n"+
		"  address: relay.example.test:17444\n"+
		"  listen: \"127.0.0.1:20444\"\n"+
		"  data_dir: /srv/relay-data\n")
	set, err = hooks.AddressSet(configured)
	if err != nil {
		t.Fatalf("AddressSet(configured): %v", err)
	}
	if !set {
		t.Error("AddressSet(configured) = false, want true")
	}
	listen, err = hooks.Listen(configured)
	if err != nil {
		t.Fatalf("Listen(configured): %v", err)
	}
	if listen != "127.0.0.1:20444" {
		t.Errorf("Listen(configured) = %q, want %q", listen, "127.0.0.1:20444")
	}
	if dir, set, err := hooks.DataDir(configured); err != nil || !set || dir != "/srv/relay-data" {
		t.Errorf("DataDir(configured) = %q, %v, %v; want /srv/relay-data, true, nil", dir, set, err)
	}
	if dir, set, err := hooks.DataDir(template); err != nil || set || dir != "" {
		t.Errorf("DataDir(template) = %q, %v, %v; want unset", dir, set, err)
	}

	// A file that parses without relay.address answers false, with no error,
	// whatever the keys the relay would refuse once relay.address is set.
	for name, content := range map[string]string{
		"cross-key failure": "relay:\n  max_connections: 1\n",
		"unknown key":       "relay:\n  example: 1\n",
	} {
		path := write(strings.ReplaceAll(name, " ", "-")+".yaml", content)
		set, err := hooks.AddressSet(path)
		if err != nil {
			t.Errorf("AddressSet(%s): %v, want no error", name, err)
			continue
		}
		if set {
			t.Errorf("AddressSet(%s) = true, want false", name)
		}
	}

	// A file that cannot be read or does not parse is an error.
	for name, content := range map[string]string{
		"alias":         "relay: &r\n  tls: off\nlimits: *r\n",
		"two documents": "relay:\n  tls: off\n---\nrelay:\n  tls: off\n",
	} {
		path := write(strings.ReplaceAll(name, " ", "-")+".yaml", content)
		if _, err := hooks.AddressSet(path); err == nil {
			t.Errorf("AddressSet(%s) = nil error, want the parse error", name)
		}
	}
	if _, err := hooks.AddressSet(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("AddressSet(missing) = nil error, want the read error")
	}
	if _, err := hooks.Listen(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("Listen(missing) = nil error, want the load error")
	}
}

// TestRelayServiceHooksV1StatusFiles checks that the version 1 status records
// are bound at the system level only, over the relay module's path and reader.
func TestRelayServiceHooksV1StatusFiles(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	withRelayOptionsEUID(t, 0)
	opts, err := relayServiceOptions(service.LevelSystem)
	if err != nil {
		t.Fatalf("relayServiceOptions: %v", err)
	}
	if got := opts.Relay.V1StatusFiles(service.LevelUser); len(got) != 0 {
		t.Errorf("V1StatusFiles(user) = %+v, want none", got)
	}
	files := opts.Relay.V1StatusFiles(service.LevelSystem)
	if len(files) != 1 {
		t.Fatalf("V1StatusFiles(system) = %+v, want one entry", files)
	}
	if got, want := files[0].Path, relay.V1SystemStatusFile(); got != want {
		t.Errorf("Path = %q, want %q", got, want)
	}

	previous := readV1SystemStatus
	t.Cleanup(func() { readV1SystemStatus = previous })
	var asked string
	readV1SystemStatus = func(path string) (relay.Status, error) {
		asked = path
		return relay.Status{
			PID:      4242,
			Version:  "0.9.0",
			Warnings: []relay.Warning{{Code: "address_not_set", Message: "relay.address is not set"}},
		}, nil
	}
	path := filepath.Join(t.TempDir(), "relay-status.json")
	got, err := files[0].Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if asked != path {
		t.Errorf("Read asked the reader for %q, want %q", asked, path)
	}
	want := service.RelayStatus{
		PID:     4242,
		Version: "0.9.0",
		Warnings: []service.RelayWarning{
			{Code: "address_not_set", Message: "relay.address is not set"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Read = %+v, want %+v", got, want)
	}

	// A record owned by this account is refused, because a relay holding or
	// serving at the system level writes it as root. As root the record it
	// writes is root's, so that refusal is observable only from an
	// unprivileged account.
	readV1SystemStatus = previous
	t.Run("record owned by this account", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("a record written as root is owned by root, so the root-owner refusal needs a record owned by an unprivileged account")
		}
		owned := filepath.Join(t.TempDir(), "relay-status.json")
		if err := os.WriteFile(owned, []byte(`{"pid": 4242}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := files[0].Read(owned); err == nil {
			t.Error("Read of a record owned by this account = nil error, want the root-owner refusal")
		} else if !strings.Contains(err.Error(), "not by root") {
			t.Errorf("Read error = %q, want it to name the root owner", err)
		}
	})
}

// TestRelayServiceHooksReadStatus checks the status hook against a status
// record and the not-found convention.
func TestRelayServiceHooksReadStatus(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	withRelayOptionsEUID(t, 1000)
	opts, err := relayServiceOptions(service.LevelUser)
	if err != nil {
		t.Fatalf("relayServiceOptions: %v", err)
	}

	dir := t.TempDir()
	statusFile := filepath.Join(dir, "relay-status.json")
	record := `{
  "pid": 4242,
  "version": "0.9.0",
  "available_version": "0.9.1",
  "level": "user",
  "started_at": "2026-12-03T10:00:00Z",
  "updated_at": "2026-12-03T10:05:00Z",
  "listen": ":17444",
  "data_dir": "/srv/relay-data",
  "address": "relay.example.com:17444",
  "tls": "self_signed",
  "self_signed_not_after": "2027-03-03T00:00:00Z",
  "pending_restart": ["relay.tls", "relay.listen"],
  "users": 2,
  "keys": 3,
  "config_digest": "sha256:0123456789abcdef",
  "connections": 7,
  "unauthenticated": 1,
  "evictions": 8,
  "registrations": 4,
  "pending_dials": 9,
  "relayed_connections": 5,
  "max_relayed_connections": 512,
  "throttled_connections": 6,
  "relay_throttled_connections": 10,
  "warnings": [
    {"code": "users_watch_failed", "message": "watching the users and keys file has failed since 2026-12-03T10:04:00Z: injected; the relay reads the file every 2 seconds"},
    {"code": "address_not_set", "message": "relay.address is not set"}
  ],
  "bytes_forwarded": 1258291,
  "memory": {
    "available": 335544320,
    "source": "cgroup",
    "required": 192937984,
    "share": 50,
    "per_relayed_connection": 245760
  },
  "usage": [
    {
      "user": "alice",
      "registrations": 1,
      "relayed_connections": 2,
      "control_connections": 3,
      "bytes_sent": 2048,
      "relayed_connections_opened": 4,
      "throttled_ms": 1500,
      "since": "2026-12-03T09:00:00Z",
      "quota": 10485760,
      "quota_used": 2048,
      "quota_resets_at": "2027-01-01T00:00:00Z"
    },
    {
      "user": "bob",
      "registrations": 0,
      "relayed_connections": 0,
      "control_connections": 0,
      "bytes_sent": 0,
      "relayed_connections_opened": 0,
      "throttled_ms": 0
    }
  ],
  "unknown": "ignored"
}`
	if err := os.WriteFile(statusFile, []byte(record), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := opts.Relay.ReadStatus(statusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	want := service.RelayStatus{
		PID:                       4242,
		Version:                   "0.9.0",
		AvailableVersion:          "0.9.1",
		Listen:                    ":17444",
		DataDir:                   "/srv/relay-data",
		Address:                   "relay.example.com:17444",
		TLS:                       "self_signed",
		SelfSignedNotAfter:        time.Date(2027, 3, 3, 0, 0, 0, 0, time.UTC),
		PendingRestart:            []string{"relay.tls", "relay.listen"},
		StartedAt:                 time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:                 time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC),
		Users:                     2,
		Keys:                      3,
		ConfigDigest:              "sha256:0123456789abcdef",
		Connections:               7,
		Unauthenticated:           1,
		Evictions:                 8,
		Registrations:             4,
		PendingDials:              9,
		RelayedConnections:        5,
		MaxRelayedConnections:     512,
		ThrottledConnections:      6,
		RelayThrottledConnections: 10,
		BytesForwarded:            1258291,
		Memory: service.RelayMemory{
			Available:            335544320,
			Source:               "cgroup",
			Required:             192937984,
			Share:                50,
			PerRelayedConnection: 245760,
		},
		Usage: []service.RelayUserUsage{
			{
				User:                     "alice",
				Registrations:            1,
				RelayedConnections:       2,
				ControlConnections:       3,
				BytesSent:                2048,
				RelayedConnectionsOpened: 4,
				Throttled:                1500 * time.Millisecond,
				Since:                    time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC),
				Quota:                    10485760,
				QuotaUsed:                2048,
				QuotaResetsAt:            time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
			},
			{User: "bob"},
		},
		Warnings: []service.RelayWarning{
			{Code: "users_watch_failed", Message: "watching the users and keys file has failed since 2026-12-03T10:04:00Z: injected; the relay reads the file every 2 seconds"},
			{Code: "address_not_set", Message: "relay.address is not set"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ReadStatus = %+v, want %+v", got, want)
	}

	if _, err := opts.Relay.ReadStatus(filepath.Join(dir, "missing.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadStatus(missing) error = %v, want one matching fs.ErrNotExist", err)
	}
}

// TestRelayServiceHooksReadStatusWithoutUsageAndMemory checks that a record
// without the bytes forwarded, memory and usage fields maps to zero values and
// no usage.
func TestRelayServiceHooksReadStatusWithoutUsageAndMemory(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	withRelayOptionsEUID(t, 1000)
	opts, err := relayServiceOptions(service.LevelUser)
	if err != nil {
		t.Fatalf("relayServiceOptions: %v", err)
	}

	dir := t.TempDir()
	statusFile := filepath.Join(dir, "relay-status.json")
	if err := os.WriteFile(statusFile, []byte(`{"pid": 4242, "version": "0.9.0"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := opts.Relay.ReadStatus(statusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if got.BytesForwarded != 0 {
		t.Errorf("BytesForwarded = %d, want 0", got.BytesForwarded)
	}
	if got.Memory != (service.RelayMemory{}) {
		t.Errorf("Memory = %+v, want the zero value", got.Memory)
	}
	if got.Usage != nil {
		t.Errorf("Usage = %+v, want nil", got.Usage)
	}
}
