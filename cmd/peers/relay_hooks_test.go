package main

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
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
// Paths hook returns the very files peers service run --relay uses.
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
			if hooks.ConfigTemplate == nil {
				t.Error("ConfigTemplate hook is nil")
			}
			if hooks.UsersTemplate == nil {
				t.Error("UsersTemplate hook is nil")
			}
			if hooks.CertificateNamed == nil {
				t.Error("CertificateNamed hook is nil")
			}
			if hooks.Listen == nil {
				t.Error("Listen hook is nil")
			}
			if hooks.ReadStatus == nil {
				t.Error("ReadStatus hook is nil")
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

// TestRelayServiceHooksUseTheRelayModule checks the template, certificate and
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
	template := filepath.Join(dir, "template.yaml")
	if err := os.WriteFile(template, relay.ConfigTemplate(), 0o600); err != nil {
		t.Fatal(err)
	}
	named, err := hooks.CertificateNamed(template)
	if err != nil {
		t.Fatalf("CertificateNamed(template): %v", err)
	}
	if named {
		t.Error("CertificateNamed(template) = true, want false")
	}
	listen, err := hooks.Listen(template)
	if err != nil {
		t.Fatalf("Listen(template): %v", err)
	}
	if listen != ":17444" {
		t.Errorf("Listen(template) = %q, want %q", listen, ":17444")
	}

	configured := filepath.Join(dir, "configured.yaml")
	config := "relay:\n" +
		"  listen: \"127.0.0.1:20444\"\n" +
		"  tls_cert_file: /etc/peers/relay.crt\n" +
		"  tls_key_file: /etc/peers/relay.key\n"
	if err := os.WriteFile(configured, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	named, err = hooks.CertificateNamed(configured)
	if err != nil {
		t.Fatalf("CertificateNamed(configured): %v", err)
	}
	if !named {
		t.Error("CertificateNamed(configured) = false, want true")
	}
	listen, err = hooks.Listen(configured)
	if err != nil {
		t.Fatalf("Listen(configured): %v", err)
	}
	if listen != "127.0.0.1:20444" {
		t.Errorf("Listen(configured) = %q, want %q", listen, "127.0.0.1:20444")
	}

	if _, err := hooks.CertificateNamed(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("CertificateNamed(missing) = nil error, want the load error")
	}
	if _, err := hooks.Listen(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("Listen(missing) = nil error, want the load error")
	}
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
  "version": "0.8.0",
  "available_version": "0.9.0",
  "level": "user",
  "started_at": "2026-12-03T10:00:00Z",
  "updated_at": "2026-12-03T10:05:00Z",
  "listen": ":17444",
  "certificate_fingerprint": "SHA256:abc",
  "certificate_not_after": "2027-03-03T00:00:00Z",
  "users": 2,
  "keys": 3,
  "users_watch": "failed: injected",
  "users_watch_failed_since": "2026-12-03T10:04:00Z",
  "registrations": 4,
  "relayed_connections": 5,
  "throttled_connections": 6,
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
		PID:                    4242,
		Version:                "0.8.0",
		AvailableVersion:       "0.9.0",
		Listen:                 ":17444",
		StartedAt:              time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		UpdatedAt:              time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC),
		CertificateNotAfter:    time.Date(2027, 3, 3, 0, 0, 0, 0, time.UTC),
		CertificateFingerprint: "SHA256:abc",
		Users:                  2,
		Keys:                   3,
		UsersWatch:             "failed: injected",
		UsersWatchFailedSince:  time.Date(2026, 12, 3, 10, 4, 0, 0, time.UTC),
		Registrations:          4,
		RelayedConnections:     5,
		ThrottledConnections:   6,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ReadStatus = %+v, want %+v", got, want)
	}

	if _, err := opts.Relay.ReadStatus(filepath.Join(dir, "missing.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadStatus(missing) error = %v, want one matching fs.ErrNotExist", err)
	}
}
