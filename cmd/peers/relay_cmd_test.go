package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

const (
	systemUsersFile = "/etc/peers/relay-users.yaml"
	userUsersFile   = "/home/alice/.peers/relay-users.yaml"
)

func newRelayTestApp(euid int, bind func(*deps)) (*app, *bytes.Buffer, *bytes.Buffer) {
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	d := deps{
		euid:            func() int { return euid },
		relayStatusFile: func(int) (string, error) { return "/run/peers/relay-status.json", nil },
		relayPaths:      func(int) (relay.Paths, error) { return relay.Paths{}, nil },
		relayUsage:      func(relay.Paths) relay.UsageListing { return relay.UsageListing{NoneSaved: true} },
		relayConnectSettings: func(int) (string, relay.ConnectSettings, error) {
			return "/etc/peers/relay.yaml", relay.ConnectSettings{}, nil
		},
		relayWaitAdopted: func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
			return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
		},
	}
	if bind != nil {
		bind(&d)
	}
	return &app{
		stdin:   strings.NewReader(""),
		stdout:  stdout,
		stderr:  stderr,
		version: "dev",
		deps:    d,
	}, stdout, stderr
}

func relayPathFor(lvl relay.Level) string {
	if lvl == relay.LevelSystem {
		return systemUsersFile
	}
	return userUsersFile
}

func TestRelayUserAdd(t *testing.T) {
	tests := []struct {
		name string
		euid int
		lvl  relay.Level
		want string
	}{
		{
			name: "system",
			euid: 0,
			lvl:  relay.LevelSystem,
			want: "Created relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.\n",
		},
		{
			name: "user",
			euid: 1000,
			lvl:  relay.LevelUser,
			want: "Created relay user alice in the user-level relay's users file /home/alice/.peers/relay-users.yaml.\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			var targetEUID int
			var gotPath, gotName, gotNote string
			a, stdout, stderr := newRelayTestApp(tc.euid, func(d *deps) {
				d.relayUsersFile = func(euid int) (relay.Level, string, error) {
					targetEUID = euid
					return tc.lvl, path, nil
				}
				d.relayAddUser = func(p, name, note string, _ *relayusers.IssueRequest) (*relayusers.Issued, error) {
					gotPath, gotName, gotNote = p, name, note
					return nil, nil
				}
			})

			if code := a.run(context.Background(), []string{"relay", "user", "add", "alice", "--note", "home lab"}); code != exitOK {
				t.Fatalf("run(relay user add) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			if targetEUID != tc.euid {
				t.Errorf("relayUsersFile received euid %d, want %d", targetEUID, tc.euid)
			}
			if gotPath != path || gotName != "alice" || gotNote != "home lab" {
				t.Errorf("relayAddUser received (%q, %q, %q), want (%q, %q, %q)",
					gotPath, gotName, gotNote, path, "alice", "home lab")
			}
		})
	}
}

func TestRelayUserDisableAndEnable(t *testing.T) {
	tests := []struct {
		name    string
		verb    string
		disable bool
		changed bool
		lvl     relay.Level
		want    string
	}{
		{
			name: "disable system", verb: "disable", disable: true, changed: true, lvl: relay.LevelSystem,
			want: "Disabled relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"No system-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "disable already user", verb: "disable", disable: true, changed: false, lvl: relay.LevelUser,
			want: "Relay user alice is already disabled; the user-level relay's users file /home/alice/.peers/relay-users.yaml was not changed.\n",
		},
		{
			name: "enable system", verb: "enable", disable: false, changed: true, lvl: relay.LevelSystem,
			want: "Enabled relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"No system-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "enable already user", verb: "enable", disable: false, changed: false, lvl: relay.LevelUser,
			want: "Relay user alice is already enabled; the user-level relay's users file /home/alice/.peers/relay-users.yaml was not changed.\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			var gotDisabled bool
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return tc.lvl, path, nil }
				d.relaySetDisabled = func(p, name string, disabled bool) (bool, string, error) {
					if p != path || name != "alice" {
						t.Errorf("relaySetDisabled received (%q, %q), want (%q, %q)", p, name, path, "alice")
					}
					gotDisabled = disabled
					return tc.changed, "", nil
				}
			})

			if code := a.run(context.Background(), []string{"relay", "user", tc.verb, "alice"}); code != exitOK {
				t.Fatalf("run(relay user %s) = %d, want %d (stderr %q)", tc.verb, code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if gotDisabled != tc.disable {
				t.Errorf("relaySetDisabled received disabled=%t, want %t", gotDisabled, tc.disable)
			}
		})
	}
}

func TestRelayUserRemove(t *testing.T) {
	tests := []struct {
		name string
		lvl  relay.Level
		keys int
		want string
	}{
		{
			name: "system no key", lvl: relay.LevelSystem, keys: 0,
			want: "Removed relay user alice from the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"No system-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "system one key", lvl: relay.LevelSystem, keys: 1,
			want: "Removed relay user alice and its relay API key from the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"No system-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "system two keys", lvl: relay.LevelSystem, keys: 2,
			want: "Removed relay user alice and its 2 relay API keys from the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"No system-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "user no key", lvl: relay.LevelUser, keys: 0,
			want: "Removed relay user alice from the user-level relay's users file /home/alice/.peers/relay-users.yaml.\n" +
				"No user-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "user one key", lvl: relay.LevelUser, keys: 1,
			want: "Removed relay user alice and its relay API key from the user-level relay's users file /home/alice/.peers/relay-users.yaml.\n" +
				"No user-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "user three keys", lvl: relay.LevelUser, keys: 3,
			want: "Removed relay user alice and its 3 relay API keys from the user-level relay's users file /home/alice/.peers/relay-users.yaml.\n" +
				"No user-level relay is running; the change takes effect when the relay starts.\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return tc.lvl, path, nil }
				d.relayRemoveUser = func(string, string) (int, string, error) { return tc.keys, "", nil }
			})

			if code := a.run(context.Background(), []string{"relay", "user", "remove", "alice"}); code != exitOK {
				t.Fatalf("run(relay user remove) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRelayUserList(t *testing.T) {
	users := []relayUserRow{
		{Name: "carol", Disabled: true, Keys: 0},
		{Name: "alice", Note: "home lab", Keys: 2},
	}
	tests := []struct {
		name  string
		usage func(relay.Paths) relay.UsageListing
		want  string
	}{
		{
			name: "running relay",
			usage: func(relay.Paths) relay.UsageListing {
				return relay.UsageListing{Running: true, Users: map[string]relay.UserUsage{
					"alice": {User: "alice", Registrations: 2, RelayedConnections: 1, BytesSent: 4096},
				}}
			},
			want: "Relay users in the system-level relay's users file /etc/peers/relay-users.yaml:\n" +
				"  NAME   STATE     KEYS  REGISTRATIONS  CONNECTIONS  SENT   QUOTA  NOTE\n" +
				"  alice  enabled   2     2              1            4 KiB  -      home lab\n" +
				"  carol  disabled  0     -              -            -      -      -\n",
		},
		{
			name: "usage as saved at",
			usage: func(relay.Paths) relay.UsageListing {
				return relay.UsageListing{SavedAt: time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC),
					Users: map[string]relay.UserUsage{"alice": {BytesSent: 245760}}}
			},
			want: "Relay users in the system-level relay's users file /etc/peers/relay-users.yaml" +
				" (the relay is not running; usage as saved at 2026-12-05T10:15:00Z):\n" +
				"  NAME   STATE     KEYS  REGISTRATIONS  CONNECTIONS  SENT     QUOTA  NOTE\n" +
				"  alice  enabled   2     -              -            240 KiB  -      home lab\n" +
				"  carol  disabled  0     -              -            0 B      -      -\n",
		},
		{
			name:  "no usage saved",
			usage: func(relay.Paths) relay.UsageListing { return relay.UsageListing{NoneSaved: true} },
			want: "Relay users in the system-level relay's users file /etc/peers/relay-users.yaml" +
				" (the relay is not running; no usage saved yet):\n" +
				"  NAME   STATE     KEYS  REGISTRATIONS  CONNECTIONS  SENT  QUOTA  NOTE\n" +
				"  alice  enabled   2     -              -            0 B   -      home lab\n" +
				"  carol  disabled  0     -              -            0 B   -      -\n",
		},
		{
			name: "usage unavailable",
			usage: func(relay.Paths) relay.UsageListing {
				return relay.UsageListing{Unavailable: "/run/peers/relay-status.json does not parse"}
			},
			want: "Relay users in the system-level relay's users file /etc/peers/relay-users.yaml" +
				" (usage not shown: /run/peers/relay-status.json does not parse):\n" +
				"  NAME   STATE     KEYS  REGISTRATIONS  CONNECTIONS  SENT  QUOTA  NOTE\n" +
				"  alice  enabled   2     -              -            -     -      home lab\n" +
				"  carol  disabled  0     -              -            -     -      -\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotEUID int
			var gotPaths relay.Paths
			pathsCalled := false
			a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
				d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) { return users, nil, nil }
				d.relayPaths = func(euid int) (relay.Paths, error) {
					gotEUID = euid
					pathsCalled = true
					return relay.Paths{Level: relay.LevelSystem}, nil
				}
				d.relayUsage = func(p relay.Paths) relay.UsageListing {
					gotPaths = p
					return tc.usage(p)
				}
			})

			if code := a.run(context.Background(), []string{"relay", "user", "list"}); code != exitOK {
				t.Fatalf("run(relay user list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if !pathsCalled {
				t.Fatal("relayPaths was not called")
			}
			if gotEUID != 0 {
				t.Errorf("relayPaths received euid %d, want 0", gotEUID)
			}
			if gotPaths.Level != relay.LevelSystem {
				t.Errorf("relayUsage received level %v, want %v", gotPaths.Level, relay.LevelSystem)
			}
		})
	}

	t.Run("empty", func(t *testing.T) {
		a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
			d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
			d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) { return nil, nil, nil }
		})

		if code := a.run(context.Background(), []string{"relay", "user", "list"}); code != exitOK {
			t.Fatalf("run(relay user list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
		}
		want := "Relay users in the user-level relay's users file /home/alice/.peers/relay-users.yaml" +
			" (the relay is not running; no usage saved yet):\n" +
			"Relay users: none\n"
		if got := stdout.String(); got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
	})
}

func TestRelayKeyIssue(t *testing.T) {
	tests := []struct {
		name string
		lvl  relay.Level
		want string
	}{
		{
			name: "system",
			lvl:  relay.LevelSystem,
			want: "Issued relay API key 7k2m9x4q to relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs\n" +
				"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n" +
				"The running system-level relay (pid 4242) has adopted the key; it is in effect now.\n",
		},
		{
			name: "user",
			lvl:  relay.LevelUser,
			want: "Issued relay API key 7k2m9x4q to relay user alice in the user-level relay's users file /home/alice/.peers/relay-users.yaml.\n" +
				"prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs\n" +
				"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n" +
				"The running user-level relay (pid 4242) has adopted the key; it is in effect now.\n",
		},
	}
	const key = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			var gotNote string
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return tc.lvl, path, nil }
				d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
					return "/etc/peers/relay.yaml", relay.ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}, nil
				}
				d.relayIssueKey = func(p, user, note, _ string) (relayusers.Issued, error) {
					if p != path || user != "alice" {
						t.Errorf("relayIssueKey received (%q, %q), want (%q, %q)", p, user, path, "alice")
					}
					gotNote = note
					return relayusers.Issued{ID: "7k2m9x4q", Key: key}, nil
				}
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					return relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242}, nil
				}
			})

			if code := a.run(context.Background(), []string{"relay", "key", "issue", "alice", "--note", "laptop"}); code != exitOK {
				t.Fatalf("run(relay key issue) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if gotNote != "laptop" {
				t.Errorf("relayIssueKey received note %q, want %q", gotNote, "laptop")
			}
		})
	}
}

// TestRelayKeyIssueAdoptionLines checks each of the four adoption lines at both
// levels, for an enabled and a disabled relay user.
func TestRelayKeyIssueAdoptionLines(t *testing.T) {
	const (
		id  = "7k2m9x4q"
		key = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
	)
	cases := []struct {
		name     string
		lvl      relay.Level
		disabled bool
		result   relay.AdoptionResult
		want     string
	}{
		{"adopted enabled system", relay.LevelSystem, false, relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242},
			"The running system-level relay (pid 4242) has adopted the key; it is in effect now.\n"},
		{"adopted enabled user", relay.LevelUser, false, relay.AdoptionResult{Adoption: relay.Adopted, PID: 4243},
			"The running user-level relay (pid 4243) has adopted the key; it is in effect now.\n"},
		{"adopted disabled system", relay.LevelSystem, true, relay.AdoptionResult{Adoption: relay.Adopted, PID: 4244},
			"The running system-level relay (pid 4244) has adopted the key; it takes effect when relay user alice is enabled.\n"},
		{"adopted disabled user", relay.LevelUser, true, relay.AdoptionResult{Adoption: relay.Adopted, PID: 4245},
			"The running user-level relay (pid 4245) has adopted the key; it takes effect when relay user alice is enabled.\n"},
		{"not running enabled system", relay.LevelSystem, false, relay.AdoptionResult{Adoption: relay.NotRunning},
			"No system-level relay is running; the key takes effect when the relay starts.\n"},
		{"not running enabled user", relay.LevelUser, false, relay.AdoptionResult{Adoption: relay.NotRunning},
			"No user-level relay is running; the key takes effect when the relay starts.\n"},
		{"not running disabled system", relay.LevelSystem, true, relay.AdoptionResult{Adoption: relay.NotRunning},
			"No system-level relay is running; the key takes effect when the relay starts and relay user alice is enabled.\n"},
		{"not running disabled user", relay.LevelUser, true, relay.AdoptionResult{Adoption: relay.NotRunning},
			"No user-level relay is running; the key takes effect when the relay starts and relay user alice is enabled.\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return tc.lvl, path, nil }
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return relayusers.Issued{ID: id, Key: key, UserDisabled: tc.disabled}, nil
				}
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					return tc.result, nil
				}
			})
			if code := a.run(context.Background(), []string{"relay", "key", "issue", "alice"}); code != exitOK {
				t.Fatalf("run(relay key issue) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
			if last := lines[len(lines)-1] + "\n"; last != tc.want {
				t.Errorf("last line = %q, want %q", last, tc.want)
			}
		})
	}
}

// TestRelayKeyIssueNotAdoptedFailure checks that an unconfirmed wait exits 1,
// keeps the key and the hint on standard output, and writes the exact failure
// to standard error without the key.
func TestRelayKeyIssueNotAdoptedFailure(t *testing.T) {
	const (
		id  = "7k2m9x4q"
		key = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
	)
	cases := []struct {
		name    string
		pid     int
		reason  string
		wantErr string
	}{
		{
			name:    "with pid",
			pid:     4242,
			reason:  "it did not report adopting it within 10s; check the relay's log",
			wantErr: "peers relay key issue: cannot confirm that the running system-level relay (pid 4242) adopted relay API key 7k2m9x4q: it did not report adopting it within 10s; check the relay's log; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts\n",
		},
		{
			name:    "without pid",
			pid:     0,
			reason:  "cannot read its status record /run/peers/relay-status.json: permission denied",
			wantErr: "peers relay key issue: cannot confirm that the running system-level relay adopted relay API key 7k2m9x4q: cannot read its status record /run/peers/relay-status.json: permission denied; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
				d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
					return "/etc/peers/relay.yaml", relay.ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}, nil
				}
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return relayusers.Issued{ID: id, Key: key}, nil
				}
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					return relay.AdoptionResult{}, &relay.NotAdoptedError{PID: tc.pid, Reason: tc.reason}
				}
			})
			if code := a.run(context.Background(), []string{"relay", "key", "issue", "alice"}); code != exitFailure {
				t.Fatalf("run(relay key issue) = %d, want %d (stderr %q)", code, exitFailure, stderr.String())
			}
			wantOut := "Issued relay API key " + id + " to relay user alice in the system-level relay's users file " + systemUsersFile + ".\n" +
				key + "\n" +
				"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n"
			if got := stdout.String(); got != wantOut {
				t.Errorf("stdout = %q, want %q", got, wantOut)
			}
			if got := strings.Count(stdout.String(), key); got != 1 {
				t.Errorf("stdout shows the key %d times, want once:\n%s", got, stdout.String())
			}
			if got := stderr.String(); got != tc.wantErr {
				t.Errorf("stderr = %q, want %q", got, tc.wantErr)
			}
			if strings.Contains(stderr.String(), key) {
				t.Errorf("stderr repeats the key: %q", stderr.String())
			}
		})
	}
}

// TestRelayKeyIssueWaitReceivesContext checks that the command passes its
// context, cancelled while it runs, to the adoption wait.
func TestRelayKeyIssueWaitReceivesContext(t *testing.T) {
	path := relayPathFor(relay.LevelUser)
	ctx, cancel := context.WithCancel(context.Background())
	var gotErr error
	a, _, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, path, nil }
		d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
			cancel()
			return relayusers.Issued{ID: "7k2m9x4q", Key: "prk_x"}, nil
		}
		d.relayWaitAdopted = func(waitCtx context.Context, _ relay.AdoptionRequest) (relay.AdoptionResult, error) {
			gotErr = waitCtx.Err()
			return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
		}
	})
	if code := a.run(ctx, []string{"relay", "key", "issue", "alice"}); code != exitOK {
		t.Fatalf("run(relay key issue) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	if !errors.Is(gotErr, context.Canceled) {
		t.Errorf("relayWaitAdopted context error = %v, want context.Canceled", gotErr)
	}
}

func TestRelayKeyList(t *testing.T) {
	t.Run("sorted table", func(t *testing.T) {
		a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
			d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
			d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) {
				return []relayUserRow{{Name: "alice"}, {Name: "bob"}}, []relayKeyRow{
					{ID: "b2", User: "bob", Note: "desk", Created: time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)},
					{ID: "a2", User: "alice", Note: "", Created: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)},
					{ID: "a1", User: "alice", Note: "laptop"},
				}, nil
			}
		})

		if code := a.run(context.Background(), []string{"relay", "key", "list"}); code != exitOK {
			t.Fatalf("run(relay key list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
		}
		want := "Relay API keys in the system-level relay's users file /etc/peers/relay-users.yaml:\n" +
			"  ID  USER   STATE   NOTE    CREATED\n" +
			"  a1  alice  active  laptop  -\n" +
			"  a2  alice  active  -       2026-12-03T10:00:00Z\n" +
			"  b2  bob    active  desk    2026-12-04T00:00:00Z\n"
		if got := stdout.String(); got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
	})

	t.Run("filtered by user", func(t *testing.T) {
		a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
			d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
			d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) {
				return []relayUserRow{{Name: "alice"}, {Name: "bob"}}, []relayKeyRow{
					{ID: "a1", User: "alice", Note: "laptop", Created: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)},
					{ID: "b1", User: "bob", Note: "desk", Created: time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)},
				}, nil
			}
		})

		if code := a.run(context.Background(), []string{"relay", "key", "list", "alice"}); code != exitOK {
			t.Fatalf("run(relay key list alice) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
		}
		want := "Relay API keys of relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml:\n" +
			"  ID  USER   STATE   NOTE    CREATED\n" +
			"  a1  alice  active  laptop  2026-12-03T10:00:00Z\n"
		if got := stdout.String(); got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
	})

	t.Run("revoked key listed with its state", func(t *testing.T) {
		a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
			d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
			d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) {
				return []relayUserRow{{Name: "alice"}}, []relayKeyRow{
					{ID: "a1", User: "alice", Revoked: time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)},
				}, nil
			}
		})

		if code := a.run(context.Background(), []string{"relay", "key", "list"}); code != exitOK {
			t.Fatalf("run(relay key list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
		}
		if line := relayRow(stdout.String(), "a1"); !strings.Contains(line, "revoked 2026-12-05T09:00:00Z") {
			t.Errorf("key row = %q, want its revoked state", line)
		}
	})

	t.Run("unknown user", func(t *testing.T) {
		a, stdout, stderr := newRelayTestApp(0, func(d *deps) {
			d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
			d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) {
				return []relayUserRow{{Name: "alice"}}, nil, nil
			}
		})

		if code := a.run(context.Background(), []string{"relay", "key", "list", "bob"}); code != exitFailure {
			t.Fatalf("run(relay key list bob) = %d, want %d (stderr %q)", code, exitFailure, stderr.String())
		}
		want := "peers relay key list: no relay user bob in /etc/peers/relay-users.yaml\n"
		if got := stderr.String(); got != want {
			t.Errorf("stderr = %q, want %q", got, want)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
	})

	t.Run("empty user level", func(t *testing.T) {
		a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
			d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
			d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) {
				return []relayUserRow{{Name: "alice"}}, nil, nil
			}
		})

		if code := a.run(context.Background(), []string{"relay", "key", "list"}); code != exitOK {
			t.Fatalf("run(relay key list) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
		}
		want := "Relay API keys in the user-level relay's users file /home/alice/.peers/relay-users.yaml:\n" +
			"Relay API keys: none\n"
		if got := stdout.String(); got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
	})
}

func TestRelayKeyRevoke(t *testing.T) {
	tests := []struct {
		name string
		lvl  relay.Level
		want string
	}{
		{
			name: "system",
			lvl:  relay.LevelSystem,
			want: "Revoked relay API key 7k2m9x4q of relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.\n" +
				"No system-level relay is running; the change takes effect when the relay starts.\n",
		},
		{
			name: "user",
			lvl:  relay.LevelUser,
			want: "Revoked relay API key 7k2m9x4q of relay user alice in the user-level relay's users file /home/alice/.peers/relay-users.yaml.\n" +
				"No user-level relay is running; the change takes effect when the relay starts.\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			var gotID string
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return tc.lvl, path, nil }
				d.relayRevokeKey = func(p, id string) (relayusers.Revoked, error) {
					if p != path {
						t.Errorf("relayRevokeKey received path %q, want %q", p, path)
					}
					gotID = id
					return relayusers.Revoked{User: "alice", Changed: true}, nil
				}
			})

			if code := a.run(context.Background(), []string{"relay", "key", "revoke", "7K2M9X4Q"}); code != exitOK {
				t.Fatalf("run(relay key revoke) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if gotID != "7k2m9x4q" {
				t.Errorf("relayRevokeKey received id %q, want the lowercased %q", gotID, "7k2m9x4q")
			}
		})
	}
}

// TestRelayKeyRevokeAlreadyRevoked checks that revoking a revoked key prints
// the already-revoked line, exits 0 and does not wait for adoption.
func TestRelayKeyRevokeAlreadyRevoked(t *testing.T) {
	calledWait := false
	a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
		d.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
			return relayusers.Revoked{User: "alice", Changed: false}, nil
		}
		d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
			calledWait = true
			return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
		}
	})
	if code := a.run(context.Background(), []string{"relay", "key", "revoke", "7k2m9x4q"}); code != exitOK {
		t.Fatalf("run(relay key revoke) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	want := "Relay API key 7k2m9x4q of relay user alice is already revoked; the user-level relay's users file /home/alice/.peers/relay-users.yaml was not changed.\n"
	if got := stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if calledWait {
		t.Error("an already-revoked key waited for adoption")
	}
}

// TestRelayKeyIssueKeyFile checks that a key written to a file is reported
// there and not shown.
func TestRelayKeyIssueKeyFile(t *testing.T) {
	keyFile := "/tmp/alice.key"
	a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
		d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
			return "/home/alice/.peers/relay.yaml", relay.ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}, nil
		}
		d.relayIssueKey = func(_, _, _, gotFile string) (relayusers.Issued, error) {
			if gotFile != keyFile {
				t.Errorf("relayIssueKey received key file %q, want %q", gotFile, keyFile)
			}
			return relayusers.Issued{ID: "7k2m9x4q", Hash: "sha256:x", KeyFile: keyFile}, nil
		}
		d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
			return relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242}, nil
		}
	})
	if code := a.run(context.Background(), []string{"relay", "key", "issue", "alice", "--key-file", keyFile}); code != exitOK {
		t.Fatalf("run(relay key issue --key-file) = %d, want %d (stderr %q)", code, exitOK, stderr.String())
	}
	want := "Issued relay API key 7k2m9x4q to relay user alice in the user-level relay's users file " + userUsersFile + ".\n" +
		"Wrote relay API key 7k2m9x4q to " + keyFile + ".\n" +
		"To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
		"  peers config relay add relay --address relay.example.test:17444 --key-file /tmp/alice.key --trust-self-signed\n" +
		"after copying /tmp/alice.key to that host with mode 0600.\n" +
		"The relay's certificate is self-signed; --trust-self-signed accepts it.\n" +
		"The running user-level relay (pid 4242) has adopted the key; it is in effect now.\n"
	if got := stdout.String(); got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if strings.Contains(stdout.String(), "This key is not shown again") {
		t.Error("the key-file output still says the key is not shown again")
	}
}

// TestRelayConnectHint checks every form of the hint after the key or the
// Wrote line, for both key-issuing commands.
func TestRelayConnectHint(t *testing.T) {
	const (
		id  = "7k2m9x4q"
		key = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
	)
	const (
		configFile = "/home/alice/.peers/relay.yaml"
		first      = "Issued relay API key " + id + " to relay user alice in the user-level relay's users file " + userUsersFile + ".\n"
		created    = "Created relay user alice in the user-level relay's users file " + userUsersFile + ".\n"
		adoption   = "The running user-level relay (pid 4242) has adopted the key; it is in effect now.\n"
	)
	wrote := func(path string) string { return "Wrote relay API key " + id + " to " + path + ".\n" }

	cases := []struct {
		name       string
		address    string
		selfSigned bool
		readErr    error
		noConfig   bool
		keyFile    string
		userAdd    bool
		wantHint   string
	}{
		{
			name:       "shown self_signed",
			address:    "relay.example.test:17444",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "shown on port 443 keeps the port",
			address:    "relay.example.test:443",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:443 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:    "shown tls off",
			address: "relay.example.test:17444",
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file -\n" +
				"and paste the key when it asks.\n",
		},
		{
			name:       "key file self_signed",
			address:    "relay.example.test:17444",
			selfSigned: true,
			keyFile:    "/tmp/alice.key",
			wantHint: "To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file /tmp/alice.key --trust-self-signed\n" +
				"after copying /tmp/alice.key to that host with mode 0600.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:    "key file tls off",
			address: "relay.example.test:17444",
			keyFile: "/tmp/alice.key",
			wantHint: "To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file /tmp/alice.key\n" +
				"after copying /tmp/alice.key to that host with mode 0600.\n",
		},
		{
			name:       "address unset shown",
			selfSigned: true,
			wantHint: "This key is not shown again. This relay has no relay.address yet and serves nothing; set relay.address in " +
				configFile + " and restart it, then run peers config relay add on the Broker's host.\n",
		},
		{
			name:    "address unset key file",
			keyFile: "/tmp/alice.key",
			wantHint: "This relay has no relay.address yet and serves nothing; set relay.address in " +
				configFile + " and restart it, then run peers config relay add on the Broker's host.\n",
		},
		{
			name:    "unreadable shown",
			readErr: errors.New("no such file or directory"),
			wantHint: "This key is not shown again. Cannot read " + configFile +
				": no such file or directory; run peers config relay add on the Broker's host with the relay.address and relay.tls of that file.\n",
		},
		{
			name:    "unreadable key file",
			readErr: errors.New("no such file or directory"),
			keyFile: "/tmp/alice.key",
			wantHint: "Cannot read " + configFile +
				": no such file or directory; run peers config relay add on the Broker's host with the relay.address and relay.tls of that file.\n",
		},
		{
			name:     "unresolved path shown",
			readErr:  errors.New("cannot determine the home directory: HOME is not set"),
			noConfig: true,
			wantHint: "This key is not shown again. Cannot read the relay configuration file: " +
				"cannot determine the home directory: HOME is not set; run peers config relay add on the Broker's host " +
				"with the relay.address and relay.tls of that file.\n",
		},
		{
			name:       "IPv4 host",
			address:    "203.0.113.5:17444",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address 203.0.113.5:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "IPv6 host",
			address:    "[2001:db8::1]:17444",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address '[2001:db8::1]:17444' --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "host label",
			address:    "hub.example.com:17444",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add hub --address hub.example.com:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "label with underscore",
			address:    "my_relay.example.test:17444",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address my_relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "label over 32 characters",
			address:    strings.Repeat("a", 33) + ".example.test:17444",
			selfSigned: true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address " + strings.Repeat("a", 33) + ".example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "key file path needing quotes",
			address:    "relay.example.test:17444",
			selfSigned: true,
			keyFile:    "/home/alice/My Keys/alice's.key",
			wantHint: "To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file '/home/alice/My Keys/alice'\\''s.key' --trust-self-signed\n" +
				"after copying /home/alice/My Keys/alice's.key to that host with mode 0600.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "user add shown",
			address:    "relay.example.test:17444",
			selfSigned: true,
			userAdd:    true,
			wantHint: "This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name:       "user add key file",
			address:    "relay.example.test:17444",
			selfSigned: true,
			keyFile:    "/tmp/alice.key",
			userAdd:    true,
			wantHint: "To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file /tmp/alice.key --trust-self-signed\n" +
				"after copying /tmp/alice.key to that host with mode 0600.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"relay", "key", "issue", "alice"}
			if tc.userAdd {
				args = []string{"relay", "user", "add", "alice", "--issue-key"}
			}
			if tc.keyFile != "" {
				args = append(args, "--key-file", tc.keyFile)
			}
			issued := relayusers.Issued{ID: id, KeyFile: tc.keyFile}
			if tc.keyFile == "" {
				issued.Key = key
			}

			var out *bytes.Buffer
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
				d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
					before := key + "\n"
					if tc.keyFile != "" {
						before = wrote(tc.keyFile)
					}
					if out == nil {
						t.Fatal("relayConnectSettings ran before the test captured standard output")
					}
					if got := out.String(); !strings.HasSuffix(got, before) {
						t.Errorf("relayConnectSettings ran before the key was printed: output so far %q, want a suffix %q", got, before)
					}
					file := configFile
					if tc.noConfig {
						file = ""
					}
					return file, relay.ConnectSettings{Address: tc.address, SelfSigned: tc.selfSigned}, tc.readErr
				}
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return issued, nil
				}
				d.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
					return &issued, nil
				}
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					return relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242}, nil
				}
			})
			out = stdout
			if code := a.run(context.Background(), args); code != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitOK, stderr.String())
			}

			var head string
			if tc.userAdd {
				head = created
			}
			head += first
			if tc.keyFile == "" {
				head += key + "\n"
			} else {
				head += wrote(tc.keyFile)
			}
			want := head + tc.wantHint + adoption
			if got := stdout.String(); got != want {
				t.Errorf("stdout = %q, want %q", got, want)
			}
			headerLines := 2
			if tc.userAdd {
				headerLines = 3
			}
			outLines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
			if len(outLines) < headerLines {
				t.Fatalf("stdout has %d lines, want the header lines at least:\n%s", len(outLines), stdout.String())
			}
			for _, line := range outLines[headerLines:] {
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "prk_") || strings.HasPrefix(trimmed, "Issued relay API key ") {
					t.Errorf("a hint line begins with the key or the issue prefix: %q", line)
				}
			}
		})
	}
}

// TestRelayShellQuote checks the quoting of the hint's command-line values.
func TestRelayShellQuote(t *testing.T) {
	t.Run("special characters are quoted", func(t *testing.T) {
		special := []string{
			"$", ";", "&", "|", "*", "?", "~", "#", "`", `\`, `"`, "(", ")", "<", ">", "!", "{", "}", " ", "\t", "\n",
		}
		for _, c := range special {
			in := "a" + c + "b"
			if got, want := relayShellQuote(in), "'"+in+"'"; got != want {
				t.Errorf("relayShellQuote(%q) = %q, want %q", in, got, want)
			}
		}
	})

	t.Run("apostrophe", func(t *testing.T) {
		if got, want := relayShellQuote("a'b"), `'a'\''b'`; got != want {
			t.Errorf("relayShellQuote(%q) = %q, want %q", "a'b", got, want)
		}
	})

	t.Run("safe characters stay bare", func(t *testing.T) {
		safe := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_@%+=:,./-"
		for i := 0; i < len(safe); i++ {
			in := "a" + string(safe[i]) + "b"
			if got := relayShellQuote(in); got != in {
				t.Errorf("relayShellQuote(%q) = %q, want it unchanged", in, got)
			}
		}
	})
}

// TestRelayUserAddIssuesKey checks the output and request of user add with
// --issue-key.
func TestRelayUserAddIssuesKey(t *testing.T) {
	const key = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
	cases := []struct {
		name    string
		args    []string
		keyFile string
		want    string
	}{
		{
			name: "shown",
			args: []string{"relay", "user", "add", "alice", "--issue-key", "--key-note", "laptop"},
			want: "Created relay user alice in the user-level relay's users file " + userUsersFile + ".\n" +
				"Issued relay API key 7k2m9x4q to relay user alice in the user-level relay's users file " + userUsersFile + ".\n" +
				key + "\n" +
				"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n" +
				"The running user-level relay (pid 4242) has adopted the key; it is in effect now.\n",
		},
		{
			name:    "written to a file",
			args:    []string{"relay", "user", "add", "alice", "--issue-key", "--key-file", "/tmp/alice.key"},
			keyFile: "/tmp/alice.key",
			want: "Created relay user alice in the user-level relay's users file " + userUsersFile + ".\n" +
				"Issued relay API key 7k2m9x4q to relay user alice in the user-level relay's users file " + userUsersFile + ".\n" +
				"Wrote relay API key 7k2m9x4q to /tmp/alice.key.\n" +
				"To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file /tmp/alice.key --trust-self-signed\n" +
				"after copying /tmp/alice.key to that host with mode 0600.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n" +
				"The running user-level relay (pid 4242) has adopted the key; it is in effect now.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotRequest *relayusers.IssueRequest
			var gotKind relay.ChangeKind
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
				d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
					return "/home/alice/.peers/relay.yaml", relay.ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}, nil
				}
				d.relayAddUser = func(_, _, _ string, k *relayusers.IssueRequest) (*relayusers.Issued, error) {
					gotRequest = k
					return &relayusers.Issued{ID: "7k2m9x4q", Key: key, Hash: "sha256:x", Digest: "sha256:d", KeyFile: tc.keyFile}, nil
				}
				d.relayWaitAdopted = func(_ context.Context, req relay.AdoptionRequest) (relay.AdoptionResult, error) {
					gotKind = req.Kind
					return relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242}, nil
				}
			})
			if code := a.run(context.Background(), tc.args); code != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if gotRequest == nil {
				t.Fatal("relayAddUser received no IssueRequest")
			}
			if gotRequest.KeyFile != tc.keyFile {
				t.Errorf("IssueRequest.KeyFile = %q, want %q", gotRequest.KeyFile, tc.keyFile)
			}
			if tc.keyFile == "" && gotRequest.Note != "laptop" {
				t.Errorf("IssueRequest.Note = %q, want laptop", gotRequest.Note)
			}
			if gotKind != relay.ChangeUserAddedWithKey {
				t.Errorf("wait kind = %v, want ChangeUserAddedWithKey", gotKind)
			}
		})
	}
}

// TestRelayUserAddIssueKeyUsageErrors checks that --key-note and --key-file
// without --issue-key are usage errors with exit 2.
func TestRelayUserAddIssueKeyUsageErrors(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"relay", "user", "add", "alice", "--key-note", "x"}, "peers relay user add: --key-note applies only with --issue-key\nRun 'peers relay user add --help' for usage.\n"},
		{[]string{"relay", "user", "add", "alice", "--key-file", "/tmp/x"}, "peers relay user add: --key-file applies only with --issue-key\nRun 'peers relay user add --help' for usage.\n"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args[3:], " "), func(t *testing.T) {
			opened := false
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) {
					opened = true
					return relay.LevelUser, userUsersFile, nil
				}
			})
			if code := a.run(context.Background(), tc.args); code != exitUsage {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitUsage, stderr.String())
			}
			if got := stderr.String(); got != tc.want {
				t.Errorf("stderr = %q, want %q", got, tc.want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if opened {
				t.Error("the users file was opened for a usage error")
			}
		})
	}
}

// TestRelayChangersNotConfirmed checks the failure text of each changing
// command whose wait is not confirmed.
func TestRelayChangersNotConfirmed(t *testing.T) {
	const reason = "it did not report adopting it within 10s; check the relay's log"
	cases := []struct {
		name    string
		args    []string
		kind    relay.ChangeKind
		bind    func(*deps)
		wantErr string
	}{
		{
			name: "revoke", args: []string{"relay", "key", "revoke", "7k2m9x4q"}, kind: relay.ChangeKeyRevoked,
			bind: func(d *deps) {
				d.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
					return relayusers.Revoked{User: "alice", Digest: "sha256:d", Changed: true}, nil
				}
			},
			wantErr: "peers relay key revoke: cannot confirm that the running user-level relay (pid 4242) adopted the revocation of relay API key 7k2m9x4q: " +
				reason + "; Brokers using the key may keep working until the relay adopts the file\n",
		},
		{
			name: "disable", args: []string{"relay", "user", "disable", "alice"}, kind: relay.ChangeUserDisabled,
			bind: func(d *deps) {
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return true, "sha256:d", nil }
			},
			wantErr: "peers relay user disable: cannot confirm that the running user-level relay (pid 4242) adopted the disabling of relay user alice: " +
				reason + "; Brokers using the user's keys may keep working until the relay adopts the file\n",
		},
		{
			name: "enable", args: []string{"relay", "user", "enable", "alice"}, kind: relay.ChangeUserEnabled,
			bind: func(d *deps) {
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return true, "sha256:d", nil }
			},
			wantErr: "peers relay user enable: cannot confirm that the running user-level relay (pid 4242) adopted the enabling of relay user alice: " +
				reason + "; the user's keys stay refused until the relay adopts the file\n",
		},
		{
			name: "remove", args: []string{"relay", "user", "remove", "alice"}, kind: relay.ChangeUserRemoved,
			bind: func(d *deps) {
				d.relayRemoveUser = func(string, string) (int, string, error) { return 1, "sha256:d", nil }
			},
			wantErr: "peers relay user remove: cannot confirm that the running user-level relay (pid 4242) adopted the removal of relay user alice: " +
				reason + "; Brokers using the user's keys may keep working until the relay adopts the file\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotKind relay.ChangeKind
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
				d.relayWaitAdopted = func(_ context.Context, req relay.AdoptionRequest) (relay.AdoptionResult, error) {
					gotKind = req.Kind
					return relay.AdoptionResult{}, &relay.NotAdoptedError{PID: 4242, Reason: reason}
				}
				tc.bind(d)
			})
			if code := a.run(context.Background(), tc.args); code != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitFailure, stderr.String())
			}
			if gotKind != tc.kind {
				t.Errorf("wait kind = %v, want %v", gotKind, tc.kind)
			}
			if got := stderr.String(); got != tc.wantErr {
				t.Errorf("stderr = %q, want %q", got, tc.wantErr)
			}
			if strings.Count(stdout.String(), "\n") != 1 {
				t.Errorf("stdout wrote %d lines, want the first line only:\n%s", strings.Count(stdout.String(), "\n"), stdout.String())
			}
		})
	}
}

// TestRelayUnchangedChangesDoNotWait checks that an addition without a key and
// an unchanged disable, enable or revoke do not wait for adoption.
func TestRelayUnchangedChangesDoNotWait(t *testing.T) {
	cases := []struct {
		name string
		args []string
		bind func(*deps)
	}{
		{
			name: "user add without a key",
			args: []string{"relay", "user", "add", "alice"},
			bind: func(d *deps) {
				d.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
					return nil, nil
				}
			},
		},
		{
			name: "disable unchanged",
			args: []string{"relay", "user", "disable", "alice"},
			bind: func(d *deps) {
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return false, "", nil }
			},
		},
		{
			name: "enable unchanged",
			args: []string{"relay", "user", "enable", "alice"},
			bind: func(d *deps) {
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return false, "", nil }
			},
		},
		{
			name: "revoke already revoked",
			args: []string{"relay", "key", "revoke", "7k2m9x4q"},
			bind: func(d *deps) {
				d.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
					return relayusers.Revoked{User: "alice", Changed: false}, nil
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			waited := false
			a, _, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					waited = true
					return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
				}
				tc.bind(d)
			})
			if code := a.run(context.Background(), tc.args); code != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitOK, stderr.String())
			}
			if waited {
				t.Errorf("%q waited for adoption although it changed nothing", tc.args)
			}
		})
	}
}

func TestRelayOpenErrors(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		lvl     relay.Level
		listing bool
		err     error
		want    string
	}{
		{
			name: "missing file changing",
			args: []string{"relay", "user", "add", "alice"},
			lvl:  relay.LevelSystem,
			err:  fmt.Errorf("open: %w", fs.ErrNotExist),
			want: "peers relay user add: no system-level relay is installed for this account: /etc/peers/relay-users.yaml does not exist; install one with sudo peers service install --relay\n",
		},
		{
			name:    "missing file listing",
			args:    []string{"relay", "user", "list"},
			lvl:     relay.LevelUser,
			listing: true,
			err:     fmt.Errorf("open: %w", fs.ErrNotExist),
			want:    "peers relay user list: no user-level relay is installed for this account: /home/alice/.peers/relay-users.yaml does not exist; install one with peers service install --relay\n",
		},
		{
			name: "permission changing",
			args: []string{"relay", "user", "add", "alice"},
			lvl:  relay.LevelSystem,
			err:  fmt.Errorf("open: %w", fs.ErrPermission),
			want: "peers relay user add: cannot change /etc/peers/relay-users.yaml: permission denied\n",
		},
		{
			name:    "permission listing",
			args:    []string{"relay", "user", "list"},
			lvl:     relay.LevelSystem,
			listing: true,
			err:     fmt.Errorf("open: %w", fs.ErrPermission),
			want:    "peers relay user list: cannot read /etc/peers/relay-users.yaml: permission denied\n",
		},
		{
			name: "symbolic link changing",
			args: []string{"relay", "user", "add", "alice"},
			lvl:  relay.LevelSystem,
			err: errors.New("cannot change /etc/peers/relay-users.yaml: the file is a symbolic link to " +
				"/etc/peers/real.yaml; peers relay replaces only a regular file"),
			want: "peers relay user add: cannot change /etc/peers/relay-users.yaml: the file is a symbolic link to " +
				"/etc/peers/real.yaml; peers relay replaces only a regular file\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := relayPathFor(tc.lvl)
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return tc.lvl, path, nil }
				if tc.listing {
					d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) { return nil, nil, tc.err }
				} else {
					d.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
						return nil, tc.err
					}
				}
			})

			if code := a.run(context.Background(), tc.args); code != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitFailure, stderr.String())
			}
			if got := stderr.String(); got != tc.want {
				t.Errorf("stderr = %q, want %q", got, tc.want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

func TestRelayUsageErrors(t *testing.T) {
	for _, args := range [][]string{
		{"relay"},
		{"relay", "user"},
		{"relay", "key"},
		{"relay", "user", "add"},
		{"relay", "key", "list", "a", "b"},
		{"relay", "--bogus"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			a, stdout, stderr, _ := newDispatchApp("dev")

			if code := a.run(context.Background(), args); code != exitUsage {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitUsage, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if stderr.Len() == 0 {
				t.Error("stderr is empty, want a usage diagnostic")
			}
		})
	}
}

// TestRelayCommandTreeAndHelp checks that the relay subtree holds exactly the
// eight administration commands and that no help page offers a command that
// starts, stops or supervises the relay.
func TestRelayCommandTreeAndHelp(t *testing.T) {
	a, _, _, _ := newDispatchApp("dev")
	root := a.newRootCommand()

	relayCmd, _, err := root.Find([]string{"relay"})
	if err != nil {
		t.Fatalf("find relay: %v", err)
	}
	if relayCmd.GroupID != groupRelay {
		t.Errorf("relay group = %q, want %q", relayCmd.GroupID, groupRelay)
	}

	wantSubtree := map[string][]string{
		"user": {"add", "disable", "enable", "list", "remove"},
		"key":  {"issue", "list", "revoke"},
	}
	children := relayCmd.Commands()
	if len(children) != len(wantSubtree) {
		t.Fatalf("relay has %d subcommands, want %d", len(children), len(wantSubtree))
	}
	allowed := map[string]bool{"relay": true}
	for parent, leaves := range wantSubtree {
		allowed[parent] = true
		for _, leaf := range leaves {
			allowed[leaf] = true
		}
	}
	leafCount := 0
	for _, child := range children {
		want, ok := wantSubtree[child.Name()]
		if !ok {
			t.Errorf("relay holds unexpected subcommand %q", child.Name())
			continue
		}
		var got []string
		for _, leaf := range child.Commands() {
			got = append(got, leaf.Name())
		}
		sort.Strings(got)
		if strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("relay %s subcommands = %v, want %v", child.Name(), got, want)
		}
		leafCount += len(got)
	}
	if leafCount != 8 {
		t.Errorf("relay holds %d leaf commands, want 8", leafCount)
	}

	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		if !allowed[cmd.Name()] {
			t.Errorf("relay subtree holds an unexpected command: %s", cmd.CommandPath())
		}
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(relayCmd)

	forbidden := regexp.MustCompile(`(?i)\b(start|stop|restart|install|uninstall|run|supervise)\b`)
	paths := [][]string{
		{"relay"},
		{"relay", "user"},
		{"relay", "key"},
	}
	for parent, leaves := range wantSubtree {
		for _, leaf := range leaves {
			paths = append(paths, []string{"relay", parent, leaf})
		}
	}
	for _, path := range paths {
		app, stdout, stderr, _ := newDispatchApp("dev")
		args := append(append([]string{}, path...), "--help")
		if code := app.run(context.Background(), args); code != exitOK {
			t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitOK, stderr.String())
		}
		if word := forbidden.FindString(stdout.String()); word != "" {
			t.Errorf("%s --help mentions %q:\n%s", strings.Join(path, " "), word, stdout.String())
		}
	}
}

// TestRelayKeyRevokeRefusesAKeyValue checks that a key given in place of an id
// fails without echoing it or calling the seam.
func TestRelayKeyRevokeRefusesAKeyValue(t *testing.T) {
	key := "prk_" + strings.Repeat("a", 52)
	called := false
	a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
		d.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
			called = true
			return relayusers.Revoked{User: "alice", Changed: true}, nil
		}
	})

	if code := a.run(context.Background(), []string{"relay", "key", "revoke", key}); code != exitFailure {
		t.Fatalf("run(relay key revoke <key>) = %d, want %d (stderr %q)", code, exitFailure, stderr.String())
	}
	want := "peers relay key revoke: a relay API key is not a key id; pass the key's id\n"
	if got := stderr.String(); got != want {
		t.Errorf("stderr = %q, want %q", got, want)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if called {
		t.Error("relayRevokeKey was called with a key value")
	}
}

// TestRelayCommandsRefuseAKeyValueAsUserName checks that every command taking
// a user name refuses a key-shaped argument before it opens the users file,
// without echoing the argument.
func TestRelayCommandsRefuseAKeyValueAsUserName(t *testing.T) {
	key := "prk_" + strings.Repeat("a", 52)
	commands := [][]string{
		{"relay", "user", "add", key},
		{"relay", "user", "disable", key},
		{"relay", "user", "enable", key},
		{"relay", "user", "remove", key},
		{"relay", "key", "issue", key},
		{"relay", "key", "list", key},
	}
	for _, args := range commands {
		t.Run(strings.Join(args[1:3], " "), func(t *testing.T) {
			opened := false
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) {
					opened = true
					return relay.LevelUser, userUsersFile, nil
				}
				d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) { return nil, nil, nil }
				d.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
					return nil, nil
				}
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return true, "", nil }
				d.relayRemoveUser = func(string, string) (int, string, error) { return 0, "", nil }
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return relayusers.Issued{ID: "7k2m9x4q", Key: "prk_x"}, nil
				}
			})

			if code := a.run(context.Background(), args); code != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitFailure, stderr.String())
			}
			want := "peers " + strings.Join(args[:3], " ") +
				": a relay API key is not a user name; pass the user's name\n"
			if got := stderr.String(); got != want {
				t.Errorf("stderr = %q, want %q", got, want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if opened {
				t.Error("the users file was opened for a key-shaped user name")
			}
		})
	}
}

// TestRelayCommandsUseTheEffectiveUID checks that every relay command passes
// the effective uid to relayUsersFile.
func TestRelayCommandsUseTheEffectiveUID(t *testing.T) {
	const euid = 4242
	commands := [][]string{
		{"relay", "user", "add", "alice"},
		{"relay", "user", "list"},
		{"relay", "user", "disable", "alice"},
		{"relay", "user", "enable", "alice"},
		{"relay", "user", "remove", "alice"},
		{"relay", "key", "issue", "alice"},
		{"relay", "key", "list"},
		{"relay", "key", "revoke", "7k2m9x4q"},
	}
	for _, args := range commands {
		t.Run(strings.Join(args[1:], " "), func(t *testing.T) {
			var got int
			var gotConnect int
			connectCalled := false
			a, _, stderr := newRelayTestApp(euid, func(d *deps) {
				d.relayUsersFile = func(euid int) (relay.Level, string, error) {
					got = euid
					return relay.LevelUser, userUsersFile, nil
				}
				d.relayConnectSettings = func(gotEUID int) (string, relay.ConnectSettings, error) {
					gotConnect = gotEUID
					connectCalled = true
					return "/etc/peers/relay.yaml", relay.ConnectSettings{}, nil
				}
				d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) { return nil, nil, nil }
				d.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
					return nil, nil
				}
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return true, "", nil }
				d.relayRemoveUser = func(string, string) (int, string, error) { return 0, "", nil }
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return relayusers.Issued{ID: "7k2m9x4q", Key: "prk_x"}, nil
				}
				d.relayStatusFile = func(gotEUID int) (string, error) {
					if gotEUID != euid {
						t.Errorf("relayStatusFile received euid %d, want %d", gotEUID, euid)
					}
					return "/run/peers/relay-status.json", nil
				}
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
				}
				d.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
					return relayusers.Revoked{User: "alice", Changed: true}, nil
				}
			})

			if code := a.run(context.Background(), args); code != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, code, exitOK, stderr.String())
			}
			if got != euid {
				t.Errorf("relayUsersFile received euid %d, want %d", got, euid)
			}
			if connectCalled && gotConnect != euid {
				t.Errorf("relayConnectSettings received euid %d, want %d", gotConnect, euid)
			}
			if args[1] == "key" && args[2] == "issue" && !connectCalled {
				t.Error("relayConnectSettings was not called for key issue")
			}
		})
	}
}

func TestRelayKeyReachesNoListing(t *testing.T) {
	const key = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
	a, stdout, _ := newRelayTestApp(0, func(d *deps) {
		d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelSystem, systemUsersFile, nil }
		d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
			return relayusers.Issued{ID: "7k2m9x4q", Key: key}, nil
		}
		d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
			return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
		}
		d.relayList = func(string) ([]relayUserRow, []relayKeyRow, error) {
			return []relayUserRow{{Name: "alice", Keys: 1}}, []relayKeyRow{
				{ID: "7k2m9x4q", User: "alice", Created: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)},
			}, nil
		}
	})

	if code := a.run(context.Background(), []string{"relay", "key", "issue", "alice"}); code != exitOK {
		t.Fatalf("run(relay key issue) = %d, want %d", code, exitOK)
	}
	issued := stdout.String()
	if got := strings.Count(issued, key); got != 1 {
		t.Fatalf("key issue output contains the key %d times, want once:\n%s", got, issued)
	}
	lines := strings.Split(strings.TrimSuffix(issued, "\n"), "\n")
	if len(lines) < 2 || lines[1] != key {
		t.Errorf("the key is not the second line:\n%s", issued)
	}

	stdout.Reset()
	if code := a.run(context.Background(), []string{"relay", "user", "list"}); code != exitOK {
		t.Fatalf("run(relay user list) = %d, want %d", code, exitOK)
	}
	if code := a.run(context.Background(), []string{"relay", "key", "list"}); code != exitOK {
		t.Fatalf("run(relay key list) = %d, want %d", code, exitOK)
	}
	if strings.Contains(stdout.String(), key) {
		t.Errorf("a listing shows the issued key:\n%s", stdout.String())
	}
}

// relayKeyBody is 52 characters, the body of a relay API key without its
// prefix; a test asserts it never reaches stderr.
const relayKeyBody = "abcdefghijklmabcdefghijklmabcdefghijklmabcdefghijklm"

// TestRelayUserAddDoesNotEchoKey checks that a relay API key wrapped in
// whitespace, whose length no longer matches a key, is refused without the key
// body reaching stderr through the invalid-name error.
func TestRelayUserAddDoesNotEchoKey(t *testing.T) {
	key := "prk_" + relayKeyBody
	a, _, stderr := newRelayTestApp(1000, func(d *deps) {
		d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
		d.relayAddUser = relayusers.AddUser
	})

	if code := a.run(context.Background(), []string{"relay", "user", "add", " " + key + " "}); code == exitOK {
		t.Fatalf("run(relay user add %q) = %d, want a failure", " "+key+" ", code)
	}
	if strings.Contains(stderr.String(), relayKeyBody) {
		t.Fatalf("stderr contains the key body:\n%s", stderr.String())
	}
}

// TestRelayUnknownCommandDoesNotEchoKey checks that a relay API key passed as
// an unknown subcommand is not echoed by the unknown-command error.
func TestRelayUnknownCommandDoesNotEchoKey(t *testing.T) {
	key := "prk_" + relayKeyBody
	for _, args := range [][]string{
		{"relay", key},
		{"relay", "user", key},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			a, _, stderr, _ := newDispatchApp("dev")
			if code := a.run(context.Background(), args); code != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", args, code, exitUsage)
			}
			if strings.Contains(stderr.String(), relayKeyBody) {
				t.Fatalf("stderr contains the key body:\n%s", stderr.String())
			}
		})
	}
}

// TestRelayFileHoldsFunctions checks each per-kind Holds function against a
// file that satisfies it and one that does not.
func TestRelayFileHoldsFunctions(t *testing.T) {
	const (
		hash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		id   = "7k2m9x4q"
	)
	revoked := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		holds func(relayusers.File) bool
		yes   relayusers.File
		no    relayusers.File
	}{
		{
			name:  "valid key",
			holds: relayFileHasValidKey(hash),
			yes: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash}}},
			}},
			no: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash, Revoked: revoked}}},
			}},
		},
		{
			name:  "valid key with another hash",
			holds: relayFileHasValidKey(hash),
			yes: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash}}},
			}},
			no: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}},
			}},
		},
		{
			name:  "user and key",
			holds: relayFileHasKeyAndUser("alice", hash),
			yes: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash}}},
			}},
			no: relayusers.File{Users: []relayusers.User{
				{Name: "bob", Keys: []relayusers.Key{{ID: id, Hash: hash}}},
			}},
		},
		{
			name:  "user and key with another hash",
			holds: relayFileHasKeyAndUser("alice", hash),
			yes: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash}}},
			}},
			no: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}},
			}},
		},
		{
			name:  "key revoked or absent",
			holds: relayFileKeyRevokedOrAbsent(id),
			yes: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash, Revoked: revoked}}},
			}},
			no: relayusers.File{Users: []relayusers.User{
				{Name: "alice", Keys: []relayusers.Key{{ID: id, Hash: hash}}},
			}},
		},
		{
			name:  "user disabled",
			holds: relayFileUserDisabled("alice"),
			yes:   relayusers.File{Users: []relayusers.User{{Name: "alice", Disabled: true}}},
			no:    relayusers.File{Users: []relayusers.User{{Name: "alice"}}},
		},
		{
			name:  "user disabled but absent",
			holds: relayFileUserDisabled("alice"),
			yes:   relayusers.File{Users: []relayusers.User{{Name: "alice", Disabled: true}}},
			no:    relayusers.File{Users: []relayusers.User{{Name: "bob", Disabled: true}}},
		},
		{
			name:  "user enabled",
			holds: relayFileUserEnabled("alice"),
			yes:   relayusers.File{Users: []relayusers.User{{Name: "alice"}}},
			no:    relayusers.File{Users: []relayusers.User{{Name: "alice", Disabled: true}}},
		},
		{
			name:  "user enabled but absent",
			holds: relayFileUserEnabled("alice"),
			yes:   relayusers.File{Users: []relayusers.User{{Name: "alice"}}},
			no:    relayusers.File{Users: []relayusers.User{{Name: "bob"}}},
		},
		{
			name:  "user absent",
			holds: relayFileUserAbsent("alice"),
			yes:   relayusers.File{Users: []relayusers.User{{Name: "bob"}}},
			no:    relayusers.File{Users: []relayusers.User{{Name: "alice"}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.holds(tc.yes) {
				t.Errorf("Holds reported false for a file that satisfies it")
			}
			if tc.holds(tc.no) {
				t.Errorf("Holds reported true for a file that does not satisfy it")
			}
		})
	}
	// A revoked key is not a valid one, and a key id absent from the file counts
	// as revoked or absent.
	if relayFileKeyRevokedOrAbsent(id)(relayusers.File{}) != true {
		t.Error("an absent key id is not reported as revoked or absent")
	}
}

// TestRelayChangeAdoptedLines checks the confirmed adoption line of each
// changing command, with the complete standard output.
func TestRelayChangeAdoptedLines(t *testing.T) {
	const location = " in the user-level relay's users file " + userUsersFile + ".\n"
	cases := []struct {
		name string
		args []string
		bind func(*deps)
		want string
	}{
		{
			name: "revoke",
			args: []string{"relay", "key", "revoke", "7k2m9x4q"},
			bind: func(d *deps) {
				d.relayRevokeKey = func(string, string) (relayusers.Revoked, error) {
					return relayusers.Revoked{User: "alice", Digest: "sha256:d", Changed: true}, nil
				}
			},
			want: "Revoked relay API key 7k2m9x4q of relay user alice" + location +
				"The running user-level relay (pid 4242) has adopted the revocation; the key is refused now.\n",
		},
		{
			name: "disable",
			args: []string{"relay", "user", "disable", "alice"},
			bind: func(d *deps) {
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return true, "sha256:d", nil }
			},
			want: "Disabled relay user alice" + location +
				"The running user-level relay (pid 4242) has adopted the change; the keys of relay user alice are refused now.\n",
		},
		{
			name: "enable",
			args: []string{"relay", "user", "enable", "alice"},
			bind: func(d *deps) {
				d.relaySetDisabled = func(string, string, bool) (bool, string, error) { return true, "sha256:d", nil }
			},
			want: "Enabled relay user alice" + location +
				"The running user-level relay (pid 4242) has adopted the change; the active keys of relay user alice are accepted now.\n",
		},
		{
			name: "remove",
			args: []string{"relay", "user", "remove", "alice"},
			bind: func(d *deps) {
				d.relayRemoveUser = func(string, string) (int, string, error) { return 1, "sha256:d", nil }
			},
			want: "Removed relay user alice and its relay API key from the user-level relay's users file " + userUsersFile + ".\n" +
				"The running user-level relay (pid 4242) has adopted the change; the keys of relay user alice are refused now.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, userUsersFile, nil }
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					return relay.AdoptionResult{Adoption: relay.Adopted, PID: 4242}, nil
				}
				tc.bind(d)
			})
			if code := a.run(context.Background(), tc.args); code != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitOK, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestRelayIssuedKeptOnDirectorySyncFailure checks that a key written before a
// directory sync failure is still reported: the users file holds its hash, so
// the command prints the key lines and then exits 1 with the failure.
func TestRelayIssuedKeptOnDirectorySyncFailure(t *testing.T) {
	const (
		id   = "7k2m9x4q"
		key  = "prk_abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrs"
		path = userUsersFile
	)
	syncErr := path + " was changed, but its directory /home/alice/.peers could not be synced: injected failure"
	cases := []struct {
		name string
		args []string
		bind func(*deps)
		want string
	}{
		{
			name: "key issue shows the key",
			args: []string{"relay", "key", "issue", "alice"},
			bind: func(d *deps) {
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return relayusers.Issued{ID: id, Key: key, Digest: "sha256:d"}, errors.New(syncErr)
				}
			},
			want: "Issued relay API key " + id + " to relay user alice in the user-level relay's users file " + path + ".\n" +
				key + "\n" +
				"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name: "key issue keeps the key file",
			args: []string{"relay", "key", "issue", "alice", "--key-file", "/tmp/alice.key"},
			bind: func(d *deps) {
				d.relayIssueKey = func(string, string, string, string) (relayusers.Issued, error) {
					return relayusers.Issued{ID: id, KeyFile: "/tmp/alice.key", Digest: "sha256:d"}, errors.New(syncErr)
				}
			},
			want: "Issued relay API key " + id + " to relay user alice in the user-level relay's users file " + path + ".\n" +
				"Wrote relay API key " + id + " to /tmp/alice.key.\n" +
				"To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file /tmp/alice.key --trust-self-signed\n" +
				"after copying /tmp/alice.key to that host with mode 0600.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
		{
			name: "user add shows the user and the key",
			args: []string{"relay", "user", "add", "alice", "--issue-key"},
			bind: func(d *deps) {
				d.relayAddUser = func(string, string, string, *relayusers.IssueRequest) (*relayusers.Issued, error) {
					return &relayusers.Issued{ID: id, Key: key, Digest: "sha256:d"}, errors.New(syncErr)
				}
			},
			want: "Created relay user alice in the user-level relay's users file " + path + ".\n" +
				"Issued relay API key " + id + " to relay user alice in the user-level relay's users file " + path + ".\n" +
				key + "\n" +
				"This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:\n" +
				"  peers config relay add relay --address relay.example.test:17444 --key-file - --trust-self-signed\n" +
				"and paste the key when it asks.\n" +
				"The relay's certificate is self-signed; --trust-self-signed accepts it.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			waited := false
			a, stdout, stderr := newRelayTestApp(1000, func(d *deps) {
				d.relayUsersFile = func(int) (relay.Level, string, error) { return relay.LevelUser, path, nil }
				d.relayConnectSettings = func(int) (string, relay.ConnectSettings, error) {
					return "/home/alice/.peers/relay.yaml", relay.ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}, nil
				}
				d.relayWaitAdopted = func(context.Context, relay.AdoptionRequest) (relay.AdoptionResult, error) {
					waited = true
					return relay.AdoptionResult{Adoption: relay.NotRunning}, nil
				}
				tc.bind(d)
			})
			if code := a.run(context.Background(), tc.args); code != exitFailure {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, code, exitFailure, stderr.String())
			}
			if got := stdout.String(); got != tc.want {
				t.Errorf("stdout = %q, want %q", got, tc.want)
			}
			if got, want := stderr.String(), "peers "+strings.Join(tc.args[:3], " ")+": "+syncErr+"\n"; got != want {
				t.Errorf("stderr = %q, want %q", got, want)
			}
			if waited {
				t.Error("a directory sync failure waited for adoption")
			}
		})
	}
}
