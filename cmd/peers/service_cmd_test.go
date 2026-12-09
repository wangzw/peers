package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// levelForTest maps a system flag to the service level it names.
func levelForTest(system bool) service.Level {
	if system {
		return service.LevelSystem
	}
	return service.LevelUser
}

func setServiceSeams(
	t *testing.T,
	options func(service.Level) (service.Options, error),
	install func(service.Options) (service.Result, error),
	uninstall func(service.Options) (service.Result, error),
) {
	t.Helper()
	previousOptions, previousInstall, previousUninstall := defaultOptionsFn, installFn, uninstallFn
	if options != nil {
		defaultOptionsFn = options
	}
	if install != nil {
		installFn = install
	}
	if uninstall != nil {
		uninstallFn = uninstall
	}
	t.Cleanup(func() {
		defaultOptionsFn = previousOptions
		installFn = previousInstall
		uninstallFn = previousUninstall
	})
}

func setInstalledSeam(t *testing.T, installed func(service.Options) (bool, error)) {
	t.Helper()
	previous := installedFn
	installedFn = installed
	t.Cleanup(func() { installedFn = previous })
}

// TestServiceInstallTakesTheLevelFromTheAccount checks that the install level
// comes from the executing account.
func TestServiceInstallTakesTheLevelFromTheAccount(t *testing.T) {
	cases := []struct {
		euid int
		want service.Level
	}{
		{1000, service.LevelUser},
		{0, service.LevelSystem},
	}
	for _, tc := range cases {
		t.Run(tc.want.String(), func(t *testing.T) {
			var (
				optionsLevel service.Level
				optionsCalls int
				installed    service.Options
				installCalls int
			)
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					optionsCalls++
					optionsLevel = level
					return service.Options{Level: level, Exe: "/usr/local/bin/peers"}, nil
				},
				func(opts service.Options) (service.Result, error) {
					installCalls++
					installed = opts
					runLog := "journalctl --user -u peers.service"
					if opts.Level == service.LevelSystem {
						runLog = "journalctl -u peers.service"
					}
					return service.Result{
						Binary:     "/usr/local/bin/peers",
						ConfigPath: "/home/alice/.peers/config.yaml",
						ConfigNew:  true,
						RunLog:     runLog,
						AuditLog:   "/home/alice/.peers/audit.log",
					}, nil
				},
				nil,
			)

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "install"}); got != exitOK {
				t.Fatalf("run(service install) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if optionsCalls != 1 || installCalls != 1 {
				t.Fatalf("option calls = %d, install calls = %d, want 1 each", optionsCalls, installCalls)
			}
			if optionsLevel != tc.want || installed.Level != tc.want {
				t.Fatalf("level = %v (options) / %v (install), want %v", optionsLevel, installed.Level, tc.want)
			}
			start := "login"
			if tc.want == service.LevelSystem {
				start = "boot"
			}
			if want := "peers dev Broker service installed (" + tc.want.String() + " level, starts at " + start + ")\n"; !strings.HasPrefix(stdout.String(), want) {
				t.Fatalf("stdout = %q, want it to start with %q", stdout.String(), want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceInstallMapsAdminGroup checks that --admin-group reaches the
// installation only when it is given.
func TestServiceInstallMapsAdminGroup(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"service", "install"}, ""},
		{[]string{"service", "install", "--admin-group", "broker-ops"}, "broker-ops"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			var installed service.Options
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level, Exe: "/usr/local/bin/peers"}, nil
				},
				func(opts service.Options) (service.Result, error) {
					installed = opts
					return service.Result{UnitPath: "/x/peers.service"}, nil
				},
				nil,
			)

			a, _, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return 0 }
			if got := a.run(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if installed.AdminGroup != tc.want {
				t.Errorf("install AdminGroup = %q, want %q", installed.AdminGroup, tc.want)
			}
		})
	}
}

// TestServiceInstallPrintsTheSummary checks the summary printed after a
// successful install.
func TestServiceInstallPrintsTheSummary(t *testing.T) {
	cases := []struct {
		name   string
		system bool
		result service.Result
		want   string
	}{
		{
			name: "user generated configuration",
			result: service.Result{
				Binary:     "/usr/local/bin/peers",
				ConfigPath: "/home/alice/.peers/config.yaml",
				ConfigNew:  true,
				RunLog:     "journalctl --user -u peers.service",
				AuditLog:   "/home/alice/.peers/audit.log",
			},
			want: "peers 0.1.2 Broker service installed (user level, starts at login)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /home/alice/.peers/config.yaml (generated)\n" +
				"  run log:     journalctl --user -u peers.service\n" +
				"  audit log:   /home/alice/.peers/audit.log\n" +
				"  start:       peers service start\n" +
				"  stop:        peers service stop\n" +
				"  restart:     peers service restart\n" +
				"  uninstall:   peers uninstall\n",
		},
		{
			name: "user kept configuration",
			result: service.Result{
				Binary:     "/usr/local/bin/peers",
				ConfigPath: "/home/alice/.peers/config.yaml",
				RunLog:     "journalctl --user -u peers.service",
				AuditLog:   "/home/alice/.peers/audit.log",
			},
			want: "peers 0.1.2 Broker service installed (user level, starts at login)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /home/alice/.peers/config.yaml (kept)\n" +
				"  run log:     journalctl --user -u peers.service\n" +
				"  audit log:   /home/alice/.peers/audit.log\n" +
				"  start:       peers service start\n" +
				"  stop:        peers service stop\n" +
				"  restart:     peers service restart\n" +
				"  uninstall:   peers uninstall\n",
		},
		{
			name:   "system generated configuration",
			system: true,
			result: service.Result{
				Binary:            "/usr/local/bin/peers",
				ConfigPath:        "/etc/peers/config.yaml",
				ConfigNew:         true,
				AdminGroup:        "peers",
				AdminGroupCreated: true,
				RunLog:            "journalctl -u peers.service",
				AuditLog:          "/var/log/peers/audit.log",
			},
			want: "peers 0.1.2 Broker service installed (system level, starts at boot)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /etc/peers/config.yaml (generated)\n" +
				"  admin group: peers (created)\n" +
				"  run log:     journalctl -u peers.service\n" +
				"  audit log:   /var/log/peers/audit.log\n" +
				"  start:       sudo peers service start\n" +
				"  stop:        sudo peers service stop\n" +
				"  restart:     sudo peers service restart\n" +
				"  uninstall:   sudo peers uninstall\n",
		},
		{
			name:   "system reused group with members",
			system: true,
			result: service.Result{
				Binary:                   "/usr/local/bin/peers",
				ConfigPath:               "/etc/peers/config.yaml",
				ConfigNew:                true,
				AdminGroup:               "peers",
				AdminGroupMembers:        []string{"alice", "bob"},
				AdminGroupMembersQueried: true,
				RunLog:                   "journalctl -u peers.service",
				AuditLog:                 "/var/log/peers/audit.log",
			},
			want: "peers 0.1.2 Broker service installed (system level, starts at boot)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /etc/peers/config.yaml (generated)\n" +
				"  admin group: peers (existing, members: alice, bob)\n" +
				"  run log:     journalctl -u peers.service\n" +
				"  audit log:   /var/log/peers/audit.log\n" +
				"  start:       sudo peers service start\n" +
				"  stop:        sudo peers service stop\n" +
				"  restart:     sudo peers service restart\n" +
				"  uninstall:   sudo peers uninstall\n",
		},
		{
			name:   "system reused group with no members",
			system: true,
			result: service.Result{
				Binary:                   "/usr/local/bin/peers",
				ConfigPath:               "/etc/peers/config.yaml",
				ConfigNew:                true,
				AdminGroup:               "peers",
				AdminGroupMembersQueried: true,
				RunLog:                   "journalctl -u peers.service",
				AuditLog:                 "/var/log/peers/audit.log",
			},
			want: "peers 0.1.2 Broker service installed (system level, starts at boot)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /etc/peers/config.yaml (generated)\n" +
				"  admin group: peers (existing, no members listed)\n" +
				"  run log:     journalctl -u peers.service\n" +
				"  audit log:   /var/log/peers/audit.log\n" +
				"  start:       sudo peers service start\n" +
				"  stop:        sudo peers service stop\n" +
				"  restart:     sudo peers service restart\n" +
				"  uninstall:   sudo peers uninstall\n",
		},
		{
			name:   "system kept configuration",
			system: true,
			result: service.Result{
				Binary:     "/usr/local/bin/peers",
				ConfigPath: "/etc/peers/config.yaml",
				AdminGroup: "peers",
				RunLog:     "journalctl -u peers.service",
				AuditLog:   "/var/log/peers/audit.log",
			},
			want: "peers 0.1.2 Broker service installed (system level, starts at boot)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /etc/peers/config.yaml (kept)\n" +
				"  admin group: peers (existing)\n" +
				"  run log:     journalctl -u peers.service\n" +
				"  audit log:   /var/log/peers/audit.log\n" +
				"  start:       sudo peers service start\n" +
				"  stop:        sudo peers service stop\n" +
				"  restart:     sudo peers service restart\n" +
				"  uninstall:   sudo peers uninstall\n" +
				"To delegate administration, run: chgrp peers /etc/peers/config.yaml && chmod 0660 /etc/peers/config.yaml\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
				func(service.Options) (service.Result, error) { return tc.result, nil },
				nil,
			)

			a, stdout, stderr, stub := newDispatchApp("0.1.2")
			if tc.system {
				stub.euid = func() int { return 0 }
			}
			if got := a.run(context.Background(), []string{"service", "install"}); got != exitOK {
				t.Fatalf("run(service install) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceInstallReportsDegraded checks the output and exit code of an
// install that ends in a degraded run.
func TestServiceInstallReportsDegraded(t *testing.T) {
	result := service.Result{
		Binary:     "/usr/local/bin/peers",
		ConfigPath: "/home/alice/.peers/config.yaml",
		ConfigNew:  true,
		RunLog:     "journalctl --user -u peers.service",
		AuditLog:   "/home/alice/.peers/audit.log",
	}
	summary := "peers 0.1.2 Broker service installed (user level, starts at login)\n" +
		"  binary:      /usr/local/bin/peers\n" +
		"  config:      /home/alice/.peers/config.yaml (generated)\n" +
		"  run log:     journalctl --user -u peers.service\n" +
		"  audit log:   /home/alice/.peers/audit.log\n" +
		"  start:       peers service start\n" +
		"  stop:        peers service stop\n" +
		"  restart:     peers service restart\n" +
		"  uninstall:   peers uninstall\n"

	cases := []struct {
		name  string
		state service.DegradedState
	}{
		{
			name: "local only",
			state: service.DegradedState{
				Level:  service.DegradedLocalOnly,
				Reason: "listen tcp :17443: bind: address already in use",
				Fix:    "change broker.listen to another port",
			},
		},
		{
			name: "diagnostics only",
			state: service.DegradedState{
				Level:  service.DegradedDiagnosticsOnly,
				Reason: "the data directory is not writable",
				Fix:    "fix the permissions of ~/.peers",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setServiceSeams(t,
				func(service.Level) (service.Options, error) { return service.Options{}, nil },
				func(service.Options) (service.Result, error) {
					return result, &service.DegradedError{State: tc.state}
				},
				nil,
			)

			a, stdout, stderr, _ := newDispatchApp("0.1.2")
			if got := a.run(context.Background(), []string{"service", "install"}); got != exitServiceDegraded {
				t.Fatalf("run(service install) = %d, want %d", got, exitServiceDegraded)
			}
			if stdout.String() != summary {
				t.Fatalf("stdout = %q, want the summary %q", stdout.String(), summary)
			}
			want := "The Broker is running degraded; run peers service status to see why and how to fix it.\n"
			if stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
		})
	}
}

// TestServiceUninstall checks the output of service remove for each
// installation form.
func TestServiceUninstall(t *testing.T) {
	cases := []struct {
		name   string
		result service.Result
		goos   string
		euid   int
		want   string
	}{
		{
			name:   "removed",
			result: service.Result{Removed: true, UnitPath: "/etc/systemd/system/peers.service"},
			goos:   "linux",
			euid:   1000,
			want:   "Removed the user-level Broker service (peers.service).\n",
		},
		{
			name:   "removed on macOS",
			result: service.Result{Removed: true, Domain: "gui/501"},
			goos:   "darwin",
			euid:   1000,
			want:   "Removed the user-level Broker service (io.github.wangzw.peers).\n",
		},
		{
			name:   "system",
			result: service.Result{Removed: true, UnitPath: "/etc/systemd/system/peers.service"},
			goos:   "linux",
			euid:   0,
			want:   "Removed the system-level Broker service (peers.service).\n",
		},
		{
			name:   "not installed",
			result: service.Result{},
			goos:   "linux",
			euid:   1000,
			want:   "No Broker service is installed at the user level; nothing was removed.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				gotLevel      service.Level
				uninstallCall int
			)
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					gotLevel = level
					return service.Options{Level: level, GOOS: tc.goos}, nil
				},
				nil,
				func(opts service.Options) (service.Result, error) {
					uninstallCall++
					return tc.result, nil
				},
			)
			setInstalledSeam(t, func(service.Options) (bool, error) { return true, nil })

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "remove"}); got != exitOK {
				t.Fatalf("run(service remove) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if uninstallCall != 1 {
				t.Fatalf("uninstall calls = %d, want 1", uninstallCall)
			}
			if gotLevel != levelForTest(tc.euid == 0) {
				t.Fatalf("level = %v, want %v", gotLevel, levelForTest(tc.euid == 0))
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceRemoveUserLevelWithoutUserService checks that an account whose user
// level has nothing is told to use sudo when the system level has a service,
// and that nothing is removed.
func TestServiceRemoveUserLevelWithoutUserService(t *testing.T) {
	var uninstallCall int
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level, GOOS: "linux"}, nil
		},
		nil,
		func(service.Options) (service.Result, error) {
			uninstallCall++
			return service.Result{Removed: true}, nil
		},
	)
	setInstalledSeam(t, func(opts service.Options) (bool, error) {
		return opts.Level == service.LevelSystem, nil
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), []string{"service", "remove"}); got != exitFailure {
		t.Fatalf("run(service remove) = %d, want %d", got, exitFailure)
	}
	if uninstallCall != 0 {
		t.Fatalf("uninstall calls = %d, want 0", uninstallCall)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	want := "peers service remove: no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service remove\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestServiceReportsErrors checks that a failure from the option or operation
// seam reaches standard error with the failure exit code.
func TestServiceReportsErrors(t *testing.T) {
	t.Run("default options", func(t *testing.T) {
		var installCalls int
		setServiceSeams(t,
			func(service.Level) (service.Options, error) { return service.Options{}, errors.New("no executable") },
			func(service.Options) (service.Result, error) {
				installCalls++
				return service.Result{}, nil
			},
			nil,
		)

		a, stdout, stderr, _ := newDispatchApp("dev")
		if got := a.run(context.Background(), []string{"service", "install"}); got != exitFailure {
			t.Fatalf("run(service install) = %d, want %d", got, exitFailure)
		}
		if installCalls != 0 {
			t.Fatalf("install calls = %d, want 0", installCalls)
		}
		if want := "peers service install: no executable\n"; stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want empty", stdout.String())
		}
	})

	t.Run("install", func(t *testing.T) {
		setServiceSeams(t,
			func(service.Level) (service.Options, error) { return service.Options{}, nil },
			func(service.Options) (service.Result, error) {
				return service.Result{}, errors.New("systemctl failed")
			},
			nil,
		)

		a, stdout, stderr, _ := newDispatchApp("dev")
		if got := a.run(context.Background(), []string{"service", "install"}); got != exitFailure {
			t.Fatalf("run(service install) = %d, want %d", got, exitFailure)
		}
		if want := "peers service install: systemctl failed\n"; stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want no success line after a failure", stdout.String())
		}
	})

	t.Run("remove", func(t *testing.T) {
		setServiceSeams(t,
			func(service.Level) (service.Options, error) { return service.Options{}, nil },
			nil,
			func(service.Options) (service.Result, error) {
				return service.Result{}, errors.New("systemctl failed")
			},
		)
		setInstalledSeam(t, func(service.Options) (bool, error) { return true, nil })

		a, stdout, stderr, _ := newDispatchApp("dev")
		if got := a.run(context.Background(), []string{"service", "remove"}); got != exitFailure {
			t.Fatalf("run(service remove) = %d, want %d", got, exitFailure)
		}
		if want := "peers service remove: systemctl failed\n"; stderr.String() != want {
			t.Fatalf("stderr = %q, want %q", stderr.String(), want)
		}
		if stdout.Len() != 0 {
			t.Fatalf("stdout = %q, want empty", stdout.String())
		}
	})
}

// TestServiceUsageErrors checks that usage errors are rejected before any
// installation step runs.
func TestServiceUsageErrors(t *testing.T) {
	cases := []struct {
		args       []string
		euid       int
		want       string
		wantStderr string
	}{
		{args: []string{"service"}, want: "Usage:"},
		{
			args:       []string{"service", "bogus"},
			wantStderr: usageDiagnostic("peers service", `unknown command "bogus" for "peers service"`),
		},
		{
			args:       []string{"service", "install", "extra"},
			wantStderr: usageDiagnostic("peers service install", `unexpected argument "extra"`),
		},
		{
			args:       []string{"service", "install", "--bogus"},
			wantStderr: usageDiagnostic("peers service install", "unknown flag: --bogus"),
		},
		{
			args:       []string{"service", "install", "--system"},
			wantStderr: usageDiagnostic("peers service install", "unknown flag: --system"),
		},
		{
			args:       []string{"service", "install", "--admin-group", "ops"},
			euid:       1000,
			wantStderr: usageDiagnostic("peers service install", "--admin-group applies only to the system-level Broker service; run the command with sudo"),
		},
		{
			args:       []string{"service", "install", "--admin-group", "-ops"},
			euid:       0,
			wantStderr: usageDiagnostic("peers service install", `invalid --admin-group "-ops": a group name must start with a lowercase letter or underscore and contain only lowercase letters, digits, underscores and hyphens`),
		},
		{
			args:       []string{"service", "install", "--admin-group", "Ops"},
			euid:       0,
			wantStderr: usageDiagnostic("peers service install", `invalid --admin-group "Ops": a group name must start with a lowercase letter or underscore and contain only lowercase letters, digits, underscores and hyphens`),
		},
		{
			args:       []string{"service", "remove", "extra"},
			wantStderr: usageDiagnostic("peers service remove", `unexpected argument "extra"`),
		},
		{
			args:       []string{"service", "remove", "--user"},
			wantStderr: usageDiagnostic("peers service remove", "unknown flag: --user"),
		},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			var calls int
			setServiceSeams(t,
				func(service.Level) (service.Options, error) {
					t.Fatal("default options ran for a usage error")
					return service.Options{}, nil
				},
				func(service.Options) (service.Result, error) {
					calls++
					return service.Result{}, nil
				},
				func(service.Options) (service.Result, error) {
					calls++
					return service.Result{}, nil
				},
			)

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", tc.args, got, exitUsage, stderr.String())
			}
			if calls != 0 {
				t.Fatalf("operation calls = %d, want 0", calls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if tc.wantStderr != "" {
				if got := stderr.String(); got != tc.wantStderr {
					t.Fatalf("stderr = %q, want %q", got, tc.wantStderr)
				}
				return
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want it to contain %q", stderr.String(), tc.want)
			}
		})
	}
}

// TestServiceCommandsInjectTheStatusProbe checks that the install, start, stop
// and restart commands pass a readiness probe that reads a degraded Broker over
// the local socket at the level's account.
func TestServiceCommandsInjectTheStatusProbe(t *testing.T) {
	levels := []struct {
		name string
		euid int
		want service.Level
	}{
		{name: "user", euid: 1000, want: service.LevelUser},
		{name: "system", euid: 0, want: service.LevelSystem},
	}
	for _, command := range []string{"install", "start", "stop", "restart"} {
		for _, level := range levels {
			t.Run(command+"/"+level.name, func(t *testing.T) {
				var captured []service.Options
				capture := func(opts service.Options) (service.Result, error) {
					captured = append(captured, opts)
					return service.Result{}, nil
				}
				options := func(l service.Level) (service.Options, error) {
					return service.Options{Level: l, Exe: "/usr/local/bin/peers", Probe: answeringProbe(4242)}, nil
				}
				if command == "install" {
					setServiceSeams(t, options, capture, nil)
				} else {
					seams := controlSeams{options: options}
					switch command {
					case "start":
						seams.start = capture
					case "stop":
						seams.stop = capture
					case "restart":
						seams.restart = capture
					}
					setControlSeams(t, seams)
				}

				previous := probeDegradedFn
				probeDegradedFn = func(string, bool) (termcmd.DegradedStatus, bool, error) {
					return termcmd.DegradedStatus{}, false, errors.New("status probe failed")
				}
				t.Cleanup(func() { probeDegradedFn = previous })

				a, _, stderr, stub := newDispatchApp("dev")
				stub.euid = func() int { return level.euid }
				args := []string{"service", command}
				if got := a.run(context.Background(), args); got != exitOK {
					t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
				}
				if len(captured) != 1 {
					t.Fatalf("%s called %d times, want 1", command, len(captured))
				}
				opts := captured[0]
				if opts.Level != level.want {
					t.Fatalf("%s: Level = %v, want %v", command, opts.Level, level.want)
				}
				if opts.Ready == nil {
					t.Fatalf("%s: Ready is nil, want it set", command)
				}
				if _, err := opts.Ready(context.Background(), 4242); err == nil || !strings.Contains(err.Error(), "status probe failed") {
					t.Fatalf("%s: Ready error = %v, want the status probe failure", command, err)
				}
			})
		}
	}
}

// answeringProbe is a socket peer probe that reports pid as answering.
func answeringProbe(pid int) func(string) (int, bool) {
	return func(string) (int, bool) { return pid, true }
}

// TestServiceCommandsProbeAtTheSelectedLevel checks that the injected readiness
// probe asks the Broker for its status at the level's account.
func TestServiceCommandsProbeAtTheSelectedLevel(t *testing.T) {
	levels := []struct {
		name string
		euid int
		want bool
	}{
		{name: "user", euid: 1000, want: false},
		{name: "system", euid: 0, want: true},
	}
	for _, command := range []string{"install", "start", "stop", "restart"} {
		for _, level := range levels {
			t.Run(command+"/"+level.name, func(t *testing.T) {
				var captured []service.Options
				capture := func(opts service.Options) (service.Result, error) {
					captured = append(captured, opts)
					return service.Result{}, nil
				}
				options := func(l service.Level) (service.Options, error) {
					return service.Options{Level: l, Exe: "/usr/local/bin/peers", Probe: answeringProbe(4242)}, nil
				}
				if command == "install" {
					setServiceSeams(t, options, capture, nil)
				} else {
					seams := controlSeams{options: options}
					switch command {
					case "start":
						seams.start = capture
					case "stop":
						seams.stop = capture
					case "restart":
						seams.restart = capture
					}
					setControlSeams(t, seams)
				}

				var probed []bool
				previous := probeDegradedFn
				probeDegradedFn = func(_ string, system bool) (termcmd.DegradedStatus, bool, error) {
					probed = append(probed, system)
					return termcmd.DegradedStatus{}, false, nil
				}
				t.Cleanup(func() { probeDegradedFn = previous })

				a, _, stderr, stub := newDispatchApp("dev")
				stub.euid = func() int { return level.euid }
				args := []string{"service", command}
				if got := a.run(context.Background(), args); got != exitOK {
					t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
				}
				if len(captured) != 1 {
					t.Fatalf("%s called %d times, want 1", command, len(captured))
				}
				if len(probed) != 0 {
					t.Fatalf("%s: ProbeDegraded ran before Ready was called", command)
				}
				path := filepath.Join(socktest.Dir(t), "broker.sock")
				if _, err := captured[0].Ready(context.Background(), 4242); err != nil {
					t.Fatalf("%s: Ready(%q): %v", command, path, err)
				}
				if len(probed) != 1 {
					t.Fatalf("%s: ProbeDegraded ran %d times, want 1", command, len(probed))
				}
				if probed[0] != level.want {
					t.Fatalf("%s: ProbeDegraded system = %v, want %v", command, probed[0], level.want)
				}
			})
		}
	}
}

// TestServiceHelpPrintsUsage checks that --help prints the command usage
// without running an installation step.
func TestServiceHelpPrintsUsage(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"service", "--help"}, "peers service"},
		{[]string{"service", "install", "--help"}, "peers service install"},
		{[]string{"service", "remove", "--help"}, "peers service remove"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			setServiceSeams(t,
				func(service.Level) (service.Options, error) {
					t.Fatal("default options ran for --help")
					return service.Options{}, nil
				},
				func(service.Options) (service.Result, error) {
					t.Fatal("install ran for --help")
					return service.Result{}, nil
				},
				func(service.Options) (service.Result, error) {
					t.Fatal("remove ran for --help")
					return service.Result{}, nil
				},
			)

			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.run(context.Background(), tc.args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitOK)
			}
			if !strings.Contains(stdout.String(), "Usage:") || !strings.Contains(stdout.String(), tc.want) {
				t.Fatalf("stdout = %q, want the usage naming %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceInstallRelaySelectsTheKindAndLevel checks that --relay makes the
// install act on the relay kind at the account's level.
func TestServiceInstallRelaySelectsTheKindAndLevel(t *testing.T) {
	cases := []struct {
		euid int
		want service.Level
	}{
		{1000, service.LevelUser},
		{0, service.LevelSystem},
	}
	for _, tc := range cases {
		t.Run(tc.want.String(), func(t *testing.T) {
			var installed []service.Options
			readStatusCalls, probeCalls := 0, 0
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{
						Level: level,
						Exe:   "/usr/local/bin/peers",
						Probe: func(string) (int, bool) {
							probeCalls++
							return 0, false
						},
						Relay: service.RelayHooks{
							Paths: func(int) service.RelayPaths {
								return service.RelayPaths{StatusFile: "/run/peers/relay-status.json"}
							},
							ReadStatus: func(string) (service.RelayStatus, error) {
								readStatusCalls++
								return service.RelayStatus{PID: os.Getpid()}, nil
							},
						},
					}, nil
				},
				func(opts service.Options) (service.Result, error) {
					installed = append(installed, opts)
					return service.Result{}, nil
				},
				nil,
			)

			a, _, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "install", "--relay"}); got != exitOK {
				t.Fatalf("run(service install --relay) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if len(installed) != 1 {
				t.Fatalf("install called %d times, want 1", len(installed))
			}
			if got := installed[0].Kind; got != service.KindRelay {
				t.Errorf("Kind = %v, want KindRelay", got)
			}
			if got := installed[0].Level; got != tc.want {
				t.Errorf("Level = %v, want %v", got, tc.want)
			}
			if installed[0].Ready == nil {
				t.Fatal("Ready is nil, want the relay readiness probe")
			}
			state, err := installed[0].Ready(context.Background(), os.Getpid())
			if err != nil {
				t.Fatalf("Ready: %v", err)
			}
			if !state.Ready {
				t.Errorf("Ready state = %+v, want ready from the relay status record", state)
			}
			if readStatusCalls != 1 {
				t.Errorf("ReadStatus calls = %d, want 1", readStatusCalls)
			}
			if probeCalls != 0 {
				t.Errorf("Probe calls = %d, want 0 for the relay readiness probe", probeCalls)
			}
		})
	}
}

// TestRelayServiceOptionsFailWithoutAHomeDirectory checks that the relay
// options report a home directory they cannot resolve instead of building the
// user-level paths from an empty or relative one.
func TestRelayServiceOptionsFailWithoutAHomeDirectory(t *testing.T) {
	cases := []struct {
		name string
		home string
	}{
		{"empty", ""},
		{"relative", "relative/home"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", tc.home)
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level, EUID: 1000}, nil
				},
				nil,
				nil,
			)

			_, err := relayServiceOptions(service.LevelUser)
			if err == nil || !strings.Contains(err.Error(), "cannot determine the home directory") {
				t.Fatalf("relayServiceOptions = %v, want an error naming the home directory", err)
			}
		})
	}
}

// TestServiceInstallRelayFailsWithoutAHomeDirectory checks that install --relay
// exits 1 without calling the installation when the relay options cannot
// resolve the home directory.
func TestServiceInstallRelayFailsWithoutAHomeDirectory(t *testing.T) {
	t.Setenv("HOME", "")
	installCalls := 0
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level, EUID: 1000}, nil
		},
		func(service.Options) (service.Result, error) {
			installCalls++
			return service.Result{}, nil
		},
		nil,
	)

	a, _, stderr, stub := newDispatchApp("dev")
	stub.euid = func() int { return 1000 }
	if got := a.run(context.Background(), []string{"service", "install", "--relay"}); got != exitFailure {
		t.Fatalf("run(service install --relay) = %d, want %d (stderr %q)", got, exitFailure, stderr.String())
	}
	if installCalls != 0 {
		t.Errorf("install called %d times, want 0", installCalls)
	}
	if !strings.Contains(stderr.String(), "cannot determine the home directory") {
		t.Errorf("stderr = %q, want it to name the home directory", stderr.String())
	}
}

// TestServiceInstallRelayPrintsTheSummary checks the relay summary for each
// installation form.
func TestServiceInstallRelayPrintsTheSummary(t *testing.T) {
	cases := []struct {
		name   string
		system bool
		result service.Result
		want   string
	}{
		{
			name: "user generated files",
			result: service.Result{
				Binary:     "/home/alice/.local/bin/peers",
				ConfigPath: "/home/alice/.peers/relay.yaml",
				ConfigNew:  true,
				UsersPath:  "/home/alice/.peers/relay-users.yaml",
				UsersNew:   true,
				RunLog:     "journalctl --user -u peers-relay.service",
			},
			want: "peers 0.1.2 relay service installed (user level, starts at login)\n" +
				"  binary:      /home/alice/.local/bin/peers\n" +
				"  config:      /home/alice/.peers/relay.yaml (generated)\n" +
				"  users:       /home/alice/.peers/relay-users.yaml (generated)\n" +
				"  run log:     journalctl --user -u peers-relay.service\n" +
				"  start:       peers service start --relay\n" +
				"  stop:        peers service stop --relay\n" +
				"  restart:     peers service restart --relay\n" +
				"  remove:      peers service remove --relay\n" +
				"  uninstall:   peers uninstall\n",
		},
		{
			name:   "system kept files",
			system: true,
			result: service.Result{
				Binary:     "/usr/local/bin/peers",
				ConfigPath: "/etc/peers/relay.yaml",
				UsersPath:  "/etc/peers/relay-users.yaml",
				RunLog:     "journalctl -u peers-relay.service",
			},
			want: "peers 0.1.2 relay service installed (system level, starts at boot)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /etc/peers/relay.yaml (kept)\n" +
				"  users:       /etc/peers/relay-users.yaml (kept)\n" +
				"  run log:     journalctl -u peers-relay.service\n" +
				"  start:       sudo peers service start --relay\n" +
				"  stop:        sudo peers service stop --relay\n" +
				"  restart:     sudo peers service restart --relay\n" +
				"  remove:      sudo peers service remove --relay\n" +
				"  uninstall:   sudo peers uninstall\n",
		},
		{
			name: "user installed without relay.address",
			result: service.Result{
				Binary:     "/home/alice/.local/bin/peers",
				ConfigPath: "/home/alice/.peers/relay.yaml",
				ConfigNew:  true,
				UsersPath:  "/home/alice/.peers/relay-users.yaml",
				UsersNew:   true,
				Disabled:   true,
				RunLog:     "journalctl --user -u peers-relay.service",
			},
			want: "peers 0.1.2 relay service installed (user level, not started)\n" +
				"  binary:      /home/alice/.local/bin/peers\n" +
				"  config:      /home/alice/.peers/relay.yaml (generated)\n" +
				"  users:       /home/alice/.peers/relay-users.yaml (generated)\n" +
				"  run log:     journalctl --user -u peers-relay.service\n" +
				"  start:       peers service start --relay\n" +
				"  stop:        peers service stop --relay\n" +
				"  restart:     peers service restart --relay\n" +
				"  remove:      peers service remove --relay\n" +
				"  uninstall:   peers uninstall\n" +
				"The relay service was not started: /home/alice/.peers/relay.yaml does not set relay.address.\n" +
				"Set relay.address there to the host:port Brokers use to reach this relay, then run peers service start --relay.\n",
		},
		{
			name:   "system installed without relay.address",
			system: true,
			result: service.Result{
				Binary:     "/usr/local/bin/peers",
				ConfigPath: "/etc/peers/relay.yaml",
				ConfigNew:  true,
				UsersPath:  "/etc/peers/relay-users.yaml",
				UsersNew:   true,
				Disabled:   true,
				RunLog:     "journalctl -u peers-relay.service",
			},
			want: "peers 0.1.2 relay service installed (system level, not started)\n" +
				"  binary:      /usr/local/bin/peers\n" +
				"  config:      /etc/peers/relay.yaml (generated)\n" +
				"  users:       /etc/peers/relay-users.yaml (generated)\n" +
				"  run log:     journalctl -u peers-relay.service\n" +
				"  start:       sudo peers service start --relay\n" +
				"  stop:        sudo peers service stop --relay\n" +
				"  restart:     sudo peers service restart --relay\n" +
				"  remove:      sudo peers service remove --relay\n" +
				"  uninstall:   sudo peers uninstall\n" +
				"The relay service was not started: /etc/peers/relay.yaml does not set relay.address.\n" +
				"Set relay.address there to the host:port Brokers use to reach this relay, then run sudo peers service start --relay.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) { return service.Options{Level: level}, nil },
				func(service.Options) (service.Result, error) { return tc.result, nil },
				nil,
			)

			a, stdout, stderr, stub := newDispatchApp("0.1.2")
			if tc.system {
				stub.euid = func() int { return 0 }
			}
			if got := a.run(context.Background(), []string{"service", "install", "--relay"}); got != exitOK {
				t.Fatalf("run(service install --relay) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceRemoveRelay checks the output of service remove --relay for each
// installation form.
func TestServiceRemoveRelay(t *testing.T) {
	cases := []struct {
		name   string
		result service.Result
		goos   string
		euid   int
		want   string
	}{
		{
			name:   "removed",
			result: service.Result{Removed: true},
			goos:   "linux",
			euid:   1000,
			want:   "Removed the user-level relay service (peers-relay.service).\n",
		},
		{
			name:   "removed on macOS",
			result: service.Result{Removed: true},
			goos:   "darwin",
			euid:   1000,
			want:   "Removed the user-level relay service (io.github.wangzw.peers.relay).\n",
		},
		{
			name:   "system",
			result: service.Result{Removed: true},
			goos:   "linux",
			euid:   0,
			want:   "Removed the system-level relay service (peers-relay.service).\n",
		},
		{
			name:   "not installed",
			result: service.Result{},
			goos:   "linux",
			euid:   1000,
			want:   "No relay service is installed at the user level; nothing was removed.\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				removed   service.Options
				uninstall int
			)
			setServiceSeams(t,
				func(level service.Level) (service.Options, error) {
					return service.Options{Level: level, GOOS: tc.goos}, nil
				},
				nil,
				func(opts service.Options) (service.Result, error) {
					uninstall++
					removed = opts
					return tc.result, nil
				},
			)
			setInstalledSeam(t, func(service.Options) (bool, error) { return true, nil })

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "remove", "--relay"}); got != exitOK {
				t.Fatalf("run(service remove --relay) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
			}
			if uninstall != 1 {
				t.Fatalf("uninstall called %d times, want 1", uninstall)
			}
			if removed.Kind != service.KindRelay {
				t.Errorf("Kind = %v, want KindRelay", removed.Kind)
			}
			if got, want := removed.Level, levelForTest(tc.euid == 0); got != want {
				t.Errorf("Level = %v, want %v", got, want)
			}
			if stdout.String() != tc.want {
				t.Fatalf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceRemoveRelayUserLevelWithoutUserService checks that an account whose
// user level has no relay service is told to use sudo when the system level has
// one, and that nothing is removed.
func TestServiceRemoveRelayUserLevelWithoutUserService(t *testing.T) {
	var uninstallCall int
	setServiceSeams(t,
		func(level service.Level) (service.Options, error) {
			return service.Options{Level: level, GOOS: "linux"}, nil
		},
		nil,
		func(service.Options) (service.Result, error) {
			uninstallCall++
			return service.Result{Removed: true}, nil
		},
	)
	setInstalledSeam(t, func(opts service.Options) (bool, error) {
		return opts.Level == service.LevelSystem && opts.Kind == service.KindRelay, nil
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), []string{"service", "remove", "--relay"}); got != exitFailure {
		t.Fatalf("run(service remove --relay) = %d, want %d", got, exitFailure)
	}
	if uninstallCall != 0 {
		t.Fatalf("uninstall calls = %d, want 0", uninstallCall)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	want := "peers service remove: no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service remove --relay\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestServiceInstallRejectsAdminGroupWithRelay checks that --admin-group with
// --relay is a usage error before anything runs, as root and as another
// account alike.
func TestServiceInstallRejectsAdminGroupWithRelay(t *testing.T) {
	for _, euid := range []int{0, 1000} {
		t.Run(fmt.Sprintf("euid=%d", euid), func(t *testing.T) {
			var calls int
			setServiceSeams(t,
				func(service.Level) (service.Options, error) {
					t.Fatal("default options ran for a usage error")
					return service.Options{}, nil
				},
				func(service.Options) (service.Result, error) {
					calls++
					return service.Result{}, nil
				},
				nil,
			)

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return euid }
			if got := a.run(context.Background(), []string{"service", "install", "--relay", "--admin-group", "ops"}); got != exitUsage {
				t.Fatalf("run(service install --relay --admin-group ops) = %d, want %d", got, exitUsage)
			}
			if calls != 0 {
				t.Fatalf("install calls = %d, want 0", calls)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			want := usageDiagnostic("peers service install", "--admin-group applies only to the system-level Broker service, not to the relay service")
			if stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
		})
	}
}

type controlSeams struct {
	options func(service.Level) (service.Options, error)
	start   func(service.Options) (service.Result, error)
	stop    func(service.Options) (service.Result, error)
	restart func(service.Options) (service.Result, error)
}

func setControlSeams(t *testing.T, s controlSeams) {
	t.Helper()
	previousOptions, previousStart, previousStop := defaultOptionsFn, startFn, stopFn
	previousRestart := restartFn
	if s.options != nil {
		defaultOptionsFn = s.options
	}
	if s.start != nil {
		startFn = s.start
	}
	if s.stop != nil {
		stopFn = s.stop
	}
	if s.restart != nil {
		restartFn = s.restart
	}
	t.Cleanup(func() {
		defaultOptionsFn, startFn, stopFn = previousOptions, previousStart, previousStop
		restartFn = previousRestart
	})
}

// TestServiceControlMapsVerbAndLevel checks that each control verb calls its
// operation at the level the account selects.
func TestServiceControlMapsVerbAndLevel(t *testing.T) {
	cases := []struct {
		command  string
		euid     int
		wantPast string
		want     service.Level
	}{
		{"start", 1000, "started", service.LevelUser},
		{"stop", 1000, "stopped", service.LevelUser},
		{"restart", 1000, "restarted", service.LevelUser},
		{"start", 0, "started", service.LevelSystem},
		{"stop", 0, "stopped", service.LevelSystem},
		{"restart", 0, "restarted", service.LevelSystem},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s euid=%d", tc.command, tc.euid), func(t *testing.T) {
			var (
				optionsLevel service.Level
				optionsCalls int
				calls        []string
			)
			operation := func(name string) func(service.Options) (service.Result, error) {
				return func(opts service.Options) (service.Result, error) {
					calls = append(calls, name)
					if opts.Level != tc.want {
						t.Errorf("%s got Level=%v, want %v", name, opts.Level, tc.want)
					}
					return service.Result{}, nil
				}
			}
			setControlSeams(t, controlSeams{
				options: func(level service.Level) (service.Options, error) {
					optionsCalls++
					optionsLevel = level
					return service.Options{Level: level}, nil
				},
				start:   operation("start"),
				stop:    operation("stop"),
				restart: operation("restart"),
			})

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			args := []string{"service", tc.command}
			if got := a.run(context.Background(), args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
			}
			if optionsCalls != 1 {
				t.Fatalf("options calls = %d, want 1", optionsCalls)
			}
			if optionsLevel != tc.want {
				t.Errorf("options level = %v, want %v", optionsLevel, tc.want)
			}
			if len(calls) != 1 || calls[0] != tc.command {
				t.Errorf("operations called = %v, want [%s]", calls, tc.command)
			}
			if want := fmt.Sprintf("The %s-level Broker service has %s.\n", tc.want, tc.wantPast); stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceControlRejectsArguments checks that level flags and positional
// arguments are usage errors.
func TestServiceControlRejectsArguments(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"service", "start", "--system"}, "unknown flag: --system"},
		{[]string{"service", "stop", "--user"}, "unknown flag: --user"},
		{[]string{"service", "restart", "extra"}, `unexpected argument "extra"`},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			setControlSeams(t, controlSeams{
				options: func(service.Level) (service.Options, error) {
					t.Fatal("default options ran for a usage error")
					return service.Options{}, nil
				},
				start: func(service.Options) (service.Result, error) {
					t.Fatal("start ran for a usage error")
					return service.Result{}, nil
				},
				stop: func(service.Options) (service.Result, error) {
					t.Fatal("stop ran for a usage error")
					return service.Result{}, nil
				},
				restart: func(service.Options) (service.Result, error) {
					t.Fatal("restart ran for a usage error")
					return service.Result{}, nil
				},
			})

			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.run(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tc.want)
			}
		})
	}
}

// TestServiceControlHelp checks that --help prints each control command's usage.
func TestServiceControlHelp(t *testing.T) {
	for _, command := range []string{"start", "stop", "restart"} {
		t.Run(command, func(t *testing.T) {
			setControlSeams(t, controlSeams{
				options: func(service.Level) (service.Options, error) {
					t.Fatal("default options ran for --help")
					return service.Options{}, nil
				},
			})
			a, stdout, stderr, _ := newDispatchApp("dev")
			if got := a.run(context.Background(), []string{"service", command, "--help"}); got != exitOK {
				t.Fatalf("run(service %s --help) = %d, want %d", command, got, exitOK)
			}
			if !strings.Contains(stdout.String(), "peers service "+command) {
				t.Errorf("stdout = %q, want the %s usage", stdout.String(), command)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceControlNotInstalled checks how the service package's
// NotInstalledError reaches standard error at each level.
func TestServiceControlNotInstalled(t *testing.T) {
	cases := []struct {
		name  string
		euid  int
		level service.Level
		atSys bool
		want  string
	}{
		{
			name:  "user level",
			euid:  1000,
			level: service.LevelUser,
			want:  "no Broker service is installed at the user level; install it with peers service install",
		},
		{
			name:  "user level with a system service",
			euid:  1000,
			level: service.LevelUser,
			atSys: true,
			want:  "no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service start",
		},
		{
			name:  "system level",
			euid:  0,
			level: service.LevelSystem,
			want:  "no Broker service is installed at the system level; install it with sudo peers service install",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setControlSeams(t, controlSeams{
				options: func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				start: func(service.Options) (service.Result, error) {
					return service.Result{}, &service.NotInstalledError{Command: "start", Level: tc.level, AtSystemLevel: tc.atSys}
				},
			})

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "start"}); got != exitFailure {
				t.Fatalf("run(service start) = %d, want %d", got, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if want := "peers service start: " + tc.want + "\n"; stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
		})
	}
}

// TestServiceControlDegraded checks the output and exit code of a control
// command that ends in a degraded run.
func TestServiceControlDegraded(t *testing.T) {
	cases := []struct {
		name  string
		level service.DegradedLevel
		euid  int
		want  service.Level
		sudo  string
	}{
		{"local_only", service.DegradedLocalOnly, 1000, service.LevelUser, ""},
		{"diagnostics_only", service.DegradedDiagnosticsOnly, 1000, service.LevelUser, ""},
		{"system", service.DegradedLocalOnly, 0, service.LevelSystem, "sudo "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := service.DegradedState{
				Level:  tc.level,
				Step:   "listen",
				Reason: "listen :17443: address already in use",
				Fix:    "change broker.listen",
			}
			setControlSeams(t, controlSeams{
				options: func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				start: func(service.Options) (service.Result, error) {
					return service.Result{Domain: "gui/501"}, &service.DegradedError{State: state}
				},
			})

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "start"}); got != exitServiceDegraded {
				t.Fatalf("run(service start) = %d, want %d", got, exitServiceDegraded)
			}
			if want := fmt.Sprintf("The %s-level Broker service has started.\n", tc.want); stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
			want := fmt.Sprintf("The Broker is running degraded; run %speers service status to see why and how to fix it.\n", tc.sudo)
			if stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
		})
	}
}

// TestServiceControlFailure checks that a failed operation reaches standard
// error with the failure exit code.
func TestServiceControlFailure(t *testing.T) {
	setControlSeams(t, controlSeams{
		options: func(service.Level) (service.Options, error) { return service.Options{}, nil },
		stop: func(service.Options) (service.Result, error) {
			return service.Result{}, errors.New("systemctl failed")
		},
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), []string{"service", "stop"}); got != exitFailure {
		t.Fatalf("run(service stop) = %d, want %d", got, exitFailure)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty after a failure", stdout.String())
	}
	if want := "peers service stop: systemctl failed\n"; stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestServiceControlDefaultOptionsError checks that a failure to build the
// options stops the command before the operation runs.
func TestServiceControlDefaultOptionsError(t *testing.T) {
	var calls int
	setControlSeams(t, controlSeams{
		options: func(service.Level) (service.Options, error) { return service.Options{}, errors.New("no executable") },
		restart: func(service.Options) (service.Result, error) {
			calls++
			return service.Result{}, nil
		},
	})

	a, stdout, stderr, _ := newDispatchApp("dev")
	if got := a.run(context.Background(), []string{"service", "restart"}); got != exitFailure {
		t.Fatalf("run(service restart) = %d, want %d", got, exitFailure)
	}
	if calls != 0 {
		t.Errorf("restart calls = %d, want 0", calls)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if want := "peers service restart: no executable\n"; stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestServiceControlRelaySelectsTheKindAndLevel checks that --relay makes each
// control verb act on the relay kind at the account's level.
func TestServiceControlRelaySelectsTheKindAndLevel(t *testing.T) {
	cases := []struct {
		command  string
		euid     int
		wantPast string
		want     service.Level
	}{
		{"start", 1000, "started", service.LevelUser},
		{"stop", 1000, "stopped", service.LevelUser},
		{"restart", 1000, "restarted", service.LevelUser},
		{"start", 0, "started", service.LevelSystem},
		{"stop", 0, "stopped", service.LevelSystem},
		{"restart", 0, "restarted", service.LevelSystem},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s euid=%d", tc.command, tc.euid), func(t *testing.T) {
			var (
				calls    []string
				captured service.Options
			)
			operation := func(name string) func(service.Options) (service.Result, error) {
				return func(opts service.Options) (service.Result, error) {
					calls = append(calls, name)
					captured = opts
					return service.Result{}, nil
				}
			}
			readStatusCalls, probeCalls := 0, 0
			setControlSeams(t, controlSeams{
				options: func(level service.Level) (service.Options, error) {
					return service.Options{
						Level: level,
						Probe: func(string) (int, bool) {
							probeCalls++
							return 0, false
						},
						Relay: service.RelayHooks{
							Paths: func(int) service.RelayPaths {
								return service.RelayPaths{StatusFile: "/run/peers/relay-status.json"}
							},
							ReadStatus: func(string) (service.RelayStatus, error) {
								readStatusCalls++
								return service.RelayStatus{PID: os.Getpid()}, nil
							},
						},
					}, nil
				},
				start:   operation("start"),
				stop:    operation("stop"),
				restart: operation("restart"),
			})

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			args := []string{"service", tc.command, "--relay"}
			if got := a.run(context.Background(), args); got != exitOK {
				t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
			}
			if len(calls) != 1 || calls[0] != tc.command {
				t.Errorf("operations called = %v, want [%s]", calls, tc.command)
			}
			if captured.Kind != service.KindRelay {
				t.Errorf("Kind = %v, want KindRelay", captured.Kind)
			}
			if captured.Level != tc.want {
				t.Errorf("Level = %v, want %v", captured.Level, tc.want)
			}
			if captured.Ready == nil {
				t.Fatal("Ready is nil, want the relay readiness probe")
			}
			state, err := captured.Ready(context.Background(), os.Getpid())
			if err != nil {
				t.Fatalf("Ready: %v", err)
			}
			if !state.Ready {
				t.Errorf("Ready state = %+v, want ready from the relay status record", state)
			}
			if readStatusCalls != 1 {
				t.Errorf("ReadStatus calls = %d, want 1", readStatusCalls)
			}
			if probeCalls != 0 {
				t.Errorf("Probe calls = %d, want 0 for the relay readiness probe", probeCalls)
			}
			if want := fmt.Sprintf("The %s-level relay service has %s.\n", tc.want, tc.wantPast); stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

// TestServiceControlRelayNotInstalled checks how the relay's not-installed
// errors reach standard error at each level.
func TestServiceControlRelayNotInstalled(t *testing.T) {
	cases := []struct {
		name  string
		euid  int
		level service.Level
		atSys bool
		want  string
	}{
		{
			name:  "user level",
			euid:  1000,
			level: service.LevelUser,
			want:  "no relay service is installed at the user level; install it with peers service install --relay",
		},
		{
			name:  "user level with a system service",
			euid:  1000,
			level: service.LevelUser,
			atSys: true,
			want:  "no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service start --relay",
		},
		{
			name:  "system level",
			euid:  0,
			level: service.LevelSystem,
			want:  "no relay service is installed at the system level; install it with sudo peers service install --relay",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setControlSeams(t, controlSeams{
				options: func(level service.Level) (service.Options, error) {
					return service.Options{Level: level}, nil
				},
				start: func(service.Options) (service.Result, error) {
					return service.Result{}, &service.NotInstalledError{
						Command: "start", Kind: service.KindRelay, Level: tc.level, AtSystemLevel: tc.atSys,
					}
				},
			})

			a, stdout, stderr, stub := newDispatchApp("dev")
			stub.euid = func() int { return tc.euid }
			if got := a.run(context.Background(), []string{"service", "start", "--relay"}); got != exitFailure {
				t.Fatalf("run(service start --relay) = %d, want %d", got, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if want := "peers service start: " + tc.want + "\n"; stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
		})
	}
}

// TestServiceRelayRejectsLevelFlags checks that --system and --user are unknown
// flags on the relay-serving service commands.
func TestServiceRelayRejectsLevelFlags(t *testing.T) {
	for _, command := range []string{"install", "remove", "start", "stop", "restart"} {
		for _, flag := range []string{"--system", "--user"} {
			t.Run(command+"/"+flag, func(t *testing.T) {
				called := false
				record := func(service.Options) (service.Result, error) {
					called = true
					return service.Result{}, nil
				}
				setServiceSeams(t,
					func(service.Level) (service.Options, error) { called = true; return service.Options{}, nil },
					record,
					record,
				)
				setControlSeams(t, controlSeams{
					options: func(service.Level) (service.Options, error) { called = true; return service.Options{}, nil },
					start:   record,
					stop:    record,
					restart: record,
				})

				a, _, stderr, _ := newDispatchApp("dev")
				args := []string{"service", command, "--relay", flag}
				if got := a.run(context.Background(), args); got != exitUsage {
					t.Fatalf("run(%q) = %d, want %d (stderr %q)", args, got, exitUsage, stderr.String())
				}
				if want := usageDiagnostic("peers service "+command, "unknown flag: "+flag); stderr.String() != want {
					t.Errorf("stderr = %q, want %q", stderr.String(), want)
				}
				if called {
					t.Errorf("a service seam ran for a usage error")
				}
			})
		}
	}
}
