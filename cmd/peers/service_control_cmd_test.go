package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/service"
)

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
