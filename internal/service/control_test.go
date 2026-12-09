package service

import (
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/progname"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// withRelayAccountHooks makes opts carry the relay account Start and Restart
// look up, so a test that starts the system-level relay needs no real account.
func withRelayAccountHooks(opts Options) Options {
	opts.Relay.Account = func() (string, string) { return "peers-relay", "peers-relay" }
	opts.LookupAccount = func(string) (accountdb.User, error) {
		return accountdb.User{Name: "peers-relay", UID: 997, GID: 997}, nil
	}
	return opts
}

func writeInstalledUnit(t *testing.T, opts Options) string {
	t.Helper()
	path, err := unitPath(opts)
	if err != nil {
		t.Fatalf("unitPath: %v", err)
	}
	fsPath := rooted(opts, path)
	if err := os.MkdirAll(filepath.Dir(fsPath), 0o755); err != nil {
		t.Fatalf("create %s: %v", filepath.Dir(fsPath), err)
	}
	if err := os.WriteFile(fsPath, []byte("unit\n"), 0o644); err != nil {
		t.Fatalf("write %s: %v", fsPath, err)
	}
	return path
}

func linuxControlOptions(t *testing.T) Options {
	t.Helper()
	return baseOptions(t)
}

// TestStartLinuxUser checks that a user Linux start runs systemctl start and
// reports the service ready at pid 4242.
func TestStartLinuxUser(t *testing.T) {
	opts := linuxControlOptions(t)
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if name == "systemctl" && slices.Contains(args, "start") {
			started = true
		}
		if name == "systemctl" && slices.Contains(args, "show") {
			if started {
				return []byte("4242\n"), nil
			}
			return []byte("0\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) {
		if started {
			return 4242, true
		}
		return 0, false
	}
	opts.Ready = brokerReady(opts)

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if want := []string{
		"systemctl --user enable peers.service",
		"systemctl --user start peers.service",
	}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	wantCmds := []string{
		"systemctl --user enable peers.service",
		"systemctl --user start peers.service",
		"systemctl --user show --property MainPID --value peers.service",
	}
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if res.Domain != "" {
		t.Errorf("Domain = %q, want empty on Linux", res.Domain)
	}
}

// TestStartLinuxSystem checks that a system Linux start runs the system
// systemctl start first and reports the service ready.
func TestStartLinuxSystem(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "start") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, started }
	opts.Ready = brokerReady(opts)

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if want := []string{
		"systemctl enable peers.service",
		"systemctl start peers.service",
	}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if len(cmds) < 2 || cmds[0] != "systemctl enable peers.service" || cmds[1] != "systemctl start peers.service" {
		t.Errorf("commands = %q, want the system enable before the start", cmds)
	}
}

// TestStopLinux checks that a Linux stop runs systemctl stop and reports the
// same command.
func TestStopLinux(t *testing.T) {
	opts := linuxControlOptions(t)
	writeInstalledUnit(t, opts)

	var cmds []string
	opts.Run = recordCommands(&cmds)

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if want := []string{"systemctl --user stop peers.service"}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if !slices.Equal(cmds, res.Commands) {
		t.Errorf("commands = %q, want %q", cmds, res.Commands)
	}
}

// TestRestartLinux checks that a Linux restart runs systemctl restart and then
// waits for the service to report ready.
func TestRestartLinux(t *testing.T) {
	opts := linuxControlOptions(t)
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "restart") {
			started = true
		}
		if slices.Contains(args, "show") && started {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, started }
	opts.Ready = brokerReady(opts)

	res, err := Restart(opts)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	want := []string{"systemctl --user restart peers.service"}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	wantCmds := append(want, "systemctl --user show --property MainPID --value peers.service")
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
}

// writeDefinitionContent writes content at opts' definition path and returns
// the definition's logical path.
func writeDefinitionContent(t *testing.T, opts Options, content string) string {
	t.Helper()
	path, err := unitPath(opts)
	if err != nil {
		t.Fatalf("unitPath: %v", err)
	}
	fsPath := rooted(opts, path)
	if err := os.MkdirAll(filepath.Dir(fsPath), 0o755); err != nil {
		t.Fatalf("create %s: %v", filepath.Dir(fsPath), err)
	}
	if err := os.WriteFile(fsPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", fsPath, err)
	}
	return path
}

// linkName returns the program-name link kind starts, Broker or Relay.
func linkName(kind Kind) string {
	if kind == KindRelay {
		return progname.Relay
	}
	return progname.Broker
}

// startCommandDefinition renders the definition of kind at goos that starts
// link, so a test can name the link it wants the check to verify.
func startCommandDefinition(goos string, kind Kind, link string) string {
	args := []string{link, "run"}
	if kind == KindBroker {
		args = append(args, "--allow-degraded")
	}
	if goos == "darwin" {
		var b strings.Builder
		b.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<plist version=\"1.0\">\n<dict>\n\t<key>ProgramArguments</key>\n\t<array>\n")
		for _, arg := range args {
			b.WriteString("\t\t<string>" + arg + "</string>\n")
		}
		b.WriteString("\t</array>\n</dict>\n</plist>\n")
		return b.String()
	}
	return "[Service]\nExecStart=" + strings.Join(args, " ") + "\n"
}

// startReadyOptions makes opts' runner and readiness probe report a started
// service, so a Start that passes the link check runs to completion, and
// returns the commands it recorded.
func startReadyOptions(opts Options) (Options, *[]string) {
	cmds := new([]string)
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		*cmds = append(*cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "start") {
			started = true
		}
		if slices.Contains(args, "show") && started {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(context.Context, int) (ReadyState, error) {
		return ReadyState{Ready: started}, nil
	}
	return opts, cmds
}

// TestStartAndRestartRefuseAProgramNameLinkThatCannotStart checks that a
// definition starting a program-name link that is missing, is a regular file,
// points to a file of another name or dangles fails start and restart on Linux
// and macOS, naming the definition and the install command before the fake
// command runner records a command.
func TestStartAndRestartRefuseAProgramNameLinkThatCannotStart(t *testing.T) {
	for _, goos := range []string{"linux", "darwin"} {
		for _, kind := range []Kind{KindBroker, KindRelay} {
			for _, broken := range []string{"missing", "regular file", "another name", "dangling link"} {
				t.Run(goos+"/"+kind.String()+"/"+broken, func(t *testing.T) {
					var (
						opts Options
						cmds *[]string
					)
					if goos == "darwin" {
						var fake *darwinFake
						opts, fake = darwinControlOptions(t)
						cmds = &fake.cmds
					} else {
						opts = linuxControlOptions(t)
						recorded := new([]string)
						opts.Run = recordCommands(recorded)
						cmds = recorded
					}
					opts.Kind = kind

					link := progname.Path(opts.Exe, linkName(kind))
					fsLink := rooted(opts, link)
					if err := os.MkdirAll(filepath.Dir(fsLink), 0o755); err != nil {
						t.Fatalf("create %s: %v", filepath.Dir(fsLink), err)
					}
					if err := os.WriteFile(rooted(opts, opts.Exe), []byte("bin"), 0o755); err != nil {
						t.Fatalf("write the client binary: %v", err)
					}
					switch broken {
					case "regular file":
						if err := os.WriteFile(fsLink, []byte("not a link"), 0o755); err != nil {
							t.Fatalf("write %s: %v", fsLink, err)
						}
					case "another name":
						other := filepath.Join(filepath.Dir(fsLink), "peers-other")
						if err := os.WriteFile(other, []byte("other"), 0o755); err != nil {
							t.Fatalf("write %s: %v", other, err)
						}
						if err := os.Symlink(filepath.Base(other), fsLink); err != nil {
							t.Fatalf("create the link: %v", err)
						}
					case "dangling link":
						if err := os.Symlink("peers-gone", fsLink); err != nil {
							t.Fatalf("create the link: %v", err)
						}
					}
					defPath := writeDefinitionContent(t, opts, startCommandDefinition(goos, kind, link))

					reason := "which is not a symbolic link to the client binary"
					if broken == "missing" {
						reason = "which is missing"
					}
					for _, command := range []string{"start", "restart"} {
						want := fmt.Sprintf("cannot %s the service: the definition %s starts %s, %s; run `%s install` to recreate the program-name link and rewrite the definition", command, defPath, link, reason, linkName(kind))
						var err error
						if command == "start" {
							_, err = Start(opts)
						} else {
							_, err = Restart(opts)
						}
						if err == nil || err.Error() != want {
							t.Fatalf("%s error = %v, want %q", command, err, want)
						}
						if len(*cmds) != 0 {
							t.Fatalf("%s ran commands %q, want none", command, *cmds)
						}
					}
				})
			}
		}
	}
}

// TestCheckProgramNameLinkAcceptsACorrectLink checks that a program-name link
// under opts.Root resolving to the client binary passes the check.
func TestCheckProgramNameLinkAcceptsACorrectLink(t *testing.T) {
	opts := linuxControlOptions(t)
	binDir := rooted(opts, filepath.Dir(opts.Exe))
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("create %s: %v", binDir, err)
	}
	if err := os.WriteFile(rooted(opts, opts.Exe), []byte("bin"), 0o755); err != nil {
		t.Fatalf("write the client binary: %v", err)
	}
	link := progname.Path(opts.Exe, progname.Broker)
	if err := os.Symlink(filepath.Base(opts.Exe), rooted(opts, link)); err != nil {
		t.Fatalf("create the link: %v", err)
	}
	writeDefinitionContent(t, opts, startCommandDefinition("linux", KindBroker, link))

	if err := checkProgramNameLink(opts, "start"); err != nil {
		t.Fatalf("checkProgramNameLink: %v", err)
	}
}

// TestStartAcceptsAProgramNameLinkToARenamedClient checks that a link to a
// client binary whose base name is not peers passes the start check, which
// accepts every link EnsureLinks leaves, and the start proceeds.
func TestStartAcceptsAProgramNameLinkToARenamedClient(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Root = ""
	opts.XDGConfigHome = t.TempDir()
	binDir := t.TempDir()
	opts.Exe = filepath.Join(binDir, "peers-dev")
	if err := os.WriteFile(opts.Exe, []byte("bin"), 0o755); err != nil {
		t.Fatalf("write the client binary: %v", err)
	}
	link := progname.Path(opts.Exe, progname.Broker)
	if err := os.Symlink(filepath.Base(opts.Exe), link); err != nil {
		t.Fatalf("create the link: %v", err)
	}
	writeDefinitionContent(t, opts, startCommandDefinition("linux", KindBroker, link))

	opts, cmds := startReadyOptions(opts)
	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(res.Commands) == 0 || len(*cmds) == 0 {
		t.Fatalf("Start ran no service-manager command; Result.Commands = %q", res.Commands)
	}
}

// TestStartWithUnitDefinitionAndLinksUnderRoot checks that the link check reads
// the definition and its link through opts.Root, so a definition written by
// writeUnit and a link beside the client binary under Root start the service.
func TestStartWithUnitDefinitionAndLinksUnderRoot(t *testing.T) {
	opts := linuxControlOptions(t)
	binDir := rooted(opts, filepath.Dir(opts.Exe))
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("create %s: %v", binDir, err)
	}
	if err := os.WriteFile(rooted(opts, opts.Exe), []byte("bin"), 0o755); err != nil {
		t.Fatalf("write the client binary: %v", err)
	}
	if err := os.Symlink(filepath.Base(opts.Exe), rooted(opts, progname.Path(opts.Exe, progname.Broker))); err != nil {
		t.Fatalf("create the link: %v", err)
	}
	if _, err := writeUnit(opts); err != nil {
		t.Fatalf("writeUnit: %v", err)
	}

	opts, cmds := startReadyOptions(opts)
	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(res.Commands) == 0 || len(*cmds) == 0 {
		t.Fatalf("Start ran no service-manager command; Result.Commands = %q", res.Commands)
	}
}

// TestStartAcceptsAPreSplitDefinition checks that a definition that starts the
// client binary itself, naming neither program name, is left to the service
// manager and the start proceeds.
func TestStartAcceptsAPreSplitDefinition(t *testing.T) {
	opts := linuxControlOptions(t)
	writeDefinitionContent(t, opts, startCommandDefinition("linux", KindBroker, opts.Exe))

	opts, cmds := startReadyOptions(opts)
	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(res.Commands) == 0 || len(*cmds) == 0 {
		t.Fatalf("Start ran no service-manager command; Result.Commands = %q", res.Commands)
	}
}

// TestStopRunsWithoutAProgramNameLink checks that stop does not inspect the
// program-name link, so it stops a service whose link is missing.
func TestStopRunsWithoutAProgramNameLink(t *testing.T) {
	opts := linuxControlOptions(t)
	writeDefinitionContent(t, opts, startCommandDefinition("linux", KindBroker, progname.Path(opts.Exe, progname.Broker)))

	var cmds []string
	opts.Run = recordCommands(&cmds)
	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if want := []string{"systemctl --user stop peers.service"}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if len(cmds) == 0 {
		t.Fatal("Stop ran no service-manager command")
	}
}

// TestInstallProgramHint checks that the hint names the program's install
// command, with sudo at the system level.
func TestInstallProgramHint(t *testing.T) {
	opts := baseOptions(t)
	for _, kind := range []Kind{KindBroker, KindRelay} {
		for _, level := range []Level{LevelUser, LevelSystem} {
			t.Run(kind.String()+"/"+level.String(), func(t *testing.T) {
				o := opts
				o.Kind = kind
				o.Level = level
				want := linkName(kind) + " install"
				if level == LevelSystem {
					want = "sudo " + want
				}
				if got := installProgramHint(o); got != want {
					t.Errorf("installProgramHint = %q, want %q", got, want)
				}
			})
		}
	}
}

// TestStartNotInstalled checks that Start at either level returns ErrNotInstalled
// naming the level before running a start, stop or restart command.
func TestStartNotInstalled(t *testing.T) {
	for _, system := range []bool{false, true} {
		t.Run(fmt.Sprintf("system=%t", system), func(t *testing.T) {
			opts := linuxControlOptions(t)
			opts.Level = levelFor(system)
			var cmds []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
				return nil, exitError(t, 1)
			}

			_, err := Start(opts)
			if !errors.Is(err, ErrNotInstalled) {
				t.Fatalf("Start error = %v, want ErrNotInstalled", err)
			}
			var notInstalled *NotInstalledError
			if !errors.As(err, &notInstalled) {
				t.Fatalf("Start error = %v, want *NotInstalledError", err)
			}
			if notInstalled.AtSystemLevel {
				t.Error("AtSystemLevel = true, want false when the system level reports nothing")
			}
			level := "user level"
			if system {
				level = "system level"
			}
			if !strings.Contains(err.Error(), level) {
				t.Errorf("error %q does not name the %s", err, level)
			}
			for _, cmd := range cmds {
				for _, verb := range []string{" start", " stop", " restart"} {
					if strings.Contains(cmd, verb) {
						t.Errorf("Start ran %q before reporting the service is not installed", cmd)
					}
				}
			}
		})
	}
}

// TestNotInstalledAtTheUserLevelWithASystemService checks the sudo hint when the
// caller's user level has no service but the system level does.
func TestNotInstalledAtTheUserLevelWithASystemService(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if name == "systemctl" && !slices.Contains(args, "--"+"user") && slices.Contains(args, "is-enabled") {
			return []byte("enabled\n"), nil
		}
		return nil, exitError(t, 1)
	}

	_, err := Start(opts)
	var notInstalled *NotInstalledError
	if !errors.As(err, &notInstalled) {
		t.Fatalf("Start error = %v, want *NotInstalledError", err)
	}
	if !notInstalled.AtSystemLevel {
		t.Errorf("AtSystemLevel = false, want true when the system unit reports installed")
	}
	const want = "no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service start"
	if err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
}

// TestStopAndRestartNotInstalled checks that Stop and Restart return
// ErrNotInstalled when no service is installed.
func TestStopAndRestartNotInstalled(t *testing.T) {
	for _, verb := range []string{"Stop", "Restart"} {
		t.Run(verb, func(t *testing.T) {
			opts := linuxControlOptions(t)
			opts.Run = func(string, ...string) ([]byte, error) { return nil, exitError(t, 1) }
			var err error
			if verb == "Stop" {
				_, err = Stop(opts)
			} else {
				_, err = Restart(opts)
			}
			if !errors.Is(err, ErrNotInstalled) {
				t.Fatalf("%s error = %v, want ErrNotInstalled", verb, err)
			}
		})
	}
}

// TestStartReadinessTimeoutKeepsTheServiceEnabled checks that a start whose
// Broker never answers reports the startup_failed reason without stopping or
// disabling the service.
func TestStartReadinessTimeoutKeepsTheServiceEnabled(t *testing.T) {
	opts := linuxControlOptions(t)
	writeInstalledUnit(t, opts)
	opts.ReadyTimeout = 20 * time.Millisecond

	var cmds []string
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		switch {
		case name == "systemctl" && slices.Contains(args, "show"):
			return []byte("0\n"), nil
		case name == "journalctl":
			return []byte(fmt.Sprintf(`{"time":%q,"event":"startup_failed","error":"bind: address already in use"}`,
				time.Now().UTC().Format(time.RFC3339Nano))), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 0, false }

	res, err := Start(opts)
	if err == nil {
		t.Fatal("Start succeeded although the Broker never answered")
	}
	if !strings.Contains(err.Error(), "startup_failed record says: bind: address already in use") {
		t.Errorf("error = %q, want the startup_failed reason", err)
	}
	if want := []string{
		"systemctl --user enable peers.service",
		"systemctl --user start peers.service",
	}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	for _, cmd := range cmds {
		if strings.Contains(cmd, "disable") || strings.Contains(cmd, "stop") {
			t.Errorf("a failed start ran %q; it must not stop or disable the service", cmd)
		}
	}
}

// TestStartReportsDegraded checks that Start returns a *DegradedError carrying
// the state together with a complete Result.
func TestStartReportsDegraded(t *testing.T) {
	opts := linuxControlOptions(t)
	writeInstalledUnit(t, opts)

	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "start") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Probe = func(string) (int, bool) { return 4242, started }
	want := DegradedState{Level: DegradedLocalOnly, Step: "listen", Reason: "listen :17443: address already in use", Fix: "change broker.listen"}
	opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) { return want, true, nil })

	res, err := Start(opts)
	var degraded *DegradedError
	if !errors.As(err, &degraded) {
		t.Fatalf("Start error = %v, want *DegradedError", err)
	}
	if degraded.State != want {
		t.Errorf("DegradedError.State = %+v, want %+v", degraded.State, want)
	}
	if wantCmds := []string{
		"systemctl --user enable peers.service",
		"systemctl --user start peers.service",
	}; !slices.Equal(res.Commands, wantCmds) {
		t.Errorf("Result.Commands = %q, want the complete result %q", res.Commands, wantCmds)
	}
}

// TestStartReportsStatusProbeError checks that a failing status probe is retried
// and reported with the run log hint, not as a *DegradedError.
func TestStartReportsStatusProbeError(t *testing.T) {
	cases := []struct {
		name   string
		system bool
		want   string
	}{
		{"user installation", false, "journalctl --user -u peers.service"},
		{"system installation", true, "journalctl -u peers.service"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := linuxControlOptions(t)
			if tc.system {
				opts.Level = LevelSystem
				opts.EUID = 0
				opts.UID = 0
			}
			writeInstalledUnit(t, opts)
			opts.ReadyTimeout = 150 * time.Millisecond
			started := false
			opts.Run = func(name string, args ...string) ([]byte, error) {
				if slices.Contains(args, "start") {
					started = true
				}
				if slices.Contains(args, "show") {
					return []byte("4242\n"), nil
				}
				return nil, nil
			}
			opts.Probe = func(string) (int, bool) { return 4242, started }
			probes := 0
			opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) {
				probes++
				return DegradedState{}, false, errors.New("connection reset")
			})

			_, err := Start(opts)
			if err == nil {
				t.Fatal("Start error = nil, want the status probe error")
			}
			for _, want := range []string{"connection reset", "cannot read the status", tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("Start error = %q, want it to contain %q", err, want)
				}
			}
			if probes < 2 {
				t.Errorf("StatusProbe calls = %d, want it retried until the readiness deadline", probes)
			}
			var degraded *DegradedError
			if errors.As(err, &degraded) {
				t.Fatalf("Start reported *DegradedError for a probe error: %v", err)
			}
		})
	}
}

// TestStartAndRestartRetryTheStatusProbe checks that both commands retry a
// Status call that fails once instead of failing the command.
func TestStartAndRestartRetryTheStatusProbe(t *testing.T) {
	for _, command := range []string{"start", "restart"} {
		t.Run(command, func(t *testing.T) {
			opts := linuxControlOptions(t)
			writeInstalledUnit(t, opts)
			opts.ReadyTimeout = 250 * time.Millisecond
			started := false
			opts.Run = func(name string, args ...string) ([]byte, error) {
				if slices.Contains(args, command) {
					started = true
				}
				if slices.Contains(args, "show") && started {
					return []byte("4242\n"), nil
				}
				return nil, nil
			}
			opts.Probe = func(string) (int, bool) { return 4242, started }
			probes := 0
			opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) {
				probes++
				if probes == 1 {
					return DegradedState{}, false, errors.New("connection reset")
				}
				return DegradedState{}, false, nil
			})

			var err error
			if command == "start" {
				_, err = Start(opts)
			} else {
				_, err = Restart(opts)
			}
			if err != nil {
				t.Fatalf("%s: %v", command, err)
			}
			if probes < 2 {
				t.Errorf("StatusProbe calls = %d, want a retry", probes)
			}
		})
	}
}

type darwinFake struct {
	t                    *testing.T
	cmds                 []string
	label                string
	loaded               bool
	pid                  int
	bootstrapFailures    int
	bootstraps           int
	stillLoadedPolls     int
	remainingLoadedPolls int
	unloadedAt           int
}

func (f *darwinFake) run(name string, args ...string) ([]byte, error) {
	f.cmds = append(f.cmds, strings.Join(append([]string{name}, args...), " "))
	if name != "launchctl" || len(args) == 0 {
		return nil, nil
	}
	switch args[0] {
	case "print":
		if len(args) != 2 {
			return nil, nil
		}
		switch args[1] {
		case "gui/501", "system":
			return []byte("domain\n"), nil
		case "gui/501/" + f.label, "system/" + f.label:
			if f.loaded {
				return []byte(fmt.Sprintf("state = running\n\tpid = %d\n", f.pid)), nil
			}
			if f.remainingLoadedPolls > 0 {
				f.remainingLoadedPolls--
				return []byte("state = running\n"), nil
			}
			f.unloadedAt = len(f.cmds) - 1
			return []byte("Could not find service"), exitError(f.t, 113)
		default:
			return []byte("Could not find domain"), exitError(f.t, 113)
		}
	case "bootout":
		if !f.loaded {
			return []byte("No such process"), exitError(f.t, 3)
		}
		f.loaded = false
		f.pid = 0
		f.remainingLoadedPolls = f.stillLoadedPolls
		f.unloadedAt = -1
		return nil, nil
	case "enable":
		return nil, nil
	case "kickstart":
		f.loaded = true
		f.pid = 4242
		f.remainingLoadedPolls = 0
		return nil, nil
	case "bootstrap":
		f.bootstraps++
		if f.bootstrapFailures > 0 {
			f.bootstrapFailures--
			return []byte("Bootstrap failed: 5: Input/output error"), exitError(f.t, 5)
		}
		f.loaded = true
		f.pid = 4242
		f.remainingLoadedPolls = 0
		return nil, nil
	}
	return nil, nil
}

func darwinControlOptions(t *testing.T) (Options, *darwinFake) {
	t.Helper()
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	opts.UID = 501
	opts.EUID = 501
	opts.Exe = "/usr/local/bin/peers"
	opts.TempDir = "/tmp"
	fake := &darwinFake{t: t, label: Label, unloadedAt: -1}
	opts.Run = fake.run
	opts.Probe = func(string) (int, bool) { return fake.pid, fake.loaded }
	opts.Ready = brokerReady(opts)
	return opts, fake
}

// TestStartDarwinBootstrapsAnUnloadedService checks that a start of an unloaded
// darwin service enables the label and bootstraps the plist.
func TestStartDarwinBootstrapsAnUnloadedService(t *testing.T) {
	opts, _ := darwinControlOptions(t)
	plist := writeInstalledUnit(t, opts)

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{
		"launchctl enable gui/501/" + Label,
		"launchctl bootstrap gui/501 " + plist,
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if res.Domain != "gui/501" {
		t.Errorf("Domain = %q, want gui/501", res.Domain)
	}
}

// TestStartDarwinKickstartsALoadedService checks that a start of a loaded darwin
// service kickstarts the job in place.
func TestStartDarwinKickstartsALoadedService(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{"launchctl kickstart gui/501/" + Label}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if !fake.loaded || fake.pid != 4242 {
		t.Errorf("after kickstart loaded=%t pid=%d, want loaded with pid 4242", fake.loaded, fake.pid)
	}
}

// TestStopDarwinWaitsForUnload checks that a darwin stop boots the job out,
// leaves the enabled state alone and returns with the job unloaded.
func TestStopDarwinWaitsForUnload(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	want := []string{"launchctl bootout gui/501/" + Label}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if fake.loaded {
		t.Error("the job is still loaded after Stop")
	}
	for _, cmd := range res.Commands {
		if strings.Contains(cmd, "enable") || strings.Contains(cmd, "bootstrap") || strings.Contains(cmd, "disable") {
			t.Errorf("Stop ran %q; it must not change the enabled state", cmd)
		}
	}
}

// TestStopDarwinWaitsUntilLaunchdReportsUnloaded checks that Stop keeps probing
// until launchctl reports the job gone after bootout.
func TestStopDarwinWaitsUntilLaunchdReportsUnloaded(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111
	fake.stillLoadedPolls = 3

	if _, err := Stop(opts); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	bootoutAt := slices.Index(fake.cmds, "launchctl bootout gui/501/"+Label)
	if bootoutAt < 0 {
		t.Fatalf("commands = %q, want a bootout", fake.cmds)
	}
	if fake.unloadedAt < 0 {
		t.Fatal("Stop returned before launchctl print reported the job unloaded")
	}
	if got := fake.unloadedAt - bootoutAt - 1; got != fake.stillLoadedPolls {
		t.Errorf("print probes reporting the job still loaded after bootout = %d, want %d; commands = %q",
			got, fake.stillLoadedPolls, fake.cmds)
	}
}

// TestStopDarwinIgnoresBootoutExitThree checks that Stop succeeds when bootout
// reports exit 3 because the job was not loaded.
func TestStopDarwinIgnoresBootoutExitThree(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = false

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if want := []string{"launchctl bootout gui/501/" + Label}; !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestRestartDarwinReloadsThePlist checks that a darwin restart boots out, enables
// and bootstraps the plist, leaving the job loaded at pid 4242.
func TestRestartDarwinReloadsThePlist(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	plist := writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111

	res, err := Restart(opts)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	want := []string{
		"launchctl bootout gui/501/" + Label,
		"launchctl enable gui/501/" + Label,
		"launchctl bootstrap gui/501 " + plist,
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	if !fake.loaded || fake.pid != 4242 {
		t.Errorf("after restart loaded=%t pid=%d, want loaded with pid 4242", fake.loaded, fake.pid)
	}
}

// TestRestartDarwinNotLoadedSkipsBootoutExitThree checks that a restart of an
// unloaded darwin service ignores bootout's exit 3 and still enables and
// bootstraps.
func TestRestartDarwinNotLoadedSkipsBootoutExitThree(t *testing.T) {
	opts, _ := darwinControlOptions(t)
	plist := writeInstalledUnit(t, opts)

	res, err := Restart(opts)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	want := []string{
		"launchctl bootout gui/501/" + Label,
		"launchctl enable gui/501/" + Label,
		"launchctl bootstrap gui/501 " + plist,
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestRestartDarwinBootstrapsAfterLaunchdReportsUnloaded checks that Restart
// bootstraps only after launchctl reports the old job gone.
func TestRestartDarwinBootstrapsAfterLaunchdReportsUnloaded(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	plist := writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111
	fake.stillLoadedPolls = 3

	if _, err := Restart(opts); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	bootoutAt := slices.Index(fake.cmds, "launchctl bootout gui/501/"+Label)
	if bootoutAt < 0 {
		t.Fatalf("commands = %q, want a bootout", fake.cmds)
	}
	bootstrapAt := slices.Index(fake.cmds, "launchctl bootstrap gui/501 "+plist)
	if bootstrapAt < 0 {
		t.Fatalf("commands = %q, want a bootstrap", fake.cmds)
	}
	if fake.unloadedAt < 0 {
		t.Fatal("Restart bootstrapped before launchctl print reported the job unloaded")
	}
	if bootstrapAt < fake.unloadedAt {
		t.Errorf("commands = %q, want the bootstrap after the print at %d reported the job gone", fake.cmds, fake.unloadedAt)
	}
	if got := fake.unloadedAt - bootoutAt - 1; got != fake.stillLoadedPolls {
		t.Errorf("print probes reporting the job still loaded after bootout = %d, want %d; commands = %q",
			got, fake.stillLoadedPolls, fake.cmds)
	}
}

// TestRestartDarwinRefusesAMissingPlist checks that Restart refuses a loaded job
// whose plist is missing before running any service-manager command.
func TestRestartDarwinRefusesAMissingPlist(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	path := writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111
	if err := os.Remove(rooted(opts, path)); err != nil {
		t.Fatalf("remove %s: %v", path, err)
	}

	res, err := Restart(opts)
	if err == nil {
		t.Fatal("Restart succeeded although the plist is missing")
	}
	for _, want := range []string{"plist", "service install"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to mention %q", err, want)
		}
	}
	if !fake.loaded || fake.pid != 111 {
		t.Errorf("after the refused restart loaded=%t pid=%d, want the untouched loaded job with pid 111", fake.loaded, fake.pid)
	}
	for _, cmd := range fake.cmds {
		if strings.Contains(cmd, "bootout") || strings.Contains(cmd, "bootstrap") || strings.Contains(cmd, "disable") {
			t.Errorf("Restart ran %q before checking the plist exists", cmd)
		}
	}
	if res.Domain != "gui/501" {
		t.Errorf("Domain = %q, want gui/501 on the failure path", res.Domain)
	}
}

// TestRestartDarwinReadinessFailureKeepsTheServiceEnabled checks that a restart
// whose Broker never answers reports the startup_failed reason without disabling
// the service.
func TestRestartDarwinReadinessFailureKeepsTheServiceEnabled(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111
	opts.ReadyTimeout = 20 * time.Millisecond
	opts.Probe = func(string) (int, bool) { return 0, false }
	opts.Ready = brokerReady(opts)

	logPath := rooted(opts, filepath.Join(opts.Home, "Library", "Logs", "peers", "broker.log"))
	if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
		t.Fatalf("create log directory: %v", err)
	}
	// The record is written after Restart begins, because one with an earlier
	// time is ignored.
	baseRun := fake.run
	opts.Run = func(name string, args ...string) ([]byte, error) {
		out, err := baseRun(name, args...)
		if err == nil && name == "launchctl" && len(args) > 0 && args[0] == "bootstrap" {
			record := fmt.Sprintf(`{"time":%q,"event":"startup_failed","error":"bind: address already in use"}`,
				time.Now().UTC().Format(time.RFC3339Nano))
			if writeErr := os.WriteFile(logPath, []byte(record+"\n"), 0o600); writeErr != nil {
				t.Errorf("write %s: %v", logPath, writeErr)
			}
		}
		return out, err
	}

	res, err := Restart(opts)
	if err == nil {
		t.Fatal("Restart succeeded although the Broker never answered")
	}
	if !strings.Contains(err.Error(), "startup_failed record says: bind: address already in use") {
		t.Errorf("error = %q, want the startup_failed reason", err)
	}
	if res.Domain != "gui/501" {
		t.Errorf("Domain = %q, want gui/501 on the failure path", res.Domain)
	}
	for _, cmd := range fake.cmds {
		if strings.Contains(cmd, "disable") {
			t.Errorf("a failed restart ran %q; it must not disable the service", cmd)
		}
	}
}

// TestStartDarwinRetriesBootstrapExitFive checks that a bootstrap that fails with
// exit 5 once is retried.
func TestStartDarwinRetriesBootstrapExitFive(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = false
	fake.bootstrapFailures = 1

	if _, err := Start(opts); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if fake.bootstraps != 2 {
		t.Errorf("bootstrap attempts = %d, want 2", fake.bootstraps)
	}
}

// TestRestartDarwinReportsDegradedWithTheFullResult checks that a degraded restart
// returns a *DegradedError with the complete Result and leaves the service
// enabled.
func TestRestartDarwinReportsDegradedWithTheFullResult(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	plist := writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 111
	want := DegradedState{Level: DegradedDiagnosticsOnly, Step: "audit", Reason: "audit log is not writable", Fix: "check the audit log path"}
	opts.Ready = BrokerReady(opts, func(string) (DegradedState, bool, error) { return want, true, nil })

	res, err := Restart(opts)
	var degraded *DegradedError
	if !errors.As(err, &degraded) {
		t.Fatalf("Restart error = %v, want *DegradedError", err)
	}
	if degraded.State != want {
		t.Errorf("DegradedError.State = %+v, want %+v", degraded.State, want)
	}
	wantCmds := []string{
		"launchctl bootout gui/501/" + Label,
		"launchctl enable gui/501/" + Label,
		"launchctl bootstrap gui/501 " + plist,
	}
	if !slices.Equal(res.Commands, wantCmds) {
		t.Errorf("Result.Commands = %q, want the complete result %q", res.Commands, wantCmds)
	}
	if res.Domain != "gui/501" {
		t.Errorf("Domain = %q, want gui/501", res.Domain)
	}
	for _, cmd := range fake.cmds {
		if strings.Contains(cmd, "disable") {
			t.Errorf("a degraded restart ran %q; it must leave the service enabled", cmd)
		}
	}
}

// TestStartDarwinNotInstalled checks that a darwin start with no service returns
// ErrNotInstalled before running a launchctl command.
func TestStartDarwinNotInstalled(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	fake.loaded = false

	if _, err := Start(opts); !errors.Is(err, ErrNotInstalled) {
		t.Fatalf("Start error = %v, want ErrNotInstalled", err)
	}
	for _, cmd := range fake.cmds {
		if strings.Contains(cmd, "bootstrap") || strings.Contains(cmd, "kickstart") || strings.Contains(cmd, "enable") {
			t.Errorf("Start ran %q before reporting the service is not installed", cmd)
		}
	}
}

// TestStartAndRestartDarwinWithoutAGuiDomainReportTheGraphicalSession checks that
// Start and Restart without a gui domain report the missing graphical login
// session instead of installation advice.
func TestStartAndRestartDarwinWithoutAGuiDomainReportTheGraphicalSession(t *testing.T) {
	verbs := []struct {
		name string
		run  func(Options) (Result, error)
	}{
		{"Start", Start},
		{"Restart", Restart},
	}
	for _, verb := range verbs {
		t.Run(verb.name, func(t *testing.T) {
			opts, fake := darwinControlOptions(t)
			opts.UID = 777
			opts.EUID = 777
			writeInstalledUnit(t, opts)

			_, err := verb.run(opts)
			if err == nil {
				t.Fatalf("%s succeeded without a gui/777 domain", verb.name)
			}
			if errors.Is(err, ErrNotInstalled) {
				t.Fatalf("%s error = %v, want a missing-domain error", verb.name, err)
			}
			for _, want := range []string{"gui/777", "graphical login session"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to contain %q", err, want)
				}
			}
			for _, unwanted := range []string{"service install"} {
				if strings.Contains(err.Error(), unwanted) {
					t.Errorf("error = %q, want no installation wording such as %q", err, unwanted)
				}
			}
			for _, cmd := range fake.cmds {
				if strings.Contains(cmd, "bootstrap") || strings.Contains(cmd, "kickstart") || strings.Contains(cmd, "enable") || strings.Contains(cmd, "bootout") {
					t.Errorf("%s ran %q without a gui domain", verb.name, cmd)
				}
			}
		})
	}
}

// TestStopAndRestartDarwinUnloadTimeoutAdvice checks that an unload timeout names
// the command to retry instead of installation advice.
func TestStopAndRestartDarwinUnloadTimeoutAdvice(t *testing.T) {
	verbs := []struct {
		name  string
		run   func(Options) (Result, error)
		again string
	}{
		{"Stop", Stop, "run service stop again"},
		{"Restart", Restart, "run service restart again"},
	}
	for _, verb := range verbs {
		t.Run(verb.name, func(t *testing.T) {
			opts, fake := darwinControlOptions(t)
			plist := writeInstalledUnit(t, opts)
			fake.loaded = true
			fake.pid = 111
			fake.stillLoadedPolls = 1000
			opts.StopTimeout = 20 * time.Millisecond

			_, err := verb.run(opts)
			if err == nil {
				t.Fatalf("%s succeeded although launchd never reported the job unloaded", verb.name)
			}
			if !strings.Contains(err.Error(), "cannot unload the old service") {
				t.Errorf("error = %q, want the unload timeout", err)
			}
			if !strings.Contains(err.Error(), verb.again) {
				t.Errorf("error = %q, want it to say %q", err, verb.again)
			}
			if strings.Contains(err.Error(), "install again") {
				t.Errorf("error = %q, want no installation advice", err)
			}
			for _, cmd := range fake.cmds {
				if verb.name == "Restart" && strings.Contains(cmd, "bootstrap gui/501 "+plist) {
					t.Errorf("Restart ran %q while the old job was still loaded", cmd)
				}
			}
		})
	}
}

// TestStopDarwinWithoutAGuiDomainIsANoOp checks that Stop without a gui domain
// runs no service-manager command and leaves the domain empty.
func TestStopDarwinWithoutAGuiDomainIsANoOp(t *testing.T) {
	opts, fake := darwinControlOptions(t)
	opts.UID = 777
	opts.EUID = 777
	writeInstalledUnit(t, opts)

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if len(res.Commands) != 0 {
		t.Errorf("Result.Commands = %q, want no service-manager command", res.Commands)
	}
	if res.Domain != "" {
		t.Errorf("Domain = %q, want empty when no domain exists", res.Domain)
	}
	for _, cmd := range fake.cmds {
		if strings.Contains(cmd, "bootout") {
			t.Errorf("Stop ran %q without a gui domain", cmd)
		}
	}
}

// TestRestartNoWaitIssuesOnlyTheRestart checks that RestartNoWait runs the
// restart commands Restart runs today and none of the readiness probes.
func TestRestartNoWaitIssuesOnlyTheRestart(t *testing.T) {
	t.Run("linux", func(t *testing.T) {
		opts := linuxControlOptions(t)
		writeInstalledUnit(t, opts)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		probes := 0
		opts.Probe = func(string) (int, bool) {
			probes++
			return 4242, true
		}
		statusProbes := 0
		opts.Ready = func(context.Context, int) (ReadyState, error) {
			statusProbes++
			return ReadyState{}, nil
		}

		res, err := RestartNoWait(opts)
		if err != nil {
			t.Fatalf("RestartNoWait: %v", err)
		}
		want := []string{"systemctl --user restart peers.service"}
		if !slices.Equal(res.Commands, want) {
			t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
		}
		if !slices.Equal(cmds, want) {
			t.Errorf("commands = %q, want %q", cmds, want)
		}
		if probes != 0 {
			t.Errorf("Probe calls = %d, want none", probes)
		}
		if statusProbes != 0 {
			t.Errorf("StatusProbe calls = %d, want none", statusProbes)
		}
	})

	t.Run("darwin", func(t *testing.T) {
		opts, fake := darwinControlOptions(t)
		plist := writeInstalledUnit(t, opts)
		fake.loaded = true
		fake.pid = 111
		probes := 0
		opts.Probe = func(string) (int, bool) {
			probes++
			return fake.pid, fake.loaded
		}
		statusProbes := 0
		opts.Ready = func(context.Context, int) (ReadyState, error) {
			statusProbes++
			return ReadyState{}, nil
		}

		res, err := RestartNoWait(opts)
		if err != nil {
			t.Fatalf("RestartNoWait: %v", err)
		}
		want := []string{
			"launchctl bootout gui/501/" + Label,
			"launchctl enable gui/501/" + Label,
			"launchctl bootstrap gui/501 " + plist,
		}
		if !slices.Equal(res.Commands, want) {
			t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
		}
		if probes != 0 {
			t.Errorf("Probe calls = %d, want none", probes)
		}
		if statusProbes != 0 {
			t.Errorf("StatusProbe calls = %d, want none", statusProbes)
		}
	})
}

// TestRestartPossible checks that only a user-level macOS session asks
// launchctl for the session kind, and that any kind other than Aqua refuses.
func TestRestartPossible(t *testing.T) {
	quiet := func(t *testing.T, opts Options) (Options, *int) {
		t.Helper()
		calls := 0
		opts.Run = func(string, ...string) ([]byte, error) {
			calls++
			return nil, nil
		}
		return opts, &calls
	}
	for _, level := range []Level{LevelUser, LevelSystem} {
		opts, calls := quiet(t, baseOptions(t))
		opts.Level = level
		if level == LevelSystem {
			opts.EUID = 0
			opts.UID = 0
		}
		if err := RestartPossible(opts); err != nil {
			t.Errorf("Linux %s: RestartPossible: %v", level, err)
		}
		if *calls != 0 {
			t.Errorf("Linux %s: commands run = %d, want 0", level, *calls)
		}
	}

	darwin := func(t *testing.T, level Level, out []byte, runErr error) (Options, *[]string) {
		t.Helper()
		opts, _ := darwinControlOptions(t)
		opts.Level = level
		if level == LevelSystem {
			opts.EUID = 0
			opts.UID = 0
		}
		var cmds []string
		opts.Run = func(name string, args ...string) ([]byte, error) {
			cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
			return out, runErr
		}
		return opts, &cmds
	}

	opts, cmds := darwin(t, LevelSystem, nil, nil)
	if err := RestartPossible(opts); err != nil {
		t.Errorf("macOS system level: RestartPossible: %v", err)
	}
	if len(*cmds) != 0 {
		t.Errorf("macOS system level: commands = %q, want none", *cmds)
	}

	opts, cmds = darwin(t, LevelUser, []byte("Aqua\n"), nil)
	if err := RestartPossible(opts); err != nil {
		t.Errorf("macOS user level in Aqua: RestartPossible: %v", err)
	}
	if want := []string{"launchctl managername"}; !slices.Equal(*cmds, want) {
		t.Errorf("macOS user level in Aqua: commands = %q, want %q", *cmds, want)
	}

	opts, cmds = darwin(t, LevelUser, []byte("Background\n"), nil)
	err := RestartPossible(opts)
	if err == nil {
		t.Fatal("macOS user level in Background: RestartPossible = nil, want an error")
	}
	for _, want := range []string{`"Background"`, "graphical login session"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("macOS user level in Background: error = %v, want it to contain %q", err, want)
		}
	}
	if want := []string{"launchctl managername"}; !slices.Equal(*cmds, want) {
		t.Errorf("macOS user level in Background: commands = %q, want %q", *cmds, want)
	}

	opts, _ = darwin(t, LevelUser, []byte("Could not find service\n"), errors.New("exit status 1"))
	err = RestartPossible(opts)
	if err == nil || !strings.Contains(err.Error(), "cannot run launchctl managername") {
		t.Errorf("macOS user level with a failing launchctl: error = %v, want the command failure", err)
	}
}

func darwinRelayOptions(t *testing.T) (Options, *darwinFake) {
	t.Helper()
	opts, fake := darwinControlOptions(t)
	opts.Kind = KindRelay
	opts = withRelayAccountHooks(opts)
	fake.label = RelayLabel
	opts.Ready = func(_ context.Context, mainPID int) (ReadyState, error) {
		if fake.loaded && mainPID == fake.pid {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}
	return opts, fake
}

// TestStartLinuxRelay checks that a relay start enables and starts the relay
// unit and waits through Ready with the service manager's main process id.
func TestStartLinuxRelay(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "start") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	var readyPID int
	opts.Ready = func(_ context.Context, mainPID int) (ReadyState, error) {
		readyPID = mainPID
		if started {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{
		"systemctl --user enable peers-relay.service",
		"systemctl --user start peers-relay.service",
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	wantCmds := append(want, "systemctl --user show --property MainPID --value peers-relay.service")
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
	if readyPID != 4242 {
		t.Errorf("Ready was called with pid %d, want the service manager's 4242", readyPID)
	}
}

// TestStartLinuxSystemRelay checks the system-level relay start sequence.
func TestStartLinuxSystemRelay(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	opts = withRelayAccountHooks(opts)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "start") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(_ context.Context, _ int) (ReadyState, error) {
		if started {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{
		"systemctl enable peers-relay.service",
		"systemctl start peers-relay.service",
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	wantCmds := append(want, "systemctl show --property MainPID --value peers-relay.service")
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
}

// TestStopLinuxRelay checks that a relay stop acts on the relay unit.
func TestStopLinuxRelay(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	writeInstalledUnit(t, opts)

	var cmds []string
	opts.Run = recordCommands(&cmds)

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	want := []string{"systemctl --user stop peers-relay.service"}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestRestartLinuxRelay checks that a relay restart acts on the relay unit and
// waits through Ready.
func TestRestartLinuxRelay(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "restart") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(_ context.Context, _ int) (ReadyState, error) {
		if started {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}

	res, err := Restart(opts)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	want := []string{"systemctl --user restart peers-relay.service"}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	wantCmds := append(want, "systemctl --user show --property MainPID --value peers-relay.service")
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
}

// TestStartLinuxRelayReadinessTimeout checks that a relay that never reports
// ready names the relay run log and reads its startup_failed record.
func TestStartLinuxRelayReadinessTimeout(t *testing.T) {
	cases := []struct {
		name    string
		system  bool
		logHint string
	}{
		{"user installation", false, "journalctl --user -u peers-relay.service"},
		{"system installation", true, "journalctl -u peers-relay.service"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := linuxControlOptions(t)
			opts.Kind = KindRelay
			opts = withRelayAccountHooks(opts)
			if tc.system {
				opts.Level = LevelSystem
				opts.EUID = 0
				opts.UID = 0
			}
			writeInstalledUnit(t, opts)
			opts.ReadyTimeout = 20 * time.Millisecond

			var journalctlArgs []string
			opts.Run = func(name string, args ...string) ([]byte, error) {
				switch {
				case name == "systemctl" && slices.Contains(args, "show"):
					return []byte("0\n"), nil
				case name == "journalctl":
					journalctlArgs = args
					return []byte(fmt.Sprintf(`{"time":%q,"event":"startup_failed","error":"no certificate configured"}`,
						time.Now().UTC().Format(time.RFC3339Nano))), nil
				}
				return nil, nil
			}
			opts.Ready = neverReady

			_, err := Start(opts)
			if err == nil {
				t.Fatal("Start succeeded although the relay never reported ready")
			}
			for _, want := range []string{
				"the relay service did not report itself ready within",
				tc.logHint,
				"startup_failed record says: no certificate configured",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to contain %q", err, want)
				}
			}
			if want := "peers-relay.service"; !slices.Contains(journalctlArgs, want) {
				t.Errorf("journalctl args = %q, want them to name %q", journalctlArgs, want)
			}
		})
	}
}

// TestStartDarwinRelay checks that a relay start enables and bootstraps the
// relay plist and waits through Ready.
func TestStartDarwinRelay(t *testing.T) {
	opts, _ := darwinRelayOptions(t)
	plist := writeInstalledUnit(t, opts)

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{
		"launchctl enable gui/501/" + RelayLabel,
		"launchctl bootstrap gui/501 " + plist,
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestStartDarwinSystemRelay checks the system-level relay start sequence.
func TestStartDarwinSystemRelay(t *testing.T) {
	opts, _ := darwinRelayOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	plist := writeInstalledUnit(t, opts)

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{
		"launchctl enable system/" + RelayLabel,
		"launchctl bootstrap system " + plist,
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestStopDarwinRelay checks that a relay stop boots out the relay label.
func TestStopDarwinRelay(t *testing.T) {
	opts, fake := darwinRelayOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 4242

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	want := []string{"launchctl bootout gui/501/" + RelayLabel}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestRestartDarwinRelay checks that a relay restart boots the relay label out
// and bootstraps the relay plist again.
func TestRestartDarwinRelay(t *testing.T) {
	opts, fake := darwinRelayOptions(t)
	writeInstalledUnit(t, opts)
	fake.loaded = true
	fake.pid = 4242

	res, err := Restart(opts)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if len(res.Commands) < 2 {
		t.Fatalf("Result.Commands = %q, want a bootout before the bootstrap", res.Commands)
	}
	if got, want := res.Commands[0], "launchctl bootout gui/501/"+RelayLabel; got != want {
		t.Errorf("first command = %q, want %q", got, want)
	}
	if got, want := res.Commands[1], "launchctl enable gui/501/"+RelayLabel; got != want {
		t.Errorf("second command = %q, want %q", got, want)
	}
	if last := res.Commands[len(res.Commands)-1]; !strings.HasPrefix(last, "launchctl bootstrap gui/501 ") {
		t.Errorf("last command = %q, want a bootstrap", last)
	}
}

// TestNotInstalledErrorTextsForBothKinds checks the exact not-installed texts
// for both kinds and both levels.
func TestNotInstalledErrorTextsForBothKinds(t *testing.T) {
	cases := []struct {
		name string
		err  *NotInstalledError
		want string
	}{
		{
			name: "Broker user",
			err:  &NotInstalledError{Command: "start", Kind: KindBroker, Level: LevelUser},
			want: "no Broker service is installed at the user level; install it with peers service install",
		},
		{
			name: "Broker system",
			err:  &NotInstalledError{Command: "start", Kind: KindBroker, Level: LevelSystem},
			want: "no Broker service is installed at the system level; install it with sudo peers service install",
		},
		{
			name: "relay user",
			err:  &NotInstalledError{Command: "start", Kind: KindRelay, Level: LevelUser},
			want: "no relay service is installed at the user level; install it with peers service install --relay",
		},
		{
			name: "relay system",
			err:  &NotInstalledError{Command: "start", Kind: KindRelay, Level: LevelSystem},
			want: "no relay service is installed at the system level; install it with sudo peers service install --relay",
		},
		{
			name: "Broker at the system level from the user level",
			err:  &NotInstalledError{Command: "start", Kind: KindBroker, Level: LevelUser, AtSystemLevel: true},
			want: "no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service start",
		},
		{
			name: "relay at the system level from the user level",
			err:  &NotInstalledError{Command: "start", Kind: KindRelay, Level: LevelUser, AtSystemLevel: true},
			want: "no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service start --relay",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("error = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestStartRelayNotInstalledReportsTheKind checks that Start fills the kind of
// the not-installed error it returns.
func TestStartRelayNotInstalledReportsTheKind(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	opts.Run = func(string, ...string) ([]byte, error) { return nil, exitError(t, 1) }

	_, err := Start(opts)
	var notInstalled *NotInstalledError
	if !errors.As(err, &notInstalled) {
		t.Fatalf("Start error = %v, want *NotInstalledError", err)
	}
	if notInstalled.Kind != KindRelay || notInstalled.Level != LevelUser {
		t.Errorf("NotInstalledError = %+v, want the relay kind at the user level", notInstalled)
	}
	if want := "no relay service is installed at the user level; install it with peers service install --relay"; err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
}

// TestRelayRunLogHint checks that the relay's run log hint names the relay unit
// and log file at both levels and on both platforms.
func TestRelayRunLogHint(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want string
	}{
		{"linux user", Options{Kind: KindRelay, GOOS: "linux", Level: LevelUser}, "journalctl --user -u peers-relay.service"},
		{"linux system", Options{Kind: KindRelay, GOOS: "linux", Level: LevelSystem}, "journalctl -u peers-relay.service"},
		{"darwin user", Options{Kind: KindRelay, GOOS: "darwin", Level: LevelUser, Home: "/Users/alice"}, "/Users/alice/Library/Logs/peers/relay.log"},
		{"darwin system", Options{Kind: KindRelay, GOOS: "darwin", Level: LevelSystem}, "/var/log/peers-relay/relay.log"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := logHint(tc.opts); got != tc.want {
				t.Errorf("logHint = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestStartupFailureReasonReadsTheKindsLog checks that the startup_failed lookup
// reads the relay log for the relay and leaves the Broker's log alone.
func TestStartupFailureReasonReadsTheKindsLog(t *testing.T) {
	now := time.Now().UTC()
	record := fmt.Sprintf(`{"time":%q,"event":"startup_failed","error":"no certificate configured"}`,
		now.Format(time.RFC3339Nano))
	opts := baseOptions(t)
	opts.GOOS = "darwin"
	opts.Home = "/Users/alice"
	opts.Kind = KindRelay
	logPath := filepath.Join(opts.Root, "Users/alice/Library/Logs/peers/relay.log")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logPath, []byte(record+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if got := startupFailureReason(opts, now.Add(-time.Minute)); got != "no certificate configured" {
		t.Errorf("startupFailureReason(relay) = %q, want the relay record", got)
	}
	brokerOpts := opts
	brokerOpts.Kind = KindBroker
	if got := startupFailureReason(brokerOpts, now.Add(-time.Minute)); got != "" {
		t.Errorf("startupFailureReason(Broker) = %q, want no record in the Broker log", got)
	}
}

// TestStartAndRestartSystemRelayRefuseWithoutTheAccount checks that the
// system-level start and restart refuse before any service-manager command when
// the relay account is missing.
func TestStartAndRestartSystemRelayRefuseWithoutTheAccount(t *testing.T) {
	cases := []struct {
		name    string
		command string
		run     func(Options) error
	}{
		{"start", "start", func(opts Options) error { _, err := Start(opts); return err }},
		{"restart", "restart", func(opts Options) error { _, err := Restart(opts); return err }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := relayOptions(t, LevelSystem, "linux")
			if _, err := writeUnit(opts); err != nil {
				t.Fatalf("writing the version 2 unit: %v", err)
			}
			opts.LookupAccount = func(string) (accountdb.User, error) {
				return accountdb.User{}, accountdb.ErrNotFound
			}
			opts.Run = func(string, ...string) ([]byte, error) {
				t.Error("a service-manager command ran")
				return nil, nil
			}

			err := tc.run(opts)
			want := fmt.Sprintf("cannot %s the service: the relay account peers-relay does not exist; run sudo peers service install --relay to create it", tc.command)
			if err == nil || err.Error() != want {
				t.Fatalf("error = %v, want %q", err, want)
			}
		})
	}
}

// TestStartAndRestartSystemRelayWithAVersionOneDefinition checks that a version
// 1 definition, which runs the relay as root, starts and restarts as before
// when the relay account is missing.
func TestStartAndRestartSystemRelayWithAVersionOneDefinition(t *testing.T) {
	cases := []struct {
		name string
		run  func(Options) ([]string, error)
	}{
		{"start", func(opts Options) ([]string, error) {
			res, err := Start(opts)
			return res.Commands, err
		}},
		{"restart", func(opts Options) ([]string, error) {
			res, err := Restart(opts)
			return res.Commands, err
		}},
		{"restart without waiting", func(opts Options) ([]string, error) {
			res, err := RestartNoWait(opts)
			return res.Commands, err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := linuxControlOptions(t)
			opts.Kind = KindRelay
			opts = withRelayAccountHooks(opts)
			opts.Level = LevelSystem
			opts.EUID = 0
			opts.UID = 0
			writeInstalledUnit(t, opts) // a version 1 definition names no user
			opts.LookupAccount = func(string) (accountdb.User, error) {
				return accountdb.User{}, accountdb.ErrNotFound
			}
			started := false
			opts.Run = func(name string, args ...string) ([]byte, error) {
				if slices.Contains(args, "start") || slices.Contains(args, "restart") {
					started = true
				}
				if slices.Contains(args, "show") {
					return []byte("4242\n"), nil
				}
				return nil, nil
			}
			opts.Ready = func(context.Context, int) (ReadyState, error) {
				if started {
					return ReadyState{Ready: true}, nil
				}
				return ReadyState{}, nil
			}

			commands, err := tc.run(opts)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if len(commands) == 0 {
				t.Errorf("%s ran no service-manager command", tc.name)
			}
		})
	}
}

// TestStartSystemRelayWithAVersionOneDefinitionIgnoresAnAccountLookupError
// checks that a version 1 definition, which runs the relay as root, starts even
// when looking the relay account up fails: the account is not consulted unless
// the definition runs the relay as it.
func TestStartSystemRelayWithAVersionOneDefinitionIgnoresAnAccountLookupError(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	opts = withRelayAccountHooks(opts)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	writeInstalledUnit(t, opts) // a version 1 definition names no user
	opts.LookupAccount = func(string) (accountdb.User, error) {
		return accountdb.User{}, errors.New("account database unavailable")
	}
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "start") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(context.Context, int) (ReadyState, error) {
		if started {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(res.Commands) == 0 {
		t.Error("no service-manager command ran")
	}
}

// TestStartDarwinSystemRelayRefusesWithoutTheAccount checks the plist's
// UserName key selects the same refusal as the unit's User= line.
func TestStartDarwinSystemRelayRefusesWithoutTheAccount(t *testing.T) {
	opts, _ := darwinRelayOptions(t)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	opts.Relay.Account = func() (string, string) { return "_peers-relay", "_peers-relay" }
	opts.LookupAccount = func(string) (accountdb.User, error) {
		return accountdb.User{}, accountdb.ErrNotFound
	}
	if _, err := writeUnit(opts); err != nil {
		t.Fatalf("writing the version 2 plist: %v", err)
	}
	opts.Run = func(string, ...string) ([]byte, error) {
		t.Error("a service-manager command ran")
		return nil, nil
	}

	_, err := Start(opts)
	want := "cannot start the service: the relay account _peers-relay does not exist; run sudo peers service install --relay to create it"
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
}

// TestStopLinuxSystemRelay checks that a system-level relay stop acts on the
// relay unit.
func TestStopLinuxSystemRelay(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	writeInstalledUnit(t, opts)

	var cmds []string
	opts.Run = recordCommands(&cmds)

	res, err := Stop(opts)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	want := []string{"systemctl stop peers-relay.service"}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestRestartLinuxSystemRelay checks that a system-level relay restart acts on
// the relay unit and waits through Ready.
func TestRestartLinuxSystemRelay(t *testing.T) {
	opts := linuxControlOptions(t)
	opts.Kind = KindRelay
	opts = withRelayAccountHooks(opts)
	opts.Level = LevelSystem
	opts.EUID = 0
	opts.UID = 0
	writeInstalledUnit(t, opts)

	var cmds []string
	started := false
	opts.Run = func(name string, args ...string) ([]byte, error) {
		cmds = append(cmds, strings.Join(append([]string{name}, args...), " "))
		if slices.Contains(args, "restart") {
			started = true
		}
		if slices.Contains(args, "show") {
			return []byte("4242\n"), nil
		}
		return nil, nil
	}
	opts.Ready = func(_ context.Context, _ int) (ReadyState, error) {
		if started {
			return ReadyState{Ready: true}, nil
		}
		return ReadyState{}, nil
	}

	res, err := Restart(opts)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	want := []string{"systemctl restart peers-relay.service"}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
	wantCmds := append(want, "systemctl show --property MainPID --value peers-relay.service")
	if !slices.Equal(cmds, wantCmds) {
		t.Errorf("commands = %q, want %q", cmds, wantCmds)
	}
}

// TestLinuxControlCommandsReportServiceManagerFailures checks that a failed
// systemctl command stops the command and carries its output.
func TestLinuxControlCommandsReportServiceManagerFailures(t *testing.T) {
	commands := []struct {
		name string
		verb string
		run  func(Options) (Result, error)
	}{
		{"start", "start", Start},
		{"stop", "stop", Stop},
		{"restart", "restart", Restart},
	}
	for _, tc := range commands {
		t.Run(tc.name, func(t *testing.T) {
			opts := linuxControlOptions(t)
			writeInstalledUnit(t, opts)
			opts.Run = func(name string, args ...string) ([]byte, error) {
				if slices.Contains(args, tc.verb) {
					return []byte("Job failed"), exitError(t, 1)
				}
				return nil, nil
			}

			res, err := tc.run(opts)
			if err == nil {
				t.Fatalf("%s succeeded although systemctl failed", tc.name)
			}
			wantCmd := "systemctl --user " + tc.verb + " " + UnitName
			for _, want := range []string{"cannot run " + wantCmd, "Job failed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%s error = %q, want it to contain %q", tc.name, err, want)
				}
			}
			want := []string{wantCmd}
			if tc.verb == "start" {
				want = append([]string{"systemctl --user enable " + UnitName}, want...)
			}
			if !slices.Equal(res.Commands, want) {
				t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
			}
		})
	}
}

// TestLinuxRelayControlCommandsReportServiceManagerFailures checks that a
// failed relay systemctl command names the relay unit.
func TestLinuxRelayControlCommandsReportServiceManagerFailures(t *testing.T) {
	commands := []struct {
		name string
		verb string
		run  func(Options) (Result, error)
	}{
		{"start", "start", Start},
		{"stop", "stop", Stop},
		{"restart", "restart", Restart},
	}
	for _, tc := range commands {
		t.Run(tc.name, func(t *testing.T) {
			opts := linuxControlOptions(t)
			opts.Kind = KindRelay
			writeInstalledUnit(t, opts)
			opts.Run = func(name string, args ...string) ([]byte, error) {
				if slices.Contains(args, tc.verb) {
					return []byte("Job failed"), exitError(t, 1)
				}
				return nil, nil
			}

			_, err := tc.run(opts)
			want := "cannot run systemctl --user " + tc.verb + " peers-relay.service"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("%s error = %v, want it to contain %q", tc.name, err, want)
			}
		})
	}
}

// TestControlCommandsRejectAnUnsupportedPlatform checks that no service-manager
// command runs on a platform the package does not support.
func TestControlCommandsRejectAnUnsupportedPlatform(t *testing.T) {
	commands := []struct {
		name string
		run  func(Options) (Result, error)
	}{
		{"start", Start},
		{"stop", Stop},
		{"restart", Restart},
	}
	for _, tc := range commands {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.GOOS = "windows"
			opts.Run = func(name string, args ...string) ([]byte, error) {
				t.Errorf("%s ran %s %s on an unsupported platform", tc.name, name, strings.Join(args, " "))
				return nil, nil
			}

			res, err := tc.run(opts)
			const want = `cannot run the service command on platform "windows"`
			if err == nil || err.Error() != want {
				t.Fatalf("%s error = %v, want %q", tc.name, err, want)
			}
			if len(res.Commands) != 0 {
				t.Errorf("Result.Commands = %q, want none", res.Commands)
			}
		})
	}
}

// TestStartReportsAnUninspectableInstallation checks that a unit path that
// cannot be inspected is an error rather than "not installed".
func TestStartReportsAnUninspectableInstallation(t *testing.T) {
	opts := linuxControlOptions(t)
	blocker := filepath.Join(opts.Root, "home/alice/.config")
	if err := os.MkdirAll(filepath.Dir(blocker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	opts.Run = func(name string, args ...string) ([]byte, error) {
		t.Errorf("Start ran %s %s although the installation could not be inspected", name, strings.Join(args, " "))
		return nil, nil
	}

	_, err := Start(opts)
	if err == nil {
		t.Fatal("Start succeeded although the unit path could not be inspected")
	}
	unitPath := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	if !strings.Contains(err.Error(), "cannot inspect "+unitPath) {
		t.Errorf("Start error = %q, want the failed inspection naming %s", err, unitPath)
	}
}

// TestStartDarwinSystemStartsInTheSystemDomain checks that the system daemon
// is enabled and bootstrapped in the system domain.
func TestStartDarwinSystemStartsInTheSystemDomain(t *testing.T) {
	opts, _ := darwinControlOptions(t)
	opts.Level = LevelSystem
	plist := writeInstalledUnit(t, opts)

	res, err := Start(opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if res.Domain != "system" {
		t.Errorf("Domain = %q, want system", res.Domain)
	}
	want := []string{
		"launchctl enable system/" + Label,
		"launchctl bootstrap system " + plist,
	}
	if !slices.Equal(res.Commands, want) {
		t.Errorf("Result.Commands = %q, want %q", res.Commands, want)
	}
}

// TestDarwinControlCommandsReportServiceManagerFailures checks that a failed
// launchctl step names the exact command and carries its output.
func TestDarwinControlCommandsReportServiceManagerFailures(t *testing.T) {
	cases := []struct {
		name     string
		run      func(Options) (Result, error)
		loaded   bool
		failVerb string
		wantCmd  func(plist string) string
	}{
		{
			name:     "start kickstart",
			run:      Start,
			loaded:   true,
			failVerb: "kickstart",
			wantCmd:  func(string) string { return "launchctl kickstart gui/501/" + Label },
		},
		{
			name:     "start enable",
			run:      Start,
			failVerb: "enable",
			wantCmd:  func(string) string { return "launchctl enable gui/501/" + Label },
		},
		{
			name:     "start bootstrap",
			run:      Start,
			failVerb: "bootstrap",
			wantCmd:  func(plist string) string { return "launchctl bootstrap gui/501 " + plist },
		},
		{
			name:     "stop bootout",
			run:      Stop,
			loaded:   true,
			failVerb: "bootout",
			wantCmd:  func(string) string { return "launchctl bootout gui/501/" + Label },
		},
		{
			name:     "restart bootout",
			run:      Restart,
			loaded:   true,
			failVerb: "bootout",
			wantCmd:  func(string) string { return "launchctl bootout gui/501/" + Label },
		},
		{
			name:     "restart bootstrap",
			run:      Restart,
			failVerb: "bootstrap",
			wantCmd:  func(plist string) string { return "launchctl bootstrap gui/501 " + plist },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, fake := darwinControlOptions(t)
			plist := writeInstalledUnit(t, opts)
			fake.loaded = tc.loaded
			if tc.loaded {
				fake.pid = 111
			}
			baseRun := opts.Run
			opts.Run = func(name string, args ...string) ([]byte, error) {
				if name == "launchctl" && len(args) > 0 && args[0] == tc.failVerb {
					return []byte("launchctl failed"), exitError(t, 1)
				}
				return baseRun(name, args...)
			}

			res, err := tc.run(opts)
			if err == nil {
				t.Fatalf("%s succeeded although %s failed", tc.name, tc.failVerb)
			}
			want := "cannot run " + tc.wantCmd(plist)
			for _, part := range []string{want, "launchctl failed"} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("%s error = %q, want it to contain %q", tc.name, err, part)
				}
			}
			if res.Domain != "gui/501" {
				t.Errorf("Domain = %q, want gui/501 on the failure path", res.Domain)
			}
		})
	}
}
