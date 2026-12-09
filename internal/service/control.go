package service

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/progname"
)

// ErrNotInstalled reports that opts' level has no service, as Installed judges
// it. Start, Stop and Restart return a *NotInstalledError matching it before
// running any service-manager command.
var ErrNotInstalled = errors.New("no service is installed at this level")

// NotInstalledError reports that a control command found no service of its
// kind at the level it acted on, and whether the system level has one instead.
type NotInstalledError struct {
	Command       string // "start", "stop", "restart", "remove" or "status"
	Kind          Kind   // the kind the command acted on
	Level         Level  // the level the command acted on
	AtSystemLevel bool   // Level is LevelUser and the system level has a service of the same kind
}

func (e *NotInstalledError) Error() string {
	kind := e.Kind.String()
	program := "peers-broker"
	if e.Kind == KindRelay {
		program = "peers-relay"
	}
	if e.AtSystemLevel {
		return fmt.Sprintf("no %s service is installed at the user level, but one is installed at the system level; run it with sudo: sudo %s %s", kind, program, e.Command)
	}
	sudo := ""
	if e.Level == LevelSystem {
		sudo = "sudo "
	}
	return fmt.Sprintf("no %s service is installed at the %s level; install it with %s%s install", kind, e.Level, sudo, program)
}

// Is makes every not-installed error match ErrNotInstalled.
func (e *NotInstalledError) Is(target error) bool {
	return target == ErrNotInstalled
}

// Start starts opts' level service of its kind, waits for it like Install and
// probes its status. A degraded Broker yields a complete Result and a
// *DegradedError; the service is left running.
func Start(opts Options) (Result, error) {
	res, domain, err := serviceTarget(opts, true, "start")
	if err != nil {
		return res, err
	}
	res.Domain = domain

	started := time.Now()
	switch opts.GOOS {
	case "linux":
		// Enable before starting so a service disabled by an earlier failure
		// starts again at the next boot or login.
		if err := runSystemctlCommand(opts, &res, "enable", DefinitionName(opts)); err != nil {
			return res, err
		}
		if err := runSystemctlCommand(opts, &res, "start", DefinitionName(opts)); err != nil {
			return res, err
		}
	case "darwin":
		if launchctlDomainLoaded(opts, domain) {
			if err := runLaunchctlCommand(opts, domain, &res, "kickstart"); err != nil {
				return res, err
			}
		} else {
			if err := enableAndBootstrap(opts, domain, &res); err != nil {
				return res, err
			}
		}
	}

	state, err := waitReady(opts, domain, started)
	if err != nil {
		return res, err
	}
	return res, checkDegraded(state)
}

// Stop stops opts' level service without disabling it. On macOS it waits until
// launchd has unloaded the job before returning.
func Stop(opts Options) (Result, error) {
	res, domain, err := serviceTarget(opts, false, "stop")
	if err != nil {
		return res, err
	}
	res.Domain = domain

	switch opts.GOOS {
	case "linux":
		if err := runSystemctlCommand(opts, &res, "stop", DefinitionName(opts)); err != nil {
			return res, err
		}
	case "darwin":
		if domain == "" {
			// A user service can only be loaded in gui/<uid>. Without that
			// domain nothing is loaded, so stopping it is already done; the
			// plist stays installed.
			return res, nil
		}
		if err := bootoutService(opts, domain, &res); err != nil {
			return res, err
		}
		budget := stopBound(opts)
		if err := waitServiceUnloaded(opts, domain, time.Now().Add(budget), budget, unloadAdvice(opts, domain, "service stop")); err != nil {
			return res, err
		}
	}

	return res, nil
}

// RestartNoWait issues the restart of opts' level service and returns without
// the readiness wait. On macOS it re-reads the plist.
func RestartNoWait(opts Options) (Result, error) {
	res, _, _, err := restartService(opts)
	return res, err
}

// RestartPossible reports whether this process can restart the service of
// opts' level. It runs no command on a platform other than macOS or at the
// system level; at the user level on macOS it reads the session kind with
// launchctl managername and returns an error naming the kind unless it is Aqua.
func RestartPossible(opts Options) error {
	if opts.GOOS != "darwin" || opts.Level == LevelSystem {
		return nil
	}
	out, err := opts.Run("launchctl", "managername")
	if err != nil {
		return commandError("cannot run launchctl managername", out, err)
	}
	kind := strings.TrimSpace(string(out))
	if kind == "Aqua" {
		return nil
	}
	return fmt.Errorf("the session is %q, not a graphical login session", kind)
}

// Restart restarts opts' level service; on macOS it re-reads the plist.
// Readiness and the degraded check are the same as Start.
func Restart(opts Options) (Result, error) {
	res, domain, started, err := restartService(opts)
	if err != nil {
		return res, err
	}

	state, err := waitReady(opts, domain, started)
	if err != nil {
		return res, err
	}
	return res, checkDegraded(state)
}

func restartService(opts Options) (Result, string, time.Time, error) {
	res, domain, err := serviceTarget(opts, true, "restart")
	if err != nil {
		return res, "", time.Time{}, err
	}
	res.Domain = domain

	started := time.Now()
	switch opts.GOOS {
	case "linux":
		if err := runSystemctlCommand(opts, &res, "restart", DefinitionName(opts)); err != nil {
			return res, domain, started, err
		}
	case "darwin":
		// Refuse a loaded job whose plist is missing before bootout, or the
		// bootstrap that follows has no file to load.
		plist, err := unitPath(opts)
		if err != nil {
			return res, domain, started, err
		}
		if _, statErr := os.Lstat(rooted(opts, plist)); statErr != nil {
			if errors.Is(statErr, fs.ErrNotExist) {
				return res, domain, started, fmt.Errorf("cannot restart the service: it is loaded in %s but its plist %s is missing; run `%s` to restore it before restarting", domain, plist, installHint(opts))
			}
			return res, domain, started, fmt.Errorf("cannot inspect %s: %w", plist, statErr)
		}
		if err := bootoutService(opts, domain, &res); err != nil {
			return res, domain, started, err
		}
		// launchctl bootout returns while the job is still being torn down, and
		// an immediate bootstrap fails with exit 5.
		budget := stopBound(opts)
		if err := waitServiceUnloaded(opts, domain, time.Now().Add(budget), budget, unloadAdvice(opts, domain, "service restart")); err != nil {
			return res, domain, started, err
		}
		if err := enableAndBootstrap(opts, domain, &res); err != nil {
			return res, domain, started, err
		}
	}
	return res, domain, started, nil
}

func serviceTarget(opts Options, needsDomain bool, command string) (Result, string, error) {
	var res Result
	if err := checkPlatform(opts, "run the service command"); err != nil {
		return res, "", err
	}

	installed, err := Installed(opts)
	if err != nil {
		return res, "", err
	}
	if !installed {
		return res, "", notInstalledError(opts, command)
	}
	// start and restart refuse before any service-manager command: a system-level
	// relay needs its account, and the definition must start a program-name link
	// that is present beside the client binary.
	if command == "start" || command == "restart" {
		if err := checkRelayAccountForControl(opts, command); err != nil {
			return res, "", err
		}
		if err := checkProgramNameLink(opts, command); err != nil {
			return res, "", err
		}
	}
	if opts.GOOS != "darwin" {
		return res, "", nil
	}
	if opts.Level == LevelSystem {
		return res, "system", nil
	}
	domain := serviceDomain(false, opts.UID)
	if launchctlDomainExists(opts, domain) {
		return res, domain, nil
	}
	if !needsDomain {
		return res, "", nil
	}
	return res, "", fmt.Errorf("cannot start the service: launchd has no %s domain for uid %d; run this command from the user's graphical login session", domain, opts.UID)
}

// checkRelayAccountForControl refuses to start or restart the system-level
// relay when the relay account does not exist and the installed definition
// runs the relay as that account, before any service-manager command runs. A
// version 1 definition runs the relay as root and starts and restarts as
// before, because peers update restarts it through RestartNoWait.
func checkRelayAccountForControl(opts Options, command string) error {
	if opts.Kind != KindRelay || opts.Level != LevelSystem {
		return nil
	}
	if opts.Relay.Account == nil {
		return errors.New("the Account relay hook is not set")
	}
	user, _ := opts.Relay.Account()
	// The definition is read first: a version 1 one runs the relay as root and
	// starts and restarts as before even when the account lookup fails.
	if !relayDefinitionRunsAsUser(opts, user) {
		return nil
	}
	_, found, err := lookupRelayAccount(opts, user)
	if err != nil {
		return err
	}
	if found {
		return nil
	}
	return fmt.Errorf("cannot %s the service: the relay account %s does not exist; run sudo peers service install --relay to create it", command, user)
}

// relayDefinitionRunsAsUser reports whether the installed definition starts
// the relay as user. A missing or unreadable definition is treated as a
// version 1 one.
func relayDefinitionRunsAsUser(opts Options, user string) bool {
	path, err := unitPath(opts)
	if err != nil {
		return false
	}
	data, err := os.ReadFile(rooted(opts, path))
	if err != nil {
		return false
	}
	switch opts.GOOS {
	case "linux":
		for _, line := range strings.Split(string(data), "\n") {
			value, ok := strings.CutPrefix(strings.TrimSpace(line), "User=")
			if !ok {
				continue
			}
			return strings.TrimSpace(value) == user
		}
	case "darwin":
		return plistUserName(string(data)) == user
	}
	return false
}

// plistUserName returns the value of a launchd plist's UserName key.
func plistUserName(content string) string {
	dec := xml.NewDecoder(strings.NewReader(content))
	afterKey := false
	for {
		tok, err := dec.Token()
		if err != nil {
			return ""
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "key":
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return ""
				}
				afterKey = strings.TrimSpace(text) == "UserName"
			case "string":
				if !afterKey {
					continue
				}
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return ""
				}
				return text
			}
		}
	}
}

// checkProgramNameLink refuses to start or restart the service when the
// installed definition starts a program-name link that is absent or does not
// resolve to the client binary, so the failure names the definition and the
// install command before any service-manager command runs. A definition with no
// start command, or one whose start command names neither program name, is left
// to the service manager.
func checkProgramNameLink(opts Options, command string) error {
	defPath, err := unitPath(opts)
	if err != nil {
		return err
	}
	link, ok, err := definitionStartLink(opts, defPath)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	switch filepath.Base(link) {
	case progname.Broker, progname.Relay:
	default:
		return nil
	}
	hint := installProgramHint(opts)
	fsLink := rooted(opts, link)
	info, err := os.Lstat(fsLink)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("cannot %s the service: the definition %s starts %s, which is missing; run `%s` to recreate the program-name link and rewrite the definition", command, defPath, link, hint)
		}
		return fmt.Errorf("cannot inspect %s: %w", link, err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return notClientLinkError(command, defPath, link, hint)
	}
	if !resolvesToClient(opts, fsLink) {
		return notClientLinkError(command, defPath, link, hint)
	}
	return nil
}

// resolvesToClient reports whether the program-name link at fsLink is the same
// file as the client binary opts.Exe. A client binary of any base name is
// accepted, since EnsureLinks leaves a link to it as it is.
func resolvesToClient(opts Options, fsLink string) bool {
	resolved, err := progname.ClientBinary(fsLink)
	if err != nil {
		return false
	}
	linkInfo, err := os.Stat(resolved)
	if err != nil {
		return false
	}
	clientInfo, err := os.Stat(rooted(opts, opts.Exe))
	if err != nil {
		return false
	}
	return os.SameFile(linkInfo, clientInfo)
}

// notClientLinkError reports a program-name link that is not a symbolic link to
// the client binary.
func notClientLinkError(command, defPath, link, hint string) error {
	return fmt.Errorf("cannot %s the service: the definition %s starts %s, which is not a symbolic link to the client binary; run `%s` to recreate the program-name link and rewrite the definition", command, defPath, link, hint)
}

// definitionStartLink returns the path the definition at defPath starts, and
// false when it declares no start command. A definition that cannot be parsed
// as its platform's format is left to the service manager.
func definitionStartLink(opts Options, defPath string) (string, bool, error) {
	content, err := os.ReadFile(rooted(opts, defPath))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("cannot read %s: %w", defPath, err)
	}
	switch opts.GOOS {
	case "linux":
		link, err := systemdExecBinary(string(content), defPath)
		if err != nil {
			return "", false, nil
		}
		if link == "" {
			return "", false, nil
		}
		return link, true, nil
	case "darwin":
		if !strings.Contains(string(content), "<key>ProgramArguments</key>") {
			return "", false, nil
		}
		link, err := launchdProgramBinary(string(content), defPath)
		if err != nil {
			return "", false, nil
		}
		if link == "" {
			return "", false, nil
		}
		return link, true, nil
	}
	return "", false, nil
}

// installProgramHint names the command that recreates a kind's program-name
// link and rewrites its definition, with sudo at the system level.
func installProgramHint(opts Options) string {
	name := progname.Broker
	if opts.Kind == KindRelay {
		name = progname.Relay
	}
	hint := name + " install"
	if opts.Level == LevelSystem {
		return "sudo " + hint
	}
	return hint
}

func notInstalledError(opts Options, command string) error {
	e := &NotInstalledError{Command: command, Kind: opts.Kind, Level: opts.Level}
	if opts.Level == LevelUser {
		systemOpts := opts
		systemOpts.Level = LevelSystem
		if installed, err := Installed(systemOpts); err == nil {
			e.AtSystemLevel = installed
		}
	}
	return e
}

func enableAndBootstrap(opts Options, domain string, res *Result) error {
	path, err := unitPath(opts)
	if err != nil {
		return err
	}
	if err := runLaunchctlCommand(opts, domain, res, "enable"); err != nil {
		return err
	}

	cmdline := "launchctl bootstrap " + domain + " " + path
	res.Commands = append(res.Commands, cmdline)
	out, err := bootstrapService(opts, domain, path)
	if err != nil {
		return commandError("cannot run "+cmdline, out, err)
	}
	return nil
}

func checkDegraded(state ReadyState) error {
	if state.Degraded != nil {
		return &DegradedError{State: *state.Degraded}
	}
	return nil
}
