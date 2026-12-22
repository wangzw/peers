package service

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/progname"
)

const (
	systemConfigPath = "/etc/peers/config.yaml"
	systemdUnitDir   = "/etc/systemd/system"
	launchDaemonDir  = "/Library/LaunchDaemons"
	systemLogDir     = "/var/log/peers"
	// relayLogDir is the system-level relay's own log directory on macOS. The
	// relay runs as the relay account, and launchd opens a daemon's standard
	// output and error as the job's user before it starts the program, so the
	// directory is the relay account's and /var/log/peers stays root:wheel 0750
	// for the Broker's log.
	relayLogDir = "/var/log/peers-relay"

	// lsofPath is absolute so the occupant lookup does not depend on the
	// caller's PATH.
	lsofPath               = "/usr/sbin/lsof"
	occupantCommandTimeout = 2 * time.Second

	readyBound        = 20 * time.Second
	readyPollInterval = 100 * time.Millisecond
	probeTimeout      = 500 * time.Millisecond

	serviceStopBound          = 20 * time.Second
	launchdUnloadPollInterval = 100 * time.Millisecond
	// bootstrapTransientExit is the exit status launchctl reports when bootstrap
	// races the teardown of the same label.
	bootstrapTransientExit = 5
	// bootstrapRetryBound is separate from the stop budget so a slow unload
	// that used nearly all of it still leaves the retry time to run.
	bootstrapRetryBound    = 10 * time.Second
	bootstrapRetryAttempts = 100
	bootstrapRetryInterval = 200 * time.Millisecond
)

var launchdPIDPattern = regexp.MustCompile(`(?m)^\s*pid = (\d+)$`)

// executablePath is os.Executable, which names the process's binary.
var executablePath = os.Executable

var (
	launchdStatePattern        = regexp.MustCompile(`(?m)^\s*state = (.+)$`)
	launchdLastExitCodePattern = regexp.MustCompile(`(?m)^\s*last exit code = (.+)$`)
)

// Options configures a service command at one deployment level. DefaultOptions
// fills it from the running process.
type Options struct {
	Kind                 Kind                                                        // the kind of service this command acts on; the zero value is the Broker
	Level                Level                                                       // the level of the slot this command acts on
	GOOS                 string                                                      // runtime.GOOS
	EUID                 int                                                         // os.Geteuid()
	UID                  int                                                         // os.Getuid(), used in the start hint
	Exe                  string                                                      // absolute path of the client binary, the program-name links' target
	Home                 string                                                      // account home directory
	XDGConfigHome        string                                                      // XDG_CONFIG_HOME
	TempDir              string                                                      // os.TempDir()
	Root                 string                                                      // filesystem prefix for tests; empty in production
	ProcRoot             string                                                      // Linux: /proc tree used to find a port's occupant; empty uses /proc
	AdminGroup           string                                                      // group that administers a system Broker; empty uses DefaultAdminGroup
	LookPath             func(file string) (string, error)                           // exec.LookPath
	Run                  func(name string, args ...string) ([]byte, error)           // run a command, returning combined output
	RunOutput            func(name string, args ...string) ([]byte, error)           // run a command, returning only its standard output; nil uses Run
	LookupAccount        func(name string) (accountdb.User, error)                   // account lookup; nil uses accountdb.LookupName
	GroupGID             func(name string) (gid int, exists bool, err error)         // group id lookup; nil queries the platform through Run
	GroupMembers         func(name string) ([]string, error)                         // group member list; nil queries the platform through Run
	PrimaryGroupAccounts func(gid int) ([]string, error)                             // accounts whose primary group is gid; nil queries the platform through Run
	ListAccounts         func(ctx context.Context) ([]Account, error)                // accounts to check for user-level definitions; nil lists them with getent passwd or dscl
	Owner                func(path string) (uid uint32, mode fs.FileMode, err error) // owner and permission bits, not following symlinks
	Chown                func(path string, uid, gid int) error                       // ownership setter for the configuration file; nil uses os.Chown in production
	Chmod                func(path string, mode fs.FileMode) error                   // permission setter for the configuration file; nil uses os.Chmod
	EvalSymlinks         func(path string) (string, error)                           // filepath.EvalSymlinks
	EnsureLinks          func(client string) error                                   // create the program-name links beside client; nil uses progname.EnsureLinks
	Probe                func(socketPath string) (pid int, answering bool)           // peer pid of the Broker answering on the local socket
	ListenProbe          func(addr string) error                                     // whether the service's listen address can be bound; nil uses config.ProbeListen
	Ready                func(ctx context.Context, mainPID int) (ReadyState, error)  // service readiness probe; nil makes the readiness wait fail
	Relay                RelayHooks                                                  // the relay module's hooks; used when Kind is KindRelay
	ReadyTimeout         time.Duration                                               // wait for readiness after start; zero uses readyBound
	StopTimeout          time.Duration                                               // one stop-and-replace budget; zero uses serviceStopBound
	BootstrapTimeout     time.Duration                                               // wait for a bootstrap that keeps failing with exit 5; zero uses bootstrapRetryBound
	Now                  func() time.Time                                            // current time; nil uses time.Now
}

// Result describes what Install or Uninstall did. On error it lists the steps
// that already finished.
type Result struct {
	UnitPath   string // written or removed unit file or plist
	ConfigPath string // configuration file for the install's level
	ConfigNew  bool   // this run created the configuration file
	UsersPath  string // Install with KindRelay: the users and keys file
	UsersNew   bool   // this run created the users and keys file
	Disabled   bool   // Install with KindRelay: installed without starting because relay.address is not set
	AdminGroup string // system: group delegated administration; empty for the user installation
	// AdminGroupCreated reports that this run created the administration group.
	AdminGroupCreated bool
	// AdminGroupMembers lists the administration group's members sorted by
	// name, including primary-group accounts and macOS nested groups; empty when
	// the group was created, lists none, or was not queried.
	AdminGroupMembers []string
	// AdminGroupMembersQueried reports whether this run read the member list.
	AdminGroupMembersQueried bool
	Commands                 []string // commands that changed state, in order
	Domain                   string   // macOS: the launchd domain the service was loaded into or out of
	Removed                  bool     // Uninstall: a unit file or plist was removed

	Binary   string // Install: the client binary; the definition starts it through its program-name link
	RunLog   string // Install: where the Broker's run log is read, as logHint gives it
	AuditLog string // Install: the level's audit log path
}

// DefaultOptions fills Options from the running process.
func DefaultOptions(level Level) (Options, error) {
	home, err := config.HomeDir()
	if err != nil {
		return Options{}, fmt.Errorf("cannot locate the home directory: %w", err)
	}
	return defaultOptions(level, home)
}

// PostUpdateOptions fills the Options the post-update step needs for level on
// this host. The system level needs no home directory, so a system service
// whose environment has no HOME can still rewrite its definition.
func PostUpdateOptions(level Level) (Options, error) {
	home := ""
	if level != LevelSystem {
		var err error
		home, err = config.HomeDir()
		if err != nil {
			return Options{}, fmt.Errorf("cannot locate the home directory: %w", err)
		}
	}
	return defaultOptions(level, home)
}

func defaultOptions(level Level, home string) (Options, error) {
	exe, err := executablePath()
	if err != nil {
		return Options{}, fmt.Errorf("cannot locate the executable: %w", err)
	}
	exe, err = filepath.Abs(exe)
	if err != nil {
		return Options{}, fmt.Errorf("cannot make the executable path absolute: %w", err)
	}
	// macOS reports the name a process was started with, so a service started
	// through a program-name link names the link here; the definitions start
	// the client binary's links, so the client is what they record.
	client, err := progname.ClientBinary(exe)
	if err != nil {
		return Options{}, fmt.Errorf("cannot locate the executable: %w", err)
	}
	return Options{
		Level:         level,
		GOOS:          runtime.GOOS,
		EUID:          os.Geteuid(),
		UID:           os.Getuid(),
		Exe:           client,
		Home:          home,
		XDGConfigHome: os.Getenv("XDG_CONFIG_HOME"),
		TempDir:       os.TempDir(),
		LookPath:      exec.LookPath,
		Run: func(name string, args ...string) ([]byte, error) {
			return exec.Command(name, args...).CombinedOutput()
		},
		RunOutput: runOccupantCommand,
		Owner: func(path string) (uint32, fs.FileMode, error) {
			fi, err := os.Lstat(path)
			if err != nil {
				return 0, 0, err
			}
			st, ok := fi.Sys().(*syscall.Stat_t)
			if !ok {
				return 0, 0, fmt.Errorf("no owner information for %s", path)
			}
			return st.Uid, fi.Mode(), nil
		},
		EvalSymlinks: filepath.EvalSymlinks,
		Probe: func(socketPath string) (int, bool) {
			conn, err := net.DialTimeout("unix", socketPath, probeTimeout)
			if err != nil {
				return 0, false
			}
			defer func() { _ = conn.Close() }()
			unixConn, ok := conn.(*net.UnixConn)
			if !ok {
				return 0, true
			}
			pid, err := socketPeerPID(unixConn)
			if err != nil {
				// A Broker is answering even though its pid is unknown; report
				// it so the caller does not take it for the service's process.
				return 0, true
			}
			return pid, true
		},
	}, nil
}

// ensureLinks makes the program-name links beside client through the
// EnsureLinks seam, defaulting to progname.EnsureLinks under the test root.
func (opts Options) ensureLinks(client string) error {
	if opts.EnsureLinks != nil {
		return opts.EnsureLinks(client)
	}
	return progname.EnsureLinks(rooted(opts, client))
}

// Install performs the installation; on error the Result lists what was
// already done.
func Install(opts Options) (Result, error) {
	var res Result
	installStart := time.Now()

	if err := checkPlatform(opts, "install the service"); err != nil {
		return res, err
	}
	if err := checkRoot(opts, "install"); err != nil {
		return res, err
	}
	if !filepath.IsAbs(opts.Exe) {
		return res, fmt.Errorf("cannot install the service: the executable %q is not an absolute path", opts.Exe)
	}
	// A system unit must name the resolved executable. On macOS os.Executable
	// does not resolve symbolic links, so writing the path as given would make
	// the definition follow the link again at every start, and the link could be
	// retargeted after the installation.
	if opts.Level == LevelSystem {
		real, err := opts.EvalSymlinks(opts.Exe)
		if err != nil {
			return res, fmt.Errorf("cannot resolve the executable %q: %w", opts.Exe, err)
		}
		opts.Exe = real
	}
	if err := checkTempBinary(opts); err != nil {
		return res, err
	}
	if opts.GOOS == "linux" {
		if _, err := opts.LookPath("systemctl"); err != nil {
			return res, fmt.Errorf("cannot find systemctl (is systemd installed?): %w", err)
		}
	}

	domain := ""
	if opts.GOOS == "darwin" {
		var err error
		domain, err = launchdDomain(opts)
		if err != nil {
			return res, err
		}
	}
	// The links sit beside the final client binary, before any state changes:
	// a refused link leaves no group, configuration file, definition or command
	// behind.
	if err := opts.ensureLinks(opts.Exe); err != nil {
		return res, fmt.Errorf("cannot install the service: %w", err)
	}
	if opts.Kind == KindRelay {
		return installRelay(opts, domain, installStart)
	}
	if err := checkExistingBroker(opts, domain); err != nil {
		return res, err
	}

	// The administration group is resolved before any file is written, so a
	// failed group creation leaves no configuration file behind.
	adminGID := -1
	if opts.Level == LevelSystem {
		gid, err := ensureAdminGroup(opts, &res)
		if err != nil {
			return res, err
		}
		adminGID = gid
		res.AdminGroup = adminGroupName(opts)
		if res.AdminGroupCreated {
			// Record the group before any later step: uninstall removes a group
			// only when this record names it.
			if err := recordAdminGroup(opts, res.AdminGroup); err != nil {
				return res, err
			}
		}
	}

	// The configuration file is written before the precheck, which reads
	// broker.listen from it.
	if err := createConfig(opts, &res, adminGID); err != nil {
		return res, err
	}

	// macOS writes the plist before the precheck so the replacement boots out
	// and bootstraps the same definition; Linux writes the unit after the
	// precheck, which stops the service synchronously.
	unit := ""
	plistExisted := false
	if opts.GOOS == "darwin" {
		path, err := unitPath(opts)
		if err != nil {
			return res, err
		}
		if _, statErr := os.Lstat(rooted(opts, path)); statErr == nil {
			plistExisted = true
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return res, fmt.Errorf("cannot inspect %s: %w", path, statErr)
		}
		if _, err := writeUnit(opts); err != nil {
			return res, err
		}
		unit = path
		res.UnitPath = path
	}

	// The address is checked before the service is registered or started, so an
	// unusable address fails the installation without leaving a service that
	// restarts forever.
	check, err := precheckListen(opts, domain, &res)
	if err != nil {
		if opts.GOOS == "darwin" && !plistExisted {
			if rmErr := os.Remove(rooted(opts, unit)); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
				return res, fmt.Errorf("%w; also could not remove %s: %v", err, unit, rmErr)
			}
			res.UnitPath = ""
		}
		return res, err
	}

	if opts.GOOS == "linux" {
		path, err := writeUnit(opts)
		if err != nil {
			if check.stopped {
				return res, abandonInstall(opts, domain, &res, true, err)
			}
			return res, err
		}
		unit = path
		res.UnitPath = path
	}

	var replaced bool
	switch opts.GOOS {
	case "linux":
		err = runSystemctl(opts, &res)
	case "darwin":
		replaced, err = runLaunchctl(opts, domain, unit, plistExisted, check, &res)
	}
	if err != nil {
		// runLaunchctl has already cleaned up, so the generic cleanup is for
		// Linux only.
		if opts.GOOS == "darwin" {
			return res, err
		}
		return res, abandonInstall(opts, domain, &res, check.stopped, err)
	}
	ready, err := waitReady(opts, domain, installStart)
	if err != nil {
		stopped := check.stopped
		if opts.GOOS == "darwin" {
			stopped = replaced
		}
		return res, abandonInstall(opts, domain, &res, stopped, err)
	}

	res.Domain = domain
	res.Binary = opts.Exe
	res.RunLog = logHint(opts)
	res.AuditLog = auditLogPath(opts)

	return res, checkDegraded(ready)
}

// CreateConfig writes the Broker configuration file of opts' level when it is
// absent, without installing a service. It sets Result.ConfigPath and
// Result.ConfigNew; an existing file is left unchanged.
func CreateConfig(opts Options) (Result, error) {
	var res Result
	if err := checkPlatform(opts, "create the configuration file"); err != nil {
		return res, err
	}
	if err := checkRootFor(opts, "peers internal write-config"); err != nil {
		return res, err
	}
	dir := filepath.Dir(configFilePath(opts))
	dirMode := fs.FileMode(0o755)
	if opts.Level != LevelSystem {
		dirMode = 0o700
	}
	_, statErr := os.Lstat(rooted(opts, dir))
	switch {
	case statErr == nil:
		// The directory exists, so this call must not touch its mode.
	case errors.Is(statErr, fs.ErrNotExist):
		// MkdirAll applies the process umask, so set the mode as soon as the
		// directory exists, before writing the file: a failed write must not
		// leave the directory narrowed.
		if err := os.MkdirAll(rooted(opts, dir), dirMode); err != nil {
			return res, fmt.Errorf("cannot create the configuration directory: %w", err)
		}
		if err := os.Chmod(rooted(opts, dir), dirMode); err != nil {
			return res, fmt.Errorf("cannot set the mode of the configuration directory: %w", err)
		}
	default:
		return res, fmt.Errorf("cannot inspect the configuration directory %s: %w", dir, statErr)
	}
	if err := createConfigWith(opts, &res, -1, 0o600, func(path string) (*os.File, error) {
		return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	}); err != nil {
		return res, err
	}
	return res, nil
}

func unitPath(opts Options) (string, error) {
	name := DefinitionName(opts)
	switch {
	case opts.GOOS == "linux" && opts.Level != LevelSystem:
		return filepath.Join(configHome(opts), "systemd", "user", name), nil
	case opts.GOOS == "linux" && opts.Level == LevelSystem:
		return systemPath(filepath.Join(systemdUnitDir, name)), nil
	case opts.GOOS == "darwin" && opts.Level != LevelSystem:
		return filepath.Join(opts.Home, "Library", "LaunchAgents", name+".plist"), nil
	case opts.GOOS == "darwin" && opts.Level == LevelSystem:
		return systemPath(filepath.Join(launchDaemonDir, name+".plist")), nil
	default:
		return "", fmt.Errorf("cannot find the unit path on platform %q", opts.GOOS)
	}
}

var runtimeDirFor = config.RuntimeDir

// localSocketPath returns the local socket a running Broker of this deployment
// level binds. It must follow config.RuntimeDir, including the fallback
// location, or the service probes the wrong socket.
func localSocketPath(opts Options) string {
	if opts.Level == LevelSystem {
		if opts.GOOS == "darwin" {
			return "/var/run/peers/broker.sock"
		}
		return "/run/peers/broker.sock"
	}
	return filepath.Join(runtimeDirFor(opts.EUID), "broker.sock")
}

// LocalSocketPath returns the local socket a running Broker of opts' level
// binds, the one the readiness wait probes.
func LocalSocketPath(opts Options) string {
	return localSocketPath(opts)
}

func checkExistingBroker(opts Options, domain string) error {
	path := localSocketPath(opts)
	brokerPID, answering := opts.Probe(path)
	if !answering {
		return nil
	}
	servicePID, managed := serviceMainPID(opts, domain)
	if managed && servicePID == brokerPID {
		return nil
	}
	level := "user Broker for this account"
	if opts.Level == LevelSystem {
		level = "system Broker"
	}
	return fmt.Errorf("cannot install the service: a %s is already answering on %s and was not started by the peers service (service pid %d, socket peer pid %d); stop it before installing", level, path, servicePID, brokerPID)
}

type listenCheck struct {
	addr     string
	occupied bool
	stopped  bool
}

func precheckListen(opts Options, domain string, res *Result) (listenCheck, error) {
	path := configFilePath(opts)
	addr, err := config.ListenFromFile(rooted(opts, path))
	if err != nil {
		return listenCheck{}, fmt.Errorf("cannot read broker.listen from %s: %w", path, err)
	}
	if addr == "" {
		return listenCheck{}, nil
	}
	probe := listenProbe(opts)
	err = probe(addr)
	if err == nil {
		return listenCheck{addr: addr}, nil
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		return listenCheck{}, listenError(opts, path, addr, err)
	}
	if !serviceOwnsOccupiedAddress(opts, domain) {
		return listenCheck{}, listenError(opts, path, addr, err)
	}

	check := listenCheck{addr: addr, occupied: true}
	if opts.GOOS != "linux" {
		// On macOS the replacement below boots the old job out once; stopping
		// or waiting for the address here would boot it out twice or wait on a
		// service that is still loaded.
		return check, nil
	}

	if err := runSystemctlCommand(opts, res, "stop", DefinitionName(opts)); err != nil {
		_, disableErr := stopAndDisable(opts, domain, res)
		msg := fmt.Sprintf("cannot stop the existing service holding %q: %v", addr, err)
		if disableErr != nil {
			msg += fmt.Sprintf("; it could not be disabled either and may start automatically: %v", disableErr)
			return listenCheck{}, errors.New(msg)
		}
		msg += "; it will not start automatically"
		if recovery := recoveryCommand(opts, domain); recovery != "" {
			msg += "; restore it with `" + recovery + "` after fixing the problem"
		}
		return listenCheck{}, errors.New(msg)
	}
	if err := waitListenReleased(probe, addr, time.Now().Add(stopBound(opts))); err != nil {
		return listenCheck{}, abandonInstall(opts, domain, res, true, listenError(opts, path, addr, err))
	}
	check.stopped = true
	return check, nil
}

func serviceOwnsOccupiedAddress(opts Options, domain string) bool {
	if opts.Probe == nil {
		return false
	}
	servicePID, managed := serviceMainPID(opts, domain)
	if !managed {
		return false
	}
	brokerPID, answering := opts.Probe(localSocketPath(opts))
	return answering && brokerPID == servicePID
}

func waitListenReleased(probe func(string) error, addr string, deadline time.Time) error {
	var last error
	for {
		last = probe(addr)
		if last == nil {
			return nil
		}
		if !time.Now().Before(deadline) {
			return last
		}
		time.Sleep(readyPollInterval)
	}
}

func stopBound(opts Options) time.Duration {
	if opts.StopTimeout > 0 {
		return opts.StopTimeout
	}
	return serviceStopBound
}

func listenError(opts Options, path, addr string, err error) error {
	advice := "change broker.listen to another port, or leave it empty to run without a TCP listener, and run peers-broker install again"
	if errors.Is(err, syscall.EADDRINUSE) {
		msg := fmt.Sprintf("cannot use broker.listen %q from %s: the address is already in use", addr, path)
		if occupants := findListenOccupant(opts, addr); len(occupants) > 0 {
			msg += describeOccupants(occupants)
		}
		return fmt.Errorf("%s; %s", msg, advice)
	}
	return fmt.Errorf("cannot bind broker.listen %q from %s: %w; %s", addr, path, err, advice)
}

type listenOccupant struct {
	pid  int
	path string
}

// describe renders the occupant as one item of the already-in-use sentence. The
// path is quoted and the kernel's " (deleted)" suffix stays outside the quotes,
// so it cannot be read as part of the path.
func (o listenOccupant) describe() string {
	switch {
	case o.path != "":
		path, deleted := strings.CutSuffix(o.path, " (deleted)")
		desc := fmt.Sprintf("%q", path)
		if deleted {
			desc += " (deleted)"
		}
		return fmt.Sprintf("%s (pid %d)", desc, o.pid)
	case o.pid > 0:
		return fmt.Sprintf("the process with pid %d", o.pid)
	}
	return ""
}

func describeOccupants(occupants []listenOccupant) string {
	parts := make([]string, 0, len(occupants))
	for _, o := range occupants {
		if desc := o.describe(); desc != "" {
			parts = append(parts, desc)
		}
	}
	switch len(parts) {
	case 0:
		return ""
	case 1:
		return " by " + parts[0]
	default:
		return " by " + joinAnd(parts)
	}
}

func joinAnd(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}
	return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
}

func findListenOccupant(opts Options, addr string) []listenOccupant {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return nil
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		return nil
	}
	// A host name cannot be compared with the kernel's numeric addresses, so
	// every listener on the port is a candidate.
	var want net.IP
	if host != "" {
		want = net.ParseIP(host)
	}
	switch opts.GOOS {
	case "linux":
		root := opts.ProcRoot
		if root == "" {
			root = "/proc"
		}
		return occupantFromProc(root, want, port)
	case "darwin":
		return occupantFromLsof(opts, port)
	}
	return nil
}

func occupantFromProc(procRoot string, want net.IP, port int) []listenOccupant {
	inodes := make(map[string]bool)
	for _, table := range []string{"tcp", "tcp6"} {
		for _, inode := range listeningInodes(filepath.Join(procRoot, "net", table), want, port) {
			inodes[inode] = true
		}
	}
	if len(inodes) == 0 {
		return nil
	}
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil
	}
	byPID := make(map[int]listenOccupant)
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		fdDir := filepath.Join(procRoot, entry.Name(), "fd")
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			// An unreadable fd directory belongs to another account or an exited
			// process and must not hide the other candidates.
			continue
		}
		for _, fd := range fds {
			target, err := os.Readlink(filepath.Join(fdDir, fd.Name()))
			if err != nil {
				continue
			}
			inode, ok := strings.CutPrefix(target, "socket:[")
			if !ok || !strings.HasSuffix(inode, "]") {
				continue
			}
			if !inodes[strings.TrimSuffix(inode, "]")] {
				continue
			}
			pid, _ := strconv.Atoi(entry.Name())
			exe, _ := os.Readlink(filepath.Join(procRoot, entry.Name(), "exe"))
			byPID[pid] = listenOccupant{pid: pid, path: exe}
			break
		}
	}
	if len(byPID) == 0 {
		return nil
	}
	occupants := make([]listenOccupant, 0, len(byPID))
	for _, occupant := range byPID {
		occupants = append(occupants, occupant)
	}
	sort.Slice(occupants, func(i, j int) bool { return occupants[i].pid < occupants[j].pid })
	return occupants
}

// listeningInodes returns the inodes of the listening sockets in one
// /proc/net/tcp table whose local address can explain an address-in-use error
// for want and port. The local address field is HEXADDRESS:HEXPORT and state 0A
// is TCP_LISTEN; want nil matches any address.
func listeningInodes(tablePath string, want net.IP, port int) []string {
	data, err := os.ReadFile(tablePath)
	if err != nil {
		return nil
	}
	var inodes []string
	lines := strings.Split(string(data), "\n")
	for _, line := range lines[1:] {
		fields := strings.Fields(line)
		if len(fields) < 10 || fields[3] != "0A" {
			continue
		}
		colon := strings.LastIndexByte(fields[1], ':')
		if colon < 0 {
			continue
		}
		listenPort, err := strconv.ParseInt(fields[1][colon+1:], 16, 32)
		if err != nil || int(listenPort) != port {
			continue
		}
		local, ok := procAddress(fields[1][:colon])
		if !ok || !listenAddressConflicts(local, want) {
			continue
		}
		inodes = append(inodes, fields[9])
	}
	return inodes
}

// procAddress parses one local address field of /proc/net/tcp or tcp6. The
// kernel writes each 32-bit word in host byte order, so every four bytes are
// reversed before they form the IP.
func procAddress(field string) (net.IP, bool) {
	raw, err := hex.DecodeString(field)
	if err != nil {
		return nil, false
	}
	switch len(raw) {
	case net.IPv4len:
		return net.IPv4(raw[3], raw[2], raw[1], raw[0]), true
	case net.IPv6len:
		ip := make(net.IP, net.IPv6len)
		for word := 0; word < net.IPv6len; word += 4 {
			ip[word] = raw[word+3]
			ip[word+1] = raw[word+2]
			ip[word+2] = raw[word+1]
			ip[word+3] = raw[word]
		}
		return ip, true
	}
	return nil, false
}

// listenAddressConflicts reports whether a socket bound to local explains an
// address-in-use error for a bind to want. A wildcard request conflicts with
// every socket on its port in any family, because Go binds a wildcard with a
// dual-stack socket; naming a listener that is not the actual occupant is
// better than missing the one that is.
func listenAddressConflicts(local, want net.IP) bool {
	if want == nil || want.IsUnspecified() {
		return true
	}
	if want4 := want.To4(); want4 != nil {
		if local4 := local.To4(); local4 != nil {
			return local4.IsUnspecified() || local4.Equal(want4)
		}
		return local.IsUnspecified()
	}
	if local.To4() != nil {
		return false
	}
	return local.IsUnspecified() || local.Equal(want)
}

func occupantFromLsof(opts Options, port int) []listenOccupant {
	run := opts.RunOutput
	if run == nil {
		run = opts.Run
	}
	if run == nil {
		return nil
	}
	if opts.LookPath != nil {
		if _, err := opts.LookPath(lsofPath); err != nil {
			return nil
		}
	}
	out, err := run(lsofPath, "-nP", "-iTCP:"+strconv.Itoa(port), "-sTCP:LISTEN")
	if err != nil {
		return nil
	}
	pids := lsofPID(string(out))
	if len(pids) == 0 {
		return nil
	}
	occupants := make([]listenOccupant, 0, len(pids))
	for _, pid := range pids {
		path := ""
		if txt, err := run(lsofPath, "-a", "-p", strconv.Itoa(pid), "-d", "txt", "-Fn"); err == nil {
			path = lsofTextPath(string(txt))
		}
		occupants = append(occupants, listenOccupant{pid: pid, path: path})
	}
	sort.Slice(occupants, func(i, j int) bool { return occupants[i].pid < occupants[j].pid })
	return occupants
}

func lsofTextPath(out string) string {
	for _, line := range strings.Split(out, "\n") {
		if path, ok := strings.CutPrefix(line, "n"); ok && path != "" {
			return path
		}
	}
	return ""
}

func runOccupantCommand(name string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), occupantCommandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	err := cmd.Run()
	return stdout.Bytes(), err
}

func humanDuration(d time.Duration) string {
	if d < time.Second {
		return "1 second"
	}
	seconds := int64(d / time.Second)
	if d%time.Second != 0 {
		seconds++
	}
	if seconds == 1 {
		return "1 second"
	}
	return fmt.Sprintf("%d seconds", seconds)
}

func lsofPID(out string) []int {
	lines := strings.Split(out, "\n")
	if len(lines) < 2 {
		return nil
	}
	header := strings.Fields(lines[0])
	pidColumn := -1
	for i, field := range header {
		if field == "PID" {
			pidColumn = i
			break
		}
	}
	if pidColumn < 0 {
		return nil
	}
	var pids []int
	seen := make(map[int]bool)
	for _, line := range lines[1:] {
		fields := strings.Fields(line)
		if len(fields) <= pidColumn {
			continue
		}
		pid, err := strconv.Atoi(fields[pidColumn])
		if err != nil || pid <= 0 || seen[pid] {
			continue
		}
		seen[pid] = true
		pids = append(pids, pid)
	}
	return pids
}

func abandonInstall(opts Options, domain string, res *Result, stopped bool, cause error) error {
	stopErr, disableErr := stopAndDisable(opts, domain, res)
	msg := cause.Error()
	if stopped {
		msg += "; the existing service was stopped"
	}
	switch {
	case disableErr != nil:
		msg += fmt.Sprintf("; the service could not be disabled and may start automatically at the next boot or login: %v", disableErr)
	case stopped:
		msg += " and will not start automatically"
		if recovery := recoveryCommand(opts, domain); recovery != "" {
			msg += "; restore it with `" + recovery + "` after fixing the problem"
		}
	case stopErr != nil:
		msg += fmt.Sprintf("; the service could not be stopped: %v; it is disabled and will not start automatically", stopErr)
	default:
		msg += "; the service was stopped and disabled"
	}
	msg += "; fix the problem and run " + installProgramHint(opts) + " again"
	return errors.New(msg)
}

func stopAndDisable(opts Options, domain string, res *Result) (stopErr, disableErr error) {
	switch opts.GOOS {
	case "linux":
		err := runSystemctlCommand(opts, res, "disable", "--now", DefinitionName(opts))
		return err, err
	case "darwin":
		return bootoutService(opts, domain, res), runLaunchctlCommand(opts, domain, res, "disable")
	}
	return nil, nil
}

func recoveryCommand(opts Options, domain string) string {
	switch opts.GOOS {
	case "linux":
		if opts.Level == LevelSystem {
			return "sudo systemctl enable --now " + DefinitionName(opts)
		}
		return "systemctl --user enable --now " + DefinitionName(opts)
	case "darwin":
		path, err := unitPath(opts)
		if err != nil {
			return ""
		}
		target := domain + "/" + DefinitionName(opts)
		prefix := ""
		if opts.Level == LevelSystem {
			prefix = "sudo "
		}
		return prefix + "launchctl enable " + target + " && " + prefix + "launchctl bootstrap " + domain + " " + path
	}
	return ""
}

func runLaunchctlCommand(opts Options, domain string, res *Result, verb string) error {
	target := domain + "/" + DefinitionName(opts)
	cmdline := "launchctl " + verb + " " + target
	res.Commands = append(res.Commands, cmdline)
	out, err := opts.Run("launchctl", verb, target)
	if err != nil {
		return commandError("cannot run "+cmdline, out, err)
	}
	return nil
}

func serviceMainPID(opts Options, domain string) (int, bool) {
	switch opts.GOOS {
	case "linux":
		args := systemdArgs(opts, "show", "--property", "MainPID", "--value", DefinitionName(opts))
		out, err := opts.Run("systemctl", args...)
		if err != nil {
			return 0, false
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
		if err != nil || pid == 0 {
			return 0, false
		}
		return pid, true
	case "darwin":
		out, err := opts.Run("launchctl", "print", domain+"/"+DefinitionName(opts))
		if err != nil {
			return 0, false
		}
		match := launchdPIDPattern.FindStringSubmatch(string(out))
		if match == nil {
			return 0, false
		}
		pid, err := strconv.Atoi(match[1])
		if err != nil || pid == 0 {
			return 0, false
		}
		return pid, true
	}
	return 0, false
}

// launchdDomain picks the launchd domain for a user service. launchd exposes
// gui/<uid> only to an account with a graphical login session, and user/<uid>
// rejects bootstrap with exit 5.
func launchdDomain(opts Options) (string, error) {
	if opts.Level == LevelSystem {
		return "system", nil
	}
	gui := serviceDomain(false, opts.UID)
	if launchctlDomainExists(opts, gui) {
		return gui, nil
	}
	return "", fmt.Errorf("cannot start the service: launchd has no %s domain for uid %d; install the user service from a graphical login session, or install the system service with sudo on a host without one", gui, opts.UID)
}

func launchctlDomainExists(opts Options, domain string) bool {
	_, err := opts.Run("launchctl", "print", domain)
	return err == nil
}

// runLaunchctl replaces the loaded service with the freshly written plist; the
// old job is booted out once before the unload wait and the bootstrap.
func runLaunchctl(opts Options, domain, plistPath string, plistExisted bool, check listenCheck, res *Result) (bool, error) {
	replaced := launchctlDomainLoaded(opts, domain)
	if err := bootoutService(opts, domain, res); err != nil {
		return replaced, abandonLaunchd(opts, domain, plistPath, res, plistExisted, replaced, false, err)
	}

	budget := stopBound(opts)
	deadline := time.Now().Add(budget)
	if err := waitServiceUnloaded(opts, domain, deadline, budget, unloadAdvice(opts, domain, "the install")); err != nil {
		return replaced, abandonLaunchd(opts, domain, plistPath, res, plistExisted, replaced, false, err)
	}
	if check.occupied {
		if err := waitListenReleased(listenProbe(opts), check.addr, deadline); err != nil {
			listenErr := listenError(opts, configFilePath(opts), check.addr, err)
			if opts.Kind == KindRelay {
				listenErr = relayListenError(opts, relayConfigFilePath(opts), check.addr, err)
			}
			return replaced, abandonLaunchd(opts, domain, plistPath, res, plistExisted, replaced, true, listenErr)
		}
	}

	// A failed earlier installation disables the label so it cannot start at
	// login. Enabling it here is what lets that plist load again; without it a
	// rerun after a failure would leave the service disabled for good.
	if err := runLaunchctlCommand(opts, domain, res, "enable"); err != nil {
		return replaced, abandonLaunchd(opts, domain, plistPath, res, plistExisted, replaced, true, err)
	}

	cmdline := "launchctl bootstrap " + domain + " " + plistPath
	res.Commands = append(res.Commands, cmdline)
	out, err := bootstrapService(opts, domain, plistPath)
	if err == nil {
		return replaced, nil
	}
	failure := commandError("cannot run "+cmdline, out, err)
	return replaced, abandonLaunchd(opts, domain, plistPath, res, plistExisted, replaced, true, failure)
}

func abandonLaunchd(opts Options, domain, plistPath string, res *Result, plistExisted, replaced, unloaded bool, cause error) error {
	msg := cause.Error()
	var cleanupErr error
	removed := false
	if plistExisted {
		cleanupErr = runLaunchctlCommand(opts, domain, res, "disable")
	} else {
		rmErr := os.Remove(rooted(opts, plistPath))
		if rmErr == nil || errors.Is(rmErr, fs.ErrNotExist) {
			removed = true
		} else {
			cleanupErr = rmErr
		}
	}
	if cleanupErr != nil {
		msg += fmt.Sprintf("; the failed installation could not be cleaned up: %v", cleanupErr)
	}
	switch {
	case replaced && unloaded:
		msg += "; the old service was unloaded and no " + opts.Kind.String() + " is running now"
		if plistExisted {
			if recovery := recoveryCommand(opts, domain); recovery != "" {
				msg += "; run `" + installProgramHint(opts) + "` again, or load the kept plist with `" + recovery + "`"
			}
		}
	case unloaded:
		msg += "; no " + opts.Kind.String() + " is running now"
	case replaced:
		msg += "; the old service could not be unloaded"
	}
	switch {
	case plistExisted && cleanupErr != nil:
		msg += "; the plist was kept but its label could not be disabled, so the service may start automatically at the next login"
	case plistExisted:
		msg += "; the plist was kept and its label was disabled so it does not start at the next login"
	case removed:
		msg += "; the plist was removed"
	default:
		msg += "; the plist could not be removed and may start automatically at the next login"
	}
	msg += "; fix the problem and run " + installProgramHint(opts) + " again"
	return errors.New(msg)
}

func bootstrapService(opts Options, domain, plistPath string) ([]byte, error) {
	bound := opts.BootstrapTimeout
	if bound <= 0 {
		bound = bootstrapRetryBound
	}
	deadline := time.Now().Add(bound)
	var (
		out []byte
		err error
	)
	for attempt := 1; ; attempt++ {
		out, err = opts.Run("launchctl", "bootstrap", domain, plistPath)
		if err == nil {
			return out, nil
		}
		if exitStatus(err) != bootstrapTransientExit || attempt >= bootstrapRetryAttempts || !time.Now().Before(deadline) {
			return out, err
		}
		time.Sleep(bootstrapRetryInterval)
	}
}

// waitServiceUnloaded waits until launchd no longer knows the service in
// domain. Only exit status 113 or the "Could not find service" message reports
// an unloaded service; any other print failure is retried, because treating it
// as unloaded would bootstrap over a job launchd still holds.
func waitServiceUnloaded(opts Options, domain string, deadline time.Time, budget time.Duration, tail string) error {
	target := domain + "/" + DefinitionName(opts)
	var last string
	for {
		out, err := opts.Run("launchctl", "print", target)
		if launchdUnloaded(err, out) {
			return nil
		}
		last = launchctlDetail(err, out)
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(launchdUnloadPollInterval)
	}
	detail := ""
	if last != "" {
		detail = fmt.Sprintf(" (launchctl still reports %q)", last)
	}
	return fmt.Errorf("cannot unload the old service in %s within %s%s%s",
		domain, humanDuration(budget), detail, tail)
}

func unloadAdvice(opts Options, domain, retry string) string {
	target := domain + "/" + DefinitionName(opts)
	return fmt.Sprintf("; unload it with `%s` and run %s again", privileged(opts, "launchctl bootout "+target), retry)
}

func launchdUnloaded(err error, out []byte) bool {
	if err == nil {
		return false
	}
	return exitStatus(err) == 113 || strings.Contains(string(out), "Could not find service")
}

func launchctlDetail(err error, out []byte) string {
	if msg := strings.TrimSpace(string(out)); msg != "" {
		return firstLine(msg)
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return strings.TrimSpace(s[:i])
	}
	return s
}

func privileged(opts Options, cmd string) string {
	if opts.Level == LevelSystem {
		return "sudo " + cmd
	}
	return cmd
}

// bootoutService unloads the service before a replacement or removal. Exit 3
// means the service was not loaded; any other failure is returned, because the
// old service may still own the account lock or the socket.
func bootoutService(opts Options, domain string, res *Result) error {
	target := domain + "/" + DefinitionName(opts)
	cmdline := "launchctl bootout " + target
	res.Commands = append(res.Commands, cmdline)
	out, err := opts.Run("launchctl", "bootout", target)
	if err == nil {
		return nil
	}
	if exitStatus(err) == 3 {
		return nil
	}
	return commandError("cannot run "+cmdline, out, err)
}

func exitStatus(err error) int {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func commandError(prefix string, out []byte, err error) error {
	if msg := strings.TrimSpace(string(out)); msg != "" {
		return fmt.Errorf("%s: %w: %s", prefix, err, msg)
	}
	return fmt.Errorf("%s: %w", prefix, err)
}

func checkPlatform(opts Options, action string) error {
	switch opts.GOOS {
	case "linux", "darwin":
		return nil
	}
	return fmt.Errorf("cannot %s on platform %q", action, opts.GOOS)
}

func checkRoot(opts Options, command string) error {
	return checkRootFor(opts, "service "+command)
}

// checkRootFor refuses subject at a level that must not run it.
func checkRootFor(opts Options, subject string) error {
	if opts.Level == LevelSystem && opts.EUID != 0 {
		return fmt.Errorf("%s at the system level must run as root; the effective user id is %d", subject, opts.EUID)
	}
	if opts.Level != LevelSystem && opts.EUID == 0 {
		return fmt.Errorf("%s at the user level must not run as root; the effective user id is %d", subject, opts.EUID)
	}
	return nil
}

func systemdArgs(opts Options, args ...string) []string {
	if opts.Level == LevelSystem {
		return args
	}
	return append([]string{"--user"}, args...)
}

func listenProbe(opts Options) func(string) error {
	if opts.ListenProbe != nil {
		return opts.ListenProbe
	}
	return config.ProbeListen
}

// readinessTimeout returns the readiness wait's bound.
func readinessTimeout(opts Options) time.Duration {
	if opts.ReadyTimeout > 0 {
		return opts.ReadyTimeout
	}
	return readyBound
}

// waitReady waits until the service's own process reports ready through the
// injected probe. It asks the service manager for the slot's main process id
// first and calls Ready with that id.
func waitReady(opts Options, domain string, since time.Time) (ReadyState, error) {
	bound := readinessTimeout(opts)
	ready := opts.Ready
	if ready == nil {
		return ReadyState{}, errors.New("no readiness probe was given")
	}
	deadline := time.Now().Add(bound)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	var lastErr error
	for {
		if mainPID, managed := serviceMainPID(opts, domain); managed {
			state, err := ready(ctx, mainPID)
			if err == nil && state.Ready {
				return state, nil
			}
			if err != nil {
				lastErr = err
			}
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(readyPollInterval)
	}
	if lastErr != nil {
		return ReadyState{}, fmt.Errorf("%w; check the service log: %s", lastErr, logHint(opts))
	}
	lead := readyTimeoutLead(opts, bound)
	if reason := startupFailureReason(opts, since); reason != "" {
		return ReadyState{}, fmt.Errorf("%s; check the service log: %s; its last startup_failed record says: %s", lead, logHint(opts), reason)
	}
	state, stateErr := serviceManagerState(opts, domain)
	if stateErr != nil {
		return ReadyState{}, fmt.Errorf("%s; check the service log: %s; the service manager state could not be read: %w", lead, logHint(opts), stateErr)
	}
	return ReadyState{}, fmt.Errorf("%s; check the service log: %s; the service manager reports %s", lead, logHint(opts), state)
}

func readyTimeoutLead(opts Options, bound time.Duration) string {
	if opts.Kind == KindRelay {
		return fmt.Sprintf("the relay service did not report itself ready within %s", humanDuration(bound))
	}
	return fmt.Sprintf("cannot reach the Broker on %s within %s", localSocketPath(opts), humanDuration(bound))
}

func serviceManagerState(opts Options, domain string) (string, error) {
	switch opts.GOOS {
	case "linux":
		args := systemdArgs(opts, "show", "-p", "ActiveState", "-p", "SubState", "-p", "ExecMainStatus", DefinitionName(opts))
		cmdline := strings.Join(append([]string{"systemctl"}, args...), " ")
		out, err := opts.Run("systemctl", args...)
		if err != nil {
			return "", commandError(cmdline, out, err)
		}
		state := strings.Join(strings.Fields(string(out)), " ")
		if state == "" {
			return "", fmt.Errorf("%s printed no state", cmdline)
		}
		return state, nil
	case "darwin":
		target := domain + "/" + DefinitionName(opts)
		cmdline := "launchctl print " + target
		out, err := opts.Run("launchctl", "print", target)
		if err != nil {
			return "", commandError(cmdline, out, err)
		}
		var parts []string
		if m := launchdStatePattern.FindStringSubmatch(string(out)); m != nil {
			parts = append(parts, "state = "+strings.TrimSpace(m[1]))
		}
		if m := launchdLastExitCodePattern.FindStringSubmatch(string(out)); m != nil {
			parts = append(parts, "last exit code = "+strings.TrimSpace(m[1]))
		}
		if len(parts) == 0 {
			return "", fmt.Errorf("%s printed no state or last exit code", cmdline)
		}
		return strings.Join(parts, ", "), nil
	}
	return "", fmt.Errorf("cannot read the service manager state on platform %q", opts.GOOS)
}

func logHint(opts Options) string {
	if path := logFile(opts); path != "" {
		return path
	}
	if opts.Level == LevelSystem {
		return "journalctl -u " + DefinitionName(opts)
	}
	return "journalctl --user -u " + DefinitionName(opts)
}

func logFile(opts Options) string {
	if opts.GOOS != "darwin" {
		return ""
	}
	if opts.Level == LevelSystem {
		if opts.Kind == KindRelay {
			return filepath.Join(relayLogDir, runLogName(opts))
		}
		return filepath.Join(systemLogDir, runLogName(opts))
	}
	return filepath.Join(opts.Home, "Library", "Logs", "peers", runLogName(opts))
}

func startupFailureReason(opts Options, since time.Time) string {
	if path := logFile(opts); path != "" {
		data, err := readLogTail(rooted(opts, path))
		if err != nil {
			return ""
		}
		return lastStartupFailure(string(data), since)
	}
	args := systemdArgs(opts, "-u", DefinitionName(opts), "-n", "100", "--no-pager", "-o", "cat", "--since", "@"+strconv.FormatInt(since.Unix(), 10))
	out, err := opts.Run("journalctl", args...)
	if err != nil {
		return ""
	}
	return lastStartupFailure(string(out), since)
}

const logTailBytes = 64 << 10

// readLogTail returns at most the last logTailBytes of the file; a cut line at
// the start is harmless because lastStartupFailure ignores records it cannot
// parse.
func readLogTail(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if start := info.Size() - logTailBytes; start > 0 {
		if _, err := f.Seek(start, io.SeekStart); err != nil {
			return nil, err
		}
	}
	return io.ReadAll(f)
}

// lastStartupFailure scans the log from the end and returns the error field of
// the last startup_failed JSON record written at or after since. A record
// without a parseable RFC 3339 time cannot be shown to come from this
// installation and is ignored.
func lastStartupFailure(log string, since time.Time) string {
	lines := strings.Split(log, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" || !strings.Contains(line, `"startup_failed"`) {
			continue
		}
		var record struct {
			Time  string `json:"time"`
			Event string `json:"event"`
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if record.Event != "startup_failed" || record.Error == "" {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, record.Time)
		if err != nil || at.Before(since) {
			continue
		}
		return record.Error
	}
	return ""
}

func configHome(opts Options) string {
	if opts.XDGConfigHome != "" && filepath.IsAbs(opts.XDGConfigHome) {
		return opts.XDGConfigHome
	}
	return filepath.Join(opts.Home, ".config")
}

func rooted(opts Options, path string) string {
	if opts.Root == "" {
		return path
	}
	return filepath.Join(opts.Root, path)
}

func writeUnit(opts Options) (string, error) {
	path, err := unitPath(opts)
	if err != nil {
		return "", err
	}
	var dirs []string
	switch {
	case opts.GOOS == "linux" && opts.Level != LevelSystem:
		dirs = []string{filepath.Dir(path)}
	case opts.GOOS == "linux" && opts.Level == LevelSystem:
		dirs = []string{systemdUnitDir}
	case opts.GOOS == "darwin" && opts.Level != LevelSystem:
		dirs = []string{filepath.Join(opts.Home, "Library", "Logs", "peers"), filepath.Dir(path)}
	case opts.GOOS == "darwin" && opts.Level == LevelSystem:
		dirs = []string{systemLogDir, launchDaemonDir}
	default:
		return "", fmt.Errorf("cannot write the service definition on platform %q", opts.GOOS)
	}
	content, err := definitionContent(opts, path)
	if err != nil {
		return "", err
	}
	for _, dir := range dirs {
		mode := fs.FileMode(0o755)
		switch {
		case opts.GOOS == "darwin" && opts.Level != LevelSystem && dir == filepath.Join(opts.Home, "Library", "Logs", "peers"):
			mode = 0o700
		case opts.GOOS == "darwin" && opts.Level == LevelSystem && dir == systemLogDir:
			// launchd opens the daemon's log files itself, so the job's Umask
			// does not govern their mode; 0750 keeps accounts outside root's
			// group out.
			mode = 0o750
		}
		if err := os.MkdirAll(rooted(opts, dir), mode); err != nil {
			return "", fmt.Errorf("cannot create directory %s: %w", dir, err)
		}
	}
	if err := writeFileAtomic(rooted(opts, path), content, 0o644); err != nil {
		return "", err
	}
	return path, nil
}

func renderUserUnit(kind Kind, exe string) (string, error) {
	if kind == KindRelay {
		return RelaySystemdUserUnit(exe)
	}
	return SystemdUserUnit(exe)
}

func renderSystemUnit(kind Kind, exe, user, group string) (string, error) {
	if kind == KindRelay {
		return relaySystemdSystemUnit(exe, user, group)
	}
	return SystemdSystemUnit(exe)
}

func renderLaunchAgent(kind Kind, exe, logPath string) (string, error) {
	if kind == KindRelay {
		return RelayLaunchAgentPlist(exe, logPath)
	}
	return LaunchAgentPlist(exe, logPath)
}

func renderLaunchDaemon(kind Kind, exe, user, group string) (string, error) {
	if kind == KindRelay {
		return relayLaunchDaemonPlist(exe, user, group)
	}
	return LaunchDaemonPlist(exe)
}

func runLogName(opts Options) string {
	if opts.Kind == KindRelay {
		return "relay.log"
	}
	return "broker.log"
}

func configFilePath(opts Options) string {
	if opts.Level == LevelSystem {
		return systemConfigPath
	}
	return filepath.Join(opts.Home, ".peers", "config.yaml")
}

func auditLogPath(opts Options) string {
	if opts.Level == LevelSystem {
		return filepath.Join(systemLogDir, "audit.log")
	}
	return filepath.Join(opts.Home, ".peers", "state", "audit.log")
}

func createConfig(opts Options, res *Result, adminGID int) error {
	fileMode := fs.FileMode(0o600)
	if opts.Level == LevelSystem {
		fileMode = 0o660
	}
	return createConfigWith(opts, res, adminGID, fileMode, func(path string) (*os.File, error) {
		return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fileMode)
	})
}

func createConfigWith(opts Options, res *Result, adminGID int, fileMode fs.FileMode, open func(string) (*os.File, error)) error {
	path := configFilePath(opts)
	res.ConfigPath = path

	dirMode := fs.FileMode(0o755)
	if opts.Level != LevelSystem {
		dirMode = 0o700
	}
	if err := os.MkdirAll(rooted(opts, filepath.Dir(path)), dirMode); err != nil {
		return fmt.Errorf("cannot create the configuration directory: %w", err)
	}

	fsPath := rooted(opts, path)
	f, err := open(fsPath)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			res.ConfigNew = false
			return nil
		}
		return fmt.Errorf("cannot create the configuration file: %w", err)
	}
	// A file this run created is removed when a later step fails, so the next
	// install does not mistake a partial file for an existing configuration.
	removePartial := func() {
		_ = os.Remove(fsPath)
	}
	mode := config.ModeUser
	if opts.Level == LevelSystem {
		mode = config.ModeSystem
	}
	if _, err := f.Write(config.Template(mode)); err != nil {
		_ = f.Close()
		removePartial()
		return fmt.Errorf("cannot write the configuration file %s: %w", path, err)
	}
	if opts.Level == LevelSystem {
		if err := setConfigOwner(opts, fsPath, adminGID); err != nil {
			_ = f.Close()
			removePartial()
			return fmt.Errorf("cannot set the owner of the configuration file: %w", err)
		}
	}
	if err := setConfigMode(opts, fsPath, fileMode); err != nil {
		_ = f.Close()
		removePartial()
		return fmt.Errorf("cannot set the mode of the configuration file: %w", err)
	}
	if err := f.Close(); err != nil {
		removePartial()
		return fmt.Errorf("cannot close the configuration file: %w", err)
	}
	res.ConfigNew = true
	return nil
}

// setConfigOwner makes the system configuration file root-owned and gives it
// the administration group. A test that roots the filesystem and supplies no
// Chown cannot change ownership without root, so the step is skipped there.
func setConfigOwner(opts Options, path string, gid int) error {
	if opts.Chown != nil {
		return opts.Chown(path, 0, gid)
	}
	if opts.Root != "" {
		return nil
	}
	return os.Chown(path, 0, gid)
}

func setConfigMode(opts Options, path string, mode fs.FileMode) error {
	if opts.Chmod != nil {
		return opts.Chmod(path, mode)
	}
	return os.Chmod(path, mode)
}

func runSystemctl(opts Options, res *Result) error {
	name := DefinitionName(opts)
	for _, args := range [][]string{{"daemon-reload"}, {"enable", name}, {"restart", name}} {
		if err := runSystemctlCommand(opts, res, args...); err != nil {
			return err
		}
	}
	return nil
}

func runSystemctlCommand(opts Options, res *Result, args ...string) error {
	argv := systemdArgs(opts, args...)
	cmdline := strings.Join(append([]string{"systemctl"}, argv...), " ")
	res.Commands = append(res.Commands, cmdline)
	out, err := opts.Run("systemctl", argv...)
	if err != nil {
		return commandError("cannot run "+cmdline, out, err)
	}
	return nil
}

func checkTempBinary(opts Options) error {
	if opts.TempDir == "" {
		return nil
	}
	rel, err := filepath.Rel(opts.TempDir, opts.Exe)
	if err != nil {
		return nil
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil
	}
	return fmt.Errorf("cannot install a service for %q: it is inside the temporary directory %q", opts.Exe, opts.TempDir)
}

func writeFileAtomic(path, content string, mode fs.FileMode) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".peers-install-*")
	if err != nil {
		return fmt.Errorf("cannot create a temporary file in %s: %w", dir, err)
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }()
	if err := f.Chmod(mode); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot set the mode of %s: %w", tmp, err)
	}
	if _, err := f.WriteString(content); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot write %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("cannot close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("cannot install %s: %w", path, err)
	}
	return nil
}
