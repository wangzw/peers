package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

func installRelay(opts Options, domain string, installStart time.Time) (Result, error) {
	var res Result
	if err := opts.Relay.installHooksError(); err != nil {
		return res, fmt.Errorf("cannot install the relay service: %w", err)
	}
	var account *RelayAccount
	if opts.Level == LevelSystem {
		// The account comes first, so a failure creates no file and leaves no
		// partial installation. Each creation is recorded as it succeeds.
		relayAccount, err := EnsureRelayAccount(context.Background(), opts)
		if err != nil {
			return res, fmt.Errorf("cannot install the relay service: %w", err)
		}
		account = &relayAccount
	}

	paths := opts.Relay.Paths(opts.EUID)
	res.ConfigPath = paths.ConfigFile
	res.UsersPath = paths.UsersFile

	if err := createRelayFiles(opts, paths, account, &res); err != nil {
		return res, err
	}

	addressSet, err := relayAddressSet(opts, paths.ConfigFile)
	if err != nil {
		return res, err
	}
	// A relay installed without relay.address serves nothing, so its listen
	// address is neither read nor probed: a file the version 2 rules refuse
	// would otherwise fail a reinstall that registers the relay disabled.
	addr := ""
	if addressSet {
		if addr, err = relayListenAddress(opts, paths.ConfigFile); err != nil {
			return res, err
		}
	}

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

	check, err := precheckRelayListen(opts, domain, addr, paths.ConfigFile, &res)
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

	if !addressSet {
		return finishRelayDisabled(opts, domain, check, &res, plistExisted, unit)
	}

	var replaced bool
	switch opts.GOOS {
	case "linux":
		err = runSystemctl(opts, &res)
	case "darwin":
		replaced, err = runLaunchctl(opts, domain, unit, plistExisted, check, &res)
	}
	if err != nil {
		if opts.GOOS == "darwin" {
			return res, err
		}
		return res, abandonInstall(opts, domain, &res, check.stopped, err)
	}
	state, err := waitReady(opts, domain, installStart)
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
	return res, checkDegraded(state)
}

func createRelayFiles(opts Options, paths RelayPaths, account *RelayAccount, res *Result) error {
	configDirMode := fs.FileMode(0o700)
	if opts.Level == LevelSystem {
		configDirMode = 0o755
	}
	if err := os.MkdirAll(rooted(opts, filepath.Dir(paths.ConfigFile)), configDirMode); err != nil {
		return fmt.Errorf("cannot create the relay configuration directory: %w", err)
	}
	if err := os.MkdirAll(rooted(opts, filepath.Dir(paths.DataDir)), 0o700); err != nil {
		return fmt.Errorf("cannot create the relay data directory: %w", err)
	}

	var err error
	if res.ConfigNew, err = createRelayFile(opts, paths.ConfigFile, opts.Relay.ConfigTemplate()); err != nil {
		return err
	}
	if opts.Level == LevelSystem {
		if err := adoptRelayFilePermissions(opts, paths.ConfigFile, account, res.ConfigNew); err != nil {
			return err
		}
	}
	if res.UsersNew, err = createRelayFile(opts, paths.UsersFile, opts.Relay.UsersTemplate()); err != nil {
		return err
	}
	if opts.Level == LevelSystem {
		if err := adoptRelayFilePermissions(opts, paths.UsersFile, account, res.UsersNew); err != nil {
			return err
		}
	}
	if err := createRelayDataDir(opts, paths.DataDir, account); err != nil {
		return err
	}
	if opts.Level == LevelSystem {
		if err := createRelayRuntimeDir(opts, account); err != nil {
			return err
		}
		if err := createRelayRunLog(opts, account); err != nil {
			return err
		}
	}
	return nil
}

// adoptRelayFilePermissions gives a system-level relay file the relay group and
// mode 0640 when this run created it or when it is root's with mode 0600. Any
// other state is left to the relay's own owner and mode check.
func adoptRelayFilePermissions(opts Options, path string, account *RelayAccount, created bool) error {
	fsPath := rooted(opts, path)
	if !created {
		uid, mode, err := relayFileOwner(opts, fsPath)
		if err != nil {
			return fmt.Errorf("cannot inspect %s: %w", path, err)
		}
		if uid != 0 || mode.Perm() != 0o600 {
			return nil
		}
	}
	if err := setRelayOwner(opts, fsPath, 0, int(account.GID)); err != nil {
		return fmt.Errorf("cannot set the group of %s: %w", path, err)
	}
	if err := setRelayMode(opts, fsPath, 0o640); err != nil {
		return fmt.Errorf("cannot set the mode of %s: %w", path, err)
	}
	return nil
}

// relayFileOwner reports the owner and permission bits of path, not following
// symbolic links.
func relayFileOwner(opts Options, fsPath string) (uint32, fs.FileMode, error) {
	if opts.Owner != nil {
		return opts.Owner(fsPath)
	}
	info, err := os.Lstat(fsPath)
	if err != nil {
		return 0, 0, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, fmt.Errorf("no owner information for %s", fsPath)
	}
	return st.Uid, info.Mode(), nil
}

func setRelayOwner(opts Options, path string, uid, gid int) error {
	if opts.Chown != nil {
		return opts.Chown(path, uid, gid)
	}
	if opts.Root != "" {
		// A test that roots the filesystem and supplies no Chown cannot change
		// ownership.
		return nil
	}
	return os.Chown(path, uid, gid)
}

func setRelayMode(opts Options, path string, mode fs.FileMode) error {
	if opts.Chmod != nil {
		return opts.Chmod(path, mode)
	}
	return os.Chmod(path, mode)
}

// relayRuntimeDirPath is the system-level relay's runtime directory.
func relayRuntimeDirPath(opts Options) string {
	if opts.GOOS == "darwin" {
		return "/var/lib/peers-relay/run"
	}
	return "/run/peers-relay"
}

// createRelayRuntimeDir creates the relay's runtime directory with the relay
// account's ownership and mode 0700.
func createRelayRuntimeDir(opts Options, account *RelayAccount) error {
	path := relayRuntimeDirPath(opts)
	fsPath := rooted(opts, path)
	// The directory lies in a directory the relay account owns, so a
	// compromised relay can replace it with a symbolic link. Refuse a link and
	// act on the opened directory, never on a path that may change between the
	// link check and the ownership change.
	info, err := os.Lstat(fsPath)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("cannot use %s as the relay runtime directory: it is not a directory", path)
		}
	case errors.Is(err, fs.ErrNotExist):
		if err := os.MkdirAll(fsPath, 0o700); err != nil {
			return fmt.Errorf("cannot create the relay runtime directory %s: %w", path, err)
		}
	default:
		return fmt.Errorf("cannot inspect the relay runtime directory %s: %w", path, err)
	}
	dir, err := os.OpenFile(fsPath, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return fmt.Errorf("cannot open the relay runtime directory %s: %w", path, err)
	}
	defer func() { _ = dir.Close() }()
	if opts.Chmod != nil || opts.Chown != nil || opts.Root != "" {
		if err := setRelayMode(opts, fsPath, 0o700); err != nil {
			return fmt.Errorf("cannot set the mode of the relay runtime directory %s: %w", path, err)
		}
		if err := setRelayOwner(opts, fsPath, int(account.UID), int(account.GID)); err != nil {
			return fmt.Errorf("cannot set the owner of the relay runtime directory %s: %w", path, err)
		}
		return nil
	}
	if err := dir.Chmod(0o700); err != nil {
		return fmt.Errorf("cannot set the mode of the relay runtime directory %s: %w", path, err)
	}
	if err := dir.Chown(int(account.UID), int(account.GID)); err != nil {
		return fmt.Errorf("cannot set the owner of the relay runtime directory %s: %w", path, err)
	}
	return nil
}

// createRelayRunLog creates the macOS run log with the relay account's
// ownership and mode 0600. Other platforms log to the journal.
func createRelayRunLog(opts Options, account *RelayAccount) error {
	if opts.GOOS != "darwin" {
		return nil
	}
	dir := rooted(opts, relayLogDir)
	info, err := os.Lstat(dir)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("cannot use %s as the relay log directory: it is not a directory", relayLogDir)
		}
	case errors.Is(err, fs.ErrNotExist):
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("cannot create the relay log directory %s: %w", relayLogDir, err)
		}
	default:
		return fmt.Errorf("cannot inspect the relay log directory %s: %w", relayLogDir, err)
	}
	if err := setRelayMode(opts, dir, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of the relay log directory %s: %w", relayLogDir, err)
	}
	if err := setRelayOwner(opts, dir, int(account.UID), int(account.GID)); err != nil {
		return fmt.Errorf("cannot set the owner of the relay log directory %s: %w", relayLogDir, err)
	}
	path := filepath.Join(relayLogDir, "relay.log")
	fsPath := rooted(opts, path)
	// The directory lies in a directory the relay account owns, so a
	// compromised relay can replace the log with a symbolic link. Refuse a
	// link, open nothing but a regular file, and act on the opened file, never
	// on a path that may change between the link check and the ownership
	// change.
	f, err := os.OpenFile(fsPath, os.O_CREATE|os.O_WRONLY|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("cannot create the relay run log %s: %w", path, err)
	}
	info, err = f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot inspect the relay run log %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return fmt.Errorf("cannot use %s as the relay run log: it is not a regular file", path)
	}
	if opts.Chmod != nil || opts.Chown != nil || opts.Root != "" {
		if err := setRelayMode(opts, fsPath, 0o600); err != nil {
			_ = f.Close()
			return fmt.Errorf("cannot set the mode of the relay run log %s: %w", path, err)
		}
		if err := setRelayOwner(opts, fsPath, int(account.UID), int(account.GID)); err != nil {
			_ = f.Close()
			return fmt.Errorf("cannot set the owner of the relay run log %s: %w", path, err)
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("cannot close the relay run log %s: %w", path, err)
		}
		return nil
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot set the mode of the relay run log %s: %w", path, err)
	}
	if err := f.Chown(int(account.UID), int(account.GID)); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot set the owner of the relay run log %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("cannot close the relay run log %s: %w", path, err)
	}
	return nil
}

func createRelayFile(opts Options, path string, content []byte) (bool, error) {
	fsPath := rooted(opts, path)
	f, err := os.OpenFile(fsPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return false, nil
		}
		return false, fmt.Errorf("cannot create %s: %w", path, err)
	}
	removePartial := func() { _ = os.Remove(fsPath) }
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		removePartial()
		return false, fmt.Errorf("cannot set the mode of %s: %w", path, err)
	}
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		removePartial()
		return false, fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		removePartial()
		return false, fmt.Errorf("cannot close %s: %w", path, err)
	}
	return true, nil
}

func createRelayDataDir(opts Options, path string, account *RelayAccount) error {
	fsPath := rooted(opts, path)
	info, err := os.Lstat(fsPath)
	switch {
	case err == nil:
		// User-level installation leaves an existing data directory as it is.
		if opts.Level != LevelSystem {
			return nil
		}
		// A system-level existing path is adopted only when it is a directory:
		// a symbolic link or a file is refused so its target is never changed.
		if !info.IsDir() {
			return fmt.Errorf("cannot use %s as the relay data directory: it is not a directory", path)
		}
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("cannot inspect the relay data directory %s: %w", path, err)
	default:
		if err := os.Mkdir(fsPath, 0o700); err != nil {
			return fmt.Errorf("cannot create the relay data directory %s: %w", path, err)
		}
	}
	if err := setRelayMode(opts, fsPath, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of the relay data directory %s: %w", path, err)
	}
	if opts.Level == LevelSystem {
		if err := setRelayOwner(opts, fsPath, int(account.UID), int(account.GID)); err != nil {
			return fmt.Errorf("cannot set the owner of the relay data directory %s: %w", path, err)
		}
	}
	return nil
}

func relayConfigFilePath(opts Options) string {
	if opts.Relay.Paths == nil {
		return ""
	}
	return opts.Relay.Paths(opts.EUID).ConfigFile
}

func relayAddressSet(opts Options, path string) (bool, error) {
	if opts.Relay.AddressSet == nil {
		return false, errors.New("cannot read relay.address: the AddressSet relay hook is not set")
	}
	set, err := opts.Relay.AddressSet(rooted(opts, path))
	if err != nil {
		return false, fmt.Errorf("cannot read relay.address from %s: %w", path, err)
	}
	return set, nil
}

func relayListenAddress(opts Options, path string) (string, error) {
	if opts.Relay.Listen == nil {
		return "", errors.New("cannot read relay.listen: the Listen relay hook is not set")
	}
	addr, err := opts.Relay.Listen(rooted(opts, path))
	if err != nil {
		return "", fmt.Errorf("cannot read relay.listen from %s: %w", path, err)
	}
	return addr, nil
}

func precheckRelayListen(opts Options, domain, addr, configPath string, res *Result) (listenCheck, error) {
	if addr == "" {
		return listenCheck{}, nil
	}
	probe := listenProbe(opts)
	err := probe(addr)
	if err == nil {
		return listenCheck{addr: addr}, nil
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		return listenCheck{}, relayListenError(opts, configPath, addr, err)
	}
	if !relayOwnsOccupiedAddress(opts, domain, addr) {
		return listenCheck{}, relayListenError(opts, configPath, addr, err)
	}

	check := listenCheck{addr: addr, occupied: true}
	if opts.GOOS != "linux" {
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
		return listenCheck{}, abandonInstall(opts, domain, res, true, relayListenError(opts, configPath, addr, err))
	}
	check.stopped = true
	return check, nil
}

func relayOwnsOccupiedAddress(opts Options, domain, addr string) bool {
	servicePID, managed := serviceMainPID(opts, domain)
	if !managed {
		return false
	}
	for _, occupant := range findListenOccupant(opts, addr) {
		if occupant.pid == servicePID {
			return true
		}
	}
	return false
}

// lowPortRemedy is the remedy a user-level relay gets when it cannot bind a
// listen port below 1024 for lack of privilege.
const lowPortRemedy = "a user-level relay cannot bind a port below 1024: install the relay service with sudo, or name a port of 1024 or above in relay.address or relay.listen"

func relayListenError(opts Options, path, addr string, err error) error {
	if lowPortBindFailure(opts.Level, addr, err) {
		return fmt.Errorf("cannot bind relay.listen %q from %s: %w; %s, and run service install --relay again", addr, path, err, lowPortRemedy)
	}
	advice := "change relay.listen to another port and run service install --relay again"
	if errors.Is(err, syscall.EADDRINUSE) {
		msg := fmt.Sprintf("cannot use relay.listen %q from %s: the address is already in use", addr, path)
		if occupants := findListenOccupant(opts, addr); len(occupants) > 0 {
			msg += describeOccupants(occupants)
		}
		return fmt.Errorf("%s; %s", msg, advice)
	}
	return fmt.Errorf("cannot bind relay.listen %q from %s: %w; %s", addr, path, err, advice)
}

// lowPortBindFailure reports whether a user-level relay failed to bind a port
// below 1024 for lack of privilege.
func lowPortBindFailure(level Level, addr string, err error) bool {
	if level != LevelUser {
		return false
	}
	if !errors.Is(err, syscall.EACCES) && !errors.Is(err, syscall.EPERM) {
		return false
	}
	_, port, splitErr := net.SplitHostPort(addr)
	if splitErr != nil {
		return false
	}
	n, atoiErr := strconv.Atoi(port)
	return atoiErr == nil && n > 0 && n < 1024
}

func finishRelayDisabled(opts Options, domain string, check listenCheck, res *Result, plistExisted bool, unit string) (Result, error) {
	switch opts.GOOS {
	case "linux":
		if err := runSystemctlCommand(opts, res, "daemon-reload"); err != nil {
			return *res, abandonInstall(opts, domain, res, check.stopped, err)
		}
		if systemctlReportsInstalled(opts) {
			if err := runSystemctlCommand(opts, res, "disable", "--now", DefinitionName(opts)); err != nil {
				return *res, abandonInstall(opts, domain, res, check.stopped, err)
			}
		}
	case "darwin":
		if launchctlDomainLoaded(opts, domain) {
			if err := bootoutService(opts, domain, res); err != nil {
				return *res, abandonRelayInstall(opts, domain, res, check.stopped, plistExisted, unit, err)
			}
			budget := stopBound(opts)
			if err := waitServiceUnloaded(opts, domain, time.Now().Add(budget), budget, unloadAdvice(opts, domain, "the install")); err != nil {
				return *res, abandonRelayInstall(opts, domain, res, check.stopped, plistExisted, unit, err)
			}
		}
		if err := runLaunchctlCommand(opts, domain, res, "disable"); err != nil {
			return *res, abandonRelayInstall(opts, domain, res, check.stopped, plistExisted, unit, err)
		}
	}
	res.Disabled = true
	res.Domain = domain
	res.Binary = opts.Exe
	res.RunLog = logHint(opts)
	return *res, nil
}

// abandonRelayInstall cleans up a failed relay installation, deleting a plist
// this run created before reporting the cause.
func abandonRelayInstall(opts Options, domain string, res *Result, stopped, plistExisted bool, unit string, cause error) error {
	err := abandonInstall(opts, domain, res, stopped, cause)
	if opts.GOOS != "darwin" || plistExisted || unit == "" {
		return err
	}
	if rmErr := os.Remove(rooted(opts, unit)); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
		return fmt.Errorf("%w; also could not remove %s: %v", err, unit, rmErr)
	}
	res.UnitPath = ""
	return err
}
