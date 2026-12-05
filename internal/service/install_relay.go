package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func installRelay(opts Options, domain string, installStart time.Time) (Result, error) {
	var res Result
	if err := opts.Relay.installHooksError(); err != nil {
		return res, fmt.Errorf("cannot install the relay service: %w", err)
	}
	if opts.Level == LevelSystem {
		// The account comes first, so a failure creates no file and leaves no
		// partial installation. Each creation is recorded as it succeeds.
		if _, err := EnsureRelayAccount(context.Background(), opts); err != nil {
			return res, fmt.Errorf("cannot install the relay service: %w", err)
		}
	}

	paths := opts.Relay.Paths(opts.EUID)
	res.ConfigPath = paths.ConfigFile
	res.UsersPath = paths.UsersFile

	if err := createRelayFiles(opts, paths, &res); err != nil {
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

func createRelayFiles(opts Options, paths RelayPaths, res *Result) error {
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
	if res.UsersNew, err = createRelayFile(opts, paths.UsersFile, opts.Relay.UsersTemplate()); err != nil {
		return err
	}
	return createRelayDataDir(opts, paths.DataDir)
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

func createRelayDataDir(opts Options, path string) error {
	fsPath := rooted(opts, path)
	err := os.Mkdir(fsPath, 0o700)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot create the relay data directory %s: %w", path, err)
	}
	if err := os.Chmod(fsPath, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of the relay data directory %s: %w", path, err)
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

func relayListenError(opts Options, path, addr string, err error) error {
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
