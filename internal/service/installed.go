package service

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// Installed reports whether opts' level has a service: its unit file or plist
// exists, or the service manager still has it enabled or loaded. It never
// changes anything. An error means the platform is unsupported or the unit
// file or plist could not be inspected; a failing service-manager query counts
// as not enabled or loaded.
func Installed(opts Options) (bool, error) {
	if err := checkPlatform(opts, "check for an installed service"); err != nil {
		return false, err
	}

	path, err := unitPath(opts)
	if err != nil {
		return false, err
	}
	fileExists, err := serviceFileExists(opts, path)
	if err != nil {
		return false, err
	}
	if fileExists {
		return true, nil
	}

	switch opts.GOOS {
	case "linux":
		if !systemManagerVisible(opts.Level) {
			return false, nil
		}
		return systemctlReportsInstalled(opts), nil
	case "darwin":
		if !systemManagerVisible(opts.Level) {
			return false, nil
		}
		return launchctlDomainLoaded(opts, serviceDomain(opts.Level == LevelSystem, opts.UID)), nil
	}
	return false, nil
}

// systemManagerVisible reports whether the service manager a level's unit would
// be registered with is the host's own. A peers_testenv build that resolves the
// system level under a test root reads a tree no service manager owns, so the
// host's manager says nothing about it.
func systemManagerVisible(level Level) bool {
	return level != LevelSystem || systemRoot() == ""
}

func serviceFileExists(opts Options, path string) (bool, error) {
	_, statErr := os.Lstat(rooted(opts, path))
	if statErr == nil {
		return true, nil
	}
	if errors.Is(statErr, fs.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("cannot inspect %s: %w", path, statErr)
}

func systemctlReportsInstalled(opts Options) bool {
	name := DefinitionName(opts)
	for _, args := range [][]string{
		{"is-enabled", name},
		{"is-active", "--quiet", name},
	} {
		if _, err := opts.Run("systemctl", systemdArgs(opts, args...)...); err == nil {
			return true
		}
	}
	return false
}

func launchctlDomainLoaded(opts Options, domain string) bool {
	_, err := opts.Run("launchctl", "print", domain+"/"+DefinitionName(opts))
	return err == nil
}
