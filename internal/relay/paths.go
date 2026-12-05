// Package relay is the relay service the peers binary runs as
// `peers service run --relay`: it joins two authenticated Brokers and copies
// bytes between them, so two Brokers that cannot reach each other can still
// pair and keep a relayed link. It hosts no agents, holds no peer table and
// trusts neither Broker.
package relay

import (
	"errors"
	"path/filepath"
	"runtime"

	"github.com/wangzw/peers/internal/accountdb"
)

// Level is the service level of a relay: one account's or the host's.
type Level int

const (
	// LevelUser is the relay service of one account.
	LevelUser Level = iota
	// LevelSystem is the relay service of the host, run as the relay account.
	LevelSystem
)

// Paths are the files and directories of a relay service.
type Paths struct {
	// Level is LevelUser or LevelSystem.
	Level Level
	// ConfigFile is the relay's configuration file.
	ConfigFile string
	// UsersFile is the relay users and keys file.
	UsersFile string
	// DataDir is the relay's data directory.
	DataDir string
	// LockFile is the file whose lock keeps a second relay of the level from
	// running.
	LockFile string
	// StatusFile is the status record file.
	StatusFile string
}

// goos is a seam tests replace to exercise both spellings of the system
// runtime directory; production code never replaces it.
var goos = runtime.GOOS

// v1SystemDirOverride, when a test sets it, replaces the runtime directory a
// relay of relay protocol version 1 used. Production code never sets it.
var v1SystemDirOverride string

// v1SystemDir returns the runtime directory a relay of relay protocol version 1
// used, and one holding as root writes at. It is separate from PathsFor so that
// the system paths a relay account uses do not move the version 1 ones.
func v1SystemDir() string {
	if v1SystemDirOverride != "" {
		return v1SystemDirOverride
	}
	if goos == "darwin" {
		return "/var/run/peers"
	}
	return "/run/peers"
}

// v1SystemLockFile returns the lock path a relay of relay protocol version 1
// used, and one holding as root uses.
func v1SystemLockFile() string {
	return filepath.Join(v1SystemDir(), "relay.lock")
}

// V1SystemStatusFile returns the status record path a relay of relay protocol
// version 1, or a relay holding as root, writes at the system level.
func V1SystemStatusFile() string {
	return filepath.Join(v1SystemDir(), "relay-status.json")
}

// Account returns the name of the relay account and of its group: peers-relay
// on Linux, _peers-relay on macOS.
func Account() (user, group string) {
	if goos == "darwin" {
		return "_peers-relay", "_peers-relay"
	}
	return "peers-relay", "peers-relay"
}

// errAccountNotFound reports that the account database has no entry for the
// relay account.
var errAccountNotFound = errors.New("account not found")

// lookupAccount returns the user id of the named account, or
// errAccountNotFound when the account does not exist. Tests replace it.
var lookupAccount = func(name string) (uint32, error) {
	user, err := accountdb.LookupName(name)
	if errors.Is(err, accountdb.ErrNotFound) {
		return 0, errAccountNotFound
	}
	if err != nil {
		return 0, err
	}
	return user.UID, nil
}

// LevelFor returns the relay level of euid: the system level for root and for
// the relay account, and the account's user level otherwise. A lookup failure
// other than a missing relay account is returned.
func LevelFor(euid int) (Level, error) {
	if euid == 0 {
		return LevelSystem, nil
	}
	userName, _ := Account()
	uid, err := lookupAccount(userName)
	if errors.Is(err, errAccountNotFound) {
		return LevelUser, nil
	}
	if err != nil {
		return LevelUser, err
	}
	if uid == uint32(euid) {
		return LevelSystem, nil
	}
	return LevelUser, nil
}

// PathsFor returns the files of the relay service at level. The user level
// places the configuration file, users and keys file and data directory under
// home and the runtime files under runtimeDir. The system level uses fixed
// paths and ignores home and runtimeDir.
func PathsFor(level Level, home, runtimeDir string) Paths {
	if level == LevelSystem {
		root := "/run/peers-relay"
		if goos == "darwin" {
			// macOS clears /var/run at boot, and the relay account cannot create
			// a directory there again, so the runtime directory lies in the data
			// directory the account owns.
			root = "/var/lib/peers-relay/run"
		}
		return Paths{
			Level:      LevelSystem,
			ConfigFile: "/etc/peers/relay.yaml",
			UsersFile:  "/etc/peers/relay-users.yaml",
			DataDir:    "/var/lib/peers-relay",
			LockFile:   filepath.Join(root, "relay.lock"),
			StatusFile: filepath.Join(root, "relay-status.json"),
		}
	}
	dataDir := filepath.Join(home, ".peers")
	return Paths{
		Level:      LevelUser,
		ConfigFile: filepath.Join(dataDir, "relay.yaml"),
		UsersFile:  filepath.Join(dataDir, "relay-users.yaml"),
		DataDir:    filepath.Join(dataDir, "relay"),
		LockFile:   filepath.Join(runtimeDir, "relay.lock"),
		StatusFile: filepath.Join(runtimeDir, "relay-status.json"),
	}
}
