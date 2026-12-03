// Package relay is the relay service the peers binary runs as
// `peers service run --relay`: it joins two authenticated Brokers and copies
// bytes between them, so two Brokers that cannot reach each other can still
// pair and keep a relayed link. It hosts no agents, holds no peer table and
// trusts neither Broker.
package relay

import (
	"path/filepath"
	"runtime"
)

// Level is the service level of a relay: one account's or the host's.
type Level int

const (
	// LevelUser is the relay service of one account.
	LevelUser Level = iota
	// LevelSystem is the relay service of the host, run as root.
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

// PathsFor returns the files of the relay service at the level the effective
// uid selects: system for root, otherwise the account's user level. The user
// level places the configuration file, users and keys file and data directory
// under home and the runtime files under runtimeDir. The system level uses
// fixed paths and ignores home and runtimeDir.
func PathsFor(euid int, home, runtimeDir string) Paths {
	if euid == 0 {
		root := "/run/peers"
		if goos == "darwin" {
			root = "/var/run/peers"
		}
		return Paths{
			Level:      LevelSystem,
			ConfigFile: "/etc/peers/relay.yaml",
			UsersFile:  "/etc/peers/relay-users.yaml",
			DataDir:    "/var/lib/peers/relay",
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
