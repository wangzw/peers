package config

import "path/filepath"

// systemPathRoot returns the directory the system level resolves its fixed
// paths under; empty means the absolute paths themselves. Only the peers_testenv
// build sets it, from PEERS_TEST_SYSTEM_ROOT, so a local test host reads no
// system installation of the developer's.
var systemPathRoot = func() string { return "" }

// fixedSystemPaths returns the system level's configuration file, relay entries
// file, data directory, state directory and audit log, under systemPathRoot
// when it names one. The runtime directory is not part of the set:
// resolvePaths keeps deciding it by account and filesystem state.
func fixedSystemPaths() PathSet {
	root := systemPathRoot()
	path := func(rel string) string {
		if root == "" {
			return "/" + rel
		}
		return filepath.Join(root, rel)
	}
	dataDir := path("var/lib/peers")
	return PathSet{
		ConfigFile: path("etc/peers/config.yaml"),
		RelaysFile: path("etc/peers/relays.yaml"),
		DataDir:    dataDir,
		StateDir:   filepath.Join(dataDir, "state"),
		AuditLog:   path("var/log/peers/audit.log"),
	}
}
