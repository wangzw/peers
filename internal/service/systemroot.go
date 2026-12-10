package service

import "path/filepath"

// systemRoot returns the filesystem prefix the system level's fixed paths
// resolve under; empty means the paths themselves. Only the peers_testenv build
// sets it, from PEERS_TEST_SYSTEM_ROOT, so a local test host sees no system
// installation of the developer's.
var systemRoot = func() string { return "" }

// systemPath prefixes an absolute system path with the root the test build
// names; a release build returns the path unchanged.
func systemPath(path string) string {
	if root := systemRoot(); root != "" {
		return filepath.Join(root, path)
	}
	return path
}
