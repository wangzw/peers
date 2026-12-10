//go:build peers_testenv

package service

import (
	"os"
	"path/filepath"
)

// init installs the system root hook from PEERS_TEST_SYSTEM_ROOT. The variable
// is read on each use, so a test can move the root after init; an empty value
// leaves the release behaviour.
func init() {
	if root := os.Getenv("PEERS_TEST_SYSTEM_ROOT"); root != "" && !filepath.IsAbs(root) {
		panic("PEERS_TEST_SYSTEM_ROOT must be absolute")
	}
	systemRoot = func() string {
		root := os.Getenv("PEERS_TEST_SYSTEM_ROOT")
		if root == "" {
			return ""
		}
		if !filepath.IsAbs(root) {
			panic("PEERS_TEST_SYSTEM_ROOT must be absolute")
		}
		return root
	}
}
