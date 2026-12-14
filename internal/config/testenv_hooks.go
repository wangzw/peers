//go:build peers_testenv

package config

import (
	"os"
	"path/filepath"
	"strconv"
)

func testRuntimeRoot(root string, euid int) string {
	if euid == 0 {
		return filepath.Join(root, "root")
	}
	return filepath.Join(root, strconv.Itoa(euid))
}

// applyTestLogSize reads the audit size unit as KiB when
// PEERS_TEST_LOG_SIZE_KIB is 1, so an end-to-end test rotates an audit file
// quickly; any other value leaves it at MiB as a release build has it.
func applyTestLogSize() {
	if os.Getenv("PEERS_TEST_LOG_SIZE_KIB") == "1" {
		auditSizeUnit = 1 << 10
	}
}

// applyTestAcceptFromMinPrefix reads PEERS_TEST_ACCEPT_FROM_MIN_PREFIX, a number
// from 1 to 11, as the shortest fingerprint prefix a files.accept_from entry may
// hold; any other value leaves 12.
func applyTestAcceptFromMinPrefix() {
	n, err := strconv.Atoi(os.Getenv("PEERS_TEST_ACCEPT_FROM_MIN_PREFIX"))
	if err == nil && n >= 1 && n <= 11 {
		acceptFromMinPrefix = n
		return
	}
	acceptFromMinPrefix = 12
}

// ApplyAcceptFromMinPrefixForTest re-reads PEERS_TEST_ACCEPT_FROM_MIN_PREFIX into
// the shortest fingerprint prefix files.accept_from may hold and returns a
// function that restores the previous minimum. It exists only under the
// peers_testenv tag, so a test outside this package can lower the minimum after
// setting the variable; a release build keeps 12.
func ApplyAcceptFromMinPrefixForTest() (restore func()) {
	old := acceptFromMinPrefix
	applyTestAcceptFromMinPrefix()
	return func() { acceptFromMinPrefix = old }
}

func init() {
	applyTestLogSize()
	applyTestAcceptFromMinPrefix()
	if root := os.Getenv("PEERS_TEST_RUNTIME_ROOT"); root != "" {
		if !filepath.IsAbs(root) {
			panic("PEERS_TEST_RUNTIME_ROOT must be absolute")
		}
		runtimeRoot = func(euid int) string { return testRuntimeRoot(root, euid) }
		runtimeFallbackBase = func(euid int) (string, error) {
			return filepath.Join(root, "fallback", strconv.Itoa(euid)), nil
		}
	}
	if home := os.Getenv("PEERS_TEST_HOME"); home != "" {
		if !filepath.IsAbs(home) {
			panic("PEERS_TEST_HOME must be absolute")
		}
		homeDirSource = func() (string, error) { return home, nil }
	}
	if root := os.Getenv("PEERS_TEST_SYSTEM_ROOT"); root != "" && !filepath.IsAbs(root) {
		panic("PEERS_TEST_SYSTEM_ROOT must be absolute")
	}
	// The variable is read on each resolution, so a test can point the system
	// level at another root after init.
	systemPathRoot = func() string {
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

// SetHomeDirSourceForTest replaces the home directory source for a test and
// returns a function that restores the previous source. It exists only under
// the peers_testenv tag, so tests outside this package can state the account
// database's answer while a release build keeps reading it.
func SetHomeDirSourceForTest(src func() (string, error)) (restore func()) {
	old := homeDirSource
	homeDirSource = src
	return func() { homeDirSource = old }
}
