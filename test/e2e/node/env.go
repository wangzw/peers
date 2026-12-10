package node

import (
	"os"
	"sort"
)

// GitCeilingEnv names the variable that stops git from discovering a repository
// above a directory. The gate exports its run directory there, and the
// processes under test get it so a workspace under the run directory is not
// read as part of the checkout.
const GitCeilingEnv = "GIT_CEILING_DIRECTORIES"

// Every Broker the suite starts gets a refill interval far beyond a run, so a
// filled burst sent back to back cannot see a refilled token. It also gets a
// one-second replacement interval instead of the product's 60: a hop spends at
// most one replacement interval, so the value must stay far below discBound(2)
// and dadAddressChangeBound (TestDiscoveryRevokeWithin60s and
// TestCardFollowsAddressChange).
//
// Only a build carrying the peers_testenv tag reads the variables; a release
// build ignores them.
const (
	testInboundLimitIntervalEnv     = "PEERS_TEST_INBOUND_LIMIT_INTERVAL"
	testInboundLimitInterval        = "1h"
	testDirectoryReplaceIntervalEnv = "PEERS_TEST_DIRECTORY_REPLACE_INTERVAL"
	testDirectoryReplaceInterval    = "1s"
)

// TrustDir is the directory a node trusts in addition to its system bundle. It
// reaches every child process as SSL_CERT_DIR, so a test can install an
// authority without writing the system certificate store. It sits inside the
// node's control directory mount, so on a container node it lives in that
// run's control directory on the host, which the harness removes when the run
// ends; a host-local node has no such mount and blanks SSL_CERT_DIR.
const TrustDir = "/ctl/trust"

// NetDirEnv names the directory whose files hold the network view a
// peers_testenv Broker reads instead of the kernel's routes and addresses.
// e2e-node serve puts it into every child's environment.
const NetDirEnv = "PEERS_TEST_NET_DIR"

// BaseEnv is the complete environment of every child process. Nothing is
// inherited from os.Environ, so a test run from inside a Claude Code session
// cannot pass that session's variables to the processes under test. The one
// exception is GIT_CEILING_DIRECTORIES: the gate exports its run directory
// there, and a workspace under it must not be discovered as part of the
// checkout.
type BaseEnv struct {
	// Home becomes HOME.
	Home string
	// Path becomes PATH.
	Path string
	// Extra adds variables, for example PEERS_TEST_RUNTIME_ROOT.
	Extra map[string]string
}

// Build returns the environment as NAME=value strings, sorted by name. LANG is
// always C.UTF-8. A value of "" in more removes the variable, so a caller can
// drop one of the defaults or an extra.
func (e BaseEnv) Build(more map[string]string) []string {
	values := map[string]string{
		"HOME":                          e.Home,
		"PATH":                          e.Path,
		"LANG":                          "C.UTF-8",
		"SSL_CERT_DIR":                  TrustDir,
		testInboundLimitIntervalEnv:     testInboundLimitInterval,
		testDirectoryReplaceIntervalEnv: testDirectoryReplaceInterval,
	}
	if ceiling := os.Getenv(GitCeilingEnv); ceiling != "" {
		values[GitCeilingEnv] = ceiling
	}
	for name, value := range e.Extra {
		setEnv(values, name, value)
	}
	for name, value := range more {
		setEnv(values, name, value)
	}

	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)

	env := make([]string, 0, len(names))
	for _, name := range names {
		env = append(env, name+"="+values[name])
	}
	return env
}

func setEnv(values map[string]string, name, value string) {
	if value == "" {
		delete(values, name)
		return
	}
	values[name] = value
}
