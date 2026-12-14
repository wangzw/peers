package node

import (
	"fmt"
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

// ProcessEnv is Build for one launched process. When coverage is on (the
// harness put the coverage root in Extra["GOCOVERDIR"]) and the caller does not
// name GOCOVERDIR itself, it creates a fresh directory beneath that root for
// this process and points GOCOVERDIR at it. Go names a counter file after the
// meta-data hash, the pid and the nanosecond, so two processes that share a
// directory can pick the same name; a container reuses pids across a restart,
// and two such runs writing one directory can interleave into a corrupt
// counter file. A directory per process removes that, and coverreport recurses
// into the directories beneath an input, so the per-process directories merge
// like any other coverage data.
//
// A caller that names GOCOVERDIR in more keeps it, so a test can pin a
// directory or turn coverage off for one process; when no root is set the
// process gets no GOCOVERDIR and writes no coverage. When a root is set but the
// directory cannot be created, ProcessEnv returns an error rather than fall
// back to the shared root: two processes sharing a root is the collision this
// guards against, so the caller must fail the launch instead.
func (e BaseEnv) ProcessEnv(more map[string]string) ([]string, error) {
	if _, explicit := more["GOCOVERDIR"]; explicit {
		return e.Build(more), nil
	}
	root := e.Extra["GOCOVERDIR"]
	if root == "" {
		return e.Build(more), nil
	}
	dir, err := ProcessCoverDir(root)
	if err != nil {
		return nil, fmt.Errorf("creating a per-process coverage directory beneath %s: %w", root, err)
	}
	merged := make(map[string]string, len(more)+1)
	for name, value := range more {
		merged[name] = value
	}
	merged["GOCOVERDIR"] = dir
	return e.Build(merged), nil
}

// ProcessCoverDir returns a fresh directory beneath root for one process. The
// directory is world-writable so a child running as another account in a
// container can write it and the host account that merges the data can read
// it; the round's cleanup removes group and other write afterwards.
func ProcessCoverDir(root string) (string, error) {
	dir, err := os.MkdirTemp(root, "proc-")
	if err != nil {
		return "", err
	}
	if err := os.Chmod(dir, 0o777); err != nil {
		return "", err
	}
	return dir, nil
}
