//go:build e2e_darwin

package darwinservice

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// The releases the REQ-update-044 scenario installs and serves: 0.10.0
	// predates the program names, and the new release creates the links.
	updateFrom0100DarwinOldTag     = "v0.10.0"
	updateFrom0100DarwinOldVersion = "0.10.0"
	updateFrom0100DarwinNewVersion = "0.11.0"

	// updateFrom0100DarwinListen is the user relay's address.
	updateFrom0100DarwinListen = "127.0.0.1:17444"
)

// TestREQUpdate044_UpdateFrom0100LaunchAgent checks REQ-update-044 at the user
// level on macOS: an update from 0.10.0 creates both program-name links beside
// the binary as relative symbolic links, both LaunchAgents start their program
// through its link, and both services run the new release.
func TestREQUpdate044_UpdateFrom0100LaunchAgent(t *testing.T) {
	resetUserService(t)
	resetRelayService(t)
	t.Cleanup(func() { resetRelayService(t) })
	t.Cleanup(func() { resetUserService(t) })

	old := copyUpdateFrom0100DarwinBinary(t)
	dir := filepath.Dir(old)
	brokerLink := filepath.Join(dir, progname.Broker)
	relayLink := filepath.Join(dir, progname.Relay)
	for _, link := range []string{brokerLink, relayLink} {
		if err := os.Remove(link); err != nil && !os.IsNotExist(err) {
			t.Fatalf("removing %s: %v", link, err)
		}
	}
	t.Cleanup(func() {
		for _, path := range []string{brokerLink, relayLink, old} {
			_ = os.Remove(path)
		}
		_ = os.Remove(dir)
	})

	domain := dsutil.UserDomain(t)
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())

	dsutil.WriteUserConfig(t, "127.0.0.1:"+controlUserPort)
	if res := dsutil.Run(t, old, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("0.10.0 service install: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, domain, serviceStartBound)
	waitForUserVersion(t, socket, updateFrom0100DarwinOldVersion)

	writeUpdateFrom0100DarwinRelayConfig(t)
	if res := dsutil.Run(t, old, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("0.10.0 service install --relay: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitRelayRunning(t, updateFrom0100DarwinOldVersion, "")
	relayBefore := updateReadFile(t, relayAgentPlistPath())

	next := harness.BuildBinaryVersion(t, updateFrom0100DarwinNewVersion, "darwin", runtime.GOARCH, "peers_testenv")
	archive := harness.ReleaseTarGz(t, next)
	asset := harness.ReleaseAssetName(updateFrom0100DarwinNewVersion, "darwin", runtime.GOARCH)
	fake := harness.StartFakeGitHub(t, harness.Release{
		Version:     updateFrom0100DarwinNewVersion,
		ArchiveName: asset,
		Archive:     archive,
		Checksums:   harness.ChecksumLine(asset, archive),
	})

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, old, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + updateFrom0100DarwinNewVersion + " at " + old + ".",
		"Restarted the user-level Broker service; it runs peers " + updateFrom0100DarwinNewVersion + ".",
		"Restarted the user-level relay service; it runs peers " + updateFrom0100DarwinNewVersion + ".",
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if strings.Contains(combined, "Rolled back") {
		t.Fatalf("the update rolled back:\n%s", combined)
	}
	if got := binaryVersion(t, old); got != "peers "+updateFrom0100DarwinNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+updateFrom0100DarwinNewVersion)
	}

	waitForUserVersion(t, socket, updateFrom0100DarwinNewVersion)
	waitRelayRunning(t, updateFrom0100DarwinNewVersion, "")

	base := filepath.Base(old)
	for _, path := range []string{brokerLink, relayLink} {
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatalf("the link %s does not exist: %v", path, err)
		}
		if info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("%s is not a symbolic link", path)
		}
		target, err := os.Readlink(path)
		if err != nil {
			t.Fatalf("reading the link %s: %v", path, err)
		}
		if target != base {
			t.Errorf("%s points at %q, want the relative target %q", path, target, base)
		}
	}

	waitForLaunchdArguments(t, domain, []string{brokerLink, "run", "--allow-degraded"})
	dsutil.WaitForArguments(t, dsutil.LaunchctlPrint, domain, relayServiceLabel,
		"launchd to load the rewritten relay ProgramArguments", []string{relayLink, "run"}, relayV1DarwinBound)

	brokerPlist := filepath.Join(os.Getenv("HOME"), "Library", "LaunchAgents", serviceLabel+".plist")
	dsutil.AssertProgramArguments(t, brokerPlist, []byte(updateReadFile(t, brokerPlist)),
		[]string{brokerLink, "run", "--allow-degraded"})
	relayPlist := relayAgentPlistPath()
	relayAfter := updateReadFile(t, relayPlist)
	dsutil.AssertProgramArguments(t, relayPlist, []byte(relayAfter), []string{relayLink, "run"})
	// The level's relay configuration sets relay.address, so the update renders
	// the definition in the current format. Apart from its start command and
	// the one environment variable the current format adds, the definition is
	// as it was; the plists are compared as trees, so whitespace carries no
	// meaning.
	before, err := dsutil.Plist([]byte(relayBefore))
	if err != nil {
		t.Fatalf("parsing the relay plist before the update: %v", err)
	}
	after, err := dsutil.Plist([]byte(relayAfter))
	if err != nil {
		t.Fatalf("parsing the relay plist after the update: %v", err)
	}
	if got, want := fmt.Sprintf("%#v", dsutil.WithoutEnvironmentEntries(dsutil.WithoutKeys(after, "ProgramArguments"), "PEERS_RUN_LOG")),
		fmt.Sprintf("%#v", dsutil.WithoutEnvironmentEntries(dsutil.WithoutKeys(before, "ProgramArguments"), "PEERS_RUN_LOG")); got != want {
		t.Errorf("the relay plist changed beyond its ProgramArguments and the PEERS_RUN_LOG entry across the update\nwant:\n%s\nafter:\n%s", want, got)
	}
	runLog := dsutil.PlistKeyString(t, relayPlist, []byte(relayAfter), "StandardErrorPath")
	if got := dsutil.PlistKeyString(t, relayPlist, []byte(relayAfter), "PEERS_RUN_LOG"); got != runLog {
		t.Errorf("PEERS_RUN_LOG = %q, want the relay run log %q", got, runLog)
	}
}

// copyUpdateFrom0100DarwinBinary builds 0.10.0 from its tag for macOS with the
// peers_testenv tag and writes a copy to the account's home, outside the
// temporary directory, which the update replaces.
func copyUpdateFrom0100DarwinBinary(t *testing.T) string {
	t.Helper()

	built := harness.ReleaseBinaryFor(t, updateFrom0100DarwinOldTag, "darwin")
	data, err := os.ReadFile(built)
	if err != nil {
		t.Fatalf("reading %s: %v", built, err)
	}
	dir := filepath.Join(os.Getenv("HOME"), "update-from-0100-test")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	dst := filepath.Join(dir, "peers")
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("writing %s: %v", dst, err)
	}
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", dst, err)
	}
	t.Cleanup(func() { _ = os.Remove(dst) })
	return dst
}

// writeUpdateFrom0100DarwinRelayConfig writes the relay configuration that
// makes 0.10.0's relay serve at the test's address.
func writeUpdateFrom0100DarwinRelayConfig(t *testing.T) {
	t.Helper()

	content := fmt.Sprintf(`relay:
  address: %q
  tls: self_signed
  listen: %q
update:
  check: false
  check_interval: 1h
`, updateFrom0100DarwinListen, updateFrom0100DarwinListen)
	if err := os.WriteFile(relayConfigPath(), []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", relayConfigPath(), err)
	}
	if err := os.Chmod(relayConfigPath(), 0o600); err != nil {
		t.Fatalf("chmod %s: %v", relayConfigPath(), err)
	}
}
