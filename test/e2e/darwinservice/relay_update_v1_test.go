//go:build e2e_darwin

package darwinservice

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	// relayV1DarwinOldTag and relayV1DarwinOldVersion are the release whose
	// relay speaks relay protocol version 1.
	relayV1DarwinOldTag     = "v0.8.0"
	relayV1DarwinOldVersion = "0.8.0"

	// relayV1DarwinNewVersion is the release this tree builds, served by the fake
	// release source.
	relayV1DarwinNewVersion = "0.9.0"

	// relayV1DarwinBound bounds a wait for the relay to serve, hold and serve
	// again; it covers launchd's restart and the relay's startup.
	relayV1DarwinBound = 60 * time.Second
)

// relayV1DarwinRecord holds the status record fields this test reads.
type relayV1DarwinRecord struct {
	PID              int    `json:"pid"`
	Version          string `json:"version"`
	Listen           string `json:"listen"`
	Address          string `json:"address"`
	ProtocolVersions []int  `json:"protocol_versions"`
}

// TestRelayUpdateOverProtocolV1LaunchAgent checks REQ-update-042 at the user
// level on macOS: an update from 0.8.0 completes over a running relay of relay
// protocol version 1, the LaunchAgent keeps its contents, the relay keeps
// running without serving and its status names what the operator must do, and
// installing the relay again with the version 2 configuration makes it serve
// version 2.
func TestRelayUpdateOverProtocolV1LaunchAgent(t *testing.T) {
	resetRelayService(t)
	resetUserService(t)
	t.Cleanup(func() { resetRelayService(t) })
	t.Cleanup(func() { resetUserService(t) })

	old := copyRelayV1DarwinBinary(t)
	domain := dsutil.UserDomain(t)
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	brokerAddr := dsutil.FreeLoopbackAddr(t)
	relayAddr := dsutil.FreeLoopbackAddr(t)

	dsutil.WriteUserConfig(t, brokerAddr)
	if res := dsutil.Run(t, old, "service", "install"); res.ExitCode != 0 {
		t.Fatalf("0.8.0 service install: exit %d\nstdout:%s\nstderr:%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	waitForPID(t, domain, serviceStartBound)
	waitForUserVersion(t, socket, relayV1DarwinOldVersion)

	// 0.8.0's first installation generates the template and leaves the relay
	// disabled because the template names no certificate; the test then adds the
	// certificate to the generated template and starts the relay with a second
	// installation.
	if res := dsutil.Run(t, old, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("0.8.0 service install --relay: exit %d\nstdout:%s\nstderr:%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	certFile, keyFile, fingerprint := relayV1WriteCertificate(t)
	addRelayCertificateToTemplate(t, certFile, keyFile, relayAddr)
	if res := dsutil.Run(t, old, "service", "install", "--relay"); res.ExitCode != 0 {
		t.Fatalf("0.8.0 service install --relay with a certificate: exit %d\nstdout:%s\nstderr:%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	oldRecord := waitRelayRunning(t, relayV1DarwinOldVersion, fingerprint)
	listen := relayV1DarwinLoopbackAddress(oldRecord.Listen)

	plistBefore := relayV1DarwinSnapshotFile(t, relayAgentPlistPath())
	configBefore := relayV1DarwinSnapshotFile(t, relayConfigPath())
	usersBefore := relayV1DarwinSnapshotFile(t, relayUsersPath())
	dataDirBefore := relayV1DarwinSnapshotDir(t, relayV1DarwinDataDir())

	next := harness.BuildBinaryVersion(t, relayV1DarwinNewVersion, "darwin", runtime.GOARCH, "peers_testenv")
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, relayV1DarwinNewVersion, "darwin", runtime.GOARCH, next))
	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, old, "update", "--yes")
	combined := res.Stdout + res.Stderr
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes: exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"Installed peers " + relayV1DarwinNewVersion + " at " + old + ".",
		"Restarted the user-level Broker service; it runs peers " + relayV1DarwinNewVersion + ".",
		"Restarted the user-level relay service; it runs peers " + relayV1DarwinNewVersion + ".",
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if strings.Contains(combined, "Rolled back") {
		t.Fatalf("the update rolled back over a relay of relay protocol version 1:\n%s", combined)
	}
	if got := binaryVersion(t, old); got != "peers "+relayV1DarwinNewVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayV1DarwinNewVersion)
	}
	waitForUserVersion(t, socket, relayV1DarwinNewVersion)

	record := waitRelayV1DarwinRecord(t, relayV1DarwinNewVersion, "", false)
	if pid := relayPID(domain); pid == 0 {
		t.Errorf("launchd reports no relay pid after the update")
	} else if !dsutil.ProcessAlive(pid) {
		t.Errorf("the relay pid %d is not alive after the update", pid)
	} else if record.PID != pid {
		t.Errorf("the status record names pid %d, launchd pid %d", record.PID, pid)
	}
	if relayDisabled(t, domain) {
		t.Errorf("the update disabled the relay label")
	}
	relayV1DarwinAssertPortClosed(t, listen)
	status := relayServiceStatus(t)
	for _, want := range []string{"not serving", "relay.address", "peers-relay install"} {
		if !strings.Contains(status.Stdout+status.Stderr, want) {
			t.Errorf("the holding relay's status does not contain %q:\n%s", want, status.Stdout+status.Stderr)
		}
	}
	// The level's relay configuration sets no relay.address, so the update
	// rewrites only the relay definition's start command to the link beside the
	// binary; every other byte and the file's owner and mode stay.
	plistAfter := relayV1DarwinSnapshotFile(t, relayAgentPlistPath())
	before, err := dsutil.Plist(plistBefore.data)
	if err != nil {
		t.Fatalf("parsing the relay plist before the update: %v", err)
	}
	after, err := dsutil.Plist(plistAfter.data)
	if err != nil {
		t.Fatalf("parsing the relay plist after the update: %v", err)
	}
	if got, want := fmt.Sprintf("%#v", dsutil.WithoutKeys(after, "ProgramArguments")),
		fmt.Sprintf("%#v", dsutil.WithoutKeys(before, "ProgramArguments")); got != want {
		t.Errorf("the relay plist changed beyond its ProgramArguments across the update\nwant:\n%s\nafter:\n%s", want, got)
	}
	if plistAfter.uid != plistBefore.uid || plistAfter.gid != plistBefore.gid || plistAfter.mode != plistBefore.mode {
		t.Errorf("the relay plist owner:mode changed from %d:%d %#o to %d:%d %#o across the update",
			plistBefore.uid, plistBefore.gid, plistBefore.mode, plistAfter.uid, plistAfter.gid, plistAfter.mode)
	}
	dsutil.AssertProgramArguments(t, relayAgentPlistPath(), plistAfter.data,
		[]string{filepath.Join(filepath.Dir(old), progname.Relay), "run"})
	relayV1DarwinAssertFileUnchanged(t, relayConfigPath(), configBefore)
	relayV1DarwinAssertFileUnchanged(t, relayUsersPath(), usersBefore)
	relayV1DarwinAssertDirUnchanged(t, relayV1DarwinDataDir(), dataDirBefore)

	// The operator's steps: set the version 2 configuration and install the
	// relay again.
	writeRelayV2DarwinConfig(t, relayAddr)
	if res := dsutil.RunProgram(t, old, "peers-relay", "install"); res.ExitCode != 0 {
		t.Fatalf("peers-relay install with the version 2 configuration: exit %d\nstdout:%s\nstderr:%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	record = waitRelayV1DarwinRecord(t, relayV1DarwinNewVersion, relayAddr, true)
	if record.Address != relayAddr {
		t.Errorf("the serving relay's status record names address %q, want %q", record.Address, relayAddr)
	}
	if !relayV1DarwinContains2(record.ProtocolVersions) {
		t.Errorf("the status record names protocol versions %v, want one containing 2", record.ProtocolVersions)
	}
	versions := relayV1DarwinFetchInfo(t, record.Listen)
	if !relayV1DarwinContains2(versions) {
		t.Errorf("GET /v2/info answered with versions %v, want one containing 2", versions)
	}
}

// copyRelayV1DarwinBinary builds release 0.8.0 from its tag for macOS with the
// peers_testenv tag and writes a copy to the account's home, outside the
// temporary directory, which the update replaces.
func copyRelayV1DarwinBinary(t *testing.T) string {
	t.Helper()

	built := harness.ReleaseBinary(t, relayV1DarwinOldTag)
	data, err := os.ReadFile(built)
	if err != nil {
		t.Fatalf("reading %s: %v", built, err)
	}
	dir := filepath.Join(os.Getenv("HOME"), "relay-v1-update-test")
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
	return dst
}

// relayV1WriteCertificate creates a self-signed relay leaf for 127.0.0.1 and
// localhost under a test directory and returns its two paths and SPKI
// fingerprint for the version 1 relay configuration.
func relayV1WriteCertificate(t *testing.T) (certFile, keyFile, fingerprint string) {
	t.Helper()

	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the test certificate authority: %v", err)
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{"127.0.0.1", "localhost"}})
	if err != nil {
		t.Fatalf("issuing the relay certificate: %v", err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "relay-cert.pem")
	keyFile = filepath.Join(dir, "relay-key.pem")
	if err := os.WriteFile(certFile, leaf.CertPEM, 0o600); err != nil {
		t.Fatalf("writing %s: %v", certFile, err)
	}
	if err := os.WriteFile(keyFile, leaf.KeyPEM, 0o600); err != nil {
		t.Fatalf("writing %s: %v", keyFile, err)
	}
	return certFile, keyFile, leaf.Fingerprint
}

// addRelayCertificateToTemplate adds the certificate and key paths and the
// listener to the configuration 0.8.0 generated from its template, keeping the
// file's owner and mode.
func addRelayCertificateToTemplate(t *testing.T, certFile, keyFile, listen string) {
	t.Helper()

	data, err := os.ReadFile(relayConfigPath())
	if err != nil {
		t.Fatalf("reading %s: %v", relayConfigPath(), err)
	}
	const anchor = "relay:\n"
	if strings.Count(string(data), anchor) != 1 {
		t.Fatalf("%s has %d matches of %q, want exactly 1", relayConfigPath(), strings.Count(string(data), anchor), anchor)
	}
	const defaultListen = `  listen: ":17444"`
	if strings.Count(string(data), defaultListen) != 1 {
		t.Fatalf("%s has %d matches of %q, want exactly 1", relayConfigPath(), strings.Count(string(data), defaultListen), defaultListen)
	}
	updated := strings.Replace(string(data), defaultListen, fmt.Sprintf("  listen: %q", listen), 1)
	insert := fmt.Sprintf("relay:\n  tls_cert_file: %q\n  tls_key_file: %q\n", certFile, keyFile)
	updated = strings.Replace(updated, anchor, insert, 1)
	info, err := os.Stat(relayConfigPath())
	if err != nil {
		t.Fatalf("stat %s: %v", relayConfigPath(), err)
	}
	if err := os.WriteFile(relayConfigPath(), []byte(updated), info.Mode().Perm()); err != nil {
		t.Fatalf("writing %s: %v", relayConfigPath(), err)
	}
	if err := os.Chmod(relayConfigPath(), info.Mode().Perm()); err != nil {
		t.Fatalf("chmod %s: %v", relayConfigPath(), err)
	}
}

// relayV1DarwinDataDir is the data directory 0.8.0's installation creates.
func relayV1DarwinDataDir() string {
	return filepath.Join(os.Getenv("HOME"), ".peers", "relay")
}

// relayV1DarwinFile is a file's content and its owner, group and mode.
type relayV1DarwinFile struct {
	data     []byte
	uid, gid uint32
	mode     os.FileMode
}

func relayV1DarwinSnapshotFile(t *testing.T, path string) relayV1DarwinFile {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s carries no owner information", path)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return relayV1DarwinFile{
		data: content,
		uid:  st.Uid,
		gid:  st.Gid,
		mode: info.Mode().Perm(),
	}
}

// relayV1DarwinDir is a directory's owner, group and mode.
type relayV1DarwinDir struct {
	uid, gid uint32
	mode     os.FileMode
}

func relayV1DarwinSnapshotDir(t *testing.T, path string) relayV1DarwinDir {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s carries no owner information", path)
	}
	return relayV1DarwinDir{uid: st.Uid, gid: st.Gid, mode: info.Mode().Perm()}
}

func relayV1DarwinAssertFileUnchanged(t *testing.T, path string, before relayV1DarwinFile) {
	t.Helper()

	after := relayV1DarwinSnapshotFile(t, path)
	if string(after.data) != string(before.data) {
		t.Errorf("%s changed across the update\nbefore:\n%s\nafter:\n%s", path, before.data, after.data)
	}
	if after.uid != before.uid || after.gid != before.gid || after.mode != before.mode {
		t.Errorf("%s owner:mode changed from %d:%d %#o to %d:%d %#o across the update",
			path, before.uid, before.gid, before.mode, after.uid, after.gid, after.mode)
	}
}

func relayV1DarwinAssertDirUnchanged(t *testing.T, path string, before relayV1DarwinDir) {
	t.Helper()

	after := relayV1DarwinSnapshotDir(t, path)
	if after.uid != before.uid || after.gid != before.gid || after.mode != before.mode {
		t.Errorf("%s owner:mode changed from %d:%d %#o to %d:%d %#o across the update",
			path, before.uid, before.gid, before.mode, after.uid, after.gid, after.mode)
	}
}

// relayV1DarwinLoopbackAddress turns the listen address the version 1 relay
// reported into a loopback address one can dial, keeping its port.
func relayV1DarwinLoopbackAddress(listen string) string {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen
	}
	return net.JoinHostPort("127.0.0.1", port)
}

// writeRelayV2DarwinConfig writes the version 2 configuration: relay.address and
// relay.listen name the test's address, the certificate keys are gone.
func writeRelayV2DarwinConfig(t *testing.T, listen string) {
	t.Helper()

	content := fmt.Sprintf(`relay:
  address: %q
  tls: self_signed
  listen: %q
update:
  check: false
  check_interval: 1h
`, listen, listen)
	if err := os.WriteFile(relayConfigPath(), []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", relayConfigPath(), err)
	}
	if err := os.Chmod(relayConfigPath(), 0o600); err != nil {
		t.Fatalf("chmod %s: %v", relayConfigPath(), err)
	}
}

// waitRelayV1DarwinRecord waits until launchd's relay pid is alive and the
// status record names that process and version. address is "" for a holding
// relay, which must report no listen address; otherwise the record must report
// that address and a listen address.
func waitRelayV1DarwinRecord(t *testing.T, version, address string, serving bool) relayV1DarwinRecord {
	t.Helper()

	domain := dsutil.UserDomain(t)
	var record relayV1DarwinRecord
	dsutil.WaitFor(t, relayV1DarwinBound, "the relay status record of peers "+version, func() (bool, string) {
		pid := relayPID(domain)
		if pid == 0 {
			return false, "launchd reports no relay pid"
		}
		if !dsutil.ProcessAlive(pid) {
			return false, fmt.Sprintf("launchd pid %d is not alive", pid)
		}
		data, err := os.ReadFile(relayStatusPath())
		if errors.Is(err, os.ErrNotExist) {
			return false, "no status record"
		}
		if err != nil {
			return false, err.Error()
		}
		if err := json.Unmarshal(data, &record); err != nil {
			return false, fmt.Sprintf("decoding %s: %v", relayStatusPath(), err)
		}
		if record.PID != pid {
			return false, fmt.Sprintf("the status record names pid %d, launchd pid %d", record.PID, pid)
		}
		if record.Version != version {
			return false, "the status record names version " + record.Version
		}
		if serving {
			if record.Listen == "" {
				return false, "the relay reports no listen address"
			}
			if record.Address != address {
				return false, "the status record names address " + record.Address
			}
		} else if record.Listen != "" {
			return false, "the relay listens on " + record.Listen
		}
		return true, ""
	})
	return record
}

// relayV1DarwinAssertPortClosed checks that nothing accepts a connection on
// listen, so a holding relay serves nothing.
func relayV1DarwinAssertPortClosed(t *testing.T, listen string) {
	t.Helper()

	conn, err := net.DialTimeout("tcp", listen, time.Second)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("the holding relay still accepts connections on %s", listen)
	}
}

func relayV1DarwinContains2(values []int) bool {
	for _, value := range values {
		if value == 2 {
			return true
		}
	}
	return false
}

func relayV1DarwinFetchInfo(t *testing.T, listen string) []int {
	t.Helper()

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, //nolint:gosec // the relay's self-signed certificate is made for this test
				NextProtos:         []string{"http/1.1"},
			},
		},
	}
	resp, err := client.Get("https://" + listen + "/v2/info")
	if err != nil {
		t.Fatalf("GET https://%s/v2/info: %v", listen, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		t.Fatalf("reading the /v2/info answer: %v", err)
	}
	var info struct {
		Versions []int `json:"versions"`
	}
	if err := json.Unmarshal(data, &info); err != nil {
		t.Fatalf("decoding the /v2/info answer %q: %v", data, err)
	}
	return info.Versions
}
