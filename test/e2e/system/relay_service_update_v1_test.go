//go:build e2e

package e2e

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// relayV1OldTag and relayV1OldVersion are the release whose relay speaks
	// relay protocol version 1.
	relayV1OldTag     = "v0.8.0"
	relayV1OldVersion = "0.8.0"

	// relayV1NewVersion is the release this tree builds, served by the fake
	// release source; relayV1NewerVersion is a newer build the system-level test
	// updates to a second time, exercising the report lookup of a relay holding
	// under a version 1 definition.
	relayV1NewVersion   = "0.9.0"
	relayV1NewerVersion = "0.9.1"

	// relayV1UserListen and relayV1SystemListen are the relays' listen and
	// address values, unique per level so the two tests never share a port.
	relayV1UserListen   = "127.0.0.1:17470"
	relayV1SystemListen = "127.0.0.1:17471"

	relayV1OldArtifact  = "relay-v1-old-" + relayV1OldVersion
	relayV1NewArtifact  = "relay-v1-next-" + relayV1NewVersion + ".tar.gz"
	relayV1NewChecksums = "relay-v1-next-checksums-" + relayV1NewVersion + ".txt"

	relayV1NewerArtifact  = "relay-v1-newer-" + relayV1NewerVersion + ".tar.gz"
	relayV1NewerChecksums = "relay-v1-newer-checksums-" + relayV1NewerVersion + ".txt"

	// relayV1Bound bounds a wait for the old relay to serve, for the new relay
	// to hold and for the reinstalled relay to serve again; it covers a service
	// restart and the relay's startup.
	relayV1Bound = 60 * time.Second
)

// relayV1Files are the files a relay of relay protocol version 1 installed at
// one level. They do not move when the installation of this release gives the
// system-level relay account paths of its own.
type relayV1Files struct {
	Config  string
	Users   string
	DataDir string
	Status  string
	Unit    string
}

func relayV1FilesFor(t *testing.T, account string) relayV1Files {
	t.Helper()

	if account != "root" {
		return relayV1Files(relayFilesFor(t, account))
	}
	return relayV1Files{
		Config:  "/etc/peers/relay.yaml",
		Users:   "/etc/peers/relay-users.yaml",
		DataDir: "/var/lib/peers/relay",
		Status:  relay.V1SystemStatusFile(),
		Unit:    filepath.Join("/etc/systemd/system", relayUnitName),
	}
}

// TestRelayUpdateOverProtocolV1UserLevel checks REQ-update-042 at the user
// level: an update from 0.8.0 completes over a running relay of relay protocol
// version 1, the relay keeps running without serving and its warning names what
// the operator must do, and installing the relay again with the version 2
// configuration makes it serve version 2.
func TestRelayUpdateOverProtocolV1UserLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		relayV1StageOld(t)
		relayV1StageRelease(t, relayV1NewVersion, relayV1NewArtifact, relayV1NewChecksums)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	account := "peer"
	files := relayV1FilesFor(t, account)
	fake := relayV1Fake(t, relayV1NewVersion, relayV1NewArtifact, relayV1NewChecksums)
	target, env := relayV1PrepareUser(t)

	// The relay's configuration sets a value version 2 refuses (relayV1PrepareUser
	// writes relay.max_connections: 256), and its mode becomes one release 0.8.0
	// accepts and the version 2 rules refuse; the update must leave both as they
	// are.
	if err := os.Chmod(files.Config, 0o644); err != nil {
		t.Fatalf("chmod %s: %v", files.Config, err)
	}
	snapshot := relayV1SnapshotOf(t, files)
	// The relay listened on this port before the update; a holding relay must
	// leave it closed.
	listen := relayV1UserListen

	t.Run("the update completes without a rollback", func(t *testing.T) {
		res := relayUpdateRunUserSuccess(t, account, target, fake)
		combined := relayUpdateAssertSuccess(t, res,
			"Installed peers "+relayV1NewVersion+" at "+target+".",
			relayV1RestartedLine("user", "Broker", relayV1NewVersion),
			relayV1RestartedLine("user", "relay", relayV1NewVersion))
		if strings.Contains(combined, "Rolled back") {
			t.Fatalf("the update rolled back over a relay of relay protocol version 1:\n%s", combined)
		}
		if got := updateBinaryVersion(t, target); got != "peers "+relayV1NewVersion {
			t.Fatalf("the installed binary reports %q, want %q", got, "peers "+relayV1NewVersion)
		}
		selfUpdateWaitUserBrokerVersion(t, account, relayV1NewVersion)
	})

	t.Run("the relay keeps running without serving", func(t *testing.T) {
		record := relayV1WaitRecord(t, account, relayV1NewVersion, files.Status, false)
		if record.Listen != "" {
			t.Errorf("the holding relay's status record names listen %q, want none", record.Listen)
		}
		relayV1AssertEnabled(t, account, env)
		relayV1AssertPortClosed(t, listen)
		relayV1AssertHoldingStatus(t, runProgramAs(t, account, env, target, relayProgram, "status"),
			files, account)
		relayV1AssertUnchanged(t, snapshot, files)
	})

	t.Run("the operator makes the relay serve version 2", func(t *testing.T) {
		// Set the version 2 configuration, correcting the value and the mode the
		// warning names, then install the relay again.
		relayV1WriteServingConfig(t, files.Config, relayV1UserListen, true)
		if res := runProgramAs(t, account, env, target, relayProgram, "install"); res.ExitCode != 0 {
			t.Fatalf("peers-relay install as %s: exit %d\nstdout:\n%s\nstderr:\n%s",
				account, res.ExitCode, res.Stdout, res.Stderr)
		}

		record := relayV1WaitRecord(t, account, relayV1NewVersion, files.Status, true)
		if record.Address != relayV1UserListen {
			t.Errorf("the serving relay's status record names address %q, want %q", record.Address, relayV1UserListen)
		}
		relayV1AssertProtocolVersion2(t, record, record.Listen)
		status := runProgramAs(t, account, env, target, relayProgram, "status")
		if status.ExitCode != 0 {
			t.Fatalf("peers-relay status after the reinstall: exit %d\nstdout:\n%s\nstderr:\n%s",
				status.ExitCode, status.Stdout, status.Stderr)
		}
		for _, want := range []string{"address:", relayV1UserListen} {
			if !strings.Contains(status.Stdout, want) {
				t.Errorf("the status after the reinstall does not contain %q:\n%s", want, status.Stdout)
			}
		}
	})
}

// TestRelayUpdateOverProtocolV1SystemLevel checks REQ-update-042 at the system
// level as root: the update completes over a running version 1 relay, creates
// no relay account and leaves the relay's definition, files and directories as
// they are, a second update to a newer build also completes, and installing the
// relay again with the version 2 configuration makes it serve version 2 as the
// account its definition names.
func TestRelayUpdateOverProtocolV1SystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		relayV1StageOld(t)
		relayV1StageRelease(t, relayV1NewVersion, relayV1NewArtifact, relayV1NewChecksums)
		relayV1StageRelease(t, relayV1NewerVersion, relayV1NewerArtifact, relayV1NewerChecksums)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"), syscontainer.WithoutRelayAccount())
		return
	}

	files := relayV1FilesFor(t, "root")
	old := relayV1PrepareSystem(t)
	snapshot := relayV1SnapshotOf(t, files)
	// The version 1 relay listened on the template's port before the update; a
	// holding relay must leave that port closed.
	listen := relayV1LoopbackAddress(old.Listen)

	t.Run("the update completes without a rollback", func(t *testing.T) {
		fake := relayV1Fake(t, relayV1NewVersion, relayV1NewArtifact, relayV1NewChecksums)
		res := relayUpdateRunSystemSuccess(t, fake)
		combined := relayUpdateAssertSuccess(t, res,
			"Installed peers "+relayV1NewVersion+" at "+selfUpdateBinary+".",
			relayV1RestartedLine("system", "Broker", relayV1NewVersion),
			relayV1RestartedLine("system", "relay", relayV1NewVersion))
		if strings.Contains(combined, "Rolled back") {
			t.Fatalf("the update rolled back over a relay of relay protocol version 1:\n%s", combined)
		}
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayV1NewVersion {
			t.Fatalf("peers --version prints %q, want %q", got, "peers "+relayV1NewVersion)
		}
		relayUpdateWaitBroker(t, "root", relayV1NewVersion)
	})

	t.Run("the relay keeps running without serving", func(t *testing.T) {
		record := relayV1WaitRecord(t, "root", relayV1NewVersion, files.Status, false)
		if record.Listen != "" {
			t.Errorf("the holding relay's status record names listen %q, want none", record.Listen)
		}
		relayV1AssertEnabled(t, "root", nil)
		relayV1AssertPortClosed(t, listen)
		relayV1AssertHoldingStatus(t, syscontainer.RunAsProgram(t, "root", nil, relayProgram, "status"),
			files, "root")
		relayV1AssertUnchanged(t, snapshot, files)
		relayV1AssertNoRelayAccount(t)
	})

	t.Run("the second update completes over the holding relay", func(t *testing.T) {
		// A later update by this release finds the holding relay's record and
		// completes too.
		newer := relayV1Fake(t, relayV1NewerVersion, relayV1NewerArtifact, relayV1NewerChecksums)
		res := relayUpdateRunSystemSuccess(t, newer)
		combined := relayUpdateAssertSuccess(t, res,
			"Installed peers "+relayV1NewerVersion+" at "+selfUpdateBinary+".",
			relayV1RestartedLine("system", "Broker", relayV1NewerVersion),
			relayV1RestartedLine("system", "relay", relayV1NewerVersion))
		if strings.Contains(combined, "Rolled back") {
			t.Fatalf("the second update rolled back over the holding relay:\n%s", combined)
		}
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayV1NewerVersion {
			t.Fatalf("peers --version prints %q, want %q", got, "peers "+relayV1NewerVersion)
		}
		relayUpdateWaitBroker(t, "root", relayV1NewerVersion)
		relayV1WaitRecord(t, "root", relayV1NewerVersion, files.Status, false)
	})

	t.Run("the operator makes the relay serve version 2", func(t *testing.T) {
		relayV1WriteServingConfig(t, files.Config, relayV1SystemListen, false)
		if res := runProgramAs(t, "root", nil, selfUpdateBinary, relayProgram, "install"); res.ExitCode != 0 {
			t.Fatalf("peers-relay install as root: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}

		record := relayV1WaitRecord(t, "root", relayV1NewerVersion, relayFilesFor(t, "root").Status, true)
		if record.Address != relayV1SystemListen {
			t.Errorf("the serving relay's status record names address %q, want %q", record.Address, relayV1SystemListen)
		}
		relayV1AssertProtocolVersion2(t, record, record.Listen)
		relayV1AssertRelayAccount(t, files.Unit, record.PID)
	})
}

// relayV1LoopbackAddress turns the listen address a version 1 relay reported
// into a loopback address one can dial, keeping its port.
func relayV1LoopbackAddress(listen string) string {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen
	}
	return net.JoinHostPort("127.0.0.1", port)
}

// relayV1StageOld builds release 0.8.0 from its tag with the peers_testenv tag,
// for the Linux container the tests run in, and stages it as the installation
// every version 1 relay test installs.
func relayV1StageOld(t *testing.T) {
	t.Helper()

	old := harness.ReleaseBinaryFor(t, relayV1OldTag, "linux")
	syscontainer.StageReleaseArtifact(t, relayV1OldArtifact, updateReadFile(t, old), 0o755)
}

// relayV1StageRelease builds version from this tree with the peers_testenv tag,
// which its updater reads the fake release source's address through, and stages
// the release package and its checksums.
func relayV1StageRelease(t *testing.T, version, artifact, checksums string) {
	t.Helper()

	binary := harness.BuildBinaryVersion(t, version, "linux", runtime.GOARCH, "peers_testenv")
	archive := harness.ReleaseTarGz(t, binary)
	syscontainer.StageReleaseArtifact(t, artifact, archive, 0o644)
	syscontainer.StageReleaseArtifact(t, checksums,
		harness.ChecksumLine(harness.ReleaseAssetName(version, "linux", runtime.GOARCH), archive), 0o644)
}

func relayV1Fake(t *testing.T, version, artifact, checksums string) *harness.FakeGitHub {
	t.Helper()

	return harness.StartFakeGitHub(t, harness.Release{
		Version:     version,
		ArchiveName: harness.ReleaseAssetName(version, "linux", runtime.GOARCH),
		Archive:     updateReadStaged(t, artifact),
		Checksums:   updateReadStaged(t, checksums),
	})
}

// relayV1RestartedLine is the line the update prints for a restarted service of
// version.
func relayV1RestartedLine(level, kind, version string) string {
	return "Restarted the " + level + "-level " + kind + " service; it runs peers " + version + "."
}

// relayV1PrepareUser installs 0.8.0 as account's user installation with its
// Broker service and a version 1 relay service running, and returns the
// installed binary and the account's systemd environment. The relay's
// configuration is the template 0.8.0 generates with the certificate files the
// test writes and relay.max_connections set below the version 2 default of
// relay.max_unauthenticated.
func relayV1PrepareUser(t *testing.T) (string, []string) {
	t.Helper()

	account := "peer"
	env := relayUserEnv(t, account)
	home := accountHome(t, account)
	target := filepath.Join(home, "bin", "peers")
	files := relayV1FilesFor(t, account)

	selfUpdateStopAndRemoveServices(t, account, env, target)

	uid, gid := accountIDs(t, account)
	syscontainer.CopyReleaseArtifact(t, relayV1OldArtifact, target, 0o755)
	for _, path := range []string{filepath.Dir(target), target} {
		if err := os.Chown(path, uid, gid); err != nil {
			t.Fatalf("chown %s to %s: %v", path, account, err)
		}
	}
	if err := os.Chmod(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("chmod %s: %v", filepath.Dir(target), err)
	}
	selfUpdateWriteAccountConfig(t, filepath.Join(home, ".peers", "config.yaml"), uint32(uid), uint32(gid),
		fmt.Sprintf("broker:\n  listen: %q\nupdate:\n  check: false\n  check_interval: 1h\n", relayUpdateUserBrokerListen))
	waitUserManager(t, uint32(uid))

	mustRun(t, account, env, target, "service", "install")
	selfUpdateWaitUserBrokerVersion(t, account, relayV1OldVersion)

	// The first installation generates the template and leaves the relay
	// stopped; the test names the certificate and starts it.
	certFile, keyFile := relayV1WriteCertificate(t, account, filepath.Join(home, ".peers", "tls"))
	mustRun(t, account, env, target, "service", "install", "--relay")
	setConfigValues(t, account, files.Config, map[string]any{
		"relay.tls_cert_file":   certFile,
		"relay.tls_key_file":    keyFile,
		"relay.listen":          relayV1UserListen,
		"relay.max_connections": 256,
		"update.check":          false,
		"update.check_interval": "1h",
	})
	mustRun(t, account, env, target, "service", "install", "--relay")
	relayV1WaitRecord(t, account, relayV1OldVersion, files.Status, true)
	return target, env
}

// relayV1PrepareSystem installs 0.8.0 as the system installation with its
// Broker service and a version 1 relay service running, and returns the relay's
// status record, whose Listen is the port the update must leave closed.
func relayV1PrepareSystem(t *testing.T) relayV1Record {
	t.Helper()

	selfUpdateStopAndRemoveServices(t, "root", nil, selfUpdateBinary)

	syscontainer.CopyReleaseArtifact(t, relayV1OldArtifact, selfUpdateBinary, 0o755)
	mustRun(t, "root", nil, "chown", "0:0", selfUpdateBinary)
	mustRun(t, "root", nil, "chmod", "0755", selfUpdateBinary)
	writeOwnedFile(t, selfUpdateConfigPath, []byte(fmt.Sprintf(
		"broker:\n  listen: %q\nupdate:\n  check: false\n  check_interval: 1h\n", ":17443")), 0, 0, 0o600)

	mustRun(t, "root", nil, selfUpdateBinary, "service", "install")
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayV1OldVersion)

	files := relayV1FilesFor(t, "root")
	certFile, keyFile := relayV1WriteCertificate(t, "root", "/etc/peers/tls")
	mustRun(t, "root", nil, selfUpdateBinary, "service", "install", "--relay")
	setConfigValues(t, "root", files.Config, map[string]any{
		"relay.tls_cert_file":   certFile,
		"relay.tls_key_file":    keyFile,
		"update.check":          false,
		"update.check_interval": "1h",
	})
	mustRun(t, "root", nil, selfUpdateBinary, "service", "install", "--relay")
	return relayV1WaitRecord(t, "root", relayV1OldVersion, files.Status, true)
}

// relayV1WriteCertificate creates a self-signed certificate for 127.0.0.1 and
// localhost and writes it and its key under dir, owned by account with mode
// 0600, returning the two paths for the version 1 relay configuration.
func relayV1WriteCertificate(t *testing.T, account, dir string) (certFile, keyFile string) {
	t.Helper()

	leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{"127.0.0.1", "localhost"}})
	if err != nil {
		t.Fatalf("creating the relay certificate: %v", err)
	}
	uid, gid := accountIDs(t, account)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chown(dir, uid, gid); err != nil {
		t.Fatalf("chown %s to %s: %v", dir, account, err)
	}
	certFile = filepath.Join(dir, "relay.crt")
	keyFile = filepath.Join(dir, "relay.key")
	for path, data := range map[string][]byte{certFile: leaf.CertPEM, keyFile: leaf.KeyPEM} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("writing %s: %v", path, err)
		}
		if err := os.Chown(path, uid, gid); err != nil {
			t.Fatalf("chown %s to %s: %v", path, account, err)
		}
	}
	return certFile, keyFile
}

// relayV1Record holds the status record fields the version 1 relay tests read.
type relayV1Record struct {
	PID              int    `json:"pid"`
	Version          string `json:"version"`
	Listen           string `json:"listen"`
	Address          string `json:"address"`
	ProtocolVersions []int  `json:"protocol_versions"`
}

// relayV1WaitRecord waits until the relay service's main process is alive and
// the status record at path names that process and version; listening selects
// whether the relay must be bound (Listen set) or holding (Listen empty).
func relayV1WaitRecord(t *testing.T, account, version, path string, listening bool) relayV1Record {
	t.Helper()

	var record relayV1Record
	harness.Eventually(t, relayV1Bound, "the relay status record at "+path, func() (bool, string) {
		pid, running := relayMainPID(t, account)
		if !running {
			return false, "the service manager reports no relay main process"
		}
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return false, fmt.Sprintf("no status record at %s", path)
		}
		if err != nil {
			return false, err.Error()
		}
		if err := json.Unmarshal(data, &record); err != nil {
			return false, fmt.Sprintf("decoding %s: %v", path, err)
		}
		if record.PID != pid {
			return false, fmt.Sprintf("the status record names pid %d, the service manager pid %d", record.PID, pid)
		}
		if record.Version != version {
			return false, fmt.Sprintf("the status record names version %q", record.Version)
		}
		if listening && record.Listen == "" {
			return false, "the relay reports no listen address"
		}
		if !listening && record.Listen != "" {
			return false, fmt.Sprintf("the relay listens on %q", record.Listen)
		}
		return true, ""
	})
	return record
}

// relayV1Snapshot records the relay's definition, configuration and users and
// keys file, their owners and modes, and the data directory's owner and mode.
type relayV1Snapshot struct {
	unit, config, users    []byte
	unitUID, unitGID       uint32
	unitMode               os.FileMode
	configUID, configGID   uint32
	configMode             os.FileMode
	usersUID, usersGID     uint32
	usersMode              os.FileMode
	dataDirUID, dataDirGID uint32
	dataDirMode            os.FileMode
}

func relayV1SnapshotOf(t *testing.T, files relayV1Files) relayV1Snapshot {
	t.Helper()

	var snap relayV1Snapshot
	snap.unit = updateReadFile(t, files.Unit)
	snap.unitUID, snap.unitGID, snap.unitMode = fileOwnerAndMode(t, files.Unit)
	snap.config = updateReadFile(t, files.Config)
	snap.configUID, snap.configGID, snap.configMode = fileOwnerAndMode(t, files.Config)
	snap.users = updateReadFile(t, files.Users)
	snap.usersUID, snap.usersGID, snap.usersMode = fileOwnerAndMode(t, files.Users)
	info, err := os.Stat(files.DataDir)
	if err != nil {
		t.Fatalf("stat %s: %v", files.DataDir, err)
	}
	snap.dataDirMode = info.Mode().Perm()
	snap.dataDirUID, snap.dataDirGID, _ = fileOwnerAndMode(t, files.DataDir)
	return snap
}

// relayV1OnlyStartCommandChanged reports whether after differs from before only
// in the single ExecStart line, which the update rewrites from the old service
// command to the peers-relay link beside the installed binary.
func relayV1OnlyStartCommandChanged(t *testing.T, before, after []byte) bool {
	t.Helper()

	const prefix = "ExecStart="
	split := func(data []byte) (rest []string, start string) {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, prefix) {
				if start != "" {
					return nil, ""
				}
				start = line
				continue
			}
			rest = append(rest, line)
		}
		return rest, start
	}
	beforeRest, beforeStart := split(before)
	afterRest, afterStart := split(after)
	if beforeStart == "" || afterStart == "" ||
		strings.Join(beforeRest, "\n") != strings.Join(afterRest, "\n") {
		return false
	}
	fields := strings.Fields(strings.TrimPrefix(beforeStart, prefix))
	if len(fields) == 0 {
		return false
	}
	return afterStart == prefix+filepath.Join(filepath.Dir(fields[0]), progname.Relay)+" run"
}

func relayV1AssertUnchanged(t *testing.T, snap relayV1Snapshot, files relayV1Files) {
	t.Helper()

	if got := updateReadFile(t, files.Unit); !bytes.Equal(got, snap.unit) &&
		!relayV1OnlyStartCommandChanged(t, snap.unit, got) {
		t.Errorf("the relay's definition %s changed across the update\nbefore:\n%s\nafter:\n%s",
			files.Unit, snap.unit, got)
	}
	if uid, gid, mode := fileOwnerAndMode(t, files.Unit); uid != snap.unitUID || gid != snap.unitGID || mode != snap.unitMode {
		t.Errorf("%s owner:mode changed from %d:%d %#o to %d:%d %#o across the update",
			files.Unit, snap.unitUID, snap.unitGID, snap.unitMode, uid, gid, mode)
	}
	for _, file := range []struct {
		name     string
		path     string
		want     []byte
		wantUID  uint32
		wantGID  uint32
		wantMode os.FileMode
	}{
		{"configuration file", files.Config, snap.config, snap.configUID, snap.configGID, snap.configMode},
		{"users and keys file", files.Users, snap.users, snap.usersUID, snap.usersGID, snap.usersMode},
	} {
		if got := updateReadFile(t, file.path); !bytes.Equal(got, file.want) {
			t.Errorf("the relay's %s %s changed across the update\nbefore:\n%s\nafter:\n%s",
				file.name, file.path, file.want, got)
		}
		if uid, gid, mode := fileOwnerAndMode(t, file.path); uid != file.wantUID || gid != file.wantGID || mode != file.wantMode {
			t.Errorf("%s owner:mode changed from %d:%d %#o to %d:%d %#o across the update",
				file.path, file.wantUID, file.wantGID, file.wantMode, uid, gid, mode)
		}
	}
	info, err := os.Stat(files.DataDir)
	if err != nil {
		t.Fatalf("stat %s: %v", files.DataDir, err)
	}
	uid, gid, _ := fileOwnerAndMode(t, files.DataDir)
	if uid != snap.dataDirUID || gid != snap.dataDirGID || info.Mode().Perm() != snap.dataDirMode {
		t.Errorf("%s owner:mode changed from %d:%d %#o to %d:%d %#o across the update",
			files.DataDir, snap.dataDirUID, snap.dataDirGID, snap.dataDirMode, uid, gid, info.Mode().Perm())
	}
}

// relayV1AssertEnabled checks that the service manager reports the relay
// service enabled.
func relayV1AssertEnabled(t *testing.T, account string, env []string) {
	t.Helper()

	args := []string{"is-enabled", relayUnitName}
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	res := runWithEnv(t, account, env, "systemctl", args...)
	if got := strings.TrimSpace(res.Stdout); got != "enabled" {
		t.Errorf("systemctl is-enabled %s at the %s level = %q, want enabled\nstderr: %s",
			relayUnitName, account, got, strings.TrimSpace(res.Stderr))
	}
}

// relayV1AssertPortClosed checks that nothing accepts a connection on listen, so
// a holding relay serves nothing.
func relayV1AssertPortClosed(t *testing.T, listen string) {
	t.Helper()

	conn, err := net.DialTimeout("tcp", listen, time.Second)
	if err == nil {
		_ = conn.Close()
		t.Errorf("the holding relay still accepts connections on %s", listen)
	}
}

// relayV1AssertHoldingStatus checks the status output of a relay that holds: it
// names relay.address and the command that makes the relay serve, with the
// level's sudo prefix, and at the user level also the value and the file mode
// the version 2 rules refuse.
func relayV1AssertHoldingStatus(t *testing.T, res syscontainer.Result, files relayV1Files, account string) {
	t.Helper()

	install := "peers-relay install"
	if account == "root" {
		install = "sudo " + install
	}
	combined := res.Stdout + res.Stderr
	for _, want := range []string{
		"not serving",
		"relay.address",
		install,
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the holding relay's status does not contain %q:\n%s", want, combined)
		}
	}
	if account != "peer" {
		return
	}
	for _, want := range []string{
		"relay.max_connections",
		"relay.max_unauthenticated",
		"must not exceed",
		files.Config,
		"mode 0644",
		"mode 0600",
		"chmod 0600",
	} {
		if !strings.Contains(combined, want) {
			t.Errorf("the holding relay's status does not contain %q:\n%s", want, combined)
		}
	}
}

// relayV1WriteServingConfig replaces the relay's configuration with the
// version 2 one: relay.address and relay.listen name the level's address, the
// certificate keys are gone, and at the user level the refused value and mode
// are corrected.
func relayV1WriteServingConfig(t *testing.T, path, listen string, userLevel bool) {
	t.Helper()

	mode := os.FileMode(0o600)
	uid, gid, _ := fileOwnerAndMode(t, path)
	var content strings.Builder
	content.WriteString("relay:\n")
	fmt.Fprintf(&content, "  address: %q\n", listen)
	content.WriteString("  tls: self_signed\n")
	fmt.Fprintf(&content, "  listen: %q\n", listen)
	if !userLevel {
		content.WriteString("  max_connections: 2048\n  max_unauthenticated: 512\n")
	}
	content.WriteString("update:\n  check: false\n  check_interval: 1h\n")
	if err := os.WriteFile(path, []byte(content.String()), mode); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chown(path, int(uid), int(gid)); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// relayV1AssertProtocolVersion2 checks that the record names protocol version 2
// and that GET /v2/info at listen answers with version 2.
func relayV1AssertProtocolVersion2(t *testing.T, record relayV1Record, listen string) {
	t.Helper()

	if !containsInt(record.ProtocolVersions, 2) {
		t.Errorf("the status record names protocol versions %v, want one containing 2", record.ProtocolVersions)
	}
	versions := relayV1FetchInfo(t, listen)
	if !containsInt(versions, 2) {
		t.Errorf("GET /v2/info answered with versions %v, want one containing 2", versions)
	}
}

func containsInt(values []int, want int) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func relayV1FetchInfo(t *testing.T, listen string) []int {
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

// relayV1AssertNoRelayAccount checks that the update created no relay account or
// group at the system level.
func relayV1AssertNoRelayAccount(t *testing.T) {
	t.Helper()

	if _, err := user.Lookup("peers-relay"); err == nil {
		t.Errorf("the update created the relay account peers-relay, want none")
	}
	if _, err := user.LookupGroup("peers-relay"); err == nil {
		t.Errorf("the update created the relay group peers-relay, want none")
	}
}

// relayV1AssertRelayAccount checks that the operator's installation created the
// fixed relay account and that the relay runs as it: the account peers-relay
// exists with a non-zero uid, the definition names User=peers-relay, and the
// relay's main process has that uid.
func relayV1AssertRelayAccount(t *testing.T, unitPath string, pid int) {
	t.Helper()

	account, err := user.Lookup("peers-relay")
	if err != nil {
		t.Fatalf("looking up the relay account peers-relay after the installation: %v", err)
	}
	uid, err := strconv.ParseUint(account.Uid, 10, 32)
	if err != nil {
		t.Fatalf("the relay account has a non-numeric uid %q", account.Uid)
	}
	want := uint32(uid)
	if want == 0 {
		t.Fatalf("the relay account peers-relay has uid 0, want a dedicated account")
	}
	if unit := string(updateReadFile(t, unitPath)); !strings.Contains(unit, "User=peers-relay\n") {
		t.Errorf("the relay's definition %s does not name User=peers-relay", unitPath)
	}
	got, err := processUID(pid)
	if err != nil {
		t.Fatalf("reading the user id of pid %d: %v", pid, err)
	}
	if got != want {
		t.Errorf("the relay runs with user id %d, want the relay account's %d", got, want)
	}
}

func processUID(pid int) (uint32, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "Uid:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, fmt.Errorf("malformed Uid line %q", line)
		}
		uid, err := strconv.ParseUint(fields[1], 10, 32)
		if err != nil {
			return 0, fmt.Errorf("parsing the uid in %q: %w", line, err)
		}
		return uint32(uid), nil
	}
	return 0, fmt.Errorf("no Uid line in /proc/%d/status", pid)
}
