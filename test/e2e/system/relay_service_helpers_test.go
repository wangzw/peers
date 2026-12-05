//go:build e2e

package e2e

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// relayUnitName is the systemd unit of the relay service at both levels.
	relayUnitName = "peers-relay.service"

	// relayReadyBound bounds a wait for the relay service to report a version;
	// it covers the service manager's restart and the relay's startup.
	relayReadyBound = 60 * time.Second

	// relayStateBound bounds a wait for the Broker's Relays table to reach a
	// state; the Broker registers at a relay on loopback.
	relayStateBound = 30 * time.Second

	// relayNextUnitMarker is an environment assignment only the next release's
	// relay units carry, so systemctl show proves the rewrite and the reload.
	relayNextUnitMarker = "PEERS_E2E_RELAY_UPDATE"
	relayNextUnitEnv    = relayNextUnitMarker + "=next-format"
)

// relayFiles are the relay service's files at one level, from design-service
// "Names and Paths".
type relayFiles struct {
	Config  string
	Users   string
	DataDir string
	Status  string
	Unit    string
}

// relayFilesFor returns the relay files of account's level; "root" is the
// system level.
func relayFilesFor(t *testing.T, account string) relayFiles {
	t.Helper()

	if account == "root" {
		return relayFiles{
			Config:  "/etc/peers/relay.yaml",
			Users:   "/etc/peers/relay-users.yaml",
			DataDir: "/var/lib/peers-relay",
			Status:  "/run/peers-relay/relay-status.json",
			Unit:    filepath.Join("/etc/systemd/system", relayUnitName),
		}
	}
	home := accountHome(t, account)
	return relayFiles{
		Config:  filepath.Join(home, ".peers", "relay.yaml"),
		Users:   filepath.Join(home, ".peers", "relay-users.yaml"),
		DataDir: filepath.Join(home, ".peers", "relay"),
		Status:  filepath.Join(filepath.Dir(syscontainer.UserSocketPath(t, account)), "relay-status.json"),
		Unit:    filepath.Join(home, ".config", "systemd", "user", relayUnitName),
	}
}

// writeRelayCertificate creates a self-signed relay leaf for 127.0.0.1 and
// localhost, writes it and its key under dir owned by account with mode 0600,
// and returns the two paths and the certificate's SPKI fingerprint.
func writeRelayCertificate(t *testing.T, account, dir string) (certFile, keyFile, fingerprint string) {
	t.Helper()

	leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{"127.0.0.1", "localhost"}})
	if err != nil {
		t.Fatalf("creating the relay certificate: %v", err)
	}

	uid, gid := accountIDs(t, account)
	// The system-level relay runs as the relay account, so a certificate the
	// system relay reads must be readable by that account before installation
	// creates it. The test creates the relay group the installation will reuse
	// and gives the files that group with mode 0640.
	relayGID := -1
	if account == "root" {
		relayGID = relaySystemGroupGID(t)
	}
	_, statErr := os.Stat(dir)
	created := errors.Is(statErr, fs.ErrNotExist)
	// MkdirAll creates every missing ancestor as root, and a service running
	// as the account must be able to create its files beside the certificate,
	// so record the missing directories and give each to the account.
	var made []string
	for p := filepath.Clean(dir); ; p = filepath.Dir(p) {
		if _, err := os.Stat(p); err == nil {
			break
		}
		made = append(made, p)
		if parent := filepath.Dir(p); parent == p {
			break
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if account == "root" {
		if err := os.Chown(dir, uid, relayGID); err != nil {
			t.Fatalf("chown %s to root:%d: %v", dir, relayGID, err)
		}
		if err := os.Chmod(dir, 0o750); err != nil {
			t.Fatalf("chmod %s: %v", dir, err)
		}
	} else {
		if err := os.Chown(dir, uid, gid); err != nil {
			t.Fatalf("chown %s to %s: %v", dir, account, err)
		}
		if created {
			if err := os.Chmod(dir, 0o700); err != nil {
				t.Fatalf("chmod %s: %v", dir, err)
			}
		}
	}
	for _, p := range made {
		if account == "root" && p == dir {
			// The certificate directory itself keeps the relay group set above.
			continue
		}
		if err := os.Chown(p, uid, gid); err != nil {
			t.Fatalf("chown %s to %s: %v", p, account, err)
		}
		if account == "root" {
			// The relay account must traverse every directory above the
			// certificate, such as /etc/peers when the tests create it.
			if err := os.Chmod(p, 0o755); err != nil {
				t.Fatalf("chmod %s: %v", p, err)
			}
		}
	}
	if account == "root" {
		// A directory above the certificate may already exist with a mode the
		// relay account cannot traverse, such as /etc/peers created earlier
		// with 0700.
		for p := filepath.Dir(dir); p != "/" && p != "."; p = filepath.Dir(p) {
			if err := os.Chmod(p, 0o755); err != nil {
				t.Fatalf("chmod %s: %v", p, err)
			}
		}
	}

	certFile = filepath.Join(dir, "relay.crt")
	keyFile = filepath.Join(dir, "relay.key")
	fileGID, fileMode := gid, os.FileMode(0o600)
	if account == "root" {
		fileGID, fileMode = relayGID, 0o640
	}
	writeOwnedFile(t, certFile, leaf.CertPEM, uid, fileGID, fileMode)
	writeOwnedFile(t, keyFile, leaf.KeyPEM, uid, fileGID, fileMode)
	return certFile, keyFile, leaf.Fingerprint
}

// relaySystemGroupGID returns the relay group's group id at the system level,
// creating the group when the test needs it before installation does.
func relaySystemGroupGID(t *testing.T) int {
	t.Helper()

	group, err := user.LookupGroup("peers-relay")
	if err != nil {
		mustRun(t, "root", nil, "groupadd", "--system", "peers-relay")
		group, err = user.LookupGroup("peers-relay")
		if err != nil {
			t.Fatalf("looking up the relay group after creating it: %v", err)
		}
	}
	gid, err := strconv.Atoi(group.Gid)
	if err != nil {
		t.Fatalf("the relay group has a non-numeric gid %q", group.Gid)
	}
	return gid
}

// setRelayConfig sets the dotted keys, such as relay.tls_cert_file, in the
// level's relay configuration file, keeping the file's owner and mode.
func setRelayConfig(t *testing.T, account string, items map[string]string) {
	t.Helper()

	setConfigKeys(t, account, relayFilesFor(t, account).Config, items)
}

// relayUserEnv returns the environment that reaches account's systemd user
// manager; root has none.
func relayUserEnv(t *testing.T, account string) []string {
	t.Helper()

	if account == "root" {
		return nil
	}
	id := strconv.FormatUint(uint64(syscontainer.AccountUID(t, account)), 10)
	return []string{
		"XDG_RUNTIME_DIR=/run/user/" + id,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + id + "/bus",
	}
}

// writeRelayUnitEnv writes KEY=VALUE entries to a drop-in of the level's relay
// unit; the caller reloads the service manager.
func writeRelayUnitEnv(t *testing.T, account string, env ...string) {
	t.Helper()

	files := relayFilesFor(t, account)
	dir := files.Unit + ".d"
	uid, gid := accountIDs(t, account)

	var content strings.Builder
	content.WriteString("[Service]\n")
	for _, entry := range env {
		fmt.Fprintf(&content, "Environment=%s\n", entry)
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chown(dir, uid, gid); err != nil {
		t.Fatalf("chown %s to %s: %v", dir, account, err)
	}
	path := filepath.Join(dir, "e2e-relay.conf")
	if err := os.WriteFile(path, []byte(content.String()), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chown(path, uid, gid); err != nil {
		t.Fatalf("chown %s to %s: %v", path, account, err)
	}
}

// setRelayUnitEnv writes KEY=VALUE entries to a drop-in of the level's relay
// unit and reloads the level's service manager.
func setRelayUnitEnv(t *testing.T, account string, env ...string) {
	t.Helper()

	writeRelayUnitEnv(t, account, env...)
	if account == "root" {
		mustRun(t, "root", nil, "systemctl", "daemon-reload")
		return
	}
	mustRun(t, account, relayUserEnv(t, account), "systemctl", "--user", "daemon-reload")
}

// relayMainPID returns the main process id the service manager reports for the
// relay service and whether it is running. A query that fails for any reason
// other than the service manager not knowing the unit fails the test.
func relayMainPID(t *testing.T, account string) (pid int, running bool) {
	t.Helper()

	args := []string{"show", "--property", "MainPID", "--value", relayUnitName}
	env := relayUserEnv(t, account)
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	res := runWithEnv(t, account, env, "systemctl", args...)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show MainPID of %s at the %s level: exit %d\nstdout: %s\nstderr: %s",
			relayUnitName, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}

// relayStatus holds the fields of design-relay "Status Record File" the tests
// read.
type relayStatus struct {
	PID                    int       `json:"pid"`
	Version                string    `json:"version"`
	AvailableVersion       string    `json:"available_version"`
	Level                  string    `json:"level"`
	Listen                 string    `json:"listen"`
	UpdatedAt              time.Time `json:"updated_at"`
	CertificateFingerprint string    `json:"certificate_fingerprint"`
	Keys                   int       `json:"keys"`
	Registrations          int       `json:"registrations"`
}

// readRelayStatus reads the level's relay status record; false means the file
// does not exist.
func readRelayStatus(t *testing.T, account string) (relayStatus, bool) {
	t.Helper()

	path := relayFilesFor(t, account).Status
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return relayStatus{}, false
	}
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var status relayStatus
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	return status, true
}

// waitRelayRunning waits until the relay service's main process is alive and
// its status record names that process and version.
func waitRelayRunning(t *testing.T, account, version string) {
	t.Helper()

	harness.Eventually(t, relayReadyBound, "the relay service to run version "+version, func() (bool, string) {
		pid, running := relayMainPID(t, account)
		if !running {
			return false, "the service manager reports no relay main process"
		}
		status, ok := readRelayStatus(t, account)
		if !ok {
			return false, fmt.Sprintf("main process %d, no status record", pid)
		}
		if status.PID != pid {
			return false, fmt.Sprintf("main process %d, status record pid %d", pid, status.PID)
		}
		if !procsig.Alive(pid) {
			return false, fmt.Sprintf("main process %d is not alive", pid)
		}
		if status.Version != version {
			return false, fmt.Sprintf("status record reports version %q", status.Version)
		}
		return true, ""
	})
}

// issueRelayKey creates user when the level's users file lacks it and issues a
// relay API key for it, returning the key.
func issueRelayKey(t *testing.T, account, name string) string {
	t.Helper()

	env := relayUserEnv(t, account)
	exe := syscontainer.PeersBinary()
	list := mustRun(t, account, env, exe, "relay", "user", "list")
	exists := false
	for _, line := range strings.Split(list.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == name {
			exists = true
			break
		}
	}
	if !exists {
		mustRun(t, account, env, exe, "relay", "user", "add", name)
	}

	before := 0
	live := false
	if status, ok := readRelayStatus(t, account); ok {
		before = status.Keys
		live = status.PID > 0 && procsig.Alive(status.PID)
	}

	issued := mustRun(t, account, env, exe, "relay", "key", "issue", name)
	key := ""
	for _, line := range strings.Split(issued.Stdout, "\n") {
		if candidate := strings.TrimSpace(line); strings.HasPrefix(candidate, "prk_") {
			key = candidate
			break
		}
	}
	if key == "" {
		t.Fatalf("peers relay key issue printed no key:\n%s%s", issued.Stdout, issued.Stderr)
	}

	// A running relay adopts the users and keys file after a quiet period, and
	// a Broker that connects before then has its key refused and does not try
	// that relay again. The status record counts the adopted keys, so wait for
	// the new one before a Broker registers with it. A relay that is not
	// running reads the file once at startup, so no wait is needed.
	if live {
		harness.Eventually(t, relayReadyBound, "the relay to adopt the new key", func() (bool, string) {
			status, ok := readRelayStatus(t, account)
			if !ok {
				return false, "no status record"
			}
			return status.Keys > before, fmt.Sprintf("keys = %d, want more than %d", status.Keys, before)
		})
	}
	return key
}

// relayEntry is one relays.<name> entry in the Broker's configuration.
type relayEntry struct {
	Name            string
	Address         string
	APIKey          string
	TrustSelfSigned bool
}

// startRegisteringBroker writes entries into account's Broker configuration
// and runs a foreground user Broker listening on listen.
func startRegisteringBroker(t *testing.T, account, listen string, entries ...relayEntry) *syscontainer.Proc {
	t.Helper()

	if account == "root" {
		t.Fatalf("startRegisteringBroker runs a user Broker; the system Broker is a service")
	}
	setBrokerRelayEntries(t, account, entries...)
	return syscontainer.StartUserBrokerPath(t, syscontainer.PeersBinary(), account, nil, "--listen", listen)
}

// setBrokerRelayEntries writes the entries into account's Broker configuration
// file, keeping the file's owner and mode.
func setBrokerRelayEntries(t *testing.T, account string, entries ...relayEntry) {
	t.Helper()

	keys := make(map[string]any, 4*len(entries))
	for _, entry := range entries {
		keys["relays."+entry.Name+".address"] = entry.Address
		keys["relays."+entry.Name+".api_key"] = entry.APIKey
		keys["relays."+entry.Name+".trust_self_signed"] = entry.TrustSelfSigned
	}
	setConfigValues(t, account, brokerConfigFile(t, account), keys)
}

// waitRelayState polls peers service status as account until the Relays row of
// name has the state and a DETAIL containing detail; an empty detail matches
// any.
func waitRelayState(t *testing.T, account, name, state, detail string) {
	t.Helper()

	exe := syscontainer.PeersBinary()
	env := relayUserEnv(t, account)
	harness.Eventually(t, relayStateBound, "the Relays row of "+name+" to read "+state, func() (bool, string) {
		res := runWithEnv(t, account, env, exe, "service", "status")
		for _, line := range strings.Split(res.Stdout, "\n") {
			fields := strings.Fields(line)
			if len(fields) == 0 || fields[0] != name {
				continue
			}
			if strings.Contains(line, state) && (detail == "" || strings.Contains(line, detail)) {
				return true, ""
			}
		}
		return false, fmt.Sprintf("exit %d, output:\n%s%s", res.ExitCode, res.Stdout, res.Stderr)
	})
}

// relayDefinitionMarkerEdit is the next release's relay unit marker: an
// environment entry in both relay systemd templates, which the post-update step
// carries into the rewritten units.
func relayDefinitionMarkerEdit() postUpdateSourceEdit {
	const original = "[Service]\nType=simple\nExecStart=%s service run --relay\nRestart=always\nRestartSec=5\nUMask=0077\nLimitNOFILE=65536\n\n[Install]\nWantedBy=default.target\n`\n\nconst relaySystemdSystemTemplate = `[Unit]\nDescription=peers system relay\nDocumentation=https://github.com/wangzw/peers\nWants=network-online.target\nAfter=network-online.target\n\n[Service]\nType=simple\nUser=%s\nGroup=%s\nExecStart=%s service run --relay"
	const withMarker = "[Service]\nEnvironment=\"" + relayNextUnitEnv + "\"\nType=simple\nExecStart=%s service run --relay\nRestart=always\nRestartSec=5\nUMask=0077\nLimitNOFILE=65536\n\n[Install]\nWantedBy=default.target\n`\n\nconst relaySystemdSystemTemplate = `[Unit]\nDescription=peers system relay\nDocumentation=https://github.com/wangzw/peers\nWants=network-online.target\nAfter=network-online.target\n\n[Service]\nEnvironment=\"" + relayNextUnitEnv + "\"\nType=simple\nUser=%s\nGroup=%s\nExecStart=%s service run --relay"
	return postUpdateSourceEdit{
		path:        "internal/service/units.go",
		original:    original,
		replacement: withMarker,
	}
}

// selfUpdateRunSudo runs the installed system binary as root with the
// environment sudo would give it for account, pointed at the fake release
// server. The terminal-update suite updates the system level as root, so the
// relay tests that update it from an ordinary account carry this run helper.
func selfUpdateRunSudo(t *testing.T, account, apiURL string, args ...string) syscontainer.Result {
	t.Helper()

	env := append(syscontainer.SudoEnv(t, account), "PEERS_TEST_UPDATE_API="+apiURL)
	return runWithEnv(t, "root", env, selfUpdateBinary, args...)
}

func accountHome(t *testing.T, account string) string {
	t.Helper()

	return syscontainer.AccountHome(t, account)
}

func brokerConfigFile(t *testing.T, account string) string {
	t.Helper()

	if account == "root" {
		return "/etc/peers/config.yaml"
	}
	return filepath.Join(accountHome(t, account), ".peers", "config.yaml")
}

// setConfigKeys sets dotted keys in a YAML configuration file, preserving the
// file's owner and mode; a missing file is created owned by account with mode
// 0600.
func setConfigKeys(t *testing.T, account, path string, keys map[string]string) {
	t.Helper()
	values := make(map[string]any, len(keys))
	for key, value := range keys {
		values[key] = value
	}
	setConfigValues(t, account, path, values)
}

// setConfigValues is setConfigKeys for values that are not strings, such as a
// boolean relay entry key.
func setConfigValues(t *testing.T, account, path string, keys map[string]any) {
	t.Helper()

	uid, gid := accountIDs(t, account)
	mode := os.FileMode(0o600)
	var doc map[string]any
	info, err := os.Stat(path)
	switch {
	case err == nil:
		mode = info.Mode().Perm()
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			uid, gid = int(st.Uid), int(st.Gid)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if len(strings.TrimSpace(string(data))) > 0 {
			if err := yaml.Unmarshal(data, &doc); err != nil {
				t.Fatalf("parsing %s: %v", path, err)
			}
		}
	case errors.Is(err, fs.ErrNotExist):
	default:
		t.Fatalf("stat %s: %v", path, err)
	}
	if doc == nil {
		doc = map[string]any{}
	}
	for key, value := range keys {
		setDotted(t, doc, key, value)
	}
	out, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatalf("encoding %s: %v", path, err)
	}
	writeOwnedFile(t, path, out, uid, gid, mode)
}

func setDotted(t *testing.T, doc map[string]any, key string, value any) {
	t.Helper()

	parts := strings.Split(key, ".")
	current := doc
	for _, part := range parts[:len(parts)-1] {
		next, ok := current[part].(map[string]any)
		if !ok {
			next = map[string]any{}
			current[part] = next
		}
		current = next
	}
	current[parts[len(parts)-1]] = value
}

// writeOwnedFile writes data to path through a temporary file, giving the file
// uid and gid and mode.
func writeOwnedFile(t *testing.T, path string, data []byte, uid, gid int, mode os.FileMode) {
	t.Helper()

	dir := filepath.Dir(path)
	dirMode := os.FileMode(0o700)
	created := false
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		created = true
		if uid == 0 {
			dirMode = 0o755
		}
	}
	if err := os.MkdirAll(dir, dirMode); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if created {
		if err := os.Chown(dir, uid, gid); err != nil {
			t.Fatalf("chown %s: %v", dir, err)
		}
		if err := os.Chmod(dir, dirMode); err != nil {
			t.Fatalf("chmod %s: %v", dir, err)
		}
	}

	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		t.Fatalf("creating a temporary file for %s: %v", path, err)
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatalf("writing %s: %v", tmp, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("closing %s: %v", tmp, err)
	}
	if err := os.Chmod(tmp, mode); err != nil {
		t.Fatalf("chmod %s: %v", tmp, err)
	}
	if err := os.Chown(tmp, uid, gid); err != nil {
		t.Fatalf("chown %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("renaming %s to %s: %v", tmp, path, err)
	}
}
