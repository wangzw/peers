package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	relayserver "github.com/wangzw/peers/pkg/relay"
)

// TestDataDirKey checks that relay.data_dir accepts an absolute path, is
// cleaned, and refuses empty, relative and tilde values naming the key and
// line.
func TestDataDirKey(t *testing.T) {
	cfg, err := LoadConfig(writeRelayConfig(t, `relay:
  address: relay.example.test:17444
  data_dir: /srv/peers-relay/./data
`))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	dir, set := cfg.DataDir()
	if !set || dir != "/srv/peers-relay/data" {
		t.Fatalf("DataDir() = %q, %v; want /srv/peers-relay/data, true", dir, set)
	}
	for _, value := range []string{`""`, `relative/path`, `"~/data"`} {
		path := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n  data_dir: "+value+"\n")
		if _, err := LoadConfig(path); err == nil {
			t.Fatalf("data_dir %s was accepted", value)
		} else if text := err.Error(); !strings.Contains(text, "relay.data_dir") || !strings.Contains(text, "line 3") || !strings.Contains(text, "must be an absolute path") {
			t.Fatalf("data_dir %s refusal = %q, want the key, the line and the reason", value, err)
		}
	}
}

// TestDataDirInFile checks the reader used by the purge and the status
// command: a missing file sets nothing, unset leaves it unset, set returns the
// directory, and an unreadable or invalid file is an error.
func TestDataDirInFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	if dir, set, err := DataDirInFile(missing); err != nil || set || dir != "" {
		t.Fatalf("DataDirInFile(missing) = %q, %v, %v; want \"\", false, nil", dir, set, err)
	}
	unset := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n")
	if dir, set, err := DataDirInFile(unset); err != nil || set || dir != "" {
		t.Fatalf("DataDirInFile(unset) = %q, %v, %v", dir, set, err)
	}
	set := writeRelayConfig(t, "relay:\n  data_dir: /srv/relay-data\n")
	if dir, got, err := DataDirInFile(set); err != nil || !got || dir != "/srv/relay-data" {
		t.Fatalf("DataDirInFile(set) = %q, %v, %v", dir, got, err)
	}
	invalid := writeRelayConfig(t, "relay:\n  data_dir: relative\n")
	if _, _, err := DataDirInFile(invalid); err == nil {
		t.Fatal("DataDirInFile(invalid) = nil error")
	}
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-0000 file; the unreadable case needs an ordinary account")
	}
	unreadable := filepath.Join(t.TempDir(), "unreadable.yaml")
	if err := os.WriteFile(unreadable, []byte("relay:\n  data_dir: /x\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	if _, _, err := DataDirInFile(unreadable); err == nil {
		t.Fatal("DataDirInFile(unreadable) = nil error")
	}
}

// testDataDirConfig writes a configuration file that names dir as the relay's
// data directory, in mode, and serves at a loopback port.
func testDataDirConfig(t *testing.T, dir, mode, name string) string {
	t.Helper()
	body := relayConfigBody(testCanonical, mode, "127.0.0.1:0", "  data_dir: "+name+"\nupdate:\n  check: false\n")
	return writeRelayFile(t, dir, "relay.yaml", body)
}

// TestDataDirNamedAtStart checks that a serving relay with relay.data_dir set
// keeps its dialer tag key, certificate and usage file in the named directory,
// leaves the default directory absent, and names the directory in its status
// record.
func TestDataDirNamedAtStart(t *testing.T) {
	stubRelayMemory(t)

	t.Run("the tag key and the certificate", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		configPath := testDataDirConfig(t, dir, "self_signed", named)
		paths := testPaths(dir, configPath, usersPath)

		run := startTestRun(t, Options{Paths: paths, Version: "0.9.0-test"})
		waitFor(t, 5*time.Second, "the status record to name the data directory", func() bool {
			st, err := ReadStatus(paths.StatusFile)
			return err == nil && st.DataDir == named
		})
		for _, path := range []string{
			filepath.Join(named, tagKeyName),
			filepath.Join(named, selfSignedDir, certPEMName),
			filepath.Join(named, selfSignedDir, keyPEMName),
		} {
			if _, err := os.Stat(path); err != nil {
				t.Errorf("%s does not hold the relay's file: %v", path, err)
			}
		}
		if _, err := os.Stat(paths.DataDir); !os.IsNotExist(err) {
			t.Errorf("the default data directory %s exists, want the named one used instead: %v", paths.DataDir, err)
		}
		run.stop(t)
	})

	t.Run("the usage file", func(t *testing.T) {
		requireUserLevel(t)
		dir := t.TempDir()
		usersPath := writeUsageTestUsers(t, dir)
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		configPath := testDataDirConfig(t, dir, "off", named)
		paths := testPaths(dir, configPath, usersPath)

		run := startTestRun(t, Options{Paths: paths})
		client := newV2Client(t, run.addr, "off")
		targetPub, targetPriv := testBrokerIdentity(t)
		target := client.register(bobKey, targetPub, targetPriv)
		expectRegistered(t, target)
		forwardThroughRelay(t, client, run.addr, aliceKey, bobKey, target, targetPub, bytes.Repeat([]byte("payload"), 512))
		run.stop(t)

		if _, err := os.Stat(filepath.Join(named, usageName)); err != nil {
			t.Errorf("the named directory does not hold the usage file: %v", err)
		}
		if _, err := os.Stat(paths.DataDir); !os.IsNotExist(err) {
			t.Errorf("the default data directory %s exists, want the named one used instead: %v", paths.DataDir, err)
		}
	})
}

// TestDataDirCertificateCheckRenewsInNamedDirectory checks that the daily
// certificate check with relay.data_dir set reads and writes the pair in the
// named directory rather than the default one, so a self-signed certificate is
// renewed where the relay keeps it and the default directory stays absent.
func TestDataDirCertificateCheckRenewsInNamedDirectory(t *testing.T) {
	requireUserLevel(t)
	tick := make(chan time.Time, 1)
	previousTicker, previousNow := newCertificateTicker, certificateCheckNow
	newCertificateTicker = func(time.Duration) relayTicker { return fakeRelayTicker{ch: tick} }
	certificateCheckNow = func() time.Time { return time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { newCertificateTicker, certificateCheckNow = previousTicker, previousNow })

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	named := filepath.Join(dir, "named-data")
	if err := os.Mkdir(named, 0o700); err != nil {
		t.Fatal(err)
	}
	configPath := testDataDirConfig(t, dir, "self_signed", named)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths, Version: "0.9.0-test"})
	old := readStatus(t, paths.StatusFile).SelfSignedNotAfter
	if old == nil {
		t.Fatal("the status record names no self-signed expiry at start")
	}

	tick <- time.Now()
	waitFor(t, 5*time.Second, "the renewed certificate in the status record", func() bool {
		now := readStatusNoFail(paths.StatusFile).SelfSignedNotAfter
		return now != nil && !now.Equal(*old)
	})
	renewed := *readStatus(t, paths.StatusFile).SelfSignedNotAfter

	certData, err := os.ReadFile(filepath.Join(named, selfSignedDir, certPEMName))
	if err != nil {
		t.Fatalf("the named directory does not hold the certificate: %v", err)
	}
	cert, err := parseCertificatePEM(certData)
	if err != nil {
		t.Fatalf("parse the named directory's certificate: %v", err)
	}
	if !cert.NotAfter.Equal(renewed) {
		t.Errorf("the named directory's certificate expires %v, the status record says %v", cert.NotAfter, renewed)
	}
	if _, err := os.Stat(paths.DataDir); !os.IsNotExist(err) {
		t.Errorf("the default data directory %s exists, want the certificate kept in the named one: %v", paths.DataDir, err)
	}
	run.stop(t)
}

// TestDataDirMissingRefused checks that a missing directory relay.data_dir
// names stops the start with the text the plan states and is not created.
func TestDataDirMissingRefused(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	missing := filepath.Join(dir, "missing-data")
	configPath := testDataDirConfig(t, dir, "off", missing)
	paths := testPaths(dir, configPath, usersPath)

	err := Run(context.Background(), Options{Paths: paths, Logger: testRelayLog(io.Discard)})
	want := fmt.Sprintf("%s does not exist; relay.data_dir names it, and the user-level relay needs a directory there with owner %s, group %s and mode 0700",
		missing, strconv.Itoa(os.Geteuid()), strconv.Itoa(os.Getegid()))
	if err == nil || err.Error() != want {
		t.Fatalf("Run = %v, want %q", err, want)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Errorf("the named directory exists after the refusal, want it left absent: %v", err)
	}
}

// TestDataDirUnsafeRefused checks that a symbolic link, a regular file and a
// directory of mode 0750 at relay.data_dir stop the start with the default
// data directory's refusals.
func TestDataDirUnsafeRefused(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	rule := dirRuleFor(LevelUser, os.Geteuid())

	cases := []struct {
		name  string
		setup func(t *testing.T, dir string) string
		want  func(path string) string
	}{
		{
			name: "symbolic link",
			setup: func(t *testing.T, dir string) string {
				target := filepath.Join(dir, "target")
				if err := os.Mkdir(target, 0o700); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(dir, "link")
				if err := os.Symlink(target, link); err != nil {
					t.Fatal(err)
				}
				return link
			},
			want: func(path string) string { return dirSymlinkText(path, rule) },
		},
		{
			name: "dangling symbolic link",
			setup: func(t *testing.T, dir string) string {
				link := filepath.Join(dir, "dangling-link")
				if err := os.Symlink(filepath.Join(dir, "absent"), link); err != nil {
					t.Fatal(err)
				}
				return link
			},
			want: func(path string) string { return dirSymlinkText(path, rule) },
		},
		{
			name: "regular file",
			setup: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "file")
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				return path
			},
			want: func(path string) string { return dirNotText(path, rule) },
		},
		{
			name: "mode 0750",
			setup: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "mode")
				if err := os.Mkdir(path, 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o750); err != nil {
					t.Fatal(err)
				}
				return path
			},
			want: func(path string) string {
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				uid, gid, mode, err := statOwner(info)
				if err != nil {
					t.Fatal(err)
				}
				return ownerModeText(path, uid, gid, mode, ruleOfDir(rule), 0o700)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			usersPath := writeTestUsers(t, dir)
			named := tc.setup(t, dir)
			configPath := testDataDirConfig(t, dir, "off", named)
			paths := testPaths(dir, configPath, usersPath)

			err := Run(context.Background(), Options{Paths: paths, Logger: testRelayLog(io.Discard)})
			if want := tc.want(named); err == nil || err.Error() != want {
				t.Fatalf("Run = %v, want %q", err, want)
			}
		})
	}
}

// TestDataDirSystemRule checks that a named directory at the system level is
// held to the relay account's group and mode through the seams, and that a
// missing one is refused naming the relay account and group.
func TestDataDirSystemRule(t *testing.T) {
	const relayUID = 997
	const relayGID = 998
	previousLookup := lookupRelayAccountRule
	lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, relayGID, nil }
	t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

	fileRule, dirRule, err := systemRelayRules()
	if err != nil {
		t.Fatalf("systemRelayRules: %v", err)
	}
	user, group := Account()

	newPaths := func(t *testing.T) Paths {
		t.Helper()
		dir := t.TempDir()
		usersPath := writeTestUsers(t, dir)
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n")
		paths := testPaths(dir, configPath, usersPath)
		paths.Level = LevelSystem
		return paths
	}
	fakeOwner := func(dirUID uint32, dirMode os.FileMode) func(os.FileInfo) (uint32, uint32, os.FileMode, error) {
		return func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
			if info.IsDir() {
				return dirUID, relayGID, dirMode, nil
			}
			return 0, relayGID, 0o640, nil
		}
	}
	setOwner := func(t *testing.T, owner func(os.FileInfo) (uint32, uint32, os.FileMode, error)) {
		t.Helper()
		previous := fileOwner
		fileOwner = owner
		t.Cleanup(func() { fileOwner = previous })
	}

	t.Run("accepts a named directory of the relay account, group and mode", func(t *testing.T) {
		paths := newPaths(t)
		named := filepath.Join(filepath.Dir(paths.DataDir), "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		paths.DataDir = named
		setOwner(t, fakeOwner(relayUID, 0o700))
		if err := checkPaths(fileRule, dirRule, paths, true); err != nil {
			t.Fatalf("checkPaths = %v, want nil", err)
		}
	})

	t.Run("refuses a named directory of another account", func(t *testing.T) {
		paths := newPaths(t)
		named := filepath.Join(filepath.Dir(paths.DataDir), "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		paths.DataDir = named
		setOwner(t, fakeOwner(relayUID+1, 0o700))
		err := checkPaths(fileRule, dirRule, paths, true)
		if err == nil || !strings.Contains(err.Error(), user) {
			t.Fatalf("checkPaths = %v, want a refusal naming the relay account %s", err, user)
		}
	})

	t.Run("refuses a missing named directory naming the account and group", func(t *testing.T) {
		paths := newPaths(t)
		missing := filepath.Join(filepath.Dir(paths.DataDir), "missing-data")
		paths.DataDir = missing
		setOwner(t, fakeOwner(relayUID, 0o700))
		err := checkPaths(fileRule, dirRule, paths, true)
		want := fmt.Sprintf("%s does not exist; relay.data_dir names it, and the system-level relay needs a directory there with owner %s, group %s and mode 0700", missing, user, group)
		if err == nil || err.Error() != want {
			t.Fatalf("checkPaths = %v, want %q", err, want)
		}
	})
}

// TestDataDirPendingRestart checks that a changed relay.data_dir is listed in
// pending_restart while the running relay keeps using its directory.
func TestDataDirPendingRestart(t *testing.T) {
	requireUserLevel(t)
	stubRelayMemory(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	first := filepath.Join(dir, "data-one")
	second := filepath.Join(dir, "data-two")
	for _, path := range []string{first, second} {
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	configPath := testDataDirConfig(t, dir, "off", first)
	paths := testPaths(dir, configPath, usersPath)
	run := startTestRun(t, Options{Paths: paths})
	waitFor(t, 5*time.Second, "the first data directory in the status", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && st.DataDir == first
	})

	body := relayConfigBody(testCanonical, "off", "127.0.0.1:0", "  data_dir: "+second+"\nupdate:\n  check: false\n")
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "relay.data_dir to appear in pending_restart", func() bool {
		st, err := ReadStatus(paths.StatusFile)
		return err == nil && contains(st.PendingRestart, "relay.data_dir")
	})
	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if st.DataDir != first {
		t.Errorf("data_dir = %q, want the running relay's directory %q", st.DataDir, first)
	}
	if _, err := os.Stat(filepath.Join(first, tagKeyName)); err != nil {
		t.Errorf("the running relay's directory lost its dialer tag key: %v", err)
	}
	entries, err := os.ReadDir(second)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("the next-start directory holds %v, want nothing written while the relay runs", entries)
	}
	run.stop(t)
}

// TestDataDirOmittedWhileHolding checks that a holding relay's status record
// carries no data_dir, because it uses no data directory.
func TestDataDirOmittedWhileHolding(t *testing.T) {
	requireUserLevel(t)
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	named := filepath.Join(dir, "named-data")
	configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  tls: off\n  data_dir: "+named+"\n")
	paths := testPaths(dir, configPath, usersPath)

	h := startHoldingRun(t, Options{Paths: paths, Version: "0.9.0-test"}, paths.StatusFile)
	st, err := ReadStatus(paths.StatusFile)
	if err != nil {
		t.Fatalf("ReadStatus: %v", err)
	}
	if st.DataDir != "" {
		t.Errorf("data_dir = %q, want none while holding", st.DataDir)
	}
	data, err := os.ReadFile(paths.StatusFile)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw["data_dir"]; ok {
		t.Error("the holding record writes data_dir, want the field omitted")
	}
	h.stop(t)
}

// TestUsageForListingNamedDataDir checks that a stopped relay's usage is read
// from the directory relay.data_dir names, that an unreadable configuration is
// reported as Unavailable, and that a system-level usage file must belong to
// the relay account wherever the directory lies.
func TestUsageForListingNamedDataDir(t *testing.T) {
	savedAt := time.Date(2026, 12, 5, 10, 15, 0, 0, time.UTC)

	t.Run("reads the named directory", func(t *testing.T) {
		dir := t.TempDir()
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, named, relayserver.UsageSnapshot{
			SavedAt: savedAt,
			Users:   map[string]relayserver.UserUsage{"alice": {BytesSent: 42}},
		})
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  data_dir: "+named+"\n")
		paths := Paths{
			Level:      LevelUser,
			StatusFile: filepath.Join(dir, "absent.json"),
			ConfigFile: configPath,
			DataDir:    filepath.Join(dir, "default"),
		}
		got := UsageForListing(paths)
		if got.Unavailable != "" || got.NoneSaved || !got.SavedAt.Equal(savedAt) {
			t.Fatalf("listing = %+v, want the named directory's usage", got)
		}
		if alice := got.Users["alice"]; alice.BytesSent != 42 {
			t.Errorf("alice = %+v, want the named directory's counters", alice)
		}
	})

	t.Run("reports an unreadable configuration", func(t *testing.T) {
		dir := t.TempDir()
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  data_dir: relative\n")
		got := UsageForListing(Paths{
			Level:      LevelUser,
			StatusFile: filepath.Join(dir, "absent.json"),
			ConfigFile: configPath,
			DataDir:    filepath.Join(dir, "default"),
		})
		if got.Unavailable == "" || !strings.Contains(got.Unavailable, "relay.data_dir") {
			t.Fatalf("listing = %+v, want Unavailable naming relay.data_dir", got)
		}
		if got.Running || got.NoneSaved || len(got.Users) != 0 {
			t.Errorf("listing = %+v, want no users and no fallback", got)
		}
	})

	t.Run("system level applies the relay account rule to a named directory", func(t *testing.T) {
		const relayUID = 997
		previousLookup := lookupRelayAccountRule
		lookupRelayAccountRule = func() (uint32, uint32, error) { return relayUID, 998, nil }
		t.Cleanup(func() { lookupRelayAccountRule = previousLookup })

		dir := t.TempDir()
		named := filepath.Join(dir, "named-data")
		if err := os.Mkdir(named, 0o700); err != nil {
			t.Fatal(err)
		}
		usageSaveSnapshot(t, named, relayserver.UsageSnapshot{
			SavedAt: savedAt,
			Users:   map[string]relayserver.UserUsage{"alice": {BytesSent: 42}},
		})
		configPath := writeRelayFile(t, dir, "relay.yaml", "relay:\n  data_dir: "+named+"\n")
		previousOwner := fileOwner
		fileOwner = asOwner(relayUID)
		t.Cleanup(func() { fileOwner = previousOwner })

		got := UsageForListing(Paths{
			Level:      LevelSystem,
			StatusFile: filepath.Join(dir, "absent.json"),
			ConfigFile: configPath,
			DataDir:    "/var/lib/peers-relay",
		})
		if got.Unavailable != "" || got.NoneSaved {
			t.Fatalf("listing = %+v, want the relay account's usage file read", got)
		}
		if alice := got.Users["alice"]; alice.BytesSent != 42 {
			t.Errorf("alice = %+v, want the named directory's counters", alice)
		}
	})
}
