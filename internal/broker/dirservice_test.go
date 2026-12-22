package broker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// snapshotDir maps every entry under root to its kind, permission bits and, for
// a regular file, its bytes.
func snapshotDir(t *testing.T, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			out[rel] = fmt.Sprintf("dir:%04o", info.Mode().Perm())
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		out[rel] = fmt.Sprintf("file:%04o:%x", info.Mode().Perm(), data)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return out
}

func assertSnapshotEqual(t *testing.T, before, after map[string]string) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Errorf("directory changed:\nbefore: %v\nafter:  %v", before, after)
	}
}

func initTestDir(t *testing.T, alias string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "persist")
	fp, err := InitDir(p, alias)
	if err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	if len(fp) != 64 {
		t.Fatalf("InitDir fingerprint = %q, want 64 hex digits", fp)
	}
	return p
}

func dialDirClient(t *testing.T, d *Dir) localpb.LocalClient {
	t.Helper()
	cc, err := grpc.NewClient("passthrough:///dir",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return d.DialLocal(ctx)
		}))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return localpb.NewLocalClient(cc)
}

func readDirAudit(t *testing.T, dir string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "state", "audit.log"))
	if err != nil {
		t.Fatalf("reading audit log: %v", err)
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("parsing audit line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func seedDirPeer(t *testing.T, p, alias string) string {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate peer key: %v", err)
	}
	fp := pairing.FingerprintOf(pub)
	doc := map[string]any{
		"version": 1,
		"peers": []any{map[string]any{
			"fingerprint": fp.String(),
			"public_key":  base64.StdEncoding.EncodeToString(pub),
			"role":        "dialer",
			"paired_at":   "2026-01-01T00:00:00Z",
			"addresses": map[string]any{
				"pairing": "hostb.example:17443",
			},
		}},
	}
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p, "peers.json"), data, 0o600); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}
	observed, err := json.Marshal(map[string]any{
		"format": 1,
		"peers": []any{map[string]any{
			"fingerprint":    fp.String(),
			"alias":          alias,
			"last_connected": "",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(p, "state"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p, "state", "peers-observed.json"), observed, 0o600); err != nil {
		t.Fatalf("write peers-observed.json: %v", err)
	}
	return fp.String()
}

// TestOpenDirNotInitialised checks that an empty directory and one holding
// only config.yaml fail with ErrDirNotInitialised and stay unchanged.
func TestOpenDirNotInitialised(t *testing.T) {
	t.Run("empty directory", func(t *testing.T) {
		p := t.TempDir()
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatal(err)
		}
		before := snapshotDir(t, p)
		d, err := OpenDir(p, io.Discard)
		if d != nil {
			d.Close()
			t.Fatal("OpenDir returned a Dir for an empty directory")
		}
		if !errors.Is(err, ErrDirNotInitialised) {
			t.Fatalf("OpenDir error = %v, want ErrDirNotInitialised", err)
		}
		want := p + " is not initialised; run peers-broker init --dir " + p + " --alias <alias>"
		if got := err.Error(); got != want {
			t.Errorf("error = %q, want %q", got, want)
		}
		assertSnapshotEqual(t, before, snapshotDir(t, p))
	})

	t.Run("config.yaml only", func(t *testing.T) {
		p := t.TempDir()
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(p, "config.yaml"), []byte("broker:\n  alias: x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		before := snapshotDir(t, p)
		_, err := OpenDir(p, io.Discard)
		if !errors.Is(err, ErrDirNotInitialised) {
			t.Fatalf("OpenDir error = %v, want ErrDirNotInitialised", err)
		}
		assertSnapshotEqual(t, before, snapshotDir(t, p))
	})

	t.Run("missing directory", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "absent")
		_, err := OpenDir(p, io.Discard)
		if !errors.Is(err, ErrDirNotInitialised) {
			t.Fatalf("OpenDir error = %v, want ErrDirNotInitialised", err)
		}
		if _, statErr := os.Lstat(p); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("OpenDir created %s: %v", p, statErr)
		}
	})

	t.Run("relative path", func(t *testing.T) {
		_, err := OpenDir("relative/persist", io.Discard)
		if !errors.Is(err, ErrPersistDirUnusable) {
			t.Fatalf("OpenDir error = %v, want ErrPersistDirUnusable", err)
		}
	})
}

// TestInitDirInitialises checks that InitDir creates P, the identity, the
// config alias and state/, refuses a second InitDir with the held fingerprint
// leaving every file unchanged, and refuses an invalid alias or relative path
// without creating anything.
func TestInitDirInitialises(t *testing.T) {
	t.Run("creates the directory", func(t *testing.T) {
		parent := t.TempDir()
		p := filepath.Join(parent, "persist")
		fp, err := InitDir(p, "ci-runner")
		if err != nil {
			t.Fatalf("InitDir: %v", err)
		}
		if len(fp) != 64 {
			t.Fatalf("fingerprint = %q, want 64 hex digits", fp)
		}
		assertPerm(t, p, 0o700)
		for _, name := range []string{"identity.key", "identity.crt", "config.yaml"} {
			path := filepath.Join(p, name)
			assertPerm(t, path, 0o600)
			if fi, err := os.Lstat(path); err != nil || fi.Size() == 0 {
				t.Errorf("%s is missing or empty: %v", name, err)
			}
		}
		configData, err := os.ReadFile(filepath.Join(p, "config.yaml"))
		if err != nil {
			t.Fatalf("read config.yaml: %v", err)
		}
		if !strings.Contains(string(configData), "alias: ci-runner") {
			t.Errorf("config.yaml = %q, want it to hold alias ci-runner", configData)
		}
		stateDir := filepath.Join(p, "state")
		assertPerm(t, stateDir, 0o700)
		holderPath := filepath.Join(stateDir, "lock")
		assertPerm(t, holderPath, 0o600)
		if data, err := os.ReadFile(holderPath); err != nil {
			t.Fatalf("read P/state/lock: %v", err)
		} else if got, want := string(data), fmt.Sprintf("dir %d\n", os.Getpid()); got != want {
			t.Errorf("P/state/lock = %q, want %q", got, want)
		}
		if _, err := os.Lstat(filepath.Join(p, "lock")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("P/lock was created: %v", err)
		}

		before := snapshotDir(t, p)
		fp2, err := InitDir(p, "another")
		if !errors.Is(err, ErrDirInitialised) {
			t.Fatalf("second InitDir error = %v, want ErrDirInitialised", err)
		}
		if fp2 != "" {
			t.Errorf("second InitDir fingerprint = %q, want empty", fp2)
		}
		if !strings.Contains(err.Error(), fp) {
			t.Errorf("second InitDir error = %q, want it to name fingerprint %s", err.Error(), fp)
		}
		assertSnapshotEqual(t, before, snapshotDir(t, p))
	})

	t.Run("invalid alias creates nothing", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "persist")
		if _, err := InitDir(p, "not valid!"); err == nil {
			t.Fatal("InitDir succeeded with an invalid alias")
		}
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("P was created for an invalid alias: %v", err)
		}
		if _, err := InitDir(p, ""); err == nil {
			t.Fatal("InitDir succeeded with an empty alias")
		}
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("P was created for an empty alias: %v", err)
		}
	})

	t.Run("relative path", func(t *testing.T) {
		_, err := InitDir("relative/persist", "alias")
		if !errors.Is(err, ErrPersistDirUnusable) {
			t.Fatalf("InitDir error = %v, want ErrPersistDirUnusable", err)
		}
	})

	t.Run("missing parent", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "absent", "persist")
		_, err := InitDir(p, "alias")
		if msg := wantPersistDirUnusable(t, err); !strings.Contains(msg, "cannot be created") {
			t.Errorf("error = %q, want it to name the failed creation", msg)
		}
	})
}

// TestInitDirRefusalLeavesDirectoryUnchanged checks that a refused InitDir on
// an initialised directory with another process's holder record and loose
// modes, and on a checked-out directory without state/, leaves every entry's
// content, mode and file set unchanged.
func TestInitDirRefusalLeavesDirectoryUnchanged(t *testing.T) {
	t.Run("another process holder record", func(t *testing.T) {
		p := initTestDir(t, "first")
		if err := os.WriteFile(filepath.Join(p, "state", "lock"), []byte("dir 424242\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatal(err)
		}
		before := snapshotDir(t, p)
		_, err := InitDir(p, "other")
		if !errors.Is(err, ErrDirInitialised) {
			t.Fatalf("InitDir error = %v, want ErrDirInitialised", err)
		}
		assertSnapshotEqual(t, before, snapshotDir(t, p))
	})

	t.Run("no state directory", func(t *testing.T) {
		p := initTestDir(t, "first")
		if err := os.RemoveAll(filepath.Join(p, "state")); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"identity.key", "identity.crt", "config.yaml"} {
			if err := os.Chmod(filepath.Join(p, name), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		before := snapshotDir(t, p)
		_, err := InitDir(p, "other")
		if !errors.Is(err, ErrDirInitialised) {
			t.Fatalf("InitDir error = %v, want ErrDirInitialised", err)
		}
		assertSnapshotEqual(t, before, snapshotDir(t, p))
		if _, statErr := os.Lstat(filepath.Join(p, "state")); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("refused InitDir created state/: %v", statErr)
		}
	})
}

// TestInitDirWarnsFormerLock checks that InitDir warns about a state file an
// earlier release left directly in P without changing it.
func TestInitDirWarnsFormerLock(t *testing.T) {
	p := filepath.Join(t.TempDir(), "persist")
	if err := os.Mkdir(p, 0o700); err != nil {
		t.Fatal(err)
	}
	formerLock := filepath.Join(p, "lock")
	if err := os.WriteFile(formerLock, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	logs := captureDefaultLogger(t)
	if _, err := InitDir(p, "warn-init"); err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	ignored := false
	for _, rec := range decodeLogLines(t, logs.String()) {
		if rec["event"] == EvStateFileIgnored && rec["file"] == formerLock {
			ignored = true
		}
	}
	if !ignored {
		t.Errorf("InitDir wrote no state_file_ignored line for %s: %s", formerLock, logs.String())
	}
	if data, err := os.ReadFile(formerLock); err != nil || string(data) != "old\n" {
		t.Errorf("former P/lock changed: %q, %v", data, err)
	}
}

// TestInitDirAndOpenDirHeldDirectory checks that OpenDir and InitDir on a held
// P return ErrPersistDirInUse with the command text for mcp and dir holders,
// leave P unchanged byte for byte including the holder record, and that a held
// P without state/ gets no state directory from a refused InitDir.
func TestInitDirAndOpenDirHeldDirectory(t *testing.T) {
	pid := os.Getpid()
	for _, tc := range []struct {
		name   string
		holder string
		want   func(p string) string
	}{
		{
			name:   "mcp holder",
			holder: persistHolderSession,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by the embedded Broker of MCP server process %d; end that session first", p, pid)
			},
		},
		{
			name:   "dir holder",
			holder: persistHolderCommand,
			want: func(p string) string {
				return fmt.Sprintf("the persistence directory %s is in use by a peers command given --dir, process %d; retry when it ends", p, pid)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := initTestDir(t, "held")
			lock, err := openPersistDirAs(p, "", "", tc.holder, false)
			if err != nil {
				t.Fatalf("holding P: %v", err)
			}
			defer lock.Release()
			if err := os.Chmod(p, 0o755); err != nil {
				t.Fatal(err)
			}
			holderPath := filepath.Join(p, "state", "lock")
			holderBefore, err := os.ReadFile(holderPath)
			if err != nil {
				t.Fatalf("read holder record: %v", err)
			}
			wantHolder := fmt.Sprintf("%s %d\n", tc.holder, pid)
			if string(holderBefore) != wantHolder {
				t.Fatalf("holder record = %q, want %q", holderBefore, wantHolder)
			}
			before := snapshotDir(t, p)
			if _, err := OpenDir(p, io.Discard); !errors.Is(err, ErrPersistDirInUse) {
				t.Fatalf("OpenDir error = %v, want ErrPersistDirInUse", err)
			} else if err.Error() != tc.want(p) {
				t.Errorf("OpenDir error = %q, want %q", err.Error(), tc.want(p))
			}
			assertPerm(t, p, 0o755)
			assertSnapshotEqual(t, before, snapshotDir(t, p))
			if _, err := InitDir(p, "other"); !errors.Is(err, ErrPersistDirInUse) {
				t.Fatalf("InitDir error = %v, want ErrPersistDirInUse", err)
			} else if err.Error() != tc.want(p) {
				t.Errorf("InitDir error = %q, want %q", err.Error(), tc.want(p))
			}
			assertPerm(t, p, 0o755)
			holderAfter, err := os.ReadFile(holderPath)
			if err != nil {
				t.Fatalf("read holder record after InitDir: %v", err)
			}
			if !bytes.Equal(holderBefore, holderAfter) {
				t.Errorf("holder record changed: before %q, after %q", holderBefore, holderAfter)
			}
			assertSnapshotEqual(t, before, snapshotDir(t, p))
			configData, err := os.ReadFile(filepath.Join(p, "config.yaml"))
			if err != nil {
				t.Fatalf("read config.yaml: %v", err)
			}
			if !strings.Contains(string(configData), "alias: held") {
				t.Errorf("config.yaml changed on a held InitDir: %q", configData)
			}
		})
	}

	t.Run("held without state directory", func(t *testing.T) {
		p := newPersistDir(t)
		lock, err := openPersistDirAs(p, "", "", persistHolderSession, true)
		if err != nil {
			t.Fatalf("holding P: %v", err)
		}
		defer lock.Release()
		stateDir := filepath.Join(p, "state")
		if err := os.Remove(filepath.Join(stateDir, "lock")); err != nil {
			t.Fatalf("remove holder record: %v", err)
		}
		if err := os.Remove(stateDir); err != nil {
			t.Fatalf("remove state directory: %v", err)
		}
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatal(err)
		}
		before := snapshotDir(t, p)
		_, err = InitDir(p, "other")
		if !errors.Is(err, ErrPersistDirInUse) {
			t.Fatalf("InitDir error = %v, want ErrPersistDirInUse", err)
		}
		if want := fmt.Sprintf("the persistence directory %s is in use by another process", p); err.Error() != want {
			t.Errorf("InitDir error = %q, want %q", err.Error(), want)
		}
		if _, statErr := os.Lstat(stateDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("refused InitDir created state/: %v", statErr)
		}
		assertSnapshotEqual(t, before, snapshotDir(t, p))
	})
}

// TestOpenDirWarnsOnRepairsAndFormerLock checks that OpenDir writes warnings
// to its logOutput: mode_repaired for P and config.yaml, and state_file_ignored
// once for a former P/lock.
func TestOpenDirWarnsOnRepairsAndFormerLock(t *testing.T) {
	p := initTestDir(t, "warn")
	if err := os.Chmod(p, 0o755); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(p, "config.yaml")
	if err := os.Chmod(configPath, 0o644); err != nil {
		t.Fatal(err)
	}
	formerLock := filepath.Join(p, "lock")
	if err := os.WriteFile(formerLock, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(p, "state")
	for _, dir := range []string{p, stateDir} {
		plantTempFiles(t, dir, staleTempNames)
		plantTempFiles(t, dir, keptTempNames)
	}
	previous := slog.Default()
	logs := &syncBuffer{}
	d, err := OpenDir(p, logs)
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	t.Cleanup(d.Close)
	if slog.Default() != previous {
		t.Fatal("OpenDir changed slog.Default")
	}

	assertPerm(t, p, 0o700)
	assertPerm(t, configPath, 0o600)
	for _, dir := range []string{p, stateDir} {
		assertTempFiles(t, dir, staleTempNames, false)
		assertTempFiles(t, dir, keptTempNames, true)
	}
	var repairs []string
	var ignored []string
	for _, rec := range decodeLogLines(t, logs.String()) {
		switch rec["event"] {
		case "mode_repaired":
			path, _ := rec["path"].(string)
			repairs = append(repairs, path)
		case EvStateFileIgnored:
			file, _ := rec["file"].(string)
			ignored = append(ignored, file)
		}
	}
	if !reflect.DeepEqual(repairs, []string{p, configPath}) {
		t.Errorf("mode_repaired paths = %v, want [%s %s]", repairs, p, configPath)
	}
	if !reflect.DeepEqual(ignored, []string{formerLock}) {
		t.Errorf("state_file_ignored files = %v, want [%s]", ignored, formerLock)
	}
}

// TestOpenDirReleasesLockOnFailure checks that OpenDir releases the lock on P
// when LoadEmbedded or the pairing open fails after the lock is taken.
func TestOpenDirReleasesLockOnFailure(t *testing.T) {
	assertUnlocked := func(t *testing.T, p string) {
		t.Helper()
		f, err := os.Open(p)
		if err != nil {
			t.Fatalf("open P: %v", err)
		}
		defer func() { _ = f.Close() }()
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			t.Fatalf("the persistence directory is still locked: %v", err)
		}
		if err := unix.Flock(int(f.Fd()), unix.LOCK_UN); err != nil {
			t.Fatalf("unlock P: %v", err)
		}
	}

	t.Run("LoadEmbedded failure", func(t *testing.T) {
		p := initTestDir(t, "broken-config")
		if err := os.WriteFile(filepath.Join(p, "config.yaml"), []byte("broker: [unclosed\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenDir(p, io.Discard); err == nil {
			t.Fatal("OpenDir succeeded with an invalid config.yaml")
		}
		assertUnlocked(t, p)
	})

	t.Run("pairing open failure", func(t *testing.T) {
		p := initTestDir(t, "broken-pairing")
		original := dirPairingOpen
		dirPairingOpen = func(pairing.Transport) (*pairing.Pairing, error) {
			return nil, errors.New("pairing open failed")
		}
		t.Cleanup(func() { dirPairingOpen = original })
		if _, err := OpenDir(p, io.Discard); err == nil {
			t.Fatal("OpenDir succeeded when pairing open failed")
		}
		assertUnlocked(t, p)
	})
}

// TestOpenDirService checks the served calls through DialLocal, the refusals of
// every other call, persistence of SetConfig across Close and OpenDir, the
// audit record path, Disconnect, and that no link or outbound connection starts.
func TestOpenDirService(t *testing.T) {
	originalOpen := dirPairingOpen
	var gotTransport pairing.Transport
	dirPairingOpen = func(t pairing.Transport) (*pairing.Pairing, error) {
		gotTransport = t
		return originalOpen(t)
	}
	t.Cleanup(func() { dirPairingOpen = originalOpen })

	p := initTestDir(t, "dir-one")
	seedDirPeer(t, p, "hostB")
	logs := &syncBuffer{}
	d, err := OpenDir(p, logs)
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	t.Cleanup(d.Close)
	if _, ok := gotTransport.(dirNoDialTransport); !ok {
		t.Fatalf("pairing transport = %T, want dirNoDialTransport", gotTransport)
	}
	if d.b.deps.PeerLinks != nil {
		t.Errorf("the directory service has a link: %T", d.b.deps.PeerLinks)
	}
	if err := (dirNoDialTransport{}).PairDial(context.Background(), "127.0.0.1:1", nil, nil); !errors.Is(err, pairing.ErrDialFailed) {
		t.Errorf("dirNoDialTransport.PairDial = %v, want ErrDialFailed", err)
	}

	client := dialDirClient(t, d)
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()

	hello, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion})
	if err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if hello.GetLevel() != localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED {
		t.Errorf("Hello level = %v, want SERVICE_LEVEL_EMBEDDED", hello.GetLevel())
	}
	got, err := client.GetConfig(ctx, &localpb.GetConfigRequest{Key: "broker.alias"})
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	if len(got.GetEntries()) != 1 || got.GetEntries()[0].GetValue().GetStringValue() != "dir-one" {
		t.Fatalf("GetConfig broker.alias = %v, want dir-one", got.GetEntries())
	}

	setResp, err := client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "broker.alias", Value: "ci-2"})
	if err != nil {
		t.Fatalf("SetConfig broker.alias: %v", err)
	}
	if got := setResp.GetOldValue().GetStringValue(); got != "dir-one" {
		t.Errorf("SetConfig old = %q, want dir-one", got)
	}
	if got := setResp.GetNewValue().GetStringValue(); got != "ci-2" {
		t.Errorf("SetConfig new = %q, want ci-2", got)
	}

	audit := readDirAudit(t, p)
	foundSet := false
	for _, rec := range audit {
		if rec["event"] == "config_set" && rec["key"] == "broker.alias" {
			foundSet = true
			if rec["account"] == "" || rec["account"] == nil {
				t.Errorf("config_set audit record has no account: %v", rec)
			}
		}
	}
	if !foundSet {
		t.Errorf("the config_set record is absent from P/state/audit.log: %v", audit)
	}

	_, err = client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "broker.listen", Value: "127.0.0.1:17443"})
	detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	if !strings.Contains(detail.GetMessage(), "cannot be set") {
		t.Errorf("fixed key refusal = %q, want it to say cannot be set", detail.GetMessage())
	}
	_, err = client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "relays.r.address", Value: "relay.example.com:443"})
	detail = wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	if !strings.Contains(detail.GetMessage(), "relay entries of an embedded Broker") {
		t.Errorf("relay key refusal = %q, want the embedded relay text", detail.GetMessage())
	}

	if _, err := client.Disconnect(ctx, &localpb.DisconnectRequest{Broker: "hostB"}); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	peersData, err := os.ReadFile(filepath.Join(p, "peers.json"))
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var peersDoc struct {
		Peers []json.RawMessage `json:"peers"`
	}
	if err := json.Unmarshal(peersData, &peersDoc); err != nil {
		t.Fatalf("parse peers.json: %v", err)
	}
	if len(peersDoc.Peers) != 0 {
		t.Errorf("peers.json still holds %d peers after Disconnect", len(peersDoc.Peers))
	}

	unserved := []struct {
		name string
		call func() error
	}{
		{"Status", func() error {
			_, err := client.Status(ctx, &localpb.StatusRequest{})
			return err
		}},
		{"CreatePairingKey", func() error {
			_, err := client.CreatePairingKey(ctx, &localpb.CreatePairingKeyRequest{})
			return err
		}},
		{"Connect", func() error {
			_, err := client.Connect(ctx, &localpb.ConnectRequest{Address: "hostb.example:17443", Key: "k"})
			return err
		}},
		{"ExportCard", func() error {
			_, err := client.ExportCard(ctx, &localpb.ExportCardRequest{})
			return err
		}},
	}
	wantUnserved := "no Broker runs on persistence directory " + p + "; this command needs a running Broker"
	for _, tc := range unserved {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("%s code = %v, want InvalidArgument (%v)", tc.name, status.Code(err), err)
			}
			detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
			if got := detail.GetMessage(); got != wantUnserved {
				t.Errorf("%s message = %q, want %q", tc.name, got, wantUnserved)
			}
		})
	}
	t.Run("Audit", func(t *testing.T) {
		stream, err := client.Audit(ctx, &localpb.AuditRequest{})
		if err == nil {
			_, err = stream.Recv()
		}
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Audit code = %v, want InvalidArgument (%v)", status.Code(err), err)
		}
		detail := wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		if got := detail.GetMessage(); got != wantUnserved {
			t.Errorf("Audit message = %q, want %q", got, wantUnserved)
		}
	})

	d.Close()
	if _, err := d.DialLocal(ctx); !errors.Is(err, errDirClosed) {
		t.Errorf("DialLocal after Close = %v, want errDirClosed", err)
	}

	second, err := OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("second OpenDir: %v", err)
	}
	t.Cleanup(second.Close)
	client2 := dialDirClient(t, second)
	got, err = client2.GetConfig(ctx, &localpb.GetConfigRequest{Key: "broker.alias"})
	if err != nil {
		t.Fatalf("second GetConfig: %v", err)
	}
	if len(got.GetEntries()) != 1 || got.GetEntries()[0].GetValue().GetStringValue() != "ci-2" {
		t.Errorf("broker.alias after restart = %v, want ci-2", got.GetEntries())
	}
}

// TestDirCommandsLoadOffline checks that InitDir, a second InitDir's
// fingerprint lookup and OpenDir load a directory whose relays.yaml stores an
// api_key or names an unset variable without resolving either, and that the
// relay key remains reported as set.
func TestDirCommandsLoadOffline(t *testing.T) {
	t.Setenv("PEERS_TEST_OFFLINE_UNSET", "")
	const storedKey = "prk_" + "0123456789abcdefghjkmnpqrstvwxyz0123456789abcdefghjk"
	p := filepath.Join(t.TempDir(), "persist")
	fp, err := InitDir(p, "offline-host")
	if err != nil {
		t.Fatalf("InitDir: %v", err)
	}
	relaysPath := filepath.Join(p, "relays.yaml")
	body := "relays:\n  r:\n    address: r.example.net:17444\n    api_key: " + storedKey + "\n  v:\n    address: v.example.net:17444\n    api_key_env: PEERS_TEST_OFFLINE_UNSET\n"
	if err := os.WriteFile(relaysPath, []byte(body), 0o600); err != nil {
		t.Fatalf("write relays.yaml: %v", err)
	}

	d, err := OpenDir(p, io.Discard)
	if err != nil {
		t.Fatalf("OpenDir with stored relay key: %v", err)
	}
	client := dialDirClient(t, d)
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()
	resp, err := client.GetConfig(ctx, &localpb.GetConfigRequest{Key: "relays.r.api_key"})
	if err != nil {
		t.Fatalf("GetConfig relays.r.api_key: %v", err)
	}
	if len(resp.GetEntries()) != 1 {
		t.Fatalf("GetConfig relays.r.api_key entries = %d, want 1", len(resp.GetEntries()))
	}
	secret, ok := resp.GetEntries()[0].GetValue().GetValue().(*localpb.ConfigValue_SecretIsSet)
	if !ok || !secret.SecretIsSet {
		t.Errorf("relays.r.api_key value = %v, want a set secret", resp.GetEntries()[0].GetValue())
	}
	d.Close()

	if _, err := InitDir(p, "again"); !errors.Is(err, ErrDirInitialised) || !strings.Contains(err.Error(), fp) {
		t.Errorf("second InitDir on offline directory = %v, want ErrDirInitialised naming %s", err, fp)
	}
	// InitDir itself also loads a pre-existing relays.yaml offline.
	q := filepath.Join(t.TempDir(), "pre-existing")
	if err := os.Mkdir(q, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(q, "relays.yaml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InitDir(q, "pre-existing"); err != nil {
		t.Fatalf("InitDir on directory storing a relay key: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(q, "relays.yaml")); err != nil || string(data) != body {
		t.Errorf("relays.yaml changed during InitDir: %q, %v", data, err)
	}
}

// TestOpenDirListBrokers checks that the directory service lists the peers of
// peers.json with their observed alias, role and fallback addresses, leaves
// link state and reachability unspecified, falls back to the recorded list
// when P/state is empty, and lists none in an empty directory.
func TestOpenDirListBrokers(t *testing.T) {
	type fixturePeer struct {
		fp, pub, role, pairing string
		recorded               []map[string]any
		observed               []map[string]any
		alias                  string
	}
	makePeer := func(role, pairingAddr string, recorded []map[string]any, alias string, observed []map[string]any) fixturePeer {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return fixturePeer{
			fp:       pairing.FingerprintOf(pub).String(),
			pub:      base64.StdEncoding.EncodeToString(pub),
			role:     role,
			pairing:  pairingAddr,
			recorded: recorded,
			alias:    alias,
			observed: observed,
		}
	}
	dialer := makePeer("dialer", "paired.example:17443", []map[string]any{{"kind": "direct", "addr": "recorded.example:17443"}}, "dialerHost", []map[string]any{{"kind": "direct", "addr": "observed.example:17443"}})
	cardAcceptor := makePeer("acceptor", "", []map[string]any{{"kind": "direct", "addr": "card.example:17443"}}, "cardHost", nil)
	acceptedAcceptor := makePeer("acceptor", "", nil, "acceptedHost", nil)
	peers := []fixturePeer{dialer, cardAcceptor, acceptedAcceptor}

	p := initTestDir(t, "list-host")
	var peerRecords, observedRecords []any
	for _, peer := range peers {
		rec := map[string]any{
			"fingerprint": peer.fp,
			"public_key":  peer.pub,
			"role":        peer.role,
			"paired_at":   "2026-01-01T00:00:00Z",
		}
		addresses := map[string]any{}
		if peer.pairing != "" {
			addresses["pairing"] = peer.pairing
		}
		if len(peer.recorded) > 0 {
			addresses["recorded"] = peer.recorded
		}
		if len(addresses) > 0 {
			rec["addresses"] = addresses
		}
		peerRecords = append(peerRecords, rec)
		obs := map[string]any{"fingerprint": peer.fp, "alias": peer.alias, "last_connected": ""}
		if peer.observed != nil {
			obs["peer"] = peer.observed
		}
		observedRecords = append(observedRecords, obs)
	}
	writeJSON := func(path string, doc any) {
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeJSON(filepath.Join(p, "peers.json"), map[string]any{"version": 1, "peers": peerRecords})
	writeJSON(filepath.Join(p, "state", "peers-observed.json"), map[string]any{"format": 1, "peers": observedRecords})

	check := func(openDir string, wantObserved bool) {
		t.Helper()
		d, err := OpenDir(openDir, io.Discard)
		if err != nil {
			t.Fatalf("OpenDir: %v", err)
		}
		defer d.Close()
		client := dialDirClient(t, d)
		ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
		defer cancel()
		resp, err := client.ListBrokers(ctx, &localpb.ListBrokersRequest{})
		if err != nil {
			t.Fatalf("ListBrokers: %v", err)
		}
		if len(resp.GetBrokers()) != 3 {
			t.Fatalf("brokers = %d, want 3", len(resp.GetBrokers()))
		}
		if len(resp.GetRelays()) != 0 {
			t.Errorf("relays = %v, want none", resp.GetRelays())
		}
		if resp.GetLocal() == nil {
			t.Fatal("ListBrokers omitted local state")
		}
		byFP := make(map[string]*localpb.BrokerInfo, 3)
		for _, info := range resp.GetBrokers() {
			byFP[fmt.Sprintf("%x", info.GetFingerprint())] = info
			if info.GetLinkState() != localpb.LinkState_LINK_STATE_UNSPECIFIED ||
				info.GetReachability() != localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED ||
				info.GetLinkPath() != localpb.LinkPath_LINK_PATH_UNSPECIFIED {
				t.Errorf("%s has link or reachability state: %v %v %v", info.GetAlias(), info.GetLinkState(), info.GetReachability(), info.GetLinkPath())
			}
		}
		wantAddrs := map[string][]string{
			dialer.fp:           {"recorded.example:17443"},
			cardAcceptor.fp:     {"card.example:17443"},
			acceptedAcceptor.fp: {},
		}
		if wantObserved {
			wantAddrs[dialer.fp] = []string{"observed.example:17443"}
		}
		wantRole := map[string]localpb.PeerRole{
			dialer.fp:           localpb.PeerRole_PEER_ROLE_DIALER,
			cardAcceptor.fp:     localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			acceptedAcceptor.fp: localpb.PeerRole_PEER_ROLE_ACCEPTOR,
		}
		for fp, info := range byFP {
			if info.GetRole() != wantRole[fp] {
				t.Errorf("peer %s role = %v, want %v", fp, info.GetRole(), wantRole[fp])
			}
			var got []string
			for _, a := range info.GetAdvertisedAddresses() {
				got = append(got, a.GetKind()+" "+a.GetAddr())
			}
			want := wantAddrs[fp]
			if len(got) != len(want) {
				t.Errorf("peer %s addresses = %v, want %v", fp, got, want)
			} else {
				for i := range got {
					if got[i] != "direct "+want[i] {
						t.Errorf("peer %s addresses = %v, want %v", fp, got, want)
						break
					}
				}
			}
		}
		if wantObserved {
			if got := byFP[dialer.fp].GetAlias(); got != "dialerHost" {
				t.Errorf("dialer alias = %q, want dialerHost", got)
			}
			if got := byFP[cardAcceptor.fp].GetAlias(); got != "cardHost" {
				t.Errorf("card acceptor alias = %q, want cardHost", got)
			}
			if got := byFP[acceptedAcceptor.fp].GetAlias(); got != "acceptedHost" {
				t.Errorf("accepted acceptor alias = %q, want acceptedHost", got)
			}
		}
	}

	check(p, true)

	if err := os.Remove(filepath.Join(p, "state", "peers-observed.json")); err != nil {
		t.Fatalf("remove peers-observed.json: %v", err)
	}
	check(p, false)

	empty := initTestDir(t, "empty-list")
	ed, err := OpenDir(empty, io.Discard)
	if err != nil {
		t.Fatalf("OpenDir empty: %v", err)
	}
	defer ed.Close()
	client := dialDirClient(t, ed)
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()
	resp, err := client.ListBrokers(ctx, &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers empty: %v", err)
	}
	if len(resp.GetBrokers()) != 0 {
		t.Errorf("an empty directory listed %d brokers", len(resp.GetBrokers()))
	}
}
