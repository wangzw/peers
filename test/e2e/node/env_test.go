package node

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// envMap turns NAME=value entries into a map for the ProcessEnv tests.
func envMap(env []string) map[string]string {
	m := make(map[string]string, len(env))
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		m[name] = value
	}
	return m
}

// mustProcessEnv runs ProcessEnv and fails the test on an error.
func mustProcessEnv(t *testing.T, env BaseEnv, more map[string]string) map[string]string {
	t.Helper()
	out, err := env.ProcessEnv(more)
	if err != nil {
		t.Fatalf("ProcessEnv: %v", err)
	}
	return envMap(out)
}

// TestProcessEnvAllocatesPerProcessDir checks that ProcessEnv gives each
// launched process a directory of its own beneath the coverage root, leaves
// the environment without GOCOVERDIR when coverage is off, keeps a caller's
// explicit GOCOVERDIR, and does not mutate the BaseEnv it reads.
func TestProcessEnvAllocatesPerProcessDir(t *testing.T) {
	root := t.TempDir()
	base := BaseEnv{Home: "/home/peer", Path: "/usr/bin", Extra: map[string]string{"GOCOVERDIR": root}}

	a := mustProcessEnv(t, base, nil)
	b := mustProcessEnv(t, base, map[string]string{"PEERS_TEST_HOME": "peer"})
	if got := a["GOCOVERDIR"]; got == "" || !strings.HasPrefix(got, root+string(os.PathSeparator)) {
		t.Fatalf("GOCOVERDIR = %q, want a directory beneath %s", got, root)
	}
	if a["GOCOVERDIR"] == b["GOCOVERDIR"] {
		t.Fatalf("two processes share the coverage directory %q", a["GOCOVERDIR"])
	}
	if info, err := os.Stat(a["GOCOVERDIR"]); err != nil || !info.IsDir() {
		t.Fatalf("allocated directory %q is missing: %v", a["GOCOVERDIR"], err)
	}
	if base.Extra["GOCOVERDIR"] != root {
		t.Fatalf("ProcessEnv mutated Extra: %v", base.Extra)
	}

	if got := mustProcessEnv(t, BaseEnv{Home: "/home/peer"}, nil); got["GOCOVERDIR"] != "" {
		t.Fatalf("GOCOVERDIR without a coverage root = %q, want it absent", got["GOCOVERDIR"])
	}

	explicit := mustProcessEnv(t, base, map[string]string{"GOCOVERDIR": "/explicit"})
	if explicit["GOCOVERDIR"] != "/explicit" {
		t.Fatalf("explicit GOCOVERDIR = %q, want /explicit", explicit["GOCOVERDIR"])
	}
}

// TestProcessCoverDirSharesMarkedRoot checks that a container node's coverage
// root, which the harness created on the host as the account running the tests
// and marked, is the directory each process inside writes into. Without the
// marker a process created its own directory, owned by the container account,
// which the round's `chmod go-w` cleanup could not chmod.
func TestProcessCoverDirSharesMarkedRoot(t *testing.T) {
	root := t.TempDir()
	// Write the marker the harness writes, so the test also builds against a
	// ProcessCoverDir that ignored it.
	if err := os.WriteFile(filepath.Join(root, ".cover-shared"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	dir, err := ProcessCoverDir(root)
	if err != nil {
		t.Fatalf("ProcessCoverDir: %v", err)
	}
	if dir != root {
		t.Fatalf("ProcessCoverDir returned %q, want the marked root %q", dir, root)
	}
}

// TestProcessCoverDirCreatesForHostNode checks that a host-local node, whose
// root carries no marker, still gets a fresh directory of its own per process.
func TestProcessCoverDirCreatesForHostNode(t *testing.T) {
	root := t.TempDir()
	a, err := ProcessCoverDir(root)
	if err != nil {
		t.Fatalf("ProcessCoverDir: %v", err)
	}
	b, err := ProcessCoverDir(root)
	if err != nil {
		t.Fatalf("ProcessCoverDir: %v", err)
	}
	if a == b {
		t.Fatalf("two processes share the directory %q", a)
	}
}

// TestProcessEnvFailsWhenDirCannotBeCreated checks that a coverage root that
// cannot be created beneath fails the launch instead of silently falling back
// to the shared root, which would reopen the counter-file collision.
func TestProcessEnvFailsWhenDirCannotBeCreated(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	base := BaseEnv{Home: "/home/peer", Path: "/usr/bin", Extra: map[string]string{"GOCOVERDIR": missing}}

	out, err := base.ProcessEnv(nil)
	if err == nil {
		t.Fatalf("ProcessEnv succeeded over an unusable root and returned %v", out)
	}
	if out != nil {
		t.Fatalf("ProcessEnv returned an environment alongside the error: %v", out)
	}
}

// TestBaseEnvSetsSSLCertDir checks that the environment points SSL_CERT_DIR at
// the trust directory and that an empty value in Extra or more removes it.
func TestBaseEnvSetsSSLCertDir(t *testing.T) {
	base := BaseEnv{Home: "/home/peer", Path: "/usr/bin"}
	want := "SSL_CERT_DIR=" + TrustDir
	env := base.Build(nil)
	found := false
	for _, entry := range env {
		if entry == want {
			found = true
		}
	}
	if !found {
		t.Fatalf("environment = %v, want it to hold %q", env, want)
	}

	base.Extra = map[string]string{"SSL_CERT_DIR": ""}
	if env := base.Build(nil); hasEnv(env, "SSL_CERT_DIR") {
		t.Errorf("environment with an empty Extra value = %v, want no SSL_CERT_DIR", env)
	}

	base.Extra = nil
	if env := base.Build(map[string]string{"SSL_CERT_DIR": ""}); hasEnv(env, "SSL_CERT_DIR") {
		t.Errorf("environment with an empty more value = %v, want no SSL_CERT_DIR", env)
	}
}

func hasEnv(env []string, name string) bool {
	for _, entry := range env {
		if strings.HasPrefix(entry, name+"=") {
			return true
		}
	}
	return false
}

// TestBaseEnvSetsInboundLimitInterval checks that the environment sets the long
// inbound quota refill interval.
func TestBaseEnvSetsInboundLimitInterval(t *testing.T) {
	env := BaseEnv{Home: "/home/peer", Path: "/usr/bin"}.Build(nil)
	want := testInboundLimitIntervalEnv + "=" + testInboundLimitInterval
	for _, entry := range env {
		if strings.HasPrefix(entry, testInboundLimitIntervalEnv+"=") {
			if entry != want {
				t.Fatalf("environment holds %q, want %q", entry, want)
			}
			return
		}
	}
	t.Fatalf("environment does not hold %q", want)
}

// TestBaseEnvCarriesGitCeiling checks that the ceiling the gate exported
// reaches the processes under test, and that no empty value is set when the
// gate did not export one.
func TestBaseEnvCarriesGitCeiling(t *testing.T) {
	const ceiling = "/src/.tmp/tmp.123"
	t.Setenv(GitCeilingEnv, ceiling)

	env := BaseEnv{Home: "/home/peer", Path: "/usr/bin"}.Build(nil)
	want := GitCeilingEnv + "=" + ceiling
	found := false
	for _, entry := range env {
		if entry == want {
			found = true
		}
	}
	if !found {
		t.Fatalf("environment = %v, want it to hold %q", env, want)
	}

	if env := (BaseEnv{Home: "/home/peer", Path: "/usr/bin"}).Build(map[string]string{GitCeilingEnv: ""}); hasEnv(env, GitCeilingEnv) {
		t.Errorf("environment with an empty more value = %v, want no %s", env, GitCeilingEnv)
	}

	t.Setenv(GitCeilingEnv, "")
	if env := (BaseEnv{Home: "/home/peer", Path: "/usr/bin"}).Build(nil); hasEnv(env, GitCeilingEnv) {
		t.Errorf("environment = %v, want no %s when the gate exported none", env, GitCeilingEnv)
	}
}
