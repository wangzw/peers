//go:build e2e

package syscontainer

import (
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"gopkg.in/yaml.v3"
)

// TestSystemCoverageOverride checks the override written for the system
// topology: every service mounts a coverage directory of its own beneath the
// round directory and names it in both variables, and the two systemd services
// mount the DefaultEnvironment drop-in.
func TestSystemCoverageOverride(t *testing.T) {
	hostDir := t.TempDir()
	t.Setenv(harness.CoverageDirEnv, hostDir)
	dir := t.TempDir()

	overridePath, forward := writeSystemCoverage(t, dir)
	if want := harness.CoverageDirEnv + "=" + harness.CoverMountPath; forward != want {
		t.Fatalf("forwarded entry = %q, want %q", forward, want)
	}

	dropInPath := filepath.Join(dir, systemdCoverDropInName)
	dropIn, err := os.ReadFile(dropInPath)
	if err != nil {
		t.Fatalf("reading the systemd drop-in: %v", err)
	}
	const wantDropIn = "[Manager]\nDefaultEnvironment=GOCOVERDIR=/e2e-cover\n"
	if string(dropIn) != wantDropIn {
		t.Fatalf("systemd drop-in = %q, want %q", dropIn, wantDropIn)
	}

	data, err := os.ReadFile(overridePath)
	if err != nil {
		t.Fatalf("reading the override: %v", err)
	}
	var doc struct {
		Services map[string]struct {
			Environment map[string]string `yaml:"environment"`
			Volumes     []string          `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing the override %q: %v", data, err)
	}

	services := []string{string(Plain), string(Systemd), string(pairHostB)}
	if len(doc.Services) != len(services) {
		t.Fatalf("override declares %d services, want %d: %v", len(doc.Services), len(services), doc.Services)
	}
	sources := map[string]string{}
	for _, name := range services {
		service, ok := doc.Services[name]
		if !ok {
			t.Fatalf("override has no service %q", name)
		}
		for _, variable := range []string{harness.CoverageDirEnv, "GOCOVERDIR"} {
			if got := service.Environment[variable]; got != harness.CoverMountPath {
				t.Errorf("service %s: %s = %q, want %q", name, variable, got, harness.CoverMountPath)
			}
		}
		if len(service.Volumes) == 0 {
			t.Fatalf("service %s mounts no volume", name)
		}
		source, ok := strings.CutSuffix(service.Volumes[0], ":"+harness.CoverMountPath)
		if !ok {
			t.Fatalf("service %s: first volume %q does not mount %s", name, service.Volumes[0], harness.CoverMountPath)
		}
		if filepath.Dir(source) != hostDir {
			t.Errorf("service %s: mount source %q is not directly beneath %q", name, source, hostDir)
		}
		if st, err := os.Stat(source); err != nil {
			t.Errorf("service %s: mount source %q: %v", name, source, err)
		} else if mode := st.Mode().Perm(); mode != 0o777 {
			t.Errorf("service %s: mount source %q mode = %04o, want 0777", name, source, mode)
		}
		sources[name] = source
		wantVolumes := []string{service.Volumes[0]}
		if name == string(Systemd) || name == string(pairHostB) {
			wantVolumes = append(wantVolumes, dropInPath+":"+systemdCoverDropInPath+":ro")
		}
		if !slices.Equal(service.Volumes, wantVolumes) {
			t.Errorf("service %s: volumes = %v, want %v", name, service.Volumes, wantVolumes)
		}
	}
	if sources[string(Plain)] == sources[string(Systemd)] ||
		sources[string(Plain)] == sources[string(pairHostB)] ||
		sources[string(Systemd)] == sources[string(pairHostB)] {
		t.Errorf("two services share a coverage directory: %v", sources)
	}
}

// TestCommandPropagatesCoverageDir checks that a child started through Command
// gets GOCOVERDIR under coverage and that an explicit caller value wins.
func TestCommandPropagatesCoverageDir(t *testing.T) {
	// The coverage directory reaches the command's environment regardless of the
	// account, so the command runs as the caller: a root Command from a non-root
	// host process needs the run marked AsRoot, which this test does not exercise.
	current, err := user.Current()
	if err != nil {
		t.Fatalf("looking up the current account: %v", err)
	}
	account := current.Username

	t.Setenv(harness.CoverageDirEnv, "")
	if got := envValue(Command(account, nil, "true").Env, "GOCOVERDIR"); got != "" {
		t.Fatalf("GOCOVERDIR without coverage = %q, want it absent", got)
	}

	root := t.TempDir()
	t.Setenv(harness.CoverageDirEnv, root)
	got := envValue(Command(account, nil, "true").Env, "GOCOVERDIR")
	if !strings.HasPrefix(got, root+string(os.PathSeparator)) {
		t.Fatalf("GOCOVERDIR under coverage = %q, want a directory beneath %s", got, root)
	}
	if info, err := os.Stat(got); err != nil || !info.IsDir() {
		t.Fatalf("GOCOVERDIR %q is not a created directory: %v", got, err)
	}
	if again := envValue(Command(account, nil, "true").Env, "GOCOVERDIR"); again == got {
		t.Fatalf("two commands share the coverage directory %q", got)
	}

	explicit := []string{"GOCOVERDIR=/explicit"}
	if got := envValue(Command(account, explicit, "true").Env, "GOCOVERDIR"); got != "/explicit" {
		t.Fatalf("GOCOVERDIR with a caller value = %q, want /explicit", got)
	}
}

// envValue returns the value of name in env, or "" when it is absent.
func envValue(env []string, name string) string {
	prefix := name + "="
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			return strings.TrimPrefix(entry, prefix)
		}
	}
	return ""
}
