//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// programNamesHost returns a host-local node and the client binary it runs.
func programNamesHost(t *testing.T) (*harness.Node, string) {
	t.Helper()
	bin := harness.BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
	n := harness.NewLocalHost(t, harness.LocalOptions{Name: "program-names", Binary: bin})
	return n, bin
}

// helpTopLevelCommands returns the top-level command names prog's --help lists,
// taken from the entry lines that pair a bare command name with a description.
// A "Usage:" line such as "  peers-broker [flags]" has a single space before its
// bracketed word and does not match; a command entry pads the name with spaces.
func helpTopLevelCommands(t *testing.T, n *harness.Node, bin, prog string) map[string]bool {
	t.Helper()
	res := n.ExecProgram(t, []string{bin, "--help"}, prog, nil)
	if res.ExitCode != 0 {
		t.Fatalf("%s --help: exit code = %d, want 0\nstdout: %s\nstderr: %s", prog, res.ExitCode, res.Stdout, res.Stderr)
	}
	re := regexp.MustCompile(`(?m)^ {2}([a-z][a-z0-9-]+) {2,}\S`)
	got := make(map[string]bool)
	for _, m := range re.FindAllStringSubmatch(res.Stdout, -1) {
		got[m[1]] = true
	}
	return got
}

// TestREQBrokerConfig148_ProgramNames checks that the base name decides the
// command tree, that the old paths exist under no program name, and that an
// unrelated name runs the client tree.
func TestREQBrokerConfig148_ProgramNames(t *testing.T) {
	t.Parallel()
	n, bin := programNamesHost(t)

	t.Run("the old paths are unknown commands", func(t *testing.T) {
		cases := []struct {
			name   string
			prog   string
			args   []string
			forbid string
		}{
			{"peers service status", progname.Client, []string{"service", "status"}, "peers-broker"},
			{"peers config list", progname.Client, []string{"config", "list"}, "peers-broker"},
			{"peers relay user list", progname.Client, []string{"relay", "user", "list"}, "peers-relay"},
			{"peers relay key list", progname.Client, []string{"relay", "key", "list"}, "peers-relay"},
			{"peers-broker config relay list", progname.Broker, []string{"config", "relay", "list"}, "peers relay"},
		}
		for _, c := range cases {
			res := n.ExecProgram(t, append([]string{bin}, c.args...), c.prog, nil)
			if res.ExitCode != 2 {
				t.Errorf("%s: exit code = %d, want 2\nstdout: %s\nstderr: %s",
					c.name, res.ExitCode, res.Stdout, res.Stderr)
			}
			combined := res.Stdout + res.Stderr
			if !strings.Contains(combined, "unknown command") {
				t.Errorf("%s: output does not name an unknown command: %s", c.name, combined)
			}
			if strings.Contains(combined, c.forbid) {
				t.Errorf("%s: the error names the new path %q: %s", c.name, c.forbid, combined)
			}
		}
	})

	t.Run("each program's help lists only its own commands", func(t *testing.T) {
		want := map[string][]string{
			progname.Client: {"broker", "address", "key", "chat", "relay", "completion", "uninstall", "update"},
			progname.Broker: {"install", "remove", "restart", "run", "start", "status", "stop", "audit", "offline", "online", "config", "init"},
			progname.Relay:  {"install", "remove", "restart", "run", "start", "status", "stop", "key", "user", "config"},
		}
		for prog, names := range want {
			got := helpTopLevelCommands(t, n, bin, prog)
			expected := make(map[string]bool, len(names))
			for _, name := range names {
				expected[name] = true
				if !got[name] {
					t.Errorf("%s --help does not list its own %q command", prog, name)
				}
			}
			for name := range got {
				if !expected[name] {
					t.Errorf("%s --help lists %q, which is not its own command", prog, name)
				}
			}
		}
	})

	t.Run("the program trees answer their own commands", func(t *testing.T) {
		for _, c := range []struct {
			name string
			prog string
			args []string
		}{
			{"peers-broker status", progname.Broker, []string{"status"}},
			{"peers-relay status", progname.Relay, []string{"status"}},
		} {
			res := n.ExecProgram(t, append([]string{bin}, c.args...), c.prog, nil)
			if res.ExitCode == 2 {
				t.Errorf("%s: exit code 2 for a known command\nstdout: %s\nstderr: %s", c.name, res.Stdout, res.Stderr)
			}
			if strings.Contains(res.Stdout+res.Stderr, "unknown command") {
				t.Errorf("%s: reported an unknown command\nstdout: %s\nstderr: %s", c.name, res.Stdout, res.Stderr)
			}
		}
	})

	t.Run("a copy under another name runs the client tree", func(t *testing.T) {
		copyPath := filepath.Join(t.TempDir(), "x")
		data, err := os.ReadFile(bin)
		if err != nil {
			t.Fatalf("reading the client binary: %v", err)
		}
		if err := os.WriteFile(copyPath, data, 0o755); err != nil {
			t.Fatalf("writing the renamed copy: %v", err)
		}
		res := n.Exec(t, []string{copyPath, "broker", "--help"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("x broker --help: exit code = %d, want 0\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "broker") {
			t.Fatalf("x broker --help does not list the client's broker command:\n%s", res.Stdout)
		}
		res = n.Exec(t, []string{copyPath, "service", "status"}, nil)
		if res.ExitCode != 2 {
			t.Fatalf("x service status: exit code = %d, want 2\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
	})

	t.Run("peers-broker refuses internal", func(t *testing.T) {
		res := n.ExecProgram(t, []string{bin, "internal"}, progname.Broker, nil)
		if res.ExitCode != 2 {
			t.Fatalf("peers-broker internal: exit code = %d, want 2\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
	})
}

// TestREQBrokerConfig149_VersionOutput checks that each program name reports
// the same single line peers <version>.
func TestREQBrokerConfig149_VersionOutput(t *testing.T) {
	t.Parallel()
	n, bin := programNamesHost(t)

	var want string
	for _, prog := range []string{progname.Client, progname.Broker, progname.Relay} {
		res := n.ExecProgram(t, []string{bin, "--version"}, prog, nil)
		if res.ExitCode != 0 {
			t.Fatalf("%s --version: exit code = %d, want 0\nstderr: %s", prog, res.ExitCode, res.Stderr)
		}
		line := strings.TrimSuffix(res.Stdout, "\n")
		if strings.Contains(line, "\n") {
			t.Fatalf("%s --version wrote more than one line: %q", prog, res.Stdout)
		}
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[0] != "peers" || fields[1] == "" {
			t.Fatalf("%s --version = %q, want exactly peers <version>", prog, line)
		}
		if want == "" {
			want = line
		} else if line != want {
			t.Fatalf("%s --version = %q, want the same version %q", prog, line, want)
		}
	}
}
