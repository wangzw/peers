package progname

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// selfExecEnv marks the child run of the command test, so the helper prints
// its argv[0] and returns instead of starting another child.
const selfExecEnv = "PEERS_TEST_PROGNAME_SELF_EXEC"

// TestOf checks that Of selects the program from the base name of argv[0] and
// falls back to Client for everything else.
func TestOf(t *testing.T) {
	tests := []struct {
		argv0 string
		want  string
	}{
		{filepath.Join("/usr", "bin", "peers"), Client},
		{"peers", Client},
		{filepath.Join("/opt", "bin", "peers-broker"), Broker},
		{"peers-broker", Broker},
		{filepath.Join("/usr", "local", "bin", "peers-relay"), Relay},
		{"peers-relay", Relay},
		{"peers-brokers", Client},
		{"x-peers-relay", Client},
		{"peers-broker.exe", Client},
		{".peers-update-1", Client},
		{"", Client},
		{"peers.test", Client},
	}
	for _, tt := range tests {
		if got := Of(tt.argv0); got != tt.want {
			t.Errorf("Of(%q) = %q, want %q", tt.argv0, got, tt.want)
		}
	}
}

// TestPath checks that Path returns the client itself for Client and an
// unknown name and the link beside it for Broker and Relay, with the client in
// a nested directory.
func TestPath(t *testing.T) {
	client := filepath.Join("a", "b", "peers")
	tests := []struct {
		prog string
		want string
	}{
		{Client, client},
		{"unknown", client},
		{Broker, filepath.Join("a", "b", "peers-broker")},
		{Relay, filepath.Join("a", "b", "peers-relay")},
	}
	for _, tt := range tests {
		if got := Path(client, tt.prog); got != tt.want {
			t.Errorf("Path(%q, %q) = %q, want %q", client, tt.prog, got, tt.want)
		}
	}
}

// TestCommandFields checks the path and argv a built command carries for each
// program name, with and without arguments.
func TestCommandFields(t *testing.T) {
	const client = "/a/b/peers"
	ctx := context.Background()
	tests := []struct {
		name     string
		prog     string
		args     []string
		wantArgs []string
	}{
		{"client", Client, nil, []string{"peers"}},
		{"broker", Broker, nil, []string{"peers-broker"}},
		{"relay", Relay, nil, []string{"peers-relay"}},
		{"client with args", Client, []string{"chat"}, []string{"peers", "chat"}},
		{"relay with args", Relay, []string{"run", "--x"}, []string{"peers-relay", "run", "--x"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := Command(ctx, client, tt.prog, tt.args...)
			if cmd.Path != client {
				t.Errorf("Command(...).Path = %q, want %q", cmd.Path, client)
			}
			if !slices.Equal(cmd.Args, tt.wantArgs) {
				t.Errorf("Command(...).Args = %q, want %q", cmd.Args, tt.wantArgs)
			}
		})
	}
}

// TestCommandAttachesContext checks that Command attaches ctx: a cancelled
// context makes Run fail with context.Canceled instead of starting the child.
func TestCommandAttachesContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := Command(ctx, os.Args[0], Client, "-test.run=^$")
	if err := cmd.Run(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run with a cancelled context = %v, want context.Canceled", err)
	}
}

// TestCommandRunsClientAsProgram runs the test binary through Command with
// argv[0] set to Broker and checks that the child sees that name. With the
// marker variable set, the helper prints its argv[0] and returns at once.
func TestCommandRunsClientAsProgram(t *testing.T) {
	if os.Getenv(selfExecEnv) == "1" {
		fmt.Println(os.Args[0])
		return
	}
	cmd := Command(context.Background(), os.Args[0], Broker, "-test.run=^TestCommandRunsClientAsProgram$")
	cmd.Env = append(os.Environ(), selfExecEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child run failed: %v\n%s", err, out)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	first := ""
	if len(lines) > 0 {
		first = lines[0]
	}
	if first != Broker {
		t.Fatalf("child argv[0] = %q, want %q\n%s", first, Broker, out)
	}
}

// clientDir returns a canonical temporary directory. The system temporary
// directory is itself behind a link on macOS, so its real path is resolved
// before links are made under it.
func clientDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolving temp dir: %v", err)
	}
	return dir
}

// writeClient writes a regular file named peers into dir and returns its path.
func writeClient(t *testing.T, dir string) string {
	t.Helper()
	client := filepath.Join(dir, Client)
	if err := os.WriteFile(client, []byte("binary"), 0o755); err != nil {
		t.Fatalf("writing client: %v", err)
	}
	return client
}

// TestClientBinary checks that ClientBinary resolves a program-name link to
// the client and leaves every other name unchanged.
func TestClientBinary(t *testing.T) {
	t.Run("broker link resolves to client", func(t *testing.T) {
		dir := clientDir(t)
		client := writeClient(t, dir)
		link := filepath.Join(dir, Broker)
		if err := os.Symlink(Client, link); err != nil {
			t.Fatalf("creating link: %v", err)
		}
		got, err := ClientBinary(link)
		if err != nil {
			t.Fatalf("ClientBinary(%q) error = %v", link, err)
		}
		if got != client {
			t.Fatalf("ClientBinary(%q) = %q, want %q", link, got, client)
		}
	})

	t.Run("relay link through broker link resolves to client", func(t *testing.T) {
		dir := clientDir(t)
		client := writeClient(t, dir)
		if err := os.Symlink(Client, filepath.Join(dir, Broker)); err != nil {
			t.Fatalf("creating broker link: %v", err)
		}
		link := filepath.Join(dir, Relay)
		if err := os.Symlink(Broker, link); err != nil {
			t.Fatalf("creating relay link: %v", err)
		}
		got, err := ClientBinary(link)
		if err != nil {
			t.Fatalf("ClientBinary(%q) error = %v", link, err)
		}
		if got != client {
			t.Fatalf("ClientBinary(%q) = %q, want %q", link, got, client)
		}
	})

	t.Run("regular file named like a program name is unchanged", func(t *testing.T) {
		dir := clientDir(t)
		exe := filepath.Join(dir, Relay)
		if err := os.WriteFile(exe, []byte("binary"), 0o755); err != nil {
			t.Fatalf("writing file: %v", err)
		}
		got, err := ClientBinary(exe)
		if err != nil {
			t.Fatalf("ClientBinary(%q) error = %v", exe, err)
		}
		if got != exe {
			t.Fatalf("ClientBinary(%q) = %q, want it unchanged", exe, got)
		}
	})

	t.Run("client itself is unchanged", func(t *testing.T) {
		dir := clientDir(t)
		client := writeClient(t, dir)
		got, err := ClientBinary(client)
		if err != nil {
			t.Fatalf("ClientBinary(%q) error = %v", client, err)
		}
		if got != client {
			t.Fatalf("ClientBinary(%q) = %q, want it unchanged", client, got)
		}
	})

	t.Run("other names are unchanged", func(t *testing.T) {
		dir := clientDir(t)
		writeClient(t, dir)
		copyPath := filepath.Join(dir, "x")
		if err := os.WriteFile(copyPath, []byte("binary"), 0o755); err != nil {
			t.Fatalf("writing copy: %v", err)
		}
		linkPath := filepath.Join(dir, "y")
		if err := os.Symlink(Client, linkPath); err != nil {
			t.Fatalf("creating link: %v", err)
		}
		for _, exe := range []string{copyPath, linkPath} {
			got, err := ClientBinary(exe)
			if err != nil {
				t.Fatalf("ClientBinary(%q) error = %v", exe, err)
			}
			if got != exe {
				t.Fatalf("ClientBinary(%q) = %q, want it unchanged", exe, got)
			}
		}
	})

	t.Run("dangling link is an error", func(t *testing.T) {
		dir := clientDir(t)
		link := filepath.Join(dir, Broker)
		if err := os.Symlink("missing", link); err != nil {
			t.Fatalf("creating dangling link: %v", err)
		}
		if got, err := ClientBinary(link); err == nil {
			t.Fatalf("ClientBinary(%q) = %q, want an error", link, got)
		}
	})

	t.Run("absent program name is an error", func(t *testing.T) {
		dir := clientDir(t)
		exe := filepath.Join(dir, Broker)
		if got, err := ClientBinary(exe); err == nil {
			t.Fatalf("ClientBinary(%q) = %q, want an error", exe, got)
		}
	})
}
