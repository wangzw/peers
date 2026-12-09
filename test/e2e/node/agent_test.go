package node

import (
	"os"
	"testing"
	"time"
)

func TestHasBrokerRun(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want bool
	}{
		{"program name and run", []string{"peers-broker", "run"}, true},
		{"absolute program name with arguments", []string{"/usr/local/bin/peers-broker", "run", "--listen", "127.0.0.1:41234"}, true},
		{"client mcp", []string{"peers", "mcp"}, false},
		{"old service run", []string{"peers", "service", "run"}, false},
		{"program name alone", []string{"peers-broker"}, false},
		{"program name status", []string{"peers-broker", "status"}, false},
		{"relay program name", []string{"peers-relay", "run"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := hasBrokerRun(c.args); got != c.want {
				t.Errorf("hasBrokerRun(%q) = %v, want %v", c.args, got, c.want)
			}
		})
	}
}

// TestExecProgramSetsArgv0 checks that ExecProgram runs the binary with the
// program name as argv[0], so the node agent executes a program tree without a
// link.
func TestExecProgramSetsArgv0(t *testing.T) {
	path := os.Getenv("PATH")
	if path == "" {
		path = "/usr/bin:/bin"
	}
	tb := NewTB("exec-program", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Path: path}, os.Args[0], t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })

	res, err := agent.ExecProgram([]string{"/bin/sh", "-c", `printf '%s' "$0"`}, "peers-relay", nil, 5*time.Second)
	if err != nil {
		t.Fatalf("ExecProgram: %v", err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if res.Stdout != "peers-relay" {
		t.Fatalf("argv[0] = %q, want peers-relay", res.Stdout)
	}
}
