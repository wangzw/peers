package node

import "testing"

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
