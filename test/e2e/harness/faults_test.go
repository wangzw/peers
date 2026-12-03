package harness

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/node"
)

// TestConnsRejectsNonIPRemote checks that Conns refuses a remote that is not an
// IP literal instead of returning no connections, which would read as "none".
func TestConnsRejectsNonIPRemote(t *testing.T) {
	if err := connsRemoteError("hostA", "relay.example:17444"); err == nil {
		t.Fatal("connsRemoteError accepted a remote whose host is not an IP literal")
	}
	for _, remote := range []string{"10.0.0.1:17444", "[fe80::1%eth0]:17444"} {
		if err := connsRemoteError("hostA", remote); err != nil {
			t.Errorf("connsRemoteError(%q) = %v, want nil", remote, err)
		}
	}
}

// TestBlockPairRequiresSharedNetwork checks that BlockPair's precondition fails
// the test when two nodes share no network, instead of doing nothing.
func TestBlockPairRequiresSharedNetwork(t *testing.T) {
	if err := sharedNetworkError("hostA", "hostB", nil); err == nil {
		t.Fatal("sharedNetworkError accepted two nodes with no shared network")
	}
	if err := sharedNetworkError("hostA", "hostB", []string{"net"}); err != nil {
		t.Fatalf("sharedNetworkError rejected a shared network: %v", err)
	}
}

// TestStallConnRulesCoverBothDirections checks that StallConn drops packets the
// node sends and packets it receives, so a stalled connection is stalled in the
// reverse direction too.
func TestStallConnRulesCoverBothDirections(t *testing.T) {
	rules := stallConnRules("10.0.0.1", "40000", "10.0.0.2", "17444", "tag")
	want := []stallRule{
		{"OUTPUT", []string{"-p", "tcp", "-s", "10.0.0.1", "--sport", "40000",
			"-d", "10.0.0.2", "--dport", "17444",
			"-m", "comment", "--comment", "tag", "-j", "DROP"}},
		{"INPUT", []string{"-p", "tcp", "-s", "10.0.0.2", "--sport", "17444",
			"-d", "10.0.0.1", "--dport", "40000",
			"-m", "comment", "--comment", "tag", "-j", "DROP"}},
	}
	if len(rules) != len(want) {
		t.Fatalf("stallConnRules returned %d rules, want %d", len(rules), len(want))
	}
	for i := range want {
		if rules[i].chain != want[i].chain || !slices.Equal(rules[i].spec, want[i].spec) {
			t.Errorf("rule %d = %s %v, want %s %v", i, rules[i].chain, rules[i].spec, want[i].chain, want[i].spec)
		}
	}
}

// fakeDockerScript is a docker stand-in for the harness self-tests. It records
// every argv, answers inspect, makes the second iptables -I exit 1 and lets ss
// -K succeed without changing anything, so a fault helper can be driven through
// a midway insertion failure and a connection ss cannot end.
const fakeDockerScript = `#!/bin/sh
printf '%s\037' "$@" >> "$FAKE_DOCKER_DIR/argv.log"
printf '\n' >> "$FAKE_DOCKER_DIR/argv.log"
if [ "$1" = "inspect" ]; then
	case "$3" in
	*range*) printf 'net\n' ;;
	*)
		last=""
		for a in "$@"; do last="$a"; done
		case "$last" in
		*a) printf '10.0.0.1\n' ;;
		*b) printf '10.0.0.2\n' ;;
		*) printf '10.0.0.9\n' ;;
		esac
		;;
	esac
	exit 0
fi
if [ "$1" = "compose" ]; then
	insert=0
	delete=0
	ss=0
	kill=0
	for a in "$@"; do
		case "$a" in
		-I) insert=1 ;;
		-D) delete=1 ;;
		ss) ss=1 ;;
		-K) kill=1 ;;
		esac
	done
	if [ "$insert" = 1 ]; then
		count=0
		if [ -f "$FAKE_DOCKER_DIR/inserts" ]; then
			read -r count < "$FAKE_DOCKER_DIR/inserts"
		fi
		count=$((count + 1))
		printf '%s\n' "$count" > "$FAKE_DOCKER_DIR/inserts"
		if [ "$count" -ge 2 ]; then
			exit 1
		fi
		exit 0
	fi
	if [ "$delete" = 1 ]; then
		exit 0
	fi
	if [ "$ss" = 1 ] && [ "$kill" = 0 ]; then
		printf '10.0.0.1:40000 10.0.0.2:17444\n'
		exit 0
	fi
	exit 0
fi
exit 0
`

// installFakeDocker puts fakeDockerScript on PATH as docker and returns the
// directory holding its state and argv log.
func installFakeDocker(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(fakeDockerScript), 0o755); err != nil {
		t.Fatalf("writing the fake docker: %v", err)
	}
	t.Setenv("PATH", dir)
	t.Setenv("FAKE_DOCKER_DIR", dir)
	return dir
}

// fakeDockerCluster returns a Cluster that reaches the fake docker, with the
// container ids prefilled so no compose ps call is needed.
func fakeDockerCluster(t *testing.T) *Cluster {
	t.Helper()
	return &Cluster{
		t:            t,
		project:      "ape2e-fake",
		composeFiles: []string{"compose.yaml"},
		env:          os.Environ(),
		containerIDs: map[string]string{"hostA": "cid-a", "hostB": "cid-b"},
	}
}

// readFakeDockerCalls returns every argv the fake docker recorded.
func readFakeDockerCalls(t *testing.T, dir string) [][]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "argv.log"))
	if err != nil {
		t.Fatalf("reading the fake docker argv log: %v", err)
	}
	var calls [][]string
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		if line == "" {
			continue
		}
		calls = append(calls, strings.Split(strings.TrimSuffix(line, "\x1f"), "\x1f"))
	}
	return calls
}

// callsWith returns the recorded calls carrying token as one of their arguments.
func callsWith(calls [][]string, token string) [][]string {
	var found [][]string
	for _, call := range calls {
		if slices.Contains(call, token) {
			found = append(found, call)
		}
	}
	return found
}

// valueAfter returns the argument following flag in call, or an empty string.
func valueAfter(call []string, flag string) string {
	for i := 0; i+1 < len(call); i++ {
		if call[i] == flag {
			return call[i+1]
		}
	}
	return ""
}

// TestBlockPairCleanupRemovesOnlyInsertedRules checks that when BlockPair's
// second rule fails to insert, its cleanup removes the rule already inserted
// and not the one that never went in.
func TestBlockPairCleanupRemovesOnlyInsertedRules(t *testing.T) {
	dir := installFakeDocker(t)
	c := fakeDockerCluster(t)
	tb := node.NewTB("blockpair", t.TempDir())

	err := node.Guard(func() { c.BlockPair(tb, "hostA", "hostB") })
	if err == nil {
		t.Fatal("BlockPair returned; the second iptables -I should have failed the test")
	}
	tb.Close()

	deletes := callsWith(readFakeDockerCalls(t, dir), "-D")
	if len(deletes) != 1 {
		t.Fatalf("cleanup ran %d iptables -D calls, want only the one rule inserted before the failure: %v", len(deletes), deletes)
	}
	if chain := valueAfter(deletes[0], "-D"); chain != "INPUT" {
		t.Fatalf("cleanup deleted from chain %q, want INPUT: %v", chain, deletes[0])
	}
	if got := valueAfter(deletes[0], "--reject-with"); got != "icmp-host-unreachable" {
		t.Fatalf("cleanup deleted a rule rejecting with %q, want the icmp-host-unreachable rule that was inserted: %v", got, deletes[0])
	}
}

// TestStallConnCleanupRemovesOnlyInsertedRules checks that when StallConn's
// second rule fails to insert, its cleanup removes the rule already inserted
// and not the one that never went in.
func TestStallConnCleanupRemovesOnlyInsertedRules(t *testing.T) {
	dir := installFakeDocker(t)
	c := fakeDockerCluster(t)
	tb := node.NewTB("stallconn", t.TempDir())

	err := node.Guard(func() {
		c.StallConn(tb, "hostA", TCPConn{Local: "10.0.0.1:40000", Remote: "10.0.0.2:17444"})
	})
	if err == nil {
		t.Fatal("StallConn returned; the second iptables -I should have failed the test")
	}
	tb.Close()

	deletes := callsWith(readFakeDockerCalls(t, dir), "-D")
	if len(deletes) != 1 {
		t.Fatalf("cleanup ran %d iptables -D calls, want only the one rule inserted before the failure: %v", len(deletes), deletes)
	}
	if chain := valueAfter(deletes[0], "-D"); chain != "OUTPUT" {
		t.Fatalf("cleanup deleted from chain %q, want OUTPUT: %v", chain, deletes[0])
	}
	if port := valueAfter(deletes[0], "--sport"); port != "40000" {
		t.Fatalf("cleanup deleted a rule with --sport %q, want the OUTPUT rule that was inserted: %v", port, deletes[0])
	}
}

// TestResetConnFailsWhenTheFourTupleSurvives checks that ResetConn fails the
// test when ss -K reports success but the four-tuple is still established.
func TestResetConnFailsWhenTheFourTupleSurvives(t *testing.T) {
	installFakeDocker(t)
	c := fakeDockerCluster(t)
	tb := node.NewTB("resetconn", t.TempDir())

	err := node.Guard(func() {
		c.ResetConn(tb, "hostA", TCPConn{Local: "10.0.0.1:40000", Remote: "10.0.0.2:17444"})
	})
	tb.Close()
	if err == nil {
		t.Fatal("ResetConn returned; it should have failed the test when ss -K left the four-tuple established")
	}
	if !strings.Contains(err.Error(), "still established after ss -K") {
		t.Fatalf("ResetConn failed with %q, want the four-tuple still established after ss -K", err)
	}
}
