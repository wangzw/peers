//go:build e2e

package e2e

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pdhContainsPhrase reports whether text carries phrase; a process phrase must
// end at the pid, so process 12 does not match process 123.
func pdhContainsPhrase(text, phrase string) bool {
	if strings.HasPrefix(phrase, "process ") {
		return regexp.MustCompile(regexp.QuoteMeta(phrase) + `\b`).MatchString(text)
	}
	return strings.Contains(text, phrase)
}

// pdhRefused fails unless res exited 1 and its standard error names dir and
// every phrase.
func pdhRefused(t *testing.T, res harness.ExecResult, what, dir string, phrases ...string) {
	t.Helper()
	if res.ExitCode != 1 {
		t.Fatalf("%s exited %d, want 1: %s", what, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	text := res.Stdout + res.Stderr
	if !strings.Contains(text, dir) {
		t.Fatalf("%s refused with text that does not name %s:\n%s", what, dir, text)
	}
	for _, phrase := range phrases {
		if !pdhContainsPhrase(text, phrase) {
			t.Fatalf("%s refused with text that does not name %q:\n%s", what, phrase, text)
		}
	}
}

func pdhPollTool(t *testing.T, deadline time.Time, s *harness.Session, tool string, args map[string]any) (harness.Result, error) {
	t.Helper()
	switch tool {
	case "list_agents":
		return s.PollCall(t, deadline, "list_agents", args)
	case "list_brokers":
		return s.PollCall(t, deadline, "list_brokers", args)
	case "get_config":
		return s.PollCall(t, deadline, "get_config", args)
	}
	t.Fatalf("unknown polled tool %q", tool)
	return harness.Result{}, nil
}

// pdhSessionRefused fails unless every tool call listed returns an error whose
// text carries dir and every phrase.
func pdhSessionRefused(t *testing.T, s *harness.Session, dir string, phrases ...string) {
	t.Helper()
	for _, call := range []struct {
		tool string
		args map[string]any
	}{
		{"list_agents", nil},
		{"list_brokers", nil},
		{"get_config", nil},
	} {
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, call.tool+" reports the persistence directory error", func(deadline time.Time) (bool, string) {
			r, err := pdhPollTool(t, deadline, s, call.tool, call.args)
			if err != nil {
				return false, err.Error()
			}
			if !r.IsError {
				return false, "the call succeeded: " + r.Text
			}
			for _, want := range append([]string{dir}, phrases...) {
				if !pdhContainsPhrase(r.Text, want) {
					return false, fmt.Sprintf("the error does not name %q: %s", want, r.Text)
				}
			}
			return true, ""
		})
	}
}

// pdhWaitHolder waits until dir/state/lock holds the line want.
func pdhWaitHolder(t *testing.T, node *harness.Node, dir, want string) {
	t.Helper()
	script := `cat "$1" 2>/dev/null || true`
	path := filepath.Join(dir, "state", "lock")
	harness.Eventually(t, harness.EventTimeout, "the holder record holds "+want, func() (bool, string) {
		res := node.Exec(t, []string{"sh", "-c", script, "sh", path}, nil)
		got := strings.TrimSpace(res.Stdout)
		return got == want, fmt.Sprintf("holder record is %q", got)
	})
}

// TestPersistDirHolders covers the holders of a persistence directory.
func TestPersistDirHolders(t *testing.T) {
	t.Parallel()

	t.Run("REQ-embedded-broker-029 session holds the directory", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		key := pairCreateKey(t, bop)

		P := filepath.Join(hostA.AccountHome(), "pd-029-session")
		pdInit(t, hostA, P, "ci-holder")
		session := ebStartReady(t, hostA, ebSpec{Name: "holder-session", Args: []string{"--persist-dir", P}})
		connected := pairConnect(t, session, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, session, connected.Alias, "connected")

		pid := ebEmbeddedPID(t, c, "hostA", P)
		if res := hostA.Exec(t, []string{"chmod", "0755", P}, nil); res.ExitCode != 0 {
			t.Fatalf("chmod %s: exit %d: %s", P, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		cardSource := filepath.Join(hostA.AccountHome(), "pd-029-card")
		pdInit(t, hostA, cardSource, "card-source")
		card := pdCard(t, hostA, cardSource)

		skip := []string{"state/audit.log", "state/peers-observed.json", "state/directory.json", "state/name-owners.json"}
		before := pdSnapshot(t, hostA, P, skip...)

		holderPhrase := "MCP server process"
		pidPhrase := fmt.Sprintf("process %d", pid)
		pdhRefused(t,
			pdCommand(t, hostA, progname.Broker, nil, "config", "set", "broker.alias", "x", "--dir", P),
			"config set --dir P", P, holderPhrase, pidPhrase)
		pdhRefused(t,
			pdCommand(t, hostA, progname.Client, nil, "relay", "remove", "r", "--dir", P),
			"relay remove --dir P", P, holderPhrase, pidPhrase)
		pdhRefused(t,
			pdCommand(t, hostA, progname.Client, nil, "broker", "add", card.Card, "--role", "acceptor", "--dir", P),
			"broker add --dir P", P, holderPhrase, pidPhrase)

		after := pdSnapshot(t, hostA, P, skip...)
		pdSameTree(t, before, after)
		if mode := pdcMode(t, hostA, P); mode != "755" {
			t.Fatalf("%s has mode %s after the refused commands, want 755 unchanged", P, mode)
		}
		ebWaitPeerStatus(t, session, connected.Alias, "connected")
	})

	t.Run("REQ-embedded-broker-029 state directory removed under the session", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
		bop := ebOperator(t, hostB)
		key := pairCreateKey(t, bop)

		P := filepath.Join(hostA.AccountHome(), "pd-029-removed")
		pdInit(t, hostA, P, "ci-removed")
		session := ebStartReady(t, hostA, ebSpec{Name: "removed-session", Args: []string{"--persist-dir", P}})
		connected := pairConnect(t, session, rstDirectAddress(t, key), key.Key)
		ebWaitPeerStatus(t, session, connected.Alias, "connected")

		cardSource := filepath.Join(hostA.AccountHome(), "pd-029-removed-card")
		pdInit(t, hostA, cardSource, "card-source")
		card := pdCard(t, hostA, cardSource)

		pdMoveAside(t, hostA, filepath.Join(P, "state"))
		before := pdSnapshot(t, hostA, P)

		another := "in use by another process"
		pdhRefused(t,
			pdCommand(t, hostA, progname.Broker, nil, "config", "set", "broker.alias", "x", "--dir", P),
			"config set --dir P", P, another)
		pdhRefused(t,
			pdCommand(t, hostA, progname.Client, nil, "relay", "remove", "r", "--dir", P),
			"relay remove --dir P", P, another)
		pdhRefused(t,
			pdCommand(t, hostA, progname.Client, nil, "broker", "add", card.Card, "--role", "acceptor", "--dir", P),
			"broker add --dir P", P, another)

		second := ebStart(t, hostA, ebSpec{Name: "removed-second", Args: []string{"--persist-dir", P}})
		pdhSessionRefused(t, second, P, another)
		after := pdSnapshot(t, hostA, P)
		pdSameTree(t, before, after)
		if _, ok := after.Entries["state"]; ok {
			t.Fatalf("a refused use recreated %s/state", P)
		}
		ebWaitPeerStatus(t, session, connected.Alias, "connected")
	})

	t.Run("REQ-embedded-broker-029 command holds the directory", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		P := filepath.Join(host.AccountHome(), "pd-029-command")
		pdInit(t, host, P, "ci-command")
		holdPath := filepath.Join(host.AccountHome(), "pd-029-hold")
		if pdcExists(t, host, holdPath) {
			t.Fatalf("the hold path %s already exists", holdPath)
		}
		t.Cleanup(func() {
			_ = host.Exec(t, []string{"touch", "--", holdPath}, nil)
		})

		command := host.StartProgram(t, harness.ProgramSpec{
			Path: progname.Path(ebMCPBinary, progname.Client),
			Args: []string{"broker", "list", "--dir", P},
			Env:  map[string]string{"PEERS_TEST_DIR_HOLD": holdPath},
		})
		pdhWaitHolder(t, host, P, "dir "+strconv.Itoa(command.PID()))

		session := ebStart(t, host, ebSpec{Name: "held-session", Args: []string{"--persist-dir", P}})
		pidPhrase := fmt.Sprintf("process %d", command.PID())
		pdhSessionRefused(t, session, P, "peers command given --dir", pidPhrase)

		for _, call := range []struct {
			tool string
			args map[string]any
		}{
			{"list_agents", nil},
			{"list_brokers", nil},
			{"get_config", nil},
		} {
			r, err := session.PollCall(t, time.Now().Add(harness.ToolPollBound(call.tool)), call.tool, call.args)
			if err != nil {
				t.Fatalf("%s poll error: %v", call.tool, err)
			}
			if strings.Contains(r.Text, "MCP server process") {
				t.Fatalf("%s error names an MCP server process, not the command: %s", call.tool, r.Text)
			}
		}

		if res := host.Exec(t, []string{"touch", "--", holdPath}, nil); res.ExitCode != 0 {
			t.Fatalf("creating %s: exit %d: %s", holdPath, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		exit, stderr := command.Wait(t, harness.EventTimeout)
		if exit != 0 {
			t.Fatalf("the held broker list exited %d after the hold was released: %s", exit, strings.TrimSpace(stderr))
		}
	})

	t.Run("REQ-embedded-broker-029 card read before the directory is taken", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		P := filepath.Join(host.AccountHome(), "pd-029-cardread")
		pdInit(t, host, P, "ci-cardread")
		cardSource := filepath.Join(host.AccountHome(), "pd-029-cardread-source")
		pdInit(t, host, cardSource, "card-source")
		card := pdCard(t, host, cardSource)

		command := host.StartProgram(t, harness.ProgramSpec{
			Path: progname.Path(ebMCPBinary, progname.Client),
			Args: []string{"broker", "add", "-", "--role", "dialer", "--dir", P},
		})

		session := ebStartReady(t, host, ebSpec{Name: "cardread-session", Args: []string{"--persist-dir", P}})
		_ = session
		pid := ebEmbeddedPID(t, c, "hostA", P)

		command.WriteLine(t, card.Card)
		command.CloseInput(t)
		exit, stderr := command.Wait(t, harness.EventTimeout)
		if exit != 1 {
			t.Fatalf("broker add - --dir P exited %d, want 1: %s", exit, strings.TrimSpace(stderr))
		}
		for _, want := range []string{P, "MCP server process", fmt.Sprintf("process %d", pid)} {
			if !pdhContainsPhrase(stderr, want) {
				t.Fatalf("broker add - --dir P error does not name %q: %s", want, stderr)
			}
		}
	})
}
