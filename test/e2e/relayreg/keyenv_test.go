//go:build e2e

package relayreg

import (
	"bytes"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQBrokerConfig170_RelayKeyByEnvironment checks that a user Broker
// resolves a relay entry's api_key_env from its process environment, registers
// with that key, keeps the key out of relays.yaml, and reports through
// get_config the variable's name and the key as set without its value.
func TestREQBrokerConfig170_RelayKeyByEnvironment(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	const variable = "PEERS_KEY_HOME"

	hostA.StopBroker(t, syscall.SIGTERM)
	relaysYAML := "relays:\n  home:\n    address: " + rn.Address() + "\n    api_key_env: " + variable + "\n"
	start := hostA.StartBroker(t, harness.BrokerSpec{
		RelaysYAML: relaysYAML,
		Env:        map[string]string{variable: key},
	})
	if !start.Running {
		t.Fatalf("the Broker did not start with %s set: exit code %d: %s", variable, start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	waitRelayState(t, hostA, "home", "registered", "")

	relays := string(hostA.ReadRelays(t))
	if strings.Contains(relays, key) {
		t.Errorf("relays.yaml holds the resolved key:\n%s", relays)
	}
	if !strings.Contains(relays, "api_key_env: "+variable) {
		t.Errorf("relays.yaml does not name %s:\n%s", variable, relays)
	}
	sess := hostA.StartSession(t, harness.SessionSpec{Name: "cfg170op", StartMCP: true})
	harness.WaitConnected(t, sess, harness.EventTimeout)
	t.Cleanup(func() { sess.StopMCP(t, syscall.SIGTERM) })
	if v, ok := configEntry(t, sess, "relays.home.api_key_env"); !ok || v != variable {
		t.Errorf("get_config relays.home.api_key_env = %q (present %v), want %q", v, ok, variable)
	}
	if v, ok := configEntry(t, sess, "relays.home.api_key"); !ok || v != "(set)" {
		t.Errorf("get_config relays.home.api_key = %q (present %v), want (set)", v, ok)
	}
	all := sess.Call(t, "get_config", nil)
	all.MustOK(t)
	requireNoRelayKey(t, "the Broker's configuration", all.Text+string(all.Structured), key)
}

// TestREQBrokerConfig171_RelayKeyVariableRefusals checks the startup refusals
// for a relay entry naming an unset, empty or malformed variable and for wrong
// entry forms, and that a running Broker refuses a reload naming an unset
// variable, keeping every current entry and logging the refusal.
func TestREQBrokerConfig171_RelayKeyVariableRefusals(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	const variable = "PEERS_KEY_HOME"
	hostA.StopBroker(t, syscall.SIGTERM)

	validEntry := "relays:\n  home:\n    address: " + rn.Address() + "\n    api_key_env: " + variable + "\n"

	t.Run("unset variable", func(t *testing.T) {
		start := hostA.StartBroker(t, harness.BrokerSpec{RelaysYAML: validEntry})
		if start.Running {
			t.Fatal("the Broker started with the entry's variable unset")
		}
		requireStartupNames(t, start.StderrLast, "home", variable)
	})

	t.Run("empty variable", func(t *testing.T) {
		hostA.WriteRelays(t, validEntry)
		res := hostA.ExecTimeout(t, []string{"sh", "-c", variable + "= exec peers-broker run"}, nil, 20*time.Second)
		if res.ExitCode == 0 {
			t.Fatal("the Broker started with the entry's variable empty")
		}
		requireStartupNames(t, res.Stdout+res.Stderr, "home", variable)
	})

	t.Run("malformed value", func(t *testing.T) {
		const badValue = "not-a-relay-api-key-171"
		start := hostA.StartBroker(t, harness.BrokerSpec{
			RelaysYAML: validEntry,
			Env:        map[string]string{variable: badValue},
		})
		if start.Running {
			t.Fatal("the Broker started with a malformed variable value")
		}
		requireStartupNames(t, start.StderrLast, "home", variable)
		if strings.Contains(start.StderrLast, badValue) {
			t.Errorf("the startup failure %q contains the variable's value", start.StderrLast)
		}
	})

	t.Run("both forms", func(t *testing.T) {
		body := "relays:\n  home:\n    address: " + rn.Address() + "\n    api_key: " + key + "\n    api_key_env: " + variable + "\n"
		start := hostA.StartBroker(t, harness.BrokerSpec{RelaysYAML: body})
		if start.Running {
			t.Fatal("the Broker started with both api_key and api_key_env")
		}
		if !strings.Contains(start.StderrLast, "home") {
			t.Errorf("the startup failure %q does not name the entry", start.StderrLast)
		}
		requireNoRelayKey(t, "the startup failure", start.StderrLast, key)
	})

	for _, tc := range []struct {
		name     string
		variable string
	}{
		{"malformed variable name", "PEERS-KEY"},
		{"too long variable name", strings.Repeat("A", 129)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "relays:\n  home:\n    address: " + rn.Address() + "\n    api_key_env: \"" + tc.variable + "\"\n"
			start := hostA.StartBroker(t, harness.BrokerSpec{RelaysYAML: body})
			if start.Running {
				t.Fatalf("the Broker started with api_key_env %q", tc.variable)
			}
			if !strings.Contains(start.StderrLast, "home") {
				t.Errorf("the startup failure %q does not name the entry", start.StderrLast)
			}
		})
	}

	t.Run("key-shaped variable name", func(t *testing.T) {
		body := "relays:\n  home:\n    address: " + rn.Address() + "\n    api_key_env: \"" + key + "\"\n"
		start := hostA.StartBroker(t, harness.BrokerSpec{RelaysYAML: body})
		if start.Running {
			t.Fatal("the Broker started with an api_key_env shaped like a relay API key")
		}
		if !strings.Contains(start.StderrLast, "home") {
			t.Errorf("the startup failure %q does not name the entry", start.StderrLast)
		}
		if strings.Contains(start.StderrLast, key) || strings.Contains(start.StderrLast, "prk_") {
			t.Errorf("the startup failure %q carries the key-shaped variable name", start.StderrLast)
		}
	})

	t.Run("reload with an unset variable keeps the entries", func(t *testing.T) {
		start := hostA.StartBroker(t, harness.BrokerSpec{
			RelaysYAML: validEntry,
			Env:        map[string]string{variable: key},
		})
		if !start.Running {
			t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		waitRelayState(t, hostA, "home", "registered", "")

		const unset = "PEERS_KEY_UNSET_171"
		hostA.WriteRelays(t, "relays:\n  home:\n    address: "+rn.Address()+"\n    api_key_env: "+unset+"\n")
		harness.Eventually(t, harness.EventTimeout, "the run log to record the refused reload", func() (bool, string) {
			log := string(hostA.BrokerLog(t))
			if !strings.Contains(log, "keeping the current relay entries; relays.yaml cannot be used") {
				return false, "the refusal is not in the run log"
			}
			if !strings.Contains(log, unset) {
				return false, "the refusal does not name the variable"
			}
			return true, ""
		})
		harness.Consistently(t, 2*time.Second, "the Broker to keep its current relay entry", func() (bool, string) {
			state := relayCmdStatus(t, hostA)["home"]
			return strings.HasPrefix(state, "registered|"), fmt.Sprintf("relay home = %q", state)
		})
		sess := hostA.StartSession(t, harness.SessionSpec{Name: "cfg171op", StartMCP: true})
		harness.WaitConnected(t, sess, harness.EventTimeout)
		t.Cleanup(func() { sess.StopMCP(t, syscall.SIGTERM) })
		if v, ok := configEntry(t, sess, "relays.home.api_key_env"); !ok || v != variable {
			t.Errorf("get_config relays.home.api_key_env = %q (present %v), want %q kept", v, ok, variable)
		}
	})

	t.Run("key-env flag with a key-shaped name", func(t *testing.T) {
		before := hostA.ReadRelays(t)
		res := hostA.ExecTimeout(t, []string{"peers", "relay", "add", "r", "--address", rn.Address(), "--key-env", key}, nil, 10*time.Second)
		if res.ExitCode != 2 {
			t.Fatalf("relay add --key-env with a key-shaped name exited %d, want 2: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		out := res.Stdout + res.Stderr
		if strings.Contains(out, key) || strings.Contains(out, "prk_") {
			t.Errorf("the refusal carries the key-shaped variable name: %s", out)
		}
		if after := hostA.ReadRelays(t); !bytes.Equal(before, after) {
			t.Error("the refused --key-env rewrote relays.yaml")
		}
	})
}

// TestREQBrokerConfig172_RelayKeyEnvCommands checks peers relay add --key-env,
// the usage error when --key-env and --key-file are given together, the list
// cell env:<variable>, and change replacing a variable with a key file and a
// key with --key-env again.
func TestREQBrokerConfig172_RelayKeyEnvCommands(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	const variable = "PEERS_KEY_HOME"

	hostA.StopBroker(t, syscall.SIGTERM)
	start := hostA.StartBroker(t, harness.BrokerSpec{Env: map[string]string{variable: key}})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}

	// --key-env writes the variable, the Broker adopts the entry and registers.
	res := hostA.ExecTimeout(t, []string{"peers", "relay", "add", "home", "--address", rn.Address(), "--key-env", variable}, nil, relayAddOutcomeBound)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay add --key-env: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "The Broker adopted it; relay home is registered.") {
		t.Errorf("relay add printed %q, want the registered line", res.Stdout)
	}
	waitRelayState(t, hostA, "home", "registered", "")
	relays := string(hostA.ReadRelays(t))
	if !strings.Contains(relays, "api_key_env: "+variable) || strings.Contains(relays, key) {
		t.Errorf("relays.yaml after add --key-env = \n%s, want only the variable name", relays)
	}
	list := hostA.Exec(t, []string{"peers", "relay", "list"}, nil)
	if list.ExitCode != 0 {
		t.Fatalf("peers relay list: exit %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	if !strings.Contains(list.Stdout, "env:"+variable) {
		t.Errorf("relay list does not show env:%s:\n%s", variable, list.Stdout)
	}
	requireNoRelayKey(t, "relay list", list.Stdout+list.Stderr, key)

	// --key-env together with --key-file is a usage error that writes nothing.
	before := hostA.ReadRelays(t)
	res = hostA.ExecTimeout(t, []string{"peers", "relay", "add", "other", "--address", rn.Address(), "--key-file", "-", "--key-env", variable}, nil, 10*time.Second)
	if res.ExitCode != 2 {
		t.Fatalf("relay add with --key-file and --key-env: exit %d, want 2: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"--key-file", "--key-env"} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("the usage error %q does not name %q", res.Stderr, want)
		}
	}
	if after := hostA.ReadRelays(t); !bytes.Equal(before, after) {
		t.Error("the usage error rewrote relays.yaml")
	}

	// change --key-file replaces the variable with a key from the file.
	newKey, _ := rn.IssueKey(t, "alice")
	writeRelayKeyFile(t, hostA, newKey, "/tmp/relay-key-600", "0600")
	res = hostA.ExecTimeout(t, []string{"peers", "relay", "change", "home", "--key-file", "/tmp/relay-key-600"}, nil, relayAddOutcomeBound)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay change --key-file: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	relays = string(hostA.ReadRelays(t))
	if !strings.Contains(relays, "api_key: "+newKey) || strings.Contains(relays, "api_key_env:") {
		t.Errorf("relays.yaml after change --key-file = \n%s, want a stored key and no variable", relays)
	}

	// change --key-env replaces the stored key with the variable again.
	res = hostA.ExecTimeout(t, []string{"peers", "relay", "change", "home", "--key-env", variable}, nil, relayAddOutcomeBound)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay change --key-env: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	relays = string(hostA.ReadRelays(t))
	if !strings.Contains(relays, "api_key_env: "+variable) || strings.Contains(relays, "api_key:") {
		t.Errorf("relays.yaml after change --key-env = \n%s, want the variable and no stored key", relays)
	}
	requireNoRelayKey(t, "relays.yaml after change --key-env", relays, key, newKey)
	waitRelayState(t, hostA, "home", "registered", "")
	list = hostA.Exec(t, []string{"peers", "relay", "list"}, nil)
	if list.ExitCode != 0 || !strings.Contains(list.Stdout, "env:"+variable) {
		t.Errorf("relay list after change --key-env: exit %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
}

// requireStartupNames fails unless text names every wanted string.
func requireStartupNames(t *testing.T, text string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Errorf("the startup failure %q does not name %q", text, want)
		}
	}
}
