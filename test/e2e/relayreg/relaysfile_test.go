//go:build e2e

package relayreg

import (
	"bytes"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQBrokerConfig154_RelaysFile checks that a Broker reads relay entries
// only from relays.yaml: it registers with them, the terminal lists them, a
// missing file is created beside the configuration file with that file's mode,
// and get_config reports their keys.
func TestREQBrokerConfig154_RelaysFile(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	hostA := rc.broker(t, "hostA")
	relay := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	addr := relay.Address()
	waitRelayState(t, hostA, "home", "registered", "")

	t.Run("REQ-broker-config-154: entries live in relays.yaml", func(t *testing.T) {
		res := hostA.Exec(t, []string{"peers", "config", "relay", "list"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("config relay list: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		for _, want := range []string{"home", addr, "registered", "set"} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("config relay list does not show %q:\n%s", want, res.Stdout)
			}
		}
		op := rc.peer(t, "hostA", "cfg154op")
		for _, item := range []string{"relays.home.address", "relays.home.register", "relays.home.api_key"} {
			if got, ok := configEntry(t, op.sess, item); !ok {
				t.Errorf("get_config has no %s", item)
			} else if strings.Contains(got, "not set") {
				t.Errorf("get_config %s = %q", item, got)
			}
		}
		if got, ok := configEntry(t, op.sess, "relays.home.api_key"); !ok || got != "(set)" {
			t.Errorf("get_config relays.home.api_key = %q (present %v), want (set)", got, ok)
		}
	})

	t.Run("REQ-broker-config-154: add creates relays.yaml with the configuration file's mode", func(t *testing.T) {
		// The entry added below is the only relay entry: remove the one the
		// cluster started with, then give the configuration file a mode other
		// than the default and check what add creates.
		// An empty relays.yaml gives no relay entry: wait until the Broker
		// drops the one the cluster started with.
		setRelayEntry(t, hostA)
		harness.Eventually(t, harness.EventTimeout, "an empty relays.yaml to leave no entry", func() (bool, string) {
			resp, detail := hostA.Oracle().Status(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			if got := len(resp.GetRelays()); got != 0 {
				return false, fmt.Sprintf("the Broker holds %d relays", got)
			}
			return true, ""
		})
		harness.Eventually(t, harness.EventTimeout, "the relay to drop the removed registration", func() (bool, string) {
			status, ok := relay.Status(t)
			if !ok {
				return false, "no status record"
			}
			return status.Registrations == 0, fmt.Sprintf("registrations = %d", status.Registrations)
		})

		configPath := hostA.AccountHome() + "/.peers/config.yaml"
		relaysPath := hostA.AccountHome() + "/.peers/relays.yaml"
		hostA.WriteConfig(t, "broker:\n  alias: cfg154\n")
		script := fmt.Sprintf("rm -f %s && chmod 0640 %s", relaysPath, configPath)
		if res := runRelayShell(t, hostA, "", script); res.ExitCode != 0 {
			t.Fatalf("removing relays.yaml and setting the configuration mode: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		before := hostA.ReadConfig(t)

		addr := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17444")
		res := pipeRelayKey(t, hostA, key, "config", "relay", "add", "home", "--address", addr, "--key-file", "-")
		if res.ExitCode != 0 {
			t.Fatalf("config relay add: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, fmt.Sprintf("to the user-level Broker's relay entries file %s.", relaysPath)) {
			t.Errorf("config relay add printed %q, want the relays file path", res.Stdout)
		}
		if after := hostA.ReadConfig(t); !bytes.Equal(before, after) {
			t.Errorf("config relay add rewrote the configuration file:\nbefore:\n%s\nafter:\n%s", before, after)
		}
		if got := string(hostA.ReadRelays(t)); !strings.Contains(got, "home:") {
			t.Errorf("config relay add did not write relays.yaml:\n%s", got)
		}
		stat := hostA.Exec(t, []string{"stat", "-c", "%a", relaysPath}, nil)
		if strings.TrimSpace(stat.Stdout) != "640" {
			t.Errorf("relays.yaml mode = %q, want 640 from the configuration file", strings.TrimSpace(stat.Stdout))
		}
		waitRelayState(t, hostA, "home", "registered", "")
	})
}

// TestREQBrokerConfig155_SectionIgnored checks that a relays section left in
// the configuration file is ignored: the Broker starts, the run log and
// service status warn, the section's entry is neither registered nor listed,
// and the configuration file keeps its bytes.
func TestREQBrokerConfig155_SectionIgnored(t *testing.T) {
	const legacyAddr = "127.0.0.1:17449"
	legacyKey := unissuedKey
	configYAML := "relays:\n  legacy:\n    address: " + legacyAddr + "\n    api_key: " + legacyKey + "\n    register: true\n"
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:      2,
		Relays:       1,
		Users:        map[string][]string{"relay1": {"alice"}},
		BrokerConfig: map[string]string{"hostA": configYAML},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	hostA := rc.broker(t, "hostA")
	waitRelayState(t, hostA, "home", "registered", "")

	configPath := hostA.AccountHome() + "/.peers/config.yaml"
	relaysPath := hostA.AccountHome() + "/.peers/relays.yaml"
	before := hostA.ReadConfig(t)

	if log := string(hostA.BrokerLog(t)); !strings.Contains(log, "ignoring the relays section of "+configPath) || !strings.Contains(log, relaysPath) {
		t.Errorf("the run log has no warning naming relays.yaml:\n%s", log)
	}
	warnsBefore := strings.Count(string(hostA.BrokerLog(t)), "ignoring the relays section")

	res := hostA.Exec(t, []string{"peers", "service", "status"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers service status: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	want := "ignored: the relays section of " + configPath + "; relay entries are read only from " + relaysPath + "; move the entries there and remove the section from " + configPath
	if !strings.Contains(res.Stdout, want) {
		t.Errorf("service status does not state %q:\n%s", want, res.Stdout)
	}

	res = hostA.Exec(t, []string{"peers", "config", "relay", "list"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("config relay list: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(res.Stdout, "legacy") {
		t.Errorf("config relay list shows the configuration file's section entry:\n%s", res.Stdout)
	}
	op := rc.peer(t, "hostA", "cfg155op")
	if _, ok := configEntry(t, op.sess, "relays.legacy.address"); ok {
		t.Error("get_config lists the configuration file's section entry")
	}
	resp, detail := hostA.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status: %s", detail.GetMessage())
	}
	if len(resp.GetRelays()) != 1 || resp.GetRelays()[0].GetName() != "home" {
		t.Errorf("the Broker holds %d relays, want only relays.yaml's home: %v", len(resp.GetRelays()), resp.GetRelays())
	}
	if after := hostA.ReadConfig(t); !bytes.Equal(before, after) {
		t.Errorf("the configuration file changed:\nbefore:\n%s\nafter:\n%s", before, after)
	}

	// The hand-move steps move the section into relays.yaml and delete it from
	// the configuration file; a running Broker adopts both and the warning
	// stops.
	hostA.WriteRelays(t, configYAML)
	hostA.WriteConfig(t, "broker:\n  alias: cfg155\n")
	harness.Eventually(t, harness.EventTimeout, "the moved entry to be adopted", func() (bool, string) {
		resp, detail := hostA.Oracle().Status(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, info := range resp.GetRelays() {
			if info.GetName() == "legacy" {
				return true, ""
			}
		}
		return false, "the Relays table has no legacy entry"
	})
	if got, ok := configEntry(t, op.sess, "relays.legacy.address"); !ok || got != legacyAddr {
		t.Errorf("get_config relays.legacy.address = %q (present %v) after the move, want %q", got, ok, legacyAddr)
	}
	harness.Eventually(t, harness.EventTimeout, "the ignored-section warning to stop", func() (bool, string) {
		res := hostA.Exec(t, []string{"peers", "service", "status"}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("peers service status: exit %d", res.ExitCode)
		}
		return !strings.Contains(res.Stdout, "ignored: the relays section of"), "the warning is still shown"
	})
	if warnsAfter := strings.Count(string(hostA.BrokerLog(t)), "ignoring the relays section"); warnsAfter != warnsBefore {
		t.Errorf("the run log has %d ignoring-the-relays-section lines after the move, want the %d before it, so removing the section wrote a new warning:\n%s", warnsAfter, warnsBefore, hostA.BrokerLog(t))
	}
}

// TestREQBrokerConfig156_RelaysFileWatched checks that a hand edit of
// relays.yaml while the Broker runs is adopted and an invalid file keeps every
// current entry.
func TestREQBrokerConfig156_RelaysFileWatched(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	addr := rc.relay(t, "relay1").Address()
	waitRelayState(t, hostA, "home", "registered", "")
	pid := hostA.BrokerPID(t)

	since := time.Now()
	setRelayEntry(t, hostA, harness.RelayEntry{Name: "home", Address: addr, APIKey: key, Register: false})
	waitRelayState(t, hostA, "home", "registration off", "")
	if got := hostA.BrokerPID(t); got != pid {
		t.Fatalf("the Broker process id changed from %d to %d across the relays.yaml change", pid, got)
	}

	// One audit record per changed relay key: the register flipped and nothing
	// else did.
	var changed []*localpb.AuditEvent
	events, detail := hostA.Oracle().Audit(t, since, 0)
	if detail != nil {
		t.Fatalf("audit: %s", detail.GetMessage())
	}
	for _, event := range events {
		if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED &&
			strings.HasPrefix(event.GetKey(), "relays.") {
			changed = append(changed, event)
		}
	}
	if len(changed) != 1 || changed[0].GetKey() != "relays.home.register" {
		t.Fatalf("the relays.yaml change wrote %d relay audit records (%v), want one for relays.home.register",
			len(changed), changed)
	}
	if !changed[0].GetOldValue().GetBoolValue() || changed[0].GetNewValue().GetBoolValue() {
		t.Errorf("the relays.home.register audit record old/new = %v/%v, want true/false",
			changed[0].GetOldValue(), changed[0].GetNewValue())
	}

	// An invalid file keeps every current entry and logs the refusal.
	hostA.WriteRelays(t, "relays:\n  home:\n    address: bad!host\n    api_key: "+key+"\n    register: true\n")
	harness.Eventually(t, harness.EventTimeout, "the run log to record the refused relays.yaml", func() (bool, string) {
		if strings.Contains(string(hostA.BrokerLog(t)), "keeping the current relay entries; relays.yaml cannot be used") {
			return true, ""
		}
		return false, "the refusal is not in the run log"
	})
	harness.Consistently(t, 2*time.Second, "the invalid relays file to keep the entry", func() (bool, string) {
		resp, detail := hostA.Oracle().Status(t)
		if detail != nil {
			return false, fmt.Sprintf("status failed: %s", detail.GetMessage())
		}
		for _, info := range resp.GetRelays() {
			if info.GetName() == "home" {
				return true, ""
			}
		}
		return false, "the Relays table lost home"
	})
	if got := hostA.BrokerPID(t); got != pid {
		t.Fatalf("the Broker process id changed from %d to %d across the invalid file", pid, got)
	}
}
