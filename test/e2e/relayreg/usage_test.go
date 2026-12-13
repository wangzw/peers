//go:build e2e

package relayreg

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay095_PerConnectionMemory transfers 1 GiB through one relayed
// connection, checks that it is one relayed connection throughout, and checks
// that the status record's memory per relayed connection is the figure the Run
// a relay page states in English and in Chinese.
func TestREQRelay095_PerConnectionMemory(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": `relay:
  bandwidth: 1073741824
limits:
  link_connection_bandwidth: 1073741824
user_limits:
  alice:
    bandwidth: 1073741824
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, "usage095", key, true)
	leg := openDataplaneDial(t, rc.c, "hostA", rn, key, id, false)
	if leg.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	accept := waitDialAccept(t, rc.c, "hostA", reg.Leg)
	waitRelayedConnections(t, rn, 1)

	const (
		total = int64(1) << 30
		chunk = int64(64) << 20
	)
	for sent := int64(0); sent < total; sent += chunk {
		rc.c.RelayClientSend(t, "hostA", leg.Leg, chunk, 32<<10)
		if status, ok := rn.Status(t); !ok || status.RelayedConnections != 1 {
			t.Fatalf("after %d bytes the status record counts %d relayed connections, want 1", sent+chunk, status.RelayedConnections)
		}
	}
	harness.Eventually(t, 2*time.Minute, "the target to read 1 GiB", func() (bool, string) {
		stats := rc.c.RelayClientStats(t, "hostA", accept)
		return stats.BytesRead >= total, fmt.Sprintf("the target read %d bytes", stats.BytesRead)
	})
	status := mustStatus(t, rn)
	if status.RelayedConnections != 1 {
		t.Errorf("the status record counts %d relayed connections, want 1", status.RelayedConnections)
	}
	if got := status.Memory.PerRelayedConnection; got != 160<<10 {
		t.Errorf("memory per relayed connection = %d, want 160 KiB in the off mode", got)
	}
	for _, path := range []string{
		"../../../docs/site/content/en/docs/guides/run-relay.md",
		"../../../docs/site/content/zh/docs/guides/run-relay.md",
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if !strings.Contains(string(data), "160 KiB") {
			t.Errorf("%s does not state the 160 KiB per relayed connection", path)
		}
	}
}

// TestREQRelay096_StartupMemoryCheck checks that the relay warns when its
// connection caps may exceed half of the available memory, naming the larger
// key and a value that brings the need within half, and that setting that value
// clears the warning without a restart.
func TestREQRelay096_StartupMemoryCheck(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: map[string]string{"PEERS_TEST_RELAY_MEMORY_AVAILABLE": "134217728"}},
		},
		RelayConfig: map[string]string{"relay1": `relay:
  max_relayed_connections: 4096
  max_connections: 512
`},
	})
	rn := rc.relay(t, "relay1")
	before, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	harness.Eventually(t, harness.EventTimeout, "the memory warning to appear", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return warningOf(status, "memory_caps") != nil, fmt.Sprintf("%v", status.Warnings)
	})
	status, _ := rn.Status(t)
	if status.Memory.Available != 134217728 {
		t.Errorf("the status record's available memory = %d, want 134217728", status.Memory.Available)
	}
	warning := warningOf(status, "memory_caps")
	if !strings.Contains(warning.Message, "relay.max_relayed_connections") {
		t.Fatalf("the warning %q does not name relay.max_relayed_connections", warning.Message)
	}
	match := regexp.MustCompile(`to ([0-9]+)`).FindStringSubmatch(warning.Message)
	if match == nil {
		t.Fatalf("the warning %q names no suggested value", warning.Message)
	}
	suggested, err := strconv.Atoi(match[1])
	if err != nil {
		t.Fatalf("the suggested value %q is not a number: %v", match[1], err)
	}

	// The warning reaches the log too, on one line that names both the larger
	// key and the value that brings the need within half.
	logText := string(rn.Log(t))
	if line := relayLogLineWithAll(logText, "relay.max_relayed_connections", strconv.Itoa(suggested)); line == "" {
		t.Errorf("no log line names both relay.max_relayed_connections and the suggested value %d", suggested)
	}

	rn.WriteConfig(t, fmt.Sprintf("relay:\n  max_relayed_connections: %d\n  max_connections: 512\n", suggested))
	harness.Eventually(t, harness.EventTimeout, "the warning to leave the status record", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return warningOf(status, "memory_caps") == nil, fmt.Sprintf("%v", status.Warnings)
	})
	after, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record after the change")
	}
	if after.PID != before.PID {
		t.Errorf("the relay restarted: pid %d then %d", before.PID, after.PID)
	}
}

// TestREQRelay097_UsageVisible checks that the relay shows one relay user's
// bytes sent and relayed connections in peers-relay user list and in its usage
// log, and another's zero, and that the cumulative bytes survive the relay's
// stop.
func TestREQRelay097_UsageVisible(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob", "carol"}},
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: relayTimeFactorEnv()},
		},
		RelayConfig: map[string]string{"relay1": `relay:
  usage_log_interval: 1m
`},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "bob", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	dialer := rc.peer(t, "hostA", "usage097dialer")
	target := rc.peer(t, "hostB", "usage097target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	alias := relayedPeerAlias(t, dialer.node)
	waitAgentVisible(t, dialer.sess, "usage097target")
	payload := strings.Repeat("x", 4096)
	dialer.sess.Call(t, "send_message", map[string]any{
		"to":      "usage097target@" + alias,
		"message": payload,
	}).MustOK(t)

	harness.Eventually(t, harness.EventTimeout, "the status record to show alice's bytes", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, record := range status.Usage {
			if record.User == "alice" {
				return record.BytesSent >= int64(len(payload)) && record.RelayedConnections >= 1,
					fmt.Sprintf("alice sent %d bytes over %d connections", record.BytesSent, record.RelayedConnections)
			}
		}
		return false, "no usage entry for alice"
	})
	checkRow := func(t *testing.T, output, user string, wantConnected bool) {
		t.Helper()
		line := rowWithField(output, user)
		if line == "" {
			t.Fatalf("the listing has no row for %s:\n%s", user, output)
		}
		fields := strings.Fields(line)
		if len(fields) < 6 {
			t.Fatalf("the row for %s has %d fields: %q", user, len(fields), line)
		}
		// SENT is a number and its unit, so it takes two fields.
		sentZero := len(fields) >= 7 && fields[5] == "0" && fields[6] == "B"
		if wantConnected {
			if fields[4] == "0" || fields[4] == "-" {
				t.Errorf("the row for %s shows %s relayed connections, want one", user, fields[4])
			}
			if sentZero || fields[5] == "-" {
				t.Errorf("the row for %s shows no bytes sent", user)
			}
		} else {
			if fields[4] != "0" && fields[4] != "-" {
				t.Errorf("the row for %s shows %s relayed connections, want none", user, fields[4])
			}
			if !sentZero && fields[5] != "-" {
				t.Errorf("the row for %s shows bytes sent, want none: %q", user, line)
			}
		}
	}
	list := rn.Command(t, "user", "list")
	if list.ExitCode != 0 {
		t.Fatalf("peers-relay user list: exit code %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	checkRow(t, list.Stdout, "alice", true)
	// carol holds no registration and no connection, so nothing reaches her.
	checkRow(t, list.Stdout, "carol", false)

	// Within one divided usage_log_interval the log has a usage line for alice
	// giving the bytes sent in the interval, the cumulative bytes and the
	// current relayed connections, and none for carol. The bound keeps today's
	// ten-second margin over the interval.
	payloadLen := int64(len(payload))
	aliceUsage := func() (harness.RelayConnRecord, bool) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "usage" && record.User == "alice" &&
				usageLineInt(record, "bytes_sent") > 0 &&
				usageLineInt(record, "bytes_sent_total") >= payloadLen &&
				usageLineInt(record, "relayed_connections") >= 1 {
				return record, true
			}
		}
		return harness.RelayConnRecord{}, false
	}
	harness.Eventually(t, time.Minute/relayWaitDivisor+10*time.Second, "the usage line for alice", func() (bool, string) {
		if _, ok := aliceUsage(); ok {
			return true, ""
		}
		return false, "no usage line with the interval bytes, the cumulative bytes and the relayed connections"
	})
	aliceRecord, ok := aliceUsage()
	if !ok {
		t.Fatalf("the log has no usage line for alice with the interval bytes, the cumulative bytes and the relayed connections")
	}
	if interval := usageLineInt(aliceRecord, "bytes_sent"); interval <= 0 {
		t.Errorf("alice's usage line gives %d bytes sent in the interval, want a positive figure: %+v", interval, aliceRecord.Fields)
	}
	if total := usageLineInt(aliceRecord, "bytes_sent_total"); total < payloadLen {
		t.Errorf("alice's usage line gives %d cumulative bytes, want at least %d: %+v", total, payloadLen, aliceRecord.Fields)
	}
	if connections := usageLineInt(aliceRecord, "relayed_connections"); connections < 1 {
		t.Errorf("alice's usage line gives %d relayed connections, want at least 1: %+v", connections, aliceRecord.Fields)
	}
	records, _ := rn.ConnLog(t)
	for _, record := range records {
		if record.Kind == "usage" && record.User == "carol" {
			t.Errorf("the log holds a usage line for carol, who sent nothing: %+v", record.Fields)
		}
	}

	// With no relay running the listing shows the cumulative bytes and no
	// current connections.
	rn.Stop(t, syscall.SIGTERM)
	list = rn.Command(t, "user", "list")
	if list.ExitCode != 0 {
		t.Fatalf("peers-relay user list with no relay running: exit code %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	line := rowWithField(list.Stdout, "alice")
	fields := strings.Fields(line)
	if len(fields) < 6 {
		t.Fatalf("the row for alice has %d fields: %q", len(fields), line)
	}
	if fields[4] != "-" {
		t.Errorf("the listing with no relay running shows %s current connections for alice, want -", fields[4])
	}
	if len(fields) >= 7 && fields[5] == "0" && fields[6] == "B" {
		t.Errorf("the listing with no relay running shows no cumulative bytes for alice: %q", line)
	}
}

// usageLineInt returns the named integer field of a usage line, or 0.
func usageLineInt(record harness.RelayConnRecord, field string) int64 {
	if value, ok := record.Fields[field].(float64); ok {
		return int64(value)
	}
	return 0
}
