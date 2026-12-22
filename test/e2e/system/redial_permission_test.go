//go:build e2e

package e2e

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerPairing082_RedialNeedsConfigWritePermission covers
// REQ-broker-pairing-082 (e): on a system Broker, an account without write
// permission on the configuration file runs peers broker connect <broker> and
// calls connect_broker given broker alone; each returns insufficient permission
// and makes no attempt.
func TestREQBrokerPairing082_RedialNeedsConfigWritePermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	broker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	syscontainer.StartUserBroker(t, "peer", "--listen", ":17444")

	peer := syscontainer.NewSession(t, "peer", "peeragent")
	permWaitRegistered(t, peer)
	other := syscontainer.NewSession(t, "adminmember", "otheragent")
	permWaitConnected(t, other)
	root := syscontainer.NewSession(t, "root", "admin")
	permWaitConnected(t, root)

	text, isError := root.Call(t, "connect_broker",
		map[string]any{"address": permPeerListen, "key": permPairingKey(t, peer)})
	if isError {
		t.Fatalf("connect_broker as root: %s", text)
	}
	var paired struct {
		Alias string `json:"alias"`
	}
	if err := json.Unmarshal([]byte(text), &paired); err != nil {
		t.Fatalf("decoding connect_broker result %q: %v", text, err)
	}
	if paired.Alias == "" {
		t.Fatalf("connect_broker as root returned no peer alias: %s", text)
	}
	harness.EventuallyPoll(t, harness.EventTimeout, "the system Broker to report the paired peer as connected",
		func(deadline time.Time) (bool, string) {
			status, isPeer, ok, state := permBrokerStatusPoll(t, deadline, root, paired.Alias)
			if state != "" {
				return false, state
			}
			return ok && isPeer && status == "connected", status
		})

	if text, isError := other.Call(t, "connect_broker", map[string]any{"broker": paired.Alias}); !isError {
		t.Fatalf("connect_broker given broker alone as other without write permission succeeded: %s", text)
	} else if !strings.Contains(text, "(code: permission_denied)") || !strings.Contains(text, "write permission") {
		t.Errorf("connect_broker error = %q, want (code: permission_denied) with the write-permission hint", text)
	}

	res := syscontainer.RunAs(t, "adminmember", nil, "broker", "connect", paired.Alias)
	if res.ExitCode == 0 {
		t.Fatalf("peers broker connect <broker> as other without write permission succeeded: %s", res.Stdout)
	}
	if res.Stdout != "" {
		t.Errorf("the refused peers broker connect wrote to standard output: %q", res.Stdout)
	}
	if res.ExitCode != 1 {
		t.Errorf("the refused peers broker connect exited %d, want 1", res.ExitCode)
	}
	if !strings.Contains(res.Stderr, "permission_denied") || !strings.Contains(res.Stderr, permConfigPath) {
		t.Errorf("peers broker connect stderr = %q, want permission_denied naming %s", res.Stderr, permConfigPath)
	}

	// No Redial handler ran: an allowed Redial logs one peer_redial line, so the
	// run log proves neither form made an attempt.
	broker.Stop(t)
	logText := broker.Stderr.String()
	if !strings.Contains(logText, "broker_started") {
		t.Fatalf("the system Broker run log holds no broker_started line; the absence check proves nothing:\n%s", logText)
	}
	if strings.Contains(logText, "peer_redial") {
		t.Errorf("the system Broker run log holds a peer_redial line after a refused redial:\n%s", logText)
	}
}
