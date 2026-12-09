//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const e2eSystemSocketPath = "/run/peers/broker.sock"

// TestREQBrokerConfig018_TwoAccountsShareSystemBroker checks that two accounts'
// sessions on one system Broker see each other, exchange messages, and both
// appear in the root status.
func TestREQBrokerConfig018_TwoAccountsShareSystemBroker(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	// The configuration file must exist for the root status read to be granted;
	// the system Broker serves every account from this one file.
	broker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	if _, err := os.Stat(e2eSystemSocketPath); err != nil {
		t.Fatalf("the system Broker socket is not at %s: %v", e2eSystemSocketPath, err)
	}
	found := false
	for _, proc := range syscontainer.Pids(brokerProgram, "run") {
		if proc.PID == broker.PID {
			found = true
		}
	}
	if !found {
		t.Errorf("process %d does not appear in Pids(peers-broker, run)", broker.PID)
	}

	a := syscontainer.NewSession(t, "peer", "a1")
	b := syscontainer.NewSession(t, "other", "b1")
	third := syscontainer.NewSession(t, "root", "observer")
	e2eSysWaitRegistered(t, a)
	e2eSysWaitRegistered(t, b)
	e2eSysWaitRegistered(t, third)

	const topic = "e2e/shared"
	e2eSysJoinTopic(t, a, topic)
	e2eSysJoinTopic(t, b, topic)

	aSelf := e2eSysSelfAddress(t, a)
	bSelf := e2eSysSelfAddress(t, b)
	aFP := e2eSysSelfFingerprint(t, a)
	bFP := e2eSysSelfFingerprint(t, b)
	e2eSysWaitVisible(t, a, topic, bSelf)
	e2eSysWaitVisible(t, b, topic, aSelf)

	if text, isError := a.Call(t, "send_message", map[string]any{"to": bSelf, "message": "ping-018"}); isError {
		t.Fatalf("send_message from peer to other reported an error: %s", text)
	}
	frame, ok := b.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("other's session did not receive the message within the fallback")
	}
	if !e2eSysSenderFieldHas(frame.FromName, aSelf, aFP) {
		t.Errorf("the message is signed %q, want peer's display address %q and fingerprint %q", frame.FromName, aSelf, aFP)
	}
	if !strings.Contains(frame.Content, "ping-018") {
		t.Errorf("the delivered content %q does not contain %q", frame.Content, "ping-018")
	}

	if text, isError := b.Call(t, "send_message", map[string]any{"to": frame.FromName, "message": "pong-018"}); isError {
		t.Fatalf("send_message from other to peer reported an error: %s", text)
	}
	reply, ok := a.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("peer's session did not receive the reply within the fallback")
	}
	if !e2eSysSenderFieldHas(reply.FromName, bSelf, bFP) {
		t.Errorf("the reply is signed %q, want other's display address %q and fingerprint %q", reply.FromName, bSelf, bFP)
	}
	if !strings.Contains(reply.Content, "pong-018") {
		t.Errorf("the delivered content %q does not contain %q", reply.Content, "pong-018")
	}

	thirdSelf := e2eSysSelfAddress(t, third)
	if frames := third.Fake.Frames(); len(frames) != 0 {
		t.Errorf("the third session received %d frames before the check, want none", len(frames))
	}
	harness.Consistently(t, time.Second, "the third session receives neither message", func() (bool, string) {
		if frames := third.Fake.Frames(); len(frames) != 0 {
			return false, fmt.Sprintf("the third session received %d frames", len(frames))
		}
		return true, ""
	})

	status := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
	if status.ExitCode != 0 {
		t.Fatalf("peers-broker status as root: exit %d\n%s\n%s", status.ExitCode, status.Stdout, status.Stderr)
	}
	if !strings.Contains(status.Stdout, "Agents (3):") {
		t.Fatalf("status does not list all three agents:\n%s", status.Stdout)
	}
	peerLine := e2eSysStatusLine(t, status.Stdout, aSelf)
	if !strings.Contains(peerLine, "peer") {
		t.Errorf("the status line for %q does not name the peer account: %q", aSelf, peerLine)
	}
	otherLine := e2eSysStatusLine(t, status.Stdout, bSelf)
	if !strings.Contains(otherLine, "other") {
		t.Errorf("the status line for %q does not name the other account: %q", bSelf, otherLine)
	}
	thirdLine := e2eSysStatusLine(t, status.Stdout, thirdSelf)
	if !strings.Contains(thirdLine, "root") {
		t.Errorf("the status line for %q does not name the root account: %q", thirdSelf, thirdLine)
	}
}

func e2eSysWaitRegistered(t *testing.T, session *syscontainer.Session) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+session.Account+" to register", func(deadline time.Time) (bool, string) {
		_, isError, err := session.PollCall(t, deadline, "list_agents", map[string]any{})
		if err != nil {
			return false, err.Error()
		}
		return !isError, ""
	})
}

func e2eSysJoinTopic(t *testing.T, session *syscontainer.Session, topic string) {
	t.Helper()
	if text, isError := session.Call(t, "join_topic", map[string]any{"name": topic}); isError {
		t.Fatalf("join_topic %q as %s reported an error: %s", topic, session.Account, text)
	}
}

func e2eSysSelfAddress(t *testing.T, session *syscontainer.Session) string {
	t.Helper()
	var address string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+session.Account+" to report its address", func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, session, nil)
		if state != "" {
			return false, state
		}
		if out.Self == "" {
			return false, "self_address is empty"
		}
		address = out.Self
		return true, ""
	})
	return address
}

func e2eSysWaitVisible(t *testing.T, observer *syscontainer.Session, topic, address string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "agent "+address+" to be visible to "+observer.Account, func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, observer, map[string]any{"topic": topic})
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address == address {
				return true, ""
			}
		}
		return false, address + " is not listed"
	})
}

func e2eSysListAgentsPoll(t *testing.T, deadline time.Time, session *syscontainer.Session, args map[string]any) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	return sysPollDecode[mcpserver.ListAgentsOut](t, deadline, session, "list_agents", args)
}

func e2eSysStatusLine(t *testing.T, out, address string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, address) {
			return line
		}
	}
	t.Fatalf("status output does not name %q:\n%s", address, out)
	return ""
}

// e2eSysSelfFingerprint returns the 12-hex fingerprint prefix that addresses
// the session's Broker, read from its own unique address.
func e2eSysSelfFingerprint(t *testing.T, session *syscontainer.Session) string {
	t.Helper()
	var fp string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+session.Account+" to report its fingerprint", func(deadline time.Time) (bool, string) {
		out, state := e2eSysListAgentsPoll(t, deadline, session, nil)
		if state != "" {
			return false, state
		}
		at := strings.LastIndexByte(out.SelfUniqueAddress, '@')
		if at < 0 || len(out.SelfUniqueAddress)-at-1 != 12 {
			return false, "self_unique_address is " + out.SelfUniqueAddress
		}
		fp = out.SelfUniqueAddress[at+1:]
		return true, ""
	})
	return fp
}

// e2eSysSenderFieldHas reports whether sig is display, "#" and the sending
// Broker's fingerprint prefix.
func e2eSysSenderFieldHas(sig, display, fp string) bool {
	return sig == display+"#"+fp
}
