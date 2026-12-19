//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// sysStatusAgentsPoll reads peers-broker status --json as root and returns its
// agents, or a failure reason for a poll.
func sysStatusAgentsPoll(t *testing.T, deadline time.Time) ([]brokerStatusJSONAgent, string) {
	t.Helper()
	res := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status", "--json")
	if res.ExitCode != 0 {
		return nil, fmt.Sprintf("status --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		return nil, fmt.Sprintf("decoding status --json: %v", err)
	}
	var agents []brokerStatusJSONAgent
	if err := json.Unmarshal(doc["agents"], &agents); err != nil {
		return nil, fmt.Sprintf("decoding agents: %v", err)
	}
	return agents, ""
}

func sysStatusAgent(agents []brokerStatusJSONAgent, name string) (brokerStatusJSONAgent, bool) {
	for _, agent := range agents {
		if got, _ := req088SplitAddress(agent.Address); got == name {
			return agent, true
		}
	}
	return brokerStatusJSONAgent{}, false
}

func sysWaitTopics(t *testing.T, name string, want ...string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, fmt.Sprintf("%s has topics %v", name, want), func(deadline time.Time) (bool, string) {
		agents, state := sysStatusAgentsPoll(t, deadline)
		if state != "" {
			return false, state
		}
		agent, ok := sysStatusAgent(agents, name)
		if !ok {
			return false, name + " is not listed"
		}
		return sysSameSet(agent.Topics, want), fmt.Sprintf("%s topics = %v, want %v", name, agent.Topics, want)
	})
}

func sysSameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[string]bool, len(got))
	for _, topic := range got {
		seen[topic] = true
	}
	for _, topic := range want {
		if !seen[topic] {
			return false
		}
	}
	return true
}

func sysWaitNoAgent(t *testing.T, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, name+" is not listed after its session ends", func(deadline time.Time) (bool, string) {
		agents, state := sysStatusAgentsPoll(t, deadline)
		if state != "" {
			return false, state
		}
		if _, ok := sysStatusAgent(agents, name); ok {
			return false, name + " is still listed"
		}
		return true, ""
	})
}

// TestREQAgentMessaging148_SessionEntriesPerUID checks that two accounts on a
// system Broker keep their session entries apart for the same session id.
func TestREQAgentMessaging148_SessionEntriesPerUID(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	const (
		defaultTopic = "github.com/org/repo"
		sessionID    = "shared-session-148"
	)
	repoDir := "/srv/peers-shared-repo"
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", repoDir, err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, ".peers.yaml"), []byte("topics: ["+defaultTopic+"]\n"), 0o644); err != nil {
		t.Fatalf("writing the project configuration: %v", err)
	}

	first := syscontainer.NewSession(t, "peer", "alpha",
		syscontainer.WithPID(51001), syscontainer.WithSessionID(sessionID),
		syscontainer.WithStartedAt(time.UnixMilli(1766200200000)), syscontainer.WithWorkdir(repoDir))
	second := syscontainer.NewSession(t, "other", "beta",
		syscontainer.WithPID(51002), syscontainer.WithSessionID(sessionID),
		syscontainer.WithStartedAt(time.UnixMilli(1766200201000)), syscontainer.WithWorkdir(repoDir))
	e2eSysWaitRegistered(t, first)
	e2eSysWaitRegistered(t, second)
	sysWaitTopics(t, "alpha", defaultTopic)
	sysWaitTopics(t, "beta", defaultTopic)

	e2eSysJoinTopic(t, first, "t1")
	if text, isError := first.Call(t, "leave_topic", map[string]any{"name": defaultTopic}); isError {
		t.Fatalf("leave_topic %q failed: %s", defaultTopic, text)
	}
	sysWaitTopics(t, "alpha", "t1")
	sysWaitTopics(t, "beta", defaultTopic)

	e2eSysJoinTopic(t, second, "t2")
	sysWaitTopics(t, "beta", defaultTopic, "t2")
	sysWaitTopics(t, "alpha", "t1")

	closeSession(t, first)
	closeSession(t, second)
	sysWaitNoAgent(t, "alpha")
	sysWaitNoAgent(t, "beta")

	resumedFirst := syscontainer.NewSession(t, "peer", "alpha",
		syscontainer.WithPID(51003), syscontainer.WithSessionID(sessionID),
		syscontainer.WithStartedAt(time.UnixMilli(1766200202000)), syscontainer.WithWorkdir(repoDir))
	resumedSecond := syscontainer.NewSession(t, "other", "beta",
		syscontainer.WithPID(51004), syscontainer.WithSessionID(sessionID),
		syscontainer.WithStartedAt(time.UnixMilli(1766200203000)), syscontainer.WithWorkdir(repoDir))
	e2eSysWaitRegistered(t, resumedFirst)
	e2eSysWaitRegistered(t, resumedSecond)
	sysWaitTopics(t, "alpha", "t1")
	sysWaitTopics(t, "beta", defaultTopic, "t2")
	closeSession(t, resumedFirst)
	closeSession(t, resumedSecond)
}

// TestREQAgentMessaging149_BrokerReadsNoSessionTranscripts checks that the
// Broker's file trace holds no session transcript while a background session
// scans its transcripts.
func TestREQAgentMessaging149_BrokerReadsNoSessionTranscripts(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	if err := os.MkdirAll(filepath.Dir(req088SystemConfig), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(req088SystemConfig), err)
	}
	req088WriteRootConfig(t, req088SystemConfig, "broker:\n  alias: sys\n")
	broker := req088StartTracedBroker(t, "root", e2eSystemSocketPath)
	t.Cleanup(func() { _ = os.RemoveAll(filepath.Dir(e2eSystemSocketPath)) })

	original := syscontainer.NewSession(t, "peer", "orig149",
		syscontainer.WithPID(52001), syscontainer.WithSessionID("S149-1"),
		syscontainer.WithStartedAt(time.UnixMilli(1766200300000)))
	e2eSysWaitRegistered(t, original)
	original.AppendContinuedIn("proj", "S149-1", "S149-2", time.Now())
	background := syscontainer.NewSession(t, "peer", "bg149",
		syscontainer.WithPID(52002), syscontainer.WithSessionID("S149-2"),
		syscontainer.WithJobID("job-149"),
		syscontainer.WithStartedAt(time.UnixMilli(1766200301000)))
	e2eSysWaitRegistered(t, background)
	closeSession(t, original)
	closeSession(t, background)
	req088WaitMCPGone(t)
	broker.stop(t)

	lines := req088TraceLines(t, broker.tracePath)
	if len(lines) == 0 {
		t.Fatal("the Broker file trace is empty")
	}
	req088AssertNoRegistryOpen(t, broker.tracePath, original.Fake.ConfigDir(), background.Fake.ConfigDir())
	for _, line := range lines {
		if strings.Contains(line, ".jsonl") {
			t.Fatalf("the Broker's file trace names a session transcript: %s", line)
		}
	}
}
