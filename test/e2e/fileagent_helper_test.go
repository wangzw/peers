//go:build e2e

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"runtime"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// fileAgentDigest returns the lowercase hexadecimal SHA-256 of data.
func fileAgentDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// fileAgentZeroDigest returns the lowercase hexadecimal SHA-256 of n zero
// bytes.
func fileAgentZeroDigest(n int) string {
	h := sha256.New()
	var chunk [64 << 10]byte
	for n > 0 {
		k := len(chunk)
		if n < k {
			k = n
		}
		_, _ = h.Write(chunk[:k])
		n -= k
	}
	return hex.EncodeToString(h.Sum(nil))
}

// fileAgentBound bounds waiting for an event the test adapter emits on its own.
const fileAgentBound = 30 * time.Second

// fileAgentBinary builds the e2e-fileagent test adapter with the tags the
// node's Broker runs with.
func fileAgentBinary(t *testing.T) string {
	t.Helper()
	return harness.BuildPackage(t, "./test/e2e/cmd/e2e-fileagent", runtime.GOOS, runtime.GOARCH, "e2e", "peers_testenv")
}

// fileAgent is one e2e-fileagent process started on a host-local node.
type fileAgent struct {
	host *harness.Node
	chat *harness.Chat
}

// fileAgentStart starts the test adapter on host in workdir with env additions.
func fileAgentStart(t *testing.T, host *harness.Node, workdir string, env map[string]string) *fileAgent {
	t.Helper()
	bin := fileAgentBinary(t)
	chat := host.StartProgram(t, harness.ProgramSpec{
		Path:    bin,
		Workdir: workdir,
		Env:     env,
	})
	return &fileAgent{host: host, chat: chat}
}

// Send writes one command object as a JSON line.
func (fa *fileAgent) Send(t *testing.T, command map[string]any) {
	t.Helper()
	data, err := json.Marshal(command)
	if err != nil {
		t.Fatalf("encoding an e2e-fileagent command: %v", err)
	}
	fa.chat.WriteLine(t, string(data))
}

// Mark returns the current output line count, for a wait that starts after it.
func (fa *fileAgent) Mark() int { return len(fa.chat.Lines()) }

// WaitEvent waits up to bound for the first event line at or after from that
// match accepts, and returns it decoded.
func (fa *fileAgent) WaitEvent(t *testing.T, from int, bound time.Duration, what string, match func(map[string]any) bool) map[string]any {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		lines := fa.chat.Lines()
		if from > len(lines) {
			from = 0
		}
		for _, line := range lines[from:] {
			var event map[string]any
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				continue
			}
			if match(event) {
				return event
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("%s: no matching event within %s; lines from %d: %v", what, bound, from, lines[min(from, len(lines)):])
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Events returns every decoded event line the adapter has written.
func (fa *fileAgent) Events(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range fa.chat.Lines() {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			continue
		}
		out = append(out, event)
	}
	return out
}

// EventsOf returns the events at or after from whose event name is name and
// whose agent, when agent is non-empty, equals agent.
func (fa *fileAgent) EventsOf(t *testing.T, from int, name, agent string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, event := range fa.Events(t) {
		if eventOf(event) != name {
			continue
		}
		if agent != "" && eventAgent(event) != agent {
			continue
		}
		out = append(out, event)
	}
	return out
}

func eventOf(event map[string]any) string {
	v, _ := event["event"].(string)
	return v
}

func eventAgent(event map[string]any) string {
	v, _ := event["agent"].(string)
	return v
}

func eventString(event map[string]any, key string) string {
	v, _ := event[key].(string)
	return v
}

func eventBool(event map[string]any, key string) bool {
	v, _ := event[key].(bool)
	return v
}

func eventNumber(event map[string]any, key string) float64 {
	v, _ := event[key].(float64)
	return v
}

// Register registers an agent under key with name and topics, returning its
// registered event.
func (fa *fileAgent) Register(t *testing.T, key, name string, topics ...string) map[string]any {
	t.Helper()
	from := fa.Mark()
	cmd := map[string]any{"cmd": "register", "agent": key, "name": name}
	if len(topics) > 0 {
		cmd["topics"] = topics
	}
	fa.Send(t, cmd)
	return fa.WaitEvent(t, from, fileAgentBound, "registered agent "+key, func(event map[string]any) bool {
		return eventOf(event) == "registered" && eventAgent(event) == key
	})
}

// WaitOffer waits for the offer event carrying offerID.
func (fa *fileAgent) WaitOffer(t *testing.T, from int, agent, offerID string, bound time.Duration) map[string]any {
	t.Helper()
	return fa.WaitEvent(t, from, bound, "offer "+offerID, func(event map[string]any) bool {
		return eventOf(event) == "offer" && eventString(event, "offer_id") == offerID && (agent == "" || eventAgent(event) == agent)
	})
}

// WaitPlanDone waits for the plan_done event of offerID and plan.
func (fa *fileAgent) WaitPlanDone(t *testing.T, from int, agent, offerID, plan string, bound time.Duration) map[string]any {
	t.Helper()
	return fa.WaitEvent(t, from, bound, "plan_done "+plan, func(event map[string]any) bool {
		return eventOf(event) == "plan_done" && eventString(event, "offer_id") == offerID && eventString(event, "plan") == plan && (agent == "" || eventAgent(event) == agent)
	})
}

// WaitOfferSent waits for a successful offer_sent event and returns its offer
// id.
func (fa *fileAgent) WaitOfferSent(t *testing.T, from int, agent string, bound time.Duration) string {
	t.Helper()
	event := fa.WaitEvent(t, from, bound, "offer_sent", func(event map[string]any) bool {
		return eventOf(event) == "offer_sent" && eventBool(event, "ok") && (agent == "" || eventAgent(event) == agent)
	})
	id := eventString(event, "offer_id")
	if id == "" {
		t.Fatalf("offer_sent event carries no offer id: %v", event)
	}
	return id
}

// Stop ends the program's input and waits for it to exit.
func (fa *fileAgent) Stop(t *testing.T) {
	t.Helper()
	fa.chat.CloseInput(t)
	fa.chat.Wait(t, 5*time.Second)
}

// FindAgent returns the unique address of the agent named name from a session's
// listing.
func fileAgentFindAddress(t *testing.T, out mcpserver.ListAgentsOut, name string) string {
	t.Helper()
	for _, agent := range out.Agents {
		got, _, _ := chatSplitAddress(agent.Address)
		if got == name {
			if agent.UniqueAddress == "" {
				t.Fatalf("agent %s has no unique address: %+v", name, agent)
			}
			return agent.UniqueAddress
		}
	}
	t.Fatalf("no agent named %s is listed", name)
	return ""
}
