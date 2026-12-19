//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

func sessionDefaultID(s *harness.Session) string {
	return fmt.Sprintf("session-%d", s.Fake().PID())
}

func scStartSession(t *testing.T, host *harness.Node, spec harness.SessionSpec) *harness.Session {
	t.Helper()
	spec.StartMCP = true
	if spec.ConfigDir != "" {
		spec.ExportConfigDir = true
	}
	return host.StartSession(t, spec)
}

func scStartObserver(t *testing.T, host *harness.Node, ws string, topics ...string) *harness.Session {
	t.Helper()
	observer := lifecycleSession(t, host, "observer", ws)
	topicsWaitRegistered(t, observer)
	for _, topic := range topics {
		lifecycleJoin(t, observer, topic)
		lifecycleWaitTopic(t, observer, topic)
	}
	return observer
}

func scWaitTopics(t *testing.T, s *harness.Session, want ...string) {
	t.Helper()
	topicsWaitJoinedSet(t, s, want...)
}

// scChangeSessionID changes the session id and a status, waiting until the
// observer sees the status so the adapter has read the new record before the
// next topic call or assertion.
func scChangeSessionID(t *testing.T, s, observer *harness.Session, name, sessionID string, busy bool) {
	t.Helper()
	s.Fake().SetSessionID(sessionID)
	s.Fake().SetBusy(busy)
	want := "idle"
	if busy {
		want = "busy"
	}
	lifecycleWaitStatus(t, observer, name, want)
}

// scConsistentlyTopics checks that s keeps exactly want as its joined topics for
// at least a second after a session-id change that does not change them.
func scConsistentlyTopics(t *testing.T, s *harness.Session, want ...string) {
	t.Helper()
	harness.ConsistentlyPoll(t, 1*time.Second, harness.TopicCallPollBound, "the joined topics stay exactly "+strings.Join(want, ", "), nil, func(deadline time.Time) harness.Observation {
		out, state := lifecycleListTopicsPoll(t, deadline, s)
		if state != "" {
			return harness.Unobservable(state)
		}
		if !lifecycleSameSet(out.Joined, want) {
			return harness.Observed(false, fmt.Sprintf("joined topics are %v, want %v", out.Joined, want))
		}
		return harness.Observed(true, "")
	})
}

// scWaitAgentsByName waits until observer sees count agents with the given name
// and returns their list entries.
func scWaitAgentsByName(t *testing.T, observer *harness.Session, name string, count int) []mcpserver.AgentOut {
	t.Helper()
	var found []mcpserver.AgentOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, fmt.Sprintf("%d agents named %s are visible", count, name), func(deadline time.Time) (bool, string) {
		out, state := lifecycleListAgentsPoll(t, deadline, observer, nil)
		if state != "" {
			return false, state
		}
		found = scAgentsByName(out, name)
		if len(found) != count {
			return false, fmt.Sprintf("agents named %s = %d, want %d", name, len(found), count)
		}
		return true, ""
	})
	return found
}

func scAgentsByName(out mcpserver.ListAgentsOut, name string) []mcpserver.AgentOut {
	var found []mcpserver.AgentOut
	for _, agent := range out.Agents {
		if lifecycleAddressName(agent.Address) == name {
			found = append(found, agent)
		}
	}
	return found
}

func scSelfUnique(t *testing.T, s *harness.Session) string {
	t.Helper()
	var unique string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session reports its unique address", func(deadline time.Time) (bool, string) {
		out, state := lifecycleListAgentsPoll(t, deadline, s, nil)
		if state != "" {
			return false, state
		}
		if out.SelfUniqueAddress == "" {
			return false, "self_unique_address is empty"
		}
		unique = out.SelfUniqueAddress
		return true, ""
	})
	return unique
}

func scWaitRegistered(t *testing.T, s *harness.Session) mcpserver.ListAgentsOut {
	t.Helper()
	var out mcpserver.ListAgentsOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session is registered", func(deadline time.Time) (bool, string) {
		var state string
		out, state = lifecycleListAgentsPoll(t, deadline, s, nil)
		if state != "" {
			return false, state
		}
		if out.Self == "" {
			return false, "self_address is empty"
		}
		return true, ""
	})
	return out
}

// TestLocalSessionContinuation covers the session-key rules a Claude Code
// session meets across in-process session id changes, resumed processes,
// background sessions, forks and reused process ids.
func TestLocalSessionContinuation(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "continuation"})
	listen := host.FreeAddr(t)
	config := harness.ConfigYAML("broker:\n  listen: " + yamlString(listen) + "\n  advertise: " + yamlString(listen) + "\n  public: true")
	lifecycleStartBroker(t, host, config, listen)

	t.Run("REQ-agent-messaging-147 two processes of running session", func(t *testing.T) {
		ws := topicsPlain(t)
		configDir := t.TempDir()
		first := scStartSession(t, host, harness.SessionSpec{Name: "same", Workdir: ws, ConfigDir: configDir, SessionID: "S147"})
		defer first.End(t)
		scWaitRegistered(t, first)
		lifecycleJoin(t, first, "t1")
		scWaitTopics(t, first, "t1")
		firstUnique := scSelfUnique(t, first)

		second := scStartSession(t, host, harness.SessionSpec{Name: "same", Workdir: ws, ConfigDir: configDir, SessionID: "S147"})
		defer second.End(t)
		scWaitRegistered(t, second)
		scWaitTopics(t, second, "t1")
		secondUnique := scSelfUnique(t, second)
		if firstUnique == secondUnique {
			t.Fatalf("two processes of one session share the unique address %q", firstUnique)
		}
		scWaitTopics(t, first, "t1")

		observer := scStartObserver(t, host, ws, "t1")
		defer observer.End(t)
		agents := scWaitAgentsByName(t, observer, "same", 2)
		for _, agent := range agents {
			if !lifecycleSameSet(agent.SharedTopics, []string{"t1"}) {
				t.Errorf("agent %s shared topics = %v, want [t1]", agent.UniqueAddress, agent.SharedTopics)
			}
		}
		alias := lifecycleAlias(t, scSessionSelfAddress(t, observer))
		res := observer.Call(t, "send_message", map[string]any{"to": "same@" + alias, "message": "by name"})
		res.MustCode(t, "ambiguous")
		for _, unique := range []string{firstUnique, secondUnique} {
			if !strings.Contains(res.Text, unique) {
				t.Errorf("ambiguous error %q does not list %q", res.Text, unique)
			}
		}

		res = observer.Call(t, "send_message", map[string]any{"to": firstUnique, "message": "to-first"})
		res.MustOK(t)
		if frame := first.WaitFrame(t, harness.EventTimeout); !strings.Contains(frame.Content, "to-first") {
			t.Errorf("first process received %q, want to-first", frame.Content)
		}
		harness.Consistently(t, 300*time.Millisecond, "the second process receives nothing for the first", func() (bool, string) {
			if frames := second.Fake().Frames(); len(frames) != 0 {
				return false, fmt.Sprintf("second process received %d frames", len(frames))
			}
			return true, ""
		})
		res = observer.Call(t, "send_message", map[string]any{"to": secondUnique, "message": "to-second"})
		res.MustOK(t)
		if frame := second.WaitFrame(t, harness.EventTimeout); !strings.Contains(frame.Content, "to-second") {
			t.Errorf("second process received %q, want to-second", frame.Content)
		}
		if frames := first.Fake().Frames(); len(frames) != 1 {
			t.Errorf("first process received %d frames, want 1", len(frames))
		}

		lifecycleJoin(t, second, "t2")
		scWaitTopics(t, second, "t1", "t2")
		scWaitTopics(t, first, "t1")
		lifecycleLeave(t, first, "t1")
		lifecycleJoin(t, first, "t3")
		scWaitTopics(t, first, "t3")
		scWaitTopics(t, second, "t1", "t2")
	})

	t.Run("REQ-topics-037 background move copies original session", func(t *testing.T) {
		ws := topicsProject(t, "topics: [d1]\n", "https://github.com/org/repo")
		configDir := t.TempDir()
		original := scStartSession(t, host, harness.SessionSpec{Name: "source", Workdir: ws, ConfigDir: configDir, SessionID: "S37-1"})
		defer original.End(t)
		scWaitRegistered(t, original)
		lifecycleJoin(t, original, "t1")
		scWaitTopics(t, original, "d1", "t1")
		original.Fake().AppendContinuedIn("proj", "S37-1", "S37-2", time.Now())

		background := scStartSession(t, host, harness.SessionSpec{Name: "source", Workdir: ws, ConfigDir: configDir, SessionID: "S37-2", JobID: "job-bg"})
		defer background.End(t)
		scWaitRegistered(t, background)
		scWaitTopics(t, background, "d1", "t1")

		original.Fake().AppendContinuedIn("proj", "ghost37", "S37-2u", time.Now())
		unknown := scStartSession(t, host, harness.SessionSpec{Name: "source", Workdir: ws, ConfigDir: configDir, SessionID: "S37-2u", JobID: "job-bg-2"})
		defer unknown.End(t)
		scWaitRegistered(t, unknown)
		scWaitTopics(t, unknown, "d1")
	})

	t.Run("REQ-topics-038 in-process resume of another conversation", func(t *testing.T) {
		ws := topicsPlain(t)
		observer := scStartObserver(t, host, ws, "t1", "t2", "t3")
		defer observer.End(t)

		x := scStartSession(t, host, harness.SessionSpec{Name: "x", Workdir: ws, SessionID: "X38"})
		scWaitRegistered(t, x)
		lifecycleJoin(t, x, "t1")
		scWaitTopics(t, x, "t1")
		x.End(t)

		a := scStartSession(t, host, harness.SessionSpec{Name: "a", Workdir: ws, SessionID: "SA38"})
		defer a.End(t)
		scWaitRegistered(t, a)
		lifecycleJoin(t, a, "t2")
		scWaitTopics(t, a, "t2")
		scChangeSessionID(t, a, observer, "a", "X38", true)
		scWaitTopics(t, a, "t1")

		xb := scStartSession(t, host, harness.SessionSpec{Name: "x-b", Workdir: ws, SessionID: "X38b"})
		scWaitRegistered(t, xb)
		lifecycleJoin(t, xb, "t1")
		lifecycleJoin(t, xb, "t3")
		scWaitTopics(t, xb, "t1", "t3")
		xb.End(t)

		ab := scStartSession(t, host, harness.SessionSpec{Name: "a-b", Workdir: ws, SessionID: "SA38b"})
		defer ab.End(t)
		scWaitRegistered(t, ab)
		lifecycleJoin(t, ab, "t2")
		lifecycleJoin(t, ab, "t3")
		scWaitTopics(t, ab, "t2", "t3")
		scChangeSessionID(t, ab, observer, "a-b", "X38b", true)
		scWaitTopics(t, ab, "t1", "t3")
	})

	t.Run("REQ-topics-039 in-process session id changes", func(t *testing.T) {
		ws := topicsPlain(t)
		t.Run("fresh session id keeps topics", func(t *testing.T) {
			observer := scStartObserver(t, host, ws, "t1")
			defer observer.End(t)
			a := scStartSession(t, host, harness.SessionSpec{Name: "a", Workdir: ws, SessionID: "S39a"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "t1")
			scChangeSessionID(t, a, observer, "a", "fresh39a", true)
			scWaitTopics(t, a, "t1")
			scConsistentlyTopics(t, a, "t1")
		})
		t.Run("ended process session id takes its topics", func(t *testing.T) {
			observer := scStartObserver(t, host, ws, "t1", "t2")
			defer observer.End(t)
			x := scStartSession(t, host, harness.SessionSpec{Name: "x", Workdir: ws, SessionID: "X39b"})
			scWaitRegistered(t, x)
			lifecycleJoin(t, x, "t2")
			scWaitTopics(t, x, "t2")
			x.End(t)
			a := scStartSession(t, host, harness.SessionSpec{Name: "a", Workdir: ws, SessionID: "S39b"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "t1")
			scChangeSessionID(t, a, observer, "a", "X39b", true)
			scWaitTopics(t, a, "t2")
		})
		t.Run("fresh id takes the key the process left last", func(t *testing.T) {
			observer := scStartObserver(t, host, ws, "t1", "t2")
			defer observer.End(t)
			x := scStartSession(t, host, harness.SessionSpec{Name: "x", Workdir: ws, SessionID: "X39c"})
			scWaitRegistered(t, x)
			lifecycleJoin(t, x, "t2")
			scWaitTopics(t, x, "t2")
			x.End(t)
			a := scStartSession(t, host, harness.SessionSpec{Name: "a", Workdir: ws, SessionID: "S39c"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "t1")
			scChangeSessionID(t, a, observer, "a", "X39c", true)
			scWaitTopics(t, a, "t2")
			scChangeSessionID(t, a, observer, "a", "fresh39c", false)
			scWaitTopics(t, a, "t2")
			scConsistentlyTopics(t, a, "t2")
		})
	})

	t.Run("REQ-topics-044 resume back to a held key", func(t *testing.T) {
		ws := topicsPlain(t)
		t.Run("cleared key then original", func(t *testing.T) {
			observer := scStartObserver(t, host, ws, "t1")
			defer observer.End(t)
			a := scStartSession(t, host, harness.SessionSpec{Name: "a", Workdir: ws, SessionID: "S44a1"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "t1")
			scChangeSessionID(t, a, observer, "a", "S44a2", true)
			scWaitTopics(t, a, "t1")
			scConsistentlyTopics(t, a, "t1")
			lifecycleJoin(t, a, "t2")
			scWaitTopics(t, a, "t1", "t2")
			scChangeSessionID(t, a, observer, "a", "S44a1", false)
			scWaitTopics(t, a, "t1")
		})
		t.Run("shared topic kept after a leave in the cleared key", func(t *testing.T) {
			observer := scStartObserver(t, host, ws, "t3")
			defer observer.End(t)
			a := scStartSession(t, host, harness.SessionSpec{Name: "a", Workdir: ws, SessionID: "S44b1"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			lifecycleJoin(t, a, "t3")
			scWaitTopics(t, a, "t1", "t3")
			scChangeSessionID(t, a, observer, "a", "S44b2", true)
			scWaitTopics(t, a, "t1", "t3")
			scConsistentlyTopics(t, a, "t1", "t3")
			lifecycleLeave(t, a, "t1")
			scWaitTopics(t, a, "t3")
			scChangeSessionID(t, a, observer, "a", "S44b1", false)
			scWaitTopics(t, a, "t1", "t3")
		})
	})

	t.Run("REQ-topics-036 resume copies the original session entry", func(t *testing.T) {
		ws := topicsOrigin(t, "https://github.com/org/repo")
		original := scStartSession(t, host, harness.SessionSpec{Name: "resumed", Workdir: ws, SessionID: "S36a"})
		scWaitRegistered(t, original)
		lifecycleJoin(t, original, "t1")
		lifecycleJoinPublic(t, original, "t2", "public topic t2")
		scWaitTopics(t, original, "github.com/org/repo", "t1", "t2")
		lifecycleLeave(t, original, "github.com/org/repo")
		scWaitTopics(t, original, "t1", "t2")
		observer := scStartObserver(t, host, ws, "t1", "t2")
		defer observer.End(t)
		viewer := scStartSession(t, host, harness.SessionSpec{Name: "public-viewer", Workdir: ws})
		defer viewer.End(t)
		scWaitRegistered(t, viewer)
		original.End(t)

		resumed := scStartSession(t, host, harness.SessionSpec{Name: "resumed", Workdir: ws, SessionID: "S36a"})
		defer resumed.End(t)
		scWaitRegistered(t, resumed)
		scWaitTopics(t, resumed, "t1", "t2")
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the observer sees the resumed agent sharing t1 and t2", func(deadline time.Time) (bool, string) {
			out, state := lifecycleListAgentsPoll(t, deadline, observer, nil)
			if state != "" {
				return false, state
			}
			entry, ok := lifecycleFindAgent(out, "resumed")
			if !ok {
				return false, "resumed is not listed"
			}
			if !lifecycleSameSet(entry.SharedTopics, []string{"t1", "t2"}) {
				return false, fmt.Sprintf("shared topics are %v, want t1 and t2", entry.SharedTopics)
			}
			return true, ""
		})
		harness.EventuallyPoll(t, harness.EventTimeout, "public topic t2 carries its description", func(deadline time.Time) (bool, string) {
			out, state := topicsListPoll(t, deadline, viewer)
			if state != "" {
				return false, state
			}
			for _, public := range out.Public {
				if public.Name == "t2" {
					if public.Description != "public topic t2" {
						return false, fmt.Sprintf("public t2 description = %q, want public topic t2", public.Description)
					}
					return true, ""
				}
			}
			return false, fmt.Sprintf("public topics are %v", out.Public)
		})

		// The most recently updated entry of the session id wins even when the
		// process that made it ended first.
		p1 := scStartSession(t, host, harness.SessionSpec{Name: "twop", Workdir: ws, SessionID: "S36b"})
		scWaitRegistered(t, p1)
		lifecycleJoin(t, p1, "t1")
		scWaitTopics(t, p1, "github.com/org/repo", "t1")
		p2 := scStartSession(t, host, harness.SessionSpec{Name: "twop", Workdir: ws, SessionID: "S36b"})
		scWaitRegistered(t, p2)
		scWaitTopics(t, p2, "github.com/org/repo", "t1")
		lifecycleJoin(t, p2, "t3")
		scWaitTopics(t, p2, "github.com/org/repo", "t1", "t3")
		p2.End(t)
		p1.End(t)
		p3 := scStartSession(t, host, harness.SessionSpec{Name: "twop", Workdir: ws, SessionID: "S36b"})
		defer p3.End(t)
		scWaitRegistered(t, p3)
		scWaitTopics(t, p3, "github.com/org/repo", "t1", "t3")
	})

	t.Run("REQ-topics-040 default topics when the key starts new", func(t *testing.T) {
		ws := topicsProject(t, "topics: [d1]\n", "https://github.com/org/repo")

		t.Run("fork starts in the default topic", func(t *testing.T) {
			configDir := t.TempDir()
			a := scStartSession(t, host, harness.SessionSpec{Name: "fork-a", Workdir: ws, ConfigDir: configDir, SessionID: "A40fork"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "d1", "t1")

			fork := scStartSession(t, host, harness.SessionSpec{Name: "fork-b", Workdir: ws, ConfigDir: configDir, SessionID: "F40fork", JobID: "job-fork"})
			defer fork.End(t)
			scWaitRegistered(t, fork)
			scWaitTopics(t, fork, "d1")
			scWaitTopics(t, a, "d1", "t1")
		})

		t.Run("unknown continued-from id starts in the default topic", func(t *testing.T) {
			configDir := t.TempDir()
			a := scStartSession(t, host, harness.SessionSpec{Name: "u40-a", Workdir: ws, ConfigDir: configDir, SessionID: "A40unk"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "d1", "t1")
			a.Fake().AppendContinuedIn("proj", "ghost40unk", "B40unk", time.Now())

			bg := scStartSession(t, host, harness.SessionSpec{Name: "u40-b", Workdir: ws, ConfigDir: configDir, SessionID: "B40unk", JobID: "job-u40"})
			defer bg.End(t)
			scWaitRegistered(t, bg)
			scWaitTopics(t, bg, "d1")
		})

		t.Run("moved line outside the last 4 KiB starts in the default topic", func(t *testing.T) {
			configDir := t.TempDir()
			a := scStartSession(t, host, harness.SessionSpec{Name: "o40-a", Workdir: ws, ConfigDir: configDir, SessionID: "A40out"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "d1", "t1")
			now := time.Now()
			a.Fake().AppendContinuedIn("proj", "A40out", "B40out", now)
			pad := []byte(strings.Repeat("{\"type\":\"pad\"}\n", 500))
			a.Fake().AppendTranscript("proj", "A40out", pad, now)

			bg := scStartSession(t, host, harness.SessionSpec{Name: "o40-b", Workdir: ws, ConfigDir: configDir, SessionID: "B40out", JobID: "job-o40"})
			defer bg.End(t)
			scWaitRegistered(t, bg)
			scWaitTopics(t, bg, "d1")
		})

		for _, tc := range []struct {
			name   string
			id     string
			others int
			want   []string
		}{
			{name: "31 newer transcripts share t1", id: "31", others: 31, want: []string{"d1", "t1"}},
			{name: "32 newer transcripts start in the default topic", id: "32", others: 32, want: []string{"d1"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				configDir := t.TempDir()
				origID, bgID := "A40f"+tc.id, "B40f"+tc.id
				a := scStartSession(t, host, harness.SessionSpec{Name: "f40-a", Workdir: ws, ConfigDir: configDir, SessionID: origID})
				defer a.End(t)
				scWaitRegistered(t, a)
				lifecycleJoin(t, a, "t1")
				scWaitTopics(t, a, "d1", "t1")
				base := time.Now().Add(-45 * time.Second)
				a.Fake().AppendContinuedIn("proj", origID, bgID, base)
				for i := 0; i < tc.others; i++ {
					mod := base.Add(time.Duration(i+1) * time.Second)
					a.Fake().AppendTranscript("proj", fmt.Sprintf("filler-%02d", i), []byte("{\"type\":\"other\"}\n"), mod)
				}
				bg := scStartSession(t, host, harness.SessionSpec{Name: "f40-b", Workdir: ws, ConfigDir: configDir, SessionID: bgID, JobID: "job-f40"})
				defer bg.End(t)
				scWaitRegistered(t, bg)
				scWaitTopics(t, bg, tc.want...)
			})
		}

		t.Run("moved line without a terminating newline starts in the default topic", func(t *testing.T) {
			configDir := t.TempDir()
			a := scStartSession(t, host, harness.SessionSpec{Name: "n40-a", Workdir: ws, ConfigDir: configDir, SessionID: "A40nl"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "d1", "t1")
			line := []byte(`{"type":"continued-in","sessionId":"A40nl","continuedInSessionId":"B40nl"}`)
			a.Fake().AppendTranscript("proj", "A40nl", line, time.Now())

			bg := scStartSession(t, host, harness.SessionSpec{Name: "n40-b", Workdir: ws, ConfigDir: configDir, SessionID: "B40nl", JobID: "job-n40"})
			defer bg.End(t)
			scWaitRegistered(t, bg)
			scWaitTopics(t, bg, "d1")
		})

		t.Run("two matching lines start in the default topic", func(t *testing.T) {
			configDir := t.TempDir()
			z := scStartSession(t, host, harness.SessionSpec{Name: "tw40-z", Workdir: ws, ConfigDir: configDir, SessionID: "Z40two"})
			scWaitRegistered(t, z)
			lifecycleJoin(t, z, "t2")
			scWaitTopics(t, z, "d1", "t2")
			z.End(t)

			a := scStartSession(t, host, harness.SessionSpec{Name: "tw40-a", Workdir: ws, ConfigDir: configDir, SessionID: "A40two"})
			defer a.End(t)
			scWaitRegistered(t, a)
			lifecycleJoin(t, a, "t1")
			scWaitTopics(t, a, "d1", "t1")
			now := time.Now()
			a.Fake().AppendContinuedIn("proj", "A40two", "B40two", now)
			second := []byte(`{"type":"continued-in","sessionId":"Z40two","continuedInSessionId":"B40two"}` + "\n")
			a.Fake().AppendTranscript("proj", "A40two", second, now)

			bg := scStartSession(t, host, harness.SessionSpec{Name: "tw40-b", Workdir: ws, ConfigDir: configDir, SessionID: "B40two", JobID: "job-tw40"})
			defer bg.End(t)
			scWaitRegistered(t, bg)
			scWaitTopics(t, bg, "d1")
		})
	})

	t.Run("REQ-topics-041 reused process id is another process", func(t *testing.T) {
		ws := topicsProject(t, "topics: [d1]\n", "https://github.com/org/repo")
		configDir := t.TempDir()
		const pid = 61041
		p := scStartSession(t, host, harness.SessionSpec{
			Name: "reused", Workdir: ws, ConfigDir: configDir,
			PID: pid, SessionID: "S41p", StartedAt: time.UnixMilli(1766200100000),
		})
		scWaitRegistered(t, p)
		lifecycleJoin(t, p, "t1")
		scWaitTopics(t, p, "d1", "t1")
		p.End(t)

		fresh := scStartSession(t, host, harness.SessionSpec{
			Name: "reused", Workdir: ws, ConfigDir: configDir,
			PID: pid, SessionID: "S41-fresh", StartedAt: time.UnixMilli(1766200100500),
		})
		scWaitRegistered(t, fresh)
		scWaitTopics(t, fresh, "d1")
		fresh.End(t)

		sameID := scStartSession(t, host, harness.SessionSpec{
			Name: "reused", Workdir: ws, ConfigDir: configDir,
			PID: pid, SessionID: "S41p", StartedAt: time.UnixMilli(1766200101000),
		})
		defer sameID.End(t)
		scWaitRegistered(t, sameID)
		scWaitTopics(t, sameID, "d1", "t1")
	})

	t.Run("REQ-agent-messaging-149 adapter opens only allowed files", func(t *testing.T) {
		t.Run("background move and fork", func(t *testing.T) {
			ws := topicsPlain(t)
			configDir := t.TempDir()
			prePath := filepath.Join(configDir, "projects", "pre", "S149-pre.jsonl")
			preData := []byte(`{"type":"other"}` + "\n")
			if err := os.MkdirAll(filepath.Dir(prePath), 0o700); err != nil {
				t.Fatalf("creating the pre-existing transcript directory: %v", err)
			}
			if err := os.WriteFile(prePath, preData, 0o600); err != nil {
				t.Fatalf("writing the pre-existing transcript: %v", err)
			}
			openA := filepath.Join(t.TempDir(), "opens-a.jsonl")
			original := scStartSession(t, host, harness.SessionSpec{
				Name: "inbox-orig", Workdir: ws, ConfigDir: configDir, SessionID: "S149a",
				Env: map[string]string{"PEERS_TEST_INBOX_OPEN_RECORD_FILE": openA},
			})
			defer original.End(t)
			scWaitRegistered(t, original)
			lifecycleJoin(t, original, "t1")
			scWaitTopics(t, original, "t1")

			observer := scStartObserver(t, host, ws, "t1")
			defer observer.End(t)

			now := time.Now()
			if err := os.Chtimes(prePath, now, now); err != nil {
				t.Fatalf("refreshing the pre-existing transcript's modification time: %v", err)
			}
			original.Fake().AppendContinuedIn("proj", "S149a", "S149b", now)
			original.Fake().AppendTranscript("proj2", "recent", []byte("x\n"), now.Add(-time.Second))
			large := bytes.Repeat([]byte("x\n"), 3000)
			original.Fake().AppendTranscript("proj2", "large", large, now.Add(-2*time.Second))
			original.Fake().AppendTranscript("proj2", "old", []byte("x\n"), now.Add(-61*time.Second))

			openB := filepath.Join(t.TempDir(), "opens-b.jsonl")
			background := scStartSession(t, host, harness.SessionSpec{
				Name: "inbox-bg", Workdir: ws, ConfigDir: configDir, SessionID: "S149b", JobID: "job-bg",
				Env: map[string]string{"PEERS_TEST_INBOX_OPEN_RECORD_FILE": openB},
			})
			defer background.End(t)
			scWaitRegistered(t, background)
			scWaitTopics(t, background, "t1")
			lifecycleWaitAgent(t, observer, "inbox-bg")
			linesB := scWaitOpenLines(t, openB, func(lines []scOpenLine) bool {
				return len(scTranscriptOpens(lines, configDir)) >= 4 && scHasOpenUnder(lines, filepath.Join(configDir, "sessions"))
			})
			scAssertOpensOnlySessionsOrTranscripts(t, linesB, configDir)
			opens := scTranscriptOpens(linesB, configDir)
			s1 := filepath.Join(configDir, "projects", "proj", "S149a.jsonl")
			recent := filepath.Join(configDir, "projects", "proj2", "recent.jsonl")
			largePath := filepath.Join(configDir, "projects", "proj2", "large.jsonl")
			old := filepath.Join(configDir, "projects", "proj2", "old.jsonl")
			if len(opens) != 4 {
				t.Fatalf("transcript opens = %v, want exactly S1, pre, recent and large", opens)
			}
			checkOneOpen(t, opens, s1, 0, fileSize(t, s1))
			checkOneOpen(t, opens, prePath, 0, int64(len(preData)))
			checkOneOpen(t, opens, recent, 0, 2)
			checkOneOpen(t, opens, largePath, int64(len(large))-4096, 4096)
			if _, ok := opens[old]; ok {
				t.Errorf("a transcript modified 61 seconds before the scan was opened: %s", old)
			}
			if !scHasOpenUnder(linesB, filepath.Join(configDir, "sessions")) {
				t.Errorf("the background MCP process recorded no session registry read")
			}

			if res := original.Call(t, "list_agents", nil); res.IsError {
				t.Fatalf("list_agents on the original session failed: %s", res.Text)
			}
			linesA := scWaitOpenLines(t, openA, func(lines []scOpenLine) bool {
				return scHasOpenUnder(lines, filepath.Join(configDir, "sessions"))
			})
			projectsPrefix := filepath.Join(configDir, "projects") + string(os.PathSeparator)
			for _, line := range linesA {
				if strings.HasPrefix(line.Path, projectsPrefix) {
					t.Fatalf("the original MCP process opened transcript %s", line.Path)
				}
			}

			before := scTranscriptOpens(scOpenLinesNow(t, openB), configDir)
			background.Fake().Rename("inbox-bg-renamed")
			lifecycleWaitAgent(t, observer, "inbox-bg-renamed")
			if res := background.Call(t, "list_agents", nil); res.IsError {
				t.Fatalf("list_agents after the record change failed: %s", res.Text)
			}
			after := scTranscriptOpens(scOpenLinesNow(t, openB), configDir)
			if !sameTranscriptOpens(before, after) {
				t.Fatalf("transcript opens changed after the first registration: before %v, after %v", before, after)
			}

			fresh := time.Now()
			for i, path := range []string{s1, prePath, recent, largePath} {
				mod := fresh.Add(-time.Duration(i) * time.Second)
				if err := os.Chtimes(path, mod, mod); err != nil {
					t.Fatalf("resetting the modification time of %s: %v", path, err)
				}
			}
			openFork := filepath.Join(t.TempDir(), "opens-fork.jsonl")
			fork := scStartSession(t, host, harness.SessionSpec{
				Name: "inbox-fork", Workdir: ws, ConfigDir: configDir, SessionID: "F149a", JobID: "job-fork",
				Env: map[string]string{"PEERS_TEST_INBOX_OPEN_RECORD_FILE": openFork},
			})
			defer fork.End(t)
			scWaitRegistered(t, fork)
			forkLines := scWaitOpenLines(t, openFork, func(lines []scOpenLine) bool {
				return len(scTranscriptOpens(lines, configDir)) >= 4
			})
			scAssertOpensOnlySessionsOrTranscripts(t, forkLines, configDir)
			forkOpens := scTranscriptOpens(forkLines, configDir)
			if len(forkOpens) != 4 {
				t.Fatalf("fork transcript opens = %v, want S1, pre, recent and large", forkOpens)
			}
			checkOneOpen(t, forkOpens, s1, 0, fileSize(t, s1))
			checkOneOpen(t, forkOpens, prePath, 0, int64(len(preData)))
			checkOneOpen(t, forkOpens, recent, 0, 2)
			checkOneOpen(t, forkOpens, largePath, int64(len(large))-4096, 4096)
			if _, ok := forkOpens[old]; ok {
				t.Errorf("a fork opened the transcript modified 61 seconds before its scan")
			}
		})

		t.Run("33 transcripts opens the 32 newest", func(t *testing.T) {
			ws := topicsPlain(t)
			configDir := t.TempDir()
			projects := filepath.Join(configDir, "projects", "proj33")
			if err := os.MkdirAll(projects, 0o700); err != nil {
				t.Fatalf("creating %s: %v", projects, err)
			}
			now := time.Now()
			data := []byte("{\"type\":\"other\"}\n")
			for i := 1; i <= 33; i++ {
				path := filepath.Join(projects, fmt.Sprintf("t%02d.jsonl", i))
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatalf("writing %s: %v", path, err)
				}
				mod := now.Add(-time.Duration(i) * time.Second)
				if err := os.Chtimes(path, mod, mod); err != nil {
					t.Fatalf("setting %s modification time: %v", path, err)
				}
			}
			old := filepath.Join(projects, "t-old.jsonl")
			if err := os.WriteFile(old, data, 0o600); err != nil {
				t.Fatalf("writing %s: %v", old, err)
			}
			oldMod := now.Add(-61 * time.Second)
			if err := os.Chtimes(old, oldMod, oldMod); err != nil {
				t.Fatalf("setting %s modification time: %v", old, err)
			}

			open := filepath.Join(t.TempDir(), "opens-33.jsonl")
			background := scStartSession(t, host, harness.SessionSpec{
				Name: "inbox-33", Workdir: ws, ConfigDir: configDir, SessionID: "S149c", JobID: "job-33",
				Env: map[string]string{"PEERS_TEST_INBOX_OPEN_RECORD_FILE": open},
			})
			defer background.End(t)
			scWaitRegistered(t, background)
			lines := scWaitOpenLines(t, open, func(lines []scOpenLine) bool {
				return len(scTranscriptOpens(lines, configDir)) >= 32
			})
			opens := scTranscriptOpens(lines, configDir)
			if len(opens) != 32 {
				t.Fatalf("transcript opens = %d, want 32", len(opens))
			}
			for i := 1; i <= 32; i++ {
				path := filepath.Join(projects, fmt.Sprintf("t%02d.jsonl", i))
				if got := opens[path]; len(got) != 1 || got[0].Offset != 0 || got[0].Bytes != int64(len(data)) {
					t.Errorf("transcript %d opens = %+v, want one whole read of %d bytes", i, got, len(data))
				}
			}
			oldest := filepath.Join(projects, "t33.jsonl")
			if _, ok := opens[oldest]; ok {
				t.Errorf("the 33rd most recent transcript was opened")
			}
			if _, ok := opens[old]; ok {
				t.Errorf("the transcript modified 61 seconds before the scan was opened")
			}
		})
	})
}

type scOpenLine struct {
	PID    int    `json:"pid"`
	Path   string `json:"path"`
	Offset int64  `json:"offset"`
	Bytes  int64  `json:"bytes"`
}

func scOpenLinesNow(t *testing.T, path string) []scOpenLine {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading open-record file %s: %v", path, err)
	}
	var lines []scOpenLine
	for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var line scOpenLine
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("decoding open-record line %q: %v", raw, err)
		}
		lines = append(lines, line)
	}
	return lines
}

func scWaitOpenLines(t *testing.T, path string, ready func([]scOpenLine) bool) []scOpenLine {
	t.Helper()
	var lines []scOpenLine
	harness.Eventually(t, harness.EventTimeout, "the open-record file records the expected reads", func() (bool, string) {
		data, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				return false, "not written yet"
			}
			return false, err.Error()
		}
		lines = lines[:0]
		for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if strings.TrimSpace(raw) == "" {
				continue
			}
			var line scOpenLine
			if err := json.Unmarshal([]byte(raw), &line); err != nil {
				return false, err.Error()
			}
			lines = append(lines, line)
		}
		if !ready(lines) {
			return false, fmt.Sprintf("open lines so far: %v", lines)
		}
		return true, ""
	})
	return lines
}

func scTranscriptOpens(lines []scOpenLine, configDir string) map[string][]scOpenLine {
	prefix := filepath.Join(configDir, "projects") + string(os.PathSeparator)
	out := make(map[string][]scOpenLine)
	for _, line := range lines {
		if strings.HasPrefix(line.Path, prefix) && strings.HasSuffix(line.Path, ".jsonl") {
			out[line.Path] = append(out[line.Path], line)
		}
	}
	return out
}

// scAssertOpensOnlySessionsOrTranscripts checks that every file the process
// recorded opening is a session registry record or a transcript the scan read.
func scAssertOpensOnlySessionsOrTranscripts(t *testing.T, lines []scOpenLine, configDir string) {
	t.Helper()
	sessionsPrefix := filepath.Join(configDir, "sessions") + string(os.PathSeparator)
	opens := scTranscriptOpens(lines, configDir)
	for _, line := range lines {
		if strings.HasPrefix(line.Path, sessionsPrefix) {
			continue
		}
		if _, ok := opens[line.Path]; ok {
			continue
		}
		t.Errorf("the background MCP process opened %s, which is neither a session registry record nor a window transcript", line.Path)
	}
}

func scHasOpenUnder(lines []scOpenLine, dir string) bool {
	prefix := filepath.Join(dir) + string(os.PathSeparator)
	for _, line := range lines {
		if strings.HasPrefix(line.Path, prefix) {
			return true
		}
	}
	return false
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}

func checkOneOpen(t *testing.T, opens map[string][]scOpenLine, path string, offset, size int64) {
	t.Helper()
	got := opens[path]
	if len(got) != 1 {
		t.Errorf("transcript %s opened %d times, want 1: %v", path, len(got), got)
		return
	}
	if got[0].Offset != offset || got[0].Bytes != size {
		t.Errorf("transcript %s read offset %d bytes %d, want offset %d bytes %d", path, got[0].Offset, got[0].Bytes, offset, size)
	}
}

func sameTranscriptOpens(a, b map[string][]scOpenLine) bool {
	if len(a) != len(b) {
		return false
	}
	for path, before := range a {
		after, ok := b[path]
		if !ok || len(before) != len(after) {
			return false
		}
		for i := range before {
			if before[i] != after[i] {
				return false
			}
		}
	}
	return true
}

// TestLocalSessionRestartMemoryOrder covers the restart order of
// REQ-topics-022 and REQ-topics-027: a memory-less MCP server process registers
// before the process that brings the session value back, so the later memory is
// ignored and the key starts in its default topics.
func TestLocalSessionRestartMemoryOrder(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "restart-order"})
	listen := host.FreeAddr(t)
	config := harness.ConfigYAML("broker:\n  listen: " + yamlString(listen) + "\n  advertise: " + yamlString(listen))
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	listen = start.Address(listen)
	config = harness.ConfigYAML("broker:\n  listen: " + yamlString(listen) + "\n  advertise: " + yamlString(listen))
	ws := topicsOrigin(t, "https://github.com/org/repo")

	session := scStartSession(t, host, harness.SessionSpec{Name: "held", Workdir: ws})
	defer session.End(t)
	scWaitRegistered(t, session)
	lifecycleJoin(t, session, "t1")
	scWaitTopics(t, session, "github.com/org/repo", "t1")
	topicsLeaveDefault(t, session)
	scWaitTopics(t, session, "t1")

	host.StopBroker(t, syscall.SIGTERM)
	hold := filepath.Join(t.TempDir(), "hold-session-memory")
	if err := os.WriteFile(hold, []byte("hold"), 0o600); err != nil {
		t.Fatalf("creating the hold file: %v", err)
	}
	session.StartExtraMCP(t)
	start = host.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: config,
		Env:        map[string]string{"PEERS_TEST_HOLD_SESSION_MEMORY": hold},
	})
	if !start.Running {
		t.Fatalf("the restarted Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}

	bin := ctBinary(t)
	harness.EventuallyPoll(t, max(lifecycleRestoreWait, harness.ListAgentsWaitBound), "the memory-less registration attaches and lists the agent", func(deadline time.Time) (bool, string) {
		res := host.ExecProgram(t, []string{bin, "status", "--json"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("status --json exited %d: %s", res.ExitCode, res.Stderr)
		}
		if !strings.Contains(res.Stdout, `"held`) {
			return false, "the agent is not listed yet"
		}
		return true, ""
	})
	if err := os.Remove(hold); err != nil {
		t.Fatalf("removing the hold file: %v", err)
	}

	var joined []string
	harness.EventuallyPoll(t, max(lifecycleRestoreWait, harness.TopicCallWaitBound), "list_topics succeeds through the session's own MCP server process", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListTopicsOut](t, deadline, session, "list_topics", nil)
		if state != "" {
			return false, state
		}
		joined = out.Joined
		return true, ""
	})
	if !lifecycleSameSet(joined, []string{"github.com/org/repo"}) {
		t.Fatalf("joined topics after the held registration released = %v, want the default topic only", joined)
	}
}

func lifecycleJoinPublic(t *testing.T, s *harness.Session, name, description string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "join_topic "+name+" publicly succeeds", func(deadline time.Time) (bool, string) {
		r, err := s.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{
			"name": name, "public": true, "description": description,
		})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

func lifecycleLeave(t *testing.T, s *harness.Session, name string) {
	t.Helper()
	topicsLeave(t, s, name)
}

func scSessionSelfAddress(t *testing.T, s *harness.Session) string {
	t.Helper()
	var address string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session reports its address", func(deadline time.Time) (bool, string) {
		out, state := lifecycleListAgentsPoll(t, deadline, s, nil)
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
