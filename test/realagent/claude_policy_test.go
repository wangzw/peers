//go:build realagent

package realagent

import (
	"os"
	"strings"
	"testing"
	"time"
)

// inboundWindow bounds how long a message must fail to reach a refused or held
// session before the test acts on the policy.
const inboundWindow = 20 * time.Second

// TestClaudeInboundPolicy covers the inbound policies of
// REQ-agent-messaging-024 and 090 and the no-policy bypass case of
// REQ-agent-messaging-064, each with a fresh session:
//
//   - refuse: the send succeeds, but no request carries the marker within 20 s
//     and before one typed turn, and the screen shows no body.
//   - hold: the send succeeds; no request carries the marker within 20 s; the
//     screen shows the held notice. Setting crossSessionInbound to accept while
//     the session runs makes the release line appear and the held marker arrive
//     as a user message within 20 s of the write.
//   - accept: the next answered request carries the marker, with no held notice.
//   - no policy started with --dangerously-skip-permissions: as accept.
func TestClaudeInboundPolicy(t *testing.T) {
	t.Run("refuse", func(t *testing.T) {
		h := newClaudeHarness(t, claudeOptions{
			peerMCP:   true,
			broker:    true,
			topics:    []string{claudeScenarioTopic},
			agentName: "claude-refuse",
			settings:  map[string]any{"crossSessionInbound": "refuse"},
		})
		h.StartClaude("one")
		_, s, agent := h.waitRegisteredSession("one", claudeScenarioTopic)

		const marker = "CLAUDE-REFUSE-MARKER"
		before := len(h.stubRequests())
		if text, isError, _ := s.send(agent.UniqueAddress, marker); isError {
			t.Fatalf("the send under refuse failed: %s", text)
		}
		deadline := time.Now().Add(inboundWindow)
		for time.Now().Before(deadline) {
			if entry := h.requestAfter(before, marker); entry != nil {
				t.Fatalf("under refuse the message reached a request; body:\n%s", mustJSON(requestBody(entry)))
			}
			screen := h.Screen("one")
			if strings.Contains(screen, marker) {
				t.Fatalf("under refuse the screen shows the message body:\n%s", screen)
			}
			if strings.Contains(screen, "Held peer message") {
				t.Fatalf("under refuse the screen shows a held notice:\n%s", screen)
			}
			time.Sleep(300 * time.Millisecond)
		}
		// One typed turn must not surface the message either.
		h.Send("one", "CLAUDE-REFUSE-TURN-AFTER")
		h.waitModelRequestAfterContaining(before, "CLAUDE-REFUSE-TURN-AFTER", 90*time.Second)
		if entry := h.requestAfter(before, marker); entry != nil {
			t.Fatalf("under refuse a typed turn carried the message; body:\n%s", mustJSON(requestBody(entry)))
		}
		if screen := h.Screen("one"); strings.Contains(screen, marker) {
			t.Fatalf("under refuse the screen shows the message after a typed turn:\n%s", screen)
		}
	})

	t.Run("hold", func(t *testing.T) {
		h := newClaudeHarness(t, claudeOptions{
			peerMCP:   true,
			broker:    true,
			topics:    []string{claudeScenarioTopic},
			agentName: "claude-hold",
			settings:  map[string]any{"crossSessionInbound": "hold"},
		})
		h.StartClaude("one")
		_, s, agent := h.waitRegisteredSession("one", claudeScenarioTopic)

		const marker = "CLAUDE-HOLD-MARKER"
		before := len(h.stubRequests())
		if text, isError, _ := s.send(agent.UniqueAddress, marker); isError {
			t.Fatalf("the send under hold failed: %s", text)
		}
		var noticeScreen string
		deadline := time.Now().Add(inboundWindow)
		for time.Now().Before(deadline) {
			if entry := h.requestAfter(before, marker); entry != nil {
				t.Fatalf("under hold the message reached a request; body:\n%s", mustJSON(requestBody(entry)))
			}
			if noticeScreen == "" {
				if screen := h.Screen("one"); strings.Contains(screen, "Held peer message") {
					noticeScreen = screen
				}
			}
			time.Sleep(300 * time.Millisecond)
		}
		if noticeScreen == "" {
			t.Fatalf("under hold the screen showed no held notice within %s; screen:\n%s", inboundWindow, h.Screen("one"))
		}
		if !strings.Contains(noticeScreen, "Held peer message") || !strings.Contains(noticeScreen, `"accept"`) {
			t.Fatalf("the held notice does not name accept as the remedy; screen:\n%s", strings.TrimSpace(noticeScreen))
		}
		t.Logf("PROBE policy_hold_notice = %s", strings.TrimSpace(noticeScreen))

		// The user action the notice gives: set crossSessionInbound to accept
		// while the session runs, written in one rename.
		writeAt := time.Now()
		h.setSettings(map[string]any{"crossSessionInbound": "accept"})
		releaseDeadline := writeAt.Add(inboundWindow)
		var released map[string]any
		releaseScreen := ""
		for time.Now().Before(releaseDeadline) {
			if released == nil {
				released = h.requestAfter(before, marker)
			}
			if releaseScreen == "" {
				if screen := h.Screen("one"); strings.Contains(screen, "Released 1 held cross-session message") {
					releaseScreen = screen
				}
			}
			if released != nil && releaseScreen != "" {
				break
			}
			time.Sleep(300 * time.Millisecond)
		}
		if releaseScreen == "" {
			t.Fatalf("the screen showed no release line within %s of setting crossSessionInbound=accept; screen:\n%s", inboundWindow, h.Screen("one"))
		}
		if released == nil {
			t.Fatalf("the held message did not reach a request within %s of setting crossSessionInbound=accept", inboundWindow)
		}
		role, _, _ := messageCarrying(requestBody(released), marker)
		if role != "user" {
			t.Fatalf("the released message has role %q, want user", role)
		}
		t.Logf("PROBE policy_hold_release_screen = %s", strings.TrimSpace(releaseScreen))
	})

	for _, tc := range []struct {
		name       string
		agentName  string
		settings   map[string]any
		startArgs  []string
		readyShown string
	}{
		{
			name:      "accept",
			agentName: "claude-accept",
			settings:  map[string]any{"crossSessionInbound": "accept"},
		},
		{
			name:       "no policy in bypass permissions",
			agentName:  "claude-bypass",
			settings:   map[string]any{"skipDangerousModePermissionPrompt": true},
			startArgs:  []string{"--dangerously-skip-permissions"},
			readyShown: claudeBypassReadyMarker,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.startArgs) > 0 && os.Geteuid() == 0 {
				t.Skip("bypass permissions is not exercised as root; no requirement says this behaviour runs as root")
			}
			h := newClaudeHarness(t, claudeOptions{
				peerMCP:   true,
				broker:    true,
				topics:    []string{claudeScenarioTopic},
				agentName: tc.agentName,
				settings:  tc.settings,
				startArgs: tc.startArgs,
			})
			h.StartClaude("one")
			if tc.readyShown != "" {
				if screen := h.Screen("one"); !strings.Contains(screen, tc.readyShown) {
					t.Fatalf("the session's footer does not show %q; screen:\n%s", tc.readyShown, screen)
				}
			}
			_, s, agent := h.waitRegisteredSession("one", claudeScenarioTopic)

			marker := "CLAUDE-" + strings.ToUpper(strings.ReplaceAll(tc.name, " ", "-")) + "-MARKER"
			before := len(h.stubRequests())
			if text, isError, _ := s.send(agent.UniqueAddress, marker); isError {
				t.Fatalf("the send failed: %s", text)
			}
			// The next answered request after the send is the delivery turn and
			// carries the marker as a user message.
			entry := h.waitModelRequestAfter(before, 90*time.Second)
			if !strings.Contains(mustJSON(requestBody(entry)), marker) {
				t.Fatalf("the first answered request after the send does not carry %s; body:\n%s", marker, mustJSON(requestBody(entry)))
			}
			role, _, _ := messageCarrying(requestBody(entry), marker)
			if role != "user" {
				t.Fatalf("the delivered message has role %q, want user", role)
			}
			if screen := h.Screen("one"); strings.Contains(screen, "Held peer message") {
				t.Fatalf("the screen shows a held notice though the policy is %s:\n%s", tc.name, screen)
			}
			h.WaitScreen("one", stubDefaultText, 60*time.Second)
		})
	}
}
