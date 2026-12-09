//go:build realagent

package realagent

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestCodexSmoke proves the image, the Codex home and the driver work: the TUI
// starts, a typed prompt reaches the stub's request log, and the stub's answer
// appears on the captured screen.
func TestCodexSmoke(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	h.StartTUI("one")

	marker := fmt.Sprintf("SMOKE-%d", time.Now().UnixNano())
	h.Send("one", "hello from the smoke test "+marker)

	h.WaitStubContains(marker, 60*time.Second)
	body := h.StubRequestBodyContains(marker)
	if body == "" {
		t.Fatalf("no logged model request carries the typed prompt %q", marker)
	}
	if !strings.Contains(body, "hello from the smoke test") {
		t.Fatalf("the logged request lost the prompt text: %s", body)
	}
	h.WaitScreen("one", stubDefaultText, 90*time.Second)
}
