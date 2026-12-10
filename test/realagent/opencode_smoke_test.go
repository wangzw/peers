//go:build realagent

package realagent

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// execRule builds one rule that answers the marker prompt with a Code Mode call
// carrying the given JavaScript program (I22).
func execRule(when, program string) string {
	data, err := json.Marshal(map[string]any{"when": when, "exec": program})
	if err != nil {
		panic(err)
	}
	return string(data)
}

// TestOpencodeSmoke proves the image, the configuration and the driver work: the
// TUI starts, a typed prompt reaches the stub's request log, the stub's answer
// appears on the captured screen, and a scripted Code Mode call of
// tools.peer.get_config reaches the peers MCP server.
func TestOpencodeSmoke(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.StartTUI("one")

	// The TUI joins the per-account background service, which writes its record;
	// the pinned binary reports its version through the harness's subcommand path.
	h.WaitServiceRecord(60 * time.Second)
	if out, err := h.Run("--version"); err != nil || !strings.Contains(out, "2.5.0") {
		t.Fatalf("opencode --version = %q, %v; want a 2.5.0 version", out, err)
	}

	marker := fmt.Sprintf("SMOKE-%d", time.Now().UnixNano())
	h.Send("one", "hello from the smoke test "+marker)
	h.WaitStubContains(marker, 60*time.Second)
	h.WaitScreen("one", stubDefaultText, 90*time.Second)

	// The model calls opencode's Code Mode tool, whose program calls the peers
	// MCP server; get_config answers with the Broker's alias, which lands in the
	// tool result the next model request carries.
	h.SetControl(controlJSON(execRule("CALL_PEER", `return await tools.peer.get_config({key: "broker.alias"})`)))
	h.Send("one", "CALL_PEER now")
	// Match the returned entry's JSON, not the key name in the program text,
	// which a tool result may echo.
	h.WaitToolMessageContains(`"key":"broker.alias"`, 90*time.Second)
	h.WaitScreen("one", "STUB-REPLY-AFTER-TOOL", 90*time.Second)
}
