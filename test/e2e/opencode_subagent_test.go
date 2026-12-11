//go:build e2e

package e2e

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// ocsScenario is one host with a Broker, a second Claude Code agent sharing the
// opencode session's default topic, and an opencode session whose calls carry a
// grandchild, a child or the root session id.
type ocsScenario struct {
	node    *harness.Node
	second  *harness.Session
	fx      *ocFixture
	session *harness.Session
	root    string
	child   string
	grand   string
}

// ocsEnv creates the fixture. The opencode session's working directory is a git
// workspace whose origin gives the default topic the second agent joins, and
// the fake service reports child's parent as root and grandchild's as child.
func ocsEnv(t *testing.T) *ocsScenario {
	t.Helper()
	c := harness.Up(t, harness.TopoFlat(2))
	node := c.Node("hostA")
	vrStartBroker(t, node, vrConfig())

	topic := "github.com/org/repo"
	repo := node.Workspace(t, "git", "https://"+topic, "")
	work := filepath.Join(repo, "work")
	if res := node.Exec(t, []string{"mkdir", "-p", work}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the session's working directory: %s", strings.TrimSpace(res.Stderr))
	}
	second := vrStartSession(t, node, "second", topic)

	fx := ocNewFixture(t, node, "subagent")
	e := &ocsScenario{
		node:   node,
		second: second,
		fx:     fx,
		root:   "ses_" + vrRandom(),
		child:  "ses_" + vrRandom(),
		grand:  "ses_" + vrRandom(),
	}
	e.session = node.StartSession(t, harness.SessionSpec{
		Name:     "opencode",
		StartMCP: true,
		Workdir:  work,
		Env:      fx.env(),
		Opencode: &harness.OpencodeSpec{
			SessionIDs: []string{e.child, e.grand, e.root},
			Parents:    map[string]string{e.child: e.root, e.grand: e.child},
		},
	})
	t.Cleanup(func() { e.session.End(t) })
	return e
}

// selfAddress runs list_agents under sessionID and returns the caller's own
// unique address.
func (e *ocsScenario) selfAddress(t *testing.T, sessionID string) string {
	t.Helper()
	var r harness.Result
	if sessionID == "" {
		r = e.session.Call(t, "list_agents", nil)
	} else {
		r = e.session.CallAs(t, sessionID, "list_agents", nil)
	}
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_agents under %q: %v", sessionID, err)
	}
	if out.SelfUniqueAddress == "" {
		t.Fatalf("list_agents under %q reports no self unique address", sessionID)
	}
	return out.SelfUniqueAddress
}

// secondAddress returns the second agent's unique address.
func (e *ocsScenario) secondAddress(t *testing.T) string {
	t.Helper()
	r := e.second.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding the second agent's list_agents: %v", err)
	}
	if out.SelfUniqueAddress == "" {
		t.Fatal("the second agent reports no self unique address")
	}
	return out.SelfUniqueAddress
}

// ocsSenderIsRoot reports whether a delivered envelope's from-name names the
// root's agent: the root address's name, the same Broker fingerprint.
func ocsSenderIsRoot(t *testing.T, fromName, rootAddr string) bool {
	t.Helper()
	name, _, fp, ok := uniqueAddressParts(rootAddr)
	if !ok {
		t.Fatalf("the root's address %q is not the unique form", rootAddr)
	}
	if senderFingerprint(t, fromName) != fp {
		return false
	}
	return strings.HasPrefix(fromName, name+"@") || strings.HasPrefix(fromName, name+" [")
}

// TestOpencodeSubagentParent checks that a call a subagent session makes acts as
// the agent of its root session, and that a message to that agent reaches the
// root session.
func TestOpencodeSubagentParent(t *testing.T) {
	t.Parallel()
	t.Run("REQ-agent-messaging-142 a subagent's call acts as its root session", func(t *testing.T) {
		e := ocsEnv(t)

		// The child calls before the root has called anything: its own address is
		// the one the root's registration opens.
		rootAddr := e.selfAddress(t, "")
		for _, id := range []string{e.grand, e.root} {
			if got := e.selfAddress(t, id); got != rootAddr {
				t.Fatalf("the call under %q reports self %q, want the root's %q", id, got, rootAddr)
			}
		}

		// The child never becomes an agent of its own, so the directory's name
		// appears once.
		name := ocAgentName(rootAddr)
		if name == "" {
			t.Fatalf("the root's unique address %q names no agent", rootAddr)
		}
		if got := ocWaitNamed(t, e.second, name, 1); len(got) != 1 {
			t.Fatalf("the second agent lists %d agents named %s, want exactly 1", len(got), name)
		}
	})

	t.Run("REQ-agent-messaging-142 a subagent sends and receives as the root session", func(t *testing.T) {
		e := ocsEnv(t)
		rootAddr := e.selfAddress(t, "")

		// The root joins its default topic after its registration answers
		// (REQ-topics-016), so wait until the second agent is visible to it
		// before the first send.
		secondAddr := e.secondAddress(t)
		if got := ocWaitNamed(t, e.session, ocAgentName(secondAddr), 1); len(got) != 1 {
			t.Fatalf("the root session lists %d agents named %s, want exactly 1", len(got), ocAgentName(secondAddr))
		}

		// A send from the child reaches the second agent signed by the root's
		// agent.
		marker := vrMark("ocs-req142-")
		e.session.Call(t, "send_message", map[string]any{"to": secondAddr, "message": marker}).MustOK(t)
		frame := e.second.WaitFrame(t, harness.EventTimeout)
		if body := vrEnvelopeBody(t, frame.Content); body != marker {
			t.Fatalf("the second agent received %q, want %q", body, marker)
		}
		if !ocsSenderIsRoot(t, frame.FromName, rootAddr) {
			t.Fatalf("the second agent received the message signed %q, want the root agent %q", frame.FromName, rootAddr)
		}

		// A message to the agent is handed to the root session, not to the child
		// or grandchild the calls were made under.
		back := vrMark("ocs-req142-back-")
		e.second.Call(t, "send_message", map[string]any{"to": rootAddr, "message": back}).MustOK(t)
		harness.Eventually(t, harness.EventTimeout, "the message reaches the root session", func() (bool, string) {
			for _, request := range e.fx.requests(t, e.node) {
				if request.Method != "POST" || !strings.HasSuffix(request.Path, "/synthetic") {
					continue
				}
				if !strings.Contains(request.Path, "/"+e.root+"/") {
					return false, "a synthetic request reached " + request.Path + ", want the root session " + e.root
				}
				return true, ""
			}
			return false, "no synthetic request arrived"
		})
	})

	t.Run("REQ-agent-messaging-142 a failed root lookup refuses the call and later succeeds", func(t *testing.T) {
		e := ocsEnv(t)
		// The first walk's request for the child succeeds and names the root; the
		// request for the root then fails once, so the call is refused.
		e.fx.writeScript(t, e.node, map[string]any{"answers": []map[string]any{
			{"method": "GET"},
			{"method": "GET", "status": 500},
		}})

		r := e.session.Call(t, "list_agents", nil)
		if !r.IsError || !strings.Contains(r.Text, "did not report the session's root") || strings.Contains(r.Text, "--standalone") {
			t.Fatalf("list_agents = %q, want the failed-lookup error, not the private-server one", r.Text)
		}
		name := "work"
		if got := ocWaitNamed(t, e.second, name, 0); len(got) != 0 {
			t.Fatalf("the second agent lists %d agents named %s after the refused call, want none", len(got), name)
		}

		// The failed root answer is not cached: once the fake answers, the next
		// call succeeds and registers the root.
		e.fx.writeScript(t, e.node, map[string]any{})
		rootAddr := e.selfAddress(t, "")
		if got := ocWaitNamed(t, e.second, ocAgentName(rootAddr), 1); len(got) != 1 {
			t.Fatalf("the second agent lists %d agents named %s, want exactly 1", len(got), ocAgentName(rootAddr))
		}
	})
}
