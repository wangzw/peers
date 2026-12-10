//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// ocStateDirEnv names the account's state directory the fake service writes
// its record in.
const ocStateDirEnv = "XDG_STATE_HOME"

// ocRequest is one line of the fake service's log: a request as it arrived, or
// an "added" event recording one item the service added.
type ocRequest struct {
	Method  string `json:"method"`
	Path    string `json:"path"`
	URL     string `json:"url"`
	User    string `json:"user"`
	Body    string `json:"body"`
	Event   string `json:"event"`
	Session string `json:"session"`
	ID      string `json:"id"`
}

// ocBody is the synthetic request body the adapter sends.
type ocBody struct {
	ID          string `json:"id"`
	Text        string `json:"text"`
	Description string `json:"description"`
	Delivery    string `json:"delivery"`
	Resume      bool   `json:"resume"`
}

// ocFixture is one opencode scenario's isolation inside the container: its own
// state directory, working directory, sessions file, answer script and request
// log.
type ocFixture struct {
	dir      string
	state    string
	work     string
	sessions string
	script   string
	log      string
}

func ocNewFixture(t *testing.T, node *harness.Node, name string) *ocFixture {
	t.Helper()
	dir := filepath.Join("/home/peer", "oc-"+vrRandom()+"-"+name)
	fx := &ocFixture{
		dir:      dir,
		state:    filepath.Join(dir, "state"),
		work:     filepath.Join(dir, "work"),
		sessions: filepath.Join(dir, "sessions.json"),
		script:   filepath.Join(dir, "script.json"),
		log:      filepath.Join(dir, "requests.log"),
	}
	if res := node.Exec(t, []string{"mkdir", "-p", "-m", "700", fx.state, fx.work}, nil); res.ExitCode != 0 {
		t.Fatalf("creating the opencode fixture: %s", strings.TrimSpace(res.Stderr))
	}
	fx.writeSessions(t, node)
	fx.writeScript(t, node, map[string]any{})
	node.WriteFile(t, fx.log, nil, 0o644)
	return fx
}

// mkdir creates a directory inside the fixture's working directory and returns
// its path.
func (fx *ocFixture) mkdir(t *testing.T, node *harness.Node, name string) string {
	t.Helper()
	dir := filepath.Join(fx.work, name)
	if res := node.Exec(t, []string{"mkdir", "-p", dir}, nil); res.ExitCode != 0 {
		t.Fatalf("creating %s: %s", dir, strings.TrimSpace(res.Stderr))
	}
	return dir
}

func (fx *ocFixture) writeSessions(t *testing.T, node *harness.Node, records ...map[string]string) {
	t.Helper()
	if records == nil {
		records = []map[string]string{}
	}
	data, err := json.Marshal(records)
	if err != nil {
		t.Fatalf("encoding the sessions file: %v", err)
	}
	node.WriteFile(t, fx.sessions, data, 0o600)
}

func (fx *ocFixture) writeScript(t *testing.T, node *harness.Node, sc any) {
	t.Helper()
	data, err := json.Marshal(sc)
	if err != nil {
		t.Fatalf("encoding the answer script: %v", err)
	}
	node.WriteFile(t, fx.script, data, 0o600)
}

func (fx *ocFixture) env() map[string]string {
	return map[string]string{
		ocStateDirEnv:                  fx.state,
		"PEERS_FAKE_OPENCODE_LOG":      fx.log,
		"PEERS_FAKE_OPENCODE_SESSIONS": fx.sessions,
		"PEERS_FAKE_OPENCODE_SCRIPT":   fx.script,
	}
}

func (fx *ocFixture) recordPath() string {
	return filepath.Join(fx.state, "opencode", "service.json")
}

// requests returns every request the fake logged, in order.
func (fx *ocFixture) requests(t *testing.T, node *harness.Node) []ocRequest {
	t.Helper()
	data := node.ReadFile(t, fx.log)
	var requests []ocRequest
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var request ocRequest
		if err := json.Unmarshal([]byte(line), &request); err != nil {
			t.Fatalf("decoding a logged request %q: %v", line, err)
		}
		requests = append(requests, request)
	}
	return requests
}

// syntheticRequests returns the logged synthetic requests and their bodies.
func (fx *ocFixture) syntheticRequests(t *testing.T, node *harness.Node) []ocBody {
	t.Helper()
	var bodies []ocBody
	for _, request := range fx.requests(t, node) {
		if request.Method != "POST" || !strings.HasSuffix(request.Path, "/synthetic") {
			continue
		}
		var body ocBody
		if err := json.Unmarshal([]byte(request.Body), &body); err != nil {
			t.Fatalf("decoding a synthetic request body %q: %v", request.Body, err)
		}
		bodies = append(bodies, body)
	}
	return bodies
}

// addedIDs returns the ids of the items the fake service added, in order.
func (fx *ocFixture) addedIDs(t *testing.T, node *harness.Node) []string {
	t.Helper()
	var ids []string
	for _, request := range fx.requests(t, node) {
		if request.Event == "added" {
			ids = append(ids, request.ID)
		}
	}
	return ids
}

// rawLog returns the fake service's log as it stands.
func (fx *ocFixture) rawLog(t *testing.T, node *harness.Node) string {
	t.Helper()
	return string(node.ReadFile(t, fx.log))
}

// readRecord returns the service record's fields.
func (fx *ocFixture) readRecord(t *testing.T, node *harness.Node) map[string]any {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal(node.ReadFile(t, fx.recordPath()), &record); err != nil {
		t.Fatalf("decoding the service record: %v", err)
	}
	return record
}

// setRecordURL writes url into the service record and keeps every other field.
func (fx *ocFixture) setRecordURL(t *testing.T, node *harness.Node, url string) {
	t.Helper()
	record := fx.readRecord(t, node)
	record["url"] = url
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encoding the service record: %v", err)
	}
	node.WriteFile(t, fx.recordPath(), data, 0o600)
}

// recordHostPort returns the host and port of the service record's URL.
func (fx *ocFixture) recordHostPort(t *testing.T, node *harness.Node) string {
	t.Helper()
	raw, _ := fx.readRecord(t, node)["url"].(string)
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		t.Fatalf("the service record's url %q is not a URL with a host", raw)
	}
	return u.Host
}

// ocStart starts one opencode session under a fresh fake service.
func ocStart(t *testing.T, node *harness.Node, fx *ocFixture, name, workdir string, ids []string) *harness.Session {
	t.Helper()
	if workdir == "" {
		workdir = fx.work
	}
	s := node.StartSession(t, harness.SessionSpec{
		Name:     name,
		StartMCP: true,
		Workdir:  workdir,
		Env:      fx.env(),
		Opencode: &harness.OpencodeSpec{SessionIDs: ids},
	})
	t.Cleanup(func() { s.End(t) })
	return s
}

// ocWaitRegistered waits until list_agents succeeds under the session's default
// id and returns its own unique address.
func ocWaitRegistered(t *testing.T, s *harness.Session) string {
	t.Helper()
	var self string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the opencode session registers", func(deadline time.Time) (bool, string) {
		r, err := s.PollCall(t, deadline, "list_agents", nil)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
		if err != nil {
			return false, err.Error()
		}
		self = out.SelfUniqueAddress
		return true, ""
	})
	return self
}

// ocAgentName returns the bare name of an agent address.
func ocAgentName(address string) string {
	name, _, _, _ := uniqueAddressParts(address)
	return name
}

// ocWaitNamed waits until watcher lists want agents named name and returns
// them.
func ocWaitNamed(t *testing.T, watcher *harness.Session, name string, want int) []mcpserver.AgentOut {
	t.Helper()
	var got []mcpserver.AgentOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound,
		fmt.Sprintf("%d agent(s) named %s are listed", want, name), func(deadline time.Time) (bool, string) {
			r, err := watcher.PollCall(t, deadline, "list_agents", nil)
			if err != nil {
				return false, err.Error()
			}
			if r.IsError {
				return false, r.Text
			}
			out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
			if err != nil {
				return false, err.Error()
			}
			var matches []mcpserver.AgentOut
			for _, agent := range out.Agents {
				if ocAgentName(agent.UniqueAddress) == name {
					matches = append(matches, agent)
				}
			}
			if len(matches) != want {
				return false, fmt.Sprintf("%d agents named %s", len(matches), name)
			}
			got = matches
			return true, ""
		})
	return got
}

// ocJoin joins topic under the session's default id.
func ocJoin(t *testing.T, s *harness.Session, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "join_topic "+topic+" succeeds", func(deadline time.Time) (bool, string) {
		r, err := s.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{"name": topic})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

// ocSingle is one host with a Broker, an operator, a sender session and one
// registered opencode session.
type ocSingle struct {
	c       *harness.Cluster
	node    *harness.Node
	op      *harness.Session
	sender  *harness.Session
	fx      *ocFixture
	session *harness.Session
	topic   string
	id      string
	extraID string
	name    string
}

func ocSingleEnv(t *testing.T) *ocSingle {
	t.Helper()
	c := harness.Up(t, harness.TopoFlat(2))
	node := c.Node("hostA")
	vrStartBroker(t, node, vrConfig())
	op := vrOperator(t, node)
	topic := "oc-" + vrRandom()
	sender := vrStartSession(t, node, "sender", topic)

	fx := ocNewFixture(t, node, "single")
	id := "ses_" + vrRandom()
	extraID := "ses_" + vrRandom()
	// A second id is listed so a scenario can register it without restarting
	// the fixture's service.
	fx.writeSessions(t, node, map[string]string{"id": id}, map[string]string{"id": extraID})
	session := ocStart(t, node, fx, "opencode", "", []string{id})
	self := ocWaitRegistered(t, session)
	if self == "" {
		t.Fatal("the opencode session reports no own unique address")
	}
	ocJoin(t, session, topic)
	return &ocSingle{c: c, node: node, op: op, sender: sender, fx: fx,
		session: session, topic: topic, id: id, extraID: extraID, name: ocAgentName(self)}
}

func TestOpencodeAgentType(t *testing.T) {
	t.Run("REQ-agent-messaging-139 accepts the value and exchanges messages", func(t *testing.T) {
		e := ocSingleEnv(t)
		agents := ocWaitNamed(t, e.sender, e.name, 1)
		if agents[0].UniqueAddress == "" {
			t.Fatal("the opencode agent has no unique address")
		}
		if got := agents[0].SharedTopics; len(got) != 1 || got[0] != e.topic {
			t.Fatalf("the opencode agent's shared topics are %v, want [%s]", got, e.topic)
		}

		marker := vrMark("oc-req139-")
		e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": marker}).MustOK(t)
		bodies := e.fx.syntheticRequests(t, e.node)
		if len(bodies) != 1 {
			t.Fatalf("the fake service saw %d synthetic requests, want 1", len(bodies))
		}
		if !strings.Contains(bodies[0].Text, marker) {
			t.Fatalf("the delivered text %q does not carry %q", bodies[0].Text, marker)
		}

		reply := vrMark("oc-req139-reply-")
		r := e.session.Call(t, "send_message", map[string]any{"to": e.senderAddress(t), "message": reply})
		r.MustOK(t)
		frame := e.sender.WaitFrame(t, harness.EventTimeout)
		if body := vrEnvelopeBody(t, frame.Content); body != reply {
			t.Fatalf("the sender received %q, want %q", body, reply)
		}
	})

	t.Run("REQ-agent-messaging-124 the identity survives a service restart", func(t *testing.T) {
		e := ocSingleEnv(t)
		first := ocWaitRegistered(t, e.session)

		if code := e.session.StopMCP(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the fake service exited %d", code)
		}
		e.session.RestartMCP(t)

		again := ocWaitRegistered(t, e.session)
		if again != first {
			t.Fatalf("the restarted MCP process registered %q, want %q", again, first)
		}

		other := e.session.CallAs(t, e.extraID, "list_agents", nil)
		other.MustOK(t)
		out, err := harness.Decode[mcpserver.ListAgentsOut](string(other.Structured))
		if err != nil {
			t.Fatalf("decoding list_agents under another session id: %v", err)
		}
		if out.SelfUniqueAddress == first {
			t.Fatalf("a second session id registered the identity %q", first)
		}
	})

	t.Run("REQ-agent-messaging-125 one registration per session id", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		node := c.Node("hostA")
		vrStartBroker(t, node, vrConfig())
		topic := "oc-" + vrRandom()
		sender := vrStartSession(t, node, "sender", topic)
		fx := ocNewFixture(t, node, "two")
		ids := []string{"ses_" + vrRandom(), "ses_" + vrRandom()}
		fx.writeSessions(t, node, map[string]string{"id": ids[0]}, map[string]string{"id": ids[1]})
		session := ocStart(t, node, fx, "opencode", "", ids)
		first := ocWaitRegistered(t, session)
		second := session.CallAs(t, ids[1], "list_agents", nil)
		second.MustOK(t)
		out, err := harness.Decode[mcpserver.ListAgentsOut](string(second.Structured))
		if err != nil {
			t.Fatalf("decoding list_agents under the second session id: %v", err)
		}
		secondAddress := out.SelfUniqueAddress
		if secondAddress == first {
			t.Fatalf("both session ids registered the identity %q", first)
		}
		for _, id := range ids {
			session.CallAs(t, id, "join_topic", map[string]any{"name": topic}).MustOK(t)
		}
		name := ocAgentName(first)
		agents := ocWaitNamed(t, sender, name, 2)
		// Each message names its target address, so the text in a request body
		// says which session that request was meant for.
		sent := []struct{ text, id string }{
			{"to " + first, ids[0]},
			{"to " + secondAddress, ids[1]},
		}
		for _, agent := range agents {
			sender.Call(t, "send_message", map[string]any{"to": agent.UniqueAddress, "message": "to " + agent.UniqueAddress}).MustOK(t)
		}
		delivered := map[string]bool{}
		requests := 0
		for _, request := range fx.requests(t, node) {
			if request.Method != "POST" || !strings.HasSuffix(request.Path, "/synthetic") {
				continue
			}
			requests++
			var body ocBody
			if err := json.Unmarshal([]byte(request.Body), &body); err != nil {
				t.Fatalf("decoding a synthetic request body %q: %v", request.Body, err)
			}
			matched := false
			for _, m := range sent {
				if !strings.Contains(body.Text, m.text) {
					continue
				}
				if !strings.Contains(request.Path, m.id) {
					t.Fatalf("the message %q reached %s, want the session %s", m.text, request.Path, m.id)
				}
				delivered[m.id] = true
				matched = true
				break
			}
			if !matched {
				t.Fatalf("a synthetic request carries none of the sent messages: %q", body.Text)
			}
		}
		if requests != 2 || len(delivered) != 2 {
			t.Fatalf("the fake service saw %d synthetic requests reaching %d sessions, want 2 reaching 2", requests, len(delivered))
		}

		if code := session.StopMCP(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the fake service exited %d", code)
		}
		ocWaitNamed(t, sender, name, 0)
	})

	t.Run("REQ-agent-messaging-126 name from the working directory", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		node := c.Node("hostA")
		vrStartBroker(t, node, vrConfig())
		topic := "oc-" + vrRandom()
		sender := vrStartSession(t, node, "sender", topic)

		spaced := ocNewFixture(t, node, "name-spaced")
		spacedID := "ses_" + vrRandom()
		spaced.writeSessions(t, node, map[string]string{"id": spacedID})
		spacedDir := spaced.mkdir(t, node, "API Service")
		spacedSession := ocStart(t, node, spaced, "opencode", spacedDir, []string{spacedID})
		ocWaitRegistered(t, spacedSession)
		ocJoin(t, spacedSession, topic)

		unusable := ocNewFixture(t, node, "name-unusable")
		unusableID := "ses_" + vrRandom()
		unusable.writeSessions(t, node, map[string]string{"id": unusableID})
		unusableDir := unusable.mkdir(t, node, "a@b")
		unusableSession := ocStart(t, node, unusable, "opencode", unusableDir, []string{unusableID})
		ocWaitRegistered(t, unusableSession)
		ocJoin(t, unusableSession, topic)

		ocWaitNamed(t, sender, "api-service", 1)
		ocWaitNamed(t, sender, "opencode", 1)
	})

	t.Run("REQ-agent-messaging-127 unreachable and subagent sessions register nothing", func(t *testing.T) {
		t.Run("the record names another process", func(t *testing.T) {
			c := harness.Up(t, harness.TopoFlat(2))
			node := c.Node("hostA")
			vrStartBroker(t, node, vrConfig())
			// The workspace's git origin gives the session's default topic, which a
			// registered session would join automatically; the sender joins it too,
			// so its absence check is not vacuous.
			repo := node.Workspace(t, "git", "https://github.com/org/repo", "")
			work := filepath.Join(repo, "work")
			if res := node.Exec(t, []string{"mkdir", "-p", work}, nil); res.ExitCode != 0 {
				t.Fatalf("creating the session's working directory: %s", strings.TrimSpace(res.Stderr))
			}
			sender := vrStartSession(t, node, "sender", "github.com/org/repo")
			fx := ocNewFixture(t, node, "private")
			fx.writeScript(t, node, map[string]any{"pid": 1})
			id := "ses_" + vrRandom()
			fx.writeSessions(t, node, map[string]string{"id": id})
			session := ocStart(t, node, fx, "opencode", work, []string{id})
			r := session.Call(t, "list_agents", nil)
			if !r.IsError || !strings.Contains(r.Text, "--standalone") {
				t.Fatalf("list_agents = %q, want an error naming --standalone", r.Text)
			}
			if got := ocWaitNamed(t, sender, "work", 0); len(got) != 0 {
				t.Fatalf("the sender lists %d unreachable agents", len(got))
			}
			send := sender.Call(t, "send_message", map[string]any{"to": "work@hostA.peer", "message": "x"})
			send.MustCode(t, "not_found")
		})

		t.Run("the service reports a parent session id", func(t *testing.T) {
			c := harness.Up(t, harness.TopoFlat(2))
			node := c.Node("hostA")
			vrStartBroker(t, node, vrConfig())
			fx := ocNewFixture(t, node, "subagent")
			parent := "ses_" + vrRandom()
			child := "ses_" + vrRandom()
			fx.writeSessions(t, node, map[string]string{"id": parent}, map[string]string{"id": child, "parentID": parent})
			session := ocStart(t, node, fx, "opencode", "", []string{child})
			r := session.Call(t, "list_agents", nil)
			if !r.IsError || !strings.Contains(r.Text, "subagent") {
				t.Fatalf("list_agents = %q, want the subagent text", r.Text)
			}
			main := session.CallAs(t, parent, "list_agents", nil)
			main.MustOK(t)
		})
	})

	t.Run("REQ-agent-messaging-128 a call without a session id names opencode 2.5.0", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		node := c.Node("hostA")
		vrStartBroker(t, node, vrConfig())
		fx := ocNewFixture(t, node, "noid")
		session := ocStart(t, node, fx, "opencode", "", nil)
		r := session.Call(t, "list_agents", nil)
		if !r.IsError || !strings.Contains(r.Text, "opencode 2.5.0") {
			t.Fatalf("list_agents = %q, want an error naming opencode 2.5.0", r.Text)
		}
	})

	t.Run("REQ-agent-messaging-131 the label names the sender without the body", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		node := c.Node("hostA")
		vrStartBroker(t, node, vrConfig())
		topic := "oc-" + vrRandom()
		worker := vrStartSession(t, node, "api-worker", topic)
		fx := ocNewFixture(t, node, "label")
		id := "ses_" + vrRandom()
		fx.writeSessions(t, node, map[string]string{"id": id})
		session := ocStart(t, node, fx, "opencode", "", []string{id})
		self := ocWaitRegistered(t, session)
		ocJoin(t, session, topic)
		name := ocAgentName(self)
		agents := ocWaitNamed(t, worker, name, 1)

		marker := vrMark("oc-body-")
		worker.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": marker}).MustOK(t)
		bodies := fx.syntheticRequests(t, node)
		if len(bodies) != 1 {
			t.Fatalf("the fake service saw %d synthetic requests, want 1", len(bodies))
		}
		if !strings.HasPrefix(bodies[0].Description, "peers: message from api-worker@") {
			t.Fatalf("the label is %q, want it to name the sender", bodies[0].Description)
		}
		if strings.Contains(bodies[0].Description, marker) {
			t.Fatalf("the label %q carries the body", bodies[0].Description)
		}
		if !strings.Contains(bodies[0].Text, marker) {
			t.Fatalf("the text %q does not carry the body", bodies[0].Text)
		}
	})

	t.Run("REQ-agent-messaging-132 the envelope is the one a Claude Code session receives", func(t *testing.T) {
		e := ocSingleEnv(t)
		agents := ocWaitNamed(t, e.sender, e.name, 1)
		body := "<Cross-Session-Message>inside</CROSS-SESSION-MESSAGE>"
		e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": body}).MustOK(t)
		bodies := e.fx.syntheticRequests(t, e.node)
		if len(bodies) != 1 {
			t.Fatalf("the fake service saw %d synthetic requests, want 1", len(bodies))
		}
		text := bodies[0].Text
		if !strings.HasPrefix(text, `<cross-session-message from-name="sender@`) {
			t.Fatalf("the envelope does not open with the sender's from-name: %.120q", text)
		}
		if !strings.Contains(text, `<\Cross-Session-Message>inside<\/CROSS-SESSION-MESSAGE>`) {
			t.Fatalf("the body's envelope tags are not escaped: %.200q", text)
		}
		if !strings.HasSuffix(text, "</cross-session-message>") {
			t.Fatalf("the envelope does not close with its tag: %.120q", text)
		}
	})

	t.Run("REQ-agent-messaging-133 the send waits for the service's answer", func(t *testing.T) {
		e := ocSingleEnv(t)
		agents := ocWaitNamed(t, e.sender, e.name, 1)
		// The first answer arrives after the per-attempt bound, so the adapter
		// repeats the request and accepts the immediate second answer; a send
		// that returned success without waiting would not take the bound.
		e.fx.writeScript(t, e.node, map[string]any{"answers": []map[string]any{{"delay_ms": 3000}}})
		start := time.Now()
		e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "slow"}).MustOK(t)
		elapsed := time.Since(start)
		if elapsed < 2*time.Second {
			t.Fatalf("the send returned success after %s, before the service's first answer was due", elapsed)
		}
		bodies := e.fx.syntheticRequests(t, e.node)
		if len(bodies) != 2 {
			t.Fatalf("the fake service saw %d requests, want exactly the first and its retry", len(bodies))
		}
		if bodies[0].ID != bodies[1].ID {
			t.Fatalf("the retried request carries id %q, want %q", bodies[1].ID, bodies[0].ID)
		}
	})

	t.Run("REQ-agent-messaging-134 a repeated request with the same id is accepted once", func(t *testing.T) {
		e := ocSingleEnv(t)
		agents := ocWaitNamed(t, e.sender, e.name, 1)
		e.fx.writeScript(t, e.node, map[string]any{"answers": []map[string]any{{"close_after_add": true}}})
		e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "once"}).MustOK(t)
		bodies := e.fx.syntheticRequests(t, e.node)
		if len(bodies) != 2 {
			t.Fatalf("the fake service saw %d synthetic requests, want 2", len(bodies))
		}
		if bodies[0].ID != bodies[1].ID {
			t.Fatalf("the repeated request carries id %q, want %q", bodies[1].ID, bodies[0].ID)
		}
		added := e.fx.addedIDs(t, e.node)
		if len(added) != 1 {
			t.Fatalf("the session holds the message %d times, want once", len(added))
		}
		if added[0] != bodies[0].ID {
			t.Fatalf("the added item carries id %q, want %q", added[0], bodies[0].ID)
		}
	})

	t.Run("REQ-agent-messaging-135 refusals are not delivered", func(t *testing.T) {
		// ocRefusal checks a refused delivery; noRequest says the refusal happens
		// before any byte reaches the service.
		ocRefusal := func(t *testing.T, script map[string]any, prepare func(t *testing.T, e *ocSingle), noRequest bool) {
			t.Helper()
			e := ocSingleEnv(t)
			old := rsSetSendTimeout(t, e.op, (10 * time.Second).String())
			defer rsSetSendTimeout(t, e.op, old)
			agents := ocWaitNamed(t, e.sender, e.name, 1)
			if script != nil {
				e.fx.writeScript(t, e.node, script)
			}
			if prepare != nil {
				prepare(t, e)
			}
			start := time.Now()
			r := e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "refused"})
			if elapsed := time.Since(start); elapsed >= 10*time.Second {
				t.Fatalf("the refusal took %s, want less than the 10-second send time limit", elapsed)
			}
			if !r.HasPrefix("Not sent") {
				t.Fatalf("the refusal is %q, want it to start with Not sent; the service logged %s",
					r.Text, e.node.ReadFile(t, e.fx.log))
			}
			if bodies := e.fx.syntheticRequests(t, e.node); noRequest && len(bodies) > 0 {
				t.Fatalf("the service saw %d synthetic requests for a refusal decided before sending", len(bodies))
			}
		}

		t.Run("no service record", func(t *testing.T) {
			ocRefusal(t, nil, func(t *testing.T, e *ocSingle) {
				if res := e.node.Exec(t, []string{"rm", "-f", e.fx.recordPath()}, nil); res.ExitCode != 0 {
					t.Fatalf("removing the service record: %s", strings.TrimSpace(res.Stderr))
				}
			}, true)
		})
		t.Run("a port nothing listens on", func(t *testing.T) {
			ocRefusal(t, nil, func(t *testing.T, e *ocSingle) {
				data := e.node.ReadFile(t, e.fx.recordPath())
				var record map[string]any
				if err := json.Unmarshal(data, &record); err != nil {
					t.Fatalf("decoding the service record: %v", err)
				}
				record["url"] = "http://127.0.0.1:1"
				updated, err := json.Marshal(record)
				if err != nil {
					t.Fatalf("encoding the service record: %v", err)
				}
				e.node.WriteFile(t, e.fx.recordPath(), updated, 0o600)
			}, true)
		})
		// The sender Broker retries a not-accepted delivery send.inbox_retries
		// times, so every attempt is refused.
		refusals := func(status int) map[string]any {
			answers := make([]map[string]any, 8)
			for i := range answers {
				answers[i] = map[string]any{"status": status}
			}
			return map[string]any{"answers": answers}
		}
		t.Run("404", func(t *testing.T) { ocRefusal(t, refusals(404), nil, false) })
		t.Run("409", func(t *testing.T) { ocRefusal(t, refusals(409), nil, false) })
		t.Run("401", func(t *testing.T) { ocRefusal(t, refusals(401), nil, false) })

		t.Run("a refusal after an uncertain attempt is unknown", func(t *testing.T) {
			e := ocSingleEnv(t)
			old := rsSetSendTimeout(t, e.op, (10 * time.Second).String())
			defer rsSetSendTimeout(t, e.op, old)
			agents := ocWaitNamed(t, e.sender, e.name, 1)
			e.fx.writeScript(t, e.node, map[string]any{"answers": []map[string]any{
				{"close_after_add": true}, {"status": 401},
			}})
			r := e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "unknown"})
			if !r.HasPrefix("Delivery unknown") {
				t.Fatalf("the result is %q, want Delivery unknown", r.Text)
			}
		})
	})

	t.Run("REQ-agent-messaging-136 uncertainty is reported as delivery unknown", func(t *testing.T) {
		t.Run("the service never answers", func(t *testing.T) {
			e := ocSingleEnv(t)
			old := rsSetSendTimeout(t, e.op, (5 * time.Second).String())
			defer rsSetSendTimeout(t, e.op, old)
			agents := ocWaitNamed(t, e.sender, e.name, 1)
			answers := make([]map[string]any, 0, 64)
			for i := 0; i < 64; i++ {
				answers = append(answers, map[string]any{"delay_ms": 60000})
			}
			e.fx.writeScript(t, e.node, map[string]any{"answers": answers})
			r := e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "hang"})
			if !r.HasPrefix("Delivery unknown") {
				t.Fatalf("the result is %q, want Delivery unknown", r.Text)
			}
		})
		t.Run("the service answers 500", func(t *testing.T) {
			e := ocSingleEnv(t)
			old := rsSetSendTimeout(t, e.op, (5 * time.Second).String())
			defer rsSetSendTimeout(t, e.op, old)
			agents := ocWaitNamed(t, e.sender, e.name, 1)
			answers := make([]map[string]any, 0, 64)
			for i := 0; i < 64; i++ {
				answers = append(answers, map[string]any{"status": 500})
			}
			e.fx.writeScript(t, e.node, map[string]any{"answers": answers})
			r := e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "500"})
			if !r.HasPrefix("Delivery unknown") {
				t.Fatalf("the result is %q, want Delivery unknown", r.Text)
			}
		})
	})

	t.Run("REQ-agent-messaging-137 the service stopping removes both agents from both lists", func(t *testing.T) {
		c := harness.Up(t, harness.TopoFlat(2))
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		vrStartBroker(t, hostA, vrConfig())
		vrStartBroker(t, hostB, vrConfig())
		opA, opB := vrOperator(t, hostA), vrOperator(t, hostB)
		key := vrCreateKey(t, opA)
		vrConnect(t, opB, aaShownAddress(t, c, "hostA", key.Addresses), key.Key).MustOK(t)
		vrWaitConnected(t, hostA, "hostB.peer", vrRelinkBound)
		vrWaitConnected(t, hostB, "hostA.peer", vrRelinkBound)

		topic := "oc-" + vrRandom()
		peerSender := vrStartSession(t, hostA, "peer-sender", topic)
		localSender := vrStartSession(t, hostB, "local-sender", topic)

		fx := ocNewFixture(t, hostB, "stop")
		ids := []string{"ses_" + vrRandom(), "ses_" + vrRandom()}
		fx.writeSessions(t, hostB, map[string]string{"id": ids[0]}, map[string]string{"id": ids[1]})
		session := ocStart(t, hostB, fx, "opencode", "", ids)
		first := ocWaitRegistered(t, session)
		session.CallAs(t, ids[1], "list_agents", nil).MustOK(t)
		for _, id := range ids {
			session.CallAs(t, id, "join_topic", map[string]any{"name": topic}).MustOK(t)
		}
		name := ocAgentName(first)
		ocWaitNamed(t, localSender, name, 2)
		ocWaitNamed(t, peerSender, name, 2)

		if code := session.StopMCP(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the fake service exited %d", code)
		}
		ocWaitNamed(t, localSender, name, 0)
		ocWaitNamed(t, peerSender, name, 0)
	})

	t.Run("REQ-agent-messaging-140 a refusal's remedy appears once in the next tool result", func(t *testing.T) {
		e := ocSingleEnv(t)
		old := rsSetSendTimeout(t, e.op, (10 * time.Second).String())
		defer rsSetSendTimeout(t, e.op, old)
		agents := ocWaitNamed(t, e.sender, e.name, 1)
		// Every attempt is refused with 401, enough for both sends, so no attempt
		// falls through to the default answer and succeeds.
		answers := make([]map[string]any, 40)
		for i := range answers {
			answers[i] = map[string]any{"status": 401}
		}
		e.fx.writeScript(t, e.node, map[string]any{"answers": answers})
		const remedy = "opencode service restart"

		r := e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "unauthorized"})
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the sender's result is %q, want Not sent", r.Text)
		}
		// The notice belongs to the registration the refusal reached, so another
		// session served by the same process sees no remedy.
		other := e.session.CallAs(t, e.extraID, "list_agents", nil)
		other.MustOK(t)
		if strings.Contains(other.Text, remedy) {
			t.Fatalf("another session's result carries the remedy: %q", other.Text)
		}
		next := e.session.Call(t, "list_agents", nil)
		next.MustOK(t)
		if got := strings.Count(next.Text, remedy); got != 1 {
			t.Fatalf("the session's next tool result carries the remedy %d times, want once: %q", got, next.Text)
		}
		if !strings.Contains(next.Text, e.fx.recordPath()) {
			t.Fatalf("the remedy does not name the service record path %q: %q", e.fx.recordPath(), next.Text)
		}

		again := e.session.Call(t, "list_agents", nil)
		again.MustOK(t)
		if strings.Contains(again.Text, remedy) {
			t.Fatalf("a later tool result repeats the remedy: %q", again.Text)
		}

		r = e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "unauthorized again"})
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the later send's result is %q, want Not sent", r.Text)
		}
		third := e.session.Call(t, "list_agents", nil)
		third.MustOK(t)
		if got := strings.Count(third.Text, remedy); got != 1 {
			t.Fatalf("the tool result after a later 401 carries the remedy %d times, want once more: %q", got, third.Text)
		}
	})

	t.Run("REQ-agent-messaging-141 the password goes only to a loopback IP literal", func(t *testing.T) {
		e := ocSingleEnv(t)
		old := rsSetSendTimeout(t, e.op, (10 * time.Second).String())
		defer rsSetSendTimeout(t, e.op, old)
		agents := ocWaitNamed(t, e.sender, e.name, 1)
		password, _ := e.fx.readRecord(t, e.node)["password"].(string)
		if password == "" {
			t.Fatal("the service record carries no password to look for")
		}
		hostPort := e.fx.recordHostPort(t, e.node)
		_, port, err := net.SplitHostPort(hostPort)
		if err != nil {
			t.Fatalf("the service record's host %q has no port: %v", hostPort, err)
		}

		// A non-loopback IP literal and a host name are both refused before any
		// connection. localhost would resolve to the fake's own listener, so a
		// refused request leaving no logged request shows no connection was opened.
		for _, host := range []string{"192.0.2.1", "localhost"} {
			e.fx.setRecordURL(t, e.node, "http://"+host+":"+port)
			r := e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "to " + host})
			if !r.HasPrefix("Not sent") {
				t.Fatalf("a record at %s got %q, want Not sent", host, r.Text)
			}
			if got := e.fx.syntheticRequests(t, e.node); len(got) != 0 {
				t.Fatalf("a record at %s reached the service %d times", host, len(got))
			}
		}

		// The loopback literal reaches the service with the password as Basic
		// authentication for opencode.
		e.fx.setRecordURL(t, e.node, "http://"+hostPort)
		e.sender.Call(t, "send_message", map[string]any{"to": agents[0].UniqueAddress, "message": "loopback"}).MustOK(t)
		var synthetic []ocRequest
		for _, request := range e.fx.requests(t, e.node) {
			if request.Method == "POST" && strings.HasSuffix(request.Path, "/synthetic") {
				synthetic = append(synthetic, request)
			}
		}
		if len(synthetic) != 1 {
			t.Fatalf("the loopback record reached the service %d times, want once", len(synthetic))
		}
		if synthetic[0].User != "opencode" {
			t.Fatalf("the request's Basic user is %q, want opencode", synthetic[0].User)
		}
		if !strings.HasPrefix(synthetic[0].URL, "http://127.0.0.1:") {
			t.Fatalf("the request reached %q, want a loopback http URL", synthetic[0].URL)
		}
		if raw := e.fx.rawLog(t, e.node); strings.Contains(raw, password) {
			t.Fatalf("a log line carries the record's password:\n%s", raw)
		}
	})

	t.Run("REQ-embedded-broker-025 an embedded Broker serves the opencode session", func(t *testing.T) {
		c := ebRelayTopo(t, 2, 1)
		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ebTrust(t, c, "hostA", "hostB")
		relay.AddUser(t, "emb")
		keyEmb, _ := relay.IssueKey(t, "emb")
		relay.AddUser(t, "bob")
		keyBob, _ := relay.IssueKey(t, "bob")
		rsWaitKeys(t, relay, 2)

		ebStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers),
			harness.RelayEntriesYAML(relay.Entry(ebRelayName, keyBob, true)))
		rsWaitRegistered(t, relay, 1)
		bop := ebOperator(t, hostB)
		bagent := ebAgent(t, hostB, "bagent", "")

		fx := ocNewFixture(t, hostA, "embedded")
		id := "ses_" + vrRandom()
		fx.writeSessions(t, hostA, map[string]string{"id": id})
		env := fx.env()
		env[ebRelayKeyEnv(ebRelayName)] = keyEmb
		session := hostA.StartSession(t, harness.SessionSpec{
			Name: "opencode", StartMCP: true, Workdir: fx.work, Env: env,
			ExtraMCPArgs: []string{"--embedded-broker", "--relay", ebRelayOption(ebRelayName, relay.Address(), false)},
			Opencode:     &harness.OpencodeSpec{SessionIDs: []string{id}},
		})
		t.Cleanup(func() { session.End(t) })
		self := ocWaitRegistered(t, session)
		name := ocAgentName(self)

		key := pairCreateKey(t, bop)
		connected := pairConnect(t, session, rstRelayAddress(t, key), key.Key)
		if connected.LinkPath != "relayed" {
			t.Fatalf("the embedded Broker's link path is %q, want relayed", connected.LinkPath)
		}
		const topic = "journey-embedded-opencode"
		ocJoin(t, session, topic)
		ebJoin(t, bagent, topic)

		address := ebAgentAddress(t, bagent, name)
		marker := vrMark("oc-embedded-")
		bagent.Call(t, "send_message", map[string]any{"to": address, "message": marker}).MustOK(t)
		bodies := fx.syntheticRequests(t, hostA)
		if len(bodies) != 1 {
			t.Fatalf("the fake service saw %d synthetic requests, want 1", len(bodies))
		}
		if !strings.Contains(bodies[0].Text, marker) {
			t.Fatalf("the delivered text %q does not carry %q", bodies[0].Text, marker)
		}
	})
}

// senderAddress returns the sender's unique address as the opencode session
// sees it.
func (e *ocSingle) senderAddress(t *testing.T) string {
	t.Helper()
	r := e.session.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding the opencode session's list_agents: %v", err)
	}
	for _, agent := range out.Agents {
		if ocAgentName(agent.UniqueAddress) == "sender" {
			return agent.UniqueAddress
		}
	}
	t.Fatalf("the opencode session does not list the sender")
	return ""
}
