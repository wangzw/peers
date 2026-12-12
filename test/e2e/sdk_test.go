//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/conformance/lineproto"
	"github.com/wangzw/peers/test/e2e/harness"
)

// sdkEvent is one line the Go driver writes.
type sdkEvent = lineproto.Event

type sdkAgentInfo = lineproto.AgentInfo

var sdkOpSeq atomic.Uint64

// sdkDriverBinary builds the conformance suite's Go driver with the tags that
// select the node's Broker, as peers chat does.
func sdkDriverBinary(t *testing.T) string {
	t.Helper()
	return harness.BuildPackage(t, "./test/conformance/drivers/go", runtime.GOOS, runtime.GOARCH, "e2e", "peers_testenv")
}

// sdkStart starts the driver on a host-local node.
func sdkStart(t *testing.T, host *harness.Node, driver string) *harness.Chat {
	t.Helper()
	return host.StartProgram(t, harness.ProgramSpec{Path: driver, Workdir: host.AccountHome()})
}

// sdkStartIn starts the driver with env additions and workdir.
func sdkStartIn(t *testing.T, host *harness.Node, driver, workdir string, env map[string]string) *harness.Chat {
	t.Helper()
	return host.StartProgram(t, harness.ProgramSpec{Path: driver, Workdir: workdir, Env: env})
}

// sdkPairedHosts starts two host-local nodes, gives each a Broker with the
// extra configuration fragments and pairs them, leaving the chat helpers'
// topology behind for the drivers.
func sdkPairedHosts(t *testing.T, extra ...string) (a, b *harness.Node, startA, startB harness.BrokerStart) {
	t.Helper()
	a = harness.NewLocalHost(t, harness.LocalOptions{Name: "sdk-a"})
	b = harness.NewLocalHost(t, harness.LocalOptions{Name: "sdk-b"})
	startA, _ = chatBroker(t, a, "hostA", extra...)
	startB, listenB := chatBroker(t, b, "hostB", extra...)

	opA := chatOperator(t, a)
	opB := chatOperator(t, b)
	key := chatPairKey(t, opB)
	chatConnect(t, opA, listenB, key.Key)
	chatWaitPeer(t, a, "hostB")
	chatWaitPeer(t, b, "hostA")
	opA.End(t)
	opB.End(t)
	return a, b, startA, startB
}

// sdkAwait waits up to bound for the first output line that matches and returns
// the parsed event. It searches every line the driver has written.
func sdkAwait(t *testing.T, c *harness.Chat, bound time.Duration, what string, match func(sdkEvent) bool) sdkEvent {
	t.Helper()
	var found sdkEvent
	harness.Eventually(t, bound, what, func() (bool, string) {
		for _, line := range c.Lines() {
			var ev sdkEvent
			if json.Unmarshal([]byte(line), &ev) != nil || !match(ev) {
				continue
			}
			found = ev
			return true, ""
		}
		return false, fmt.Sprintf("no matching event; lines so far: %q", c.Lines())
	})
	return found
}

// sdkAwaitFrom is sdkAwait over the lines written after mark.
func sdkAwaitFrom(t *testing.T, c *harness.Chat, mark int, bound time.Duration, what string, match func(sdkEvent) bool) sdkEvent {
	t.Helper()
	var found sdkEvent
	harness.Eventually(t, bound, what, func() (bool, string) {
		lines := c.Lines()
		if len(lines) < mark {
			return false, "the driver rewrote its output"
		}
		for _, line := range lines[mark:] {
			var ev sdkEvent
			if json.Unmarshal([]byte(line), &ev) != nil || !match(ev) {
				continue
			}
			found = ev
			return true, ""
		}
		return false, fmt.Sprintf("no matching event after line %d; lines so far: %q", mark, lines)
	})
	return found
}

// sdkDefaultTimeout gives every command the bound the old probe applied: the
// driver sends no deadline of its own, and the SDK adds none.
func sdkDefaultTimeout(cmd lineproto.Command) int {
	if cmd.TimeoutMS != 0 {
		return cmd.TimeoutMS
	}
	switch cmd.Cmd {
	case "send", "send_topic":
		return 40000
	case "wait_registered", "join", "join_if", "leave", "leave_joined", "list_agents", "list_topics":
		return 15000
	}
	return 0
}

// sdkOp writes one command and returns its result event.
func sdkOp(t *testing.T, c *harness.Chat, cmd lineproto.Command) sdkEvent {
	t.Helper()
	id := fmt.Sprintf("sdk-op-%d", sdkOpSeq.Add(1))
	cmd.ID = id
	cmd.TimeoutMS = sdkDefaultTimeout(cmd)
	var buf bytes.Buffer
	if err := lineproto.NewWriter(&buf).Write(cmd); err != nil {
		t.Fatalf("encoding the %q command: %v", cmd.Cmd, err)
	}
	c.WriteLine(t, strings.TrimSuffix(buf.String(), "\n"))
	return sdkAwait(t, c, chatResultBound, "the result of "+id, func(ev sdkEvent) bool {
		return ev.Event == "result" && ev.ID == id
	})
}

func sdkMustOK(t *testing.T, ev sdkEvent) sdkEvent {
	t.Helper()
	if !ev.OK {
		t.Fatalf("the %q command failed: %s (sentinel %q)", ev.ID, ev.Error, ev.Sentinel)
	}
	return ev
}

// sdkRegister registers an agent on the driver and returns the result. A
// non-empty store is a file store at that path.
func sdkRegister(t *testing.T, c *harness.Chat, name, stableID string, topics []string, handler, store string) sdkEvent {
	t.Helper()
	cmd := lineproto.Command{Cmd: "register", Name: name, StableID: stableID, Topics: topics, Handler: handler}
	if store != "" {
		cmd.Store = "file"
		cmd.StorePath = store
	}
	return sdkOp(t, c, cmd)
}

// sdkWaitPhase waits for a state event of one phase reached without an error
// and returns it.
func sdkWaitPhase(t *testing.T, c *harness.Chat, phase string) sdkEvent {
	t.Helper()
	return sdkAwait(t, c, harness.EventTimeout, "the "+phase+" state", func(ev sdkEvent) bool {
		return ev.Event == "state" && ev.Phase == phase && ev.Error == ""
	})
}

// sdkWaitMessage waits for an arriving message with text.
func sdkWaitMessage(t *testing.T, c *harness.Chat, text string) sdkEvent {
	t.Helper()
	return sdkAwait(t, c, harness.EventTimeout, "the arriving message "+text, func(ev sdkEvent) bool {
		return ev.Event == "message" && ev.Text == text
	})
}

// sdkRestart kills the driver and starts a new one registered under the given
// statement, returning the new process and its registered state.
func sdkRestart(t *testing.T, host *harness.Node, driver string, c *harness.Chat, name, stableID string, topics []string, handler, store string) (*harness.Chat, sdkEvent) {
	t.Helper()
	c.Signal(t, syscall.SIGKILL)
	c.Wait(t, chatExitBound)
	next := sdkStart(t, host, driver)
	sdkRegister(t, next, name, stableID, topics, handler, store)
	return next, sdkWaitPhase(t, next, "registered")
}

// sdkFindAgent finds an agent by its address name.
func sdkFindAgent(agents []sdkAgentInfo, name string) (sdkAgentInfo, bool) {
	for _, info := range agents {
		if got, _, _ := chatSplitAddress(info.Address); got == name {
			return info, true
		}
	}
	return sdkAgentInfo{}, false
}

// sdkNormalizeStatus maps the SDK's and the MCP server's names for an
// unreported status to one value.
func sdkNormalizeStatus(status string) string {
	switch status {
	case "", "unknown", "unset":
		return ""
	}
	return status
}

func sdkSorted(values []string) []string {
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}

// sdkStoreDocument is the store file the driver writes.
type sdkStoreDocument struct {
	Topics []struct {
		Name        string `json:"name"`
		Public      bool   `json:"public"`
		Description string `json:"description"`
	} `json:"topics"`
	Records []struct {
		Dir    string `json:"dir"`
		At     string `json:"at"`
		ID     string `json:"id"`
		Peer   string `json:"peer"`
		Text   string `json:"text"`
		Result string `json:"result"`
		Error  string `json:"error"`
	} `json:"records"`
}

func sdkReadStore(t *testing.T, path string) sdkStoreDocument {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the driver's store %s: %v", path, err)
	}
	var doc sdkStoreDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding the driver's store %s: %v", path, err)
	}
	return doc
}

// sdkHasTopic reports whether topics holds name.
func sdkHasTopic(topics []string, name string) bool {
	for _, topic := range topics {
		if topic == name {
			return true
		}
	}
	return false
}

// sdkFrom reports whether a message's sender field is address, optionally
// followed by the sender Broker's fingerprint.
func sdkFrom(from, address string) bool {
	return from == address || strings.HasPrefix(from, address+"#")
}

// sdkDirSnapshot lists every path below dir, relative and sorted.
func sdkDirSnapshot(t *testing.T, dir string) []string {
	t.Helper()
	var paths []string
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == dir {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		paths = append(paths, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("listing %s: %v", dir, err)
	}
	sort.Strings(paths)
	return paths
}

// TestSDKTwoPrograms covers two programs on paired hosts: identity, the typed
// send results, sending to a topic, the handler's answer deciding the sender's
// result, listings, status and rename, and removal on close or exit.
func TestSDKTwoPrograms(t *testing.T) {
	t.Parallel()
	a, b, _, _ := sdkPairedHosts(t, "send:\n  request_timeout: 3s")
	driver := sdkDriverBinary(t)

	pa := sdkStart(t, a, driver)
	pb := sdkStart(t, b, driver)

	// REQ-sdk-003: a name the envelope refuses fails before anything is sent.
	refused := sdkOp(t, pa, lineproto.Command{Cmd: "register", Name: "Alice", StableID: "sdk-a1"})
	if refused.OK || refused.Error == "" {
		t.Fatalf("register with a non-compliant name = %+v, want a local refusal", refused)
	}
	for _, line := range pa.Lines() {
		var ev sdkEvent
		if json.Unmarshal([]byte(line), &ev) == nil && ev.Event == "state" {
			t.Fatalf("the refused name still produced a state event: %+v", ev)
		}
	}

	sdkMustOK(t, sdkRegister(t, pa, "alpha", "sdk-a1", []string{"t1"}, "accept", ""))
	alpha := sdkWaitPhase(t, pa, "registered")
	sdkMustOK(t, sdkRegister(t, pb, "beta", "sdk-b1", []string{"t1"}, "accept", ""))
	beta := sdkWaitPhase(t, pb, "registered")

	// REQ-sdk-003: the same stable identifier gives the same unique address
	// across a restart, and a different one gives a different address.
	firstAlpha := alpha
	pa, alpha = sdkRestart(t, a, driver, pa, "alpha", "sdk-a1", []string{"t1"}, "accept", "")
	if alpha.UniqueAddress != firstAlpha.UniqueAddress {
		t.Fatalf("the restarted alpha has unique address %q, want %q", alpha.UniqueAddress, firstAlpha.UniqueAddress)
	}
	// The same name with a different stable identifier gets a different unique
	// address, so the identifier alone decides the disambiguator.
	px := sdkStart(t, a, driver)
	sdkMustOK(t, sdkRegister(t, px, "alpha", "sdk-a2", nil, "accept", ""))
	other := sdkWaitPhase(t, px, "registered")
	if other.UniqueAddress == alpha.UniqueAddress {
		t.Fatalf("the same name with a different stable identifier kept the unique address %q", other.UniqueAddress)
	}
	px.Signal(t, syscall.SIGKILL)
	px.Wait(t, chatExitBound)

	// REQ-sdk-005 and REQ-sdk-001: messages cross the hosts both ways.
	outText := chatMark("sdk-out-")
	sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "send", To: beta.Address, Text: outText}))
	if msg := sdkWaitMessage(t, pb, outText); !sdkFrom(msg.From, alpha.Address) {
		t.Fatalf("beta received %q from %q, want from %q", outText, msg.From, alpha.Address)
	}
	inText := chatMark("sdk-in-")
	sdkMustOK(t, sdkOp(t, pb, lineproto.Command{Cmd: "send", To: alpha.Address, Text: inText}))
	if msg := sdkWaitMessage(t, pa, inText); !sdkFrom(msg.From, beta.Address) {
		t.Fatalf("alpha received %q from %q, want from %q", inText, msg.From, beta.Address)
	}

	// REQ-sdk-005: not found and not visible are told apart. A second agent on
	// alpha's host shares no topic with alpha but does share a Broker, so the
	// Broker resolves it and answers that it is not visible.
	missing := sdkOp(t, pa, lineproto.Command{Cmd: "send", To: "nobody@hostB", Text: "missing"})
	if missing.OK || missing.Sentinel != "not_found" {
		t.Fatalf("send to a missing agent = %+v, want not_found", missing)
	}
	pother := sdkStart(t, a, driver)
	sdkMustOK(t, sdkRegister(t, pother, "other", "sdk-a3", []string{"t2"}, "accept", ""))
	otherState := sdkWaitPhase(t, pother, "registered")
	invisible := sdkOp(t, pa, lineproto.Command{Cmd: "send", To: otherState.Address, Text: "invisible"})
	if invisible.OK || invisible.Sentinel != "not_visible" {
		t.Fatalf("send to an agent sharing no topic = %+v, want not_visible", invisible)
	}
	pother.Signal(t, syscall.SIGKILL)
	pother.Wait(t, chatExitBound)

	// REQ-sdk-006: sending to a topic reaches both other members and names both.
	pg := sdkStart(t, b, driver)
	sdkMustOK(t, sdkRegister(t, pg, "gamma", "sdk-b2", []string{"t1"}, "accept", ""))
	gamma := sdkWaitPhase(t, pg, "registered")
	topicText := chatMark("sdk-topic-")
	sent := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "send_topic", Topic: "t1", Text: topicText}))
	if len(sent.Results) != 2 {
		t.Fatalf("send_topic results = %+v, want two", sent.Results)
	}
	named := map[string]bool{}
	for _, r := range sent.Results {
		if !r.OK {
			t.Fatalf("send_topic result = %+v, want success", r)
		}
		named[r.To] = true
	}
	if !named[beta.UniqueAddress] || !named[gamma.UniqueAddress] {
		t.Fatalf("send_topic named %v, want %q and %q", sent.Results, beta.UniqueAddress, gamma.UniqueAddress)
	}
	sdkWaitMessage(t, pb, topicText)
	sdkWaitMessage(t, pg, topicText)

	// REQ-sdk-010: the listing carries the agent's own address and its joined
	// topic, and an MCP agent on the same host lists the same content.
	topics := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_topics"}))
	if !sdkHasTopic(topics.Joined, "t1") {
		t.Fatalf("alpha's joined topics = %v, want t1", topics.Joined)
	}
	own := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_agents"}))
	if own.Self != alpha.Address || own.SelfUnique != alpha.UniqueAddress {
		t.Fatalf("alpha's listing reports self %q %q, want %q %q", own.Self, own.SelfUnique, alpha.Address, alpha.UniqueAddress)
	}
	ws := a.Workspace(t, "plain", "", "")
	worker, workerOut := chatWorker(t, a, "worker", ws)
	chatJoinTopic(t, worker, "t1")
	harness.Eventually(t, harness.EventTimeout, "alpha lists the MCP agent", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_agents"}))
		if _, ok := sdkFindAgent(list.Agents, "worker"); !ok {
			return false, "worker is not listed"
		}
		return true, ""
	})
	sdkList := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_agents"}))
	r := worker.Call(t, "list_agents", nil)
	r.MustOK(t)
	mcpList, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding the MCP listing: %v", err)
	}
	if len(sdkList.Agents) != len(mcpList.Agents) {
		t.Fatalf("the SDK lists %d agents and the MCP server %d", len(sdkList.Agents), len(mcpList.Agents))
	}
	sdkByAddress := map[string]sdkAgentInfo{}
	for _, info := range sdkList.Agents {
		sdkByAddress[info.Address] = info
	}
	mcpByAddress := map[string]mcpserver.AgentOut{}
	for _, info := range mcpList.Agents {
		mcpByAddress[info.Address] = info
	}
	for address, info := range sdkByAddress {
		if name, _, _ := chatSplitAddress(address); name == "worker" {
			continue
		}
		m, ok := mcpByAddress[address]
		if !ok {
			t.Fatalf("the SDK lists %q and the MCP server does not", address)
		}
		if m.UniqueAddress != info.UniqueAddress {
			t.Errorf("%q unique address = %q in the MCP listing, want %q", address, m.UniqueAddress, info.UniqueAddress)
		}
		if got, want := sdkSorted(m.SharedTopics), sdkSorted(info.SharedTopics); !sameStrings(got, want) {
			t.Errorf("%q shared topics = %v in the MCP listing, want %v", address, got, want)
		}
		if got, want := sdkNormalizeStatus(m.Status), sdkNormalizeStatus(info.Status); got != want {
			t.Errorf("%q status = %q in the MCP listing, want %q", address, got, want)
		}
		delete(mcpByAddress, address)
	}
	delete(mcpByAddress, alpha.Address)
	if len(mcpByAddress) != 0 {
		t.Fatalf("the MCP listing has agents the SDK listing lacks: %v", mcpByAddress)
	}
	if _, ok := sdkByAddress[workerOut.Self]; !ok {
		t.Fatalf("the SDK listing lacks the MCP agent %q", workerOut.Self)
	}

	// REQ-sdk-004: a status change and a rename reach the other side's list.
	sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "set_status", Status: "busy"}))
	sdkMustOK(t, sdkOp(t, pb, lineproto.Command{Cmd: "rename", Name: "beta2"}))
	harness.Eventually(t, harness.EventTimeout, "beta2 lists alpha as busy", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, pb, lineproto.Command{Cmd: "list_agents"}))
		info, ok := sdkFindAgent(list.Agents, "alpha")
		if !ok {
			return false, "alpha is not listed"
		}
		if info.Status != "busy" {
			return false, "alpha has status " + info.Status
		}
		return true, ""
	})
	harness.Eventually(t, harness.EventTimeout, "alpha lists beta2 with the former name beta", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_agents"}))
		info, ok := sdkFindAgent(list.Agents, "beta2")
		if !ok {
			return false, "beta2 is not listed"
		}
		if info.PreviousName != "beta" {
			return false, "beta2 has previous name " + info.PreviousName
		}
		return true, ""
	})

	// REQ-sdk-007: the handler's answer decides the sender's result.
	pb, beta = sdkRestart(t, b, driver, pb, "beta2", "sdk-b1", []string{"t1"}, "refuse", "")
	if got := sdkOp(t, pa, lineproto.Command{Cmd: "send", To: beta.Address, Text: "refused"}); got.OK || got.Sentinel != "inbox_unwritable" {
		t.Fatalf("send to a refusing handler = %+v, want inbox_unwritable", got)
	}
	pb, beta = sdkRestart(t, b, driver, pb, "beta2", "sdk-b1", []string{"t1"}, "late", "")
	if got := sdkOp(t, pa, lineproto.Command{Cmd: "send", To: beta.Address, Text: "late"}); got.OK || got.Sentinel != "delivery_unknown" {
		t.Fatalf("send to a late handler = %+v, want delivery_unknown", got)
	}

	// REQ-sdk-011: closing an agent, then killing its program, removes it.
	sdkMustOK(t, sdkOp(t, pg, lineproto.Command{Cmd: "close"}))
	harness.Eventually(t, harness.EventTimeout, "alpha no longer lists gamma", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_agents"}))
		if _, ok := sdkFindAgent(list.Agents, "gamma"); ok {
			return false, "gamma is still listed"
		}
		return true, ""
	})
	pb.Signal(t, syscall.SIGKILL)
	pb.Wait(t, chatExitBound)
	harness.Eventually(t, harness.EventTimeout, "alpha no longer lists beta2", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, pa, lineproto.Command{Cmd: "list_agents"}))
		if _, ok := sdkFindAgent(list.Agents, "beta2"); ok {
			return false, "beta2 is still listed"
		}
		return true, ""
	})
}

// TestSDKSameHost covers one host: the no-Broker error, the empty topic name,
// membership restored after a Broker restart, and persistence through a Store.
func TestSDKSameHost(t *testing.T) {
	t.Parallel()
	driver := sdkDriverBinary(t)

	// REQ-sdk-002: with no Broker, the error says so and how to start one.
	empty := harness.NewLocalHost(t, harness.LocalOptions{Name: "sdk-no-broker"})
	p := sdkStart(t, empty, driver)
	sdkMustOK(t, sdkRegister(t, p, "alpha", "sdk-a1", nil, "accept", ""))
	noBroker := sdkAwait(t, p, harness.EventTimeout, "the no-Broker state", func(ev sdkEvent) bool {
		return ev.Event == "state" && ev.Phase == "connecting" && ev.Error != ""
	})
	for _, want := range []string{"no Broker is available for this account", "peers-broker install"} {
		if !strings.Contains(noBroker.Error, want) {
			t.Fatalf("the no-Broker error %q does not contain %q", noBroker.Error, want)
		}
	}

	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "sdk-same"})
	chatBroker(t, host, "sdk")
	p = sdkStart(t, host, driver)
	sdkMustOK(t, sdkRegister(t, p, "alpha", "sdk-a1", []string{"t1"}, "accept", ""))
	sdkWaitPhase(t, p, "registered")

	// REQ-sdk-008: an empty topic name is refused locally.
	const noTopic = "this agent has no default topic; pass a topic name"
	join := sdkOp(t, p, lineproto.Command{Cmd: "join", Topic: ""})
	if join.OK || join.Sentinel != "invalid_argument" || !strings.Contains(join.Error, noTopic) {
		t.Fatalf("join with an empty name = %+v, want invalid_argument %q", join, noTopic)
	}
	leave := sdkOp(t, p, lineproto.Command{Cmd: "leave", Topic: ""})
	if leave.OK || leave.Sentinel != "invalid_argument" || !strings.Contains(leave.Error, noTopic) {
		t.Fatalf("leave with an empty name = %+v, want invalid_argument %q", leave, noTopic)
	}
	joinIf := sdkOp(t, p, lineproto.Command{Cmd: "join_if", Topic: ""})
	if joinIf.OK || joinIf.Sentinel != "invalid_argument" || !strings.Contains(joinIf.Error, noTopic) {
		t.Fatalf("join_if with an empty name = %+v, want invalid_argument %q", joinIf, noTopic)
	}

	// REQ-sdk-009: after a Broker restart the agent is in its topics again.
	mark := len(p.Lines())
	host.StopBroker(t, syscall.SIGTERM)
	chatBroker(t, host, "sdk")
	sdkAwaitFrom(t, p, mark, harness.EventTimeout, "the registered event again", func(ev sdkEvent) bool {
		return ev.Event == "registered"
	})
	harness.Eventually(t, harness.EventTimeout, "the agent is back in t1", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, p, lineproto.Command{Cmd: "list_topics"}))
		for _, topic := range list.Joined {
			if topic == "t1" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("joined topics are %v", list.Joined)
	})

	// REQ-sdk-013: with no Store the SDK writes no file, so the driver's home,
	// working directory and XDG directories stay as they were.
	peer := sdkStart(t, host, driver)
	sdkMustOK(t, sdkRegister(t, peer, "beta", "sdk-b1", []string{"t1"}, "accept", ""))
	peerState := sdkWaitPhase(t, peer, "registered")
	emptyHome := t.TempDir()
	emptyWork := t.TempDir()
	emptyConfig := t.TempDir()
	emptyState := t.TempDir()
	dirs := []string{emptyHome, emptyWork, emptyConfig, emptyState}
	before := make([][]string, len(dirs))
	for i, dir := range dirs {
		before[i] = sdkDirSnapshot(t, dir)
	}
	clean := sdkStartIn(t, host, driver, emptyWork, map[string]string{
		"HOME":            emptyHome,
		"XDG_CONFIG_HOME": emptyConfig,
		"XDG_STATE_HOME":  emptyState,
	})
	sdkMustOK(t, sdkRegister(t, clean, "clean", "sdk-c2", []string{"t1"}, "accept", ""))
	cleanState := sdkWaitPhase(t, clean, "registered")
	sdkMustOK(t, sdkOp(t, clean, lineproto.Command{Cmd: "send", To: peerState.Address, Text: "clean-out"}))
	sdkWaitMessage(t, peer, "clean-out")
	sdkMustOK(t, sdkOp(t, peer, lineproto.Command{Cmd: "send", To: cleanState.Address, Text: "clean-in"}))
	sdkWaitMessage(t, clean, "clean-in")
	for i, dir := range dirs {
		if after := sdkDirSnapshot(t, dir); !sameStrings(after, before[i]) {
			t.Fatalf("a driver with no Store changed %s: was %v, now %v", dir, before[i], after)
		}
	}

	// REQ-sdk-014: a Store restores the topics and holds exactly one record per
	// send and per accepted delivery, and none for a refused one.
	store := filepath.Join(t.TempDir(), "store.json")
	ps := sdkStart(t, host, driver)
	sdkMustOK(t, sdkRegister(t, ps, "stored", "sdk-c1", []string{"t1"}, "accept", store))
	storedState := sdkWaitPhase(t, ps, "registered")
	refuseStore := filepath.Join(t.TempDir(), "refuse.json")
	refuser := sdkStart(t, host, driver)
	sdkMustOK(t, sdkRegister(t, refuser, "refuser", "sdk-c3", []string{"t1"}, "refuse", refuseStore))
	refuserState := sdkWaitPhase(t, refuser, "registered")

	outText := chatMark("store-out-")
	sdkMustOK(t, sdkOp(t, ps, lineproto.Command{Cmd: "send", To: peerState.Address, Text: outText}))
	sdkWaitMessage(t, peer, outText)
	refusedText := chatMark("store-refused-")
	if got := sdkOp(t, ps, lineproto.Command{Cmd: "send", To: refuserState.Address, Text: refusedText}); got.OK || got.Sentinel != "inbox_unwritable" {
		t.Fatalf("send to a refusing agent = %+v, want inbox_unwritable", got)
	}
	inText := chatMark("store-in-")
	sdkMustOK(t, sdkOp(t, peer, lineproto.Command{Cmd: "send", To: storedState.Address, Text: inText}))
	sdkWaitMessage(t, ps, inText)
	if got := sdkOp(t, peer, lineproto.Command{Cmd: "send", To: refuserState.Address, Text: "refused"}); got.OK || got.Sentinel != "inbox_unwritable" {
		t.Fatalf("send to a refusing agent = %+v, want inbox_unwritable", got)
	}

	doc := sdkReadStore(t, store)
	if len(doc.Topics) != 1 || doc.Topics[0].Name != "t1" {
		t.Fatalf("the store holds topics %+v, want t1", doc.Topics)
	}
	sent, notSent, received := 0, 0, 0
	for _, record := range doc.Records {
		switch record.Dir {
		case "outgoing":
			switch record.Result {
			case "sent":
				if record.Text != outText || record.Peer != peerState.Address || record.Error != "" {
					t.Fatalf("the sent record = %+v", record)
				}
				sent++
			case "not_sent":
				if record.Text != refusedText || record.Peer != refuserState.Address || record.Error == "" {
					t.Fatalf("the not-sent record = %+v", record)
				}
				notSent++
			default:
				t.Fatalf("the outgoing record = %+v, want sent or not_sent", record)
			}
		case "incoming":
			if record.Text == inText {
				if !strings.HasPrefix(record.Peer, peerState.Address+"#") || record.ID == "" {
					t.Fatalf("the received record = %+v", record)
				}
				received++
			}
		}
	}
	if sent != 1 || notSent != 1 || received != 1 || len(doc.Records) != 3 {
		t.Fatalf("the store records = %+v, want one sent, one not sent and one received", doc.Records)
	}
	if refused := sdkReadStore(t, refuseStore); len(refused.Records) != 0 {
		t.Fatalf("a refusing agent's store holds records %+v, want none", refused.Records)
	}

	// A restart with the same stable identifier and store restores t1 with no
	// join command. The old registration must be gone first, so the topics can
	// only come from the Store.
	ps.Signal(t, syscall.SIGKILL)
	ps.Wait(t, chatExitBound)
	harness.Eventually(t, harness.EventTimeout, "the old stored registration is gone", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, peer, lineproto.Command{Cmd: "list_agents"}))
		if _, ok := sdkFindAgent(list.Agents, "stored"); ok {
			return false, "stored is still listed"
		}
		return true, ""
	})
	ps = sdkStart(t, host, driver)
	sdkMustOK(t, sdkRegister(t, ps, "stored", "sdk-c1", nil, "accept", store))
	sdkWaitPhase(t, ps, "registered")
	harness.Eventually(t, harness.EventTimeout, "the stored driver restores t1", func() (bool, string) {
		list := sdkMustOK(t, sdkOp(t, ps, lineproto.Command{Cmd: "list_topics"}))
		if sdkHasTopic(list.Joined, "t1") {
			return true, ""
		}
		return false, fmt.Sprintf("joined topics are %v", list.Joined)
	})
}

// TestSDKAndClaudeAgent covers a driver and a Claude Code session exchanging a
// message in both directions.
func TestSDKAndClaudeAgent(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "sdk-claude"})
	chatBroker(t, host, "sdk")
	ws := host.Workspace(t, "plain", "", "")
	driver := sdkDriverBinary(t)

	p := sdkStart(t, host, driver)
	sdkMustOK(t, sdkRegister(t, p, "sdk", "sdk-c1", []string{"t1"}, "accept", ""))
	sdkState := sdkWaitPhase(t, p, "registered")

	worker, workerOut := chatWorker(t, host, "claude", ws)
	chatJoinTopic(t, worker, "t1")

	toClaude := chatMark("sdk-to-claude-")
	sdkMustOK(t, sdkOp(t, p, lineproto.Command{Cmd: "send", To: workerOut.Self, Text: toClaude}))
	frame := worker.WaitFrame(t, harness.EventTimeout)
	if body := chatEnvelopeBody(t, frame.Content); body != toClaude {
		t.Fatalf("the session received %q, want %q", body, toClaude)
	}
	if name, _, alias := chatSplitAddress(frame.FromName); name != "sdk" || alias != "sdk" || !chatSenderFingerprint(frame.FromName) {
		t.Fatalf("the session received a message from %q, want sdk@sdk#fingerprint", frame.FromName)
	}

	toSDK := chatMark("claude-to-sdk-")
	chatSendFromWorker(t, worker, sdkState.Address, toSDK)
	msg := sdkWaitMessage(t, p, toSDK)
	fp := chatHostFingerprint(t, host)
	if want := workerOut.Self + "#" + fp[:12]; msg.From != want {
		t.Fatalf("the probe received %q from %q, want %q", toSDK, msg.From, want)
	}
}
