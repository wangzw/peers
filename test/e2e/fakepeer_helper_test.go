//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/harness"
)

// fakePeerCommandBound is strictly larger than the fake peer's own 10-second
// command timeout.
const fakePeerCommandBound = 13 * time.Second

type fakePeerWire struct {
	Event       string               `json:"event"`
	Fingerprint string               `json:"fingerprint"`
	Peer        string               `json:"peer"`
	Peers       []string             `json:"peers"`
	Count       int                  `json:"count"`
	Reason      string               `json:"reason"`
	Message     string               `json:"message"`
	Sender      string               `json:"sender"`
	SenderRef   string               `json:"sender_ref"`
	SenderID    string               `json:"sender_id"`
	Target      string               `json:"target"`
	Address     string               `json:"address"`
	Digests     []string             `json:"digests"`
	Sent        []string             `json:"sent"`
	Want        []string             `json:"want"`
	Topics      []string             `json:"topics"`
	Digest      string               `json:"digest"`
	Publisher   string               `json:"publisher"`
	Kind        string               `json:"kind"`
	Object      string               `json:"object"`
	Version     uint64               `json:"version"`
	Members     []fakePeerWireMember `json:"members"`
	Records     []fakePeerWireRecord `json:"records"`
	MessageID   string               `json:"message_id"`
	Role        string               `json:"role"`
	OfferID     string               `json:"offer_id"`
	Delivered   bool                 `json:"delivered"`
	Code        string               `json:"code"`
	Parts       []fakePeerWirePart   `json:"parts"`
	Card        string               `json:"card"`
}

// fakePeerWirePart is one A2A Part a file_message event reports.
type fakePeerWirePart struct {
	Content   string         `json:"content"`
	Text      string         `json:"text"`
	Raw       []byte         `json:"raw"`
	URL       string         `json:"url"`
	Data      map[string]any `json:"data"`
	Filename  string         `json:"filename"`
	MediaType string         `json:"media_type"`
}

type fakePeerWireRecord struct {
	Publisher string `json:"publisher"`
	Kind      string `json:"kind"`
	Object    string `json:"object"`
	Version   uint64 `json:"version"`
}

type fakePeerWireAddress struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

type fakePeerWireMember struct {
	Name   string `json:"name"`
	Ref    string `json:"ref"`
	Status string `json:"status"`
	ID     string `json:"id,omitempty"`
}

type fakePeerEvent struct {
	fakePeerWire
	consumed bool
}

type fakePeer struct {
	cmd         *exec.Cmd
	stdin       io.WriteCloser
	stderr      lockedBuffer
	chat        *harness.Chat
	node        *harness.Node
	stderrPath  string
	fingerprint string

	once bool

	mu     sync.Mutex
	events []*fakePeerEvent
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func startFakePeer(t *testing.T) *fakePeer {
	t.Helper()
	return startFakePeerWithKey(t, "")
}

// startFakePeerWithKey starts a fake peer whose configuration holds staticKey
// as its static pairing key, so it can accept a pairing as the acceptor.
func startFakePeerWithKey(t *testing.T, staticKey string) *fakePeer {
	t.Helper()
	return startFakePeerEnv(t, staticKey, nil)
}

// startEphemeralFakePeer starts a fake peer that declares itself ephemeral and
// keeps its identity in memory.
func startEphemeralFakePeer(t *testing.T) *fakePeer {
	t.Helper()
	return startFakePeerEnv(t, "", []string{"PEERS_TEST_EPHEMERAL=1"})
}

func startFakePeerEnv(t *testing.T, staticKey string, extraEnv []string) *fakePeer {
	t.Helper()

	bin := harness.BuildPackage(t, "./test/e2e/fakepeer", runtime.GOOS, runtime.GOARCH, "e2e", "peers_testenv")
	home := t.TempDir()
	// The runtime root must stay short: the product code derives paths from it.
	uid := os.Geteuid()
	account := strconv.Itoa(uid)
	if uid == 0 {
		account = "root"
	}
	root := socktest.DirRel(t, "apfp", filepath.Join(account, "broker.sock"))

	cmd := exec.Command(bin)
	cmd.Env = []string{
		"PEERS_TEST_HOME=" + home,
		"PEERS_TEST_RUNTIME_ROOT=" + root,
		"PATH=" + os.Getenv("PATH"),
	}
	if staticKey != "" {
		cmd.Env = append(cmd.Env, "PEERS_TEST_STATIC_KEY="+staticKey)
	}
	cmd.Env = append(cmd.Env, extraEnv...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("opening the fake peer's stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("opening the fake peer's stdout: %v", err)
	}
	f := &fakePeer{cmd: cmd, stdin: stdin}
	cmd.Stderr = &f.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the fake peer: %v", err)
	}
	go f.read(stdout)
	t.Cleanup(f.close)

	ready := f.waitEvent(t, "ready", harness.EventTimeout)
	if ready.Fingerprint == "" {
		t.Fatal("the fake peer's ready event carries no fingerprint")
	}
	f.fingerprint = ready.Fingerprint
	return f
}

// startFakePeerOnNode starts a fake peer inside node, so a Broker in that
// node's container can reach it on the container network. It runs the same
// binary and line protocol as startFakePeerWithKey.
func startFakePeerOnNode(t *testing.T, node *harness.Node, staticKey string) *fakePeer {
	t.Helper()

	bin := harness.BuildPackage(t, "./test/e2e/fakepeer", "linux", runtime.GOARCH, "e2e", "peers_testenv")
	data, err := os.ReadFile(bin)
	if err != nil {
		t.Fatalf("reading the fake peer binary: %v", err)
	}
	work := node.Workspace(t, "plain", "", "")
	fakeBin := filepath.Join(work, "fakepeer")
	stderrPath := filepath.Join(work, "fakepeer.stderr")
	node.WriteFile(t, fakeBin, data, 0o755)
	env := map[string]string{
		"PEERS_TEST_HOME":         filepath.Join(work, "home"),
		"PEERS_TEST_RUNTIME_ROOT": filepath.Join(work, "runtime"),
		"PEERS_TEST_DIAL_PROXY":   "",
	}
	if staticKey != "" {
		env["PEERS_TEST_STATIC_KEY"] = staticKey
	}
	chat := node.StartProgram(t, harness.ProgramSpec{
		Path:    "/bin/sh",
		Args:    []string{"-c", `exec "$0" 2>"$1"`, fakeBin, stderrPath},
		Env:     env,
		Workdir: work,
	})
	f := &fakePeer{chat: chat, node: node, stderrPath: stderrPath}
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go f.readChat(chat, stop)
	t.Cleanup(f.close)

	ready := f.waitEvent(t, "ready", harness.EventTimeout)
	if ready.Fingerprint == "" {
		t.Fatal("the fake peer's ready event carries no fingerprint")
	}
	f.fingerprint = ready.Fingerprint
	return f
}

func (f *fakePeer) read(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), 32<<20)
	for scanner.Scan() {
		var wire fakePeerWire
		if err := json.Unmarshal(scanner.Bytes(), &wire); err != nil {
			continue
		}
		f.mu.Lock()
		f.events = append(f.events, &fakePeerEvent{fakePeerWire: wire})
		f.mu.Unlock()
	}
}

// stderrText returns the fake peer's standard error so far: the captured buffer
// of a host-local fake peer, or the file the shell wrapper of a node fake peer
// writes.
func (f *fakePeer) stderrText(t *testing.T) string {
	t.Helper()
	if f.node == nil {
		return f.stderr.String()
	}
	res := f.node.Exec(t, []string{"cat", f.stderrPath}, nil)
	if res.ExitCode != 0 {
		return ""
	}
	return res.Stdout
}

// readChat follows a fake peer running through a node's StartProgram, which
// exposes its standard output as a line slice.
func (f *fakePeer) readChat(chat *harness.Chat, stop <-chan struct{}) {
	cursor := 0
	for {
		select {
		case <-stop:
			return
		default:
		}
		lines := chat.Lines()
		for ; cursor < len(lines); cursor++ {
			var wire fakePeerWire
			if err := json.Unmarshal([]byte(lines[cursor]), &wire); err != nil {
				continue
			}
			f.mu.Lock()
			f.events = append(f.events, &fakePeerEvent{fakePeerWire: wire})
			f.mu.Unlock()
		}
		select {
		case <-stop:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (f *fakePeer) waitEvent(t *testing.T, kind string, bound time.Duration) *fakePeerEvent {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		f.mu.Lock()
		for _, event := range f.events {
			if event.consumed {
				continue
			}
			if event.Event == "error" {
				event.consumed = true
				message := event.Message
				f.mu.Unlock()
				t.Fatalf("the fake peer reported an error: %s (stderr: %s)", message, f.stderrText(t))
				return nil
			}
			if event.Event == kind {
				event.consumed = true
				f.mu.Unlock()
				return event
			}
		}
		f.mu.Unlock()

		if !time.Now().Before(deadline) {
			f.mu.Lock()
			seen := make([]string, 0, len(f.events))
			for _, event := range f.events {
				seen = append(seen, event.Event)
			}
			f.mu.Unlock()
			t.Fatalf("the fake peer sent no %q event within %s (events: %v; stderr: %s)", kind, bound, seen, f.stderrText(t))
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (f *fakePeer) send(t *testing.T, command any) {
	t.Helper()
	data, err := json.Marshal(command)
	if err != nil {
		t.Fatalf("encoding a fake peer command: %v", err)
	}
	if f.chat != nil {
		f.chat.WriteLine(t, string(data))
		return
	}
	if _, err := f.stdin.Write(append(data, '\n')); err != nil {
		t.Fatalf("writing a fake peer command: %v", err)
	}
}

func (f *fakePeer) Pair(t *testing.T, address, key string) string {
	t.Helper()
	f.send(t, map[string]any{"cmd": "pair", "address": address, "key": key})
	event := f.waitEvent(t, "paired", fakePeerCommandBound)
	if event.Fingerprint == "" {
		t.Fatal("the fake peer's paired event carries no fingerprint")
	}
	return event.Fingerprint
}

// Card asks the fake peer for its broker card through directory.ExportCard.
func (f *fakePeer) Card(t *testing.T) string {
	t.Helper()
	f.send(t, map[string]any{"cmd": "card"})
	event := f.waitEvent(t, "card", fakePeerCommandBound)
	if event.Card == "" {
		t.Fatal("the fake peer's card event carries no card")
	}
	return event.Card
}

func (f *fakePeer) WaitLinked(t *testing.T, bound time.Duration) string {
	t.Helper()
	event := f.waitEvent(t, "linked", bound)
	if event.Peer == "" {
		t.Fatal("the fake peer's linked event carries no peer")
	}
	return event.Peer
}

// WaitDelivered waits for a message the Broker delivered to an agent on this
// fake peer and returns the event carrying it.
func (f *fakePeer) WaitDelivered(t *testing.T, bound time.Duration) *fakePeerEvent {
	t.Helper()
	return f.waitEvent(t, "delivered", bound)
}

// FileSend sends one file_send command built from fields and returns its
// file_sent event.
func (f *fakePeer) FileSend(t *testing.T, fields map[string]any) *fakePeerWire {
	t.Helper()
	command := make(map[string]any, len(fields)+1)
	for key, value := range fields {
		command[key] = value
	}
	command["cmd"] = "file_send"
	f.send(t, command)
	event := f.waitEvent(t, "file_sent", fakePeerCommandBound)
	wire := event.fakePeerWire
	return &wire
}

// WaitFileMessage waits for the next file message the fake peer received,
// whatever its kind.
func (f *fakePeer) WaitFileMessage(t *testing.T, bound time.Duration) *fakePeerWire {
	t.Helper()
	event := f.waitEvent(t, "file_message", bound)
	wire := event.fakePeerWire
	return &wire
}

// tryWaitFileMessageKind returns the next unconsumed received file message whose
// data part type is kind without waiting.
func (f *fakePeer) tryWaitFileMessageKind(kind string) (*fakePeerWire, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, event := range f.events {
		if event.consumed || event.Event != "file_message" {
			continue
		}
		if kind == "" || event.Kind == kind {
			event.consumed = true
			wire := event.fakePeerWire
			return &wire, true
		}
	}
	return nil, false
}

// WaitFileMessageKind waits for the next received file message whose data part
// type is kind; empty matches every kind.
func (f *fakePeer) WaitFileMessageKind(t *testing.T, kind string, bound time.Duration) *fakePeerWire {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		f.mu.Lock()
		for _, event := range f.events {
			if event.consumed {
				continue
			}
			if event.Event == "error" {
				message := event.Message
				f.mu.Unlock()
				t.Fatalf("the fake peer reported an error: %s", message)
				return nil
			}
			if event.Event == "file_message" && (kind == "" || event.Kind == kind) {
				event.consumed = true
				wire := event.fakePeerWire
				f.mu.Unlock()
				return &wire
			}
		}
		f.mu.Unlock()
		if !time.Now().Before(deadline) {
			f.mu.Lock()
			seen := make([]string, 0, len(f.events))
			for _, event := range f.events {
				if event.Event == "file_message" {
					seen = append(seen, event.Kind)
				}
			}
			f.mu.Unlock()
			t.Fatalf("the fake peer received no %q file message within %s (seen kinds: %v; stderr: %s)", kind, bound, seen, f.stderrText(t))
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// FileMessageCount returns how many file messages of kind (or all when kind is
// empty) the fake peer has received.
func (f *fakePeer) FileMessageCount(kind string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, event := range f.events {
		if event.Event == "file_message" && (kind == "" || event.Kind == kind) {
			count++
		}
	}
	return count
}

func (f *fakePeer) Records(t *testing.T, records ...*directorypb.Record) {
	t.Helper()
	f.RecordsWithMetadata(t, listedRecords(records)...)
}

// fakePeerListedRecord is one record a test gives the fake peer, with optional
// list metadata for raw bytes that do not decode as a record body.
type fakePeerListedRecord struct {
	record    *directorypb.Record
	publisher string // 64 hex digits
	kind      string // "card" or "topic"
	object    string
	version   uint64
}

func listedRecords(records []*directorypb.Record) []fakePeerListedRecord {
	out := make([]fakePeerListedRecord, len(records))
	for i, r := range records {
		out[i] = fakePeerListedRecord{record: r}
	}
	return out
}

// RecordsWithMetadata sets the fake peer's records, giving list metadata for an
// entry whose publisher is non-empty.
func (f *fakePeer) RecordsWithMetadata(t *testing.T, records ...fakePeerListedRecord) {
	t.Helper()
	wire := make([]map[string]any, 0, len(records))
	for _, entry := range records {
		w := map[string]any{
			"raw":       base64.StdEncoding.EncodeToString(entry.record.GetRaw()),
			"signature": base64.StdEncoding.EncodeToString(entry.record.GetSignature()),
		}
		if entry.publisher != "" {
			w["list"] = map[string]any{
				"publisher": entry.publisher,
				"kind":      entry.kind,
				"object":    entry.object,
				"version":   entry.version,
			}
		}
		wire = append(wire, w)
	}
	f.send(t, map[string]any{"cmd": "records", "once": f.once, "records": wire})
	event := f.waitEvent(t, "records_set", harness.EventTimeout)
	if event.Count != len(records) {
		t.Fatalf("the fake peer set %d records, want %d", event.Count, len(records))
	}
}

// SetAnswerOnce makes every later records command answer each record version at
// most once.
func (f *fakePeer) SetAnswerOnce(once bool) {
	f.once = once
}

// Listen starts the fake peer listening on a loopback port and returns the
// address it reports.
func (f *fakePeer) Listen(t *testing.T) string {
	t.Helper()
	f.send(t, map[string]any{"cmd": "listen"})
	event := f.waitEvent(t, "listening", fakePeerCommandBound)
	if event.Address == "" {
		t.Fatal("the fake peer's listening event carries no address")
	}
	return event.Address
}

// SetAdvertised sets the list the fake peer carries in Hello and PeerInfo and
// sends count PeerInfo announcements.
func (f *fakePeer) SetAdvertised(t *testing.T, addresses []fakePeerWireAddress, count int) *fakePeerEvent {
	t.Helper()
	f.send(t, map[string]any{"cmd": "advertise", "addresses": addresses, "count": count})
	event := f.waitEvent(t, "advertised", fakePeerCommandBound)
	if event.Count != count {
		t.Fatalf("the fake peer queued %d announcements, want %d", event.Count, count)
	}
	return event
}

// DropLink cuts the link to peer, or to every established peer when peer is
// empty, without unpairing.
func (f *fakePeer) DropLink(t *testing.T, peer string) *fakePeerEvent {
	t.Helper()
	f.send(t, map[string]any{"cmd": "drop", "peer": peer})
	return f.waitEvent(t, "dropped", fakePeerCommandBound)
}

// WaitServed waits for the next record answer naming publisher and returns it.
func (f *fakePeer) WaitServed(t *testing.T, publisher string, bound time.Duration) *fakePeerWire {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		f.mu.Lock()
		for _, event := range f.events {
			if event.consumed {
				continue
			}
			if event.Event == "error" {
				message := event.Message
				f.mu.Unlock()
				t.Fatalf("the fake peer reported an error: %s", message)
				return nil
			}
			if event.Event == "served" && event.Publisher == publisher {
				event.consumed = true
				wire := event.fakePeerWire
				f.mu.Unlock()
				return &wire
			}
		}
		f.mu.Unlock()
		if !time.Now().Before(deadline) {
			t.Fatalf("the fake peer served no record of %s within %s (stderr: %s)", publisher, bound, f.stderrText(t))
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ServedCount returns how many record answers named publisher, consumed or not.
func (f *fakePeer) ServedCount(t *testing.T, publisher string) int {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, event := range f.events {
		if event.Event == "served" && event.Publisher == publisher {
			count++
		}
	}
	return count
}

func (f *fakePeer) DialUnpaired(t *testing.T, address string) string {
	t.Helper()
	f.send(t, map[string]any{"cmd": "dial_unpaired", "address": address})
	return f.waitEvent(t, "closed", fakePeerCommandBound).Reason
}

func (f *fakePeer) TopicDigests(t *testing.T) *fakePeerEvent {
	t.Helper()
	return f.waitEvent(t, "topic_digests", fakePeerCommandBound)
}

func (f *fakePeer) EchoDigests(t *testing.T) *fakePeerEvent {
	t.Helper()
	f.send(t, map[string]any{"cmd": "echo_digests"})
	return f.waitEvent(t, "echoed", fakePeerCommandBound)
}

func (f *fakePeer) SendTopicDigests(t *testing.T, names ...string) *fakePeerEvent {
	t.Helper()
	f.send(t, map[string]any{"cmd": "digests", "topics": names})
	return f.waitEvent(t, "digests_sent", fakePeerCommandBound)
}

func (f *fakePeer) SendRoster(t *testing.T, digest string, members ...fakePeerWireMember) *fakePeerEvent {
	t.Helper()
	f.send(t, map[string]any{"cmd": "roster", "digest": digest, "members": members})
	return f.waitEvent(t, "roster_sent", fakePeerCommandBound)
}

// SendTopicDigests must have named topic first, or the Broker ignores the frame
// as outside the peer's latest digest set.
func (f *fakePeer) SendRosterDeltaBatch(t *testing.T, topic string, count, refBase int, namePrefix string, extra ...fakePeerWireMember) *fakePeerEvent {
	t.Helper()
	f.send(t, map[string]any{
		"cmd":         "roster_delta",
		"topics":      []string{topic},
		"count":       count,
		"ref_base":    refBase,
		"name_prefix": namePrefix,
		"extra":       extra,
	})
	return f.waitEvent(t, "roster_delta_sent", fakePeerCommandBound)
}

// WaitTopicRosterFence waits for a Roster under fence. Every Roster received
// before the fence must be under allowed, and any other digest fails. Frames
// are ordered, so every Roster the echo could have produced has arrived by the
// time the fence does, and checking only the first Roster would pass whenever a
// leaked one happens to sort after the allowed one, so the whole run before the
// fence is checked.
func (f *fakePeer) WaitTopicRosterFence(t *testing.T, fence, allowed string, bound time.Duration) *fakePeerWire {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		f.mu.Lock()
		var fenceWire, leaked *fakePeerWire
		for _, event := range f.events {
			if event.Event == "error" {
				message := event.Message
				f.mu.Unlock()
				t.Fatalf("the fake peer reported an error: %s", message)
				return nil
			}
			if event.Event != "topic_roster" {
				continue
			}
			wire := event.fakePeerWire
			if wire.Digest == fence {
				fenceWire = &wire
				break
			}
			if wire.Digest != allowed {
				leaked = &wire
				break
			}
		}
		f.mu.Unlock()
		if leaked != nil {
			t.Fatalf("the peer received a Roster under %s before the fence %s: the echoed set matched a topic A alone holds",
				leaked.Digest, fence)
			return nil
		}
		if fenceWire != nil {
			return fenceWire
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the peer received no Roster under the fence %s within %s (stderr: %s)", fence, bound, f.stderrText(t))
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (f *fakePeer) recordListVersions(t *testing.T, publisher, kind, object string) []uint64 {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []uint64
	for _, event := range f.events {
		if event.Event == "error" {
			t.Fatalf("the fake peer reported an error: %s", event.Message)
		}
		if event.Event != "record_list" {
			continue
		}
		for _, record := range event.Records {
			if record.Publisher == publisher && record.Kind == kind && record.Object == object {
				out = append(out, record.Version)
			}
		}
	}
	return out
}

// TestFakePeerSendsTopicDigestsBeforePeerDigests checks that a fake peer sends
// TopicDigests once its only link is up, before the peer sends its own
// TopicDigests. A system test sends digests right after linked, which can beat
// the Broker's first TopicDigests.
func TestFakePeerSendsTopicDigestsBeforePeerDigests(t *testing.T) {
	t.Parallel()
	const key = "static-pairing-key-before-peer-digests"
	acceptor := startFakePeerWithKey(t, key)
	address := acceptor.Listen(t)
	dialer := startFakePeer(t)
	dialer.Pair(t, address, key)
	dialer.WaitLinked(t, harness.EventTimeout)
	sent := dialer.SendTopicDigests(t, "t1")
	if sent.Peer != acceptor.fingerprint {
		t.Fatalf("digests_sent named peer %q, want the linked peer %q", sent.Peer, acceptor.fingerprint)
	}
	if len(sent.Sent) != 1 || len(sent.Want) != 1 {
		t.Fatalf("digests_sent carried %d sent and %d want digests, want 1 each", len(sent.Sent), len(sent.Want))
	}
	if len(sent.Topics) != 1 || sent.Topics[0] != "t1" {
		t.Fatalf("digests_sent carried topics %v, want [t1]", sent.Topics)
	}
}

func (f *fakePeer) close() {
	if f.chat != nil {
		return
	}
	_ = f.stdin.Close()
	done := make(chan struct{})
	go func() {
		_ = f.cmd.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		if f.cmd.Process != nil {
			_ = f.cmd.Process.Kill()
		}
		<-done
	}
}
