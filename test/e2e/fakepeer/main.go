//go:build e2e

// Command fakepeer is an end-to-end test peer: it joins a real Broker's link
// through pairing and serves directory records the test supplies. Commands
// arrive as one JSON object per line on stdin and events go out one JSON object
// per line on stdout.
//
// Commands: listen starts the link listen address; advertise sets the
// advertised address list; drop cuts a link; pair pairs with a Broker; card
// prints this peer's broker card; records answers directory requests;
// dial_unpaired runs a raw link handshake; echo_digests, digests, roster and
// roster_delta send topic records.
//
// File-message mode: file_send builds one A2A file message (an offer, accept,
// decline, content or result, with every member of its kind or with data and
// file-part overrides that break a rule) and sends it as a delivery request to
// a target local agent; the command reports its delivery result as the event
// file_sent. Every file message the fake peer receives is decoded as an A2A
// 1.0.0 Message and reported as the event file_message, carrying the role and
// each part's content, filename, media type and data members, so a test can
// inspect both the message and whether a value occurred in it.
//
// Events: ready, error, linked, paired, listening, advertised, dropped,
// records_set, record_list, served, delivered, closed, topic_digests, digests_sent,
// topic_roster, roster_sent, topic_roster_delta, roster_delta_sent, echoed,
// file_sent and file_message.
package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/topic/topicpb"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const commandTimeout = 10 * time.Second

var _ pairing.Transport = (*lateTransport)(nil)

// lateTransport lets pairing.Open run before the Link exists; pairing never
// dials during Open.
type lateTransport struct {
	mu sync.Mutex
	l  *link.Link
}

func (t *lateTransport) PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	t.mu.Lock()
	l := t.l
	t.mu.Unlock()
	if l == nil {
		return pairing.ErrDialFailed
	}
	return l.PairDial(ctx, address, expect, run)
}

func (t *lateTransport) Drop(fp pairing.Fingerprint) {
	t.mu.Lock()
	l := t.l
	t.mu.Unlock()
	if l != nil {
		l.Drop(fp)
	}
}

// advertisedSettings is the link settings view: it replaces the advertised
// address list while the other settings come from the configuration.
type advertisedSettings struct {
	link.Settings
	mu    sync.Mutex
	addrs []config.AdvertisedAddr
}

func (s *advertisedSettings) Advertised() []config.AdvertisedAddr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]config.AdvertisedAddr(nil), s.addrs...)
}

func (s *advertisedSettings) setAdvertised(addrs []config.AdvertisedAddr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addrs = addrs
}

// emitter serializes event writes from link callbacks and the command loop.
type emitter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func newEmitter(w io.Writer) *emitter { return &emitter{enc: json.NewEncoder(w)} }

func (e *emitter) emit(v any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.enc.Encode(v)
}

type readyEvent struct {
	Event       string `json:"event"`
	Fingerprint string `json:"fingerprint"`
}

type linkedEvent struct {
	Event string `json:"event"`
	Peer  string `json:"peer"`
}

type pairedEvent struct {
	Event       string `json:"event"`
	Fingerprint string `json:"fingerprint"`
}

type cardEvent struct {
	Event string `json:"event"`
	Card  string `json:"card"`
}

type recordsSetEvent struct {
	Event string `json:"event"`
	Count int    `json:"count"`
}

type wireRecordListEntry struct {
	Publisher string `json:"publisher"`
	Kind      string `json:"kind"`
	Object    string `json:"object"`
	Version   uint64 `json:"version"`
}

type recordListEvent struct {
	Event   string                `json:"event"`
	Peer    string                `json:"peer"`
	Records []wireRecordListEntry `json:"records"`
}

type closedEvent struct {
	Event  string `json:"event"`
	Reason string `json:"reason"`
}

type errorEvent struct {
	Event   string `json:"event"`
	Message string `json:"message"`
}

type echoedEvent struct {
	Event string `json:"event"`
	Peer  string `json:"peer"`
	Count int    `json:"count"`
}

type listeningEvent struct {
	Event   string `json:"event"`
	Address string `json:"address"`
}

type wireAddress struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

type advertisedEvent struct {
	Event     string        `json:"event"`
	Addresses []wireAddress `json:"addresses"`
	Count     int           `json:"count"`
}

type droppedEvent struct {
	Event string   `json:"event"`
	Peers []string `json:"peers"`
}

type servedEvent struct {
	Event     string `json:"event"`
	Publisher string `json:"publisher"`
	Kind      string `json:"kind"`
	Object    string `json:"object"`
	Version   uint64 `json:"version"`
}

// deliveredEvent reports a message a Broker delivered to an agent on this
// fake peer.
type deliveredEvent struct {
	Event   string `json:"event"`
	Sender  string `json:"sender"`
	Target  string `json:"target"`
	Message string `json:"message"`
}

// Sent holds the digests computed under the fake peer's fingerprint; Want
// holds, per topic, the digest the Broker uses when it sends a Roster.
type digestsSentEvent struct {
	Event  string   `json:"event"`
	Peer   string   `json:"peer"`
	Sent   []string `json:"sent"`
	Want   []string `json:"want"`
	Topics []string `json:"topics"`
}

// The count uses its own key because a fakePeerWire's members key holds an array.
type rosterSentEvent struct {
	Event  string `json:"event"`
	Peer   string `json:"peer"`
	Digest string `json:"digest"`
	Count  int    `json:"count"`
}

// Count is the number of added entries, generated plus extra.
type rosterDeltaSentEvent struct {
	Event  string `json:"event"`
	Peer   string `json:"peer"`
	Digest string `json:"digest"`
	Count  int    `json:"count"`
}

type topicDigestsEvent struct {
	Event   string   `json:"event"`
	Peer    string   `json:"peer"`
	Digests []string `json:"digests"`
}

type topicRosterEvent struct {
	Event   string       `json:"event"`
	Peer    string       `json:"peer"`
	Digest  string       `json:"digest"`
	Members []wireMember `json:"members"`
}

type topicRosterDeltaEvent struct {
	Event  string `json:"event"`
	Peer   string `json:"peer"`
	Digest string `json:"digest"`
}

type peerSet struct {
	mu    sync.Mutex
	peers map[pairing.Fingerprint]struct{}
}

func newPeerSet() *peerSet { return &peerSet{peers: make(map[pairing.Fingerprint]struct{})} }

func (s *peerSet) add(fp pairing.Fingerprint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.peers[fp] = struct{}{}
}

func (s *peerSet) remove(fp pairing.Fingerprint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.peers, fp)
}

func (s *peerSet) snapshot() []pairing.Fingerprint {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pairing.Fingerprint, 0, len(s.peers))
	for fp := range s.peers {
		out = append(out, fp)
	}
	return out
}

// topicDigest is computed independently of product code, so a digest change
// breaks the test.
func topicDigest(salt []byte, sender pairing.Fingerprint, name string) [32]byte {
	h := sha256.New()
	h.Write(salt)
	h.Write(sender[:])
	h.Write([]byte(name))
	var d [32]byte
	copy(d[:], h.Sum(nil))
	return d
}

type topicFrames struct {
	mu      sync.Mutex
	salts   map[pairing.Fingerprint][]byte
	last    pairing.Fingerprint
	payload []byte
	have    bool
}

func newTopicFrames() *topicFrames {
	return &topicFrames{salts: map[pairing.Fingerprint][]byte{}}
}

func (t *topicFrames) up(peer pairing.Fingerprint, salt []byte) {
	t.mu.Lock()
	t.salts[peer] = append([]byte(nil), salt...)
	t.mu.Unlock()
}

func (t *topicFrames) down(peer pairing.Fingerprint) {
	t.mu.Lock()
	delete(t.salts, peer)
	t.mu.Unlock()
}

func (t *topicFrames) recordDigests(peer pairing.Fingerprint, payload []byte) {
	t.mu.Lock()
	t.last = peer
	t.payload = append([]byte(nil), payload...)
	t.have = true
	t.mu.Unlock()
}

func (t *topicFrames) peer() (pairing.Fingerprint, []byte, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.have {
		if salt, ok := t.salts[t.last]; ok {
			return t.last, append([]byte(nil), salt...), true
		}
	}
	// A sole linked peer's salt is enough, because a digest needs only the salt
	// and the two fingerprints, not the peer's TopicDigests.
	if len(t.salts) == 1 {
		for peer, salt := range t.salts {
			return peer, append([]byte(nil), salt...), true
		}
	}
	return pairing.Fingerprint{}, nil, false
}

func (t *topicFrames) echo(l *link.Link, e *emitter) {
	t.mu.Lock()
	peer, payload, ok := t.last, append([]byte(nil), t.payload...), t.have
	t.mu.Unlock()
	if !ok {
		e.emit(errorEvent{Event: "error", Message: "echo_digests: no TopicDigests received"})
		return
	}
	if err := l.Send(peer, link.Frame{Kind: topicpb.KindTopicDigests, Payload: payload}); err != nil {
		e.emit(errorEvent{Event: "error", Message: "echo_digests: " + err.Error()})
		return
	}
	var msg topicpb.TopicDigests
	_ = proto.Unmarshal(payload, &msg)
	e.emit(echoedEvent{Event: "echoed", Peer: peer.String(), Count: len(msg.Digests)})
}

func (t *topicFrames) sendDigests(l *link.Link, self pairing.Fingerprint, names []string, e *emitter) {
	peer, salt, ok := t.peer()
	if !ok {
		e.emit(errorEvent{Event: "error", Message: "digests: no link with a salt"})
		return
	}
	sent := make([][32]byte, len(names))
	want := make([][32]byte, len(names))
	msg := &topicpb.TopicDigests{Digests: make([][]byte, len(names))}
	for i, name := range names {
		sent[i] = topicDigest(salt, self, name)
		want[i] = topicDigest(salt, peer, name)
		b := make([]byte, len(sent[i]))
		copy(b, sent[i][:])
		msg.Digests[i] = b
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "digests: " + err.Error()})
		return
	}
	if err := l.Send(peer, link.Frame{Kind: topicpb.KindTopicDigests, Payload: payload}); err != nil {
		e.emit(errorEvent{Event: "error", Message: "digests: " + err.Error()})
		return
	}
	e.emit(digestsSentEvent{
		Event:  "digests_sent",
		Peer:   peer.String(),
		Sent:   hexDigests(sent),
		Want:   hexDigests(want),
		Topics: append([]string(nil), names...),
	})
}

func (t *topicFrames) sendRoster(l *link.Link, digest string, members []wireMember, e *emitter) {
	peer, _, ok := t.peer()
	if !ok {
		e.emit(errorEvent{Event: "error", Message: "roster: no link with a salt"})
		return
	}
	d, err := hex.DecodeString(digest)
	if err != nil || len(d) != 32 {
		e.emit(errorEvent{Event: "error", Message: "roster: digest must be 32 bytes of hex"})
		return
	}
	msg := &topicpb.Roster{Digest: d, Members: make([]*topicpb.Member, len(members))}
	for i, m := range members {
		msg.Members[i] = &topicpb.Member{Name: m.Name, Ref: m.Ref, Status: statusFromName(m.Status), Id: m.wireID()}
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "roster: " + err.Error()})
		return
	}
	if err := l.Send(peer, link.Frame{Kind: topicpb.KindRoster, Payload: payload}); err != nil {
		e.emit(errorEvent{Event: "error", Message: "roster: " + err.Error()})
		return
	}
	e.emit(rosterSentEvent{Event: "roster_sent", Peer: peer.String(), Digest: digest, Count: len(members)})
}

// sendRosterDelta uses the digest bound to the fake peer's fingerprint, so the
// test must send its TopicDigests for the topic first or the Broker ignores it.
func (t *topicFrames) sendRosterDelta(l *link.Link, self pairing.Fingerprint, cmd command, e *emitter) {
	if len(cmd.Topics) != 1 {
		e.emit(errorEvent{Event: "error", Message: "roster_delta: exactly one topic name is required"})
		return
	}
	if cmd.Count < 0 {
		e.emit(errorEvent{Event: "error", Message: "roster_delta: count must not be negative"})
		return
	}
	peer, salt, ok := t.peer()
	if !ok {
		e.emit(errorEvent{Event: "error", Message: "roster_delta: no link with a salt"})
		return
	}
	d := topicDigest(salt, self, cmd.Topics[0])
	added := make([]*topicpb.Member, 0, cmd.Count+len(cmd.Extra))
	for i := 0; i < cmd.Count; i++ {
		ref := fmt.Sprintf("%06x", cmd.RefBase+i)
		added = append(added, &topicpb.Member{Name: cmd.NamePrefix + ref, Ref: ref, Id: memberID(ref)})
	}
	for _, m := range cmd.Extra {
		added = append(added, &topicpb.Member{Name: m.Name, Ref: m.Ref, Status: statusFromName(m.Status), Id: m.wireID()})
	}
	msg := &topicpb.RosterDelta{Digest: d[:], Added: added}
	payload, err := proto.Marshal(msg)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: "roster_delta: " + err.Error()})
		return
	}
	if err := l.Send(peer, link.Frame{Kind: topicpb.KindRosterDelta, Payload: payload}); err != nil {
		e.emit(errorEvent{Event: "error", Message: "roster_delta: " + err.Error()})
		return
	}
	e.emit(rosterDeltaSentEvent{Event: "roster_delta_sent", Peer: peer.String(), Digest: hex.EncodeToString(d[:]), Count: len(added)})
}

func hexDigests(ds [][32]byte) []string {
	out := make([]string, len(ds))
	for i, d := range ds {
		out[i] = hex.EncodeToString(d[:])
	}
	return out
}

func statusFromName(s string) topicpb.AgentStatus {
	switch s {
	case "idle":
		return topicpb.AgentStatus_AGENT_STATUS_IDLE
	case "busy":
		return topicpb.AgentStatus_AGENT_STATUS_BUSY
	case "waiting":
		return topicpb.AgentStatus_AGENT_STATUS_WAITING
	case "shell":
		return topicpb.AgentStatus_AGENT_STATUS_SHELL
	default:
		return topicpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	}
}

type command struct {
	Cmd        string        `json:"cmd"`
	Address    string        `json:"address"`
	Key        string        `json:"key"`
	Records    []wireRecord  `json:"records"`
	Topics     []string      `json:"topics"`
	Digest     string        `json:"digest"`
	Members    []wireMember  `json:"members"`
	Count      int           `json:"count"`
	NamePrefix string        `json:"name_prefix"`
	RefBase    int           `json:"ref_base"`
	Extra      []wireMember  `json:"extra"`
	Addresses  []wireAddress `json:"addresses"`
	Peer       string        `json:"peer"`
	Once       bool          `json:"once"`

	// File-message commands.
	File      *fileSendSpec `json:"file"`
	Parts     []wirePart    `json:"parts"`
	MessageID string        `json:"message_id"`
	Sender    string        `json:"sender"`
	SenderRef string        `json:"sender_ref"`
	SenderID  string        `json:"sender_id"`
	Target    string        `json:"target"`
	TargetRef string        `json:"target_ref"`
	Role      string        `json:"role"`
}

type wireRecord struct {
	Raw       string `json:"raw"`
	Signature string `json:"signature"`
	// List carries the identifier and version under which a record whose raw
	// bytes do not decode is listed and answered.
	List *wireRecordListMeta `json:"list,omitempty"`
}

type wireRecordListMeta struct {
	Publisher string `json:"publisher"`
	Kind      string `json:"kind"`
	Object    string `json:"object"`
	Version   uint64 `json:"version"`
}

type wireMember struct {
	Name   string `json:"name"`
	Ref    string `json:"ref"`
	Status string `json:"status"`
	ID     string `json:"id,omitempty"`
}

// memberID returns a conforming full agent ID for ref: 64 lowercase hex digits
// beginning with ref. A test that wants a non-conforming entry sets id itself.
func memberID(ref string) string {
	if len(ref) >= 64 {
		return ref[:64]
	}
	return ref + strings.Repeat("0", 64-len(ref))
}

// wireID returns m's ID when it set one, otherwise a conforming ID derived from
// m.Ref.
func (m wireMember) wireID() string {
	if m.ID != "" {
		return m.ID
	}
	return memberID(m.Ref)
}

func main() {
	if err := run(); err != nil {
		newEmitter(os.Stdout).emit(errorEvent{Event: "error", Message: err.Error()})
		os.Exit(1)
	}
}

func run() error {
	if os.Getenv("PEERS_TEST_EPHEMERAL") == "1" {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		if err := config.LoadEmbedded(config.EmbeddedOptions{Logger: logger}); err != nil {
			return fmt.Errorf("load embedded config: %w", err)
		}
	} else {
		if err := prepareHome(); err != nil {
			return err
		}
		if err := config.Load(config.ModeUser, ""); err != nil {
			return fmt.Errorf("load config: %w", err)
		}
	}
	defer config.Close()

	lt := &lateTransport{}
	p, err := pairing.Open(lt)
	if err != nil {
		return fmt.Errorf("open pairing: %w", err)
	}

	settings := &advertisedSettings{Settings: link.ConfigSettings()}
	l, err := link.New(link.Options{Peers: p, Settings: settings})
	if err != nil {
		return fmt.Errorf("open link: %w", err)
	}
	defer l.Close()
	lt.mu.Lock()
	lt.l = l
	lt.mu.Unlock()

	e := newEmitter(os.Stdout)
	set := &recordSet{}
	established := newPeerSet()
	topics := newTopicFrames()

	l.HandleState(directorypb.KindRecordList, func(peer link.Fingerprint, f link.Frame) {
		_ = l.Send(peer, link.Frame{Kind: directorypb.KindRecordList, Payload: marshal(set.list())})
		var list directorypb.RecordList
		entries := []wireRecordListEntry{}
		if proto.Unmarshal(f.Payload, &list) == nil {
			for _, rv := range list.GetRecords() {
				entries = append(entries, wireRecordListEntry{
					Publisher: hex.EncodeToString(rv.GetId().GetPublisher()),
					Kind:      rv.GetId().GetKind().String(),
					Object:    rv.GetId().GetObject(),
					Version:   rv.GetVersion(),
				})
			}
		}
		e.emit(recordListEvent{Event: "record_list", Peer: peer.String(), Records: entries})
	})
	l.HandleRequest(directorypb.KindRecordRequest, func(_ context.Context, _ link.Fingerprint, f link.Frame) link.Frame {
		req := new(directorypb.RecordRequest)
		if err := proto.Unmarshal(f.Payload, req); err != nil {
			req = new(directorypb.RecordRequest)
		}
		records, served := set.answer(req)
		for _, s := range served {
			e.emit(servedEvent{
				Event:     "served",
				Publisher: hex.EncodeToString(s.publisher),
				Kind:      s.kind.String(),
				Object:    s.object,
				Version:   s.version,
			})
		}
		return link.Frame{Kind: directorypb.KindRecords, Payload: marshal(records)}
	})
	l.HandleRequest(link.FrameKind(deliverpb.KindDeliver), func(_ context.Context, peer link.Fingerprint, f link.Frame) link.Frame {
		req := new(deliverpb.DeliverRequest)
		result := &deliverpb.DeliverResult{
			Result: &deliverpb.DeliverResult_Delivered{Delivered: &deliverpb.Delivered{}},
		}
		if err := proto.Unmarshal(f.Payload, req); err != nil {
			result = &deliverpb.DeliverResult{Result: &deliverpb.DeliverResult_Error{
				Error: &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
					Message: err.Error(),
				},
			}}
		} else if isFileBody(req.GetBody()) {
			e.emit(decodeFileEvent(peer, req))
		} else {
			text := ""
			for _, part := range req.GetBody().GetParts() {
				text += part.GetText()
			}
			e.emit(deliveredEvent{
				Event:   "delivered",
				Sender:  req.GetSenderName(),
				Target:  req.GetTargetName(),
				Message: text,
			})
		}
		return link.Frame{Kind: link.FrameKind(deliverpb.KindDeliverResult), Payload: marshal(result)}
	})

	l.HandleState(topicpb.KindTopicDigests, func(peer link.Fingerprint, f link.Frame) {
		topics.recordDigests(peer, f.Payload)
		var msg topicpb.TopicDigests
		digests := []string{}
		if proto.Unmarshal(f.Payload, &msg) == nil {
			digests = make([]string, len(msg.Digests))
			for i, d := range msg.Digests {
				digests[i] = hex.EncodeToString(d)
			}
		}
		e.emit(topicDigestsEvent{Event: "topic_digests", Peer: peer.String(), Digests: digests})
	})
	l.HandleState(topicpb.KindRoster, func(peer link.Fingerprint, f link.Frame) {
		var msg topicpb.Roster
		_ = proto.Unmarshal(f.Payload, &msg)
		members := make([]wireMember, len(msg.Members))
		for i, m := range msg.Members {
			members[i] = wireMember{Name: m.Name, Ref: m.Ref}
		}
		e.emit(topicRosterEvent{Event: "topic_roster", Peer: peer.String(), Digest: hex.EncodeToString(msg.Digest), Members: members})
	})
	l.HandleState(topicpb.KindRosterDelta, func(peer link.Fingerprint, f link.Frame) {
		var msg topicpb.RosterDelta
		_ = proto.Unmarshal(f.Payload, &msg)
		e.emit(topicRosterDeltaEvent{Event: "topic_roster_delta", Peer: peer.String(), Digest: hex.EncodeToString(msg.Digest)})
	})

	l.Subscribe(func(peer link.Fingerprint, salt []byte) {
		established.add(peer)
		topics.up(peer, salt)
		e.emit(linkedEvent{Event: "linked", Peer: peer.String()})
		_ = l.Send(peer, link.Frame{Kind: directorypb.KindRecordList, Payload: marshal(set.list())})
	}, func(peer link.Fingerprint) {
		established.remove(peer)
		topics.down(peer)
	})
	l.Start()

	e.emit(readyEvent{Event: "ready", Fingerprint: p.Fingerprint().String()})

	// A 64 KiB record is about 87 KiB in base64, and a broken offer can carry
	// a media type of 3 MiB whose JSON control escapes are six times as long.
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64<<10), 32<<20)
	for scanner.Scan() {
		handleCommand(scanner.Bytes(), p, l, settings, set, established, topics, e)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read commands: %w", err)
	}
	return nil
}

// prepareHome creates the data directory and, when absent, a config file with
// an empty listen address so the fake peer never binds the default port. A
// non-empty PEERS_TEST_STATIC_KEY is written as the static pairing key, which
// only the file may set.
func prepareHome() error {
	home := os.Getenv("PEERS_TEST_HOME")
	if home == "" {
		return errors.New("PEERS_TEST_HOME is not set")
	}
	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}
	path := filepath.Join(dir, "config.yaml")
	switch _, err := os.Stat(path); {
	case errors.Is(err, fs.ErrNotExist):
		body := "broker:\n  listen: \"\"\n"
		if key := os.Getenv("PEERS_TEST_STATIC_KEY"); key != "" {
			body += fmt.Sprintf("pairing:\n  static_key: %q\n", key)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			return fmt.Errorf("write config file: %w", err)
		}
	case err != nil:
		return fmt.Errorf("stat config file: %w", err)
	}
	return nil
}

func decodeCommand(line []byte) (command, error) {
	var cmd command
	if err := json.Unmarshal(line, &cmd); err != nil {
		return command{}, fmt.Errorf("decode command: %w", err)
	}
	return cmd, nil
}

func handleCommand(line []byte, p *pairing.Pairing, l *link.Link, settings *advertisedSettings, set *recordSet, established *peerSet, topics *topicFrames, e *emitter) {
	cmd, err := decodeCommand(line)
	if err != nil {
		e.emit(errorEvent{Event: "error", Message: err.Error()})
		return
	}

	switch cmd.Cmd {
	case "listen":
		address := cmd.Address
		if address == "" {
			address = "127.0.0.1:0"
		}
		if err := l.Listen(address); err != nil {
			e.emit(errorEvent{Event: "error", Message: "listen: " + err.Error()})
			return
		}
		addr := l.Addr()
		if addr == nil {
			e.emit(errorEvent{Event: "error", Message: "listen: no address after a successful bind"})
			return
		}
		e.emit(listeningEvent{Event: "listening", Address: addr.String()})
	case "advertise":
		if cmd.Count < 0 {
			e.emit(errorEvent{Event: "error", Message: "advertise: count must not be negative"})
			return
		}
		settings.setAdvertised(decodeAddresses(cmd.Addresses))
		for i := 0; i < cmd.Count; i++ {
			l.AnnounceAddresses()
		}
		e.emit(advertisedEvent{Event: "advertised", Addresses: cmd.Addresses, Count: cmd.Count})
	case "drop":
		dropped, err := dropPeers(l, established, cmd.Peer)
		if err != nil {
			e.emit(errorEvent{Event: "error", Message: "drop: " + err.Error()})
			return
		}
		e.emit(droppedEvent{Event: "dropped", Peers: dropped})
	case "pair":
		ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
		defer cancel()
		peer, _, err := p.Connect(ctx, cmd.Address, cmd.Key)
		if err != nil {
			e.emit(errorEvent{Event: "error", Message: err.Error()})
			return
		}
		e.emit(pairedEvent{Event: "paired", Fingerprint: peer.Fingerprint.String()})
	case "card":
		id, err := directory.NewIdentity(p)
		if err != nil {
			e.emit(errorEvent{Event: "error", Message: "card: " + err.Error()})
			return
		}
		alias := ""
		if v, err := config.Get("broker.alias"); err == nil {
			alias = v.String
		}
		if alias == "" {
			alias = "fakepeer"
		}
		text, err := directory.ExportCard(id, alias, nil, time.Now())
		if err != nil {
			e.emit(errorEvent{Event: "error", Message: "card: " + err.Error()})
			return
		}
		e.emit(cardEvent{Event: "card", Card: text})
	case "records":
		recs, metas, err := decodeRecords(cmd.Records)
		if err != nil {
			e.emit(errorEvent{Event: "error", Message: err.Error()})
			return
		}
		set.setAnswerOnce(cmd.Once)
		set.setWithMeta(recs, metas)
		payload := marshal(set.list())
		for _, peer := range established.snapshot() {
			_ = l.Send(peer, link.Frame{Kind: directorypb.KindRecordList, Payload: payload})
		}
		e.emit(recordsSetEvent{Event: "records_set", Count: len(recs)})
	case "dial_unpaired":
		ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
		defer cancel()
		var conn *grpc.ClientConn
		open := func(ctx context.Context) (linkpb.Link_ConnectClient, error) {
			tc := p.TLSConfig().Clone()
			c, err := grpc.NewClient(cmd.Address, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
			if err != nil {
				return nil, err
			}
			conn = c
			return linkpb.NewLinkClient(c).Connect(ctx)
		}
		reason := dialUnpaired(ctx, open, set)
		if conn != nil {
			_ = conn.Close()
		}
		e.emit(closedEvent{Event: "closed", Reason: reason})
	case "echo_digests":
		topics.echo(l, e)
	case "digests":
		topics.sendDigests(l, p.Fingerprint(), cmd.Topics, e)
	case "roster":
		topics.sendRoster(l, cmd.Digest, cmd.Members, e)
	case "roster_delta":
		topics.sendRosterDelta(l, p.Fingerprint(), cmd, e)
	case "file_send":
		handleFileSend(cmd, p.Fingerprint().String(), l, established, e)
	default:
		e.emit(errorEvent{Event: "error", Message: "unknown command"})
	}
}

func decodeAddresses(wire []wireAddress) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, len(wire))
	for _, a := range wire {
		out = append(out, config.AdvertisedAddr{Kind: a.Kind, Addr: a.Addr})
	}
	return out
}

// dropPeers closes the link to peer without unpairing it; an empty peer drops
// every established peer.
func dropPeers(l *link.Link, established *peerSet, peer string) ([]string, error) {
	peers := established.snapshot()
	if peer != "" {
		fp, err := parseFingerprint(peer)
		if err != nil {
			return nil, err
		}
		peers = []pairing.Fingerprint{fp}
	}
	names := make([]string, 0, len(peers))
	for _, fp := range peers {
		l.Drop(fp)
		names = append(names, fp.String())
	}
	return names, nil
}

func parseFingerprint(s string) (pairing.Fingerprint, error) {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(pairing.Fingerprint{}) {
		return pairing.Fingerprint{}, errors.New("peer must be 64 hexadecimal characters")
	}
	var fp pairing.Fingerprint
	copy(fp[:], b)
	return fp, nil
}

func decodeRecords(wire []wireRecord) ([]*directorypb.Record, []*directorypb.RecordBody, error) {
	recs := make([]*directorypb.Record, 0, len(wire))
	metas := make([]*directorypb.RecordBody, len(wire))
	for i, w := range wire {
		raw, err := base64.StdEncoding.DecodeString(w.Raw)
		if err != nil {
			return nil, nil, fmt.Errorf("record %d: decode raw: %w", i, err)
		}
		sig, err := base64.StdEncoding.DecodeString(w.Signature)
		if err != nil {
			return nil, nil, fmt.Errorf("record %d: decode signature: %w", i, err)
		}
		recs = append(recs, &directorypb.Record{Raw: raw, Signature: sig})
		if w.List != nil {
			pub, err := hex.DecodeString(w.List.Publisher)
			if err != nil || len(pub) != 32 {
				return nil, nil, fmt.Errorf("record %d: list publisher must be 64 hexadecimal characters", i)
			}
			var kind directorypb.RecordKind
			switch w.List.Kind {
			case "card":
				kind = directorypb.RecordKind_RECORD_KIND_BROKER_CARD
			case "topic":
				kind = directorypb.RecordKind_RECORD_KIND_TOPIC_ANNOUNCEMENT
			default:
				return nil, nil, fmt.Errorf("record %d: unknown list kind %q", i, w.List.Kind)
			}
			metas[i] = &directorypb.RecordBody{
				Publisher: pub,
				Kind:      kind,
				Object:    w.List.Object,
				Version:   w.List.Version,
			}
		}
	}
	return recs, metas, nil
}
