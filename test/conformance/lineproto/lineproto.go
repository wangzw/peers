// Package lineproto is the Go form of the conformance suite's line protocol,
// the JSON objects a driver reads on standard input and writes on standard
// output; see docs/design/modules/sdk/design-sdk-conformance.md "The Line
// Protocol" and "Core Data Structures".
//
// The protocol is language-neutral: the Python and TypeScript drivers define
// their own wire types, and the suite checks every driver's output through this
// package. A Go program outside the suite, the Go driver included, does not
// import it.
package lineproto

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Command is one input line: one command with its id and, for an agent
// command, the key naming the agent the driver uses, "a" when absent.
type Command struct {
	Cmd           string         `json:"cmd"`
	ID            string         `json:"id"`
	Agent         string         `json:"agent,omitempty"`
	Name          string         `json:"name,omitempty"`
	StableID      string         `json:"stable_id"`
	Status        string         `json:"status,omitempty"`
	Topics        []string       `json:"topics,omitempty"`
	Handler       string         `json:"handler,omitempty"`
	HandlerMS     int            `json:"handler_ms,omitempty"`
	Store         string         `json:"store,omitempty"`
	StorePath     string         `json:"store_path,omitempty"`
	Session       *SessionReport `json:"session,omitempty"`
	SessionMemory *SessionValue  `json:"session_memory,omitempty"`
	To            string         `json:"to,omitempty"`
	Text          string         `json:"text,omitempty"`
	TimeoutMS     int            `json:"timeout_ms,omitempty"`
	Topic         string         `json:"topic,omitempty"`
	Public        bool           `json:"public,omitempty"`
	Description   string         `json:"description,omitempty"`
	Cond          string         `json:"cond,omitempty"`
	Broker        string         `json:"broker,omitempty"`
	FilterName    string         `json:"filter_name,omitempty"`

	FileHandler string `json:"file_handler,omitempty"`
	Path        string `json:"path,omitempty"`
	Note        string `json:"note,omitempty"`
	OfferID     string `json:"offer_id,omitempty"`
	Peer        string `json:"peer,omitempty"`
	Plan        string `json:"plan,omitempty"`
	DropAfter   int64  `json:"drop_after,omitempty"`
	PauseMS     int    `json:"pause_ms,omitempty"`
}

// Event is one output line. Every event carries "event"; a result carries the
// id of the command it answers, and an agent event carries the agent key.
type Event struct {
	Event string `json:"event"`
	ID    string `json:"id,omitempty"`
	OK    bool   `json:"ok,omitempty"`

	Sentinel string `json:"sentinel,omitempty"`
	Error    string `json:"error,omitempty"`

	Agent            string `json:"agent,omitempty"`
	Phase            string `json:"phase,omitempty"`
	UnavailablePhase string `json:"unavailable_phase,omitempty"`
	AgentID          string `json:"agent_id,omitempty"`
	Address          string `json:"address,omitempty"`
	UniqueAddress    string `json:"unique_address,omitempty"`
	SenderField      string `json:"sender_field,omitempty"`
	AutoJoin         bool   `json:"auto_join,omitempty"`
	First            bool   `json:"first,omitempty"`

	Topics     []string      `json:"topics,omitempty"`
	Topic      string        `json:"topic,omitempty"`
	Joined     []string      `json:"joined,omitempty"`
	Done       bool          `json:"done,omitempty"`
	Self       string        `json:"self,omitempty"`
	SelfUnique string        `json:"self_unique,omitempty"`
	SelfSender string        `json:"self_sender,omitempty"`
	Agents     []AgentInfo   `json:"agents,omitempty"`
	Public     []PublicTopic `json:"public,omitempty"`
	Results    []SendResult  `json:"results,omitempty"`

	SessionScanIntervalMS int64           `json:"session_scan_interval_ms,omitempty"`
	SessionID             string          `json:"session_id,omitempty"`
	UpdatedAtMS           int64           `json:"updated_at_ms,omitempty"`
	Memory                json.RawMessage `json:"memory,omitempty"` // "null" written explicitly when none
	SessionTopics         []SessionTopic  `json:"-"`

	MessageID string `json:"message_id,omitempty"`
	From      string `json:"from,omitempty"`
	Text      string `json:"text,omitempty"`
	Handler   string `json:"handler,omitempty"`

	OfferID         string          `json:"offer_id,omitempty"`
	Delivery        string          `json:"delivery,omitempty"`
	Directory       string          `json:"directory,omitempty"`
	Kind            string          `json:"kind,omitempty"`
	Peer            string          `json:"peer,omitempty"`
	Name            string          `json:"name,omitempty"`
	SHA256          string          `json:"sha256,omitempty"`
	Size            int64           `json:"size,omitempty"`
	Bytes           int64           `json:"bytes,omitempty"`
	State           string          `json:"state,omitempty"`
	Reason          string          `json:"reason,omitempty"`
	LocalPath       string          `json:"local_path,omitempty"`
	SecurityWarning bool            `json:"security_warning,omitempty"`
	Notice          string          `json:"notice,omitempty"`
	Incoming        []TransferInfo  `json:"incoming,omitempty"`
	Outgoing        []TransferInfo  `json:"outgoing,omitempty"`
	ReadyOffsets    []uint64        `json:"ready_offsets,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
}

// eventFields is Event without its JSON methods, the form Event's own
// MarshalJSON and UnmarshalJSON encode and decode.
type eventFields Event

// MarshalJSON encodes a session_value event's topics as objects and every
// other event's topics as strings.
func (e Event) MarshalJSON() ([]byte, error) {
	if e.Event == "session_value" {
		type sessionEvent struct {
			eventFields
			Topics *[]SessionTopic `json:"topics,omitempty"`
		}
		wire := sessionEvent{eventFields: eventFields(e)}
		if e.SessionTopics != nil {
			topics := e.SessionTopics
			wire.Topics = &topics
		}
		return json.Marshal(wire)
	}
	return json.Marshal(eventFields(e))
}

// UnmarshalJSON decodes a session_value event's topics into SessionTopics and
// every other event's topics into Topics.
func (e *Event) UnmarshalJSON(data []byte) error {
	var head struct {
		Event string `json:"event"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	if head.Event == "session_value" {
		type sessionEvent struct {
			eventFields
			Topics []SessionTopic `json:"topics"`
		}
		var wire sessionEvent
		if err := decodeEventObject(data, &wire); err != nil {
			return err
		}
		*e = Event(wire.eventFields)
		e.SessionTopics = wire.Topics
		return nil
	}
	var fields eventFields
	if err := decodeEventObject(data, &fields); err != nil {
		return err
	}
	*e = Event(fields)
	return nil
}

// decodeEventObject decodes exactly one JSON object into v, refusing unknown
// members and more than one value.
func decodeEventObject(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	var extra json.RawMessage
	switch err := dec.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return err
	default:
		return errors.New("more than one JSON value on the line")
	}
}

// TransferInfo is one transfer of a transfers result or a file event.
type TransferInfo struct {
	OfferID         string `json:"offer_id"`
	Peer            string `json:"peer"`
	Name            string `json:"name"`
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	Bytes           int64  `json:"bytes"`
	State           string `json:"state"`
	Reason          string `json:"reason"`
	LocalPath       string `json:"local_path"`
	SecurityWarning bool   `json:"security_warning"`
}

// AgentInfo is one agent of a list_agents result.
type AgentInfo struct {
	Address       string   `json:"address"`
	UniqueAddress string   `json:"unique_address"`
	PreviousName  string   `json:"previous_name"`
	Account       string   `json:"account"`
	SharedTopics  []string `json:"shared_topics"`
	Status        string   `json:"status"`
}

// PublicTopic is one public topic of a list_topics result.
type PublicTopic struct {
	Name                 string `json:"name"`
	Description          string `json:"description"`
	PublisherFingerprint string `json:"publisher_fingerprint"`
	PublisherAlias       string `json:"publisher_alias"`
	Declarers            uint32 `json:"declarers"`
}

// SendResult is one recipient's result in a send_topic result.
type SendResult struct {
	To       string `json:"to"`
	OK       bool   `json:"ok"`
	Sentinel string `json:"sentinel,omitempty"`
	Error    string `json:"error,omitempty"`
}

// SessionReport is the session report a register, report_session or
// cut_stream command carries.
type SessionReport struct {
	PID           int64  `json:"pid"`
	StartedAtMS   int64  `json:"started_at_ms"`
	SessionID     string `json:"session_id"`
	ContinuedFrom string `json:"continued_from"`
}

// SessionTopic is one topic of a session value.
type SessionTopic struct {
	Name        string `json:"name"`
	Public      bool   `json:"public"`
	Description string `json:"description"`
}

// SessionValue is the session memory a register command carries or a
// session_memory result returns.
type SessionValue struct {
	SessionID   string         `json:"session_id"`
	Name        string         `json:"name"`
	Topics      []SessionTopic `json:"topics"`
	UpdatedAtMS int64          `json:"updated_at_ms"`
}

// MarshalJSON writes an empty topics array when Topics is nil, so the member
// is never null.
func (v SessionValue) MarshalJSON() ([]byte, error) {
	type sessionValue SessionValue
	wire := sessionValue(v)
	if wire.Topics == nil {
		wire.Topics = []SessionTopic{}
	}
	return json.Marshal(wire)
}

// StoreDocument is the JSON document a file store keeps at store_path,
// rewritten whole after every store call.
type StoreDocument struct {
	Topics     []StoreTopic  `json:"topics"`
	Records    []StoreRecord `json:"records"`
	TopicCalls *int64        `json:"topic_calls,omitempty"`
}

// StoreTopic is one topic of a store document.
type StoreTopic struct {
	Name        string `json:"name"`
	Public      bool   `json:"public"`
	Description string `json:"description"`
}

// StoreRecord is one message record of a store document.
type StoreRecord struct {
	Dir    string `json:"dir"`
	At     string `json:"at"`
	ID     string `json:"id"`
	Peer   string `json:"peer"`
	Text   string `json:"text"`
	Result string `json:"result"`
	Error  string `json:"error"`
}

// NameVector is one entry of testdata/names.json: a name and the full text of
// the refusal it gets, empty when the name is compliant.
type NameVector struct {
	Name  string `json:"name"`
	Error string `json:"error"`
}

// StableIDVector is one entry of testdata/stable_ids.json.
type StableIDVector struct {
	StableID string `json:"stable_id"`
	OK       bool   `json:"ok"`
}

// Writer writes commands, one JSON object per line.
type Writer struct {
	enc *json.Encoder
}

// NewWriter returns a Writer writing to w.
func NewWriter(w io.Writer) *Writer {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return &Writer{enc: enc}
}

// Write writes one command followed by a newline.
func (w *Writer) Write(c Command) error {
	return w.enc.Encode(c)
}

// Reader reads events, one JSON object per line.
type Reader struct {
	sc   *bufio.Scanner
	line int
}

// NewReader returns a Reader reading from r.
func NewReader(r io.Reader) *Reader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	return &Reader{sc: sc}
}

// Read returns the next event. It returns io.EOF when the input ends. A line
// that is not one JSON object, or that carries a member the protocol does not
// name, is refused with an error naming the line, and reading stops.
func (r *Reader) Read() (Event, error) {
	if !r.sc.Scan() {
		if err := r.sc.Err(); err != nil {
			return Event{}, err
		}
		return Event{}, io.EOF
	}
	r.line++
	line := r.sc.Bytes()
	ev, err := decodeEvent(line)
	if err != nil {
		return Event{}, fmt.Errorf("line %d %q: %w", r.line, string(line), err)
	}
	return ev, nil
}

// eventMembers is the exact, case-sensitive set of members an event line may
// carry; encoding/json matches struct fields case-insensitively, so the set is
// checked before the line is decoded.
var eventMembers = map[string]bool{
	"event": true, "id": true, "ok": true,
	"sentinel": true, "error": true,
	"agent": true, "phase": true, "unavailable_phase": true, "agent_id": true,
	"address": true, "unique_address": true, "sender_field": true, "auto_join": true, "first": true,
	"topics": true, "topic": true, "joined": true, "done": true,
	"self": true, "self_unique": true, "self_sender": true, "agents": true, "public": true, "results": true,
	"message_id": true, "from": true, "text": true, "handler": true,
	"offer_id": true, "delivery": true, "directory": true, "kind": true,
	"peer": true, "name": true, "sha256": true, "size": true, "bytes": true,
	"state": true, "reason": true, "local_path": true, "security_warning": true,
	"notice": true, "incoming": true, "outgoing": true,
	"ready_offsets": true, "result": true,
	"session_scan_interval_ms": true, "session_id": true, "updated_at_ms": true,
	"memory": true,
}

// decodeEvent decodes exactly one JSON object and no other value.
func decodeEvent(line []byte) (Event, error) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return Event{}, errors.New("not one JSON object")
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &members); err != nil {
		return Event{}, err
	}
	for name := range members {
		if !eventMembers[name] {
			return Event{}, fmt.Errorf("unknown member %q", name)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var ev Event
	if err := dec.Decode(&ev); err != nil {
		return Event{}, err
	}
	var extra json.RawMessage
	switch err := dec.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return ev, nil
	case err != nil:
		return Event{}, err
	default:
		return Event{}, errors.New("more than one JSON value on the line")
	}
}
