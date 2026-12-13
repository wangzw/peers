package termcmd

import (
	"errors"
	"io"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// runAuditJSON streams stream's events into one JSON document. A stream error
// leaves the document truncated; an error before the first event writes
// nothing.
func runAuditJSON(stream localpb.Local_AuditClient, w io.Writer) error {
	doc := &auditJSONStream{w: w}
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return doc.end()
		}
		if err != nil {
			return describedError(err)
		}
		if err := doc.event(ev); err != nil {
			return err
		}
	}
}

// auditEventJSON is one event of the --json audit document. Members that are
// empty are left out; a secret value carries only whether it is set.
type auditEventJSON struct {
	Time     string           `json:"time"`
	Event    string           `json:"event"`
	Actor    string           `json:"actor,omitempty"`
	Account  string           `json:"account,omitempty"`
	Peer     *auditPeerJSON   `json:"peer,omitempty"`
	Target   *auditTargetJSON `json:"target,omitempty"`
	Key      string           `json:"key,omitempty"`
	OldValue *ConfigValueJSON `json:"old_value,omitempty"`
	NewValue *ConfigValueJSON `json:"new_value,omitempty"`
	Count    uint64           `json:"count,omitempty"`
	Detail   string           `json:"detail,omitempty"`
}

// auditPeerJSON is the peer member of an audit event.
type auditPeerJSON struct {
	Alias       string `json:"alias,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// auditTargetJSON is the local agent a file event names.
type auditTargetJSON struct {
	Address string `json:"address,omitempty"`
	Account string `json:"account,omitempty"`
}

// auditEventJSONOf builds the JSON form of one audit event with the same event
// words and field presence the text output uses.
func auditEventJSONOf(ev *localpb.AuditEvent) auditEventJSON {
	if ev == nil {
		ev = &localpb.AuditEvent{}
	}
	doc := auditEventJSON{
		Time:    auditJSONTime(ev.GetTime()),
		Event:   auditEventName(ev.GetEvent()),
		Actor:   ev.GetActor(),
		Account: ev.GetAccount(),
		Key:     ev.GetKey(),
		Count:   ev.GetCount(),
		Detail:  ev.GetDetail(),
	}
	if peer := ev.GetPeer(); peer != nil {
		alias, fingerprint := peer.GetAlias(), fingerprintHex(peer.GetFingerprint())
		if alias != "" || fingerprint != "" {
			doc.Peer = &auditPeerJSON{Alias: alias, Fingerprint: fingerprint}
		}
	}
	if target := ev.GetTarget(); target != nil {
		address, account := target.GetAddress(), target.GetAccount()
		if address != "" || account != "" {
			doc.Target = &auditTargetJSON{Address: address, Account: account}
		}
	}
	if value, ok := configValueJSON(ev.GetOldValue()); ok {
		doc.OldValue = &value
	}
	if value, ok := configValueJSON(ev.GetNewValue()); ok {
		doc.NewValue = &value
	}
	return doc
}

// auditJSONTime renders an event time as RFC 3339 in UTC; a missing time is
// empty.
func auditJSONTime(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return ""
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

// auditJSONStream writes the streamed --json audit document as events arrive,
// so it holds no event list. The opening is written with the first event or at
// a clean end of an empty stream, each event follows separated by a comma, and
// the closing brackets and newline are written at a clean end.
type auditJSONStream struct {
	w       io.Writer
	started bool
	wrote   bool
}

func (s *auditJSONStream) event(ev *localpb.AuditEvent) error {
	if err := s.begin(); err != nil {
		return err
	}
	data, err := EncodeJSONValue(auditEventJSONOf(ev))
	if err != nil {
		return err
	}
	if s.wrote {
		if err := writeAll(s.w, []byte(",")); err != nil {
			return err
		}
	}
	if err := writeAll(s.w, data); err != nil {
		return err
	}
	s.wrote = true
	return nil
}

func (s *auditJSONStream) end() error {
	if err := s.begin(); err != nil {
		return err
	}
	return writeAll(s.w, []byte("]}\n"))
}

func (s *auditJSONStream) begin() error {
	if s.started {
		return nil
	}
	s.started = true
	return writeAll(s.w, []byte(`{"format":1,"events":[`))
}

// writeAll writes data and reports a write that does not consume all of it as
// io.ErrShortWrite, like WriteJSON.
func writeAll(w io.Writer, data []byte) error {
	n, err := w.Write(data)
	if err != nil {
		return err
	}
	if n < len(data) {
		return io.ErrShortWrite
	}
	return nil
}
