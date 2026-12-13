package linemode

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

const maxLineBytes = 8 << 20

const lineReadBufferBytes = 64 << 10

// lineMode is the line-mode front end: it reads one JSON object per line from
// its input and writes one JSON object per line to its output.
type lineMode struct {
	in   *bufio.Reader
	out  io.Writer
	name string
}

// New returns the line-mode front end reading from in and writing to out.
func New(in io.Reader, out io.Writer) Front {
	return newLineMode(in, out)
}

// newLineMode returns a line-mode front end reading from in and writing to out.
func newLineMode(in io.Reader, out io.Writer) *lineMode {
	return &lineMode{in: bufio.NewReaderSize(in, lineReadBufferBytes), out: out}
}

var _ chat.Events = (*lineMode)(nil)

// Front is the line-mode interface over a chat engine: the events it receives
// and the Serve and Close it offers the command entry.
type Front interface {
	chat.Events
	Serve(ctx context.Context, e *chat.Engine) error
	Close() error
}

// lineModeRunner is the part of a running session the input loop uses.
type lineModeRunner interface {
	Do(ctx context.Context, op chat.Op)
	Reject(id, op, code, message string)
}

// Started writes the session record.
func (l *lineMode) Started(name, id string, created bool) error {
	l.name = name
	return l.write(lineSessionRecord{
		Type:    "session",
		Format:  1,
		Name:    name,
		ID:      id,
		Created: created,
	})
}

// Replay writes the stored records in order, before the first state.
func (l *lineMode) Replay(recs []chat.Record, torn bool) error {
	if torn {
		if err := l.Warning(fmt.Sprintf(
			"the message record of chat session %q has an unreadable line that was skipped", l.name)); err != nil {
			return err
		}
	}
	for _, rec := range recs {
		if err := l.writeRecord(rec); err != nil {
			return err
		}
	}
	return nil
}

// State writes one registration state record.
func (l *lineMode) State(s chat.RunState) error {
	rec := lineStateRecord{Type: "state", Registered: s.Registered}
	if s.Registered {
		rec.Address = s.Address
	} else {
		rec.Reason = s.Reason
	}
	return l.write(rec)
}

// Message writes one message record and reports whether any byte was written.
func (l *lineMode) Message(from, text string, at time.Time) (bool, error) {
	return l.writeReporting(lineMessageRecord{
		Type: "message",
		From: from,
		Text: text,
		At:   at.UTC().Format(time.RFC3339),
	})
}

// Result writes one operation's result record.
func (l *lineMode) Result(r chat.Result) error {
	out := lineResultRecord{
		Type: "result",
		ID:   r.ID,
		Op:   lineOpKindName(r.Kind),
		OK:   r.OK,
	}
	if r.OK {
		data, err := lineResultData(r)
		if err != nil {
			return err
		}
		out.Data = data
	} else {
		out.Error = &lineResultError{Code: r.Code, Message: r.Message}
	}
	return l.write(out)
}

// Warning writes one warning record.
func (l *lineMode) Warning(text string) error {
	return l.write(lineWarningRecord{Type: "warning", Message: text})
}

// NoTopic writes the record stating that the session is in no topic and how
// to join one, with the stored default topics.
func (l *lineMode) NoTopic(defaults []string) error {
	message := "In no topic: no other agent can see this session; join one with the join operation and a topic name"
	if len(defaults) > 0 {
		message = "In no topic: no other agent can see this session; join one with the join operation and a topic name, or the default topic with a join without a name"
	}
	return l.write(lineNoTopicRecord{
		Type:          "no_topic",
		DefaultTopics: nonNilStrings(defaults),
		Message:       message,
	})
}

// Serve reads input and drives the engine until the run ends.
func (l *lineMode) Serve(ctx context.Context, e *chat.Engine) error {
	return l.readLoop(ctx, e)
}

// Close does nothing: line mode changes no terminal mode.
func (l *lineMode) Close() error {
	return nil
}

type lineRead struct {
	line    []byte
	tooLong bool
	err     error
}

func (l *lineMode) readLoop(ctx context.Context, s lineModeRunner) error {
	reads := make(chan lineRead, 1)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			line, tooLong, err := readLine(l.in)
			select {
			case reads <- lineRead{line: line, tooLong: tooLong, err: err}:
			case <-ctx.Done():
				return
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case res := <-reads:
			quit, err := l.handleLine(ctx, s, res)
			if err != nil {
				return err
			}
			if quit {
				return nil
			}
		}
	}
}

func (l *lineMode) handleLine(ctx context.Context, s lineModeRunner, res lineRead) (bool, error) {
	if res.err != nil && !errors.Is(res.err, io.EOF) {
		return false, res.err
	}
	atEOF := errors.Is(res.err, io.EOF)
	if res.tooLong {
		s.Reject("", "", "invalid_argument", "input line is longer than 8 MiB")
		return atEOF, nil
	}
	if atEOF && len(res.line) == 0 {
		return true, nil
	}
	cmd := parseLineModeInput(res.line)
	if cmd.problem != "" {
		s.Reject(cmd.op.ID, cmd.rawOp, "invalid_argument", cmd.problem)
		return atEOF, nil
	}
	if cmd.quit {
		return true, nil
	}
	s.Do(ctx, cmd.op)
	return atEOF, nil
}

type lineCommand struct {
	op      chat.Op
	rawOp   string
	problem string
	quit    bool
}

func parseLineModeInput(line []byte) lineCommand {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(line, &raw); err != nil || raw == nil {
		return lineCommand{problem: "input line is not a JSON object"}
	}
	cmd := lineCommand{}
	if v, ok := raw["id"]; ok {
		if err := json.Unmarshal(v, &cmd.op.ID); err != nil {
			return lineCommand{problem: "input line has a non-string id"}
		}
	}
	var opName string
	if v, ok := raw["op"]; ok {
		if err := json.Unmarshal(v, &opName); err != nil {
			return lineCommand{problem: "input line has a non-string op"}
		}
	}
	cmd.rawOp = opName
	switch opName {
	case "send":
		cmd.op.Kind = chat.OpSend
		if err := decodeLineStrings(raw, &cmd.op.To, "to"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Text, "text"); err != nil {
			cmd.problem = err.Error()
		}
	case "join":
		cmd.op.Kind = chat.OpJoin
		if err := decodeLineStrings(raw, &cmd.op.Topic, "name"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineBools(raw, &cmd.op.Public, "public"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Description, "description"); err != nil {
			cmd.problem = err.Error()
		}
	case "leave":
		cmd.op.Kind = chat.OpLeave
		if err := decodeLineStrings(raw, &cmd.op.Topic, "name"); err != nil {
			cmd.problem = err.Error()
		}
	case "list_agents":
		cmd.op.Kind = chat.OpListAgents
		if err := decodeLineStrings(raw, &cmd.op.FilterTopic, "topic"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.FilterBroker, "broker"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.FilterName, "name"); err != nil {
			cmd.problem = err.Error()
		}
	case "list_topics":
		cmd.op.Kind = chat.OpListTopics
	case "send_file":
		cmd.op.Kind = chat.OpSendFile
		if err := decodeLineStrings(raw, &cmd.op.To, "to"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Path, "path"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Note, "note"); err != nil {
			cmd.problem = err.Error()
		}
	case "accept_file":
		cmd.op.Kind = chat.OpAcceptFile
		if err := decodeLineStrings(raw, &cmd.op.OfferID, "offer_id"); err != nil {
			cmd.problem = err.Error()
		}
	case "decline_file":
		cmd.op.Kind = chat.OpDeclineFile
		if err := decodeLineStrings(raw, &cmd.op.OfferID, "offer_id"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Note, "note"); err != nil {
			cmd.problem = err.Error()
		}
	case "cancel_transfer":
		cmd.op.Kind = chat.OpCancelTransfer
		if err := decodeLineStrings(raw, &cmd.op.OfferID, "offer_id"); err != nil {
			cmd.problem = err.Error()
		}
	case "list_transfers":
		cmd.op.Kind = chat.OpListTransfers
	case "quit":
		cmd.quit = true
	default:
		if opName == "" {
			cmd.problem = "input line has no op"
		} else {
			cmd.problem = fmt.Sprintf("unknown operation %q", opName)
		}
	}
	return cmd
}

func decodeLineStrings(raw map[string]json.RawMessage, dst *string, key string) error {
	v, ok := raw[key]
	if !ok {
		return nil
	}
	if err := json.Unmarshal(v, dst); err != nil {
		return fmt.Errorf("field %q is not a string", key)
	}
	return nil
}

func decodeLineBools(raw map[string]json.RawMessage, dst *bool, key string) error {
	v, ok := raw[key]
	if !ok {
		return nil
	}
	if err := json.Unmarshal(v, dst); err != nil {
		return fmt.Errorf("field %q is not a boolean", key)
	}
	return nil
}

// readLine reads one newline-terminated line and reports whether it is longer
// than maxLineBytes. It never keeps more than maxLineBytes+1 bytes, so an
// arbitrarily long line is discarded as it is read; a line longer than the read
// buffer is assembled from successive full-buffer reads.
func readLine(r *bufio.Reader) ([]byte, bool, error) {
	var buf []byte
	tooLong := false
	for {
		chunk, err := r.ReadSlice('\n')
		if !tooLong {
			if len(buf)+len(chunk) > maxLineBytes+1 {
				tooLong = true
			} else {
				buf = append(buf, chunk...)
			}
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			if len(buf) == 0 && len(chunk) == 0 && !tooLong {
				return nil, false, err
			}
			buf = trimLineEnd(buf)
			if len(buf) > maxLineBytes {
				tooLong = true
			}
			return buf, tooLong, err
		}
		buf = trimLineEnd(buf)
		if len(buf) > maxLineBytes {
			tooLong = true
		}
		return buf, tooLong, nil
	}
}

func trimLineEnd(b []byte) []byte {
	if n := len(b); n > 0 && b[n-1] == '\n' {
		return b[:n-1]
	}
	return b
}

func (l *lineMode) write(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return l.writeRaw(b)
}

func (l *lineMode) writeRaw(b []byte) error {
	line := make([]byte, 0, len(b)+1)
	line = append(line, b...)
	line = append(line, '\n')
	if _, err := l.out.Write(line); err != nil {
		return err
	}
	return nil
}

func (l *lineMode) writeReporting(v any) (bool, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return false, err
	}
	b = append(b, '\n')
	n, err := l.out.Write(b)
	if err == nil && n < len(b) {
		err = io.ErrShortWrite
	}
	return n > 0, err
}

func (l *lineMode) writeRecord(rec chat.Record) error {
	b, err := rec.MarshalJSON()
	if err != nil {
		return err
	}
	if len(b) < 2 || b[0] != '{' || b[len(b)-1] != '}' {
		return errors.New("message record is not a JSON object")
	}
	line := make([]byte, 0, len(b)+16)
	line = append(line, `{"type":"record",`...)
	line = append(line, b[1:]...)
	return l.writeRaw(line)
}

func lineOpKindName(k chat.OpKind) string {
	switch k {
	case chat.OpSend:
		return "send"
	case chat.OpJoin:
		return "join"
	case chat.OpLeave:
		return "leave"
	case chat.OpListAgents:
		return "list_agents"
	case chat.OpListTopics:
		return "list_topics"
	case chat.OpSendFile:
		return "send_file"
	case chat.OpAcceptFile:
		return "accept_file"
	case chat.OpDeclineFile:
		return "decline_file"
	case chat.OpCancelTransfer:
		return "cancel_transfer"
	case chat.OpListTransfers:
		return "list_transfers"
	default:
		return ""
	}
}

func lineResultData(r chat.Result) (json.RawMessage, error) {
	var v any
	switch r.Kind {
	case chat.OpSend:
		v = lineSendData{To: r.To}
	case chat.OpJoin, chat.OpLeave:
		v = lineTopicsData{Topics: nonNilStrings(r.Topics)}
	case chat.OpListAgents:
		agents := make([]lineAgentData, len(r.Agents))
		for i, a := range r.Agents {
			agents[i] = lineAgentData{
				Address:       a.Address,
				UniqueAddress: a.UniqueAddress,
				SharedTopics:  nonNilStrings(a.SharedTopics),
				Status:        a.Status,
				Account:       a.Account,
				PreviousName:  a.PreviousName,
			}
		}
		v = lineAgentsData{Self: r.Self, SelfUniqueAddress: r.SelfUnique, Agents: agents}
	case chat.OpListTopics:
		public := make([]linePublicTopicData, len(r.Public))
		for i, p := range r.Public {
			public[i] = linePublicTopicData(p)
		}
		v = lineTopicListData{Joined: nonNilStrings(r.Joined), Public: public}
	case chat.OpSendFile:
		v = lineSendFileData{OfferID: r.OfferID, Delivery: r.Delivery, Size: r.Size, State: r.State, Result: r.Message}
	case chat.OpAcceptFile:
		v = lineAcceptFileData{OfferID: r.OfferID, Directory: r.Directory, Result: r.Message}
	case chat.OpDeclineFile, chat.OpCancelTransfer:
		v = lineFileResultData{Result: r.Message}
	case chat.OpListTransfers:
		v = lineTransferListData{
			Incoming:  lineTransfers(r.Incoming),
			Outgoing:  lineTransfers(r.Outgoing),
			Truncated: r.Truncated,
		}
	default:
		return nil, fmt.Errorf("unknown operation kind %d", r.Kind)
	}
	return json.Marshal(v)
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

// lineTransfers converts a transfer listing's entries. Every string from the
// other side is written as its QuoteUntrustedMax literal placed directly as
// the JSON value, so a decoder yields the original string; an empty one leaves
// its member out.
func lineTransfers(entries []chat.TransferInfo) []lineTransferData {
	out := make([]lineTransferData, len(entries))
	for i, t := range entries {
		out[i] = lineTransferData{
			OfferID:   t.OfferID,
			Peer:      quotedRaw(t.Peer),
			Name:      quotedRaw(t.Name),
			Size:      t.Size,
			Delivery:  t.Delivery,
			SHA256:    t.SHA256,
			State:     t.State,
			Bytes:     t.Bytes,
			Reason:    quotedRaw(t.Reason),
			LocalPath: t.LocalPath,
		}
	}
	return out
}

// quotedRaw returns s as the JSON string literal list_transfers uses for a
// string from the other side, and nil for an empty string.
func quotedRaw(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	return json.RawMessage(envelope.QuoteUntrustedMax(s, envelope.MaxNoticeFieldBytes))
}

type lineSessionRecord struct {
	Type    string `json:"type"`
	Format  int    `json:"format"`
	Name    string `json:"name"`
	ID      string `json:"id"`
	Created bool   `json:"created"`
}

type lineStateRecord struct {
	Type       string `json:"type"`
	Registered bool   `json:"registered"`
	Address    string `json:"address,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

type lineMessageRecord struct {
	Type string `json:"type"`
	From string `json:"from"`
	Text string `json:"text"`
	At   string `json:"at"`
}

type lineNoTopicRecord struct {
	Type          string   `json:"type"`
	DefaultTopics []string `json:"default_topics"`
	Message       string   `json:"message"`
}

type lineResultRecord struct {
	Type  string           `json:"type"`
	ID    string           `json:"id,omitempty"`
	Op    string           `json:"op"`
	OK    bool             `json:"ok"`
	Data  json.RawMessage  `json:"data,omitempty"`
	Error *lineResultError `json:"error,omitempty"`
}

type lineResultError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type lineWarningRecord struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

type lineSendData struct {
	To string `json:"to"`
}

type lineTopicsData struct {
	Topics []string `json:"topics"`
}

type lineAgentsData struct {
	Self string `json:"self_address"`
	// SelfUniqueAddress is the caller's unique address, which always routes.
	SelfUniqueAddress string          `json:"self_unique_address"`
	Agents            []lineAgentData `json:"agents"`
}

type lineAgentData struct {
	Address string `json:"address"`
	// UniqueAddress is the agent's unique address, which always routes.
	UniqueAddress string   `json:"unique_address"`
	SharedTopics  []string `json:"shared_topics"`
	Status        string   `json:"status,omitempty"`
	Account       string   `json:"account,omitempty"`
	PreviousName  string   `json:"previous_name,omitempty"`
}

type lineTopicListData struct {
	Joined []string              `json:"joined_topics"`
	Public []linePublicTopicData `json:"public_topics"`
}

type linePublicTopicData struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type lineSendFileData struct {
	OfferID  string `json:"offer_id"`
	Delivery string `json:"delivery"`
	Size     int64  `json:"size"`
	State    string `json:"state"`
	Result   string `json:"result"`
}

type lineAcceptFileData struct {
	OfferID   string `json:"offer_id"`
	Directory string `json:"directory"`
	Result    string `json:"result"`
}

type lineFileResultData struct {
	Result string `json:"result"`
}

type lineTransferListData struct {
	Incoming  []lineTransferData `json:"incoming"`
	Outgoing  []lineTransferData `json:"outgoing"`
	Truncated bool               `json:"truncated"`
}

type lineTransferData struct {
	OfferID   string          `json:"offer_id"`
	Peer      json.RawMessage `json:"peer,omitempty"`
	Name      json.RawMessage `json:"name,omitempty"`
	Size      int64           `json:"size"`
	Delivery  string          `json:"delivery"`
	SHA256    string          `json:"sha256"`
	State     string          `json:"state"`
	Bytes     int64           `json:"bytes"`
	Reason    json.RawMessage `json:"reason,omitempty"`
	LocalPath string          `json:"local_path,omitempty"`
}
