package chat

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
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

// newLineMode returns a line-mode front end reading from in and writing to out.
func newLineMode(in io.Reader, out io.Writer) *lineMode {
	return &lineMode{in: bufio.NewReaderSize(in, lineReadBufferBytes), out: out}
}

var _ frontend = (*lineMode)(nil)

// lineModeRunner is the part of a running session the input loop uses.
type lineModeRunner interface {
	do(ctx context.Context, op operation)
	reject(id, op, code, message string)
}

func (l *lineMode) started(name, id string, created bool) error {
	l.name = name
	return l.write(lineSessionRecord{
		Type:    "session",
		Format:  1,
		Name:    name,
		ID:      id,
		Created: created,
	})
}

func (l *lineMode) replay(recs []Record, torn bool) error {
	if torn {
		if err := l.warning(fmt.Sprintf(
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

func (l *lineMode) state(s runState) error {
	rec := lineStateRecord{Type: "state", Registered: s.Registered}
	if s.Registered {
		rec.Address = s.Address
	} else {
		rec.Reason = s.Reason
	}
	return l.write(rec)
}

func (l *lineMode) message(from, text string, at time.Time) (bool, error) {
	return l.writeReporting(lineMessageRecord{
		Type: "message",
		From: from,
		Text: text,
		At:   at.UTC().Format(time.RFC3339),
	})
}

func (l *lineMode) result(r opResult) error {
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

func (l *lineMode) warning(text string) error {
	return l.write(lineWarningRecord{Type: "warning", Message: text})
}

// noTopic writes the record stating that the session is in no topic and how
// to join one, with the stored default topics.
func (l *lineMode) noTopic(defaults []string) error {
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

func (l *lineMode) serve(ctx context.Context, s *session) error {
	return l.readLoop(ctx, s)
}

func (l *lineMode) close() error {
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
		s.reject("", "", "invalid_argument", "input line is longer than 8 MiB")
		return atEOF, nil
	}
	if atEOF && len(res.line) == 0 {
		return true, nil
	}
	cmd := parseLineModeInput(res.line)
	if cmd.problem != "" {
		s.reject(cmd.op.ID, cmd.rawOp, "invalid_argument", cmd.problem)
		return atEOF, nil
	}
	if cmd.quit {
		return true, nil
	}
	s.do(ctx, cmd.op)
	return atEOF, nil
}

type lineCommand struct {
	op      operation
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
		cmd.op.Kind = opSend
		if err := decodeLineStrings(raw, &cmd.op.To, "to"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Text, "text"); err != nil {
			cmd.problem = err.Error()
		}
	case "join":
		cmd.op.Kind = opJoin
		if err := decodeLineStrings(raw, &cmd.op.Topic, "name"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineBools(raw, &cmd.op.Public, "public"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.Description, "description"); err != nil {
			cmd.problem = err.Error()
		}
	case "leave":
		cmd.op.Kind = opLeave
		if err := decodeLineStrings(raw, &cmd.op.Topic, "name"); err != nil {
			cmd.problem = err.Error()
		}
	case "list_agents":
		cmd.op.Kind = opListAgents
		if err := decodeLineStrings(raw, &cmd.op.FilterTopic, "topic"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.FilterBroker, "broker"); err != nil {
			cmd.problem = err.Error()
		} else if err := decodeLineStrings(raw, &cmd.op.FilterName, "name"); err != nil {
			cmd.problem = err.Error()
		}
	case "list_topics":
		cmd.op.Kind = opListTopics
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

func (l *lineMode) writeRecord(rec Record) error {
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

func lineOpKindName(k opKind) string {
	switch k {
	case opSend:
		return "send"
	case opJoin:
		return "join"
	case opLeave:
		return "leave"
	case opListAgents:
		return "list_agents"
	case opListTopics:
		return "list_topics"
	default:
		return ""
	}
}

func lineResultData(r opResult) (json.RawMessage, error) {
	var v any
	switch r.Kind {
	case opSend:
		v = lineSendData{To: r.To}
	case opJoin, opLeave:
		v = lineTopicsData{Topics: nonNilStrings(r.Topics)}
	case opListAgents:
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
	case opListTopics:
		public := make([]linePublicTopicData, len(r.Public))
		for i, p := range r.Public {
			public[i] = linePublicTopicData(p)
		}
		v = lineTopicListData{Joined: nonNilStrings(r.Joined), Public: public}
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
