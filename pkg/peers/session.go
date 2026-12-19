package peers

import (
	"fmt"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	maxSessionIDBytes = 256
	maxSessionPID     = 4294967295
)

const (
	sessionIDText            = "the session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	earlierSessionIDText     = "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	rememberedSessionIDText  = "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	sessionProcessText       = "the session report must give a positive process id and start time"
	sessionSameProcessText   = "every registration of this agent must report the same process"
	sessionWithTopicsText    = "an agent registered with its session takes its topics from the Broker; give it no topics to join"
	memoryWithoutSessionText = "an agent registered without its session takes no session memory"
	notSessionBoundText      = "this agent was registered without its session"
	sessionFailedPrefix      = "the session report could not be made: "
)

// SessionReport describes the process a session-bound agent runs for and the
// session that process runs now.
type SessionReport struct {
	// PID is the process the agent runs for.
	PID int
	// StartedAt is the process's start time.
	StartedAt time.Time
	// SessionID is the session the process runs now.
	SessionID string
	// ContinuedFrom is the id of an earlier session this session continues; it
	// may be any earlier session id the program chooses, and is empty when
	// none.
	ContinuedFrom string
	// DefaultTopics are the topics a session that starts new joins. The MCP
	// adapter sets it to the topics of its working directory; a program that
	// fills it is treated as an adapter with a working directory, and a
	// program leaves it empty.
	DefaultTopics []string
}

// SessionValue is the Broker's statement of a session key's name and topics.
type SessionValue struct {
	// SessionID is the session id of the session key the value belongs to.
	SessionID string
	// Name is the agent's name as the Broker recorded it.
	Name string
	// Topics is the agent's membership.
	Topics []Topic
	// UpdatedAt is when the topics last changed.
	UpdatedAt time.Time
}

// sessionProcess is an agent's process as the registration stream carries it.
type sessionProcess struct {
	pid         int
	startedAtMs int64
}

// checkSessionReport checks a report in the order of checks 1 to 5, then the
// process check when proc is non-nil; nil memory skips check 5.
func checkSessionReport(r SessionReport, memory *SessionValue, proc *sessionProcess) error {
	if !validSessionID(r.SessionID) {
		return newLocalError(CodeInvalidArgument, sessionIDText)
	}
	if r.ContinuedFrom != "" && !validSessionID(r.ContinuedFrom) {
		return newLocalError(CodeInvalidArgument, earlierSessionIDText)
	}
	if r.PID <= 0 || int64(r.PID) > maxSessionPID {
		return newLocalError(CodeInvalidArgument, sessionProcessText)
	}
	if r.StartedAt.IsZero() || r.StartedAt.UnixMilli() <= 0 {
		return newLocalError(CodeInvalidArgument, sessionProcessText)
	}
	if err := checkSessionMemory(memory); err != nil {
		return err
	}
	if proc != nil && sessionProcessOf(r) != *proc {
		return newLocalError(CodeInvalidArgument, sessionSameProcessText)
	}
	return nil
}

// checkSessionMemory applies check 5 alone.
func checkSessionMemory(v *SessionValue) error {
	if v == nil {
		return nil
	}
	if !validSessionID(v.SessionID) {
		return newLocalError(CodeInvalidArgument, rememberedSessionIDText)
	}
	return nil
}

// validSessionID reports whether s is 1 to 256 bytes of valid UTF-8 without a
// control or format character.
func validSessionID(s string) bool {
	if len(s) == 0 || len(s) > maxSessionIDBytes || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return false
		}
	}
	return true
}

func sessionProcessOf(r SessionReport) sessionProcess {
	return sessionProcess{pid: r.PID, startedAtMs: r.StartedAt.UnixMilli()}
}

// sessionCarriedIDs returns the report's session id and its continued-from id,
// normalized so that one equal to the session id is empty.
func sessionCarriedIDs(r SessionReport) (sessionID, continuedFrom string) {
	if r.ContinuedFrom == r.SessionID {
		return r.SessionID, ""
	}
	return r.SessionID, r.ContinuedFrom
}

func sessionReportProto(r SessionReport, memory *SessionValue) *localpb.SessionReport {
	sessionID, continuedFrom := sessionCarriedIDs(r)
	out := &localpb.SessionReport{
		Pid:           uint32(r.PID),
		StartedAtMs:   r.StartedAt.UnixMilli(),
		SessionId:     sessionID,
		ContinuedFrom: continuedFrom,
		DefaultTopics: append([]string(nil), r.DefaultTopics...),
	}
	if memory != nil {
		out.Memory = sessionValueProto(memory)
	}
	return out
}

func sessionValueProto(v *SessionValue) *localpb.SessionValue {
	if v == nil {
		return nil
	}
	out := &localpb.SessionValue{
		SessionId: v.SessionID,
		Name:      v.Name,
	}
	if !v.UpdatedAt.IsZero() {
		out.UpdatedAtMs = v.UpdatedAt.UnixMilli()
	}
	if len(v.Topics) > 0 {
		out.Topics = make([]*localpb.SessionTopic, len(v.Topics))
		for i, t := range v.Topics {
			out.Topics[i] = &localpb.SessionTopic{
				Name:        t.Name,
				IsPublic:    t.Public,
				Description: t.Description,
			}
		}
	}
	return out
}

func sessionValueFromProto(m *localpb.SessionValue) SessionValue {
	if m == nil {
		return SessionValue{}
	}
	out := SessionValue{
		SessionID: m.GetSessionId(),
		Name:      m.GetName(),
		UpdatedAt: time.UnixMilli(m.GetUpdatedAtMs()).UTC(),
	}
	if len(m.GetTopics()) > 0 {
		out.Topics = make([]Topic, len(m.GetTopics()))
		for i, t := range m.GetTopics() {
			out.Topics[i] = Topic{
				Name:        t.GetName(),
				Public:      t.GetIsPublic(),
				Description: t.GetDescription(),
			}
		}
	}
	return out
}

func cloneSessionValue(v SessionValue) SessionValue {
	v.Topics = append([]Topic(nil), v.Topics...)
	return v
}

func scanIntervalFromProto(d *durationpb.Duration) time.Duration {
	if d == nil || !d.IsValid() {
		return 0
	}
	if v := d.AsDuration(); v > 0 {
		return v
	}
	return 0
}

func errSessionWithTopics() *Error {
	return newLocalError(CodeInvalidArgument, sessionWithTopicsText)
}

func errMemoryWithoutSession() *Error {
	return newLocalError(CodeInvalidArgument, memoryWithoutSessionText)
}

func errSessionFailed(recovered any) *Error {
	return newLocalError(CodeInvalidArgument, sessionFailedPrefix+fmt.Sprint(recovered))
}

func errNotSessionBound() *Error {
	return newLocalError(CodeInvalidArgument, notSessionBoundText)
}
