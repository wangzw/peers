package chat

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/broker/localpb"
)

const (
	codeNotRegistered   = "not_registered"
	codeBrokerDegraded  = "broker_degraded"
	codeInvalidArgument = "invalid_argument"
	codeDeliveryUnknown = "delivery_unknown"

	noDefaultTopic = "this agent has no default topic; pass a topic name"
)

// runOperation performs op and returns its result, with the record a send
// appends.
func (s *session) runOperation(ctx context.Context, op operation) (opResult, *Record) {
	switch op.Kind {
	case opSend:
		return s.send(ctx, op)
	case opJoin:
		return s.join(ctx, op)
	case opLeave:
		return s.leave(ctx, op)
	case opListAgents:
		return s.listAgents(ctx, op)
	case opListTopics:
		return s.listTopics(ctx, op)
	}
	return opResult{ID: op.ID, Kind: op.Kind}, nil
}

// agent returns the current registration, its agent ID and local client, and
// whether the session holds a registration.
func (s *session) agent() (*adapter.Registration, string, localpb.LocalClient, bool) {
	s.regMu.Lock()
	reg := s.reg
	s.regMu.Unlock()
	if reg == nil {
		return nil, "", nil, false
	}
	id, ok := reg.AgentID()
	if !ok {
		return reg, "", nil, false
	}
	local := reg.Local()
	if local == nil {
		return reg, "", nil, false
	}
	return reg, id, local, true
}

func (s *session) send(ctx context.Context, op operation) (opResult, *Record) {
	at := time.Now().UTC().Truncate(time.Millisecond)
	_, id, local, ok := s.agent()
	if !ok {
		result := s.unregistered(op)
		return result, sendRecord(op, result, at)
	}
	cctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	_, err := local.Send(cctx, &localpb.SendRequest{
		AgentId:   id,
		ToAddress: op.To,
		Message:   op.Text,
	})
	if err == nil {
		return opResult{ID: op.ID, Kind: opSend, OK: true, To: op.To},
			&Record{At: at, Dir: DirOut, Peer: op.To, Text: op.Text, Result: ResultSent}
	}
	failure := classifySendError(err)
	result := opResult{
		ID:      op.ID,
		Kind:    opSend,
		To:      op.To,
		Code:    failure.code,
		Message: renderError(leadingFor(opSend, failure.code), failure.explanation, failure.code),
	}
	return result, sendRecord(op, result, at)
}

func (s *session) join(ctx context.Context, op operation) (opResult, *Record) {
	reg, _, _, ok := s.agent()
	if !ok {
		return s.unregistered(op), nil
	}
	names := []string{op.Topic}
	if op.Topic == "" {
		names = s.stored.DefaultTopics
		if len(names) == 0 {
			code := codeInvalidArgument
			return failedResult(op, code, renderError(leadingPhrase(opJoin), noDefaultTopic, code)), nil
		}
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var topics []string
	for _, name := range names {
		s.beginMembershipOp()
		joined, err := reg.Join(cctx, name, op.Public, op.Description)
		s.endMembershipOp()
		if err != nil {
			return s.operationFailed(op, err), nil
		}
		topics = joined
	}
	return opResult{ID: op.ID, Kind: opJoin, OK: true, Topics: topics}, nil
}

func (s *session) leave(ctx context.Context, op operation) (opResult, *Record) {
	reg, _, _, ok := s.agent()
	if !ok {
		return s.unregistered(op), nil
	}
	names := []string{op.Topic}
	if op.Topic == "" {
		names = s.stored.DefaultTopics
		if len(names) == 0 {
			code := codeInvalidArgument
			return failedResult(op, code, renderError(leadingPhrase(opLeave), noDefaultTopic, code)), nil
		}
		names = s.joinedDefaults(names)
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	topics := membershipNames(s.running.Session().Topics)
	for _, name := range names {
		s.beginMembershipOp()
		left, err := reg.Leave(cctx, name)
		s.endMembershipOp()
		if err != nil {
			return s.operationFailed(op, err), nil
		}
		topics = left
	}
	return opResult{ID: op.ID, Kind: opLeave, OK: true, Topics: topics}, nil
}

func (s *session) listAgents(ctx context.Context, op operation) (opResult, *Record) {
	_, id, local, ok := s.agent()
	if !ok {
		return s.unregistered(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	resp, err := local.ListAgents(cctx, &localpb.ListAgentsRequest{
		AgentId: id,
		Topic:   op.FilterTopic,
		Broker:  op.FilterBroker,
		Name:    op.FilterName,
	})
	if err != nil {
		return s.operationFailed(op, err), nil
	}
	out := opResult{ID: op.ID, Kind: opListAgents, OK: true, Self: resp.GetSelfAddress(), SelfUnique: resp.GetSelfUniqueAddress()}
	for _, a := range resp.GetAgents() {
		topics := a.GetSharedTopics()
		if topics == nil {
			topics = []string{}
		}
		out.Agents = append(out.Agents, agentInfo{
			Address:       a.GetAddress(),
			UniqueAddress: a.GetUniqueAddress(),
			SharedTopics:  topics,
			Status:        agentStatusName(a.GetStatus()),
			Account:       a.GetAccount(),
			PreviousName:  a.GetPreviousName(),
		})
	}
	return out, nil
}

func (s *session) listTopics(ctx context.Context, op operation) (opResult, *Record) {
	_, id, local, ok := s.agent()
	if !ok {
		return s.unregistered(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	resp, err := local.ListTopics(cctx, &localpb.ListTopicsRequest{AgentId: id})
	if err != nil {
		return s.operationFailed(op, err), nil
	}
	out := opResult{
		ID:     op.ID,
		Kind:   opListTopics,
		OK:     true,
		Joined: resp.GetJoinedTopics(),
	}
	for _, t := range resp.GetPublicTopics() {
		out.Public = append(out.Public, publicTopic{Name: t.GetName(), Description: t.GetDescription()})
	}
	return out, nil
}

// unregistered returns the failure of an operation that needs a registration
// while the session holds none.
func (s *session) unregistered(op operation) opResult {
	s.stateMu.Lock()
	st := s.state
	s.stateMu.Unlock()

	leading := leadingPhrase(op.Kind)
	if st.Phase == adapter.Waiting {
		code := codeBrokerDegraded
		return failedResult(op, code, renderError(leading, waitingReason(st), code))
	}
	reason := connectingReason(st)
	if reason == "" {
		reason = "connecting to the Broker"
	}
	code := codeNotRegistered
	return failedResult(op, code, renderError(leading, "the agent is not registered with the Broker: "+reason, code))
}

func (s *session) operationFailed(op operation, err error) opResult {
	code := errorCodeNameOf(err)
	return failedResult(op, code, renderError(leadingFor(op.Kind, code), errorExplanation(err), code))
}

// joinedDefaults keeps the default topics the session is in.
func (s *session) joinedDefaults(defaults []string) []string {
	current := make(map[string]bool)
	for _, t := range s.running.Session().Topics {
		current[t.Name] = true
	}
	out := make([]string, 0, len(defaults))
	for _, name := range defaults {
		if current[name] {
			out = append(out, name)
		}
	}
	return out
}

func membershipNames(topics []Topic) []string {
	out := make([]string, len(topics))
	for i, t := range topics {
		out[i] = t.Name
	}
	return out
}

func failedResult(op operation, code, message string) opResult {
	return opResult{ID: op.ID, Kind: op.Kind, Code: code, Message: message}
}

func sendRecord(op operation, result opResult, at time.Time) *Record {
	rec := &Record{At: at, Dir: DirOut, Peer: op.To, Text: op.Text}
	switch {
	case result.OK:
		rec.Result = ResultSent
	case result.Code == codeDeliveryUnknown:
		rec.Result = ResultUnknown
	default:
		rec.Result = ResultNotSent
	}
	if !result.OK {
		rec.Error = result.Message
	}
	return rec
}

type sendFailure struct {
	code        string
	explanation string
}

func classifySendError(err error) sendFailure {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return sendFailure{code: codeDeliveryUnknown, explanation: err.Error()}
	}
	if detail := errorDetail(err); detail != nil {
		return sendFailure{code: errorCodeName(detail.GetCode()), explanation: detail.GetMessage()}
	}
	if st, ok := status.FromError(err); ok && st != nil {
		switch st.Code() {
		case codes.DeadlineExceeded, codes.Canceled, codes.Unavailable, codes.Unknown:
			return sendFailure{code: codeDeliveryUnknown, explanation: st.Message()}
		}
		return sendFailure{code: grpcCodeName(st.Code()), explanation: st.Message()}
	}
	return sendFailure{explanation: err.Error()}
}

func leadingPhrase(kind opKind) string {
	switch kind {
	case opSend:
		return "Not sent"
	case opJoin:
		return "Join failed"
	case opLeave:
		return "Leave failed"
	case opListAgents:
		return "List agents failed"
	case opListTopics:
		return "List topics failed"
	}
	return "Operation failed"
}

func leadingFor(kind opKind, code string) string {
	if code == codeDeliveryUnknown {
		return "Delivery unknown"
	}
	return leadingPhrase(kind)
}

// renderError builds the text a person sees: the leading phrase, then the
// explanation unless it already begins with the phrase, then the code.
func renderError(leading, explanation, code string) string {
	if !strings.HasPrefix(explanation, leading) {
		explanation = leading + ": " + explanation
	}
	if code != "" {
		explanation += " (code: " + code + ")"
	}
	return explanation
}

func errorDetail(err error) *localpb.ErrorDetail {
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return nil
	}
	for _, d := range st.Details() {
		if detail, ok := d.(*localpb.ErrorDetail); ok {
			return detail
		}
	}
	return nil
}

func errorCodeName(code localpb.ErrorCode) string {
	return strings.ToLower(strings.TrimPrefix(code.String(), "ERROR_CODE_"))
}

func grpcCodeName(code codes.Code) string {
	name := code.String()
	var b strings.Builder
	for i, r := range name {
		if i > 0 && r >= 'A' && r <= 'Z' {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

func errorCodeNameOf(err error) string {
	if detail := errorDetail(err); detail != nil && detail.GetCode() != localpb.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return errorCodeName(detail.GetCode())
	}
	if st, ok := status.FromError(err); ok && st != nil {
		return grpcCodeName(st.Code())
	}
	return ""
}

func errorExplanation(err error) string {
	if detail := errorDetail(err); detail != nil && detail.GetMessage() != "" {
		return detail.GetMessage()
	}
	if st, ok := status.FromError(err); ok && st != nil {
		return st.Message()
	}
	return err.Error()
}

func agentStatusName(v localpb.AgentStatus) string {
	switch v {
	case localpb.AgentStatus_AGENT_STATUS_IDLE:
		return "idle"
	case localpb.AgentStatus_AGENT_STATUS_BUSY:
		return "busy"
	case localpb.AgentStatus_AGENT_STATUS_WAITING:
		return "waiting"
	case localpb.AgentStatus_AGENT_STATUS_SHELL:
		return "shell"
	default:
		return ""
	}
}
