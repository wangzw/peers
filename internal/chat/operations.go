package chat

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers"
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
func (s *Engine) runOperation(ctx context.Context, op Op) (Result, *Record) {
	switch op.Kind {
	case OpSend:
		return s.send(ctx, op)
	case OpJoin:
		return s.join(ctx, op)
	case OpLeave:
		return s.leave(ctx, op)
	case OpListAgents:
		return s.listAgents(ctx, op)
	case OpListTopics:
		return s.listTopics(ctx, op)
	case OpSendFile:
		return s.sendFile(ctx, op)
	case OpAcceptFile:
		return s.acceptFile(ctx, op)
	case OpDeclineFile:
		return s.declineFile(ctx, op)
	case OpCancelTransfer:
		return s.cancelTransfer(ctx, op)
	case OpListTransfers:
		return s.listTransfers(ctx, op)
	}
	return Result{ID: op.ID, Kind: op.Kind}, nil
}

// registration returns the current registration handle, or nil.
func (s *Engine) registration() *peers.Agent {
	s.regMu.Lock()
	reg := s.reg
	s.regMu.Unlock()
	return reg
}

func (s *Engine) send(ctx context.Context, op Op) (Result, *Record) {
	at := time.Now().UTC().Truncate(time.Millisecond)
	reg := s.registration()
	if reg == nil {
		result := s.notRegisteredResult(op)
		return result, sendRecord(op, result, at)
	}
	cctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	if err := reg.Send(cctx, op.To, op.Text); err != nil {
		code, message := s.sendFailure(err)
		result := Result{ID: op.ID, Kind: OpSend, To: op.To, Code: code, Message: message}
		return result, sendRecord(op, result, at)
	}
	result := Result{ID: op.ID, Kind: OpSend, OK: true, To: op.To}
	return result, sendRecord(op, result, at)
}

func (s *Engine) join(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	names := []string{op.Topic}
	if op.Topic == "" {
		names = s.stored.DefaultTopics
		if len(names) == 0 {
			code := codeInvalidArgument
			return failedResult(op, code, renderError(leadingPhrase(OpJoin), noDefaultTopic, code)), nil
		}
	}
	s.settleDefaultJoin(names...)
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var topics []string
	for _, name := range names {
		joined, err := reg.Join(cctx, peers.Topic{Name: name, Public: op.Public, Description: op.Description})
		if err != nil {
			return s.operationFailed(op, err), nil
		}
		topics = joined
	}
	return Result{ID: op.ID, Kind: OpJoin, OK: true, Topics: topics}, nil
}

func (s *Engine) leave(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var topics []string
	if op.Topic != "" {
		s.settleDefaultJoin(op.Topic)
		left, err := reg.Leave(cctx, op.Topic)
		if err != nil {
			return s.operationFailed(op, err), nil
		}
		topics = left
	} else {
		names := s.stored.DefaultTopics
		if len(names) == 0 {
			code := codeInvalidArgument
			return failedResult(op, code, renderError(leadingPhrase(OpLeave), noDefaultTopic, code)), nil
		}
		s.settleDefaultJoin(names...)
		left, err := reg.LeaveJoined(cctx, names)
		if err != nil {
			return s.operationFailed(op, err), nil
		}
		if s.afterLeaveJoined != nil {
			s.afterLeaveJoined()
		}
		topics = left
	}
	return Result{ID: op.ID, Kind: OpLeave, OK: true, Topics: topics}, nil
}

func (s *Engine) listAgents(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	list, err := reg.ListAgents(cctx, peers.AgentFilter{
		Topic:  op.FilterTopic,
		Broker: op.FilterBroker,
		Name:   op.FilterName,
	})
	if err != nil {
		return s.operationFailed(op, err), nil
	}
	out := Result{ID: op.ID, Kind: OpListAgents, OK: true, Self: list.Self, SelfUnique: list.SelfUnique}
	for _, a := range list.Agents {
		topics := a.SharedTopics
		if topics == nil {
			topics = []string{}
		}
		out.Agents = append(out.Agents, AgentInfo{
			Address:       a.Address,
			UniqueAddress: a.UniqueAddress,
			SharedTopics:  topics,
			Status:        statusName(a.Status),
			Account:       a.Account,
			PreviousName:  a.PreviousName,
		})
	}
	return out, nil
}

func (s *Engine) listTopics(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	list, err := reg.ListTopics(cctx)
	if err != nil {
		return s.operationFailed(op, err), nil
	}
	out := Result{
		ID:     op.ID,
		Kind:   OpListTopics,
		OK:     true,
		Joined: list.Joined,
	}
	for _, t := range list.Public {
		out.Public = append(out.Public, PublicTopic{Name: t.Name, Description: t.Description})
	}
	return out, nil
}

// sendFile offers a file and reports the offer the SDK started.
func (s *Engine) sendFile(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	offer, err := reg.SendFile(cctx, op.To, op.Path, peers.FileOptions{Note: op.Note})
	if err != nil {
		return s.operationFailed(op, err), nil
	}
	return Result{
		ID:       op.ID,
		Kind:     OpSendFile,
		OK:       true,
		OfferID:  offer.OfferID,
		Delivery: offer.Delivery,
		Size:     offer.Size,
		State:    offer.State.String(),
		Message:  fmt.Sprintf("Offered the file to %s; the offer id is %s.", op.To, offer.OfferID),
	}, nil
}

// acceptFile accepts one incoming offer into the receiving directory.
func (s *Engine) acceptFile(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	dir, err := reg.AcceptFile(cctx, op.OfferID)
	if err != nil {
		return s.operationFailed(op, err), nil
	}
	return Result{
		ID:        op.ID,
		Kind:      OpAcceptFile,
		OK:        true,
		OfferID:   op.OfferID,
		Directory: dir,
		Message:   fmt.Sprintf("Accepted offer %s; receiving into %s.", op.OfferID, dir),
	}, nil
}

// declineFile declines one incoming offer with its note.
func (s *Engine) declineFile(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	if err := reg.DeclineFile(cctx, op.OfferID, op.Note); err != nil {
		return s.operationFailed(op, err), nil
	}
	return Result{
		ID:      op.ID,
		Kind:    OpDeclineFile,
		OK:      true,
		OfferID: op.OfferID,
		Message: fmt.Sprintf("Declined offer %s.", op.OfferID),
	}, nil
}

// cancelTransfer cancels one transfer in either direction. A transfer that
// already ended is not reported as cancelled.
func (s *Engine) cancelTransfer(ctx context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	cctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	if err := reg.CancelTransfer(cctx, op.OfferID); err != nil {
		return s.operationFailed(op, err), nil
	}
	message := fmt.Sprintf("Cancelled transfer %s.", op.OfferID)
	if t, ok := findTransfer(reg.Transfers(), op.OfferID); ok && t.State != peers.TransferCancelled {
		message = fmt.Sprintf("Transfer %s is %s; nothing was cancelled.", op.OfferID, t.State.String())
	}
	return Result{
		ID:      op.ID,
		Kind:    OpCancelTransfer,
		OK:      true,
		OfferID: op.OfferID,
		Message: message,
	}, nil
}

// findTransfer returns the transfer with offerID, and false when the list does
// not hold it.
func findTransfer(list peers.TransferList, offerID string) (peers.Transfer, bool) {
	for _, t := range list.Incoming {
		if t.OfferID == offerID {
			return t, true
		}
	}
	for _, t := range list.Outgoing {
		if t.OfferID == offerID {
			return t, true
		}
	}
	return peers.Transfer{}, false
}

// listTransfers lists this session's incoming and outgoing transfers.
func (s *Engine) listTransfers(_ context.Context, op Op) (Result, *Record) {
	reg := s.registration()
	if reg == nil || !s.registeredNow() {
		return s.notRegisteredResult(op), nil
	}
	list := reg.Transfers()
	out := Result{ID: op.ID, Kind: OpListTransfers, OK: true}
	for _, t := range list.Incoming {
		out.Incoming = append(out.Incoming, transferInfo(t))
	}
	for _, t := range list.Outgoing {
		out.Outgoing = append(out.Outgoing, transferInfo(t))
	}
	return out, nil
}

// transferInfo converts one transfer to the listing's entry.
func transferInfo(t peers.Transfer) TransferInfo {
	return TransferInfo{
		OfferID:   t.OfferID,
		Peer:      t.Peer,
		Name:      t.Name,
		Size:      t.Size,
		Bytes:     t.Bytes,
		Delivery:  t.Delivery,
		SHA256:    t.SHA256,
		State:     t.State.String(),
		Reason:    t.Reason,
		LocalPath: t.LocalPath,
	}
}

// notRegisteredResult returns the failure of an operation that needs a
// registration while the session holds none.
func (s *Engine) notRegisteredResult(op Op) Result {
	code, explanation := s.notRegisteredParts()
	return failedResult(op, code, renderError(leadingPhrase(op.Kind), explanation, code))
}

// operationFailed classifies an operation's error. A local not-registered
// refusal keeps the not-registered reason text; any other error keeps its own
// code name and explanation, even when the registration has just been lost.
func (s *Engine) operationFailed(op Op, err error) Result {
	if errors.Is(err, peers.ErrNotRegistered) && !s.registeredNow() {
		return s.notRegisteredResult(op)
	}
	code := errorCodeNameOf(err)
	return failedResult(op, code, renderError(leadingFor(op.Kind, code), errorExplanation(err), code))
}

func failedResult(op Op, code, message string) Result {
	return Result{ID: op.ID, Kind: op.Kind, Code: code, Message: message}
}

func sendRecord(op Op, result Result, at time.Time) *Record {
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

// sendFailure returns the code and the text a send's result line shows for err.
func (s *Engine) sendFailure(err error) (string, string) {
	code, explanation := s.sendFailureParts(err)
	return code, renderError(leadingFor(OpSend, code), explanation, code)
}

// sendFailureParts classifies a send error into its code and explanation. A
// local not-registered refusal keeps the not-registered reason text, a send
// that ended without the Broker's answer is delivery unknown, and every other
// error keeps its code name and explanation.
func (s *Engine) sendFailureParts(err error) (code, explanation string) {
	if errors.Is(err, peers.ErrNotRegistered) && !s.registeredNow() {
		return s.notRegisteredParts()
	}
	if errors.Is(err, peers.ErrDeliveryUnknown) {
		return codeDeliveryUnknown, deliveryUnknownText(err)
	}
	return errorCodeNameOf(err), errorExplanation(err)
}

// notRegisteredParts returns the code and the explanation of an operation that
// needs a registration while the session holds none.
func (s *Engine) notRegisteredParts() (code, explanation string) {
	s.stateMu.Lock()
	st := s.state
	s.stateMu.Unlock()
	if st.Phase == peers.Waiting {
		return codeBrokerDegraded, waitingReason(st)
	}
	reason := connectingReason(st)
	if reason == "" {
		reason = "connecting to the Broker"
	}
	return codeNotRegistered, "the agent is not registered with the Broker: " + reason
}

// registeredNow reports whether the session holds a registration.
func (s *Engine) registeredNow() bool {
	s.regMu.Lock()
	reg := s.reg
	s.regMu.Unlock()
	return reg != nil && reg.State().Phase == peers.Registered
}

// deliveryUnknownText returns the explanation of a send that ended without the
// Broker's answer: the cause's message when it carries a gRPC status, and the
// cause's own text otherwise.
func deliveryUnknownText(err error) string {
	cause := errors.Unwrap(err)
	if cause == nil {
		cause = err
	}
	if st, ok := status.FromError(cause); ok && st != nil {
		return st.Message()
	}
	return cause.Error()
}

func leadingPhrase(kind OpKind) string {
	switch kind {
	case OpSend:
		return "Not sent"
	case OpJoin:
		return "Join failed"
	case OpLeave:
		return "Leave failed"
	case OpListAgents:
		return "List agents failed"
	case OpListTopics:
		return "List topics failed"
	case OpSendFile:
		return "Send file failed"
	case OpAcceptFile:
		return "Accept file failed"
	case OpDeclineFile:
		return "Decline file failed"
	case OpCancelTransfer:
		return "Cancel transfer failed"
	case OpListTransfers:
		return "List transfers failed"
	}
	return "Operation failed"
}

func leadingFor(kind OpKind, code string) string {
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

// errorCodeNameOf returns the name of err's code: a Broker error's code name,
// falling back to the gRPC status's name when the detail names no code, or the
// empty string.
func errorCodeNameOf(err error) string {
	var pe *peers.Error
	if errors.As(err, &pe) && pe.Code != peers.CodeUnspecified {
		return pe.Code.String()
	}
	if st, ok := status.FromError(err); ok && st != nil {
		return grpcCodeName(st.Code())
	}
	return ""
}

// errorExplanation returns the text explaining err: the Broker's message,
// falling back to the gRPC status's message when it carries none.
func errorExplanation(err error) string {
	var pe *peers.Error
	if errors.As(err, &pe) && pe.Message != "" {
		return pe.Message
	}
	if st, ok := status.FromError(err); ok && st != nil {
		return st.Message()
	}
	return err.Error()
}

func statusName(s peers.Status) string {
	switch s {
	case peers.StatusIdle:
		return "idle"
	case peers.StatusBusy:
		return "busy"
	case peers.StatusWaiting:
		return "waiting"
	case peers.StatusShell:
		return "shell"
	default:
		return ""
	}
}
