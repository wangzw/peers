package peers

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// SendResult is one recipient's result of SendTopic. To is the recipient's
// unique address.
type SendResult struct {
	// To is the recipient's unique address.
	To string
	// Err is nil when the send succeeded and otherwise the error that Send
	// returned for this recipient.
	Err error
}

// Send sends text to one agent address. It adds no timeout of its own; give
// the context one, at least 30 seconds to cover the Broker's send timeout. A
// Broker refusal comes back as *Error. While the agent is not registered it
// returns an error matching ErrNotRegistered. A context that has already ended
// returns the context's error and sends nothing; once the request is written, a
// call that ends without the Broker's answer matches ErrDeliveryUnknown
// because the message may already have been delivered.
func (a *Agent) Send(ctx context.Context, to, text string) error {
	at := time.Now().UTC()
	agentID, local, ok := a.registered()
	if !ok {
		err := notRegisteredSDKError()
		a.recordOutgoing(ctx, at, to, text, err)
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		err := fmt.Errorf("the send was not made: %w", ctxErr)
		a.recordOutgoing(ctx, at, to, text, err)
		return err
	}
	_, err := local.Send(ctx, &localpb.SendRequest{
		AgentId:   agentID,
		ToAddress: to,
		Message:   text,
	})
	err = sendError(ctx, err)
	a.recordOutgoing(ctx, at, to, text, err)
	return err
}

// SendTopic sends text to every agent visible to the sender in topic, one
// point-to-point send per recipient in listing order, and returns one result
// per recipient. It returns an error only when the topic name is empty, which
// it refuses locally with invalid_argument, or when the listing fails; in
// either case it sends nothing. It does not check a non-empty topic name
// locally: the Broker's listing decides which members are visible, so a topic
// the sender has not joined gives an empty result and no error. While the agent
// is not registered SendTopic returns an error matching ErrNotRegistered.
func (a *Agent) SendTopic(ctx context.Context, topic, text string) ([]SendResult, error) {
	agentID, local, ok := a.registered()
	if !ok {
		return nil, notRegisteredSDKError()
	}
	if topic == "" {
		return nil, newLocalError(CodeInvalidArgument, "the topic name must not be empty")
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, fmt.Errorf("the listing was not made: %w", ctxErr)
	}
	resp, err := local.ListAgents(ctx, &localpb.ListAgentsRequest{
		AgentId: agentID,
		Topic:   topic,
	})
	if err != nil {
		return nil, mapBrokerError(err)
	}
	var results []SendResult
	for _, entry := range resp.GetAgents() {
		to := entry.GetUniqueAddress()
		results = append(results, SendResult{To: to, Err: a.Send(ctx, to, text)})
	}
	return results, nil
}

// sendError maps the result of one Broker Send call: a Broker answer carrying
// an ErrorDetail becomes *Error, and a call that ended without the Broker's
// answer matches ErrDeliveryUnknown and wraps the cause.
func sendError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if e, _ := errorFromStream(err); e != nil {
		return e
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return &deliveryUnknownError{cause: ctxErr}
	}
	if st, ok := status.FromError(err); ok && st != nil {
		switch st.Code() {
		case codes.Unavailable, codes.Unknown, codes.DeadlineExceeded, codes.Canceled:
			return &deliveryUnknownError{cause: err}
		}
	}
	return err
}

// deliveryUnknownError reports a send that ended without the Broker's answer.
type deliveryUnknownError struct {
	cause error
}

func (e *deliveryUnknownError) Error() string {
	return "the send ended without the Broker's answer, so the message may already have been delivered: " + e.cause.Error()
}

func (e *deliveryUnknownError) Unwrap() error { return e.cause }

func (e *deliveryUnknownError) Is(target error) bool { return target == ErrDeliveryUnknown }
