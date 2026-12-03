package relayclient

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
)

// Dial asks the relay at relay (canonical host:port) to join this side to the
// Broker registered under id, and returns the joined connection or an *Error.
// It does not retry. The caller's context and Close abort a dial still being
// opened; a connection already returned is not closed by Close.
func (c *Client) Dial(ctx context.Context, relay, id string) (net.Conn, error) {
	entry, gen, targetErr := c.dialTarget(relay)
	if targetErr != nil {
		return nil, targetErr
	}

	dctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	l, err := dialLeg(dctx, newLegSpec(entry, c.rootCAs, c.settings.DialTimeout(), c.clock.AfterFunc))
	if err != nil {
		c.dialFailed(entry.Name, gen, dialFailure(err))
		return nil, err
	}

	hello := &relaypb.ClientHello{
		Request: &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: id}},
	}
	msg, err := l.hello(dctx, hello)
	if err != nil {
		c.dialFailed(entry.Name, gen, dialFailure(err))
		return nil, err
	}
	switch {
	case msg.GetJoined() != nil:
		c.dialSucceeded(entry.Name, gen)
		return l.joined(), nil
	case msg.GetRefused() != nil:
		_ = l.Close()
		return c.refusedDial(entry, gen, msg.GetRefused())
	default:
		_ = l.Close()
		err := &Error{Reason: Unreachable, Relay: entry.Address, Name: entry.Name, Cause: errUnexpected}
		c.dialFailed(entry.Name, gen, err)
		return nil, err
	}
}

// dialFailure returns err as an *Error, or wraps it as Unreachable when it is
// not one.
func dialFailure(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return &Error{Reason: Unreachable, Cause: err}
}

func (c *Client) refusedDial(e config.RelayEntry, gen uint64, refused *relaypb.Refused) (net.Conn, error) {
	retryAfter := time.Duration(refused.GetRetryAfterMs()) * time.Millisecond
	var err *Error
	switch reason := refused.GetReason(); reason {
	case relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED:
		c.stop(e.Name, gen, StoppedKeyRejected)
		return nil, &Error{Reason: KeyRejected, Relay: e.Address, Name: e.Name}
	case relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT:
		err = &Error{Reason: UserLimit, Relay: e.Address, Name: e.Name, RetryAfter: retryAfter}
	case relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE:
		err = &Error{Reason: CannotJoin, Relay: e.Address, Name: e.Name}
	case relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED:
		err = &Error{Reason: TargetNotRegistered, Relay: e.Address, Name: e.Name}
	default:
		c.logger.Debug("relay refused a dial", "relay", e.Name, "reason", reason.String())
		err = &Error{Reason: Unreachable, Relay: e.Address, Name: e.Name, Cause: errRefused}
	}
	c.dialFailed(e.Name, gen, err)
	return nil, err
}
