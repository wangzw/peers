package relayclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
)

// runRegistration runs one record's registration loop: it registers at once,
// keeps the registration with a Ping per keepalive interval, and after a lost
// registration or a failed attempt waits and tries again. It returns when the
// record stops, its context ends or the client closes.
func (c *Client) runRegistration(e config.RelayEntry, gen uint64, ctx context.Context) {
	for ctx.Err() == nil {
		leg, err := dialLeg(ctx, newLegSpec(e, c.rootCAs, c.settings.DialTimeout(), c.clock.AfterFunc))
		if err != nil {
			var ferr *Error
			if !errors.As(err, &ferr) {
				ferr = &Error{Reason: Unreachable, Relay: e.Address, Name: e.Name, Cause: err}
			}
			if !c.regRetry(ctx, e, gen, nil, ferr) {
				return
			}
			continue
		}
		registered, ferr := c.registerAttempt(ctx, e, gen, leg)
		if !registered {
			_ = leg.Close()
			if ferr == nil || !c.regRetry(ctx, e, gen, nil, ferr) {
				return
			}
			continue
		}
		if !c.registered(e.Name, gen, leg) {
			_ = leg.Close()
			return
		}
		ferr = c.keepRegistered(ctx, e, gen, leg)
		_ = leg.Close()
		if ctx.Err() != nil || ferr == nil {
			return
		}
		if !c.regRetry(ctx, e, gen, leg, ferr) {
			return
		}
	}
}

// registerAttempt sends the registration over leg and reports whether it was
// accepted. A nil error with false means the record stopped; a non-nil error
// is a retryable failure.
func (c *Client) registerAttempt(ctx context.Context, e config.RelayEntry, gen uint64, leg *leg) (bool, *Error) {
	exported, err := leg.exportKeyingMaterial()
	if err != nil {
		return false, leg.failure(Unreachable, err)
	}
	id, err := relayaddr.ID(e.Address, c.identity.Fingerprint())
	if err != nil {
		return false, leg.failure(Unreachable, err)
	}
	statement := relaypb.RegistrationStatement(exported, e.Address, id)
	hello := &relaypb.ClientHello{
		Request: &relaypb.ClientHello_Register{Register: &relaypb.Register{
			PublicKey:    c.identity.PublicKey(),
			RelayAddress: e.Address,
			RendezvousId: id,
			Signature:    c.identity.Sign(statement),
		}},
	}
	answer, err := leg.hello(ctx, hello)
	if err != nil {
		var ferr *Error
		if errors.As(err, &ferr) {
			return false, ferr
		}
		return false, leg.failure(Unreachable, err)
	}
	switch {
	case answer.GetRegistered() != nil:
		return true, nil
	case answer.GetRefused() != nil:
		return c.registerRefused(e, gen, leg, answer.GetRefused())
	default:
		return false, leg.failure(Unreachable, errUnexpected)
	}
}

// registerRefused applies a refusal of a registration. It reports false with a
// nil error when the refusal stops the record.
func (c *Client) registerRefused(e config.RelayEntry, gen uint64, leg *leg, refused *relaypb.Refused) (bool, *Error) {
	switch refused.GetReason() {
	case relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED:
		c.stop(e.Name, gen, StoppedKeyRejected)
		return false, nil
	case relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT:
		return false, &Error{
			Reason:     UserLimit,
			Relay:      e.Address,
			Name:       e.Name,
			RetryAfter: time.Duration(refused.GetRetryAfterMs()) * time.Millisecond,
		}
	case relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE:
		return false, &Error{Reason: CannotJoin, Relay: e.Address, Name: e.Name}
	default:
		c.logger.Debug("the relay refused a registration", "relay", e.Name, "reason", refused.GetReason().String())
		return false, leg.failure(Unreachable, errRefused)
	}
}

// regRetry records a registration failure and waits before the next attempt.
// It reports false when the record is no longer the one this loop runs for or
// the context ends.
func (c *Client) regRetry(ctx context.Context, e config.RelayEntry, gen uint64, leg io.Closer, f *Error) bool {
	n, ok := c.registrationFailed(e.Name, gen, leg, f)
	if !ok {
		return false
	}
	base := registrationBase(n, f, c.settings.ReconnectMin(), c.settings.ReconnectMax())
	return c.registrationWait(ctx, base+c.jitter(base/2))
}

// registrationWait waits d or until the context ends.
func (c *Client) registrationWait(ctx context.Context, d time.Duration) bool {
	fired := make(chan struct{}, 1)
	stop := c.clock.AfterFunc(d, func() { fired <- struct{}{} })
	defer stop()
	select {
	case <-fired:
		return true
	case <-ctx.Done():
		return false
	}
}

// regRead is one message or read error from a registered leg.
type regRead struct {
	msg *relaypb.ServerMessage
	err error
}

// keepRegistered keeps a registered leg alive and answers its messages until
// the leg is lost or the record stops. It returns nil when the record stopped
// and otherwise the failure that lost the leg.
func (c *Client) keepRegistered(ctx context.Context, e config.RelayEntry, gen uint64, leg *leg) *Error {
	results := make(chan regRead, 1)
	stopRead := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			msg := new(relaypb.ServerMessage)
			if err := leg.recv(msg); err != nil {
				select {
				case results <- regRead{err: err}:
				case <-stopRead:
				}
				return
			}
			select {
			case results <- regRead{msg: msg}:
			case <-stopRead:
				return
			}
		}
	}()

	ping := make(chan struct{}, 1)
	pingStop := c.clock.AfterFunc(c.settings.KeepaliveInterval(), func() { ping <- struct{}{} })
	var timeoutCh <-chan struct{}
	var pongStop func() bool
	var pongTimeout time.Duration

	defer func() {
		pingStop()
		if pongStop != nil {
			pongStop()
		}
		close(stopRead)
		_ = leg.Close()
		<-readerDone
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ping:
			pingStop = c.clock.AfterFunc(c.settings.KeepaliveInterval(), func() { ping <- struct{}{} })
			message := &relaypb.ClientMessage{Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}}}
			if err := leg.send(message); err != nil {
				return leg.failure(Unreachable, err)
			}
			if pongStop != nil {
				pongStop()
			}
			expired := make(chan struct{}, 1)
			timeoutCh = expired
			pongTimeout = c.settings.KeepaliveTimeout()
			pongStop = c.clock.AfterFunc(pongTimeout, func() { expired <- struct{}{} })
		case <-timeoutCh:
			return leg.failure(Unreachable, regPongTimeout(pongTimeout))
		case r := <-results:
			if r.err != nil {
				return leg.failure(Unreachable, r.err)
			}
			switch {
			case r.msg.GetPong() != nil:
				timeoutCh = nil
				if pongStop != nil {
					pongStop()
					pongStop = nil
				}
			case r.msg.GetJoinOffer() != nil:
				if c.joinOffer != nil {
					c.joinOffer(e, gen, ctx, r.msg.GetJoinOffer().GetJoinId())
				}
			case r.msg.GetSuperseded() != nil:
				if c.superseded(e.Name, gen, leg) {
					return nil
				}
			default:
				return leg.failure(Unreachable, errUnexpected)
			}
		}
	}
}

// regPongTimeout is the cause text of a missing keepalive answer.
func regPongTimeout(d time.Duration) error {
	return fmt.Errorf("no keepalive answer from the relay within %s", d)
}
