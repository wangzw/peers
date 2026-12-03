package relayclient

import (
	"context"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relay/relaypb"
)

// answerJoinOffer starts an accept leg when the record has a free slot and
// returns before the leg opens.
func (c *Client) answerJoinOffer(e config.RelayEntry, gen uint64, ctx context.Context, joinID []byte) {
	if !c.acceptBegin(e.Name, gen) {
		return
	}
	if !c.spawn(func() { c.runAcceptLeg(e, gen, ctx, joinID) }) {
		c.acceptEnd(e.Name, gen)
	}
}

func (c *Client) runAcceptLeg(e config.RelayEntry, gen uint64, ctx context.Context, joinID []byte) {
	defer c.acceptEnd(e.Name, gen)

	spec := newLegSpec(e, c.rootCAs, c.settings.DialTimeout(), c.clock.AfterFunc)
	l, err := dialLeg(ctx, spec)
	if err != nil {
		c.logAcceptFailure(e, err)
		return
	}
	hello := &relaypb.ClientHello{
		Request: &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: joinID}},
	}
	answer, err := l.hello(ctx, hello)
	if err != nil {
		c.logAcceptFailure(e, err)
		return
	}
	switch m := answer.GetMessage().(type) {
	case *relaypb.ServerMessage_Joined:
		if ctx.Err() != nil {
			_ = l.Close()
			return
		}
		c.onAccepted(l.joined())
	case *relaypb.ServerMessage_Refused:
		_ = l.Close()
		c.handleAcceptRefusal(e, gen, m.Refused)
	default:
		_ = l.Close()
		c.logAcceptFailure(e, &Error{Reason: Unreachable, Relay: e.Address, Name: e.Name, Cause: errUnexpected})
	}
}

func (c *Client) handleAcceptRefusal(e config.RelayEntry, gen uint64, refused *relaypb.Refused) {
	if refused.GetReason() == relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED {
		c.stop(e.Name, gen, StoppedKeyRejected)
		return
	}
	c.logger.Debug("accept leg refused", "relay", e.Name, "reason", refused.GetReason().String())
}

func (c *Client) logAcceptFailure(e config.RelayEntry, err error) {
	c.logger.Debug("accept leg failed", "relay", e.Name, "cause", err)
}
