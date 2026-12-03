package mcpserver

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
)

// loopConnector is the part of localclient.Connector the connection loop uses;
// tests run the loop on a fake of it.
type loopConnector interface {
	Connect(ctx context.Context) (*localclient.Conn, error)
	Lost(ctx context.Context) *localclient.Unavailable
	WaitMismatchEnd(ctx context.Context)
}

var _ loopConnector = (*localclient.Connector)(nil)

type loopDeps struct {
	connector loopConnector
	register  func(ctx context.Context, c localpb.LocalClient, first *localpb.RegisterRequest,
		st *statusStore, onComplete completeFunc, log *slog.Logger) error
	first      *localpb.RegisterRequest
	st         *statusStore
	onComplete completeFunc
	after      func(time.Duration) <-chan time.Time
	log        *slog.Logger
}

// ConnBackoffCap is the longest wait between reconnection attempts to a known
// socket; end-to-end tests derive their wait bounds from it.
const ConnBackoffCap = 5 * time.Second

// loopConnBackoff paces reconnection attempts after a failed Connect. Only a
// registration completion resets it; a successful Connect must not, or a Broker
// that fails every Register stream would retry at the initial interval forever
// without backing off.
type loopConnBackoff struct {
	mu   sync.Mutex
	wait time.Duration
}

func (b *loopConnBackoff) next() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.wait == 0:
		b.wait = 250 * time.Millisecond
	case b.wait < ConnBackoffCap:
		b.wait *= 2
		if b.wait > ConnBackoffCap {
			b.wait = ConnBackoffCap
		}
	}
	return b.wait
}

func (b *loopConnBackoff) reset() {
	b.mu.Lock()
	b.wait = 0
	b.mu.Unlock()
}

// runLoop connects to the Connector's Broker and never starts one; every
// iteration recovers from a panic so no Broker-side failure ends the process.
func runLoop(ctx context.Context, d loopDeps) {
	conn := &loopConnBackoff{}
	if d.onComplete != nil {
		complete := d.onComplete
		d.onComplete = func(ctx context.Context, c localpb.LocalClient, agentID string, autoJoin bool) {
			conn.reset()
			complete(ctx, c, agentID, autoJoin)
		}
	}
	for ctx.Err() == nil {
		if loopOnce(ctx, d, conn) {
			return
		}
	}
}

func loopOnce(ctx context.Context, d loopDeps, conn *loopConnBackoff) (stop bool) {
	defer func() {
		if r := recover(); r != nil {
			if d.log != nil {
				d.log.Error("mcpserver: recovered from a panic in the connection loop", "panic", r)
			}
			stop = !loopWait(ctx, d.after, conn.next())
		}
	}()

	c, err := d.connector.Connect(ctx)
	if err != nil {
		var u *localclient.Unavailable
		if !errors.As(err, &u) {
			if ctx.Err() != nil {
				return true
			}
			u = &localclient.Unavailable{Phase: localclient.PhaseUnavailable, Detail: err.Error()}
		}
		loopSetUnavailable(d.st, u)
		if u.Phase == localclient.PhaseVersionMismatch {
			// The Broker keeps the connection open on a version mismatch, so wait
			// for it to leave READY before the backoff wait starts.
			d.connector.WaitMismatchEnd(ctx)
			if ctx.Err() != nil {
				return true
			}
		}
		return !loopWait(ctx, d.after, conn.next())
	}

	d.st.Update(func(s *Status) {
		s.Phase = PhaseConnected
		s.Detail = ""
		s.Remedy = ""
		s.Client = c.Client
		s.Conn = c.CC
		s.RejectCode = localpb.ErrorCode_ERROR_CODE_UNSPECIFIED
		s.System = c.Target.Kind == localclient.KindSystem
	})

	regErr := d.register(ctx, c.Client, d.first, d.st, d.onComplete, d.log)
	_ = c.CC.Close()
	if ctx.Err() != nil {
		return true
	}
	if detail := errorDetail(regErr); detail != nil {
		// A Broker error detail reaches the model unchanged; it must not be
		// reported as no Broker.
		loopSetRejected(d.st, rejectedStatus(detail))
	} else {
		loopSetUnavailable(d.st, d.connector.Lost(ctx))
	}
	return !loopWait(ctx, d.after, conn.next())
}

func loopSetUnavailable(st *statusStore, u *localclient.Unavailable) {
	switch u.Phase {
	case localclient.PhaseNoBroker:
		loopSetStatus(st, PhaseNoBroker, u.Detail, u.Remedy, nil)
	case localclient.PhaseRejected:
		st.Update(func(s *Status) {
			s.Phase = PhaseBrokerRejected
			s.Detail = u.Detail
			s.Remedy = u.Remedy
			s.Client = nil
			s.Conn = nil
			s.RejectCode = localpb.ErrorCode_ERROR_CODE_INTERNAL
		})
	case localclient.PhaseVersionMismatch:
		loopSetStatus(st, PhaseVersionMismatch, u.Detail, u.Remedy, nil)
	default:
		loopSetStatus(st, PhaseUnavailable, u.Detail, u.Remedy, nil)
	}
}

type brokerRejection struct {
	detail string
	code   localpb.ErrorCode
}

func rejectedStatus(d *localpb.ErrorDetail) brokerRejection {
	return brokerRejection{detail: d.GetMessage(), code: d.GetCode()}
}

func loopSetStatus(st *statusStore, phase Phase, detail, remedy string, client localpb.LocalClient) {
	st.Update(func(s *Status) {
		s.Phase = phase
		s.Detail = detail
		s.Remedy = remedy
		s.Client = client
		s.Conn = nil
		s.RejectCode = localpb.ErrorCode_ERROR_CODE_UNSPECIFIED
	})
}

func loopSetRejected(st *statusStore, r brokerRejection) {
	st.Update(func(s *Status) {
		s.Phase = PhaseBrokerRejected
		s.Detail = r.detail
		s.Remedy = ""
		s.Client = nil
		s.Conn = nil
		s.RejectCode = r.code
	})
}

func loopWait(ctx context.Context, after func(time.Duration) <-chan time.Time, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	if after == nil {
		after = time.After
	}
	select {
	case <-ctx.Done():
		return false
	case <-after(d):
		return true
	}
}
