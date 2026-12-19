package peerstest

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// NextAgent waits for the next RegisterAgent stream whose first frame has
// arrived.
func (s *Server) NextAgent(ctx context.Context) (*AgentConn, error) {
	for {
		s.mu.Lock()
		if len(s.agentReady) > 0 {
			c := s.agentReady[0]
			s.agentReady = s.agentReady[1:]
			s.mu.Unlock()
			return c, nil
		}
		closed := s.closed
		notify := s.notify
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-closed:
			return nil, status.Error(codes.Unavailable, "peerstest: server stopped")
		case <-notify:
		}
	}
}

// AgentConn is one open RegisterAgent stream, controlled by the test.
type AgentConn struct {
	// First is the first frame the client sent, as received.
	First *localpb.AgentUp

	s      *Server
	stream localpb.Local_RegisterAgentServer
	connID uint64

	done   chan struct{}
	end    chan struct{}
	endOne sync.Once
	endErr error
	sendMu sync.Mutex

	// recvMu guards recvQueue, the frames the client sent after the first and
	// not yet taken by Recv; recvReady wakes a waiting Recv. The queue is
	// unbounded, so the reader never waits for Recv and records every session
	// report whether or not the test calls Recv.
	recvMu    sync.Mutex
	recvQueue []agentRecvResult
	recvReady chan struct{}

	// sessionMu guards sessionReports, the session reports the stream carried in
	// arrival order.
	sessionMu      sync.Mutex
	sessionReports []*localpb.SessionReport

	// reportMu guards reportWaiters, the waiters for each delivery's report.
	reportMu      sync.Mutex
	reportWaiters map[uint64][]chan struct{}
}

// reportWaiter registers a waiter for the delivery's report and returns a
// function that waits for it, or ctx ending. Registering before the delivery is
// written keeps a fast report from being missed.
func (c *AgentConn) reportWaiter(id uint64) func(context.Context) error {
	ch := make(chan struct{})
	c.reportMu.Lock()
	c.reportWaiters[id] = append(c.reportWaiters[id], ch)
	c.reportMu.Unlock()
	return func(ctx context.Context) error {
		select {
		case <-ch:
			return nil
		case <-ctx.Done():
			c.reportMu.Lock()
			list := c.reportWaiters[id]
			for i, w := range list {
				if w == ch {
					list = append(list[:i], list[i+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(c.reportWaiters, id)
			} else {
				c.reportWaiters[id] = list
			}
			c.reportMu.Unlock()
			return ctx.Err()
		}
	}
}

// signalReport wakes the waiters for one delivery's report.
func (c *AgentConn) signalReport(id uint64) {
	c.reportMu.Lock()
	for _, ch := range c.reportWaiters[id] {
		close(ch)
	}
	delete(c.reportWaiters, id)
	c.reportMu.Unlock()
}

type agentRecvResult struct {
	up  *localpb.AgentUp
	err error
}

// Send writes one downstream frame on the stream. It is safe for concurrent
// use and returns an error once the stream ended.
func (c *AgentConn) Send(ev *localpb.AgentDown) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	select {
	case <-c.done:
		return status.Error(codes.Unavailable, "peerstest: register agent stream ended")
	case <-c.end:
		return status.Error(codes.Unavailable, "peerstest: register agent stream ended")
	default:
	}
	return c.stream.Send(ev)
}

// Complete sends a registration_complete event with no unique address and the
// sender field SenderField(address, address).
func (c *AgentConn) Complete(agentID, address string, autoJoin bool) error {
	return c.CompleteWithSender(agentID, address, "", SenderField(address, address), autoJoin)
}

// CompleteWithSender sends a registration_complete event carrying every given
// member.
func (c *AgentConn) CompleteWithSender(agentID, address, uniqueAddress, senderField string, autoJoin bool) error {
	return c.complete(agentID, address, uniqueAddress, senderField, autoJoin, 0)
}

// CompleteWithScanInterval sends a registration_complete event like Complete,
// with the session scan interval interval. A zero interval leaves the field
// absent; any other value, negative included, is sent as given.
func (c *AgentConn) CompleteWithScanInterval(agentID, address string, autoJoin bool, interval time.Duration) error {
	return c.complete(agentID, address, "", SenderField(address, address), autoJoin, interval)
}

func (c *AgentConn) complete(agentID, address, uniqueAddress, senderField string, autoJoin bool, interval time.Duration) error {
	complete := &localpb.RegistrationComplete{
		AgentId:            agentID,
		AgentAddress:       address,
		AgentUniqueAddress: uniqueAddress,
		AgentSenderField:   senderField,
		AutoJoin:           autoJoin,
	}
	if interval != 0 {
		complete.SessionScanInterval = durationpb.New(interval)
	}
	return c.Send(&localpb.AgentDown{
		Event: &localpb.AgentDown_RegistrationComplete{
			RegistrationComplete: complete,
		},
	})
}

// NotRegistered sends a not_registered event carrying reason and detail.
func (c *AgentConn) NotRegistered(reason localpb.NotRegisteredReason, detail string) error {
	return c.Send(&localpb.AgentDown{
		Event: &localpb.AgentDown_NotRegistered{
			NotRegistered: &localpb.RegistrationProblem{Reason: reason, Detail: detail},
		},
	})
}

// Changed sends an agent_changed event.
func (c *AgentConn) Changed(ev *localpb.AgentChangedEvent) error {
	return c.Send(&localpb.AgentDown{
		Event: &localpb.AgentDown_AgentChanged{AgentChanged: ev},
	})
}

// Deliver sends a delivery event.
func (c *AgentConn) Deliver(d *localpb.Delivery) error {
	return c.Send(&localpb.AgentDown{
		Event: &localpb.AgentDown_Delivery{Delivery: d},
	})
}

// SendSessionValue sends a session_value event carrying v.
func (c *AgentConn) SendSessionValue(v *localpb.SessionValue) error {
	return c.Send(&localpb.AgentDown{
		Event: &localpb.AgentDown_SessionValue{SessionValue: v},
	})
}

// SessionReports returns, in order, a clone of each session report a
// Registration or session_report frame carried, memory included. Reports are
// recorded as they arrive, whether or not the test calls Recv; it is safe for
// concurrent use and answers after the stream ended.
func (c *AgentConn) SessionReports() []*localpb.SessionReport {
	c.sessionMu.Lock()
	defer c.sessionMu.Unlock()
	reports := make([]*localpb.SessionReport, len(c.sessionReports))
	for i, r := range c.sessionReports {
		reports[i] = proto.Clone(r).(*localpb.SessionReport)
	}
	return reports
}

func (c *AgentConn) recordSessionReport(r *localpb.SessionReport) {
	if r == nil {
		return
	}
	clone := proto.Clone(r).(*localpb.SessionReport)
	c.sessionMu.Lock()
	c.sessionReports = append(c.sessionReports, clone)
	c.sessionMu.Unlock()
}

// enqueueRecv queues one frame for Recv and wakes a waiting Recv.
func (c *AgentConn) enqueueRecv(r agentRecvResult) {
	c.recvMu.Lock()
	c.recvQueue = append(c.recvQueue, r)
	c.recvMu.Unlock()
	select {
	case c.recvReady <- struct{}{}:
	default:
	}
}

func (c *AgentConn) popRecv() (agentRecvResult, bool) {
	c.recvMu.Lock()
	defer c.recvMu.Unlock()
	if len(c.recvQueue) == 0 {
		return agentRecvResult{}, false
	}
	r := c.recvQueue[0]
	c.recvQueue[0] = agentRecvResult{}
	c.recvQueue = c.recvQueue[1:]
	return r, true
}

// Recv returns the next frame the client sent after the first; io.EOF once the
// client closed its sending side; an error when the stream ended or ctx ended.
func (c *AgentConn) Recv(ctx context.Context) (*localpb.AgentUp, error) {
	for {
		if r, ok := c.popRecv(); ok {
			return r.up, r.err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.recvReady:
		case <-c.done:
			// Return a frame the reader received before the stream ended.
			if r, ok := c.popRecv(); ok {
				return r.up, r.err
			}
			return nil, status.Error(codes.Unavailable, "peerstest: register agent stream ended")
		}
	}
}

// Refuse ends the stream with code and, when detail is not nil, exactly one
// ErrorDetail (as ErrorStatus builds it). It is safe to call more than once.
func (c *AgentConn) Refuse(code codes.Code, detail *localpb.ErrorDetail) {
	c.endOne.Do(func() {
		if detail != nil {
			c.endErr = ErrorStatus(code, detail)
		} else {
			c.endErr = status.Error(code, "peerstest: register agent stream refused")
		}
		close(c.end)
	})
}

// End ends the stream with codes.Unavailable and no ErrorDetail; safe to call
// more than once.
func (c *AgentConn) End() {
	c.endOne.Do(func() {
		c.endErr = status.Error(codes.Unavailable, "peerstest: server ended the register agent stream")
		close(c.end)
	})
}

// Done is closed when the stream ends for any reason, the client ending it
// included.
func (c *AgentConn) Done() <-chan struct{} { return c.done }

// ConnID identifies the client connection the stream arrived on; streams on one
// connection share it.
func (c *AgentConn) ConnID() uint64 { return c.connID }

type connIDKey struct{}

// connIDStats gives each accepted client connection a distinct identifier and
// puts it on the connection's context, which grpc-go derives every stream's
// context from.
type connIDStats struct {
	next atomic.Uint64
}

func (h *connIDStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (h *connIDStats) HandleRPC(context.Context, stats.RPCStats) {}

func (h *connIDStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return context.WithValue(ctx, connIDKey{}, h.next.Add(1))
}

func (h *connIDStats) HandleConn(context.Context, stats.ConnStats) {}

func connIDFromContext(ctx context.Context) uint64 {
	id, _ := ctx.Value(connIDKey{}).(uint64)
	return id
}

func (svc *service) RegisterAgent(stream localpb.Local_RegisterAgentServer) error {
	s := svc.s

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return status.Error(codes.Unavailable, "peerstest: server stopped")
	}
	s.regWG.Add(1)
	c := &AgentConn{
		s:             s,
		stream:        stream,
		connID:        connIDFromContext(stream.Context()),
		done:          make(chan struct{}),
		end:           make(chan struct{}),
		recvReady:     make(chan struct{}, 1),
		reportWaiters: make(map[uint64][]chan struct{}),
	}
	s.agentStreams[c] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.agentStreams, c)
		s.mu.Unlock()
		// Wait for an in-flight Send before closing Done. Send holds sendMu for
		// the whole write, and grpc-go forbids using a server stream after its
		// handler has returned.
		c.sendMu.Lock()
		close(c.done)
		c.sendMu.Unlock()
		s.regWG.Done()
	}()

	first := make(chan agentRecvResult, 1)
	go func() {
		up, err := stream.Recv()
		first <- agentRecvResult{up: up, err: err}
	}()

	select {
	case <-c.end:
		return c.endErr
	case <-stream.Context().Done():
		return status.Error(codes.Unavailable, "peerstest: client ended the register agent stream")
	case r := <-first:
		if r.err != nil {
			return nil
		}
		c.First = r.up
		if r.up != nil {
			if reg := r.up.GetRegistration(); reg != nil {
				c.recordSessionReport(reg.GetSession())
			}
		}
		s.record("RegisterAgent", r.up)
	}

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return status.Error(codes.Unavailable, "peerstest: server stopped")
	}
	s.agentReady = append(s.agentReady, c)
	s.mu.Unlock()
	s.signal()

	readerDone := make(chan error, 1)
	readerExited := make(chan struct{})
	go func() {
		defer close(readerExited)
		for {
			up, err := stream.Recv()
			if up != nil && up.GetDeliveryReport() != nil {
				c.signalReport(up.GetDeliveryReport().GetDeliveryId())
			}
			if up != nil {
				if reg := up.GetRegistration(); reg != nil {
					c.recordSessionReport(reg.GetSession())
				}
				c.recordSessionReport(up.GetSessionReport())
			}
			// Hand the frame to Recv first, so a frame read before the stream
			// ends is not dropped when done closes.
			c.enqueueRecv(agentRecvResult{up: up, err: err})
			if err != nil {
				readerDone <- err
				return
			}
		}
	}()

	select {
	case <-c.end:
		return c.endErr
	case <-stream.Context().Done():
		// Wait for the reader to hand on every frame it already read before the
		// stream ended, so Recv can still return them.
		<-readerExited
		return status.Error(codes.Unavailable, "peerstest: client ended the register agent stream")
	case err := <-readerDone:
		if err != nil && !errors.Is(err, io.EOF) {
			return status.Error(codes.Unavailable, "peerstest: register agent stream ended")
		}
	}

	// The client closed its sending side; the downstream stays open.
	select {
	case <-c.end:
		return c.endErr
	case <-stream.Context().Done():
		<-readerExited
		return status.Error(codes.Unavailable, "peerstest: client ended the register agent stream")
	}
}
