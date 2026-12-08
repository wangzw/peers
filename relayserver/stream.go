package relayserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// streamDataLimit bounds one event's JSON data.
const streamDataLimit = 4 << 10

// errStreamDataTooBig reports an event whose data exceeds the wire bound.
var errStreamDataTooBig = errors.New("relayserver: stream event data is over 4 KiB")

// writeRegistered writes the stream headers and the first event.
func (s *Server) writeRegistered(c *reqContext, reg *registration, writeTimeout time.Duration) error {
	if err := registeredWriteTestHook(); err != nil {
		return err
	}
	header := c.w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-store")
	header.Set("X-Accel-Buffering", "no")
	c.w.WriteHeader(http.StatusOK)
	return s.writeSSE(c.w, relayproto.EventRegistered, relayproto.Registered{
		RegistrationID:        reg.id,
		RendezvousID:          reg.rendezvousID,
		Address:               s.config().Address,
		HeartbeatIntervalMS:   reg.heartbeat.Milliseconds(),
		RegistrationTimeoutMS: reg.timeout.Milliseconds(),
	}, writeTimeout)
}

// writeSSE writes one Server-Sent Events event and flushes it.
func (s *Server) writeSSE(w http.ResponseWriter, name string, data any, writeTimeout time.Duration) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if len(payload) > streamDataLimit {
		return errStreamDataTooBig
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(writeTimeout))
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, payload); err != nil {
		return err
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	return nil
}

// runRegistration serves one registration stream until the registration ends.
// Its heartbeat and timeout timers are already armed, so a stream the client
// sends right after registered finds them.
func (s *Server) runRegistration(c *reqContext, reg *registration, heartbeat, timeout Timer) {
	reason := regStreamClosed
	session, running := s.sessions.enter(func() {
		_ = http.NewResponseController(c.w).SetWriteDeadline(time.Now())
	})
	if running {
		defer s.sessions.leave(session)
	}
	defer func() {
		heartbeat.Stop()
		timeout.Stop()
		s.stopRegistration(reg, reason)
	}()
	if !running {
		// Shutdown may begin after the client read registered and before the
		// stream entered. The client must still receive closing before EOF.
		_ = s.writeSSE(c.w, relayproto.EventClosing, relayproto.Closing{Reason: relayproto.ReasonRelayStopping}, s.config().StreamWriteTimeout)
		reason = regRelayStopping
		return
	}

	for {
		select {
		case <-s.stopCh:
			_ = s.writeSSE(c.w, relayproto.EventClosing, relayproto.Closing{Reason: relayproto.ReasonRelayStopping}, s.config().StreamWriteTimeout)
			reason = regRelayStopping
			return
		case <-c.r.Context().Done():
			reason = regStreamClosed
			return
		case <-reg.done:
			return
		case <-reg.keepalive:
			timeout.Stop()
			timeout = s.clock.NewTimer(reg.timeout)
		case ev := <-reg.queue:
			if ev.dial != nil {
				s.ledger.mu.Lock()
				if ev.dial.done {
					// The dial ended before its event was written, so the
					// target must not receive it and it must not count as
					// notified.
					s.releaseDialCountLocked(reg, ev.dial)
					s.ledger.mu.Unlock()
					continue
				}
				// Marked before the write, so a stop from another goroutine
				// cannot take the dial as unnotified while it is being sent.
				ev.dial.notified = true
				s.ledger.mu.Unlock()
			}
			if err := s.writeSSE(c.w, ev.name, ev.data, s.config().StreamWriteTimeout); err != nil {
				reason = regWriteTimeout
				return
			}
			if ev.closes {
				reason = ev.reason
				return
			}
		case <-heartbeat.C():
			if err := s.writeSSE(c.w, relayproto.EventHeartbeat, relayproto.Heartbeat{Time: s.clock.Now().UTC()}, s.config().StreamWriteTimeout); err != nil {
				reason = regWriteTimeout
				return
			}
			heartbeat = s.clock.NewTimer(reg.heartbeat)
		case <-timeout.C():
			reason = regKeepaliveTimeout
			return
		}
	}
}
