package relayclient

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// streamLineLimit is the longest line a registration stream may carry.
const streamLineLimit = 8 << 10

// eventDataLimit is the longest data value a registration event may carry.
const eventDataLimit = 4 << 10

// sseStream reads Server-Sent Events from a registration stream.
type sseStream struct {
	sc *bufio.Scanner
}

// newSSEStream returns a reader over body that rejects a line over the limit.
func newSSEStream(body io.Reader) *sseStream {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 4096), streamLineLimit)
	return &sseStream{sc: sc}
}

// nextEvent returns the next event's name and data, or an error.
func (s *sseStream) nextEvent() (name, data string, err error) {
	haveEvent := false
	for s.sc.Scan() {
		line := s.sc.Text()
		if strings.HasPrefix(line, ":") {
			// A comment line.
			continue
		}
		switch {
		case line == "":
			if haveEvent {
				return name, data, nil
			}
		case strings.HasPrefix(line, "event:"):
			name = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			haveEvent = true
		case strings.HasPrefix(line, "data:"):
			data = strings.TrimPrefix(line, "data:")
			data = strings.TrimPrefix(data, " ")
		}
	}
	if err := s.sc.Err(); err != nil {
		return "", "", err
	}
	return "", "", io.EOF
}

// readStream reads events until the stream ends, signalling the loss or the
// halt on lost. token names the registration this stream carries; a superseded
// or key_invalid event on a stream the record no longer uses is ignored
// (REQ-relay-050).
func (r *record) readStream(ctx context.Context, sse *sseStream, token uint64, lost chan<- *Error) {
	for {
		if ctx.Err() != nil {
			return
		}
		name, data, err := sse.nextEvent()
		if err != nil {
			signalLost(lost, streamReadError(r.entry, err))
			return
		}
		if len(data) > eventDataLimit {
			signalLost(lost, protocolError(r.entry, "data"))
			return
		}
		ev, derr := relayproto.DecodeEvent(name, []byte(data))
		if derr != nil {
			if errors.Is(derr, relayproto.ErrUnknownEvent) {
				continue
			}
			signalLost(lost, protocolError(r.entry, fieldOf(derr)))
			return
		}
		r.mu.Lock()
		r.lastEvent = r.client.clock.Now()
		r.mu.Unlock()
		select {
		case r.eventCh <- struct{}{}:
		default:
		}
		switch e := ev.(type) {
		case relayproto.Heartbeat:
		case relayproto.Dial:
			if r.isCurrentStream(token) {
				r.onDial(e)
			}
		case relayproto.DialCancelled:
			if r.isCurrentStream(token) {
				r.cancelAccept(e.DialID)
			}
		case relayproto.DialRefused:
			r.setNotice(e.Limit)
			r.logWarn("dial_refused", "relay "+r.entry.Name+": a dial to this Broker was refused because this relay user is at its "+limitName(string(e.Limit))+" limit")
		case relayproto.Registered:
			// Only the first event may be registered.
			signalLost(lost, protocolError(r.entry, "registered"))
			return
		case relayproto.Superseded:
			if !r.isCurrentStream(token) {
				continue
			}
			r.haltSuperseded()
			signalLost(lost, &Error{Stopped: StoppedSuperseded, Name: r.entry.Name, Relay: r.entry.Address})
			return
		case relayproto.KeyInvalid:
			if !r.isCurrentStream(token) {
				continue
			}
			err := &Error{Reason: KeyRejected, Stopped: StoppedKeyRejected,
				KeyRefusal: keyRefusalFor(e.Code), Name: r.entry.Name, Relay: r.entry.Address, apiKeyEnv: r.entry.APIKeyEnv}
			r.haltKey(err)
			signalLost(lost, err)
			return
		case relayproto.Closing:
			signalLost(lost, &Error{Reason: Unreachable, Code: "relay_stopping",
				sentence: "the relay is stopping", Name: r.entry.Name, Relay: r.entry.Address})
			return
		}
	}
}

// isCurrentStream reports whether token names the record's live registration.
func (r *record) isCurrentStream(token uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.phase == phaseLive && r.liveToken == token
}

// signalLost delivers a loss or halt to the live loop without blocking.
func signalLost(lost chan<- *Error, err *Error) {
	select {
	case lost <- err:
	default:
	}
}

// streamReadError maps a stream read failure to an *Error.
func streamReadError(entry config.RelayEntry, err error) *Error {
	if errors.Is(err, bufio.ErrTooLong) {
		return protocolError(entry, "line")
	}
	if errors.Is(err, io.EOF) {
		return &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address, sentence: "the registration stream closed"}
	}
	return transportError(entry, err)
}

// limitName returns the Broker's name for a wire limit value.
func limitName(limit string) string {
	if name := limitText(limit); name != "" {
		return name
	}
	return limit
}
