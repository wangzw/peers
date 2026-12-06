package relayclient

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/wangzw/peers/relayproto"
)

const (
	// acceptsPerTag is the most accepts in flight for one dialer tag.
	acceptsPerTag = 4
	// acceptsPerRecord is the most accepts in flight for one record.
	acceptsPerRecord = 16
	// acceptAnswerLimit bounds the answer to an accept request.
	acceptAnswerLimit = 10 * time.Second
	// acceptDataConnLimit bounds opening a data connection after an accept.
	acceptDataConnLimit = 15 * time.Second
)

// pendingAccept is one accept in flight that a dial_cancelled event may still
// cancel before its data connection is handed over.
type pendingAccept struct {
	cancel context.CancelFunc
}

// onDial handles a dial notification: it declines the dial when a budget is
// full or no endpoint is usable, and otherwise accepts it and hands the data
// connection over.
func (r *record) onDial(ev relayproto.Dial) {
	if r.acceptBudgetFull(ev.DialerTag) {
		r.handleAcceptFailure(r.decline(ev.DialID, relayproto.DeclineBusy))
		return
	}
	if _, ok := usableEndpoint(ev.Endpoints, r.entry.Address); !ok {
		r.logWarn("dial_unsupported", "relay "+r.entry.Name+": declined a dial because no supported data-plane protocol is offered")
		r.handleAcceptFailure(r.decline(ev.DialID, relayproto.DeclineUnsupportedProtocol))
		return
	}
	ctx, ok := r.reserveAccept(ev)
	if !ok {
		r.handleAcceptFailure(r.decline(ev.DialID, relayproto.DeclineBusy))
		return
	}
	go r.acceptDial(ctx, ev)
}

// acceptBudgetFull reports whether a dial with the tag is over a budget.
func (r *record) acceptBudgetFull(tag string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.accepts >= acceptsPerRecord || r.acceptsByTag[tag] >= acceptsPerTag
}

// reserveAccept counts one accept in flight and returns its context, or reports
// that a budget filled in the meantime.
func (r *record) reserveAccept(ev relayproto.Dial) (context.Context, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.accepts >= acceptsPerRecord || r.acceptsByTag[ev.DialerTag] >= acceptsPerTag {
		return nil, false
	}
	ctx, cancel := context.WithCancel(r.ctx)
	r.accepts++
	r.acceptsByTag[ev.DialerTag]++
	r.pendingAccepts[ev.DialID] = &pendingAccept{cancel: cancel}
	return ctx, true
}

// acceptDial answers a dial, opens its data connection and hands it over. The
// budget is released when it returns, after the handoff or a failure.
func (r *record) acceptDial(ctx context.Context, ev relayproto.Dial) {
	defer r.releaseAccept(ev)
	answer, err := r.accept(ctx, ev)
	if err != nil {
		r.handleAcceptFailure(err)
		return
	}
	dctx, cancel := context.WithTimeout(ctx, acceptDataConnLimit)
	conn, derr := dialDataConn(dctx, r.entry, answer.Token, ev.DialerTag, r.client.rootCAs, r.client.settings.DialTimeout(), r.dataConnClosed)
	cancel()
	if derr != nil {
		r.handleAcceptFailure(asError(derr))
		return
	}
	select {
	case <-ctx.Done():
		_ = conn.Close()
		return
	default:
	}
	r.client.onAccepted(conn)
}

// accept posts the accept request and decodes its answer.
func (r *record) accept(ctx context.Context, ev relayproto.Dial) (relayproto.AcceptResponse, *Error) {
	timeout := acceptAnswerLimit
	if ev.ExpiresInMS > 0 {
		if d := time.Duration(ev.ExpiresInMS) * time.Millisecond; d < timeout {
			timeout = d
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost,
		"https://"+r.entry.Address+"/v2/dials/"+ev.DialID+"/accept", http.NoBody)
	if err != nil {
		return relayproto.AcceptResponse{}, protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	body, derr := doRequest(reqCtx, r.http.request, r.entry, r.factsSnapshot(), req)
	if derr != nil {
		return relayproto.AcceptResponse{}, asError(derr)
	}
	answer, decErr := relayproto.DecodeAcceptResponse(body)
	if decErr != nil {
		return relayproto.AcceptResponse{}, protocolError(r.entry, fieldOf(decErr))
	}
	return answer, nil
}

// decline sends a decline for a dial and returns the failure it met, if any.
func (r *record) decline(id string, reason relayproto.DeclineReason) *Error {
	body, _ := json.Marshal(relayproto.DeclineRequest{Reason: reason})
	reqCtx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost,
		"https://"+r.entry.Address+"/v2/dials/"+id+"/decline", bytes.NewReader(body))
	if err != nil {
		return protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	req.Header.Set("Content-Type", "application/json")
	if _, derr := doRequest(reqCtx, r.http.request, r.entry, r.factsSnapshot(), req); derr != nil {
		return asError(derr)
	}
	return nil
}

// releaseAccept gives back one accept's budget and forgets it.
func (r *record) releaseAccept(ev relayproto.Dial) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.pendingAccepts[ev.DialID]; !ok {
		return
	}
	delete(r.pendingAccepts, ev.DialID)
	if r.accepts > 0 {
		r.accepts--
	}
	if n := r.acceptsByTag[ev.DialerTag]; n <= 1 {
		delete(r.acceptsByTag, ev.DialerTag)
	} else {
		r.acceptsByTag[ev.DialerTag] = n - 1
	}
}

// cancelAccept cancels an accept that has not yet opened its data connection.
func (r *record) cancelAccept(id string) {
	r.mu.Lock()
	p := r.pendingAccepts[id]
	r.mu.Unlock()
	if p != nil {
		p.cancel()
	}
}

// handleAcceptFailure halts the record on a key refusal and logs any other
// failure at Debug, changing neither state nor detail.
func (r *record) handleAcceptFailure(err *Error) {
	if err == nil {
		return
	}
	if err.Reason == KeyRejected {
		r.haltKey(err)
		return
	}
	r.client.logger.Debug("relay: accept failed", "relay", r.entry.Name, "error", err.Error())
}
