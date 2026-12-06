package relayclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
)

// liveResult is the outcome of a registration attempt and the live loop.
type liveResult struct {
	// err is the loss or attempt failure, nil for a clean cancellation.
	err *Error
	// lost reports that the record held a registration and lost it.
	lost bool
}

// registerAndStay makes one registration attempt and, when it succeeds, runs
// the live loop until the registration is lost or the record halts.
func (r *record) registerAndStay() liveResult {
	nonce, err := r.nonce()
	if err != nil {
		return r.attemptFailure(err)
	}
	body, err := r.openRegistration(nonce)
	if err != nil && err.Code == string(relayproto.CodeNonceInvalid) {
		// One new nonce and one repeat of the registration.
		nonce, err = r.nonce()
		if err != nil {
			return r.attemptFailure(err)
		}
		body, err = r.openRegistration(nonce)
	}
	if err != nil {
		return r.attemptFailure(err)
	}
	sse := newSSEStream(body)
	name, data, serr := sse.nextEvent()
	if serr != nil {
		_ = body.Close()
		return r.attemptFailure(protocolError(r.entry, "first event was not registered"))
	}
	if name != relayproto.EventRegistered {
		_ = body.Close()
		return r.attemptFailure(protocolError(r.entry, "first event was not registered"))
	}
	ev, derr := relayproto.DecodeEvent(relayproto.EventRegistered, []byte(data))
	if derr != nil {
		_ = body.Close()
		return r.attemptFailure(protocolError(r.entry, fieldOf(derr)))
	}
	r.becomeLive(ev.(relayproto.Registered))
	if r.client.onRegistered != nil {
		r.client.onRegistered(r.entry.Address)
	}
	return r.live(body, sse)
}

// attemptFailure maps an attempt failure: a key refusal or an address mismatch
// halts the record; anything else is a plain failure.
func (r *record) attemptFailure(err *Error) liveResult {
	if err.Reason == KeyRejected {
		r.haltKey(err)
		return liveResult{err: err}
	}
	if err.Code == string(relayproto.CodeAddressMismatch) {
		r.setRegistrationStop(err.Canonical)
		return liveResult{err: err}
	}
	return liveResult{err: err}
}

// nonce obtains one registration nonce.
func (r *record) nonce() (string, *Error) {
	req, err := http.NewRequest(http.MethodPost, "https://"+r.entry.Address+relayproto.PathNonces, http.NoBody)
	if err != nil {
		return "", protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	body, derr := doRequest(r.ctx, r.http.request, r.entry, r.factsSnapshot(), req)
	if derr != nil {
		return "", asError(derr)
	}
	nonce, decErr := relayproto.DecodeNonce(body)
	if decErr != nil {
		return "", protocolError(r.entry, fieldOf(decErr))
	}
	return nonce.Nonce, nil
}

// openRegistration posts the signed registration statement on the stream client
// and returns the event-stream body of a 200 answer.
func (r *record) openRegistration(nonce string) (io.ReadCloser, *Error) {
	rendezvous, err := relayaddr.ID(r.entry.Address, r.client.identity.Fingerprint())
	if err != nil {
		return nil, protocolError(r.entry, "address")
	}
	nonceBytes, err := base64.RawURLEncoding.DecodeString(nonce)
	if err != nil {
		return nil, protocolError(r.entry, "nonce")
	}
	statement := relayproto.RegistrationStatement(nonceBytes, r.entry.Address, rendezvous)
	body, err := json.Marshal(relayproto.RegistrationRequest{
		PublicKey:    base64.RawURLEncoding.EncodeToString(r.client.identity.PublicKey()),
		Address:      r.entry.Address,
		RendezvousID: rendezvous,
		Nonce:        nonce,
		Signature:    base64.RawURLEncoding.EncodeToString(r.client.identity.Sign(statement)),
	})
	if err != nil {
		return nil, protocolError(r.entry, "request")
	}
	r.mu.Lock()
	r.phase = phaseRegister
	r.mu.Unlock()
	req, err := http.NewRequestWithContext(r.ctx, http.MethodPost, "https://"+r.entry.Address+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		return nil, protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	resp, derr := r.http.stream.Do(req)
	if derr != nil {
		return nil, requestError(r.entry, derr)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		defer func() { _ = resp.Body.Close() }()
		refBody, readErr := io.ReadAll(io.LimitReader(resp.Body, relayBodyLimit+1))
		if readErr != nil {
			return nil, transportError(r.entry, readErr)
		}
		return nil, failureFromAnswer(r.entry, resp.StatusCode, refBody, r.factsSnapshot())
	}
	if ct := resp.Header.Get("Content-Type"); !hasEventStreamType(ct) {
		_ = resp.Body.Close()
		return nil, protocolError(r.entry, "first event was not registered")
	}
	return resp.Body, nil
}

// hasEventStreamType reports whether ct is text/event-stream.
func hasEventStreamType(ct string) bool {
	for i := 0; i+len("text/event-stream") <= len(ct); i++ {
		if ct[i:i+len("text/event-stream")] == "text/event-stream" {
			return true
		}
	}
	return false
}

// becomeLive records a valid registered event.
func (r *record) becomeLive(reg relayproto.Registered) {
	heartbeat := time.Duration(reg.HeartbeatIntervalMS) * time.Millisecond
	if heartbeat < 5*time.Second {
		heartbeat = 5 * time.Second
	}
	if heartbeat > 60*time.Second {
		heartbeat = 60 * time.Second
	}
	now := r.client.clock.Now()
	r.mu.Lock()
	r.phase = phaseLive
	r.registrationID = reg.RegistrationID
	r.liveToken++
	r.heartbeat = heartbeat
	r.registeredAt = now
	r.lastEvent = now
	r.failures = 0
	r.detail = ""
	r.nextAttempt = time.Time{}
	r.relayAsked = time.Time{}
	r.capped = false
	r.mu.Unlock()
}

// live runs the registration until it is lost or the record halts.
func (r *record) live(body io.ReadCloser, sse *sseStream) liveResult {
	r.mu.Lock()
	heartbeat := r.heartbeat
	token := r.liveToken
	r.mu.Unlock()
	liveCtx, cancel := context.WithCancel(r.ctx)
	lost := make(chan *Error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.readStream(liveCtx, sse, token, lost)
	}()
	stop := func() {
		cancel()
		_ = body.Close()
		wg.Wait()
	}
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	silent := 3 * heartbeat
	for {
		select {
		case <-r.ctx.Done():
			stop()
			return liveResult{}
		case err := <-lost:
			stop()
			if err != nil && err.Stopped != NotStopped {
				return liveResult{err: err}
			}
			return liveResult{err: err, lost: true}
		case <-r.probeNow:
			err := r.probe()
			if r.isHalted() {
				stop()
				return liveResult{err: err}
			}
		case <-ticker.C:
			r.mu.Lock()
			last := r.lastEvent
			r.mu.Unlock()
			if r.client.clock.Now().Sub(last) >= silent {
				stop()
				return liveResult{err: lostRegistrationError(r.entry), lost: true}
			}
			if kerr := r.keepalive(liveCtx, heartbeat); kerr != nil {
				switch {
				case kerr.Reason == KeyRejected:
					r.haltKey(kerr)
					stop()
					return liveResult{err: kerr}
				case kerr.Code == string(relayproto.CodeRegistrationNotFound):
					stop()
					return liveResult{err: kerr, lost: true}
				}
			}
		}
	}
}

// keepalive sends one keepalive with a one-heartbeat time limit.
func (r *record) keepalive(ctx context.Context, limit time.Duration) *Error {
	r.mu.Lock()
	id := r.registrationID
	r.mu.Unlock()
	url := "https://" + r.entry.Address + "/v2/registrations/" + id + "/keepalive"
	reqCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, http.NoBody)
	if err != nil {
		return protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	if _, derr := doRequest(reqCtx, r.http.request, r.entry, r.factsSnapshot(), req); derr != nil {
		return asError(derr)
	}
	return nil
}

// lostRegistrationError returns the failure a silently lost registration
// reports.
func lostRegistrationError(entry config.RelayEntry) *Error {
	return &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address,
		Cause: errors.New("no event arrived on the registration stream")}
}

// onDial handles a dial notification. Until the accepting item replaces it, it
// declines the dial busy.
func (r *record) onDial(ev relayproto.Dial) {
	r.decline(ev.DialID, relayproto.DeclineBusy)
}

// decline sends a decline for a dial.
func (r *record) decline(id string, reason relayproto.DeclineReason) {
	body, _ := json.Marshal(relayproto.DeclineRequest{Reason: reason})
	reqCtx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost,
		"https://"+r.entry.Address+"/v2/dials/"+id+"/decline", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	req.Header.Set("Content-Type", "application/json")
	_, _ = doRequest(reqCtx, r.http.request, r.entry, r.factsSnapshot(), req)
}
