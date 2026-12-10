package relayclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// liveResult is the outcome of a registration attempt and the live loop.
type liveResult struct {
	// err is the loss or attempt failure, nil for a clean cancellation.
	err *Error
	// lost reports that the record held a registration and lost it.
	lost bool
}

// The limits of P3 §3: a nonce within ten seconds, the registration headers and
// its first event within fifteen seconds of sending.
const (
	nonceTimeout        = 10 * time.Second
	registrationTimeout = 15 * time.Second
)

// registerAndStay makes one registration attempt and, when it succeeds, runs
// the live loop until the registration is lost or the record halts.
func (r *record) registerAndStay() liveResult {
	nonce, err := r.nonce()
	if err != nil {
		return r.attemptFailure(err)
	}
	streamCtx, streamCancel := context.WithCancel(r.ctx)
	stopTimer := r.client.clock.AfterFunc(registrationTimeout, streamCancel)
	body, err := r.openRegistration(streamCtx, nonce)
	if err != nil && err.Code == string(relayproto.CodeNonceInvalid) {
		// One new nonce and one repeat of the registration, each with its own
		// fifteen-second bound.
		nonce, err = r.nonce()
		if err != nil {
			stopTimer()
			streamCancel()
			return r.attemptFailure(err)
		}
		stopTimer()
		stopTimer = r.client.clock.AfterFunc(registrationTimeout, streamCancel)
		body, err = r.openRegistration(streamCtx, nonce)
	}
	if err != nil {
		stopTimer()
		streamCancel()
		return r.attemptFailure(err)
	}
	sse := newSSEStream(body)
	name, data, serr := sse.nextEvent()
	stopTimer()
	if serr != nil {
		_ = body.Close()
		timedOut := streamCtx.Err() != nil
		streamCancel()
		if timedOut {
			return r.attemptFailure(&Error{Reason: Unreachable, Name: r.entry.Name,
				Relay: r.entry.Address, sentence: "the relay did not answer the registration in time"})
		}
		return r.attemptFailure(protocolError(r.entry, "first event was not registered"))
	}
	if name != relayproto.EventRegistered {
		_ = body.Close()
		streamCancel()
		return r.attemptFailure(protocolError(r.entry, "first event was not registered"))
	}
	ev, derr := relayproto.DecodeEvent(relayproto.EventRegistered, []byte(data))
	if derr != nil {
		_ = body.Close()
		streamCancel()
		return r.attemptFailure(protocolError(r.entry, fieldOf(derr)))
	}
	r.becomeLive(ev.(relayproto.Registered))
	if r.client.onRegistered != nil {
		r.client.onRegistered(r.entry.Address)
	}
	return r.live(body, sse, streamCancel)
}

// attemptFailure maps an attempt failure: a key refusal or an address mismatch
// halts the record; anything else is a plain failure.
func (r *record) attemptFailure(err *Error) liveResult {
	r.logRelayMessage(err)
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

// nonce obtains one registration nonce, bounded by nonceTimeout.
func (r *record) nonce() (string, *Error) {
	ctx, release := r.boundedContext(r.ctx, nonceTimeout)
	defer release()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+r.entry.Address+relayproto.PathNonces, http.NoBody)
	if err != nil {
		return "", protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	body, derr := doRequest(ctx, r.http.request, r.entry, r.factsSnapshot(), req)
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
// and returns the event-stream body of a 200 answer. ctx bounds the request and
// stays the context of the live stream the body carries.
func (r *record) openRegistration(ctx context.Context, nonce string) (io.ReadCloser, *Error) {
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+r.entry.Address+relayproto.PathRegistrations, bytes.NewReader(body))
	if err != nil {
		return nil, protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	streamBody, derr := openStream(ctx, r.http.stream, r.entry, r.factsSnapshot(), req)
	if derr != nil {
		if e, ok := derr.(*Error); ok {
			return nil, e
		}
		return nil, asError(derr)
	}
	return streamBody, nil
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
	if floor := relayHeartbeatFloor(); heartbeat < floor {
		heartbeat = floor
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

// live runs the registration until it is lost or the record halts. streamCancel
// ends the request that carries the stream.
func (r *record) live(body io.ReadCloser, sse *sseStream, streamCancel context.CancelFunc) liveResult {
	r.mu.Lock()
	heartbeat := r.heartbeat
	token := r.liveToken
	id := r.registrationID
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
		streamCancel()
		_ = body.Close()
		wg.Wait()
	}

	// The periodic probe runs off the select loop, so a slow answer cannot stop
	// keepalives or silence detection.
	probeCh := make(chan struct{}, 1)
	var probeMu sync.Mutex
	probing := false
	var scheduleProbe func()
	launchProbe := func() {
		probeMu.Lock()
		if probing {
			probeMu.Unlock()
			return
		}
		probing = true
		probeMu.Unlock()
		// The probe runs in a goroutine the record waits for on shutdown, so a
		// slow answer cannot outlive Close.
		started := r.startAsync(func() {
			_ = r.probe()
			probeMu.Lock()
			probing = false
			probeMu.Unlock()
			if r.ctx.Err() == nil && !r.isHalted() {
				scheduleProbe()
			}
		})
		if !started {
			probeMu.Lock()
			probing = false
			probeMu.Unlock()
		}
	}
	scheduleProbe = func() {
		d := r.timeUntilProbe()
		if d <= 0 {
			d = probeInterval
		}
		r.client.clock.AfterFunc(d, func() {
			select {
			case probeCh <- struct{}{}:
			default:
			}
		})
	}
	scheduleProbe()

	// Each tick starts a keepalive on its own goroutine, and its result waits on
	// keepaliveCh until the live context ends, so a slow answer cannot park the
	// loop.
	keepaliveCh := make(chan *Error, 2)
	launchKeepalive := func() {
		r.startAsync(func() {
			kerr := r.keepalive(liveCtx, heartbeat, id)
			select {
			case keepaliveCh <- kerr:
			case <-liveCtx.Done():
			}
		})
	}

	// Each heartbeat is armed on the client's clock and re-armed once it fires,
	// so the keepalive cadence and the silence deadline run on the same time
	// source.
	heartbeatCh := make(chan struct{}, 1)
	var heartbeatStop func() bool
	armHeartbeat := func() {
		heartbeatStop = r.client.clock.AfterFunc(heartbeat, func() {
			select {
			case heartbeatCh <- struct{}{}:
			default:
			}
		})
	}
	armHeartbeat()
	defer func() {
		if heartbeatStop != nil {
			heartbeatStop()
		}
	}()
	silent := 3 * heartbeat
	silenceCh := make(chan struct{}, 1)
	var silenceStop func() bool
	resetSilence := func() {
		r.mu.Lock()
		last := r.lastEvent
		r.mu.Unlock()
		d := silent - r.client.clock.Now().Sub(last)
		if d < 0 {
			d = 0
		}
		if silenceStop != nil {
			silenceStop()
		}
		silenceStop = r.client.clock.AfterFunc(d, func() {
			select {
			case silenceCh <- struct{}{}:
			default:
			}
		})
	}
	resetSilence()
	defer func() {
		if silenceStop != nil {
			silenceStop()
		}
	}()
	if r.client.liveArmed != nil {
		select {
		case r.client.liveArmed <- struct{}{}:
		default:
		}
	}
	for {
		select {
		case <-r.ctx.Done():
			stop()
			return liveResult{}
		case <-r.haltCh:
			stop()
			return liveResult{}
		case err := <-lost:
			stop()
			if err != nil && err.Stopped != NotStopped {
				return liveResult{err: err}
			}
			return liveResult{err: err, lost: true}
		case <-probeCh:
			launchProbe()
		case <-r.probeNow:
			launchProbe()
		case <-r.eventCh:
			resetSilence()
		case <-silenceCh:
			r.mu.Lock()
			last := r.lastEvent
			r.mu.Unlock()
			if r.client.clock.Now().Sub(last) < silent {
				resetSilence()
				continue
			}
			stop()
			return liveResult{err: lostRegistrationError(r.entry), lost: true}
		case <-heartbeatCh:
			armHeartbeat()
			launchKeepalive()
		case kerr := <-keepaliveCh:
			if kerr != nil {
				r.logRelayMessage(kerr)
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

// keepalive sends one keepalive for registration id with a one-heartbeat time
// limit.
func (r *record) keepalive(ctx context.Context, limit time.Duration, id string) *Error {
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
		sentence: "no event arrived on the registration stream"}
}
