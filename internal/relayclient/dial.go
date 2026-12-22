package relayclient

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// dialRequestTimeout bounds a dial request, and opening the data connection
// after a 200 answer.
const dialRequestTimeout = 15 * time.Second

// maxDialWaits is the most per-rendezvous-id dial waits a record keeps.
const maxDialWaits = 64

// Dial opens a connection to the rendezvous id through the relay with the given
// connection type. A dialed connection's remote address is relay://<relay>. A
// file dial fails FileConnectionsFull without connecting while this Broker's
// relayed file-transfer connections through the relay are at their cap.
func (c *Client) Dial(ctx context.Context, relay, id string, purpose Purpose) (net.Conn, error) {
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		return nil, c.stamp(&Error{Reason: NoKey, Relay: relay})
	}
	if rec := c.find(canonical); rec != nil {
		return rec.dial(ctx, canonical, strings.ToLower(id), purpose)
	}
	return nil, c.noKeyError(canonical)
}

// noKeyError returns the NoKey failure for canonical, naming the entry that
// reaches that relay by another spelling when one learned it.
func (c *Client) noKeyError(canonical string) *Error {
	e := &Error{Reason: NoKey, Relay: canonical}
	for _, rec := range c.snapshotRecords() {
		if rec.learnedCanonicalIs(canonical) {
			e.Name = rec.entry.Name
			e.noKeyEntry = rec.entry.Address
			break
		}
	}
	return c.stamp(e)
}

// learnedCanonicalIs reports whether the record has learned that its relay is
// addressed as canonical.
func (r *record) learnedCanonicalIs(canonical string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.learnedCanonical == canonical {
		return true
	}
	return r.facts != nil && r.facts.Canonical == canonical
}

// dial performs one dial through the relay without retrying.
func (r *record) dial(ctx context.Context, relay, id string, purpose Purpose) (net.Conn, error) {
	if !r.beginTracked() {
		return nil, r.client.stamp(transportError(r.entry, context.Canceled))
	}
	defer r.acceptWG.Done()
	dctx, release := r.dialContext(ctx)
	defer release()
	entry := r.entry
	r.mu.Lock()
	now := r.client.clock.Now()
	if r.stop != NotStopped {
		e := r.stopErrorLocked()
		r.mu.Unlock()
		return nil, e
	}
	if r.dialWaitUntil.After(now) {
		e := r.client.stamp(waitError(r.dialWaitErr, r.dialWaitUntil, now))
		r.mu.Unlock()
		return nil, e
	}
	if w, ok := r.dialWaits[id]; ok && w.until.After(now) {
		e := r.client.stamp(waitError(w.err, w.until, now))
		r.mu.Unlock()
		return nil, e
	}
	r.mu.Unlock()

	slotHeld := false
	if purpose == PurposeFile {
		ok, held := r.takeFileSlot()
		if !ok {
			return nil, r.fileFullError(held)
		}
		slotHeld = true
		defer func() {
			if slotHeld {
				r.releaseFileSlot()
			}
		}()
	}

	answer, derr := r.requestDial(dctx, id, purpose)
	if derr != nil {
		r.applyDialFailure(id, derr)
		return nil, derr
	}
	r.learnCanonical(answer.Address)
	if _, ok := usableEndpoint(answer.Endpoints, entry.Address); !ok {
		e := &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address}
		e.sentence = "no supported data-plane protocol"
		r.applyDialFailure(id, e)
		return nil, e
	}
	connCtx, cancel := context.WithTimeout(dctx, dialRequestTimeout)
	defer cancel()
	conn, err := dialDataConn(connCtx, entry, r.route, answer.Token, "", r.client.rootCAs, r.client.source, r.client.persistDir, r.client.version, r.client.settings.DialTimeout(), r.dataConnClosed)
	if err != nil {
		e := asError(err)
		if e.Name == "" {
			e.Name, e.Relay = entry.Name, entry.Address
		}
		r.applyDialFailure(id, e)
		return nil, e
	}
	r.dialSucceeded()
	if purpose == PurposeFile {
		slotHeld = false
		return &dialedFileConn{Conn: conn, release: r.releaseFileSlot}, nil
	}
	return conn, nil
}

// dialContext returns a context cancelled when the caller's context or the
// record's context is cancelled, so a dial in flight when its record shuts down
// ends with the record.
func (r *record) dialContext(ctx context.Context) (context.Context, func()) {
	dctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	return dctx, func() {
		stop()
		cancel()
	}
}

// requestDial posts POST /v2/dials and decodes the answer.
func (r *record) requestDial(ctx context.Context, id string, purpose Purpose) (relayproto.DialResponse, *Error) {
	reqCtx, cancel := context.WithTimeout(ctx, dialRequestTimeout)
	defer cancel()
	body, err := json.Marshal(relayproto.DialRequest{RendezvousID: strings.ToLower(id), Purpose: purpose})
	if err != nil {
		return relayproto.DialResponse{}, protocolError(r.entry, "request")
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "https://"+r.entry.Address+relayproto.PathDials, bytes.NewReader(body))
	if err != nil {
		return relayproto.DialResponse{}, protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	req.Header.Set("Content-Type", "application/json")
	data, derr := doRequest(reqCtx, r.http.request, r.entry, r.factsSnapshot(), req)
	if derr != nil {
		return relayproto.DialResponse{}, asError(derr)
	}
	answer, decErr := relayproto.DecodeDialResponse(data)
	if decErr != nil {
		return relayproto.DialResponse{}, protocolError(r.entry, fieldOf(decErr))
	}
	return answer, nil
}

// stopErrorLocked returns the failure of a stopped record. r.mu must be held.
func (r *record) stopErrorLocked() *Error {
	e := r.client.stamp(&Error{Stopped: r.stop, Name: r.entry.Name, Relay: r.entry.Address, apiKeyEnv: r.entry.APIKeyEnv})
	if r.stop == StoppedKeyRejected {
		e.Reason = KeyRejected
		e.KeyRefusal = r.keyRefusal
	}
	return e
}

// waitError returns a copy of a wait's failure with the time still to run and
// the wait's end.
func waitError(e *Error, until, now time.Time) *Error {
	if e == nil {
		return &Error{Reason: UserLimit, RetryAfter: until.Sub(now), DialWaitUntil: until}
	}
	clone := *e
	clone.RetryAfter = until.Sub(now)
	clone.DialWaitUntil = until
	return &clone
}

// learnCanonical stores a canonical address a dial answer stated when it
// differs from the entry's, and logs the difference.
func (r *record) learnCanonical(canonical string) {
	if canonical == "" || canonical == r.entry.Address {
		return
	}
	r.mu.Lock()
	r.learnedCanonical = canonical
	r.mu.Unlock()
	r.client.logger.Warn("relay names a canonical address other than the entry's",
		"relay", r.entry.Name, "entry", r.entry.Address, "canonical", canonical)
}

// applyDialFailure records the effect a dial failure has on the record: a key
// refusal halts it, a stated wait sets the record's or the id's dial wait, and
// a registration-off record shows the failure.
func (r *record) applyDialFailure(id string, e *Error) {
	e = r.client.stamp(e)
	r.logRelayMessage(e)
	if e.Reason == KeyRejected {
		r.haltKey(e)
		return
	}
	now := r.client.clock.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.entry.Register {
		r.latestDialFailure = e
	}
	switch e.Code {
	case string(relayproto.CodeUserLimit):
		if e.RetryAfter > 0 {
			until := now.Add(e.RetryAfter)
			e.DialWaitUntil = until
			r.dialWaitUntil = until
			r.dialWaitErr = e
		}
	case string(relayproto.CodeDialRateLimited):
		if e.RetryAfter > 0 {
			until := now.Add(e.RetryAfter)
			e.DialWaitUntil = until
			r.setIDDialWaitLocked(id, until, e, now)
		}
	case string(relayproto.CodeQuotaExhausted):
		if !e.ResetsAt.IsZero() {
			until := e.ResetsAt
			if capped := now.Add(relayWaitCap()); until.After(capped) {
				until = capped
			}
			if until.After(now) {
				e.DialWaitUntil = until
				r.dialWaitUntil = until
				r.dialWaitErr = e
			}
		}
	}
}

// setIDDialWaitLocked sets the wait of one rendezvous id, dropping the oldest
// entry when the map is full. r.mu must be held.
func (r *record) setIDDialWaitLocked(id string, until time.Time, e *Error, now time.Time) {
	if len(r.dialWaits) >= maxDialWaits {
		oldest := ""
		var oldestAt time.Time
		first := true
		for key, w := range r.dialWaits {
			if first || w.at.Before(oldestAt) {
				oldest, oldestAt, first = key, w.at, false
			}
		}
		delete(r.dialWaits, oldest)
	}
	r.dialWaits[id] = dialWaitEntry{until: until, err: e, at: now}
}

// dialSucceeded clears a registration-off record's latest dial failure.
func (r *record) dialSucceeded() {
	r.mu.Lock()
	r.latestDialFailure = nil
	r.mu.Unlock()
}
