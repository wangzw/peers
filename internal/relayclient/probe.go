package relayclient

import (
	"errors"
	"net/http"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// probeTimeout bounds one GET /v2/me, so a stalled answer cannot park the
// record.
const probeTimeout = 15 * time.Second

// probe calls GET /v2/me, applies its answer and halts the record on a key
// refusal. It returns the attempt failure, or nil when the answer was applied.
func (r *record) probe() *Error {
	err := r.doProbe()
	if err != nil {
		r.logRelayMessage(err)
		if err.Reason == KeyRejected {
			r.haltKey(err)
		}
		return err
	}
	return nil
}

// doProbe reads and applies one GET /v2/me answer.
func (r *record) doProbe() *Error {
	ctx, release := r.boundedContext(r.ctx, probeTimeout)
	defer release()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+r.entry.Address+relayproto.PathMe, nil)
	if err != nil {
		return protocolError(r.entry, "request")
	}
	req.Header.Set("Authorization", "Bearer "+r.entry.APIKey)
	body, derr := doRequest(ctx, r.http.request, r.entry, r.factsSnapshot(), req)
	if derr != nil {
		return asError(derr)
	}
	me, decErr := relayproto.DecodeMe(body)
	if decErr != nil {
		return protocolError(r.entry, fieldOf(decErr))
	}
	now := r.client.clock.Now()
	facts := &RelayFacts{
		Canonical: me.Address,
		User:      me.User,
		KeyID:     me.KeyID,
		Limits:    me.Limits,
		Usage:     me.Usage,
		AsOf:      now,
	}
	r.mu.Lock()
	r.facts = facts
	r.probeFlag = false
	r.probeDue = now.Add(probeInterval)
	mismatch := r.entry.Register && me.Address != r.entry.Address
	r.mu.Unlock()
	if mismatch {
		r.setRegistrationStop(me.Address)
	}
	return nil
}

// factsSnapshot returns a copy of the record's facts for an error text.
func (r *record) factsSnapshot() *RelayFacts {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.facts == nil {
		return nil
	}
	facts := *r.facts
	return &facts
}

// asError returns err as an *Error, wrapping an unrecognized cause.
func asError(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return &Error{Reason: Unreachable, Cause: err}
}

// fieldOf returns the field a decoding error names.
func fieldOf(err error) string {
	var fe *relayproto.FieldError
	if errors.As(err, &fe) {
		return fe.Field
	}
	return "body"
}
