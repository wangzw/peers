package relayproto

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// ErrUnknownEvent is returned by DecodeEvent for an event name this version
// does not define. A receiver ignores such an event.
var ErrUnknownEvent = errors.New("relayproto: unknown event")

// FieldError reports the field of a relay answer whose value fails its check.
type FieldError struct {
	Field string // the JSON name of the field
}

// Error returns "protocol error (<Field>)".
func (e *FieldError) Error() string {
	return "protocol error (" + e.Field + ")"
}

func fieldErr(name string) error {
	return &FieldError{Field: name}
}

// asObject returns the fields of one JSON object. Input that is not one object
// is the field body.
func asObject(data []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var m map[string]json.RawMessage
	if err := dec.Decode(&m); err != nil || m == nil {
		return nil, fieldErr("body")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, fieldErr("body")
	}
	return m, nil
}

// fieldString returns a string field. present reports whether the key is in m;
// ok reports whether its value is a string.
func fieldString(m map[string]json.RawMessage, key string) (value string, present, ok bool) {
	raw, present := m[key]
	if !present {
		return "", false, true
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", true, false
	}
	return value, true, true
}

// rawNumber returns the number a raw JSON value holds. A JSON string, null or
// any other literal is not a number.
func rawNumber(raw json.RawMessage) (json.Number, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || (trimmed[0] != '-' && (trimmed[0] < '0' || trimmed[0] > '9')) {
		return "", false
	}
	var num json.Number
	if err := json.Unmarshal(trimmed, &num); err != nil {
		return "", false
	}
	return num, true
}

// fieldInt returns an integer field from 0 to 2^53-1. present reports whether
// the key is in m; ok reports whether its value is such an integer.
func fieldInt(m map[string]json.RawMessage, key string) (value int64, present, ok bool) {
	raw, present := m[key]
	if !present {
		return 0, false, true
	}
	num, ok := rawNumber(raw)
	if !ok {
		return 0, true, false
	}
	s := num.String()
	if strings.ContainsAny(s, ".eE") {
		return 0, true, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 || v > 1<<53-1 {
		return 0, true, false
	}
	return v, true, true
}

// fieldTime returns an RFC 3339 time with a zero offset.
func fieldTime(m map[string]json.RawMessage, key string) (value *time.Time, present, ok bool) {
	s, present, ok := fieldString(m, key)
	if !present || !ok {
		return nil, present, ok
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil, true, false
	}
	if _, offset := t.Zone(); offset != 0 {
		return nil, true, false
	}
	return &t, true, true
}

// fieldObject returns a nested JSON object.
func fieldObject(m map[string]json.RawMessage, key string) (value map[string]json.RawMessage, present, ok bool) {
	raw, present := m[key]
	if !present {
		return nil, false, true
	}
	if err := json.Unmarshal(raw, &value); err != nil || value == nil {
		return nil, true, false
	}
	return value, true, true
}

// fieldArray returns a JSON array.
func fieldArray(m map[string]json.RawMessage, key string) (value []json.RawMessage, present, ok bool) {
	raw, present := m[key]
	if !present {
		return nil, false, true
	}
	if string(bytes.TrimSpace(raw)) == "null" {
		return nil, true, false
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, true, false
	}
	return value, true, true
}

// validCanonical reports whether s is a canonical relay address.
func validCanonical(s string) bool {
	canonical, err := relayaddr.Canonical(s)
	return err == nil && canonical == s
}

// validProtocol reports whether s is a data-plane protocol name.
func validProtocol(s string) bool {
	if len(s) < 1 || len(s) > 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' {
			continue
		}
		return false
	}
	return true
}

// validLimit reports whether s is one of the nine limit names.
func validLimit(s string) bool {
	switch Limit(s) {
	case LimitRegistrations, LimitRelayedConnections, LimitAttemptsPerMinute, LimitPendingDials,
		LimitTargetShare, LimitControlConnections, LimitQuota, LimitMaxRelayedConnections, LimitMaxConnections:
		return true
	}
	return false
}

// validCause reports whether s is one of the target_unavailable causes.
func validCause(s string) bool {
	switch s {
	case CauseTargetBusy, CauseNoAnswer, CauseDeclined:
		return true
	}
	return false
}

// validDetail reports whether s is one of the bad_registration details.
func validDetail(s string) bool {
	switch s {
	case DetailPublicKey, DetailRendezvousID, DetailSignature:
		return true
	}
	return false
}

// validQuotaPeriod reports whether s is one of the quota periods.
func validQuotaPeriod(s string) bool {
	switch s {
	case QuotaPeriodDay, QuotaPeriodWeek, QuotaPeriodMonth:
		return true
	}
	return false
}

// intArray parses an array of integers from 0 to 2^53-1.
func intArray(entries []json.RawMessage, field string) ([]int, error) {
	out := make([]int, 0, len(entries))
	for _, entry := range entries {
		num, ok := rawNumber(entry)
		if !ok {
			return nil, fieldErr(field)
		}
		s := num.String()
		if strings.ContainsAny(s, ".eE") {
			return nil, fieldErr(field)
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || v < 0 || v > 1<<53-1 {
			return nil, fieldErr(field)
		}
		out = append(out, int(v))
	}
	return out, nil
}

// decodeEndpoints parses the endpoints field. Entries with a protocol of the
// wrong form or a URL over 512 bytes are dropped; more than eight entries is the
// field endpoints.
func decodeEndpoints(m map[string]json.RawMessage, key string) (endpoints []Endpoint, present bool, err error) {
	entries, present, ok := fieldArray(m, key)
	if !ok {
		return nil, true, fieldErr(key)
	}
	if !present {
		return nil, false, nil
	}
	if len(entries) > 8 {
		return nil, true, fieldErr(key)
	}
	for _, entry := range entries {
		var em map[string]json.RawMessage
		if err := json.Unmarshal(entry, &em); err != nil || em == nil {
			continue
		}
		protocol, _, pok := fieldString(em, "protocol")
		url, _, uok := fieldString(em, "url")
		if !pok || !uok || !validProtocol(protocol) || len(url) > 512 {
			continue
		}
		endpoints = append(endpoints, Endpoint{Protocol: protocol, URL: url})
	}
	return endpoints, true, nil
}

// DecodeInfo decodes and checks the body of GET /v2/info.
func DecodeInfo(data []byte) (InfoResponse, error) {
	var out InfoResponse
	m, err := asObject(data)
	if err != nil {
		return out, err
	}
	entries, present, ok := fieldArray(m, "versions")
	if !ok || !present {
		return out, fieldErr("versions")
	}
	versions, err := intArray(entries, "versions")
	if err != nil {
		return out, err
	}
	out.Versions = versions
	return out, nil
}

// DecodeMe decodes and checks the body of GET /v2/me.
func DecodeMe(data []byte) (MeResponse, error) {
	var out MeResponse
	m, err := asObject(data)
	if err != nil {
		return out, err
	}
	address, present, ok := fieldString(m, "address")
	if !ok || !present || !validCanonical(address) {
		return out, fieldErr("address")
	}
	user, present, ok := fieldString(m, "user")
	if !ok || !present || !ValidUser(user) {
		return out, fieldErr("user")
	}
	keyID, present, ok := fieldString(m, "key_id")
	if !ok || !present || !ValidKeyID(keyID) {
		return out, fieldErr("key_id")
	}
	limits, present, ok := fieldObject(m, "limits")
	if !ok || !present {
		return out, fieldErr("limits")
	}
	usage, present, ok := fieldObject(m, "usage")
	if !ok || !present {
		return out, fieldErr("usage")
	}
	if err := decodeMeLimits(limits, &out.Limits); err != nil {
		return out, err
	}
	if err := decodeMeUsage(usage, out.Limits.Quota, &out.Usage); err != nil {
		return out, err
	}
	out.Address, out.User, out.KeyID = address, user, keyID
	return out, nil
}

func decodeMeLimits(m map[string]json.RawMessage, out *MeLimits) error {
	ints := []struct {
		key string
		dst *int64
	}{
		{"registrations", &out.Registrations},
		{"relayed_connections", &out.RelayedConnections},
		{"control_connections", &out.ControlConnections},
		{"attempts_per_minute", &out.AttemptsPerMinute},
		{"dials_per_target_per_minute", &out.DialsPerTargetPerMinute},
		{"bandwidth", &out.Bandwidth},
		{"quota", &out.Quota},
	}
	for _, f := range ints {
		v, present, ok := fieldInt(m, f.key)
		if !ok || !present {
			return fieldErr("limits." + f.key)
		}
		*f.dst = v
	}
	period, present, ok := fieldString(m, "quota_period")
	if !ok {
		return fieldErr("limits.quota_period")
	}
	if present {
		if !validQuotaPeriod(period) {
			return fieldErr("limits.quota_period")
		}
		out.QuotaPeriod = period
	} else if out.Quota != 0 {
		return fieldErr("limits.quota_period")
	}
	return nil
}

func decodeMeUsage(m map[string]json.RawMessage, quota int64, out *MeUsage) error {
	ints := []struct {
		key string
		dst *int64
	}{
		{"registrations", &out.Registrations},
		{"relayed_connections", &out.RelayedConnections},
		{"control_connections", &out.ControlConnections},
		{"bytes_sent", &out.BytesSent},
	}
	for _, f := range ints {
		v, present, ok := fieldInt(m, f.key)
		if !ok || !present {
			return fieldErr("usage." + f.key)
		}
		*f.dst = v
	}
	v, present, ok := fieldInt(m, "quota_used")
	if !ok || (!present && quota > 0) {
		return fieldErr("usage.quota_used")
	}
	if present {
		out.QuotaUsed = &v
	}
	t, present, ok := fieldTime(m, "quota_resets_at")
	if !ok || (!present && quota > 0) {
		return fieldErr("usage.quota_resets_at")
	}
	if present {
		out.QuotaResetsAt = t
	}
	return nil
}

// DecodeNonce decodes and checks the body of a successful POST /v2/nonces.
func DecodeNonce(data []byte) (NonceResponse, error) {
	var out NonceResponse
	m, err := asObject(data)
	if err != nil {
		return out, err
	}
	nonce, present, ok := fieldString(m, "nonce")
	if !ok || !present || !ValidNonce(nonce) {
		return out, fieldErr("nonce")
	}
	expires, present, ok := fieldInt(m, "expires_in_ms")
	if !ok || !present {
		return out, fieldErr("expires_in_ms")
	}
	out.Nonce, out.ExpiresInMS = nonce, expires
	return out, nil
}

// DecodeDialResponse decodes and checks the answer to a successful POST /v2/dials.
func DecodeDialResponse(data []byte) (DialResponse, error) {
	var out DialResponse
	m, err := asObject(data)
	if err != nil {
		return out, err
	}
	dialID, present, ok := fieldString(m, "dial_id")
	if !ok || !present || !ValidID(dialID) {
		return out, fieldErr("dial_id")
	}
	token, present, ok := fieldString(m, "token")
	if !ok || !present || !ValidToken(token) {
		return out, fieldErr("token")
	}
	expires, present, ok := fieldInt(m, "expires_in_ms")
	if !ok || !present {
		return out, fieldErr("expires_in_ms")
	}
	endpoints, present, err := decodeEndpoints(m, "endpoints")
	if err != nil {
		return out, err
	}
	if !present {
		return out, fieldErr("endpoints")
	}
	address, present, ok := fieldString(m, "address")
	if !ok || !present || !validCanonical(address) {
		return out, fieldErr("address")
	}
	out.DialID, out.Token, out.ExpiresInMS = dialID, token, expires
	out.Endpoints, out.Address = endpoints, address
	return out, nil
}

// DecodeAcceptResponse decodes and checks the answer to a successful accept.
func DecodeAcceptResponse(data []byte) (AcceptResponse, error) {
	var out AcceptResponse
	m, err := asObject(data)
	if err != nil {
		return out, err
	}
	token, present, ok := fieldString(m, "token")
	if !ok || !present || !ValidToken(token) {
		return out, fieldErr("token")
	}
	expires, present, ok := fieldInt(m, "expires_in_ms")
	if !ok || !present {
		return out, fieldErr("expires_in_ms")
	}
	endpoints, present, err := decodeEndpoints(m, "endpoints")
	if err != nil {
		return out, err
	}
	if !present {
		return out, fieldErr("endpoints")
	}
	out.Token, out.ExpiresInMS, out.Endpoints = token, expires, endpoints
	return out, nil
}

// DecodeErrorBody decodes and checks a relay refusal.
func DecodeErrorBody(data []byte) (ErrorBody, error) {
	var out ErrorBody
	m, err := asObject(data)
	if err != nil {
		return out, err
	}
	obj, present, ok := fieldObject(m, "error")
	if !ok || !present {
		return out, fieldErr("code")
	}
	codeText, present, ok := fieldString(obj, "code")
	if !ok || !present || !ValidCodeForm(codeText) {
		return out, fieldErr("code")
	}
	obj2 := ErrorObject{Code: Code(codeText)}
	message, _, _ := fieldString(obj, "message")
	obj2.Message = message

	limit, limitPresent, ok := fieldString(obj, "limit")
	if !ok {
		return out, fieldErr("limit")
	}
	if limitPresent {
		if !validLimit(limit) {
			return out, fieldErr("limit")
		}
		obj2.Limit = Limit(limit)
	}
	switch obj2.Code {
	case CodeUserLimit, CodeRelayFull:
		if !limitPresent {
			return out, fieldErr("limit")
		}
	}

	if v, present, ok := fieldInt(obj, "retry_after_ms"); !ok {
		return out, fieldErr("retry_after_ms")
	} else if present {
		obj2.RetryAfterMS = &v
	}
	if t, present, ok := fieldTime(obj, "resets_at"); !ok {
		return out, fieldErr("resets_at")
	} else if present {
		obj2.ResetsAt = t
	} else if obj2.Code == CodeQuotaExhausted {
		return out, fieldErr("resets_at")
	}
	if address, present, ok := fieldString(obj, "canonical_address"); !ok {
		return out, fieldErr("canonical_address")
	} else if present {
		if !validCanonical(address) {
			return out, fieldErr("canonical_address")
		}
		obj2.CanonicalAddress = address
	} else if obj2.Code == CodeAddressMismatch {
		return out, fieldErr("canonical_address")
	}
	if cause, present, ok := fieldString(obj, "cause"); !ok {
		return out, fieldErr("cause")
	} else if present {
		if !validCause(cause) {
			return out, fieldErr("cause")
		}
		obj2.Cause = cause
	} else if obj2.Code == CodeTargetUnavailable {
		return out, fieldErr("cause")
	}
	if detail, present, ok := fieldString(obj, "detail"); !ok {
		return out, fieldErr("detail")
	} else if present {
		if !validDetail(detail) {
			return out, fieldErr("detail")
		}
		obj2.Detail = detail
	} else if obj2.Code == CodeBadRegistration {
		return out, fieldErr("detail")
	}
	if entries, present, ok := fieldArray(obj, "supported"); !ok {
		return out, fieldErr("supported")
	} else if present {
		versions, err := intArray(entries, "supported")
		if err != nil {
			return out, err
		}
		obj2.Supported = versions
	} else if obj2.Code == CodeUnsupportedVersion {
		return out, fieldErr("supported")
	}
	out.Error = obj2
	return out, nil
}

// DecodeEvent decodes and checks one registration-stream event. It returns
// ErrUnknownEvent for a name this version does not define.
func DecodeEvent(name string, data []byte) (Event, error) {
	switch name {
	case EventRegistered:
		return decodeRegistered(data)
	case EventHeartbeat:
		return decodeHeartbeat(data)
	case EventDial:
		return decodeDial(data)
	case EventDialCancelled:
		return decodeDialCancelled(data)
	case EventDialRefused:
		return decodeDialRefused(data)
	case EventSuperseded:
		if _, err := asObject(data); err != nil {
			return nil, err
		}
		return Superseded{}, nil
	case EventKeyInvalid:
		return decodeKeyInvalid(data)
	case EventClosing:
		return decodeClosing(data)
	}
	return nil, ErrUnknownEvent
}

func decodeRegistered(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	registrationID, present, ok := fieldString(m, "registration_id")
	if !ok || !present || !ValidID(registrationID) {
		return nil, fieldErr("registration_id")
	}
	rendezvousID, present, ok := fieldString(m, "rendezvous_id")
	if !ok || !present || !ValidRendezvousID(rendezvousID) {
		return nil, fieldErr("rendezvous_id")
	}
	address, present, ok := fieldString(m, "address")
	if !ok || !present || !validCanonical(address) {
		return nil, fieldErr("address")
	}
	heartbeat, present, ok := fieldInt(m, "heartbeat_interval_ms")
	if !ok || !present {
		return nil, fieldErr("heartbeat_interval_ms")
	}
	timeout, present, ok := fieldInt(m, "registration_timeout_ms")
	if !ok || !present {
		return nil, fieldErr("registration_timeout_ms")
	}
	return Registered{
		RegistrationID:        registrationID,
		RendezvousID:          rendezvousID,
		Address:               address,
		HeartbeatIntervalMS:   heartbeat,
		RegistrationTimeoutMS: timeout,
	}, nil
}

func decodeHeartbeat(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	at, present, ok := fieldTime(m, "time")
	if !ok || !present {
		return nil, fieldErr("time")
	}
	return Heartbeat{Time: *at}, nil
}

func decodeDial(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	dialID, present, ok := fieldString(m, "dial_id")
	if !ok || !present || !ValidID(dialID) {
		return nil, fieldErr("dial_id")
	}
	dialerTag, present, ok := fieldString(m, "dialer_tag")
	if !ok || !present || !ValidID(dialerTag) {
		return nil, fieldErr("dialer_tag")
	}
	expires, present, ok := fieldInt(m, "expires_in_ms")
	if !ok || !present {
		return nil, fieldErr("expires_in_ms")
	}
	endpoints, present, err := decodeEndpoints(m, "endpoints")
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, fieldErr("endpoints")
	}
	purpose, present, ok := fieldString(m, "purpose")
	if !ok || !present || !ValidPurpose(Purpose(purpose)) {
		return nil, fieldErr("purpose")
	}
	return Dial{DialID: dialID, DialerTag: dialerTag, ExpiresInMS: expires, Endpoints: endpoints, Purpose: Purpose(purpose)}, nil
}

func decodeDialCancelled(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	dialID, present, ok := fieldString(m, "dial_id")
	if !ok || !present || !ValidID(dialID) {
		return nil, fieldErr("dial_id")
	}
	reason, present, ok := fieldString(m, "reason")
	if !ok || !present || reason != ReasonDialerGone {
		return nil, fieldErr("reason")
	}
	return DialCancelled{DialID: dialID, Reason: reason}, nil
}

func decodeDialRefused(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	limit, present, ok := fieldString(m, "limit")
	if !ok || !present {
		return nil, fieldErr("limit")
	}
	switch Limit(limit) {
	case LimitRelayedConnections, LimitQuota:
	default:
		return nil, fieldErr("limit")
	}
	dialerTag, present, ok := fieldString(m, "dialer_tag")
	if !ok || !present || !ValidID(dialerTag) {
		return nil, fieldErr("dialer_tag")
	}
	return DialRefused{Limit: Limit(limit), DialerTag: dialerTag}, nil
}

func decodeKeyInvalid(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	code, present, ok := fieldString(m, "code")
	if !ok || !present {
		return nil, fieldErr("code")
	}
	switch Code(code) {
	case CodeKeyRevoked, CodeUserDisabled, CodeKeyUnknown:
	default:
		return nil, fieldErr("code")
	}
	return KeyInvalid{Code: Code(code)}, nil
}

func decodeClosing(data []byte) (Event, error) {
	m, err := asObject(data)
	if err != nil {
		return nil, err
	}
	reason, present, ok := fieldString(m, "reason")
	if !ok || !present || reason != ReasonRelayStopping {
		return nil, fieldErr("reason")
	}
	return Closing{Reason: reason}, nil
}
