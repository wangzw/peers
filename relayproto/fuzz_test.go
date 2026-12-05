package relayproto

import (
	"errors"
	"testing"
)

// requireFieldError checks that err is a FieldError with a field in allowed and
// the fixed text for that field.
func requireFieldError(t *testing.T, err error, allowed map[string]bool) {
	t.Helper()
	var fe *FieldError
	if !errors.As(err, &fe) {
		t.Fatalf("error = %T %v, want a *FieldError", err, err)
	}
	if !allowed[fe.Field] {
		t.Fatalf("FieldError.Field = %q, not one of the fixed JSON names", fe.Field)
	}
	if want := "protocol error (" + fe.Field + ")"; fe.Error() != want {
		t.Fatalf("FieldError.Error() = %q, want %q", fe.Error(), want)
	}
}

// FuzzDecodeErrorBody checks that a refused error body is one of the fixed
// field errors.
func FuzzDecodeErrorBody(f *testing.F) {
	f.Add([]byte(`{"error":{"code":"user_limit","limit":"registrations"}}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`null`))
	allowed := map[string]bool{
		"body": true, "code": true, "limit": true, "retry_after_ms": true, "resets_at": true,
		"canonical_address": true, "cause": true, "detail": true, "supported": true,
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := DecodeErrorBody(data); err != nil {
			requireFieldError(t, err, allowed)
		}
	})
}

// FuzzDecodeMe checks that a refused me body is one of the fixed field errors.
func FuzzDecodeMe(f *testing.F) {
	f.Add([]byte(testMeJSON))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"limits":[],"usage":null}`))
	allowed := map[string]bool{
		"body": true, "address": true, "user": true, "key_id": true,
		"limits": true, "usage": true,
		"limits.registrations": true, "limits.relayed_connections": true,
		"limits.control_connections": true, "limits.attempts_per_minute": true,
		"limits.dials_per_target_per_minute": true, "limits.bandwidth": true,
		"limits.quota": true, "limits.quota_period": true,
		"usage.registrations": true, "usage.relayed_connections": true,
		"usage.control_connections": true, "usage.bytes_sent": true,
		"usage.quota_used": true, "usage.quota_resets_at": true,
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := DecodeMe(data); err != nil {
			requireFieldError(t, err, allowed)
		}
	})
}

// FuzzDecodeEvent checks that a refused event is ErrUnknownEvent or one of the
// fixed field errors.
func FuzzDecodeEvent(f *testing.F) {
	f.Add(EventRegistered, []byte(`{"registration_id":"`+testID()+`","rendezvous_id":"0123456789abcdefghjkmnpqrstvwxyz","address":"relay.example.net:443","heartbeat_interval_ms":15000,"registration_timeout_ms":45000}`))
	f.Add(EventHeartbeat, []byte(`{"time":"2026-01-01T00:00:00Z"}`))
	f.Add(EventDial, []byte(`{"dial_id":"`+testID()+`","dialer_tag":"`+testID()+`","expires_in_ms":1,"endpoints":[]}`))
	f.Add(EventDialCancelled, []byte(`{"dial_id":"`+testID()+`","reason":"dialer_gone"}`))
	f.Add(EventDialRefused, []byte(`{"limit":"quota","dialer_tag":"`+testID()+`"}`))
	f.Add(EventSuperseded, []byte(`{}`))
	f.Add(EventKeyInvalid, []byte(`{"code":"key_revoked"}`))
	f.Add(EventClosing, []byte(`{"reason":"relay_stopping"}`))
	f.Add("future_event", []byte(`{}`))
	allowed := map[string]bool{
		"body": true, "registration_id": true, "rendezvous_id": true, "address": true,
		"heartbeat_interval_ms": true, "registration_timeout_ms": true, "time": true,
		"dial_id": true, "dialer_tag": true, "expires_in_ms": true, "endpoints": true,
		"reason": true, "limit": true, "code": true,
	}
	f.Fuzz(func(t *testing.T, name string, data []byte) {
		_, err := DecodeEvent(name, data)
		if err == nil || errors.Is(err, ErrUnknownEvent) {
			return
		}
		requireFieldError(t, err, allowed)
	})
}
