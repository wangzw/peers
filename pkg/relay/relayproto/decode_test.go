package relayproto

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testToken() string {
	return TokenPrefix + strings.Repeat("A", 78)
}

func testID() string {
	return strings.Repeat("A", 22)
}

func testNonce() string {
	return strings.Repeat("A", 43)
}

func wantFieldError(t *testing.T, err error, field string) {
	t.Helper()
	var fe *FieldError
	if !errors.As(err, &fe) {
		t.Fatalf("error = %v, want a FieldError for %q", err, field)
	}
	if fe.Field != field {
		t.Fatalf("FieldError.Field = %q, want %q", fe.Field, field)
	}
}

// without returns body with the dotted field path removed.
func without(t *testing.T, body, field string) string {
	t.Helper()
	var root map[string]any
	if err := json.Unmarshal([]byte(body), &root); err != nil {
		t.Fatalf("parsing the test body: %v", err)
	}
	parts := strings.Split(field, ".")
	obj := root
	for _, part := range parts[:len(parts)-1] {
		next, ok := obj[part].(map[string]any)
		if !ok {
			t.Fatalf("%q is not an object in the test body", part)
		}
		obj = next
	}
	delete(obj, parts[len(parts)-1])
	data, err := json.Marshal(root)
	if err != nil {
		t.Fatalf("marshaling the test body: %v", err)
	}
	return string(data)
}

const testMeJSON = `{
  "address": "relay.example.net:443",
  "user": "alice",
  "key_id": "7k2m9x4q",
  "limits": {
    "registrations": 64,
    "relayed_connections": 32,
    "control_connections": 256,
    "attempts_per_minute": 600,
    "dials_per_target_per_minute": 120,
    "bandwidth": 1048576,
    "quota": 0,
    "quota_period": "month"
  },
  "usage": {
    "registrations": 1,
    "relayed_connections": 3,
    "control_connections": 2,
    "bytes_sent": 123456789,
    "quota_used": 0,
    "quota_resets_at": "2027-01-01T00:00:00Z"
  }
}`

func TestDecodeInfo(t *testing.T) {
	out, err := DecodeInfo([]byte(`{"versions":[2],"future":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(out.Versions, []int{2}) {
		t.Fatalf("Versions = %v, want [2]", out.Versions)
	}
	for _, tc := range []struct{ body, field string }{
		{`{}`, "versions"},
		{`{"versions":null}`, "versions"},
		{`{"versions":[2.5]}`, "versions"},
		{`{"versions":[-1]}`, "versions"},
		{`{"versions":["2"]}`, "versions"},
		{`{"versions":[9007199254740992]}`, "versions"},
		{`[]`, "body"},
		{`null`, "body"},
		{`{"versions":[2]} x`, "body"},
		{``, "body"},
	} {
		_, err := DecodeInfo([]byte(tc.body))
		wantFieldError(t, err, tc.field)
	}
}

func TestDecodeMe(t *testing.T) {
	out, err := DecodeMe([]byte(testMeJSON))
	if err != nil {
		t.Fatal(err)
	}
	if out.Address != "relay.example.net:443" || out.User != "alice" || out.KeyID != "7k2m9x4q" {
		t.Fatalf("decoded identity = %q %q %q", out.Address, out.User, out.KeyID)
	}
	if out.Limits.Registrations != 64 || out.Limits.QuotaPeriod != "month" {
		t.Fatalf("decoded limits = %+v", out.Limits)
	}
	if out.Usage.BytesSent != 123456789 || out.Usage.QuotaUsed == nil || *out.Usage.QuotaUsed != 0 {
		t.Fatalf("decoded usage = %+v", out.Usage)
	}
	if out.Usage.QuotaResetsAt == nil || !out.Usage.QuotaResetsAt.Equal(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("decoded quota_resets_at = %v", out.Usage.QuotaResetsAt)
	}

	tests := []struct{ name, old, new, field string }{
		{"address", `"relay.example.net:443"`, `"Relay.example.net:443"`, "address"},
		{"user", `"alice"`, `"Alice"`, "user"},
		{"key id", `"7k2m9x4q"`, `"7k2m9x4"`, "key_id"},
		{"limits object", `"limits": {`, `"future": 0, "limits2": {`, "limits"},
		{"negative limit", `"registrations": 64`, `"registrations": -1`, "limits.registrations"},
		{"fractional limit", `"registrations": 64`, `"registrations": 1.5`, "limits.registrations"},
		{"over-range limit", `"registrations": 64`, `"registrations": 9007199254740992`, "limits.registrations"},
		{"quota period", `"quota_period": "month"`, `"quota_period": "year"`, "limits.quota_period"},
		{"bytes sent", `"bytes_sent": 123456789`, `"bytes_sent": "x"`, "usage.bytes_sent"},
		{"time offset", `"2027-01-01T00:00:00Z"`, `"2027-01-01T00:00:00+01:00"`, "usage.quota_resets_at"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(testMeJSON, tc.old, tc.new, 1)
			_, err := DecodeMe([]byte(body))
			wantFieldError(t, err, tc.field)
		})
	}

	for _, field := range []string{
		"limits.registrations",
		"limits.relayed_connections",
		"limits.control_connections",
		"limits.attempts_per_minute",
		"limits.dials_per_target_per_minute",
		"limits.bandwidth",
		"limits.quota",
		"usage.registrations",
		"usage.relayed_connections",
		"usage.control_connections",
		"usage.bytes_sent",
	} {
		t.Run("missing "+field, func(t *testing.T) {
			_, err := DecodeMe([]byte(without(t, testMeJSON, field)))
			wantFieldError(t, err, field)
		})
	}

	t.Run("usage object missing", func(t *testing.T) {
		_, err := DecodeMe([]byte(without(t, testMeJSON, "usage")))
		wantFieldError(t, err, "usage")
	})
	t.Run("quota used form", func(t *testing.T) {
		body := strings.Replace(testMeJSON, `"quota_used": 0`, `"quota_used": "x"`, 1)
		_, err := DecodeMe([]byte(body))
		wantFieldError(t, err, "usage.quota_used")
	})

	quotaSet := strings.Replace(testMeJSON, `"quota": 0`, `"quota": 1`, 1)
	t.Run("quota used missing while quota is set", func(t *testing.T) {
		_, err := DecodeMe([]byte(without(t, quotaSet, "usage.quota_used")))
		wantFieldError(t, err, "usage.quota_used")
	})
	t.Run("quota resets at missing while quota is set", func(t *testing.T) {
		_, err := DecodeMe([]byte(without(t, quotaSet, "usage.quota_resets_at")))
		wantFieldError(t, err, "usage.quota_resets_at")
	})
	t.Run("quota used and resets absent while quota is zero", func(t *testing.T) {
		body := without(t, without(t, testMeJSON, "usage.quota_used"), "usage.quota_resets_at")
		out, err := DecodeMe([]byte(body))
		if err != nil {
			t.Fatalf("DecodeMe() = %v, want nil", err)
		}
		if out.Usage.QuotaUsed != nil || out.Usage.QuotaResetsAt != nil {
			t.Fatalf("quota fields = %v %v, want nil", out.Usage.QuotaUsed, out.Usage.QuotaResetsAt)
		}
	})

	t.Run("quota period absent while quota is zero", func(t *testing.T) {
		body := strings.Replace(testMeJSON, ",\n    \"quota_period\": \"month\"", "", 1)
		if _, err := DecodeMe([]byte(body)); err != nil {
			t.Fatalf("DecodeMe() = %v, want nil", err)
		}
	})
	t.Run("quota period absent while quota is set", func(t *testing.T) {
		body := strings.Replace(testMeJSON, ",\n    \"quota_period\": \"month\"", "", 1)
		body = strings.Replace(body, `"quota": 0`, `"quota": 1`, 1)
		_, err := DecodeMe([]byte(body))
		wantFieldError(t, err, "limits.quota_period")
	})
}

func TestDecodeNonce(t *testing.T) {
	out, err := DecodeNonce([]byte(`{"nonce":"` + testNonce() + `","expires_in_ms":30000}`))
	if err != nil {
		t.Fatal(err)
	}
	if out.Nonce != testNonce() || out.ExpiresInMS != 30000 {
		t.Fatalf("decoded = %+v", out)
	}
	for _, tc := range []struct{ body, field string }{
		{`{}`, "nonce"},
		{`{"nonce":"` + strings.Repeat("A", 42) + `"}`, "nonce"},
		{`{"nonce":"` + testNonce() + `"}`, "expires_in_ms"},
		{`{"nonce":"` + testNonce() + `","expires_in_ms":-1}`, "expires_in_ms"},
		{`{"nonce":"` + testNonce() + `","expires_in_ms":1.5}`, "expires_in_ms"},
	} {
		_, err := DecodeNonce([]byte(tc.body))
		wantFieldError(t, err, tc.field)
	}
}

const testEndpointJSON = `{"protocol":"websocket","url":"wss://relay.example.net:443/v2/connect"}`

func dialJSON(endpoints string) string {
	return `{"dial_id":"` + testID() + `","token":"` + testToken() + `","expires_in_ms":15000,"endpoints":` + endpoints + `,"address":"relay.example.net:443"}`
}

func TestDecodeDialResponse(t *testing.T) {
	out, err := DecodeDialResponse([]byte(dialJSON("[" + testEndpointJSON + "]")))
	if err != nil {
		t.Fatal(err)
	}
	if out.DialID != testID() || out.Token != testToken() || out.ExpiresInMS != 15000 || out.Address != "relay.example.net:443" {
		t.Fatalf("decoded = %+v", out)
	}
	if len(out.Endpoints) != 1 || out.Endpoints[0].Protocol != ProtocolWebSocket {
		t.Fatalf("endpoints = %+v", out.Endpoints)
	}

	entries := make([]string, 9)
	for i := range entries {
		entries[i] = testEndpointJSON
	}
	for _, tc := range []struct{ name, body, field string }{
		{"dial id", strings.Replace(dialJSON("["+testEndpointJSON+"]"), `"dial_id":"`+testID()+`"`, `"dial_id":"short"`, 1), "dial_id"},
		{"token", strings.Replace(dialJSON("["+testEndpointJSON+"]"), `"token":"`+testToken()+`"`, `"token":"prt_short"`, 1), "token"},
		{"expires", strings.Replace(dialJSON("["+testEndpointJSON+"]"), `"expires_in_ms":15000`, `"expires_in_ms":-1`, 1), "expires_in_ms"},
		{"nine endpoints", dialJSON("[" + strings.Join(entries, ",") + "]"), "endpoints"},
		{"endpoints missing", without(t, dialJSON("["+testEndpointJSON+"]"), "endpoints"), "endpoints"},
		{"address", strings.Replace(dialJSON("["+testEndpointJSON+"]"), `"relay.example.net:443"`, `"Relay.example.net:443"`, 1), "address"},
		{"endpoints type", dialJSON(`"x"`), "endpoints"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeDialResponse([]byte(tc.body))
			wantFieldError(t, err, tc.field)
		})
	}

	t.Run("eight endpoints decode", func(t *testing.T) {
		eight := make([]string, 8)
		for i := range eight {
			eight[i] = testEndpointJSON
		}
		out, err := DecodeDialResponse([]byte(dialJSON("[" + strings.Join(eight, ",") + "]")))
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Endpoints) != 8 {
			t.Fatalf("endpoints = %d, want 8", len(out.Endpoints))
		}
	})

	t.Run("an endpoint at the bounds is kept", func(t *testing.T) {
		protocol := strings.Repeat("a", 32)
		url := "wss://" + strings.Repeat("x", 512-len("wss://"))
		body := dialJSON(`[{"protocol":"` + protocol + `","url":"` + url + `"}]`)
		out, err := DecodeDialResponse([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Endpoints) != 1 || out.Endpoints[0].Protocol != protocol || out.Endpoints[0].URL != url {
			t.Fatalf("endpoints = %+v, want the endpoint at the bounds", out.Endpoints)
		}
	})

	t.Run("an endpoint over a bound is dropped", func(t *testing.T) {
		protocol := strings.Repeat("a", 33)
		out, err := DecodeDialResponse([]byte(dialJSON(`[{"protocol":"` + protocol + `","url":"wss://relay.example.net:443/v2/connect"}]`)))
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Endpoints) != 0 {
			t.Fatalf("endpoints = %+v, want the protocol over 32 characters dropped", out.Endpoints)
		}
	})

	t.Run("entries over the bounds are dropped", func(t *testing.T) {
		longURL := strings.Repeat("x", 513)
		endpoints := `[` +
			`{"protocol":"Web","url":"wss://relay.example.net:443/v2/connect"},` +
			`{"protocol":"websocket","url":"` + longURL + `"},` +
			testEndpointJSON + `]`
		out, err := DecodeDialResponse([]byte(dialJSON(endpoints)))
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Endpoints) != 1 || out.Endpoints[0].URL != "wss://relay.example.net:443/v2/connect" {
			t.Fatalf("endpoints = %+v, want the one valid entry", out.Endpoints)
		}
	})
}

func TestDecodeAcceptResponse(t *testing.T) {
	body := `{"token":"` + testToken() + `","expires_in_ms":15000,"endpoints":[` + testEndpointJSON + `]}`
	out, err := DecodeAcceptResponse([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if out.Token != testToken() || out.ExpiresInMS != 15000 || len(out.Endpoints) != 1 {
		t.Fatalf("decoded = %+v", out)
	}
	entries := make([]string, 9)
	for i := range entries {
		entries[i] = testEndpointJSON
	}
	for _, tc := range []struct{ name, body, field string }{
		{"token", strings.Replace(body, `"token":"`+testToken()+`"`, `"token":"prt_short"`, 1), "token"},
		{"expires", strings.Replace(body, `"expires_in_ms":15000`, `"expires_in_ms":-1`, 1), "expires_in_ms"},
		{"expires missing", without(t, body, "expires_in_ms"), "expires_in_ms"},
		{"endpoints missing", without(t, body, "endpoints"), "endpoints"},
		{"endpoints type", `{"token":"` + testToken() + `","expires_in_ms":15000,"endpoints":"x"}`, "endpoints"},
		{"nine endpoints", `{"token":"` + testToken() + `","expires_in_ms":1,"endpoints":[` + strings.Join(entries, ",") + `]}`, "endpoints"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeAcceptResponse([]byte(tc.body))
			wantFieldError(t, err, tc.field)
		})
	}
}

func errorJSON(body string) string {
	return `{"error":` + body + `}`
}

func TestDecodeErrorBody(t *testing.T) {
	out, err := DecodeErrorBody([]byte(`{"error":{"code":"user_limit","message":"relay user has 32 relayed connections","limit":"relayed_connections","retry_after_ms":0}}`))
	if err != nil {
		t.Fatal(err)
	}
	if out.Error.Code != CodeUserLimit || out.Error.Limit != LimitRelayedConnections {
		t.Fatalf("decoded = %+v", out.Error)
	}
	if out.Error.RetryAfterMS == nil || *out.Error.RetryAfterMS != 0 {
		t.Fatalf("retry_after_ms = %v, want a pointer to 0", out.Error.RetryAfterMS)
	}

	t.Run("unknown code of valid form", func(t *testing.T) {
		out, err := DecodeErrorBody([]byte(errorJSON(`{"code":"future_code","message":"x"}`)))
		if err != nil {
			t.Fatal(err)
		}
		if out.Error.Code != Code("future_code") || out.Error.Code.Status() != 0 {
			t.Fatalf("decoded = %+v, status = %d", out.Error, out.Error.Code.Status())
		}
	})

	for _, tc := range []struct{ name, body, field string }{
		{"missing error", `{}`, "code"},
		{"null error", `{"error":null}`, "code"},
		{"missing code", errorJSON(`{"message":"x"}`), "code"},
		{"invalid code form", errorJSON(`{"code":"Bad Code"}`), "code"},
		{"address required", errorJSON(`{"code":"address_mismatch"}`), "canonical_address"},
		{"cause required", errorJSON(`{"code":"target_unavailable"}`), "cause"},
		{"detail required", errorJSON(`{"code":"bad_registration"}`), "detail"},
		{"limit required", errorJSON(`{"code":"user_limit"}`), "limit"},
		{"relay limit required", errorJSON(`{"code":"relay_full"}`), "limit"},
		{"resets required", errorJSON(`{"code":"quota_exhausted"}`), "resets_at"},
		{"supported required", errorJSON(`{"code":"unsupported_version"}`), "supported"},
		{"unknown limit", errorJSON(`{"code":"user_limit","limit":"nope"}`), "limit"},
		{"negative retry", errorJSON(`{"code":"rate_limited","retry_after_ms":-1}`), "retry_after_ms"},
		{"time offset", errorJSON(`{"code":"quota_exhausted","resets_at":"2027-01-01T00:00:00+01:00"}`), "resets_at"},
		{"non-canonical address", errorJSON(`{"code":"address_mismatch","canonical_address":"Relay.example.net:443"}`), "canonical_address"},
		{"unknown cause", errorJSON(`{"code":"target_unavailable","cause":"later"}`), "cause"},
		{"unknown detail", errorJSON(`{"code":"bad_registration","detail":"other"}`), "detail"},
		{"bad supported", errorJSON(`{"code":"unsupported_version","supported":["2"]}`), "supported"},
		{"body", `[]`, "body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeErrorBody([]byte(tc.body))
			wantFieldError(t, err, tc.field)
		})
	}

	for _, body := range []string{
		errorJSON(`{"code":"address_mismatch","canonical_address":"relay.example.net:443"}`),
		errorJSON(`{"code":"target_unavailable","cause":"no_answer"}`),
		errorJSON(`{"code":"bad_registration","detail":"signature"}`),
		errorJSON(`{"code":"user_limit","limit":"registrations","retry_after_ms":5}`),
		errorJSON(`{"code":"relay_full","limit":"max_connections"}`),
		errorJSON(`{"code":"quota_exhausted","resets_at":"2027-01-01T00:00:00Z"}`),
		errorJSON(`{"code":"unsupported_version","supported":[2]}`),
	} {
		if _, err := DecodeErrorBody([]byte(body)); err != nil {
			t.Errorf("DecodeErrorBody(%s) = %v, want nil", body, err)
		}
	}
}

func TestDecodeEvent(t *testing.T) {
	registered := `{"registration_id":"` + testID() + `","rendezvous_id":"0123456789abcdefghjkmnpqrstvwxyz","address":"relay.example.net:443","heartbeat_interval_ms":15000,"registration_timeout_ms":45000}`
	heartbeat := `{"time":"2026-01-01T00:00:00Z"}`
	dial := `{"dial_id":"` + testID() + `","dialer_tag":"` + testID() + `","expires_in_ms":10000,"endpoints":[` + testEndpointJSON + `],"purpose":"link"}`
	dialCancelled := `{"dial_id":"` + testID() + `","reason":"dialer_gone"}`
	dialRefused := `{"limit":"relayed_connections","dialer_tag":"` + testID() + `"}`
	keyInvalid := `{"code":"key_revoked"}`
	closing := `{"reason":"relay_stopping"}`

	tests := []struct {
		name string
		data string
		want Event
	}{
		{EventRegistered, registered, Registered{RegistrationID: testID(), RendezvousID: "0123456789abcdefghjkmnpqrstvwxyz", Address: "relay.example.net:443", HeartbeatIntervalMS: 15000, RegistrationTimeoutMS: 45000}},
		{EventHeartbeat, heartbeat, Heartbeat{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{EventDial, dial, Dial{DialID: testID(), DialerTag: testID(), ExpiresInMS: 10000, Endpoints: []Endpoint{{Protocol: ProtocolWebSocket, URL: "wss://relay.example.net:443/v2/connect"}}, Purpose: PurposeLink}},
		{EventDialCancelled, dialCancelled, DialCancelled{DialID: testID(), Reason: ReasonDialerGone}},
		{EventDialRefused, dialRefused, DialRefused{Limit: LimitRelayedConnections, DialerTag: testID()}},
		{EventSuperseded, `{}`, Superseded{}},
		{EventKeyInvalid, keyInvalid, KeyInvalid{Code: CodeKeyRevoked}},
		{EventClosing, closing, Closing{Reason: ReasonRelayStopping}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DecodeEvent(tt.name, []byte(tt.data))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("DecodeEvent(%s) = %+v, want %+v", tt.name, got, tt.want)
			}
		})
	}

	if _, err := DecodeEvent("future_event", []byte(`{}`)); !errors.Is(err, ErrUnknownEvent) {
		t.Fatalf("DecodeEvent(unknown) = %v, want ErrUnknownEvent", err)
	}

	for _, tc := range []struct{ name, event, data, field string }{
		{"registered id", EventRegistered, strings.Replace(registered, `"registration_id":"`+testID()+`"`, `"registration_id":"short"`, 1), "registration_id"},
		{"registered rendezvous id", EventRegistered, strings.Replace(registered, `"0123456789abcdefghjkmnpqrstvwxyz"`, `"0123456789ABCDEFGHJKMNPQRSTVWXYZ"`, 1), "rendezvous_id"},
		{"registered address", EventRegistered, strings.Replace(registered, `"relay.example.net:443"`, `"Relay.example.net:443"`, 1), "address"},
		{"registered heartbeat", EventRegistered, strings.Replace(registered, `"heartbeat_interval_ms":15000`, `"heartbeat_interval_ms":-1`, 1), "heartbeat_interval_ms"},
		{"registered timeout", EventRegistered, strings.Replace(registered, `"registration_timeout_ms":45000`, `"registration_timeout_ms":-1`, 1), "registration_timeout_ms"},
		{"heartbeat time", EventHeartbeat, `{"time":"2026-01-01T00:00:00+01:00"}`, "time"},
		{"dial id", EventDial, strings.Replace(dial, `"dial_id":"`+testID()+`"`, `"dial_id":"short"`, 1), "dial_id"},
		{"dialer tag", EventDial, strings.Replace(dial, `"dialer_tag":"`+testID()+`"`, `"dialer_tag":"short"`, 1), "dialer_tag"},
		{"dial expires", EventDial, strings.Replace(dial, `"expires_in_ms":10000`, `"expires_in_ms":-1`, 1), "expires_in_ms"},
		{"dial cancel dial id", EventDialCancelled, strings.Replace(dialCancelled, `"dial_id":"`+testID()+`"`, `"dial_id":"short"`, 1), "dial_id"},
		{"dial cancel reason", EventDialCancelled, strings.Replace(dialCancelled, `"dialer_gone"`, `"other"`, 1), "reason"},
		{"dial refused limit", EventDialRefused, strings.Replace(dialRefused, `"relayed_connections"`, `"registrations"`, 1), "limit"},
		{"dial refused dialer tag", EventDialRefused, strings.Replace(dialRefused, `"dialer_tag":"`+testID()+`"`, `"dialer_tag":"short"`, 1), "dialer_tag"},
		{"key invalid code", EventKeyInvalid, strings.Replace(keyInvalid, `"key_revoked"`, `"key_missing"`, 1), "code"},
		{"closing reason", EventClosing, strings.Replace(closing, `"relay_stopping"`, `"other"`, 1), "reason"},
		{"superseded body", EventSuperseded, `[]`, "body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeEvent(tc.event, []byte(tc.data))
			wantFieldError(t, err, tc.field)
		})
	}

	t.Run("registered timeout missing", func(t *testing.T) {
		_, err := DecodeEvent(EventRegistered, []byte(without(t, registered, "registration_timeout_ms")))
		wantFieldError(t, err, "registration_timeout_ms")
	})
	t.Run("dial expires missing", func(t *testing.T) {
		_, err := DecodeEvent(EventDial, []byte(without(t, dial, "expires_in_ms")))
		wantFieldError(t, err, "expires_in_ms")
	})
	t.Run("dial endpoints missing", func(t *testing.T) {
		_, err := DecodeEvent(EventDial, []byte(without(t, dial, "endpoints")))
		wantFieldError(t, err, "endpoints")
	})
	t.Run("dial file purpose", func(t *testing.T) {
		fileDial := strings.Replace(dial, `"purpose":"link"`, `"purpose":"file"`, 1)
		got, err := DecodeEvent(EventDial, []byte(fileDial))
		if err != nil {
			t.Fatal(err)
		}
		if got.(Dial).Purpose != PurposeFile {
			t.Fatalf("DecodeEvent(dial file).Purpose = %q, want %q", got.(Dial).Purpose, PurposeFile)
		}
	})
	t.Run("dial purpose missing", func(t *testing.T) {
		_, err := DecodeEvent(EventDial, []byte(without(t, dial, "purpose")))
		wantFieldError(t, err, "purpose")
	})
	t.Run("dial purpose empty", func(t *testing.T) {
		_, err := DecodeEvent(EventDial, []byte(strings.Replace(dial, `"purpose":"link"`, `"purpose":""`, 1)))
		wantFieldError(t, err, "purpose")
	})
	t.Run("dial purpose unknown", func(t *testing.T) {
		_, err := DecodeEvent(EventDial, []byte(strings.Replace(dial, `"purpose":"link"`, `"purpose":"other"`, 1)))
		wantFieldError(t, err, "purpose")
	})
	t.Run("dial nine endpoints", func(t *testing.T) {
		entries := make([]string, 9)
		for i := range entries {
			entries[i] = testEndpointJSON
		}
		data := `{"dial_id":"` + testID() + `","dialer_tag":"` + testID() + `","expires_in_ms":10000,"endpoints":[` + strings.Join(entries, ",") + `]}`
		_, err := DecodeEvent(EventDial, []byte(data))
		wantFieldError(t, err, "endpoints")
	})
}

func TestDecodeRoundTrip(t *testing.T) {
	retry := int64(0)
	quotaUsed := int64(0)
	resets := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	info := InfoResponse{Versions: []int{2}}
	infoJSON, _ := json.Marshal(info)
	if got, err := DecodeInfo(infoJSON); err != nil || !reflect.DeepEqual(got, info) {
		t.Fatalf("info round trip = %+v, %v", got, err)
	}

	me := MeResponse{
		Address: "relay.example.net:443",
		User:    "alice",
		KeyID:   "7k2m9x4q",
		Limits:  MeLimits{Registrations: 64, RelayedConnections: 32, ControlConnections: 256, AttemptsPerMinute: 600, DialsPerTargetPerMinute: 120, Bandwidth: 1048576, Quota: 0, QuotaPeriod: "month"},
		Usage:   MeUsage{Registrations: 1, RelayedConnections: 3, ControlConnections: 2, BytesSent: 123456789, QuotaUsed: &quotaUsed, QuotaResetsAt: &resets},
	}
	meJSON, _ := json.Marshal(me)
	if got, err := DecodeMe(meJSON); err != nil || !reflect.DeepEqual(got, me) {
		t.Fatalf("me round trip = %+v, %v", got, err)
	}

	nonce := NonceResponse{Nonce: testNonce(), ExpiresInMS: 30000}
	nonceJSON, _ := json.Marshal(nonce)
	if got, err := DecodeNonce(nonceJSON); err != nil || !reflect.DeepEqual(got, nonce) {
		t.Fatalf("nonce round trip = %+v, %v", got, err)
	}

	dial := DialResponse{DialID: testID(), Token: testToken(), ExpiresInMS: 15000, Endpoints: []Endpoint{{Protocol: ProtocolWebSocket, URL: "wss://relay.example.net:443/v2/connect"}}, Address: "relay.example.net:443"}
	dialJSONBytes, _ := json.Marshal(dial)
	if got, err := DecodeDialResponse(dialJSONBytes); err != nil || !reflect.DeepEqual(got, dial) {
		t.Fatalf("dial round trip = %+v, %v", got, err)
	}

	accept := AcceptResponse{Token: testToken(), ExpiresInMS: 15000, Endpoints: []Endpoint{{Protocol: ProtocolWebSocket, URL: "wss://relay.example.net:443/v2/connect"}}}
	acceptJSON, _ := json.Marshal(accept)
	if got, err := DecodeAcceptResponse(acceptJSON); err != nil || !reflect.DeepEqual(got, accept) {
		t.Fatalf("accept round trip = %+v, %v", got, err)
	}

	errorBody := ErrorBody{Error: ErrorObject{Code: CodeUserLimit, Message: "m", Limit: LimitRelayedConnections, RetryAfterMS: &retry}}
	errorJSONBytes, _ := json.Marshal(errorBody)
	if got, err := DecodeErrorBody(errorJSONBytes); err != nil || !reflect.DeepEqual(got, errorBody) {
		t.Fatalf("error round trip = %+v, %v", got, err)
	}

	events := []struct {
		name string
		in   Event
	}{
		{EventRegistered, Registered{RegistrationID: testID(), RendezvousID: "0123456789abcdefghjkmnpqrstvwxyz", Address: "relay.example.net:443", HeartbeatIntervalMS: 15000, RegistrationTimeoutMS: 45000}},
		{EventHeartbeat, Heartbeat{Time: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{EventDial, Dial{DialID: testID(), DialerTag: testID(), ExpiresInMS: 10000, Endpoints: []Endpoint{{Protocol: ProtocolWebSocket, URL: "wss://relay.example.net:443/v2/connect"}}, Purpose: PurposeLink}},
		{EventDialCancelled, DialCancelled{DialID: testID(), Reason: ReasonDialerGone}},
		{EventDialRefused, DialRefused{Limit: LimitQuota, DialerTag: testID()}},
		{EventSuperseded, Superseded{}},
		{EventKeyInvalid, KeyInvalid{Code: CodeUserDisabled}},
		{EventClosing, Closing{Reason: ReasonRelayStopping}},
	}
	for _, tt := range events {
		data, err := json.Marshal(tt.in)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeEvent(tt.name, data)
		if err != nil || !reflect.DeepEqual(got, tt.in) {
			t.Errorf("%s round trip = %+v, %v; want %+v", tt.name, got, err, tt.in)
		}
	}
}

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
	f.Add(EventDial, []byte(`{"dial_id":"`+testID()+`","dialer_tag":"`+testID()+`","expires_in_ms":1,"endpoints":[],"purpose":"link"}`))
	f.Add(EventDial, []byte(`{"dial_id":"`+testID()+`","dialer_tag":"`+testID()+`","expires_in_ms":1,"endpoints":[]}`))
	f.Add(EventDial, []byte(`{"dial_id":"`+testID()+`","dialer_tag":"`+testID()+`","expires_in_ms":1,"endpoints":[],"purpose":"other"}`))
	f.Add(EventDialCancelled, []byte(`{"dial_id":"`+testID()+`","reason":"dialer_gone"}`))
	f.Add(EventDialRefused, []byte(`{"limit":"quota","dialer_tag":"`+testID()+`"}`))
	f.Add(EventSuperseded, []byte(`{}`))
	f.Add(EventKeyInvalid, []byte(`{"code":"key_revoked"}`))
	f.Add(EventClosing, []byte(`{"reason":"relay_stopping"}`))
	f.Add("future_event", []byte(`{}`))
	allowed := map[string]bool{
		"body": true, "registration_id": true, "rendezvous_id": true, "address": true,
		"heartbeat_interval_ms": true, "registration_timeout_ms": true, "time": true,
		"dial_id": true, "dialer_tag": true, "expires_in_ms": true, "endpoints": true, "purpose": true,
		"reason": true, "limit": true, "code": true,
	}
	f.Fuzz(func(t *testing.T, name string, data []byte) {
		event, err := DecodeEvent(name, data)
		if err != nil {
			if errors.Is(err, ErrUnknownEvent) {
				return
			}
			requireFieldError(t, err, allowed)
			return
		}
		if dial, ok := event.(Dial); ok && !ValidPurpose(dial.Purpose) {
			t.Fatalf("DecodeEvent accepted a dial with purpose %q", dial.Purpose)
		}
	})
}
