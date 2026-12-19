package broker

import (
	"context"
	"fmt"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"strings"
	"testing"
	"time"
)

// TestGetConfigAll checks that an empty key returns every entry in key order
// with the current values.
func TestGetConfigAll(t *testing.T) {
	tb := newTestBroker(t)
	delete(tb.cfg.values, "log.level")
	tb.cfg.values["broker.alias"] = config.Value{Kind: config.KindString, String: "build-box"}
	tb.cfg.values["broker.listen"] = config.Value{Kind: config.KindString, String: "127.0.0.1:7000"}
	tb.cfg.values["broker.offline"] = config.Value{Kind: config.KindBool, Bool: false}
	tb.cfg.values["broker.public"] = config.Value{Kind: config.KindBool, Bool: true}
	tb.cfg.values["topics.auto_join"] = config.Value{Kind: config.KindBool, Bool: true}

	resp, err := tb.b.GetConfig(context.Background(), &localpb.GetConfigRequest{})
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}

	want := []*localpb.ConfigEntry{
		{Key: "broker.alias", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "build-box"}}},
		{Key: "broker.listen", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "127.0.0.1:7000"}}},
		{Key: "broker.max_agents_per_account", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_IntValue{IntValue: 256}}},
		{Key: "broker.offline", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: false}}},
		{Key: "broker.public", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}},
		{Key: "broker.session_scan_interval", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_DurationValue{DurationValue: durationpb.New(30 * time.Second)}}},
		{Key: "topics.auto_join", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}},
	}
	got := resp.GetEntries()
	if len(got) != len(want) {
		t.Fatalf("entries = %d, want %d: %v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].GetKey() != want[i].GetKey() {
			t.Errorf("entry %d key = %q, want %q", i, got[i].GetKey(), want[i].GetKey())
			continue
		}
		if !proto.Equal(got[i].GetValue(), want[i].GetValue()) {
			t.Errorf("entry %q value = %v, want %v", got[i].GetKey(), got[i].GetValue(), want[i].GetValue())
		}
	}
}

// TestGetConfigSecretOnlySaysSet checks that a secret key is reported only as
// set, never with its value.
func TestGetConfigSecretOnlySaysSet(t *testing.T) {
	tb := newTestBroker(t)
	const secret = "S3CR3T-do-not-leak"
	tb.cfg.secretKeys["pairing.static_key"] = true
	tb.cfg.values["pairing.static_key"] = config.Value{Kind: config.KindSecret, String: secret}

	resp, err := tb.b.GetConfig(context.Background(), &localpb.GetConfigRequest{Key: "pairing.static_key"})
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	entries := resp.GetEntries()
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	isSet, ok := entries[0].GetValue().GetValue().(*localpb.ConfigValue_SecretIsSet)
	if !ok {
		t.Fatalf("value oneof = %T, want secret_is_set", entries[0].GetValue().GetValue())
	}
	if !isSet.SecretIsSet {
		t.Error("secret_is_set = false, want true")
	}
	if text := prototext.Format(resp); strings.Contains(text, secret) {
		t.Errorf("response text contains the secret value %q: %s", secret, text)
	}
}

// TestGetConfigUnknownKey checks that an unknown key is an invalid-argument
// error naming the key.
func TestGetConfigUnknownKey(t *testing.T) {
	tb := newTestBroker(t)

	_, err := tb.b.GetConfig(context.Background(), &localpb.GetConfigRequest{Key: "bogus.key"})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	if !strings.Contains(detail.GetMessage(), "bogus.key") {
		t.Errorf("message %q does not name the key", detail.GetMessage())
	}
}

// TestGetConfigUnknownRelay checks that a relay key under a name with no entry
// is invalid-argument with the configuration package's own message.
func TestGetConfigUnknownRelay(t *testing.T) {
	tb := newTestBroker(t)
	relayErr := relayUnknownError{}
	tb.cfg.getErrs["relays.home.address"] = relayErr

	_, err := tb.b.GetConfig(context.Background(), &localpb.GetConfigRequest{Key: "relays.home.address"})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	msg := detail.GetMessage()
	if msg != relayErr.Error() {
		t.Errorf("message = %q, want %q", msg, relayErr.Error())
	}
	if strings.Contains(msg, "unknown configuration key") {
		t.Errorf("message %q reports the key as unknown", msg)
	}
}

// TestGetConfigOneKey checks that a non-empty key returns exactly that entry.
func TestGetConfigOneKey(t *testing.T) {
	tb := newTestBroker(t)

	resp, err := tb.b.GetConfig(context.Background(), &localpb.GetConfigRequest{Key: "broker.alias"})
	if err != nil {
		t.Fatalf("GetConfig: %v", err)
	}
	entries := resp.GetEntries()
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	if entries[0].GetKey() != "broker.alias" {
		t.Errorf("key = %q, want %q", entries[0].GetKey(), "broker.alias")
	}
	s, ok := entries[0].GetValue().GetValue().(*localpb.ConfigValue_StringValue)
	if !ok {
		t.Fatalf("value oneof = %T, want string_value", entries[0].GetValue().GetValue())
	}
	if s.StringValue != "hostA" {
		t.Errorf("string_value = %q, want %q", s.StringValue, "hostA")
	}
}

// TestSetConfigAlias checks that a permitted change reaches Set with the
// initiator and returns the old and new values.
func TestSetConfigAlias(t *testing.T) {
	tb := newTestBroker(t)
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	id, address, uniqueAddress := auditRegister(t, tb, "w")
	if address != "w@hostA" {
		t.Fatalf("registration address = %q, want %q", address, "w@hostA")
	}

	resp, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:     "broker.alias",
		Value:   "build-box",
		AgentId: id,
	})
	if err != nil {
		t.Fatalf("SetConfig: %v", err)
	}

	if len(tb.cfg.setCalls) != 1 {
		t.Fatalf("Set calls = %d, want 1", len(tb.cfg.setCalls))
	}
	call := tb.cfg.setCalls[0]
	wantActor := config.Actor{UIDKnown: true, UID: uint32(os.Geteuid()), Account: "alice", Agent: uniqueAddress}
	if call.Actor != wantActor {
		t.Errorf("Set actor = %+v, want %+v", call.Actor, wantActor)
	}
	if call.Key != "broker.alias" {
		t.Errorf("Set key = %q, want %q", call.Key, "broker.alias")
	}
	if call.Value.Kind != config.KindString || call.Value.String != "build-box" {
		t.Errorf("Set value = %+v, want KindString %q", call.Value, "build-box")
	}
	if got := resp.GetOldValue().GetStringValue(); got != "hostA" {
		t.Errorf("old_value = %q, want %q", got, "hostA")
	}
	if got := resp.GetNewValue().GetStringValue(); got != "build-box" {
		t.Errorf("new_value = %q, want %q", got, "build-box")
	}
}

// TestSetConfigSecretRejectedBeforeParse checks that a secret key is refused
// before parsing, with a message that never contains the value.
func TestSetConfigSecretRejectedBeforeParse(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.secretKeys["pairing.static_key"] = true
	tb.cfg.values["pairing.static_key"] = config.Value{Kind: config.KindSecret, String: "K1"}
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	for _, value := range []string{"abcdefghijklmnopq", "", "[unterminated"} {
		_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
			Key:   "pairing.static_key",
			Value: value,
		})
		detail := errorDetailOf(t, err)
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Errorf("value %q: code = %v, want INVALID_ARGUMENT", value, detail.GetCode())
		}
		msg := detail.GetMessage()
		if !strings.Contains(msg, "can only be set in the configuration file") {
			t.Errorf("value %q: message %q does not say where the key may be set", value, msg)
		}
		if !strings.Contains(msg, "/fake/config.yaml") {
			t.Errorf("value %q: message %q does not name the configuration file", value, msg)
		}
		if value != "" && strings.Contains(msg, value) {
			t.Errorf("value %q: message %q contains the value", value, msg)
		}
	}

	if tb.cfg.parseCalls != 0 {
		t.Errorf("ParseValue calls = %d, want 0", tb.cfg.parseCalls)
	}
	if len(tb.cfg.setCalls) != 0 {
		t.Errorf("Set calls = %d, want 0", len(tb.cfg.setCalls))
	}
}

// TestSetConfigRelayKeysRejected checks that every relay entry key is handed to
// config.Set before the current value is read or the value parsed, so the
// refusal is config's and the result does not depend on the value.
func TestSetConfigRelayKeysRejected(t *testing.T) {
	const changeText = "relay entries cannot be changed through set_config or peers-broker config set; change this entry with peers relay change home or remove it with peers relay remove home at a terminal, or edit the relay entries file /fake/relays.yaml"
	const addText = "relay entries cannot be added through set_config or peers-broker config set; add one with peers relay add home at a terminal, or in the relay entries file /fake/relays.yaml"
	cases := []struct {
		name string
		key  string
		text string
	}{
		{"api key", "relays.home.api_key", changeText},
		{"address", "relays.home.address", changeText},
		{"register", "relays.home.register", changeText},
		{"trust control", "relays.home.trust_self_signed", changeText},
		{"unknown field", "relays.home.fingerprint", changeText},
		{"missing entry", "relays.missing.register", addText},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t)
			tb.cfg.secretKeys[tc.key] = true
			tb.cfg.values[tc.key] = config.Value{Kind: config.KindSecret, String: "K1"}
			tb.cfg.getErrs[tc.key] = relayUnknownError{}
			tb.cfg.parseErr = fmt.Errorf("%w: %s: invalid", config.ErrInvalidValue, tc.key)
			tb.cfg.setErr = relayReadOnlyError{text: tc.text}
			ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

			_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: tc.key, Value: "[unterminated"})
			detail := errorDetailOf(t, err)
			if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
			}
			if got, want := detail.GetMessage(), tc.text; got != want {
				t.Errorf("message = %q, want config's refusal %q", got, want)
			}
			if tb.cfg.getCalls != 0 {
				t.Errorf("Get calls = %d, want 0", tb.cfg.getCalls)
			}
			if tb.cfg.parseCalls != 0 {
				t.Errorf("ParseValue calls = %d, want 0", tb.cfg.parseCalls)
			}
			if len(tb.cfg.setCalls) != 1 || tb.cfg.setCalls[0].Key != tc.key {
				t.Errorf("Set calls = %+v, want one for %s", tb.cfg.setCalls, tc.key)
			}
		})
	}
}

// TestSetConfigParseError checks that an unparsable value is invalid-argument
// and never reaches Set.
func TestSetConfigParseError(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.parseErr = fmt.Errorf("%w: broker.alias: invalid alias", config.ErrInvalidValue)
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "broker.alias",
		Value: "bad",
	})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	if tb.cfg.parseCalls != 1 {
		t.Errorf("ParseValue calls = %d, want 1", tb.cfg.parseCalls)
	}
	if len(tb.cfg.setCalls) != 0 {
		t.Errorf("Set calls = %d, want 0", len(tb.cfg.setCalls))
	}
}

// TestSetConfigListenOverridden checks that broker.listen is refused before
// parsing while --listen fixes the address, and succeeds without --listen.
func TestSetConfigListenOverridden(t *testing.T) {
	tb := newTestBroker(t, func(d *Deps) { d.ListenOverride = ":17444" })
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	for _, value := range []string{":17445", "[x"} {
		_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
			Key:   "broker.listen",
			Value: value,
		})
		detail := errorDetailOf(t, err)
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Errorf("value %q: code = %v, want INVALID_ARGUMENT", value, detail.GetCode())
		}
		msg := detail.GetMessage()
		if !strings.Contains(msg, "--listen") {
			t.Errorf("value %q: message %q does not mention --listen", value, msg)
		}
		if !strings.Contains(msg, ":17444") {
			t.Errorf("value %q: message %q does not name the fixed address", value, msg)
		}
	}
	if tb.cfg.parseCalls != 0 {
		t.Errorf("ParseValue calls = %d, want 0", tb.cfg.parseCalls)
	}
	if len(tb.cfg.setCalls) != 0 {
		t.Errorf("Set calls = %d, want 0", len(tb.cfg.setCalls))
	}

	free := newTestBroker(t)
	_, err := free.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "broker.listen",
		Value: "127.0.0.1:17445",
	})
	if err != nil {
		t.Fatalf("SetConfig without --listen: %v", err)
	}
	if len(free.cfg.setCalls) != 1 {
		t.Errorf("Set calls without --listen = %d, want 1", len(free.cfg.setCalls))
	}
}

// TestSetConfigEmbeddedFixedKeys checks that an embedded Broker refuses each
// fixed key with invalid_argument and config's exact text.
func TestSetConfigEmbeddedFixedKeys(t *testing.T) {
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	cases := []struct {
		key   string
		value config.Value
		text  string
	}{
		{"broker.listen", config.Value{Kind: config.KindString}, "127.0.0.1:17443"},
		{"broker.advertise", config.Value{Kind: config.KindString}, "127.0.0.1:17443"},
		{"broker.advertise_extra", config.Value{Kind: config.KindStringList}, "[]"},
		{"broker.local_socket_group", config.Value{Kind: config.KindString}, "peers"},
		{"broker.local_socket_mode", config.Value{Kind: config.KindString}, "0660"},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			tb := newTestBroker(t, func(d *Deps) { d.Embedded = true })
			tb.cfg.values[tc.key] = tc.value
			tb.cfg.setErr = fmt.Errorf("%w; %s cannot be set", config.ErrEmbeddedFixed, tc.key)

			_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: tc.key, Value: tc.text})
			detail := errorDetailOf(t, err)
			if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
			}
			want := config.ErrEmbeddedFixed.Error() + "; " + tc.key + " cannot be set"
			if got := detail.GetMessage(); got != want {
				t.Errorf("message = %q, want %q", got, want)
			}
		})
	}
}

// TestSetConfigEmbeddedKeepsConfigRefusals checks that on an embedded Broker
// config's own descriptions for relay entry keys and the static pairing key
// reach the client unchanged.
func TestSetConfigEmbeddedKeepsConfigRefusals(t *testing.T) {
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	const relayText = "relay entries of an embedded Broker are set only by the --relay options of the session's MCP server configuration; change them there and restart the session"

	relay := newTestBroker(t, func(d *Deps) { d.Embedded = true })
	relay.cfg.setErr = relayReadOnlyError{text: relayText}
	_, err := relay.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: "relays.home.register", Value: "true"})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("relays.* code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	if got := detail.GetMessage(); got != relayText {
		t.Errorf("relays.* message = %q, want config's refusal %q", got, relayText)
	}

	secret := newTestBroker(t, func(d *Deps) { d.Embedded = true })
	secret.cfg.secretKeys["pairing.static_key"] = true
	secret.cfg.values["pairing.static_key"] = config.Value{Kind: config.KindSecret, String: "K1"}
	_, err = secret.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: "pairing.static_key", Value: "K2"})
	detail = errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("pairing.static_key code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	if !strings.Contains(detail.GetMessage(), "can only be set in the configuration file") {
		t.Errorf("pairing.static_key message = %q, want config's refusal", detail.GetMessage())
	}
}

// TestSetConfigListenUnavailable checks that a value the validator refuses as
// unavailable is invalid-argument.
func TestSetConfigListenUnavailable(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setErr = fmt.Errorf("%w: broker.listen: address %q is unavailable: x",
		config.ErrInvalidValue, ":17445")
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "broker.listen",
		Value: "127.0.0.1:17445",
	})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
	}
	if !strings.Contains(detail.GetMessage(), "is unavailable") {
		t.Errorf("message %q does not say the address is unavailable", detail.GetMessage())
	}
}

// TestSetConfigCombination checks that an invalid combination and too many
// advertised addresses are both invalid-argument.
func TestSetConfigCombination(t *testing.T) {
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	cases := []struct {
		name string
		err  error
	}{
		{"invalid combination", config.ErrInvalidCombination},
		{"too many addresses", config.ErrTooManyAddresses},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tb := newTestBroker(t)
			tb.cfg.setErr = tc.err

			_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
				Key:   "broker.listen",
				Value: "127.0.0.1:17445",
			})
			detail := errorDetailOf(t, err)
			if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
			}
		})
	}
}

// TestSetConfigFileWriteIsInternal checks that a file write failure is an
// internal error.
func TestSetConfigFileWriteIsInternal(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setErr = config.ErrFileWrite
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "broker.alias",
		Value: "build-box",
	})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INTERNAL {
		t.Errorf("code = %v, want INTERNAL", detail.GetCode())
	}
}

// TestSetConfigBadAgent checks that a bad agent_id is not-registered and
// reaches neither ParseValue nor Set.
func TestSetConfigBadAgent(t *testing.T) {
	tb := newTestBroker(t)
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

	_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:     "broker.alias",
		Value:   "build-box",
		AgentId: "nope",
	})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED {
		t.Errorf("code = %v, want NOT_REGISTERED", detail.GetCode())
	}
	if tb.cfg.parseCalls != 0 {
		t.Errorf("ParseValue calls = %d, want 0", tb.cfg.parseCalls)
	}
	if len(tb.cfg.setCalls) != 0 {
		t.Errorf("Set calls = %d, want 0", len(tb.cfg.setCalls))
	}
}

// TestSetConfigUnknownKey checks that an empty or unknown key is
// invalid-argument before parsing.
func TestSetConfigUnknownKey(t *testing.T) {
	t.Run("empty key", func(t *testing.T) {
		tb := newTestBroker(t)
		ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

		_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Value: "x"})
		detail := errorDetailOf(t, err)
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
		}
		if !strings.Contains(detail.GetMessage(), "key is required") {
			t.Errorf("message %q does not say the key is required", detail.GetMessage())
		}
		if tb.cfg.parseCalls != 0 {
			t.Errorf("ParseValue calls = %d, want 0", tb.cfg.parseCalls)
		}
		if len(tb.cfg.setCalls) != 0 {
			t.Errorf("Set calls = %d, want 0", len(tb.cfg.setCalls))
		}
	})

	t.Run("unknown key", func(t *testing.T) {
		tb := newTestBroker(t)
		ctx := auditCallerContext(uint32(os.Geteuid()), "alice")

		_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
			Key:   "bogus.key",
			Value: "x",
		})
		detail := errorDetailOf(t, err)
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
		}
		if !strings.Contains(detail.GetMessage(), "bogus.key") {
			t.Errorf("message %q does not name the key", detail.GetMessage())
		}
		if tb.cfg.parseCalls != 0 {
			t.Errorf("ParseValue calls = %d, want 0", tb.cfg.parseCalls)
		}
		if len(tb.cfg.setCalls) != 0 {
			t.Errorf("Set calls = %d, want 0", len(tb.cfg.setCalls))
		}
	})
}

// TestSetConfigLowPortDenied checks that the privileged-port rule is reported
// as permission_denied with the explanation intact.
func TestSetConfigLowPortDenied(t *testing.T) {
	tb := newTestBroker(t)
	tb.cfg.setErr = fmt.Errorf("%w: changing broker.listen to a port below 1024 requires root", config.ErrLowPortDenied)
	ctx := auditCallerContext(1000, "ana")

	_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{
		Key:   "broker.listen",
		Value: ":80",
	})
	detail := errorDetailOf(t, err)
	if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
		t.Errorf("code = %v, want PERMISSION_DENIED", detail.GetCode())
	}
	if !strings.Contains(detail.GetMessage(), "port below 1024") {
		t.Errorf("message %q does not explain the privileged port", detail.GetMessage())
	}
	if len(tb.cfg.setCalls) != 1 {
		t.Errorf("Set calls = %d, want 1", len(tb.cfg.setCalls))
	}
}

// TestSetConfigAcceptFromResolved checks that set_config stores files.accept_from
// in its resolved form, with full fingerprints and full agent IDs.
func TestSetConfigAcceptFromResolved(t *testing.T) {
	self := mustFP(t, strings.Repeat("a", 64))
	peer := mustFP(t, strings.Repeat("b", 64))
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{peerRef("hostB", peer)}},
			fingerprint: self,
		}
	})
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	memberID := "123456" + strings.Repeat("c", 58)
	tb.topics.mu.Lock()
	tb.topics.remote[[32]byte(peer)] = []Member{{Name: "bob", Ref: "123456", ID: memberID}}
	tb.topics.mu.Unlock()

	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	set := func(value string) {
		t.Helper()
		if _, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: "files.accept_from", Value: value}); err != nil {
			t.Fatalf("SetConfig(%q): %v", value, err)
		}
	}
	stored := func() []string {
		t.Helper()
		resp, err := tb.b.GetConfig(ctx, &localpb.GetConfigRequest{Key: "files.accept_from"})
		if err != nil {
			t.Fatalf("GetConfig: %v", err)
		}
		return resp.GetEntries()[0].GetValue().GetStringListValue().GetValues()
	}

	set("['*@" + peer.String()[:12] + "']")
	if got, want := stored(), []string{"*@" + peer.String()}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("stored = %v, want %v", got, want)
	}

	set("['bob [123456]@" + peer.String()[:12] + "']")
	want := "bob [" + memberID + "]@" + peer.String()
	if got := stored(); len(got) != 1 || got[0] != want {
		t.Errorf("stored = %v, want [%s]", got, want)
	}
}

// TestSetConfigAcceptFromRefused checks that an entry that resolves to no Broker
// or agent, or to several, refuses the call with invalid_argument naming it and
// changes nothing.
func TestSetConfigAcceptFromRefused(t *testing.T) {
	self := mustFP(t, strings.Repeat("a", 64))
	sharedA := mustFP(t, "6e604bee"+strings.Repeat("1", 56))
	sharedB := mustFP(t, "6e604bee"+strings.Repeat("2", 56))
	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fingerprintPairing{
			fakePairing: &fakePairing{peers: []pairing.Peer{
				peerRef("hostB", sharedA),
				peerRef("hostC", sharedB),
			}},
			fingerprint: self,
		}
	})
	tb.cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	setCalls := len(tb.cfg.setCalls)

	cases := []struct {
		name  string
		value string
		want  string
	}{
		{"ambiguous prefix", "['*@6e604bee']", `files.accept_from entry "*@6e604bee" names more than one Broker; give a longer fingerprint prefix`},
		{"unknown Broker", "['*@ffff']", `files.accept_from entry "*@ffff" names no Broker this Broker knows`},
		{"unknown agent", "['ghost@" + self.String()[:12] + "']", `files.accept_from entry "ghost@` + self.String()[:12] + `" names no agent of Broker hostA`},
	}
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: "files.accept_from", Value: tc.value})
			detail := errorDetailOf(t, err)
			if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Errorf("code = %v, want INVALID_ARGUMENT", detail.GetCode())
			}
			if detail.GetMessage() != tc.want {
				t.Errorf("message = %q, want %q", detail.GetMessage(), tc.want)
			}
		})
	}
	if len(tb.cfg.setCalls) != setCalls {
		t.Errorf("Set calls = %d, want the %d before, so a refused list changed nothing", len(tb.cfg.setCalls), setCalls)
	}
	if got := tb.cfg.values["files.accept_from"].Strings; len(got) != 1 || got[0] != "*" {
		t.Errorf("stored value = %v, want the unchanged *", got)
	}
}

// TestSetConfigOtherFilesKeys checks that the other files.* keys pass through
// set_config with no check beyond the permission the interceptor applies.
func TestSetConfigOtherFilesKeys(t *testing.T) {
	tb := newTestBroker(t)
	values := map[string]config.Value{
		"files.receive_dir":       {Kind: config.KindString, String: "/home/ana/inbox"},
		"files.receive_quota_mib": {Kind: config.KindInt, Int: 2048},
		"files.offer_lifetime":    {Kind: config.KindDuration, Duration: 10 * time.Minute},
	}
	for key, value := range values {
		tb.cfg.setValue(key, value)
	}
	ctx := auditCallerContext(uint32(os.Geteuid()), "alice")
	cases := map[string]string{
		"files.receive_dir":       "/home/ana/inbox",
		"files.receive_quota_mib": "2048",
		"files.offer_lifetime":    "10m",
	}
	for key, text := range cases {
		t.Run(key, func(t *testing.T) {
			if _, err := tb.b.SetConfig(ctx, &localpb.SetConfigRequest{Key: key, Value: text}); err != nil {
				t.Fatalf("SetConfig(%s): %v", key, err)
			}
		})
	}
}
