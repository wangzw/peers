package config

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// TestKeyTableCompleteAndDefaults checks that every key's type and default
// match the table and that no entry is missing.
func TestKeyTableCompleteAndDefaults(t *testing.T) {
	if got, want := len(keyTable), 35; got != want {
		t.Fatalf("key table has %d keys, want %d", got, want)
	}
	type expectation struct {
		kind KeyKind
		def  Value
	}
	want := map[string]expectation{
		"broker.alias":                       {keyString, stringValue("")},
		"broker.public":                      {keyBool, boolValue(false)},
		"broker.listen":                      {keyString, stringValue(":17443")},
		"broker.offline":                     {keyBool, boolValue(false)},
		"broker.advertise":                   {keyString, stringValue("")},
		"broker.advertise_extra":             {keyStringList, stringListValue(nil)},
		"broker.address_check_interval":      {keyDuration, durationValue(time.Minute)},
		"broker.local_socket_group":          {keyString, stringValue("")},
		"broker.local_socket_mode":           {keyString, stringValue("0666")},
		"broker.max_agents_per_account":      {keyInt, intValue(256)},
		"pairing.static_key":                 {keySecret, secretValue("")},
		"pairing.max_failures":               {keyInt, intValue(5)},
		"pairing.max_attempts_per_minute":    {keyInt, intValue(10)},
		"topics.auto_join":                   {keyBool, boolValue(true)},
		"directory.reconcile_interval":       {keyDuration, durationValue(10 * time.Minute)},
		"directory.max_records":              {keyInt, intValue(1000)},
		"directory.max_records_per_link":     {keyInt, intValue(250)},
		"directory.max_topics_per_publisher": {keyInt, intValue(16)},
		"send.link_retries":                  {keyInt, intValue(5)},
		"send.link_backoff":                  {keyDuration, durationValue(500 * time.Millisecond)},
		"send.request_timeout":               {keyDuration, durationValue(20 * time.Second)},
		"send.inbox_retries":                 {keyInt, intValue(2)},
		"send.inbox_backoff":                 {keyDuration, durationValue(200 * time.Millisecond)},
		"send.inbox_timeout":                 {keyDuration, durationValue(5 * time.Second)},
		"send.dedupe_window":                 {keyDuration, durationValue(5 * time.Minute)},
		"link.dial_timeout":                  {keyDuration, durationValue(5 * time.Second)},
		"link.direct_probe_interval":         {keyDuration, durationValue(5 * time.Minute)},
		"link.reconnect_min":                 {keyDuration, durationValue(time.Second)},
		"link.reconnect_max":                 {keyDuration, durationValue(time.Minute)},
		"link.reconnect_grace":               {keyDuration, durationValue(2 * time.Minute)},
		"link.keepalive_interval":            {keyDuration, durationValue(15 * time.Second)},
		"link.keepalive_timeout":             {keyDuration, durationValue(10 * time.Second)},
		"log.level":                          {keyString, stringValue("info")},
		"update.check":                       {keyBool, boolValue(true)},
		"update.check_interval":              {keyDuration, durationValue(24 * time.Hour)},
	}
	for name, spec := range keyTable {
		exp, ok := want[name]
		if !ok {
			t.Errorf("unexpected key %q in the table", name)
			continue
		}
		if spec.Kind != exp.kind {
			t.Errorf("%s: kind %v, want %v", name, spec.Kind, exp.kind)
		}
		if spec.Dynamic {
			if spec.Default.Kind != KindUnset {
				t.Errorf("%s: dynamic key must have no static default, got %+v", name, spec.Default)
			}
			delete(want, name)
			continue
		}
		if !valueEqual(spec.Default, exp.def) {
			t.Errorf("%s: default %+v, want %+v", name, spec.Default, exp.def)
		}
		delete(want, name)
	}
	for name := range want {
		t.Errorf("key %q is missing from the table", name)
	}
	got := defaultValue(keyTable["broker.alias"], defaultContext{
		mode:     ModeUser,
		hostname: "hostA",
		account:  "alice",
	})
	if got.String != "hostA.alice" {
		t.Errorf("default alias = %q, want hostA.alice", got.String)
	}
}

// TestTimeoutDocsNameTheToolLimit checks the send keys' descriptions: the two
// deprecated link keys and the texts naming the fixed tool limit for calls
// made from a session.
func TestTimeoutDocsNameTheToolLimit(t *testing.T) {
	cases := map[string]string{
		"send.link_retries":    "Deprecated; no longer used. Kept so that existing configuration files stay valid.",
		"send.link_backoff":    "Deprecated; no longer used. Kept so that existing configuration files stay valid.",
		"send.request_timeout": "Budget for one send call, i.e. the total time limit, counted from when the Broker receives the call. A call made from a Claude Code session is also bounded by the fixed limit of the tool that makes it, 30 seconds for send_message; when this value is above that limit, the Broker ends the send one second before the tool's limit and returns its own result.",
		"link.dial_timeout":    "Connection time limit for each address during dialing. A call made from a Claude Code session is also bounded by the fixed limit of the tool that makes it, 50 seconds for connect_broker, so any part of this value above that limit does not apply to calls made from a session; the terminal command peers broker connect has no limit of its own and uses this value in full.",
	}
	for name, want := range cases {
		spec, ok := lookupKey(name)
		if !ok {
			t.Fatalf("unknown key %q", name)
		}
		if spec.Doc != want {
			t.Errorf("%s doc = %q, want %q", name, spec.Doc, want)
		}
	}
}

// TestKeyNamesListsTheWholeTable checks that KeyNames returns every key in the
// table in the same order as allKeyNames.
func TestKeyNamesListsTheWholeTable(t *testing.T) {
	got := KeyNames()
	want := allKeyNames()
	if len(got) != len(want) {
		t.Fatalf("KeyNames returned %d keys, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("KeyNames[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestValidateValueBoundaries checks the accepted and rejected values at each
// key's boundaries.
func TestValidateValueBoundaries(t *testing.T) {
	cases := []struct {
		key   string
		value Value
		ok    bool
	}{
		{"broker.alias", stringValue("a"), true},
		{"broker.alias", stringValue(strings.Repeat("a", 24)), true},
		{"broker.alias", stringValue(strings.Repeat("a", 25)), false},
		{"broker.alias", stringValue("bad alias"), false},
		{"broker.listen", stringValue(""), true},
		{"broker.listen", stringValue(":17443"), true},
		{"broker.listen", stringValue("127.0.0.1:1"), true},
		{"broker.listen", stringValue("127.0.0.1:0"), false},
		{"broker.listen", stringValue("127.0.0.1:65536"), false},
		{"broker.listen", stringValue("no-port"), false},
		{"broker.advertise", stringValue(""), true},
		{"broker.advertise", stringValue("b.example"), true},
		{"broker.advertise", stringValue("b.example:443"), true},
		{"broker.advertise", stringValue(":18443"), true},
		{"broker.advertise", stringValue("0.0.0.0"), false},
		{"broker.advertise", stringValue("::"), false},
		{"broker.advertise", stringValue("direct://b.example"), false},
		{"broker.advertise_extra", stringListValue([]string{"b.example"}), true},
		{"broker.advertise_extra", stringListValue([]string{"b.example:8443"}), true},
		{"broker.advertise_extra", stringListValue([]string{":8443"}), false},
		{"broker.address_check_interval", durationValue(0), false},
		{"broker.address_check_interval", durationValue(-time.Second), false},
		{"broker.address_check_interval", durationValue(time.Nanosecond), true},
		{"broker.local_socket_mode", stringValue("666"), true},
		{"broker.local_socket_mode", stringValue("0666"), true},
		{"broker.local_socket_mode", stringValue("0777"), true},
		{"broker.local_socket_mode", stringValue("1000"), false},
		{"broker.local_socket_mode", stringValue("0888"), false},
		{"broker.local_socket_mode", stringValue("66"), false},
		{"broker.max_agents_per_account", intValue(1), true},
		{"broker.max_agents_per_account", intValue(16384), true},
		{"broker.max_agents_per_account", intValue(0), false},
		{"broker.max_agents_per_account", intValue(-1), false},
		{"broker.max_agents_per_account", intValue(16385), false},
		{"pairing.max_failures", intValue(0), false},
		{"pairing.max_failures", intValue(1), true},
		{"send.link_retries", intValue(0), true},
		{"send.link_retries", intValue(-1), false},
		{"send.inbox_retries", intValue(0), true},
		{"send.inbox_retries", intValue(-1), false},
		{"log.level", stringValue("info"), true},
		{"log.level", stringValue("DEBUG"), false},
		{"log.level", stringValue("trace"), false},
		{"update.check", boolValue(true), true},
		{"update.check", boolValue(false), true},
		{"update.check_interval", durationValue(time.Hour), true},
		{"update.check_interval", durationValue(time.Hour - time.Nanosecond), false},
		{"update.check_interval", durationValue(0), false},
		{"link.direct_probe_interval", durationValue(-time.Second), false},
		{"link.direct_probe_interval", durationValue(0), true},
		{"link.direct_probe_interval", durationValue(time.Minute), true},
		{"link.reconnect_grace", durationValue(0), false},
		{"link.reconnect_grace", durationValue(-time.Second), false},
		{"link.reconnect_grace", durationValue(2 * time.Minute), true},
	}
	for _, tc := range cases {
		spec, ok := lookupKey(tc.key)
		if !ok {
			t.Fatalf("unknown key %q", tc.key)
		}
		err := validateValue(spec, tc.value)
		if tc.ok && err != nil {
			t.Errorf("%s=%+v: unexpected error %v", tc.key, tc.value, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("%s=%+v: expected an error", tc.key, tc.value)
		}
	}
}

// TestREQBrokerPairing029_StaticKeyLength covers the empty-means-unset rule and
// the 16 to 128 character bounds.
func TestREQBrokerPairing029_StaticKeyLength(t *testing.T) {
	spec, _ := lookupKey("pairing.static_key")
	cases := []struct {
		value string
		ok    bool
	}{
		{"", true},
		{strings.Repeat("k", 15), false},
		{strings.Repeat("k", 16), true},
		{strings.Repeat("k", 128), true},
		{strings.Repeat("k", 129), false},
	}
	for _, tc := range cases {
		err := validateValue(spec, secretValue(tc.value))
		if tc.ok && err != nil {
			t.Errorf("length %d: unexpected error %v", len(tc.value), err)
		}
		if !tc.ok && err == nil {
			t.Errorf("length %d: expected an error", len(tc.value))
		}
	}
}

// TestREQBrokerConfig024_ListenValidation keeps the default and the empty
// (do-not-listen) form distinct from a malformed address.
func TestREQBrokerConfig024_ListenValidation(t *testing.T) {
	defaultListen, err := parseListen(":17443")
	if err != nil || !defaultListen.set || !defaultListen.all || defaultListen.port != 17443 {
		t.Fatalf("default listen parsed as %+v, err %v", defaultListen, err)
	}
	empty, err := parseListen("")
	if err != nil || empty.set {
		t.Fatalf("empty listen parsed as %+v, err %v", empty, err)
	}
	specific, err := parseListen("192.0.2.20:17443")
	if err != nil || specific.all || specific.host != "192.0.2.20" {
		t.Fatalf("specific listen parsed as %+v, err %v", specific, err)
	}
}

// TestParseValue checks that ParseValue accepts and rejects the text forms of
// each key's type.
func TestParseValue(t *testing.T) {
	ok := []struct {
		key  string
		text string
		want Value
	}{
		{"broker.alias", "host-1", stringValue("host-1")},
		{"broker.listen", "", stringValue("")},
		{"broker.public", "true", boolValue(true)},
		{"broker.offline", "true", boolValue(true)},
		{"broker.offline", "false", boolValue(false)},
		{"pairing.max_failures", "7", intValue(7)},
		{"send.request_timeout", "10m", durationValue(10 * time.Minute)},
		{"broker.advertise_extra", "[a.example, b.example:8443]", stringListValue([]string{"a.example", "b.example:8443"})},
		{"broker.local_socket_mode", "0666", stringValue("0666")},
		{"pairing.static_key", "0123456789abcdef", secretValue("0123456789abcdef")},
		{"link.direct_probe_interval", "0", durationValue(0)},
		{"link.direct_probe_interval", "1m", durationValue(time.Minute)},
	}
	for _, tc := range ok {
		got, err := ParseValue(tc.key, tc.text)
		if err != nil {
			t.Errorf("%s=%q: unexpected error %v", tc.key, tc.text, err)
			continue
		}
		if !valueEqual(got, tc.want) {
			t.Errorf("%s=%q: got %+v, want %+v", tc.key, tc.text, got, tc.want)
		}
	}
	bad := []struct {
		key  string
		text string
	}{
		{"no.such.key", "x"},
		{"broker.public", "yes"},
		{"broker.public", "1"},
		{"broker.offline", "maybe"},
		{"pairing.max_failures", "5.5"},
		{"pairing.max_failures", "abc"},
		{"send.request_timeout", "10"},
		{"broker.advertise_extra", "- a\n- b"},
		{"broker.advertise_extra", "a"},
		{"broker.advertise_extra", "[1, 2]"},
		{"pairing.static_key", "123"},
		{"broker.alias", "a\n---\nb"},
	}
	for _, tc := range bad {
		if _, err := ParseValue(tc.key, tc.text); err == nil {
			t.Errorf("%s=%q: expected an error", tc.key, tc.text)
		}
	}
	if _, err := ParseValue("no.such.key", "x"); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("unknown key error = %v, want ErrUnknownKey", err)
	}
}

// TestMaxAgentsPerAccountKey covers the key the Broker reads at each new
// agent: its kind, default, range, Set round trip and loading from the file.
func TestMaxAgentsPerAccountKey(t *testing.T) {
	spec, ok := lookupKey("broker.max_agents_per_account")
	if !ok {
		t.Fatal("broker.max_agents_per_account is missing from the key table")
	}
	if spec.Kind != keyInt {
		t.Fatalf("kind = %v, want keyInt", spec.Kind)
	}
	if !valueEqual(spec.Default, intValue(256)) {
		t.Fatalf("default = %+v, want 256", spec.Default)
	}
	for _, tc := range []struct {
		value int64
		ok    bool
	}{
		{1, true},
		{16384, true},
		{0, false},
		{-1, false},
		{16385, false},
	} {
		err := validateValue(spec, intValue(tc.value))
		if tc.ok && err != nil {
			t.Errorf("%d: unexpected error %v", tc.value, err)
		}
		if !tc.ok {
			if err == nil {
				t.Errorf("%d: expected an error", tc.value)
			} else if err.Error() != "must be between 1 and 16384" {
				t.Errorf("%d: error = %q, want the range text", tc.value, err)
			}
		}
	}

	t.Run("Set and Get", func(t *testing.T) {
		c, _ := newValueCore(t, "", "")
		installCoreForTest(t, c)
		if _, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.max_agents_per_account", intValue(3)); err != nil {
			t.Fatalf("Set(broker.max_agents_per_account): %v", err)
		}
		if v, err := Get("broker.max_agents_per_account"); err != nil || v.Kind != KindInt || v.Int != 3 {
			t.Fatalf("Get(broker.max_agents_per_account) after Set = %+v, %v, want 3", v, err)
		}
	})

	t.Run("from the configuration file", func(t *testing.T) {
		c, _ := newValueCore(t, "broker:\n  max_agents_per_account: 3\n", "")
		installCoreForTest(t, c)
		if v, err := Get("broker.max_agents_per_account"); err != nil || v.Kind != KindInt || v.Int != 3 {
			t.Fatalf("Get(broker.max_agents_per_account) = %+v, %v, want 3 from the file", v, err)
		}
	})

	t.Run("rejects zero from the configuration file", func(t *testing.T) {
		home := t.TempDir()
		writeLoadTestConfig(t, home, "broker:\n  max_agents_per_account: 0\n")
		c := newLoadTestCore(t, home, nil)
		err := c.load(ModeUser, "")
		if err == nil {
			t.Fatal("load accepted broker.max_agents_per_account: 0")
		}
		if !strings.Contains(err.Error(), "must be between 1 and 16384") {
			t.Fatalf("load error = %v, want the range text", err)
		}
	})
}

// TestREQBrokerConfig074_094_DirectProbeInterval checks that the direct probe
// interval defaults to 5 minutes, accepts 0 and 1m, refuses a negative value
// naming the key, and that a file holding 0 loads.
func TestREQBrokerConfig074_094_DirectProbeInterval(t *testing.T) {
	const key = "link.direct_probe_interval"
	spec, ok := lookupKey(key)
	if !ok {
		t.Fatalf("%s is missing from the key table", key)
	}
	if got := defaultValue(spec, defaultContext{}); !valueEqual(got, durationValue(5*time.Minute)) {
		t.Fatalf("%s default = %+v, want 5m", key, got)
	}
	for _, tc := range []struct {
		text string
		want time.Duration
	}{
		{"0", 0},
		{"1m", time.Minute},
	} {
		v, err := ParseValue(key, tc.text)
		if err != nil {
			t.Errorf("ParseValue(%q) error = %v", tc.text, err)
			continue
		}
		if v.Kind != KindDuration || v.Duration != tc.want {
			t.Errorf("ParseValue(%q) = %+v, want a duration of %s", tc.text, v, tc.want)
		}
	}

	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)
	for _, tc := range []struct {
		value Value
		ok    bool
	}{
		{durationValue(0), true},
		{durationValue(time.Minute), true},
		{durationValue(-time.Second), false},
	} {
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		_, err = Set(Actor{}, key, tc.value)
		if tc.ok {
			if err != nil {
				t.Errorf("Set(%s) error = %v", tc.value.Duration, err)
			}
			continue
		}
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(%s) error = %v, want ErrInvalidValue", tc.value.Duration, err)
		}
		if err != nil && !strings.Contains(err.Error(), key) {
			t.Errorf("Set(%s) error = %v, want it to name %s", tc.value.Duration, err, key)
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("a refused Set changed the configuration file")
		}
	}
	if v, err := Get(key); err != nil || v.Duration != time.Minute {
		t.Fatalf("Get after Set = %+v, %v; want 1m", v, err)
	}

	home := t.TempDir()
	writeLoadTestConfig(t, home, "link:\n  direct_probe_interval: 0\n")
	lc := newLoadTestCore(t, home, nil)
	if err := lc.load(ModeUser, ""); err != nil {
		t.Fatalf("loading a file with direct_probe_interval: 0: %v", err)
	}
	if got := lc.values[key]; got.Kind != KindDuration || got.Duration != 0 {
		t.Fatalf("%s = %+v after load, want 0", key, got)
	}
}
