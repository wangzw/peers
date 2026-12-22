package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/refpage"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"gopkg.in/yaml.v3"
)

// TestKeyTableCompleteAndDefaults checks that every key's type and default
// match the table and that no entry is missing.
func TestKeyTableCompleteAndDefaults(t *testing.T) {
	if got, want := len(keyTable), 49; got != want {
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
		"broker.session_scan_interval":       {keyDuration, durationValue(30 * time.Second)},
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
		"link.redial_for":                    {keyDuration, durationValue(10 * time.Minute)},
		"link.keepalive_interval":            {keyDuration, durationValue(15 * time.Second)},
		"link.keepalive_timeout":             {keyDuration, durationValue(10 * time.Second)},
		"log.level":                          {keyString, stringValue("info")},
		"log.audit_max_mib":                  {keyInt, intValue(10)},
		"log.audit_keep":                     {keyInt, intValue(5)},
		"update.check":                       {keyBool, boolValue(true)},
		"update.check_interval":              {keyDuration, durationValue(24 * time.Hour)},
		"files.receive_dir":                  {keyString, stringValue("")},
		"files.receive_quota_mib":            {keyInt, intValue(10240)},
		"files.min_free_mib":                 {keyInt, intValue(1024)},
		"files.no_write_dirs": {keyStringList, stringListValue([]string{
			"/etc", "/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/boot",
			"/System", "/Library", "/private/etc", "~/.ssh", "~/.gnupg", "~/.aws",
			"~/.config", "~/.local", "~/.bashrc.d", "~/.zshrc.d", "~/.ipython",
			"~/.mozilla", "~/.vscode", "~/.cursor", "~/.peers", "~/.claude",
			"~/.codex", "~/Library/LaunchAgents", ".git", ".claude", ".github",
			"site-packages",
		})},
		"files.never_send": {keyStringList, stringListValue([]string{
			"/proc", "/sys", "/dev", "~/.ssh", "~/.gnupg", "~/.aws", "~/.azure",
			"~/.kube", "~/.docker/config.json", "~/.config/gcloud", "~/.config/gh",
			"~/.config/op", "~/.netrc", "~/.git-credentials", "~/.npmrc",
			"~/.pypirc", "~/.cargo/credentials.toml", "~/.password-store",
			"~/.local/share/keyrings", "~/.peers", "~/.claude/.credentials.json",
			"~/.codex/auth.json", "/etc/peers", "/var/lib/peers", "/etc/shadow",
			"/etc/ssh",
		})},
		"files.accept_from":    {keyStringList, stringListValue([]string{"*"})},
		"files.offer_lifetime": {keyDuration, durationValue(30 * time.Minute)},
		"files.resume_window":  {keyDuration, durationValue(5 * time.Minute)},
		"files.stall_timeout":  {keyDuration, durationValue(2 * time.Minute)},
		"files.bandwidth":      {keyInt, intValue(16777216)},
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

// TestREQRelay073_KeepaliveDefaultsUnderGatewayIdleCut checks that the default
// link.keepalive_interval and link.keepalive_timeout are shorter than the
// 30-second gateway idle cut REQ-relay-073 requires a registration and an idle
// relayed link to survive. The end-to-end test keeps these defaults under that
// cut, so a default raised past the cut fails there once its containers start;
// this test fails at once.
func TestREQRelay073_KeepaliveDefaultsUnderGatewayIdleCut(t *testing.T) {
	const gatewayIdleCut = 30 * time.Second
	for _, name := range []string{"link.keepalive_interval", "link.keepalive_timeout"} {
		spec, ok := lookupKey(name)
		if !ok {
			t.Fatalf("unknown key %q", name)
		}
		if got := defaultValue(spec, defaultContext{}).Duration; got >= gatewayIdleCut {
			t.Errorf("default %s = %v, want less than the %v gateway idle cut REQ-relay-073 names", name, got, gatewayIdleCut)
		}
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

// TestKeyDocReturnsTheKeySentence checks that KeyDoc gives the table's
// description for a known key and the empty string for an unknown one.
func TestKeyDocReturnsTheKeySentence(t *testing.T) {
	if got, want := KeyDoc("broker.public"), "Whether this Broker is public."; got != want {
		t.Errorf("KeyDoc(broker.public) = %q, want %q", got, want)
	}
	for _, key := range []string{"unknown.key", "relays.R.address"} {
		if got := KeyDoc(key); got != "" {
			t.Errorf("KeyDoc(%q) = %q, want empty", key, got)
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
		{"broker.session_scan_interval", durationValue(5 * time.Second), true},
		{"broker.session_scan_interval", durationValue(time.Hour), true},
		{"broker.session_scan_interval", durationValue(4 * time.Second), false},
		{"broker.session_scan_interval", durationValue(2 * time.Hour), false},
		{"broker.session_scan_interval", durationValue(0), false},
		{"broker.session_scan_interval", durationValue(-time.Second), false},
		{"pairing.max_failures", intValue(0), false},
		{"pairing.max_failures", intValue(1), true},
		{"send.link_retries", intValue(0), true},
		{"send.link_retries", intValue(-1), false},
		{"send.inbox_retries", intValue(0), true},
		{"send.inbox_retries", intValue(-1), false},
		{"log.level", stringValue("info"), true},
		{"log.level", stringValue("DEBUG"), false},
		{"log.level", stringValue("trace"), false},
		{"log.audit_max_mib", intValue(0), true},
		{"log.audit_max_mib", intValue(10), true},
		{"log.audit_max_mib", intValue(1024), true},
		{"log.audit_max_mib", intValue(-1), false},
		{"log.audit_max_mib", intValue(1025), false},
		{"log.audit_keep", intValue(1), true},
		{"log.audit_keep", intValue(5), true},
		{"log.audit_keep", intValue(100), true},
		{"log.audit_keep", intValue(0), false},
		{"log.audit_keep", intValue(101), false},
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
		{"link.redial_for", durationValue(0), false},
		{"link.redial_for", durationValue(-time.Second), false},
		{"link.redial_for", durationValue(10 * time.Minute), true},
		{"files.receive_quota_mib", intValue(1), true},
		{"files.receive_quota_mib", intValue(1048576), true},
		{"files.receive_quota_mib", intValue(0), false},
		{"files.receive_quota_mib", intValue(1048577), false},
		{"files.min_free_mib", intValue(0), true},
		{"files.min_free_mib", intValue(-1), false},
		{"files.bandwidth", intValue(1), true},
		{"files.bandwidth", intValue(0), false},
		{"files.offer_lifetime", durationValue(time.Minute), true},
		{"files.offer_lifetime", durationValue(0), false},
		{"files.offer_lifetime", durationValue(-time.Second), false},
		{"files.resume_window", durationValue(time.Minute), true},
		{"files.resume_window", durationValue(0), false},
		{"files.resume_window", durationValue(-time.Second), false},
		{"files.stall_timeout", durationValue(time.Minute), true},
		{"files.stall_timeout", durationValue(0), false},
		{"files.stall_timeout", durationValue(-time.Second), false},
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

// TestValidateValueEnforcesDurationFloor checks that validateValue enforces a
// spec's duration floor.
func TestValidateValueEnforcesDurationFloor(t *testing.T) {
	spec := &keySpec{Name: "synthetic.duration", Kind: keyDuration, MinDur: time.Minute}
	if err := validateValue(spec, durationValue(30*time.Second)); err == nil || err.Error() != "must be at least 1m0s" {
		t.Fatalf("validateValue(30s) = %v, want the minimum error", err)
	}
	if err := validateValue(spec, durationValue(2*time.Minute)); err != nil {
		t.Fatalf("validateValue(2m) = %v, want nil above the minimum", err)
	}
}

// TestValidateValueEnforcesDurationCeiling checks that validateValue enforces a
// spec's duration ceiling.
func TestValidateValueEnforcesDurationCeiling(t *testing.T) {
	spec := &keySpec{Name: "synthetic.duration", Kind: keyDuration, MaxDur: time.Minute}
	if err := validateValue(spec, durationValue(2*time.Minute)); err == nil || err.Error() != "must be at most 1m0s" {
		t.Fatalf("validateValue(2m) = %v, want the maximum error", err)
	}
	if err := validateValue(spec, durationValue(30*time.Second)); err != nil {
		t.Fatalf("validateValue(30s) = %v, want nil below the maximum", err)
	}
}

// TestSessionScanIntervalKey covers the key's kind, default and range, the
// error texts at both bounds, and Load and Set refusing out-of-range values.
func TestSessionScanIntervalKey(t *testing.T) {
	const key = "broker.session_scan_interval"
	spec, ok := lookupKey(key)
	if !ok {
		t.Fatalf("%s is missing from the key table", key)
	}
	if spec.Kind != keyDuration {
		t.Fatalf("kind = %v, want keyDuration", spec.Kind)
	}
	if !valueEqual(spec.Default, durationValue(30*time.Second)) {
		t.Fatalf("default = %+v, want 30s", spec.Default)
	}
	for _, tc := range []struct {
		value Value
		ok    bool
		text  string
	}{
		{durationValue(5 * time.Second), true, ""},
		{durationValue(time.Hour), true, ""},
		{durationValue(4 * time.Second), false, "must be at least 5s"},
		{durationValue(2 * time.Hour), false, "must be at most 1h0m0s"},
		{durationValue(0), false, "must be at least 5s"},
		{durationValue(-time.Second), false, "must be at least 5s"},
	} {
		err := validateValue(spec, tc.value)
		if tc.ok {
			if err != nil {
				t.Errorf("%s=%s: unexpected error %v", key, tc.value.Duration, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s=%s: expected an error", key, tc.value.Duration)
			continue
		}
		if err.Error() != tc.text {
			t.Errorf("%s=%s: error = %q, want %q", key, tc.value.Duration, err, tc.text)
		}
	}

	t.Run("Set refuses out-of-range values and keeps the old value", func(t *testing.T) {
		c, path := newValueCore(t, "", "")
		installCoreForTest(t, c)
		if _, err := Set(Actor{}, key, durationValue(45*time.Second)); err != nil {
			t.Fatalf("Set(%s=45s): %v", key, err)
		}
		for _, tc := range []struct {
			bad  time.Duration
			want string
		}{
			{4 * time.Second, "must be at least 5s"},
			{2 * time.Hour, "must be at most 1h0m0s"},
		} {
			bad := tc.bad
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s: %v", path, err)
			}
			_, err = Set(Actor{}, key, durationValue(bad))
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("Set(%s=%s) error = %v, want ErrInvalidValue", key, bad, err)
			}
			if err != nil && !strings.Contains(err.Error(), key) {
				t.Errorf("Set(%s=%s) error = %v, want it to name %s", key, bad, err, key)
			}
			if err != nil && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Set(%s=%s) error = %v, want it to contain %q", key, bad, err, tc.want)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s: %v", path, err)
			}
			if !bytes.Equal(before, after) {
				t.Errorf("a refused Set of %s=%s changed the configuration file", key, bad)
			}
			if v, err := Get(key); err != nil || v.Kind != KindDuration || v.Duration != 45*time.Second {
				t.Errorf("Get(%s) after refusing %s = %+v, %v; want 45s", key, bad, v, err)
			}
		}
	})

	t.Run("Load refuses out-of-range values", func(t *testing.T) {
		for _, tc := range []struct {
			body string
			want string
		}{
			{"broker:\n  session_scan_interval: 4s\n", "must be at least 5s"},
			{"broker:\n  session_scan_interval: 2h\n", "must be at most 1h0m0s"},
		} {
			home := t.TempDir()
			writeLoadTestConfig(t, home, tc.body)
			c := newLoadTestCore(t, home, nil)
			err := c.load(ModeUser, "")
			if err == nil {
				t.Errorf("load accepted %q", tc.body)
				continue
			}
			if !errors.Is(err, ErrInvalidValue) {
				t.Errorf("load error for %q = %v, want ErrInvalidValue", tc.body, err)
			}
			if !strings.Contains(err.Error(), key) {
				t.Errorf("load error for %q = %v, want it to name %s", tc.body, err, key)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("load error for %q = %v, want it to contain %q", tc.body, err, tc.want)
			}
		}
	})
}

// TestParsePortRejectsEmptyText checks that an empty port is refused with
// "port is empty" by parsePort and by parseListen.
func TestParsePortRejectsEmptyText(t *testing.T) {
	if _, err := parsePort(""); err == nil || err.Error() != "port is empty" {
		t.Fatalf("parsePort(\"\") = %v, want the empty-port error", err)
	}
	if _, err := parseListen("127.0.0.1:"); err == nil || err.Error() != "port is empty" {
		t.Fatalf("parseListen(127.0.0.1:) = %v, want the empty-port error", err)
	}
}

// TestSplitHostPortIPv6Forms checks that splitHostPort accepts a bracketed
// IPv6 host and rejects the three malformed bracket forms and an unbracketed
// IPv6 address.
func TestSplitHostPortIPv6Forms(t *testing.T) {
	host, port, err := splitHostPort("[2001:db8::1]:17443")
	if err != nil {
		t.Fatalf("splitHostPort(bracketed IPv6): %v", err)
	}
	if host != "2001:db8::1" || port != "17443" {
		t.Fatalf("splitHostPort(bracketed IPv6) = %q, %q", host, port)
	}

	bad := []struct {
		in   string
		want string
	}{
		{"[2001:db8::1", "must be host:port"},
		{"[2001:db8::1]x", "must be host:port"},
		{"[2001:db8::1]", "must be host:port"},
		{"2001:db8::1:17443", "IPv6 hosts must be written in brackets"},
	}
	for _, tc := range bad {
		if _, _, err := splitHostPort(tc.in); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("splitHostPort(%q) error = %v, want %q", tc.in, err, tc.want)
		}
	}
}

// TestParseNodeRejectsUnsupportedNodeForm checks that parseNode enforces a
// key's own node form instead of guessing a Value.
func TestParseNodeRejectsUnsupportedNodeForm(t *testing.T) {
	modeSpec, ok := lookupKey("broker.local_socket_mode")
	if !ok {
		t.Fatal("broker.local_socket_mode is missing from the key table")
	}
	_, err := parseNode(modeSpec, &yaml.Node{Kind: yaml.SequenceNode}, false)
	if err == nil || !strings.Contains(err.Error(), "must be a YAML string or integer") {
		t.Fatalf("parseNode(local_socket_mode, sequence) = %v, want the string-or-integer error", err)
	}
}

// TestParseNodeReportsScalarDecodeFailures checks that parseNode refuses a
// scalar with the right tag but an undecodable value using the key's type
// message.
func TestParseNodeReportsScalarDecodeFailures(t *testing.T) {
	boolSpec, ok := lookupKey("broker.public")
	if !ok {
		t.Fatal("broker.public is missing from the key table")
	}
	_, err := parseNode(boolSpec, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "notabool"}, false)
	if err == nil || !strings.Contains(err.Error(), "must be a YAML boolean") {
		t.Fatalf("parseNode(undecodable bool) = %v, want the boolean error", err)
	}

	intSpec, ok := lookupKey("pairing.max_failures")
	if !ok {
		t.Fatal("pairing.max_failures is missing from the key table")
	}
	_, err = parseNode(intSpec, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: "notanint"}, false)
	if err == nil || !strings.Contains(err.Error(), "must be a YAML integer") {
		t.Fatalf("parseNode(undecodable int) = %v, want the integer error", err)
	}
}

// TestResolveAliasNodeFollowsChains checks that resolveAliasNode returns the
// target of an alias node.
func TestResolveAliasNodeFollowsChains(t *testing.T) {
	target := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "v"}
	alias := &yaml.Node{Kind: yaml.AliasNode, Alias: target}
	if got := resolveAliasNode(alias); got != target {
		t.Fatalf("resolveAliasNode(alias) = %v, want the target node", got)
	}
}

// TestParseValueEmptyAndMalformedDocuments checks that ParseValue handles the
// three empty-text outcomes by key kind and refuses malformed or
// multi-document input.
func TestParseValueEmptyAndMalformedDocuments(t *testing.T) {
	v, err := ParseValue("pairing.static_key", "   ")
	if err != nil {
		t.Fatalf("ParseValue(empty secret): %v", err)
	}
	if v.Kind != KindSecret || v.String != "" || v.SecretIsSet {
		t.Fatalf("ParseValue(empty secret) = %+v, want an unset secret", v)
	}

	bad := []struct {
		key  string
		text string
		want string
	}{
		{"pairing.max_failures", "   ", "missing value"},
		{"broker.alias", "# only a comment\n", "missing value"},
		{"broker.alias", "[unclosed", "not valid YAML"},
		{"broker.alias", "a\n---\n[unclosed", "not valid YAML"},
		{"send.request_timeout", `"10"`, "must be a duration such as 10m or 500ms"},
	}
	for _, tc := range bad {
		_, err := ParseValue(tc.key, tc.text)
		if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseValue(%s, %q) = %v, want an ErrInvalidValue containing %q", tc.key, tc.text, err, tc.want)
		}
	}
}

// TestReferencePageConfiguration checks that configuration.md agrees with the
// key table in both languages.
func TestReferencePageConfiguration(t *testing.T) {
	for _, lang := range refpage.Langs {
		t.Run(lang, func(t *testing.T) {
			src := refpage.Read(t, lang, "configuration")
			for _, problem := range checkConfigurationPage(src, lang) {
				t.Error(problem)
			}
		})
	}
}

// TestReferencePageConfigurationFixtures checks that each planted page defect
// is reported, in both languages.
func TestReferencePageConfigurationFixtures(t *testing.T) {
	fixtures := []struct {
		name  string
		plant func(*testing.T, []byte) []byte
		key   string
		want  func(refpage.Vocabulary) string
	}{
		{
			name:  "missing key row",
			plant: func(t *testing.T, src []byte) []byte { return dropConfigurationRow(t, src, "broker.public") },
			key:   "broker.public",
			want:  func(refpage.Vocabulary) string { return "missing key row" },
		},
		{
			name: "extra key row",
			plant: func(t *testing.T, src []byte) []byte {
				return insertConfigurationRow(t, src, "broker.alias",
					"| `broker.nonexistent` | string | `x` | Not a key. | Yes |")
			},
			key:  "broker.nonexistent",
			want: func(refpage.Vocabulary) string { return "unexpected key row" },
		},
		{
			name: "duration default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setConfigurationDefault(t, src, "broker.address_check_interval", "`2m`")
			},
			key:  "broker.address_check_interval",
			want: func(refpage.Vocabulary) string { return "1m" },
		},
		{
			name: "integer default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setConfigurationDefault(t, src, "pairing.max_failures", "`6`")
			},
			key:  "pairing.max_failures",
			want: func(refpage.Vocabulary) string { return "5" },
		},
		{
			name: "empty word replaced by a code span",
			plant: func(t *testing.T, src []byte) []byte {
				return setConfigurationDefault(t, src, "broker.advertise", "`\"\"`")
			},
			key:  "broker.advertise",
			want: func(words refpage.Vocabulary) string { return words.Empty },
		},
		{
			name: "derived word replaced by a code span",
			plant: func(t *testing.T, src []byte) []byte {
				return setConfigurationDefault(t, src, "broker.alias", "`workstation`")
			},
			key:  "broker.alias",
			want: func(words refpage.Vocabulary) string { return words.Derived },
		},
		{
			name: "duplicate key row",
			plant: func(t *testing.T, src []byte) []byte {
				return insertConfigurationRow(t, src, "broker.alias",
					"| `broker.alias` | string | `x` | Duplicate. | Yes |")
			},
			key:  "broker.alias",
			want: func(refpage.Vocabulary) string { return "duplicate key row" },
		},
		{
			name:  "missing relay pattern row",
			plant: func(t *testing.T, src []byte) []byte { return dropConfigurationRow(t, src, "relays.<name>.address") },
			key:   "relays.<name>.address",
			want:  func(refpage.Vocabulary) string { return "missing key row" },
		},
		{
			name: "relay pattern default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setConfigurationDefault(t, src, "relays.<name>.register", "`false`")
			},
			key:  "relays.<name>.register",
			want: func(refpage.Vocabulary) string { return "true" },
		},
	}
	for _, lang := range refpage.Langs {
		words, _ := refpage.Words(lang)
		for _, fixture := range fixtures {
			t.Run(lang+"/"+fixture.name, func(t *testing.T) {
				src := fixture.plant(t, refpage.Read(t, lang, "configuration"))
				problems := checkConfigurationPage(src, lang)
				if len(problems) != 1 {
					t.Fatalf("got %d problems, want 1: %v", len(problems), problems)
				}
				problem := problems[0]
				if problem.lang != lang {
					t.Errorf("problem names language %q, want %q", problem.lang, lang)
				}
				if problem.key != fixture.key {
					t.Errorf("problem names key %q, want %q", problem.key, fixture.key)
				}
				if want := fixture.want(words); !strings.Contains(problem.item, want) {
					t.Errorf("problem item %q does not mention %q", problem.item, want)
				}
			})
		}
	}
}

type referenceProblem struct {
	lang string
	key  string
	item string
}

func (p referenceProblem) String() string {
	return fmt.Sprintf("%s: key %q: %s", p.lang, p.key, p.item)
}

type defaultExpectation struct {
	word  string // the Empty or Derived word, empty when the default is a code span
	label string // the English name of word, used in problem text
	text  string // the code span content when word is empty
}

// checkConfigurationPage returns every disagreement between the configuration
// page src and the key table in lang, each naming the language, the key and the
// item.
func checkConfigurationPage(src []byte, lang string) []referenceProblem {
	words, ok := refpage.Words(lang)
	if !ok {
		return []referenceProblem{{lang: lang, item: fmt.Sprintf("unknown language %q", lang)}}
	}
	rows, err := refpage.FirstTable(src)
	if err != nil {
		return []referenceProblem{{lang: lang, item: err.Error()}}
	}
	cells := make(map[string]string, len(rows))
	var problems []referenceProblem
	for _, row := range rows {
		if len(row) < 3 {
			return []referenceProblem{{lang: lang, item: fmt.Sprintf("table row has %d cells, want at least 3", len(row))}}
		}
		key, ok := refpage.CodeSpan(row[0])
		if !ok {
			return []referenceProblem{{lang: lang, key: row[0], item: "key cell is not one code span"}}
		}
		if _, dup := cells[key]; dup {
			problems = append(problems, referenceProblem{lang: lang, key: key, item: "duplicate key row"})
			continue
		}
		cells[key] = row[2]
	}
	for _, key := range KeyNames() {
		spec, ok := keyTable[key]
		if !ok {
			problems = append(problems, referenceProblem{lang: lang, key: key, item: "key table has no spec"})
			continue
		}
		want, ok := expectedConfigurationDefault(spec, words)
		if !ok {
			problems = append(problems, referenceProblem{lang: lang, key: key, item: "no expected default for this key's kind"})
			continue
		}
		cell, ok := cells[key]
		if !ok {
			problems = append(problems, referenceProblem{lang: lang, key: key, item: "missing key row"})
			continue
		}
		if want.word != "" {
			if cell != want.word {
				problems = append(problems, referenceProblem{
					lang: lang, key: key,
					item: fmt.Sprintf("default %q, want the %s word %q", cell, want.label, want.word),
				})
			}
			continue
		}
		got, ok := refpage.CodeSpan(cell)
		if !ok || got != want.text {
			problems = append(problems, referenceProblem{
				lang: lang, key: key,
				item: fmt.Sprintf("default %q, want the code span %q", cell, want.text),
			})
		}
	}
	patterns := relayPatternDefaults(lang, words)
	for _, key := range KeyPatterns() {
		want := patterns[key]
		cell, ok := cells[key]
		if !ok {
			problems = append(problems, referenceProblem{lang: lang, key: key, item: "missing key row"})
			continue
		}
		if want.word != "" {
			if cell != want.word {
				problems = append(problems, referenceProblem{
					lang: lang, key: key,
					item: fmt.Sprintf("default %q, want the %s word %q", cell, want.label, want.word),
				})
			}
			continue
		}
		got, ok := refpage.CodeSpan(cell)
		if !ok || got != want.text {
			problems = append(problems, referenceProblem{
				lang: lang, key: key,
				item: fmt.Sprintf("default %q, want the code span %q", cell, want.text),
			})
		}
	}
	for key := range cells {
		if _, ok := keyTable[key]; ok {
			continue
		}
		if _, ok := patterns[key]; ok {
			continue
		}
		problems = append(problems, referenceProblem{lang: lang, key: key, item: "unexpected key row"})
	}
	sort.Slice(problems, func(i, j int) bool {
		if problems[i].key != problems[j].key {
			return problems[i].key < problems[j].key
		}
		return problems[i].item < problems[j].item
	})
	return problems
}

// relayPatternDefaults returns the default cell each relay key pattern must
// show on the configuration page.
func relayPatternDefaults(lang string, words refpage.Vocabulary) map[string]defaultExpectation {
	none := "none"
	if lang == "zh" {
		none = "无"
	}
	return map[string]defaultExpectation{
		"relays.<name>.address":           {word: words.Required, label: "required"},
		"relays.<name>.api_key":           {word: none, label: "none"},
		"relays.<name>.api_key_env":       {word: none, label: "none"},
		"relays.<name>.register":          {text: "true"},
		"relays.<name>.trust_self_signed": {text: "false"},
	}
}

// expectedConfigurationDefault returns the default cell spec must show on the
// configuration page: a vocabulary word and its English label, or the text of
// the single code span holding the default.
func expectedConfigurationDefault(spec *keySpec, words refpage.Vocabulary) (defaultExpectation, bool) {
	if spec.Dynamic {
		return defaultExpectation{word: words.Derived, label: "derived"}, true
	}
	switch spec.Kind {
	case keyString:
		if spec.Default.String == "" {
			return defaultExpectation{word: words.Empty, label: "empty"}, true
		}
		return defaultExpectation{text: spec.Default.String}, true
	case keyStringList:
		if len(spec.Default.Strings) == 0 {
			return defaultExpectation{word: words.Empty, label: "empty"}, true
		}
		text, err := encodeValueText(spec, spec.Default)
		if err != nil {
			return defaultExpectation{}, false
		}
		return defaultExpectation{text: text}, true
	case keySecret:
		if !spec.Default.SecretIsSet {
			return defaultExpectation{word: words.Empty, label: "empty"}, true
		}
		return defaultExpectation{text: spec.Default.String}, true
	case keyBool:
		return defaultExpectation{text: strconv.FormatBool(spec.Default.Bool)}, true
	case keyInt:
		return defaultExpectation{text: strconv.FormatInt(spec.Default.Int, 10)}, true
	case keyDuration:
		return defaultExpectation{text: shortestDuration(spec.Default.Duration)}, true
	}
	return defaultExpectation{}, false
}

func configurationRow(line string) (key string, cells []string, ok bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "|") {
		return "", nil, false
	}
	cells = strings.Split(strings.Trim(line, "|"), "|")
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	if len(cells) < 3 {
		return "", nil, false
	}
	key, isSpan := refpage.CodeSpan(cells[0])
	if !isSpan {
		return "", nil, false
	}
	return key, cells, true
}

func dropConfigurationRow(t *testing.T, src []byte, key string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		if k, _, ok := configurationRow(line); ok && k == key {
			lines = append(lines[:i:i], lines[i+1:]...)
			return []byte(strings.Join(lines, "\n"))
		}
	}
	t.Fatalf("configuration page has no row for %q", key)
	return nil
}

func insertConfigurationRow(t *testing.T, src []byte, afterKey, row string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		if k, _, ok := configurationRow(line); ok && k == afterKey {
			out := make([]string, 0, len(lines)+1)
			out = append(out, lines[:i+1]...)
			out = append(out, row)
			out = append(out, lines[i+1:]...)
			return []byte(strings.Join(out, "\n"))
		}
	}
	t.Fatalf("configuration page has no row for %q", afterKey)
	return nil
}

func setConfigurationDefault(t *testing.T, src []byte, key, cell string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		k, cells, ok := configurationRow(line)
		if !ok || k != key {
			continue
		}
		cells[2] = cell
		lines[i] = "| " + strings.Join(cells, " | ") + " |"
		return []byte(strings.Join(lines, "\n"))
	}
	t.Fatalf("configuration page has no row for %q", key)
	return nil
}

// TestConfigValueKindsAreConcrete checks that every key in the table maps to a
// concrete kind, never KindUnset.
func TestConfigValueKindsAreConcrete(t *testing.T) {
	concrete := map[ValueKind]bool{
		KindString:     true,
		KindBool:       true,
		KindInt:        true,
		KindDuration:   true,
		KindStringList: true,
		KindSecret:     true,
	}
	for _, name := range allKeyNames() {
		spec, ok := lookupKey(name)
		if !ok {
			t.Fatalf("%s is not in the key table", name)
		}
		kind := valueKindForSpec(spec)
		if kind == KindUnset {
			t.Errorf("%s maps to KindUnset", name)
		}
		if !concrete[kind] {
			t.Errorf("%s maps to unknown kind %d", name, kind)
		}
	}
}

// TestREQBrokerConfig011_LogLevelDefaultAndValidation checks that log.level
// defaults to info and accepts only debug, info, warn and error.
func TestREQBrokerConfig011_LogLevelDefaultAndValidation(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	v, err := Get("log.level")
	if err != nil {
		t.Fatal(err)
	}
	if v.Kind != KindString || v.String != "info" {
		t.Fatalf("default log.level = %+v, want info", v)
	}

	current := "info"
	for _, level := range []string{"debug", "info", "warn", "error"} {
		if _, err := Set(Actor{}, "log.level", stringValue(level)); err != nil {
			t.Fatalf("Set(log.level=%q): %v", level, err)
		}
		current = level
	}
	for _, bad := range []string{"trace", "", "INFO", "warning"} {
		if _, err := Set(Actor{}, "log.level", stringValue(bad)); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(log.level=%q) error = %v, want ErrInvalidValue", bad, err)
		}
		got, err := Get("log.level")
		if err != nil {
			t.Fatal(err)
		}
		if got.String != current {
			t.Errorf("log.level = %q after rejecting %q, want %q", got.String, bad, current)
		}
	}
}

// TestREQBrokerConfig027_LocalSocketKeys checks that broker.local_socket_group
// and broker.local_socket_mode accept their valid spellings and reject invalid
// ones.
func TestREQBrokerConfig027_LocalSocketKeys(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	lastGood := ""
	for _, good := range []string{"", "peer", "peer_group-1.example"} {
		if _, err := Set(Actor{}, "broker.local_socket_group", stringValue(good)); err != nil {
			t.Fatalf("Set(local_socket_group=%q): %v", good, err)
		}
		lastGood = good
	}
	for _, bad := range []string{"bad group", "a:b", "a/b", "x\ty"} {
		if _, err := Set(Actor{}, "broker.local_socket_group", stringValue(bad)); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(local_socket_group=%q) error = %v, want ErrInvalidValue", bad, err)
		}
		if got, _ := Get("broker.local_socket_group"); got.String != lastGood {
			t.Errorf("local_socket_group = %q after rejecting %q, want %q", got.String, bad, lastGood)
		}
	}

	lastGood = "0666"
	for _, good := range []string{"666", "0644", "0777"} {
		if _, err := Set(Actor{}, "broker.local_socket_mode", stringValue(good)); err != nil {
			t.Fatalf("Set(local_socket_mode=%q): %v", good, err)
		}
		lastGood = good
	}
	for _, bad := range []string{"0778", "0688", "77", "07777", "0o666", "abc"} {
		if _, err := Set(Actor{}, "broker.local_socket_mode", stringValue(bad)); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(local_socket_mode=%q) error = %v, want ErrInvalidValue", bad, err)
		}
		if got, _ := Get("broker.local_socket_mode"); got.String != lastGood {
			t.Errorf("local_socket_mode = %q after rejecting %q, want %q", got.String, bad, lastGood)
		}
	}
}

// TestREQTopics020_AutoJoinDefault checks that topics.auto_join defaults to
// true.
func TestREQTopics020_AutoJoinDefault(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)
	v, err := Get("topics.auto_join")
	if err != nil {
		t.Fatal(err)
	}
	if v.Kind != KindBool || !v.Bool {
		t.Fatalf("default topics.auto_join = %+v, want true", v)
	}
}

// TestFilePolicyKeyDocs checks that each files.* key has a documentation
// sentence.
func TestFilePolicyKeyDocs(t *testing.T) {
	for _, name := range []string{
		"files.receive_dir", "files.receive_quota_mib", "files.min_free_mib",
		"files.no_write_dirs", "files.never_send", "files.accept_from",
		"files.offer_lifetime", "files.resume_window", "files.stall_timeout",
		"files.bandwidth",
	} {
		if strings.TrimSpace(KeyDoc(name)) == "" {
			t.Errorf("%s has no documentation sentence", name)
		}
	}
}

// TestFilePolicyListForms checks each list key's accepted entry forms and a
// refused entry of every kind, and that an empty list is accepted.
func TestFilePolicyListForms(t *testing.T) {
	hex := func(n int) string { return strings.Repeat("a", n) }
	cases := []struct {
		key   string
		valid []string
		bad   []string
	}{
		{
			key:   "files.no_write_dirs",
			valid: []string{"/etc", "~/.ssh", "~/Library/LaunchAgents", ".git", "site-packages"},
			bad:   []string{"relative/path", "~user/.ssh", "", ".", ".."},
		},
		{
			key:   "files.never_send",
			valid: []string{"/proc", "~/.ssh", "~/.docker/config.json"},
			bad:   []string{".git", "relative", "~user/.ssh", ""},
		},
		{
			key: "files.accept_from",
			valid: []string{
				"*",
				"*@" + hex(12),
				"*@" + hex(64),
				"name@" + hex(12),
				"name [" + hex(6) + "]@" + hex(12),
				"name [" + hex(64) + "]@" + hex(64),
				"a[1] [abcdef]@" + hex(12),
			},
			bad: []string{
				"name",
				"name@" + hex(11),
				"name@" + hex(65),
				"name [" + hex(5) + "]@" + hex(12),
				"name [" + hex(65) + "]@" + hex(12),
				"name [" + strings.ToUpper(hex(6)) + "]@" + hex(12),
				"name@" + strings.ToUpper(hex(12)),
				"@" + hex(12),
				"",
			},
		},
	}
	for _, tc := range cases {
		spec, ok := lookupKey(tc.key)
		if !ok {
			t.Fatalf("%s is missing from the key table", tc.key)
		}
		t.Run(tc.key, func(t *testing.T) {
			for _, entry := range tc.valid {
				if err := validateValue(spec, stringListValue([]string{entry})); err != nil {
					t.Errorf("entry %q: unexpected error %v", entry, err)
				}
			}
			for _, entry := range tc.bad {
				if err := validateValue(spec, stringListValue([]string{entry})); err == nil {
					t.Errorf("entry %q: expected an error", entry)
				}
			}
			if err := validateValue(spec, stringListValue([]string{})); err != nil {
				t.Errorf("empty list: unexpected error %v", err)
			}
		})
	}
}

// TestFilePolicySetNamesTheKey checks that a refused files.* value names the
// key, changes nothing, and that an empty list reads back empty.
func TestFilePolicySetNamesTheKey(t *testing.T) {
	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)

	refused := []struct {
		key   string
		value Value
	}{
		{"files.receive_quota_mib", intValue(0)},
		{"files.min_free_mib", intValue(-1)},
		{"files.bandwidth", intValue(0)},
		{"files.offer_lifetime", durationValue(0)},
		{"files.resume_window", durationValue(-time.Second)},
		{"files.stall_timeout", durationValue(0)},
		{"files.no_write_dirs", stringListValue([]string{"relative/path"})},
		{"files.never_send", stringListValue([]string{".git"})},
		{"files.accept_from", stringListValue([]string{"name"})},
	}
	for _, tc := range refused {
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		_, err = Set(Actor{}, tc.key, tc.value)
		if !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Set(%s) error = %v, want ErrInvalidValue", tc.key, err)
		}
		if err != nil && !strings.Contains(err.Error(), tc.key) {
			t.Errorf("Set(%s) error = %v, want it to name %s", tc.key, err, tc.key)
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("a refused Set of %s changed the configuration file", tc.key)
		}
	}

	for _, key := range []string{"files.no_write_dirs", "files.never_send", "files.accept_from"} {
		if _, err := Set(Actor{}, key, stringListValue([]string{})); err != nil {
			t.Fatalf("Set(%s) to an empty list: %v", key, err)
		}
		v, err := Get(key)
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		if v.Kind != KindStringList || len(v.Strings) != 0 {
			t.Errorf("%s = %+v after emptying it, want an empty string list", key, v)
		}
	}
}

// TestREQFileTransfer079And082_ChangeAndEmptyLists checks that the user can
// change and empty files.never_send and files.no_write_dirs.
func TestREQFileTransfer079And082_ChangeAndEmptyLists(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	if _, err := Set(Actor{}, "files.never_send", stringListValue([]string{"~/.ssh"})); err != nil {
		t.Fatalf("Set(files.never_send): %v", err)
	}
	if _, err := Set(Actor{}, "files.never_send", stringListValue([]string{})); err != nil {
		t.Fatalf("emptying files.never_send: %v", err)
	}
	if v, err := Get("files.never_send"); err != nil || len(v.Strings) != 0 {
		t.Fatalf("files.never_send = %+v, %v after emptying it", v, err)
	}

	if _, err := Set(Actor{}, "files.no_write_dirs", stringListValue([]string{"/etc", ".git"})); err != nil {
		t.Fatalf("Set(files.no_write_dirs): %v", err)
	}
	if _, err := Set(Actor{}, "files.no_write_dirs", stringListValue([]string{})); err != nil {
		t.Fatalf("emptying files.no_write_dirs: %v", err)
	}
	if v, err := Get("files.no_write_dirs"); err != nil || len(v.Strings) != 0 {
		t.Fatalf("files.no_write_dirs = %+v, %v after emptying it", v, err)
	}
}

// TestFileTransferDefaultsMatchPeerstest checks that the test fake's default
// file policy is the configuration's files.* defaults.
func TestFileTransferDefaultsMatchPeerstest(t *testing.T) {
	p := peerstest.DefaultFilePolicy()
	cases := []struct {
		key  string
		want string
		got  string
	}{
		{"files.receive_dir", p.GetReceiveDir(), keyTable["files.receive_dir"].Default.String},
		{"files.receive_quota_mib", strconv.FormatUint(p.GetReceiveQuotaMib(), 10), strconv.FormatInt(keyTable["files.receive_quota_mib"].Default.Int, 10)},
		{"files.min_free_mib", strconv.FormatUint(p.GetMinFreeMib(), 10), strconv.FormatInt(keyTable["files.min_free_mib"].Default.Int, 10)},
		{"files.no_write_dirs", strings.Join(p.GetNoWriteDirs(), ","), strings.Join(keyTable["files.no_write_dirs"].Default.Strings, ",")},
		{"files.never_send", strings.Join(p.GetNeverSend(), ","), strings.Join(keyTable["files.never_send"].Default.Strings, ",")},
		{"files.offer_lifetime", p.GetOfferLifetime().AsDuration().String(), keyTable["files.offer_lifetime"].Default.Duration.String()},
		{"files.resume_window", p.GetResumeWindow().AsDuration().String(), keyTable["files.resume_window"].Default.Duration.String()},
		{"files.stall_timeout", p.GetStallTimeout().AsDuration().String(), keyTable["files.stall_timeout"].Default.Duration.String()},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s default = %q, want the peerstest default %q", c.key, c.got, c.want)
		}
	}
}
