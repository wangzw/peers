package relay

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	relayserver "github.com/wangzw/peers/pkg/relay"
)

const mib = int64(1 << 20)

// memoryStub is a memory reading a test installs through the package seam.
type memoryStub struct {
	mu        sync.Mutex
	available int64
	source    string
	err       error
	calls     atomic.Int64
	onRead    func()
}

func (s *memoryStub) read() (int64, string, error) {
	s.calls.Add(1)
	if s.onRead != nil {
		s.onRead()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.available, s.source, s.err
}

func (s *memoryStub) set(n int64) {
	s.mu.Lock()
	s.available = n
	s.mu.Unlock()
}

// memoryStubbed records whether the test on the stack has replaced the memory
// reading, so startTestRun installs defaults only when it has not.
var memoryStubbed bool

// stubMemory replaces the memory reading for a test.
func stubMemory(t *testing.T, s *memoryStub) {
	t.Helper()
	old := memoryAvailable
	memoryAvailable = s.read
	memoryStubbed = true
	t.Cleanup(func() {
		memoryAvailable = old
		memoryStubbed = false
	})
}

// softLimitRecorder records the values a test sets the runtime soft limit to.
type softLimitRecorder struct {
	mu     sync.Mutex
	limits []int64
}

func (r *softLimitRecorder) set(n int64) int64 {
	r.mu.Lock()
	r.limits = append(r.limits, n)
	r.mu.Unlock()
	return 0
}

func (r *softLimitRecorder) values() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.limits...)
}

// stubSoftLimit replaces the soft-limit setter for a test.
func stubSoftLimit(t *testing.T, r *softLimitRecorder) {
	t.Helper()
	old := setMemoryLimit
	setMemoryLimit = r.set
	t.Cleanup(func() { setMemoryLimit = old })
}

// stubRelayMemory replaces the memory reading and the soft-limit setter with
// defaults, so a relay a test starts reads no real cgroup and sets no real
// limit. A test that needs particular values stubs them first; startTestRun
// then leaves them alone.
func stubRelayMemory(t *testing.T) {
	t.Helper()
	if memoryStubbed {
		return
	}
	stubMemory(t, &memoryStub{available: 1 << 30, source: "system"})
	stubSoftLimit(t, &softLimitRecorder{})
}

// findLogLine returns the first line whose msg is msg, or nil.
func findLogLine(lines []map[string]any, msg string) map[string]any {
	for _, line := range lines {
		if got, _ := line["msg"].(string); got == msg {
			return line
		}
	}
	return nil
}

// memoryRelayConfig builds a configuration file with the test relay's address
// and mode and the given relay.max_relayed_connections.
func memoryRelayConfig(maxRelayed int) string {
	return "relay:\n  address: \"" + testCanonical + "\"\n  tls: self_signed\n  listen: \"127.0.0.1:0\"\n  max_relayed_connections: " + strconv.Itoa(maxRelayed) + "\nupdate:\n  check: false\n"
}

// TestMemoryCheckStatedFigures checks that the defaults need the stated 112 MiB
// in off mode and 184 MiB in self_signed mode.
func TestMemoryCheckStatedFigures(t *testing.T) {
	cases := []struct {
		mode       relayserver.Mode
		required   int64
		perRelayed int64
	}{
		{relayserver.ModeOff, 112 * mib, 163840},
		{relayserver.ModeSelfSigned, 184 * mib, 245760},
	}
	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			t.Setenv("GOMEMLIMIT", "")
			stub := &memoryStub{available: 1 << 30, source: "cgroup"}
			stubMemory(t, stub)
			stubSoftLimit(t, &softLimitRecorder{})
			cfg := defaultConfig()
			cfg.tls = tc.mode

			m, warning := memoryCheck(cfg, tc.mode, testRelayLog(io.Discard))
			if warning != "" {
				t.Errorf("warning = %q, want none with 1 GiB available", warning)
			}
			if m.Required != tc.required {
				t.Errorf("required = %d, want %d", m.Required, tc.required)
			}
			if m.Available != 1<<30 || m.Source != "cgroup" {
				t.Errorf("available, source = %d, %q; want 1 GiB from cgroup", m.Available, m.Source)
			}
			if m.Share != 50 {
				t.Errorf("share = %d, want 50", m.Share)
			}
			if m.PerRelayedConnection != tc.perRelayed {
				t.Errorf("per_relayed_connection = %d, want %d", m.PerRelayedConnection, tc.perRelayed)
			}
		})
	}
}

// TestMemoryCheckExample checks the record values, the exact message and the
// Warn line's fields of the documented defaults with a 320 MiB cgroup limit.
func TestMemoryCheckExample(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 320 * mib, source: "cgroup"}
	stubMemory(t, stub)
	rec := &softLimitRecorder{}
	stubSoftLimit(t, rec)
	logs := new(bytes.Buffer)

	m, warning := memoryCheck(defaultConfig(), relayserver.ModeSelfSigned, testRelayLog(logs))

	want := Memory{Available: 320 * mib, Source: "cgroup", Required: 184 * mib, Share: 50, PerRelayedConnection: 245760}
	if m != want {
		t.Errorf("memory = %+v, want %+v", m, want)
	}
	wantWarning := "relay.max_relayed_connections 512 and relay.max_connections 2048 need about 184 MiB, more than half of the 320 MiB available to the relay (cgroup); lower relay.max_relayed_connections to 292 or give the relay more memory"
	if warning != wantWarning {
		t.Errorf("warning = %q, want %q", warning, wantWarning)
	}

	line := findLogLine(decodedLines(logs.Bytes()), "relay: configured caps may exceed memory")
	if line == nil {
		t.Fatalf("no Warn line, want one:\n%s", logs.String())
	}
	for key, want := range map[string]string{
		"required":  "192937984",
		"available": "335544320",
		"source":    "cgroup",
		"share":     "50",
		"key":       "relay.max_relayed_connections",
		"suggested": "292",
	} {
		if got := fmt.Sprint(line[key]); got != want {
			t.Errorf("%s = %s, want %s", key, got, want)
		}
	}
	if got := rec.values(); len(got) != 1 || got[0] != 301989888 {
		t.Errorf("soft memory limit values = %v, want [301989888]", got)
	}
}

// TestMemoryCheckNamesLargerTerm checks that the key named is the one whose
// term in the required memory is the larger.
func TestMemoryCheckNamesLargerTerm(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 200 * mib, source: "system"}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})
	cfg := defaultConfig()
	cfg.maxRelayed = 1
	logs := new(bytes.Buffer)

	_, warning := memoryCheck(cfg, relayserver.ModeSelfSigned, testRelayLog(logs))
	if !strings.Contains(warning, "lower relay.max_connections to 1598 or give the relay more memory") {
		t.Errorf("warning = %q, want it to name relay.max_connections and 1598", warning)
	}
	line := findLogLine(decodedLines(logs.Bytes()), "relay: configured caps may exceed memory")
	if line == nil {
		t.Fatalf("no Warn line, want one:\n%s", logs.String())
	}
	if got := fmt.Sprint(line["key"]); got != "relay.max_connections" {
		t.Errorf("key = %s, want relay.max_connections", got)
	}
	if got := fmt.Sprint(line["suggested"]); got != "1598" {
		t.Errorf("suggested = %s, want 1598", got)
	}
}

// TestMemoryCheckSuggestsOtherKey checks that when the larger-term key has no
// value within the share, the message names the other key.
func TestMemoryCheckSuggestsOtherKey(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 600000, source: "system"}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})
	cfg := defaultConfig()
	cfg.maxRelayed = 1
	cfg.maxConns = 5
	logs := new(bytes.Buffer)

	_, warning := memoryCheck(cfg, relayserver.ModeSelfSigned, testRelayLog(logs))
	if !strings.Contains(warning, "lower relay.max_connections to 2 or give the relay more memory") {
		t.Errorf("warning = %q, want it to name relay.max_connections and 2", warning)
	}
	line := findLogLine(decodedLines(logs.Bytes()), "relay: configured caps may exceed memory")
	if line == nil {
		t.Fatalf("no Warn line, want one:\n%s", logs.String())
	}
	if got := fmt.Sprint(line["key"]); got != "relay.max_connections" {
		t.Errorf("key = %s, want relay.max_connections", got)
	}
	if got := fmt.Sprint(line["suggested"]); got != "2" {
		t.Errorf("suggested = %s, want 2", got)
	}
}

// TestMemoryCheckNoKey checks that neither key can bring the need within the
// share, so the message only asks for more memory.
func TestMemoryCheckNoKey(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 400000, source: "system"}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})
	cfg := defaultConfig()
	cfg.maxRelayed = 1
	cfg.maxConns = 5
	logs := new(bytes.Buffer)

	_, warning := memoryCheck(cfg, relayserver.ModeSelfSigned, testRelayLog(logs))
	if !strings.HasSuffix(warning, "(system); give the relay more memory") {
		t.Errorf("warning = %q, want it to end by asking for more memory", warning)
	}
	if strings.Contains(warning, "lower ") {
		t.Errorf("warning = %q, want no key", warning)
	}
	line := findLogLine(decodedLines(logs.Bytes()), "relay: configured caps may exceed memory")
	if line == nil {
		t.Fatalf("no Warn line, want one:\n%s", logs.String())
	}
	for _, key := range []string{"key", "suggested"} {
		if _, ok := line[key]; ok {
			t.Errorf("the Warn line carries %q although no key can bring the need within the share", key)
		}
	}
}

// TestMemoryCheckAtShare checks that exactly half the available memory raises no
// warning.
func TestMemoryCheckAtShare(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	stub := &memoryStub{available: 368 * mib, source: "cgroup"}
	stubMemory(t, stub)
	stubSoftLimit(t, &softLimitRecorder{})
	logs := new(bytes.Buffer)

	m, warning := memoryCheck(defaultConfig(), relayserver.ModeSelfSigned, testRelayLog(logs))
	if warning != "" {
		t.Errorf("warning = %q, want none when the need equals the share", warning)
	}
	if m.Required != 184*mib {
		t.Errorf("required = %d, want 184 MiB", m.Required)
	}
	if findLogLine(decodedLines(logs.Bytes()), "relay: configured caps may exceed memory") != nil {
		t.Errorf("a Warn line was written although the need equals the share:\n%s", logs.String())
	}
}

// TestMemoryCheckUnknownMemory checks that an unreadable memory gives the Info
// line, source unknown, available zero and no warning.
func TestMemoryCheckUnknownMemory(t *testing.T) {
	readErr := errors.New("/proc/meminfo: permission denied")
	stub := &memoryStub{err: readErr}
	stubMemory(t, stub)
	rec := &softLimitRecorder{}
	stubSoftLimit(t, rec)
	logs := new(bytes.Buffer)

	m, warning := memoryCheck(defaultConfig(), relayserver.ModeSelfSigned, testRelayLog(logs))
	if warning != "" {
		t.Errorf("warning = %q, want none when the memory cannot be read", warning)
	}
	want := Memory{Available: 0, Source: "unknown", Required: 184 * mib, Share: 50, PerRelayedConnection: 245760}
	if m != want {
		t.Errorf("memory = %+v, want %+v", m, want)
	}
	lines := decodedLines(logs.Bytes())
	info := findLogLine(lines, "relay: available memory unknown")
	if info == nil {
		t.Fatalf("no Info line, want one:\n%s", logs.String())
	}
	if got, _ := info["error"].(string); got != readErr.Error() {
		t.Errorf("error = %q, want %q", got, readErr.Error())
	}
	if findLogLine(lines, "relay: configured caps may exceed memory") != nil {
		t.Errorf("a Warn line was written although the memory is unknown:\n%s", logs.String())
	}
	if got := rec.values(); len(got) != 0 {
		t.Errorf("soft memory limit values = %v, want none", got)
	}
}

// TestMemoryCheckSoftLimit checks that the runtime soft limit is set to 90% of
// a cgroup limit without GOMEMLIMIT and left alone otherwise.
func TestMemoryCheckSoftLimit(t *testing.T) {
	cases := []struct {
		name       string
		source     string
		gomemlimit string
		want       []int64
	}{
		{"cgroup without GOMEMLIMIT", "cgroup", "", []int64{301989888}},
		{"cgroup with GOMEMLIMIT=off", "cgroup", "off", nil},
		{"system", "system", "", nil},
		{"cgroup with GOMEMLIMIT", "cgroup", "1GiB", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOMEMLIMIT", tc.gomemlimit)
			stub := &memoryStub{available: 320 * mib, source: tc.source}
			stubMemory(t, stub)
			rec := &softLimitRecorder{}
			stubSoftLimit(t, rec)

			memoryCheck(defaultConfig(), relayserver.ModeSelfSigned, testRelayLog(io.Discard))
			got := rec.values()
			if len(got) != len(tc.want) {
				t.Fatalf("soft memory limit values = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("soft memory limit values = %v, want %v", got, tc.want)
				}
			}
		})
	}
}
