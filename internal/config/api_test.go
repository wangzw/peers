package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestDataUnavailableErrorWithoutCause checks that DataUnavailableError
// without a cause still reports and unwraps to ErrDataUnavailable.
func TestDataUnavailableErrorWithoutCause(t *testing.T) {
	e := &DataUnavailableError{}
	if got := e.Error(); got != ErrDataUnavailable.Error() {
		t.Fatalf("Error() = %q, want %q", got, ErrDataUnavailable.Error())
	}
	if !errors.Is(e, ErrDataUnavailable) {
		t.Fatal("errors.Is(DataUnavailableError{}, ErrDataUnavailable) = false")
	}
	if causes := e.Unwrap(); len(causes) != 1 {
		t.Fatalf("Unwrap() has %d causes, want 1", len(causes))
	}
}

// TestLoadReportsRecordedAccountInitFailure checks that Load reports an
// account-initialization failure recorded earlier and consumes it.
func TestLoadReportsRecordedAccountInitFailure(t *testing.T) {
	installCoreForTest(t, nil)
	boom := errors.New("account runtime directory unavailable")
	setAccountInitErr(boom)
	t.Cleanup(func() { _ = takeAccountInitErr() })

	if err := Load(ModeUser, ""); !errors.Is(err, boom) {
		t.Fatalf("Load() error = %v, want the recorded account-init error", err)
	}
	if c := currentCore(); c != nil {
		t.Fatal("Load published a core after the account-init failure")
	}
	if pending := takeAccountInitErr(); pending != nil {
		t.Fatalf("the account-init error was not consumed, still %v", pending)
	}
}

// TestLoadClosesTheCoreWhenLoadFails checks that Load closes the core it built
// and publishes nothing when load fails.
func TestLoadClosesTheCoreWhenLoadFails(t *testing.T) {
	installCoreForTest(t, nil)
	base := t.TempDir()
	oldRoot := runtimeRoot
	oldHome := homeDirSource
	runtimeRoot = func(int) string { return filepath.Join(base, "runtime") }
	homeDirSource = func() (string, error) { return "", errors.New("no home directory") }
	t.Cleanup(func() {
		runtimeRoot = oldRoot
		homeDirSource = oldHome
	})
	if err := takeAccountInitErr(); err != nil {
		t.Fatalf("a previous test left an account-init error: %v", err)
	}

	err := Load(ModeUser, "")
	if err == nil || !strings.Contains(err.Error(), "cannot determine the home directory") {
		t.Fatalf("Load() error = %v, want the path-resolution failure", err)
	}
	if c := currentCore(); c != nil {
		t.Fatal("Load published a core after load failed")
	}
}

// TestLoadPublishesCoreAndCloseReleasesIt checks that Load publishes the core
// it builds and Close releases it.
func TestLoadPublishesCoreAndCloseReleasesIt(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	base := t.TempDir()
	home := filepath.Join(base, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	oldRoot := runtimeRoot
	oldHome := homeDirSource
	runtimeRoot = func(int) string { return filepath.Join(base, "runtime") }
	homeDirSource = func() (string, error) { return home, nil }
	t.Cleanup(func() {
		runtimeRoot = oldRoot
		homeDirSource = oldHome
	})
	if err := takeAccountInitErr(); err != nil {
		t.Fatalf("a previous test left an account-init error: %v", err)
	}

	if err := Load(ModeUser, ""); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if v, err := Get("broker.listen"); err != nil || v.String != ":17443" {
		t.Fatalf("Get(broker.listen) = %+v, %v, want the default", v, err)
	}
	wantConfig := filepath.Join(home, ".peers", "config.yaml")
	if got := Paths().ConfigFile; got != wantConfig {
		t.Fatalf("Paths().ConfigFile = %q, want %q", got, wantConfig)
	}

	Close()
	if c := currentCore(); c != nil {
		t.Fatal("Close did not release the loaded core")
	}
	if Paths() != (PathSet{}) {
		t.Fatalf("Paths() after Close = %+v, want the zero PathSet", Paths())
	}
	if _, err := Get("broker.listen"); !errors.Is(err, ErrNotLoaded) {
		t.Fatalf("Get after Close error = %v, want ErrNotLoaded", err)
	}
}

// TestSetBeforeLoadReportsNotLoaded checks that Set before Load reports
// ErrNotLoaded.
func TestSetBeforeLoadReportsNotLoaded(t *testing.T) {
	installCoreForTest(t, nil)
	if _, err := Set(Actor{}, "broker.public", boolValue(true)); !errors.Is(err, ErrNotLoaded) {
		t.Fatalf("Set before Load error = %v, want ErrNotLoaded", err)
	}
}

// panicText runs fn, requires it to panic, and returns the panic text so a test
// can tell the guarded branches apart.
func panicText(t *testing.T, fn func()) string {
	t.Helper()
	var text string
	func() {
		defer func() {
			if r := recover(); r != nil {
				if s, ok := r.(string); ok {
					text = s
				} else {
					text = fmt.Sprint(r)
				}
			}
		}()
		fn()
	}()
	if text == "" {
		t.Fatal("expected a panic, got none")
	}
	return text
}

// TestRegistrationEntryPointsGuardNilAndUnknownKey checks that each
// registration entry point refuses a nil callback and an unknown key with its
// own panic message.
func TestRegistrationEntryPointsGuardNilAndUnknownKey(t *testing.T) {
	c := newCore()
	c.logger = testLogger()
	installCoreForTest(t, c)

	cases := []struct {
		name string
		fn   func()
		want string
	}{
		{"SubscribeAdvertised nil", func() { SubscribeAdvertised(nil) }, "nil callback"},
		{"Validate nil", func() { Validate("broker.public", nil) }, "nil callback"},
		{"Subscribe nil", func() { Subscribe("broker.public", nil) }, "nil callback"},
		{"Validate unknown key", func() { Validate("no.such.key", func(Value, Value) error { return nil }) }, "unknown key"},
		{"Subscribe unknown key", func() { Subscribe("no.such.key", func(Value, Value) {}) }, "unknown key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := panicText(t, tc.fn); !strings.Contains(got, tc.want) {
				t.Fatalf("panic = %q, want it to contain %q", got, tc.want)
			}
		})
	}
}

// closeErrorListener stands in for a bound listener whose Close fails, so the
// probe's close-error branch is reachable without a real socket.
type closeErrorListener struct{ err error }

func (l *closeErrorListener) Accept() (net.Conn, error) { return nil, l.err }
func (l *closeErrorListener) Close() error              { return l.err }
func (l *closeErrorListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
}

// TestProbeListenReportsCloseFailure checks that ProbeListen reports a failed
// close separately from a failed bind and keeps the close error reachable with
// errors.Is.
func TestProbeListenReportsCloseFailure(t *testing.T) {
	boom := errors.New("close failed")
	prev := probeListenNet
	probeListenNet = func(string, string) (net.Listener, error) {
		return &closeErrorListener{err: boom}, nil
	}
	t.Cleanup(func() { probeListenNet = prev })

	err := ProbeListen("127.0.0.1:17443")
	if err == nil || !strings.Contains(err.Error(), "cannot close the probe listener") {
		t.Fatalf("ProbeListen() error = %v, want the close-failure message", err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("ProbeListen() error = %v, want it to wrap the close error", err)
	}
}

// TestListenFromFileReportsReadAndTypeErrors checks that ListenFromFile
// reports an unreadable file and a wrongly typed broker.listen as its own
// errors.
func TestListenFromFileReportsReadAndTypeErrors(t *testing.T) {
	if _, err := ListenFromFile(t.TempDir()); err == nil || !strings.Contains(err.Error(), "cannot read") {
		t.Fatalf("ListenFromFile(directory) error = %v, want a read error", err)
	}

	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "broker:\n  listen:\n    - a\n    - b\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := ListenFromFile(path)
	if !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "broker.listen") {
		t.Fatalf("ListenFromFile(wrong type) error = %v, want an ErrInvalidValue naming broker.listen", err)
	}
}

// TestAuditWritesThroughLoadedCore checks that Audit writes through the loaded
// core's log and ReadAudit reads the record back.
func TestAuditWritesThroughLoadedCore(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	Audit(Event{Event: EventConfigSet, Key: "broker.public", Actor: "tester", Account: "tester"})

	events, err := ReadAudit(time.Time{}, 0)
	if err != nil {
		t.Fatalf("ReadAudit: %v", err)
	}
	for _, e := range events {
		if e.Event == EventConfigSet && e.Key == "broker.public" && e.Actor == "tester" {
			return
		}
	}
	t.Fatalf("ReadAudit returned %d events without the config_set record just audited", len(events))
}

// TestReadAuditLimitReturnsTheNewest checks that the package-level ReadAudit
// returns only the newest records when given a limit.
func TestReadAuditLimitReturnsTheNewest(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 4; i++ {
		Audit(Event{
			Time:   base.Add(time.Duration(i) * time.Minute),
			Event:  EventLinkUp,
			Detail: fmt.Sprintf("record-%d", i),
		})
	}

	events, err := ReadAudit(time.Time{}, 2)
	if err != nil {
		t.Fatalf("ReadAudit: %v", err)
	}
	if len(events) != 2 || events[0].Detail != "record-2" || events[1].Detail != "record-3" {
		t.Errorf("ReadAudit with limit 2 = %v, want the newest two records", eventDetails(events))
	}
	all, err := ReadAudit(time.Time{}, 0)
	if err != nil {
		t.Fatalf("ReadAudit without a limit: %v", err)
	}
	if len(all) != 4 {
		t.Errorf("ReadAudit without a limit returned %d records, want 4", len(all))
	}
}

// TestAppendAuditReportsOpenFailure checks that AppendAudit reports a log it
// cannot open.
func TestAppendAuditReportsOpenFailure(t *testing.T) {
	if err := AppendAudit("", Event{Event: EventLinkUp}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("AppendAudit(empty path) error = %v, want the empty-path error", err)
	}
	if err := AppendAudit(t.TempDir(), Event{Event: EventLinkUp}); err == nil || !strings.Contains(err.Error(), "cannot open the audit log") {
		t.Fatalf("AppendAudit(directory) error = %v, want the open-failure error", err)
	}
}

// TestListenFromFile checks that ListenFromFile applies the same defaults and
// syntax rules as a Broker loading the file.
func TestListenFromFile(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		missing bool
		want    string
		wantErr string
	}{
		{name: "missing file uses the default", missing: true, want: ":17443"},
		{name: "configured value", body: "broker:\n  listen: \"127.0.0.1:7777\"\n", want: "127.0.0.1:7777"},
		{name: "empty value disables listening", body: "broker:\n  listen: \"\"\n", want: ""},
		{name: "absent key uses the default", body: "broker:\n  public: false\n", want: ":17443"},
		{name: "invalid syntax", body: "broker:\n  listen: \"not an address\"\n", wantErr: "broker.listen"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if !tc.missing {
				if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := ListenFromFile(path)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ListenFromFile error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ListenFromFile: %v", err)
			}
			if got != tc.want {
				t.Errorf("ListenFromFile = %q, want %q", got, tc.want)
			}
		})
	}
}

type probeRecord struct {
	net.Listener
	requested string
	closed    bool
}

func (r *probeRecord) Close() error {
	r.closed = true
	return r.Listener.Close()
}

// recordProbeListeners replaces ProbeListen's listener factory with one that
// binds an ephemeral loopback port and records each listener, so a test can
// assert it was closed without ever re-binding a released port.
func recordProbeListeners() (*[]*probeRecord, func()) {
	prev := probeListenNet
	var records []*probeRecord
	probeListenNet = func(network, requested string) (net.Listener, error) {
		ln, err := net.Listen(network, "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		rec := &probeRecord{Listener: ln, requested: requested}
		records = append(records, rec)
		return rec, nil
	}
	return &records, func() { probeListenNet = prev }
}

// TestProbeListenLeavesNoListener checks that ProbeListen closes its listener,
// rejects an occupied address and treats an empty address as not listening.
func TestProbeListenLeavesNoListener(t *testing.T) {
	const addr = "127.0.0.1:17445"
	records, restore := recordProbeListeners()
	err := ProbeListen(addr)
	restore()
	if err != nil {
		t.Fatalf("ProbeListen(%q) error = %v", addr, err)
	}
	if got := len(*records); got != 1 {
		t.Fatalf("ProbeListen opened %d listeners, want 1", got)
	}
	rec := (*records)[0]
	if rec.requested != addr {
		t.Fatalf("ProbeListen bound %q, want the requested %q", rec.requested, addr)
	}
	if !rec.closed {
		t.Fatalf("ProbeListen left its listener on %s open", rec.Addr())
	}

	// An occupied address is rejected without disturbing the listener that
	// occupies it.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()
	if err := ProbeListen(occupied.Addr().String()); err == nil {
		t.Fatalf("ProbeListen(%q) accepted an occupied address", occupied.Addr())
	}

	// An empty broker.listen means "do not listen"; anything that broker.listen
	// rejects is rejected here too.
	if err := ProbeListen(""); err != nil {
		t.Fatalf("ProbeListen(\"\") error = %v, want nil for a disabled listener", err)
	}
	if err := ProbeListen("no-port"); err == nil {
		t.Fatal("ProbeListen accepted an address that broker.listen rejects")
	}
}

// TestREQBrokerConfig034_ListenValidatorLeavesPortFree checks that a successful
// Set through the broker.listen probe leaves the port free.
func TestREQBrokerConfig034_ListenValidatorLeavesPortFree(t *testing.T) {
	c, _ := newValueCore(t, "broker:\n  listen: \":17443\"\n", "")
	installCoreForTest(t, c)

	const addr = "127.0.0.1:17444"
	Validate("broker.listen", func(old, new Value) error { return ProbeListen(new.String) })

	records, restore := recordProbeListeners()
	defer restore()
	for i := 0; i < 2; i++ {
		if _, err := Set(Actor{}, "broker.listen", stringValue(addr)); err != nil {
			t.Fatalf("Set(broker.listen) %d error = %v", i+1, err)
		}
	}
	if got := len(*records); got != 2 {
		t.Fatalf("the broker.listen validator probed %d times, want 2", got)
	}
	for i, rec := range *records {
		if rec.requested != addr {
			t.Fatalf("probe %d bound %q, want %q", i+1, rec.requested, addr)
		}
		if !rec.closed {
			t.Fatalf("probe %d left its listener on %s open", i+1, rec.Addr())
		}
	}
}

// TestRelayAdvertisedConstants checks the relay address kind and its cap.
func TestRelayAdvertisedConstants(t *testing.T) {
	if AdvertisedKindRelay != "relay" {
		t.Errorf("AdvertisedKindRelay = %q, want %q", AdvertisedKindRelay, "relay")
	}
	if MaxRelayAdvertised != 4 {
		t.Errorf("MaxRelayAdvertised = %d, want 4", MaxRelayAdvertised)
	}
	if AdvertisedKindRelay == AdvertisedKindDirect {
		t.Errorf("AdvertisedKindRelay = %q, want a kind other than %q", AdvertisedKindRelay, AdvertisedKindDirect)
	}
}

// TestREQBrokerPairing028_HostnameExportedEntry checks that Hostname uses the
// loaded instance's source, falls back to the process hostname and reports a
// read failure as an empty string with a log entry.
func TestREQBrokerPairing028_HostnameExportedEntry(t *testing.T) {
	t.Run("loaded instance uses its own source", func(t *testing.T) {
		c := newCore()
		c.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
		c.hostname = func() (string, error) { return "work station (lab)", nil }
		installCoreForTest(t, c)

		if got, want := Hostname(), "work-station--lab-"; got != want {
			t.Fatalf("Hostname() = %q, want %q", got, want)
		}
	})

	t.Run("loaded instance logs a read failure", func(t *testing.T) {
		var buf bytes.Buffer
		c := newCore()
		c.logger = slog.New(slog.NewTextHandler(&buf, nil))
		c.hostname = func() (string, error) { return "", errors.New("hostname unavailable") }
		installCoreForTest(t, c)

		if got := Hostname(); got != "" {
			t.Fatalf("Hostname() = %q, want an empty string", got)
		}
		if logged := buf.String(); !strings.Contains(logged, "hostname unavailable") {
			t.Fatalf("log = %q, want it to name the hostname failure", logged)
		}
	})

	t.Run("no loaded instance uses the process hostname", func(t *testing.T) {
		installCoreForTest(t, nil)

		name, err := os.Hostname()
		got := Hostname()
		if err != nil {
			if got != "" {
				t.Fatalf("Hostname() = %q after os.Hostname failed, want an empty string", got)
			}
			return
		}
		if want := sanitizeHostname(name); got != want {
			t.Fatalf("Hostname() = %q, want the sanitized process hostname %q", got, want)
		}
	})
}

// TestRelaysBeforeLoadAndAfterClose checks the exported functions in the
// unloaded state and after Close.
func TestRelaysBeforeLoadAndAfterClose(t *testing.T) {
	t.Run("before Load", func(t *testing.T) {
		installCoreForTest(t, nil)
		if Relays() != nil {
			t.Error("Relays() before Load did not return nil")
		}
		if HasRelayKey("relay.example.net:17444") {
			t.Error("HasRelayKey before Load did not return false")
		}
		SetLocalFingerprint(testFingerprint(1))
		mustPanic(t, "SubscribeRelays before Load", func() {
			SubscribeRelays(func(old, new []RelayEntry) {})
		})
	})

	t.Run("after Close", func(t *testing.T) {
		c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
		installCoreForTest(t, c)
		SetLocalFingerprint(testFingerprint(1))
		before := copyAddresses(c.advertised)

		Close()

		if Relays() != nil {
			t.Error("Relays() after Close did not return nil")
		}
		if HasRelayKey("relay.example.net:17444") {
			t.Error("HasRelayKey after Close did not return false")
		}
		SetLocalFingerprint(testFingerprint(2))
		if !sameAddresses(before, c.advertised) {
			t.Errorf("SetLocalFingerprint after Close changed the advertised list from %v to %v", before, c.advertised)
		}
		mustPanic(t, "SubscribeRelays after Close", func() {
			SubscribeRelays(func(old, new []RelayEntry) {})
		})
	})
}

// TestSubscribeRelaysRefusesNil checks that SubscribeRelays refuses a nil
// callback on a loaded configuration.
func TestSubscribeRelaysRefusesNil(t *testing.T) {
	c, _ := newRelayCore(t, relayHomeConfig(relayTestSecret))
	installCoreForTest(t, c)

	if got := panicText(t, func() { SubscribeRelays(nil) }); !strings.Contains(got, "nil callback") {
		t.Fatalf("panic = %q, want it to name the nil callback", got)
	}
}

// TestObsoleteKeysBeforeLoadAndAfterClose checks the unloaded states.
func TestObsoleteKeysBeforeLoadAndAfterClose(t *testing.T) {
	installCoreForTest(t, nil)
	if got := ObsoleteKeys(); got != nil {
		t.Errorf("ObsoleteKeys() before Load = %v, want nil", got)
	}
	c, _ := newRelayCore(t, "\nrelays:\n  home:\n    address: home.example.net:17444\n    api_key: "+relayTestSecret+"\n    fingerprint: abc\n")
	installCoreForTest(t, c)
	if got := ObsoleteKeys(); len(got) != 1 {
		t.Fatalf("ObsoleteKeys() = %v, want one key", got)
	}
	Close()
	if got := ObsoleteKeys(); got != nil {
		t.Errorf("ObsoleteKeys() after Close = %v, want nil", got)
	}
}

// TestConfigDigestBeforeLoadAndAfterClose checks that the digest is empty in the
// unloaded state and after Close.
func TestConfigDigestBeforeLoadAndAfterClose(t *testing.T) {
	installCoreForTest(t, nil)
	if got := ConfigDigest(); got != "" {
		t.Fatalf("ConfigDigest() before Load = %q, want empty", got)
	}

	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	if got := ConfigDigest(); got != digestOf(readConfigBytes(t, path)) {
		t.Fatalf("ConfigDigest() after Load = %q, want the file's digest", got)
	}

	Close()
	if got := ConfigDigest(); got != "" {
		t.Fatalf("ConfigDigest() after Close = %q, want empty", got)
	}
}

// TestConfigLoadOnlyOnce checks that a second Load returns ErrAlreadyLoaded.
func TestConfigLoadOnlyOnce(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)
	if err := Load(ModeUser, ""); !errors.Is(err, ErrAlreadyLoaded) {
		t.Fatalf("second Load error = %v, want ErrAlreadyLoaded", err)
	}
}

// TestErrEmbeddedFixedText checks the text of the sentinel a Set matches when
// an embedded Broker holds the key fixed.
func TestErrEmbeddedFixedText(t *testing.T) {
	want := "an embedded Broker listens on no address and has no local socket"
	if got := ErrEmbeddedFixed.Error(); got != want {
		t.Fatalf("ErrEmbeddedFixed.Error() = %q, want %q", got, want)
	}
}

// TestLoadEmbeddedModeFails checks that Load refuses ModeEmbedded with an error
// naming the embedded mode and creates no path.
func TestLoadEmbeddedModeFails(t *testing.T) {
	t.Run("occupied runtime directory", func(t *testing.T) {
		installCoreForTest(t, nil)
		base := t.TempDir()
		preferred := filepath.Join(base, "preferred")
		mkdir(t, filepath.Join(base, "target"), 0o700)
		symlink(t, filepath.Join(base, "target"), preferred)
		missingBase := filepath.Join(base, "missing")
		oldRoot, oldFallback := runtimeRoot, runtimeFallbackBase
		runtimeRoot = func(int) string { return preferred }
		runtimeFallbackBase = func(int) (string, error) { return missingBase, nil }
		t.Cleanup(func() {
			runtimeRoot = oldRoot
			runtimeFallbackBase = oldFallback
		})
		if err := takeAccountInitErr(); err != nil {
			t.Fatalf("a previous test left an account-init error: %v", err)
		}

		err := Load(ModeEmbedded, "")
		if err == nil {
			t.Fatal("Load(ModeEmbedded) = nil, want an error naming the embedded mode")
		}
		if !strings.Contains(err.Error(), "embedded") {
			t.Fatalf("Load(ModeEmbedded) error = %q, want it to name the embedded mode", err)
		}
		if c := currentCore(); c != nil {
			t.Fatal("Load published a core after refusing ModeEmbedded")
		}
	})

	t.Run("creates no path", func(t *testing.T) {
		installCoreForTest(t, nil)
		base := t.TempDir()
		runtimeDir := filepath.Join(base, "runtime")
		home := filepath.Join(base, "home")
		oldRoot := runtimeRoot
		oldHome := homeDirSource
		runtimeRoot = func(int) string { return runtimeDir }
		homeDirSource = func() (string, error) { return home, nil }
		t.Cleanup(func() {
			runtimeRoot = oldRoot
			homeDirSource = oldHome
		})
		if err := takeAccountInitErr(); err != nil {
			t.Fatalf("a previous test left an account-init error: %v", err)
		}

		err := Load(ModeEmbedded, "")
		if err == nil {
			t.Fatal("Load(ModeEmbedded) = nil, want an error naming the embedded mode")
		}
		if !strings.Contains(err.Error(), "embedded") {
			t.Fatalf("Load(ModeEmbedded) error = %q, want it to name the embedded mode", err)
		}
		if _, statErr := os.Stat(runtimeDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("Load(ModeEmbedded) created the runtime directory: stat error = %v", statErr)
		}
		if _, statErr := os.Stat(home); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("Load(ModeEmbedded) created the home directory: stat error = %v", statErr)
		}
		if c := currentCore(); c != nil {
			t.Fatal("Load published a core after refusing ModeEmbedded")
		}
	})
}

// levelGateHandler records every record it is given but reports Enabled for no
// level below min. An audit event written through Handle alone still reaches it.
type levelGateHandler struct {
	*recordHandler
	min slog.Level
}

func (h levelGateHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.min
}

// TestEmbeddedInMemoryAuditIgnoresLogLevel checks that a Set on an embedded
// Broker without a persistence directory reaches a logger that refuses INFO:
// the audit event is passed to Handle directly, so log.level never filters it.
func TestEmbeddedInMemoryAuditIgnoresLogLevel(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	rec := &recordHandler{}
	logger := slog.New(levelGateHandler{recordHandler: rec, min: slog.LevelError})
	if err := LoadEmbedded(EmbeddedOptions{Logger: logger}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if _, err := Set(Actor{Account: "ana"}, "broker.alias", stringValue("embed.alias")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}

	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("run log holds %d audit events, want 1", len(records))
	}
	if event, _ := recordStringAttr(records[0], "audit_event"); event != string(EventConfigSet) {
		t.Errorf("audit_event = %q, want %q", event, EventConfigSet)
	}
	if records[0].Message != auditRunLogMessage {
		t.Errorf("message = %q, want %q", records[0].Message, auditRunLogMessage)
	}
	if key, _ := recordStringAttr(records[0], "key"); key != "broker.alias" {
		t.Errorf("key = %q, want broker.alias", key)
	}
}

// TestEmbeddedInMemoryReadAuditReturnsNoRecord checks that ReadAudit on an
// embedded Broker without a persistence directory returns no record and no
// error, before and after an audited change.
func TestEmbeddedInMemoryReadAuditReturnsNoRecord(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	if err := LoadEmbedded(EmbeddedOptions{Logger: slog.New(&recordHandler{})}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if events, err := ReadAudit(time.Time{}, 0); err != nil || len(events) != 0 {
		t.Fatalf("ReadAudit() before a change = %d records, %v; want none, nil", len(events), err)
	}
	if _, err := Set(Actor{Account: "ana"}, "broker.alias", stringValue("embed.alias")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}
	if events, err := ReadAudit(time.Time{}, 0); err != nil || len(events) != 0 {
		t.Fatalf("ReadAudit() after a change = %d records, %v; want none, nil", len(events), err)
	}
}

// TestEmbeddedPersistAuditWrittenAtOnce checks that with a persistence
// directory a config_set is a line of P/audit.log right after Set returns,
// before FlushAudit or Close.
func TestEmbeddedPersistAuditWrittenAtOnce(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	if err := LoadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(&recordHandler{})}); err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if _, err := Set(Actor{Account: "ana"}, "broker.alias", stringValue("embed.alias")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}

	data, err := os.ReadFile(Paths().AuditLog)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	for _, want := range []string{`"event":"config_set"`, `"key":"broker.alias"`} {
		if !strings.Contains(string(data), want) {
			t.Errorf("audit log = %q, want it to contain %q", data, want)
		}
	}
	if bytes.Count(data, []byte("\n")) != 1 {
		t.Errorf("audit log = %q, want exactly one record", data)
	}
}

// TestEmbeddedInMemoryMergeWindowFlushedByFlushAudit checks that an embedded
// Broker without a persistence directory merges two events of one source, writes
// nothing before FlushAudit, then writes one run-log event with the merged count
// and, after the window is gone, no further event.
func TestEmbeddedInMemoryMergeWindowFlushedByFlushAudit(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	rec := &recordHandler{}
	c := newEmbeddedTestCore(t, slog.New(rec))
	if err := c.loadEmbedded(EmbeddedOptions{Logger: slog.New(rec)}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	timers := &auditTestTimers{}
	c.openMemoryAudit().afterFunc = timers.afterFunc
	installCoreForTest(t, c)

	base := c.now()
	merge := "source:203.0.113.7/32"
	for _, offset := range []time.Duration{0, time.Minute} {
		Audit(Event{
			Time:     base.Add(offset),
			Event:    EventConnectionRejected,
			MergeKey: merge,
			Detail:   "not a peer from 203.0.113.7/32",
		})
	}
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 0 {
		t.Fatalf("run log holds %d audit events before FlushAudit, want 0", len(records))
	}
	if events, err := ReadAudit(time.Time{}, 0); err != nil || len(events) != 0 {
		t.Fatalf("ReadAudit() = %d records, %v; want 0, nil", len(events), err)
	}

	FlushAudit()
	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("FlushAudit wrote %d audit events, want 1", len(records))
	}
	if count, _ := recordUintAttr(records[0], "count"); count != 2 {
		t.Errorf("flushed count = %d, want 2", count)
	}

	timers.fireAll()
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 1 {
		t.Fatalf("a later expiry wrote another event; run log holds %d, want 1", len(records))
	}
}

// TestEmbeddedPersistMergeWindowFlushedByFlushAudit checks that with a
// persistence directory two mergeable events stay in memory until FlushAudit
// writes one record, the log stays open, and Close writes a window opened after
// the flush.
func TestEmbeddedPersistMergeWindowFlushedByFlushAudit(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	rec := &recordHandler{}
	c := newEmbeddedTestCore(t, slog.New(rec))
	if err := c.loadEmbedded(EmbeddedOptions{PersistDir: p, Logger: slog.New(rec)}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	timers := &auditTestTimers{}
	c.auditMu.Lock()
	c.audit.afterFunc = timers.afterFunc
	c.auditMu.Unlock()
	installCoreForTest(t, c)

	path := filepath.Join(p, "state", "audit.log")
	base := c.now()
	merge := "source:203.0.113.7/32"
	for _, offset := range []time.Duration{0, time.Minute} {
		Audit(Event{
			Time:     base.Add(offset),
			Event:    EventConnectionRejected,
			MergeKey: merge,
			Detail:   "not a peer from 203.0.113.7/32",
		})
	}
	if records := auditFileRecords(t, path); len(records) != 0 {
		t.Fatalf("the audit file holds %d records before FlushAudit, want 0", len(records))
	}

	FlushAudit()
	records := auditFileRecords(t, path)
	if len(records) != 1 {
		t.Fatalf("FlushAudit wrote %d records, want 1", len(records))
	}
	if records[0].Count != 2 {
		t.Errorf("flushed count = %d, want 2", records[0].Count)
	}
	events, err := ReadAudit(time.Time{}, 0)
	if err != nil || len(events) != 1 {
		t.Fatalf("ReadAudit() = %d records, %v; want 1, nil", len(events), err)
	}

	Audit(Event{
		Time:     base.Add(2 * time.Minute),
		Event:    EventConnectionRejected,
		MergeKey: merge,
		Detail:   "not a peer from 203.0.113.7/32",
	})
	if records := auditFileRecords(t, path); len(records) != 1 {
		t.Fatalf("the audit file holds %d records before Close, want the first flush's 1", len(records))
	}
	Close()
	if records := auditFileRecords(t, path); len(records) != 2 {
		t.Fatalf("Close wrote %d records, want 2", len(records))
	}
}

// TestFlushAuditDoesNothingWhenUnloaded checks that FlushAudit is a no-op before
// Load and after Close: it writes no audit event either time, while Close writes
// the one window left open.
func TestFlushAuditDoesNothingWhenUnloaded(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	rec := &recordHandler{}
	FlushAudit()
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 0 {
		t.Fatalf("FlushAudit before Load wrote %d audit events, want 0", len(records))
	}

	c := newEmbeddedTestCore(t, slog.New(rec))
	if err := c.loadEmbedded(EmbeddedOptions{Logger: slog.New(rec)}); err != nil {
		t.Fatalf("loadEmbedded() error = %v", err)
	}
	timers := &auditTestTimers{}
	c.openMemoryAudit().afterFunc = timers.afterFunc
	installCoreForTest(t, c)

	Audit(Event{Event: EventConnectionRejected, MergeKey: "source:203.0.113.7/32", Detail: "not a peer"})
	Close()
	records := auditRunLogRecords(rec.snapshot())
	if len(records) != 1 {
		t.Fatalf("Close wrote %d audit events, want 1", len(records))
	}

	FlushAudit()
	if records := auditRunLogRecords(rec.snapshot()); len(records) != 1 {
		t.Fatalf("FlushAudit after Close wrote another event; run log holds %d, want 1", len(records))
	}
}

// TestEmbeddedAuditCarriesNoRelayAPIKey checks that neither the audit file nor a
// run-log line carries a relay API key's value.
func TestEmbeddedAuditCarriesNoRelayAPIKey(t *testing.T) {
	installCoreForTest(t, nil)
	t.Cleanup(Close)

	p := t.TempDir()
	apiKey := testRelayKey("home")
	variable := RelayKeyVariable("home")
	rec := &recordHandler{}
	err := LoadEmbedded(EmbeddedOptions{
		PersistDir: p,
		Relays:     []RelayEntry{{Name: "home", Address: "relay.example.net", Register: true}},
		LookupEnv:  embeddedLookupEnv(map[string]string{variable: apiKey}),
		Logger:     slog.New(rec),
	})
	if err != nil {
		t.Fatalf("LoadEmbedded() error = %v", err)
	}
	if _, err := Set(Actor{Account: "ana"}, "broker.alias", stringValue("embed.alias")); err != nil {
		t.Fatalf("Set(broker.alias) error = %v", err)
	}

	data, err := os.ReadFile(Paths().AuditLog)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if bytes.Contains(data, []byte(apiKey)) {
		t.Errorf("the audit file carries a relay API key's value")
	}
	for _, record := range rec.snapshot() {
		if recordContains(record, apiKey) {
			t.Errorf("a run-log line carries a relay API key's value: %q", record.Message)
		}
	}
}

func recordContains(r slog.Record, needle string) bool {
	if strings.Contains(r.Message, needle) {
		return true
	}
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if valueContains(a.Value, needle) {
			found = true
			return false
		}
		return true
	})
	return found
}

func valueContains(v slog.Value, needle string) bool {
	switch v.Kind() {
	case slog.KindGroup:
		for _, attr := range v.Group() {
			if valueContains(attr.Value, needle) {
				return true
			}
		}
		return false
	case slog.KindString:
		return strings.Contains(v.String(), needle)
	default:
		return strings.Contains(fmt.Sprint(v.Any()), needle)
	}
}

// TestRelayAPIKeyEnvGetAndAll checks that Get returns an api_key_env name
// without reading any key, that api_key reads as set for either form, that All
// lists api_key_env only for an entry that names a variable, and that Set
// refuses api_key_env like every relay key.
func TestRelayAPIKeyEnvGetAndAll(t *testing.T) {
	setRelayLookup(t, func(name string) (string, bool) {
		if name == "PEERS_KEY_HOME" {
			return relayTestSecret, true
		}
		return "", false
	})
	body := "broker:\n  listen: 127.0.0.1:7777\nrelays:\n  home:\n    address: relay.example.net:17444\n    api_key: " + relayTestSecret + "\n  ci:\n    address: ci.example.net:17445\n    api_key_env: PEERS_KEY_HOME\n"
	c, _ := newRelayCore(t, body)
	installCoreForTest(t, c)

	if v, err := Get("relays.ci.api_key_env"); err != nil || v.Kind != KindString || v.String != "PEERS_KEY_HOME" {
		t.Errorf("Get(relays.ci.api_key_env) = %+v, %v; want PEERS_KEY_HOME", v, err)
	}
	if v, err := Get("relays.home.api_key_env"); err != nil || v.Kind != KindString || v.String != "" {
		t.Errorf("Get(relays.home.api_key_env) = %+v, %v; want an empty string", v, err)
	}
	for _, name := range []string{"home", "ci"} {
		v, err := Get("relays." + name + ".api_key")
		if err != nil || v.Kind != KindSecret || !v.SecretIsSet || v.String != "" {
			t.Errorf("Get(%s api_key) = %+v, %v; want a set secret without its value", name, v, err)
		}
	}
	if v, err := Get("relays.ci.address"); err != nil || v.String != "ci.example.net:17445" {
		t.Errorf("Get(relays.ci.address) = %+v, %v", v, err)
	}

	byKey := make(map[string]Entry)
	for _, e := range All() {
		byKey[e.Key] = e
	}
	if e, ok := byKey["relays.ci.api_key_env"]; !ok || e.Value.Kind != KindString || e.Value.String != "PEERS_KEY_HOME" {
		t.Errorf("All relays.ci.api_key_env = %+v, %v; want PEERS_KEY_HOME", e, ok)
	}
	if _, ok := byKey["relays.home.api_key_env"]; ok {
		t.Error("All lists relays.home.api_key_env for an entry that stores api_key")
	}
	if got, want := len(All()), len(keyTable)+4+5; got != want {
		t.Errorf("All returned %d entries, want %d", got, want)
	}

	before := Relays()
	_, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "relays.ci.api_key_env", stringValue("OTHER"))
	if !errors.Is(err, ErrRelayEntryReadOnly) {
		t.Fatalf("Set(api_key_env) error = %v, want ErrRelayEntryReadOnly", err)
	}
	if got := Relays(); !relaysEqual(got, before) {
		t.Errorf("Relays() = %+v after the refused Set, want %+v", got, before)
	}
	if errors.Is(ErrStoredRelayKey, ErrRelayKeyVariable) || errors.Is(ErrStoredRelayKey, ErrInvalidValue) || errors.Is(ErrRelayKeyVariable, ErrInvalidValue) {
		t.Error("the new relay sentinels match each other or ErrInvalidValue")
	}
}
