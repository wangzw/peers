package config

import (
	"bytes"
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

	events, err := ReadAudit(time.Time{})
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
