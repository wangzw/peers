package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// systemWatchCore loads a core under a temporary home and switches it to system
// mode, with configFileRootOnly returning rootOnly.
func systemWatchCore(t *testing.T, body string, rootOnly bool) (*core, string) {
	t.Helper()
	c, path := newWatchCore(t, body, false, nil)
	c.mu.Lock()
	c.mode = ModeSystem
	c.configFileRootOnly = func(string) (bool, error) { return rootOnly, nil }
	c.mu.Unlock()
	return c, path
}

// TestSetConfigLowPortRequiresRoot checks that Set accepts a privileged port
// only from a known root caller and only while the file is writable by root
// alone.
func TestSetConfigLowPortRequiresRoot(t *testing.T) {
	const body = "broker:\n  listen: 127.0.0.1:7777\n"

	t.Run("non-root refused", func(t *testing.T) {
		c, path := systemWatchCore(t, body, true)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		_, err = c.setLocked(Actor{UIDKnown: true, UID: 1000, Account: "ana"}, "broker.listen", stringValue(":80"))
		if !errors.Is(err, ErrLowPortDenied) {
			t.Fatalf("setLocked error = %v, want ErrLowPortDenied", err)
		}
		if !strings.Contains(err.Error(), "requires root") {
			t.Errorf("error %q does not explain that root is required", err)
		}
		after, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if string(after) != string(before) {
			t.Errorf("the configuration file changed after a refused Set:\nbefore:\n%s\nafter:\n%s", before, after)
		}
		if got := c.values["broker.listen"].String; got != "127.0.0.1:7777" {
			t.Errorf("broker.listen = %q after a refused Set, want 127.0.0.1:7777", got)
		}
	})

	t.Run("root succeeds", func(t *testing.T) {
		c, _ := systemWatchCore(t, body, true)

		if _, err := c.setLocked(Actor{UIDKnown: true, UID: 0}, "broker.listen", stringValue(":80")); err != nil {
			t.Fatalf("setLocked as root: %v", err)
		}
		if got := c.values["broker.listen"].String; got != ":80" {
			t.Errorf("broker.listen = %q, want :80", got)
		}
		if got := c.effectiveListen.port; got != 80 {
			t.Errorf("effective listen port = %d, want 80", got)
		}
	})

	t.Run("root refused while the file is group writable", func(t *testing.T) {
		c, path := systemWatchCore(t, body, false)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		_, err = c.setLocked(Actor{UIDKnown: true, UID: 0}, "broker.listen", stringValue(":80"))
		if !errors.Is(err, ErrLowPortDenied) {
			t.Fatalf("setLocked error = %v, want ErrLowPortDenied", err)
		}
		after, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if string(after) != string(before) {
			t.Errorf("the configuration file changed after a refused Set")
		}
	})

	t.Run("an unknown caller identity is refused", func(t *testing.T) {
		c, path := systemWatchCore(t, body, true)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		_, err = c.setLocked(Actor{UID: 0}, "broker.listen", stringValue(":80"))
		if !errors.Is(err, ErrLowPortDenied) {
			t.Fatalf("setLocked error = %v, want ErrLowPortDenied", err)
		}
		after, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if string(after) != string(before) {
			t.Errorf("the configuration file changed after a refused Set")
		}
	})

	t.Run("non-root may set a port at or above 1024", func(t *testing.T) {
		c, _ := systemWatchCore(t, body, false)

		if _, err := c.setLocked(Actor{UIDKnown: true, UID: 1000}, "broker.listen", stringValue(":8080")); err != nil {
			t.Fatalf("setLocked non-root on :8080: %v", err)
		}
		if got := c.values["broker.listen"].String; got != ":8080" {
			t.Errorf("broker.listen = %q, want :8080", got)
		}
	})
}

// TestReloadLowPortRequiresRootOnlyFile checks that a reloaded privileged port
// in a file writable by another account is not adopted and is audited as
// config_rejected.
func TestReloadLowPortRequiresRootOnlyFile(t *testing.T) {
	c, path := systemWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false)
	var logs strings.Builder
	c.mu.Lock()
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))
	c.mu.Unlock()

	writeConfigBody(t, path, "broker:\n  listen: 127.0.0.1:80\n")
	c.rescanOnce()

	if got := c.values["broker.listen"].String; got != "127.0.0.1:7777" {
		t.Fatalf("broker.listen = %q after the rejected reload, want 127.0.0.1:7777", got)
	}
	if got := c.effectiveListen.port; got != 7777 {
		t.Fatalf("effective listen port = %d after the rejected reload, want 7777", got)
	}
	if n := countEvent(t, c, EventConfigRejected, "broker.listen"); n != 1 {
		t.Fatalf("config_rejected records = %d, want 1", n)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.listen"); n != 0 {
		t.Fatalf("config_file_changed records = %d, want 0", n)
	}
	if !strings.Contains(logs.String(), "port below 1024") {
		t.Errorf("the warning does not explain the rejected port; logs = %q", logs.String())
	}
}

// TestReloadLowPortAdoptedWhenFileRootOnly checks that a reloaded privileged
// port is adopted when only root can write the file.
func TestReloadLowPortAdoptedWhenFileRootOnly(t *testing.T) {
	c, path := systemWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", true)

	writeConfigBody(t, path, "broker:\n  listen: 127.0.0.1:80\n")
	c.rescanOnce()

	if got := c.values["broker.listen"].String; got != "127.0.0.1:80" {
		t.Fatalf("broker.listen = %q after the reload, want 127.0.0.1:80", got)
	}
	if got := c.effectiveListen.port; got != 80 {
		t.Fatalf("effective listen port = %d after the reload, want 80", got)
	}
	if n := countEvent(t, c, EventConfigRejected, "broker.listen"); n != 0 {
		t.Fatalf("config_rejected records = %d, want 0", n)
	}
	if n := countEvent(t, c, EventConfigFileChanged, "broker.listen"); n != 1 {
		t.Fatalf("config_file_changed records = %d, want 1", n)
	}
}

// TestReloadLowPortUserModeUnaffected checks that a user Broker reload adopts a
// privileged port without consulting the file permission rule.
func TestReloadLowPortUserModeUnaffected(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false, nil)
	c.mu.Lock()
	c.configFileRootOnly = func(string) (bool, error) { return false, nil }
	c.mu.Unlock()

	writeConfigBody(t, path, "broker:\n  listen: 127.0.0.1:80\n")
	c.rescanOnce()

	if got := c.values["broker.listen"].String; got != "127.0.0.1:80" {
		t.Fatalf("broker.listen = %q after a user reload, want 127.0.0.1:80", got)
	}
}

// systemLoadCore builds a core whose system paths live under home, so Load in
// ModeSystem touches no real system directory.
func systemLoadCore(t *testing.T, home string, rootOnly bool) (*core, string) {
	t.Helper()
	c := newLoadTestCore(t, home, nil)
	base := filepath.Join(home, "system")
	configFile := filepath.Join(base, "etc", "config.yaml")
	if err := os.MkdirAll(filepath.Dir(configFile), 0o755); err != nil {
		t.Fatal(err)
	}
	c.systemPaths = func() PathSet {
		return PathSet{
			RuntimeDir: filepath.Join(base, "run"),
			ConfigFile: configFile,
			DataDir:    filepath.Join(base, "lib"),
			AuditLog:   filepath.Join(base, "log", "audit.log"),
		}
	}
	c.configFileRootOnly = func(string) (bool, error) { return rootOnly, nil }
	return c, configFile
}

// TestLoadLetsLowPortThroughToTheBindStep checks that Load accepts a privileged
// port and checkLowPortAtStartup refuses it before the bind.
func TestLoadLetsLowPortThroughToTheBindStep(t *testing.T) {
	home := t.TempDir()
	c, path := systemLoadCore(t, home, false)
	if err := os.WriteFile(path, []byte("broker:\n  listen: 127.0.0.1:80\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := c.load(ModeSystem, ""); err != nil {
		t.Fatalf("load: %v", err)
	}
	err := c.checkLowPortAtStartup()
	if !errors.Is(err, ErrLowPortDenied) {
		t.Fatalf("checkLowPortAtStartup error = %v, want ErrLowPortDenied", err)
	}
	if !strings.Contains(err.Error(), "chmod g-w") {
		t.Errorf("startup error %q does not explain how to fix the file", err)
	}
}

// TestCheckLowPortReadsTheLoadedCore checks that CheckLowPort reports
// ErrNotLoaded before Load and the loaded core's refusal after it.
func TestCheckLowPortReadsTheLoadedCore(t *testing.T) {
	if err := CheckLowPort(); !errors.Is(err, ErrNotLoaded) {
		t.Fatalf("CheckLowPort before Load = %v, want ErrNotLoaded", err)
	}

	home := t.TempDir()
	c, path := systemLoadCore(t, home, false)
	if err := os.WriteFile(path, []byte("broker:\n  listen: 127.0.0.1:80\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.load(ModeSystem, ""); err != nil {
		t.Fatalf("load: %v", err)
	}
	global.mu.Lock()
	old := global.core
	global.core = c
	global.mu.Unlock()
	t.Cleanup(func() {
		global.mu.Lock()
		global.core = old
		global.mu.Unlock()
	})

	if err := CheckLowPort(); !errors.Is(err, ErrLowPortDenied) {
		t.Fatalf("CheckLowPort = %v, want ErrLowPortDenied", err)
	}
}

// TestLoadLowPortSucceedsWhenFileRootOnly checks that Load and the bind-step
// check accept a privileged port when only root can write the file.
func TestLoadLowPortSucceedsWhenFileRootOnly(t *testing.T) {
	home := t.TempDir()
	c, path := systemLoadCore(t, home, true)
	if err := os.WriteFile(path, []byte("broker:\n  listen: 127.0.0.1:80\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := c.load(ModeSystem, ""); err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := c.effectiveListen.port; got != 80 {
		t.Fatalf("effective listen port = %d, want 80", got)
	}
	if err := c.checkLowPortAtStartup(); err != nil {
		t.Fatalf("checkLowPortAtStartup: %v", err)
	}
}

// TestLowPrivilegedListenPort covers the kinds of value that are not a
// privileged listen port: a non-string value, an empty value, an unparseable
// value, and a port at the boundary.
func TestLowPrivilegedListenPort(t *testing.T) {
	cases := []struct {
		name string
		v    Value
		want bool
	}{
		{"not a string", intValue(80), false},
		{"empty", stringValue(""), false},
		{"unparseable", stringValue("not-a-host-port"), false},
		{"privileged", stringValue("127.0.0.1:80"), true},
		{"boundary", stringValue(":1024"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := lowPrivilegedListenPort(tc.v); got != tc.want {
				t.Fatalf("lowPrivilegedListenPort(%+v) = %v, want %v", tc.v, got, tc.want)
			}
		})
	}
}

// TestCheckLowPortAllowedReportsVerificationFailure covers a Set of a
// privileged port by root while the file permission cannot be read: the Set is
// refused and the error says the permission could not be verified.
func TestCheckLowPortAllowedReportsVerificationFailure(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false, nil)
	c.mu.Lock()
	c.mode = ModeSystem
	c.configFileRootOnly = func(string) (bool, error) { return false, errors.New("stat failed") }
	c.mu.Unlock()

	_, err := c.setLocked(Actor{UIDKnown: true, UID: 0}, "broker.listen", stringValue(":80"))
	if !errors.Is(err, ErrLowPortDenied) {
		t.Fatalf("setLocked error = %v, want ErrLowPortDenied", err)
	}
	if !strings.Contains(err.Error(), "cannot verify") {
		t.Fatalf("setLocked error = %v, want it to explain the failed verification", err)
	}
}

// TestRejectReloadedLowPortReportsVerificationFailure covers a reload that
// lowers broker.listen into the privileged range while the file permission
// cannot be read: the old value is kept and the rejection is audited with the
// reason.
func TestRejectReloadedLowPortReportsVerificationFailure(t *testing.T) {
	c, path := newWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false, nil)
	var logs strings.Builder
	c.mu.Lock()
	c.mode = ModeSystem
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))
	c.configFileRootOnly = func(string) (bool, error) { return false, errors.New("stat failed") }
	c.mu.Unlock()

	writeConfigBody(t, path, "broker:\n  listen: 127.0.0.1:80\n")
	c.rescanOnce()

	if got := c.values["broker.listen"].String; got != "127.0.0.1:7777" {
		t.Fatalf("broker.listen = %q after the rejected reload, want 127.0.0.1:7777", got)
	}
	events, err := c.readAudit(time.Time{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range events {
		if e.Event != EventConfigRejected || e.Key != "broker.listen" {
			continue
		}
		found = true
		if want := "the configuration file permission could not be verified"; e.Detail != want {
			t.Fatalf("config_rejected detail = %q, want %q", e.Detail, want)
		}
	}
	if !found {
		t.Fatal("the rejected reload was not audited")
	}
	if !strings.Contains(logs.String(), "cannot verify that the configuration file") {
		t.Fatalf("log = %q, want the verification failure", logs.String())
	}
}

// TestCheckLowPortAtStartupSkipsWhenTheRuleDoesNotApply covers the three
// exempt cases: a user Broker, a command-line listen override, and a port at or
// above 1024.
func TestCheckLowPortAtStartupSkipsWhenTheRuleDoesNotApply(t *testing.T) {
	t.Run("user mode", func(t *testing.T) {
		c, _ := newWatchCore(t, "broker:\n  listen: 127.0.0.1:80\n", false, nil)
		c.mu.Lock()
		c.mode = ModeUser
		c.mu.Unlock()
		if err := c.checkLowPortAtStartup(); err != nil {
			t.Fatalf("checkLowPortAtStartup in user mode = %v, want nil", err)
		}
	})

	t.Run("listen override", func(t *testing.T) {
		c, _ := newWatchCore(t, "broker:\n  listen: 127.0.0.1:80\n", false, nil)
		c.mu.Lock()
		c.mode = ModeSystem
		c.listenOverride = true
		c.mu.Unlock()
		if err := c.checkLowPortAtStartup(); err != nil {
			t.Fatalf("checkLowPortAtStartup with an override = %v, want nil", err)
		}
	})

	t.Run("port at or above 1024", func(t *testing.T) {
		c, _ := newWatchCore(t, "broker:\n  listen: 127.0.0.1:8080\n", false, nil)
		c.mu.Lock()
		c.mode = ModeSystem
		c.mu.Unlock()
		if err := c.checkLowPortAtStartup(); err != nil {
			t.Fatalf("checkLowPortAtStartup on :8080 = %v, want nil", err)
		}
	})
}

// TestCheckLowPortAtStartupReportsVerificationFailure covers a privileged port
// in system mode while the file permission cannot be read: the start check is
// refused as ErrLowPortDenied.
func TestCheckLowPortAtStartupReportsVerificationFailure(t *testing.T) {
	c, _ := newWatchCore(t, "broker:\n  listen: 127.0.0.1:80\n", false, nil)
	c.mu.Lock()
	c.mode = ModeSystem
	c.configFileRootOnly = func(string) (bool, error) { return false, errors.New("stat failed") }
	c.mu.Unlock()

	err := c.checkLowPortAtStartup()
	if !errors.Is(err, ErrLowPortDenied) {
		t.Fatalf("checkLowPortAtStartup error = %v, want ErrLowPortDenied", err)
	}
	if !strings.Contains(err.Error(), "cannot verify") {
		t.Fatalf("checkLowPortAtStartup error = %v, want it to explain the failed verification", err)
	}
}

// TestSetLowPortRefusalDoesNotAskToOpenTheFile checks that Set's low-port
// refusal advises `chmod g-w` rather than widening the file.
func TestSetLowPortRefusalDoesNotAskToOpenTheFile(t *testing.T) {
	c, path := systemWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false)

	c.mu.Lock()
	_, err := c.setLocked(Actor{UIDKnown: true, UID: 0}, "broker.listen", stringValue(":80"))
	c.mu.Unlock()

	if !errors.Is(err, ErrLowPortDenied) {
		t.Fatalf("setLocked error = %v, want ErrLowPortDenied", err)
	}
	want := fmt.Sprintf("%s: cannot set broker.listen to :80 while %s is writable by an account other than root; run `chmod g-w %s` (and remove any ACL that grants write), or use a port at or above 1024", ErrLowPortDenied, path, path)
	if got := err.Error(); got != want {
		t.Errorf("Set refusal = %q, want %q", got, want)
	}
}

// TestStartupLowPortRefusalNamesTheConfiguredValue checks that the startup
// low-port refusal names the broker.listen value from the file.
func TestStartupLowPortRefusalNamesTheConfiguredValue(t *testing.T) {
	home := t.TempDir()
	c, path := systemLoadCore(t, home, false)
	if err := os.WriteFile(path, []byte("broker:\n  listen: 127.0.0.1:80\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.load(ModeSystem, ""); err != nil {
		t.Fatalf("load: %v", err)
	}

	err := c.checkLowPortAtStartup()
	if !errors.Is(err, ErrLowPortDenied) {
		t.Fatalf("checkLowPortAtStartup error = %v, want ErrLowPortDenied", err)
	}
	want := fmt.Sprintf("%s: broker.listen in %s is 127.0.0.1:80, a port below 1024, and the file is writable by an account other than root, which may have written this value; check that it is the one you want, then run `chmod g-w %s` (and remove any ACL that grants write) or use a port at or above 1024", ErrLowPortDenied, path, path)
	if got := err.Error(); got != want {
		t.Errorf("startup refusal = %q, want %q", got, want)
	}
}

// TestReloadLowPortWarningNamesTheConfiguredValue checks that the reload
// low-port warning names the broker.listen value from the file.
func TestReloadLowPortWarningNamesTheConfiguredValue(t *testing.T) {
	c, path := systemWatchCore(t, "broker:\n  listen: 127.0.0.1:7777\n", false)
	var logs strings.Builder
	c.mu.Lock()
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))
	c.mu.Unlock()

	writeConfigBody(t, path, "broker:\n  listen: 127.0.0.1:80\n")
	c.rescanOnce()

	if got := c.values["broker.listen"].String; got != "127.0.0.1:7777" {
		t.Fatalf("broker.listen = %q after the rejected reload, want 127.0.0.1:7777", got)
	}
	want := fmt.Sprintf("config: keeping the current listen address; broker.listen in %s is 127.0.0.1:80, a port below 1024, and the file is writable by an account other than root, which may have written this value; check that it is the one you want, then run `chmod g-w %s` (and remove any ACL that grants write) or use a port at or above 1024", path, path)
	if text := logs.String(); !strings.Contains(text, want) {
		t.Errorf("reload warning %q does not contain %q", text, want)
	}
}
