package service

import (
	"encoding/xml"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestSaveUnitReportsAnInspectFailure checks that a unit path under a
// non-directory is reported as an inspection failure.
func TestSaveUnitReportsAnInspectFailure(t *testing.T) {
	opts := baseOptions(t)
	parent := rooted(opts, "/home/alice/.config")
	if err := os.MkdirAll(filepath.Dir(parent), 0o755); err != nil {
		t.Fatalf("create the home directory: %v", err)
	}
	if err := os.WriteFile(parent, []byte("not a directory"), 0o644); err != nil {
		t.Fatalf("write a file where a directory is expected: %v", err)
	}
	path := filepath.Join("/home/alice/.config/systemd/user", UnitName)

	_, err := saveUnit(opts, path)
	if err == nil {
		t.Fatal("saveUnit succeeded although the unit path cannot be inspected")
	}
	for _, want := range []string{"cannot inspect " + path, "not a directory"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to mention %q", err, want)
		}
	}
}

// TestSaveDefinitionsAndRestore checks that the definitions of a level come
// back byte for byte with their mode, that a definition missing when saved is
// left as it is, and that Linux reloads while macOS runs no command.
func TestSaveDefinitionsAndRestore(t *testing.T) {
	t.Run("linux keeps content and mode", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o640)

		saved, err := SaveDefinitions(opts)
		if err != nil {
			t.Fatalf("SaveDefinitions: %v", err)
		}
		if err := os.WriteFile(fsPath, []byte("next unit\n"), 0o600); err != nil {
			t.Fatalf("write the next definition: %v", err)
		}
		if err := saved.Restore(); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if got := mustReadFile(t, fsPath); got != "old unit\n" {
			t.Errorf("restored content = %q, want %q", got, "old unit\n")
		}
		assertMode(t, fsPath, 0o640)
		if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
			t.Errorf("commands = %q, want %q", cmds, want)
		}
	})

	t.Run("missing definition is left as it is", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)

		saved, err := SaveDefinitions(opts)
		if err != nil {
			t.Fatalf("SaveDefinitions: %v", err)
		}
		fsPath := writeRootedFile(t, opts, path, "written later\n", 0o644)
		if err := saved.Restore(); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if got := mustReadFile(t, fsPath); got != "written later\n" {
			t.Errorf("restored content = %q, want the definition saved without one left alone", got)
		}
		if len(cmds) != 0 {
			t.Errorf("commands = %q, want none when nothing was saved", cmds)
		}
	})

	t.Run("darwin runs no command", func(t *testing.T) {
		opts, _ := darwinControlOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		path := filepath.Join("/Users/alice/Library/LaunchAgents", Label+".plist")
		fsPath := writeRootedFile(t, opts, path, "old plist\n", 0o644)

		saved, err := SaveDefinitions(opts)
		if err != nil {
			t.Fatalf("SaveDefinitions: %v", err)
		}
		if err := os.WriteFile(fsPath, []byte("next plist\n"), 0o600); err != nil {
			t.Fatalf("write the next plist: %v", err)
		}
		if err := saved.Restore(); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		if got := mustReadFile(t, fsPath); got != "old plist\n" {
			t.Errorf("restored content = %q, want %q", got, "old plist\n")
		}
		if len(cmds) != 0 {
			t.Errorf("commands = %q, want none on macOS", cmds)
		}
	})
}

// TestSaveDefinitionsReportsErrors checks the errors SaveDefinitions surfaces:
// an unsupported platform and a unit that cannot be read.
func TestSaveDefinitionsReportsErrors(t *testing.T) {
	t.Run("unknown platform", func(t *testing.T) {
		opts := baseOptions(t)
		opts.GOOS = "windows"

		if _, err := SaveDefinitions(opts); err == nil {
			t.Fatal("SaveDefinitions succeeded on an unsupported platform")
		} else if !strings.Contains(err.Error(), `cannot save the service definitions on platform "windows"`) {
			t.Errorf("error = %q, want it to name the unsupported platform", err)
		}
	})

	t.Run("unreadable unit", func(t *testing.T) {
		opts := baseOptions(t)
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		if err := os.MkdirAll(rooted(opts, path), 0o755); err != nil {
			t.Fatalf("create a directory at the unit path: %v", err)
		}

		if _, err := SaveDefinitions(opts); err == nil {
			t.Fatal("SaveDefinitions succeeded although the unit cannot be read")
		} else if !strings.Contains(err.Error(), "cannot read "+path) {
			t.Errorf("error = %q, want it to name the unreadable unit", err)
		}
	})
}

// TestSavedRestoreReportsWriteAndReloadFailures checks both failure shapes of
// Saved.Restore: a write failure names the path and still writes the other
// file, and a reload failure sets Reload with no failed paths.
func TestSavedRestoreReportsWriteAndReloadFailures(t *testing.T) {
	t.Run("write failure writes the other file", func(t *testing.T) {
		opts := baseOptions(t)
		var cmds []string
		opts.Run = recordCommands(&cmds)
		badPath := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		goodPath := filepath.Join("/home/alice/.config/systemd/user", "peers-other.service")
		badFS := rooted(opts, badPath)
		if err := os.MkdirAll(badFS, 0o755); err != nil {
			t.Fatalf("create a directory at the failing path: %v", err)
		}
		goodFS := writeRootedFile(t, opts, goodPath, "next\n", 0o600)

		saved := Saved{opts: opts, files: []savedDefinition{
			{path: badPath, content: []byte("old bad\n"), mode: 0o640},
			{path: goodPath, content: []byte("old good\n"), mode: 0o644},
		}}
		err := saved.Restore()
		var restoreErr *RestoreError
		if !errors.As(err, &restoreErr) {
			t.Fatalf("Restore() = %v, want a *RestoreError", err)
		}
		if !slices.Contains(restoreErr.Paths, badPath) {
			t.Errorf("RestoreError.Paths = %q, want it to name %s", restoreErr.Paths, badPath)
		}
		if restoreErr.Err == nil {
			t.Error("RestoreError.Err = nil, want the write error")
		}
		if restoreErr.Reload != nil {
			t.Errorf("RestoreError.Reload = %v, want nil", restoreErr.Reload)
		}
		if got := mustReadFile(t, goodFS); got != "old good\n" {
			t.Errorf("the other definition = %q, want %q", got, "old good\n")
		}
		if !strings.Contains(err.Error(), badPath) {
			t.Errorf("error = %q, want it to name %s", err, badPath)
		}
		if want := []string{"systemctl --user daemon-reload"}; !slices.Equal(cmds, want) {
			t.Errorf("commands = %q, want %q", cmds, want)
		}
	})

	t.Run("reload failure has no failed paths", func(t *testing.T) {
		opts := baseOptions(t)
		opts.Run = func(name string, args ...string) ([]byte, error) {
			if slices.Contains(args, "daemon-reload") {
				return []byte("reload failed"), exitError(t, 1)
			}
			return nil, nil
		}
		path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
		fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o640)

		saved := Saved{opts: opts, files: []savedDefinition{
			{path: path, content: []byte("old unit\n"), mode: 0o640},
		}}
		err := saved.Restore()
		var restoreErr *RestoreError
		if !errors.As(err, &restoreErr) {
			t.Fatalf("Restore() = %v, want a *RestoreError", err)
		}
		if restoreErr.Reload == nil {
			t.Error("RestoreError.Reload = nil, want the reload error")
		}
		if len(restoreErr.Paths) != 0 {
			t.Errorf("RestoreError.Paths = %q, want none", restoreErr.Paths)
		}
		if restoreErr.Err != nil {
			t.Errorf("RestoreError.Err = %v, want nil", restoreErr.Err)
		}
		if got := mustReadFile(t, fsPath); got != "old unit\n" {
			t.Errorf("restored content = %q, want %q", got, "old unit\n")
		}
	})
}

// TestRewriteDefinitionsReportsARewriteThatCannotRender checks that a
// definition that cannot be rendered stops the rewrite and leaves the file as
// it was.
func TestRewriteDefinitionsReportsARewriteThatCannotRender(t *testing.T) {
	opts := baseOptions(t)
	opts.Exe = "relative/peers"
	path := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	fsPath := writeRootedFile(t, opts, path, "old unit\n", 0o644)

	err := RewriteDefinitions(opts)
	if err == nil {
		t.Fatal("RewriteDefinitions succeeded with a relative executable path")
	}
	if !strings.Contains(err.Error(), "must be absolute") {
		t.Errorf("error = %q, want it to name the relative path", err)
	}
	if got := mustReadFile(t, fsPath); got != "old unit\n" {
		t.Errorf("definition = %q, want the previous bytes", got)
	}
}

// TestNextStartElement checks the token scan: it skips character data, returns
// the next start element, and fails on a decoder error or an end element.
func TestNextStartElement(t *testing.T) {
	t.Run("skips text", func(t *testing.T) {
		dec := xmlDecoder(t, "  text <foo>")
		got, err := nextStartElement(dec)
		if err != nil {
			t.Fatalf("nextStartElement: %v", err)
		}
		if got.Name.Local != "foo" {
			t.Errorf("element = %q, want foo", got.Name.Local)
		}
	})

	t.Run("decoder error", func(t *testing.T) {
		dec := xmlDecoder(t, "<")
		if _, err := nextStartElement(dec); err == nil {
			t.Fatal("nextStartElement accepted a malformed document")
		}
	})

	t.Run("end element before start", func(t *testing.T) {
		dec := xmlDecoder(t, "<foo></foo>")
		if _, err := dec.Token(); err != nil {
			t.Fatalf("read the opening element: %v", err)
		}
		_, err := nextStartElement(dec)
		if err == nil {
			t.Fatal("nextStartElement accepted an end element")
		}
		if !strings.Contains(err.Error(), "unexpected closing element </foo>") {
			t.Errorf("error = %q, want it to name the closing element", err)
		}
	})
}

// xmlDecoder returns a decoder over data.
func xmlDecoder(t *testing.T, data string) *xml.Decoder {
	t.Helper()
	return xml.NewDecoder(strings.NewReader(data))
}

// TestParsePlistEnvironment checks the EnvironmentVariables parser: the sorted
// string entries it returns, the value types it skips, and every malformed
// shape it rejects.
func TestParsePlistEnvironment(t *testing.T) {
	cases := []struct {
		name    string
		data    string
		want    []plistEnvironmentEntry
		wantErr string
	}{
		{
			name: "sorted strings, other types skipped",
			data: `<dict><key>EnvironmentVariables</key><dict>` +
				`<key>B</key><string>2</string>` +
				`<key>C</key><integer>1</integer>` +
				`<key>A</key><string>1</string>` +
				`</dict></dict>`,
			want: []plistEnvironmentEntry{{Name: "A", Value: "1"}, {Name: "B", Value: "2"}},
		},
		{
			name: "no EnvironmentVariables key",
			data: `<dict><key>Label</key><string>x</string></dict>`,
		},
		{
			name:    "token error",
			data:    "<",
			wantErr: "unexpected EOF",
		},
		{
			name:    "key does not decode",
			data:    "<key>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "dictionary ends instead",
			data:    "<key>EnvironmentVariables</key></dict>",
			wantErr: "EnvironmentVariables is not a dictionary",
		},
		{
			name:    "value is not a dictionary",
			data:    "<key>EnvironmentVariables</key><array></array>",
			wantErr: "EnvironmentVariables is not a dictionary",
		},
		{
			name:    "dictionary does not close",
			data:    "<key>EnvironmentVariables</key><dict>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "entry key does not decode",
			data:    "<key>EnvironmentVariables</key><dict><key>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "entry string does not decode",
			data:    "<key>EnvironmentVariables</key><dict><key>A</key><string>",
			wantErr: "unexpected EOF",
		},
		{
			name:    "skipped entry does not close",
			data:    "<key>EnvironmentVariables</key><dict><array>",
			wantErr: "unexpected EOF",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parsePlistEnvironment([]byte(tc.data))
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("parsePlistEnvironment = %v, want an error", got)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("error = %q, want it to mention %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parsePlistEnvironment: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("entries = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPlistEnvironmentIgnoresAnUnparseableFile checks that a file this package
// cannot parse contributes no entries and no error.
func TestPlistEnvironmentIgnoresAnUnparseableFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peers.plist")
	if err := os.WriteFile(path, []byte("<"), 0o644); err != nil {
		t.Fatalf("write the unparseable plist: %v", err)
	}

	got, err := plistEnvironment(path)
	if err != nil {
		t.Fatalf("plistEnvironment: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("entries = %v, want none from an unparseable file", got)
	}

	if err := os.WriteFile(path, []byte(`<dict><key>EnvironmentVariables</key><dict><key>A</key><string>1</string></dict></dict>`), 0o644); err != nil {
		t.Fatalf("write the parseable plist: %v", err)
	}
	got, err = plistEnvironment(path)
	if err != nil {
		t.Fatalf("plistEnvironment: %v", err)
	}
	want := []plistEnvironmentEntry{{Name: "A", Value: "1"}}
	if !slices.Equal(got, want) {
		t.Errorf("entries = %v, want %v", got, want)
	}
}

// TestWithPlistEnvironment checks how kept entries are written: unparseable
// content that still has the document end receives them, while content without
// that end or without entries is returned as it is.
func TestWithPlistEnvironment(t *testing.T) {
	t.Run("unparseable content still receives kept entries", func(t *testing.T) {
		const content = "<plist><dict><key>&bogus;</key></dict>\n</plist>"
		got := withPlistEnvironment(content, []plistEnvironmentEntry{{Name: "KEPT", Value: "v"}})
		for _, want := range []string{"&bogus;", "<key>KEPT</key>\n\t\t<string>v</string>"} {
			if !strings.Contains(got, want) {
				t.Errorf("content lost %q:\n%s", want, got)
			}
		}
	})

	t.Run("no document end", func(t *testing.T) {
		const content = "not a plist"
		got := withPlistEnvironment(content, []plistEnvironmentEntry{{Name: "KEPT", Value: "v"}})
		if got != content {
			t.Errorf("content = %q, want it unchanged as %q", got, content)
		}
	})

	t.Run("no entries", func(t *testing.T) {
		const content = "<plist><dict></dict>\n</plist>"
		if got := withPlistEnvironment(content, nil); got != content {
			t.Errorf("content = %q, want it unchanged as %q", got, content)
		}
	})
}

// TestRemovePlistEnvironmentLeavesUnreadableContentAlone checks that a document
// whose EnvironmentVariables cannot be located is returned unchanged.
func TestRemovePlistEnvironmentLeavesUnreadableContentAlone(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{name: "token error", content: "&bogus;"},
		{name: "key does not decode", content: "<key>"},
		{name: "dictionary does not start", content: "<key>EnvironmentVariables</key></plist>"},
		{name: "dictionary does not close", content: "<key>EnvironmentVariables</key><dict>"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := removePlistEnvironment(tc.content); got != tc.content {
				t.Errorf("content = %q, want it unchanged as %q", got, tc.content)
			}
		})
	}

	t.Run("removes the dictionary", func(t *testing.T) {
		const content = "<dict>\n\t<key>EnvironmentVariables</key>\n\t<dict>\n\t\t<key>A</key>\n\t\t<string>1</string>\n\t</dict>\n\t<key>Label</key>\n\t<string>x</string>\n</dict>\n</plist>"
		got := removePlistEnvironment(content)
		if strings.Contains(got, "EnvironmentVariables") || strings.Contains(got, "<string>1</string>") {
			t.Errorf("the dictionary survived:\n%s", got)
		}
		for _, want := range []string{"<key>Label</key>", "<string>x</string>"} {
			if !strings.Contains(got, want) {
				t.Errorf("content lost %q:\n%s", want, got)
			}
		}
	})
}

// TestRewriteDefinitionsRestoresTheFirstDefinitionWhenTheSecondFails checks
// that a failure on the second definition of the set puts the first back with
// its saved bytes and mode and reloads the unit database again.
func TestRewriteDefinitionsRestoresTheFirstDefinitionWhenTheSecondFails(t *testing.T) {
	opts := baseOptions(t)
	reloads := 0
	opts.Run = func(name string, args ...string) ([]byte, error) {
		if slices.Contains(args, "daemon-reload") {
			reloads++
		}
		return nil, nil
	}
	opts.Relay = relayRewriteHooks(opts.Level, opts.Home, opts.GOOS, func(string) (bool, error) { return true, nil }, nil)
	brokerPath := filepath.Join("/home/alice/.config/systemd/user", UnitName)
	relayPath := filepath.Join("/home/alice/.config/systemd/user", RelayUnitName)
	brokerFS := writeRootedFile(t, opts, brokerPath, "old broker\n", 0o640)
	if err := os.MkdirAll(rooted(opts, relayPath), 0o755); err != nil {
		t.Fatalf("create a directory at the relay definition path: %v", err)
	}

	err := RewriteDefinitions(opts)
	if err == nil {
		t.Fatal("RewriteDefinitions succeeded although the relay definition cannot be rewritten")
	}
	for _, want := range []string{"previous service definition was restored"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to say %q", err, want)
		}
	}
	if got := mustReadFile(t, brokerFS); got != "old broker\n" {
		t.Errorf("Broker definition = %q, want the previous bytes %q", got, "old broker\n")
	}
	assertMode(t, brokerFS, 0o640)
	// The set's reload runs only after both files, so a failure inside the
	// loop has not reloaded yet; the restore reloads once.
	if reloads != 1 {
		t.Errorf("daemon-reload calls = %d, want the restore's single reload", reloads)
	}
}
