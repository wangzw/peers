//go:build e2e_darwin || !e2e

package dsutil

import (
	"reflect"
	"testing"
)

const plistHeader = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
`

func parsePlist(t *testing.T, data string) map[string]any {
	t.Helper()
	tree, err := Plist([]byte(plistHeader + data))
	if err != nil {
		t.Fatalf("parsing the plist: %v", err)
	}
	return tree
}

// TestPlistTreeIgnoresWhitespace checks that two plists differing only in
// indentation and line breaks parse equal.
func TestPlistTreeIgnoresWhitespace(t *testing.T) {
	compact := `<plist version="1.0"><dict><key>Label</key><string>x</string><key>Nested</key><dict><key>N</key><integer>3</integer></dict></dict></plist>`
	indented := `<plist version="1.0">
	<dict>
		<key>Label</key>
		<string>x</string>
		<key>Nested</key>
		<dict>
			<key>N</key>
			<integer>3</integer>
		</dict>
	</dict>
</plist>`
	if got, want := parsePlist(t, indented), parsePlist(t, compact); !reflect.DeepEqual(got, want) {
		t.Errorf("re-indented plist parses to %#v, want %#v", got, want)
	}
}

// TestPlistTreeSeesChangedValue checks that a changed value makes the trees
// differ.
func TestPlistTreeSeesChangedValue(t *testing.T) {
	before := parsePlist(t, `<plist version="1.0"><dict><key>Umask</key><integer>63</integer></dict></plist>`)
	after := parsePlist(t, `<plist version="1.0"><dict><key>Umask</key><integer>22</integer></dict></plist>`)
	if reflect.DeepEqual(after, before) {
		t.Errorf("a changed integer still parses equal: %#v", after)
	}
}

// TestPlistTreeParsesEveryValueType checks the value types a launchd plist
// carries.
func TestPlistTreeParsesEveryValueType(t *testing.T) {
	tree := parsePlist(t, `<plist version="1.0">
	<dict>
		<key>S</key><string>text</string>
		<key>I</key><integer>-7</integer>
		<key>R</key><real>1.5</real>
		<key>T</key><true/>
		<key>F</key><false/>
		<key>D</key><data>AAEC</data>
		<key>When</key><date>2026-12-10T00:00:00Z</date>
		<key>A</key><array><string>a</string><integer>2</integer></array>
	</dict>
</plist>`)
	want := map[string]any{
		"S":    "text",
		"I":    -7,
		"R":    1.5,
		"T":    true,
		"F":    false,
		"D":    "AAEC",
		"When": "2026-12-10T00:00:00Z",
		"A":    []any{"a", 2},
	}
	if !reflect.DeepEqual(tree, want) {
		t.Errorf("tree = %#v, want %#v", tree, want)
	}
}

// TestWithoutKeysDropsOnlyNamedKeys checks the shallow copy keeps every other
// key as it is.
func TestWithoutKeysDropsOnlyNamedKeys(t *testing.T) {
	tree := parsePlist(t, `<plist version="1.0"><dict>
		<key>Label</key><string>x</string>
		<key>ProgramArguments</key><array><string>a</string></array>
	</dict></plist>`)
	got := WithoutKeys(tree, "ProgramArguments")
	if _, ok := got["ProgramArguments"]; ok {
		t.Errorf("ProgramArguments is still present: %#v", got)
	}
	if got["Label"] != "x" {
		t.Errorf("Label = %v, want x", got["Label"])
	}
	if _, ok := tree["ProgramArguments"]; !ok {
		t.Errorf("WithoutKeys changed the tree it was given")
	}
}

// TestWithoutEnvironmentEntriesKeepsOtherEntries checks that only the named
// entry is removed.
func TestWithoutEnvironmentEntriesKeepsOtherEntries(t *testing.T) {
	tree := parsePlist(t, `<plist version="1.0"><dict>
		<key>EnvironmentVariables</key>
		<dict>
			<key>PEERS_RUN_LOG</key><string>/log</string>
			<key>OTHER</key><string>kept</string>
		</dict>
	</dict></plist>`)
	got := WithoutEnvironmentEntries(tree, "PEERS_RUN_LOG")
	env, ok := got["EnvironmentVariables"].(map[string]any)
	if !ok {
		t.Fatalf("EnvironmentVariables is gone, want the OTHER entry kept: %#v", got)
	}
	if _, ok := env["PEERS_RUN_LOG"]; ok {
		t.Errorf("PEERS_RUN_LOG is still present: %#v", env)
	}
	if env["OTHER"] != "kept" {
		t.Errorf("OTHER = %v, want kept", env["OTHER"])
	}
}

// TestWithoutEnvironmentEntriesDropsAnEmptiedDict checks that a dict left empty
// counts as absent.
func TestWithoutEnvironmentEntriesDropsAnEmptiedDict(t *testing.T) {
	tree := parsePlist(t, `<plist version="1.0"><dict>
		<key>EnvironmentVariables</key>
		<dict><key>PEERS_RUN_LOG</key><string>/log</string></dict>
	</dict></plist>`)
	got := WithoutEnvironmentEntries(tree, "PEERS_RUN_LOG")
	if _, ok := got["EnvironmentVariables"]; ok {
		t.Errorf("an emptied EnvironmentVariables is still present: %#v", got)
	}
	if want := map[string]any{}; !reflect.DeepEqual(got, want) {
		t.Errorf("tree = %#v, want empty", got)
	}
}
