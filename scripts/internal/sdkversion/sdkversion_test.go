package sdkversion

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestVersion checks that the version file's declared value is read through the
// entry's pattern and that contents without the declaration report no match.
func TestVersion(t *testing.T) {
	entry := Entry{
		File:        "pkg/_version.py",
		Placeholder: "0.0.0.dev0",
		Pattern:     Table[0].Pattern,
	}
	tests := []struct {
		name     string
		contents string
		want     string
		wantOK   bool
	}{
		{name: "placeholder", contents: "__version__ = \"0.0.0.dev0\"\n", want: "0.0.0.dev0", wantOK: true},
		{name: "release", contents: "__version__ = \"1.2.3\"\n", want: "1.2.3", wantOK: true},
		{name: "indented line", contents: "  __version__ = \"1.2.3\"\n", wantOK: false},
		{name: "another assignment", contents: "__release__ = \"1.2.3\"\n", wantOK: false},
		{name: "empty", contents: "", wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := entry.Version([]byte(tt.contents))
			if ok != tt.wantOK {
				t.Fatalf("Version() ok = %t, want %t", ok, tt.wantOK)
			}
			if got != tt.want {
				t.Errorf("Version() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestTypeScriptVersion checks that the TypeScript row's pattern reads the
// top-level package version and not a nested field.
func TestTypeScriptVersion(t *testing.T) {
	var entry Entry
	for _, candidate := range Table {
		if candidate.File == "sdk/typescript/package.json" {
			entry = candidate
			break
		}
	}
	if entry.File == "" {
		t.Fatal("the table has no TypeScript package.json row")
	}
	tests := []struct {
		name     string
		contents string
		want     string
		wantOK   bool
	}{
		{name: "placeholder", contents: "{\n  \"version\": \"0.0.0-dev\",\n}\n", want: "0.0.0-dev", wantOK: true},
		{name: "release", contents: "{\n  \"version\": \"1.2.3\",\n  \"private\": true\n}\n", want: "1.2.3", wantOK: true},
		{name: "nested field", contents: "{\n  \"dependencies\": {\n    \"version\": \"1.2.3\"\n  }\n}\n", wantOK: false},
		{name: "one space", contents: "{\n \"version\": \"1.2.3\"\n}\n", wantOK: false},
		{name: "empty", contents: "", wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := entry.Version([]byte(tt.contents))
			if ok != tt.wantOK {
				t.Fatalf("Version() ok = %t, want %t", ok, tt.wantOK)
			}
			if got != tt.want {
				t.Errorf("Version() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestReplace checks that the placeholder is replaced exactly once and that a
// file holding it a number of times other than one is refused unchanged.
func TestReplace(t *testing.T) {
	tests := []struct {
		name     string
		contents string
		want     string
		wantErr  bool
	}{
		{name: "once", contents: "__version__ = \"0.0.0.dev0\"\n", want: "__version__ = \"1.2.3\"\n"},
		{name: "twice", contents: "a = \"0.0.0.dev0\"\nb = \"0.0.0.dev0\"\n", wantErr: true},
		{name: "never", contents: "__version__ = \"1.2.3\"\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "version.py")
			if err := os.WriteFile(path, []byte(tt.contents), 0o644); err != nil {
				t.Fatalf("writing the fixture: %v", err)
			}
			entry := Entry{File: "version.py", Placeholder: "0.0.0.dev0", Pattern: Table[0].Pattern}
			got, err := entry.Replace(dir, "1.2.3")
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Replace() = %q, want an error", got)
				}
				if after := readFile(t, path); after != tt.contents {
					t.Errorf("the file changed to %q", after)
				}
				return
			}
			if err != nil {
				t.Fatalf("Replace(): %v", err)
			}
			if string(got) != tt.want {
				t.Errorf("Replace() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestTableMatchesRepository checks that every row's pattern finds the version
// its file declares in this repository and that the file still holds the
// placeholder.
func TestTableMatchesRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	if len(Table) == 0 {
		t.Fatal("the table is empty")
	}
	for _, entry := range Table {
		data, err := os.ReadFile(entry.Path(root))
		if err != nil {
			t.Errorf("reading %s: %v", entry.File, err)
			continue
		}
		got, ok := entry.Version(data)
		if !ok {
			t.Errorf("%s holds no version matching %s", entry.File, entry.Pattern)
			continue
		}
		if got != entry.Placeholder {
			t.Errorf("%s declares version %q, want the placeholder %q", entry.File, got, entry.Placeholder)
		}
		if n := strings.Count(string(data), entry.Placeholder); n != 1 {
			t.Errorf("%s holds the placeholder %d times, want once", entry.File, n)
		}
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}
