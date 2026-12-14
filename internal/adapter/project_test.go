package adapter

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/refpage"
)

func writeProjectFile(t *testing.T, dir, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
	path := filepath.Join(dir, projectConfigFile)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func stopSearchAt(t *testing.T, dir string) {
	t.Helper()
	old := searchStop
	searchStop = dir
	t.Cleanup(func() { searchStop = old })
}

// TestFindProjectConfig checks which .peers.yaml is found and how its topics are
// parsed.
func TestFindProjectConfig(t *testing.T) {
	t.Run("finds the file in an ancestor directory", func(t *testing.T) {
		root := t.TempDir()
		want := writeProjectFile(t, filepath.Join(root, "a"), "topics: [x]\n")
		work := filepath.Join(root, "a", "b")

		cfg, found, err := findProjectConfig(work)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})

	t.Run("nearest ancestor wins", func(t *testing.T) {
		root := t.TempDir()
		want := writeProjectFile(t, filepath.Join(root, "a"), "topics: [near]\n")
		writeProjectFile(t, root, "topics: [far]\n")
		work := filepath.Join(root, "a", "b")

		cfg, found, err := findProjectConfig(work)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want nearest %q", cfg.Path, want)
		}
		if !reflect.DeepEqual(cfg.Topics, []string{"near"}) {
			t.Errorf("Topics = %v, want [near]", cfg.Topics)
		}
	})

	t.Run("a directory with that name is skipped", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "a", projectConfigFile), 0o755); err != nil {
			t.Fatal(err)
		}
		want := writeProjectFile(t, root, "topics: [far]\n")
		work := filepath.Join(root, "a", "b")

		cfg, found, err := findProjectConfig(work)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})

	t.Run("a symlink to a regular file is followed", func(t *testing.T) {
		root := t.TempDir()
		target := writeProjectFile(t, filepath.Join(root, "real"), "topics: [linked]\n")
		dir := filepath.Join(root, "a")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, projectConfigFile)
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}

		cfg, found, err := findProjectConfig(filepath.Join(dir, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != link {
			t.Errorf("Path = %q, want %q", cfg.Path, link)
		}
		if want := []string{"linked"}; !reflect.DeepEqual(cfg.Topics, want) {
			t.Errorf("Topics = %v, want %v", cfg.Topics, want)
		}
	})

	t.Run("a dangling symlink is skipped", func(t *testing.T) {
		root := t.TempDir()
		want := writeProjectFile(t, root, "topics: [far]\n")
		dir := filepath.Join(root, "a")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, projectConfigFile)
		if err := os.Symlink(filepath.Join(root, "missing"), link); err != nil {
			t.Fatal(err)
		}

		cfg, found, err := findProjectConfig(filepath.Join(dir, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})

	t.Run("a symlink to a directory is skipped", func(t *testing.T) {
		root := t.TempDir()
		want := writeProjectFile(t, root, "topics: [far]\n")
		dir := filepath.Join(root, "a")
		target := filepath.Join(root, "target")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(target, 0o755); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, projectConfigFile)
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}

		cfg, found, err := findProjectConfig(filepath.Join(dir, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})

	t.Run("relative directory path", func(t *testing.T) {
		root := t.TempDir()
		want := writeProjectFile(t, filepath.Join(root, "a"), "topics: [x]\n")
		t.Chdir(root)

		cfg, found, err := findProjectConfig(filepath.Join("a", "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})

	t.Run("drops empty strings and later duplicates", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "topics: [x, \"\", y, x]\n")

		cfg, found, err := findProjectConfig(root)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if want := []string{"x", "y"}; !reflect.DeepEqual(cfg.Topics, want) {
			t.Errorf("Topics = %v, want %v", cfg.Topics, want)
		}
		if !cfg.AutoJoin {
			t.Error("AutoJoin = false, want true when the key is absent")
		}
	})

	t.Run("auto_join false", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "auto_join: false\n")

		cfg, found, err := findProjectConfig(root)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.AutoJoin {
			t.Error("AutoJoin = true, want false")
		}
	})

	t.Run("topics with the wrong type is an error", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "topics: x\n")

		_, found, err := findProjectConfig(root)
		if !found {
			t.Fatal("found = false, want true")
		}
		if err == nil {
			t.Fatal("err = nil, want a parse error")
		}
	})

	t.Run("auto_join with the wrong type is an error", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "auto_join: maybe\n")

		_, found, err := findProjectConfig(root)
		if !found {
			t.Fatal("found = false, want true")
		}
		if err == nil {
			t.Fatal("err = nil, want a parse error")
		}
	})

	t.Run("empty file", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "")

		cfg, found, err := findProjectConfig(root)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if len(cfg.Topics) != 0 {
			t.Errorf("Topics = %v, want none", cfg.Topics)
		}
		if !cfg.AutoJoin {
			t.Error("AutoJoin = false, want true")
		}
	})

	t.Run("unknown keys are ignored", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "foo: 1\ntopics: [x]\n")

		cfg, found, err := findProjectConfig(root)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if want := []string{"x"}; !reflect.DeepEqual(cfg.Topics, want) {
			t.Errorf("Topics = %v, want %v", cfg.Topics, want)
		}
	})

	t.Run("unreadable file is an error, not a miss", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can read a file regardless of its mode")
		}
		root := t.TempDir()
		path := writeProjectFile(t, root, "topics: [x]\n")
		if err := os.Chmod(path, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(path, 0o644) })

		_, found, err := findProjectConfig(root)
		if !found {
			t.Fatal("found = false, want true")
		}
		if err == nil {
			t.Fatal("err = nil, want a read error")
		}
	})

	t.Run("no file anywhere up the tree", func(t *testing.T) {
		root := t.TempDir()
		stopSearchAt(t, root)

		_, found, err := findProjectConfig(root)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if found {
			t.Fatal("found = true, want false")
		}
	})

	t.Run("searchStop hides a file in its parent", func(t *testing.T) {
		root := t.TempDir()
		writeProjectFile(t, root, "topics: [above]\n")
		stop := filepath.Join(root, "a")
		if err := os.MkdirAll(stop, 0o755); err != nil {
			t.Fatal(err)
		}
		stopSearchAt(t, stop)

		_, found, err := findProjectConfig(filepath.Join(stop, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if found {
			t.Fatal("found = true, want false: the file above searchStop must not be searched")
		}
	})

	t.Run("searchStop itself is searched", func(t *testing.T) {
		root := t.TempDir()
		stop := filepath.Join(root, "a")
		want := writeProjectFile(t, stop, "topics: [here]\n")
		stopSearchAt(t, stop)

		cfg, found, err := findProjectConfig(filepath.Join(stop, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true: searchStop itself must be searched")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})
}

func fakeProjectOwner(t *testing.T, uidByPath map[string]uint32) {
	t.Helper()
	old := projectOwnerUID
	projectOwnerUID = func(path string) (uint32, error) {
		if uid, ok := uidByPath[path]; ok {
			return uid, nil
		}
		return uint32(os.Geteuid()), nil
	}
	t.Cleanup(func() { projectOwnerUID = old })
}

// TestProjectConfigIgnoresFilePolicyKeys checks that a project file carrying
// files.* keys beside topics supplies its topics and none of the file policy:
// those keys are the Broker's configuration only.
func TestProjectConfigIgnoresFilePolicyKeys(t *testing.T) {
	dir := t.TempDir()
	writeProjectFile(t, dir, "topics: [x, y]\nfiles:\n  accept_from: []\n  receive_dir: incoming\n")

	cfg, found, err := findProjectConfig(dir)
	if err != nil {
		t.Fatalf("findProjectConfig: %v", err)
	}
	if !found {
		t.Fatal("found = false, want true")
	}
	if !reflect.DeepEqual(cfg.Topics, []string{"x", "y"}) {
		t.Errorf("Topics = %v, want [x y]", cfg.Topics)
	}
	if !cfg.AutoJoin {
		t.Error("AutoJoin = false with no auto_join key, want true")
	}

	typ := reflect.TypeOf(projectConfigDocument{})
	for i := 0; i < typ.NumField(); i++ {
		tag := typ.Field(i).Tag.Get("yaml")
		name, _, _ := strings.Cut(tag, ",")
		if strings.HasPrefix(name, "files") {
			t.Errorf("projectConfigDocument reads the file policy key %q", name)
		}
	}
}

// TestProjectConfigOwner checks that a project configuration and its directory
// are adopted only when this account owns them, and that a refusal is logged.
func TestProjectConfigOwner(t *testing.T) {
	other := uint32(os.Geteuid()) + 1

	t.Run("a file owned by another account is skipped", func(t *testing.T) {
		root := t.TempDir()
		stopSearchAt(t, root)
		want := writeProjectFile(t, root, "topics: [far]\n")
		middle := filepath.Join(root, "a")
		planted := writeProjectFile(t, middle, "topics: [planted]\n")
		fakeProjectOwner(t, map[string]uint32{planted: other})

		cfg, found, err := findProjectConfig(filepath.Join(middle, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want the ancestor file")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want the ancestor %q", cfg.Path, want)
		}
	})

	t.Run("a directory owned by another account is skipped", func(t *testing.T) {
		root := t.TempDir()
		stopSearchAt(t, root)
		want := writeProjectFile(t, root, "topics: [far]\n")
		middle := filepath.Join(root, "a")
		writeProjectFile(t, middle, "topics: [planted]\n")
		fakeProjectOwner(t, map[string]uint32{middle: other})

		cfg, found, err := findProjectConfig(filepath.Join(middle, "b"))
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want the ancestor file")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want the ancestor %q", cfg.Path, want)
		}
	})

	t.Run("the refusal is logged", func(t *testing.T) {
		root := t.TempDir()
		stopSearchAt(t, root)
		middle := filepath.Join(root, "a")
		planted := writeProjectFile(t, middle, "topics: [planted]\n")
		fakeProjectOwner(t, map[string]uint32{planted: other})
		var buf bytes.Buffer
		log := slog.New(slog.NewTextHandler(&buf, nil))

		if _, found, err := findProjectConfigLogged(filepath.Join(middle, "b"), log); err != nil || found {
			t.Fatalf("findProjectConfigLogged = found %v, err %v; want absent", found, err)
		}
		if !strings.Contains(buf.String(), planted) {
			t.Errorf("log = %q, want it to name %s", buf.String(), planted)
		}
	})

	t.Run("a file and directory owned by this account are adopted", func(t *testing.T) {
		root := t.TempDir()
		want := writeProjectFile(t, root, "topics: [mine]\n")
		fakeProjectOwner(t, nil)

		cfg, found, err := findProjectConfig(root)
		if err != nil {
			t.Fatalf("findProjectConfig: %v", err)
		}
		if !found {
			t.Fatal("found = false, want true")
		}
		if cfg.Path != want {
			t.Errorf("Path = %q, want %q", cfg.Path, want)
		}
	})
}

// TestProjectOwnerUIDMissingFile reports fs.ErrNotExist for a missing file and
// this account for a file it owns.
func TestProjectOwnerUIDMissingFile(t *testing.T) {
	if _, err := projectOwnerUID(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("projectOwnerUID(missing) = %v, want fs.ErrNotExist", err)
	}
	path := filepath.Join(t.TempDir(), "present")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("writing the file: %v", err)
	}
	uid, err := projectOwnerUID(path)
	if err != nil {
		t.Fatalf("projectOwnerUID(present) = %v, want nil", err)
	}
	if uid != uint32(os.Geteuid()) {
		t.Fatalf("projectOwnerUID(present) = %d, want %d", uid, os.Geteuid())
	}
}

// TestCheckProjectConfigOwnerMissingFile reports the owner lookup failure for a
// missing file.
func TestCheckProjectConfigOwnerMissingFile(t *testing.T) {
	err := checkProjectConfigOwner(filepath.Join(t.TempDir(), "missing.yaml"))
	if err == nil || !strings.Contains(err.Error(), "cannot determine the owner") {
		t.Fatalf("checkProjectConfigOwner error = %v, want the owner lookup failure", err)
	}
}

// TestCheckProjectConfigOwnerDirectoryError reports the directory owner lookup
// failure after the file passes.
func TestCheckProjectConfigOwnerDirectoryError(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, ".peers.yaml")
	if err := os.WriteFile(file, []byte("topics: []\n"), 0o600); err != nil {
		t.Fatalf("writing the project file: %v", err)
	}

	old := projectOwnerUID
	projectOwnerUID = func(path string) (uint32, error) {
		if path == file {
			return uint32(os.Geteuid()), nil
		}
		return 0, errors.New("stat failed")
	}
	t.Cleanup(func() { projectOwnerUID = old })

	err := checkProjectConfigOwner(file)
	if err == nil || !strings.Contains(err.Error(), "cannot determine the owner of") {
		t.Fatalf("checkProjectConfigOwner error = %v, want the directory owner lookup failure", err)
	}
}

func projectConfigYAMLKeys() []string {
	return yamlFieldKeys(reflect.TypeOf(projectConfigDocument{}))
}

// yamlFieldKeys returns the YAML keys of typ's exported fields. A field without
// a yaml name is keyed by its lowercased field name, which is yaml.v3's default;
// a field tagged "-" has no key.
func yamlFieldKeys(typ reflect.Type) []string {
	keys := make([]string, 0, typ.NumField())
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.PkgPath != "" {
			continue
		}
		tag := field.Tag.Get("yaml")
		if j := strings.IndexByte(tag, ','); j >= 0 {
			tag = tag[:j]
		}
		switch tag {
		case "-":
			continue
		case "":
			tag = strings.ToLower(field.Name)
		}
		keys = append(keys, tag)
	}
	return keys
}

// compareProjectKeyPage returns the differences between project-config.md and
// the project configuration keys, each naming the language and the key.
func compareProjectKeyPage(src []byte, lang string, keys []string) []string {
	rows, err := refpage.FirstTable(src)
	if err != nil {
		return []string{fmt.Sprintf("%s: project-config.md: %v", lang, err)}
	}
	page := make([]string, 0, len(rows))
	seen := make(map[string]bool, len(rows))
	var problems []string
	for i, row := range rows {
		key, ok := refpage.CodeSpan(row[0])
		if !ok {
			problems = append(problems, fmt.Sprintf("%s: project-config.md: row %d: key cell %q is not one code span", lang, i+1, row[0]))
			continue
		}
		if seen[key] {
			problems = append(problems, fmt.Sprintf("%s: project-config.md: key %q appears more than once", lang, key))
			continue
		}
		seen[key] = true
		page = append(page, key)
	}
	missing, extra := refpage.Diff(keys, page)
	for _, key := range missing {
		problems = append(problems, fmt.Sprintf("%s: project-config.md: key %q is missing from the page", lang, key))
	}
	for _, key := range extra {
		problems = append(problems, fmt.Sprintf("%s: project-config.md: key %q is not a project configuration key", lang, key))
	}
	sort.Strings(problems)
	return problems
}

// TestReferencePageProjectKeys checks that project-config.md lists the project
// configuration keys in both languages.
func TestReferencePageProjectKeys(t *testing.T) {
	keys := projectConfigYAMLKeys()
	for _, lang := range refpage.Langs {
		for _, problem := range compareProjectKeyPage(refpage.Read(t, lang, "project-config"), lang, keys) {
			t.Error(problem)
		}
	}
}

// wantProblem checks that problems holds one starting with lang's prefix and
// containing every word in want.
func wantProblem(t *testing.T, problems []string, lang string, want ...string) {
	t.Helper()
	for _, problem := range problems {
		if !strings.HasPrefix(problem, lang+": ") {
			continue
		}
		matches := true
		for _, w := range want {
			if !strings.Contains(problem, w) {
				matches = false
				break
			}
		}
		if matches {
			return
		}
	}
	t.Errorf("no %s problem contains %q; problems: %v", lang, want, problems)
}

// TestReferencePageProjectConfigYAMLKeys checks that a field without a yaml
// name is keyed by its lowercased field name and that a "-" field has no key.
func TestReferencePageProjectConfigYAMLKeys(t *testing.T) {
	type fixtureDocument struct {
		Topics   []string `yaml:"topics"`
		AutoJoin *bool    `yaml:"auto_join"`
		Path     string
		Renamed  string `yaml:",omitempty"`
		Ignored  string `yaml:"-"`
	}
	got := yamlFieldKeys(reflect.TypeOf(fixtureDocument{}))
	want := []string{"topics", "auto_join", "path", "renamed"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("yamlFieldKeys = %v, want %v", got, want)
	}
}

func projectKeyFixturePage(lang string, keys []string) []byte {
	header := "| Key | Type | Default | Meaning |\n|---|---|---|---|\n"
	if lang == "zh" {
		header = "| 键 | 类型 | 默认值 | 含义 |\n|---|---|---|---|\n"
	}
	var b strings.Builder
	b.WriteString(header)
	for _, key := range keys {
		fmt.Fprintf(&b, "| `%s` | x | x | x |\n", key)
	}
	return []byte(b.String())
}

// TestReferencePageProjectKeyFixtures checks that compareProjectKeyPage names
// each planted drift in both languages.
func TestReferencePageProjectKeyFixtures(t *testing.T) {
	keys := []string{"topics", "auto_join"}
	cases := []struct {
		name string
		page []string
		want string
	}{
		{"key row removed", []string{"auto_join"}, `key "topics" is missing`},
		{"unknown key row added", []string{"topics", "auto_join", "bogus_key"}, `key "bogus_key" is not a project configuration key`},
		{"duplicate key row", []string{"topics", "auto_join", "topics"}, `key "topics" appears more than once`},
	}
	for _, lang := range refpage.Langs {
		if problems := compareProjectKeyPage(projectKeyFixturePage(lang, keys), lang, keys); len(problems) != 0 {
			t.Errorf("%s: unmodified fixture reports %v", lang, problems)
		}
		for _, tc := range cases {
			t.Run(lang+"/"+tc.name, func(t *testing.T) {
				problems := compareProjectKeyPage(projectKeyFixturePage(lang, tc.page), lang, keys)
				wantProblem(t, problems, lang, tc.want)
			})
		}
	}
}
