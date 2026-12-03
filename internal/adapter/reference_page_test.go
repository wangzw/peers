package adapter

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/refpage"
)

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
