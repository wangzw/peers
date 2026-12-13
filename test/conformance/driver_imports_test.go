//go:build conformance

package conformance

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	tsImportStart   = regexp.MustCompile(`^\s*(?:import\b|export\s+(?:type\s+)?(?:\*|\{))`)
	tsImportFrom    = regexp.MustCompile(`\bfrom\s+["']([^"']+)["']`)
	tsImportBare    = regexp.MustCompile(`^\s*(?:import|export)\s+["']([^"']+)["']`)
	tsImportDynamic = regexp.MustCompile(`\bimport\s*\(\s*["']([^"']+)["']`)
)

// TestConformanceDriverImports checks that the TypeScript driver imports only
// the peers SDK and Node.js built-ins, never the SDK's testing support.
func TestConformanceDriverImports(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("drivers", "typescript", "driver.ts"))
	if err != nil {
		t.Fatalf("reading the TypeScript driver: %v", err)
	}
	specs := typescriptImports(string(data))
	for _, problem := range typeScriptImportProblems(specs) {
		t.Error(problem)
	}
	if !slices.Contains(specs, "@wangzw85/peers") {
		t.Errorf("the driver does not import @wangzw85/peers; found imports: %v", specs)
	}
	t.Run("table", testTypeScriptImportTable)
}

// typeScriptImportProblems returns one message for each module specifier the
// conformance driver may not import.
func typeScriptImportProblems(specs []string) []string {
	var problems []string
	for _, spec := range specs {
		switch {
		case spec == "@wangzw85/peers", strings.HasPrefix(spec, "node:"):
		case spec == "@wangzw85/peers/testing":
			problems = append(problems, fmt.Sprintf("the driver imports %q, which a conformance driver never uses", spec))
		default:
			problems = append(problems, fmt.Sprintf("the driver imports %q, which is neither @wangzw85/peers nor a node: built-in", spec))
		}
	}
	return problems
}

// testTypeScriptImportTable checks the import reader's failure paths: a named
// import split across lines, an export star, a side-effect import, a dynamic
// import and the testing entry point. Dropping a pattern the table needs fails
// it.
func testTypeScriptImportTable(t *testing.T) {
	tests := []struct {
		name    string
		source  string
		want    []string
		problem string
	}{
		{
			name:   "named import across lines",
			source: "import {\n  Client,\n  type Agent,\n} from \"@wangzw85/peers\";\n",
			want:   []string{"@wangzw85/peers"},
		},
		{
			name:    "export star from",
			source:  "export * from \"./extra.js\";\n",
			want:    []string{"./extra.js"},
			problem: "the driver imports \"./extra.js\", which is neither @wangzw85/peers nor a node: built-in",
		},
		{
			name:    "side-effect import",
			source:  "import \"./register.js\";\n",
			want:    []string{"./register.js"},
			problem: "the driver imports \"./register.js\", which is neither @wangzw85/peers nor a node: built-in",
		},
		{
			name:   "dynamic import",
			source: "const loaded = await import(\"node:fs\");\n",
			want:   []string{"node:fs"},
		},
		{
			name:    "dynamic import of a foreign module",
			source:  "async function load() {\n  return import(\"vitest\");\n}\n",
			want:    []string{"vitest"},
			problem: "the driver imports \"vitest\", which is neither @wangzw85/peers nor a node: built-in",
		},
		{
			name:    "testing entry point",
			source:  "import { FakeBroker } from \"@wangzw85/peers/testing\";\n",
			want:    []string{"@wangzw85/peers/testing"},
			problem: "the driver imports \"@wangzw85/peers/testing\", which a conformance driver never uses",
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			got := typescriptImports(tt.source)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("typescriptImports(%q) = %v, want %v", tt.source, got, tt.want)
			}
			problems := typeScriptImportProblems(got)
			if tt.problem == "" {
				if len(problems) != 0 {
					t.Errorf("typeScriptImportProblems(%v) = %v, want no problem", got, problems)
				}
				return
			}
			if !slices.Contains(problems, tt.problem) {
				t.Errorf("typeScriptImportProblems(%v) = %v, want %q", got, problems, tt.problem)
			}
		})
	}
}

// typescriptImports returns the module specifiers every import and re-export
// declaration in source names, including a statement split across lines and a
// dynamic import.
func typescriptImports(source string) []string {
	lines := strings.Split(source, "\n")
	var specs []string
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if !tsImportStart.MatchString(lines[i]) || strings.HasPrefix(trimmed, "import.") ||
			strings.HasPrefix(trimmed, "import(") {
			continue
		}
		statement := lines[i]
		for !tsImportFrom.MatchString(statement) && !tsImportBare.MatchString(statement) &&
			!strings.HasSuffix(strings.TrimSpace(lines[i]), ";") && i+1 < len(lines) {
			i++
			statement += "\n" + lines[i]
		}
		if match := tsImportFrom.FindStringSubmatch(statement); match != nil {
			specs = append(specs, match[1])
		} else if match := tsImportBare.FindStringSubmatch(statement); match != nil {
			specs = append(specs, match[1])
		}
	}
	for _, match := range tsImportDynamic.FindAllStringSubmatch(source, -1) {
		specs = append(specs, match[1])
	}
	return specs
}
