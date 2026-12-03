package relay

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/refpage"
)

// TestReferencePageRelayConfiguration checks that relay-configuration.md agrees
// with the relay's key table in both languages.
func TestReferencePageRelayConfiguration(t *testing.T) {
	for _, lang := range refpage.Langs {
		t.Run(lang, func(t *testing.T) {
			src := refpage.Read(t, lang, "relay-configuration")
			for _, problem := range checkRelayConfigurationPage(src, lang) {
				t.Error(problem)
			}
		})
	}
}

// TestReferencePageRelayConfigurationFixtures checks that each planted page
// defect is reported, in both languages.
func TestReferencePageRelayConfigurationFixtures(t *testing.T) {
	fixtures := []struct {
		name  string
		plant func(*testing.T, []byte) []byte
		key   string
		want  func(refpage.Vocabulary) string
	}{
		{
			name: "missing key row",
			plant: func(t *testing.T, src []byte) []byte {
				return dropRelayConfigurationRow(t, src, "relay.max_connections")
			},
			key:  "relay.max_connections",
			want: func(refpage.Vocabulary) string { return "missing key row" },
		},
		{
			name: "extra key row",
			plant: func(t *testing.T, src []byte) []byte {
				return insertRelayConfigurationRow(t, src, "relay.max_connections",
					"| `relay.nonexistent` | string | `x` | at once | Not a key. |")
			},
			key:  "relay.nonexistent",
			want: func(refpage.Vocabulary) string { return "unexpected key row" },
		},
		{
			name: "duration default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setRelayConfigurationDefault(t, src, "relay.handshake_timeout", "`30s`")
			},
			key:  "relay.handshake_timeout",
			want: func(refpage.Vocabulary) string { return "10s" },
		},
		{
			name: "integer default changed",
			plant: func(t *testing.T, src []byte) []byte {
				return setRelayConfigurationDefault(t, src, "relay.max_connections", "`20000`")
			},
			key:  "relay.max_connections",
			want: func(refpage.Vocabulary) string { return "10000" },
		},
		{
			name: "empty word replaced by a code span",
			plant: func(t *testing.T, src []byte) []byte {
				return setRelayConfigurationDefault(t, src, "relay.tls_cert_file", "`none`")
			},
			key:  "relay.tls_cert_file",
			want: func(words refpage.Vocabulary) string { return words.Empty },
		},
		{
			name: "duplicate key row",
			plant: func(t *testing.T, src []byte) []byte {
				return insertRelayConfigurationRow(t, src, "relay.listen",
					"| `relay.listen` | string | `:17444` | at once | Duplicate. |")
			},
			key:  "relay.listen",
			want: func(refpage.Vocabulary) string { return "duplicate key row" },
		},
	}
	for _, lang := range refpage.Langs {
		words, _ := refpage.Words(lang)
		for _, fixture := range fixtures {
			t.Run(lang+"/"+fixture.name, func(t *testing.T) {
				src := fixture.plant(t, refpage.Read(t, lang, "relay-configuration"))
				problems := checkRelayConfigurationPage(src, lang)
				if len(problems) != 1 {
					t.Fatalf("got %d problems, want 1: %v", len(problems), problems)
				}
				problem := problems[0]
				if problem.lang != lang {
					t.Errorf("problem names language %q, want %q", problem.lang, lang)
				}
				if problem.key != fixture.key {
					t.Errorf("problem names key %q, want %q", problem.key, fixture.key)
				}
				if want := fixture.want(words); !strings.Contains(problem.item, want) {
					t.Errorf("problem item %q does not mention %q", problem.item, want)
				}
			})
		}
	}
}

type relayReferenceProblem struct {
	lang string
	key  string
	item string
}

func (p relayReferenceProblem) String() string {
	return fmt.Sprintf("%s: key %q: %s", p.lang, p.key, p.item)
}

// checkRelayConfigurationPage returns every disagreement between the relay
// configuration page src and the key table in lang, each naming the language,
// the key and the item.
func checkRelayConfigurationPage(src []byte, lang string) []relayReferenceProblem {
	words, ok := refpage.Words(lang)
	if !ok {
		return []relayReferenceProblem{{lang: lang, item: fmt.Sprintf("unknown language %q", lang)}}
	}
	rows, err := refpage.FirstTable(src)
	if err != nil {
		return []relayReferenceProblem{{lang: lang, item: err.Error()}}
	}
	cells := make(map[string]string, len(rows))
	var problems []relayReferenceProblem
	for _, row := range rows {
		if len(row) < 3 {
			return []relayReferenceProblem{{lang: lang, item: fmt.Sprintf("table row has %d cells, want at least 3", len(row))}}
		}
		key, ok := refpage.CodeSpan(row[0])
		if !ok {
			return []relayReferenceProblem{{lang: lang, key: row[0], item: "key cell is not one code span"}}
		}
		if _, dup := cells[key]; dup {
			problems = append(problems, relayReferenceProblem{lang: lang, key: key, item: "duplicate key row"})
			continue
		}
		cells[key] = row[2]
	}
	known := make(map[string]bool, len(configKeyTable))
	for i := range configKeyTable {
		known[configKeyTable[i].name] = true
	}
	for i := range configKeyTable {
		spec := &configKeyTable[i]
		cell, ok := cells[spec.name]
		if !ok {
			problems = append(problems, relayReferenceProblem{lang: lang, key: spec.name, item: "missing key row"})
			continue
		}
		switch {
		case spec.empty:
			if cell != words.Empty {
				problems = append(problems, relayReferenceProblem{
					lang: lang, key: spec.name,
					item: fmt.Sprintf("default %q, want the empty word %q", cell, words.Empty),
				})
			}
		case spec.derived:
			if cell != words.Derived {
				problems = append(problems, relayReferenceProblem{
					lang: lang, key: spec.name,
					item: fmt.Sprintf("default %q, want the derived word %q", cell, words.Derived),
				})
			}
		default:
			got, ok := refpage.CodeSpan(cell)
			if !ok || got != spec.def {
				problems = append(problems, relayReferenceProblem{
					lang: lang, key: spec.name,
					item: fmt.Sprintf("default %q, want the code span %q", cell, spec.def),
				})
			}
		}
	}
	for key := range cells {
		if !known[key] {
			problems = append(problems, relayReferenceProblem{lang: lang, key: key, item: "unexpected key row"})
		}
	}
	sort.Slice(problems, func(i, j int) bool {
		if problems[i].key != problems[j].key {
			return problems[i].key < problems[j].key
		}
		return problems[i].item < problems[j].item
	})
	return problems
}

func relayConfigurationRow(line string) (key string, cells []string, ok bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "|") {
		return "", nil, false
	}
	cells = strings.Split(strings.Trim(line, "|"), "|")
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	if len(cells) < 3 {
		return "", nil, false
	}
	key, isSpan := refpage.CodeSpan(cells[0])
	if !isSpan {
		return "", nil, false
	}
	return key, cells, true
}

func dropRelayConfigurationRow(t *testing.T, src []byte, key string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		if k, _, ok := relayConfigurationRow(line); ok && k == key {
			lines = append(lines[:i:i], lines[i+1:]...)
			return []byte(strings.Join(lines, "\n"))
		}
	}
	t.Fatalf("relay configuration page has no row for %q", key)
	return nil
}

func insertRelayConfigurationRow(t *testing.T, src []byte, afterKey, row string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		if k, _, ok := relayConfigurationRow(line); ok && k == afterKey {
			out := make([]string, 0, len(lines)+1)
			out = append(out, lines[:i+1]...)
			out = append(out, row)
			out = append(out, lines[i+1:]...)
			return []byte(strings.Join(out, "\n"))
		}
	}
	t.Fatalf("relay configuration page has no row for %q", afterKey)
	return nil
}

func setRelayConfigurationDefault(t *testing.T, src []byte, key, cell string) []byte {
	t.Helper()
	lines := strings.Split(string(src), "\n")
	for i, line := range lines {
		k, cells, ok := relayConfigurationRow(line)
		if !ok || k != key {
			continue
		}
		cells[2] = cell
		lines[i] = "| " + strings.Join(cells, " | ") + " |"
		return []byte(strings.Join(lines, "\n"))
	}
	t.Fatalf("relay configuration page has no row for %q", key)
	return nil
}
