//go:build e2e

package e2e

import (
	"strconv"
	"testing"

	"gopkg.in/yaml.v3"
)

// yamlString quotes s as a YAML double-quoted scalar, so a value that would
// otherwise parse as a number, such as an all-digit fingerprint prefix, stays
// a string.
func yamlString(s string) string {
	return strconv.Quote(s)
}

// TestYAMLString checks that a value which would parse as a YAML number stays a
// string when it is written into a configuration, so a fingerprint prefix made
// only of digits, or shaped like a number, does not make the Broker refuse the
// configuration.
func TestYAMLString(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"123456789012", "123e45678901"} {
		var parsed map[string]any
		doc := "alias: " + yamlString(value) + "\n"
		if err := yaml.Unmarshal([]byte(doc), &parsed); err != nil {
			t.Fatalf("parsing alias %s: %v", value, err)
		}
		got, ok := parsed["alias"].(string)
		if !ok {
			t.Fatalf("alias %s is written as %T %v, want a YAML string", value, parsed["alias"], parsed["alias"])
		}
		if got != value {
			t.Fatalf("alias %s is written as %q, want %q", value, got, value)
		}
	}
}
