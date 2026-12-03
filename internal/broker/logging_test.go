package broker

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodeLogLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	raw = strings.TrimSuffix(raw, "\n")
	if raw == "" {
		return nil
	}
	lines := strings.Split(raw, "\n")
	records := make([]map[string]any, len(lines))
	for i, line := range lines {
		if err := json.Unmarshal([]byte(line), &records[i]); err != nil {
			t.Fatalf("line %d is not a JSON object: %v\nline: %s", i, err, line)
		}
	}
	return records
}
