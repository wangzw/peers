package envelope

import (
	"strings"
	"testing"
)

// TestValidTopicName checks the topic-name rule at its boundaries.
func TestValidTopicName(t *testing.T) {
	valid := []string{
		"release",
		"a b",
		"名字",
		strings.Repeat("a", MaxTopicNameBytes),
	}
	for _, name := range valid {
		if !ValidTopicName(name) {
			t.Errorf("ValidTopicName(%q) = false, want true", name)
		}
	}

	invalid := []string{
		"",
		strings.Repeat("a", MaxTopicNameBytes+1),
		"a\x00b",
		"a\x7fb",
		"\xff",
	}
	for _, name := range invalid {
		if ValidTopicName(name) {
			t.Errorf("ValidTopicName(%q) = true, want false", name)
		}
	}
}
