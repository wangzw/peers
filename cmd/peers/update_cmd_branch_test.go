package main

import (
	"errors"
	"testing"
)

// TestReadAnswerPropagatesReadErrors returns the reader's error.
func TestReadAnswerPropagatesReadErrors(t *testing.T) {
	broken := errors.New("read failed")
	if _, err := readAnswer(errorReader{err: broken}); !errors.Is(err, broken) {
		t.Errorf("readAnswer = %v, want the reader's error", err)
	}
}
