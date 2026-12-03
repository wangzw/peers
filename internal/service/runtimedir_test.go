package service

import (
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestRuntimeDirMatchesConfig checks that the service helper returns what the
// config function of the same name returns.
func TestRuntimeDirMatchesConfig(t *testing.T) {
	for _, euid := range []int{0, 1, 1000, 65534} {
		if got, want := RuntimeDir(euid), config.RuntimeDir(euid); got != want {
			t.Errorf("RuntimeDir(%d) = %q, want %q", euid, got, want)
		}
	}
}
