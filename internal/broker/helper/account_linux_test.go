//go:build linux

package helper

import (
	"syscall"
	"testing"
)

// TestAccessCheckCommandParentDeathSignal checks that the access-check child is
// killed when the parent dies.
func TestAccessCheckCommandParentDeathSignal(t *testing.T) {
	cmd := accessCheckCommand("/bin/true", Account{UID: 1000, GID: 1001})
	if cmd.SysProcAttr == nil {
		t.Fatal("SysProcAttr is nil")
	}
	if got := cmd.SysProcAttr.Pdeathsig; got != syscall.SIGKILL {
		t.Errorf("Pdeathsig = %v, want %v", got, syscall.SIGKILL)
	}
}
