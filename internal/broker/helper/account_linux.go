package helper

import (
	"syscall"
)

// setParentDeathSignal makes the kernel kill the child when the Broker dies, so
// a child cannot outlive it.
func setParentDeathSignal(a *syscall.SysProcAttr) {
	a.Pdeathsig = syscall.SIGKILL
}
