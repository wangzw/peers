//go:build darwin

package helper

import (
	"syscall"
)

func setParentDeathSignal(*syscall.SysProcAttr) {}
