//go:build !linux && !darwin

package helper

import (
	"syscall"
)

func setParentDeathSignal(*syscall.SysProcAttr) {}
