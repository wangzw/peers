//go:build linux

package runlog

import "syscall"

// dupOnto makes target a duplicate of fd. syscall.Dup3 with no flags leaves the
// new descriptor without close-on-exec and also builds for linux/arm64.
func dupOnto(fd, target int) error {
	return syscall.Dup3(fd, target, 0)
}
