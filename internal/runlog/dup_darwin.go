//go:build darwin

package runlog

import "syscall"

// dupOnto makes target a duplicate of fd. syscall.Dup2 leaves the new
// descriptor without close-on-exec.
func dupOnto(fd, target int) error {
	return syscall.Dup2(fd, target)
}
