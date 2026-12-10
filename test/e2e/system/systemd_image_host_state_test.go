//go:build e2e

package e2e

import (
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// hostStateUnits are the units a systemd container must mask, because on the
// host kernel they write state every process on the machine shares: sysctl
// values, binfmt_misc registrations, kernel modules, udev's device database and
// rule triggers, the system clock, and udev's hardware database.
var hostStateUnits = []string{
	"systemd-sysctl.service",
	"systemd-binfmt.service",
	"proc-sys-fs-binfmt_misc.automount",
	"proc-sys-fs-binfmt_misc.mount",
	"systemd-modules-load.service",
	"systemd-udevd.service",
	"systemd-udevd-control.socket",
	"systemd-udevd-kernel.socket",
	"systemd-udev-trigger.service",
	"systemd-udev-settle.service",
	"systemd-timesyncd.service",
	"systemd-hwdb-update.service",
}

// retainedUnits are the units a scenario needs. They stay unmasked, and the
// ones that start at boot stay active.
var retainedUnits = []string{
	"systemd-logind.service",
	"systemd-journald.service",
	"systemd-journald.socket",
	"dbus.service",
	"dbus.socket",
	"user@.service",
}

// activeRetainedUnits are the retained units that boot starts.
var activeRetainedUnits = []string{
	"systemd-logind.service",
	"systemd-journald.service",
	"systemd-journald.socket",
	"dbus.service",
	"dbus.socket",
}

// peersUnits are the units the product installs at run time. The image must
// not shadow them with a mask, or an installation could not create them.
var peersUnits = []string{"peers.service", "peers-relay.service"}

// TestSystemdImageHostStateUnitsMasked checks the image without booting
// systemd: every host-affecting unit carries a mask, the units a scenario needs
// do not, and the image masks no product unit. It runs as peer.
func TestSystemdImageHostStateUnitsMasked(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain)
		return
	}

	for _, unit := range hostStateUnits {
		assertMaskedInImage(t, unit)
	}

	for _, unit := range retainedUnits {
		res := runCommandAs(t, "peer", "systemctl", "is-enabled", unit)
		state := strings.TrimSpace(res.Stdout)
		if state != "static" && state != "enabled" {
			t.Errorf("systemctl is-enabled %s in the image = %q (exit %d), want %q or %q\nstderr: %s",
				unit, state, res.ExitCode, "static", "enabled", strings.TrimSpace(res.Stderr))
		}
	}

	for _, unit := range peersUnits {
		if _, err := os.Lstat("/etc/systemd/system/" + unit); err == nil {
			t.Errorf("the image carries /etc/systemd/system/%s, which shadows the unit the product installs", unit)
		} else if !os.IsNotExist(err) {
			t.Errorf("checking /etc/systemd/system/%s: %v", unit, err)
		}
	}
}

// TestSystemdImageHostStateUnitsInactive boots systemd from the image and
// checks that every host-affecting unit is masked and inactive, and that the
// units a scenario needs are not masked and the boot-started ones are active.
// It runs as peer.
func TestSystemdImageHostStateUnitsInactive(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	for _, unit := range hostStateUnits {
		assertMaskedInImage(t, unit)
		res := runCommandAs(t, "peer", "systemctl", "is-active", unit)
		if state := strings.TrimSpace(res.Stdout); state != "inactive" {
			t.Errorf("systemctl is-active %s = %q (exit %d), want %q\nstderr: %s",
				unit, state, res.ExitCode, "inactive", strings.TrimSpace(res.Stderr))
		}
	}

	for _, unit := range activeRetainedUnits {
		res := runCommandAs(t, "peer", "systemctl", "is-active", unit)
		if state := strings.TrimSpace(res.Stdout); state != "active" {
			t.Errorf("systemctl is-active %s = %q (exit %d), want %q\nstderr: %s",
				unit, state, res.ExitCode, "active", strings.TrimSpace(res.Stderr))
		}
	}

	for _, unit := range retainedUnits {
		res := runCommandAs(t, "peer", "systemctl", "is-enabled", unit)
		if state := strings.TrimSpace(res.Stdout); state == "masked" {
			t.Errorf("systemctl is-enabled %s = %q, but a scenario needs the unit", unit, state)
		}
	}
}

// assertMaskedInImage checks that unit is masked and that the mask is a symlink
// to /dev/null under /etc/systemd/system.
func assertMaskedInImage(t *testing.T, unit string) {
	t.Helper()

	res := runCommandAs(t, "peer", "systemctl", "is-enabled", unit)
	if state := strings.TrimSpace(res.Stdout); state != "masked" {
		t.Errorf("systemctl is-enabled %s = %q (exit %d), want %q\nstderr: %s",
			unit, state, res.ExitCode, "masked", strings.TrimSpace(res.Stderr))
	}

	path := "/etc/systemd/system/" + unit
	target, err := os.Readlink(path)
	if err != nil {
		t.Errorf("reading the mask %s: %v", path, err)
		return
	}
	if target != "/dev/null" {
		t.Errorf("%s points to %q, want %q", path, target, "/dev/null")
	}
}
