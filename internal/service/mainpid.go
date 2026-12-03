package service

import "fmt"

// MainPID returns the pid the service manager reports for the installed
// service of opts' slot, and whether it reports a running one. A missing unit,
// a stopped service, a failed query and an unsupported platform all report
// false; callers must compare the pid with their own before treating the
// process as service-managed.
func MainPID(opts Options) (int, bool) {
	return serviceMainPID(opts, serviceDomain(opts.Level == LevelSystem, opts.UID))
}

func serviceDomain(system bool, uid int) string {
	if system {
		return "system"
	}
	return fmt.Sprintf("gui/%d", uid)
}
