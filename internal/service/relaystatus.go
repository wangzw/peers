package service

import (
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/procsig"
)

// relayStaleAfter is how old a status record may be before the relay service is
// reported stale.
const relayStaleAfter = 30 * time.Second

// readRelayStatus reads the relay status record of opts' level through the
// injected reader, at the record's path under Options.Root. It returns the
// record's path as error text names it.
func readRelayStatus(opts Options) (RelayStatus, string, error) {
	if err := opts.Relay.relayStatusHooksError(); err != nil {
		return RelayStatus{}, "", err
	}
	paths := opts.Relay.Paths(opts.EUID)
	record, err := opts.Relay.ReadStatus(rooted(opts, paths.StatusFile))
	return record, paths.StatusFile, err
}

// relayServiceMainPID asks the service manager for the relay slot's main
// process. Unlike serviceMainPID it reports a failed Linux query, because its
// caller shows the failure rather than a stopped service.
func relayServiceMainPID(opts Options, domain string) (int, bool, error) {
	if opts.GOOS != "linux" {
		pid, running := serviceMainPID(opts, domain)
		return pid, running, nil
	}
	args := systemdArgs(opts, "show", "--property", "MainPID", "--value", DefinitionName(opts))
	cmdline := strings.Join(append([]string{"systemctl"}, args...), " ")
	out, err := opts.Run("systemctl", args...)
	if err != nil {
		return 0, false, commandError(cmdline, out, err)
	}
	pid, parseErr := strconv.Atoi(strings.TrimSpace(string(out)))
	if parseErr != nil || pid == 0 {
		return 0, false, nil
	}
	return pid, true, nil
}

// relayRecordDescribes reports whether record describes the relay service whose
// main process is mainPID: the record names that process and the process is
// alive.
func relayRecordDescribes(record RelayStatus, mainPID int) bool {
	return record.PID == mainPID && procsig.Alive(record.PID)
}

// nowOf returns the injected clock, or the system clock when none is injected.
func nowOf(opts Options) time.Time {
	if opts.Now != nil {
		return opts.Now()
	}
	return time.Now()
}
