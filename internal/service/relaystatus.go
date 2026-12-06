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

// relayStatusSource is one file the relay status record of a level may be, and
// the reader of the record at it.
type relayStatusSource struct {
	path string                            // the record's path, as error text names it
	file string                            // the path handed to the reader, under Options.Root
	read func(string) (RelayStatus, error) // reads the record at file
}

// relayStatusSources returns the files the relay status record of opts' level
// may be, in order: the level's status file, then each version 1 file the
// V1StatusFiles hook names. A path named twice is returned once.
func relayStatusSources(opts Options) ([]relayStatusSource, error) {
	if err := opts.Relay.relayStatusHooksError(); err != nil {
		return nil, err
	}
	paths := opts.Relay.Paths(opts.EUID)
	sources := []relayStatusSource{{
		path: paths.StatusFile,
		file: rooted(opts, paths.StatusFile),
		read: opts.Relay.ReadStatus,
	}}
	seen := map[string]bool{paths.StatusFile: true}
	for _, file := range opts.Relay.V1StatusFiles(opts.Level) {
		if seen[file.Path] {
			continue
		}
		seen[file.Path] = true
		sources = append(sources, relayStatusSource{
			path: file.Path,
			file: rooted(opts, file.Path),
			read: file.Read,
		})
	}
	return sources, nil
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
