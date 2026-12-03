package service

import (
	"errors"
	"fmt"
	"strings"

	"github.com/wangzw/peers/internal/procsig"
)

// RelayReport is what the relay's status record says about the relay process.
type RelayReport struct {
	PID     int    // the process the record names
	Version string // the record's version, without a leading v
}

// ReadRelayReport reads the relay status record of opts' level and reports the
// process it names, when that process is alive. It compares neither the process
// id with the service's main process id nor the version with another; the
// update procedure does both.
func ReadRelayReport(opts Options) (RelayReport, error) {
	if opts.Relay.Paths == nil {
		return RelayReport{}, errors.New("no relay paths hook was given")
	}
	paths := opts.Relay.Paths(opts.EUID)
	if opts.Relay.ReadStatus == nil {
		return RelayReport{}, errors.New("no relay status reader was given")
	}
	record, err := opts.Relay.ReadStatus(rooted(opts, paths.StatusFile))
	if err != nil {
		return RelayReport{}, fmt.Errorf("cannot read the relay status record %s: %w", paths.StatusFile, err)
	}
	if record.PID <= 0 {
		return RelayReport{}, fmt.Errorf("the relay status record %s names no process", paths.StatusFile)
	}
	if !procsig.Alive(record.PID) {
		return RelayReport{}, fmt.Errorf("the relay process %d named by %s is not running", record.PID, paths.StatusFile)
	}
	return RelayReport{PID: record.PID, Version: strings.TrimPrefix(record.Version, "v")}, nil
}
