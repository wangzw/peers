package service

import (
	"fmt"
	"strings"

	"github.com/wangzw/peers/internal/procsig"
)

// RelayReport is what the relay's status record says about the relay process.
type RelayReport struct {
	PID     int    // the process the record names
	Version string // the record's version, without a leading v
}

// ReadRelayReport reads the relay status record of opts' level and then each
// version 1 record the V1StatusFiles hook names, and reports the process of the
// first that names a live process; without one it reports the level's path as
// before. It compares neither the process id with the service's main process id
// nor the version with another; the update procedure does both.
func ReadRelayReport(opts Options) (RelayReport, error) {
	sources, err := relayStatusSources(opts)
	if err != nil {
		return RelayReport{}, err
	}
	// The level's own record decides what a report still lacking a live process
	// says, as it did before version 1 records were consulted.
	levelPath := sources[0].path
	var levelRecord RelayStatus
	var levelErr error
	for i, source := range sources {
		record, err := source.read(source.file)
		if i == 0 {
			levelRecord, levelErr = record, err
		}
		if err == nil && record.PID > 0 && procsig.Alive(record.PID) {
			return RelayReport{PID: record.PID, Version: strings.TrimPrefix(record.Version, "v")}, nil
		}
	}
	if levelErr != nil {
		return RelayReport{}, fmt.Errorf("cannot read the relay status record %s: %w", levelPath, levelErr)
	}
	if levelRecord.PID <= 0 {
		return RelayReport{}, fmt.Errorf("the relay status record %s names no process", levelPath)
	}
	return RelayReport{}, fmt.Errorf("the relay process %d named by %s is not running", levelRecord.PID, levelPath)
}
