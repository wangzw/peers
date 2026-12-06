package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
)

// ReadyState reports whether a service answers as ready and, for a degraded
// Broker, the degraded state it reported.
type ReadyState struct {
	// Ready reports that the service whose main process is mainPID answers as
	// ready.
	Ready bool
	// Degraded is the state of a Broker that runs degraded. It is set only when
	// Ready is true and is always nil for the relay.
	Degraded *DegradedState
}

// BrokerReady returns the Broker's readiness probe: opts.Probe on the level's
// local socket must answer from mainPID, then status reports the degraded
// state.
func BrokerReady(opts Options, status func(socketPath string) (DegradedState, bool, error)) func(ctx context.Context, mainPID int) (ReadyState, error) {
	path := localSocketPath(opts)
	return func(_ context.Context, mainPID int) (ReadyState, error) {
		peerPID, answering := opts.Probe(path)
		if !answering {
			return ReadyState{}, nil
		}
		if peerPID != mainPID {
			return ReadyState{}, fmt.Errorf("cannot use the Broker answering on %s: it is not the service's process (service pid %d, socket peer pid %d); stop it", path, mainPID, peerPID)
		}
		if status == nil {
			return ReadyState{}, errors.New("no Broker status probe was given")
		}
		state, degraded, err := status(path)
		if err != nil {
			return ReadyState{}, fmt.Errorf("cannot read the status of the running service: %w", err)
		}
		ready := ReadyState{Ready: true}
		if degraded {
			ready.Degraded = &state
		}
		return ready, nil
	}
}

// RelayReady returns the relay's readiness probe: the relay's status record
// names mainPID and that process is alive. A missing record means nothing
// answered yet; any other read failure is returned as an error.
func RelayReady(opts Options) func(ctx context.Context, mainPID int) (ReadyState, error) {
	return func(_ context.Context, mainPID int) (ReadyState, error) {
		sources, err := relayStatusSources(opts)
		if err != nil {
			return ReadyState{}, fmt.Errorf("cannot read the relay status record: %w", err)
		}
		var readErr error
		var readErrPath string
		for _, source := range sources {
			record, err := source.read(source.file)
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) && readErr == nil {
					readErr, readErrPath = err, source.path
				}
				continue
			}
			if !relayRecordDescribes(record, mainPID) {
				continue
			}
			return ReadyState{Ready: true}, nil
		}
		if readErr != nil {
			return ReadyState{}, fmt.Errorf("cannot read the relay status record %s: %w", readErrPath, readErr)
		}
		return ReadyState{}, nil
	}
}
