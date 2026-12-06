package service

import (
	"errors"
	"fmt"
	"time"
)

// RelayHooks supplies the relay module's paths, templates, address check,
// listen address and status readers.
type RelayHooks struct {
	Paths            func(euid int) RelayPaths                    // the relay files of an account
	ConfigTemplate   func() []byte                                // the relay configuration template
	UsersTemplate    func() []byte                                // the relay users and keys template
	CertificateNamed func(configFile string) (bool, error)        // whether the configuration names a certificate and key
	AddressSet       func(configFile string) (bool, error)        // whether the configuration file sets relay.address; an error only when it cannot be read or does not parse
	Listen           func(configFile string) (string, error)      // the effective relay.listen, ":17444" when unset
	ReadStatus       func(statusFile string) (RelayStatus, error) // reads a relay status record; a missing record returns an error satisfying errors.Is(err, fs.ErrNotExist)
	V1StatusFiles    func(level Level) []V1StatusFile             // the status records a relay of protocol version 1, or one holding under a version 1 definition, writes at the level
}

// V1StatusFile is a status record path a relay of relay protocol version 1, or
// a relay holding under a version 1 definition, writes at a level, and the
// reader of the record at it.
type V1StatusFile struct {
	Path string                                 // the record's path
	Read func(path string) (RelayStatus, error) // reads the record at path with that path's owner rule; a missing record returns an error satisfying errors.Is(err, fs.ErrNotExist)
}

// relayStatusHooksError names the first relay hook a status read needs and does
// not have.
func (h RelayHooks) relayStatusHooksError() error {
	switch {
	case h.Paths == nil:
		return errors.New("the Paths relay hook is not set")
	case h.ReadStatus == nil:
		return errors.New("the ReadStatus relay hook is not set")
	}
	return nil
}

// installHooksError names the first relay hook an installation needs and does
// not have.
func (h RelayHooks) installHooksError() error {
	hooks := []struct {
		name string
		set  bool
	}{
		{"Paths", h.Paths != nil},
		{"ConfigTemplate", h.ConfigTemplate != nil},
		{"UsersTemplate", h.UsersTemplate != nil},
		{"CertificateNamed", h.CertificateNamed != nil},
		{"Listen", h.Listen != nil},
		{"ReadStatus", h.ReadStatus != nil},
	}
	for _, hook := range hooks {
		if !hook.set {
			return fmt.Errorf("the %s relay hook is not set", hook.name)
		}
	}
	return nil
}

// RelayPaths is the relay's configuration, users and keys, data, lock and
// status paths for one account.
type RelayPaths struct {
	ConfigFile, UsersFile, DataDir, LockFile, StatusFile string
}

// RelayStatus is the subset of the relay's status record this package reads.
type RelayStatus struct {
	PID                    int       // the relay's process id
	Version                string    // the running version
	AvailableVersion       string    // a newer version the relay knows of; empty when none
	Listen                 string    // the bound address
	StartedAt              time.Time // when the process started
	UpdatedAt              time.Time // when the record was last written
	CertificateNotAfter    time.Time // when the certificate expires
	CertificateFingerprint string    // the certificate fingerprint
	Users                  int       // relay users
	Keys                   int       // relay API keys that are not revoked
	UsersWatch             string    // "ok", or "failed: <reason>" while watching the users and keys file fails
	UsersWatchFailedSince  time.Time // when watching the users and keys file failed
	Registrations          int       // registrations
	RelayedConnections     int       // connections relayed
	ThrottledConnections   int       // connections held to a bandwidth limit
}

// RelayCondition is the state of the relay service at one level.
type RelayCondition int

const (
	// RelayNotInstalled means no relay definition exists at the level.
	RelayNotInstalled RelayCondition = iota
	// RelayNotRunning means the relay is installed but stopped or disabled.
	RelayNotRunning
	// RelayStarting means the service manager runs the relay and no status
	// record describes it yet.
	RelayStarting
	// RelayRunning means a status record describes the running relay.
	RelayRunning
)

// RelayView is what DescribeRelay reports about the relay service at one level.
type RelayView struct {
	Condition RelayCondition // the state of the slot
	PID       int            // RelayStarting and RelayRunning: the main process id
	Record    RelayStatus    // RelayRunning only
	Stale     bool           // RelayRunning: Record.UpdatedAt more than 30 seconds before Options.Now()
}

// DescribeRelay reports the relay service and its status record at opts' level.
// A missing relay service at the user level whose system level has one returns
// a *NotInstalledError; no relay service at all returns RelayNotInstalled.
func DescribeRelay(opts Options) (RelayView, error) {
	installed, err := Installed(opts)
	if err != nil {
		return RelayView{}, fmt.Errorf("cannot show the relay service status: %w", err)
	}
	if !installed {
		if opts.Level == LevelUser {
			systemOpts := opts
			systemOpts.Level = LevelSystem
			if installed, err := Installed(systemOpts); err == nil && installed {
				return RelayView{}, &NotInstalledError{Command: "status", Kind: KindRelay, Level: LevelUser, AtSystemLevel: true}
			}
		}
		return RelayView{Condition: RelayNotInstalled}, nil
	}

	domain := "system"
	if opts.Level != LevelSystem {
		domain = serviceDomain(false, opts.UID)
	}
	pid, running, err := relayServiceMainPID(opts, domain)
	if err != nil {
		return RelayView{}, fmt.Errorf("cannot show the relay service status: %w", err)
	}
	if !running {
		return RelayView{Condition: RelayNotRunning}, nil
	}

	if hookErr := opts.Relay.relayStatusHooksError(); hookErr != nil {
		return RelayView{}, fmt.Errorf("cannot show the relay service status: %w", hookErr)
	}
	view := RelayView{Condition: RelayStarting, PID: pid}
	record, _, err := readRelayStatus(opts)
	if err != nil || !relayRecordDescribes(record, pid) {
		return view, nil
	}
	view.Condition = RelayRunning
	view.Record = record
	view.Stale = record.UpdatedAt.Before(nowOf(opts).Add(-relayStaleAfter))
	return view, nil
}
