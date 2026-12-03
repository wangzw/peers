package service

import (
	"errors"
	"time"
)

// RelayHooks supplies the relay module's paths, templates, certificate check,
// listen address and status reader.
type RelayHooks struct {
	Paths            func(euid int) RelayPaths               // the relay files of an account
	ConfigTemplate   func() []byte                           // the relay configuration template
	UsersTemplate    func() []byte                           // the relay users and keys template
	CertificateNamed func(configFile string) (bool, error)   // whether the configuration names a certificate and key
	Listen           func(configFile string) (string, error) // the effective relay.listen, ":17444" when unset
	ReadStatus       func(statusFile string) (RelayStatus, error) // reads a relay status record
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
	Users                  int       // enabled users
	Keys                   int       // the enabled users' keys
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
// It is not implemented and returns an error without reading anything.
func DescribeRelay(opts Options) (RelayView, error) {
	return RelayView{}, errors.New("cannot describe the relay service: not implemented")
}
