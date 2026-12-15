package service

import (
	"errors"
	"fmt"
	"io/fs"
	"time"
)

// RelayHooks supplies the relay module's paths, names, templates, address
// check, listen address and status readers.
type RelayHooks struct {
	Paths          func(euid int) RelayPaths                                 // the relay files of an account
	Account        func() (user, group string)                               // the relay account and its group
	ConfigTemplate func() []byte                                             // the relay configuration template
	UsersTemplate  func() []byte                                             // the relay users and keys template
	AddressSet     func(configFile string) (bool, error)                     // whether the configuration file sets relay.address; an error only when it cannot be read or does not parse
	Listen         func(configFile string) (string, error)                   // the effective relay.listen; when unset, :443 with self_signed when relay.address names no port, :17444 with self_signed when it names one, and 127.0.0.1:17444 with off
	DataDir        func(configFile string) (dir string, set bool, err error) // the directory relay.data_dir names; a missing file sets none, and an unreadable or invalid one is an error
	ReadStatus     func(statusFile string) (RelayStatus, error)              // reads a relay status record; a missing record returns an error satisfying errors.Is(err, fs.ErrNotExist)
	V1StatusFiles  func(level Level) []V1StatusFile                          // the status records a relay of protocol version 1, or one holding under a version 1 definition, writes at the level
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
	case h.V1StatusFiles == nil:
		return errors.New("the V1StatusFiles relay hook is not set")
	}
	return nil
}

// rewriteHooksError names the first relay hook the post-update step needs to
// decide whether to rewrite a relay definition, and does not have. The hooks are
// needed only when a relay definition exists at the level.
func (h RelayHooks) rewriteHooksError() error {
	switch {
	case h.Paths == nil:
		return errors.New("the Paths relay hook is not set")
	case h.AddressSet == nil:
		return errors.New("the AddressSet relay hook is not set")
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
		{"Account", h.Account != nil},
		{"ConfigTemplate", h.ConfigTemplate != nil},
		{"UsersTemplate", h.UsersTemplate != nil},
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
	PID                       int              // the relay's process id
	Version                   string           // the running version
	AvailableVersion          string           // a newer version the relay knows of; empty when none
	StartedAt                 time.Time        // when the process started
	UpdatedAt                 time.Time        // when the record was last written
	Listen                    string           // the bound address; empty when the relay holds
	DataDir                   string           // the data directory the serving relay uses; empty when it holds
	Address                   string           // the address clients connect to; empty when relay.address is unset
	TLS                       string           // the deployment mode: "self_signed" or "off"
	SelfSignedNotAfter        time.Time        // when the generated self-signed certificate expires; zero in off mode
	PendingRestart            []string         // changed keys that take effect at the next start
	ObsoleteKeys              []string         // obsolete keys the adopted configuration file sets; nil when none
	ConfigError               string           // why the configuration file on disk is not adopted; empty while it is
	UsersError                string           // why the users and keys file on disk is not adopted; empty while it is
	Users                     int              // relay users
	Keys                      int              // relay API keys that are not revoked
	ConfigDigest              string           // the digest of the adopted configuration
	Connections               int              // open TCP connections
	Unauthenticated           int              // open connections that have not authenticated
	Evictions                 int              // connections evicted since start
	Registrations             int              // registrations
	PendingDials              int              // dials waiting to be relayed
	RelayedConnections        int              // connections relayed
	MaxRelayedConnections     int              // the relay-wide limit on relayed connections
	ThrottledConnections      int              // connections held to a bandwidth limit
	RelayThrottledConnections int              // relayed connections held to the relay-wide limit
	BytesForwarded            int64            // payload bytes the relay forwarded
	Memory                    RelayMemory      // the memory the connection caps need and the memory available
	Usage                     []RelayUserUsage // one record per relay user, in the record's order
	Warnings                  []RelayWarning   // warnings the relay raises
}

// RelayWarning is one warning the relay raises in its status record.
type RelayWarning struct {
	Code    string // the warning code
	Message string // the warning message
}

// RelayMemory is the memory object of the relay's status record: the memory the
// connection caps need and the memory available to the relay.
type RelayMemory struct {
	Available            int64  // bytes available to the relay; 0 when unknown
	Source               string // where Available came from: cgroup, system or unknown
	Required             int64  // bytes the connection caps need
	Share                int    // percentage of Available the caps may need
	PerRelayedConnection int64  // bytes one relayed connection holds
}

// RelayUserUsage is one relay user's usage in the relay's status record.
type RelayUserUsage struct {
	User                     string        // the relay user's name
	Registrations            int           // registrations the user holds
	RelayedConnections       int           // relayed connections the user holds
	ControlConnections       int           // control-plane connections the user holds
	BytesSent                int64         // cumulative payload bytes the user sent
	RelayedConnectionsOpened int64         // cumulative relayed connections the user opened
	Throttled                time.Duration // time the user's sides waited for bandwidth
	Since                    time.Time     // when the relay began counting the user; zero while it has not
	Quota                    int64         // payload bytes the user may send in one quota period; 0 without a quota
	QuotaUsed                int64         // payload bytes the user sent in the current quota period
	QuotaResetsAt            time.Time     // when the user's current quota period ends; zero without a quota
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
	// RelayRunning means a status record describes the running relay and it
	// serves.
	RelayRunning
	// RelayHolding means a status record describes the running relay but its
	// listen is empty: the relay holds, runs and serves nothing.
	RelayHolding
	// RelayRecordUnreadable means the service manager runs the relay, no record
	// describes it, and a record exists but its reader refused it.
	RelayRecordUnreadable
)

// RelayView is what DescribeRelay reports about the relay service at one level.
type RelayView struct {
	Condition RelayCondition // the state of the slot
	PID       int            // RelayStarting, RelayRunning, RelayHolding and RelayRecordUnreadable: the main process id
	Record    RelayStatus    // RelayRunning and RelayHolding only
	Stale     bool           // RelayRunning and RelayHolding: Record.UpdatedAt more than 30 seconds before Options.Now()
	ReadError error          // RelayRecordUnreadable only: the reader's error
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

	sources, err := relayStatusSources(opts)
	if err != nil {
		return RelayView{}, fmt.Errorf("cannot show the relay service status: %w", err)
	}
	view := RelayView{Condition: RelayStarting, PID: pid}
	var readErr error
	for _, source := range sources {
		record, err := source.read(source.file)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) && readErr == nil {
				readErr = err
			}
			continue
		}
		if !relayRecordDescribes(record, pid) {
			continue
		}
		if record.Listen == "" {
			view.Condition = RelayHolding
		} else {
			view.Condition = RelayRunning
		}
		view.Record = record
		view.Stale = record.UpdatedAt.Before(nowOf(opts).Add(-relayStaleAfter))
		return view, nil
	}
	if readErr != nil {
		view.Condition = RelayRecordUnreadable
		view.ReadError = readErr
	}
	return view, nil
}
