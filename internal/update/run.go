package update

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/wangzw/peers/internal/service"
)

// RunOptions describes one run of the update procedure for the caller's level.
type RunOptions struct {
	Level   service.Level // the service level the update acts on
	Version string        // the version this binary runs, without the v prefix
	Target  string        // the running executable, symbolic links resolved
	// Confirm asks the question and reports the user's answer; it writes to
	// standard error. A false answer or an error cancels the update before
	// anything changes.
	Confirm func(question string) (bool, error)
	// Stdout and Stderr receive the procedure's output and warnings.
	Stdout, Stderr io.Writer
	API            string       // the GitHub API base URL; empty means APIBase()
	Client         *http.Client // the HTTP client; nil means http.DefaultClient
	GOOS, GOARCH   string       // the target platform; both required
	// LockPath is the lock that admits one update per level at a time. Empty
	// means update.lock in config.RuntimeDir(os.Geteuid()), which Run creates
	// with config.CheckRuntimeDir() first.
	LockPath string
	// Wait bounds the wait for each restarted service to report the new
	// version. Zero means 60 seconds, or PEERS_TEST_UPDATE_WAIT in a
	// peers_testenv build.
	Wait time.Duration
	// Signals carries SIGINT, SIGTERM and SIGHUP; nil watches none.
	Signals <-chan os.Signal
	// Services holds the kinds at the level, in restart order; this release
	// has the Broker service only.
	Services []ServiceOps
	// SystemBinaries reports the binaries the installed system-level
	// definitions start, with symbolic links resolved; Run asks it only at the
	// user level.
	SystemBinaries func() ([]string, error)
	// SaveDefinitions saves the definitions of the level so a failed update can
	// restore them.
	SaveDefinitions func() (SavedDefinitions, error)
	// DefinitionsLoaded checks that the service manager loaded the rewritten
	// definitions; nil off Linux.
	DefinitionsLoaded func() error
}

// ServiceOps is the update procedure's handle on one service kind at the
// caller's level.
type ServiceOps struct {
	Kind      string                                    // the <kind> of every output line: "Broker"
	Installed func() (bool, error)                      // whether the service is installed
	Binary    func() (path string, ok bool, err error)  // the binary the definition starts, with symlinks resolved
	MainPID   func() (pid int, running bool)            // the service manager's main process id and whether it runs
	Restart   func() error                              // issues the restart only
	Probe     func(ctx context.Context) (Report, error) // the service's report; an error means nothing answered yet
}

// Report is a service's answer to a version probe.
type Report struct {
	PID      int    // the process that answered
	Version  string // the version reported, without the v prefix
	Degraded bool   // the Broker runs degraded
}

// SavedDefinitions is the saved definitions of one level that a failed update
// restores.
type SavedDefinitions interface{ Restore() error }

// Outcome is what a successful Run reports.
type Outcome struct {
	Degraded bool // updated, and a restarted Broker runs degraded
}

// Run performs the whole update of o.Level in this process. A nil error means
// the update succeeded, with Outcome describing the restarted services; any
// other error names the failure and, after the replacement, the result of the
// rollback.
func Run(ctx context.Context, o RunOptions) (Outcome, error) {
	return Outcome{}, errors.New("the update procedure is not implemented yet")
}
