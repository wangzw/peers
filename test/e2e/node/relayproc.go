package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/progname"
)

// defaultRelayBound is the readiness bound used when the caller passes 0: the
// twenty seconds design-service gives the relay service to bind its listener.
const defaultRelayBound = 20 * time.Second

// relayStderrPrefix copies the startup-failure line prefix the peers-relay tree
// writes; a product wording change must update this constant.
const relayStderrPrefix = "peers-relay run: "

// RelayProcSpec describes one product relay process to start.
type RelayProcSpec struct {
	// Path is the peers binary.
	Path string
	// Args follow the run words on the command line.
	Args []string
	// Release names the peers release Path runs. An empty release means the
	// working tree; a release before the program names takes the old service
	// run --relay words.
	Release string
	// Env is the complete environment, normally built by BaseEnv.Build.
	Env []string
	// LogPath receives standard output and standard error, appended.
	LogPath string
	// StatusFile is the status record whose pid proves the relay is ready. A
	// relay that holds, which has no relay.address and so opens no listener,
	// writes the record without a listen field and is ready too; the record's
	// listen field tells holding and serving apart. It is required.
	StatusFile string
}

// RelayProcStart reports how StartRelayProc ended.
type RelayProcStart struct {
	// Running reports whether the relay wrote a status record naming its own
	// pid before the bound expired. A holding relay counts as running: it
	// writes the record without opening a listener.
	Running bool
	// PID is the relay process ID.
	PID int
	// ExitCode is the exit code of a relay that exited before becoming ready.
	ExitCode int
	// StderrLast is the last relay failure line from its log, without the
	// prefix.
	StderrLast string
}

// StartRelayProc starts the product relay and waits, until bound expires, for
// either the process to exit or its status record to name its pid. The process
// runs in its own session, so signals sent to the node agent do not reach it.
//
// A relay that exits before becoming ready is not an error: the returned
// RelayProcStart carries its exit code and the last failure line. An error is
// returned only when the process could not be started or the bound expired, in
// which case the process is killed.
func StartRelayProc(ctx context.Context, spec RelayProcSpec, bound time.Duration) (*BrokerProc, RelayProcStart, error) {
	if bound <= 0 {
		bound = defaultRelayBound
	}
	if spec.StatusFile == "" {
		return nil, RelayProcStart{}, errors.New("node: a relay process needs a status file")
	}

	logFile, err := os.OpenFile(spec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, RelayProcStart{}, fmt.Errorf("node: opening relay log %s: %w", spec.LogPath, err)
	}

	prog := progname.Relay
	if beforeProgramNames(spec.Release) {
		prog = progname.Client
	}
	cmd := progname.Command(context.Background(), spec.Path, prog, append(RelayRunArgs(spec.Release), spec.Args...)...)
	cmd.Env = spec.Env
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	setDeathSignal(cmd.SysProcAttr)

	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, RelayProcStart{}, fmt.Errorf("node: starting relay %s: %w", spec.Path, err)
	}
	_ = logFile.Close()

	proc := newBrokerProc(cmd, spec.LogPath)

	deadline := time.Now().Add(bound)
	ticker := time.NewTicker(brokerProbeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-proc.done:
			return proc, RelayProcStart{
				Running:    false,
				PID:        proc.pid,
				ExitCode:   proc.exitCode(),
				StderrLast: lastStderr(proc.logPath, relayStderrPrefix),
			}, nil
		case <-ticker.C:
			if relayStatusPID(spec.StatusFile) == proc.pid {
				return proc, RelayProcStart{Running: true, PID: proc.pid}, nil
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				return nil, RelayProcStart{PID: proc.pid}, relayProcAbandon(proc, bound)
			}
		case <-ctx.Done():
			return nil, RelayProcStart{PID: proc.pid}, relayProcAbandon(proc, bound)
		}
	}
}

// relayProcAbandon kills a relay that did not become ready and reports the
// failure.
func relayProcAbandon(proc *BrokerProc, bound time.Duration) error {
	// Go through the lifecycle guard: a relay reaped between the timeout and
	// here must not be signalled through a pid that may already be reused.
	_ = proc.SendSignal(syscall.SIGKILL)
	select {
	case <-proc.done:
	case <-time.After(brokerKillWait):
	}
	return fmt.Errorf("node: relay process %d did not become ready within %s", proc.pid, bound)
}

// relayStatusPID returns the pid the status record names, or 0 when the file
// is absent, does not decode or names no pid.
func relayStatusPID(path string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	var record struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return 0
	}
	return record.PID
}

// exited reports whether the process has already been waited for.
func (b *BrokerProc) exited() bool {
	select {
	case <-b.done:
		return true
	default:
		return false
	}
}

// AgentRelayProcSpec describes a product relay process to start through the
// node agent.
type AgentRelayProcSpec struct {
	// Args follow the run words on the command line.
	Args []string
	// Env adds variables to the relay environment, on top of the BaseEnv.
	Env map[string]string
	// StatusFile is the status record whose pid proves the relay is ready.
	StatusFile string
	// Bound is how long to wait for readiness; 0 uses defaultRelayBound.
	Bound time.Duration
}

// StartRelayProc starts the product relay process and waits for its status
// record. Starting while another relay process still runs fails. When the bound
// expires, the returned result names the killed process's pid and the error
// reports the timeout.
func (a *Agent) StartRelayProc(spec AgentRelayProcSpec) (RelayProcStart, error) {
	var result RelayProcStart
	err := Guard(func() { a.startRelayProc(&result, spec) })
	if err != nil {
		return result, err
	}
	return result, nil
}

func (a *Agent) startRelayProc(out *RelayProcStart, spec AgentRelayProcSpec) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		a.tb.Fatalf("node: the agent is closed")
	}
	if a.relayStarting || (a.relayProc != nil && !a.relayProc.exited()) {
		a.mu.Unlock()
		a.tb.Fatalf("node: a relay process is already running")
	}
	// Reserve the slot before starting: a concurrent start must find it taken
	// rather than start a second process.
	a.relayStarting = true
	a.relayProcSeq++
	n := a.relayProcSeq
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.relayStarting = false
		a.mu.Unlock()
	}()
	logPath := filepath.Join(a.logDir, fmt.Sprintf("relay-%d.log", n))

	relayEnv, perr := a.env.ProcessEnv(spec.Env)
	if perr != nil {
		a.tb.Fatalf("node: %v", perr)
	}
	proc, result, err := StartRelayProc(context.Background(), RelayProcSpec{
		Path:       a.binary,
		Args:       spec.Args,
		Release:    a.release,
		Env:        relayEnv,
		LogPath:    logPath,
		StatusFile: spec.StatusFile,
	}, spec.Bound)
	*out = result
	if err != nil {
		a.tb.Fatalf("%v", err)
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		// The agent closed while the relay was starting: the handle can no
		// longer be written back, so end the process here.
		_ = proc.SendSignal(syscall.SIGKILL)
		a.tb.Fatalf("node: the agent closed before the relay became ready")
	}
	a.relayProc = proc
	a.relayProcLog = logPath
	a.relayProcLogs = append(a.relayProcLogs, logPath)
	a.mu.Unlock()
}

// SignalRelayProc sends sig to the current relay process through its handle,
// which refuses a pid that has already been reaped.
func (a *Agent) SignalRelayProc(sig syscall.Signal) error {
	return Guard(func() {
		a.mu.Lock()
		proc := a.relayProc
		a.mu.Unlock()
		if proc == nil {
			a.tb.Fatalf("node: no relay process has been started")
		}
		if err := proc.SendSignal(sig); err != nil {
			a.tb.Fatalf("%v", err)
		}
	})
}

// WaitRelayProc waits up to bound for the current relay process to exit and
// returns its exit code. A non-positive bound uses defaultRelayBound.
func (a *Agent) WaitRelayProc(bound time.Duration) (int, error) {
	var code int
	err := Guard(func() {
		a.mu.Lock()
		proc := a.relayProc
		a.mu.Unlock()
		if proc == nil {
			a.tb.Fatalf("node: no relay process has been started")
		}
		if bound <= 0 {
			bound = defaultRelayBound
		}
		exitCode, err := proc.Wait(bound)
		if err != nil {
			a.tb.Fatalf("%v", err)
		}
		code = exitCode
	})
	if err != nil {
		return 0, err
	}
	return code, nil
}

// RelayProcLog returns the current relay log, or every relay log in start
// order when all is set.
func (a *Agent) RelayProcLog(all bool) ([]byte, error) {
	var data []byte
	err := Guard(func() { data = a.relayProcLogData(all) })
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (a *Agent) relayProcLogData(all bool) []byte {
	a.mu.Lock()
	paths := append([]string(nil), a.relayProcLogs...)
	current := a.relayProcLog
	a.mu.Unlock()
	if !all {
		paths = nil
		if current != "" {
			paths = []string{current}
		}
	}
	var out []byte
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			a.tb.Fatalf("node: reading relay log %s: %v", path, err)
		}
		out = append(out, data...)
	}
	return out
}
