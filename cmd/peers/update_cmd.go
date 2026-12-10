package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/update"
)

// The update procedure restores the definitions through this interface.
var _ update.SavedDefinitions = service.Saved{}

// These are test seams for the parts of the update command that reach the
// operating system.
var (
	updateExecutable   = os.Executable
	updateEvalSymlinks = filepath.EvalSymlinks
	//netdial:allow the update command's HTTP client stays outside netdial, as the clients of updates and the release check do
	updateNewClient              = func() *http.Client { return &http.Client{Transport: http.DefaultTransport} }
	updateGOOS                   = runtime.GOOS
	updateGOARCH                 = runtime.GOARCH
	updateSystemOptions          = func() (service.Options, error) { return service.DefaultOptions(service.LevelSystem) }
	updateRelayOptions           = relayServiceOptions
	updateProbeStatus            = termcmd.ProbeStatusNoHello
	updateServiceMainPID         = service.MainPID
	updateServiceRestartNoWait   = service.RestartNoWait
	updateServiceRestartPossible = service.RestartPossible
	updateNotifySignals          = func(c chan<- os.Signal, sigs ...os.Signal) {
		signal.Notify(c, sigs...)
	}
	updateStopSignals                = signal.Stop
	updateFindRemovedPathDefinitions = service.FindRemovedPathDefinitions
)

// errBrokerNotAnswering marks a probe that no Broker of the level answered, or
// that the process which answered is not the one the service manager runs.
var errBrokerNotAnswering = errors.New("the Broker did not answer from its service process")

func newUpdateCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "update",
		Short:   "Install the latest release of peers",
		GroupID: groupInstall,
		Args:    noPositionalArgs,
	}
	yes := addYesFlag(cmd)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		return a.updateCmd(cmd.Context(), *yes)
	}
	return cmd
}

func (a *app) updateCmd(ctx context.Context, yes bool) error {
	level := service.LevelOf(a.deps.euid())
	target, err := updateTarget()
	if err != nil {
		return err
	}
	opts, err := service.DefaultOptions(level)
	if err != nil {
		return err
	}
	// The service manager commands the procedure runs after the replacement
	// belong to a process group of their own, so an interrupt or hangup from
	// the terminal reaches only peers update.
	opts.Run = runInOwnProcessGroup
	relayOpts, err := updateRelayOptions(level)
	if err != nil {
		return err
	}
	relayOpts.Run = runInOwnProcessGroup

	var removedPathServices func(context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem)
	if level == service.LevelSystem {
		removedPathServices = func(ctx context.Context) ([]service.RemovedPathDefinition, []service.RemovedPathProblem) {
			return updateFindRemovedPathDefinitions(ctx, opts, target)
		}
	}

	signals := make(chan os.Signal, 1)
	updateNotifySignals(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer updateStopSignals(signals)

	outcome, err := a.deps.updateRun(ctx, update.RunOptions{
		Level:   level,
		Version: strings.TrimPrefix(a.version, "v"),
		Target:  target,
		Confirm: func(question string) (bool, error) {
			return a.confirm(question, yes)
		},
		Stdout:         a.stdout,
		Stderr:         a.stderr,
		API:            a.deps.updateAPIBase(),
		Client:         updateNewClient(),
		GOOS:           updateGOOS,
		GOARCH:         updateGOARCH,
		Signals:        signals,
		Services:       []update.ServiceOps{brokerServiceOps(opts), relayServiceOps(relayOpts)},
		SystemBinaries: systemServiceBinaries,
		SaveDefinitions: func() (update.SavedDefinitions, error) {
			saved, err := service.SaveDefinitions(opts)
			if err != nil {
				return nil, err
			}
			return saved, nil
		},
		DefinitionsLoaded:   definitionsLoaded(opts),
		RemovedPathServices: removedPathServices,
	})
	if err != nil {
		return err
	}
	if outcome.Degraded {
		a.printServiceDegraded(level)
		return commandResult(exitServiceDegraded)
	}
	return nil
}

// brokerServiceOps is the update procedure's handle on the Broker service of
// opts' level.
func brokerServiceOps(opts service.Options) update.ServiceOps {
	return update.ServiceOps{
		Kind:      "Broker",
		Installed: func() (bool, error) { return service.Installed(opts) },
		Binary:    func() (string, bool, error) { return service.ServiceBinary(opts) },
		MainPID:   func() (int, bool) { return updateServiceMainPID(opts) },
		Restart: func() error {
			_, err := updateServiceRestartNoWait(opts)
			return err
		},
		Probe:           brokerProbe(opts),
		RestartPossible: func() error { return updateServiceRestartPossible(opts) },
	}
}

// brokerProbe reports the Broker's version through the level's local socket. It
// accepts the answer only when the same positive process id answers before and
// after the status read, so a Broker the service manager did not start is not
// taken for the service's process.
func brokerProbe(opts service.Options) func(context.Context) (update.Report, error) {
	socket := service.LocalSocketPath(opts)
	return func(context.Context) (update.Report, error) {
		before, answering := opts.Probe(socket)
		if !answering || before <= 0 {
			return update.Report{}, errBrokerNotAnswering
		}
		status, err := updateProbeStatus(socket)
		if err != nil {
			return update.Report{}, err
		}
		after, answering := opts.Probe(socket)
		if !answering || after <= 0 || after != before {
			return update.Report{}, errBrokerNotAnswering
		}
		return update.Report{PID: after, Version: status.CurrentVersion, Degraded: status.Degraded}, nil
	}
}

// relayServiceOps is the update procedure's handle on the relay service of
// opts' level; its probe reads the relay status record.
func relayServiceOps(opts service.Options) update.ServiceOps {
	return update.ServiceOps{
		Kind:      "relay",
		Installed: func() (bool, error) { return service.Installed(opts) },
		Binary:    func() (string, bool, error) { return service.ServiceBinary(opts) },
		MainPID:   func() (int, bool) { return updateServiceMainPID(opts) },
		Restart: func() error {
			_, err := updateServiceRestartNoWait(opts)
			return err
		},
		RestartPossible: func() error { return updateServiceRestartPossible(opts) },
		Probe: func(context.Context) (update.Report, error) {
			report, err := service.ReadRelayReport(opts)
			if err != nil {
				return update.Report{}, err
			}
			return update.Report{PID: report.PID, Version: report.Version}, nil
		},
	}
}

// systemServiceBinaries reports the binaries the system-level definitions
// start, with symbolic links resolved. A definition whose binary cannot be
// resolved starts no file that is running, so it reports none.
func systemServiceBinaries() ([]string, error) {
	brokerOpts, err := updateSystemOptions()
	if err != nil {
		return nil, err
	}
	relayOpts, err := updateRelayOptions(service.LevelSystem)
	if err != nil {
		return nil, err
	}
	var binaries []string
	for _, opts := range []service.Options{brokerOpts, relayOpts} {
		binary, ok, err := service.ServiceBinary(opts)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		resolved, err := updateEvalSymlinks(binary)
		if err != nil {
			continue
		}
		binaries = append(binaries, resolved)
	}
	return binaries, nil
}

// definitionsLoaded returns the Linux loaded check for opts' level, and nil on
// other platforms.
func definitionsLoaded(opts service.Options) func() error {
	if opts.GOOS != "linux" {
		return nil
	}
	return func() error { return service.DefinitionsLoaded(opts) }
}

// runInOwnProcessGroup starts one service manager command in a process group of
// its own, so a signal to the update's group cannot reach it.
func runInOwnProcessGroup(name string, args ...string) ([]byte, error) {
	cmd := exec.Command(name, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd.CombinedOutput()
}

func updateTarget() (string, error) {
	exe, err := updateExecutable()
	if err != nil {
		return "", fmt.Errorf("cannot locate the executable: %w", err)
	}
	real, err := updateEvalSymlinks(exe)
	if err != nil {
		return "", fmt.Errorf("cannot resolve the executable %q: %w", exe, err)
	}
	return real, nil
}

// isTerminal is a variable so a test can answer a confirmation question without
// a pseudo-terminal.
var isTerminal = func(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	return term.IsTerminal(int(f.Fd()))
}

// readAnswer reads one line from r; end of input before a newline still counts
// as the answer, not an error.
func readAnswer(r io.Reader) (string, error) {
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

func isYes(answer string) bool {
	return strings.EqualFold(answer, "y") || strings.EqualFold(answer, "yes")
}
