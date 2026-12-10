package main

import (
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/pkg/peers/localclient"
)

// parseAuditLimit parses in base 10 because pflag's Uint64 would read a leading
// zero as an octal prefix.
func parseAuditLimit(value string) (uint64, error) {
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, err
	}
	if parsed > math.MaxUint32 {
		return 0, fmt.Errorf("--limit must be at most %d", uint64(math.MaxUint32))
	}
	return parsed, nil
}

func (a *app) serviceStatusBrokerCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show the status of the selected Broker",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := a.deps.runStatus(cmd.Context(), a.stdout, asJSON); err != nil {
				// The status already names the cause and the repair, so a
				// diagnostics-only Broker fails without repeating them.
				if errors.Is(err, termcmd.ErrDiagnosticsOnly) {
					return commandResult(exitFailure)
				}
				var denied *localclient.NoPermissionError
				if errors.As(err, &denied) {
					return a.reportBrokerNoPermission(denied, asJSON)
				}
				if errors.Is(err, localclient.ErrNoBroker) {
					return a.reportBrokerServices(asJSON)
				}
				return err
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	return cmd
}

func (a *app) serviceStatusRelayCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show the status of the relay service",
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return a.relayServiceStatus(asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	return cmd
}

// brokerStatusDocument is the document peers-broker status --json writes while
// no Broker answered: the service, the level the text names and the state.
type brokerStatusDocument struct {
	Format  int    `json:"format"`
	Service string `json:"service"`
	Level   string `json:"level"`
	State   string `json:"state"`
}

// Broker service states a document reports while no Broker answered.
const (
	brokerStateNotRunning   = "not_running"
	brokerStateNotInstalled = "not_installed"
	brokerStateNoPermission = "no_permission"
	brokerStatusFormat      = 1
	brokerStatusServiceName = "broker"
)

// writeBrokerStatusDocument writes the document for a status that ends without
// an answering Broker.
func writeBrokerStatusDocument(w io.Writer, level service.Level, state string) error {
	return termcmd.WriteJSON(w, brokerStatusDocument{
		Format:  brokerStatusFormat,
		Service: brokerStatusServiceName,
		Level:   level.String(),
		State:   state,
	})
}

// reportBrokerNoPermission writes the denial on the Broker's socket and returns
// the failure the status command ends with. It reports only the denial, never
// whether the Broker runs, which this account cannot observe.
func (a *app) reportBrokerNoPermission(denied *localclient.NoPermissionError, asJSON bool) error {
	level := service.LevelSystem
	if denied.Kind != localclient.KindSystem {
		level = service.LevelUser
	}
	if asJSON {
		if err := writeBrokerStatusDocument(a.stdout, level, brokerStateNoPermission); err != nil {
			return err
		}
		return commandResult(exitFailure)
	}
	_, _ = fmt.Fprintf(a.stdout, "Broker service, %s level\n", level)
	_, _ = fmt.Fprintf(a.stdout, "  state:        %s\n", denied)
	return commandResult(exitFailure)
}

// reportBrokerServices writes the installed Broker services this account can
// start and returns the failure a status without a running Broker ends with.
func (a *app) reportBrokerServices(asJSON bool) error {
	level := service.LevelOf(a.deps.euid())
	if level == service.LevelUser {
		installed, err := a.deps.serviceInstalled(level)
		if err != nil {
			return err
		}
		if installed {
			if asJSON {
				return a.reportBrokerState(level, brokerStateNotRunning)
			}
			_, _ = fmt.Fprintf(a.stdout, "Broker service, %s level\n", level)
			_, _ = fmt.Fprint(a.stdout, "  state:        installed, not running; start it with peers-broker start\n")
			return commandResult(exitFailure)
		}
	}
	installed, err := a.deps.serviceInstalled(service.LevelSystem)
	if err != nil {
		return err
	}
	if installed {
		if asJSON {
			return a.reportBrokerState(service.LevelSystem, brokerStateNotRunning)
		}
		_, _ = fmt.Fprintf(a.stdout, "Broker service, %s level\n", service.LevelSystem)
		_, _ = fmt.Fprint(a.stdout, "  state:        installed, not running; start it with sudo peers-broker start\n")
		return commandResult(exitFailure)
	}
	if asJSON {
		return a.reportBrokerState(level, brokerStateNotInstalled)
	}
	if level == service.LevelSystem {
		_, _ = fmt.Fprint(a.stdout, "No Broker service is installed at the system level; install one with peers-broker install.\n")
	} else {
		_, _ = fmt.Fprint(a.stdout, "No Broker service is installed at the user or system level; install one with peers-broker install.\n")
	}
	return commandResult(exitFailure)
}

// reportBrokerState writes the document of a status without an answering Broker
// and returns the failure the command ends with.
func (a *app) reportBrokerState(level service.Level, state string) error {
	if err := writeBrokerStatusDocument(a.stdout, level, state); err != nil {
		return err
	}
	return commandResult(exitFailure)
}

func (a *app) serviceAuditCommand() *cobra.Command {
	var limitText string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Read the audit log from the selected Broker",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			limit, err := parseAuditLimit(limitText)
			if err != nil {
				return usageError(err)
			}
			return a.deps.runAudit(cmd.Context(), a.stdout, uint32(limit), asJSON)
		},
	}
	cmd.Flags().StringVar(&limitText, "limit", "0", "maximum number of events to read; 0 means all")
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	return cmd
}
