package main

import (
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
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

func (a *app) serviceStatusCommand() *cobra.Command {
	var relay bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show the status of the selected Broker",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if relay {
				return a.relayServiceStatus()
			}
			if err := a.deps.runStatus(cmd.Context(), a.stdout); err != nil {
				// The status already names the cause and the repair, so a
				// diagnostics-only Broker fails without repeating them.
				if errors.Is(err, termcmd.ErrDiagnosticsOnly) {
					return commandResult(exitFailure)
				}
				var denied *localclient.NoPermissionError
				if errors.As(err, &denied) {
					return a.reportBrokerNoPermission(denied)
				}
				if errors.Is(err, localclient.ErrNoBroker) {
					return a.reportBrokerServices()
				}
				return err
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&relay, "relay", false, "show the relay service of the caller's level instead of the Broker")
	return cmd
}

// reportBrokerNoPermission writes the denial on the Broker's socket and returns
// the failure the status command ends with. It reports only the denial, never
// whether the Broker runs, which this account cannot observe.
func (a *app) reportBrokerNoPermission(denied *localclient.NoPermissionError) error {
	level := service.LevelSystem
	if denied.Kind != localclient.KindSystem {
		level = service.LevelUser
	}
	_, _ = fmt.Fprintf(a.stdout, "Broker service, %s level\n", level)
	_, _ = fmt.Fprintf(a.stdout, "  state:        %s\n", denied)
	return commandResult(exitFailure)
}

// reportBrokerServices writes the installed Broker services this account can
// start and returns the failure a status without a running Broker ends with.
func (a *app) reportBrokerServices() error {
	level := service.LevelOf(a.deps.euid())
	if level == service.LevelUser {
		installed, err := a.deps.serviceInstalled(level)
		if err != nil {
			return err
		}
		if installed {
			_, _ = fmt.Fprintf(a.stdout, "Broker service, %s level\n", level)
			_, _ = fmt.Fprint(a.stdout, "  state:        installed, not running; start it with peers service start\n")
			return commandResult(exitFailure)
		}
	}
	installed, err := a.deps.serviceInstalled(service.LevelSystem)
	if err != nil {
		return err
	}
	if installed {
		_, _ = fmt.Fprintf(a.stdout, "Broker service, %s level\n", service.LevelSystem)
		_, _ = fmt.Fprint(a.stdout, "  state:        installed, not running; start it with sudo peers service start\n")
		return commandResult(exitFailure)
	}
	if level == service.LevelSystem {
		_, _ = fmt.Fprint(a.stdout, "No Broker service is installed at the system level; install one with peers service install.\n")
	} else {
		_, _ = fmt.Fprint(a.stdout, "No Broker service is installed at the user or system level; install one with peers service install.\n")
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
