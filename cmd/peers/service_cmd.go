package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
)

// These are test seams replacing the installation steps; the level comes from
// deps.euid through service.LevelOf.
var (
	defaultOptionsFn = service.DefaultOptions
	installFn        = service.Install
	uninstallFn      = service.Uninstall
	startFn          = service.Start
	stopFn           = service.Stop
	restartFn        = service.Restart
	installedFn      = service.Installed
	probeDegradedFn  = termcmd.ProbeDegraded
)

// statusProbeFor returns the Status probe the service commands give the
// Broker's readiness probe: the Broker's degraded status read over its local
// socket at the level opts selects, converted to the service package's degraded
// state.
func statusProbeFor(opts service.Options) func(socketPath string) (service.DegradedState, bool, error) {
	return func(socketPath string) (service.DegradedState, bool, error) {
		status, degraded, err := probeDegradedFn(socketPath, opts.Level == service.LevelSystem)
		return service.DegradedState{
			Level:  service.DegradedLevel(status.Level),
			Step:   status.Step,
			Reason: status.Reason,
			Fix:    status.Fix,
		}, degraded, err
	}
}

func (a *app) serviceCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "service",
		Short:   "Run and manage the local Broker service",
		Long:    "service runs the local Broker in the foreground and installs, controls and inspects its service.",
		GroupID: groupLocal,
	}
	cmd.AddCommand(
		a.serviceRunCommand(),
		a.serviceInstallCommand(),
		a.serviceRemoveCommand(),
		a.serviceControlCommand("start", "Start the local Broker service"),
		a.serviceControlCommand("stop", "Stop the local Broker service"),
		a.serviceControlCommand("restart", "Restart the local Broker service"),
		a.serviceStatusCommand(),
		a.serviceOnlineCommand(),
		a.serviceOfflineCommand(),
		a.serviceAuditCommand(),
	)
	return cmd
}

func (a *app) serviceInstallCommand() *cobra.Command {
	var adminGroup string
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Install the local Broker service",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			level := service.LevelOf(a.deps.euid())
			// Checked before the name and before any installation step, so a
			// group option given outside root never reaches the service package.
			if cmd.Flags().Changed("admin-group") && level != service.LevelSystem {
				return usageErrorf("--admin-group applies only to the system-level Broker service; run the command with sudo")
			}
			if !service.ValidAdminGroupName(adminGroup) {
				return usageErrorf("invalid --admin-group %q: a group name must start with a lowercase letter or underscore and contain only lowercase letters, digits, underscores and hyphens", adminGroup)
			}

			opts, err := defaultOptionsFn(level)
			if err != nil {
				return err
			}
			opts.Ready = service.BrokerReady(opts, statusProbeFor(opts))
			// Only an explicit --admin-group reaches the installation, so a group
			// the administrator accepted can be told from the default.
			if cmd.Flags().Changed("admin-group") {
				opts.AdminGroup = adminGroup
			}
			result, err := installFn(opts)
			if err != nil {
				var degraded *service.DegradedError
				if errors.As(err, &degraded) {
					a.printInstalled(result, level)
					a.printServiceDegraded(level)
					return commandResult(exitServiceDegraded)
				}
				return err
			}
			a.printInstalled(result, level)
			return nil
		},
	}
	cmd.Flags().StringVar(&adminGroup, "admin-group", service.DefaultAdminGroup, "group that administers a system Broker")
	return cmd
}

func (a *app) serviceRemoveCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "remove",
		Short: "Remove the local Broker service",
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			level := service.LevelOf(a.deps.euid())
			opts, err := defaultOptionsFn(level)
			if err != nil {
				return err
			}
			if level == service.LevelUser {
				if err := a.refuseUserRemoveWithSystemService(opts); err != nil {
					return err
				}
			}
			result, err := uninstallFn(opts)
			if err != nil {
				return err
			}
			a.printServiceRemoval(result, opts)
			return nil
		},
	}
	return cmd
}

func (a *app) refuseUserRemoveWithSystemService(opts service.Options) error {
	installed, err := installedFn(opts)
	if err != nil {
		return err
	}
	if installed {
		return nil
	}
	systemOpts := opts
	systemOpts.Level = service.LevelSystem
	if systemInstalled, err := installedFn(systemOpts); err == nil && systemInstalled {
		return &service.NotInstalledError{Command: "remove", Level: service.LevelUser, AtSystemLevel: true}
	}
	return nil
}

func (a *app) serviceControlCommand(name, short string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   name,
		Short: short,
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			level := service.LevelOf(a.deps.euid())
			opts, err := defaultOptionsFn(level)
			if err != nil {
				return err
			}
			opts.Ready = service.BrokerReady(opts, statusProbeFor(opts))

			var operation func(service.Options) (service.Result, error)
			switch name {
			case "start":
				operation = startFn
			case "stop":
				operation = stopFn
			case "restart":
				operation = restartFn
			}
			_, err = operation(opts)
			if err == nil {
				a.printServiceAction(name, level)
				return nil
			}

			var degraded *service.DegradedError
			if errors.As(err, &degraded) {
				a.printServiceAction(name, level)
				a.printServiceDegraded(level)
				return commandResult(exitServiceDegraded)
			}
			return err
		},
	}
	return cmd
}

func (a *app) printServiceAction(command string, level service.Level) {
	past := map[string]string{"start": "started", "stop": "stopped", "restart": "restarted"}[command]
	_, _ = fmt.Fprintf(a.stdout, "The %s-level Broker service has %s.\n", level, past)
}

func (a *app) printInstalled(result service.Result, level service.Level) {
	start, sudo := "login", ""
	if level == service.LevelSystem {
		start, sudo = "boot", "sudo "
	}
	_, _ = fmt.Fprintf(a.stdout, "peers %s Broker service installed (%s level, starts at %s)\n", a.version, level, start)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s\n", "binary:", result.Binary)
	configState := "kept"
	if result.ConfigNew {
		configState = "generated"
	}
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s (%s)\n", "config:", result.ConfigPath, configState)
	if level == service.LevelSystem && result.AdminGroup != "" {
		_, _ = fmt.Fprintf(a.stdout, "  %-13s%s (%s)\n", "admin group:", result.AdminGroup, adminGroupState(result))
	}
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s\n", "run log:", result.RunLog)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s\n", "audit log:", result.AuditLog)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service start\n", "start:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service stop\n", "stop:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service restart\n", "restart:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers uninstall\n", "uninstall:", sudo)
	if !result.ConfigNew && result.AdminGroup != "" {
		_, _ = fmt.Fprintf(a.stdout, "To delegate administration, run: chgrp %s %s && chmod 0660 %s\n",
			result.AdminGroup, result.ConfigPath, result.ConfigPath)
	}
}

func adminGroupState(result service.Result) string {
	switch {
	case result.AdminGroupCreated:
		return "created"
	case !result.AdminGroupMembersQueried:
		return "existing"
	case len(result.AdminGroupMembers) > 0:
		return "existing, members: " + strings.Join(result.AdminGroupMembers, ", ")
	default:
		return "existing, no members listed"
	}
}

func (a *app) printServiceDegraded(level service.Level) {
	sudo := ""
	if level == service.LevelSystem {
		sudo = "sudo "
	}
	_, _ = fmt.Fprintf(a.stderr, "The Broker is running degraded; run %speers service status to see why and how to fix it.\n", sudo)
}

func (a *app) printServiceRemoval(result service.Result, opts service.Options) {
	if !result.Removed {
		_, _ = fmt.Fprintf(a.stdout, "No Broker service is installed at the %s level; nothing was removed.\n", opts.Level)
		return
	}
	name := service.UnitName
	if opts.GOOS == "darwin" {
		name = service.Label
	}
	_, _ = fmt.Fprintf(a.stdout, "Removed the %s-level Broker service (%s).\n", opts.Level, name)
}
