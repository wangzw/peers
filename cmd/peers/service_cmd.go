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

func brokerServiceOptions(level service.Level) (service.Options, error) {
	opts, err := defaultOptionsFn(level)
	if err != nil {
		return service.Options{}, err
	}
	opts.Ready = service.BrokerReady(opts, statusProbeFor(opts))
	return opts, nil
}

// relayServiceOptions builds the relay's options at level with the relay
// module bound.
func relayServiceOptions(level service.Level) (service.Options, error) {
	opts, err := defaultOptionsFn(level)
	if err != nil {
		return service.Options{}, err
	}
	home, err := relayHome(opts.EUID)
	if err != nil {
		return service.Options{}, err
	}
	opts.Kind = service.KindRelay
	opts.Relay = bindRelayHooks(opts.Relay, home)
	opts.Ready = service.RelayReady(opts)
	return opts, nil
}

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

// installOptions builds the options the installation of kind runs with: the
// Broker's include its readiness probe, the relay's bind the relay module.
func installOptions(kind service.Kind, level service.Level) (service.Options, error) {
	if kind == service.KindRelay {
		return relayServiceOptions(level)
	}
	return brokerServiceOptions(level)
}

// removeOptions builds the options the removal of kind runs with. The Broker's
// need no readiness probe.
func removeOptions(kind service.Kind, level service.Level) (service.Options, error) {
	if kind == service.KindRelay {
		return relayServiceOptions(level)
	}
	return defaultOptionsFn(level)
}

func (a *app) serviceInstallCommand(kind service.Kind) *cobra.Command {
	var adminGroup string
	short := "Install the local Broker service"
	if kind == service.KindRelay {
		short = "Install the relay service"
	}
	cmd := &cobra.Command{
		Use:   "install",
		Short: short,
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			level := service.LevelOf(a.deps.euid())
			if kind == service.KindBroker && cmd.Flags().Changed("admin-group") && level != service.LevelSystem {
				return usageErrorf("--admin-group applies only to the system-level Broker service; run the command with sudo")
			}
			if kind == service.KindBroker && !service.ValidAdminGroupName(adminGroup) {
				return usageErrorf("invalid --admin-group %q: a group name must start with a lowercase letter or underscore and contain only lowercase letters, digits, underscores and hyphens", adminGroup)
			}

			opts, err := installOptions(kind, level)
			if err != nil {
				return err
			}
			// Only an explicit --admin-group reaches the installation, so a group
			// the administrator accepted can be told from the default.
			if kind == service.KindBroker && cmd.Flags().Changed("admin-group") {
				opts.AdminGroup = adminGroup
			}
			result, err := installFn(opts)
			if err != nil {
				var degraded *service.DegradedError
				if opts.Kind == service.KindBroker && errors.As(err, &degraded) {
					a.printInstalled(result, opts)
					a.printServiceDegraded(level)
					return commandResult(exitServiceDegraded)
				}
				return err
			}
			a.printInstalled(result, opts)
			return nil
		},
	}
	if kind == service.KindBroker {
		cmd.Flags().StringVar(&adminGroup, "admin-group", service.DefaultAdminGroup, "group that administers a system Broker")
	}
	return cmd
}

func (a *app) serviceRemoveCommand(kind service.Kind) *cobra.Command {
	short := "Remove the local Broker service"
	if kind == service.KindRelay {
		short = "Remove the relay service"
	}
	return &cobra.Command{
		Use:   "remove",
		Short: short,
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			level := service.LevelOf(a.deps.euid())
			opts, err := removeOptions(kind, level)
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
		return &service.NotInstalledError{Command: "remove", Kind: opts.Kind, Level: service.LevelUser, AtSystemLevel: true}
	}
	return nil
}

func (a *app) serviceControlCommand(kind service.Kind, name, short string) *cobra.Command {
	return &cobra.Command{
		Use:   name,
		Short: short,
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			level := service.LevelOf(a.deps.euid())
			opts, err := installOptions(kind, level)
			if err != nil {
				return err
			}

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
				a.printServiceAction(name, opts)
				return nil
			}

			var degraded *service.DegradedError
			if opts.Kind == service.KindBroker && errors.As(err, &degraded) {
				a.printServiceAction(name, opts)
				a.printServiceDegraded(level)
				return commandResult(exitServiceDegraded)
			}
			return err
		},
	}
}

func (a *app) printServiceAction(command string, opts service.Options) {
	past := map[string]string{"start": "started", "stop": "stopped", "restart": "restarted"}[command]
	_, _ = fmt.Fprintf(a.stdout, "The %s-level %s service has %s.\n", opts.Level, opts.Kind, past)
}

func (a *app) printInstalled(result service.Result, opts service.Options) {
	if opts.Kind == service.KindRelay {
		a.printRelayInstalled(result, opts)
		return
	}
	level := opts.Level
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

func (a *app) printRelayInstalled(result service.Result, opts service.Options) {
	level := opts.Level
	start, sudo := "login", ""
	if level == service.LevelSystem {
		start, sudo = "boot", "sudo "
	}
	state := "starts at " + start
	if result.Disabled {
		state = "not started"
	}
	_, _ = fmt.Fprintf(a.stdout, "peers %s relay service installed (%s level, %s)\n", a.version, level, state)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s\n", "binary:", result.Binary)
	configState := "kept"
	if result.ConfigNew {
		configState = "generated"
	}
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s (%s)\n", "config:", result.ConfigPath, configState)
	usersState := "kept"
	if result.UsersNew {
		usersState = "generated"
	}
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s (%s)\n", "users:", result.UsersPath, usersState)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%s\n", "run log:", result.RunLog)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service start --relay\n", "start:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service stop --relay\n", "stop:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service restart --relay\n", "restart:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers service remove --relay\n", "remove:", sudo)
	_, _ = fmt.Fprintf(a.stdout, "  %-13s%speers uninstall\n", "uninstall:", sudo)
	if result.Disabled {
		_, _ = fmt.Fprintf(a.stdout, "The relay service was not started: %s does not set relay.address.\n", result.ConfigPath)
		_, _ = fmt.Fprintf(a.stdout, "Set relay.address there to the host:port Brokers use to reach this relay, then run %speers service start --relay.\n", sudo)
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
	kind := opts.Kind.String()
	if !result.Removed {
		_, _ = fmt.Fprintf(a.stdout, "No %s service is installed at the %s level; nothing was removed.\n", kind, opts.Level)
		return
	}
	_, _ = fmt.Fprintf(a.stdout, "Removed the %s-level %s service (%s).\n", opts.Level, kind, service.DefinitionName(opts))
}
