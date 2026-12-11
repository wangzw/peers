package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/progname"
)

type app struct {
	stdin   io.Reader
	stdout  io.Writer
	stderr  io.Writer
	version string
	deps    deps
}

// signalRestoreHook runs after the first signal has cancelled ctx and the
// default handling is restored. Only the peers_testenv build replaces the no-op
// value, with a channel a subprocess test observes.
var signalRestoreHook = func() {}

// newSignalContext cancels the returned context on the first SIGINT or SIGTERM;
// after that the default handling is restored, so a second signal terminates
// the process immediately.
func newSignalContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop()
		signalRestoreHook()
	}()
	return ctx, stop
}

// run executes one command line of the program prog and returns the process
// exit code. A failing command is reported as "<program> <command path>:
// <reason>"; a usage error adds a line naming the command's help.
func (a *app) run(ctx context.Context, prog string, args []string) int {
	root := a.newRootCommandFor(prog)
	root.SetArgs(args)

	cmd, err := root.ExecuteContextC(ctx)
	if err == nil {
		return exitOK
	}

	path := prog
	if cmd != nil {
		path = cmd.CommandPath()
	}

	var exit *exitError
	if errors.As(err, &exit) {
		// A nil cause means the command already printed its own diagnostics.
		if exit.err != nil {
			_, _ = fmt.Fprintf(a.stderr, "%s: %v\n", path, exit.err)
		}
		if exit.code == exitUsage && exit.err != nil {
			_, _ = fmt.Fprintf(a.stderr, "Run '%s --help' for usage.\n", path)
		}
		return exit.code
	}

	_, _ = fmt.Fprintf(a.stderr, "%s: %v\n", path, err)
	return exitFailure
}

// addGenManCommand adds the hidden man-page generator; only the peers_genman
// build sets it, so the release binary does not carry cobra's doc package.
var addGenManCommand func(root *cobra.Command, a *app)

// programGroups returns the help groups of prog's tree in display order.
func programGroups(prog string) []*cobra.Group {
	switch prog {
	case progname.Broker:
		return []*cobra.Group{
			{ID: groupService, Title: "Service:"},
			{ID: groupBroker, Title: "Broker:"},
			{ID: groupConfig, Title: "Configuration:"},
		}
	case progname.Relay:
		return []*cobra.Group{
			{ID: groupService, Title: "Service:"},
			{ID: groupUsers, Title: "Users and keys:"},
			{ID: groupConfig, Title: "Configuration:"},
		}
	default:
		return []*cobra.Group{
			{ID: groupPairing, Title: "Pairing:"},
			{ID: groupMessaging, Title: "Messaging:"},
			{ID: groupRelay, Title: "Relays:"},
			{ID: groupInstall, Title: "Installation:"},
		}
	}
}

// programTexts returns the root Short and Long of prog's tree.
func programTexts(prog string) (short, long string) {
	switch prog {
	case progname.Broker:
		return "Run and manage the local Broker service",
			"peers-broker runs the local Broker, installs, controls and inspects its service, " +
				"and reads and changes its configuration."
	case progname.Relay:
		return "Run and manage the relay service",
			"peers-relay runs the relay service, installs, controls and inspects it, " +
				"and manages its users and API keys."
	default:
		return "Run the MCP server, the local Broker client and the terminal commands",
			"peers runs an MCP server for one agent session of the type --agent-type names " +
				"(Claude Code, Codex or opencode) and the terminal commands that manage " +
				"pairings, relays and the installation."
	}
}

// newRootCommandFor builds a fresh cobra command tree for prog, so no parsed
// state carries over between invocations and each program name shows its own
// commands.
func (a *app) newRootCommandFor(prog string) *cobra.Command {
	short, long := programTexts(prog)
	root := &cobra.Command{
		Use:           prog,
		Short:         short,
		Long:          long,
		SilenceErrors: true,
		SilenceUsage:  true,
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) > 0 {
				return usageErrorf("unknown command %q for %q", unknownCommandArg(args[0]), cmd.CommandPath())
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			if showVersion, _ := cmd.Flags().GetBool("version"); showVersion {
				_, _ = fmt.Fprintf(a.stdout, "peers %s\n", a.version)
				return nil
			}
			_, _ = fmt.Fprint(a.stderr, cmd.UsageString())
			return &exitError{code: exitUsage}
		},
	}
	root.SetOut(a.stdout)
	root.SetErr(a.stderr)
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return usageError(err)
	})
	root.Flags().Bool("version", false, "print the version and exit")

	groups := programGroups(prog)
	root.AddGroup(groups...)
	// The hidden help command belongs to no product group: the usage template
	// below drops cobra's exemption for it. Its GroupID only satisfies cobra's
	// group check and is never rendered.
	helpCmd := &cobra.Command{
		Use:     "help [command]",
		Short:   "Help about any command",
		Hidden:  true,
		GroupID: groups[0].ID,
		RunE: func(c *cobra.Command, args []string) error {
			target, remaining, err := c.Root().Find(args)
			if err != nil || target == nil || len(remaining) > 0 {
				return usageErrorf("unknown help topic %q", strings.Join(args, " "))
			}
			target.InitDefaultHelpFlag()
			return target.Help()
		},
	}
	root.SetHelpCommand(helpCmd)
	root.SetUsageTemplate(strings.ReplaceAll(
		root.UsageTemplate(),
		`(or .IsAvailableCommand (eq .Name "help"))`,
		`.IsAvailableCommand`,
	))
	// Cobra's completion lists the hidden help command regardless of Hidden; the
	// command is resolved before this hook runs, so this only drops it from the
	// candidates.
	root.PersistentPreRun = func(cmd *cobra.Command, _ []string) {
		if cmd.Name() == cobra.ShellCompRequestCmd {
			root.RemoveCommand(helpCmd)
		}
	}

	switch prog {
	case progname.Broker:
		a.addBrokerCommands(root)
	case progname.Relay:
		a.addRelayCommands(root)
	default:
		a.addClientCommands(root)
	}

	// The client lists completion as installed; the other two programs carry it
	// hidden, so each name still generates its own script.
	if prog == progname.Client {
		root.SetCompletionCommandGroupID(groupInstall)
	}
	root.InitDefaultCompletionCmd()
	if prog != progname.Client {
		if completion, _, err := root.Find([]string{"completion"}); err == nil {
			completion.Hidden = true
			// The shell subcommands stay runnable, so each name still generates
			// its own script, but a hidden tree documents none of them.
			for _, child := range completion.Commands() {
				child.Hidden = true
			}
		}
	}
	a.applyExitCodeContract(root)
	return root
}

// applyExitCodeContract makes every usage error in the finished tree exit with
// exitUsage. Cobra adds its hidden __complete command after this walk, so a
// malformed completion request exits 1, not 2.
func (a *app) applyExitCodeContract(cmd *cobra.Command) {
	if cmd.Args != nil {
		check := cmd.Args
		cmd.Args = func(c *cobra.Command, args []string) error {
			return usageError(check(c, args))
		}
	}
	if cmd.HasSubCommands() && !cmd.Runnable() {
		cmd.RunE = func(c *cobra.Command, args []string) error {
			if len(args) > 0 {
				return usageErrorf("unknown command %q for %q", unknownCommandArg(args[0]), c.CommandPath())
			}
			_, _ = fmt.Fprint(a.stderr, c.UsageString())
			return &exitError{code: exitUsage}
		}
	}
	for _, child := range cmd.Commands() {
		a.applyExitCodeContract(child)
	}
}

// unknownCommandArg returns arg unchanged, unless it has the shape of a relay
// API key, in which case it returns a fixed description so an unknown-command
// error never echoes a key.
func unknownCommandArg(arg string) string {
	if looksLikeRelayKey(arg) {
		return "a relay API key"
	}
	return arg
}
