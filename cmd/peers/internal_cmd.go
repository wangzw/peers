package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/wangzw/peers/internal/broker/helper"
	"github.com/wangzw/peers/internal/service"
)

// These test seams hold the production entry points; the command tests replace
// them with stubs.
var (
	runAccessCheckFn    = helper.RunAccessCheck
	postUpdateOptionsFn = service.PostUpdateOptions
	postUpdateFn        = service.RewriteDefinitions
	createConfigFn      = service.CreateConfig
	effectiveUIDFn      = os.Geteuid
)

// addTestInternalCommands lets the peers_testenv build add a hidden internal
// subcommand; production builds leave it nil.
var addTestInternalCommands func(internal *cobra.Command, a *app)

func (a *app) addInternalCommands(root *cobra.Command) {
	internal := &cobra.Command{
		Use:    "internal",
		Short:  "Run the helper commands the Broker launches",
		Hidden: true,
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) > 0 {
				return usageErrorf("unknown command %q", args[0])
			}
			return usageErrorf(`unknown command ""`)
		},
	}
	internal.AddCommand(
		a.internalHelperCommand("access-check", "Answer one access check from standard input", a.accessCheckCmd),
		&cobra.Command{
			Use:                "post-update",
			Short:              "Rewrite the service definition after an update",
			Hidden:             true,
			DisableFlagParsing: true,
			RunE: func(cmd *cobra.Command, args []string) error {
				return commandResult(a.postUpdateCmd(cmd.Context(), args))
			},
		},
		a.internalHelperCommand("write-config", "Write the Broker configuration file when it is absent", a.writeConfigCmd),
	)
	if addTestInternalCommands != nil {
		addTestInternalCommands(internal, a)
	}
	root.AddCommand(internal)
}

func (a *app) internalHelperCommand(use, short string, run func(context.Context, []string) int) *cobra.Command {
	return &cobra.Command{
		Use:                use,
		Short:              short,
		Hidden:             true,
		DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return commandResult(run(cmd.Context(), args))
		},
	}
}

func (a *app) accessCheckCmd(_ context.Context, args []string) int {
	return a.streamHelperCmd("access-check", args, func() error {
		return runAccessCheckFn(a.stdin, a.stdout)
	})
}

// writeConfigCmd writes the Broker configuration file of the account's level
// when it is absent and prints its path and whether this run generated it.
func (a *app) writeConfigCmd(_ context.Context, args []string) int {
	return a.streamHelperCmd("write-config", args, func() error {
		opts, err := service.DefaultOptions(service.LevelOf(effectiveUIDFn()))
		if err != nil {
			return err
		}
		res, err := createConfigFn(opts)
		if err != nil {
			return err
		}
		state := "kept"
		if res.ConfigNew {
			state = "generated"
		}
		_, err = fmt.Fprintf(a.stdout, "%s (%s)\n", res.ConfigPath, state)
		return err
	})
}

func (a *app) streamHelperCmd(name string, args []string, serve func() error) int {
	if len(args) > 0 {
		_, _ = fmt.Fprintf(a.stderr, "peers internal %s: unexpected argument %q\n", name, args[0])
		return exitUsage
	}
	if err := serve(); err != nil {
		_, _ = fmt.Fprintf(a.stderr, "peers internal %s: %s\n", name, err)
		return exitFailure
	}
	return exitOK
}

// The post-update command's name and exit codes are a cross-version contract
// and must not change, because the previous binary invokes them. The step acts
// on the level of the account that runs it, so an option that selects a level
// is a usage error rather than a choice.
func (a *app) postUpdateCmd(_ context.Context, args []string) int {
	if reason := postUpdateArgError(args); reason != "" {
		return a.postUpdateError(reason)
	}
	opts, err := postUpdateOptionsFn(service.LevelOf(effectiveUIDFn()))
	if err != nil {
		_, _ = fmt.Fprintf(a.stderr, "peers internal post-update: %s\n", err)
		return exitFailure
	}
	// The step binds the relay hooks the service commands bind, with the level's
	// relay home: PostUpdateOptions leaves it empty at the system level, so a
	// system service environment without HOME still rewrites its definitions.
	opts.Relay = bindRelayHooks(opts.Relay, opts.Home)
	if err := postUpdateFn(opts); err != nil {
		_, _ = fmt.Fprintf(a.stderr, "peers internal post-update: %s\n", err)
		return exitFailure
	}
	return exitOK
}

// postUpdateArgError returns the usage error of the step's arguments, or "".
// Every option this version does not know is ignored, so a later release may
// add one written --name=value; --system and --user would select a level and
// are refused, and any positional argument is refused too.
func postUpdateArgError(args []string) string {
	for _, arg := range args {
		if !strings.HasPrefix(arg, "-") || len(arg) <= 1 {
			return fmt.Sprintf("unexpected argument %q", arg)
		}
		name := arg
		if i := strings.IndexByte(name, '='); i >= 0 {
			name = name[:i]
		}
		switch name {
		case "--system", "--user":
			return fmt.Sprintf("%s selects a level; the step acts on the level of the account that runs it", name)
		}
	}
	return ""
}

// A usage error of the post-update command returns the failure code: exit code
// 2 means "no such subcommand", which the previous binary reads as "no
// post-update step".
func (a *app) postUpdateError(reason string) int {
	_, _ = fmt.Fprintf(a.stderr, "peers internal post-update: %s\n", reason)
	return exitFailure
}
