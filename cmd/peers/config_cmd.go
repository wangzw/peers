package main

import (
	"strings"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/broker"
)

// jsonFlagHelp is the help text of the --json option of the terminal commands
// that write one JSON document instead of their text output.
const jsonFlagHelp = "print the result as one JSON document"

func (a *app) newConfigCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "config",
		Short:   "Read and change the Broker configuration",
		GroupID: groupConfig,
	}
	cmd.AddCommand(
		a.newConfigListCommand(),
		a.newConfigGetCommand(),
		a.newConfigSetCommand(),
	)
	return cmd
}

func (a *app) newConfigListCommand() *cobra.Command {
	var asJSON bool
	var dir string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List every configuration item",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			sel, done, err := a.selector(cmd.Context(), dir)
			if err != nil {
				return err
			}
			defer done()
			return a.deps.runConfigGet(cmd.Context(), sel, "", a.stdout, asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	addDirFlag(cmd, &dir)
	return cmd
}

func (a *app) newConfigGetCommand() *cobra.Command {
	var asJSON bool
	var dir string
	cmd := &cobra.Command{
		Use:               "get <key>",
		Short:             "Show one configuration item",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: completeConfigKey,
		RunE: func(cmd *cobra.Command, args []string) error {
			sel, done, err := a.selector(cmd.Context(), dir)
			if err != nil {
				return err
			}
			defer done()
			return a.deps.runConfigGet(cmd.Context(), sel, args[0], a.stdout, asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	addDirFlag(cmd, &dir)
	return cmd
}

func (a *app) newConfigSetCommand() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:               "set <key> <value>",
		Short:             "Change one configuration item",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: completeConfigSetKey,
		RunE: func(cmd *cobra.Command, args []string) error {
			sel, done, err := a.selector(cmd.Context(), dir)
			if err != nil {
				return err
			}
			defer done()
			return a.deps.runConfigSet(cmd.Context(), sel, args[0], args[1], a.stdout)
		},
	}
	addDirFlag(cmd, &dir)
	return cmd
}

func completeConfigKey(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeConfigCandidates(args, toComplete)
}

func completeConfigSetKey(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeConfigCandidates(args, toComplete)
}

func completeConfigCandidates(args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	candidates := broker.ConfigKeys()
	matches := make([]string, 0, len(candidates))
	for _, name := range candidates {
		if strings.HasPrefix(name, toComplete) {
			matches = append(matches, name)
		}
	}
	return matches, cobra.ShellCompDirectiveNoFileComp
}
