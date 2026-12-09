package main

import (
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

func (a *app) addBrokerAndKeyCommands(root *cobra.Command) {
	root.AddCommand(a.newBrokerCommand(), a.newKeyCommand())
}

func (a *app) newBrokerCommand() *cobra.Command {
	broker := &cobra.Command{
		Use:     "broker",
		Short:   "Manage the Brokers this host is paired with",
		GroupID: groupPairing,
	}
	list := &cobra.Command{
		Use:   "list",
		Short: "List the Brokers this host knows about",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			asJSON, _ := cmd.Flags().GetBool("json")
			return a.deps.runPeerList(cmd.Context(), a.stdout, asJSON)
		},
	}
	list.Flags().Bool("json", false, "print the result as one JSON document")
	broker.AddCommand(
		list,
		a.newBrokerConnectCommand(),
		a.newBrokerDisconnectCommand(),
	)
	return broker
}

// The address may come before or after the flags.
func (a *app) newBrokerConnectCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "connect <address>",
		Short: "Pair with another Broker",
		Args:  oneArgument("<address>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			key, _ := cmd.Flags().GetString("key")
			if key == "" {
				return usageErrorf("missing --key")
			}
			asJSON, _ := cmd.Flags().GetBool("json")
			if err := a.deps.runPeerConnect(cmd.Context(), args[0], key, a.stdout, asJSON); err != nil {
				// The result lines already state the link's state, so a link
				// that is not up fails without repeating them.
				if errors.Is(err, termcmd.ErrLinkNotEstablished) {
					return commandResult(exitFailure)
				}
				return err
			}
			return nil
		},
	}
	cmd.Flags().String("key", "", "one-time pairing key printed by the other Broker")
	cmd.Flags().Bool("json", false, "print the result as one JSON document")
	return cmd
}

func (a *app) newBrokerDisconnectCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "disconnect <broker>",
		Short: "Unpair from a Broker by alias or fingerprint prefix",
		Args:  oneArgument("<broker>"),
		ValidArgsFunction: func(cmd *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
			if len(args) > 0 {
				return nil, cobra.ShellCompDirectiveNoFileComp
			}
			names, err := a.deps.peerNames(cmd.Context())
			if err != nil {
				return nil, cobra.ShellCompDirectiveNoFileComp
			}
			return names, cobra.ShellCompDirectiveNoFileComp
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.deps.runPeerDisconnect(cmd.Context(), args[0], a.stdout)
		},
	}
	return cmd
}

func (a *app) newKeyCommand() *cobra.Command {
	key := &cobra.Command{
		Use:     "key",
		Short:   "Manage the one-time pairing keys",
		GroupID: groupPairing,
	}
	create := &cobra.Command{
		Use:   "create",
		Short: "Create a one-time pairing key",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var lifetime time.Duration
			if cmd.Flags().Changed("expires-in") {
				raw, _ := cmd.Flags().GetString("expires-in")
				parsed, err := termcmd.ParsePairingKeyLifetime(raw)
				if err != nil {
					return usageErrorf("invalid --expires-in %q: %v", raw, err)
				}
				lifetime = parsed
			}
			asJSON, _ := cmd.Flags().GetBool("json")
			return a.deps.runPairingKeyCreate(cmd.Context(), lifetime, a.stdout, asJSON)
		},
	}
	create.Flags().String("expires-in", "10m", "how long the key stays valid, a `duration` greater than 0 and at most 24h, such as 30m, 2h or 24h")
	create.Flags().Bool("json", false, "print the result as one JSON document")
	key.AddCommand(create)
	return key
}

// The extra positional is reported by position alone and never echoed: it is
// usually a pairing key whose --key flag was left out.
func oneArgument(what string) cobra.PositionalArgs {
	return func(_ *cobra.Command, args []string) error {
		switch {
		case len(args) == 0:
			return usageErrorf("expected %s", what)
		case len(args) > 1:
			return usageErrorf("unexpected positional argument at position 2")
		}
		return nil
	}
}
