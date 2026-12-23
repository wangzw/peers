package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver"
)

const mcpUsage = "usage: peers mcp --agent-type <claude-code|codex|opencode> [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]"

// The name cannot change and the command must not appear in the help listing,
// because Claude Code starts the MCP server with "peers mcp".
func (a *app) addMCPCommand(root *cobra.Command) {
	cmd := &cobra.Command{
		Use:                "mcp",
		Short:              "Run the MCP server for one agent session of the type --agent-type names (Claude Code, Codex or opencode)",
		Hidden:             true,
		DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return commandResult(a.mcpCmd(cmd.Context(), args))
		},
	}
	// Declared for the reference-page test; the command parses its own flags.
	cmd.Flags().String("agent-type", "", "the agent program this server adapts")
	cmd.Flags().Bool("embedded-broker", false, "run an embedded Broker inside this process")
	cmd.Flags().String("persist-dir", "", "the embedded Broker's persistence directory, an absolute path")
	cmd.Flags().String("relay", "", "a relay entry for the embedded Broker, name=address[,register=<true|false>][,trust_self_signed=<true|false>]")
	root.AddCommand(cmd)
}

// mcpCmd runs the MCP server over the process's own stdin and stdout; nothing
// else may be written to stdout, because that stream carries the MCP protocol.
func (a *app) mcpCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var agentType agentTypeValue
	fs.Var(&agentType, "agent-type", "")
	var embeddedBroker embeddedBrokerValue
	fs.Var(&embeddedBroker, "embedded-broker", "")
	var persistDir persistDirValue
	fs.Var(&persistDir, "persist-dir", "")
	var relaySpecs relaySpecValue
	fs.Var(&relaySpecs, "relay", "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintln(a.stdout, mcpUsage)
			return exitOK
		}
		_, _ = fmt.Fprintf(a.stderr, "%s\npeers mcp: %s\n", mcpUsage, mcpFlagError(fs, args, err))
		return exitUsage
	}
	if embeddedBroker.bad {
		_, _ = fmt.Fprintf(a.stderr, "%s\npeers mcp: --embedded-broker must be true or false\n", mcpUsage)
		return exitUsage
	}
	if fs.NArg() > 0 {
		position := len(args) - fs.NArg() + 1
		_, _ = fmt.Fprintf(a.stderr, "%s\npeers mcp: unexpected argument at position %d\n", mcpUsage, position)
		return exitUsage
	}

	embeddedOpts, err := parseMCPEmbedded(embeddedBroker.value, persistDir, relaySpecs.specs, mcpProcessEnv)
	if err != nil {
		_, _ = fmt.Fprintf(a.stderr, "%s\npeers mcp: %s\n", mcpUsage, err)
		return exitUsage
	}

	supported := mcpserver.SupportedAgentTypes()
	supportedList := strings.Join(supported, ", ")
	if !agentType.set {
		_, _ = fmt.Fprintf(a.stderr, "peers mcp: --agent-type is required; supported values: %s\n", supportedList)
		return exitUsage
	}
	if !slices.Contains(supported, agentType.value) {
		_, _ = fmt.Fprintf(a.stderr, "peers mcp: unsupported --agent-type %q; supported values: %s\n", agentType.value, supportedList)
		return exitUsage
	}
	local, link := a.deps.protocolVersions()
	var embedded mcpEmbeddedBroker
	if embeddedOpts.Enabled {
		embedded = a.deps.startEmbedded(ctx, broker.EmbeddedOptions{
			PersistDir:           embeddedOpts.PersistDir,
			Relays:               embeddedOpts.Relays,
			LookupEnv:            embeddedOpts.LookupEnv,
			Version:              a.version,
			LocalProtocolVersion: local,
			LinkProtocolVersion:  link,
			Pair:                 embeddedOpts.Pair,
		})
		// The Broker outlives every tool call but not the server: Stop runs
		// after Run returns, whether or not it returned an error.
		defer embedded.Stop()
	}
	runOptions := mcpRunOptions{LocalProtocolVersion: local, AgentType: agentType.value}
	if embedded != nil {
		runOptions.EmbeddedDial = embedded.DialLocal
		runOptions.StartupNotice = embedded.PairNotice
		runOptions.StartupPending = embedded.PairPending
		runOptions.StartupWait = embedded.WaitPairOutcome
	}
	if embeddedOpts.Enabled && embeddedOpts.PersistDir != "" {
		runOptions.NeverSend = []string{embeddedOpts.PersistDir}
	}
	if err := a.deps.runMCP(ctx, runOptions); err != nil {
		_, _ = fmt.Fprintf(a.stderr, "peers mcp: %s\n", err)
		return exitFailure
	}
	return exitOK
}

// mcpFlagError renders a flag parse failure without the argument's text. The
// flag package's bad syntax message quotes the whole argument and its
// undeclared-option message repeats the name typed, either of which could be a
// secret mistyped as an option, so both are replaced by the argument's
// position; its other messages name only a declared option.
func mcpFlagError(fs *flag.FlagSet, args []string, err error) string {
	const (
		badSyntax = "bad flag syntax: "
		undefined = "flag provided but not defined: "
	)
	kind, position := firstFlagFault(fs, args)
	switch {
	case strings.HasPrefix(err.Error(), badSyntax):
		if kind == flagFaultBadSyntax && position > 0 {
			return fmt.Sprintf("invalid option syntax at argument position %d", position)
		}
		return "invalid option syntax"
	case strings.HasPrefix(err.Error(), undefined):
		if kind == flagFaultUndeclared && position > 0 {
			return fmt.Sprintf("unknown option at argument position %d", position)
		}
		return "unknown option"
	}
	return err.Error()
}

// flagParseFault is the kind of argument the flag package rejects first.
type flagParseFault int

const (
	// flagFaultNone means args hold no argument the flag package rejects.
	flagFaultNone flagParseFault = iota
	// flagFaultBadSyntax means an argument it cannot read as an option at all,
	// such as --=x, -=x or ---x.
	flagFaultBadSyntax
	// flagFaultUndeclared means an option no flag of the set declares.
	flagFaultUndeclared
)

// firstFlagFault returns the kind and the 1-based position in args of the first
// argument flag.FlagSet.Parse rejects, or flagFaultNone when it rejects none. It
// walks args as Parse does, so an argument a declared option consumed as its
// value is skipped, and stops at the first fault, which fails before any later
// one.
func firstFlagFault(fs *flag.FlagSet, args []string) (flagParseFault, int) {
	for i := 0; i < len(args); i++ {
		s := args[i]
		if len(s) < 2 || s[0] != '-' {
			return flagFaultNone, 0
		}
		minuses := 1
		if s[1] == '-' {
			minuses++
			if len(s) == minuses {
				return flagFaultNone, 0
			}
		}
		name := s[minuses:]
		if name[0] == '-' || name[0] == '=' {
			return flagFaultBadSyntax, i + 1
		}
		name, _, hasValue := strings.Cut(name, "=")
		f := fs.Lookup(name)
		if f == nil {
			return flagFaultUndeclared, i + 1
		}
		if hasValue {
			continue
		}
		if b, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && b.IsBoolFlag() {
			continue
		}
		i++
	}
	return flagFaultNone, 0
}

// agentTypeValue records whether --agent-type was given as well as its value,
// because a missing option and an empty value get different refusals.
type agentTypeValue struct {
	value string
	set   bool
}

func (v *agentTypeValue) String() string { return v.value }

func (v *agentTypeValue) Set(s string) error {
	v.value = s
	v.set = true
	return nil
}

// embeddedBrokerValue records --embedded-broker and parses its value itself, so
// an unparsable value is reported by the option name rather than by the flag
// package, whose message would quote the value. A value could be a secret
// mistyped after the option.
type embeddedBrokerValue struct {
	value bool
	// bad reports a value other than true or false.
	bad bool
}

func (v *embeddedBrokerValue) String() string {
	if v.value {
		return "true"
	}
	return "false"
}

// IsBoolFlag makes a bare --embedded-broker mean true and never consume the
// next argument as its value.
func (v *embeddedBrokerValue) IsBoolFlag() bool { return true }

func (v *embeddedBrokerValue) Set(s string) error {
	switch s {
	case "true":
		v.value = true
	case "false":
		v.value = false
	default:
		v.bad = true
	}
	return nil
}
