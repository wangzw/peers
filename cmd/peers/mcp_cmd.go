package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver"
)

const mcpUsage = "usage: peers mcp --agent-type claude-code"

// The name cannot change and the command must not appear in the help listing,
// because Claude Code starts the MCP server with "peers mcp".
func (a *app) addMCPCommand(root *cobra.Command) {
	cmd := &cobra.Command{
		Use:                "mcp",
		Short:              "Run the MCP server for one Claude Code session",
		Hidden:             true,
		DisableFlagParsing: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return commandResult(a.mcpCmd(cmd.Context(), args))
		},
	}
	// Declared for the reference-page test; the command parses its own flags.
	cmd.Flags().String("agent-type", "", "the agent program this server adapts")
	root.AddCommand(cmd)
}

// mcpCmd runs the MCP server over the process's own stdin and stdout; nothing
// else may be written to stdout, because that stream carries the MCP protocol.
func (a *app) mcpCmd(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var agentType agentTypeValue
	fs.Var(&agentType, "agent-type", "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintln(a.stdout, mcpUsage)
			return exitOK
		}
		_, _ = fmt.Fprintf(a.stderr, "%s\npeers mcp: %s\n", mcpUsage, err)
		return exitUsage
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(a.stderr, "%s\npeers mcp: unexpected argument %q\n", mcpUsage, fs.Arg(0))
		return exitUsage
	}

	supported := strings.Join(mcpserver.SupportedAgentTypes(), ", ")
	if !agentType.set {
		_, _ = fmt.Fprintf(a.stderr, "peers mcp: --agent-type is required; supported values: %s\n", supported)
		return exitUsage
	}
	if agentType.value != mcpserver.AgentTypeClaudeCode {
		_, _ = fmt.Fprintf(a.stderr, "peers mcp: unsupported --agent-type %q; supported values: %s\n", agentType.value, supported)
		return exitUsage
	}
	if err := a.deps.runMCP(ctx); err != nil {
		_, _ = fmt.Fprintf(a.stderr, "peers mcp: %s\n", err)
		return exitFailure
	}
	return exitOK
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
