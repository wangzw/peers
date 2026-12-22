package main

import (
	"context"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

// dirFlagHelp is the help text of --dir on every command that takes it.
const dirFlagHelp = "act on the persistence directory `dir` instead of a running Broker"

// addDirFlag registers --dir <dir> on cmd with the shared help text.
func addDirFlag(cmd *cobra.Command, dir *string) {
	cmd.Flags().StringVar(dir, "dir", "", dirFlagHelp)
}

// selector returns a.deps.findBroker and a done that does nothing when dir is
// empty; otherwise it refuses a relative dir as a usage error and returns
// a.deps.openDir(ctx, dir, a.stderr).
func (a *app) selector(ctx context.Context, dir string) (termcmd.Selector, func(), error) {
	if dir == "" {
		return a.deps.findBroker, func() {}, nil
	}
	if !filepath.IsAbs(dir) {
		return nil, nil, usageErrorf("--dir: must be an absolute path")
	}
	return a.deps.openDir(ctx, dir, a.stderr)
}
