package main

import (
	"fmt"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

// initDirFlagHelp is the help text of init's --dir.
const initDirFlagHelp = "persistence directory to initialise, an absolute path"

type initDocument struct {
	Format      int    `json:"format"`
	Dir         string `json:"dir"`
	Fingerprint string `json:"fingerprint"`
	Alias       string `json:"alias"`
}

// newInitCommand builds peers-broker init. It initialises a persistence
// directory without starting or reaching a Broker.
func (a *app) newInitCommand() *cobra.Command {
	var dir, alias string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialise a persistence directory for an embedded Broker",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if dir == "" {
				return usageErrorf("missing --dir")
			}
			if alias == "" {
				return usageErrorf("missing --alias")
			}
			if !filepath.IsAbs(dir) {
				return usageErrorf("--dir: must be an absolute path")
			}
			fingerprint, err := a.deps.initDir(dir, alias)
			if err != nil {
				return err
			}
			if asJSON {
				return termcmd.WriteJSON(a.stdout, initDocument{
					Format:      1,
					Dir:         dir,
					Fingerprint: fingerprint,
					Alias:       alias,
				})
			}
			if _, err := fmt.Fprintf(a.stdout,
				"Initialised persistence directory %s: fingerprint %s, alias %s.\n",
				dir, fingerprint, alias); err != nil {
				return err
			}
			_, err = fmt.Fprintf(a.stdout,
				"Add relay entries with peers relay add <name> --dir %s, print its card with peers broker card --dir %s, and commit the directory except state/.\n",
				dir, dir)
			return err
		},
	}
	cmd.Flags().StringVar(&dir, "dir", "", initDirFlagHelp)
	cmd.Flags().StringVar(&alias, "alias", "", "alias this Broker reports")
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	return cmd
}
