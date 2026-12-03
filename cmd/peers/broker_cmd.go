package main

import (
	"github.com/spf13/cobra"
)

// Startup failures keep the exit codes the service manager relies on.
func (a *app) serviceRunCommand() *cobra.Command {
	var (
		listen        string
		allowDegraded bool
		relayRun      bool
	)
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run the local Broker or the relay in the foreground",
		Long:  "run starts the local Broker in the foreground, or with --relay the relay service of the caller's level. The service definitions start the Broker or the relay this way.",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if relayRun {
				if cmd.Flags().Changed("listen") {
					return usageErrorf("--listen applies to the Broker only and cannot be used with --relay")
				}
				if cmd.Flags().Changed("allow-degraded") {
					return usageErrorf("--allow-degraded applies to the Broker only and cannot be used with --relay")
				}
				if err := a.deps.runRelay(cmd.Context(), a.version); err != nil {
					return &exitError{code: exitFailure, err: err}
				}
				return nil
			}

			if cmd.Flags().Changed("listen") && listen == "" {
				return usageErrorf("--listen requires a non-empty address; to stop listening, set broker.listen to an empty value in the configuration")
			}

			err := a.deps.runBroker(cmd.Context(), brokerOptions{
				Listen:        listen,
				AllowDegraded: allowDegraded,
				Version:       a.version,
				LogOutput:     a.stderr,
			})
			if err == nil {
				return nil
			}

			failure := a.deps.classifyBrokerErr(err)
			return &exitError{code: exitCodeFor(failure), err: err}
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "", "listen address, overriding broker.listen")
	cmd.Flags().BoolVar(&allowDegraded, "allow-degraded", false, "keep running and report failures on the local socket instead of exiting")
	cmd.Flags().BoolVar(&relayRun, "relay", false, "run the relay service of the caller's level instead of the Broker")
	return cmd
}
