package main

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/broker/update"
	"github.com/wangzw/peers/internal/localclient"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

// protocolOverrides returns the local and link protocol versions for the
// handshake; zero means the generated packages' version. Only the peers_testenv
// build replaces it.
var protocolOverrides = func() (local, link uint32) { return 0, 0 }

// brokerRun is the process entry point behind the broker subcommand, a variable
// so a test can record the RunOptions without starting a real Broker.
var brokerRun = broker.Run

// bindDial adapts localclient.Dial, which takes the selected target, to the
// terminal commands' zero-argument dialer. Its type parameters keep the
// protobuf client type out of this package's imports; the result is exactly
// termcmd.Dialer.
func bindDial[T, C, P any](dial func(T) (C, P, error), t T) func() (C, P, error) {
	return func() (C, P, error) { return dial(t) }
}

// selectBroker is the account-based selector built from localclient.Find and
// localclient.Dial.
func selectBroker(ctx context.Context) (string, termcmd.Dialer, error) {
	t, err := localclient.Find(ctx)
	if err != nil {
		return "", nil, err
	}
	return t.Path, bindDial(localclient.Dial, t), nil
}

var _ termcmd.Selector = selectBroker

// findBroker is the account-based selector the terminal commands use; it is a
// variable so a test can point the real dep closures at a fake Broker.
var findBroker termcmd.Selector = selectBroker

// selectBrokerForLevel is the selector for commands that take --system or
// --user, built from localclient.FindForLevel and localclient.Dial.
func selectBrokerForLevel(ctx context.Context, system, explicit bool) (string, termcmd.Dialer, error) {
	t, err := localclient.FindForLevel(ctx, system, explicit)
	if err != nil {
		return "", nil, err
	}
	return t.Path, bindDial(localclient.Dial, t), nil
}

// findBrokerForLevel is the selector for commands that take --system or --user;
// it is a variable for the same reason as findBroker.
var findBrokerForLevel = selectBrokerForLevel

var _ func(context.Context, bool, bool) (string, termcmd.Dialer, error) = findBrokerForLevel

func selectorForLevel(system, explicit bool) termcmd.Selector {
	return func(ctx context.Context) (string, termcmd.Dialer, error) {
		return findBrokerForLevel(ctx, system, explicit)
	}
}

// realDeps connects the command line to the real Broker and MCP server entry
// points; main calls it once before any subcommand runs.
func realDeps(version string) deps {
	d := deps{
		euid: os.Geteuid,
		runBroker: func(ctx context.Context, o brokerOptions) error {
			local, link := protocolOverrides()
			opts := broker.RunOptions{
				System:               o.System,
				Listen:               o.Listen,
				AllowDegraded:        o.AllowDegraded,
				LogOutput:            o.LogOutput,
				Version:              o.Version,
				LocalProtocolVersion: local,
				LinkProtocolVersion:  link,
			}
			return brokerRun(ctx, opts)
		},
		classifyBrokerErr: classifyBrokerErr,
		runMCP: func(ctx context.Context) error {
			local, _ := protocolOverrides()
			return mcpserver.Run(ctx, mcpserver.Options{
				Version:              version,
				LocalProtocolVersion: local,
			})
		},
		runStatus: func(ctx context.Context, system, explicit bool, stdout io.Writer) error {
			return termcmd.RunStatus(ctx, selectorForLevel(system, explicit), stdout)
		},
		runAudit: func(ctx context.Context, system, explicit bool, stdout io.Writer, limit uint32) error {
			return termcmd.RunAudit(ctx, selectorForLevel(system, explicit), limit, stdout)
		},
		runConfigGet: func(ctx context.Context, key string, stdout io.Writer) error {
			return termcmd.RunConfigGet(ctx, findBroker, key, stdout)
		},
		runConfigSet: func(ctx context.Context, key, value string, stdout io.Writer) error {
			return termcmd.RunConfigSet(ctx, findBroker, key, value, stdout)
		},
		runSetOnline: func(ctx context.Context, system, explicit, online bool, stdout io.Writer) error {
			return termcmd.RunSetOnline(ctx, selectorForLevel(system, explicit), online, stdout)
		},
		runPairingKeyCreate: func(ctx context.Context, stdout io.Writer) error {
			return termcmd.RunPairingKeyCreate(ctx, findBroker, stdout)
		},
		runPeerList: func(ctx context.Context, stdout io.Writer) error {
			return termcmd.RunPeerList(ctx, findBroker, stdout)
		},
		runPeerConnect: func(ctx context.Context, address, key, alias string, stdout io.Writer) error {
			return termcmd.RunPeerConnect(ctx, findBroker, address, key, alias, stdout)
		},
		runPeerDisconnect: func(ctx context.Context, broker string, stdout io.Writer) error {
			return termcmd.RunPeerDisconnect(ctx, findBroker, broker, stdout)
		},
		peerNames: func(ctx context.Context) ([]string, error) {
			return termcmd.PeerNames(ctx, findBroker)
		},

		updateAPIBase:      update.APIBase,
		updateLatest:       update.Latest,
		updateNewer:        update.Newer,
		updateApply:        update.Apply,
		brokerUpdateStatus: fetchBrokerUpdateStatus,
	}
	d.applyUpdateViaBroker = func(ctx context.Context) (brokerUpdateResult, error) {
		return applyUpdateThroughBroker(ctx, d.euid)
	}
	return d
}

// classifyBrokerErr maps a Broker startup error to its exit-code family. Run
// wraps every sentinel with its cause, so the checks must use errors.Is.
func classifyBrokerErr(err error) startFailure {
	switch {
	case errors.Is(err, broker.ErrAlreadyRunning):
		return failAlreadyRunning
	case errors.Is(err, broker.ErrListenUnavailable):
		return failListenUnavailable
	case errors.Is(err, broker.ErrInvalidConfig):
		return failInvalidConfig
	case errors.Is(err, broker.ErrInSession):
		return failInSession
	case errors.Is(err, broker.ErrNotRoot):
		return failNotRoot
	case errors.Is(err, broker.ErrRuntimeDir):
		return failRuntimeDir
	case errors.Is(err, broker.ErrInvalidListen):
		return failInvalidListen
	default:
		return failOther
	}
}
