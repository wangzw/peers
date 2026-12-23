package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/internal/chat/cli"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/update"
	"github.com/wangzw/peers/pkg/peers/localclient"
)

// protocolOverrides returns the local and link protocol versions for the
// handshake; zero means the generated packages' version. Only the peers_testenv
// build replaces it.
var protocolOverrides = func() (local, link uint32) { return 0, 0 }

// brokerRun is the process entry point behind the broker subcommand, a variable
// so a test can record the RunOptions without starting a real Broker.
var brokerRun = broker.Run

// mcpServerRun is the process entry point behind the mcp subcommand, a variable
// so a test can record the Options without starting a real server.
var mcpServerRun = mcpserver.Run

var _ mcpEmbeddedBroker = (*broker.Embedded)(nil)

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

// realDeps connects the command line to the real Broker and MCP server entry
// points; main calls it once before any subcommand runs.
func realDeps(version string) deps {
	d := deps{
		euid: os.Geteuid,
		runBroker: func(ctx context.Context, o brokerOptions) error {
			local, link := protocolOverrides()
			opts := broker.RunOptions{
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
		runRelay: func(ctx context.Context, version string) error {
			if err := service.CheckRuntimeDir(); err != nil {
				return relay.WithStartFailure(relay.ErrRuntimeDir, err)
			}
			paths, err := relayRunPaths(os.Geteuid())
			if err != nil {
				return err
			}
			return relay.Run(ctx, relay.Options{Paths: paths, Version: version})
		},
		protocolVersions: protocolOverrides,
		startEmbedded: func(ctx context.Context, o broker.EmbeddedOptions) mcpEmbeddedBroker {
			return broker.StartEmbedded(ctx, o)
		},
		runMCP: func(ctx context.Context, o mcpRunOptions) error {
			return mcpServerRun(ctx, mcpserver.Options{
				Version:              version,
				LocalProtocolVersion: o.LocalProtocolVersion,
				EmbeddedDial:         o.EmbeddedDial,
				AgentType:            o.AgentType,
				NeverSend:            o.NeverSend,
				StartupNotice:        o.StartupNotice,
				StartupPending:       o.StartupPending,
				StartupWait:          o.StartupWait,
			})
		},
		runStatus: func(ctx context.Context, stdout io.Writer, asJSON bool) error {
			return termcmd.RunStatus(ctx, findBroker, stdout, asJSON)
		},
		runAudit: func(ctx context.Context, stdout io.Writer, limit uint32, asJSON bool) error {
			return termcmd.RunAudit(ctx, findBroker, limit, stdout, asJSON)
		},
		findBroker: findBroker,
		openDir: func(ctx context.Context, dir string, stderr io.Writer) (termcmd.Selector, func(), error) {
			d, err := broker.OpenDir(dir, stderr)
			if err != nil {
				return nil, nil, err
			}
			if err := waitDirHold(ctx); err != nil {
				d.Close()
				return nil, nil, err
			}
			dial := termcmd.NewInProcessDialer(d.DialLocal)
			sel := func(context.Context) (string, termcmd.Dialer, error) {
				return dir, dial, nil
			}
			return sel, d.Close, nil
		},
		initDir: broker.InitDir,
		runConfigGet: func(ctx context.Context, sel termcmd.Selector, key string, stdout io.Writer, asJSON bool) error {
			return termcmd.RunConfigGet(ctx, sel, key, stdout, asJSON, config.KeyDoc)
		},
		runConfigSet: func(ctx context.Context, sel termcmd.Selector, key, value string, stdout io.Writer) error {
			return termcmd.RunConfigSet(ctx, sel, key, value, stdout)
		},
		relayStatus: func(ctx context.Context) (termcmd.RelayStatus, error) {
			return termcmd.ReadRelayStatus(ctx, findBroker)
		},
		relayRead:        config.ReadRelayEntries,
		relayEdit:        config.EditRelayEntries,
		relayFiles:       config.RelayFilesFor,
		now:              time.Now,
		sleep:            time.Sleep,
		terminalInput:    isTerminal,
		readTerminalLine: readTerminalLine,
		runSetOnline: func(ctx context.Context, online bool, stdout io.Writer) error {
			return termcmd.RunSetOnline(ctx, findBroker, online, stdout)
		},
		serviceInstalled: func(level service.Level) (bool, error) {
			opts, err := service.DefaultOptions(level)
			if err != nil {
				return false, err
			}
			return service.Installed(opts)
		},
		runPairingKeyCreate: func(ctx context.Context, lifetime time.Duration, stdout io.Writer, asJSON bool) error {
			return termcmd.RunPairingKeyCreate(ctx, findBroker, lifetime, stdout, asJSON)
		},
		runPeerList: func(ctx context.Context, sel termcmd.Selector, stdout io.Writer, asJSON bool) error {
			return termcmd.RunPeerList(ctx, sel, stdout, asJSON)
		},
		runPeerConnect: func(ctx context.Context, address, key string, stdout io.Writer, asJSON bool) error {
			return termcmd.RunPeerConnect(ctx, findBroker, address, key, stdout, asJSON)
		},
		runPeerRedial: func(ctx context.Context, broker string, stdout io.Writer, asJSON bool) error {
			return termcmd.RunPeerRedial(ctx, findBroker, broker, stdout, asJSON)
		},
		runPeerDisconnect: func(ctx context.Context, sel termcmd.Selector, broker string, stdout io.Writer) error {
			return termcmd.RunPeerDisconnect(ctx, sel, broker, stdout)
		},
		peerNames: func(ctx context.Context) ([]string, error) {
			return termcmd.PeerNames(ctx, findBroker)
		},
		runCardExport: func(ctx context.Context, sel termcmd.Selector, stdout io.Writer, asJSON bool) error {
			return termcmd.RunCardExport(ctx, sel, stdout, asJSON)
		},
		runPeerAdd: func(ctx context.Context, sel termcmd.Selector, card, role string, stdout io.Writer, asJSON bool) error {
			return termcmd.RunPeerAdd(ctx, sel, card, role, stdout, asJSON)
		},
		localAddressBroker: func(ctx context.Context) (termcmd.AddressBroker, error) {
			return termcmd.LocalAddressBroker(ctx, findBroker)
		},
		pairedAddressBrokers: func(ctx context.Context) ([]termcmd.AddressBroker, error) {
			return termcmd.PairedAddressBrokers(ctx, findBroker)
		},

		updateAPIBase: update.APIBase,
		updateRun:     update.Run,

		chatNew: func(ctx context.Context, name string, o chatIO) error {
			dir, err := config.ChatDir()
			if err != nil {
				return err
			}
			return chatCommandError(cli.New(ctx, name, cli.Options{
				Dir:     dir,
				WorkDir: o.WorkDir,
				Topics:  o.Topics,
				JSON:    o.JSON,
				Stdin:   o.Stdin,
				Stdout:  o.Stdout,
				Stderr:  o.Stderr,
			}))
		},
		chatResume: func(ctx context.Context, nameOrID string, o chatIO) error {
			dir, err := config.ChatDir()
			if err != nil {
				return err
			}
			return chatCommandError(cli.Resume(ctx, nameOrID, cli.Options{
				Dir:    dir,
				JSON:   o.JSON,
				Stdin:  o.Stdin,
				Stdout: o.Stdout,
				Stderr: o.Stderr,
			}))
		},
		chatList: func(stdout, stderr io.Writer, asJSON bool) error {
			dir, err := config.ChatDir()
			if err != nil {
				return err
			}
			return runChatList(dir, stdout, stderr, asJSON)
		},
		chatRename: func(nameOrID, newName string) error {
			dir, err := config.ChatDir()
			if err != nil {
				return err
			}
			return chat.Rename(dir, nameOrID, newName)
		},
		chatDelete: func(nameOrID string) error {
			dir, err := config.ChatDir()
			if err != nil {
				return err
			}
			return chat.Delete(dir, nameOrID)
		},

		relayUsersFile:       relayUsersFileForLevel,
		relayConnectSettings: relayConnectSettingsForLevel,
		relayList:            relayList,
		relayAddUser:         relayusers.AddUser,
		relaySetDisabled:     relayusers.SetDisabled,
		relayRemoveUser:      relayusers.RemoveUser,
		relayIssueKey:        relayusers.IssueKey,
		relayStatusFile: func(euid int) (string, error) {
			paths, err := relayRunPaths(euid)
			if err != nil {
				return "", err
			}
			return paths.StatusFile, nil
		},
		relayWaitAdopted: relay.WaitAdopted,
		relayRevokeKey:   relayusers.RevokeKey,
		relayPaths:       relayRunPaths,
		relayUsage:       relay.UsageForListing,

		relayConfigPaths: relayPathsForLevel,
		relayConfigList:  relay.ListConfigValues,
		relayConfigGet:   relay.GetConfigValue,
		relayConfigSet:   relay.SetConfigValue,
	}
	return d
}

// chatCommandError turns an error chat already wrote where it belongs into a
// silent failure, so the command line prints nothing for it.
func chatCommandError(err error) error {
	if err != nil && errors.Is(err, cli.ErrReported) {
		return &exitError{code: exitFailure}
	}
	return err
}

// relayHome returns the home directory of the level euid selects: empty for
// root, otherwise os.UserHomeDir, which must be absolute.
func relayHome(euid int) (string, error) {
	if euid == 0 {
		return "", nil
	}
	h, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot determine the home directory: %w", err)
	}
	if !filepath.IsAbs(h) {
		return "", fmt.Errorf("cannot determine the home directory: %q is not an absolute path", h)
	}
	return h, nil
}

// relayRunPaths returns the files of the relay service for euid, with the
// runtime files under the account's runtime directory.
func relayRunPaths(euid int) (relay.Paths, error) {
	level, err := relay.LevelFor(euid)
	if err != nil {
		return relay.Paths{}, err
	}
	home, runtimeDir, err := relayPathsInputs(level, euid)
	if err != nil {
		return relay.Paths{}, err
	}
	return relay.PathsFor(level, home, runtimeDir), nil
}

// relayPathsInputs resolves the home and runtime directory PathsFor needs at
// level. The system level uses neither.
func relayPathsInputs(level relay.Level, euid int) (home, runtimeDir string, err error) {
	if level == relay.LevelSystem {
		return "", "", nil
	}
	home, err = relayHome(euid)
	if err != nil {
		return "", "", err
	}
	return home, service.RuntimeDir(euid), nil
}

// relayPathsForLevel returns the relay files of the level euid selects.
func relayPathsForLevel(euid int) (relay.Paths, error) {
	level, err := relay.LevelFor(euid)
	if err != nil {
		return relay.Paths{}, err
	}
	home := ""
	if level == relay.LevelUser {
		if home, err = relayHome(euid); err != nil {
			return relay.Paths{}, err
		}
	}
	return relay.PathsFor(level, home, ""), nil
}

// relayUsersFileForLevel resolves the users and keys file of the level euid
// selects.
func relayUsersFileForLevel(euid int) (relay.Level, string, error) {
	paths, err := relayPathsForLevel(euid)
	if err != nil {
		return relay.LevelUser, "", err
	}
	return paths.Level, paths.UsersFile, nil
}

// relayConnectSettingsForLevel resolves the configuration file of the level euid
// selects and reads its relay.address and relay.tls. A resolution failure
// returns an empty path.
func relayConnectSettingsForLevel(euid int) (string, relay.ConnectSettings, error) {
	paths, err := relayPathsForLevel(euid)
	if err != nil {
		return "", relay.ConnectSettings{}, err
	}
	settings, err := relay.ReadConnectSettings(paths.ConfigFile)
	return paths.ConfigFile, settings, err
}

func relayList(path string) ([]relayUserRow, []relayKeyRow, error) {
	file, err := relayusers.Load(path)
	if err != nil {
		return nil, nil, err
	}
	users := make([]relayUserRow, 0, len(file.Users))
	var keys []relayKeyRow
	for _, user := range file.Users {
		active := 0
		for _, key := range user.Keys {
			if key.Revoked.IsZero() {
				active++
			}
			keys = append(keys, relayKeyRow{
				ID:      key.ID,
				User:    user.Name,
				Note:    key.Note,
				Created: key.Created,
				Revoked: key.Revoked,
			})
		}
		users = append(users, relayUserRow{
			Name:     user.Name,
			Disabled: user.Disabled,
			Note:     user.Note,
			Keys:     active,
		})
	}
	return users, keys, nil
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
	case errors.Is(err, broker.ErrRuntimeDir):
		return failRuntimeDir
	case errors.Is(err, broker.ErrInvalidListen):
		return failInvalidListen
	default:
		return failOther
	}
}

// classifyRelayErr maps a relay startup error to its exit-code family. Run
// wraps every sentinel with its cause, so the checks must use errors.Is.
func classifyRelayErr(err error) startFailure {
	switch {
	case errors.Is(err, relay.ErrAlreadyRunning):
		return failAlreadyRunning
	case errors.Is(err, relay.ErrListenUnavailable):
		return failListenUnavailable
	case errors.Is(err, relay.ErrInvalidConfig):
		return failInvalidConfig
	case errors.Is(err, relay.ErrRuntimeDir):
		return failRuntimeDir
	default:
		return failOther
	}
}
