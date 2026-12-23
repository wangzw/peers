package main

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/update"
)

type brokerOptions struct {
	Listen        string
	AllowDegraded bool
	Version       string
	LogOutput     io.Writer
}

// startFailure classifies a Broker startup error. The zero value is failOther,
// so an unclassified error exits with the generic failure code.
type startFailure int

const (
	failOther startFailure = iota
	failAlreadyRunning
	failListenUnavailable
	failInvalidConfig
	failRuntimeDir
	failInvalidListen
)

// Process exit codes, split by cause so a service manager and the subprocess
// tests can tell the failures apart.
const (
	exitOK             = 0
	exitFailure        = 1
	exitUsage          = 2
	exitAlreadyRunning = 3
	// exitServiceDegraded reports an installed and running service whose Broker
	// runs degraded; it shares 3 with exitAlreadyRunning, which belongs to the
	// broker command.
	exitServiceDegraded   = 3
	exitListenUnavailable = 4
	exitInvalidConfig     = 5
	// 6 is unassigned.
	exitRuntimeDir = 8
)

func exitCodeFor(f startFailure) int {
	switch f {
	case failAlreadyRunning:
		return exitAlreadyRunning
	case failListenUnavailable:
		return exitListenUnavailable
	case failInvalidConfig:
		return exitInvalidConfig
	case failRuntimeDir:
		return exitRuntimeDir
	case failInvalidListen:
		return exitUsage
	default:
		return exitFailure
	}
}

// deps holds the upstream capabilities the command line needs; each is a
// function so a test can substitute a stub.
type deps struct {
	euid func() int

	runBroker         func(ctx context.Context, o brokerOptions) error
	runRelay          func(ctx context.Context, version string) error
	classifyBrokerErr func(err error) startFailure

	// protocolVersions is the local and link protocol version the handshake
	// uses; the mcp command passes one local version to both the embedded
	// Broker and the MCP server.
	protocolVersions func() (local, link uint32)
	// startEmbedded starts the embedded Broker; it returns at once, and its
	// failures reach tool calls through DialLocal.
	startEmbedded func(ctx context.Context, o broker.EmbeddedOptions) mcpEmbeddedBroker
	runMCP        func(ctx context.Context, o mcpRunOptions) error

	runStatus        func(ctx context.Context, stdout io.Writer, asJSON bool) error
	runAudit         func(ctx context.Context, stdout io.Writer, limit uint32, asJSON bool) error
	runSetOnline     func(ctx context.Context, online bool, stdout io.Writer) error
	serviceInstalled func(level service.Level) (bool, error)

	// findBroker is the account-based selector; realDeps sets it to findBroker
	// of wire.go.
	findBroker termcmd.Selector
	// openDir opens persistence directory dir, an absolute path, with
	// broker.OpenDir logging to stderr, and returns a termcmd.Selector whose
	// socket path is dir and whose dialer reaches (*broker.Dir).DialLocal, and
	// done, which closes the Dir. In a peers_testenv build it then waits until
	// the path PEERS_TEST_DIR_HOLD names exists.
	openDir func(ctx context.Context, dir string, stderr io.Writer) (sel termcmd.Selector, done func(), err error)

	initDir func(dir, alias string) (fingerprint string, err error)

	runConfigGet func(ctx context.Context, sel termcmd.Selector, key string, stdout io.Writer, asJSON bool) error
	runConfigSet func(ctx context.Context, sel termcmd.Selector, key, value string, stdout io.Writer) error

	// The relay entry commands' seams: the running Broker's relay status, the
	// relays file's reader and editor, the files each mode uses, the clock the
	// adoption and outcome waits use, and the key input's terminal check and line
	// read.
	relayStatus         func(ctx context.Context) (termcmd.RelayStatus, error)
	relayRead           func(files config.RelayFiles) (*config.RelayEntries, error)
	relayEdit           func(files config.RelayFiles, edit func(*config.RelayEntries) error) (string, error)
	relayFiles          func(mode config.Mode) (config.RelayFiles, error)
	now                 func() time.Time
	sleep               func(time.Duration)
	terminalInput       func(io.Reader) bool
	readTerminalLine    func(io.Reader) (string, error)
	runPairingKeyCreate func(ctx context.Context, lifetime time.Duration, stdout io.Writer, asJSON bool) error
	runPeerList         func(ctx context.Context, sel termcmd.Selector, stdout io.Writer, asJSON bool) error
	runPeerConnect      func(ctx context.Context, address, key string, stdout io.Writer, asJSON bool) error
	runPeerRedial       func(ctx context.Context, broker string, stdout io.Writer, asJSON bool) error
	runPeerDisconnect   func(ctx context.Context, sel termcmd.Selector, broker string, stdout io.Writer) error
	peerNames           func(ctx context.Context) ([]string, error)

	// The card commands take findBroker as their selector parameter.
	runCardExport func(ctx context.Context, sel termcmd.Selector, stdout io.Writer, asJSON bool) error
	runPeerAdd    func(ctx context.Context, sel termcmd.Selector, card, role string, stdout io.Writer, asJSON bool) error

	// The address command's seams: this Broker's alias and fingerprint from
	// Status, and its paired Brokers with the alias each is shown under.
	localAddressBroker   func(ctx context.Context) (termcmd.AddressBroker, error)
	pairedAddressBrokers func(ctx context.Context) ([]termcmd.AddressBroker, error)

	updateAPIBase func() string
	updateRun     func(ctx context.Context, o update.RunOptions) (update.Outcome, error)

	chatNew    func(ctx context.Context, name string, o chatIO) error
	chatResume func(ctx context.Context, nameOrID string, o chatIO) error
	chatList   func(stdout, stderr io.Writer, asJSON bool) error
	chatRename func(nameOrID, newName string) error
	chatDelete func(nameOrID string) error

	// The relay seam: relayUsersFile resolves the users and keys file of the
	// level the effective uid selects, and the rest edit or read that file.
	relayUsersFile func(euid int) (relay.Level, string, error)
	// relayConnectSettings resolves the relay configuration file of the same
	// level and reads its relay.address and relay.tls, for the hint the
	// key-issuing commands print.
	relayConnectSettings func(euid int) (configFile string, settings relay.ConnectSettings, err error)
	relayList            func(path string) ([]relayUserRow, []relayKeyRow, error)
	relayAddUser         func(path, name, note string, k *relayusers.IssueRequest) (*relayusers.Issued, error)
	relaySetDisabled     func(path, name string, disabled bool) (changed bool, digest string, err error)
	relayRemoveUser      func(path, name string) (removedKeys int, digest string, err error)
	relayIssueKey        func(path, user, note, keyFile string) (relayusers.Issued, error)
	relayStatusFile      func(euid int) (string, error)
	relayPaths           func(euid int) (relay.Paths, error)
	relayUsage           func(paths relay.Paths) relay.UsageListing
	relayWaitAdopted     func(ctx context.Context, req relay.AdoptionRequest) (relay.AdoptionResult, error)
	relayRevokeKey       func(path, id string) (relayusers.Revoked, error)

	// The relay config commands' seams: the paths of the level euid selects and
	// the functions that list, read and change one key of its configuration
	// file.
	relayConfigPaths func(euid int) (relay.Paths, error)
	relayConfigList  func(path, defaultDataDir string) ([]relay.ConfigEntry, error)
	relayConfigGet   func(path, defaultDataDir, key string) (relay.ConfigEntry, error)
	relayConfigSet   func(path, defaultDataDir, key, value string) (relay.ConfigChange, error)
}

// mcpRunOptions is what the mcp command hands the MCP server runner.
type mcpRunOptions struct {
	// EmbeddedDial reaches this process's embedded Broker; nil makes the
	// server select a Broker.
	EmbeddedDial         func(ctx context.Context) (net.Conn, error)
	LocalProtocolVersion uint32
	// AgentType is the parsed --agent-type value.
	AgentType string
	// NeverSend is the embedded Broker's persistence directory, which the
	// session's agents never send; nil without one.
	NeverSend []string
	// StartupNotice reports the startup notice of the embedded Broker, wired to
	// its PairNotice; nil without an embedded Broker.
	StartupNotice func() (text string, ok bool)
	// StartupPending reports whether the embedded Broker's headless pairing is
	// in progress, wired to its PairPending; nil without an embedded Broker.
	StartupPending func() (text string, pending bool)
	// StartupWait waits for the embedded Broker's headless pairing to end,
	// wired to its WaitPairOutcome; nil without an embedded Broker.
	StartupWait func(ctx context.Context)
}

// mcpEmbeddedBroker is a started embedded Broker as the mcp command uses it.
type mcpEmbeddedBroker interface {
	DialLocal(ctx context.Context) (net.Conn, error)
	PairNotice() (text string, ok bool)
	PairPending() (text string, pending bool)
	WaitPairOutcome(ctx context.Context)
	Stop()
}

type relayUserRow struct {
	Name     string
	Disabled bool
	Note     string
	Keys     int
}

type relayKeyRow struct {
	ID, User, Note string
	Created        time.Time
	Revoked        time.Time
}

// chatIO carries the chat commands' inputs to the wired functions. WorkDir is
// the directory new reads the default topic from and is empty for resume.
// Topics are the topics new stores as the session's first membership; resume
// has none.
type chatIO struct {
	WorkDir string
	JSON    bool
	Topics  []string
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
}
