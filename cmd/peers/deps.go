package main

import (
	"context"
	"io"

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
	failInSession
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
	exitInSession         = 6
	exitRuntimeDir        = 8
)

func exitCodeFor(f startFailure) int {
	switch f {
	case failAlreadyRunning:
		return exitAlreadyRunning
	case failListenUnavailable:
		return exitListenUnavailable
	case failInvalidConfig:
		return exitInvalidConfig
	case failInSession:
		return exitInSession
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
	classifyBrokerErr func(err error) startFailure
	runMCP            func(ctx context.Context) error

	runStatus        func(ctx context.Context, stdout io.Writer) error
	runAudit         func(ctx context.Context, stdout io.Writer, limit uint32) error
	runSetOnline     func(ctx context.Context, online bool, stdout io.Writer) error
	serviceInstalled func(level service.Level) (bool, error)

	runConfigGet        func(ctx context.Context, key string, stdout io.Writer) error
	runConfigSet        func(ctx context.Context, key, value string, stdout io.Writer) error
	runPairingKeyCreate func(ctx context.Context, stdout io.Writer) error
	runPeerList         func(ctx context.Context, stdout io.Writer) error
	runPeerConnect      func(ctx context.Context, address, key, alias string, stdout io.Writer) error
	runPeerDisconnect   func(ctx context.Context, broker string, stdout io.Writer) error
	peerNames           func(ctx context.Context) ([]string, error)

	updateAPIBase func() string
	updateRun     func(ctx context.Context, o update.RunOptions) (update.Outcome, error)

	chatNew    func(ctx context.Context, name string, o chatIO) error
	chatResume func(ctx context.Context, nameOrID string, o chatIO) error
	chatList   func(stdout, stderr io.Writer) error
	chatRename func(nameOrID, newName string) error
	chatDelete func(nameOrID string) error
}

// chatIO carries the chat commands' inputs to the wired functions. WorkDir is
// the directory new reads the default topic from and is empty for resume.
type chatIO struct {
	WorkDir string
	JSON    bool
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
}
