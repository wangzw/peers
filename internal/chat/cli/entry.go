package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"

	"golang.org/x/term"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/internal/chat/linemode"
	"github.com/wangzw/peers/internal/chat/terminal"
	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
)

// callerName is the name a Connector's texts give this program.
const callerName = "peers chat"

// ErrReported marks an error whose cause was already written where it belongs.
// A command line prints nothing for an error that wraps it.
var ErrReported = errors.New("the failure was already reported")

// defaultConnector returns the Connector a run uses when Options.Connector is
// nil. Tests replace it.
var defaultConnector = func() *localclient.Connector {
	return localclient.NewConnectorWith(localclient.ConnectorOptions{Caller: callerName})
}

// defaultTopicsOf looks up the default topics of a directory. Tests replace it.
var defaultTopicsOf = adapter.DefaultTopics

// Options carries the inputs of New and Resume.
type Options struct {
	// Dir is the chat directory.
	Dir string
	// WorkDir is the directory New reads the default topic from; Resume ignores it.
	WorkDir string
	// Topics are the topics New stores as the session's first membership;
	// Resume ignores it.
	Topics []string
	// JSON selects line mode even on a terminal.
	JSON bool
	// Stdin, Stdout and Stderr are the program's standard streams.
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	// Connector reaches the Broker; nil uses one that names peers chat.
	Connector *localclient.Connector
}

// New creates the chat session named name with the default topics of WorkDir
// and runs it as one agent until the program ends.
func New(ctx context.Context, name string, o Options) error {
	if err := envelope.CheckName(name); err != nil {
		return err
	}
	topics, err := topicNames(name, o.Topics)
	if err != nil {
		return err
	}
	store, err := chat.Open(o.Dir)
	if err != nil {
		return err
	}
	defaults := defaultTopicsOf(ctx, o.WorkDir, discardLogger())
	if !defaults.Settled {
		return fmt.Errorf("cannot create chat session %q: git did not report the repository's origin in time; nothing was created, try again", name)
	}
	running, err := store.Create(name, defaults.Topics, topics)
	if err != nil {
		return err
	}
	return run(ctx, running, o, true, defaults)
}

// topicNames checks the topics named with --topic against the topic name rule
// and returns them without repetitions, in the order first given.
func topicNames(sessionName string, values []string) ([]string, error) {
	seen := make(map[string]bool, len(values))
	names := make([]string, 0, len(values))
	for _, value := range values {
		if !envelope.ValidTopicName(value) {
			return nil, fmt.Errorf("cannot create chat session %q: topic name %q must be 1 to 256 bytes of UTF-8 without control characters; nothing was created", sessionName, value)
		}
		if seen[value] {
			continue
		}
		seen[value] = true
		names = append(names, value)
	}
	return names, nil
}

// Resume runs the chat session named or identified by nameOrID until the
// program ends, showing its stored records first.
func Resume(ctx context.Context, nameOrID string, o Options) error {
	store, err := chat.Open(o.Dir)
	if err != nil {
		return err
	}
	running, err := store.Resume(nameOrID)
	if err != nil {
		return err
	}
	return run(ctx, running, o, false, adapter.DefaultTopicsResult{})
}

// run starts the session with the front end the options select, serves input
// until the run ends, then ends the session and restores the terminal.
func run(ctx context.Context, running *chat.Running, o Options, first bool, defaults adapter.DefaultTopicsResult) error {
	connector := o.Connector
	if connector == nil {
		connector = defaultConnector()
	}
	tracked := &trackedWriter{w: o.Stdout}
	line := o.JSON || !isTerminal(o.Stdin)
	var front sessionInterface
	if line {
		front = linemode.New(o.Stdin, tracked)
	} else {
		front = terminal.New(o.Stdin, tracked)
	}
	s := chat.NewEngine(running, peers.NewClient(peers.ClientOptions{
		Connector: connector,
		Logger:    discardLogger(),
	}), front, first, defaults)

	runErr := s.Start(ctx)
	if runErr == nil {
		serveCtx, cancelServe := context.WithCancel(ctx)
		go func() {
			select {
			case <-s.Done():
				cancelServe()
			case <-serveCtx.Done():
			}
		}()
		runErr = front.Serve(serveCtx, s)
		cancelServe()
	}
	if runErr == nil {
		runErr = s.Err()
	}
	s.Stop()
	closeErr := front.Close()
	if runErr != nil {
		return outputFailure(runErr, line, tracked)
	}
	return closeErr
}

// sessionInterface is one way of operating a session: the events it receives and
// the serve and close it offers the entry point.
type sessionInterface interface {
	chat.Events
	Serve(ctx context.Context, e *chat.Engine) error
	Close() error
}

// outputFailure classifies an error of the run. A failed write to standard
// output after line mode wrote its first record is returned already reported;
// any other failed write is returned as a standard-output error.
func outputFailure(err error, line bool, tracked *trackedWriter) error {
	if !tracked.failed() {
		return err
	}
	if line && tracked.recordsWritten() > 0 {
		return fmt.Errorf("%w: %v", ErrReported, err)
	}
	return fmt.Errorf("cannot write to standard output: %w", err)
}

// isTerminal reports whether r is an operating-system file on a terminal.
func isTerminal(r io.Reader) bool {
	f, ok := r.(*os.File)
	return ok && term.IsTerminal(int(f.Fd()))
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// trackedWriter counts the complete writes to standard output and remembers a
// failure, so the run can tell a reported failure from one to print.
type trackedWriter struct {
	w io.Writer

	mu      sync.Mutex
	records int
	fail    bool
}

func (t *trackedWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		t.fail = true
		return n, err
	}
	if n == len(p) {
		t.records++
	}
	return n, nil
}

func (t *trackedWriter) failed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.fail
}

func (t *trackedWriter) recordsWritten() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.records
}
