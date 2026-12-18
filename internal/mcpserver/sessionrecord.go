package mcpserver

import (
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/inbox"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// sessionRecord is the part of the session's registry record the adapter uses.
type sessionRecord struct {
	Name    string
	NameErr *envelope.NameError
	Status  localpb.AgentStatus
	Parked  bool
}

// sessionEventKind names what happened to the session's registry record.
type sessionEventKind int

const (
	// sessionFound is the first event, after a complete record for the socket appears.
	sessionFound sessionEventKind = iota
	// sessionChanged follows a reread whose name, name error, status or parked
	// mark differs.
	sessionChanged
	// sessionEnded is the last event; the record is gone or names another socket.
	sessionEnded
)

// sessionEvent reports a change to the session's own registry record. Record is
// set for sessionFound and sessionChanged and is the zero value for sessionEnded.
type sessionEvent struct {
	Kind   sessionEventKind
	Record sessionRecord
}

// sessionWatchOptions carries the two seams tests shorten: how long a failed
// inbox.Watch waits before it is retried, and the watch itself.
type sessionWatchOptions struct {
	retryInterval time.Duration
	install       func(configDir string, onChange func(int)) (stop func(), err error)
}

// sessionWatch follows the session's own registry record at socketPath under
// configDir. onEvent runs serially, in event order, and may run on the goroutine
// that called Refresh; it must not call Stop.
type sessionWatch struct {
	configDir  string
	socketPath string
	log        *slog.Logger
	onEvent    func(sessionEvent)
	opts       sessionWatchOptions

	mu        sync.Mutex
	stopped   bool
	found     bool
	ended     bool
	dir       string
	pid       int
	last      sessionRecord
	protocols map[int]bool

	stopOnce  sync.Once
	stopCh    chan struct{}
	done      chan struct{}
	watchMu   sync.Mutex
	watchStop func()
	watchErr  string
}

// watchSession looks the record up at once and keeps watching; it never blocks
// on the registry. A failure to install the watch is retried every second.
func watchSession(configDir, socketPath string, log *slog.Logger, onEvent func(sessionEvent)) *sessionWatch {
	return newSessionWatch(configDir, socketPath, log, onEvent, sessionWatchOptions{
		retryInterval: time.Second,
		install:       inbox.Watch,
	})
}

func newSessionWatch(configDir, socketPath string, log *slog.Logger, onEvent func(sessionEvent), opts sessionWatchOptions) *sessionWatch {
	w := &sessionWatch{
		configDir:  configDir,
		socketPath: socketPath,
		log:        log,
		onEvent:    onEvent,
		opts:       opts,
		protocols:  make(map[int]bool),
		stopCh:     make(chan struct{}),
	}
	// Install the watch before the first lookup so a record written between the
	// lookup and the installation is still reported by the watch.
	stop, err := opts.install(configDir, w.onRegistryEvent)
	if err == nil {
		w.watchStop = stop
		w.Refresh()
		return w
	}
	w.logWatchFailure(err)
	w.done = make(chan struct{})
	go w.retryWatch()
	w.Refresh()
	return w
}

// Refresh rereads the record, or looks it up while it has not been found yet,
// now, as a registry event would, and returns after onEvent has run.
func (w *sessionWatch) Refresh() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.ended {
		return
	}
	w.refreshLocked()
}

// Stop ends the watch and returns after the last onEvent call has returned. It
// is safe to call more than once; later calls wait for the first to finish.
func (w *sessionWatch) Stop() {
	w.stopOnce.Do(func() {
		w.mu.Lock()
		w.stopped = true
		w.mu.Unlock()

		close(w.stopCh)

		w.watchMu.Lock()
		stop := w.watchStop
		w.watchStop = nil
		w.watchMu.Unlock()
		if stop != nil {
			stop()
		}

		if w.done != nil {
			<-w.done
		}
	})
}

func (w *sessionWatch) onRegistryEvent(pid int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.ended {
		return
	}
	if w.found && pid != 0 && pid != w.pid {
		return
	}
	w.refreshLocked()
}

func (w *sessionWatch) refreshLocked() {
	if !w.found {
		s, err := inbox.Lookup(w.configDir, w.socketPath)
		if err != nil {
			w.handleReadErrorLocked(err)
			return
		}
		w.dir = s.ConfigDir
		w.pid = s.PID
		w.found = true
		w.logProtocolLocked(s)
		w.last = readSessionRecord(s)
		w.onEvent(sessionEvent{Kind: sessionFound, Record: w.last})
		return
	}

	s, err := inbox.Reread(inbox.Session{ConfigDir: w.dir, PID: w.pid})
	if err != nil {
		w.handleReadErrorLocked(err)
		return
	}
	if s.SocketPath != w.socketPath {
		w.ended = true
		w.onEvent(sessionEvent{Kind: sessionEnded})
		return
	}
	w.logProtocolLocked(s)
	record := readSessionRecord(s)
	if sameSessionRecord(record, w.last) {
		return
	}
	w.last = record
	w.onEvent(sessionEvent{Kind: sessionChanged, Record: record})
}

func (w *sessionWatch) handleReadErrorLocked(err error) {
	switch {
	case errors.Is(err, inbox.ErrPartial):
		return
	case errors.Is(err, inbox.ErrNoRecord):
		if w.found {
			w.ended = true
			w.onEvent(sessionEvent{Kind: sessionEnded})
		}
	default:
		if w.log != nil {
			w.log.Warn("cannot read the session record", "error", err)
		}
	}
}

func (w *sessionWatch) retryWatch() {
	defer close(w.done)
	for {
		select {
		case <-w.stopCh:
			return
		default:
		}

		stop, err := w.opts.install(w.configDir, w.onRegistryEvent)
		if err != nil {
			w.logWatchFailure(err)
			select {
			case <-w.stopCh:
				return
			case <-time.After(w.opts.retryInterval):
				continue
			}
		}

		w.watchMu.Lock()
		w.watchStop = stop
		w.watchMu.Unlock()
		// Reconcile changes the watch could not report while it was not installed.
		w.Refresh()

		<-w.stopCh
		stop()
		return
	}
}

func (w *sessionWatch) logWatchFailure(err error) {
	w.watchMu.Lock()
	text := err.Error()
	changed := text != w.watchErr
	if changed {
		w.watchErr = text
	}
	w.watchMu.Unlock()
	if changed && w.log != nil {
		w.log.Warn("cannot watch the session registry", "error", err)
	}
}

func (w *sessionWatch) logProtocolLocked(s inbox.Session) {
	p := s.PeerProtocol
	if p == 0 || p == 1 || w.protocols[p] {
		return
	}
	w.protocols[p] = true
	if w.log != nil {
		w.log.Warn("session_protocol_unrecognized", "pid", s.PID, "peer_protocol", p, "supported", 1)
	}
}

func readSessionRecord(s inbox.Session) sessionRecord {
	record := sessionRecord{
		Name:   envelope.NormalizeName(s.Name),
		Status: sessionStatus(s.Status),
		Parked: s.Parked,
	}
	if err := envelope.CheckName(record.Name); err != nil {
		record.NameErr, _ = err.(*envelope.NameError)
	}
	return record
}

func sessionStatus(status string) localpb.AgentStatus {
	switch status {
	case "idle":
		return localpb.AgentStatus_AGENT_STATUS_IDLE
	case "busy":
		return localpb.AgentStatus_AGENT_STATUS_BUSY
	case "waiting":
		return localpb.AgentStatus_AGENT_STATUS_WAITING
	case "shell":
		return localpb.AgentStatus_AGENT_STATUS_SHELL
	default:
		return localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED
	}
}

func sameSessionRecord(a, b sessionRecord) bool {
	if a.Name != b.Name || a.Status != b.Status || a.Parked != b.Parked {
		return false
	}
	if (a.NameErr == nil) != (b.NameErr == nil) {
		return false
	}
	return a.NameErr == nil || a.NameErr.Rule == b.NameErr.Rule
}
