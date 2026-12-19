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
	PID       int
	Name      string
	NameErr   *envelope.NameError
	Status    localpb.AgentStatus
	Parked    bool
	SessionID string
	StartedAt time.Time
	JobID     string
}

// sessionEventKind names what happened to the session's registry record.
type sessionEventKind int

const (
	// sessionFound is the first event, after a complete record for the socket appears.
	sessionFound sessionEventKind = iota
	// sessionChanged follows a reread whose name, name error, status, parked
	// mark, session id or start time differs.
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

// defaultSessionScanInterval is the scan interval used before a completion
// carries one and when a completion carries none or one that is not positive.
const defaultSessionScanInterval = 30 * time.Second

// scanTicker is the periodic scan's ticker. It is an interface so a test can
// drive the scan without a real timer; a *time.Ticker a test builds by hand
// panics on Reset.
type scanTicker interface {
	C() <-chan time.Time
	Reset(time.Duration)
	Stop()
}

// wallTicker adapts *time.Ticker to scanTicker.
type wallTicker struct {
	*time.Ticker
}

func (t wallTicker) C() <-chan time.Time { return t.Ticker.C }

// sessionWatchOptions carries the seams tests shorten or drive: how long a
// failed inbox.Watch waits before it is retried, the watch itself, the scan
// interval before the first completion and the ticker's constructor.
type sessionWatchOptions struct {
	retryInterval time.Duration
	install       func(configDir string, onChange func(int)) (stop func(), err error)
	scanInterval  time.Duration
	newTicker     func(time.Duration) scanTicker
}

// withDefaults fills every field left zero with its production value.
func (o sessionWatchOptions) withDefaults() sessionWatchOptions {
	if o.retryInterval == 0 {
		o.retryInterval = time.Second
	}
	if o.install == nil {
		o.install = inbox.Watch
	}
	if o.scanInterval <= 0 {
		o.scanInterval = defaultSessionScanInterval
	}
	if o.newTicker == nil {
		o.newTicker = func(d time.Duration) scanTicker { return wallTicker{time.NewTicker(d)} }
	}
	return o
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
	scanDone  chan struct{}
	ticker    scanTicker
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
		scanInterval:  defaultSessionScanInterval,
		newTicker:     func(d time.Duration) scanTicker { return wallTicker{time.NewTicker(d)} },
	})
}

func newSessionWatch(configDir, socketPath string, log *slog.Logger, onEvent func(sessionEvent), opts sessionWatchOptions) *sessionWatch {
	opts = opts.withDefaults()
	w := &sessionWatch{
		configDir:  configDir,
		socketPath: socketPath,
		log:        log,
		onEvent:    onEvent,
		opts:       opts,
		protocols:  make(map[int]bool),
		stopCh:     make(chan struct{}),
		scanDone:   make(chan struct{}),
		ticker:     opts.newTicker(opts.scanInterval),
	}
	go w.scanLoop()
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

		if w.ticker != nil {
			w.ticker.Stop()
		}

		w.watchMu.Lock()
		stop := w.watchStop
		w.watchStop = nil
		w.watchMu.Unlock()
		if stop != nil {
			stop()
		}

		if w.scanDone != nil {
			<-w.scanDone
		}
		if w.done != nil {
			<-w.done
		}
	})
}

// scanLoop rereads the record on each tick, serialized with the watch's
// callbacks by w.mu. It stops when the watch stops or the session ends.
func (w *sessionWatch) scanLoop() {
	defer close(w.scanDone)
	for {
		select {
		case <-w.stopCh:
			return
		case <-w.ticker.C():
			w.mu.Lock()
			if w.stopped || w.ended {
				w.mu.Unlock()
				return
			}
			w.refreshLocked()
			w.mu.Unlock()
		}
	}
}

// resetScanInterval restarts the periodic scan's timer; a duration that is not
// positive restarts it at the default of 30 seconds. It does not take w.mu: the
// controller calls it under its own lock, which watch callbacks take after
// w.mu, so taking w.mu here would invert the lock order.
func (w *sessionWatch) resetScanInterval(d time.Duration) {
	if d <= 0 {
		d = defaultSessionScanInterval
	}
	w.ticker.Reset(d)
}

// ResetScanInterval is resetScanInterval as the identitySource interface
// presents it to the registration controller.
func (w *sessionWatch) ResetScanInterval(d time.Duration) {
	w.resetScanInterval(d)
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
		PID:       s.PID,
		Name:      envelope.NormalizeName(s.Name),
		Status:    sessionStatus(s.Status),
		Parked:    s.Parked,
		SessionID: s.SessionID,
		StartedAt: s.StartedAt,
		JobID:     s.JobID,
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
	if a.Name != b.Name || a.Status != b.Status || a.Parked != b.Parked ||
		a.SessionID != b.SessionID || !a.StartedAt.Equal(b.StartedAt) {
		return false
	}
	if (a.NameErr == nil) != (b.NameErr == nil) {
		return false
	}
	return a.NameErr == nil || a.NameErr.Rule == b.NameErr.Rule
}
