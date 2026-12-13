package transfer

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// EngineConfig configures one agent's file-transfer engine.
type EngineConfig struct {
	// Local returns the registered local client and agent id, or ok false.
	// The engine reads it for each send, so a re-registration takes effect.
	Local func() (localpb.LocalClient, string, bool)
	// WorkDir is the process's working directory.
	WorkDir string
	// NeverSend is ClientOptions.NeverSend, added to the policy's list.
	NeverSend []string
	// AcceptOffers is true when the program's Handler implements FileHandler;
	// otherwise every offer that passes the policy is declined not_supported.
	AcceptOffers bool
	// Log receives the engine's warnings; nil discards them.
	Log *slog.Logger
	// OnEvent receives each report in order, with no engine lock held.
	OnEvent func(Event)
}

// Engine is one agent's table of file transfers.
type Engine struct {
	cfg EngineConfig
	log *slog.Logger

	mu      sync.Mutex
	entries map[string]*entry
	seq     int64
	closed  bool

	reportMu   sync.Mutex
	reportQ    []Event
	reportWake chan struct{}
	reportStop chan struct{}
	reportDone chan struct{}
}

// entry is one transfer's table row.
type entry struct {
	offerID  string
	peer     string
	incoming bool
	seq      int64

	state           State
	reason          string
	securityWarning bool
	localPath       string

	// offer is the received offer on the incoming side; it is nil on the
	// outgoing side, which keeps the source instead.
	offer *localpb.FileOffer
	// source is the open outgoing file.
	source *Source
	// inline is the outgoing hashed buffer for an inline delivery.
	inline []byte
	// dir is the receiving directory opened for this transfer.
	dir *ReceiveDir
	// reservation is the counted size before the part file exists.
	reservation *Reservation
	// part is the locked part file of an accepted incoming transfer.
	part *Part
	// token is the receive token: issued on the incoming side, received in the
	// accept on the outgoing side.
	token []byte
	// The message ids of the file messages this transfer sent, kept so that a
	// resend keeps the same id. A message not yet sent has an empty id.
	offerMsgID   string
	acceptMsgID  string
	declineMsgID string
	contentMsgID string
	resultMsgID  string

	size   int64
	bytes  int64
	sha256 string
	// expires is when the offer's lifetime ends, if the engine holds it.
	expires time.Time

	srcInfo   *SourceInfo
	localInfo *LocalInfo
}

// NewEngine builds an engine and starts its report goroutine.
func NewEngine(cfg EngineConfig) *Engine {
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	e := &Engine{
		cfg:        cfg,
		log:        log,
		entries:    make(map[string]*entry),
		reportWake: make(chan struct{}, 1),
		reportStop: make(chan struct{}),
		reportDone: make(chan struct{}),
	}
	go e.reportLoop()
	return e
}

// reportLoop hands reports to OnEvent in the order they were enqueued.
func (e *Engine) reportLoop() {
	defer close(e.reportDone)
	for {
		e.reportMu.Lock()
		if len(e.reportQ) == 0 {
			e.reportMu.Unlock()
			select {
			case <-e.reportWake:
				continue
			case <-e.reportStop:
				e.drainReports()
				return
			}
		}
		ev := e.reportQ[0]
		e.reportQ = e.reportQ[1:]
		e.reportMu.Unlock()
		e.deliver(ev)
	}
}

// drainReports delivers the reports still queued when the engine closes.
func (e *Engine) drainReports() {
	for {
		e.reportMu.Lock()
		if len(e.reportQ) == 0 {
			e.reportMu.Unlock()
			return
		}
		ev := e.reportQ[0]
		e.reportQ = e.reportQ[1:]
		e.reportMu.Unlock()
		e.deliver(ev)
	}
}

func (e *Engine) deliver(ev Event) {
	if e.cfg.OnEvent != nil {
		e.cfg.OnEvent(ev)
	}
}

// enqueueReport appends ev to the report queue, dropping it after Close.
func (e *Engine) enqueueReport(ev Event) {
	e.reportMu.Lock()
	e.reportQ = append(e.reportQ, ev)
	e.reportMu.Unlock()
	select {
	case e.reportWake <- struct{}{}:
	default:
	}
}

// Close ends every transfer locally and stops the engine. It sends no file
// message; #865 adds the messages sent at close.
func (e *Engine) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	finished := make([]*entry, 0, len(e.entries))
	for _, ent := range e.entries {
		finished = append(finished, ent)
	}
	e.entries = make(map[string]*entry)
	e.mu.Unlock()

	for _, ent := range finished {
		e.cleanupEntry(ent)
	}
	close(e.reportStop)
	<-e.reportDone
}

// cleanupEntry releases one entry's file resources.
func (e *Engine) cleanupEntry(ent *entry) {
	if ent.part != nil {
		_ = ent.part.Abort()
		ent.part = nil
	}
	if ent.reservation != nil {
		ent.reservation.Release()
		ent.reservation = nil
	}
	if ent.dir != nil {
		_ = ent.dir.Close()
		ent.dir = nil
	}
	if ent.source != nil {
		_ = ent.source.Close()
		ent.source = nil
	}
}

// Transfers returns the agent's transfers, newest first.
func (e *Engine) Transfers() List {
	e.mu.Lock()
	list := make([]*entry, 0, len(e.entries))
	for _, ent := range e.entries {
		list = append(list, ent)
	}
	e.mu.Unlock()
	sort.Slice(list, func(i, j int) bool { return list[i].seq > list[j].seq })

	var out List
	for _, ent := range list {
		t := snapshot(ent)
		if ent.incoming {
			out.Incoming = append(out.Incoming, t)
		} else {
			out.Outgoing = append(out.Outgoing, t)
		}
	}
	return out
}

// addLocked records ent in the table, giving it the next sequence number; the
// caller holds e.mu.
func (e *Engine) addLocked(ent *entry) {
	e.seq++
	ent.seq = e.seq
	e.entries[ent.offerID] = ent
}

// lookup returns the entry holding offerID, or nil.
func (e *Engine) lookup(offerID string) *entry {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.entries[offerID]
}

// snapshot builds a Transfer from one entry. The caller holds e.mu or the
// entry is no longer shared.
func snapshot(ent *entry) Transfer {
	t := Transfer{
		OfferID:         ent.offerID,
		Peer:            ent.peer,
		Incoming:        ent.incoming,
		Size:            ent.size,
		Bytes:           ent.bytes,
		SHA256:          ent.sha256,
		Reason:          ent.reason,
		LocalPath:       ent.localPath,
		State:           ent.state,
		SecurityWarning: ent.securityWarning,
	}
	if ent.incoming {
		if ent.offer != nil {
			t.Name = ent.offer.GetName()
		}
	} else if ent.source != nil {
		t.Name = ent.source.name
	}
	return t
}

// eventLocked builds the report for one transition; the caller holds e.mu.
func (e *Engine) eventLocked(ent *entry, kind EventKind) Event {
	return Event{
		Kind:     kind,
		Transfer: snapshot(ent),
		Source:   ent.srcInfo,
		Local:    ent.localInfo,
	}
}

// transitionLocked moves ent to state, records the reason, and enqueues the
// report kind when kind is not zero; the caller holds e.mu. A transition after
// Close is dropped.
func (e *Engine) transitionLocked(ent *entry, state State, kind EventKind) {
	if e.closed {
		return
	}
	ent.state = state
	if kind != 0 {
		e.enqueueReport(e.eventLocked(ent, kind))
	}
}

// failLocked ends ent failed with reason, sets the security warning from the
// reason, and reports kind; the caller holds e.mu.
func (e *Engine) failLocked(ent *entry, reason string, kind EventKind) {
	ent.reason = reason
	ent.securityWarning = securityReason(reason)
	e.transitionLocked(ent, StateFailed, kind)
}

// securityReason reports whether reason names a security failure.
func securityReason(reason string) bool {
	switch reason {
	case "token_rejected", "size_mismatch", "checksum_mismatch":
		return true
	}
	return false
}

// newEntryID draws a random canonical version 4 UUID never held by a listed
// transfer; the caller holds e.mu.
func (e *Engine) newEntryIDLocked() string {
	for {
		id := randomUUID()
		if _, taken := e.entries[id]; !taken {
			return id
		}
	}
}

// randomUUID returns a random canonical version 4 UUID in lowercase.
func randomUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand never fails in practice; a zero id would still be a
		// canonical UUID and the caller retries a collision.
		return "00000000-0000-4000-8000-000000000000"
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

// local returns the registered local client and agent id.
func (e *Engine) local() (localpb.LocalClient, string, bool) {
	if e.cfg.Local == nil {
		return nil, "", false
	}
	return e.cfg.Local()
}
