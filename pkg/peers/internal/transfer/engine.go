package transfer

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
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
	// clock supplies the engine's time and timers; nil uses the system clock.
	clock clock
}

// Engine is one agent's table of file transfers.
type Engine struct {
	cfg    EngineConfig
	log    *slog.Logger
	clock  clock
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	entries map[string]*entry
	seq     int64
	// closed is set when closing begins: no new work, no reports, no timers.
	closed bool
	// done is set once Close has sent the closing messages and freed everything.
	done bool
	// closeCtx bounds the closing messages and any publication in progress.
	closeCtx    context.Context
	closeCancel context.CancelFunc
	// answerCtx carries a completed answer started before closing; the closing
	// bound cancels it, and nothing else does.
	answerCtx    context.Context
	answerCancel context.CancelFunc

	reportMu   sync.Mutex
	reportQ    []Event
	reportWake chan struct{}
	reportStop chan struct{}
	reportDone chan struct{}
	reportGID  atomic.Uint64

	// resendTimers are the armed retries of file messages, kept here so closing
	// stops those of transfers that left the table; an entry leaves the set when
	// its timer fires or its transfer ends.
	resendTimers map[*resendTimer]struct{}

	// bg tracks the engine's background work so Close can wait for it.
	bg sync.WaitGroup
}

// entry is one transfer's table row.
type entry struct {
	offerID  string
	peer     string
	incoming bool
	seq      int64
	// name is the sender's file name, kept after the source closes.
	name string

	// opMu serializes every operation on this entry's file resources (the
	// source, the part file and the receiving directory) and its terminal
	// transition, so a write, a finish and an abort never race each other. It
	// is taken before e.mu and never held across a network call.
	opMu sync.Mutex
	// sendMu orders an outgoing offer's send against a cancel, so a cancelled
	// result never reaches the Broker before the offer it cancels.
	sendMu sync.Mutex
	// offerSent is true once the offer's send attempt may have reached the
	// receiver, so a cancel knows whether to tell it.
	offerSent bool
	// declineArrived is true once a decline for this outgoing offer has arrived,
	// so the offer's own send reports nothing after it.
	declineArrived bool
	// publishing is true while an incoming file is being published; a cancel or
	// a result then cannot end it, so a published file is always reported.
	publishing bool
	// pubDone is closed once a publication in progress finishes.
	pubDone chan struct{}
	// pubTimedOut is set by Close when its bound passed before pubDone closed.
	pubTimedOut bool
	// publishAnswer answers a publication that completed; it stays here until it
	// is sent, so Close can send it after the delivery's own answer was dropped.
	publishAnswer *publishAnswer

	state           State
	reason          string
	securityWarning bool
	localPath       string
	// delivery is the offer's delivery: "inline" or "channel".
	delivery string
	// ended is when the transfer reached a terminal state; zero while active.
	ended time.Time
	// deciding is true from the moment an incoming offer's decision started
	// until it ends, so a concurrent AcceptFile or DeclineFile cannot proceed
	// and the offer's expiry waits for the decision.
	deciding bool
	// declinePending is true while the agent's decline is sent again; the offer's
	// own lifetime still ends it.
	declinePending bool

	// offer is the received offer on the incoming side; it is nil on the
	// outgoing side, which keeps the source instead.
	offer *localpb.FileOffer
	// source is the open outgoing file.
	source *Source
	// direct is the direct-copy state of an eligible same-Broker transfer.
	direct *directState
	// pathWon is the receiving side's direct-copy path choice: "" until one
	// path claims the transfer, then "direct" or "sealed".
	pathWon string
	// directAcked is true on the sender once the receiver's direct handshake
	// acknowledgement arrived.
	directAcked bool
	// directAckDone is closed when the receiver's zero-offset acknowledgement
	// has finished being written; directAckSent records that it was written.
	directAckDone chan struct{}
	directAckSent bool
	// directFull is true on the sender once the receiver reported every byte
	// verified; the resume window no longer runs while the receiver publishes.
	directFull bool
	// acceptKey is the receiver's X25519 public key from a channel accept,
	// kept until a direct-copy attempt falls back to the sealed path.
	acceptKey []byte
	// inline is the outgoing hashed buffer for an inline delivery.
	inline []byte
	// contentMsg is the inline content message this transfer sent, kept for the
	// test hook that repeats it; nil otherwise.
	contentMsg *localpb.FileMessage
	// dir is the receiving directory opened for this transfer.
	dir *ReceiveDir
	// reservation is the counted size before the part file exists.
	reservation *Reservation
	// part is the locked part file of an accepted incoming transfer.
	part *Part
	// token is the receive token: issued on the incoming side, received in the
	// accept on the outgoing side.
	token []byte
	// privateKey is this side's ephemeral X25519 key of a channel transfer.
	privateKey *ecdh.PrivateKey
	// secret is the shared secret of the key agreement, nil before an accept or
	// a Start supplies the other side's key.
	secret []byte
	// session is the sealing state of the current connection, nil between
	// connections.
	session *sealSession
	// conn is the open Transfer stream of a channel transfer.
	conn *channelConn
	// acked is the highest offset the receiver acknowledged on the sender.
	acked uint64
	// sentEnd is the end of the highest Data record the sender sent.
	sentEnd uint64
	// verified is the receiver's verified offset, readable without opMu so the
	// Ack timer never skips a rise.
	verified uint64
	// dataSent is the file data the sender sent in all, across connections.
	dataSent uint64
	// resumes counts the connection restarts the sender counted.
	resumes int
	// starts counts the Start records the sender sent.
	starts int
	// awaitingResult is true once the sender read Done and waits for the result.
	awaitingResult bool
	// lifeDone is closed when the transfer reaches a terminal state, so a
	// channel goroutine waiting out a backoff wakes instead of sleeping on.
	lifeDone chan struct{}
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
	// resumeWindow is the policy's files.resume_window for this transfer.
	resumeWindow time.Duration
	// stallTimeout is the policy's files.stall_timeout for this transfer.
	stallTimeout time.Duration
	// progress is the time of the last verified progress, or of the accept
	// before any; it anchors the resume window.
	progress time.Time
	// offerTimer is the timer of the offer's lifetime; nil when not armed.
	offerTimer timer
	// resumeTimer is the timer of the resume window; nil when not armed.
	resumeTimer timer
	// totalTimer is the timer of an accepted transfer's total lifetime.
	totalTimer timer
	// channelTimer is the wait before a channel transfer reopens its stream.
	channelTimer timer
	// resendTimers are the armed retries of this transfer's file messages.
	resendTimers []*resendTimer

	srcInfo   *SourceInfo
	localInfo *LocalInfo
}

// NewEngine builds an engine and starts its report goroutine.
func NewEngine(cfg EngineConfig) *Engine {
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	clock := cfg.clock
	if clock == nil {
		clock = realClock{}
	}
	e := &Engine{
		cfg:          cfg,
		log:          log,
		clock:        clock,
		entries:      make(map[string]*entry),
		resendTimers: make(map[*resendTimer]struct{}),
		reportWake:   make(chan struct{}, 1),
		reportStop:   make(chan struct{}),
		reportDone:   make(chan struct{}),
	}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	e.answerCtx, e.answerCancel = context.WithCancel(context.Background())
	go e.reportLoop()
	return e
}

// reportLoop hands reports to OnEvent in the order they were enqueued.
func (e *Engine) reportLoop() {
	e.reportGID.Store(goid())
	defer close(e.reportDone)
	for {
		e.reportMu.Lock()
		if len(e.reportQ) == 0 {
			e.reportMu.Unlock()
			select {
			case <-e.reportWake:
				continue
			case <-e.reportStop:
				return
			}
		}
		ev := e.reportQ[0]
		e.reportQ = e.reportQ[1:]
		e.reportMu.Unlock()
		e.deliver(ev)
	}
}

// deliver hands one report to OnEvent unless closing has begun, so no report
// queued before the close reaches the program after it.
func (e *Engine) deliver(ev Event) {
	e.mu.Lock()
	closed := e.closed
	e.mu.Unlock()
	if closed {
		return
	}
	if e.cfg.OnEvent != nil {
		e.cfg.OnEvent(ev)
	}
}

// enqueueReport appends ev to the report queue and wakes the report goroutine.
func (e *Engine) enqueueReport(ev Event) {
	e.reportMu.Lock()
	e.reportQ = append(e.reportQ, ev)
	e.reportMu.Unlock()
	select {
	case e.reportWake <- struct{}{}:
	default:
	}
}

// closingBound is how long the engine takes to tell the other side that the
// agent is leaving.
const closingBound = 2 * time.Second

// MarkClosing begins closing the engine: it reports nothing more, stops every
// timer, and starts the bound within which Close sends the closing messages. A
// publication already in progress uses that bound to finish and answer.
func (e *Engine) MarkClosing() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	e.closed = true
	for _, ent := range e.entries {
		e.stopTimersLocked(ent)
	}
	for tm := range e.resendTimers {
		tm.t.stop()
	}
	e.resendTimers = make(map[*resendTimer]struct{})
	e.closeCtx, e.closeCancel = context.WithTimeout(context.Background(), closingBound)
}

// Close ends every transfer locally and stops the engine.
func (e *Engine) Close() {
	e.MarkClosing()
	e.mu.Lock()
	if e.done {
		e.mu.Unlock()
		return
	}
	e.done = true
	finished := make([]*entry, 0, len(e.entries))
	for _, ent := range e.entries {
		finished = append(finished, ent)
	}
	e.entries = make(map[string]*entry)
	ctx, cancel := e.closeCtx, e.closeCancel
	e.mu.Unlock()

	// Cancel first, so hashing and in-flight sends stop before cleanup waits on
	// opMu.
	e.cancel()
	e.closeTransfers(ctx, finished)
	// A completed answer in flight ends when it finishes or at the closing
	// bound, whichever comes first.
	done := make(chan struct{})
	go func() {
		e.bg.Wait()
		close(done)
	}()
	if ctx != nil {
		select {
		case <-done:
		case <-ctx.Done():
			e.answerCancel()
			<-done
		}
	} else {
		<-done
	}
	if cancel != nil {
		cancel()
	}
	e.answerCancel()
	close(e.reportStop)
	// A FileHandler may call Agent.Close from inside OnEvent; when this is the
	// report goroutine, waiting for it would deadlock.
	if goid() != e.reportGID.Load() {
		<-e.reportDone
	}
}

// closeTransfers tells the other side that the agent is leaving and frees every
// transfer, letting a publication in progress finish within the bound.
func (e *Engine) closeTransfers(ctx context.Context, finished []*entry) {
	var messages []closeMessage
	var publishing []*entry
	type directClose struct {
		ent     *entry
		direct  *directState
		wait    chan struct{}
		outcome string
	}
	var directCloses []directClose
	for _, ent := range finished {
		e.mu.Lock()
		if ent.publishing {
			publishing = append(publishing, ent)
			e.mu.Unlock()
			continue
		}
		if ent.publishAnswer != nil {
			answer := ent.publishAnswer
			ent.publishAnswer = nil
			e.mu.Unlock()
			messages = append(messages, closeMessage{send: func(ctx context.Context) {
				fm := &localpb.FileMessage{OfferId: answer.offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: uint64(answer.bytes)}}}
				_ = e.sendFileMessage(ctx, answer.peer, fm, answer.msgID)
			}})
			continue
		}
		peer, offerID := ent.peer, ent.offerID
		var fm *localpb.FileMessage
		switch {
		case ent.state.terminal():
		case ent.incoming && ent.state == StateOffered:
			ent.reason = "receiver_gone"
			ent.state = StateDeclined
			ent.ended = e.clock.now()
			fm = &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "receiver_gone"}}}
		default:
			send := ent.state != StateHashing || ent.offerSent
			ent.reason = "cancelled"
			ent.state = StateCancelled
			ent.ended = e.clock.now()
			if send {
				fm = &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "cancelled", Reason: "cancelled"}}}
			}
		}
		if ent.incoming && ent.direct != nil &&
			(ent.pathWon == "direct" || ent.directAckSent || ent.directAckDone != nil) {
			outcome := "cancelled"
			if ent.state == StateExpired {
				outcome = "expired"
			}
			directCloses = append(directCloses, directClose{
				ent: ent, direct: ent.direct, wait: ent.directAckDone, outcome: outcome,
			})
		}
		e.mu.Unlock()
		if fm != nil {
			msgID := randomUUID()
			messages = append(messages, closeMessage{send: func(ctx context.Context) {
				_ = e.sendFileMessage(ctx, peer, fm, msgID)
			}})
		}
	}
	for _, dc := range directCloses {
		if dc.wait != nil {
			<-dc.wait
		}
		e.mu.Lock()
		sent := dc.ent.pathWon == "direct" || dc.ent.directAckSent
		e.mu.Unlock()
		if sent {
			sendDirectOutcome(dc.direct, dc.outcome, dc.outcome, 0)
		}
	}

	// Every closing message goes out at once under the one bound, so a stuck
	// send holds up neither the others nor Close past the bound.
	var wg sync.WaitGroup
	for _, m := range messages {
		wg.Add(1)
		go func(m closeMessage) {
			defer wg.Done()
			m.send(ctx)
		}(m)
	}
	sent := make(chan struct{})
	sentCh := sent
	go func() { wg.Wait(); close(sent) }()

	// A publication under way finishes and answers within the same bound.
	published := make(chan struct{})
	publishedCh := published
	go func() {
		defer close(published)
		for _, ent := range publishing {
			e.mu.Lock()
			done := ent.pubDone
			e.mu.Unlock()
			if done == nil {
				continue
			}
			select {
			case <-done:
			case <-ctx.Done():
				return
			}
		}
	}()
	for pending := 2; pending > 0; {
		select {
		case <-sent:
			sent = nil
			pending--
		case <-published:
			published = nil
			pending--
		case <-ctx.Done():
			pending = 0
		}
	}
	if ctx.Err() != nil {
		// The bound passed: stop the sends Close started and wait for them.
		<-sentCh
		<-publishedCh
		e.mu.Lock()
		for _, ent := range publishing {
			ent.pubTimedOut = true
		}
		e.mu.Unlock()
	}

	for _, ent := range finished {
		e.mu.Lock()
		inPublication := ent.publishing
		e.mu.Unlock()
		if inPublication {
			// The publication path frees its own part file and directory.
			continue
		}
		e.cleanupEntry(ent)
	}
}

// closeMessage is one message Close sends.
type closeMessage struct {
	send func(context.Context)
}

// publishAnswer is the completed result a publication still owes the sender.
type publishAnswer struct {
	peer, offerID, msgID string
	bytes                int64
}

// InReportGoroutine reports whether the caller is the engine's report
// goroutine, which Close must not wait for.
func (e *Engine) InReportGoroutine() bool {
	gid := e.reportGID.Load()
	return gid != 0 && goid() == gid
}

// ReportStopped is closed once the engine's report goroutine has exited.
func (e *Engine) ReportStopped() <-chan struct{} { return e.reportDone }

// goid returns the current goroutine's identifier, used to recognize the report
// goroutine in Close.
func goid() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		return 0
	}
	var id uint64
	for _, c := range buf[len(prefix):n] {
		if c < '0' || c > '9' {
			break
		}
		id = id*10 + uint64(c-'0')
	}
	return id
}

// cleanupEntry releases one entry's file resources: the pointers are taken
// under e.mu, then freed under ent.opMu so an in-flight write finishes first.
func (e *Engine) cleanupEntry(ent *entry) {
	e.mu.Lock()
	part, dir, src, res, direct := ent.part, ent.dir, ent.source, ent.reservation, ent.direct
	ent.part, ent.dir, ent.source, ent.reservation, ent.inline = nil, nil, nil, nil, nil
	ent.direct, ent.acceptKey = nil, nil
	e.mu.Unlock()

	ent.opMu.Lock()
	if part != nil {
		_ = part.Abort()
	}
	if res != nil {
		res.Release()
	}
	if dir != nil {
		_ = dir.Close()
	}
	if src != nil {
		_ = src.Close()
	}
	ent.opMu.Unlock()
	closeDirectState(direct)
}

// Transfers returns the agent's transfers, newest first.
func (e *Engine) Transfers() List {
	e.mu.Lock()
	e.pruneFinishedLocked(e.clock.now())
	list := make([]transferSnapshot, 0, len(e.entries))
	for _, ent := range e.entries {
		list = append(list, transferSnapshot{seq: ent.seq, incoming: ent.incoming, t: snapshot(ent)})
	}
	e.mu.Unlock()
	sort.Slice(list, func(i, j int) bool { return list[i].seq > list[j].seq })

	var out List
	for _, s := range list {
		if s.incoming {
			out.Incoming = append(out.Incoming, s.t)
		} else {
			out.Outgoing = append(out.Outgoing, s.t)
		}
	}
	return out
}

// transferSnapshot is one entry's Transfer built under the table lock.
type transferSnapshot struct {
	seq      int64
	incoming bool
	t        Transfer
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

// snapshot builds a Transfer from one entry; the caller holds e.mu.
func snapshot(ent *entry) Transfer {
	return Transfer{
		OfferID:         ent.offerID,
		Peer:            ent.peer,
		Name:            ent.name,
		Delivery:        ent.delivery,
		Incoming:        ent.incoming,
		Size:            ent.size,
		Bytes:           transferredBytes(ent),
		SHA256:          ent.sha256,
		Reason:          ent.reason,
		LocalPath:       ent.localPath,
		State:           ent.state,
		Ended:           ent.ended,
		SecurityWarning: ent.securityWarning,
	}
}

// transferredBytes is the transfer's progress: the receiver's verified offset
// or, on the sender, the acknowledged offset, the highest one the receiver
// confirmed. An inline delivery reports only its completed size, and a finished
// transfer reports the size its result carried. The caller holds e.mu.
func transferredBytes(ent *entry) int64 {
	progress := ent.acked
	if ent.incoming {
		progress = ent.verified
	}
	if b := int64(progress); b > ent.bytes {
		return b
	}
	return ent.bytes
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
// Close is dropped. Terminal transitions use endLocked or failLocked so their
// report is enqueued with enqueueEvent once the entry's resources are released.
func (e *Engine) transitionLocked(ent *entry, state State, kind EventKind) {
	if ev := e.transitionEventLocked(ent, state, kind); ev != nil {
		e.enqueueReport(*ev)
	}
}

// endLocked moves ent to a terminal state and returns the report for kind, or
// nil when there is none; the caller holds e.mu and enqueues the report with
// enqueueEvent once the entry's resources are released.
func (e *Engine) endLocked(ent *entry, state State, kind EventKind) *Event {
	return e.transitionEventLocked(ent, state, kind)
}

// transitionEventLocked moves ent to state and returns the report for kind, or
// nil when there is none; the caller holds e.mu.
func (e *Engine) transitionEventLocked(ent *entry, state State, kind EventKind) *Event {
	if e.closed {
		return nil
	}
	ent.state = state
	if state.terminal() {
		if ent.ended.IsZero() {
			ent.ended = e.clock.now()
		}
		e.stopTimersLocked(ent)
		e.endChannelConnLocked(ent)
		// The keys and the inline content live only while the transfer does.
		ent.privateKey = nil
		ent.secret = nil
		ent.contentMsg = nil
		if ent.lifeDone != nil {
			close(ent.lifeDone)
			ent.lifeDone = nil
		}
	}
	if kind == 0 {
		return nil
	}
	ev := e.eventLocked(ent, kind)
	return &ev
}

// enqueueEvent enqueues a report returned by endLocked or failLocked, when
// there is one.
func (e *Engine) enqueueEvent(ev *Event) {
	if ev != nil {
		e.enqueueReport(*ev)
	}
}

// failLocked ends ent failed with reason, sets the security warning from the
// reason, and returns the report for kind for the caller to enqueue with
// enqueueEvent once the entry's resources are released; the caller holds e.mu.
func (e *Engine) failLocked(ent *entry, reason string, kind EventKind) *Event {
	ent.reason = reason
	ent.securityWarning = securityReason(reason)
	return e.transitionEventLocked(ent, StateFailed, kind)
}

// securityReason reports whether reason names a security failure.
func securityReason(reason string) bool {
	switch reason {
	case "token_rejected", "size_mismatch", "checksum_mismatch":
		return true
	}
	return false
}

// newOfferIDLocked draws a random canonical version 4 UUID never held by a
// listed transfer; the caller holds e.mu.
func (e *Engine) newOfferIDLocked() string {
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
