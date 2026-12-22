package broker

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// errTransferStrayOpen reports a TransferUp that repeats the stream's open
// instead of carrying a record.
var errTransferStrayOpen = errors.New("a Transfer stream carries one open and then records")

// errTransferEmpty reports a TransferUp with neither an open nor a record.
var errTransferEmpty = errors.New("a Transfer message carries an open or a record")

// recordSource yields one transfer record at a time.
type recordSource interface {
	next() ([]byte, error)
}

// recordSink writes one transfer record.
type recordSink interface {
	put([]byte) error
}

type dataSource struct{ c link.DataConn }

func (s dataSource) next() ([]byte, error) { return s.c.Recv() }

type dataSink struct{ c link.DataConn }

func (s dataSink) put(b []byte) error { return s.c.Send(b) }

type streamSource struct{ s transferStream }

func (s streamSource) next() ([]byte, error) {
	up, err := s.s.Recv()
	if err != nil {
		return nil, err
	}
	switch up.GetMsg().(type) {
	case *localpb.TransferUp_Open:
		return nil, errTransferStrayOpen
	case *localpb.TransferUp_Record:
		return up.GetRecord(), nil
	default:
		return nil, errTransferEmpty
	}
}

type streamSink struct{ s transferStream }

// streamWriteError marks an error returned by a Transfer stream's Send. Every
// non-EOF error of a server stream's SendMsg means the stream has ended or is
// ending, so the copy stops only the direction writing it, whether that stream
// is written by a local splice or a remote splice; the direction reading that
// stream keeps forwarding records it already read and ends when its Recv
// reports the stream's end.
type streamWriteError struct{ err error }

func (e streamWriteError) Error() string { return e.err.Error() }

func (e streamWriteError) Unwrap() error { return e.err }

func (s streamSink) put(b []byte) error {
	if err := s.s.Send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: b}}); err != nil {
		return streamWriteError{err: err}
	}
	return nil
}

func transferOpenedDown(path localpb.TransferPath) *localpb.TransferDown {
	return &localpb.TransferDown{Msg: &localpb.TransferDown_Opened{Opened: &localpb.TransferOpened{Path: path}}}
}

// filePathName names the path a file-transfer connection took for the run log.
func filePathName(via string) string {
	if via == "" {
		return "direct"
	}
	return "relayed"
}

// transferPathOf maps a file-transfer connection's path to its wire value.
func transferPathOf(via string) localpb.TransferPath {
	if via == "" {
		return localpb.TransferPath_TRANSFER_PATH_DIRECT
	}
	return localpb.TransferPath_TRANSFER_PATH_RELAYED
}

// fileDirection is one direction of a joined file transfer.
type fileDirection struct {
	src recordSource
	dst recordSink
	// meter limits the direction's bandwidth; nil passes records without a
	// wait, as a same-Broker splice does.
	meter          *fileMeter
	towardReceiver bool
	key            offerKey
	// end is the entry's closed signal the toward-receiver direction reads to
	// return the status that really ended a vanished entry.
	end *transferEnd
	// stop is the destination stream's done channel; when closed it ends this
	// direction alone because the stream it writes to ended, while the other
	// direction keeps forwarding what it reads.
	stop <-chan struct{}
}

// fileCopy copies one record at a time in each direction of a file transfer
// until the copy ends.
type fileCopy struct {
	clock          Clock
	offers         *offerTable
	closeEndpoints func()
	// ends end the copy when their entries end; expiryKeys are the entries
	// whose deadlines end it at the due time.
	ends       []*transferEnd
	expiryKeys []offerKey

	done    chan struct{}
	result  chan error
	endOnce sync.Once

	mu      sync.Mutex
	last    time.Time
	idle    Timer
	expiry  Timer
	stopped bool
	waiting int
	// directions is the number of directions run, and stoppedDirections how
	// many ended because their destination stream ended.
	directions        int
	stoppedDirections int
}

func newFileCopy(clock Clock, offers *offerTable, closeEndpoints func()) *fileCopy {
	return &fileCopy{
		clock:          clock,
		offers:         offers,
		closeEndpoints: closeEndpoints,
		done:           make(chan struct{}),
		result:         make(chan error, 1),
	}
}

// run starts one goroutine per direction and one watcher per entry the transfer
// belongs to, and returns the error that ended it.
func (c *fileCopy) run(dirs []fileDirection) error {
	c.mu.Lock()
	c.last = c.clock.Now()
	c.directions = len(dirs)
	c.mu.Unlock()
	c.armIdle()
	c.armExpiry()
	for _, e := range c.ends {
		if e != nil {
			go c.watchEnd(e)
		}
	}
	for _, d := range dirs {
		go c.copyOne(d)
	}
	return <-c.result
}

// watchEnd ends the transfer when its entry ends.
func (c *fileCopy) watchEnd(e *transferEnd) {
	select {
	case <-e.done:
		c.end(e.status())
	case <-c.done:
	}
}

// copyOne forwards one direction's records, reserving bandwidth before each
// write and holding at most one record.
func (c *fileCopy) copyOne(d fileDirection) {
	for {
		if c.shouldStop(d) {
			return
		}
		rec, err := d.src.next()
		if err != nil {
			if c.shouldStop(d) {
				return
			}
			if errors.Is(err, errTransferStrayOpen) || errors.Is(err, errTransferEmpty) {
				c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%v", err)))
			} else {
				c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the transfer ended: %v", err)))
			}
			return
		}
		if c.shouldStop(d) {
			return
		}
		testBrokerForwardedRecord(rec)
		// Reading a record is progress, even before it is written onward.
		c.mu.Lock()
		c.last = c.clock.Now()
		c.mu.Unlock()
		if len(rec) > link.MaxDataRecord {
			c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				"a record of %d bytes is above the %d-byte limit", len(rec), link.MaxDataRecord)))
			return
		}
		if c.offers != nil {
			// A record in either direction reaches the Broker: judge it against the
			// deadline in force at its arrival, then extend the progress, so a record
			// for an entry that is already gone or due is not forwarded and a late one
			// never revives the entry.
			var err error
			if d.towardReceiver {
				err = c.offers.passedToReceiver(d.key, d.end, c.clock.Now())
			} else {
				err = c.offers.recordArrival(c.expiryKeys, d.end, c.clock.Now())
			}
			if err != nil {
				c.end(err)
				return
			}
			if d.towardReceiver {
				c.armExpiry()
			}
		}
		if d.meter != nil {
			wait := d.meter.reserve(len(rec), c.clock.Now())
			if wait > 0 {
				c.beginWait()
				if c.offers != nil {
					// A record waiting for tokens is activity the Broker is causing: the
					// wait's end is the entry's next progress, so the progress bound does
					// not run while it waits.
					c.offers.recordProgress(c.expiryKeys, c.clock.Now().Add(wait))
				}
			}
			ok := c.wait(wait)
			if wait > 0 {
				c.endWait()
				c.settleWaitProgress(ok)
			}
			if !ok {
				return
			}
		}
		if c.shouldStop(d) {
			return
		}
		now := c.clock.Now()
		c.mu.Lock()
		c.last = now
		c.mu.Unlock()
		putDone := make(chan error, 1)
		go func() { putDone <- d.dst.put(rec) }()
		select {
		case err = <-putDone:
			if err != nil {
				var streamErr streamWriteError
				if errors.As(err, &streamErr) {
					// The destination stream has ended or is ending, so stop this
					// direction alone, for a local splice and a remote splice
					// alike; the direction reading that stream keeps forwarding
					// every record it already read.
					c.directionStopped()
					return
				}
				c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "writing a record failed: %v", err)))
				return
			}
		case <-c.done:
			// A client that stops reading may hold this write until the handler
			// returns and the stream closes; do not wait for it.
			return
		case <-d.stop:
			c.directionStopped()
			return
		}
	}
}

// shouldStop reports whether a direction must return: the copy ended, or the
// stream this direction writes to ended. When d.stop is closed it calls
// directionStopped, which increments the stopped count and may end the copy; it
// must not be called twice for the same direction, because a second count ends
// the copy early.
func (c *fileCopy) shouldStop(d fileDirection) bool {
	select {
	case <-c.done:
		return true
	default:
	}
	select {
	case <-d.stop:
		c.directionStopped()
		return true
	default:
		return false
	}
}

// directionStopped records that a direction ended because its destination
// stream ended; when every direction has stopped, the copy ends.
func (c *fileCopy) directionStopped() {
	c.mu.Lock()
	c.stoppedDirections++
	all := c.stoppedDirections >= c.directions
	c.mu.Unlock()
	if all {
		c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended")))
	}
}

// beginWait marks a record waiting for bandwidth as activity the Broker is
// causing, so neither the idle limit nor the entry's deadline counts it.
func (c *fileCopy) beginWait() {
	c.mu.Lock()
	c.waiting++
	c.last = c.clock.Now()
	c.mu.Unlock()
}

func (c *fileCopy) endWait() {
	c.mu.Lock()
	c.waiting--
	c.last = c.clock.Now()
	c.mu.Unlock()
}

// settleWaitProgress records the end of a token wait on the entry's progress
// clock: the wait's own end when it completed, or the moment it was cut short so
// the clock does not stay at a planned end the record never reached.
func (c *fileCopy) settleWaitProgress(completed bool) {
	if c.offers == nil {
		return
	}
	if completed {
		c.offers.recordProgress(c.expiryKeys, c.clock.Now())
		return
	}
	c.offers.setProgress(c.expiryKeys, c.clock.Now())
}

// wait blocks until d passes or the transfer ends.
func (c *fileCopy) wait(d time.Duration) bool {
	if d <= 0 {
		return true
	}
	ready := make(chan struct{})
	timer := c.clock.AfterFunc(d, func() { close(ready) })
	defer timer.Stop()
	select {
	case <-ready:
		return true
	case <-c.done:
		return false
	}
}

// armIdle schedules the idle check for last plus the idle timeout.
func (c *fileCopy) armIdle() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	last := c.last
	c.mu.Unlock()
	wait := fileIdleTimeout - c.clock.Now().Sub(last)
	if wait < 0 {
		wait = 0
	}
	timer := c.clock.AfterFunc(wait, c.idleFire)
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		timer.Stop()
		return
	}
	if c.idle != nil {
		c.idle.Stop()
	}
	c.idle = timer
	c.mu.Unlock()
}

// idleFire closes the transfer when nothing passed and no record waits for
// bandwidth, and otherwise re-arms the check. A record waiting for tokens is
// activity the Broker is causing, so it never counts as idle.
func (c *fileCopy) idleFire() {
	c.mu.Lock()
	stopped, waiting, last := c.stopped, c.waiting > 0, c.last
	c.mu.Unlock()
	if stopped {
		return
	}
	if waiting {
		c.mu.Lock()
		c.last = c.clock.Now()
		c.mu.Unlock()
		c.armIdle()
		return
	}
	if c.clock.Now().Sub(last) >= fileIdleTimeout {
		c.end(toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "no record passed for %s", fileIdleTimeout)))
		return
	}
	c.armIdle()
}

// armExpiry schedules the entry deadline check.
func (c *fileCopy) armExpiry() {
	if c.offers == nil || len(c.expiryKeys) == 0 {
		return
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	now := c.clock.Now()
	var next time.Time
	for _, k := range c.expiryKeys {
		if deadline, ok := c.offers.deadlineOf(k); ok && (next.IsZero() || deadline.Before(next)) {
			next = deadline
		}
	}
	if next.IsZero() {
		return
	}
	wait := next.Sub(now)
	if wait < 0 {
		wait = 0
	}
	timer := c.clock.AfterFunc(wait, c.expiryFire)
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		timer.Stop()
		return
	}
	if c.expiry != nil {
		c.expiry.Stop()
	}
	c.expiry = timer
	c.mu.Unlock()
}

// expiryFire ends the transfer with DeadlineExceeded when an entry's deadline
// is due, and ends the entry so nothing is forwarded for it afterwards.
func (c *fileCopy) expiryFire() {
	c.mu.Lock()
	stopped := c.stopped
	c.mu.Unlock()
	if stopped {
		return
	}
	now := c.clock.Now()
	for _, k := range c.expiryKeys {
		if deadline, ok := c.offers.deadlineOf(k); ok && !now.Before(deadline) {
			c.end(status.Error(codes.DeadlineExceeded, "the offer expired"))
			c.offers.expireAt(k, now)
			return
		}
	}
	c.armExpiry()
}

// end stops the copy, releases the endpoints and reports err once.
func (c *fileCopy) end(err error) {
	c.endOnce.Do(func() {
		c.mu.Lock()
		c.stopped = true
		if c.idle != nil {
			c.idle.Stop()
			c.idle = nil
		}
		if c.expiry != nil {
			c.expiry.Stop()
			c.expiry = nil
		}
		c.mu.Unlock()
		close(c.done)
		if c.closeEndpoints != nil {
			c.closeEndpoints()
		}
		c.result <- err
	})
}

// peerJoinKey identifies the join of one accepted offer's Transfer stream with
// a peer's file-transfer connection.
type peerJoinKey struct {
	side    offerSide
	offerID string
}

// peerJoinSlot is one waiting Transfer stream, or one connection it will
// receive once the peer's answer is written.
type peerJoinSlot struct {
	local AgentID
	other string
	conn  link.DataConn
	// failed reports that the peer's connection was accepted by the handler but
	// could not be admitted, so the waiting stream ends as a lost connection and
	// no transfer runs for it.
	failed   bool
	reserved bool
	changed  chan struct{}
}

// fileJoins pairs each Transfer stream with the peer's file-transfer connection
// or, on one Broker, with the other local stream. It has its own lock.
type fileJoins struct {
	mu        sync.Mutex
	peers     map[peerJoinKey]*peerJoinSlot
	published map[peerJoinKey]chan struct{}
	locals    map[localJoinKey]*localEnd
}

func newFileJoins() *fileJoins {
	return &fileJoins{
		peers:     make(map[peerJoinKey]*peerJoinSlot),
		published: make(map[peerJoinKey]chan struct{}),
		locals:    make(map[localJoinKey]*localEnd),
	}
}

// publishPeer registers the acceptor's waiting stream for key.
func (j *fileJoins) publishPeer(key peerJoinKey, local AgentID, other string) (*peerJoinSlot, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.peers[key] != nil {
		return nil, false
	}
	slot := &peerJoinSlot{local: local, other: other, changed: make(chan struct{})}
	j.peers[key] = slot
	if ch := j.published[key]; ch != nil {
		close(ch)
		delete(j.published, key)
	}
	return slot, true
}

// peerTakeOutcome says how takePeer ended: it got the connection, the connection
// could not be admitted, the wait's deadline passed, or the stream's context
// ended first.
type peerTakeOutcome uint8

const (
	peerTaken peerTakeOutcome = iota
	peerTakeFailed
	peerTakeDeadline
	peerTakeCanceled
)

// takePeer waits for the connection a peer opens for slot, giving up at the
// deadline or when ctx ends.
func (j *fileJoins) takePeer(ctx context.Context, deadline <-chan struct{}, key peerJoinKey, slot *peerJoinSlot) (link.DataConn, peerTakeOutcome) {
	for {
		j.mu.Lock()
		if slot.conn != nil {
			c := slot.conn
			slot.conn = nil
			if j.peers[key] == slot {
				delete(j.peers, key)
			}
			j.mu.Unlock()
			return c, peerTaken
		}
		if slot.failed {
			if j.peers[key] == slot {
				delete(j.peers, key)
			}
			j.mu.Unlock()
			return nil, peerTakeFailed
		}
		changed := slot.changed
		j.mu.Unlock()
		select {
		case <-changed:
		case <-deadline:
			j.abandonPeer(key, slot)
			return nil, peerTakeDeadline
		case <-ctx.Done():
			j.abandonPeer(key, slot)
			return nil, peerTakeCanceled
		}
	}
}

// abandonPeer forgets slot and closes a connection that arrived after the
// stream gave up.
func (j *fileJoins) abandonPeer(key peerJoinKey, slot *peerJoinSlot) {
	j.mu.Lock()
	if j.peers[key] == slot {
		delete(j.peers, key)
	}
	c := slot.conn
	slot.conn = nil
	j.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// reservePeer waits until the Transfer stream for key is published and matches
// local and other, reserving it for the peer's acceptance. It writes nothing to
// the connection; the accepted callback delivers it only once the answer is
// written.
func (j *fileJoins) reservePeer(ctx context.Context, key peerJoinKey, local AgentID, other string) bool {
	for {
		j.mu.Lock()
		if slot := j.peers[key]; slot != nil && slot.local == local && slot.other == other {
			if slot.reserved {
				j.mu.Unlock()
				return false
			}
			slot.reserved = true
			j.mu.Unlock()
			return true
		}
		ch := j.published[key]
		if ch == nil {
			ch = make(chan struct{})
			j.published[key] = ch
		}
		j.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			j.mu.Lock()
			if j.published[key] == ch {
				delete(j.published, key)
			}
			j.mu.Unlock()
			return false
		}
	}
}

// deliverPeer hands c to the stream reserved for key, after the answer is
// written. When accepted is false the connection could not be admitted, so the
// waiting stream is marked failed and ends as a lost connection instead of
// running a transfer. It reports false when no reservation waits.
func (j *fileJoins) deliverPeer(key peerJoinKey, c link.DataConn, accepted bool) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	slot := j.peers[key]
	if slot == nil || !slot.reserved || slot.conn != nil || slot.failed {
		return false
	}
	slot.reserved = false
	if accepted {
		slot.conn = c
	} else {
		slot.failed = true
	}
	close(slot.changed)
	slot.changed = make(chan struct{})
	return true
}

// localJoinKey identifies one direction of a local transfer waiting for the
// other.
type localJoinKey struct {
	offerID string
	dir     offerDir
}

// localEnd is one agent's waiting Transfer stream, or the side of a joined
// splice that the other side reports its result to.
type localEnd struct {
	dir    offerDir
	stream transferStream
	key    offerKey
	end    *transferEnd
	local  AgentID
	other  string
	// ctx is the stream's context; it ends when the adapter closes the stream.
	ctx context.Context
	// caller identifies the process that opened the stream, for handoff auth.
	caller Caller
	// actorAddress names the local agent in a refusal record.
	actorAddress string
	// directTransport is the TransferOpen capability the adapter declared.
	directTransport bool
	// directCopy records that the accepted local offer used the #1048
	// same-uid direct-copy block, so the sealed splice stays its fallback.
	directCopy bool

	result    chan error
	once      sync.Once
	joined    chan struct{}
	joinOnce  sync.Once
	claimed   chan struct{}
	claimOnce sync.Once

	mu              sync.Mutex
	cancel          func()
	cancelRequested bool
}

func newLocalEnd(entry *offerEntry, stream transferStream) *localEnd {
	return newLocalEndWith(context.Background(), entry, stream, false, Caller{})
}

func newLocalEndWith(ctx context.Context, entry *offerEntry, stream transferStream, directTransport bool, caller Caller) *localEnd {
	return &localEnd{
		dir:             entry.key.dir,
		stream:          stream,
		key:             entry.key,
		end:             entry.end,
		local:           entry.local,
		other:           entry.other,
		ctx:             ctx,
		caller:          caller,
		actorAddress:    entry.localAddress,
		directTransport: directTransport,
		directCopy:      entry.directCopy,
		result:          make(chan error, 1),
		joined:          make(chan struct{}),
		claimed:         make(chan struct{}),
	}
}

// markJoined ends the side's wait for its partner, so its deadline no longer
// applies.
func (e *localEnd) markJoined() {
	e.joinOnce.Do(func() { close(e.joined) })
}

// markClaimed records that the opposite direction arrived, so a side whose
// context ends meanwhile waits for the splice to finish instead of returning.
func (e *localEnd) markClaimed() {
	e.claimOnce.Do(func() { close(e.claimed) })
}

// setCancel installs the cancel function for the side's current path. A
// cancellation requested before installation runs it at once.
func (e *localEnd) setCancel(fn func()) {
	e.mu.Lock()
	e.cancel = fn
	pending := e.cancelRequested
	e.mu.Unlock()
	if pending && fn != nil {
		fn()
	}
}

// requestCancel forwards a stream cancellation to the side's current path and
// remembers it for a cancel function installed later.
func (e *localEnd) requestCancel() {
	e.mu.Lock()
	e.cancelRequested = true
	fn := e.cancel
	e.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// deliver reports the splice's result to the side that waited for its partner.
func (e *localEnd) deliver(err error) {
	e.once.Do(func() { e.result <- err })
}

// publishLocal registers end for its direction. It returns the opposite
// direction's end when that side already waits, and reports false for a second
// stream of the same direction.
func (j *fileJoins) publishLocal(key localJoinKey, end *localEnd) (*localEnd, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.locals[key] != nil {
		return nil, false
	}
	j.locals[key] = end
	other := localJoinKey{offerID: key.offerID, dir: opposingDir(key.dir)}
	if partner := j.locals[other]; partner != nil {
		delete(j.locals, other)
		delete(j.locals, key)
		partner.markClaimed()
		return partner, true
	}
	return nil, true
}

// abandonLocal forgets a waiting end and reports whether the opposite direction
// already claimed it.
func (j *fileJoins) abandonLocal(key localJoinKey, end *localEnd) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.locals[key] == end {
		delete(j.locals, key)
	}
	select {
	case <-end.claimed:
		return true
	default:
		return false
	}
}

func opposingDir(dir offerDir) offerDir {
	if dir == outgoing {
		return incoming
	}
	return outgoing
}

// beginLocalTransfer splices a stream whose other agent is on this Broker with
// that agent's stream once both are open.
func (b *Broker) beginLocalTransfer(ctx context.Context, stream transferStream, entry *offerEntry) error {
	return b.beginLocalTransferWith(ctx, stream, entry, false, Caller{})
}

// beginLocalTransferWith is beginLocalTransfer with the adapter's direct
// transport capability and caller identity.
func (b *Broker) beginLocalTransferWith(ctx context.Context, stream transferStream, entry *offerEntry, directTransport bool, caller Caller) error {
	if err := entryEndedError(entry); err != nil {
		return err
	}
	mine := newLocalEndWith(ctx, entry, stream, directTransport, caller)
	key := localJoinKey{offerID: entry.key.offerID, dir: entry.key.dir}
	partner, ok := b.offers.transfers.publishLocal(key, mine)
	if !ok {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_BUSY, "a Transfer stream for this offer is already open"))
	}
	if partner != nil {
		return b.spliceLocal(mine, partner)
	}

	deadline := make(chan struct{})
	limit := b.linkDialTimeout() + 10*time.Second
	timer := b.deps.Clock.AfterFunc(limit, func() { close(deadline) })
	defer timer.Stop()
	var ended <-chan struct{}
	if mine.end != nil {
		ended = mine.end.done
	}
	select {
	case err := <-mine.result:
		return err
	case <-mine.joined:
		return b.awaitLocalSplice(ctx, mine)
	case <-mine.claimed:
		return b.joinLocalSplice(ctx, mine)
	case <-ended:
		if b.offers.transfers.abandonLocal(key, mine) {
			return b.joinLocalSplice(ctx, mine)
		}
		// The entry ended: end the stream with the status its kind names, as the
		// peer path does, rather than a bare connection_lost.
		return mine.end.status()
	case <-deadline:
		if b.offers.transfers.abandonLocal(key, mine) {
			return b.joinLocalSplice(ctx, mine)
		}
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			"the other agent did not open its Transfer stream within %s", limit))
	case <-ctx.Done():
		if b.offers.transfers.abandonLocal(key, mine) {
			return b.joinLocalSplice(ctx, mine)
		}
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST,
			"the Transfer stream ended while waiting for the other agent"))
	}
}

// joinLocalSplice waits for the splice to mark joined, then for it to finish.
// Waiting for joined first means mine.cancel is set before a side whose context
// ended reads it.
func (b *Broker) joinLocalSplice(ctx context.Context, mine *localEnd) error {
	select {
	case <-mine.joined:
	case <-ctx.Done():
		<-mine.joined
	}
	return b.awaitLocalSplice(ctx, mine)
}

// awaitLocalSplice waits for the splice to finish, so the side returns only
// after nothing writes to its stream any more.
func (b *Broker) awaitLocalSplice(ctx context.Context, mine *localEnd) error {
	select {
	case err := <-mine.result:
		return err
	case <-ctx.Done():
		mine.requestCancel()
		return <-mine.result
	}
}

// spliceLocal joins the two directions of one local transfer: it first tries
// the Broker's direct handoff when both adapters asked for it and the transfer
// does not use #1048's same-uid direct copy, and otherwise (or when the handoff
// fails or times out) sends each side TransferOpened and copies the records one
// to one.
func (b *Broker) spliceLocal(mine, partner *localEnd) error {
	sender, receiver := mine, partner
	if mine.dir == incoming {
		sender, receiver = partner, mine
	}
	abort := make(chan struct{})
	var abortOnce sync.Once
	cancelDirect := func() { abortOnce.Do(func() { close(abort) }) }
	sender.setCancel(cancelDirect)
	receiver.setCancel(cancelDirect)
	b.offers.setPath(sender.key, "local")
	sender.markJoined()
	receiver.markJoined()

	if b.handoff != nil && sender.directTransport && receiver.directTransport &&
		!sender.directCopy && !receiver.directCopy && !forceSealedDirectCopy() {
		established, err := b.tryLocalDirectHandoff(sender, receiver, abort)
		if err != nil {
			b.offers.setDirectTransport(sender.key, receiver.key, false)
			partner.deliver(err)
			return err
		}
		if established {
			err := b.waitLocalDirectControl(sender, receiver, abort)
			b.offers.setDirectTransport(sender.key, receiver.key, false)
			partner.deliver(err)
			return err
		}
	}
	b.offers.setDirectTransport(sender.key, receiver.key, false)

	copy := newFileCopy(b.deps.Clock, b.offers, nil)
	copy.ends = []*transferEnd{sender.end, receiver.end}
	copy.expiryKeys = []offerKey{sender.key, receiver.key}
	if err := sender.stream.Send(transferOpenedDown(localpb.TransferPath_TRANSFER_PATH_LOCAL)); err != nil {
		end := toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "sending TransferOpened failed: %v", err))
		partner.deliver(end)
		return end
	}
	if err := receiver.stream.Send(transferOpenedDown(localpb.TransferPath_TRANSFER_PATH_LOCAL)); err != nil {
		end := toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "sending TransferOpened failed: %v", err))
		partner.deliver(end)
		return end
	}

	// Once the copy runs, a stream's end stops only the direction writing toward
	// it, as for every direction writing a Transfer stream, local splice and
	// remote splice alike: a write toward the ended stream fails or is
	// interrupted there, and records already read from it still reach the other
	// stream. A write error that does not come from a stream, such as the test
	// drop hook, ends the whole copy. When every direction has stopped because
	// its destination stream ended, the copy ends.
	dirs := testMaybeDropLocal(localFileDirections(sender.stream, receiver.stream, sender.key, sender.end, receiver.end))
	for i := range dirs {
		if dirs[i].towardReceiver {
			dirs[i].stop = receiver.ctx.Done()
		} else {
			dirs[i].stop = sender.ctx.Done()
		}
	}
	err := copy.run(dirs)
	partner.deliver(err)
	return err
}

// tryLocalDirectHandoff asks both adapters to authenticate on the Broker's
// handoff listener and, once both have, gives each one end of a fresh AF_UNIX
// socketpair. It returns established true on success; established false with
// err nil means the caller falls back to the splice; err non-nil ends the
// streams.
func (b *Broker) tryLocalDirectHandoff(sender, receiver *localEnd, abort <-chan struct{}) (bool, error) {
	sessions, ok := b.handoff.register(sender, receiver)
	if !ok {
		return false, nil
	}
	ss, rs := sessions[0], sessions[1]
	failStream := func(err error) (bool, error) {
		b.handoff.abort(sessions...)
		return false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "sending TransferHandoff failed: %v", err))
	}
	endpoint := b.handoff.path
	if forceHandoffFailure() {
		endpoint = "/nonexistent/peers-handoff-fallback"
	}
	if err := sender.stream.Send(transferHandoffDown(endpoint, ss)); err != nil {
		return failStream(err)
	}
	if err := receiver.stream.Send(transferHandoffDown(endpoint, rs)); err != nil {
		return failStream(err)
	}
	if forceHandoffFailure() {
		b.handoff.abort(sessions...)
		return false, nil
	}
	keys := []offerKey{sender.key, receiver.key}
	stopWatch := make(chan struct{})
	go b.watchDirectDeadlines(keys, stopWatch)
	defer close(stopWatch)
	ready, timedOut, err := b.waitHandoff(sender, receiver, ss, rs, abort)
	if err != nil {
		b.handoff.abort(sessions...)
		return false, err
	}
	if !ready {
		if timedOut {
			b.handoff.ignoreSessions(sessions...)
		}
		b.handoff.abort(sessions...)
		return false, nil
	}
	if err := b.directHandoffEntriesCurrent(sender, receiver); err != nil {
		b.handoff.abort(sessions...)
		return false, err
	}
	sSender := ss.snapshot()
	sReceiver := rs.snapshot()
	if sSender.conn == nil || sReceiver.conn == nil {
		b.handoff.abort(sessions...)
		return false, nil
	}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		b.handoff.abort(sessions...)
		return false, nil
	}
	fd0, fd1 := fds[0], fds[1]
	unix.CloseOnExec(fd0)
	unix.CloseOnExec(fd1)
	if fd0, fd1, err = testMaybeWrapDirectPair(fd0, fd1); err != nil {
		_ = unix.Close(fd0)
		_ = unix.Close(fd1)
		b.handoff.abort(sessions...)
		return false, nil
	}
	closed := false
	closePair := func() {
		if closed {
			return
		}
		closed = true
		_ = unix.Close(fd0)
		_ = unix.Close(fd1)
	}
	defer closePair()
	// Mark both entries direct-transport before the adapters can start their
	// first sealed handshake and report progress.
	b.offers.setDirectTransport(sender.key, receiver.key, true)
	if err := b.directHandoffEntriesCurrent(sender, receiver); err != nil {
		b.offers.setDirectTransport(sender.key, receiver.key, false)
		b.handoff.abort(sessions...)
		return false, err
	}
	sendGrant := b.handoff.grantSender()
	// Once a grant send is attempted, a failure ends both streams as a lost
	// connection so the adapters reopen and resume; it never falls back to
	// TransferOpened on those streams because a side may already hold its end.
	if err := sendGrant(sSender.conn, fd0); err != nil {
		b.offers.setDirectTransport(sender.key, receiver.key, false)
		b.handoff.abort(sessions...)
		return false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "sending DirectTransferGrant failed: %v", err))
	}
	if err := sendGrant(sReceiver.conn, fd1); err != nil {
		b.offers.setDirectTransport(sender.key, receiver.key, false)
		b.handoff.abort(sessions...)
		return false, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "sending DirectTransferGrant failed: %v", err))
	}
	awaitHandoffGrantReceipt(sSender.conn, sReceiver.conn)
	closePair()
	b.handoff.abort(sessions...)
	return true, nil
}

// directHandoffEntriesCurrent checks that both local entries still exist,
// remain accepted and are inside their deadlines before a socketpair or grant
// is handed out.
func (b *Broker) directHandoffEntriesCurrent(sender, receiver *localEnd) error {
	now := b.deps.Clock.Now()
	keys := []offerKey{sender.key, receiver.key}
	if b.offers.directPairCurrent(sender.key, receiver.key, now) {
		return nil
	}
	b.offers.expireDirectPair(keys, now)
	for _, e := range []*localEnd{sender, receiver} {
		if e.end == nil {
			continue
		}
		select {
		case <-e.end.done:
			return e.end.status()
		default:
		}
	}
	return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the local offer ended during the direct handoff"))
}

// waitLocalDirectControl keeps both Transfer streams open as the direct
// transfer's control channel until the offer entry ends or a stream ends.
func (b *Broker) waitLocalDirectControl(sender, receiver *localEnd, abort <-chan struct{}) error {
	stop := make(chan struct{})
	defer close(stop)
	go b.watchDirectDeadlines([]offerKey{sender.key, receiver.key}, stop)
	select {
	case <-sender.end.done:
		return sender.end.status()
	case <-receiver.end.done:
		return receiver.end.status()
	case <-sender.ctx.Done():
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended"))
	case <-receiver.ctx.Done():
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended"))
	case <-abort:
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended"))
	case <-b.ctx.Done():
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Broker stopped"))
	}
}

// watchDirectDeadlines ends a local direct transfer's entries when their offer
// deadlines pass, re-arming after a progress report moves the deadline.
func (b *Broker) watchDirectDeadlines(keys []offerKey, stop <-chan struct{}) {
	for {
		now := b.deps.Clock.Now()
		var next time.Time
		for _, k := range keys {
			if d, ok := b.offers.deadlineOf(k); ok && (next.IsZero() || d.Before(next)) {
				next = d
			}
		}
		if next.IsZero() {
			return
		}
		if !now.Before(next) {
			expired := false
			for _, k := range keys {
				if d, ok := b.offers.deadlineOf(k); ok && !now.Before(d) {
					b.offers.expireAt(k, now)
					expired = true
				}
			}
			if !expired {
				return
			}
			continue
		}
		fired := make(chan struct{})
		timer := b.deps.Clock.AfterFunc(next.Sub(now), func() { close(fired) })
		select {
		case <-stop:
			timer.Stop()
			return
		case <-fired:
		}
	}
}

// entryEndedError returns the status a stream of an already ended entry ends
// with, or nil when the entry is open.
func entryEndedError(entry *offerEntry) error {
	if entry.end == nil {
		return nil
	}
	select {
	case <-entry.end.done:
		return entry.end.status()
	default:
		return nil
	}
}

// handleDataOpen decides a peer's file-transfer connection: it accepts only
// when an accepted offer's Transfer stream is waiting or opens within ctx, and
// writes nothing to the connection.
func (b *Broker) handleDataOpen(ctx context.Context, c link.DataConn) error {
	side := offerSide(c.Peer().String())
	offerID := c.OfferID()
	entry, ok := b.offers.acceptedBySide(side, offerID)
	if !ok {
		b.auditPeerTransferRefused(c.Peer(), offerID, nil, transferReasonRefused)
		return link.RefuseData(link.DataRefused)
	}
	if b.offers.transfers.reservePeer(ctx, peerJoinKey{side: side, offerID: offerID}, entry.local, entry.other) {
		return nil
	}
	b.auditPeerTransferRefused(c.Peer(), offerID, entry, transferReasonRefused)
	return link.RefuseData(link.DataRefused)
}

// deliverAcceptedData records the outcome of a peer's file-transfer connection
// on the stream that reserved it: an accepted connection is handed over to the
// transfer, and a failed one ends the waiting stream as a lost connection and
// releases the reservation, so no transfer runs and no record is read for it.
func (b *Broker) deliverAcceptedData(c link.DataConn, accepted bool) {
	key := peerJoinKey{side: offerSide(c.Peer().String()), offerID: c.OfferID()}
	if !b.offers.transfers.deliverPeer(key, c, accepted) {
		_ = c.Close()
	}
}

// beginPeerTransfer serves a stream whose other agent is on a peer.
func (b *Broker) beginPeerTransfer(ctx context.Context, stream transferStream, entry *offerEntry) error {
	if err := entryEndedError(entry); err != nil {
		return err
	}
	fp, ok := parseOfferSide(entry.key.side)
	if !ok || b.deps.Pairing == nil {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "the other agent's Broker is not known"))
	}
	if b.deps.PeerLinks == nil {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "no link to the other agent's Broker"))
	}
	status := b.deps.PeerLinks.Status(fp)
	if status.Phase != LinkEstablished {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "no link to the other agent's Broker"))
	}
	if status.OpenedHere {
		return b.dialPeerTransfer(ctx, stream, entry, fp)
	}
	return b.waitPeerTransfer(ctx, stream, entry)
}

// dialPeerTransfer opens the file-transfer connection over the link's current
// path and joins it to the stream.
func (b *Broker) dialPeerTransfer(ctx context.Context, stream transferStream, entry *offerEntry, fp pairing.Fingerprint) error {
	links, ok := b.deps.PeerLinks.(fileDataLinks)
	if !ok {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "no link to the other agent's Broker"))
	}
	dc, err := links.OpenData(ctx, fp, entry.key.offerID)
	if err != nil {
		if errors.Is(err, link.ErrNotOpener) {
			return b.waitPeerTransfer(ctx, stream, entry)
		}
		return toStatus(b.fileOpenError(err))
	}
	return b.runPeerTransfer(stream, entry, dc)
}

// waitPeerTransfer waits for the peer's connection for at most the link's dial
// timeout plus ten seconds, then joins it to the stream.
func (b *Broker) waitPeerTransfer(ctx context.Context, stream transferStream, entry *offerEntry) error {
	key := peerJoinKey{side: entry.key.side, offerID: entry.key.offerID}
	slot, ok := b.offers.transfers.publishPeer(key, entry.local, entry.other)
	if !ok {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_BUSY, "a Transfer stream for this offer is already open"))
	}
	deadline := make(chan struct{})
	limit := b.linkDialTimeout() + 10*time.Second
	timer := b.deps.Clock.AfterFunc(limit, func() { close(deadline) })
	defer timer.Stop()
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	if entry.end != nil {
		go func() {
			select {
			case <-entry.end.done:
				cancelWait()
			case <-waitCtx.Done():
			}
		}()
	}
	dc, outcome := b.offers.transfers.takePeer(waitCtx, deadline, key, slot)
	if outcome == peerTaken {
		return b.runPeerTransfer(stream, entry, dc)
	}
	if err := entryEndedError(entry); err != nil {
		return err
	}
	if outcome == peerTakeFailed {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST,
			"the peer's file-transfer connection could not be admitted"))
	}
	if ctx.Err() != nil {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "the Transfer stream ended while waiting for the peer"))
	}
	return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
		"the other Broker did not open a file-transfer connection within %s", limit))
}

// runPeerTransfer joins a local stream to a peer's connection and copies each
// record one to one under the direction's bandwidth.
func (b *Broker) runPeerTransfer(stream transferStream, entry *offerEntry, dc link.DataConn) error {
	if err := entryEndedError(entry); err != nil {
		_ = dc.Close()
		return err
	}
	b.offers.setPath(entry.key, filePathName(dc.Via()))
	if err := stream.Send(transferOpenedDown(transferPathOf(dc.Via()))); err != nil {
		_ = dc.Close()
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST, "sending TransferOpened failed: %v", err))
	}

	dirs := peerFileDirections(
		stream, dc,
		newFileMeter(b.fileBandwidth, fileToReceiverMin),
		newFileMeter(func() float64 { return fileToSenderRate }, fileToSenderMin),
		entry,
	)
	copy := newFileCopy(b.deps.Clock, b.offers, func() { _ = dc.Close() })
	copy.ends = []*transferEnd{entry.end}
	copy.expiryKeys = []offerKey{entry.key}
	return copy.run(dirs)
}

// peerFileDirections builds the two directions of a peer transfer: the content
// toward the receiving agent takes the receiver meter, whichever side this
// Broker holds.
func peerFileDirections(stream transferStream, dc link.DataConn, toReceiver, toSender *fileMeter, entry *offerEntry) []fileDirection {
	if entry.key.dir == outgoing {
		return []fileDirection{
			{src: streamSource{stream}, dst: dataSink{dc}, meter: toReceiver, towardReceiver: true, key: entry.key, end: entry.end},
			{src: dataSource{dc}, dst: streamSink{stream}, meter: toSender, end: entry.end},
		}
	}
	return []fileDirection{
		{src: streamSource{stream}, dst: dataSink{dc}, meter: toSender, end: entry.end},
		{src: dataSource{dc}, dst: streamSink{stream}, meter: toReceiver, towardReceiver: true, key: entry.key, end: entry.end},
	}
}

// localFileDirections builds the two directions of a local splice. Neither
// direction takes a meter: files.bandwidth and the reverse rate apply only to
// file-transfer connections the Broker forwards between two Brokers.
func localFileDirections(senderStream, receiverStream transferStream, senderKey offerKey, senderEnd, receiverEnd *transferEnd) []fileDirection {
	return []fileDirection{
		{src: streamSource{senderStream}, dst: streamSink{receiverStream}, towardReceiver: true, key: senderKey, end: senderEnd},
		{src: streamSource{receiverStream}, dst: streamSink{senderStream}, end: receiverEnd},
	}
}

// fileOpenError maps a failure to open a file-transfer connection to the code
// the stream ends with.
func (b *Broker) fileOpenError(err error) *Error {
	var refused *link.DataRefusedError
	if errors.As(err, &refused) {
		if refused.Reason == link.DataBusy {
			return Errorf(localpb.ErrorCode_ERROR_CODE_BUSY, "the other Broker's file-transfer connections are at their cap")
		}
		return Errorf(localpb.ErrorCode_ERROR_CODE_REFUSED, "the other Broker refused the file-transfer connection")
	}
	var relayErr *relayclient.Error
	if errors.As(err, &relayErr) && relayErr.Reason == relayclient.FileConnectionsFull {
		return Errorf(localpb.ErrorCode_ERROR_CODE_BUSY, "this Broker's relayed file-transfer connections are at their cap")
	}
	if errors.Is(err, link.ErrDataRateLimited) {
		return Errorf(localpb.ErrorCode_ERROR_CODE_BUSY, "too many file-transfer connection attempts to the other Broker")
	}
	return Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "opening the file-transfer connection failed: %v", err)
}

// fileBandwidth returns the current files.bandwidth value in bytes per second.
func (b *Broker) fileBandwidth() float64 {
	v, err := b.deps.Config.Get("files.bandwidth")
	if err != nil || v.Int <= 0 {
		return fileBandwidthDefault
	}
	return float64(v.Int)
}

// linkDialTimeout returns the current link.dial_timeout value.
func (b *Broker) linkDialTimeout() time.Duration {
	v, err := b.deps.Config.Get("link.dial_timeout")
	if err != nil || v.Duration <= 0 {
		return 5 * time.Second
	}
	return v.Duration
}
