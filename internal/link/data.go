package link

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// MaxDataRecord is the cap of one KindData payload: 64 KiB of plaintext plus
// 512 bytes for the record header and the AEAD tag.
const MaxDataRecord = 64<<10 + 512

const (
	// dataAttemptBurst is the number of file-transfer connection attempts one
	// peer's bucket holds; one returns every dataAttemptRefill.
	dataAttemptBurst  = 8
	dataAttemptRefill = 10 * time.Second
	// maxDataConnsPerPeer is the fixed cap on established file-transfer
	// connections one peer may hold on the accepting side.
	maxDataConnsPerPeer = 8
	// dataDecisionTimeout is how long the acceptor's handler may take to decide
	// before the connection is refused.
	dataDecisionTimeout = 10 * time.Second
)

// DataConn is one established file-transfer connection; Recv and Send carry one
// KindData payload each, and records are at most MaxDataRecord bytes.
type DataConn interface {
	// Peer is the other side's fingerprint.
	Peer() Fingerprint
	// OfferID is the offer the connection was opened for.
	OfferID() string
	// Via is the relay's canonical host:port when the connection is relayed, and
	// empty when direct.
	Via() string
	// Recv returns one transfer record, blocking until one arrives or the
	// connection ends.
	Recv() ([]byte, error)
	// Send writes one transfer record.
	Send(record []byte) error
	// Close ends the connection.
	Close() error
}

// DataRefusal is the reason of a refused KindDataOpen.
type DataRefusal uint8

const (
	// DataRefused means the peer holds no accepted offer for this connection, or
	// no open Transfer stream.
	DataRefused DataRefusal = iota + 1
	// DataBusy means the peer's file-transfer connections are at their cap, or a
	// relay refused the connection.
	DataBusy
)

// DataRefusedError is OpenData's error when the other side answered Reject.
type DataRefusedError struct{ Reason DataRefusal }

// Error returns the message naming the refusal.
func (e *DataRefusedError) Error() string {
	return fmt.Sprintf("link: the peer refused the file-transfer connection (%s)", e.Reason)
}

// ErrDataRateLimited is OpenData's error when the peer's bucket of file-transfer
// connection attempts is empty; nothing was dialed.
var ErrDataRateLimited = errors.New("link: too many file-transfer connection attempts to this peer")

// Details of the two file_transfer_refused records link writes.
const (
	detailRoleMismatch           = "role_mismatch"
	detailConnectionTypeMismatch = "connection_type_mismatch"
)

// dataRefusalError carries a DataRefusal in the error a HandleDataOpen handler
// returns.
type dataRefusalError struct{ reason DataRefusal }

func (e *dataRefusalError) Error() string { return "link: " + e.reason.String() }

// RefuseData returns the error a HandleDataOpen handler returns to make link
// answer Reject with r.
func RefuseData(r DataRefusal) error { return &dataRefusalError{reason: r} }

// dataRefusalOf reports the DataRefusal an error carries.
func dataRefusalOf(err error) (DataRefusal, bool) {
	var e *dataRefusalError
	if errors.As(err, &e) {
		return e.reason, true
	}
	return 0, false
}

// HandleDataOpen registers h for inbound file-transfer connections whose
// KindDataOpen came from the peer that opened the link's current connection. h
// runs on the connection's own goroutine with a context that expires 10 seconds
// after KindDataOpen arrived and decides without writing: a nil error makes
// link answer KindDataAccept, after running AdmitFile on a relayed connection,
// and h then owns c, while an error makes link answer Reject with the error's
// DataRefusal reason (refused when it carries none) and close c. A Send on c
// blocks until the answer is written, so no record precedes it. When AdmitFile
// or the answer fails, link closes c and h sees a connection that ended. A nil
// h refuses every inbound file-transfer connection.
func (l *Link) HandleDataOpen(h func(ctx context.Context, c DataConn) error) {
	l.dataMu.Lock()
	l.dataHandler = h
	l.dataMu.Unlock()
}

// HandleDataAccepted registers f to receive each file-transfer connection this
// side's handler accepted, after KindDataAccept is written and before any record
// is forwarded. It also receives a connection the handler accepted when
// AdmitFile, a Drop or the answer then fails, with accepted false, so the
// transfer waiting for it ends as a lost connection instead of waiting out its
// own deadline. A nil f drops the handoff; the caller then closes the connection.
func (l *Link) HandleDataAccepted(f func(DataConn, bool)) {
	l.dataMu.Lock()
	l.dataAccepted = f
	l.dataMu.Unlock()
}

// notifyDataAccepted hands dc to the accepted callback, if one is registered,
// naming whether it could be admitted.
func (l *Link) notifyDataAccepted(dc *dataConn, accepted bool) {
	l.dataMu.Lock()
	f := l.dataAccepted
	l.dataMu.Unlock()
	if f != nil {
		f(dc, accepted)
	}
}

// dataConn is one established file-transfer connection.
type dataConn struct {
	l       *Link
	c       *conn
	peer    Fingerprint
	offerID string
	via     string
	// accepted is closed once an accepted connection's KindDataAccept is
	// written; Send waits for it, so no record precedes the answer. It is nil
	// on a dialed connection.
	accepted   chan struct{}
	acceptOnce sync.Once
	// inbound reports a connection this side accepted; such a connection holds
	// a slot of the per-peer cap until it closes.
	inbound bool
	// seq orders established connections; higher is newer.
	seq uint64

	finished  sync.Once
	closeOnce sync.Once
}

// markAccepted releases Send on an accepted connection; it runs once, after the
// answer is written.
func (d *dataConn) markAccepted() {
	if d.accepted != nil {
		d.acceptOnce.Do(func() { close(d.accepted) })
	}
}

// dataFrameValidator accepts only the frames a file-transfer connection may
// carry after KindDataAccept.
func dataFrameValidator(f *linkpb.Frame) bool {
	return f.GetKind() == linkpb.KindData && len(f.GetPayload()) <= MaxDataRecord
}

func (d *dataConn) Peer() Fingerprint { return d.peer }
func (d *dataConn) OfferID() string   { return d.offerID }
func (d *dataConn) Via() string       { return d.via }

// Recv returns the next record. A frame of another kind, or one above
// MaxDataRecord, closes the connection.
func (d *dataConn) Recv() ([]byte, error) {
	f, err := d.c.recv(context.Background())
	if err != nil {
		return nil, err
	}
	if !dataFrameValidator(f) {
		d.c.closeAsync(FailProtocol)
		return nil, fmt.Errorf("%w: frame kind %d or %d-byte payload on a file-transfer connection",
			errMalformed, f.GetKind(), len(f.GetPayload()))
	}
	return f.GetPayload(), nil
}

// Send writes one record. On a connection this side accepted, it waits until
// KindDataAccept is written, so no record precedes it. It blocks until the
// transport has written the frame and the peer's flow control admits it, so a
// peer that stops reading slows its sender and no queue of records accumulates;
// a record above MaxDataRecord is refused and nothing is sent. It returns an
// error when the connection ends.
func (d *dataConn) Send(record []byte) error {
	if len(record) > MaxDataRecord {
		return fmt.Errorf("link: record is %d bytes, above the %d-byte limit", len(record), MaxDataRecord)
	}
	if d.accepted != nil {
		select {
		case <-d.accepted:
		case <-d.c.done():
			return d.c.closedErr()
		}
	}
	// The send lock is the one sendDirect uses, so the accept frame and the first
	// record cannot reach the stream together.
	d.c.sendMu.Lock()
	defer d.c.sendMu.Unlock()
	select {
	case <-d.c.done():
		return d.c.closedErr()
	default:
	}
	return d.c.stream.Send(&linkpb.Frame{Kind: linkpb.KindData, Payload: record})
}

// Close ends the connection and releases its slot.
func (d *dataConn) Close() error {
	d.closeOnce.Do(func() { d.c.closeAsync(FailConnectionLost) })
	return nil
}

// dataPeer holds the file-transfer state of one peer: the handshake semaphore,
// the attempt bucket, the established connections and the slots the per-peer
// cap holds. All fields but the semaphore are guarded by Link.dataMu.
type dataPeer struct {
	// handshake is a one-token semaphore serialising OpenData handshakes; a
	// token is sent to take it and received to release it. It is never held
	// with Link.mu.
	handshake chan struct{}
	// dropped is closed when the peer is dropped, so an OpenData or a handler
	// already in flight gives up; it is replaced with a fresh channel under
	// dataMu so a later pairing works.
	dropped chan struct{}

	tokens   int
	refilled time.Time
	conns    map[*dataConn]struct{}
	slots    int
}

// dataPeerLocked returns the state of peer, creating it when absent; the caller
// must hold l.dataMu.
func (l *Link) dataPeerLocked(peer Fingerprint, now time.Time) *dataPeer {
	dp := l.dataPeers[peer]
	if dp == nil {
		dp = &dataPeer{
			handshake: make(chan struct{}, 1),
			dropped:   make(chan struct{}),
			tokens:    dataAttemptBurst,
			refilled:  now,
			conns:     make(map[*dataConn]struct{}),
		}
		l.dataPeers[peer] = dp
	}
	return dp
}

// dataPeerState returns the state of peer and its drop channel under one lock,
// so a Drop that happens just before the call is not missed.
func (l *Link) dataPeerState(peer Fingerprint) (*dataPeer, <-chan struct{}) {
	l.dataMu.Lock()
	defer l.dataMu.Unlock()
	dp := l.dataPeerLocked(peer, l.clock.Now())
	return dp, dp.dropped
}

// dataDropError reports why a file-transfer attempt must give up: ErrNotEstablished
// when peer was dropped, ErrClosed when the Link closed, nil otherwise.
func (l *Link) dataDropError(drop <-chan struct{}) error {
	select {
	case <-drop:
		return ErrNotEstablished
	default:
	}
	select {
	case <-l.rootCtx.Done():
		return ErrClosed
	default:
	}
	return nil
}

// droppedAlready reports whether drop is closed.
func droppedAlready(drop <-chan struct{}) bool {
	select {
	case <-drop:
		return true
	default:
		return false
	}
}

// markDataDropped cancels the file-transfer work in flight for peer and arms a
// fresh channel for a later pairing. It creates no state for a peer that never
// held a file-transfer connection, so strangers cannot grow the registry.
func (l *Link) markDataDropped(peer Fingerprint) {
	l.dataMu.Lock()
	if dp := l.dataPeers[peer]; dp != nil {
		close(dp.dropped)
		dp.dropped = make(chan struct{})
	}
	l.dataMu.Unlock()
}

// takeDataAttempt takes one token from peer's bucket, refilling it first; it
// reports false when the bucket is empty.
func (l *Link) takeDataAttempt(peer Fingerprint, now time.Time) bool {
	l.dataMu.Lock()
	defer l.dataMu.Unlock()
	dp := l.dataPeerLocked(peer, now)
	if elapsed := now.Sub(dp.refilled); elapsed >= dataAttemptRefill {
		n := int(elapsed / dataAttemptRefill)
		dp.tokens += n
		if dp.tokens > dataAttemptBurst {
			dp.tokens = dataAttemptBurst
		}
		dp.refilled = dp.refilled.Add(time.Duration(n) * dataAttemptRefill)
	}
	if dp.tokens <= 0 {
		return false
	}
	dp.tokens--
	return true
}

// registerDataConn records dc as established and starts its watcher, which
// releases it when the connection closes. It refuses a Drop or a Close that
// happened between the last check and this call, so a connection is never
// registered under a peer that is gone.
func (l *Link) registerDataConn(dc *dataConn, drop <-chan struct{}) error {
	l.dataMu.Lock()
	if l.dataClosed {
		l.dataMu.Unlock()
		return ErrClosed
	}
	dp := l.dataPeerLocked(dc.peer, l.clock.Now())
	if droppedAlready(drop) || dp.dropped != drop {
		l.dataMu.Unlock()
		return ErrNotEstablished
	}
	l.markEstablishedLocked(dc, dp)
	l.dataMu.Unlock()

	l.watchDataConn(dc)
	return nil
}

// markEstablishedLocked numbers dc as the newest established connection and
// records it under dp; the caller must hold l.dataMu.
func (l *Link) markEstablishedLocked(dc *dataConn, dp *dataPeer) {
	l.dataSeq++
	dc.seq = l.dataSeq
	dp.conns[dc] = struct{}{}
}

// watchDataConn releases dc once its connection ends.
func (l *Link) watchDataConn(dc *dataConn) {
	go func() {
		<-dc.c.done()
		l.finishDataConn(dc)
	}()
}

// finishDataConn forgets dc and releases its per-peer slot; it runs once.
func (l *Link) finishDataConn(dc *dataConn) {
	dc.finished.Do(func() {
		l.dataMu.Lock()
		if dp := l.dataPeers[dc.peer]; dp != nil {
			delete(dp.conns, dc)
			if dc.inbound && dp.slots > 0 {
				dp.slots--
			}
		}
		l.dataMu.Unlock()
	})
}

// reserveDataSlot takes one slot of the per-peer cap for an inbound connection,
// adding dc to the registry and starting its watcher; it reports false at the
// cap.
func (l *Link) reserveDataSlot(dc *dataConn) bool {
	l.dataMu.Lock()
	if l.dataClosed {
		l.dataMu.Unlock()
		return false
	}
	dp := l.dataPeerLocked(dc.peer, l.clock.Now())
	if dp.slots >= maxDataConnsPerPeer {
		l.dataMu.Unlock()
		return false
	}
	dp.slots++
	dp.conns[dc] = struct{}{}
	l.dataMu.Unlock()

	l.watchDataConn(dc)
	return true
}

// closeDataConns closes every file-transfer connection of peer, established or
// still waiting for its handler.
func (l *Link) closeDataConns(peer Fingerprint) {
	l.dataMu.Lock()
	var conns []*dataConn
	if dp := l.dataPeers[peer]; dp != nil {
		for dc := range dp.conns {
			conns = append(conns, dc)
		}
	}
	l.dataMu.Unlock()
	for _, dc := range conns {
		_ = dc.Close()
	}
}

// closeNewestDataConnThrough closes the newest established file-transfer
// connection that runs through relay, if any; it lets the link's next attempt
// find the relay slot free.
func (l *Link) closeNewestDataConnThrough(relay string) {
	l.dataMu.Lock()
	var newest *dataConn
	for _, dp := range l.dataPeers {
		for dc := range dp.conns {
			if dc.seq == 0 || dc.via != relay {
				continue
			}
			if newest == nil || dc.seq > newest.seq {
				newest = dc
			}
		}
	}
	l.dataMu.Unlock()
	if newest != nil {
		_ = newest.Close()
	}
}

// encodeDataOpen builds the first frame of a file-transfer connection.
func encodeDataOpen(offerID string) *linkpb.Frame {
	return marshalFrame(linkpb.KindDataOpen, &linkpb.DataOpen{OfferId: offerID})
}

// encodeDataAccept builds the answer that joins a file-transfer connection; its
// payload is empty.
func encodeDataAccept() *linkpb.Frame {
	return &linkpb.Frame{Kind: linkpb.KindDataAccept}
}

// decodeDataOpen checks the kind and decodes the offer id; it does not judge the
// id's form.
func decodeDataOpen(f *linkpb.Frame) (*linkpb.DataOpen, error) {
	msg := new(linkpb.DataOpen)
	if err := unmarshalFrame(f, linkpb.KindDataOpen, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

// rejectToDataRefusal maps a Reject reason to the refusal OpenData reports.
func rejectToDataRefusal(r linkpb.RejectReason) DataRefusal {
	if r == linkpb.RejectReason_REJECT_REASON_BUSY {
		return DataBusy
	}
	return DataRefused
}

// OpenData opens a file-transfer connection to peer for the offer offerID over
// the link's current path; this side must have opened the established link's
// current connection. It returns once the other side answered KindDataAccept; a
// Reject returns *DataRefusedError with its reason, and ErrDataRateLimited when
// the peer's attempts are used up. It returns ErrNotEstablished without a link
// and ErrNotOpener when the peer opened the link's current connection, both
// without dialing. Calls for one peer run their handshakes one at a time.
func (l *Link) OpenData(ctx context.Context, peer Fingerprint, offerID string) (DataConn, error) {
	_, _, openedHere, ok := l.dataPath(peer)
	if !ok {
		return nil, ErrNotEstablished
	}
	if !openedHere {
		return nil, ErrNotOpener
	}
	if !l.takeDataAttempt(peer, l.clock.Now()) {
		return nil, ErrDataRateLimited
	}

	dp, drop := l.dataPeerState(peer)
	select {
	case dp.handshake <- struct{}{}:
		defer func() { <-dp.handshake }()
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-drop:
		return nil, ErrNotEstablished
	case <-l.rootCtx.Done():
		return nil, ErrClosed
	}

	// The link may have moved or gone while the handshake waited for its turn.
	via, addr, openedHere, ok := l.dataPath(peer)
	if !ok {
		return nil, ErrNotEstablished
	}
	if !openedHere {
		return nil, ErrNotOpener
	}

	check := func(presented Fingerprint) bool { return presented == peer }
	var (
		tc       *tls.Conn
		identity peerIdentity
		target   string
		err      error
	)
	if via != "" {
		if l.relays == nil {
			return nil, errors.New("link: no relay client is available")
		}
		rendezvous, idErr := relayaddr.ID(via, [32]byte(peer))
		if idErr != nil {
			return nil, idErr
		}
		tc, identity, err = l.dialRelayTLS(ctx, via, rendezvous, relayclient.PurposeFile, check)
		target = via
	} else {
		if addr == "" {
			return nil, errors.New("link: the established link has no address")
		}
		tc, identity, err = l.dialTLS(ctx, addr, check)
		target = addr
	}
	if err != nil {
		return nil, err
	}

	c, err := l.openClientStream(tc, identity, target)
	if err != nil {
		return nil, err
	}
	dc := &dataConn{l: l, c: c, peer: peer, offerID: offerID, via: via}

	sendCtx, release := l.timerCtx(l.settings.DialTimeout())
	err = c.sendDirect(sendCtx, encodeDataOpen(offerID))
	release()
	if err != nil {
		c.closeAsync(FailConnectionLost)
		return nil, err
	}

	// The answer is bounded by link.dial_timeout plus the acceptor's decision
	// time, and ends if the peer is dropped or the Link closes meanwhile.
	answerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if stop := l.clock.AfterFunc(l.settings.DialTimeout()+dataDecisionTimeout, cancel); stop != nil {
		defer stop()
	}
	watch := make(chan struct{})
	defer close(watch)
	go func() {
		select {
		case <-drop:
			cancel()
		case <-l.rootCtx.Done():
			cancel()
		case <-watch:
		}
	}()
	f, err := c.recv(answerCtx)
	if err != nil {
		c.closeAsync(FailConnectionLost)
		if dropErr := l.dataDropError(drop); dropErr != nil {
			return nil, dropErr
		}
		return nil, err
	}
	switch f.GetKind() {
	case linkpb.KindDataAccept:
		if dropErr := l.dataDropError(drop); dropErr != nil {
			c.closeAsync(FailConnectionLost)
			return nil, dropErr
		}
		c.setValidator(dataFrameValidator)
		c.startReader()
		if rerr := l.registerDataConn(dc, drop); rerr != nil {
			c.closeAsync(FailConnectionLost)
			return nil, rerr
		}
		return dc, nil
	case linkpb.KindReject:
		c.closeAsync(FailConnectionLost)
		reason, decodeErr := decodeReject(f)
		if decodeErr != nil {
			return nil, decodeErr
		}
		return nil, &DataRefusedError{Reason: rejectToDataRefusal(reason)}
	default:
		c.closeAsync(FailProtocol)
		return nil, fmt.Errorf("%w: unexpected answer kind %d", errMalformed, f.GetKind())
	}
}

// dataPath returns the link's current path to peer and whether this side
// opened its current connection, or reports false when no link is established.
func (l *Link) dataPath(peer Fingerprint) (via, addr string, openedHere, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[peer]
	if l.closed || rec == nil || rec.phase != PhaseEstablished || rec.conn == nil {
		return "", "", false, false
	}
	return rec.relay, rec.address, rec.openedHere, true
}

// peerOpenedCurrentLink reports whether a link with peer is established and
// the peer opened its current connection.
func (l *Link) peerOpenedCurrentLink(peer Fingerprint) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[peer]
	return !l.closed && rec != nil && rec.phase == PhaseEstablished && rec.conn != nil && !rec.openedHere
}

// auditFileTransferRefused writes one file_transfer_refused record naming fp
// and the reason link fixed.
func (l *Link) auditFileTransferRefused(fp Fingerprint, detail string) {
	alias, _ := l.peers.Alias(fp)
	l.settings.Audit(config.Event{
		Time:     l.clock.Now(),
		Event:    config.EventFileTransferRefused,
		Peer:     &config.PeerRef{Fingerprint: fp, Alias: alias},
		Detail:   detail,
		MergeKey: detail,
	})
}

// serveDataOpen routes a first frame KindDataOpen from a known peer: from the
// peer that opened the link's current connection it goes to the registered
// handler, or is refused; from any other peer, or when no link is established,
// it is refused as a role mismatch. It never touches the link record.
func (l *Link) serveDataOpen(c *conn, t *trackedConn, f *linkpb.Frame, gen uint64) {
	fp := c.id.fp
	open, err := decodeDataOpen(f)
	if err != nil {
		c.closeAsync(FailProtocol)
		return
	}

	if !l.peerOpenedCurrentLink(fp) {
		l.logger.Warn("link: inbound file-transfer connection from a peer that did not open the link's current connection",
			"peer", fp)
		l.auditFileTransferRefused(fp, detailRoleMismatch)
		fromAcceptor := l.peers.Role(fp) == pairing.RoleAcceptor
		l.rejectAndLingerFrom(c, linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH, fromAcceptor)
		return
	}

	// A Drop between the role lookup and here must not let the handler accept a
	// connection for a peer no longer paired.
	if l.dropGeneration(fp) != gen {
		l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_REFUSED)
		return
	}

	l.dataMu.Lock()
	h := l.dataHandler
	l.dataMu.Unlock()
	if h == nil {
		l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_REFUSED)
		return
	}

	dc := &dataConn{
		l:        l,
		c:        c,
		peer:     fp,
		offerID:  open.GetOfferId(),
		via:      connectionRelay(c.id.remote),
		inbound:  true,
		accepted: make(chan struct{}),
	}
	// No record reaches the stream before the answer: Send waits for this mark,
	// which runs only once KindDataAccept is written.
	relayed := t != nil && t.purpose == relayclient.PurposeFile
	if !l.reserveDataSlot(dc) {
		l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_BUSY)
		return
	}

	ctx, release := l.dataDecisionCtx()
	herr := h(ctx, dc)
	release()
	if herr != nil {
		l.finishDataConn(dc)
		reason := linkpb.RejectReason_REJECT_REASON_REFUSED
		if r, ok := dataRefusalOf(herr); ok && r == DataBusy {
			reason = linkpb.RejectReason_REJECT_REASON_BUSY
		}
		l.rejectAndLinger(c, reason)
		return
	}

	// A Drop while the handler ran refuses the connection rather than joining it.
	if l.dropGeneration(fp) != gen {
		l.finishDataConn(dc)
		l.notifyDataAccepted(dc, false)
		l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_REFUSED)
		return
	}

	if relayed && l.relays != nil {
		if aerr := l.relays.AdmitFile(t.Conn); aerr != nil {
			l.finishDataConn(dc)
			l.notifyDataAccepted(dc, false)
			l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_BUSY)
			return
		}
	}

	acceptCtx, releaseAccept := l.timerCtx(l.helloTimeout)
	serr := c.sendDirect(acceptCtx, encodeDataAccept())
	releaseAccept()
	if serr != nil {
		l.finishDataConn(dc)
		c.closeAsync(FailConnectionLost)
		l.notifyDataAccepted(dc, false)
		return
	}
	// The answer is written: records may flow, and the transfer that forwards
	// them is handed the connection.
	dc.markAccepted()

	// The connection leaves the unauthenticated caps and its known-peer pool once
	// the answer is sent; established file-transfer connections count only toward
	// the per-peer cap.
	if t != nil {
		t.authenticated()
	}
	if l.afterDataAccept != nil {
		l.afterDataAccept(dc)
	}
	l.markDataConnEstablished(dc)
	c.setValidator(dataFrameValidator)
	c.startReader()
	l.notifyDataAccepted(dc, true)
}

// markDataConnEstablished numbers dc as the newest established connection only
// while its watcher still holds it. A connection that closed in the window after
// KindDataAccept has already been released by finishDataConn and must not be
// added back, or closeNewestDataConnThrough could later pick a dead connection.
func (l *Link) markDataConnEstablished(dc *dataConn) {
	l.dataMu.Lock()
	dp := l.dataPeerLocked(dc.peer, l.clock.Now())
	if _, ok := dp.conns[dc]; ok {
		l.markEstablishedLocked(dc, dp)
	}
	l.dataMu.Unlock()
}

// dataDecisionCtx returns the handler's context, which expires
// dataDecisionTimeout after the call, or when the Link closes.
func (l *Link) dataDecisionCtx() (context.Context, func()) {
	ctx, cancel := context.WithCancel(l.rootCtx)
	stop := l.clock.AfterFunc(dataDecisionTimeout, cancel)
	return ctx, func() {
		if stop != nil {
			stop()
		}
		cancel()
	}
}

// relayRefusalFreesFileConn reports whether a failed relay attempt may be
// caused by this Broker's relay resources being held by file-transfer
// connections, so that the newest one through that relay is closed.
func relayRefusalFreesFileConn(err error) bool {
	var relayErr *relayclient.Error
	if !errors.As(err, &relayErr) {
		return false
	}
	return relayErr.Reason == relayclient.CannotJoin
}
