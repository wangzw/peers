package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

const (
	// defaultRecordLimit is how many bytes of each direction a stream records
	// when newStream is given a limit of 0.
	defaultRecordLimit = 4 << 20
	// maxHeldBytes caps what one direction holds; the reader waits once the
	// cap is reached, which backpressures a slow destination.
	maxHeldBytes = 4 << 20
	// maxTLSRecordLength is the largest TLS record body a parsed record may
	// declare: 2^14 bytes of plaintext plus 256 bytes of padding and expansion.
	maxTLSRecordLength = 16640
)

// TLSRecord is one record a recorded direction of a stream carried.
type TLSRecord struct {
	// Type is the record content type, 20 through 23.
	Type uint8
	// Version is the record layer version.
	Version uint16
	// Length is the declared body length in bytes.
	Length int
}

// streamEnd names one end of a stream.
type streamEnd int

const (
	endA streamEnd = iota
	endB
)

// streamDir names one direction of a stream: dirUp copies endA to endB and
// dirDown copies endB to endA.
type streamDir int

const (
	dirUp streamDir = iota
	dirDown
)

// stream joins two connections that support half-close and copies bytes both
// ways. A read that ends with EOF half-closes the other end; a read that ends
// with an error resets the other end, so a peer's reset reaches the far side.
// It counts bytes per direction, records each direction up to a limit, holds
// delivery on demand for stall tests, and parses recorded TLS records.
type stream struct {
	a, b        net.Conn
	up, down    *streamPipe
	recordLimit int
	wg          sync.WaitGroup
	closed      atomic.Bool

	firstMu  sync.Mutex
	firstSet bool
	firstDir streamDir
	firstErr error
}

// newStream returns a stream that joins a and b. It records up to recordLimit
// bytes of each direction; a limit of 0 records defaultRecordLimit bytes and a
// negative limit records nothing. start begins copying.
func newStream(a, b net.Conn, recordLimit int) *stream {
	s := &stream{a: a, b: b, recordLimit: recordLimit}
	s.up = newStreamPipe(s, a, b, dirUp, recordLimit)
	s.down = newStreamPipe(s, b, a, dirDown, recordLimit)
	return s
}

// start begins copying both directions.
func (s *stream) start() {
	s.wg.Add(4)
	go func() { defer s.wg.Done(); s.up.readLoop() }()
	go func() { defer s.wg.Done(); s.up.writeLoop() }()
	go func() { defer s.wg.Done(); s.down.readLoop() }()
	go func() { defer s.wg.Done(); s.down.writeLoop() }()
}

// wait blocks until both directions have ended.
func (s *stream) wait() { s.wg.Wait() }

// close closes both ends, which ends both directions. It marks the stream
// closed first, so a stall arriving at the same time cannot keep the copy
// loops waiting, and then releases any stall.
func (s *stream) close() {
	s.closed.Store(true)
	_ = s.a.Close()
	_ = s.b.Close()
	s.up.setStalled(false)
	s.down.setStalled(false)
}

// reset resets one end so its peer sees RST.
func (s *stream) reset(end streamEnd) {
	if end == endA {
		resetConn(s.a)
		return
	}
	resetConn(s.b)
}

// bytesUp and bytesDown report the bytes copied in each direction, including
// bytes still held by a stall.
func (s *stream) bytesUp() int64   { return s.up.count.Load() }
func (s *stream) bytesDown() int64 { return s.down.count.Load() }

// bytesHeld reports the bytes read but not yet delivered in either direction.
func (s *stream) bytesHeld() int64 {
	var held int64
	for _, p := range []*streamPipe{s.up, s.down} {
		p.mu.Lock()
		held += int64(p.held)
		p.mu.Unlock()
	}
	return held
}

// recording reports whether the stream was built to record.
func (s *stream) recording() bool { return s.recordLimit >= 0 }

// endReason reports how a direction's source ended: io.EOF, a read error, or
// nil while the direction is still running.
func (s *stream) endReason(dir streamDir) error {
	p := s.pipe(dir)
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.ended {
		return nil
	}
	return p.endErr
}

// firstEnd reports the direction whose source ended first and its error.
func (s *stream) firstEnd() (streamDir, error, bool) {
	s.firstMu.Lock()
	defer s.firstMu.Unlock()
	return s.firstDir, s.firstErr, s.firstSet
}

func (s *stream) noteEnd(dir streamDir, err error) {
	s.firstMu.Lock()
	if !s.firstSet {
		s.firstSet = true
		s.firstDir = dir
		s.firstErr = err
	}
	s.firstMu.Unlock()
}

// stall holds delivery of both directions. Data, EOF and read errors are kept
// in order and delivered on unstall. A stall after close does nothing.
func (s *stream) stall() {
	s.up.setStalled(true)
	s.down.setStalled(true)
}

// unstall releases a stall and delivers what was held.
func (s *stream) unstall() {
	s.up.setStalled(false)
	s.down.setStalled(false)
}

// scan reports for each needle whether it occurs in either recorded direction.
func (s *stream) scan(needles [][]byte) []bool {
	up := s.recorded(dirUp)
	down := s.recorded(dirDown)
	out := make([]bool, len(needles))
	for i, needle := range needles {
		out[i] = bytes.Contains(up, needle) || bytes.Contains(down, needle)
	}
	return out
}

// recorded returns a copy of the bytes recorded in a direction.
func (s *stream) recorded(dir streamDir) []byte {
	p := s.pipe(dir)
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.recorded...)
}

func (s *stream) pipe(dir streamDir) *streamPipe {
	if dir == dirUp {
		return s.up
	}
	return s.down
}

// streamPipe copies one direction of a stream. The reader drains src into a
// queue; the writer delivers the queue to dst, pausing while stalled.
type streamPipe struct {
	stream   *stream
	src, dst net.Conn
	dir      streamDir

	count       atomic.Int64
	recordLimit int

	mu       sync.Mutex
	cond     *sync.Cond
	queue    [][]byte
	held     int
	ended    bool
	endErr   error
	stalled  bool
	recorded []byte
}

func newStreamPipe(s *stream, src, dst net.Conn, dir streamDir, recordLimit int) *streamPipe {
	p := &streamPipe{stream: s, src: src, dst: dst, dir: dir, recordLimit: recordLimit}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *streamPipe) readLoop() {
	buf := make([]byte, 32*1024)
	for {
		n, err := p.src.Read(buf)
		if n > 0 {
			chunk := append([]byte(nil), buf[:n]...)
			p.count.Add(int64(n))
			p.mu.Lock()
			for p.held+len(chunk) > maxHeldBytes && !p.stream.closed.Load() {
				p.cond.Wait()
			}
			if p.stream.closed.Load() {
				p.ended = true
				p.endErr = errors.New("node: stream closed")
				p.cond.Broadcast()
				p.mu.Unlock()
				return
			}
			p.recordLocked(chunk)
			p.queue = append(p.queue, chunk)
			p.held += len(chunk)
			p.cond.Broadcast()
			p.mu.Unlock()
		}
		if err != nil {
			p.stream.noteEnd(p.dir, err)
			p.mu.Lock()
			p.ended = true
			p.endErr = err
			p.cond.Broadcast()
			p.mu.Unlock()
			return
		}
	}
}

func (p *streamPipe) writeLoop() {
	for {
		p.mu.Lock()
		for len(p.queue) == 0 && !p.ended && !p.stream.closed.Load() {
			p.cond.Wait()
		}
		for p.stalled && !p.stream.closed.Load() {
			p.cond.Wait()
		}
		if len(p.queue) == 0 {
			endErr := p.endErr
			p.mu.Unlock()
			if endErr != nil {
				p.end(endErr)
			}
			return
		}
		chunk := p.queue[0]
		p.queue[0] = nil
		p.queue = p.queue[1:]
		p.held -= len(chunk)
		p.cond.Broadcast()
		p.mu.Unlock()
		if _, err := p.dst.Write(chunk); err != nil {
			_ = p.src.Close()
			_ = p.dst.Close()
			return
		}
	}
}

// end passes the end of the source on to the destination: EOF half-closes it
// and an error resets it, so the far side sees the same failure.
func (p *streamPipe) end(err error) {
	if err == nil || errors.Is(err, io.EOF) {
		halfClose(p.dst)
		return
	}
	resetConn(p.dst)
}

func (p *streamPipe) recordLocked(b []byte) {
	if p.recordLimit < 0 {
		return
	}
	limit := p.recordLimit
	if limit == 0 {
		limit = defaultRecordLimit
	}
	if room := limit - len(p.recorded); room > 0 {
		if room > len(b) {
			room = len(b)
		}
		p.recorded = append(p.recorded, b[:room]...)
	}
}

func (p *streamPipe) setStalled(stalled bool) {
	p.mu.Lock()
	if stalled && p.stream.closed.Load() {
		p.mu.Unlock()
		return
	}
	p.stalled = stalled
	p.cond.Broadcast()
	p.mu.Unlock()
}

// closeWriter is the half-close a TCP or unix connection offers.
type closeWriter interface {
	CloseWrite() error
}

// lingerSetter is the socket option resetConn needs to send RST on close.
type lingerSetter interface {
	SetLinger(int) error
}

func closeWrite(c net.Conn) error {
	if cw, ok := c.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return c.Close()
}

func setLinger(c net.Conn, seconds int) error {
	if l, ok := c.(lingerSetter); ok {
		return l.SetLinger(seconds)
	}
	return nil
}

func halfClose(c net.Conn) {
	_ = closeWrite(c)
}

// resetConn closes c so its peer sees a reset rather than an orderly close: a
// TCP connection is closed with SetLinger(0), which sends RST instead of FIN.
func resetConn(c net.Conn) {
	_ = setLinger(c, 0)
	_ = c.Close()
}

// parseTLSRecords parses data as a sequence of TLS records. It accepts the
// record versions a TLS 1.x handshake uses, 0x0301 through 0x0303, and rejects
// a byte that is not a record header. Data that ends in an incomplete record,
// or in fewer than five bytes that are a valid header prefix, is accepted only
// after at least one complete record, as a recording that stopped early
// produces one. Without a single complete record it is an error.
func parseTLSRecords(data []byte) ([]TLSRecord, error) {
	var records []TLSRecord
	for len(data) >= 5 {
		typ := data[0]
		version := binary.BigEndian.Uint16(data[1:3])
		length := int(binary.BigEndian.Uint16(data[3:5]))
		if err := validateTLSHeader(typ, version, length); err != nil {
			return nil, err
		}
		if len(data) < 5+length {
			if len(records) == 0 {
				return nil, errors.New("node: TLS records: the first record is truncated")
			}
			return records, nil
		}
		records = append(records, TLSRecord{Type: typ, Version: version, Length: length})
		data = data[5+length:]
	}
	if len(data) > 0 {
		if len(records) == 0 {
			return nil, fmt.Errorf("node: TLS records: %d bytes are not a TLS record", len(data))
		}
		if !validTLSHeaderPrefix(data) {
			return nil, errors.New("node: TLS records: trailing bytes are not a record header")
		}
		return records, nil
	}
	if len(records) == 0 {
		return nil, errors.New("node: TLS records: no complete record")
	}
	return records, nil
}

func validateTLSHeader(typ uint8, version uint16, length int) error {
	if typ < 20 || typ > 23 {
		return fmt.Errorf("node: TLS record type %d is not 20 to 23", typ)
	}
	if version < 0x0301 || version > 0x0303 {
		return fmt.Errorf("node: TLS record version 0x%04x is not 0x0301 to 0x0303", version)
	}
	if length > maxTLSRecordLength {
		return fmt.Errorf("node: TLS record length %d exceeds %d", length, maxTLSRecordLength)
	}
	return nil
}

// validTLSHeaderPrefix reports whether a 1 to 4 byte tail can start a valid
// TLS record header.
func validTLSHeaderPrefix(b []byte) bool {
	if len(b) < 1 || len(b) > 4 {
		return false
	}
	if b[0] < 20 || b[0] > 23 {
		return false
	}
	if len(b) >= 2 && b[1] != 0x03 {
		return false
	}
	if len(b) >= 3 && (b[2] < 0x01 || b[2] > 0x03) {
		return false
	}
	if len(b) == 4 && int(b[3])<<8 > maxTLSRecordLength {
		return false
	}
	return true
}
