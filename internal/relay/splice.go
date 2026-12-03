package relay

import (
	"time"
)

// copyBufferSize is the largest read one copy loop takes at a time.
const copyBufferSize = 32 << 10

// startSplice runs one relayed connection's two copy loops until either side
// closes, then closes both and writes the connection's log line.
func (s *server) startSplice(rc *relayedConn) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.splice(rc)
	}()
}

// splice copies bytes in both directions until one ends, then closes both legs
// and logs the connection.
func (s *server) splice(rc *relayedConn) {
	rc.lastActivity.Store(s.clock().UnixNano())
	_ = rc.dialLeg.conn.SetDeadline(time.Time{})
	_ = rc.acceptLeg.conn.SetDeadline(time.Time{})

	reasons := make(chan string, 2)
	go func() { reasons <- s.copyOne(rc, rc.dialLeg, rc.acceptLeg) }()
	go func() { reasons <- s.copyOne(rc, rc.acceptLeg, rc.dialLeg) }()
	reason := <-reasons
	rc.closeConns()
	<-reasons
	s.finishRelayed(rc, reason)
}

// copyOne copies bytes from src to dst, charging each read to both relay users'
// bandwidth buckets. It returns the close reason of the direction that ended.
func (s *server) copyOne(rc *relayedConn, src, dst *leg) string {
	for {
		cfg := s.cfg.Load()
		_ = src.tls.SetReadDeadline(time.Unix(0, rc.lastActivity.Load()).Add(cfg.idleTimeout))
		buf := make([]byte, copyChunk(cfg, rc))
		n, err := src.tls.Read(buf)
		if n > 0 {
			rc.lastActivity.Store(s.clock().UnixNano())
			if wait := s.reserveCopyBytes(rc, cfg, int64(n)); wait > 0 {
				rc.throttled.Add(int64(wait))
				s.beginThrottled(rc)
				select {
				case <-time.After(wait):
					s.endThrottled(rc)
				case <-s.ctx.Done():
					s.endThrottled(rc)
					return closeRelayStopping
				}
			}
			_ = dst.tls.SetWriteDeadline(s.clock().Add(cfg.idleTimeout))
			if _, werr := dst.tls.Write(buf[:n]); werr != nil {
				return s.transferCloseReason(werr, cfg)
			}
		}
		if err == nil {
			continue
		}
		if isTimeout(err) && s.clock().Sub(time.Unix(0, rc.lastActivity.Load())) < cfg.idleTimeout {
			continue
		}
		return s.transferCloseReason(err, cfg)
	}
}

// reserveCopyBytes charges n bytes to the two relay users of rc and returns the
// time the copy must wait for bandwidth. It takes the state mutex; the caller
// waits outside it.
func (s *server) reserveCopyBytes(rc *relayedConn, cfg *Config, n int64) time.Duration {
	dialerRate := int64(cfg.limitsFor(rc.dialerUser).bandwidth)
	targetRate := int64(cfg.limitsFor(rc.targetUser).bandwidth)
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	return s.limits.reserveBandwidth(s.clock(), rc.dialerUser, rc.targetUser, dialerRate, targetRate, n)
}

// copyChunk returns the size of the next read: at most 32 KiB and at most one
// second's worth of the lower bandwidth, so a slow user's loop waits at most a
// second at a time.
func copyChunk(cfg *Config, rc *relayedConn) int {
	rate := int64(cfg.limitsFor(rc.dialerUser).bandwidth)
	if target := int64(cfg.limitsFor(rc.targetUser).bandwidth); target < rate {
		rate = target
	}
	if rate < 1 {
		rate = 1
	}
	if rate < copyBufferSize {
		return int(rate)
	}
	return copyBufferSize
}

// transferCloseReason names why a copy direction ended: the idle deadline, the
// relay stopping, or the peer closing.
func (s *server) transferCloseReason(err error, cfg *Config) string {
	if isTimeout(err) {
		return closeIdleTimeout
	}
	if s.ctx.Err() != nil {
		return closeRelayStopping
	}
	return closePeerClosed
}

// beginThrottled counts rc among the relayed connections waiting for bandwidth
// now. It takes the state mutex.
func (s *server) beginThrottled(rc *relayedConn) {
	if rc.waiting.Add(1) != 1 {
		return
	}
	s.keys.mu.Lock()
	s.limits.throttledWaiting++
	s.keys.mu.Unlock()
}

// endThrottled stops counting rc among the connections waiting for bandwidth
// when neither of its loops is waiting any more. It takes the state mutex.
func (s *server) endThrottled(rc *relayedConn) {
	if rc.waiting.Add(-1) != 0 {
		return
	}
	s.keys.mu.Lock()
	if s.limits.throttledWaiting > 0 {
		s.limits.throttledWaiting--
	}
	s.keys.mu.Unlock()
}

// finishRelayed removes a relayed connection from the state, releases its
// counts and writes its one connection log line.
func (s *server) finishRelayed(rc *relayedConn, reason string) {
	if swept := rc.swept(); swept != "" {
		reason = swept
	}
	s.keys.mu.Lock()
	delete(s.relayed, rc)
	if u := s.limits.users[rc.dialerUser]; u != nil && u.relayedConnections > 0 {
		u.relayedConnections--
	}
	if rc.targetUser != rc.dialerUser {
		if u := s.limits.users[rc.targetUser]; u != nil && u.relayedConnections > 0 {
			u.relayedConnections--
		}
	}
	s.keys.mu.Unlock()
	s.keys.forget(rc)

	rc.bytesUp = rc.dialLeg.bytesUp()
	rc.bytesDown = rc.dialLeg.bytesDown()
	rc.dialLeg.silent.Store(true)
	rc.acceptLeg.silent.Store(true)
	s.conns.closed(connClosed{
		kind:         connKindRelayed,
		user:         rc.dialerUser,
		keyID:        rc.dialLeg.key.owner.KeyID,
		peerUser:     rc.targetUser,
		peerKeyID:    rc.acceptLeg.key.owner.KeyID,
		rendezvousID: rc.rendezvousID,
		source:       rc.dialLeg.remote,
		bytesUp:      rc.bytesUp,
		bytesDown:    rc.bytesDown,
		duration:     s.clock().Sub(rc.dialLeg.acceptedAt),
		throttled:    time.Duration(rc.throttled.Load()),
		closeReason:  reason,
	})
	rc.dialLeg.closeWith(reason)
	rc.acceptLeg.closeWith(reason)
}
