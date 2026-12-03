package relay

import "github.com/wangzw/peers/internal/relay/relaypb"

// handleDial serves a Dial request on an authenticated leg. The join, the
// join offer and the splice are added by the dialing item; until then every
// request is refused BAD_REQUEST.
func (s *server) handleDial(l *leg, hello *relaypb.ClientHello) {
	l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
}

// handleAccept serves an Accept request on an authenticated leg. The join is
// completed by the dialing item; until then every request is refused
// BAD_REQUEST.
func (s *server) handleAccept(l *leg, hello *relaypb.ClientHello) {
	l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
}
