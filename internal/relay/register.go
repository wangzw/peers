package relay

import "github.com/wangzw/peers/internal/relay/relaypb"

// handleRegister serves a Register request on an authenticated leg. The
// registration checks, the Registered answer and the keepalive are added by
// the registration item; until then every request is refused BAD_REQUEST.
func (s *server) handleRegister(l *leg, hello *relaypb.ClientHello) {
	l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
}
