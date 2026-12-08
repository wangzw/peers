package relayserver

import (
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

func TestCloseCodeFor(t *testing.T) {
	cases := map[closeCause]relayproto.CloseCode{
		causePeerClosed:     relayproto.ClosePeerClosed,
		causeIdleTimeout:    relayproto.CloseIdleTimeout,
		causePingTimeout:    relayproto.ClosePingTimeout,
		causeKeyInvalid:     relayproto.CloseKeyInvalid,
		causeQuotaExhausted: relayproto.CloseQuotaExhausted,
		causeProtocolError:  relayproto.CloseProtocolError,
		causeMessageTooBig:  relayproto.CloseMessageTooBig,
		causeTextMessage:    relayproto.CloseTextMessage,
		causeRelayStopping:  relayproto.CloseRelayStopping,
		causeWriteTimeout:   relayproto.ClosePeerClosed,
		causeSelfClosed:     relayproto.ClosePeerClosed,
	}
	for cause, want := range cases {
		if got := closeCodeFor(cause); got != want {
			t.Errorf("closeCodeFor(%v) = %d, want %d", cause, got, want)
		}
	}
}
