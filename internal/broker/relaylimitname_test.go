package broker

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestPeerStatusDetailRelayLimitName reproduces the defect: a relay refuses a
// dial with user_limit and limit relayed_connections, and the peer's status
// detail, as ListBrokers gives it, must name the limit as the relay client's
// text does, the Broker's name, not the wire value.
func TestPeerStatusDetailRelayLimitName(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})

	peerFP := fp(7)
	cfg := newFakeConfig(t.TempDir())
	cfg.setRelays([]config.RelayEntry{{
		Name:     "home",
		Address:  r.Addr(),
		APIKey:   "prk_" + strings.Repeat("0", 52),
		Register: false,
	}})

	client, err := relayclient.New(relayclient.Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   relaySettings{cfg: cfg, timings: linktest.NewFakeSettings("")},
		OnAccepted: func(net.Conn) {},
		RootCAs:    r.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("relayclient.New: %v", err)
	}
	t.Cleanup(client.Close)
	client.Start()

	peers := linktest.NewFakePeers(t)
	peers.Add(peerFP, pairing.RoleDialer, "peer", "relay://"+r.Addr()+"/"+rendezvousID(r.Addr(), peerFP))
	lk, err := link.New(link.Options{
		Peers:    peers,
		Settings: linktest.NewFakeSettings(""),
		Clock:    link.RealClock(),
		Relays:   client,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	t.Cleanup(lk.Close)

	waitForReg(t, "the relay's facts", func() bool {
		st := client.States()
		return len(st) == 1 && st[0].Facts != nil
	})

	// A stated wait holds the link back from redialing, so no later round
	// overwrites the refusal before the detail is read; ten minutes is the cap.
	retry := int64((24 * time.Hour) / time.Millisecond)
	r.RefuseNext(relayproto.PathDials, relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRelayedConnections, RetryAfterMS: &retry,
	}})

	tb := newTestBroker(t, func(d *Deps) {
		d.Pairing = &fakePairing{peers: []pairing.Peer{
			{Fingerprint: peerFP, Alias: "peer", Role: pairing.RoleDialer},
		}}
		d.PeerLinks = peerLinkAdapter{lk}
		d.Relays = client
	})

	lk.Start()

	waitForReg(t, "the dialer's relay failure", func() bool {
		return lk.State(peerFP).LastRelayFailure.Reason == link.RelayFailUserLimit
	})

	var value int64
	waitForReg(t, "the relay's reported limit value", func() bool {
		st := client.States()
		if len(st) != 1 || st[0].Facts == nil {
			return false
		}
		value = st[0].Facts.Limits.RelayedConnections
		return value != 0
	})

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	var detail string
	for _, info := range list.GetBrokers() {
		if bytes.Equal(info.GetFingerprint(), peerFP[:]) {
			detail = info.GetStatusDetail()
			break
		}
	}
	want := "exceeded a limit: relayed connections (" + strconv.FormatInt(value, 10) + ")"
	if !strings.Contains(detail, want) {
		t.Fatalf("peer status detail = %q, want it to contain %q", detail, want)
	}
	if strings.Contains(detail, "relayed_connections") {
		t.Fatalf("peer status detail = %q, names the wire limit", detail)
	}
}
