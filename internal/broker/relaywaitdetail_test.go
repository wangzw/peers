package broker

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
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

// TestPeerStatusDetailRelayDialWait reproduces the defect: a relay refuses a dial
// with a stated wait, so the dialer waits before its next attempt through that
// relay. The peer's status detail, as ListBrokers gives it, must say that it
// waits and until when, naming the same time as the relay entry's own detail.
func TestPeerStatusDetailRelayDialWait(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{})

	peerFP := fp(6)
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

	// A one-day wait is capped at ten minutes, both by the relay client and in
	// the text: the time the test requires is the one the relay entry shows.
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

	const prefix = "dials through this relay wait until "
	const suffix = " as the relay asked"
	var relayDetail string
	waitForReg(t, "the relay entry's own dial wait", func() bool {
		states := client.States()
		if len(states) != 1 {
			return false
		}
		relayDetail = states[0].Detail
		return strings.HasPrefix(relayDetail, prefix) && strings.HasSuffix(relayDetail, suffix)
	})
	until := strings.TrimSuffix(strings.TrimPrefix(relayDetail, prefix), suffix)
	untilTime, err := time.Parse(time.RFC3339, until)
	if err != nil {
		t.Fatalf("the relay detail's time %q is not RFC 3339: %v", until, err)
	}
	if now := time.Now(); untilTime.After(now.Add(11*time.Minute)) || !untilTime.After(now) {
		t.Fatalf("the relay detail's time %v is not within the ten-minute cap from now %v", untilTime, now)
	}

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
	want := prefix + until + suffix
	if !strings.Contains(detail, want) {
		t.Fatalf("peer status detail = %q, want it to contain %q", detail, want)
	}
}
