package ctl_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

func faultyRelayPEM(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	cert, err := node.NewSelfSignedCert()
	if err != nil {
		t.Fatalf("generating the faulty relay certificate: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})

	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatalf("encoding the faulty relay key: %v", err)
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func dialCtlFaultyRelayErr(addr string) (*tls.Conn, error) {
	return tls.Dial("tcp", addr, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // The faulty relay presents an untrusted certificate.
		NextProtos:         []string{relaypb.ALPN},
	})
}

func dialCtlFaultyRelay(t *testing.T, addr string) *tls.Conn {
	t.Helper()
	conn, err := dialCtlFaultyRelayErr(addr)
	if err != nil {
		t.Fatalf("dialing the faulty relay: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// startCtlFaultyRelay starts the faulty relay through the control client.
func startCtlFaultyRelay(t *testing.T, client *ctl.Client) ctl.FaultyRelayStartResult {
	t.Helper()
	certPEM, keyPEM := faultyRelayPEM(t)
	started, err := client.StartFaultyRelay(context.Background(), ctl.FaultyRelayStartRequest{
		Listen:  "127.0.0.1:0",
		CertPEM: certPEM,
		KeyPEM:  keyPEM,
	})
	if err != nil {
		t.Fatalf("starting the faulty relay: %v", err)
	}
	return started
}

func writeCtlHello(t *testing.T, conn *tls.Conn, hello *relaypb.ClientHello) {
	t.Helper()
	if err := relaypb.WriteFrame(conn, hello); err != nil {
		t.Fatalf("writing a ClientHello: %v", err)
	}
}

func readCtlMessage(t *testing.T, conn *tls.Conn) *relaypb.ServerMessage {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	var message relaypb.ServerMessage
	if err := relaypb.ReadFrame(conn, &message); err != nil {
		t.Fatalf("reading a ServerMessage: %v", err)
	}
	return &message
}

func ctlRegisterHello(key, id string) *relaypb.ClientHello {
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          key,
		Request:         &relaypb.ClientHello_Register{Register: &relaypb.Register{RendezvousId: id}},
	}
}

func ctlDialHello(key, id string) *relaypb.ClientHello {
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          key,
		Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: id}},
	}
}

func ctlAcceptHello(key string, joinID []byte) *relaypb.ClientHello {
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          key,
		Request:         &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: joinID}},
	}
}

// ctlStartRegistration registers id and returns the leg.
func ctlStartRegistration(t *testing.T, addr, id string) *tls.Conn {
	t.Helper()
	conn := dialCtlFaultyRelay(t, addr)
	writeCtlHello(t, conn, ctlRegisterHello("key-target", id))
	if message := readCtlMessage(t, conn); message.GetRegistered() == nil {
		t.Fatalf("registration answered %v, want Registered", message)
	}
	return conn
}

// ctlStartJoin dials dialID with the registered leg and completes the join.
func ctlStartJoin(t *testing.T, addr string, reg *tls.Conn, dialID string) (*tls.Conn, *tls.Conn) {
	t.Helper()
	dial := dialCtlFaultyRelay(t, addr)
	writeCtlHello(t, dial, ctlDialHello("key-dial", dialID))

	offer := readCtlMessage(t, reg)
	joinID := offer.GetJoinOffer().GetJoinId()
	if len(joinID) != 16 {
		t.Fatalf("JoinOffer carries %d bytes, want 16", len(joinID))
	}
	accept := dialCtlFaultyRelay(t, addr)
	writeCtlHello(t, accept, ctlAcceptHello("key", joinID))
	if message := readCtlMessage(t, accept); message.GetJoined() == nil {
		t.Fatalf("accept leg answered %v, want Joined", message)
	}
	if message := readCtlMessage(t, dial); message.GetJoined() == nil {
		t.Fatalf("dial leg answered %v, want Joined", message)
	}
	return dial, accept
}

// waitCtlFaultyRelayLeg waits until the faulty relay has recorded an answer on
// its one leg and returns that leg. The relay records the answer after it has
// written the answer to the leg, so a test that has already read the answer from
// the connection can still find the relay's own record without one. The wait
// re-reads the record instead of sleeping: each control round trip yields the
// processor, which lets the relay's goroutine run and record the answer.
func waitCtlFaultyRelayLeg(t *testing.T, ctx context.Context, client *ctl.Client) ctl.FaultyRelayLeg {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		legs, err := client.FaultyRelayLegs(ctx)
		if err != nil {
			t.Fatalf("reading the legs: %v", err)
		}
		if len(legs.Legs) == 1 && legs.Legs[0].Answer != "" {
			return legs.Legs[0]
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("legs = %+v, want one leg with an answer within 5s", legs.Legs)
		}
	}
}

// TestCtlFaultyRelayJoinToTakesEffect checks that a join_to control set through
// the control client makes a dial of one id join another id's registration.
func TestCtlFaultyRelayJoinToTakesEffect(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	started := startCtlFaultyRelay(t, client)
	reg := ctlStartRegistration(t, started.Addr, "target")

	if _, err := client.FaultyRelayControl(ctx, ctl.FaultyRelayControlRequest{
		Op: "join_to", DialID: "alias", TargetID: "target",
	}); err != nil {
		t.Fatalf("join_to: %v", err)
	}

	dial, accept := ctlStartJoin(t, started.Addr, reg, "alias")
	if _, err := dial.Write([]byte("xy")); err != nil {
		t.Fatalf("writing from the dial leg: %v", err)
	}
	_ = accept.SetReadDeadline(time.Now().Add(5 * time.Second))
	buffer := make([]byte, 2)
	if _, err := io.ReadFull(accept, buffer); err != nil {
		t.Fatalf("reading from the accept leg: %v", err)
	}
	if string(buffer) != "xy" {
		t.Fatalf("accept leg read %q, want %q", buffer, "xy")
	}
}

// TestCtlFaultyRelayTamperTakesEffect checks that a tamper offset set through
// the control client flips exactly that byte of a later relayed stream.
func TestCtlFaultyRelayTamperTakesEffect(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	started := startCtlFaultyRelay(t, client)
	reg := ctlStartRegistration(t, started.Addr, "target")

	if _, err := client.FaultyRelayControl(ctx, ctl.FaultyRelayControlRequest{
		Op: "tamper", Offset: 2,
	}); err != nil {
		t.Fatalf("tamper: %v", err)
	}

	dial, accept := ctlStartJoin(t, started.Addr, reg, "target")
	payload := []byte{0, 1, 2, 3, 4}
	if _, err := dial.Write(payload); err != nil {
		t.Fatalf("writing from the dial leg: %v", err)
	}
	_ = accept.SetReadDeadline(time.Now().Add(5 * time.Second))
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(accept, got); err != nil {
		t.Fatalf("reading from the accept leg: %v", err)
	}
	want := []byte{0, 1, 2 ^ 0xff, 3, 4}
	if !slices.Equal(got, want) {
		t.Fatalf("tampered payload = %v, want %v", got, want)
	}
}

// TestCtlFaultyRelayCloseAtAcceptTakesEffect checks that close_at_accept set
// through the control client fails a later TLS handshake.
func TestCtlFaultyRelayCloseAtAcceptTakesEffect(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	started := startCtlFaultyRelay(t, client)

	if _, err := client.FaultyRelayControl(ctx, ctl.FaultyRelayControlRequest{
		Op: "close_at_accept", On: true,
	}); err != nil {
		t.Fatalf("close_at_accept(true): %v", err)
	}
	if conn, err := dialCtlFaultyRelayErr(started.Addr); err == nil {
		_ = conn.Close()
		t.Fatal("a TLS handshake succeeded while close_at_accept was on")
	}

	if _, err := client.FaultyRelayControl(ctx, ctl.FaultyRelayControlRequest{
		Op: "close_at_accept", On: false,
	}); err != nil {
		t.Fatalf("close_at_accept(false): %v", err)
	}
	ctlStartRegistration(t, started.Addr, "after")
}

// TestCtlFaultyRelay drives the faulty relay through the control protocol:
// start, a second start that fails, every control, the legs and stop.
func TestCtlFaultyRelay(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	certPEM, keyPEM := faultyRelayPEM(t)
	startRequest := ctl.FaultyRelayStartRequest{Listen: "127.0.0.1:0", CertPEM: certPEM, KeyPEM: keyPEM}

	started, err := client.StartFaultyRelay(ctx, startRequest)
	if err != nil {
		t.Fatalf("starting the faulty relay: %v", err)
	}
	if started.Addr == "" {
		t.Fatal("StartFaultyRelay returned an empty address")
	}

	if _, err := client.StartFaultyRelay(ctx, startRequest); err == nil {
		t.Fatal("a second StartFaultyRelay succeeded while one was running")
	}

	for _, req := range []ctl.FaultyRelayControlRequest{
		{Op: "join_to", DialID: "alias", TargetID: "target"},
		{Op: "join_to", DialID: "alias"},
		{Op: "tamper", Offset: 3},
		{Op: "tamper", Offset: -1},
		{Op: "refuse", Kind: "dial", Reason: int32(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT), RetryAfterMS: 30000},
		{Op: "refuse", Kind: "dial", Reason: int32(relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED)},
		{Op: "close_at_accept", On: true},
		{Op: "close_at_accept", On: false},
	} {
		if _, err := client.FaultyRelayControl(ctx, req); err != nil {
			t.Fatalf("control %+v: %v", req, err)
		}
	}

	conn := dialCtlFaultyRelay(t, started.Addr)
	if err := relaypb.WriteFrame(conn, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          "key",
		Request:         &relaypb.ClientHello_Register{Register: &relaypb.Register{RendezvousId: "id"}},
	}); err != nil {
		t.Fatalf("writing a Register: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var message relaypb.ServerMessage
	if err := relaypb.ReadFrame(conn, &message); err != nil {
		t.Fatalf("reading Registered: %v", err)
	}
	if message.GetRegistered() == nil {
		t.Fatalf("registration answered %v, want Registered", &message)
	}

	registered, err := client.FaultyRelayControl(ctx, ctl.FaultyRelayControlRequest{Op: "registered", ID: "id"})
	if err != nil {
		t.Fatalf("reading registered: %v", err)
	}
	if !registered.OK {
		t.Fatal("registered(id) = false after a registration")
	}

	superseded, err := client.FaultyRelayControl(ctx, ctl.FaultyRelayControlRequest{Op: "supersede", ID: "id"})
	if err != nil {
		t.Fatalf("superseding: %v", err)
	}
	if !superseded.OK {
		t.Fatal("supersede(id) = false with a current registration")
	}

	leg := waitCtlFaultyRelayLeg(t, ctx, client)
	if leg.Kind != "register" || leg.APIKey != "key" || leg.RendezvousID != "id" {
		t.Fatalf("leg = %+v, want the register leg", leg)
	}
	if leg.Answer != "registered" {
		t.Fatalf("leg answer = %q, want registered", leg.Answer)
	}

	if err := client.StopFaultyRelay(ctx); err != nil {
		t.Fatalf("stopping the faulty relay: %v", err)
	}
	if _, err := client.FaultyRelayLegs(ctx); err == nil {
		t.Fatal("reading the legs after Stop succeeded")
	}
}
