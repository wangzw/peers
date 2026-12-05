package broker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

type fakePairingSigner struct {
	fp   pairing.Fingerprint
	pk   []byte
	sig  []byte
	seen []byte
}

func (f *fakePairingSigner) Fingerprint() pairing.Fingerprint { return f.fp }

func (f *fakePairingSigner) PublicKey() []byte { return f.pk }

func (f *fakePairingSigner) Sign(data []byte) []byte {
	f.seen = append([]byte(nil), data...)
	return f.sig
}

// fakeRelayIdentity is an identity with no key material, so only its
// fingerprint is distinguishable from zero.
type fakeRelayIdentity struct{ fp [32]byte }

func (f fakeRelayIdentity) Fingerprint() [32]byte { return f.fp }

func (fakeRelayIdentity) PublicKey() []byte { return nil }

func (fakeRelayIdentity) Sign([]byte) []byte { return nil }

// recordingRegistrationSink captures the query the assembler installs.
type recordingRegistrationSink struct{ query func() bool }

func (s *recordingRegistrationSink) SetRelayRegistered(f func() bool) { s.query = f }

// unusedRelayDialer makes link accept relayed connections without dialing.
type unusedRelayDialer struct{}

func (unusedRelayDialer) Dial(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("no relay dial in this test")
}

func (unusedRelayDialer) Usable(string) bool { return false }

// acceptedConn blocks on Read until it is closed, so a connection handed to
// link stays open instead of failing its first frame. read closes on the first
// Read, which link's TLS handshake performs, so a test can tell that OnAccepted
// handed the connection on instead of dropping it.
type acceptedConn struct {
	read      chan struct{}
	readOnce  sync.Once
	closed    chan struct{}
	closeOnce sync.Once
}

func newAcceptedConn() *acceptedConn {
	return &acceptedConn{read: make(chan struct{}), closed: make(chan struct{})}
}

func (c *acceptedConn) Read([]byte) (int, error) {
	c.readOnce.Do(func() { close(c.read) })
	<-c.closed
	return 0, io.EOF
}

func (c *acceptedConn) Write(p []byte) (int, error) { return len(p), nil }

func (c *acceptedConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *acceptedConn) LocalAddr() net.Addr  { return testAddr("127.0.0.1:12345") }
func (c *acceptedConn) RemoteAddr() net.Addr { return testAddr("192.0.2.10:40000") }

func (c *acceptedConn) SetDeadline(time.Time) error      { return nil }
func (c *acceptedConn) SetReadDeadline(time.Time) error  { return nil }
func (c *acceptedConn) SetWriteDeadline(time.Time) error { return nil }

type testAddr string

func (testAddr) Network() string  { return "tcp" }
func (a testAddr) String() string { return string(a) }

// rendezvousID derives the id for a canonical relay address and fingerprint.
// broker tests may not import relayaddr (the dependency graph forbids it), so
// the wire format is computed here.
func rendezvousID(address string, fp [32]byte) string {
	h := sha256.New()
	h.Write([]byte("peers relay rendezvous v1"))
	h.Write([]byte{0})
	h.Write([]byte(address))
	h.Write([]byte{0})
	h.Write(fp[:])
	encoding := base32.NewEncoding("0123456789abcdefghjkmnpqrstvwxyz").WithPadding(base32.NoPadding)
	return encoding.EncodeToString(h.Sum(nil)[:20])
}

func relayAssemblerFixture(t *testing.T) (*fakeConfig, *Deps, *syncBuffer, *Assembly) {
	t.Helper()
	cfg := newFakeConfig(t.TempDir())
	logs := &syncBuffer{}
	deps := &Deps{Config: cfg, Logger: runlog.NewLogger(logs, &slog.LevelVar{})}
	lk, err := link.New(link.Options{
		Peers:    linktest.NewFakePeers(t),
		Settings: linktest.NewFakeSettings(""),
		Clock:    link.RealClock(),
		Relays:   unusedRelayDialer{},
	})
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	t.Cleanup(lk.Close)
	asm := &Assembly{
		Pairing:     new(pairing.Pairing),
		Link:        lk,
		relayDialer: &lateRelayDialer{},
	}
	return cfg, deps, logs, asm
}

// TestRelayAssemblerIdentityAdapter checks that the adapter converts the pairing
// fingerprint to [32]byte and forwards the public key and the signature.
func TestRelayAssemblerIdentityAdapter(t *testing.T) {
	src := &fakePairingSigner{fp: pairing.Fingerprint{7}, pk: []byte{1, 2}, sig: []byte{3}}
	var id relayclient.Identity = relayIdentity{source: src}

	if got, want := id.Fingerprint(), [32]byte{7}; got != want {
		t.Fatalf("Fingerprint() = %v, want %v", got, want)
	}
	if got := id.PublicKey(); !slices.Equal(got, []byte{1, 2}) {
		t.Fatalf("PublicKey() = %v, want [1 2]", got)
	}
	if got := id.Sign([]byte("payload")); !slices.Equal(got, []byte{3}) {
		t.Fatalf("Sign() = %v, want [3]", got)
	}
	if got := src.seen; !slices.Equal(got, []byte("payload")) {
		t.Fatalf("Sign received %q, want %q", got, "payload")
	}
}

// TestRelayAssemblerOptions checks what the assembler hands the client
// constructor and the wiring it installs after construction.
func TestRelayAssemblerOptions(t *testing.T) {
	entries := []config.RelayEntry{{Name: "home", Address: "relay.example.net:17444", APIKey: "k1", Register: true}}
	cfg, deps, logs, asm := relayAssemblerFixture(t)
	cfg.setRelays(entries)

	identity := fakeRelayIdentity{fp: [32]byte{9, 8, 7}}
	a := newRelayAssembler()
	a.identity = identity
	var got relayclient.Options
	var client *relayclient.Client
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		if fps := cfg.fingerprintCalls(); len(fps) != 1 {
			t.Fatalf("SetLocalFingerprint calls before construction = %d, want 1", len(fps))
		}
		got = opts
		var err error
		client, err = relayclient.New(opts)
		return client, err
	}
	var querySink relayRegistrationSink
	var registeredQuery func() bool
	a.setRelayRegistered = func(s relayRegistrationSink, f func() bool) {
		querySink = s
		registeredQuery = f
	}

	comps, err := a.Assemble(context.Background(), cfg, deps, asm)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if len(comps) != 1 {
		t.Fatalf("Assemble returned %d components, want 1", len(comps))
	}

	wantFingerprint := identity.fp
	if got.Identity == nil {
		t.Fatal("Options.Identity is nil")
	}
	if gotFp := got.Identity.Fingerprint(); gotFp != wantFingerprint {
		t.Fatalf("Identity.Fingerprint() = %x, want the fixture fingerprint %x", gotFp, wantFingerprint)
	}
	if got.Identity.PublicKey() != nil || got.Identity.Sign([]byte("x")) != nil {
		t.Fatal("Identity forwarded a key or signature from an identity that has none")
	}
	if got.RootCAs != nil || got.Clock != nil || got.Rand != nil {
		t.Fatalf("Options = {RootCAs: %v, Clock: %v, Rand: %v}, want nil", got.RootCAs, got.Clock, got.Rand)
	}
	if got.Logger != deps.Logger {
		t.Fatal("Options.Logger is not deps.Logger")
	}

	if fps := cfg.fingerprintCalls(); len(fps) != 1 || fps[0] != wantFingerprint {
		t.Fatalf("SetLocalFingerprint calls = %x, want one call with %x", fps, wantFingerprint)
	}

	if relays := got.Settings.Relays(); !slices.Equal(relays, entries) {
		t.Fatalf("Settings.Relays() = %v, want %v", relays, entries)
	}
	changed := []config.RelayEntry{{Name: "branch", Address: "relay2.example.net:17444", APIKey: "k2"}}
	cfg.setRelays(changed)
	if relays := got.Settings.Relays(); !slices.Equal(relays, changed) {
		t.Fatalf("Settings.Relays() after a change = %v, want %v", relays, changed)
	}

	timings := linktest.NewFakeSettings("")
	if got.Settings.DialTimeout() != timings.DialTimeout() ||
		got.Settings.ReconnectMin() != timings.ReconnectMin() ||
		got.Settings.ReconnectMax() != timings.ReconnectMax() ||
		got.Settings.KeepaliveInterval() != timings.KeepaliveInterval() ||
		got.Settings.KeepaliveTimeout() != timings.KeepaliveTimeout() {
		t.Fatal("Settings timings differ from the link settings")
	}

	conn := newAcceptedConn()
	t.Cleanup(func() { _ = conn.Close() })
	got.OnAccepted(conn)
	select {
	case <-conn.read:
	case <-time.After(5 * time.Second):
		t.Fatal("OnAccepted did not hand the connection to link: nothing read it")
	}
	select {
	case <-conn.closed:
		t.Fatal("OnAccepted closed the connection instead of handing it to link")
	default:
	}
	_ = conn.Close()

	target := asm.relayDialer.target.Load()
	if target == nil || *target != link.RelayDialer(client) {
		t.Fatal("asm.relayDialer is not bound to the constructed client")
	}

	if querySink != relayRegistrationSink(asm.Pairing) {
		t.Fatal("SetRelayRegistered received a pairing instance other than asm.Pairing")
	}
	if registeredQuery == nil || registeredQuery() != client.AnyRegistered() {
		t.Fatal("pairing's registration query does not forward to the client's AnyRegistered")
	}

	if n := cfg.relaySubscriberCount(); n != 1 {
		t.Fatalf("SubscribeRelays calls = %d, want 1", n)
	}
	cfg.fireRelays(entries, changed)
	states := client.States()
	if len(states) != 1 || states[0].Name != "branch" {
		t.Fatalf("States() after a relay change = %v, want the changed entry", states)
	}

	if out := logs.String(); strings.Contains(out, "k1") || strings.Contains(out, "k2") {
		t.Fatalf("a log record carries a relay API key: %q", out)
	}
}

// TestRelayAssemblerDefaultIdentity checks that with no identity set the
// assembler adapts asm.Pairing rather than anything else.
func TestRelayAssemblerDefaultIdentity(t *testing.T) {
	cfg, deps, _, asm := relayAssemblerFixture(t)

	a := newRelayAssembler()
	var got relayclient.Options
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		got = opts
		return relayclient.New(opts)
	}

	if _, err := a.Assemble(context.Background(), cfg, deps, asm); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	id, ok := got.Identity.(relayIdentity)
	if !ok {
		t.Fatalf("Options.Identity is %T, want relayIdentity", got.Identity)
	}
	if id.source != asm.Pairing {
		t.Fatal("the default relay identity does not adapt asm.Pairing")
	}
}

// TestRelayAssemblerAppliesChangeBeforeSubscription checks that a relay change
// committed between building the client and subscribing to later changes is
// not lost.
func TestRelayAssemblerAppliesChangeBeforeSubscription(t *testing.T) {
	initial := []config.RelayEntry{{Name: "home", Address: "relay.example.net:17444", APIKey: "k1", Register: true}}
	changed := []config.RelayEntry{{Name: "branch", Address: "relay2.example.net:17444", APIKey: "k2"}}
	cfg, deps, _, asm := relayAssemblerFixture(t)
	cfg.setRelays(initial)

	a := newRelayAssembler()
	var client *relayclient.Client
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		c, err := relayclient.New(opts)
		if err != nil {
			return nil, err
		}
		client = c
		t.Cleanup(c.Close)
		// A reload lands after the client was built and before the assembler
		// subscribes, so no subscriber hears it.
		cfg.setRelays(changed)
		cfg.fireRelays(initial, changed)
		return c, nil
	}

	comps, err := a.Assemble(context.Background(), cfg, deps, asm)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if len(comps) != 1 {
		t.Fatalf("Assemble returned %d components, want 1", len(comps))
	}
	if states := client.States(); len(states) != 1 || states[0].Name != "branch" {
		t.Fatalf("States() = %v, want the entry from the change made before subscription", states)
	}
}

// TestRelayAssemblerNeedsUpstream checks that Assemble does nothing when the
// pairing and link assembler left part of its state unset.
func TestRelayAssemblerNeedsUpstream(t *testing.T) {
	entries := []config.RelayEntry{{Name: "home", Address: "relay.example.net:17444", APIKey: "k1", Register: true}}
	cases := map[string]func(*Assembly){
		"pairing": func(a *Assembly) { a.Pairing = nil },
		"link":    func(a *Assembly) { a.Link = nil },
		"dialer":  func(a *Assembly) { a.relayDialer = nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg, deps, _, asm := relayAssemblerFixture(t)
			cfg.setRelays(entries)
			mutate(asm)

			a := newRelayAssembler()
			called := false
			a.newClient = func(relayclient.Options) (*relayclient.Client, error) {
				called = true
				return nil, errors.New("unexpected constructor call")
			}
			comps, err := a.Assemble(context.Background(), cfg, deps, asm)
			if err != nil {
				t.Fatalf("Assemble: %v", err)
			}
			if comps != nil {
				t.Fatalf("Assemble returned %v, want no components", comps)
			}
			if called {
				t.Fatal("the constructor was called")
			}
			if fps := cfg.fingerprintCalls(); len(fps) != 0 {
				t.Fatalf("SetLocalFingerprint calls = %x, want none", fps)
			}
			if n := cfg.relaySubscriberCount(); n != 0 {
				t.Fatalf("SubscribeRelays calls = %d, want none", n)
			}
		})
	}
}

// TestRelayAssemblerConstructorError checks that a constructor failure fails
// Assemble with the assembler's name in the error and returns no component.
func TestRelayAssemblerConstructorError(t *testing.T) {
	cfg, deps, _, asm := relayAssemblerFixture(t)
	cfg.setRelays([]config.RelayEntry{{Name: "home", Address: "relay.example.net:17444", APIKey: "k1"}})

	boom := errors.New("boom")
	a := newRelayAssembler()
	a.newClient = func(relayclient.Options) (*relayclient.Client, error) { return nil, boom }

	comps, err := a.Assemble(context.Background(), cfg, deps, asm)
	if comps != nil {
		t.Fatalf("Assemble returned %v, want no components", comps)
	}
	if err == nil || !errors.Is(err, boom) || !strings.Contains(err.Error(), "relay client") {
		t.Fatalf("Assemble error = %v, want an error naming the relay client and wrapping boom", err)
	}
	if fps := cfg.fingerprintCalls(); len(fps) != 1 {
		t.Fatalf("SetLocalFingerprint calls = %d, want 1 before construction", len(fps))
	}
	if n := cfg.relaySubscriberCount(); n != 0 {
		t.Fatalf("SubscribeRelays calls = %d, want none after a constructor failure", n)
	}
}

// TestRelayAssemblerProvidesStates checks that Assemble hands the constructed
// client to Deps, that Status and ListBrokers report its registering relay
// without Start, and that neither reply carries the API key.
func TestRelayAssemblerProvidesStates(t *testing.T) {
	const apiKey = "relay-api-key-8f3a1c"
	cfg, deps, _, asm := relayAssemblerFixture(t)
	cfg.setRelays([]config.RelayEntry{{
		Name:     "unreachable",
		Address:  "127.0.0.1:1",
		APIKey:   apiKey,
		Register: true,
	}})

	a := newRelayAssembler()
	a.identity = relaytest.NewIdentity(t)
	if _, err := a.Assemble(context.Background(), cfg, deps, asm); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	client, ok := deps.Relays.(*relayclient.Client)
	if !ok {
		t.Fatalf("Deps.Relays is %T, want the constructed *relayclient.Client", deps.Relays)
	}
	t.Cleanup(client.Close)
	if target := asm.relayDialer.target.Load(); target == nil || *target != link.RelayDialer(client) {
		t.Fatal("asm.relayDialer is not bound to the same client as Deps.Relays")
	}

	tb := newTestBroker(t, func(d *Deps) { d.Relays = deps.Relays })
	status, err := tb.b.Status(context.Background(), &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	assertRelays(t, status.GetRelays(), []relayclient.Status{{
		Name:    "unreachable",
		Address: "127.0.0.1:1",
		State:   relayclient.Registering,
	}})

	list, err := tb.b.ListBrokers(context.Background(), &localpb.ListBrokersRequest{})
	if err != nil {
		t.Fatalf("ListBrokers: %v", err)
	}
	assertRelays(t, list.GetRelays(), []relayclient.Status{{
		Name:    "unreachable",
		Address: "127.0.0.1:1",
		State:   relayclient.Registering,
	}})

	for _, reply := range []proto.Message{status, list} {
		raw, err := proto.Marshal(reply)
		if err != nil {
			t.Fatalf("marshal reply: %v", err)
		}
		if bytes.Contains(raw, []byte(apiKey)) {
			t.Fatalf("a reply carries a relay API key: %q", raw)
		}
	}
}

// TestRelayAssemblerStartsRegistration checks with the real client that the
// assembled component registers at a relay and closes the registration.
func TestRelayAssemblerStartsRegistration(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{Keys: []string{"k1"}})
	identity := relaytest.NewIdentity(t)
	cfg, deps, _, asm := relayAssemblerFixture(t)
	cfg.setRelays([]config.RelayEntry{{
		Name:     "home",
		Address:  r.Addr(),
		APIKey:   "k1",
		Register: true,
	}})

	a := newRelayAssembler()
	newClient := a.newClient
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		opts.RootCAs = r.RootCAs()
		return newClient(opts)
	}
	a.identity = identity
	sink := &recordingRegistrationSink{}
	a.registrationSink = sink

	comps, err := a.Assemble(context.Background(), cfg, deps, asm)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if len(comps) != 1 {
		t.Fatalf("Assemble returned %d components, want 1", len(comps))
	}
	if fps := cfg.fingerprintCalls(); len(fps) != 1 || fps[0] != identity.Fingerprint() {
		t.Fatalf("SetLocalFingerprint calls = %x, want one call with %x", fps, identity.Fingerprint())
	}
	if sink.query == nil {
		t.Fatal("the registration query was not installed")
	}

	component, ok := comps[0].(*relayComponent)
	if !ok {
		t.Fatalf("component is %T, want *relayComponent", comps[0])
	}
	if err := component.AfterReady(context.Background()); err != nil {
		t.Fatalf("AfterReady: %v", err)
	}
	component.listenBound("")

	var leg relaytest.LegRecord
	eventually(t, "the registration leg", func() bool {
		legs := r.Legs()
		if len(legs) == 0 {
			return false
		}
		leg = legs[0]
		return leg.Kind == relaytest.KindRegister
	})
	if leg.APIKey != "k1" {
		t.Fatalf("registration API key = %q, want k1", leg.APIKey)
	}
	wantID := rendezvousID(r.Addr(), identity.Fingerprint())
	if leg.RendezvousID != wantID {
		t.Fatalf("registration rendezvous id = %q, want %q", leg.RendezvousID, wantID)
	}
	eventually(t, "the relay to hold the registration", func() bool {
		return r.Registered(leg.RendezvousID)
	})
	eventually(t, "the registration query to turn true", func() bool {
		return sink.query()
	})

	component.Stop()
	eventually(t, "the registration leg to close", func() bool {
		return !r.Registered(leg.RendezvousID)
	})
	if sink.query() {
		t.Fatal("the registration query is true after the component stopped")
	}
}
