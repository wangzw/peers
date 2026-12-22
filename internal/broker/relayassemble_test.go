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

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/runlog"
	"github.com/wangzw/peers/internal/testkit/linktest"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/peers/localpb"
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

// unusedRelayDialer makes link accept relayed connections without dialing.
type unusedRelayDialer struct{}

func (unusedRelayDialer) Dial(context.Context, string, string, relayclient.Purpose) (net.Conn, error) {
	return nil, errors.New("no relay dial in this test")
}

func (unusedRelayDialer) Usable(string) bool { return false }

func (unusedRelayDialer) RegisteredSince(string) time.Time { return time.Time{} }

func (unusedRelayDialer) AdmitFile(net.Conn) error { return nil }

// usableRelayDialer reports every relay usable and fails the dial, so a relay
// candidate reaches backoff without leaving the process.
type usableRelayDialer struct{ err error }

func (d usableRelayDialer) Dial(context.Context, string, string, relayclient.Purpose) (net.Conn, error) {
	return nil, d.err
}

func (usableRelayDialer) Usable(string) bool { return true }

func (usableRelayDialer) RegisteredSince(string) time.Time { return time.Time{} }

func (usableRelayDialer) AdmitFile(net.Conn) error { return nil }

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
	deps.Version = "test-1"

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
	if got.Version != deps.Version {
		t.Fatalf("Options.Version = %q, want deps.Version %q", got.Version, deps.Version)
	}
	if got.EntrySource != relayclient.EntryFromConfigFile {
		t.Fatalf("Options.EntrySource = %v, want EntryFromConfigFile", got.EntrySource)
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
		got.Settings.ReconnectGrace() != timings.ReconnectGrace() {
		t.Fatal("Settings timings differ from the link settings")
	}

	conn := newAcceptedConn()
	t.Cleanup(func() { _ = conn.Close() })
	got.OnAccepted(conn, relayclient.PurposeLink)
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

// TestRelayAssemblerEntrySourceEmbedded checks that an embedded Broker's relay
// client is built with EntryFromStartupOption even when the entries came from
// its persistence directory rather than --relay options (R19).
func TestRelayAssemblerEntrySourceEmbedded(t *testing.T) {
	cfg, deps, _, asm := relayAssemblerFixture(t)
	deps.Embedded = true
	persistDir := t.TempDir()
	if err := cfg.LoadEmbedded(config.EmbeddedOptions{PersistDir: persistDir, Logger: deps.Logger}); err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	cfg.setRelays([]config.RelayEntry{{
		Name:     "home",
		Address:  "relay.example.net:17444",
		APIKey:   "k1",
		Register: true,
	}})

	a := newRelayAssembler()
	a.identity = fakeRelayIdentity{fp: [32]byte{1}}
	var got relayclient.Options
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		got = opts
		return relayclient.New(opts)
	}
	if _, err := a.Assemble(context.Background(), cfg, deps, asm); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if got.EntrySource != relayclient.EntryFromStartupOption {
		t.Fatalf("Options.EntrySource = %v, want EntryFromStartupOption", got.EntrySource)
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

// TestRelayAssemblerRegistersWithVersion checks that a Broker assembled against
// a working relay registers and that its requests name the Broker's version in
// the User-Agent.
func TestRelayAssemblerRegistersWithVersion(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	cfg, deps, _, asm := relayAssemblerFixture(t)
	deps.Version = "test-1"
	key := "prk_" + strings.Repeat("0", 52)
	cfg.setRelays([]config.RelayEntry{{
		Name:     "home",
		Address:  relay.Addr(),
		APIKey:   key,
		Register: true,
	}})

	a := newRelayAssembler()
	a.identity = relaytest.NewIdentity(t)
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		opts.RootCAs = relay.RootCAs()
		return relayclient.New(opts)
	}
	comps, err := a.Assemble(context.Background(), cfg, deps, asm)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if len(comps) != 1 {
		t.Fatalf("Assemble returned %d components, want 1", len(comps))
	}
	rc, ok := comps[0].(*relayComponent)
	if !ok {
		t.Fatalf("component is %T, want *relayComponent", comps[0])
	}
	t.Cleanup(rc.Stop)
	// Drive the component's own startup: it starts the client only once both
	// AfterReady and the listen bound are reported.
	if err := rc.AfterReady(context.Background()); err != nil {
		t.Fatalf("AfterReady: %v", err)
	}
	rc.listenBound("127.0.0.1:0")
	id := rendezvousID(relay.Addr(), a.identity.Fingerprint())
	relay.WaitRegistered(t, id)
	for _, req := range relay.Requests() {
		if req.Method == "POST" && req.Path == "/v2/registrations" {
			if got := req.Header.Get("User-Agent"); got != "peers/test-1" {
				t.Fatalf("registration User-Agent = %q, want peers/test-1", got)
			}
			return
		}
	}
	t.Fatal("no registration request reached the relay")
}

// TestRelayAssemblerKicksChangedRelays checks that after Reconfigure, a relay
// entry added or whose address or relay API key changed calls KickRelay with
// its canonical host:port, while a removed entry or an unrelated field change
// calls nothing and the initial Reconfigure calls nothing.
func TestRelayAssemblerKicksChangedRelays(t *testing.T) {
	base := []config.RelayEntry{
		{Name: "home", Address: "relay.example.net:17444", APIKey: "k1", Register: true},
		{Name: "kept", Address: "relay2.example.net:443", APIKey: "k2"},
	}
	cases := []struct {
		name string
		next []config.RelayEntry
		want []string
	}{
		{
			name: "added",
			next: []config.RelayEntry{
				base[0], base[1],
				{Name: "new", Address: "NEW.example.net:443", APIKey: "k3"},
			},
			want: []string{"new.example.net:443"},
		},
		{
			name: "address changed",
			next: []config.RelayEntry{
				{Name: "home", Address: "relay.example.net:17445", APIKey: "k1", Register: true},
				base[1],
			},
			want: []string{"relay.example.net:17445"},
		},
		{
			name: "api key changed",
			next: []config.RelayEntry{
				{Name: "home", Address: "relay.example.net:17444", APIKey: "k1b", Register: true},
				base[1],
			},
			want: []string{"relay.example.net:17444"},
		},
		{
			name: "removed",
			next: []config.RelayEntry{base[1]},
		},
		{
			name: "unrelated key changed",
			next: []config.RelayEntry{
				{Name: "home", Address: "relay.example.net:17444", APIKey: "k1", Register: false, TrustSelfSigned: true},
				base[1],
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, deps, _, asm := relayAssemblerFixture(t)
			cfg.setRelays(base)
			a := newRelayAssembler()
			a.identity = fakeRelayIdentity{fp: [32]byte{1}}
			var (
				client       *relayclient.Client
				kicks        []string
				statesAtKick []int
			)
			a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
				var err error
				client, err = relayclient.New(opts)
				return client, err
			}
			a.kickRelay = func(relay string) {
				kicks = append(kicks, relay)
				statesAtKick = append(statesAtKick, len(client.States()))
			}
			if _, err := a.Assemble(context.Background(), cfg, deps, asm); err != nil {
				t.Fatalf("Assemble: %v", err)
			}
			if len(kicks) != 0 {
				t.Fatalf("initial Reconfigure called KickRelay with %v, want none", kicks)
			}

			cfg.fireRelays(base, tc.next)
			if !slices.Equal(kicks, tc.want) {
				t.Fatalf("KickRelay calls = %v, want %v", kicks, tc.want)
			}
			for _, n := range statesAtKick {
				if n != len(tc.next) {
					t.Fatalf("KickRelay ran with %d relay states, want the %d applied by Reconfigure first", n, len(tc.next))
				}
			}
			if got := len(client.States()); got != len(tc.next) {
				t.Fatalf("relay client holds %d states after the change, want %d", got, len(tc.next))
			}
		})
	}
}

// TestRelayAssemblerOnRegisteredKicksRelay checks that the assembler gives the
// relay client an OnRegistered bound to the link's KickRelay: called with a
// relay's canonical address, it ends after the kick's offset the backoff of a
// dialer record whose candidates include a relay address at that relay, so the
// peer behind the relay redials as soon as this Broker's registration returns.
func TestRelayAssemblerOnRegisteredKicksRelay(t *testing.T) {
	const relay = "relay.example.net:17444"

	cfg := newFakeConfig(t.TempDir())
	logs := &syncBuffer{}
	deps := &Deps{Config: cfg, Logger: runlog.NewLogger(logs, &slog.LevelVar{})}
	peers := linktest.NewFakePeers(t)
	clock := linktest.NewFakeClock(time.Unix(1_700_000_000, 0))
	lk, err := link.New(link.Options{
		Peers:    peers,
		Settings: linktest.NewFakeSettings(""),
		Clock:    clock,
		Relays:   usableRelayDialer{err: errors.New("no relay dial in this test")},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("link.New: %v", err)
	}
	t.Cleanup(lk.Close)

	peer := linktest.NewFakePeers(t).Fingerprint()
	peers.Add(peer, pairing.RoleDialer, "peer", "relay://"+relay+"/pqrpzczc2krd3gh73cck5dq0gn0vhrbb")
	lk.Start()

	waitForReg(t, "the record's backoff", func() bool {
		return lk.State(peer).Phase == link.PhaseBackoff
	})
	before := lk.State(peer)

	asm := &Assembly{
		Pairing:     new(pairing.Pairing),
		Link:        lk,
		relayDialer: &lateRelayDialer{},
	}
	a := newRelayAssembler()
	a.identity = fakeRelayIdentity{fp: [32]byte{1}}
	var got relayclient.Options
	a.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
		got = opts
		return relayclient.New(opts)
	}
	if _, err := a.Assemble(context.Background(), cfg, deps, asm); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if got.OnRegistered == nil {
		t.Fatal("Options.OnRegistered is nil")
	}

	got.OnRegistered(relay)
	// Every kick offset is below link.reconnect_min/2, so advancing half the
	// minimum fires the kick of any matching record.
	clock.Advance(500 * time.Millisecond)

	waitForReg(t, "the kicked record's new backoff", func() bool {
		st := lk.State(peer)
		return st.Phase == link.PhaseBackoff && st.NextDial.After(before.NextDial)
	})
}
