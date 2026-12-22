package broker

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/runlog"
)

type assembleTest struct {
	t        *testing.T
	cfg      *fakeConfig
	deps     *Deps
	asm      *Assembly
	store    *fakePairing
	links    *fakePeerLinks
	runner   *fakeRunner
	order    *orderLog
	a        *peerAssembler
	identity *cardTestIdentity

	transport  pairing.Transport // what the assembler handed openPairing
	concrete   *pairing.Pairing
	linkPtr    *link.Link // what newLink returned
	openErr    error
	newLinkRan bool
	onNewLink  func(link.Options)
}

func newAssembleTest(t *testing.T) *assembleTest {
	t.Helper()
	level := new(slog.LevelVar)
	level.Set(slog.LevelInfo)
	cfg := newFakeConfig(t.TempDir())
	order := &orderLog{}
	at := &assembleTest{
		t:        t,
		cfg:      cfg,
		asm:      &Assembly{},
		store:    &fakePairing{},
		links:    &fakePeerLinks{status: map[pairing.Fingerprint]PeerLinkStatus{}},
		runner:   newFakeRunner(order),
		order:    order,
		identity: newCardTestIdentity(t, 9),
		concrete: new(pairing.Pairing),
		linkPtr:  new(link.Link),
	}
	at.deps = &Deps{Config: cfg, Logger: runlog.NewLogger(&syncBuffer{}, level)}
	at.a = &peerAssembler{
		openPairing: func(tr pairing.Transport) (PairingOps, *pairing.Pairing, error) {
			at.transport = tr
			if at.openErr != nil {
				return nil, nil, at.openErr
			}
			return at.store, at.concrete, nil
		},
		newIdentity: func(*pairing.Pairing) (directory.Identity, error) {
			return at.identity, nil
		},
		newLink: func(opts link.Options) (*link.Link, error) {
			at.newLinkRan = true
			if at.onNewLink != nil {
				at.onNewLink(opts)
			}
			return at.linkPtr, nil
		},
		adapt: func(*link.Link) (PeerLinks, LinkRunner) {
			return at.links, at.runner
		},
	}
	return at
}

func (at *assembleTest) assemble() ([]Component, error) {
	at.t.Helper()
	return at.a.Assemble(context.Background(), at.cfg, at.deps, at.asm)
}

// TestPeerAssemblerInjectsTransportBeforeLinkExists checks that pairing dials
// fail before link is bound and reach link's adapter afterwards.
func TestPeerAssemblerInjectsTransportBeforeLinkExists(t *testing.T) {
	at := newAssembleTest(t)
	at.links.pairDialFn = func(_ context.Context, address string, _ []pairing.Fingerprint, _ func(pairing.PairConn) error) error {
		at.links.mu.Lock()
		at.links.calls = append(at.links.calls, "PairDial "+address)
		at.links.mu.Unlock()
		return nil
	}
	var (
		beforeSet error
		runCalled bool
	)
	at.onNewLink = func(link.Options) {
		beforeSet = at.transport.PairDial(context.Background(), "h:1", nil, func(pairing.PairConn) error {
			runCalled = true
			return nil
		})
	}

	if _, err := at.assemble(); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if !errors.Is(beforeSet, pairing.ErrDialFailed) {
		t.Fatalf("PairDial before link exists = %v, want ErrDialFailed", beforeSet)
	}
	if runCalled {
		t.Fatal("the pairing callback ran before link existed")
	}

	if err := at.transport.PairDial(context.Background(), "h:2", nil, func(pairing.PairConn) error { return nil }); err != nil {
		t.Fatalf("PairDial after link exists: %v", err)
	}
	at.transport.Drop(fp(4))

	got := at.links.calls
	want := []string{"PairDial h:2", "Drop 04040404"}
	if len(got) != len(want) {
		t.Fatalf("link calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("link calls = %v, want %v", got, want)
		}
	}
}

// TestPeerAssemblerIdentityErrorFailsAssembly checks that a failed card
// identity keeps the assembler from filling Deps and fails assembly.
func TestPeerAssemblerIdentityErrorFailsAssembly(t *testing.T) {
	at := newAssembleTest(t)
	at.a.newIdentity = func(*pairing.Pairing) (directory.Identity, error) {
		return nil, directory.ErrNoIdentity
	}
	_, err := at.assemble()
	if !errors.Is(err, directory.ErrNoIdentity) {
		t.Fatalf("Assemble error = %v, want ErrNoIdentity", err)
	}
	if at.deps.DirectoryIdentity != nil {
		t.Fatalf("Deps.DirectoryIdentity = %v, want nil", at.deps.DirectoryIdentity)
	}
}

// TestPeerLinkAdapterForwardsTrack checks that the adapter passes the peer to
// the link's Track unchanged.
func TestPeerLinkAdapterForwardsTrack(t *testing.T) {
	rec := &peerLinkRecorder{}
	a := peerLinkAdapter{l: rec}
	peer := fp(6)
	a.Track(peer)
	if !slices.Equal(rec.tracked, []pairing.Fingerprint{peer}) {
		t.Fatalf("link Track got %v, want [%v]", rec.tracked, peer)
	}
}

// peerLinkRecorder records what peerLinkAdapter forwards to its link.
type peerLinkRecorder struct {
	address  string
	expect   []pairing.Fingerprint
	openPeer pairing.Fingerprint
	openID   string
	tracked  []pairing.Fingerprint
}

func (r *peerLinkRecorder) PairDial(_ context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	r.address = address
	r.expect = append([]pairing.Fingerprint(nil), expect...)
	return run(nil)
}

func (r *peerLinkRecorder) OpenData(_ context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error) {
	r.openPeer = peer
	r.openID = offerID
	return nil, link.ErrNotEstablished
}

func (r *peerLinkRecorder) Drop(pairing.Fingerprint) {}
func (r *peerLinkRecorder) Track(fp pairing.Fingerprint) {
	r.tracked = append(r.tracked, fp)
}
func (r *peerLinkRecorder) Kick(pairing.Fingerprint) {}
func (r *peerLinkRecorder) State(pairing.Fingerprint) link.LinkState {
	return link.LinkState{}
}
func (r *peerLinkRecorder) Subscribe(onUp func(peer pairing.Fingerprint, salt []byte), onDown func(peer pairing.Fingerprint)) {
	_ = onUp
	_ = onDown
}
func (r *peerLinkRecorder) OnFailure(f func(peer pairing.Fingerprint, r link.FailureReport)) {
	_ = f
}

// TestPeerLinkAdapterForwardsExpect checks that the adapter passes the address
// and expect to the link unchanged.
func TestPeerLinkAdapterForwardsExpect(t *testing.T) {
	rec := &peerLinkRecorder{}
	a := peerLinkAdapter{l: rec}
	expect := []pairing.Fingerprint{fp(1), fp(2)}

	if err := a.PairDial(context.Background(), "h:1", expect, func(pairing.PairConn) error { return nil }); err != nil {
		t.Fatalf("PairDial: %v", err)
	}
	if rec.address != "h:1" {
		t.Errorf("link got address %q, want %q", rec.address, "h:1")
	}
	if !slices.Equal(rec.expect, expect) {
		t.Fatalf("link got expect %v, want %v", rec.expect, expect)
	}
}

// TestPeerAssemblerFillsDepsAndAssembly checks that the assembler fills every
// Deps and Assembly field and returns the component that registers the
// file-transfer connection handler.
func TestPeerAssemblerFillsDepsAndAssembly(t *testing.T) {
	at := newAssembleTest(t)
	comps, err := at.assemble()
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if len(comps) != 1 || comps[0].Name() == "" {
		t.Fatalf("components = %v, want one named component", comps)
	}
	if at.deps.Pairing != at.store {
		t.Errorf("Deps.Pairing = %v, want the opened store", at.deps.Pairing)
	}
	if at.deps.PeerLinks != at.links {
		t.Errorf("Deps.PeerLinks = %v, want the adapted links", at.deps.PeerLinks)
	}
	if at.deps.DirectoryIdentity != at.identity {
		t.Errorf("Deps.DirectoryIdentity = %v, want the identity from NewIdentity", at.deps.DirectoryIdentity)
	}
	if at.asm.Pairing != at.concrete {
		t.Errorf("Assembly.Pairing = %v, want the opened pairing", at.asm.Pairing)
	}
	if at.asm.Link != at.linkPtr {
		t.Errorf("Assembly.Link = %v, want the link newLink returned", at.asm.Link)
	}
	if at.asm.Runner != at.runner {
		t.Errorf("Assembly.Runner = %v, want the adapted runner", at.asm.Runner)
	}
	if calls := at.order.list(); len(calls) != 0 {
		t.Fatalf("runner was called during assembly: %v", calls)
	}
}

// TestPeerAssemblerPassesProtocolVersion checks that Run's link protocol version
// reaches link unchanged, including zero.
func TestPeerAssemblerPassesProtocolVersion(t *testing.T) {
	for _, tt := range []struct {
		name    string
		version uint32
	}{
		{"explicit version", 9},
		{"default version", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			at := newAssembleTest(t)
			at.asm.LinkProtocolVersion = tt.version
			var got link.Options
			at.onNewLink = func(opts link.Options) { got = opts }

			if _, err := at.assemble(); err != nil {
				t.Fatalf("Assemble: %v", err)
			}
			if got.ProtocolVersion != tt.version {
				t.Fatalf("ProtocolVersion = %d, want %d", got.ProtocolVersion, tt.version)
			}
			if got.Peers != at.concrete {
				t.Fatalf("link Peers = %v, want the opened pairing", got.Peers)
			}
			if got.Settings == nil {
				t.Error("link Settings is nil")
			}
			if got.Clock == nil {
				t.Error("link Clock is nil")
			}
			if got.Logger != at.deps.Logger {
				t.Error("link Logger is not the assembler's logger")
			}
		})
	}
}

// TestPeerAssemblerCountsLinkFileEvents checks that a file event link audits is
// counted and still forwarded to the configuration's audit log.
func TestPeerAssemblerCountsLinkFileEvents(t *testing.T) {
	at := newAssembleTest(t)
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	state := newFileSecurityState(func() time.Time { return now })
	cfg := countingConfigSource{ConfigSource: at.cfg, state: state}
	var settings link.Settings
	at.onNewLink = func(opts link.Options) { settings = opts.Settings }

	if _, err := at.a.Assemble(context.Background(), cfg, at.deps, at.asm); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if settings == nil {
		t.Fatal("link Settings is nil")
	}
	settings.Audit(config.Event{Event: config.EventFileTransferRefused, Peer: &config.PeerRef{Fingerprint: fp(1)}})

	if count, _ := state.counter.count(true, ""); count != 1 {
		t.Errorf("count = %d, want 1", count)
	}
	events := auditEventsOf(at.cfg)
	if len(events) != 1 || events[0].Event != config.EventFileTransferRefused {
		t.Errorf("audit events = %v, want the forwarded link event", events)
	}
}

// TestPeerAssemblerPassesLateRelayDialer checks that link receives the relay
// dialer the assembler records on the Assembly.
func TestPeerAssemblerPassesLateRelayDialer(t *testing.T) {
	at := newAssembleTest(t)
	var got link.RelayDialer
	at.onNewLink = func(opts link.Options) { got = opts.Relays }

	if _, err := at.assemble(); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if got == nil {
		t.Fatal("link Options.Relays is nil")
	}
	if at.asm.relayDialer == nil {
		t.Fatal("Assembly.relayDialer is nil")
	}
	if got != at.asm.relayDialer {
		t.Fatalf("link Options.Relays = %v, want the dialer recorded on the Assembly", got)
	}
}

// TestPeerAssemblerCatalogSetLater checks that the peer view reads the catalog on
// each call, so a later assembler can supply it.
func TestPeerAssemblerCatalogSetLater(t *testing.T) {
	at := newAssembleTest(t)
	at.store.peers = []pairing.Peer{{Fingerprint: fp(2), Alias: "hostB", Role: pairing.RoleAcceptor}}
	if _, err := at.assemble(); err != nil {
		t.Fatalf("Assemble: %v", err)
	}

	at.deps.Catalog = &fakeCatalog{cards: map[pairing.Fingerprint][]config.AdvertisedAddr{
		fp(2): {{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"}},
	}}

	v := peerView{p: at.deps.Pairing, l: at.deps.PeerLinks, catalog: func() BrokerCatalog { return at.deps.Catalog }}
	infos := v.infos()
	if len(infos) != 1 {
		t.Fatalf("peers = %d, want 1", len(infos))
	}
	addrs := infos[0].GetAdvertisedAddresses()
	if len(addrs) != 1 || addrs[0].GetAddr() != "198.51.100.4:17443" {
		t.Fatalf("advertised addresses = %v, want the card's direct address", addrs)
	}
}

// TestBrokerAliasAcceptsPeerAlias checks that the peer assembler leaves
// broker.alias unvalidated, so setting it to a peer's alias commits and reaches
// the localAliasChanged push.
func TestBrokerAliasAcceptsPeerAlias(t *testing.T) {
	at := newAssembleTest(t)
	at.store.peers = []pairing.Peer{{Fingerprint: fp(0xab), Alias: "hostB", Role: pairing.RoleAcceptor}}
	if _, err := at.assemble(); err != nil {
		t.Fatalf("Assemble: %v", err)
	}

	at.cfg.mu.Lock()
	_, hasAliasValidator := at.cfg.validators["broker.alias"]
	at.cfg.mu.Unlock()
	if hasAliasValidator {
		t.Fatal("the peer assembler registered a broker.alias validator")
	}

	rec := &wireRecorder{}
	log, _ := newWireLog()
	subscribeConfigChanges(at.cfg, rec, nil, rec, log, new(atomic.Bool))
	if _, err := at.cfg.Set(config.Actor{}, "broker.alias", stringValue("hostB")); err != nil {
		t.Fatalf("setting broker.alias to a peer's alias: %v", err)
	}
	if want := []string{"AnnounceAlias", "localAliasChanged"}; !slices.Equal(rec.calls, want) {
		t.Fatalf("alias-change calls = %v, want %v", rec.calls, want)
	}
}

// TestPeerAssemblerOpenFailure checks that a failure to open pairing names the
// step and stops before link is created.
func TestPeerAssemblerOpenFailure(t *testing.T) {
	at := newAssembleTest(t)
	at.openErr = pairing.ErrIdentity

	_, err := at.assemble()
	if err == nil {
		t.Fatal("Assemble succeeded, want an error")
	}
	if !strings.Contains(err.Error(), "loading identity and peer table") {
		t.Fatalf("error = %q, want it to name loading identity and peer table", err)
	}
	if !errors.Is(err, pairing.ErrIdentity) {
		t.Fatalf("error = %v, want it to wrap ErrIdentity", err)
	}
	if at.newLinkRan {
		t.Fatal("link was created after pairing failed to open")
	}
}

// TestDefaultAssemblersStartsWithPeers checks that the peer assembler is the
// first production assembler.
func TestDefaultAssemblersStartsWithPeers(t *testing.T) {
	as := DefaultAssemblers()
	if len(as) == 0 {
		t.Fatal("DefaultAssemblers is empty")
	}
	if got := as[0].Name(); got != "pairing and link" {
		t.Fatalf("first assembler = %q, want %q", got, "pairing and link")
	}
}

type dataHandlerRecorder struct {
	handler  func(context.Context, link.DataConn) error
	accepted func(link.DataConn, bool)
}

func (r *dataHandlerRecorder) HandleDataOpen(h func(context.Context, link.DataConn) error) {
	r.handler = h
}

func (r *dataHandlerRecorder) HandleDataAccepted(f func(link.DataConn, bool)) {
	r.accepted = f
}

// TestPeerDataComponentRegistersHandler checks that the component the peer
// assembler returns registers the Broker's file-transfer connection handlers on
// the link it built.
func TestPeerDataComponentRegistersHandler(t *testing.T) {
	tb := newTestBroker(t)
	rec := &dataHandlerRecorder{}
	c := &peerDataComponent{link: rec}
	if err := c.Start(context.Background(), tb.b); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if rec.handler == nil || rec.accepted == nil {
		t.Fatalf("Start registered handler=%t accepted=%t, want both", rec.handler != nil, rec.accepted != nil)
	}
}
