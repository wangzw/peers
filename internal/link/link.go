package link

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Link maintains the authenticated frame channel to each peer.
type Link struct {
	peers    Peers
	settings Settings
	relays   RelayDialer
	clock    Clock
	logger   *slog.Logger

	protocolVersion uint32 // Options.ProtocolVersion, or linkpb.ProtocolVersion when 0; not a test knob
	// self is this side's certificate fingerprint, read under Link.mu by the
	// one-link rule without calling Peers.
	self Fingerprint

	// knobs are fixed after New; tests change them with SetTestKnobs before
	// Listen or Start.
	sendQueueSize               int
	firstFrameTimeout           time.Duration
	helloTimeout                time.Duration
	rejectLinger                time.Duration
	maxUnauthenticated          int
	maxUnauthenticatedPerSource int
	maxUnauthenticatedPerRelay  int
	maxStateFrames              int
	maxStateBytes               int
	enforcementMinTime          time.Duration
	localNets                   func() ([]*net.IPNet, error)
	onDial                      func(address string)
	offset                      func(bound time.Duration) time.Duration
	randRead                    func([]byte) (int, error)
	dialContext                 func(ctx context.Context, network, address string) (net.Conn, error)
	afterHelloSent              func()

	rootCtx    context.Context
	cancelRoot context.CancelFunc
	wg         sync.WaitGroup

	mu     sync.Mutex // guards closed, records, dropGen, dropping, slots, server, lis and started
	closed bool

	// --- records and link up/down notifications ---
	records     map[Fingerprint]*record
	dropGen     map[Fingerprint]uint64
	dropping    map[Fingerprint]chan struct{}
	subMu       sync.RWMutex
	subs        []subscription
	failureSubs []func(Fingerprint, FailureReport)
	notifier    *notifier

	// --- TLS dialing, server credentials and gRPC streams ---
	unauth          *unauthRegistry
	onConnect       func()
	closeClientConn func(*grpc.ClientConn) error

	// --- frame dispatch and send API ---
	regMu           sync.RWMutex
	stateHandlers   map[FrameKind]func(peer Fingerprint, f Frame)
	requestHandlers map[FrameKind]func(ctx context.Context, peer Fingerprint, f Frame) Frame

	// slots holds the request semaphore of each paired peer, shared by its
	// successive connections; unpairing a peer removes its entry once no handler
	// holds a slot. Guarded by mu.
	slots map[Fingerprint]chan struct{}

	// roundSlots is the pool of 4 round slots shared by every dial round of the
	// Link. Guarded by mu.
	roundSlots roundSlotPool

	// --- file-transfer connections ---
	// dataMu guards dataPeers, dataHandler, dataAccepted and dataSeq. It is
	// taken after mu, never before.
	dataMu      sync.Mutex
	dataPeers   map[Fingerprint]*dataPeer
	dataHandler func(context.Context, DataConn) error
	// dataAccepted, when non-nil, receives each file-transfer connection this
	// side's handler accepted, after KindDataAccept is written, or with false when
	// the connection could not be admitted.
	dataAccepted func(DataConn, bool)
	dataSeq      uint64
	// dataClosed reports that Close has taken its collection of file-transfer
	// connections, so a new inbound connection is refused instead of joining.
	dataClosed bool

	// --- listening and closing ---
	server   *grpc.Server
	lis      *trackingListener
	relayLis *relayListener

	// --- dial loop, Start, rejection and PairDial ---
	started bool

	// beforeDialLoop, when non-nil, runs at the start of the goroutine
	// startDialLoop launches, before that goroutine runs the connection install
	// accepted or enters the dial loop; tests use it to hold the window where
	// Drop can cancel the goroutine's dial-loop context.
	beforeDialLoop func()
	// onRejectLingerExit, when non-nil, runs when the goroutine rejectAndLinger
	// started exits; tests use it to observe that exit.
	onRejectLingerExit func()
	// beforeProbeConn, when non-nil, runs on a probe's goroutine after it opens
	// the direct connection and before it records that connection on the
	// record; tests use it to hold that window.
	beforeProbeConn func()
	// beforeProbeInstall, when non-nil, runs on a probe's goroutine after its
	// Hello exchange passed and before it installs the direct connection; tests
	// use it to hold that window.
	beforeProbeInstall func()
	// afterDataAccept, when non-nil, runs on the connection's goroutine after
	// link sent KindDataAccept and before it marks the connection established;
	// tests use it to close the connection in that window.
	afterDataAccept func(*dataConn)
	// afterRoundSlotWait, when non-nil, runs when acquireRoundSlot abandons a
	// wait and before roundAbandoned decides the round's outcome.
	afterRoundSlotWait func()
}
