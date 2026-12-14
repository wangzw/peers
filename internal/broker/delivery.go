package broker

import (
	"context"
	"log/slog"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

type peerID = pairing.Fingerprint

type agentView struct {
	ID        string
	Name      string
	Ref       string
	RefPinned bool
	// Address is the agent's unique address, with this Broker's 12-digit
	// fingerprint prefix.
	Address string
	// Account is the account that registered the agent.
	Account string
	// UID is 0 for a view built without an account; with NameOwned it keeps
	// by-name resolution from treating the view as the owner.
	UID uint32
	// NameOwnerUID is the account that owns Name; NameOwned reports the table
	// has an entry for it.
	NameOwnerUID uint32
	NameOwned    bool
	// PrevNameOwnerUID and PrevNameOwned do the same for PrevName.
	PrevNameOwnerUID uint32
	PrevNameOwned    bool
	// RefMandatory reports that the address and signature must carry a ref.
	RefMandatory bool
	PrevName     string // previous name inside the 10-minute window, else ""
	// Hand hands a message to the agent's adapter.
	Hand handoff
}

// handoff hands one message to a target's adapter. One call is one attempt of
// "Delivery to Adapters".
type handoff interface {
	Hand(ctx context.Context, sig, text, msgID string, duration time.Duration) handResult
}

// fileHandoff hands a file message to a target's adapter.
type fileHandoff interface {
	HandFile(ctx context.Context, msg fileHandoffMessage, duration time.Duration) handResult
}

// handResult is the outcome of one hand-off attempt.
type handResult int

const (
	// handWritten means the adapter accepted the message.
	handWritten handResult = iota
	// handNotWritten means the adapter did not accept it, so a retry is safe.
	handNotWritten
	// handUncertain means the adapter may have accepted it; a retry could
	// deliver the message twice, so it is never retried.
	handUncertain
	// handGone means the agent left the table before or during the attempt.
	handGone
)

// localAgents is the local Agent table a delivery reads.
type localAgents interface {
	Lookup(id string) (agentView, bool)
	All() []agentView
}

// remoteMember is one member entry a peer reports; Account is for display only
// and RefRequired means a bare name must not select it.
type remoteMember struct {
	Name        string
	Ref         string
	PrevName    string
	Account     string
	RefRequired bool
}

type visibility interface {
	VisibleLocal(a, b string) bool
	VisibleRemote(local string, peer peerID, name, ref string) bool
	// RemoteMembers returns the peer's entries in the current intersection.
	RemoteMembers(peer peerID) []remoteMember
}

type peerTable interface {
	// Alias returns the alias p reports for itself, or its rendered fingerprint
	// prefix when empty; ok is false when p is not a committed peer.
	Alias(p peerID) (string, bool)
	Role(p peerID) pairing.Role
}

// brokerLookup answers the Broker-reference questions the delivery needs: which
// Brokers a reference names, and this Broker's own fingerprint.
type brokerLookup interface {
	Match(ref BrokerRef) []brokerMatch
	Self() pairing.Fingerprint
}

type deliveryLink interface {
	Request(ctx context.Context, p peerID, f link.Frame) (reply link.Frame, sent bool, err error)
	HandleRequest(kind link.FrameKind, h func(ctx context.Context, p peerID, f link.Frame) link.Frame)
	Subscribe(onUp func(p peerID, salt []byte), onDown func(p peerID))
	Established(p peerID) bool
	Kick(p peerID)
}

// rosterSource is the part of topic the delivery reads.
type rosterSource interface {
	retainedRoster
	// RosterReady returns a channel closed once the peer's roster for the shared
	// topics has arrived on the current link, or nil when no link is established.
	RosterReady(peer peerID) <-chan struct{}
}

type sendSettings struct {
	RequestTimeout, InboxBackoff, InboxTimeout, DedupeWindow time.Duration
	InboxRetries                                             int
}

// sendBudget is one send's hard time limit, counted from when Broker.Send is
// entered. A send never runs past Deadline.
type sendBudget struct {
	Start    time.Time
	Deadline time.Time
}

type settingsSource interface {
	Send() sendSettings
	LocalAlias() string
	// Offline reports the current broker.offline value, read afresh each
	// delivery; a failed read is treated as online and logged.
	Offline() bool
}

type auditSink interface {
	Audit(e config.Event)
}

type deliveryDeps struct {
	Agents       localAgents
	Topics       visibility
	Peers        peerTable
	Brokers      brokerLookup
	Link         deliveryLink
	Settings     settingsSource
	Offers       *offerTable        // nil: file messages are refused
	Audit        auditSink          // nil: no audit record is written
	Reachability reachabilitySource // nil: no reachability record
	Roster       rosterSource       // nil: no roster readiness
	Clock        func() time.Time   // dedupe expiry and inbound quota refill
	WaiterClock  Clock              // link waiter timing; nil uses SystemClock
	NewID        func() string      // nil means newMessageID
	Log          *slog.Logger
}

type peerSend struct {
	Caller    agentView
	Peer      peerID
	Addr      parsedAddress
	MessageID string
	Text      string
	// File is the file message; Text is empty then.
	File   *localpb.FileMessage
	Budget sendBudget
}

// delivery implements sending and receiving messages; one instance is shared by
// the Local Send RPC and the link request handler.
type delivery struct {
	deps   deliveryDeps
	toPeer func(ctx context.Context, r peerSend) error

	dedupe      *dedupeTable
	localDedupe *localDedupe
	inbound     *inboundLimiter
	waiter      *linkWaiter

	// lifecycle is canceled by Run before link Close; a receive handler runs on a
	// child, so a blocked inbox write cannot hold Close open.
	lifecycle context.Context
	stopFunc  context.CancelFunc
}

// newDelivery builds a delivery around deps; the send path is attached later by
// the assembly.
func newDelivery(deps deliveryDeps) *delivery {
	if deps.Brokers == nil {
		// The component normally attaches the Broker after this call. A peer
		// table that also answers Broker lookups, as the test fakes do, stands
		// in until then.
		if bl, ok := deps.Peers.(brokerLookup); ok {
			deps.Brokers = bl
		}
	}
	clock := deps.Clock
	if clock == nil {
		clock = time.Now
	}
	lifecycle, stop := context.WithCancel(context.Background())
	d := &delivery{deps: deps, lifecycle: lifecycle, stopFunc: stop}
	d.dedupe = newDedupeTable(clock, func() time.Duration {
		return d.deps.Settings.Send().DedupeWindow
	})
	d.localDedupe = newLocalDedupe(clock, func() time.Duration {
		return d.deps.Settings.Send().DedupeWindow
	})
	d.inbound = newInboundLimiter(clock)
	d.waiter = newLinkWaiter(deps.Link, deps.WaiterClock)
	// A dropped link must not reset the quota: a peer could reconnect to spend
	// another burst; only unpairing forgets its buckets.
	d.toPeer = d.sendToPeer
	return d
}

// stop cancels the delivery lifecycle; it may be called more than once.
func (d *delivery) stop() {
	if d.stopFunc != nil {
		d.stopFunc()
	}
}

// processContext is detached from the link but follows the delivery lifecycle,
// so a link drop cannot interrupt a retryable write and stopping cancels a write
// that would hold link Close open.
func (d *delivery) processContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if d.lifecycle == nil {
		return context.WithoutCancel(ctx), func() {}
	}
	pctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if d.lifecycle.Err() != nil {
		cancel()
	}
	stop := context.AfterFunc(d.lifecycle, cancel)
	return pctx, func() {
		stop()
		cancel()
	}
}

func (d *delivery) logger() *slog.Logger {
	if d.deps.Log != nil {
		return d.deps.Log
	}
	return slog.Default()
}

func (d *delivery) logDeliveryRefusedOwner(name string, ownerUID uint32, matchedUIDs []uint32, from string) {
	logger := d.logger()
	logger.Info(EvDeliveryRefusedOwner,
		"name", name,
		"owner_uid", ownerUID,
		"matched_uids", matchedUIDs,
		"from", from,
	)
}

// notSent returns an error for a message that was certainly not delivered; its
// fixed prefix distinguishes it from an unknown result.
func notSent(code localpb.ErrorCode, format string, args ...any) *Error {
	return Errorf(code, "Not sent: "+format, args...)
}

// unknownResult returns an error for a message whose outcome cannot be
// determined; it must stay distinct from notSent.
func unknownResult(format string, args ...any) *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN, "Delivery unknown: "+format, args...)
}
