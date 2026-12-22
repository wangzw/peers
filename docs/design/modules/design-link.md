# link

`link` maintains the [link](../../glossary.md) between this Broker and each peer: who dials, how the other side's identity is checked, who re-establishes the link after a disconnect, and how frames are sent and received. It does not parse whether a frame carries a roster, a directory record or a message; it only provides an identity-authenticated bidirectional frame channel and tells the upper layer when a link is established or goes down. A peer pair has only one link. After a disconnect the dialer re-establishes it on its own, for at most `link.redial_for`, and the acceptor dials only in the rounds it has left from its startup dial or from a redial a user asks for; when a Broker starts, each side dials its peers, limited to the addresses it can expect to reach, so whichever side comes back finds the side that stayed ([ADR-initiator-redials](../../adr/adr-initiator-redials.md), [ADR-bounded-redial-startup-dial](../../adr/adr-bounded-redial-startup-dial.md)). The connection under a link is made directly to one of the dialed peer's direct addresses or, when none answers, through a [relay](../../glossary.md) named by one of that peer's relay addresses; everything above the connection is the same on both paths. Beside the link, the side that opened the link's current connection opens short-lived [file-transfer connections](../../glossary.md), each carrying the records of one file transfer ([sdk-transfer](sdk/design-sdk-transfer.md), [ADR-file-channel-forwarded-by-brokers](../../adr/adr-file-channel-forwarded-by-brokers.md)); a file-transfer connection is not a link, carries no frame of the link protocol after its first exchange, and never replaces or counts as the pair's link. It can be thought of as "one pipe per peer, reconnected from the same end for a while after it breaks, laid again from whichever end restarts, straight when possible and around through a relay otherwise".

On a first read, read Core Concepts, Responsibilities, State at a Glance under Core Data Structures, and the worked examples, "Dialing and Re-Establishing", "The Startup Dial" and "A New Connection from the Same Peer" under Core Algorithms and Flows in order; the External Interface Contract and the remaining flows are for reference.

## Core Concepts

A dial names an expected identity whenever this side already knows whom it wants to reach: the peer's fingerprint when re-establishing a link, the fingerprint a [rendezvous id](../../glossary.md) is derived from when pairing through a relay, and the fingerprints of the cards this Broker holds for a globally unique direct address when pairing with that address. The check against the expected identity runs inside the TLS handshake, after the other side has presented its certificate and before this side presents its own. An endpoint that is not the expected Broker therefore receives neither this side's certificate nor any pairing material, whether it was reached directly at a private address repeated in another network, through a relay that joined the dial to the wrong Broker, or at an address a card attributes to someone else ([ADR-advertised-address](../../adr/adr-advertised-address.md)). Only a pairing to a direct address for which no expected identity exists presents this side's certificate before knowing who answered; the pairing handshake then authenticates the other side with the pairing key ([pairing](design-pairing.md)).

The relay is outside the link's trust: it carries the bytes of a TLS session that runs end to end between the two Brokers, and it cannot complete that session as the expected Broker. `link` treats a connection obtained from the relay client exactly as a TCP connection: the same TLS, the same identity check, the same frames.

Two facts decide who dials, and they are kept apart. The role, dialer or acceptor, is fixed at pairing or when a card is added and decides who redials after a link goes down: the dialer, within its [redial window](../../glossary.md). Which side opened a connection is a fact of that connection: the link's current connection may have been opened by the dialer, by the acceptor's [startup dial](../../glossary.md) or by either side on `Redial`. The direct probe and the file-transfer connections follow the path of the current connection and belong to the side that opened it, called the opener below; what happens after a disconnect follows the role. When the two sides open connections to each other at the same time, a rule both apply to the same facts leaves one of them, the same on both sides, so the pair still ends with one link ([ADR-bounded-redial-startup-dial](../../adr/adr-bounded-redial-startup-dial.md)).

## Responsibilities

- Accept inbound connections on this run's listen address, which under the default configuration means listening on every local address ([ADR-listen-by-default](../../adr/adr-listen-by-default.md), `REQ-broker-config-028`), and accept no inbound TCP connection when the listen address is configured empty. An embedded Broker's listen address is always empty, so it accepts only the relayed connections the relay client hands over (`REQ-embedded-broker-003`, `REQ-embedded-broker-005`).
- Bind the listen address and return the bind result to the caller truthfully, not switching to another address or port on a bind failure.
- Accept the relayed connections the relay client hands over, whether or not a TCP listener exists, and admit them under the same rules as a direct connection (`REQ-relay-005`).
- For a peer on which this side is the dialer, dial without user action within a redial window of `link.redial_for` that begins when the link goes down, at `Track` when it replaces a peer whose link is established, at `Start`, at any other `Track`, when a pairing commits without an established link, on `Redial`, and when a relay among the peer's candidates becomes usable to a stopped record; when the window ends without a link, stop dialing and hold the peer in the stopped state (`REQ-broker-pairing-018`, `REQ-broker-pairing-080`, `REQ-broker-pairing-092`). After the link goes down, including when `Track` replaces a peer whose link is established, the first round starts after only an offset drawn uniformly from `[0, link.reconnect_min/2)`, and for `link.reconnect_grace` after the loss the wait between later rounds is `link.reconnect_min`; a window that begins otherwise has no grace period. Outside a grace period the wait starts at `link.reconnect_min`, doubles up to `link.reconnect_max` and resets once the link is established; every wait carries an offset drawn uniformly from `[0, wait/2)`. `Drop` ends the dialing at once, which happens on unpairing and when `broker` removes an ephemeral peer (`REQ-broker-pairing-067`).
- At `Start`, dial each peer whichever this side's role, trying in each round only the candidate addresses that pass the startup test at that round: a dialer within the redial window that begins at `Start`, an acceptor in at most 3 rounds spread over about 2 minutes (`REQ-broker-pairing-019`, `REQ-broker-pairing-085`, `REQ-broker-pairing-086`, `REQ-broker-pairing-087`, `REQ-broker-pairing-094`).
- Run at most 4 rounds at once across all peers, whatever began them (`REQ-broker-pairing-088`).
- For a peer on which this side is the acceptor, never dial after its link goes down; open a link connection to it only in the startup dial and on `Redial`, and otherwise wait for the other side to connect in (`REQ-broker-pairing-027`). The direct probe and file-transfer connections of a link this side opened are dials over that established link's path and follow their own bullets. That the side that initiated pairing can reach the other side means the two have a usable link (`REQ-broker-pairing-020`).
- On `Redial`, dial the peer at once whichever this side's role: as the dialer, begin a new redial window over every candidate address; as the acceptor, run 3 rounds at the times of the startup dial over every candidate address (`REQ-broker-pairing-082`, `REQ-broker-pairing-093`).
- When dialing, try the peer's direct candidate addresses first and then its relay candidate addresses, skipping a relay address whose relay this Broker holds no relay API key for or has stopped using, whatever this Broker's registration setting for that relay (`REQ-relay-014`, `REQ-relay-056`, `REQ-broker-pairing-045`).
- Check the expected identity inside the TLS handshake on every dial that has one, before presenting this side's certificate: re-establishing a link directly or through a relay, pairing through a relay, and pairing to a direct address for which `pairing` gives the fingerprints of held cards (`REQ-relay-003`, `REQ-relay-004`, `REQ-broker-pairing-052`, `REQ-broker-pairing-053`). Abandon an address whose endpoint fails the check.
- Authenticate the other side with mutual TLS: a link is established when the other certificate's fingerprint is in the peer table; a connection whose certificate fingerprint is not in the peer table is allowed only to do a pairing handshake, done by [pairing](design-pairing.md) (`REQ-broker-pairing-013`, `REQ-broker-pairing-015`).
- While the link's current connection runs through a relay and this side opened it, try the peer's direct candidate addresses every `link.direct_probe_interval` and move the link to the first direct connection that passes the identity check and the `Hello` exchange; an interval of 0 turns this off (`REQ-relay-015`, `REQ-relay-136`, `REQ-broker-config-074`, `REQ-broker-config-094`).
- Record for each established link whether it is direct or relayed, through which relay, and which side opened it, and for each dialed peer the outcome of the latest attempt through a relay that the peer's status detail reports (`REQ-broker-discovery-019`, `REQ-broker-discovery-024`, `REQ-broker-discovery-028`).
- Guarantee at most one established link per peer, the same connection on both sides, by a rule both sides apply to the same facts: a connection this side opened, other than a direct probe's connection, is closed without sending `Hello` when a connection with the peer is already installed once its TLS handshake ends; of two connections with one peer opened by the same side, the newer replaces the older; of two opened by different sides that both complete the `Hello` exchange, the one opened by the side whose fingerprint is smaller is kept and the other is closed (`REQ-broker-pairing-090`).
- Accept a connection whose opening `Hello` comes from the peer's acceptor when this side is that peer's dialer (`REQ-broker-pairing-085`), and refuse with "role mismatch" a connection whose opener claims the same role as this side (`REQ-broker-pairing-091`).
- Stop dialing when the other side rejects with "not a peer", until this Broker restarts, the user pairs again, adds the peer's card again or asks for `Redial`, or the peer connects in, whose connection is admitted from the rejected state (`REQ-broker-pairing-035`, `REQ-broker-pairing-093`).
- Detect a failed connection with a keepalive probe and close it.
- Send and receive frames for the upper layer: send in order, process state frames serially in arrival order, and process request frames concurrently, matching replies to requests.
- When a link is established, each side contributes half a nonce, concatenated into this link's salt; and hand the other side's self-reported alias to `pairing`.
- Tell the peer this side's advertised address list in `Hello`, and in `PeerInfo` when the advertised address list changes, whichever this side's role; hand a received list to `pairing`, which adopts or refuses it as a whole ([ADR-advertised-address](../../adr/adr-advertised-address.md), `REQ-broker-config-030`, `REQ-broker-config-031`, `REQ-broker-pairing-034`, `REQ-broker-pairing-048`, `REQ-broker-pairing-089`).
- Count the unauthenticated connections arriving through a relay as one source per relay and dialer tag, separate from every direct source, every other relay and every other dialer tag at that relay, and all of them, whatever their tag, against a limit per relay (`REQ-broker-pairing-043`).
- When `broker` asks for a file-transfer connection to a peer, open it while the link is established and this side opened the link's current connection, only over that connection's path, the address or the relay it was established over, with the same identity check inside the TLS handshake, running at most one file-transfer connection handshake per peer at a time and at most a bucket's worth of attempts per peer; send `KindDataOpen` with the offer id and return the connection once the other side answers `KindDataAccept`. When the peer opened the link's current connection, fail without dialing (`REQ-file-transfer-035`, `REQ-file-transfer-121`).
- Hand an inbound connection whose first frame is `KindDataOpen` from the peer that opened the link's current connection to the data handler `broker` registers, and send its answer, `KindDataAccept` or `Reject`; refuse a `KindDataOpen` from a peer when this side opened the link's current connection or no link is established. Hold at most 8 established file-transfer connections per peer (`REQ-file-transfer-040`, `REQ-file-transfer-098`).
- Check a relayed connection's [connection type](../../glossary.md) against its first frame: close a connection of type `file` that does not begin with `KindDataOpen`, and one of type `link` that does (`REQ-file-transfer-039`).
- When a relay attempt of a link dial round is refused because this side's relay user is at a limit, or with the relay client's `CannotJoin`, whatever its cause, close the newest established file-transfer connection through that relay, so that the link's next attempt finds the relay slot free (`REQ-file-transfer-042`).

Changing only the host part of `broker.listen` (for example from `:17443` to `127.0.0.1:17443`) is refused: when validation probes binding with the new value, the old listener still holds the same port, so the probe fails. Changing this item requires changing the port at the same time, or editing the configuration file and restarting the Broker; on a failed change `link` keeps listening on the original address (`REQ-broker-config-034`).

### Non-Responsibilities

- Does not parse an upper-layer frame's content and does no visibility check; the package that registers the frame type, [topic](design-topic.md), [directory](design-directory.md) or [broker](design-broker.md), owns those.
- Does not store the peer table, roles or candidate addresses, does not decide whether a received advertised address list is adopted, and does not verify pairing keys; `pairing` owns those.
- Does not consult the directory. The dial target comes only from the peer table's candidate addresses, and the startup test reads only those addresses, which of them are recorded with the relationship, the last connected address, this host's interface networks and `Relays.Usable`; the fingerprints a card gives for a pairing address reach `link` only through `pairing` as the expected identity of that pairing dial.
- Does not authenticate to relays, hold relay registrations, keep the relay state or decide whether a relay is usable; the relay client owns those ([relayclient](design-relayclient.md)), and `link` only calls it through `RelayDialer`.
- Does not parse or derive relay addresses and rendezvous ids itself; it uses [relayaddr](design-relayaddr.md).
- Does not decide which address to listen on, does not compute this side's advertised address list, and does not decide whether the process exits after a bind failure. The address and list are given by [config](design-config.md), and `broker` implements exiting on a bind failure at startup.
- Does not use the other side's address seen on an inbound connection, does not store it, and does not tell it to the other side; a peer's addresses reach `link` only as the candidate addresses `pairing` gives, from the lists the peer tells, the list of its card, the addresses recorded with the relationship and the last connected address.
- Does not cache frames that cannot be sent. When the link is not in the established state a send fails immediately, and the caller decides whether to retry or wait.
- Does not forward frames between links; the system has no forwarding through a Broker ([ADR-direct-links-only](../../adr/adr-direct-links-only.md)).
- Does not read a file-transfer connection's records, does not decide whether an offer may open a file-transfer connection, and does not limit a file-transfer connection's bandwidth; `broker` owns those, and the records are sealed end to end by the two adapters.
- Does not cap relayed file-transfer connections against the relay user's connection limit; the relay client counts them ([relayclient](design-relayclient.md)).

## External Interface Contract

Called by `broker`, `topic`, `directory` and the relay client's accept callback that `broker` wires; the signatures are stable. The methods below except `New` are all defined on `*Link`; the other declarations are the types these methods' signatures use, and the `RealClock` and `ConfigSettings` an `Options` depends on.

```go
// New constructs a link that has not started working and creates its gRPC server,
// which serves relayed connections from then on and TCP connections once Listen
// binds. It returns an error when Peers or Settings is nil. The protocol version is
// Options.ProtocolVersion, or linkpb.ProtocolVersion when 0.
func New(opts Options) (*Link, error)

// Start creates the link record of every peer in the table and begins the
// startup dial: a dialer record begins a redial window whose rounds try only
// the candidate addresses passing the startup test at that round; an acceptor
// record gets at most 3 such rounds, due at Start, 30 seconds and 2 minutes
// later. broker calls it after writing ok.
func (l *Link) Start()

// Listen binds on address and begins accepting inbound TCP connections; a bind failure
// returns an error and the existing listener is unchanged. When address's host part is
// empty it listens on every local address; an empty address means stop listening.
// broker calls it at startup and when broker.listen changes.
func (l *Link) Listen(address string) error

// AcceptRelayed hands a relayed connection that the relay client has joined to the
// inbound path, with the connection type the dialer gave the relay. It does not block on the
// handshake; c is closed when it is not admitted.
func (l *Link) AcceptRelayed(c net.Conn, purpose relayclient.Purpose)

// Addr returns the current listen address; nil when not listening.
func (l *Link) Addr() net.Addr

// Close stops listening and closes every connection and goroutine. Callable repeatedly,
// with no callbacks after it returns; must not be called from a subscriber's callback or
// a frame handler (Close waits for them to return).
func (l *Link) Close()

// Send puts a frame into the ordered send queue of the link with peer; it returns an
// error immediately when the link is not established, the queue is full, or the encoded
// frame exceeds MaxMessageSize. An over-limit frame is not queued and the link is
// unaffected.
func (l *Link) Send(peer Fingerprint, f Frame) error

// SendLatest is like Send, but when a frame of the same kind put in by SendLatest is
// still not taken by the write goroutine, its content is replaced with f in place
// without taking a new queue position; a replacement after it is taken is enqueued as a
// new frame.
func (l *Link) SendLatest(peer Fingerprint, f Frame) error

// SendLatestKey is like SendLatest, but identifies the position to replace by the
// caller-given key instead of the kind. When a frame with the same key put in by
// SendLatestKey is still not taken by the write goroutine, its content is replaced with
// f in place and replaced reports that a replacement happened; a replacement after it is
// taken is enqueued as a new frame. When the upper layer uses the same key for two kinds
// of frames about one digest, a new frame replaces the old one regardless of kind.
func (l *Link) SendLatestKey(peer Fingerprint, key string, f Frame) (replaced bool, err error)

// Request sends a frame and waits for the other side's reply under the same request id,
// until ctx expires. The returned sent says whether the frame was handed to the
// transport. It returns ErrFrameTooLarge when the frame exceeds MaxMessageSize, with sent
// false.
func (l *Link) Request(ctx context.Context, peer Fingerprint, f Frame) (reply Frame, sent bool, err error)

// HandleState registers a handler for a state frame kind; state frames on the same link
// call it one by one in arrival order.
func (l *Link) HandleState(kind FrameKind, h func(peer Fingerprint, f Frame))

// HandleRequest registers a handler for a request frame kind; requests are called
// concurrently, at most 64 per peer at once, shared by that peer's connections; a handler
// must not wait for a reply on the same link, and its return value is sent back as the
// reply.
func (l *Link) HandleRequest(kind FrameKind, h func(ctx context.Context, peer Fingerprint, f Frame) Frame)

// Subscribe subscribes to link establishment and teardown; the establishment event
// carries this link's salt.
func (l *Link) Subscribe(onUp func(peer Fingerprint, salt []byte), onDown func(peer Fingerprint))

// State returns the current state of the link with peer.
func (l *Link) State(peer Fingerprint) LinkState

// Kick makes the dial to peer happen immediately without waiting for the backoff
// interval; it has no effect when this side is peer's acceptor or when the
// record is stopped or rejected, and it does not extend the redial window.
func (l *Link) Kick(peer Fingerprint)

// Track creates or rebuilds the link record for peer from the role the peer table
// gives, closing an existing connection with it and clearing a rejected or
// stopped state. With role dialer, replacing a peer whose link is established is
// a link loss and begins the link-loss window of link.redial_for with the
// reconnect grace period and the waits of an interruption; otherwise it begins
// the card window of link.redial_for with a round at once, waits doubling from
// link.reconnect_min and no reconnect grace period. With role acceptor it
// records the peer and dials nothing. Called by broker after a peer is added
// from a card on a running Broker.
func (l *Link) Track(peer Fingerprint)

// KickRelay acts on every dialer record whose candidates include a relay
// address at relay (canonical host:port): a record waiting between rounds of its
// redial window starts a round after an offset drawn uniformly from
// [0, link.reconnect_min/2), and a stopped record begins a new redial window,
// with no reconnect grace period, with such a round. Each return of this
// Broker's registration at relay calls it, so a stopped record begins a window
// each time. It does not touch an acceptor's startup rounds.
func (l *Link) KickRelay(relay string)

// OnFailure registers f, called outside the record lock after every dial round
// that ends in backoff, rejected or stopped, after an acceptor's failed round that leaves
// it waiting with no round left, except the rounds "The Startup Dial" exempts,
// and after every incoming Hello refused for an incompatible link protocol
// version.
func (l *Link) OnFailure(f func(peer Fingerprint, r FailureReport))

// AnnounceAlias sends PeerInfo on each established link, called by broker when
// broker.alias changes.
func (l *Link) AnnounceAlias()

// AnnounceAddresses sends PeerInfo with this side's advertised address list on
// each established link, called by broker when that list changes.
func (l *Link) AnnounceAddresses()

// Drop closes the link with peer and deletes this link record, called on unpairing and
// when broker removes an ephemeral peer; it ends the dial loop for peer and does not wait
// for the close to complete.
func (l *Link) Drop(peer Fingerprint)

// Redial makes this side dial peer at once, whichever its role. As the dialer it
// begins a new redial window of link.redial_for, with no reconnect grace period,
// with a round at once, from any state other than established, the stopped and
// rejected states included; as the acceptor it runs 3 rounds at the times of the
// startup dial, and then waits again. Neither applies the startup test. It
// returns ErrNoCandidates when no candidate address of peer is known,
// ErrEstablished when the link is established, and ErrNoRecord when peer has no
// link record.
func (l *Link) Redial(peer Fingerprint) error

// OpenData opens a file-transfer connection to peer for the offer offerID over the link's
// current path; this side must have opened the established link's current connection.
// It returns once the other side answered KindDataAccept; a Reject returns
// *DataRefusedError with its reason, and ErrDataRateLimited when the peer's attempts are
// used up. Calls for one peer run their handshakes one at a time.
func (l *Link) OpenData(ctx context.Context, peer Fingerprint, offerID string) (DataConn, error)

// HandleDataOpen registers h for inbound file-transfer connections whose KindDataOpen came from the
// peer that opened the link's current connection. h runs on the connection's own goroutine with
// a context that expires 10 seconds after KindDataOpen arrived and decides without
// writing: a nil error makes link answer KindDataAccept, after running AdmitFile on a
// relayed connection, and h then owns c, while an error makes link answer Reject with the
// error's DataRefusal reason (refused when it carries none) and close c. A Send on c blocks
// until the answer is written, so no record precedes it. When AdmitFile or the answer fails,
// link closes c and h sees a connection that ended.
func (l *Link) HandleDataOpen(h func(ctx context.Context, c DataConn) error)

// HandleDataAccepted registers f to receive each file-transfer connection this
// side's handler accepted: accepted true after KindDataAccept is written and
// before any record is forwarded, and accepted false when AdmitFile, a Drop or
// the answer then fails, so the transfer that reserved it ends as a lost
// connection and releases the reservation instead of running.
func (l *Link) HandleDataAccepted(f func(c DataConn, accepted bool))

// PairDial connects to address, a direct host:port or a relay address, and hands the
// connection to run for the pairing handshake; after run returns successfully the
// connection becomes a link. expect, when non-empty, lists the fingerprints the endpoint
// may present; for a relay address the endpoint must also match the rendezvous id.
// Implements pairing.Transport.
func (l *Link) PairDial(ctx context.Context, address string, expect []Fingerprint, run func(pairing.PairConn) error) error

// Frame is one frame on a link; request_id and is_reply are not exposed to the upper layer.
type Frame struct {
    Kind    FrameKind
    Payload []byte
}

// MaxMessageSize is the cap of one sent or received frame message, counted by the encoded length.
const MaxMessageSize = 4 << 20

// Fingerprint is the same type as pairing's fingerprint.
type Fingerprint = pairing.Fingerprint
type FrameKind = uint32

// Phase is the state of a link record; PhaseNone when there is no link record.
type Phase uint8
const (
    PhaseNone Phase = iota
    PhaseDialing
    PhaseWaiting
    PhaseHandshaking
    PhaseEstablished
    PhaseBackoff
    PhaseRejected
    PhaseStopped // dialer only: the redial window ended without a link
)

// FailReason is the reason of the latest failure; reset to FailNone after establishment.
type FailReason uint8
const (
    FailNone FailReason = iota
    FailUnreachable
    FailRoleMismatch
    FailVersionIncompatible
    FailNotAPeer
    FailQueueFull
    FailConnectionLost
    FailProtocol
    FailInboundLimit
    FailBothAcceptors // the peer refused this side's connection: it is the acceptor too
)

// RelayFailReason is the outcome of the latest dial attempt through a relay that the
// peer's status detail reports; RelayFailNone for every other outcome.
type RelayFailReason uint8
const (
    RelayFailNone                RelayFailReason = iota
    RelayFailWrongEndpoint       // the endpoint reached through the relay is not the peer
    RelayFailUserLimit           // the relay refused: this side's relay user exceeded a limit
    RelayFailCannotJoin          // the relay cannot join the connection at this time
    RelayFailTargetNotRegistered // the relay states that the target is not registered there
    RelayFailRelayFull           // the relay is full
    RelayFailQuotaExhausted      // this side's relay user's traffic quota is used up
)

type RelayFailure struct {
    Reason        RelayFailReason
    Relay         string    // the relay's canonical host:port; empty with RelayFailNone
    Limit         string    // the Broker's name for the limit, the relay client error's LimitName(); RelayFailUserLimit only, empty when unknown
    LimitValue    int64     // the limit's value; 0 when the relay has not reported it
    Until         time.Time // when a used-up quota resets; zero when unknown
    DialWaitUntil time.Time // the relay client error's DialWaitUntil; zero when none
}

type FailureReport struct {
    LastFailure      FailReason
    LastRelayFailure RelayFailure
    // NotRegisteredOnly is true when every attempt of the round failed and
    // every relay tried said the peer is not registered there while this
    // Broker's own registration at that relay had lasted since before the link
    // went down.
    NotRegisteredOnly bool
}

type LinkState struct {
    Phase            Phase
    Role             pairing.Role
    LastFailure      FailReason   // the latest failure; reset to FailNone after establishment
    PeerVersion      uint32       // the version the other side reported when LastFailure is FailVersionIncompatible, 0 when unknown
    NextDial         time.Time    // PhaseBackoff only
    Via              string       // PhaseEstablished only: empty when direct, else the relay's canonical host:port
    LastRelayFailure RelayFailure // this side's latest attempt through a relay, whichever its role; reset after establishment
    OpenedHere       bool         // PhaseEstablished only: this side opened the current connection
    RedialUntil      time.Time    // dialer, PhaseDialing, PhaseHandshaking or PhaseBackoff: end of the redial window
    StoppedSince     time.Time    // PhaseStopped only
}

var (
    ErrNotEstablished = errors.New("link: not established") // broker maps to peer_unreachable
    ErrQueueFull      = fmt.Errorf("%w: send queue full", ErrNotEstablished)
    ErrLinkDown       = errors.New("link: link went down before the reply arrived")
    ErrClosed         = errors.New("link: closed")
    ErrInvalidKind    = errors.New("link: frame kind is reserved for link and pairing")
    ErrFrameTooLarge  = errors.New("link: frame is larger than the message limit") // not queued, does not wrap ErrNotEstablished
    ErrNoCandidates   = errors.New("link: no address of the peer is known")
    ErrEstablished    = errors.New("link: the link is established")
    ErrNoRecord       = fmt.Errorf("%w: no link record for the peer", ErrNotEstablished)
    ErrNotOpener      = errors.New("link: the peer opened the link's current connection") // OpenData only; broker waits for the peer's file-transfer connection instead
)

// DataConn is one established file-transfer connection; Recv and Send carry one KindData payload
// each, and records are at most MaxDataRecord bytes. On a connection this side accepted,
// Send blocks until KindDataAccept is written, so no record precedes it. Send then blocks
// until the transport writes the record and the peer's flow control admits it, so a peer
// that stops reading slows its sender and no queue of records accumulates; Send returns an
// error when the connection ends.
type DataConn interface {
    Peer() Fingerprint
    OfferID() string
    Via() string // empty when direct, else the relay's canonical host:port
    Recv() ([]byte, error)
    Send(record []byte) error
    Close() error
}

// MaxDataRecord is the cap of one KindData payload: 64 KiB of plaintext plus 512 bytes
// for the record header and the AEAD tag.
const MaxDataRecord = 64<<10 + 512

// DataRefusal is the reason of a refused KindDataOpen.
type DataRefusal uint8
const (
    DataRefused DataRefusal = iota + 1 // no accepted offer for this peer, or no open Transfer stream
    DataBusy                           // the peer's file-transfer connections are at their cap
)

// DataRefusedError is OpenData's error when the other side answered Reject.
type DataRefusedError struct{ Reason DataRefusal }
func (e *DataRefusedError) Error() string

// ErrDataRateLimited is OpenData's error when the peer's bucket of file-transfer
// connection attempts is empty; nothing was dialed.
var ErrDataRateLimited = errors.New("link: too many file-transfer connection attempts to this peer")

// UnsupportedError means the other side answered a request with "unsupported".
type UnsupportedError struct{ Kind FrameKind }
func (e *UnsupportedError) Error() string

// Options holds the dependencies and parameters needed to construct a link.
type Options struct {
    Peers           Peers
    Settings        Settings
    Relays          RelayDialer  // nil: relay candidates are skipped and no relayed connection is accepted
    Clock           Clock        // RealClock() when nil
    Logger          *slog.Logger // slog.Default() when nil
    ProtocolVersion uint32       // 0 means linkpb.ProtocolVersion
}

// RelayDialer is the link's narrow interface to the relay client; *relayclient.Client
// satisfies it. Dial returns the data connection through the relay after the relay
// spliced it with the target's; its RemoteAddr has network "relay" and string
// "relay://<host:port>". A relayed connection AcceptRelayed receives has the remote
// address "relay://<host:port>#<dialer tag>". purpose is relayclient.PurposeLink for a
// link or pairing dial and relayclient.PurposeFile for a file-transfer connection. Usable reports whether a dial through
// relay may be attempted now. RegisteredSince reports when this Broker's current
// registration at relay began; zero when it holds no live registration there.
// AdmitFile counts c, a connection of type file that AcceptRelayed received, toward
// the relay client's cap on file-transfer connections, just before link answers its
// KindDataAccept; it fails when the cap is reached.
type RelayDialer interface {
    Dial(ctx context.Context, relay, rendezvousID string, purpose relayclient.Purpose) (net.Conn, error)
    Usable(relay string) bool
    RegisteredSince(relay string) time.Time
    AdmitFile(c net.Conn) error
}

// Peers is the link's narrow interface to pairing; *pairing.Pairing satisfies it.
type Peers interface {
    Fingerprint() pairing.Fingerprint
    TLSConfig() *tls.Config
    Peers() []pairing.Peer
    Role(fp pairing.Fingerprint) pairing.Role
    Alias(fp pairing.Fingerprint) (string, bool)
    Candidates(fp pairing.Fingerprint) (addresses []string, relationship []string, last string)
    ObserveAlias(fp pairing.Fingerprint, alias string)
    ObservePeerAddresses(fp pairing.Fingerprint, addresses []config.AdvertisedAddr)
    ObserveConnected(fp pairing.Fingerprint, address string)
    Accept(conn pairing.PairConn) error
}

// Settings is the link's narrow interface to config; ConfigSettings() satisfies it.
type Settings interface {
    Alias() string
    Advertised() []config.AdvertisedAddr
    DialTimeout() time.Duration
    ReconnectMin() time.Duration
    ReconnectMax() time.Duration
    ReconnectGrace() time.Duration
    RedialFor() time.Duration
    KeepaliveInterval() time.Duration
    KeepaliveTimeout() time.Duration
    DirectProbeInterval() time.Duration
    Audit(e config.Event)
}

// Clock provides the current time and timers; RealClock() returns a standard-library implementation.
type Clock interface {
    Now() time.Time
    AfterFunc(d time.Duration, f func()) (stop func() bool)
}

func RealClock() Clock
func ConfigSettings() Settings
```

`*Link` also implements `pairing.Transport`. `pairing.Open` needs this interface at construction, while `link.New` needs an already-opened `*pairing.Pairing`, so the two are assembled through an adapter object: the adapter implements `pairing.Transport`, and `PairDial` and `Drop` forward to a `*Link` filled in later; after `pairing.Open` gets the adapter, `link.New` constructs `*Link` and fills in the adapter. The relay client is constructed after `link.New`, and its accept callback is wired by `broker` to `AcceptRelayed`; `Options.Relays` is filled the same way through an adapter, so neither package references the other's constructor. `broker`'s `Run` runs in order the packages registering frame types and subscriptions, the components' `Start`, `Listen`, binding the local socket, writing `ok` and `Start`. `link` does not send an establishment notification for a link already established before `Subscribe`; `Run` orders `Listen` after all components' `Start` and `Start` after writing `ok`. On the production path this is also `Listen` before `Start`, and an incompatible-version inbound failure falling in this window before the acceptor creates its peer record is not recorded this time, but the dialer redials after backoff, by which time the record exists and the failure is recorded, so the window lasts at most one backoff interval and then recovers on its own.

When `PairDial` aborts because the endpoint does not present an expected identity, it returns `*pairing.EndpointMismatchError`, which carries the fingerprint the endpoint presented and, for a relay address, the relay's canonical `host:port`. An error from `RelayDialer.Dial` is returned wrapped with `pairing.ErrDialFailed`, so `errors.As` still finds the relay client's error (`*relayclient.Error`) and its reason. A dial that fails to connect for any other reason is wrapped with `pairing.ErrDialFailed` as before.

The transport protocol between Brokers is one bidirectional-stream method on gRPC over TLS 1.3 ([ADR-grpc-stream-links](../../adr/adr-grpc-stream-links.md)):

```proto
service Link {
  rpc Connect(stream Frame) returns (stream Frame);
}

message Frame {
  uint32 kind = 1;        // frame type, defined by the package that registers it
  uint64 request_id = 2;  // non-zero means a request or its reply
  bool   is_reply = 3;
  bytes  payload = 4;     // the message determined by the frame type
}
```

The protocol runs unchanged inside a relayed connection: the relay carries the TLS records between the two Brokers and does not take part in them.

The frames this package defines:

| Frame | Class | Content | Use |
|---|---|---|---|
| `Hello` | state frame | The protocol version, the sender's self-reported alias, a 32-byte nonce, the sender's advertised address list, and, in the `Hello` that opens a connection, whether the sender is the pair's acceptor (`from_acceptor`, field 5) | Each side sends it once when the link is established |
| `PeerInfo` | state frame | The sender's self-reported alias and its advertised address list | Sent on each link when the sender's alias changes during the link's life (`REQ-broker-pairing-002`, `REQ-broker-pairing-003`), and on each link when the sender's advertised address list changes |
| `Reject` | state frame | Reason: protocol version incompatible, not a peer, role mismatch or duplicate (value 6); with role mismatch, whether the sender is the pair's acceptor (`from_acceptor`, field 2) | Sent when the side accepting a connection rejects it, and when the dialer finds the protocol version incompatible, then the connection is closed |
| `Unsupported` (kind 4) | reply frame | The kind of the request being replied to, only this item | Sent as the reply when an unrecognized request frame is received, with `is_reply` true and `request_id` the request's request id |
| `KindDataOpen` (kind 5) | first frame of a file-transfer connection | The offer id | Sent by the side that opened the link's current connection as the first frame of a file-transfer connection |
| `KindDataAccept` (kind 6) | answer on a file-transfer connection | Empty | Sent by the side that receives the file-transfer connection when `broker` accepts it |
| `KindData` (kind 7) | data frame | One opaque transfer record | The only frame either side sends on a file-transfer connection after `KindDataAccept` |

`Reject` gains the reasons `refused` and `busy` for a file-transfer connection, which `OpenData` returns as `DataRefused` and `DataBusy`. A file-transfer connection carries no request frame, no state frame and no keepalive frame of its own beyond gRPC's keepalive, and a frame other than `KindData` after `KindDataAccept` closes it.

The advertised address list comes from [config](design-config.md): at most 8 direct items, written `host:port`, followed by at most 4 relay items, written as relay addresses `relay://<host:port>/<rendezvous id>`, each item carrying its kind. An item of an unrecognized kind in a received list is not used for dialing and does not affect the rest of the frame's content or the recognized items in the list. Either side fills this item with its own list and reads the other's; a Broker of an earlier release sends it empty as the dialer and does not read it as the acceptor, so a mix of releases leaves only the acceptor's list told. `link` hands a received list to `pairing` unchanged; whether it is adopted is `pairing`'s decision, and a refused list affects neither the frame's other content nor the link (`REQ-broker-pairing-049`).

The first frame on the stream is sent by the side that initiates the connection and is `Hello`, the pairing handshake's `PairRequest`, or `KindDataOpen`. The side accepting the connection sends no frame before verifying the other side. After accepting, it closes the connection after a deadline for not reading the first frame. Connections simultaneously in the unauthenticated state follow source quotas ([ADR-unauthenticated-connection-limits](../../adr/adr-unauthenticated-connection-limits.md)): the source of a TCP connection is the network prefix of the other side's address, a /32 for IPv4 and the /64 for IPv6, an IPv4-mapped IPv6 address handled as IPv4, the IPv6 zone removed, and connections whose address has no IP address gathered into one source; the source of a relayed connection is its whole remote address, `relay://<host:port>#<dialer tag>` for a connection the relay client accepted (the relay's canonical `host:port` and the dialer tag the relay gave that dial), so one source per relay and dialer tag, separate from every TCP source, every other relay and every other tag; a relayed remote address without `#<dialer tag>` is a source of its own, and the relay of a relayed source is the part before `#`. When one source exceeds its per-source cap, that source's earliest-established connection is closed; when the connections of one relay, all its tags together, exceed the per-relay cap, the earliest-established connection of that relay's tag with the most connections is closed, and on a tie the tag whose earliest connection is oldest; when all sources combined exceed the global cap, the earliest-established connection of the source with the most connections is closed, and on a tie the source whose earliest connection is oldest. The three checks run in that order when a connection arrives, each on the counts the previous one left, and each closes at most one connection. The protocol version in `Hello` is an integer, and a link is established only when the two versions are equal; otherwise it replies `Reject` and closes. The pairing handshake uses the same version: `PairConn.ProtocolVersion` returns the version this link actually uses (including a test-injected override), and `pairing` writes it into `PairRequest` and compares it at the acceptor, see [pairing](design-pairing.md). An additive-only change does not change the protocol version: adding a frame type, adding a field to an existing frame, and adding an address kind; an unrecognized state frame is dropped, an unrecognized request frame is answered with an "unsupported" reply, and unrecognized fields are ignored. Only a change that alters the meaning of an existing frame or field raises the protocol version. The frame type's number space is divided by package.

`from_acceptor` in an opening `Hello`, `from_acceptor` in `Reject`, the `Reject` reason duplicate and the dialer's list in `Hello`, `PeerInfo` and `PairConfirm` add fields and an enum value and change the meaning of no existing field, so the link protocol version stays 2. A `Hello` without `from_acceptor` reads as sent by the dialer, which every Broker of an earlier release is when it opens a connection; a role-mismatch `Reject` without it reads as sent by the dialer. A Broker of an earlier release that is the dialer answers its acceptor's opening `Hello` with role mismatch, which ends that acceptor's startup dial without a failure, and never sends or receives the duplicate reason, because it never holds two connections opened by different sides. A Broker of an earlier release that holds itself the acceptor does not check the opener's role, so it accepts the opening `Hello` of a Broker of this release that also holds itself the acceptor.

The first-frame deadline is 10 seconds, counted from the TCP accept, or from `AcceptRelayed` for a relayed connection. The per-source cap is 8, the per-relay cap 16 and the global cap 64, fixed values that are not configuration keys, relayed and TCP connections counted together toward the global cap. A connection whose TLS handshake completes and whose certificate fingerprint is in this side's peer table moves into the known-peer pool and is not counted toward these three caps; each fingerprint's known-peer pool has at most 2 connections, direct and relayed counted together, and beyond that the fingerprint's earliest-established connection is closed. The bytes read from a connection before authentication (including the TLS handshake, HTTP/2 preface and frames) are capped at 64 KiB, closed on exceeding; the HTTP/2 header list is capped at 16 KiB. The unauthenticated range runs from the accept until the first `Hello` verifies, or until the first `PairRequest` is handed to `pairing` and the handshake succeeds; a connection during the pairing handshake still counts toward its pool's cap: a connection whose fingerprint is not in the peer table counts toward the unknown-source pool's per-source, per-relay and global caps, and a connection whose fingerprint is already in the peer table counts toward that fingerprint's known-peer pool cap. Each connection carries only one `Connect` stream, and a second stream on the same connection ends with an error. A file-transfer connection counts toward these caps and its fingerprint's known-peer pool like any connection until `KindDataAccept` is sent, and then leaves them; established file-transfer connections count only toward their own cap of 8 per peer, a fixed value, beyond which `KindDataOpen` is answered `Reject` with reason `busy`. After `Reject` is sent, the connection is kept for at most 1 second more. After authentication the cap on one sent or received message is `MaxMessageSize`, that is 4 MiB. Evicting an over-limit connection, closing a connection for exceeding the known-peer pool cap, and reading over budget before authentication each write one run log at Debug level `link: closed an unauthenticated connection`, with field `source` the source and `cause` the close reason (`source_limit`, `relay_limit`, `global_limit`, `known_peer_limit` or `byte_budget`); for a relayed connection `source` carries its dialer tag; an expired first-frame deadline does not write this log.

## Dependencies

`link` references `pairing` to get the local identity certificate, to query the peers in the peer table, this side's role and candidate addresses, to submit the other side's self-reported alias, the advertised address list it told and the address of a connection this side opened, and to hand it a connection whose first frame is `PairRequest` for the handshake; it references `config` to read the listen address, this side's advertised address list, the dial deadline and the various intervals; it references `relayaddr` to split a relay address into the relay's `host:port` and the rendezvous id and to check a presented fingerprint against a rendezvous id; and it references `relayclient` only for its error type and its close error type, to tell which relay refusals and closes the peer's status detail reports. It dials through `netdial` for its direct TCP connection to another Broker; a relay connection is dialed by `relayclient`. The relay client itself is reached through `RelayDialer`, injected by `broker`. It references neither `topic`, `directory` nor `broker`; those packages register frame types on top of it, matching the module dependency graph's direction. It references `relayclient` also for `relayclient.Purpose`, the label a relayed connection carries. `relayclient` references neither `link` nor `pairing`.

## UML Diagrams

A link's state belongs to "the link with a peer", not to a connection, and the states it can take are decided by this side's role in the pair. The diagram below is the state change when this side is the [dialer](../../glossary.md). One round of dialing tries the direct candidate addresses and then the relay candidate addresses in turn, except that within `link.reconnect_grace` after the link went down it tries the address of the last link first and that a round of the window that began at `Start` tries only the addresses that pass the startup test at that round, and enters handshaking as soon as one attempt establishes TLS with the expected fingerprint checked inside the handshake. A round waits for one of the 4 round slots before its first attempt and stays in dialing while it waits. Moving a relayed link to a direct connection keeps the link established: the replacement is a pair of notifications, not a pass through backoff. An inbound connection from the peer moves a record that holds no installed connection to handshaking from any state, rejected and stopped included; a failed or closed answer returns the record to the state it had. The dial loop of a record that gained a connection that way ends, and the next teardown starts a new one.

```mermaid
stateDiagram-v2
    [*] --> Dialing: Broker starts, or Track; a redial window begins
    [*] --> Handshaking: pairing handshake succeeds
    Dialing --> Handshaking: TLS established directly or through a relay, fingerprint checked in the handshake
    Dialing --> Backoff: every attempt failed, or no candidate passed the startup test; the window is open
    Dialing --> Stopped: the round ended without a link after the window ended, or the window ended while waiting for a slot
    Dialing --> Handshaking: the peer connects in
    Handshaking --> Established: Hello exchange complete
    Handshaking --> Backoff: version incompatible, role mismatch, duplicate or connection interrupted; the window is open
    Handshaking --> Stopped: the same failures after the window ended
    Handshaking --> Rejected: received Reject, reason not a peer
    Handshaking --> Dialing: a failed or closed inbound answer returns to dialing
    Handshaking --> Backoff: a failed or closed inbound answer returns to backoff
    Handshaking --> Stopped: a failed or closed inbound answer returns to stopped
    Handshaking --> Rejected: a failed or closed inbound answer returns to rejected
    Established --> Established: a connection the one-link rule keeps replaces the current one
    Established --> Backoff: stream interrupted, keepalive timeout or send queue full; a new window begins
    Backoff --> Dialing: interval expired, Kick or KickRelay
    Backoff --> Stopped: the redial window ended
    Backoff --> Handshaking: the peer connects in
    Stopped --> Dialing: Redial, Track, or KickRelay for a relay among its candidates; a new window begins
    Stopped --> Handshaking: the peer connects in
    Rejected --> Dialing: Redial or Track; a new window begins
    Rejected --> Handshaking: the peer connects in
```

A record enters stopped at the end of its redial window, or, when a round is in progress then, when that round ends without a link; no round starts at or after the window's end. A stopped record ignores `Kick`.

The diagram below is the state change when this side is the [acceptor](../../glossary.md). The acceptor dials only in its startup dial and on `Redial`, 3 rounds each time, and has no rejected or stopped state; when the link is not established and no round is due it stays waiting for the other side, which may connect in directly or through a relay.

```mermaid
stateDiagram-v2
    [*] --> Dialing: Broker starts, startup round 1 of 3
    [*] --> Waiting: Track
    [*] --> Handshaking: pairing handshake succeeds
    Dialing --> Handshaking: TLS established, fingerprint checked in the handshake
    Dialing --> Backoff: the round failed or no candidate passed the startup test, rounds remain
    Dialing --> Waiting: the last round failed
    Backoff --> Dialing: the next round is due
    Dialing --> Handshaking: the peer connects in
    Backoff --> Handshaking: the peer connects in
    Waiting --> Handshaking: the peer connects in
    Waiting --> Dialing: Redial
    Handshaking --> Established: Hello exchange complete
    Handshaking --> Backoff: version incompatible, both acceptors, duplicate or connection interrupted, rounds remain
    Handshaking --> Waiting: the same failures with no round left, or role mismatch from a dialer of an earlier release
    Handshaking --> Dialing: a failed or closed inbound answer returns to dialing
    Handshaking --> Backoff: a failed or closed inbound answer returns to backoff
    Handshaking --> Waiting: a failed or closed inbound answer returns to waiting
    Established --> Established: a connection the one-link rule keeps replaces the current one
    Established --> Waiting: stream interrupted, keepalive timeout or send queue full
```

Both diagrams omit `Drop`: calling it in any state closes the connection and deletes this link record. After the pairing handshake succeeds, the connection carrying the handshake enters handshaking directly; when the same pair of Brokers pairs again, the existing link record is rebuilt by the new roles, see "A New Connection from the Same Peer".

The diagram below is one attempt at a relay candidate during a dialer's round. The relay client asks the relay to dial the Broker registered under the rendezvous id and, once the target has accepted the dial notification, opens its data connection; `link` then runs its own TLS handshake over that connection and checks the presented certificate before presenting its own. The relay sees only the outer connection and the bytes of the inner TLS session.

```mermaid
sequenceDiagram
    participant L as link (dialer)
    participant C as relayclient
    participant R as Relay
    participant A as Peer Broker
    L->>C: Usable(relay)
    C-->>L: true
    L->>C: Dial(relay, rendezvous id)
    C->>R: POST /v2/dials, rendezvous id
    R-->>A: dial notification on A's registration stream
    A->>R: accept, then its data connection
    R-->>C: 200 with the relay token
    C->>R: data connection, WebSocket upgrade with the token
    R-->>C: 101 once both data connections are spliced
    C-->>L: net.Conn through the relay
    L->>A: inner TLS 1.3 ClientHello
    A-->>L: server certificate
    L->>L: fingerprint equals the peer's, else abort before sending a certificate
    L->>A: client certificate, then Hello
    A-->>L: Hello
```

## Core Data Structures

One link record per peer, existing only in memory: the other side's fingerprint, this side's role, the current state, the current stream, whether it runs directly or through which relay and which side opened it, the salt, the ordered send queue, the time of the next dial, the end of the current reconnect grace period, the end of the current redial window and whether its rounds apply the startup test, an acceptor's rounds left and their due times, the time the record stopped, the candidate addresses not yet tried in this round of dialing, the wait table of unanswered requests, the latest failure reason, the outcome of the latest attempt through a relay, the time of the next direct probe and whether a replacement is in progress.

### State at a Glance

| State | What it means | What is happening (link) | Mental image |
|---|---|---|---|
| Dialing | This side is the dialer within its redial window, or the acceptor in a round of its startup dial or of `Redial`, waiting for a round slot or connecting the other side's candidate addresses in order | Within `link.reconnect_grace` after the link went down, try the address of the last link first; in a round of the window that began at `Start` or of an acceptor's startup dial, try only the addresses that pass the startup test; try each direct address with TCP and TLS, then each usable relay address through the relay client, checking the expected fingerprint inside every TLS handshake | Dialing the numbers in the address book, then asking the switchboard to put the call through |
| Waiting | This side is the acceptor, the link is not established and no round of the startup dial or of `Redial` is due | None; the listening port and the relay client's accepted connections are admitted as usual | Sitting by the phone waiting for the call |
| Handshaking | The connection is up, confirming identity and version | Check the role, exchange `Hello` | Each caller saying its name first after the call connects |
| Established | The link is usable | Send and receive frames, keepalive on a timer; when relayed and this side opened the connection, probe the direct addresses at `link.direct_probe_interval`; a second connection with the peer is kept or closed by the one-link rule | On the call, and when it was put through the switchboard, trying the direct number now and then |
| Backoff | The last round failed or the link was interrupted, and another round is due: a dialer within its redial window, or an acceptor with rounds left | Timing; `Kick` ends a dialer's wait early, `KickRelay` ends the wait of a dialer whose candidates use that relay | Calling again a little while after hanging up |
| Rejected | This side is the dialer, the other side no longer regards this side as a peer | No more dialing, recording the reason to show when listing Brokers; an inbound connection from the peer is admitted and ends the state; `Redial` and `Track` begin a new window | The other side says it does not know the caller, so the calls stop, but a call from it is still answered |
| Stopped | This side is the dialer and its redial window ended without a link | No dialing; an inbound connection from the peer is admitted; `Redial`, `Track` and `KickRelay` for a relay among its candidates begin a new window | Hanging up for good, but still answering if the other side calls |

## Core Algorithms and Flows

### Worked Example

Broker B sits behind NAT, its listen address configured empty, and has paired using A's address and a pairing key A generated, so B is A's dialer and A is B's acceptor. A's advertised address list is `203.0.113.5:17443` and `10.0.0.5:17443`, the latter being A's intranet address added with `broker.advertise_extra`; B's peer table has exactly these two as A's candidate addresses, and the last connected was `203.0.113.5:17443`. B's local network happens to be `10.0.0.0/24` too, and on its `10.0.0.5` runs another Broker C. A restarts, its address unchanged before and after.

| Step | Event | A's link state to B | B's link state to A |
|---|---|---|---|
| 1 | A's process exits | none | established |
| 2 | B's stream is interrupted | none | backoff, first wait an offset below half of `link.reconnect_min`; the grace period of `link.reconnect_grace` begins |
| 3 | The offset expires, B first tries the last connected `203.0.113.5:17443`, A has not started and the connection is refused; then tries `10.0.0.5:17443` on its own subnet, connects to C, C presents a certificate whose fingerprint is not A's, and B aborts the TLS handshake before presenting its own certificate | none | backoff, interval `link.reconnect_min` (1 second) plus an offset, within the grace period |
| 4 | A starts, loads the peer table, this side is B's acceptor; the startup test leaves no candidate of B | backoff | backoff |
| 5 | The interval expires, B first tries `203.0.113.5:17443`, A presents a certificate with A's fingerprint, B presents its own and TLS completes; B sends `Hello`, A checks that B's fingerprint is in the peer table and that this side is its acceptor | handshaking | handshaking |
| 6 | A replies `Hello` with this side's advertised address list; the salt is B's nonce concatenated with A's nonce | established, salt `s2` | established, salt `s2` |
| 7 | B hands A's list to `pairing` and records this connection's `203.0.113.5:17443`; `link` notifies subscribers the link is established, and `topic` and `directory` begin exchanging | established | established |

B's list is empty, so A holds no address of B and its startup dial has nothing to try; A never initiates a connection to B. At step 3 C receives neither B's certificate nor any frame: the same private address points to another Broker in B's network and does not make B connect to the wrong party or reveal itself to it. The list A gives in `Hello` is the same as before, so B's candidate addresses are unchanged. The salt `s2` differs from before the restart, and every digest exchanged before the restart is void.

### Worked Example: a Relayed Link and Its Return to Direct

Broker A listens on `198.51.100.7:17443` and is set to register at relay `relay.example.net:17444`, so its advertised address list is `198.51.100.7:17443` and `relay://relay.example.net:17444/<A's rendezvous id>`. B is A's dialer, holds a relay API key for that relay, and has both items as A's candidate addresses from the observed `peer` source. `link.direct_probe_interval` is `5m`. A firewall between the two hosts drops B's connections to `198.51.100.7:17443`.

| Step | Event | B's link record for A |
|---|---|---|
| 1 | The direct link goes down; B enters backoff for an offset below half of `link.reconnect_min` | backoff; `Via` empty |
| 2 | The offset expires; B first tries `198.51.100.7:17443`, the address of the last link, which times out after `link.dial_timeout` | dialing |
| 3 | `Relays.Usable("relay.example.net:17444")` is true; `Relays.Dial` returns a connection the relay joined to A; B's inner TLS handshake receives A's certificate, the fingerprint is A's, B presents its own certificate, `Hello` is exchanged; B hands A's list to `pairing` and records `relay://relay.example.net:17444/<id>` as the last connected address | established, `Via` `relay.example.net:17444`, `LastRelayFailure` none; next probe in 5 minutes |
| 4 | Subscribers receive `onUp` | established through the relay |
| 5 | The firewall rule is removed; 5 minutes after step 3 the probe dials `198.51.100.7:17443`, A presents A's fingerprint, the TLS handshake and `Hello` complete on the new connection, and A, as acceptor, adopts the newer connection and closes the relayed one | replacement in progress |
| 6 | B installs the direct connection and closes the relayed one; subscribers receive `onDown` for the relayed connection and then `onUp` with the new salt | established, `Via` empty; no further probe |

The probe at step 5 changes nothing when it fails: the link stays relayed, no failure reason or detail changes, and the next probe follows one interval later. Had the relay joined B's dial at step 3 to a Broker C, B's handshake would have stopped when C's certificate arrived, `LastRelayFailure` would read "wrong endpoint at `relay.example.net:17444`", and the round would have ended in backoff like any failed round.

Had the relayed link of step 4 gone down instead, B's next round within `link.reconnect_grace` would have tried `relay://relay.example.net:17444/<id>` first and would not wait on `198.51.100.7:17443` before it (`REQ-relay-014`).

### Worked Example: the Acceptor Comes Back After the Dialer Stopped

Broker B is a long-running Broker registered at relay R; Broker E keeps its data in a persistence directory, holds no listen address, holds a relay API key for R and registers there. B paired with E's relay address `relay://R/<E's id>`, so B is E's dialer; E's peer table holds B's relay address `relay://R/<B's id>` from the list B told in `PairConfirm` and `Hello`. `link.redial_for` is `10m`. B's fingerprint is smaller than E's.

| Step | Event | B's link record for E | E's link record for B |
|---|---|---|---|
| 1 | E's session ends; the relayed link goes down | backoff, redial window until 10 minutes later | none |
| 2 | Rounds through R fail with target not registered for 10 minutes; at the window's end the record stops; B writes the run log `link: stopped redialing` | stopped | none |
| 3 | A day later E starts from its directory; at `Start` B's candidate `relay://R/<B's id>` passes the startup test, its relay being usable | stopped | dialing, startup round 1 of 3 |
| 4 | E's attempt through R reaches B, B's certificate carries B's fingerprint; E sends `Hello` with `from_acceptor` true and its own list | handshaking | handshaking |
| 5 | B is E's dialer and the `Hello` says the opener is the acceptor, so B answers `Hello` with its list and installs the connection; B's record leaves stopped | established, opened by E | established, opened here |
| 6 | The link goes down again while both run | backoff, new redial window | waiting |

At step 5 B accepts what step 2 would have refused before this design: a connection opened by its acceptor. At step 6 only B redials, as for any link, whoever opened the connection that went down. Had B dialed E at the same moment as step 3, both sides would have held two connections, one opened by each, and both end with one of them: the one B opened when both complete their `Hello` exchange, since B's fingerprint is smaller, the other closed with `Reject` reason duplicate or, when its `Hello` reply arrives after the other was installed, by its opener without installing it; and the one E opened when B's own connection had not finished its TLS handshake by the time E's was installed on B, B then closing its own without sending `Hello`.

### Handling an Inbound Connection

A TCP connection from the listener and a relayed connection from `AcceptRelayed` enter the same path, with the source taken as described in the External Interface Contract. The TLS handshake stage accepts any peer certificate, and immediately after the handshake completes it takes the peer certificate's fingerprint. A connection whose fingerprint is in this side's peer table moves into the known-peer pool and is not pushed out by an unknown-source connection before the first-frame verification; a connection whose fingerprint is not in the peer table stays in the unknown-source pool, subject to the per-source, per-relay and global caps. It then reads the first frame:

- The first frame is `PairRequest`: hand the connection to `pairing` for the handshake, whether or not the fingerprint is already in the peer table. After the handshake succeeds the initiator then sends `Hello` on the same connection; `pairing` commits this side's acceptor role when it receives that `Hello`, and the connection then becomes a link.
- The first frame is `Hello` and the fingerprint is in the peer table: the opener's role is the pair's acceptor when `from_acceptor` is true and the dialer otherwise. When it differs from this side's role, whatever the state of this side's record, rejected and stopped included, check the version, then the one-link rule of "A New Connection from the Same Peer": when an installed connection with the peer was opened by this side and the rule keeps it, reply `Reject` with reason "duplicate" and close; otherwise reply `Hello` and the link is established on this connection, which ends a rejected or stopped state.
- The first frame is `Hello`, the fingerprint is in the peer table and the opener claims this side's own role: reply `Reject` with reason "role mismatch", with `from_acceptor` true when this side is the acceptor, and close, recording it in the run log.
- The first frame is `Hello` but the fingerprint is not in the peer table: reply `Reject` with reason "not a peer" and close, writing audit `connection_rejected` with `Peer` carrying only the fingerprint, merged by source (`REQ-broker-pairing-015`, `REQ-broker-pairing-022`, `REQ-broker-config-069`).
- The first frame is neither `Hello` nor `PairRequest`: when the fingerprint is not in the peer table, reply `Reject` with reason "not a peer" and close, writing audit `connection_rejected`, likewise merged by source; when the fingerprint is in the peer table, close directly.

Before reading and verifying the first frame, this side sends nothing on the stream, so information such as the other side's self-reported alias or this side's advertised address list is not handed to an unverified connection. The relay API key the other Broker used at the relay plays no part in admitting the connection (`REQ-relay-005`). An established link records `Via` from the connection's remote address: empty for TCP, the relay's `host:port` for a relayed connection, without the dialer tag of an accepted one.

### Dialing and Re-Establishing

For a peer on which this side is the dialer, this side dials while the link is not established and its redial window is open; an acceptor's rounds, in its startup dial and on `Redial`, try addresses in the same order. Before its first attempt a round takes one of the 4 round slots of "Round Slots". Each round takes that peer's candidate addresses from `pairing`, keeping only the address items this version recognizes, splits them by kind, and tries them one by one in the following order, the round ending as soon as one attempt completes the TLS handshake with the peer's fingerprint:

1. The direct addresses: the last connected address when it is direct, then addresses whose host is an IP address in the same subnet as one of this host's interface addresses, then the remaining direct addresses in the order `pairing` gives.
2. The relay addresses: the last connected address when it is a relay address, then the remaining relay addresses in the order `pairing` gives. A relay address is skipped without any connection when `Options.Relays` is nil or `Relays.Usable` reports false for its relay: this Broker holds no relay API key for it, or has stopped using it (`REQ-relay-014`, `REQ-relay-034`, `REQ-relay-053`, `REQ-relay-056`).

For `link.reconnect_grace` after the link went down, a round first tries the address over which the link was last established, direct or relay, while it is still a candidate and, for a relay address, `Usable` reports true; the round then continues in the order above without trying that address again (`REQ-relay-014`). A relayed link whose direct path drops packets therefore comes back through its relay without first waiting out `link.dial_timeout` on each direct address.

Each direct attempt's TCP connection and TLS handshake are bounded by `link.dial_timeout`. Each relay attempt is bounded by the relay client while it reaches the relay and waits for the join ([relayclient](design-relayclient.md)), and its inner TLS handshake by `link.dial_timeout`. The TLS client of every attempt carries the expectation that the leaf certificate's fingerprint equals the peer's; the check runs in the client's connection verification, which in TLS 1.3 runs after the server's certificate is read and before the client sends its own, so an endpoint that fails it receives no certificate and no frame from this side. A unit test in this package asserts that the server side sees no client certificate when the check fails, so a change of the TLS library cannot reverse this order unnoticed. An attempt that cannot connect, times out, fails the check, or fails at the relay is abandoned and the next tried ([ADR-advertised-address](../../adr/adr-advertised-address.md)). When one attempt passes, the round ends and `Hello` is exchanged on the same connection; when the `Hello` exchange fails, the record moves by the failure reason and its role: a dialer's to backoff, stopped or rejected, an acceptor's to backoff while rounds of its startup dial or of `Redial` remain and otherwise to waiting, as the state diagrams and "The Startup Dial" give.

Each relay attempt of a round, a dialer's or an acceptor's, sets `LastRelayFailure` to its own outcome, so the record always reflects the latest attempt through a relay: an endpoint that fails the check sets `RelayFailWrongEndpoint`; a relay client error whose reason is that the target is not registered there sets `RelayFailTargetNotRegistered`; one whose reason is that this side's relay user exceeded a limit sets `RelayFailUserLimit` with the Broker's name for the limit, the error's `LimitName()`, and the limit's value; one whose reason is that the relay is full sets `RelayFailRelayFull`; one whose reason is that this side's relay user's traffic quota is used up sets `RelayFailQuotaExhausted` with the quota's reset time; one whose reason is that the relay cannot join the connection sets `RelayFailCannotJoin`; every other outcome sets `RelayFailNone`. A `RelayFailUserLimit` or `RelayFailQuotaExhausted` outcome also carries the relay client error's `DialWaitUntil`, the end of the dial wait the refusal started or the held dial ran into, zero when it carries none. A skipped relay address is not an attempt and changes nothing. Establishing the link resets it to `RelayFailNone`. When the relay closes with close code 4003, its traffic quota being used up, the data connection of an established relayed link this side opened, the record's `LastRelayFailure` becomes `RelayFailQuotaExhausted` for that relay, with no reset time. A relayed connection the relay closes with 4003 while a direct probe is replacing it is not recorded this way; the replacement's own outcome decides the record. A relay's refusal does not change the round's backoff, and the round still ends in backoff when every attempt fails (`REQ-relay-037`, `REQ-relay-052`); a wait the relay states is enforced by the relay client, whose `Dial` fails without connecting while the wait runs.

When every attempt in a round fails, or after the link is interrupted, it enters backoff. After an interruption the first wait is only an offset drawn uniformly from `[0, link.reconnect_min/2)`. For `link.reconnect_grace` after the interruption, read at the interruption, every later interval is `link.reconnect_min`; before the first link since startup and after that period, the interval starts at `link.reconnect_min` and doubles each time up to `link.reconnect_max`. Each wait is the interval plus an offset drawn uniformly from `[0, interval/2)`, so dialers that lose their links together do not redial in step. After the link is established the interval resets. `KickRelay` ends the backoff of the matching records after its own offset. Within the grace period, a link whose path returns is re-established once the round in progress has finished its remaining addresses, each bounded by `link.dial_timeout`, and the next round, after a wait below 1.5 times `link.reconnect_min`, has reached the returned address. Outside the grace period, a link whose path returns is re-established within one longest wait, 1.5 times `link.reconnect_max`, plus one round; when the acceptor must also register again at a relay, its own registration wait of up to the same length comes first, so the bound is 3 times `link.reconnect_max` plus one round (3 minutes and one round at the default). This connection's address, direct or relay, is handed to `pairing` to record as the last connected address once `Hello` succeeds, before the link is installed and `onUp` is delivered. Retrying continues without user action within a redial window of `link.redial_for`, read when the window begins: at the interruption of the link, at `Track` when it replaces a peer whose link is established, at `Start`, at any other `Track`, when a pairing commits without an established link, at `Redial`, and when `KickRelay` names a relay among the candidates of a stopped record. Replacing a peer whose link is established is a link loss: only a window that begins at the interruption of the link or at such a `Track` has the reconnect grace period; a window that begins at `Start`, at any other `Track`, at a pairing commit, at `Redial` or by `KickRelay` has none: its first round starts at once, or after the offset `KickRelay` draws, and its waits start at `link.reconnect_min` and double up to `link.reconnect_max`, as before the first link since startup. No round starts at or after the window's end; the record enters stopped at the window's end, or, when a round is in progress then, when that round ends without a link. Retrying also stops on a `Reject` with reason "not a peer" (`REQ-broker-pairing-035`) and when `Drop` deletes the record, whether the peer was unpaired or removed as an ephemeral peer (`REQ-broker-pairing-067`), the dial loop of a dropped record ending without a further round. A record that stops writes one run log at Info, `link: stopped redialing`, with `peer`, the peer's alias, and `redial_for`, and posts no `FailureReport` of its own. `Kick` ends the backoff immediately; a `Kick` that arrives while a round is in progress is kept, and when that round fails the wait after it ends at once; establishing the link discards a kept `Kick`; `Kick` neither leaves stopped nor extends a window. `link.reconnect_min` and `link.reconnect_max` are read at the start of each round, and modifying `link.reconnect_min` or `link.reconnect_max` takes effect on the next round; a change of `link.redial_for` applies to windows that begin after it. After receiving a `Reject` with reason "not a peer" it enters the rejected state, no longer dials and writes audit `rejected_by_peer` (`REQ-broker-pairing-035`); with reason "role mismatch" or protocol version incompatible it enters backoff, records the reason to show when listing Brokers and reports it through `OnFailure`; with reason "duplicate" it records no failure and posts no report, and the wait after it is the next wait of the window, so a connection the peer opened and the one-link rule kept, installed meanwhile, ends the loop. When both sides regard themselves as the dialer, "role mismatch" persists until the window ends, and the result of listing Brokers hints that pairing again is needed ([ADR-initiator-redials](../../adr/adr-initiator-redials.md)). After a restart, `Start` runs the startup dial of "The Startup Dial" for every peer, whichever this side's role, and the connections of peers that dial in are accepted as they arrive (`REQ-broker-pairing-019`).

After every round that ends in backoff, rejected or stopped, including the `Hello` exchange of a pairing dial, after every failed round of an acceptor that "The Startup Dial" says posts one, the last of its rounds that leaves it waiting included, and after refusing an incoming `Hello` for an incompatible link protocol version on a peer with a link record, `link` posts a `FailureReport` carrying the record's `LastFailure` and `LastRelayFailure` as they stand after the round. `NotRegisteredOnly` is true only when every attempt of the round failed, at least one relay was tried, every relay attempt failed because the target is not registered there, the record has an interruption time, and for each relay tried this Broker's own registration at that relay had begun before the interruption; this Broker's own uninterrupted registration shows that the relay has not restarted since (`REQ-relay-068`). The interruption time is the time the dialer recorded when the link went down, zero before the first interruption since startup and cleared when a link is established. A round abandoned because its loop was canceled, its record was dropped or replaced, or a connection was installed meanwhile, a failed direct probe and an inbound connection refused for role mismatch post no report. `KickRelay` lets the relay client restart the matching dials when its registration at a relay is established again (`REQ-broker-pairing-063`), and lets a stopped dialer begin a new window when a relay among its candidates becomes usable (`REQ-broker-pairing-092`); `broker` calls it from the relay client's `OnRegistered`, and for each relay entry that a change of the relay entries adds or whose address or relay API key it changes, after `Relays.Reconfigure` has applied it. Between a relay's restart and this Broker's relay client noticing that its own registration stream there ended, `Relays.RegisteredSince` still reports the registration from before the restart. The client notices the loss when no event arrives on that stream for three heartbeat intervals (the relay sets the interval, between 5 and 60 seconds), or when a keepalive returns `registration_not_found`, whichever comes first; `link.keepalive_*` does not apply to relay registrations. A round in that window can therefore be classified `NotRegisteredOnly` although the relay restarted and the target is still running. This is a known limitation with that bound; the scenarios that assert the classification do not run inside the window.

A dialer's record whose dial loop is not running when its installed connection ends, because the connection was opened by the peer or installed while the loop had ended, starts its loop at that teardown, with the waits of an interruption and a new redial window. An acceptor that loses its installed connection, whichever side opened it, returns to waiting: an installed connection ends the rounds of its startup dial or of `Redial` that remained, and after a disconnect the dialer redials. Who redials after a disconnect follows the role alone, whichever side opened the connection that ended.

### The Startup Dial

At `Start` every peer gets a link record and is dialed whichever this side's role, each round trying only the candidate addresses that pass the startup test at that round (`REQ-broker-pairing-085`, `REQ-broker-pairing-086`). The test is applied when the round starts, to the interface networks enumerated and the `Relays.Usable` answers of that moment, so an address that fails at one round, because a network interface, a VPN or a relay entry is not up yet, is tried at a later round once it passes. A candidate address passes when one of the following holds; the list is exhaustive:

- It is a relay address whose relay `Relays.Usable` reports usable: this Broker holds a relay API key for it and has not stopped using it.
- It is a direct address whose host is a domain name, not resolved for the test. A name other than `localhost`, a single-label name or a name under `.localhost`, `.local` or `.home.arpa`, compared without letter case and with one trailing dot removed, names one host from every network, by the rule by which [pairing](design-pairing.md) decides so (`REQ-broker-pairing-065`); a name of those kinds names this host or a host on its local network, as `localhost`, this host's own name and a multicast DNS name under `.local` do.
- It is a direct address whose host is a globally routable IP address: after an IPv4-mapped IPv6 address is unmapped, not unspecified, loopback, link-local, multicast, private (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), unique-local (`fc00::/7`) or in `100.64.0.0/10`, by the same rule of pairing.
- It is a direct address whose host is an IP address, after an IPv4-mapped IPv6 address is unmapped, that is a loopback address or lies inside the network of an address on one of this host's interfaces other than loopback, the interface networks being those the first step of the direct order in "Dialing and Re-Establishing" uses.
- It is an address recorded with the relationship, one of the `relationship` addresses `pairing` gives with the candidates: the address this side dialed at pairing (source `pairing`) or an item of the `recorded` list, which is the list the other side told at pairing or the list of the card the peer was added from, direct or relay; a relay address among them is still skipped when its relay is not usable. They are kept in `peers.json` in the data directory, so a state directory that is new or was lost keeps them.
- It is the last connected address, the address over which this side last opened a link with the peer that `pairing` gives with the candidates, direct or relay; a relay address among them is still skipped when its relay is not usable. It is kept in the state directory, so a state directory that is new or was lost holds none.

What fails the test is a relay address at a relay this Broker cannot use, and a direct address whose host is an IP address that is neither globally routable, a loopback address, on this host's networks, recorded with the relationship nor the last connected address: a private, shared or link-local address of another network that the peer told after it was recorded or that its card in the directory carries. The candidate addresses are those `pairing` gives for the peer, from every source, whichever this side's role: for an acceptor added from a card, the card's list recorded with the relationship is among them, so its startup dial has an address of its dialer even with a new state directory. A round tries the addresses that pass in the order of "Dialing and Re-Establishing", with its per-attempt deadlines and identity check; a round in which none passes makes no attempt, takes no round slot and ends as a failed round.

On a dialer the startup dial is the redial window that begins at `Start`: its rounds and waits are those of "Dialing and Re-Establishing" before the first link since startup, every round of that window applies the test, and when the window ends without a link the record stops as any window's does. A window that begins later, after a link loss, at `Track`, on `Redial` or by `KickRelay`, does not apply the test.

On an acceptor the startup dial is at most 3 rounds per peer: the first due at `Start` plus an offset drawn uniformly from `[0, link.reconnect_min/2)`, the second 30 seconds after `Start` and the third 2 minutes after `Start`, each of those two plus an offset drawn uniformly from `[0, 15s)` (`REQ-broker-pairing-087`, `REQ-broker-pairing-094`). A round's due time does not move: a failed or refused round waits for the next due time, and after the third the record waits and dials no more. Spreading the rounds over 2 minutes lets a later round succeed when the first meets a network or relay registration that is not up yet, or a stale connection the dialer still holds, which the one-link rule may keep for at most `link.keepalive_interval` plus `link.keepalive_timeout`, 25 seconds at the defaults ("A New Connection from the Same Peer"). A round that ends in "not a peer" leaves the acceptor waiting with no further round; one that ends in a role mismatch from a dialer of an earlier release, a `Reject` without `from_acceptor`, ends the startup dial for that peer without recording a failure, since the roles agree and that peer redials as before. Each other failed round of an acceptor posts a `FailureReport` as a dialer's round does, so the peer's reachability reason names why the link is not established. `KickRelay` does not touch an acceptor's rounds.

An ephemeral peer is never dialed at startup: it is kept only in memory, so no record of it exists when the Broker starts (`REQ-broker-pairing-066`).

### Round Slots

At most 4 rounds of this Broker run at once, across all peers and whatever began them: a dialer's redial window, an acceptor's startup dial, or `Redial` (`REQ-broker-pairing-088`). A round has at most one attempt in flight, so this also bounds the dial attempts in flight. A round takes one of 4 slots before its first attempt and holds it until it ends in an installed connection or in failure, not for the life of the link it established; a round with no address to try takes none. Rounds waiting for a slot are served in the order they became due. The wait for a slot counts against a dialer's redial window: when the window ends while its round waits, the round is abandoned and the record stops. A waiting round is also abandoned when a connection with the peer is installed meanwhile, when its record is dropped or rebuilt, and when the `Link` closes. Pairing dials, the direct probe and file-transfer connections take no slot.

### Redial

`Redial` is the dial a user asks for through the peer form of `peers broker connect` and of `connect_broker` (`REQ-broker-pairing-082`). For a peer on which this side is the dialer and the link is not established, it ends any wait, begins a new redial window of `link.redial_for` from that moment, clears the stopped or rejected state, and starts a round at once over every candidate address, the startup test not applied (`REQ-broker-pairing-093`). When it returns, the record is dialing, so a failure recorded before the call is not read as the outcome of the new round. For a peer on which this side is the acceptor and the link is not established, it runs 3 rounds over every candidate address, the startup test not applied, due at the call, 30 seconds and 2 minutes after it with the offsets of the startup dial, and then returns to waiting. Both take round slots as any round does. When the link is established it returns `ErrEstablished` and changes nothing; when the peer has no candidate address it returns `ErrNoCandidates`, which for an acceptor means the dialer never told a list and no card of it is held. A `Redial` that arrives while an acceptor's rounds or a dialer's window are running restarts them from their first round.

### File-Transfer Connections

A file-transfer connection is a fresh TLS 1.3 and gRPC connection to the same listener, or through the same relay, as a link; it carries one `Connect` stream for one offer. `OpenData` runs on the side that opened the link's current connection, whichever way the file flows, because that side holds the path the connection took; the other side may know no address of it.

1. `OpenData` fails with `ErrNotEstablished` when the link with the peer is not established, and with `ErrNotOpener` when the peer opened the link's current connection, both without dialing. It takes a token from the peer's bucket of file-transfer connection attempts, of capacity 8 refilling one every 10 seconds, and fails with `ErrDataRateLimited` without dialing when there is none, which `broker` maps to `busy`. It waits for any other file-transfer connection handshake to that peer to finish, so that a link reconnect and one data handshake fit the known-peer pool's cap of 2.
2. It makes one attempt over the link's current path only: through the relay in `Via`, with `Relays.Dial` and `relayclient.PurposeFile`, or to the address over which the link was established. It tries no other candidate, so a peer cannot make this Broker walk the candidate addresses it advertised by failing file-transfer connections; when the attempt fails, `OpenData` returns its error, which `broker` maps to `peer_unreachable`, and the path changes only when the link's own dialing changes it. The attempt has the same deadline and the same identity check inside the TLS handshake as a link attempt.
3. When the attempt passes, it sends `KindDataOpen` with the offer id and waits for the answer, bounded by `link.dial_timeout` plus the receiving side's 10-second decision time. `KindDataAccept` returns the connection; `Reject` returns `*DataRefusedError`.

On the receiving side, `serveInbound` keeps the rejection of an unknown fingerprint first, on a link and on a file-transfer connection alike, and records it as `connection_rejected`; a stranger's connection never produces `file_transfer_refused`, whatever connection type or frame it sends, so the file audit windows stay bounded by the paired peers. A `KindDataOpen` from a peer that opened the link's current connection goes to the `HandleDataOpen` handler, or is answered `Reject` with reason `refused` when none is registered; one from a peer when this side opened the link's current connection, or no link with it is established, is answered `Reject` with reason "role mismatch" and audited `file_transfer_refused`. After the handler returns nil, `link` still calls `Relays.AdmitFile` on a relayed connection and then sends `KindDataAccept`; when either fails, or the peer is dropped meanwhile, it closes the connection and hands it to the callback registered with `HandleDataAccepted` with accepted false, so a transfer that reserved it ends as a lost connection and releases the reservation instead of running. The handler decides without writing to the connection: `link` writes `KindDataAccept`, hands the connection to the callback registered with `HandleDataAccepted` with accepted true, and a record is written on the connection only after the answer, so the opener's `OpenData` never reads a record where it expects it. A failure of `AdmitFile` is answered `Reject` with reason `busy`, so a relayed file-transfer connection counts toward the relay client's cap only once it is authenticated and accepted ([relayclient](design-relayclient.md)). The link record is not touched in any of these cases, and the link stays as it was.

A relayed connection carries the connection type the dialer gave the relay. A connection of type `file` whose first frame is not `KindDataOpen`, and one of type `link` whose first frame is `KindDataOpen`, are closed and audited `file_transfer_refused`; a mismatch is recorded only for a known peer, since a stranger's first-frame refusal is the `connection_rejected` above.

File-transfer connections live independently of the link once accepted: a link that goes down leaves them open, and `Drop` and `Close` close them with the link. When a relay attempt of a link dial round fails with `RelayFailUserLimit`, or with the relay client's `CannotJoin`, whatever its cause, because the target cannot be reached as `REQ-file-transfer-042` reads it, `link` closes the newest established file-transfer connection through that relay before the next round; the transfer it carried resumes later over a new file-transfer connection.

### Test Hooks

`dialTLS` dials through `internal/netdial`. A binary built with the `peers_testenv` build tag and `PEERS_TEST_DIAL_PROXY` set sends every dial to the proxy at that unix socket, and a dial whose proxy cannot be reached fails instead of connecting directly. A release build does not contain the hook ([ADR-e2e-faults-through-dial-proxy](../../adr/adr-e2e-faults-through-dial-proxy.md)). A caller can mark a dial with its purpose by passing a context from `netdial.WithPurpose`, naming `relay-request`, `relay-stream` or `relay-data`; a test build sends the purpose to the proxy with the network and the address, so that a proxy rule can apply to one kind of relay connection and leave the others to the same address alone, and a release build ignores it. `dialTLS` marks no purpose.

A binary built with the `peers_testenv` build tag and `PEERS_TEST_LINK_RECORD_FILE` set to a path appends to that file every byte each link and file-transfer TLS connection reads and writes inside its TLS session, both directions, so a test can check what a Broker's peer connection carries in plaintext under its TLS. A path the process cannot open records nothing, and a release build contains none of this code.

A binary built with the `peers_testenv` build tag and `PEERS_TEST_LINK_WAIT_DIVISOR` set to a decimal integer of at least 2 divides the configured `link.reconnect_max` and `link.direct_probe_interval` by that divisor: the divided reconnect maximum never falls below `link.reconnect_min`, a zero direct probe interval stays zero, and a positive one never falls below 1 ms. Every other key keeps its configured value, so `get_config` and `peers-broker config get` show the undivided values, and the relay client's registration backoff, which reads `ReconnectMax`, follows the divided maximum. The divisor also divides the acceptor's round times after the first, 30 seconds and 2 minutes after `Start` or after a `Redial` call, and their offsets drawn from `[0, 15s)`; the first round's offset, drawn from `[0, link.reconnect_min/2)`, is not divided. A release build contains none of this code and applies no divisor.

### Pairing Dial

`PairDial` is `pairing.Transport`'s dial entry point. For a direct address it dials TCP and runs the TLS handshake with the expectation `pairing` gives: when `expect` is non-empty the presented fingerprint must be one of them, and when it is empty the handshake has no expectation and this side presents its certificate to whoever answers. For a relay address it calls `Relays.Dial` with the relay's `host:port` and the rendezvous id, without consulting `Usable`, so the relay client returns its own reason for a relay it has no key for or has stopped using without connecting to the relay; when `Options.Relays` is nil, or the address is not a valid relay address, `PairDial` fails without connecting, wrapped with `pairing.ErrDialFailed`; it then runs the TLS handshake with the expectation that the presented fingerprint matches the rendezvous id (`relayaddr.Matches`) and, when `expect` is non-empty, is one of `expect`. An endpoint that fails the expectation receives no certificate and no pairing material, and `PairDial` returns `*pairing.EndpointMismatchError`. When `run` returns successfully the pairing has been committed by `pairing`, and `PairDial` always returns nil; it then completes the `Hello` exchange on the same connection with `Link`'s root context and a 10-second deadline, and on success installs the link with `Via` set by the path, while on failure it enters backoff or rejected by the ordinary dialer's result and leaves it to the dial loop to continue. `PairDial` makes one attempt and does not retry; a pairing that fails at the relay, including a refusal for a limit, is not repeated without a new call (`REQ-relay-051`).

### Direct Probe

While this side opened the established link's current connection and its `Via` is not empty, a timer fires every `link.direct_probe_interval`, read each time the timer is armed; a value of 0 arms no timer, and changing the value takes effect at the next arming. At most one probe per record runs at a time. A probe takes the direct candidate addresses from `pairing` in the order of "Dialing and Re-Establishing" and tries them with the same per-attempt deadline and the same in-handshake check. On the first that passes, it marks the record as replacing and runs the `Hello` exchange on the new connection, its `from_acceptor` this side's role; the other side treats it as a new connection opened by the same side as the current one, which the one-link rule lets replace it. The side that did not open the current connection runs no probe, so a link the acceptor opened through a relay stays relayed for its life when only the dialer could reach the acceptor directly.

When the `Hello` exchange completes, the record installs the new connection and closes the relayed one: subscribers receive exactly one `onDown` for the relayed connection and then `onUp` with the new salt, the same order as any replacement of an installed connection, and the audit log gains `link_down` with detail `moved_to_direct`, whichever side closed the relayed connection first, followed by `link_up`. The end of the relayed connection while the record is marked does not enter backoff. From the end of the relayed connection until the replacement's outcome, `State` reports the link as it was before that connection ended: `PhaseEstablished`, `Via` the relay and no failure; a successful install switches `Via` to empty, and a failed `Hello` moves the record, with the relayed connection's own reason and in the same step that clears the replacement, to the state the loss of an installed connection leads to by its role, so no reader sees an established link with a failure. When the `Hello` exchange on the new connection fails, the mark is cleared and the new connection closed; if the relayed connection ended meanwhile, the record then follows that loss as after any interruption: a dialer enters backoff with a new redial window, and an acceptor returns to waiting, as "Dialing and Re-Establishing" gives. A failed probe changes nothing else, whichever this side's role. A probe that finds no direct address passing changes no state, no failure reason and no detail. A send in flight on the relayed connection when it is closed ends with the result the existing rules give for a link that goes down after the write, which `broker` reports as an unknown delivery result.

### The Acceptor's Wait

For a peer on which this side is the acceptor, this side dials only in its startup dial and on `Redial`, and otherwise stays waiting for the other side while the link is not established; `Kick` and `KickRelay` have no effect on it, and the handling after the dialer connects in is in "Handling an Inbound Connection". While the link is up, each side tells the other its list in `Hello` and in the `PeerInfo` sent when the advertised address list changes, so each holds the other's latest advertised addresses. When this side changes its address after the link goes down and before it is re-established, and the dialer has not obtained the new address from a card, the dialer cannot reach it; the link returns when this side restarts and its startup dial reaches the dialer, or on `Redial` here, and otherwise pairing again is required ([ADR-initiator-redials](../../adr/adr-initiator-redials.md)); a relay item stays the same as long as the relay entry's address does, since the rendezvous id depends only on the relay's address and this Broker's fingerprint.

A dialer that the acceptor reaches at none of the addresses its startup test passes, such as one behind address translation that neither listens on a public address nor registers at a relay, and whose acceptor stays down longer than `link.redial_for`, is stopped when the acceptor returns, and the acceptor's startup dial has no address that reaches it: the link returns only when the dialer restarts, either side runs `Redial`, or the dialer reaches the acceptor in a later window. This is avoided when the dialer registers at a relay and the acceptor holds a relay entry with a relay API key for that same relay, which need not register: the dialer's relay address there then passes the acceptor's startup test. A relay registration of the dialer alone does not avoid it, because the acceptor does not dial a relay address at a relay for which it holds no relay API key (`REQ-relay-056`, [ADR-bounded-redial-startup-dial](../../adr/adr-bounded-redial-startup-dial.md)).

### Telling the Advertised Address List

Each side tells the other its advertised address list from `config`, relay items included: in `Hello`, whether it opens the connection or answers, and in `PeerInfo`. `broker` calls `AnnounceAddresses` when this side's advertised address list changes, including a change of relay entries that adds or removes a relay item, making each established link receive `PeerInfo`. The dialer also tells its list in the pairing handshake, in `PairConfirm` ([pairing](design-pairing.md)), so the acceptor holds it from the start (`REQ-broker-pairing-089`).

On receiving the list in the other side's `Hello` or `PeerInfo`, this side hands it to `pairing` as candidate addresses from the observed `peer` source; `pairing` adopts it in place of that source's previous list, or refuses it as a whole when it holds more than 8 direct or more than 4 relay items, and later dials follow the adopted list (`REQ-broker-pairing-034`, `REQ-broker-pairing-048`). An item of an unrecognized kind in the list is skipped by `pairing` when recording, while the rest of `Hello` and `PeerInfo` such as the alias and nonce are handled as usual; the list in `Hello` is delivered before the link-establishment notification. An empty list from a dialer of an earlier release is adopted like any list, so its acceptor holds no `peer` addresses for it and has nothing to dial at startup unless a card of it is held. This package does not verify whether the addresses in the list are reachable; the identity check during the handshake makes a wrong address only fail to connect.

### A New Connection from the Same Peer

At most one connection per peer is installed, and both sides end with the same one by rules both apply to facts both know: which side opened each connection and the two fingerprints (`REQ-broker-pairing-090`). A side that opened a connection closes it without sending `Hello` when, once its TLS handshake ends, a connection with the peer is already installed on this side, as a round of "Dialing and Re-Establishing" ends when its record holds a connection; the other side sees that connection close before any `Hello` and installs nothing. A direct probe's connection is the exception: it is opened while the relayed connection it is to replace is installed, and the record marked as replacing runs its `Hello` exchange ("Direct Probe"). When a connection with a peer completes its `Hello` exchange while another is installed:

- When both were opened by the same side, the newer replaces the installed one. This arises after the opener restarts and reconnects while the other side has not yet found the old connection stale, and when the opener's direct probe moves a relayed connection to a direct one.
- When they were opened by different sides, the one opened by the side whose fingerprint is smaller, compared as unsigned big-endian 32-byte values, is kept, whichever of the two completed first. When the kept one is the installed one, the other is closed without being installed: by the side receiving its opening `Hello`, with `Reject` reason "duplicate" in place of a `Hello`, or by its opener, when the `Hello` reply arrives after the other was installed. When the kept one is the new one, it replaces the installed one as above.

This arises when both sides dial each other at once: at startup, after a restart of either side while the other redials, and on `Redial`. Which of the two connections carries the link then depends on timing: the one opened by the side with the smaller fingerprint when both connections reach their opening `Hello`, and the other one when a side's own connection had not finished its TLS handshake by the time the other side's connection was installed there. Either way exactly one remains, the same on both sides; the rules do not fix which side opened it. Each side applies the rules to the connections it holds; when the two connections complete in different orders on the two sides, the side that installed the losing one first replaces it when the winning one completes, so both end with the winning one and no side closes the connection the other keeps. One order makes the link go down and up once on the way: the side with the smaller fingerprint receives and answers the other side's opening `Hello` before it holds any connection, installs that connection, and then sees its opener close it on finding its own connection installed; the side with the smaller fingerprint handles that close as the loss of an installed link, with its notifications and, as the dialer, a new redial window, and its own connection, or its next round, then establishes the link. When a side restarts without its connections closing, the connection installed before the restart can stay installed on the other side until keepalive closes it, at most `link.keepalive_interval` plus `link.keepalive_timeout`, and the one-link rule decides which connection stays. A stale connection the restarted side opened is replaced by its new connection, the two being opened by the same side; one the other side opened is kept when the other side's fingerprint is smaller, as when the side with the larger fingerprint restarts, and the restarted side's new connections are then refused as duplicates until keepalive closes it, after which the dialer's next round, or the acceptor's next startup round, due 30 seconds and 2 minutes after its start, establishes the link. The dialer dials only while the link is not established, or for a direct probe, and the acceptor only in its startup dial and on `Redial`.

When the pairing handshake succeeds and the connection carrying the handshake becomes a link, if the same peer already has a link record, the record is rebuilt by the new role in the peer table and the original connection is closed.

A peer added from a card has no connection to carry: `broker` calls `Track`, which rebuilds the record by the role in the peer table as a pairing commit does. When `Track` replaces a peer whose link is established, closing that link is a link loss: a dialer's record begins the link-loss window of `link.redial_for`, and the reconnect schedule begins immediately at that moment: the first attempt follows after only an offset drawn uniformly from `[0, link.reconnect_min/2)`, which is the start of establishing the link that `REQ-broker-pairing-076` requires for that peer; for `link.reconnect_grace` from that moment each later wait is `link.reconnect_min` plus its offset, as `REQ-broker-pairing-018` specifies (`REQ-broker-pairing-018`, `REQ-broker-pairing-076`); an acceptor's record waits for the dialer. Any other dialer's record, that of a peer whose card is added for the first time included, begins the card window of `link.redial_for`: its first round at once and then waits doubling from `link.reconnect_min` with no reconnect grace period, whatever state the earlier record was in, rejected and stopped included (`REQ-broker-pairing-018`, `REQ-broker-pairing-076`, `REQ-broker-pairing-080`); an acceptor's record waits for the dialer and dials the peer only in its startup dial and on `Redial` (`REQ-broker-pairing-073`, `REQ-broker-pairing-085`).

A closed connection does not trigger a teardown notification; when the kept connection is not the same one as before, the teardown notification comes first and then the establishment notification, so the upper layer re-exchanges with the new salt. A connection closed by the one-link rule before it was installed triggers neither notification.

### Salt

The salt is the `Hello` nonce of the side that opened the connection concatenated with the `Hello` nonce of the side that answered. Both ends concatenate in that order, whichever side is the dialer of the pair.

### Sending and Handling Frames

`Send` checks the encoded frame size before queueing and returns `ErrFrameTooLarge` when it exceeds `MaxMessageSize` (4 MiB), in which case the frame is not queued and the link sends and receives as usual. Otherwise it puts the frame into that link's ordered send queue and returns, and the write goroutine sends it in queue order. The queue is bounded at 1024 frames; being full means the other side has not read for a long time, so it closes the connection and enters backoff.

`SendLatest` does the same check and queueing as `Send`, but when a frame of the same kind put in by `SendLatest` is still not taken by the write goroutine, its content is replaced with the new one in place without taking a new queue position; a replacement after the write goroutine takes it is enqueued as a new frame. `SendLatestKey` is the general form with the same semantics: the replacement position is identified by the caller-given key, and `SendLatest` is equivalent to using the kind as the key. A key has at most one pending send position in the queue regardless of its kind, so the upper layer can let a full snapshot of a digest replace an increment queued before it. A replaced frame keeps the position of its first queueing, and the relative order of the other frames is unchanged. Calling `SendLatestKey` repeatedly on one key does not fill the queue, and the peer receives only the last content. `Request` checks the frame size after filling in the request id and before registering the wait table and queueing, returning `ErrFrameTooLarge` with `sent` false when over-limit, and leaving no entry in the wait table.

When a reply frame exceeds `MaxMessageSize` it is not queued, and one Warn run log `link: dropping a reply` is recorded with fields the peer fingerprint, the kind and the reason `frame_too_large`; the requester handles it by the existing timeout.

The read side is split into a read goroutine and a routing goroutine. The read goroutine reads frames in arrival order, and the routing goroutine hands a reply to the caller waiting on its request id, a request frame to a handler goroutine (first waiting for a slot when that peer's 64 handler slots are used up, shared by its connections), and a state frame into that link's state-frame queue. State frames are processed one by one by one handler goroutine, handling the next only after the previous handler returns; requests and replies do not pass through this goroutine, so a state-frame handler can send a `Request` on the same link and wait for the reply without deadlocking.

The state-frame queue is bounded: each connection's frames in the queue plus the frame being handled number at most 4096 frames, with a payload total of at most 64 MiB, and exceeding either cap closes this connection with `FailInboundLimit`. On exceeding it does not stop reading: stopping would stall the replies queued behind, deadlocking a state-frame handler's wait for a reply; instead only the over-limit peer's connection is closed, and peers within limits are unaffected. The cap's basis is that a normal peer's burst when a link is established (the roster and directory reconciliation) is far below it, and the overall decision is in [ADR-peer-resource-limits](../../adr/adr-peer-resource-limits.md); an authenticated peer gains no right to unlimited resource use by being authenticated ("Authentication and Authorization Boundaries" of [architecture](../architecture.md)).

A connection's `onDown` is delivered only after that connection's state-frame handler goroutine exits, and request handlers may still be running then, with their replies dropped.

### Keepalive

A gRPC keepalive probe is sent every `link.keepalive_interval`, and a connection with no reply within `link.keepalive_timeout` is judged failed and closed, entering backoff. A connection through NAT keeps its address mapping alive by the probes, and a relayed connection stays within the relay's idle timeout by them as long as `link.keepalive_interval` is below that timeout.

The server's keepalive enforcement policy is a probe interval of at least 5 seconds, allowing probes with no active stream; this floor is below the gRPC client's 10-second minimum probe interval, so the peer does not trigger `too_many_pings` however it configures `link.keepalive_interval`. The gRPC client sends a probe interval under 10 seconds at 10 seconds. The acceptor side's keepalive parameters are read when `New` creates the gRPC server, so modifying `link.keepalive_interval` or `link.keepalive_timeout` takes effect on the acceptor side after a restart; the dialer side's parameters are read on each new outgoing connection, taking effect on the next connection.

### Requests and Replies

`Request` assigns a frame a request id incrementing within this link, registers it in the wait table and queues it, returning on receiving a reply with the same id, on the link being interrupted, or on the context expiring, and deletes the entry from the wait table. `sent` says whether the frame was handed to the transport: once the write goroutine starts calling gRPC `Send` on the frame, it is handed to the transport. When the context expires while the request waits in the queue, the request is cancelled and the write goroutine skips it, returning `(Frame{}, false, ctx.Err())`; when the write goroutine took the frame first, the returned `sent` is true. A link that goes down before the write returns `(Frame{}, false, a wrapping of ErrNotEstablished)`; a link that goes down after the write returns `(Frame{}, true, ErrLinkDown)`. When the other side answers the request with "unsupported" it returns `(Frame{}, true, *UnsupportedError)`, whose `Kind` is the rejected request kind; the caller retrieves it with `errors.As`.

## Error and Failure Semantics

| Situation | Behaviour |
|---|---|
| `Send`, `SendLatest`, `SendLatestKey` or `Request` called while the link is not established | Return `peer_unreachable` immediately, `sent` false, not queued |
| The encoded frame exceeds `MaxMessageSize` (`Send`, `SendLatest`, `SendLatestKey` or `Request`) | Return `ErrFrameTooLarge`, the frame not queued, the link not broken; `Request`'s `sent` false |
| A reply frame exceeds `MaxMessageSize` | Drop the reply, record Warn run log `link: dropping a reply` (reason `frame_too_large`), the requester handling it by timeout |
| The link is interrupted or the context expires while waiting for a reply | Return an error, `sent` true; whether the other side processed the request is unknown, which [broker](design-broker.md) reduces to an unknown result and makes resend-safe with the message identifier |
| A direct candidate address cannot connect, times out, or its endpoint presents another fingerprint | Abandon the address before presenting this side's certificate and try the next; after all fail in one round, enter backoff |
| A relay candidate's relay is not usable | Skip it without connecting |
| A relay candidate fails at the relay, or its endpoint presents another fingerprint | Abandon it, set `LastRelayFailure` by the outcome, try the next; after all fail in one round, enter backoff with the unchanged interval |
| A pairing dial's endpoint presents a fingerprint outside the expectation | Abort the handshake before presenting a certificate; return `*pairing.EndpointMismatchError` |
| A pairing dial through a relay fails at the relay | Return the relay client's error wrapped with `pairing.ErrDialFailed`; no retry |
| The certificate fingerprint is not in the peer table and the first frame is not `PairRequest` | Reply `Reject` with reason "not a peer", close the connection, write audit |
| A peer connects in claiming the role this side holds | Reply `Reject` with reason "role mismatch", `from_acceptor` set when this side is the acceptor, close the connection, record in the run log; the other side, as dialer, enters backoff on receiving it and listing Brokers shows this reason, and as acceptor records `FailBothAcceptors` and waits for its next round |
| This side, as acceptor, opens a connection and the dialer answers role mismatch without `from_acceptor` | The dialer runs a release that refuses its acceptor's connection; the startup dial of that peer ends with no failure recorded, and that peer redials as before |
| A connection completes while another with the same peer, opened by the other side, is installed and kept by the one-link rule | The receiver of its opening `Hello` replies `Reject` with reason "duplicate"; its opener closes it without installing it; no failure is recorded and no notification is sent |
| A dialer's redial window ends without a link | Enter stopped; no further round until `Redial`, an inbound connection from the peer, a new pairing, `Track`, `KickRelay` for a relay among its candidates, or `Drop`; run log `link: stopped redialing` |
| `Redial` for a peer with no candidate address, or with an established link | Return `ErrNoCandidates` or `ErrEstablished`; nothing changes |
| The other side's protocol version is incompatible | The side receiving the opening `Hello` replies `Reject` and closes the stream; when this side is the dialer enter backoff, or stopped when its window has ended; when the acceptor enter backoff while rounds of its startup dial or of `Redial` remain, and return to waiting when they are used up; the run log records both versions; each side reports it through `OnFailure` |
| An unpaired party connects in again | Its fingerprint is not in the peer table, handled as the unknown fingerprint above; the other side stops dialing after receiving `Reject` |
| A direct probe finds no direct address, or its `Hello` exchange fails | The link stays relayed; no state, reason or detail changes, whichever this side's role, unless the relayed connection ended meanwhile, in which case the record follows that loss: the dialer enters backoff, the acceptor returns to waiting |
| The send queue is full | Close the connection; when this side is the dialer enter backoff, when the acceptor return to waiting |
| `Send` called while the send queue is full | Return `ErrQueueFull`, which is a `peer_unreachable` |
| The state-frame queue exceeds 4096 frames or the 64 MiB payload cap | Close the connection; audit `link_down`'s `detail` is `inbound_limit`, run log `link_inbound_limit` with `peer` and `limit` (`state_frames` or `state_bytes`); when this side is the dialer enter backoff, when the acceptor return to waiting |
| A second `Connect` stream opened on the same connection | The second stream ends with an error, and the link already established on the connection is unaffected |
| `OpenData` called while the link is not established | Return `ErrNotEstablished`, which `broker` maps to `peer_unreachable` |
| `OpenData` called while the peer opened the link's current connection | Return `ErrNotOpener` without dialing; `broker` waits for the peer's file-transfer connection |
| The attempt of an `OpenData` over the link's current path fails | Return its error, trying no other candidate; the link is unaffected |
| The peer's bucket of file-transfer connection attempts is empty | `OpenData` returns `ErrDataRateLimited` without dialing |
| `KindDataOpen` answered `Reject` with `refused` or `busy` | `OpenData` returns `*DataRefusedError` |
| `Relays.AdmitFile` fails for an accepted relayed file-transfer connection | Answer `Reject` with `busy` and close it |
| `KindDataOpen` from a peer that did not open the link's current connection, or a relayed connection whose connection type does not match its first frame | Answer `Reject` or close, audit `file_transfer_refused`; the link is unaffected |
| A file-transfer connection ends | `Recv` and `Send` return an error; the link and the other file-transfer connections are unaffected |

`link` itself writes the audit events `link_up`, `link_down`, `connection_rejected`, `rejected_by_peer`, and `file_transfer_refused` for the file-transfer connection refusals above. `link_up` and `link_down` are each written once per delivery of an establishment or teardown notification, `Peer` carrying the peer fingerprint and the peer's effective alias as `pairing`'s `Alias` gives it, and `link_down`'s `detail` being the name of the teardown reason, `moved_to_direct` for a direct probe's replacement; these two kinds do not fill in `MergeKey` and are not merged. `connection_rejected` is written when a connection with an unknown fingerprint is rejected, `Peer` carrying only the fingerprint, merged by source, with `detail` written `not a peer from <source>` (`REQ-broker-pairing-015`, `REQ-broker-config-069`); `rejected_by_peer` is written on receiving a `Reject` with reason "not a peer" (`REQ-broker-pairing-035`). `file_transfer_refused`'s `detail` is `role_mismatch` for a `KindDataOpen` from a peer that did not open the link's current connection and `connection_type_mismatch` for a relayed connection whose type does not match its first frame; `Peer` carries the fingerprint and alias and no target, and `MergeKey` is the same `detail`, so the records stay apart per peer and reason. A `Reject` received on a direct probe's connection, including reason "not a peer", sets no `PhaseRejected` and writes no `rejected_by_peer`: the probe abandons that connection and leaves the relayed link as it was.

Relaying adds no frame and no field to the link protocol, and the link protocol version is the same for direct and relayed links; a Broker that does not recognize the relay kind skips relay items (`REQ-broker-discovery-017`). The `broker_offline` in a delivery reply is interpreted by [broker](design-broker.md); this package only forwards the reply frame and is not changed by the new error code; an unupgraded sender treats an unrecognized numeric error code as `internal`, and the message still carries the receiver's explanation. Degradation appears only in the local interface, and link frames gain no new error code. Going offline does not change the link state, and a peer's status in `list_brokers` does not reflect whether the peer is offline. In local-only degraded run this package does not listen on TCP, a peer on which this side is the acceptor waits for whatever reaches it after its startup dial, and a peer on which this side is the dialer dials as usual; whether the relay client runs in a degraded run, and so whether relayed connections arrive and relay candidates are usable, is decided by `broker`'s assembly, and `link` admits whatever `AcceptRelayed` receives under the rules above.

## Concurrency and Transaction Boundaries

Each link has one read goroutine, one write goroutine, one routing goroutine and one state-frame handler goroutine. The write goroutine takes frames from the ordered send queue, guaranteeing that frames on the same link are sent in queue order. `Send` does not block: when the queue is full it closes the connection and returns `ErrQueueFull`.

`SendLatest`'s and `SendLatestKey`'s in-place replacement and the write goroutine taking the frame exclude each other: the write goroutine first takes the frame off the queue and unregisters its replacement position, then reads its content to send; a replacement arriving after that is enqueued as a new frame. A frame is therefore never rewritten mid-send, one key has at most one pending send position in the queue (`SendLatest`'s key is the kind), and the relative order of the other frames is unchanged.

All of one peer's connections together run at most 64 request handler goroutines at once; when the slots run out the routing goroutine stops at taking a slot and no longer reads frames, and the pressure is passed back to the peer through HTTP/2 flow control. When replacing a connection the old connection's handlers may still be running, so the new connection first waits for these slots, and reconnecting cannot stack a second concurrency. A connection closing makes a routing goroutine waiting for a slot exit immediately, so `Close` does not hang because of it. A handler must not wait for a reply on the same link, or when all slots are taken the routing goroutine stops reading frames and the reply can never arrive.

The 4 round slots are a first-in-first-out counting semaphore of the `Link`, taken outside the record lock before a round's first attempt and released when the round ends in an installed connection or in failure; `Close`, `Drop`, `Track`, an installed connection and the end of the waiting record's redial window end a waiting acquisition. The redial window's end, whether it applies the startup test, and an acceptor's due times are record fields under the record lock, read by the dial loop before each round. The one-link rule is applied under the record lock in `install` and before an inbound `Hello` is answered; the comparison reads only the record's installed connection, its opener and the two fingerprints, and calls nothing.

The establishment and teardown notifications are delivered serially by one notification goroutine, the events first-in-first-out, and subscribers are called in `Subscribe` order. A connection's state frames begin to be processed only after all of its `onUp` have returned; a connection's `onDown` is enqueued only after that connection's state-frame handler goroutine exits, so the upper layer never receives this connection's state frames after `onDown`. `onDown` never runs on the caller's stack of `Send`, `Drop`, `Kick` or a queue overflow. When the one-link rule replaces an installed connection with a new one, and when a direct probe replaces a relayed connection, it sends exactly one `onDown` then the new connection's `onUp`: the new connection is installed only after the replaced connection's `onDown` is enqueued. Failure reports travel on the same queue and goroutine as the establishment and teardown notifications, in posting order, so a report of a round never overtakes the `onUp` that ended it; `OnFailure` callbacks run in registration order, write no audit event, and must not block.

Each file-transfer connection has its own gRPC stream and goroutines, outside the link record's queues: its frames never wait behind link frames, and a stalled file-transfer connection exerts back-pressure only on its own stream. `DataConn.Send` blocks while that peer's flow control admits no more, so a file-transfer connection queues no records of its own and a peer that stops reading buffers at most the stream's window on the sender. The file-transfer connection handshakes of one peer are serialized by a per-peer lock that `OpenData` holds from the first dial attempt until the answer to `KindDataOpen`, and never while holding the link record's lock.

Link state transitions are protected by a lock on the link record. While holding the lock it calls no `Peers`, `Settings`, `RelayDialer`, subscriber callback or frame handler, and does no blocking network operation; closing is always asynchronous. A direct probe runs on its own goroutine, at most one per record, and takes the record lock only to mark the replacement and to install the new connection. `Drop` does not wait: it deletes the record and closes the connection asynchronously, sending `onDown` after that connection's state-frame handler goroutine exits; the same peer cannot install a new connection before this `onDown` is enqueued, so the upper layer always sees `onDown` before `onUp`; a probe in flight for a dropped record discards its connection. `AcceptRelayed` returns at once and runs the inbound path on its own goroutine, as the listener does for a TCP connection. After `Close` returns there are no callbacks; a subscriber's callback must not call `Close`, and a frame handler must not call `Close` either (`Close` waits for it to return).

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Binding the listen address and handling inbound connections | Implemented | `internal/link/listen.go`, `internal/link/handshake.go`, `internal/link/unauth.go`, `internal/link/source.go` (`Listen`, `acceptStream`, `serveInbound`, `unauthRegistry`, `sourcePrefix`) |
| Dialing direct candidate addresses, backoff and re-establishing | Implemented | `internal/link/dial.go`, `internal/link/order.go`, `internal/link/record.go`, `internal/link/transport.go` (`startDialLoop`, `waitBackoff`, `orderCandidates`, `orderCandidatesInGrace`, `startReconnectGraceLocked`, `backoffDelay`, `dialTLS`) |
| Reporting failed rounds and restarting dials by relay | Implemented | `internal/link/notify.go`, `internal/link/dial.go`, `internal/link/record.go`, `internal/link/handshake.go`, `internal/link/pairdial.go` (`OnFailure`, `KickRelay`) |
| Checking the expected identity inside the TLS handshake | Implemented | `internal/link/expect.go`, `internal/link/transport.go` (`identityCheck`, `clientHandshake`, `dialTLS`), `internal/link/dial.go` (`dialRound`) |
| Dialing relay candidate addresses and recording the outcome of the latest attempt through a relay | Implemented | `internal/link/dial.go`, `internal/link/order.go`, `internal/link/relaydial.go` (`dialRound`, `orderCandidates`, `dialRelayTLS`) |
| Relay failure causes and not-registered-only rounds | Implemented | `internal/link/dial.go`, `internal/link/relaydial.go`, `internal/link/record.go`, `internal/link/types.go` |
| Pairing dial with an expectation and through a relay | Implemented | `internal/link/pairdial.go` (`PairDial`) |
| Accepting relayed connections and counting each relay and dialer tag as one source under a limit per relay | Implemented | `internal/link/relayaccept.go`, `internal/link/source.go`, `internal/link/unauth.go` (`AcceptRelayed`, `sourcePrefix`, `unauthRegistry.evict`, `relayOfSource`) |
| Recording whether a link is direct or relayed | Implemented | `internal/link/record.go` (`install`, `State`) |
| Direct probe and replacement of a relayed connection | Implemented | `internal/link/probe.go`, `internal/link/record.go` (`directProbe`, `install`, `teardown`) |
| The acceptor's wait and replacement by a new connection from the same peer | Implemented | `internal/link/record.go`, `internal/link/handshake.go` (`install`, `teardown`, `serveInbound`, `oneLinkKeepsInstalledLocked`), `internal/link/acceptor.go` (`acceptorLoop`, `clearAcceptorRoundsLocked`) |
| Keepalive | Implemented | `internal/link/transport.go` (`serverOptions`, `newGRPCServer`, `clientKeepalive`) |
| Ordered sending, serial state-frame handling and request/reply | Implemented | `internal/link/conn.go`, `internal/link/dispatch.go`, `internal/link/api.go` (`conn`, `runConn`, `Send`, `SendLatest`, `SendLatestKey`, `Request`, `enqueueLatest`) |
| Frame size cap and merging sends by key | Implemented | `internal/link/transport.go` (`MaxMessageSize`, `frameExceedsLimit`), `internal/link/api.go` (`Send`, `SendLatest`, `SendLatestKey`, `Request`), `internal/link/conn.go` (`latestSlot`, `writeLoop`, `enqueueLatest`, `enqueueRequest`) |
| Salt negotiation | Implemented | `internal/link/handshake.go`, `internal/link/frames.go` (`openerHandshake`, `serveInbound`, `encodeHello`) |
| The rejected state | Implemented | `internal/link/record.go`, `internal/link/handshake.go` (`record`, `failFromReject`) |
| Telling the advertised address list | Implemented | `internal/link/api.go`, `internal/link/handshake.go`, `internal/link/dispatch.go` (`AnnounceAlias`, `AnnounceAddresses`, `openerHandshake`, `serveInbound`, `handlePeerInfo`) |
| File-transfer connections: `OpenData` over the current path with its per-peer attempt bucket, `HandleDataOpen`, `KindDataOpen`, `KindDataAccept`, `KindData`, the per-peer cap, `AdmitFile` and the connection type check | Implemented | `internal/link/data.go`, `internal/link/handshake.go`, `internal/link/relayaccept.go`, `internal/link/dial.go` (`OpenData`, `HandleDataOpen`, `serveDataOpen`, `serveInbound`, `AcceptRelayed`) |
| `Track` for a peer added from a card | Implemented | `internal/link/track.go` (`Track`) |
| The redial window, `link.redial_for` and the stopped state | Implemented | `internal/link/window.go`, `internal/link/dial.go`, `internal/link/record.go`, `internal/link/pairdial.go` (`beginWindowLocked`, `dialLoop`, `waitBackoff`, `stopLocked`, `KickRelay`), `internal/config/keys.go` |
| The startup dial by both roles and the startup test at each round | Implemented | `internal/link/acceptor.go`, `internal/link/startuptest.go`, `internal/link/dial.go`, `internal/link/record.go`, `internal/link/window.go` (`Start`, `passesStartupTest`, `acceptorLoop`, `dialRound`) |
| Round slots for every round | Implemented | `internal/link/slots.go`, `internal/link/dial.go` (`acquireRoundSlot`, `dialRound`) |
| `Redial` | Implemented | `internal/link/redial.go`, `internal/link/acceptor.go`, `internal/link/dial.go`, `internal/link/record.go` (`Redial`, `beginAcceptorRoundsLocked`, `dialRound`) |
| Telling the dialer's advertised address list | Implemented | `internal/link/handshake.go`, `internal/link/dispatch.go` (`openerHandshake`, `serveInbound`, `handlePeerInfo`) |
| Accepting the acceptor's opening `Hello`, `from_acceptor` and the both-acceptors refusal | Implemented | `internal/link/handshake.go`, `internal/link/frames.go`, `internal/link/dial.go`, `internal/link/record.go` (`openerHandshake`, `serveInbound`, `install`, `State`, `failFromReject`, `encodeHelloFrom`) |
| The one-link rule for connections opened by different sides and the duplicate refusal | Implemented | `internal/link/record.go`, `internal/link/handshake.go`, `internal/link/dial.go` (`install`, `oneLinkKeepsInstalledLocked`, `serveInbound`, `dialRound`) |
| The direct probe and file-transfer connections by the opener | Implemented | `internal/link/probe.go`, `internal/link/data.go`, `internal/link/record.go` (`armDirectProbe`, `directProbe`, `OpenData`, `dataPath`, `serveDataOpen`, `peerOpenedCurrentLink`) |
