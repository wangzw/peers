# pairing

`pairing` confirms another [Broker](../../glossary.md)'s identity and decides whether to treat it as a peer. It holds this Broker's identity key and certificate, stores the peer table, its relationships in the data directory and its observations in the state directory, creates and verifies pairing keys, runs the handshake that turns a stranger Broker into a peer, records this side's role in each peer pair, records each peer's alias and manages its candidate addresses. After the handshake, every connection only checks the fingerprint and involves no key. It can be thought of as a fingerprint list to which only the user can add entries by hand, with a pairing key or with the other side's card.

## Core Concepts

The system has no certificate authority; every Broker's certificate is self-signed. TLS itself guarantees only that "the other end of the connection holds the private key of this certificate", not that this end is the Broker the user wants to connect to. The pairing handshake adds that step ([ADR-pairing-key-trust](../../adr/adr-pairing-key-trust.md)): both sides compute a message authentication code over "their own fingerprint plus the other side's fingerprint they saw in this TLS connection" with the pairing key, and show it to each other. If a man in the middle splits the connection into two segments and shows its own certificate to each, the other side's fingerprint the two sides see differs from the one each used in its authentication code, and the codes do not match; the man in the middle does not know the key and cannot recompute them.

After the handshake succeeds, trust moves to the fingerprint, and whether the key is later invalidated does not affect the existing peer.

Some pairing addresses already name an identity before the pairing key is used. A [relay address](../../glossary.md) carries a [rendezvous id](../../glossary.md) derived from the target's fingerprint, and a card this Broker holds for a globally unique direct address says which fingerprint its publisher reports at that address. The initiator hands such an expected identity to [link](design-link.md), which checks it inside the TLS handshake, so an endpoint that is not the named Broker learns neither this Broker's certificate nor the lookup tag. A presented fingerprint that matches none of the held cards for the address fails the pairing, with no way for the user to override it ([ADR-card-mismatch-fails-pairing](../../adr/adr-card-mismatch-fails-pairing.md)).

A fingerprint is identity; an alias is display text each Broker reports for itself. This package records two aliases of each peer and judges neither: the alias the peer's card or the pairing handshake carried when the peer was added, kept with the relationship, and the alias the peer last reported, kept as an observation. A peer is shown and matched under its effective alias: the alias it last reported when that is not empty, otherwise the alias recorded when it was added, otherwise its rendered fingerprint prefix. Two peers may have the same effective alias, a peer may have this Broker's alias, and no alias is assigned, reserved or judged for conflict here. It answers which committed peers have an effective alias and whose fingerprints start with a prefix; agent addresses locate a Broker by fingerprint prefix, and [broker](design-broker.md) resolves them over this Broker and the peers this package lists ([ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md)).

Pairing also decides which side connects the pair from now on. Below, the side that initiates pairing by address and pairing key in the pairing handshake is called the initiator, and the side that holds the key and accepts pairing is called the acceptor; after pairing completes, the initiator is the dialer and the acceptor is still the acceptor ([ADR-initiator-redials](../../adr/adr-initiator-redials.md)). The role decides which side redials after a link goes down; at startup either side dials ([link](design-link.md), [ADR-bounded-redial-startup-dial](../../adr/adr-bounded-redial-startup-dial.md)). This package records the role in the peer table and keeps candidate addresses for every peer, that is the addresses tried in turn when dialing, for `link` to dial; each side tells the other its own advertised address list, the acceptor in `PairChallenge` and the initiator in `PairConfirm`, and both later in the link's `Hello` and `PeerInfo`.

A peer can also be added without a handshake, from its [broker card](../../glossary.md) ([ADR-pre-pairing-by-card-exchange](../../adr/adr-pre-pairing-by-card-exchange.md)). The card is signed by the Broker it describes and carries its public key, so the receiver checks that the card's alias and addresses come from the holder of that key; whether that key is the Broker the user meant rests on the user who carried the card. Each side adds the other's card once, naming its own role, and the two roles must be complementary, because `link` refuses a dialer's connection to a side that is also the dialer. A running dialer dials as soon as its user adds the card, and a side that does not hold the dialer refuses it as not a peer, so when both Brokers run the acceptor's side adds first (`REQ-broker-pairing-075`). Nothing is exchanged between the Brokers until their first link.

The peer table has two parts ([ADR-data-and-state-directories](../../adr/adr-data-and-state-directories.md)). The relationship, which a management operation creates and only a management operation changes, is in `peers.json` in the data directory: fingerprint, public key, this side's role, pairing time, the addresses known when the peer was recorded and the alias its card or the pairing handshake carried then. What the Broker learns afterwards, the alias the peer reports, the address lists it tells and its card carries and the last connected address, is in `peers-observed.json` in the state directory, used when present. Losing the state directory loses no peer: the peer shows under the alias recorded with the relationship, or under its fingerprint prefix when none was recorded, until the peer's next `Hello`, and this side, whichever its role, tries the recorded addresses until it learns the lists again. A peer that moved after it was recorded is reached again when it connects to this Broker and tells its new list in `Hello`, which its startup dial or a redial its user asks for with `peers broker connect <broker>` does whichever its role, or through its fresh card or a new pairing (`REQ-broker-config-167`).

A Broker whose identity ends with its session, an [embedded Broker](../../glossary.md) without a persistence directory, declares itself an [ephemeral peer](../../glossary.md) in the handshake, whichever role it takes. The other side keeps such a peer only in memory, and [broker](design-broker.md) removes it once its link has been down for longer than `link.reconnect_grace` ([ADR-ephemeral-peer](../../adr/adr-ephemeral-peer.md), `REQ-broker-pairing-066`, `REQ-broker-pairing-067`). This package carries the declaration, holds the entry and removes it on `broker`'s request; the declaration is the sender's own statement and is not verified.

## Responsibilities

- On the first startup, generate the identity key and self-signed certificate and save them, and load the same pair on every later startup so the fingerprint stays the same (`REQ-broker-pairing-001`). When the configuration keeps every record in memory (`PathSet.InMemory`), generate a new identity at every start and write none of it; with a persistence directory the identity is saved and loaded there as for any Broker (`REQ-embedded-broker-010`, `REQ-embedded-broker-011`).
- Generate a one-time pairing key when this Broker listens or holds at least one [relay registration](../../glossary.md), and additionally attach the local advertised addresses, relay addresses included, for display in the result; invalidate the key when it expires, has been used successfully once or has reached the verification-failure cap, and a key expired by time is still recognizable by its lookup tag for 24 hours after expiry, so that the reply can say the key has expired (`REQ-broker-pairing-005` to `REQ-broker-pairing-007`, `REQ-broker-pairing-028`, `REQ-broker-pairing-036`, `REQ-broker-pairing-041`, `REQ-broker-pairing-044`).
- When a pre-provisioned static key is configured, accept pairing done with it; neither generates nor stores the pre-provisioned static key ([ADR-static-pairing-key](../../adr/adr-static-pairing-key.md), `REQ-broker-pairing-008`, `REQ-broker-pairing-009`, `REQ-broker-pairing-025`).
- Run the pairing handshake as initiator or acceptor, with the initiator dialing a direct address or a relay address, and on success write the other side into the peer table and record this side's role: the initiator is the dialer and the acceptor is the acceptor; when the same pair of Brokers pairs again, the roles are redetermined by the new initiator ([ADR-initiator-redials](../../adr/adr-initiator-redials.md), `REQ-broker-pairing-010` to `REQ-broker-pairing-012`, `REQ-broker-pairing-027`, `REQ-broker-pairing-042`).
- Declare this Broker ephemeral in `PairChallenge` as acceptor and in `PairConfirm` as initiator exactly when the configuration keeps records in memory, and read the other side's declaration from the same frames before committing the entry (`REQ-embedded-broker-017`, `REQ-broker-pairing-066`).
- Before the initiator dials a direct address that is a host name or a globally routable IP address, give `link` the fingerprints of the cards this Broker holds for that address as the expected identity, and fail the pairing with a reason naming each card's publisher when the endpoint presents none of them (`REQ-broker-pairing-023`, `REQ-broker-pairing-052`).
- Return the relay client's reason unchanged when a pairing through a relay fails at the relay, and an endpoint-mismatch error when the endpoint reached through the relay is not the Broker the address names (`REQ-relay-016`, `REQ-broker-pairing-046`, `REQ-relay-057`).
- Persist the peer relationships in `peers.json` in the data directory, writing it only when a pairing commits, a peer is added from a card or unpaired, so that a connection after pairing authenticates by fingerprint alone and the pairing relation survives a Broker restart and the loss of the state directory, leaving out every ephemeral peer and, when the configuration keeps records in memory, writing no entry at all (`REQ-broker-pairing-016`, `REQ-broker-pairing-017`, `REQ-broker-pairing-066`, `REQ-broker-config-166`).
- Persist the peer observations in `peers-observed.json` in the state directory, writing it only when an observation changes (`REQ-broker-config-166`).
- For every peer, whichever this side's role, keep candidate addresses, direct and relay: the address dialed at pairing when this side initiated it (source `pairing`) and the advertised address list the other side told in `PairChallenge` or `PairConfirm`, or the list a card carried when the peer was added from it (source `recorded`), recorded with the relationship; and the list the peer last told, at pairing in `PairChallenge` or `PairConfirm` and later in `Hello` and `PeerInfo` (source `peer`), the list in that peer's card from the directory (source `card`) and the last address over which this side opened a link with it, kept as observations ([ADR-advertised-address](../../adr/adr-advertised-address.md), `REQ-broker-pairing-045`, `REQ-broker-pairing-072`, `REQ-broker-pairing-089`).
- Add a peer from a verified card with the role the caller names, replacing an entry with the same fingerprint and closing its link through `broker`, recording the card's addresses and the card's alias with the relationship whichever this side's role, and the card's alias as the observed alias; refuse this Broker's own card (`REQ-broker-pairing-072`, `REQ-broker-pairing-073`, `REQ-broker-pairing-074`).
- Answer which persisted peer this side paired with by a pairing key at a given address, for an embedded Broker's headless pairing to skip an address it is already paired at; a peer added from its card has no pairing address and never matches (`REQ-embedded-broker-035`).
- Report for each peer whether it was added from its card, which a dialer's relationship shows by holding no pairing address, so `broker` words a not-a-peer refusal of such a peer as not yet added on the other side rather than unpaired (`REQ-broker-pairing-035`).
- Open `identity.key`, `identity.crt`, `peers.json` and `peers-observed.json` through `config.OpenOwned`, which tightens one of the running account's that the group or others can access to `0600` instead of refusing it ([config](design-config.md) "Mode Repair", `REQ-broker-config-168`).
- Refuse as a whole an advertised address list from a peer that holds more than 8 direct or more than 4 relay items, without affecting the pairing or link it arrived on; keep the refusal in memory for the peer's status detail and write it to the audit log (`REQ-broker-pairing-048` to `REQ-broker-pairing-050`).
- Record with the relationship the alias each peer's card or pairing handshake carried when it was added, and as an observation the alias the peer last reported, in the pairing handshake and on the link, so every Broker shows a peer under that peer's own alias, the reported one taking precedence (`REQ-broker-pairing-002`, `REQ-broker-pairing-003`, `REQ-broker-pairing-054`, `REQ-broker-pairing-055`, `REQ-broker-pairing-096`).
- Limit the rate of pairing attempts so that pairing keys cannot be tried out one by one, counting the connections that arrive through a relay as one source per relay and dialer tag under a limit per relay, and counting the attempts through a relay that match the pre-provisioned static key (`REQ-broker-pairing-043`).
- On unpairing, delete the entry from the peer table and close the link through the injected interface (`REQ-broker-pairing-021`).
- Keep a peer that declared itself ephemeral only in memory, and on `broker`'s request remove the entry while it is still the same ephemeral entry, closing its link and ending the dialing of it (`REQ-broker-pairing-066`, `REQ-broker-pairing-067`).
- Provide `link` with the TLS configuration, the queries "is this fingerprint a peer" and "what role is this side", and candidate addresses, and provide [directory](design-directory.md) and the relay client with signing and verification.

### Non-Responsibilities

- Does not establish or maintain links, and does not run the TLS handshake or its identity check; `link` owns those. The connection the handshake uses is established by `link` and handed over.
- Does not reach relays: dialing through a relay, its failure reasons and whether a relay has been stopped belong to the relay client ([relayclient](design-relayclient.md)), reached only through `link`.
- Does not decide whether to initiate pairing. Every pairing is triggered by an explicit call (`REQ-broker-pairing-014`), coming from [broker](design-broker.md).
- Does not read the directory itself and does not judge whether a card is valid. The cards for an address come through the `CardIndex` that `broker` injects.
- Does not resolve the Broker part of an agent address; [broker](design-broker.md) does, over this Broker and `Peers()`.
- Does not pass pairing keys and addresses. They are handed to the other side by the user outside the system.
- Does not decide whether the caller may create a pairing key, initiate pairing or unpair; `broker` decides by the caller's account's write permission on the configuration file before calling this package ([ADR-management-by-config-file-permission](../../adr/adr-management-by-config-file-permission.md), `REQ-broker-config-021`); on an embedded Broker, which only the MCP server process that runs it reaches, `broker` makes no such decision.
- Does not decide how the local default alias is derived, does not compute the local advertised address list, and does not validate, read or write the pre-provisioned static key's configuration key; [config](design-config.md) owns those, and this package only uses the pre-provisioned static key's value at handshake time.
- Does not turn a refused address list into a status detail text; `broker` does that from `Peer.AddressListRefused`.
- Does not decide when an ephemeral peer is removed; `broker` times the peer's link and calls `RemoveEphemeral`.

## External Interface Contract

Called by `broker`, `link` and `directory`; the signatures are stable. The methods below are all on the main type `*Pairing`; `Verify` and `FingerprintOf` are stateless package-level functions, and `Fingerprint` is a type name, not conflicting with the method `(*Pairing).Fingerprint()` despite the same name.

```go
// Open is called after config.Load or config.LoadEmbedded, one instance per data directory;
// when config.Paths().InMemory is set it keeps the identity and the peer table in memory.
func Open(t Transport) (*Pairing, error)

func (p *Pairing) Fingerprint() Fingerprint
func (p *Pairing) TLSConfig() *tls.Config            // presents the local certificate; accepts any peer certificate itself, link adds the expected-identity check
func (p *Pairing) IsPeer(fp Fingerprint) bool
func (p *Pairing) Role(fp Fingerprint) Role          // this side's role in the peer pair: Dialer or Acceptor
func (p *Pairing) Peers() []Peer                     // Peer carries Ephemeral and AddressListRefused besides the stored fields
// Alias returns a committed peer's effective alias: the alias it last reported,
// normalized as stored, when that is not empty, otherwise the alias recorded when it
// was added, otherwise its rendered fingerprint prefix; ok is false when fp is not a
// committed peer.
func (p *Pairing) Alias(fp Fingerprint) (string, bool)
// PeersWithAlias returns the fingerprints of the committed peers whose effective alias
// equals alias, sorted by fingerprint.
func (p *Pairing) PeersWithAlias(alias string) []Fingerprint
// PeersWithPrefix returns the fingerprints of the committed peers whose fingerprint starts
// with prefix, compared without regard to case, sorted by fingerprint.
func (p *Pairing) PeersWithPrefix(prefix string) []Fingerprint

// SetCardIndex installs the source of held cards for the card check; nil means no check.
// broker calls it during assembly, before link starts.
func (p *Pairing) SetCardIndex(ix CardIndex)
// SetRelayRegistered installs the query "does this Broker hold a relay registration";
// nil means it holds none. broker calls it during assembly.
func (p *Pairing) SetRelayRegistered(f func() bool)

// DefaultOneTimeKeyLifetime is the validity when none is chosen; MaxOneTimeKeyLifetime is
// the longest accepted.
const (
    DefaultOneTimeKeyLifetime = 10 * time.Minute
    MaxOneTimeKeyLifetime     = 24 * time.Hour
)

// CreateOneTimeKey is the only interface that creates a pairing key; lifetime zero means
// DefaultOneTimeKeyLifetime, and a negative value or one above MaxOneTimeKeyLifetime
// returns ErrInvalidLifetime; shown is the local advertised addresses for display, empty
// when there is no showable address.
func (p *Pairing) CreateOneTimeKey(lifetime time.Duration) (key string, expires time.Time, shown []string, err error)
// Connect initiates pairing by the other side's address, direct or relay, and pairing key;
// shownHost is the hostname in address, for display only.
func (p *Pairing) Connect(ctx context.Context, address, key string) (peer Peer, shownHost string, err error)
func (p *Pairing) Accept(conn PairConn) error        // called by link when the first frame is PairRequest
func (p *Pairing) Unpair(fp Fingerprint) error
// RemoveEphemeral removes the entry for fp only while it is still the ephemeral entry
// committed at pairedAt, drops its link through Transport.Drop, writes no file, and
// reports whether it removed an entry. broker calls it.
func (p *Pairing) RemoveEphemeral(fp Fingerprint, pairedAt time.Time) bool

// CardInfo is a verified broker card, from directory.ParseCard.
type CardInfo struct {
    Fingerprint Fingerprint
    PublicKey   []byte                  // 32-byte raw Ed25519 public key
    Alias       string
    Addresses   []config.AdvertisedAddr // recognized items only, card order
}

// AddFromCard commits c as a peer on which this side has role, with c.Addresses as
// its recorded addresses whichever the role, replacing an entry with the same
// fingerprint, writes peers.json, and records c.Alias as the observed alias and,
// when it meets the alias rules, with the relationship as the alias when added.
// replaced reports a replaced entry; broker then closes its link. It returns
// ErrOwnCard for this Broker's own fingerprint. A card with no direct or relay item
// is committed as any other, with an empty recorded list, whichever the role.
func (p *Pairing) AddFromCard(c CardInfo, role Role) (replaced bool, err error)

// PeerAtPairingAddress returns the persisted peer this side paired with by a pairing
// key at the canonical form of address; a peer added from a card has no pairing
// address and never matches. ok is false when there is none or the configuration
// keeps records in memory.
func (p *Pairing) PeerAtPairingAddress(address string) (peer Peer, ok bool)

func (p *Pairing) ObserveAlias(fp Fingerprint, alias string)                  // called by link on receiving Hello or PeerInfo; records the alias the peer reports
func (p *Pairing) ObservePeerAddresses(fp Fingerprint, addresses []config.AdvertisedAddr)    // called by link when the peer's Hello or PeerInfo is received, whichever this side's role; adopts the list as the observed peer list, or refuses it
func (p *Pairing) ObserveConnected(fp Fingerprint, address string)                            // called by link after Hello succeeds on a connection this side opened to that address, before it installs the link and notifies subscribers; address is direct or relay
func (p *Pairing) UpdateCardAddresses(fp Fingerprint, addresses []config.AdvertisedAddr)      // called by broker when a peer's card is accepted
func (p *Pairing) Candidates(fp Fingerprint) (addresses []string, relationship []string, last string) // for link to dial; direct items, then relay items; for every peer, whichever this side's role; relationship: those of addresses recorded with the relationship (sources recorded and pairing)

func (p *Pairing) PublicKey() []byte              // a copy of the local 32-byte raw Ed25519 public key; nil when there is no identity
func (p *Pairing) Sign(data []byte) []byte
func Verify(pub, data, sig []byte) bool
func FingerprintOf(pub []byte) Fingerprint

// RemoveStaleTemps removes the atomic-write temporary files of peers.json, peers-observed.json
// and the identity in dir; broker calls it for the data directory and the state directory at
// startup before opening the identity and peer table.
func RemoveStaleTemps(dir string) error

// Transport is injected by broker during assembly, implemented in the link package.
// expect, when non-empty, lists the fingerprints the endpoint may present.
type Transport interface {
    PairDial(ctx context.Context, address string, expect []Fingerprint, run func(PairConn) error) error
    Drop(fp Fingerprint)
}

// CardIndex is the card check's source; *directory.Directory satisfies it.
type CardIndex interface {
    // CardsByAddress returns the publishers of the valid cards that list address,
    // compared in canonical form; empty when none.
    CardsByAddress(address string) []CardRef
}

// CardRef names a card's publisher: its fingerprint, and its effective alias
// when it is a peer or the alias its card carries otherwise.
type CardRef struct {
    Fingerprint Fingerprint
    Alias       string
}

// EndpointMismatchError is returned by Transport.PairDial when the endpoint does not
// present an expected identity, before this side presents its certificate. Relay is the
// relay's canonical host:port when the address was a relay address, empty otherwise.
type EndpointMismatchError struct {
    Presented Fingerprint
    Relay     string
}
```

`Peer.Ephemeral` is true for an entry committed from the other side's ephemeral declaration. `pairing`'s internal `settings` interface gains `Ephemeral()`, which `configSettings` answers with `config.Paths().InMemory`, and the declaration this Broker sends is that value. A pairing with the same fingerprint replaces the entry and its flag.

`Peer` gains `FromCard bool`, true for a peer on which this side is the dialer whose relationship holds no pairing address.

`Peer.Alias` is the peer's effective alias without the fingerprint-prefix fallback: the alias it last reported when that is not empty, otherwise the alias recorded when it was added, otherwise empty. `Peer.DisplayAlias()` returns `Peer.Alias`, or the rendered fingerprint prefix when that is empty, and equals what `Alias` returns for the peer; [broker](design-broker.md) shows and matches a peer only through it.

`RemoveStaleTemps` removes, in `dir` only, the files whose names match `.peers.json.tmp-<16 hex digits>` or its decimal fallback `.peers.json.tmp-<digits>`, `.peers-observed.json.tmp-<16 hex digits>` or its decimal fallback, `.identity.key-<digits>` and `.identity.crt-<digits>`, the temporary names this package's atomic writes create; it removes no other name and nothing recursively, and returns the first error other than not-exist after trying all. `broker` calls it at startup before opening the identity and peer table, when a temporary file present while the account lock or the lock on P is held belongs to a dead process (`REQ-broker-config-141`).

`PairConn` is a TLS connection `link` hands to the handshake; `pairing` only sends and receives raw frames through it and does not parse link frames:

```go
type PairConn interface {
    PeerFingerprint() Fingerprint
    PeerPublicKey() []byte
    RemoteAddr() string
    // ProtocolVersion is the link protocol version this connection uses; pairing writes it into the request and compares it at the acceptor.
    ProtocolVersion() uint32
    Send(ctx context.Context, kind uint32, payload []byte) error
    Receive(ctx context.Context) (kind uint32, payload []byte, err error)
    Unread(kind uint32, payload []byte)
    Close() error
}
```

When `link` implements `PairConn` and `Transport` it must satisfy the following contract:

- `ProtocolVersion` returns the link protocol version that `Link` actually uses, including a test-injected override. Pairing happens before the link's `Hello`, there is no separate pairing version constant, and pairing frames are covered by the link version.
- Acceptor path: after `link` recognizes the first frame as `PairRequest` (kind 100) it hands the connection to `Accept`. The adapter must make `Accept`'s first `Receive` return this frame, either by pre-seeding the first frame when constructing the adapter or by buffering and replaying it.
- `Send` and `Receive` listen to the given context's `Done()` and return `ctx.Err()` when it is cancelled or expires. A pairing's 10-second deadline relies on this to break a blocked read or write.
- `RemoteAddr` returns the peer's `host:port` for a direct connection and, for a relayed one, `relay://<host:port>` of the relay, followed by `#<dialer tag>` when the relay client accepted the connection. `pairing` uses it to derive the source for rate limiting and audit merging: a /32 for IPv4, the /64 for IPv6, an IPv4-mapped IPv6 address handled as IPv4 with the zone removed, the whole relayed remote address, dialer tag included, for a relayed connection, whose relay is the part before `#`; an address from which no IP can be parsed and that is not a relay source goes into one unknown source, and sets no merge key.
- `PairDial` checks `expect` inside the TLS handshake, and for a relay address also the rendezvous id, before presenting this side's certificate, and returns `*EndpointMismatchError` when the check fails; the endpoint then has received neither the certificate nor a frame.
- `PairDial` wraps the error with `ErrDialFailed` when dialing itself fails, relay client errors included, keeping the wrapped error reachable with `errors.As`, and returns `run`'s error as-is. `Connect` maps an error wrapping `ErrDialFailed` to `ErrPeerUnreachable` and keeps the wrapped error reachable, returns `*EndpointMismatchError` as described in "Initiator", and returns the rest as-is or handles them as a `PairingError`.
- After `run` returns nil the connection belongs to `PairDial`: it sends the initiator's link `Hello` on the same connection and then turns the connection into a link. `Connect` does not send `Hello` itself.
- After sending `PairDone`, `Accept` reads the next frame, requires kind 1 (the link's `Hello`), then puts the same frame back with `Unread` before committing the peer, so `link` can read it again. Another kind is treated as a protocol error.
- `Close` is callable repeatedly. When `run` returns an error, `PairDial` closes the connection, and `Connect` also closes it on the error path.

A one-time pairing key is an 80-bit random number the system generates, encoded as 16 characters, grouped in fours separated by `-`, with the alphabet Crockford Base32's `0123456789ABCDEFGHJKMNPQRSTVWXYZ` ([REF-crockford-base32](../../references.md)), for example `K7QF-2M9X-HT4C-PWZ3`. A pre-provisioned static key is the value of the configuration key `pairing.static_key`, 16 to 128 characters. Both keys are used as-is in the handshake, case-sensitively; the pre-provisioned static key does not follow the one-time pairing key's grouping format and alphabet.

`CreateOneTimeKey`'s `shown` is the display spelling of each item of the local advertised address list, in the order Creating a Pairing Key gives, in the form `buildbox(192.168.1.10:17443)`, `buildbox([2001:db8::1]:17443)` or `buildbox(relay://relay.example.net:17444/<rendezvous id>)`: outside the parentheses is the system hostname `config` gives, inside is the spelling of this item's `Addr`, that is `host:port` for a direct item and the relay address for a relay item. The relay items are those `config` puts in the advertised address list, one per relay this Broker is set to register at, whatever their [relay state](../../glossary.md). The display is not part of the key and is not bound to it (`REQ-broker-pairing-028`, `REQ-broker-pairing-044`).

`Connect`'s `address` has four spellings: `address:port`, a relay address `relay://<host:port>/<rendezvous id>`, and either of them inside the `hostname(...)` shown by the acceptor when creating a key. In the parenthesized form, only the part inside the parentheses is used for dialing; the hostname part, once read, is returned to the caller as `shownHost` for display only, and is not used for dialing, does not take part in identity, and is not recorded as a candidate address. A direct address is an IP address or domain name, an IPv6 address in brackets, and the port cannot be omitted; a relay address is valid when [relayaddr](design-relayaddr.md) parses it. A host made entirely of numeric parts, each of which is all decimal digits or starts with `0x`, that is not a canonical IPv4 or IPv6 address is rejected as an invalid address.

An alias consists of letters, digits, `.`, `-`, `_`, length 1 to 24 (`REQ-broker-pairing-037`). The local self-reported alias comes from `config`: it takes the configured `broker.alias`, otherwise the default alias derived from the hostname and account, in the form `buildbox` for the system form and `buildbox.alice` for the user form, and `runner1.ci-3f9a2c` for an embedded Broker, whose alias [config](design-config.md) derives from the user form's alias and the first 6 hexadecimal digits of the fingerprint (`REQ-broker-pairing-002`, `REQ-embedded-broker-014`).

`Peer.AddressListRefused` is true while the latest advertised address list this peer sent was refused and no later list from it has been adopted. It is kept in memory only: a restart clears it, and pairing again or unpairing clears it.

## Dependencies

`pairing` references `config` to read the alias, the system hostname, this side's advertised address list, the pre-provisioned static key, the data directory's location and whether records stay in memory, the advertised address caps and the various limits, and to hand it pairing and address-list events to write into the audit log; it references `relayaddr` to parse relay addresses. It does not reference `link`, `directory` or the relay client: dialing for the handshake and closing the link for unpairing are injected by `broker` through the `Transport` interface, the held cards through `CardIndex`, and whether a relay registration is held through `SetRelayRegistered`; `link` and `directory` reference this package, the direction matching the module dependency graph.

## UML Diagrams

The diagram below is one pairing handshake. `PairRequest` carries the initiator's nonce, the lookup tag and the protocol version the initiator uses; the lookup tag is computed from the pairing key, this nonce and the initiator's fingerprint, and the acceptor uses it to find which key the initiator used, the formula being in Core Data Structures. The initiator writes the peer table after receiving `PairDone`; the acceptor, after verification passes, first records the other side as a pending entry, writing the peer table only when it receives the initiator's first `Hello` on the same connection. The acceptor's reply carries its advertised address list, and the initiator's `PairConfirm` carries the initiator's, sent only after it verified `mr`. The initiator carries its own alias in `PairConfirm` only after verifying `mr`. An ephemeral Broker adds its declaration beside the alias in `PairChallenge` or `PairConfirm`; the authentication codes do not cover it.

The acceptor compares the protocol version first and replies `PairReject` when they differ; it also replies `PairReject` and closes the connection when no matching key is found, the key has expired, the attempt count exceeds the limit, or verifying `mi` fails. When the handshake exceeds the deadline it only closes the connection without sending a frame. The initiator gets `pairing_rejected` on receiving `PairReject` or on the connection being closed before `PairDone`, the explanation beginning with `Not connected`; the initiator's own local handshake timeout is likewise mapped to `pairing_rejected`. When the dial carried an expected identity that the endpoint failed, no frame of this diagram is sent.

```mermaid
sequenceDiagram
    participant I as Initiator pairing
    participant R as Acceptor pairing
    Note over I,R: TLS established through link, expected identity checked in the handshake when one exists
    I->>R: PairRequest (initiator nonce ni, lookup tag, protocol version)
    R->>R: compare the protocol version first, then determine the key by the lookup tag from the one-time pairing keys, expired-key records and the pre-provisioned static key
    alt protocol versions differ, or no matching key, key expired or attempts too frequent
        R->>I: PairReject (version incompatible, key invalid, key expired or try later)
        R->>R: close the connection
    else key found
        R->>I: PairChallenge (acceptor nonce nr, acceptor alias, acceptor's advertised address list, authentication code mr, ephemeral declaration)
        I->>I: verify mr with the key, adopt or refuse the address list, read the declaration
        I->>R: PairConfirm (authentication code mi, initiator alias, ephemeral declaration, initiator's advertised address list)
        R->>R: verify mi with the current key
        alt verification fails
            R->>I: PairReject (verification failed)
            R->>R: close the connection
        else verification passes
            R->>R: invalidate the one-time key, record the pending entry with the initiator's declaration and address list
            R->>I: PairDone
            I->>I: write the peer table, this side is the dialer, record the candidate addresses
            I->>R: Hello (same connection)
            R->>R: commit the entry, write the peer table, this side is the acceptor, record the initiator's list
        end
    end
```

## Core Data Structures

The pairing handshake frames:

| Frame | kind | Class | Content |
|---|---|---|---|
| `PairRequest` | 100 | state frame | Initiator nonce ni, lookup tag, protocol version |
| `PairChallenge` | 101 | state frame | Acceptor nonce nr, acceptor alias, acceptor's advertised address list, authentication code mr, ephemeral declaration (field 5) |
| `PairConfirm` | 102 | state frame | Authentication code mi, initiator alias, ephemeral declaration (field 3), initiator's advertised address list (field 4) |
| `PairDone` | 103 | state frame | No payload |
| `PairReject` | 104 | state frame | Rejection reason: key invalid, key expired, verification failed, try later or version incompatible |

The pairing handshake frames are all state frames, carrying no request id and producing no reply. The on-wire rejection reasons are only key invalid, key expired, verification failed, try later and version incompatible; a handshake timeout and a card mismatch are not on-wire reasons, judged by the initiator locally.

The ephemeral declaration is a `bool ephemeral`, field 5 of `PairChallenge` and field 3 of `PairConfirm`, sent with the sender's proof inside the link's TLS; the authentication codes do not cover it, and `PairRequest` carries none. The initiator reads the acceptor's flag from `PairChallenge`, and the acceptor reads the initiator's flag from `PairConfirm` before committing. Adding the fields raises no protocol version: a Broker of an earlier release ignores the unknown field and stores the peer as before, and an absent field reads as false ([ADR-ephemeral-peer](../../adr/adr-ephemeral-peer.md), `REQ-embedded-broker-017`).

The initiator's advertised address list is `repeated AdvertisedAddress advertised_addresses`, field 4 of `PairConfirm`, the same message as in `PairChallenge`, sent inside the link's TLS after the initiator verified `mr`; the authentication codes do not cover it, as they cover neither alias. The acceptor reads it after verifying `mi` and counts and adopts or refuses it as it would a list in `Hello`. Adding the field raises no protocol version: a Broker of an earlier release ignores it, and an absent field reads as an empty list (`REQ-broker-pairing-089`).

| Structure | Content | Storage |
|---|---|---|
| Identity | Ed25519 private key and self-signed certificate, the certificate carrying no hostname | `identity.key`, `identity.crt` in the data directory; memory only, new at every start, when the configuration keeps records in memory |
| Peer relationships | Each peer's fingerprint, public key, this side's role, pairing time, the alias when added (the alias its card carried, or the alias in `PairChallenge` or `PairConfirm` at pairing, only when it meets the alias rules), and the recorded addresses: for a peer this side paired with as the dialer, the address dialed at pairing (source `pairing`) and the advertised address list the acceptor told in `PairChallenge` when adopted (source `recorded`); for a peer this side accepted at pairing, the advertised address list the initiator told in `PairConfirm` when adopted (source `recorded`) and no pairing address; for a peer added from its card, whichever this side's role, the card's list (source `recorded`) and no pairing address. The `ephemeral` flag, set from the other side's declaration when the pairing commits, is kept in memory only | `peers.json` in the data directory, holding no ephemeral entry; written only by a pairing commit, `AddFromCard` and `Unpair`; memory only when the configuration keeps records in memory |
| Peer observations | For each persisted peer: the alias it last reported, and, whichever this side's role, the `peer` list (the one the peer tells in `PairChallenge`, `PairConfirm`, `Hello` and `PeerInfo`) and the `card` list of candidates and the last address over which this side opened a link with it | `peers-observed.json` in the state directory, used when present; an entry whose fingerprint `peers.json` does not hold is ignored and left out of the next write; memory only for an ephemeral peer and when the configuration keeps records in memory |
| Refused address lists | The fingerprints of the peers whose latest advertised address list was refused | Memory only |
| One-time pairing key table | Key, creation time, verification-failure count | Memory only |
| Expired-key records | Time-expired one-time pairing keys and their retention deadline (the expiry instant plus 24 hours); used only to compute the lookup tag, not for verification, at most 64, dropping the earliest deadline first when exceeded | Memory only |
| Pairing attempt counter | The number of requests in the current minute that matched neither a one-time pairing key nor an expired-key record nor, from a direct source, the pre-provisioned static key, counted separately by source, by relay for relayed sources, and as a total across all sources; the source is IPv4 /32, IPv6 /64 or the whole relayed remote address `relay://<host:port>#<dialer tag>` for a relayed connection, its relay the part before `#`, and an address from which no IP can be parsed going into one unknown source; the whole table is cleared when the minute changes | Memory only |
| Pending entry | The other side's information that the acceptor has verified and not yet received the initiator's `Hello` for | Memory only, lasting as long as the connection carrying the handshake |

The data directory's location is given by `config` by deployment form: for an embedded Broker it is the persistence directory, and without one there is no data directory and `config` reports `PathSet.InMemory`. The observations live in the state directory `config` gives, `P/state` for a persistence directory. Each system or user Broker instance on one host has its own data directory and thus its own identity and peer table; an embedded Broker has its own identity and peer table, in memory or in its persistence directory. A fingerprint is the SHA-256 of the certificate's public key information, shown as hex; neither the listen address nor the advertised address takes part in identity. When a peer reports an alias that does not meet the alias rules, the peer table stores a normalized value as the observed alias, not the original: characters outside the alias character set are replaced by `-`, then the result is truncated to 24 characters and may be empty; such an alias is not recorded with the relationship. A peer whose observed alias is empty is shown under the alias recorded when it was added, and one with neither under its fingerprint prefix. The pre-provisioned static key is not in the data directory, only in the configuration file; an embedded Broker holds no pre-provisioned static key, and one written into its persistence directory's `config.yaml` is ignored ([config](design-config.md)).

Candidate addresses are stored separately by source, each source keeping only the most recently adopted list, of type `[]config.AdvertisedAddr` with direct and relay items. Two sources are recorded with the relationship in `peers.json`: `pairing` is the address dialed when this side initiated pairing, a direct item or a relay item, and `recorded` is the advertised address list the other side told in `PairChallenge` or `PairConfirm` when adopted, or the list of the card the peer was added from. Two are observations in `peers-observed.json`, with the last connected address: `peer` is the advertised address list the peer last told, in `PairChallenge` or `PairConfirm` at pairing and later in `Hello` or `PeerInfo`, whichever its role, and `card` is the list the peer's card in the directory carries. Each list holds at most 8 direct items (`config.MaxDirectAdvertised`) and at most 4 relay items (`config.MaxRelayAdvertised`).

A received list is first counted by kind as received, before any item is validated, and items of a kind this version does not recognize are not counted. A list from the peer, whichever its role, with more than 8 direct items or more than 4 relay items is refused as a whole: none of its items is recorded, no item is truncated, and the pairing or link it arrived on is unaffected. A list refused in `PairChallenge` or `PairConfirm` leaves the `recorded` source and the observed `peer` list empty for that peer; a list refused in `Hello` or `PeerInfo` leaves the previous `peer` list in place. A card over the same caps never reaches this package, since [directory](design-directory.md) treats the card as invalid. Within an adopted list, items of an unrecognized kind, a direct item whose `Addr` is not a legal `host:port`, and a relay item that `relayaddr` does not parse are skipped when recording, not stored and not used for dialing, while the rest of the list is recorded as usual ([ADR-advertised-address](../../adr/adr-advertised-address.md)). A direct item's `Addr` follows the same rules as the address used for dialing when initiating pairing: the host is an IP address or domain name, an IPv6 address in brackets, the port a decimal number from 1 to 65535; the display spelling `hostname(address:port)` is not accepted. A domain name is split by `.` into labels, each 1 to 63 ASCII letters, digits, `-` or `_`, not starting or ending with `-`, the whole name at most 253 bytes; a fully qualified name may carry one trailing `.`, dropped during validation, and two trailing dots leave an empty label, rejected as invalid. `config` judges `broker.advertise` and `broker.advertise_extra` by the same rule, so a configuration that does not meet it is rejected when loading and does not wait to be dropped when recording into the peer table.

`Candidates` returns the direct addresses (`host:port`) merged and deduplicated by canonical form in the order observed `peer`, observed `card`, `recorded`, `pairing`, followed by the relay addresses merged and deduplicated by canonical relay address in the same source order, with unrecognized-kind items skipped, the addresses among them that come from the `recorded` or `pairing` source, which `link`'s startup test passes, a relay address among them only when its relay is usable ([link](design-link.md) "The Startup Dial"), and which `peers.json` keeps when the state directory is lost, and the last connected address, direct or relay, empty while the state directory holds none, for every peer whichever this side's role. `link` dials a peer's candidates in every round when this side is the dialer, and only in its startup dial and on `Redial` when this side is the acceptor; the side that opened a relayed link also probes the peer's direct candidates while that link is established ([link](design-link.md)). A peer on which this side is the acceptor has no `pairing` source. Pairing again replaces the recorded addresses, the observed `peer` list and the last connected address with this pairing's, whichever role this side then takes; it keeps the observed `card` list when this side becomes the dialer and clears it when this side becomes the acceptor, as steps 5 of "Initiator" and 6 of "Acceptor" say.

`peers.json` is written without ephemeral entries, and a change that touches only an ephemeral entry, such as an observed alias, address or connection, writes nothing. A new pairing with the same fingerprint replaces the entry and its flag: replacing a persisted entry with an ephemeral one rewrites `peers.json` without it, and replacing an ephemeral entry with a persisted one writes it. When the configuration keeps records in memory, no entry is written at all.

### Stored Formats

`peers.json`:

```json
{"version":1,"peers":[{"fingerprint":"<64 lowercase hex>","public_key":"<base64>","role":"dialer","paired_at":"<RFC 3339>","alias_when_added":"ci-runner","addresses":{"pairing":"relay://relay.example.com:7443/<rendezvous id>","recorded":[{"kind":"relay","addr":"relay://relay.example.com:7443/<rendezvous id>"}]}}]}
```

`role` is `dialer` or `acceptor`; `addresses` is present when the peer has a recorded address, whichever this side's role; `addresses.pairing` only when this side initiated the pairing. `alias_when_added` is present when an alias was recorded: the alias the card carried when the peer was added from it, or the alias in `PairChallenge` or `PairConfirm` when it was paired, only when it meets the alias rules. Pairing again or adding the card again replaces it; a link never writes it. A value that does not meet the alias rules is ignored when the file is read and left out when a management operation next writes the file. A file written by an earlier release holds no `alias_when_added`, so its peers are shown under their fingerprint prefix until they report their alias over a link. A file written by an earlier release, which also holds `alias`, `local_alias`, `retired_aliases`, `last_connected` and `addresses.acceptor` and `addresses.card`, is read for the members above and its other members are ignored and left out when a management operation next writes the file; no other change is made to it. Such a file holds no `addresses.recorded`, so an upgraded dialer dials only the pairing address until the peer tells its list again over a link, and a dialer whose pairing address no longer reaches the peer has to pair again or add the peer's fresh card (`REQ-broker-config-173`). An acceptor upgraded from such a file holds no address of its dialer until the dialer tells its list over a link, so its startup dial has nothing to try until then.

`peers-observed.json`:

```json
{"format":1,"peers":[{"fingerprint":"<64 lowercase hex>","alias":"ci-runner","peer":[{"kind":"direct","addr":"192.0.2.10:17443"}],"card":[],"last_connected":"192.0.2.10:17443"}]}
```

A file that cannot be parsed, or whose `format` is not 1, is logged at error level and read as empty, and the next write replaces it, as `directory.json` is handled.

Computing the authentication code and lookup tag, `‖` meaning concatenation:

```
lookup tag = the first 8 bytes of HMAC-SHA256(key, "peers pair hint" ‖ ni ‖ initiator fingerprint)
mr = HMAC-SHA256(key, "peers pair responder" ‖ ni ‖ nr ‖ acceptor fingerprint ‖ initiator fingerprint as seen by the acceptor)
mi = HMAC-SHA256(key, "peers pair initiator" ‖ ni ‖ nr ‖ initiator fingerprint ‖ acceptor fingerprint as seen by the initiator)
```

`ni`, `nr` and the nonce in the link `Hello` are each 32 bytes. The initiator fingerprint in the lookup tag is the initiator's own; the acceptor recomputes the tag with the initiator fingerprint it saw in this TLS connection, for one-time pairing keys, expired-key records and the pre-provisioned static key alike. A party forwarding another's tag presents its own certificate, the recomputation does not match, no key matches, and it only counts as key invalid against its own source's attempt counter.

When each side verifies, it replaces the two fingerprints in the other's formula with the values from its own view: the other's fingerprint it sees, and its own fingerprint. When the connection is split midway into two segments presenting different certificates, the two views are inconsistent and verification fails. The two authentication codes have different labels, so one side's code cannot serve as the other's. A relay that joins a relayed connection only carries the TLS records between the two Brokers, so both sides see each other's real fingerprints and the codes match as on a direct connection.

## Core Algorithms and Flows

### Worked Example

Broker A listens on every address under the default configuration, its system hostname is `hostA`, the default-route interface address is `192.0.2.10`, and its advertised address list is only `192.0.2.10:17443`; Broker B sits behind NAT and A cannot reach B. B holds no card for `192.0.2.10:17443`. A's user creates a one-time pairing key and gives the shown address and key to B's user, and B's user initiates pairing with them.

| Step | Event | A's key table | A's peer table | B's peer table |
|---|---|---|---|---|
| 1 | A calls `CreateOneTimeKey`, gets key `K7QF-2M9X-HT4C-PWZ3` and shows `hostA(192.0.2.10:17443)` | `K7QF…`, 0 failures | empty | empty |
| 2 | B calls `Connect` with `address` `hostA(192.0.2.10:17443)`, takes the address inside the parentheses; the host is a globally routable address, `CardIndex` returns no card for it, so the dial has no expectation; B establishes TLS through the injected `PairDial` | unchanged | empty | empty |
| 3 | B sends `PairRequest`; A finds `K7QF…` by the lookup tag, computes `mr` and replies `PairChallenge` with advertised address list `192.0.2.10:17443` | unchanged | empty | empty |
| 4 | B verifies `mr` and passes, the list holds one direct item and is adopted, B sends `PairConfirm` with its own advertised address list, empty | unchanged | empty | empty |
| 5 | A verifies `mi` and passes, deletes the key, records B as pending | empty | empty, B pending | empty |
| 6 | A replies `PairDone`, B writes A | empty | empty, B pending | A, this side is the dialer; in `peers.json` the `pairing` address `192.0.2.10:17443` and the `recorded` list holding it; in `peers-observed.json` the `peer` list holding it and the last connected address the same |
| 7 | B sends `Hello` on the same connection; A commits B on receiving it and the connection becomes a link | empty | B, this side is the acceptor; no candidate addresses | A |

`hostA` appears only as `shownHost` in B's pairing result for B's user to check, and does not enter B's peer table. A records the list B told in `PairConfirm`, empty here because B neither listens on an address A can be given nor registers at a relay; after the link goes down only B reconnects in, and A, holding no address of B, has nothing to dial at startup. A again gives the advertised address list in the `Hello` at step 7, the same as in `PairChallenge`, so B's candidate addresses are unchanged.

Had B held a card of public Broker P listing `192.0.2.10:17443` with P's fingerprint, step 2 would have passed P's fingerprint to `PairDial` as the expectation; A's certificate would have failed the check inside the TLS handshake before B presented its own, A would have received no frame, and `Connect` would have returned `pairing_rejected` naming P's alias and fingerprint, with neither side storing the other.

Any failure at A before it receives B's `Hello` leaves A's peer table unchanged. When `PairDone` is lost, B has not written A, A discards the pending B when the connection closes, and neither side has the other; B's user sees the failure, A's key has been invalidated, and A's user creating a new key lets B initiate again. When `PairDone` arrives but B's `Hello` does not, B has A but A does not have B; when B's `Hello` arrives and A's commit fails the result is the same, B has A and A does not have B. Both cases make the two sides inconsistent: B's later dialing is rejected by A, and B's user pairing again recovers. On a commit failure A keeps no pending entry and the existing link is unchanged.

### Creating a Pairing Key

`CreateOneTimeKey` creates only a one-time pairing key, and this package creates no other key (`REQ-broker-pairing-025`). A Broker whose listen address is configured empty and that holds no relay registration cannot be dialed by the other side, creates no key and returns `ErrNotListening`, which `broker` maps to `invalid_argument`, and [mcpserver](design-mcpserver.md) adds a hint after the error, requiring the user to obtain the key from the other host's user outside peers and then initiate pairing with `connect_broker`, not requesting a key from another agent (`REQ-broker-pairing-036`). Whether a relay registration is held is the answer of the function installed by `SetRelayRegistered`, true when at least one configured relay is in the registered relay state; a Broker whose listen address is empty creates a key while that holds, and its `shown` then holds only relay items (`REQ-broker-pairing-041`). A Broker that listens creates a key whatever its relay states. An embedded Broker's listen address is always empty, so it creates a key only while it holds a relay registration, and otherwise returns `ErrNotListening`, which `broker` maps with the text [broker](design-broker.md) gives for it (`REQ-embedded-broker-005`).

A one-time pairing key expires when the validity chosen at its generation has passed: 10 minutes when none is chosen, otherwise a duration greater than zero and at most 24 hours, with no rounding, so the expiry is exactly the generation time plus that validity. The validity is chosen per key and is not a configuration key (`REQ-broker-pairing-006`); `CreateOneTimeKey` returns `ErrInvalidLifetime` for a negative value or one above the maximum and generates nothing. An expired key is moved out of the key table into the expired-key records and kept for 24 hours then deleted. A key invalidated by one successful use or by reaching the verification-failure cap is deleted directly with no record kept. Several unexpired keys can coexist at one time.

The display in the result comes from the advertised address list and system hostname `config` gives, see External Interface Contract. When the advertised address list is empty while the Broker is listening, that is neither an advertised address containing a host is configured, nor a default route exists, nor a relay is set to register, the key is created as usual with `shown` empty, and [mcpserver](design-mcpserver.md) says there is no showable address and the user must tell the other side the connection address (`REQ-broker-pairing-028`).

`shown` follows the order of the advertised address list, whose direct items precede its relay items, except in one case: a Broker that listens, shows no directly reachable direct item and shows at least one relay item shows its relay items first, in list order, and then its direct items, in list order, so that the first address, which the connect prompt's command uses, is one the other host can reach (`REQ-broker-pairing-065`). A direct item is directly reachable under the rule that decides whether the card check applies to a pairing address (Initiator, step 2; `checkedPairingAddress`): its host is a globally routable IP address, or a domain name other than `localhost`, a single-label name or a name under `.localhost`, `.local` or `.home.arpa`. A Broker cannot test whether another network reaches one of its addresses, and a private address or a local name never names one host from every network. The order is decided from the advertised address list at the time of the call, not from relay states, so a change of `broker.advertise` applies to the next key. A Broker that does not listen shows relay items only.

### The Pre-Provisioned Static Key

The configuration key `pairing.static_key` takes effect once it has a value and is not enabled when empty ([ADR-static-pairing-key](../../adr/adr-static-pairing-key.md), `REQ-broker-pairing-008`, `REQ-broker-pairing-009`). Its value is read from `config`'s current value only after a request passes the frequency checks: a request that matches a one-time pairing key, hits an expired-key record or is rejected by frequency reads it not at all. This package keeps no separate copy; the next handshake after a configuration reload judges by the new value, with no restart; deleting or replacing it affects only later handshakes, the peer table is unchanged, and a peer already paired with it is still a peer (`REQ-broker-pairing-032`, `REQ-broker-pairing-033`). It can be used for any number of pairings and does not expire; verification failures are not counted, only limited by the pairing attempt rate. Verifying `mi` still rereads the current value. Its length validation, its not being modifiable through a tool and its value not returned on read are `config`'s responsibility (`REQ-broker-pairing-029` to `REQ-broker-pairing-031`).

### Initiator

1. Parse `address` to get the dialing address, direct or relay, and, possibly, a hostname. When the spelling is invalid, return `invalid_argument`.
2. Build the expected identity. For a direct address whose host is a domain name or a globally routable IP address, call `CardIndex.CardsByAddress` with the canonical address (`CanonicalAddress`); when it returns cards, their fingerprints are the expectation. An IP address counts as globally routable unless, after an IPv4-mapped IPv6 address is unmapped, it is unspecified, loopback, link-local, multicast, private (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), unique-local (`fc00::/7`) or in the shared address space `100.64.0.0/10`; such an address can denote different hosts in different networks, so a card listing it says nothing about the host this Broker reaches there. A domain name is not checked when it is `localhost`, has a single label, or lies under `.localhost`, `.local` or `.home.arpa`, compared without letter case and with one trailing dot removed; such a name is resolved by each host or each local network on its own. A relay address takes no card expectation, since `link` checks the rendezvous id, which the target's fingerprint determines.
3. Establish a connection to that address through `PairDial` with the expectation.
4. Send `PairRequest`; receive `PairChallenge`, verify `mr`; count the advertised address list in it by kind and adopt or refuse it, as in Core Data Structures. Read the acceptor's ephemeral declaration from it.
5. Send `PairConfirm`, carrying this side's ephemeral declaration and this side's advertised address list from `config`, relay items included, and after receiving `PairDone` commit the entry to the peer table: this side is the dialer, the entry's ephemeral flag is the acceptor's declaration; the recorded pairing address is this connection's address, a direct or a relay item, and the recorded list is the list in `PairChallenge` when adopted and empty when refused, both written to `peers.json`; the observed `peer` list starts as that same list and the last connected address as this connection's address, both written to `peers-observed.json`. When the other side's fingerprint is already in the table it is overwritten, the role redetermined by this pairing; the observed `card` list is kept, and the alias is the one in `PairChallenge`, normalized as in Core Data Structures. The alias in `PairChallenge`, when it meets the alias rules, is also recorded with the relationship in `peers.json` as the alias when added, replacing the earlier one. The refusal flag is set when the list was refused and cleared otherwise.

When `PairDial` returns `*EndpointMismatchError` without a relay, the card check failed: `Connect` returns `*PairingError` with reason card mismatch, whose text begins `Not connected: the Broker at <address> presented fingerprint <fingerprint>, which matches no card this Broker holds for that address`, then names the alias and fingerprint of each held card's publisher for that address, and states that a card is reported by its publisher, stays valid until 7 days after its publisher last renewed it, and that pairing with this address succeeds once this Broker holds the card of the Broker at that address or once the cards it names expire (`REQ-broker-pairing-023`). No parameter and no later call completes such a pairing ([ADR-card-mismatch-fails-pairing](../../adr/adr-card-mismatch-fails-pairing.md)). When it returns `*EndpointMismatchError` with a relay, `Connect` returns that error; it stands for the reason "endpoint reached through the relay is not the Broker the address names". A failure at the relay comes back wrapped with `ErrDialFailed`, and `Connect` returns it as `ErrPeerUnreachable` with the relay client's error reachable through `errors.As`, which `broker` turns into the reason the relay client gives. `Connect` makes one dial and retries none of these failures, including a relay's refusal for a limit (`REQ-relay-051`).

The initiator does not skip the handshake because the other side's fingerprint is already in the peer table.

### Acceptor

0. Compare the protocol version in `PairRequest` with the link protocol version this connection uses; when unequal, including an unfilled 0, reply `PairReject` (reason version incompatible) and close, not counting toward the pairing attempt counter, and write audit `version incompatible`, using the source as the merge key like a rate-limit failure (see "The Audit Writer" below). The version comparison precedes looking up any key, so two sides of different versions do not misreport an incompatible version as an invalid key.
1. Compute the lookup tag for each unexpired one-time pairing key in the key table, and use it when one matches the request; such a request does not count toward the pairing attempt counter.
2. When no one-time pairing key matches, compute the lookup tag for the expired-key records, and on a match reply `PairReject` (reason key expired) and close; such a request neither counts toward the pairing attempt counter nor is limited by it.
3. When no expired-key record matches either, check the pairing attempt counter: when this source this minute has reached `pairing.max_attempts_per_minute`, when the source is relayed and all sources of its relay this minute have reached four times it, or when all sources this minute combined have reached ten times it, reply `PairReject` (reason try later) and close, not counting. When no limit is reached, add one to this source's count, to its relay's count for a relayed source, and to the total, then compute the lookup tag for the configured pre-provisioned static key. On a match from a direct source the count is cancelled and the key used; on a match from a relayed source the count stays and the key is used; with no match reply `PairReject` (reason key invalid) and close. Because the count happens before the static key is read, when a direct source is exactly one short of the cap, a concurrent static-key request may be temporarily judged try later, recovering on the next request. The factors four and ten are fixed and are not configuration keys. The relay computes the dialer tag and can give every dial a new one, so the count per relay is what bounds a relay, while the count per relay and tag keeps one relay user from using up the attempts of the others; attempts through one relay do not exhaust another relay's or a direct source's count (`REQ-broker-pairing-043`).
4. Compute `mr` and reply `PairChallenge` carrying this side's advertised address list from `config`, relay items included, and this side's ephemeral declaration; receive `PairConfirm` and verify `mi`. Verification rereads the current key: a one-time pairing key must still be in the key table, and the pre-provisioned static key must still be `config`'s current value. A one-time pairing key that has expired at verification time replies `PairReject` (reason key expired) and closes, not counting a failure. A verification failure replies `PairReject` (reason verification failed) and closes; if the match was a one-time pairing key, its failure count is incremented and it is invalidated after reaching `pairing.max_failures`.
5. Verification passes: the one-time pairing key is invalidated immediately; the alias, the ephemeral declaration and the advertised address list are the initiator's in `PairConfirm`, the alias normalized as in Core Data Structures and the list counted and adopted or refused as in Core Data Structures; the other side is recorded as a pending entry with that declaration and `PairDone` is replied.
6. On receiving the initiator's first `Hello` on the same connection, commit: add the entry with its ephemeral flag to the peer table, this side being the acceptor, recording the initiator's list, when adopted, as the recorded list in `peers.json`, the alias in `PairConfirm`, when it meets the alias rules, as the alias when added in `peers.json` and as the observed `peer` list in `peers-observed.json`, and setting the refusal flag when it was refused; when the other side's fingerprint is already in the table it is overwritten, the role redetermined by this pairing, the recorded addresses and every observation but the alias replaced by this pairing's, and the same peer's existing link closed. When the connection closes before that or the handshake exceeds the deadline, the pending entry is discarded and the peer table and the existing link are unchanged.

One pairing handshake, from sending or receiving `PairRequest` until the acceptor commits, is bounded at 10 seconds overall. The acceptor past the deadline only closes the connection without sending a frame; the initiator's timeout is judged locally and mapped to `pairing_rejected`.

The lookup tag is computed from the key, this handshake's nonce and the initiator's fingerprint. A party guessing keys against the acceptor gets no authentication code on a wrong guess and can only stop at "no matching key"; this kind of guessing against the pre-provisioned static key is limited by the per-minute attempt count, while a one-time pairing key has 80 bits of randomness and needs no such limit. When the dial has an expected identity, through a relay or to an address a held card covers, the lookup tag is sent only to an endpoint that passed the check. When it has none, the tag is sent before the other side is verified: if the initiator connects to a party that is not the intended acceptor, for example because the address is wrong or the domain is hijacked, that party can take the lookup tag to brute-force the pre-provisioned static key offline, not limited by the attempt count ([ADR-static-pairing-key](../../adr/adr-static-pairing-key.md)); a one-time pairing key's randomness makes such brute force infeasible. The tag is bound to the initiator's fingerprint, so a party forwarding another's tag gets a recomputation that does not match, receives no `PairChallenge`, and does not consume another's one-time pairing key.

### Adopting an Advertised Address List on a Link

`ObservePeerAddresses` counts the list by kind, whichever this side's role, and, when it is within the caps, records it as the observed `peer` list in place of the previous one, clears the peer's refusal flag and, when the content differs, writes `peers-observed.json`; `peers.json` is not written. When it exceeds a cap, the previous `peer` list stays, the refusal flag is set, and an `address_list_refused` audit event is written; the call returns normally and `link` carries on with the frame (`REQ-broker-pairing-049`). The flag is cleared by the next adopted list, by pairing again and by unpairing.

### Adding a Peer from a Card

`AddFromCard` takes a card [directory](design-directory.md)'s `ParseCard` verified: the signature over the card signing context and the record's raw bytes, the publisher equal to the fingerprint of the public key, the kind a card, the alias rules and the address caps; the record's version and expiry are not checked, since nothing propagates the card (`REQ-broker-pairing-072`, `REQ-broker-pairing-073`, `REQ-broker-pairing-074`). Under the peer table's lock it refuses this Broker's own fingerprint and commits an entry with the card's fingerprint and public key, the given role and the current time as pairing time; the recorded list is the card's addresses whichever the role, empty for a card with no recognized direct or relay item, and the pairing address is empty. A peer whose card held no address this side can use is committed all the same, whichever the role: `link` has nothing to dial until it learns an address, and [broker](design-broker.md) reports that no address is usable (`REQ-broker-pairing-077`, `REQ-broker-pairing-095`). An acceptor keeps that list so that it holds an address of its dialer, which `peers broker list --dir` shows and which [link](design-link.md) tries in its startup dial and on `Redial`; a persistence directory checked out with no state directory has no other address of its dialer. An existing entry with that fingerprint, ephemeral or not, is replaced with its observations, and the card's alias becomes both the alias recorded with the relationship and the observed alias. It writes `peers.json` and `peers-observed.json`, releases the lock, and returns `replaced`; on a running Broker, [broker](design-broker.md) then has `link` rebuild the link record for the peer. No audit is written here; `broker` writes `peer_added`. A dialer that dials before the other side has added this Broker's card is refused as not a peer and stops as after an unpairing on the other side (`REQ-broker-pairing-035`); `Peer.FromCard` lets `broker` word that refusal as the other side not holding this Broker yet, and adding the card again rebuilds the record and dials again, as does a redial a user asks for (`REQ-broker-pairing-076`, `REQ-broker-pairing-093`).

### Unpairing

`Unpair` first deletes that fingerprint's entry from the peer table under the lock and persists it, then rechecks under the lock whether that fingerprint has been superseded by a new pairing commit (`entrySuperseded`): when superseded, it keeps the new entry and its link and skips closing; when not superseded, after the recheck releases the lock it calls `Transport.Drop` to close that fingerprint's link. The recheck and the close are separate, so closing the link does not run under the peer table's lock. It also removes the peer's entry from `peers-observed.json`.

After the recheck judges "not superseded" and before `Drop` is sent, if a re-pairing of the same fingerprint happens to commit successfully, this new link is closed by this `Drop`. The new entry is already written to the peer table, the pairing relation unaffected; the dialer reconnecting restores the link. This package neither takes the lock again before `Drop` for this nor extends the critical section.

This window is the cost accepted for `Unpair` releasing the lock before closing the link: it covers only one check and one call between the recheck returning and `Drop` being sent. Putting `Drop` under the peer table's lock would call the injected `link` while holding the lock, violating the constraint that `pairing` calls no external component while holding its lock, and conflicting with the design purpose of `Unpair` releasing the lock before closing the link.

### Removing an Ephemeral Peer

`broker` decides when an ephemeral peer is removed: once its link has been down for longer than `link.reconnect_grace` ([ADR-ephemeral-peer](../../adr/adr-ephemeral-peer.md), `REQ-broker-pairing-067`; the timer is in [broker](design-broker.md)). It calls `RemoveEphemeral` with the peer's fingerprint and the pairing time of the entry its timer was armed for. Under the peer table's lock the call removes the entry only while it is still an ephemeral entry with that pairing time; a pairing that replaced it, ephemeral or not, leaves the new entry and its link untouched and the call reports false. After releasing the lock the call invokes `Transport.Drop`, which closes the link and ends [link](design-link.md)'s dial loop for the peer, so a dialer stops dialing it. It writes no file, since an ephemeral entry is never in `peers.json`. A later connection from the removed peer is refused as not a peer, and the two sides can only pair again. `Unpair` of an ephemeral entry deletes it from memory and writes no file.

### Recording a Peer's Alias

A peer's alias is recorded twice. When the peer is added, the alias it carries is recorded with the relationship in `peers.json` as `alias_when_added`: the card's alias for `AddFromCard`, the alias in `PairChallenge` for the initiator and the alias in `PairConfirm` for the acceptor, each only when it meets the alias rules; otherwise the entry is written without it. Pairing again or adding the card again replaces it, and nothing else writes it. `ObserveAlias` is called every time a peer's current alias is learned: the `Hello` at link establishment, and `PeerInfo` during the link's life. It stores the alias normalized as in Core Data Structures and writes `peers-observed.json` only when the stored value changes, and for an ephemeral peer nothing; `peers.json` is not written. One function computes a peer's effective alias, the observed alias when it is not empty, otherwise the alias when added, otherwise empty, and `Alias`, `PeersWithAlias`, `Peers` (`Peer.Alias`, `Peer.DisplayAlias`) and the handshake's audit and error texts all use it. Nothing else follows: no conflict is judged, no audit is written, and the peer's display addresses and sender fields show the new alias from the next time [broker](design-broker.md) renders them, while its agents' unique addresses do not change ([ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md)). The alias when added can be out of date: while the state directory holds no observation of a peer that renamed itself after it was added, the peer is shown under its former alias until its next `Hello` (`REQ-broker-pairing-096`).

### The Audit Writer

Audit events are divided by trigger source into writers. The management call's `pairing_key_created`, the initiator's `pairing_succeeded`, the initiator's `pairing_failed`, a card mismatch included, and `unpaired` are written by `broker` after the call returns, with the caller's `agent_id`; the events triggered by a peer and a link, that is the acceptor's `pairing_succeeded`, the acceptor's `pairing_failed` and `address_list_refused`, are written by `pairing`, with `Actor` and `Account` empty. A rate-limit failure and a protocol-version incompatibility, two kinds of `pairing_failed` that a stranger source can trigger repeatedly and that are not counted toward the attempt count, use the source as the merge key, written `source:<source>`: the source is the host of `PairConn.RemoteAddr()` reduced to a /32 for IPv4 or the /64 for IPv6, an IPv4-mapped IPv6 address handled as IPv4 with the zone removed, or the whole relayed remote address, dialer tag included, for a relayed connection, and no merge key when none of these can be derived. Beyond the merge key the audit log also groups by failure reason, events of the same source and same reason merging into one, with the two classes of failure of one source each recorded separately and keeping their own reason. A failure audit by the acceptor before the initiator's `mi` verification passes records only the fingerprint, not the other side's alias; verification failure, and an interrupted connection or a timeout while waiting for `PairConfirm`, all belong to this class.

`address_list_refused` carries the peer's fingerprint in `Peer`, with its alias once the peer is committed, and the fixed `detail` `advertised address list exceeds 8 direct or 4 relay items`; its merge key is `peer:<fingerprint>`, so `config` merges every refusal from one peer within its window into one record with a count, whatever the counts in the refused lists were (`REQ-broker-pairing-050`).

## Error and Failure Semantics

| Situation | What the initiator gets | The acceptor's handling |
|---|---|---|
| No key matches the lookup tag: wrong key, used key, a key invalidated by verification failure, an expired record squeezed out by the 64 cap, or expired more than 24 hours ago | `pairing_rejected`: key invalid | Reply `PairReject` (reason: key invalid), close the connection; increment the attempt counter, write audit |
| The lookup tag matches a one-time pairing key expired less than 24 hours ago, or the key has expired at verification time | `pairing_rejected`: key expired, the explanation beginning with `key expired` | Reply `PairReject` (reason: key expired), close the connection; not counted toward the attempt counter, write audit |
| The acceptor fails to verify `mi` | `pairing_rejected`: verification failed | Reply `PairReject` (reason: verification failed), close the connection; if the match was a one-time pairing key, increment its failure count; write audit |
| The initiator fails to verify `mr` | `pairing_rejected`: verification failed | None, the initiator closes the connection |
| Attempts too frequent | `pairing_rejected`: try later | Reply `PairReject` (reason: try later), close the connection; write audit, with repeated records of the same source merged by `config` |
| The initiator's protocol version differs from this side's or is unfilled | `pairing_rejected`: version incompatible, the explanation `link protocol version incompatible with the other Broker; upgrade the older Broker` | Reply `PairReject` (reason: version incompatible), close the connection; not counted toward the attempt counter, write audit `version incompatible` with the source as the merge key, repeated records of the same source merged by `config` |
| The endpoint at a card-checked direct address presents a fingerprint that matches no held card for it | `pairing_rejected`: card mismatch, naming the presented fingerprint and each card publisher's alias and fingerprint | The TLS handshake is aborted by the initiator; no frame arrives and nothing is recorded |
| The endpoint reached through a relay does not match the rendezvous id | `*EndpointMismatchError` with the relay | The TLS handshake is aborted by the initiator; no frame arrives and nothing is recorded |
| The pairing fails at the relay: relay unreachable, its certificate unverified, the API key rejected, no API key for the relay, target not registered, a limit refusal, or the relay stopped | `peer_unreachable` wrapping the relay client's error, which `broker` reports with the relay client's reason | None |
| An advertised address list in `PairChallenge` exceeds a cap | The pairing goes on; the `recorded` source in `peers.json` and the observed `peer` list are left empty and the refusal flag is set | None |
| An advertised address list in `PairConfirm` exceeds a cap | None | The pairing goes on; the `recorded` source in `peers.json` and the observed `peer` list are left empty and the refusal flag is set |
| `address` spelling invalid | `invalid_argument` | None |
| The address cannot connect | `peer_unreachable` | None |
| The other side is already a peer | Success, the entry overwritten, the role redetermined by this pairing | After receiving the initiator's `Hello`, overwrite the existing entry, the role redetermined by this pairing |
| The handshake exceeds the deadline: the initiator's own 10-second deadline elapses with no `PairReject` received | `pairing_rejected`: handshake timed out | Only close the connection without sending a frame; discard the pending entry |
| The connection closes before `PairDone` with no `PairReject` received, and the initiator's own 10-second deadline has not elapsed | `pairing_rejected`: not connected | None |

The initiator judges failure in the following order: a failure of the dial itself, an endpoint mismatch included, comes before any frame; having received a `PairReject`, it maps the frame's reason to `pairing_rejected`; having received none, on the connection closing before `PairDone` it decides the explanation by its own 10-second deadline, using "handshake timed out" when elapsed and "not connected" when not.

Raising the protocol version from 1 to 2 is the first meaning-changing raise and has one unavoidable asymmetry. When an old initiator connects to a new acceptor, the new acceptor replies "version incompatible", but the old initiator does not recognize reason 5 and reports a protocol error, so the user sees `protocol error: unknown PairReject reason 5`; conversely, when a new initiator connects to an old acceptor, the old acceptor does not recognize `PairRequest`'s field 4 and looks up the key in the old way, so it replies "key invalid" and the user sees `Not connected: pairing key is invalid`. After this, both sides do the comparison above for a version raise, reporting version incompatibility at the pairing stage and no longer having "pairing succeeds but the link cannot be established".

`Connect` is not idempotent for the same one-time pairing key: the key is invalidated after the first success. `Unpair` is idempotent. Except when the initiator has received `PairDone`, on pairing failure neither side saves the other's identity (`REQ-broker-pairing-011`). The initiator saves the acceptor right after receiving `PairDone`, while the acceptor saves the initiator in neither the case where `Hello` does not arrive nor the case where the later commit fails. The initiator's later redial is rejected by the acceptor as a non-peer and can only pair again.

`PairingError` is the only error type carrying a reason; `EndpointMismatchError` carries the presented fingerprint and the relay; the other errors are package-level sentinels, and a caller judges them all with `errors.Is` or `errors.As`:

| Error | Return situation |
|---|---|
| `*PairingError` (`errors.Is(err, ErrPairingRejected)`) | The other side rejects, the handshake aborts before `PairDone`, or the card check fails. `Reason` is key invalid, key expired, verification failed, try later, handshake timed out, not connected or card mismatch; with card mismatch it also carries the presented fingerprint and the held cards' `CardRef`s; `Error()` begins with `Not connected`. |
| `*EndpointMismatchError` | `Connect` dialed a relay address and the endpoint did not match the rendezvous id; `Relay` is set. |
| `ErrPeerUnreachable` | `Connect`'s dial through `PairDial` failed and the error wraps `ErrDialFailed`; a relay client error stays reachable through `errors.As`. |
| `ErrDialFailed` | The dial-failure marker of a `Transport` implementation, wrapped by `link`; `pairing`'s methods do not return it directly. |
| `ErrProtocol` | A frame's kind, order, length or rejection reason does not meet the protocol, and the connection is then closed. |
| `ErrIdentity` | `Open` fails to load or generate the identity, including a symbolic link, a file of the wrong type, another owner, PEM parsing and key-certificate mismatch. |
| `ErrStore` | `Open` fails to read `peers.json`, writing its temporary file or renaming it fails, or `config.OpenOwned` refuses `peers.json` or `peers-observed.json` as a symbolic link, a file of the wrong type or another owner's. An unreadable `peers-observed.json` that `OpenOwned` accepts, such as one with mode `0000`, and one that cannot be parsed read as empty; the unreadable one is logged at Warn as `observations_read_failed` with its path and error. An instance that keeps records in memory touches no file. |
| `ErrOwnCard` | `AddFromCard` receives a card whose fingerprint is this Broker's. |
| `ErrNoTransport` | `Open` receives a nil `Transport`. |
| `ErrNotOpen` | A method with an error return that needs the identity or transport is called before the instance has completed `Open`. |
| `ErrInvalidAddress`, `ErrNotListening`, `ErrInvalidLifetime` | Invalid call parameters: the address spelling, creating a key while the listen address is empty and no relay registration is held, or creating a key with a lifetime below zero or above the maximum. |

A failed write of `peers-observed.json`, including creating its state directory, writing its temporary file or renaming it, is logged at Warn as `observations_write_failed` with the path and the error and fails no call; the in-memory peer table keeps the new values.

## Concurrency and Transaction Boundaries

Every modification of the peer table that changes what `peers.json` or `peers-observed.json` holds first writes a temporary file then atomically replaces that file, and then updates memory; a modification that touches only ephemeral entries, and every modification when the configuration keeps records in memory, updates memory alone. Observations are written only to `peers-observed.json`: when the observed alias, a candidate list or the last connected address equals the existing value, nothing is written. A pairing commit, `AddFromCard` and `Unpair` write `peers.json` first and `peers-observed.json` after it, so a failure between the two leaves the relationship authoritative. The refusal flags are kept under the peer table's lock and are not written to `peers.json`. A one-time pairing key's "verified and invalidated" is done under the key table's lock, so when two simultaneous handshakes use the same key only one succeeds. Recording a reported alias is done under the peer table's lock. `RemoveEphemeral` checks and deletes the entry under that lock and calls `Transport.Drop` after releasing it.

`pairing` calls `CardIndex.CardsByAddress` and the function installed by `SetRelayRegistered` without holding any of its locks, as for every other injected component: each takes its own lock, and `directory` also calls `pairing`'s queries, so holding `pairing`'s lock across such a call could invert the lock order. The audit event of a refused list is handed to `config` after the peer table's lock is released.

While holding the peer table's lock `pairing` must call no function of `config`, including `config.Get`.

Between deleting or replacing the pre-provisioned static key and an in-progress handshake, the instant of verifying `mi` is authoritative: verification rereads the current key, and a key deleted or replaced earlier cannot complete the handshake (`REQ-broker-pairing-032`, `REQ-broker-pairing-033`). A one-time pairing key is the same: one expired at verification time cannot complete the handshake and replies key expired, and an invalidated one replies key invalid.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Identity generation and loading | Implemented | `internal/pairing/identity.go` (`loadIdentity`, `generateIdentity`, `readIdentityFile`) |
| Creating, showing and invalidating a one-time pairing key with a chosen validity | Implemented | `internal/pairing/pairkey.go` (`CreateOneTimeKey`, `keyTable`, `expireLocked`, `expiredKey`) |
| Creating a pairing key while not listening and holding a relay registration, and showing relay addresses | Implemented | `internal/pairing/pairkey.go` (`CreateOneTimeKey`), `internal/pairing/relayreg.go` (`SetRelayRegistered`, `relayRegistered`) |
| Showing relay addresses first when no shown direct address is directly reachable | Implemented | `internal/pairing/pairkey.go` (`CreateOneTimeKey`), `internal/pairing/scope.go` (`checkedPairingAddress`) |
| Enabling, replacing and disabling the pre-provisioned static key | Implemented | `internal/pairing/pairkey.go` (`lookupAtRequest`, `verifyAtConfirm`) |
| Pairing handshake | Implemented | `internal/pairing/handshake.go` (`Connect`, `Accept`, `rejectReasonFromPB`) |
| Pairing with a relay address and returning the relay's failure reasons | Implemented | `internal/pairing/handshake.go` (`Connect`, `parseConnectAddress`, `dialerEntry`), `pkg/relay/relayaddr/relayaddr.go` (`Parse`, `Format`) |
| Card check inside the TLS handshake | Implemented | `internal/pairing/handshake.go` (`Connect`, `heldCards`, `cardFingerprints`, `cardMismatchError`), `internal/pairing/scope.go` (`checkedPairingAddress`), `internal/link/pairdial.go` (`PairDial`) |
| Limiting pairing attempts | Implemented | `internal/pairing/pairkey.go` (`attemptWindow`, `lookupAtRequest`, `undoAttempt`) |
| Counting the connections through a relay per relay and dialer tag under a limit per relay | Implemented | `internal/pairing/audit.go`, `internal/pairing/pairkey.go` (`sourcePrefix`, `auditSourceMergeKey`, `lookupAtRequest`, `relayOfSource`) |
| Persisting the peer table and roles | Implemented | `internal/pairing/peers.go` (`peerTable`, `loadPeerTable`, `commitLocked`, `writeRelationshipsLocked`), `internal/pairing/observed.go` (`marshalObserved`, `loadObserved`), `internal/pairing/store.go` (`atomicWrite`) |
| Sweeping the peer table's and identity's stale atomic-write temporary files | Implemented | `internal/pairing/store.go` (`RemoveStaleTemps`, `peersTempPattern`, `observedTempPattern`), `internal/pairing/identity.go` (`identityKeyTempPattern`, `identityCertTempPattern`) |
| Recording direct candidate addresses | Implemented | `internal/pairing/addresses.go` (`adoptKnown`, `mergeCandidates`, `mergeCandidateList`) |
| Recording relay candidate addresses | Implemented | `internal/pairing/addresses.go` (`filterKnown`, `adoptKnown`, `mergeCandidateList`) |
| Refusing an advertised address list over the direct cap, its flag and its audit | Implemented | `internal/pairing/addresses.go` (`overAdvertisedCaps`, `adoptKnown`), `internal/pairing/handshake.go` (`dialerEntry`), `internal/pairing/peers.go` (`(*peerTable).updateSourceWith`, `toPeer`), `internal/pairing/audit.go` (`auditAddressListRefused`) |
| Refusing an advertised address list over the relay cap | Implemented | `internal/pairing/addresses.go` (`overAdvertisedCaps`, `adoptKnown`), `internal/pairing/handshake.go` (`dialerEntry`), `internal/pairing/peers.go` (`(*peerTable).updateSourceWith`), `internal/pairing/audit.go` (`auditAddressListRefused`) |
| The effective alias of a committed peer, and the peers with an effective alias or a fingerprint prefix | Implemented | `internal/pairing/api.go` (`Alias`, `PeersWithAlias`, `PeersWithPrefix`, `Peer.DisplayAlias`), `internal/pairing/peers.go` (`(*peerEntry).effectiveAlias`, `(*peerEntry).displayAlias`) |
| Recording each peer's reported alias as an observation, and computing its effective alias, with no local aliases | Implemented | `internal/pairing/peers.go` (`peerTable.alias`, `(*peerEntry).effectiveAlias`, `(*peerTable).observeAliasWith`), `internal/pairing/observed.go` (`(*peerEntry).toObservedRecord`), `internal/pairing/api.go` (`Alias`) |
| Recording each peer's alias when it is added, from the card or the pairing handshake | Implemented | `internal/pairing/peers.go` (`peerRelationship`, `toRecord`, `toEntry`), `internal/pairing/handshake.go` (`dialerEntry`, `Accept`), `internal/pairing/cardpeer.go` (`AddFromCard`) |
| Unpairing | Implemented | `internal/pairing/peers.go` (`Unpair`) |
| Signing and verification | Implemented | `internal/pairing/queries.go`, `internal/pairing/api.go` (`PublicKey`, `Sign`, `Verify`, `FingerprintOf`) |
| Ephemeral declaration | Implemented | `internal/pairing/settings.go` (`Ephemeral`), `internal/pairing/handshake.go` (`Connect`, `runInitiator`, `Accept`), `internal/pairing/audit.go` (`auditPairingSucceeded`) |
| Memory-only ephemeral peers and `RemoveEphemeral` | Implemented | `internal/pairing/peers.go` (`Peer`, `RemoveEphemeral`, `removeEphemeral`, `marshalPeers`, `writeRelationshipsLocked`, `writeObservationsLocked`) |
| Memory-only identity and peer table | Implemented | `internal/pairing/settings.go` (`DataDir`), `internal/pairing/open.go` (`newPairing`), `internal/pairing/identity.go` (`generateIdentityInMemory`), `internal/pairing/store.go` (`newMemoryPeerTable`) |
| Peer relationships in the data directory and observations in the state directory | Implemented | `internal/pairing/peers.go` (`peerRelationship`, `peerObservation`, `toRecord`, `putLocked`, `commitLocked`, `writeObservationsLocked`, `prepareObservedWrite`, `loadPeerTable`), `internal/pairing/observed.go` (`toObservedRecord`, `marshalObserved`, `loadObserved`), `internal/pairing/store.go` (`RemoveStaleTemps`), `internal/pairing/open.go` (`newPairing`), `internal/pairing/settings.go` (`StateDir`, `EnsureStateDir`) |
| Adding a peer from a card and the lookup by pairing address | Implemented | `internal/pairing/cardpeer.go` (`AddFromCard`, `PeerAtPairingAddress`, `checkCardPublicKey`), `internal/pairing/api.go` (`Peer.FromCard`, `ErrOwnCard`) |
| The initiator's advertised address list in `PairConfirm`, candidate addresses for both roles, and the relationship addresses `Candidates` gives | Implemented | `internal/pairing/handshake.go` (`runInitiator`, `Accept`, `dialerEntry`), `internal/pairing/addresses.go` (`mergeCandidateList`, `relationshipAddresses`, `mergeCandidates`, `Candidates`), `internal/pairing/cardpeer.go` (`AddFromCard`) |
| Tightening the identity and peer files' modes | Implemented | `internal/pairing/identity.go` (`readIdentityFile`), `internal/pairing/store.go` (`readFileOrNotExist`), `internal/config/owned.go` (`OpenOwned`) |
