# relayaddr

`relayaddr` defines the spellings that a [Broker](../../glossary.md) and a [relay](../../glossary.md) must compute identically: the canonical form of a relay's `host:port`, the [relay address](../../glossary.md) `relay://<host:port>/<rendezvous id>`, and the derivation of a [rendezvous id](../../glossary.md) from a relay's `host:port` and a Broker's [fingerprint](../../glossary.md). It is a leaf package that depends on the standard library only, so that [config](design-config.md), [link](design-link.md), [pairing](design-pairing.md), [directory](design-directory.md), [relayclient](design-relayclient.md) and the relay service [relay](design-relay.md) can all use it without a dependency between the Broker's packages and the relay's. It holds no state and does no I/O: every function is a pure function of its arguments. It is the package `github.com/wangzw/peers/pkg/relay/relayaddr`, a subpackage of `pkg/relay` rather than a package under `internal/`, so that programs outside this module can import it.

## Responsibilities

- Turn a relay's `host:port` into its canonical form, so that the same relay written in two equivalent ways compares equal in configuration validation, in the lookup of a relay API key for a received relay address, and in the key a dialed relay is counted under (`REQ-relay-011`, `REQ-relay-056`).
- Derive a Broker's rendezvous id at a relay from the relay's canonical `host:port` and the Broker's fingerprint, deterministically, so that it differs from one relay to another and stays the same across Broker restarts (`REQ-relay-010`, `REQ-relay-043`).
- Format a relay address from a relay and a rendezvous id, and parse a relay address back into its relay and rendezvous id, rejecting every other spelling.
- Decide whether a relay address names the Broker with a given fingerprint, which is the identity expectation a dialer checks inside the handshake on a pairing through a relay (`REQ-relay-003`).
- Read a relay's host or host:port as a person writes it, a missing port meaning DefaultPort, 443, into the same canonical form (`REQ-relay-110`).
- Write a canonical host:port for people without :443 (`REQ-relay-111`).

### Non-Responsibilities

- Does not resolve host names or decide whether a relay is reachable; [relayclient](design-relayclient.md) dials.
- Does not decide whether this Broker holds a relay API key for a relay; `config` answers that by comparing canonical forms produced here.
- Does not compute a fingerprint; the caller passes the 32-byte fingerprint `pairing` defines.
- Does not decide which relay addresses a Broker advertises; `config` composes the [advertised address](../../glossary.md) list.
- Does not handle the display spelling `hostname(relay://…)` of a pairing key's result; `pairing` strips the host name before passing the address here, as it does for a direct address.

## External Interface Contract

Called by `config`, `link`, `pairing`, `directory`, `relayclient`, `relay` and [relayproto](design-relayproto.md), and, for `Display`, `broker`, `mcpserver` and `cmd/peers`. The functions and the formats they produce are stable: a relay address is stored in peer tables and broker cards and travels between Brokers of different releases, so a change to the canonical form or the derivation changes every relay address and is a breaking change of the link protocol's address items.

```go
// Scheme is the prefix of every relay address.
const Scheme = "relay://"

// IDLength is the length of a rendezvous id in characters.
const IDLength = 32

// DefaultPort is the port of a relay whose address a person writes without one.
const DefaultPort = 443

// Canonical returns the canonical form of a relay's host:port, or an error
// naming what is wrong with it.
func Canonical(hostport string) (string, error)

// CanonicalInput returns the canonical form of a relay's host or host:port as
// a person writes it, a missing port meaning DefaultPort; otherwise it is Canonical.
func CanonicalInput(hostport string) (string, error)

// Display returns hostport without its port when hostport is a canonical
// host:port on DefaultPort, and hostport unchanged otherwise.
func Display(hostport string) string

// ValidHost reports whether host, written without brackets, is an IP address
// or a host name the canonical form accepts.
func ValidHost(host string) bool

// ID returns the rendezvous id of the Broker with fingerprint fp at the relay
// hostport, canonicalizing hostport first.
func ID(hostport string, fp [32]byte) (string, error)

// Format returns relay://<canonical relay>/<id>; relay must already be
// canonical and id a valid rendezvous id.
func Format(relay, id string) string

// Parse splits a relay address into its canonical relay host:port and its
// rendezvous id in lowercase, or returns ErrInvalidAddress.
func Parse(address string) (relay, id string, err error)

// Matches reports whether address is a valid relay address whose rendezvous id
// is the one ID derives for its relay and fp.
func Matches(address string, fp [32]byte) bool

var ErrInvalidAddress = errors.New("relayaddr: not a valid relay address")
```

In every advertised address list, a relay item has the kind `relay` and the value `Format(relay, id)`: in the link's `Hello` and `PeerInfo`, in the pairing handshake's `PairChallenge`, in a broker card, and in the local interface's `AdvertisedAddress`. The kind string `relay` is defined by `config` beside `direct`.

## Dependencies

The standard library only (`crypto/sha256`, `net/netip`, `strconv`, `strings`). No package of this repository, so it sits below `config` and is a leaf of the module dependency graph like `procsig` and `accountdb`. Both the Broker's packages and the relay depend on it, and it depends on neither, which keeps the relay free of every Broker package. As a package under `pkg/` it may reference no package under `internal/` and no other package under `pkg/`, which the dependency check enforces.

## Core Data Structures

A relay address has exactly this form:

```text
relay://<host>:<port>/<rendezvous id>
```

- `<host>` is a lowercase host name with no trailing dot, an IPv4 address in dotted decimal, or an IPv6 address in brackets in the shortest form `netip` prints.
- `<port>` is a decimal number from 1 to 65535 with no leading zero.
- `<rendezvous id>` is 32 characters of the lowercase Crockford Base32 alphabet `0123456789abcdefghjkmnpqrstvwxyz` ([REF-crockford-base32](../../references.md)).

Nothing else is part of a valid relay address: no user information, query, fragment, second path segment or trailing slash.

## Core Algorithms and Flows

### Canonical Form of a Relay's `host:port`

`Canonical` splits at the last `:` (an IPv6 host must be bracketed), and then:

1. The port must be a decimal number from 1 to 65535; leading zeros are dropped. A missing port is invalid to `Canonical`, so a relay address and every value on the wire name the port, 443 included. `CanonicalInput` is the entry for an address a person writes: it appends `:443` to a host without a port, after the brackets of an IPv6 host, and then applies these rules; an IPv6 address without brackets stays invalid, because its last group cannot be told from a port.
2. An IP host is parsed with `netip`; an IPv4-mapped IPv6 address becomes the IPv4 address, and an IPv6 address with a zone is invalid. The host is printed in `netip`'s form, an IPv6 address in brackets.
3. A host name is lowercased and one trailing `.` is dropped. It must then satisfy the dial-host rule the Broker applies to its own advertised addresses: labels of 1 to 63 characters from letters, digits, `-` and `_`, not beginning or ending with `-`, at most 253 characters in all. `ValidHost` implements this rule, and `config.ValidDialHost` applies the same one.

No name is resolved. `relay.example.net:17444` and `203.0.113.9:17444` are different relays to this package even when the name resolves to that address, so two Brokers that use one relay write its address the same way: a Broker holds a relay API key for a received relay address only when its own entry has the same canonical `host:port`, and the rendezvous id is derived from that spelling.

### Deriving the Rendezvous Id

```text
digest = SHA-256( "peers relay rendezvous v1" ‖ 0x00 ‖ canonical host:port ‖ 0x00 ‖ fingerprint )
id     = lowercase Crockford Base32 of digest[0:20]
```

The fingerprint is the Broker's 32-byte fingerprint: the SHA-256 of the DER encoding of the SubjectPublicKeyInfo of its Ed25519 identity key ([REF-ed25519-pkix](../../references.md)), which is the 12 bytes `30 2a 30 05 06 03 2b 65 70 03 21 00` followed by the 32-byte public key; `relayproto.Fingerprint` computes it from a public key. The first 20 bytes are 160 bits, which encode to exactly 32 Base32 characters with no padding. The fixed string with its version keeps the digest apart from every other digest the system computes over a fingerprint.

Because the id is a function of the relay's canonical `host:port` and the fingerprint only, it is the same after every restart of the Broker and different at every relay. A relay cannot choose an id for a Broker, and no registering party can produce another Broker's id without that Broker's key: the relay accepts a registration only when the id equals the one derived from the public key the registration is signed with ([relay](design-relay.md)).

### Parsing and Matching

`Parse` requires the prefix `relay://` in any letter case, one `/` separating the relay part from the id, a relay part that `Canonical` accepts, and an id of exactly 32 characters from the alphabet, in either case. It returns the canonical relay and the id in lowercase; Crockford's decoding aliases (`i`, `l`, `o`, `u`) are not accepted. On the wire of relay protocol version 2 a rendezvous id is exactly 32 characters of the alphabet in lowercase, which `relayproto.ValidRendezvousID` checks; a Broker parses an id in either case from a relay address and sends the lowercase form `Parse` returns. `Matches` parses the address and compares its id with `ID(relay, fp)`; an address that fails to parse never matches.

### Display Form

`Display` leaves out `:443` from a canonical `host:port` and returns every other string unchanged, an IPv6 host keeping its brackets, so `CanonicalInput(Display(c))` is `c` and a displayed address can be typed back. Callers apply it to text written for people only, never to a command line printed to be run on another host. A relay address keeps its port wherever it is shown, because people copy it into `peers broker connect`, also on Brokers of releases that require the port; the canonical form keeps the port wherever it is stored or sent, so rendezvous ids, relay addresses, cards and pairing keys are the bytes the same address with `:443` gave before the default existed.

## Error and Failure Semantics

Every function returns an error or `false` for invalid input and never panics on any string. `Canonical` names the defect: a missing or out-of-range port, a zoned IPv6 address, or a host that breaks the dial-host rule. `CanonicalInput` reports the same defects except a missing port. `Parse` returns `ErrInvalidAddress` wrapping the defect. A caller that records advertised addresses skips an invalid relay item and keeps the rest of the list, as it does for an invalid direct item.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Canonical form of a relay's `host:port` | Implemented | `pkg/relay/relayaddr/relayaddr.go` `Canonical`, `ValidHost` |
| Rendezvous id derivation | Implemented | `pkg/relay/relayaddr/relayaddr.go` `ID` |
| Formatting, parsing and matching relay addresses | Implemented | `pkg/relay/relayaddr/relayaddr.go` `Format`, `Parse`, `Matches` |
| Default port and display form | Implemented | `pkg/relay/relayaddr/relayaddr.go` `DefaultPort`, `CanonicalInput`, `Display` |
