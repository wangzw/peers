# relayserver

`relayserver` is the relay's engine, an importable package that holds everything about relay protocol version 2, the limits and forwarding, and reads no file: a program supplies relay users, limits, usage storage and log output through interfaces, and `peers service run --relay` (`internal/relay`) is one such program. Its exported interface is unstable until the owner declares otherwise: an incompatible change is allowed in a minor release and listed in `CHANGELOG.md`.

## Responsibilities

- Counts, per relay user, per relay API key and relay-wide, live registrations, relayed connections, pending dials, the dialer's share with its handshake window, control-plane connections, attempts and per-key and per-target rates; refuses a request beyond a limit with the limit's name and a retry delay where one applies; meters bandwidth per relay user and relay-wide with a minimum cost per message and never closes a connection for it.
- Admits connections before authentication: holds at most `relay.max_unauthenticated` unauthenticated connections, evicts the least advanced one past its first second when a new one arrives, shortens their deadlines as the slots fill, limits them per source with the client address taken from trusted gateways only, bounds all open connections by `relay.max_connections`, and counts why each unauthenticated connection closed.
- Forwards the payload of binary messages between the two data connections of a relayed connection through one fixed buffer per direction, charging bandwidth and usage to the sending side's relay user; ends a relayed connection, by a close cause per side, for silence, idleness, a stalled write or a framing fault; counts usage per relay user and relay-wide, saves it through `UsageStore` and reports usage lines and warnings through `EventSink`.
- Serves relay protocol version 2 over HTTP/1.1 and WebSocket: authenticates every request and answers it by the protocol's error model, holds registrations as their event streams, holds dials until the target accepts or declines, issues and checks the one-time tokens of data connections, pairs and splices the two data connections of a dial, and serves a listener with admission and TLS or an `http.Handler` without them.

### Non-Responsibilities

- Reading or writing files, formatting log lines and writing the status record: the program's (`internal/relay`).
- Deciding which relay users and keys exist and which limits each relay user has: the program's, through `UserSource` and `LimitSource`.
- Opening outgoing connections: the engine dials nothing.
- Protection at the TLS level towards clients when a gateway terminates TLS (handshake floods, slow handshakes, per-address connection rates, the number of client connections): the gateway's.

## External Interface Contract

A program uses the engine only through the exported names below, listed in the order of the parts under Core Algorithms and Flows; the stability stated above covers all of them. Admission exports nothing: the engine reports its counts in its snapshot and its per-source summaries as events.

## Dependencies

`relayserver` imports no package under `internal/`. It imports the standard library, `relayproto`, `relayaddr` and `relayws` and nothing else: the limits ledger, admission and the forwarder and meter use the standard library only, and the control plane also uses the other three.

## Core Algorithms and Flows

The engine has four parts, described below in this order: the limits ledger counts and refuses, admission holds connections before authentication, the forwarder and meter carry and count relayed bytes, and the control plane serves the protocol and joins the other three.

### Admission

A connection is **unauthenticated** from its TCP accept until its first request presents a valid relay API key or a valid token. An unauthenticated connection carries at most one request: the relay writes the answer to it and then closes the connection.

A connection is at one **progress level**, from least to most progressed:

1. accepted, with no byte received;
2. TLS handshake in progress, in `self_signed` mode only;
3. TLS complete or, in `off` mode, at least one byte received, with the request headers incomplete;
4. request headers complete, with the credential being checked.

A connection moves only forward through the levels. Eviction, the effective deadline and the per-source limit end it at any level before authentication. A connection to be answered `relay_full` holds no slot.

```mermaid
stateDiagram-v2
    [*] --> L1: TCP accepted, slot free or one evicted
    [*] --> Refused: every held connection within its first second
    L1 --> L2: first TLS byte, self_signed mode
    L1 --> L3: first byte, off mode
    L2 --> L3: TLS complete
    L3 --> L4: request headers complete
    L4 --> Authenticated: valid relay API key or token
    L4 --> Closed: refused or Origin header, answer written then closed
    L1 --> Closed: evicted after its first second, effective deadline, source limit, peer closed
    L2 --> Closed: evicted after its first second, effective deadline, TLS failed
    L3 --> Closed: evicted after its first second, effective deadline, bad request
    Refused --> [*]
    Closed --> [*]
    Authenticated --> [*]: leaves admission, counted against its relay user or dial
```

**Eviction.** A connection cannot be evicted during the first second after its TCP accept. When a connection arrives while `relay.max_unauthenticated` connections are held, the relay closes the evictable connection at the lowest level, and within that level the connection that entered it earliest, then admits the new one; with every held connection within its first second, the new connection is closed at accept.

**Effective deadline.** Each connection keeps the `relay.handshake_timeout` in force at its accept as its base. With `h` connections held in slots and `m` the value of `relay.max_unauthenticated`, the deadline is the base while `2h ≤ m`. Above that it is the base times `1 − 0.8 × (h − m/2) / (m/2)`, reaching one fifth of the base at `h ≥ m` and never falling below the smaller of the base and 1 second. A sweep every 250 ms closes every unauthenticated connection whose age since accept exceeds its effective deadline at that moment, so a shortened deadline applies to existing connections as well as new ones. The deadline applies at every level, level 4 included.

**Order of the checks at accept.** The checks run in this order, and the bookkeeping of the result is one critical section:

1. With `relay.max_connections` connections open, not counting those to be answered `relay_full`, the new connection is marked to be answered `503 relay_full` with `limit: "max_connections"` while fewer than 64 such connections are open, and is closed at accept otherwise. Both count `relay_full`.
2. A TCP peer outside `relay.trusted_gateways` whose source already holds `relay.max_unauthenticated_per_source` connections in slots has its connection closed at accept and counted `source_limit`.
3. With every slot taken, the evictable connection is closed and counted `evicted`, and the new connection is admitted; with none evictable, the new connection is closed at accept and counted `refused_at_accept`.
4. Otherwise the new connection is admitted at level 1.

A connection to be answered `relay_full` holds no slot and no per-source count; whatever ends it counts `relay_full`.

**Client address and source.** The peer address comes from the connection's remote address, and an IPv4-mapped IPv6 address is taken as IPv4. The source is the IPv4 address, or the /64 prefix of an IPv6 address written as a prefix (`2001:db8:1:2::/64`); a remote address that carries no IP address has the source `unknown`. For a peer outside `relay.trusted_gateways` the client address is the peer. For a peer inside them, the client address comes from the header named by `relay.client_address_header`, all its field lines in order: `X-Forwarded-For` and `Forwarded` (names compared case-insensitively) are read as comma-separated entries, and the `Forwarded` entries are the `for=` parameter of each element, which may be quoted, may carry an IPv6 address in brackets and may carry a port, and elements without `for=` are skipped ([REF-forwarded-header](../../references.md)). An `X-Forwarded-For` entry may take the same forms as a `Forwarded` `for=` value: a bracketed IPv6 address and an appended port, the port dropped. The entries are read from the right; entries that parse and lie in `relay.trusted_gateways` are skipped, and the first other entry is the client address if it parses as an IP address without a zone. Any other header name is read as a single address: exactly one value that parses. In every other case (header missing, no entry left, an entry or value that does not parse, `unknown`, an obfuscated identifier) the client address is the peer. Nothing of the header's text is kept.

**Per-source limit.** With a TCP peer outside `relay.trusted_gateways` the source is known at accept, and a connection beyond `relay.max_unauthenticated_per_source` for its source is closed at accept. With a TCP peer in `relay.trusted_gateways` the source is known only when the request headers are complete: the gateway's own address is exempt from the per-source limit, and the limit applies at level 4 to the header's source, closing a connection beyond it. A gateway that reuses one upstream connection for requests of several clients makes the per-source count per connection, not per client. Logs and summaries carry only the resolved client address or source, never the text of a forwarding header.

**Untrusted forwarding.** A request whose TCP peer is outside `relay.trusted_gateways` but that carries `relay.client_address_header`, `Forwarded` or `X-Forwarded-For` is counted. Status carries the number of such requests in the last 10 minutes and the TCP peer seen most recently, and the per-source summary counts them as `untrusted_forwarding`, not part of `count`. This shows an operator a gateway that is in front of the relay but not configured as trusted, which makes every client behind it one source.

**Reason counts.** Each closed unauthenticated connection adds to at most one reason of its source's summary, and to `count` always:

| Field | The connection closed because |
|---|---|
| `evicted` | its slot was taken by a newer connection |
| `refused_at_accept` | every held connection was within its first second |
| `deadline` | the effective handshake deadline passed, including a client that sent nothing |
| `peer_closed` | the client closed or reset it before a complete request, as a port scan or a TCP health check does |
| `source_limit` | its source held `relay.max_unauthenticated_per_source` connections |
| `relay_full` | `relay.max_connections` was reached |
| `tls_alert` | in `self_signed` mode, the client aborted the TLS handshake with an alert, as a Broker does that does not trust the relay's self-signed certificate |
| `tls_relay_v1` | in `self_signed` mode, the client offered ALPN `peers-relay/1` and no protocol the relay serves |
| `tls_failed` | in `self_signed` mode, any other TLS failure |
| `not_http` | the first bytes were not an HTTP request |
| `bad_request` | a malformed request, a request with an `Origin` header, a method the endpoint does not take, headers over 8 KiB, or a body over 4 KiB before authentication |
| `key_missing`, `key_unknown` | the request was refused with that code |
| `token_invalid` | a data connection presented a token refused as `token_invalid` |

A close with no reason adds to `count` and to no reason. Each summary lists at most 100 single sources, those with the highest `count`, and one `other` entry summing the rest; every single-source entry has `sources` 1. The table between two summaries holds at most 4096 sources: a source first seen while it is full adds to the `other` entry only, its count, its reasons and one to `other`'s `sources` for each record, because a source outside the table is never remembered. `other`'s `sources` is one for each source in the table that is folded into it and one for each record of a source beyond the table, so it is an upper bound on the number of distinct sources it covers rather than that number. A source with only untrusted forwarding is listed like any other, and the summary resets the counts.

Admission by eviction still lets an attacker with many sources evict honest connections that need more than a second to progress, and close new connections at accept by a flood of them, which a gateway or the network in front of the relay must absorb.

## Concurrency and Transaction Boundaries

The control plane's registry and the limits ledger share one mutex, held only to check and update tables and counts; admission and the meter each have their own. No lock of the engine is held across a network read or write, a bandwidth wait, the closing of a connection, or a call into `UsageStore` or `EventSink`.

Eviction and the admission of the new connection are one critical section under admission's own lock, which is never held across a read, a write or the closing of a connection.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Limits ledger | Not implemented | — |
| Admission | Implemented | `relayserver/admission.go` `newAdmission` |
| Forwarder and meter | Not implemented | — |
| Control plane | Not implemented | — |
