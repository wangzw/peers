# Carry large files on a separate connection the Brokers forward

## Context

A file whose encoded form exceeds 1 MB does not travel in a link message; it needs a connection of its own that resumes after a network interruption and verifies size and checksum at the end. The [adapters](../glossary.md) read and write the files and the [Broker](../glossary.md) never does ([ADR-file-content-in-adapters](adr-file-content-in-adapters.md)); a [system Broker](../glossary.md) runs as root and serves several accounts.

The connection must reach the other host by a path the [link](../glossary.md) can take. A paired peer may be hostile: it advertises whatever candidate addresses it likes, private and loopback ones included, can hold a transfer open without moving data, and can send records of any size at any rate. A link is one gRPC stream per peer pair over TLS ([ADR-grpc-stream-links](adr-grpc-stream-links.md)), with a 4 MiB message cap, carrying deliveries, rosters and directory reconciliation. Either side of a pair may have opened the link's current connection: the [dialer](../glossary.md) after a drop, either side when it starts or on a redial a user asks for ([ADR-initiator-redials](adr-initiator-redials.md), [ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md)). The side that opened it holds the path it took; the other side holds only the addresses its peer told, which may be none, as for a Broker that neither listens nor registers at a relay. A relayed connection ends in the Broker's process as TLS to the relay with the relay's data-plane framing inside, so the Broker holds no socket that carries the peer's bytes. A Broker admits at most two authenticated connections per peer fingerprint and bounds unauthenticated ones per source ([ADR-unauthenticated-connection-limits](adr-unauthenticated-connection-limits.md)), and a relay bounds relayed connections and bandwidth per relay user ([ADR-relay-limits-and-metering](adr-relay-limits-and-metering.md)), with separate per-connection bandwidth for links and for file transfers. The Brokers read the control messages of a transfer on the link (offer, acceptance, decline, result) to keep track of which agent may use which transfer. Between two agents of one Broker whose adapters run under the same OS uid on the same host, a direct copy over the receiver's private Unix socket avoids a Broker-carried path ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)); adapters of one Broker that do not take that path exchange their sealed records over a Broker-brokered Unix socketpair ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)).

## Options Considered

### Multiplex file bytes on the link

File records travel as link frames between the deliveries.

**Rejected**: a transfer of gigabytes would share the link's single stream with deliveries and rosters and delay them, and the relay could not tell file bytes from link bytes to apply their separate bandwidth limits.

### Hand the connection to the adapter

The Brokers establish the connection and pass its socket to the adapter, which then speaks to the other adapter directly.

**Rejected**: a relayed connection has no socket to pass, since its TLS to the relay and the data-plane framing end inside the Broker's process; a direct connection's TLS is authenticated by the Broker's identity key, which no adapter holds; and passing a descriptor from a system Broker to an adapter of another account crosses an account boundary.

### A separate listener for file-transfer connections

File-transfer connections arrive on a port of their own.

**Rejected**: every Broker would have to open, advertise and admit a second port, and a connection through a relay arrives on no port of the Broker at all.

### The Broker whose agent sends dials

The connection is dialed from the sending side, whichever side of the pair that is.

**Rejected**: when the sender's Broker did not open the link's current connection, it may hold no address of the other side that works from where it is, and none that it knows the link's path to take.

### Brokers forward records on a connection of its own

The side that opened the link's current connection opens a separate connection for the transfer on the path that connection took, recognised by its first frame; each Broker forwards opaque records between it and a stream its adapter opens on the local interface.

**Adopted** — see Decision.

## Decision

Adopt a separate [file-transfer connection](../glossary.md) per transfer attempt between two Brokers, forwarded by the Brokers:

- The Broker that opened the link's current connection opens it, whichever way the file flows, on the path that connection took, directly to the same address or through the same relay registration, with the same TLS and fingerprint check; it dials none of the peer's other candidates for it. Its first frame names the transfer, and the other Broker admits it only for a transfer it holds as accepted for that peer, and only from the side that opened the link's current connection.
- Each Broker copies records one to one between that connection and a stream its adapter opens on the [local interface](../glossary.md), and enforces its own per-connection bandwidth limit while doing so. For a connection forwarded between two Brokers, no socket or descriptor passes from a Broker to an adapter, and the Broker's bandwidth limit applies only to such a forwarded connection. When both agents use one Broker, it joins the two adapters' sealed streams without dialing, or the adapters copy directly when they run under the same OS uid ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)), or, when both declare direct transport, the Broker hands each adapter one end of a Unix socketpair for the sealed records after their authenticated handoff ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)).

## Consequences

File bytes never pass through the link, which keeps its latency for messages; the relay limits file-transfer connections apart from links; forwarded transfers and sealed same-Broker fallbacks take the sealed record path through the adapters, while same-uid adapters of one Broker copy directly and other local adapters exchange sealed records over the Broker-brokered socketpair, and an SDK needs a gRPC stream or handoff socket for the local paths.

**Costs accepted:**

- Every byte of a forwarded transfer, and of a sealed same-Broker fallback, is copied through the Brokers' processes, an extra copy in each that a handed-over socket or direct copy avoids; a same-uid direct copy between agents of one Broker moves no content through the Broker.
- Each Broker pays a cost per record it forwards, so a peer sending small records spends the Broker's CPU on direct connections and local splices as well as relayed ones; each Broker charges every record a minimum against its bandwidth limit and caps the records per second of each connection.
- File-transfer connections compete with the link for the same caps, so each Broker serializes their handshakes per peer, bounds them per peer and per relay, and closes the newest relayed one when the link cannot otherwise come back.
- A peer that stalls a transfer holds these slots, so each Broker bounds its wait for the peer's connection, closes a connection or splice that carries no record for a fixed idle time, and caps accepted, unfinished transfers per agent, per peer and per Broker.
- A transfer needs an established link, since the side that opened the link's current connection opens the file-transfer connection only on that connection's path. When that path fails, the connection fails until the link's next dial round finds a path, and each Broker limits how often it opens one per peer, so a peer cannot make it dial the peer's advertised candidates on demand.
- Both Brokers handle every record of a forwarded or sealed same-Broker splice, so the adapters protect the content from them ([ADR-file-records-sealed-by-adapters](adr-file-records-sealed-by-adapters.md)); a direct copy between same-uid adapters leaves no record or content at the Broker ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)), and a direct transport between local adapters leaves the sealed records on their socketpair while the Broker holds only the handoff and control streams ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)).

## Invalidation Conditions

- When forwarding through the Brokers, rather than the network or the relay, limits transfer throughput below the configured bandwidth, the handed-over socket's saving needs to be weighed again.
