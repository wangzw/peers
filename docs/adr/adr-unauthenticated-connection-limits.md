# Limit unauthenticated connections by source

## Context

A [Broker](../glossary.md) listens on every local address by default ([ADR-listen-by-default](adr-listen-by-default.md)). An inbound connection is unauthenticated until the TLS handshake completes and the first frame checks out, so any host that can reach the listening port can establish such a connection and keep it around for a while. When these connections share slots without distinction, one source can crowd out the connections of other sources and of already-paired peers; and before authentication, nothing separately caps the data a single connection can make the host buffer.

A Broker registered at a relay also receives connections through it ([ADR-connection-layer-relay](adr-connection-layer-relay.md)). Each arrives as a connection the Broker itself opened to the relay, so its network address is the relay's, and the address of the Broker that dialed is known only to the relay, which is not trusted. Any holder of a relay API key for that relay can dial the Broker's rendezvous id, which a public card publishes. With each dial the relay gives the Broker an opaque [dialer tag](../glossary.md), the same for every dial from one relay user to registrations of one other relay user; the relay computes it, so a relay can also give every dial a new one.

## Options Considered

### Share one cap across all unauthenticated connections, closing the oldest when the cap is reached

All unauthenticated connections share one cap, and when the cap is reached the oldest is closed, regardless of source.

**Rejected**: it does not distinguish sources. A source that keeps opening connections can crowd out the connections of other sources and of already-paired peers one by one, while keeping its own connections within the cap.

### Refuse new connections when the table is full

Once the number of unauthenticated connections reaches the cap, every new connection is closed and existing connections are unaffected.

**Rejected**: slots go first come, first served, so a source that fills the cap can hold every slot for a long time, and a new legitimate connection has no chance even to try. An attacker only has to keep established connections alive and need not keep opening them.

### Limit by source and set known peers apart

Divide sources by the network prefix of the other address and give each source its own cap; a connection whose fingerprint is already in this side's peer table once TLS completes moves into a known-peer pool and is not subject to the per-source cap or the global cap. At the same time cap the bytes read from one connection before authentication and the HTTP/2 header list.

**Adopted**; see Decision.

### Limit the acceptance rate by source

Put a token bucket on each source's acceptance rate, and reject or delay connections that exceed the rate.

**Not adopted**: this does not conflict with limiting by source, but it needs a table that grows with the number of sources and has to be cleaned periodically. The per-source cap already confines a single source's rotation to its own slots, so no extra rate limit is needed.

### Take a relayed connection's source from the relay's report of the dialer's address

The relay tells the Broker the dialer's address with each joined connection, and the Broker counts the connection under that address's prefix.

**Rejected**: the relay is untrusted and could report any address, spreading one dialer over many sources or charging a stranger's slots, and the report would make the relay disclose dialers' addresses to the Brokers they dial.

### Count every relayed connection under one source per relay

All connections through one relay share one source, whatever their dialer tag.

**Rejected**: one relay user who keeps dialing the Broker's rendezvous id fills that source and makes pairing through the relay fail for every other relay user of it.

### Count a relayed connection per relay and dialer tag only

Each relay and dialer tag is its own source, with no limit on the relay as a whole.

**Rejected**: the relay computes the tag and can give every dial a new one, so a relay could spread its connections over any number of sources and hold every slot up to the global cap.

### Exempt relayed connections from the caps

Connections through a relay are not counted, since the relay already limits its users.

**Rejected**: the relay's limits are per relay user and set by another administrator; any holder of a key for that relay could then hold unbounded unauthenticated connections on this Broker.

## Decision

Unauthenticated connections are limited by source. The source is the network prefix of the other address: for IPv4 the /32 of that address, for IPv6 the /64 it lies in, an IPv4-mapped IPv6 address is treated as IPv4, the IPv6 zone is dropped, and connections whose address has no IP address are grouped into one source together. A connection that arrives through a relay belongs to one source per relay and dialer tag, named `relay://<host:port>#<dialer tag>` with the relay's canonical `host:port`, separate from every direct source, from every other relay and from every other dialer tag at the same relay; a relayed connection that carries no dialer tag is named `relay://<host:port>`. All unauthenticated connections through one relay, whatever their dialer tag, are also limited to 16. The per-source cap is 8 and the global cap is 64. When one source exceeds the per-source cap, the oldest connection of that source is closed; when one relay exceeds its cap of 16, the oldest connection of that relay's busiest tag is closed, and when tags tie, the tag whose oldest connection was established earliest; when all sources together exceed the global cap, the oldest connection in the source with the most connections is closed, and when connection counts tie, the source whose oldest connection was established earliest is chosen. A connection whose TLS handshake has completed and whose certificate fingerprint is in this side's peer table moves into the known-peer pool and does not count toward the three caps, with at most 2 per fingerprint, and when that is exceeded the oldest connection of that fingerprint is closed. Before authentication, the bytes read from one connection (including the TLS handshake, the HTTP/2 preface and frames) are capped at 64 KiB, and the HTTP/2 header list at 16 KiB. The message cap after authentication stays at 4 MiB. Pairing attempts are counted under the same sources, with a limit per relay of four times the per-source attempt limit, and an attempt through a relay that matches the pre-provisioned static key counts like any other ([pairing](../design/modules/design-pairing.md)).

## Consequences

A source's unauthenticated connections consume only its own slots and can no longer crowd out the connections of other sources. Once TLS completes and the fingerprint is checked, an already-paired peer moves into the known-peer pool, and a connection from a stranger source can no longer crowd it out. Before authentication, both the bytes a single connection can make the host buffer and the header list size are bounded.

**Costs accepted:**

- When an attacker controls more than 64 sources and keeps rotating them at high speed, it can still make a new pairing from a stranger source fail, and can crowd out an already-paired peer before that peer completes the TCP and TLS handshakes; a paired peer after TLS completes is unaffected. Under IPv6 a user usually holds a /64 alone, and an attacker can obtain several /64s or a larger block.
- Several hosts that share one /64 count as one source and together fall under the cap of 8. Brokers in one LAN or one carrier allocation that reconnect to the same remote at once may crowd out each other's slots and recover through backoff and retry.
- User Brokers under several accounts on the same host that reconnect to the same remote at once share one source, and their TCP and TLS stage combined may exceed 8 connections, with the excess retried after backoff.
- A relay can give every dial a new dialer tag. Its unauthenticated connections then hold at most 16 of this Broker's slots, and once those are full each new connection closes the oldest connection of the relay's busiest tag; direct connections, other relays and paired peers past TLS are unaffected. Through a relay that tags honestly, the holders of one relay user's keys share their tag's 8 slots: a relay user who keeps dialing this Broker's rendezvous id fills only its own tag, which is then the busiest or ties for it, so its connections are closed before those of a less busy tag and pairing through that relay stays open to its other relay users.

## Invalidation Conditions

- When many Brokers behind the same NAT or the same /64 reconnect at once and the per-source cap keeps normal reconnection or pairing from completing for a long time, this decision needs to be re-evaluated.
- If persistent rotation across more than 64 sources becomes a common attack in real deployments, limiting the acceptance rate by source can supplement this decision without changing it.
