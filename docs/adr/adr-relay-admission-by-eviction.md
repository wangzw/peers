# Admit unauthenticated connections by eviction and bound authenticated ones per relay user

## Context

A [relay](../glossary.md) is reachable from the internet and holds a connection from the moment it accepts it until that connection authenticates or closes. Before authentication the relay cannot tell an honest Broker from an attacker, and a flood from many source addresses can fill every slot. Refusing a new connection once the slots are full hands the denial of service to whoever fills them. Evicting the oldest first lets an attacker that connected early keep the slots.

Behind a gateway, many Brokers share the gateway's upstream connections, and a gateway keeps a pool of idle connections open for reuse. Those idle connections belong to no relay user. The client's address reaches the relay only through a header a gateway sets, and only a gateway the operator lists may be believed.

An authenticated relay user must also be bounded, so that one user cannot fill the relay's connections or another user's capacity. A relayed connection counts against the target's relay user from the moment the relay splices it, and a dialer holds pending dials before the splice.

## Options Considered

### Refuse a new connection when the relay is full

The relay stops accepting until a slot frees.

**Rejected**: an attacker with many source addresses fills the slots and every honest client is refused until the attacker stops, which turns a flood into an outage.

### Evict the oldest unauthenticated connection when a new one arrives

The relay closes the connection accepted first.

**Rejected**: an attacker that connects first and idles holds the slots longest and keeps them; the oldest connection is often the honest one.

### Limit unauthenticated connections per source, by the peer address

Each source address holds at most a fixed number of unauthenticated connections.

**Adopted** for the secondary bound, see Decision.

### Admit by evicting the least progressed connection held at least one second

When the slots are full, the relay closes, among the unauthenticated connections it has held for at least one second, the one at the least progressed stage, the one that has stayed longest there. A connection accepted less than one second earlier is not evicted. While more than half the slots are in use, the time allowed to send the first complete request shortens with occupancy.

**Adopted** — see Decision.

### A trusted gateway's connections count as a pool

Every connection through a listed gateway counts against one relay user's control-plane limit, idle pooled ones included.

**Rejected**: a gateway's pool is shared by many Brokers, so an idle pooled connection would consume the limit of the Broker that last used it and refuse that Broker's next request; the limit must count a connection from a trusted gateway only while it carries work.

### PROXY protocol for the client address

A gateway passes the client's address in the PROXY protocol header on the connection.

**Rejected**: it needs a trusted proxy configuration, breaks any client that does not send the header, and duplicates the address channel the HTTP forwarding header already provides.

### Trust the forwarding header from any peer

The relay takes the source address from `relay.client_address_header` on every connection.

**Rejected**: any client could name its own source and evade the per-source limit; the header is believed only from an address in `relay.trusted_gateways`.

## Decision

Adopt admission of unauthenticated connections by eviction, with per-source and per-relay-user bounds. The relay holds at most `relay.max_unauthenticated` unauthenticated connections and at most `relay.max_connections` connections of every kind. When the unauthenticated slots are full, it closes, among the connections it has held for at least one second, the one at the least progressed stage that has stayed longest there, and closes the new connection only when every unauthenticated connection was accepted less than one second earlier. Above half occupancy it shortens the deadline for the first complete request with occupancy, to one fifth of `relay.handshake_timeout` and at least one second when every slot is used.

The relay limits unauthenticated connections per source, taking the source from `relay.client_address_header` only for a peer in `relay.trusted_gateways` and from the peer address otherwise. It limits each relay user's control-plane connections, counts a connection from a trusted gateway only while it carries a registration stream or a request in flight, and bounds pending dials per dialer and target relay user. No PROXY protocol is used (`REQ-relay-026`, `REQ-relay-087`, `REQ-relay-088`, `REQ-relay-089`).

## Consequences

A connection that is making progress is not evicted for one that is not, and an honest client behind a flood is admitted once a slot has been idle for a second. A source address cannot name itself unless its gateway is trusted, and idle connections a gateway pools consume no relay user's limit. A relay user cannot fill the relay's connections through one control-plane connection limit, and pending dials are bounded before they reach the splice.

**Costs accepted:**

- An attacker with many source addresses can still evict honest connections that need more than a second to progress, and can close new connections at accept with a flood of them; a gateway or the network in front of the relay must absorb this.
- The eviction keeps per-connection progress state and a second-level age, and the deadline changes with occupancy.
- A trusted gateway must append or overwrite the client-address header on every request; a gateway that trusts the header from its own clients defeats the per-source limit.
