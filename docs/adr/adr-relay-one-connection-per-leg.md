# Carry each relayed connection on its own pair of connections to the relay

Superseded by [adr-relay-http-control-plane.md](adr-relay-http-control-plane.md).

## Context

Through a relay, a dialer reaches a [Broker](../glossary.md) that holds a relay registration ([ADR-connection-layer-relay](adr-connection-layer-relay.md)). The registered Broker is typically behind NAT, so the relay can reach it only over connections the Broker opened. A link expects a byte stream: it runs TLS 1.3 and a gRPC stream over a `net.Conn` ([ADR-grpc-stream-links](adr-grpc-stream-links.md)), and the relay must not parse or depend on what that stream carries.

A relay keeps one registration per identity; a newer valid registration supersedes the older one, and relayed connections joined under the superseded registration must stay open (`REQ-relay-047`, `REQ-relay-049`). A Broker also abandons a registration connection it believes dead and registers again. The relay counts relayed connections, attempts and bytes per relay user and closes everything authenticated with a key that is revoked (`REQ-relay-018`, `REQ-relay-024`).

## Options Considered

### Multiplex relayed connections over the registration connection

The registration connection carries every relayed connection to that Broker as numbered streams with their own flow control.

**Rejected**: a relayed connection would end whenever its registration connection ends, so superseding or abandoning a registration would close the links joined under it, contrary to `REQ-relay-049`. All links through one relay would share one TCP connection and stall together behind one lost packet, and both the relay and the Broker would need a multiplexing layer with per-stream flow control under the link's own HTTP/2 flow control.

### A gRPC relay service carrying the link's bytes in stream messages

Each relayed connection is a gRPC stream to the relay whose messages are chunks of the link's bytes.

**Rejected**: it wraps the link's HTTP/2 inside a second HTTP/2 layer, makes the relay parse a message for every chunk instead of copying bytes, and puts a second flow-control loop between the two Brokers; the relay needs none of it to copy bytes.

### Keep idle accept connections open in advance

The registered Broker keeps a few spare connections open to the relay so that a dial can be joined at once, without asking for a new connection.

**Not adopted**: every registered Broker would hold idle connections that count against the relay's connection limits whether or not anyone dials it, to save one round trip and one TLS handshake when a link is established, which happens rarely. It is compatible with the adopted option and could be added without displacing it.

### One connection per leg, with an accept connection opened on request

A Broker's registration connection carries only the registration, keepalives and join offers. A dialer opens its own connection to the relay; the relay offers the join on the registration connection, and the registered Broker opens a new connection for that one join. After the join the relay copies raw bytes between the two connections.

**Adopted**; see Decision.

## Decision

Adopt one connection per leg: each relayed connection is a dial connection from the dialer spliced to an accept connection the registered Broker opens in answer to a join offer, both separate from the registration connection, and after the join the relay copies raw bytes between them.

## Consequences

A relayed connection is independent of the registration it was set up through: superseding, losing or abandoning a registration leaves joined links up. The relay never parses a link's bytes and each relayed connection has its own TCP flow control, so links through one relay do not stall one another. Limits, byte counts and closing on a revoked key work per connection.

**Costs accepted:**

- Establishing a relayed connection takes one extra round trip and one extra TLS handshake between the registered Broker and the relay.
- Each relayed connection holds two connections at the relay, and both count against the relay's total connection limit.
- The relay protocol is a small framed protocol of its own beside the link's gRPC.

## Invalidation Conditions

When relayed links are established so often that the join round trip dominates their setup time, keeping spare accept connections becomes worth its idle cost.
