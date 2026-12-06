# Connect unreachable Brokers through an untrusted relay that splices bytes

## Context

Two [Brokers](../glossary.md) form a link only when one can open a connection to the other. Hosts behind NAT, or on networks that accept no inbound connection, have no advertised address the other side can reach, and when both sides are in that position they can neither pair nor link. Messages and rosters travel only over a link between two Brokers that are peers ([ADR-direct-links-only](adr-direct-links-only.md)), and trust between Brokers comes only from pairing them one pair at a time ([ADR-pairing-key-trust](adr-pairing-key-trust.md)).

Whatever carries such a link must not be able to read or alter what passes, or impersonate either Broker (`REQ-relay-001` to `REQ-relay-004`). It must still be administrable: who may use it is limited to users its operator admits, each with limits on registrations, connections, connection attempts and bandwidth (`REQ-relay-024`). The Broker that is reached through it must admit the connection under the same rules as a direct one (`REQ-relay-005`). A Broker behind NAT can only make outbound connections, so it must be reachable through a connection it opened itself, and a dialer must be able to name it without knowing its network address.

## Options Considered

### Relay through a third Broker

A Broker connected to both forwards messages and rosters between them.

**Rejected**: the two endpoints have never paired, so neither can authenticate what arrives through the third Broker, and the link layer would need routing and loop protection; [ADR-direct-links-only](adr-direct-links-only.md) records this.

### A relay that terminates TLS and forwards frames

Each Broker connects to the relay with TLS; the relay reads link frames and writes them to the other Broker's connection.

**Rejected**: the relay would see and could change every message, roster and pairing message, contrary to `REQ-relay-001` and `REQ-relay-002`, and every Broker would have to trust each relay it uses as it trusts a peer.

### A standard TURN server

Use TURN ([REF-turn](../references.md)) allocations to carry the link between the two Brokers.

**Rejected**: a TURN allocation forwards to peers identified by their transport addresses, which a target Broker behind NAT does not know before the dialer connects, and TURN has no way for a dialer to name a target by identity. Its credential scheme gives no per-user limits on connections and bandwidth of the kind `REQ-relay-024` requires, and it would be a second program with its own configuration beside the `peers` binary (`REQ-relay-028`).

### NAT traversal by hole punching with a rendezvous service

A rendezvous service tells two Brokers each other's public addresses, and both send simultaneously to open a direct path.

**Not adopted**: it fails behind symmetric NAT and on networks that block the traffic it needs, so a relay that carries the bytes would be needed anyway for those hosts. It is compatible with a relay and could be added as a path tried before it without displacing this decision.

### The relay function inside the Broker

Every Broker can also act as a relay for other Brokers.

**Rejected**: a relay admits relay users, who are not peers, and must run on a host that runs no Broker, such as a public server; its limits, restarts and configuration must not affect a Broker on the same host (`REQ-broker-config-091`). Folding it into the Broker would let traffic of strangers share a process and its limits with the Broker's own links.

### A separate relay service that joins two authenticated Brokers and splices bytes

A relay is a second kind of peers service run by the same binary. A Broker that wants to be reachable keeps a relay registration under a rendezvous id derived from its identity; a dialer names that id; the relay joins the two connections and copies bytes, and the link's TLS and pairing run end to end inside. Every connection to the relay authenticates with a relay API key that grants use of the relay only.

**Adopted**; see Decision.

## Decision

Adopt a relay as a separate peers service, provided by the `peers` binary, that joins a dialer to a Broker registered under a rendezvous id and copies the bytes between them without parsing them. The link's TLS 1.3 handshake, `Hello` and the pairing handshake run end to end between the two Brokers through it. The relay is not a Broker: it holds no trust, hosts no agents and forwards nothing between links. Access to it is granted by relay API keys its administrator issues to relay users.

## Consequences

A Broker that neither listens nor is reachable can pair and keep links through a relay at which it is registered, and a link moves back to a direct connection when one becomes possible. Trust is unchanged: pairing still needs a pairing key, a relayed connection is admitted as a direct one would be, and the dialer checks the other end's identity before it presents its own certificate. A relay API key grants nothing beyond use of the relay.

**Costs accepted:**

- A relay sees metadata: which identities register, which rendezvous ids are dialed by which relay user from which address, when, and how many bytes flow. A relay address in a public card reveals which relay a Broker uses.
- A relay can refuse, delay or cut connections and can make a Broker stop using it by claiming a rejected key or a supersession; it denies service through itself and nothing more.
- A relayed link depends on a third host that someone must run; the relay either runs behind a gateway that terminates the outer TLS or generates its own self-signed certificate, and its restart drops every registration and relayed connection on it until the Brokers recover by retrying.
- Both Brokers must hold a relay API key for the same relay, written with the same `host:port`, and be of a release that supports relays.
- Relayed traffic passes through one more host and is bounded by the relay's per-user bandwidth limits.

## Invalidation Conditions

- When most relayed links turn out to connect hosts that hole punching could connect directly, adding it before the relay reduces relay traffic without changing this decision.
- When relay metadata exposure becomes unacceptable to the users who need relays, this decision needs to be re-evaluated.
