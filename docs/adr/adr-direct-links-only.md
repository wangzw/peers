# Use direct links between Brokers only

## Context

For two [Broker](../glossary.md)s to communicate, at least one side must be able to connect to the other. Some hosts sit behind NAT and have no advertised address the other side can connect to. Trust between Brokers is established by the user one pair at a time, by pairing them or by adding each one's broker card on the other ([ADR-pre-pairing-by-card-exchange](adr-pre-pairing-by-card-exchange.md)), and a Broker authenticates only its peers. How the connection under a link is made is a separate matter: two Brokers that cannot reach each other can have their link's bytes carried by a relay, with TLS and authentication end to end between them ([ADR-connection-layer-relay](adr-connection-layer-relay.md)); they are still peers communicating over their own link.

## Options Considered

### Relay through a third Broker

When A and C have no link, B, which is connected to both, relays the roster and messages. Two hosts both behind NAT can reach each other through one reachable host.

**Rejected**: the link layer would need routing and loop protection. A and C have never paired, so A cannot authenticate C's messages relayed through B; it could only trust B's account of C, or a separate end-to-end authentication would have to be built.

### A centralized registry

Every Broker connects to a central service that maintains a network-wide list of Brokers for each Broker to query for discovery.

**Not adopted**: it needs a central service that every Broker reaches. When one of a pair of hosts is reachable, the other initiates pairing and a direct link already covers it, and discovery can be left to a long-running public Broker through the publication and propagation of broker cards. A registry can be added without changing this decision.

### Direct links only, with discovery left to card propagation

Messages travel only over the link between sender and receiver. A public Broker publishes its card so that a Broker with no link can learn that it exists and its advertised address, and the user then decides whether to pair.

**Adopted**; see Decision.

## Decision

Brokers connect directly only. A Broker does not relay messages or rosters: messages and rosters travel only over the link between two Brokers that are peers. How the underlying connection of a link is established, directly or through a relay, is outside this decision.

## Consequences

A message crosses at most one link, and trust and links correspond one to one: every Broker that can send a message to a local agent is one the user has paired with this Broker or whose card the user has added. The link layer needs no routing table, hop count or loop detection.

**Costs accepted:**

- Two hosts that both lack an advertised address the other can connect to communicate only through a relay that both can reach and for which both hold a relay API key.
- When several hosts must all reach one another, the user pairs each pair once.
- A Broker learned from the directory cannot communicate directly; it must first become a peer, by pairing or by having its card added ([ADR-pre-pairing-by-card-exchange](adr-pre-pairing-by-card-exchange.md)).

## Invalidation Conditions

The decision no longer holds when messages must routinely reach Brokers that are not peers of the sender, or when hosts that are both unreachable commonly have no relay that both can reach.
