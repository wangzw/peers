# Hold each peer as connected, reconnecting or unreachable

## Context

Without a record of each peer's state, a send to an agent on a peer [Broker](../glossary.md) waits out its whole time limit whenever the link is down, whether the link returns a second later or the peer has stopped, and then fails with an error that names neither the time nor the cause. A link also drops for short interruptions, such as a relay restart or a network change, and the peer's agents vanish from every list the moment it does, so a send in that window fails with `not_found` although the agent is still running. Messages are not queued ([ADR-synchronous-delivery](adr-synchronous-delivery.md)), so whatever a Broker decides must be decided within one send.

## Options Considered

### Decide each send from the link alone

A send waits within its time limit whenever the link is not established and fails when the limit runs out.

**Rejected**: a send to a stopped peer takes the whole limit and cannot say why it failed, and a peer's agents vanish on every short interruption.

### Queue messages while the link is down

**Rejected**: the system stores no messages ([ADR-synchronous-delivery](adr-synchronous-delivery.md)), and a late delivery can trigger the receiver's action at the wrong time.

### Hold a reachability state per peer with a grace period

**Adopted**; see Decision.

## Decision

A Broker holds each peer as connected, reconnecting or unreachable, from its own observations. For `link.reconnect_grace` after a link goes down the peer is reconnecting: the Broker keeps the peer's rosters, its agents stay visible and addressable, a send waits for the link within its own time limit, and the dialer redials at once and then every `link.reconnect_min`, trying the last connected address first. After the grace period, before the first link since startup, after a refusal no redial can overcome, or when every relay tried says the peer is not registered there and has not restarted since the link went down, the peer is unreachable and a send to it fails at once with the time and the reason. No message is queued: a send still succeeds only when the target's adapter accepted the message, and a send whose request was never written to a link never returns an unknown result. When `link.reconnect_grace` has passed since an ephemeral peer's link went down, the Broker removes the peer instead of holding it unreachable, and a dialer stops dialing it ([ADR-ephemeral-peer](adr-ephemeral-peer.md)).

## Consequences

A short interruption no longer fails a send or hides a peer's agents, and a send to a peer that is gone fails at once with the time and the reason.

**Costs accepted:**

- For up to `link.reconnect_grace` after a peer stopped, its agents stay listed, and a send to one of them waits out its time limit before failing.
- The two Brokers of a pair can hold different states, as after one of them restarts, so an agent can be listed on one side and not on the other.
- The dialer redials every `link.reconnect_min` during the grace period, about 100 attempts per peer in 2 minutes at the defaults.
- A link whose connection failed silently stays connected until keepalive closes it, and a request written in that time still ends in `delivery_unknown`.
