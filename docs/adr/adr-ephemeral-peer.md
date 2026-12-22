# Keep a peer that declares itself ephemeral only in memory

## Context

An [embedded Broker](../glossary.md) without a persistence directory has a new identity in every session (`REQ-embedded-broker-011`), so every session pairs anew, as initiator or, through a relay registration, as acceptor ([ADR-broker-deployment-modes](adr-broker-deployment-modes.md)). The other side of such a pairing is often a long-lived Broker that pairs with many sessions. A peer is written to disk and survives a restart (`REQ-broker-pairing-017`); a dialer that unpairs does not notify the acceptor; a dialer retries a lost link for `link.redial_for` and then stops, and every Broker dials such a peer again, within those bounds, each time it starts ([ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md)). Each ended session therefore leaves the other side a peer that never connects again: an acceptor lists it until its user unpairs it by hand, and the other side dials its relay address after the link drops and at each of its starts.

Only the embedded Broker knows that its identity ends with its session. The other side sees an ended session the same way as a long-lived peer that is switched off or out of reach.

## Options Considered

### Store the peer as usual and leave removal to the user

The other side writes the peer to disk like any other, and its user unpairs ended sessions by hand.

**Rejected**: the peer list, and the dialing at each start of the other side, grow with every session, and stop growing only when a user notices.

### Remove any peer whose link has been down for a set time

The other side unpairs every peer whose link has been down for longer than a configured duration.

**Rejected**: it also removes long-lived peers that are only offline, such as a laptop switched off for days, which then need a new pairing key; no single duration suits both kinds of peer.

### Have the ending side notify the other side

An embedded Broker tells each peer that it is ending, and the peer removes it.

**Rejected**: a session that is killed or loses its network sends nothing, and those are the sessions whose peers would remain.

### Let the side that generates the pairing key mark the peer as ephemeral

The user who generates a one-time pairing key marks it, and the Broker that accepts a pairing with it keeps the new peer only in memory.

**Rejected**: what has to be ephemeral is the embedded Broker, which accepts the pairing as often as it initiates it. When the embedded Broker generates the key, the long-lived side initiates with no mark to read, and when the long-lived side generates it, its user has to know in advance which kind of Broker will use the key.

### The ephemeral side declares itself while pairing; the other side keeps it in memory and removes it after the reconnect grace

A Broker whose identity ends with its session declares itself ephemeral in the pairing handshake, whichever side it takes. The other side keeps it only in memory and removes it once its link has been down for longer than `link.reconnect_grace`, the duration after which a peer counts as unreachable ([ADR-peer-reachability-grace](adr-peer-reachability-grace.md)); a dialer stops dialing it then.

**Adopted**; see Decision.

## Decision

Adopt declaration by the ephemeral side. An embedded Broker without a persistence directory declares itself an [ephemeral peer](../glossary.md) in every pairing, as initiator or acceptor; every other Broker, an embedded Broker with a persistence directory included, declares nothing. A Broker keeps a peer that declared itself ephemeral only in memory, and removes it once its link has been down for longer than `link.reconnect_grace`, stopping any dialing of it.

## Consequences

An ended session leaves nothing on the other side once `link.reconnect_grace` has passed, and no Broker keeps dialing it. No new configuration key is needed: the removal reuses the grace after which a peer is already shown as unreachable.

**Costs accepted:**

- A restart of the other side drops every ephemeral peer it holds; the embedded Broker's link cannot be established again, and the two sides pair again with a new pairing key.
- A link interruption longer than `link.reconnect_grace` has the same effect while the session still runs.
- A Broker of an earlier release ignores the declaration and stores the peer as before, so sessions paired with it still leave peers behind. As the dialer of an ended embedded Broker it keeps dialing that Broker's relay address through the relay with its own relay API key, with no limit on the total duration, which loads the relay and counts against its relay user's dial limits. The long-running side of such pairings is therefore upgraded before sessions with embedded Brokers pair with it.
- The directory is outside the decision: a public embedded Broker's card stays in other Brokers' directories until it expires (`REQ-broker-discovery-007`).
- The declaration is the peer's own statement and is not verified; a Broker that declares itself ephemeral falsely only shortens its own pairing on the other side.

## Invalidation Conditions

Sessions with embedded Brokers routinely need their pairing to survive a restart of the other side, or a link interruption longer than `link.reconnect_grace`.
