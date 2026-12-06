# Bound relayed connections and bandwidth per relay user and relay-wide, and charge bytes to the sender

## Context

A [relay](../glossary.md) carries [relayed connections](../glossary.md) for many [relay users](../glossary.md) at once. Each relayed connection holds memory and two connections for as long as it is open, and its bandwidth is shared by every connection the relay carries. An operator admits relay users who may consume far more than the host can give, so the relay needs per-user limits and relay-wide caps that it enforces without closing connections.

The two ends of a relayed connection belong to two relay users, sometimes the same one. Every payload byte has one sender. A target's relay user pays for connections it is asked to carry before it has accepted anything, and a dialer can hold a target's capacity with dials whose data connections never arrive. The relay is untrusted and the two Brokers cannot see its meters, so a limit can only slow or refuse, and the slowing must keep the connection open.

## Options Considered

### Charge every byte to both relay users, as version 1 did

A byte counts against the bandwidth of the dialer's user and of the target's user.

**Rejected**: the side that sends nothing pays for the other side's traffic, and a target's relay user can be exhausted by a dialer that only downloads. Each byte is charged to the relay user of the side that sent it.

### Count a relayed connection against the target from the dial request

The target's relayed-connection limit counts a dial as soon as the relay receives it.

**Rejected**: an attacker could fill a target's limit with dials whose data connections never open, without paying its own limit for a joined connection. The target's relay user is counted from the splice, and the dialer's pending dials are bounded separately.

### Refuse bandwidth over a limit by closing the connection

A side that exceeds its bandwidth limit has its connection closed.

**Rejected**: the limit is a rate, not a quota; a short burst would end a long-lived link, and a Broker would have to re-establish it. A side over its limit is slowed and the connection stays open.

### A relay-wide bandwidth cap that closes connections

When the relay reaches its total bandwidth, it closes the newest connection.

**Rejected**: every connection would be slowed instead, since none is at fault and none can be told why; closing one would end a link for a condition that passes.

### Charge each message at least 512 bytes, and refuse empty messages

Bandwidth counts a minimum of 512 bytes per message and payload bytes otherwise, and a data connection that sends an empty message is closed as a protocol error.

**Adopted** — see Decision.

### Give each target relay user a share no one dialer can exceed

A dialer's pending dials to one target relay user, together with its connections to that target within their first 20 seconds after the splice, may not exceed half of the target's relayed-connection limit, checked when the dial is received.

**Adopted** — see Decision.

## Decision

Adopt per-user and relay-wide limits on relayed connections and bandwidth, and charge every payload byte to the relay user of the side that sent it. Each relay user is bounded by `limits.relayed_connections`, `limits.bandwidth`, `limits.registrations`, `limits.attempts_per_minute` and `limits.dials_per_target_per_minute`, each overridable for one relay user; the relay as a whole is bounded by `relay.max_relayed_connections` and `relay.bandwidth`. A byte counts against the sending side's relay user only, and against the relay-wide total; a side over its limit, or every side at the relay-wide limit, is slowed and its connection stays open. A message costs at least 512 bytes against a bandwidth limit, and a data connection that sends an empty message, a fragmented message or too many control frames is closed as a protocol error.

A dial counts against the dialer's relay user from the request, and the target's relay user from the splice. A dialer may hold at most 8 pending dials to registrations of one other relay user, and its pending dials to that user together with its connections to them in their first 20 seconds may not exceed half of the target's relayed-connection limit, rounded down and at least 1; the share is checked when the dial request arrives, and the join is never refused for it. A relayed connection whose two ends are the same relay user counts twice against that user's limit (`REQ-relay-066`, `REQ-relay-085`, `REQ-relay-086`, `REQ-relay-091`, `REQ-relay-092`, `REQ-relay-093`, `REQ-relay-094`).

## Consequences

The relay stays within the memory and bandwidth its configuration promises, and one relay user cannot consume another's capacity beyond a known share. A sender pays for what it sends, a target pays for a connection only once it is joined, and a connection over a rate limit is slowed rather than ended. The numbers an operator sets are the numbers the relay enforces.

**Costs accepted:**

- A dialer can hold up to half of a target relay user's relayed-connection limit with pending dials and spliced connections in their handshake window, so two hostile relay users can together fill a target's limit; the target Broker closes each such connection within seconds.
- A relay user can learn from its own refusals whether a target's relay user is at one of its limits, without learning which.
- A target's relay user pays for the first bytes of a handshake it did not ask for.
- The relay states no figure for the share in a refusal, so a refused dialer knows the share was reached but not its value.
- The relay-wide caps bound what a host must hold; an operator who sets them above the host's memory gets a relay that fails under load rather than a refusal to start.
