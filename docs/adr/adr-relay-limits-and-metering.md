# Bound relayed connections and bandwidth per relay user and relay-wide, and charge bytes to the sender

## Context

A [relay](../glossary.md) carries [relayed connections](../glossary.md) for many [relay users](../glossary.md) at once. Each relayed connection holds memory and two connections for as long as it is open, and its bandwidth is shared by every connection the relay carries. An operator admits relay users who may consume far more than the host can give, so the relay needs per-user limits and relay-wide caps that it enforces without closing connections.

The two ends of a relayed connection belong to two relay users, sometimes the same one. Every payload byte has one sender. A target's relay user pays for connections it is asked to carry before it has accepted anything, and a dialer can hold a target's capacity with dials whose data connections never arrive. The relay is untrusted and the two Brokers cannot see its meters, so a limit can only slow or refuse, and the slowing must keep the connection open.

A relay bounds the relayed connections and the bandwidth a relay user and the relay as a whole may use, and charges every byte to the relay user that sent it. Each relayed connection holds a fixed amount of memory for as long as it is open, independent of the bytes it carries: two forwarding buffers of 32 KiB, one per direction, allocated once and pooled, the HTTP buffers kept after the upgrade, TLS record buffers in `self_signed` mode, two goroutine stacks and the connection's records. The connection caps are configured without knowing whether the host can hold them, and an operator selecting them needs to see what they cost.

An operator also needs to see what each relay user consumed, across restarts: the bytes sent, the relayed connections opened, the time throttled and since when the relay counts the user (`REQ-relay-097`, `REQ-relay-098`). A per-user traffic quota over a calendar period is accepted and enforced (`REQ-relay-099`): it counts the payload bytes a relay user's sides send, can be set for every relay user or overridden for one, refuses traffic when used up, and closes the user's relayed connections.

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

### Refuse to start when the connection caps exceed the memory available

The relay would read the memory available to it and refuse a configuration whose caps need more.

**Rejected**: the relay must start and serve; the available memory may be misread, and the operator may know the host better than the reading. A refusal turns a wrong cap into an outage.

### Lower the connection caps automatically

The relay would reduce `relay.max_relayed_connections` or `relay.max_connections` to fit the memory available.

**Rejected**: the relay never changes a configured value, and a cap it silently lowered would stop matching the configuration the operator reads.

### Warn in the log and in the status

The relay compares the memory its caps need with the memory available at start and when a cap changes, names a key and a value that would fit, and blocks nothing.

**Adopted** — see Decision.

### Keep usage counters in memory only

The counters of each relay user would live with the rest of the relay's state and end with the process.

**Rejected**: every restart would lose what each relay user consumed, and a crash of a long-running relay would lose the whole history (`REQ-relay-098`).

### Persist usage in a file with a backup

The relay saves its counters to a file every minute and at an orderly stop, and keeps the previous save as a backup.

**Adopted** — see Decision.

### Persist usage in an embedded database

The counters would live in a database file beside the relay's data.

**Rejected**: it adds a dependency for a small set of counters and makes the saved state unreadable without the database's tooling.

### Accept the quota keys and enforce nothing

The configuration would accept `limits.quota` and the other quota keys, and the relay would ignore them.

**Rejected**: a key that is accepted but does nothing would mislead the operator into believing a quota is enforced.

### Enforce a traffic quota by counting payload bytes and refusing traffic when used up

The configuration accepts `limits.quota`, `limits.quota_period` and their per-user overrides. The relay counts the payload bytes each relay user's sides send per UTC calendar period, refuses its dials with 403 `quota_exhausted` and the period end, refuses dials to its registrations as a busy target with `dial_refused` limit `quota`, checks the target's quota at the splice, forwards the message that reaches the quota then closes the user's relayed connections with 4003 `quota_exhausted`, and emits `QuotaUsedUp` once per user and period.

**Adopted** — see Decision.

## Decision

Adopt per-user and relay-wide limits on relayed connections and bandwidth, and charge every payload byte to the relay user of the side that sent it. Each relay user is bounded by `limits.relayed_connections`, `limits.bandwidth`, `limits.registrations`, `limits.attempts_per_minute` and `limits.dials_per_target_per_minute`, each overridable for one relay user; the relay as a whole is bounded by `relay.max_relayed_connections` and `relay.bandwidth`. A byte counts against the sending side's relay user only, and against the relay-wide total; a side over its limit, or every side at the relay-wide limit, is slowed and its connection stays open. A message costs at least 512 bytes against a bandwidth limit, and a data connection that sends an empty message, a fragmented message or too many control frames is closed as a protocol error.

A dial counts against the dialer's relay user from the request, and the target's relay user from the splice. A dialer may hold at most 8 pending dials to registrations of one other relay user, and its pending dials to that user together with its connections to them in their first 20 seconds may not exceed half of the target's relayed-connection limit, rounded down and at least 1; the share is checked when the dial request arrives, and the join is never refused for it. A relayed connection whose two ends are the same relay user counts twice against that user's limit (`REQ-relay-066`, `REQ-relay-085`, `REQ-relay-086`, `REQ-relay-091`, `REQ-relay-092`, `REQ-relay-093`, `REQ-relay-094`).

Adopt a fixed memory per connection, a check of the connection caps against the memory available, usage counters persisted in the usage file with its backup, and an enforced per-user traffic quota: each relayed connection holds a fixed amount of memory, one 32 KiB forwarding buffer per direction allocated once and pooled, the HTTP buffers kept after the upgrade, TLS record buffers in `self_signed` mode, two goroutine stacks and its records; the engine states 160 KiB per relayed connection in `off` mode and 240 KiB in `self_signed` mode, and 32 KiB and 64 KiB per other connection, and a benchmark of 1000 relayed connections holds them. At start and when an adopted configuration changes a cap, the relay compares the memory its caps need with the memory available to it and warns, naming the key to lower and a value, when they need more than half; it never refuses a start. Under a cgroup limit without `GOMEMLIMIT` it sets the Go soft memory limit to 90% of the limit. Usage counters per relay user persist in the usage file with the previous save kept as a backup, saved every minute and at stop; a damaged file is set aside and counting continues from the backup, from zero only when both are unreadable. `limits.quota`, `limits.quota_period`, `user_limits.<user>.quota` and `user_limits.<user>.quota_period` are accepted and validated, with a quota of 0 meaning none and an explicit per-user quota of 0 overriding a global quota; a quota counts the payload bytes a relay user's sides send in the UTC calendar day, week or month of that user's effective period, the same bytes as `BytesSent`. When the quota is used up the relay refuses the user's dials with 403 `quota_exhausted` and the period end, refuses dials to its registrations as a busy target with `dial_refused` limit `quota`, refuses a splice to it as a busy target, forwards the message that reaches the quota and then closes every established relayed connection of the user with 4003 `quota_exhausted`, and emits `QuotaUsedUp` once per user and period; the count resets at the next period and the notified state re-arms when a period rolls, when the quota is raised above the used bytes or when it is removed.

## Consequences

The relay stays within the memory and bandwidth its configuration promises, and one relay user cannot consume another's capacity beyond a known share. A sender pays for what it sends, a target pays for a connection only once it is joined, and a connection over a rate limit is slowed rather than ended. The numbers an operator sets are the numbers the relay enforces.

The 50% share leaves room for kernel socket buffers and garbage-collector growth, and the warning blocks nothing. The users file stays free of counters. The status record carries relay user names and is readable only by the relay's account and root; commands read the record and the usage file with `O_NOFOLLOW` and owner, mode and size checks and never quote them. A key that is accepted but does nothing would mislead, so the quota is enforced rather than ignored; its period start and usage live in the existing usage file and need no migration of that file.

**Costs accepted:**

- A dialer can hold up to half of a target relay user's relayed-connection limit with pending dials and spliced connections in their handshake window, so two hostile relay users can together fill a target's limit; the target Broker closes each such connection within seconds.
- A relay user can learn from its own refusals whether a target's relay user is at one of its limits, without learning which.
- A target's relay user pays for the first bytes of a handshake it did not ask for.
- The relay states no figure for the share in a refusal, so a refused dialer knows the share was reached but not its value.
- The relay-wide caps bound what a host must hold; an operator who sets them above the host's memory gets a relay that fails under load rather than a refusal to start.
- A stated figure that a test does not hold would drift, so the engine's benchmark guards it and the status states the figure for the running mode.
- A crash loses at most a minute of counts, and one damaged file does not reset a quota.
- A relay user's connections close when its quota is used up, after the message that reaches the quota is forwarded, so a quota ends a link that a Broker must re-establish through another relay or after the period resets.

## Invalidation Conditions

The stated figures rest on the engine's benchmark: a measurement of a relayed connection's heap above the figure for its mode would show the figure and the check wrong. The 50% share rests on the kernel socket buffers and garbage-collector growth staying within the other half; a relay whose caps within the share still runs out of memory would show the share wrong.
