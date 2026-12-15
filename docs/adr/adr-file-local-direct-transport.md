# Transfer sealed records directly between adapters of one Broker through a Broker-brokered Unix socketpair

## Context

A channel file transfer between two agents of one [Broker](../glossary.md) has no remote host to cross, but the [adapters](../glossary.md) and the Broker are separate processes. The adapters read and write the files and the Broker never opens them ([ADR-file-content-in-adapters](adr-file-content-in-adapters.md)). When the two adapters run under the same OS uid on the same host, they can pass the source descriptor over the receiver's private Unix socket, and the Broker carries only the offer, answers, progress and result ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)). Two adapters of one Broker under different OS uids, for example on a [system Broker](../glossary.md), cannot receive each other's descriptor or use each other's private socket. Copying their sealed records through the Broker makes the Broker carry every byte and pay the per-record cost, and applies a path built for network connections to two processes on one host. Sealing still applies between adapters of different accounts, because the Broker and the accounts do not share the account boundary that makes same-uid direct copy safe without keys.

The Broker must keep the offer table, acceptance, the receiving agent's decision, reportable progress, expiry, cancellation, unregister and audit, and must not read file content. Embedded Brokers serve one adapter process and cannot host two accounts.

## Options Considered

### Keep the Broker's sealed local splice

Every channel transfer between two local adapters passes through the Broker's two `Transfer` streams, as between two Brokers.

**Not adopted as the direct path**: the Broker copies every record and holds a control path for bytes between two local processes; the splice remains the fallback when direct transport cannot establish.

### Extend same-uid direct copy to different uids

The sender passes its source descriptor or the receiver uses the sender's private Unix socket across accounts.

**Rejected**: the OS account boundary excludes descriptor passing and private socket access between two uids, and weakening that boundary would remove the protection the same-uid direct copy relies on.

### Let the Broker read and re-seal records

The adapters send records to the Broker in the clear, which re-seals them for the other side.

**Rejected**: the Broker would read every file's content, and the adapters' end-to-end sealing would be lost.

### Hand each adapter one end of a Broker-created Unix socketpair

After authenticating both adapters through a one-time handoff, the Broker creates an `AF_UNIX` `SOCK_STREAM` socketpair, gives one end to each adapter with `SCM_RIGHTS`, and leaves the adapters exchanging their sealed records directly; the Broker keeps the `Transfer` streams as cancellation and expiry control.

**Adopted** — see Decision.

## Decision

Adopt a direct transport for a local channel transfer over which two adapters of one Broker exchange the same sealed `TransferRecord` frames as on a file-transfer connection, over a socketpair the Broker brokers:

- The Broker binds a handoff listener in its runtime directory with the same access permissions as its local socket. It bounds open handoff connections to 32 Broker-wide and 8 per connecting uid before a handler or audit, reads one hello within 2 seconds, retries transient accept errors with backoff and disables the listener after 8 consecutive failures, and limits refusal audits to one per second per connecting uid. It is unavailable in an embedded Broker and in a Broker that cannot create the listener, and those Brokers, an adapter that omits the capability, and a transfer that uses the same-uid direct-copy block use the sealed local splice.
- Both adapters open their `Transfer` streams with `TransferOpen.direct_transport` set and wait for the Broker's first `TransferDown`. When both streams are open for the two directions of one accepted local offer and neither uses the same-uid direct-copy block, the Broker pairs them by offer and direction, draws one 32-byte single-use token for each side bound to the offer, the agent, the role (`sender` or `receiver`) and the uid of the caller that opened that side's stream, registers them in memory, and sends each stream a `TransferHandoff` carrying the endpoint, token, offer id, agent id and role.
- Each adapter connects to the endpoint and sends one framed `DirectTransferHello` (4-byte big-endian length followed by serialized protobuf) carrying its token, offer id, agent id and role. The Broker reads the connection's peer credential (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED` with `LOCAL_PEERPID` on macOS), requires its uid to equal the uid of the caller that opened that side's `Transfer` stream, and requires a pending token, the offer id, agent id and role to match. A mismatch or a reused token is refused with no content and recorded as `file_transfer_refused` with the offer id and the handoff in its detail; a token is single-use and is removed from memory when the handoff ends.
- The Broker waits at most 10 seconds on its own clock for both adapters to authenticate and connect, watches the accepted offer's deadline while it waits, and rechecks before the socketpair and before the grants that both entries still exist, remain accepted and are before their deadlines. When both have authenticated, it creates a fresh `AF_UNIX` `SOCK_STREAM` socketpair, sends each side one end in the ancillary `SCM_RIGHTS` data of a framed `DirectTransferGrant` whose `ready` is true, keeps its copies of the pair open until both handoff connections close after reading the grant, bounded by a two-second receipt wait, then closes the handoff connections and its own copies of the pair, removes the tokens, and marks both offer entries as direct transport before the grants can start a sealed handshake; closing its copies only after receipt prevents macOS from reclaiming an in-flight socket descriptor before the receiver's `recvmsg`. If an adapter fails, the wait expires, or the expiry watcher ends the entry before any grant send is attempted, the Broker closes the handoff connections and the pair, clears the mark, sends `TransferOpened` with path `local` on both streams, and splices the streams itself as before. After any grant send is attempted, a failure ends both streams with retryable `connection_lost` so both adapters open new streams and resume; the Broker never sends `TransferOpened` on those streams after a grant attempt. No fallback race exists because the Broker sends the handoff only after both streams open and creates the socketpair only after both adapters have authenticated; a direct-copy accept does not take the direct transport.
- The adapters exchange the serialized `TransferRecord` frames over the socketpair, each framed as a 4-byte big-endian length followed by the record bytes and bounded by `link.MaxDataRecord`. The records keep the file-transfer connection's `Start`, `Ready`, X25519 key agreement, sealing, abort and resume rules; the Broker reads no record and neither stream carries one. The receiving adapter reports its verified progress through `ReportFileProgress`, which the Broker validates for the holding caller, accepts for an accepted incoming direct-copy or direct-transport offer, and uses to extend the offer's progress clocks and return the ended status after the offer ends. The `Transfer` streams remain open only as the cancellation and expiry control channel; an ended, cancelled or expired offer ends them with the same statuses and the adapters close the direct socket.
- A direct-transport socket that fails while both adapters live resumes from the receiver's verified offset by opening new `Transfer` streams and making a new handoff or splice attempt within the file-transfer connection's existing resume, connection and byte limits. A direct-transport transfer uses no `files.bandwidth` limit, reverse per-connection rate, per-peer file-transfer connection cap or relay share, because no Broker or relay connection carries its records, and the Broker's 120-second record-idle close does not apply to it; the adapters enforce `files.stall_timeout`, `files.resume_window` and their own idle and lifetime rules, and the Broker's offer progress and total deadlines bound the entry.
- The local interface gains only additive fields and messages: `TransferOpen.direct_transport`, `TransferDown.handoff`, `TransferHandoff`, `DirectTransferHello` and `DirectTransferGrant`. None leaves the Broker on a link or in a message. The run log records a direct-transport transfer with path `local`.

## Consequences

Two adapters of one Broker exchange file content directly without the Broker carrying a record, under the same sealed record protocol as a file-transfer connection, while the Broker keeps authorization, offer, progress, expiry, cancellation and audit authority. Transfers between two hosts still pass through their Brokers and their bandwidth limits.

**Costs accepted:**

- The Broker opens and authenticates one listener in its runtime directory and holds a token per side in memory until the handoff ends; a rejected handoff costs one peer-credential read and one audit record.
- A failed or slow adapter handoff delays the transfer by at most the 10-second handoff wait before the sealed local splice takes over; a failure after a grant send is attempted ends both streams with a retryable connection loss instead.
- Every SDK implements the handoff client, the socketpair record transport, the control-stream monitor, verified progress reports and resume after a dropped socket; the TypeScript SDK reuses its native addon's Unix-socket and `SCM_RIGHTS` functions from the same-uid direct copy.
- A direct-transport transfer is not resumable through the same socketpair; a dropped direct socket reopens fresh `Transfer` streams and a fresh handoff or splice, within the existing limits.
- The direct-transport path does not protect against a hostile Broker on the same host that replaces both adapters' keys, as on any sealed path; a direct-copy transfer remains the same-uid path with no keys.

## Invalidation Conditions

- When adapters of two different accounts on one host can share a descriptor or a private socket without a Broker-mediated authenticated transport, the socketpair handoff no longer needs to be kept apart from the same-uid direct copy.
- When every adapter pair of one Broker runs under one OS uid, the different-uid direct transport is no longer needed.
