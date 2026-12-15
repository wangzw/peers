# Copy same-uid files directly between adapters of one Broker

## Context

A file transfer between two agents of one [Broker](../glossary.md) has no remote host to cross, but the adapters and the Broker are still separate processes. The [adapters](../glossary.md) read and write the files and the Broker never opens them ([ADR-file-content-in-adapters](adr-file-content-in-adapters.md)). For a peer transfer the content travels over a [file-transfer connection](../glossary.md) the Broker forwards, with records sealed end to end between the adapters ([ADR-file-channel-forwarded-by-brokers](adr-file-channel-forwarded-by-brokers.md), [ADR-file-records-sealed-by-adapters](adr-file-records-sealed-by-adapters.md)). On one Broker the same design makes the Broker carry every byte between two local adapters, and the Broker's `files.bandwidth` limit then caps a transfer that never uses a network link.

Two adapters that serve agents of one Broker and run under the same operating-system account are one isolation domain: the account's permissions already let either process read the other's files, and its processes can exchange open descriptors over a Unix socket. The receiving adapter must still perform its own policy checks, part-file creation, verification and publication, and the Broker must still keep the offer table, lifetimes, cancellation, results and audit authority. A transfer between adapters of different accounts crosses an account boundary, and a remote agent does not share the host's kernel or file system.

## Options Considered

### The Broker carries every same-Broker transfer

Every channel transfer between two agents of one Broker passes through the Broker over the sealed record protocol, as it does between two Brokers.

**Not adopted**: the Broker copies every block and applies a bandwidth limit without a network path to protect; the sealing protects against a Broker that forwards records, while the same-Broker adapter and Broker communicate on one host. The sealed path remains for different accounts and as the fallback when direct copy cannot establish.

### The receiving adapter opens the source path

The receiving adapter is told the sender's path and opens it under its own permissions.

**Rejected**: the source path can be replaced, moved or changed between the offer and the read, and checking the directory path components cannot bind the file to the identity the sender hashed. A descriptor the sender opens and pins removes that race and carries the file's identity and permission context.

### The sending adapter writes the receiving part file

The sending adapter creates or fills the part file in the receiving directory.

**Rejected**: the sender would need the receiving directory, its quota accounting, its part-file name and its publication checks, and would write on behalf of another agent's policy. The receiving adapter must keep the write, quota and publication side under its own account.

### Clone the file with a reflink

The receiving adapter clones the source file's blocks with a copy-on-write file operation.

**Rejected**: reflink is file-system-specific and absent on many supported volumes and platforms, and a clone does not replace the offer's size, digest, mode and publication checks or the sender's pinned descriptor. A portable copy still has to move the bytes.

### Seal the direct copy as well

The adapters exchange encrypted records over the socket under X25519 keys, as on a forwarded connection.

**Rejected**: a same-uid Unix socket carries the content between two processes of one account without a Broker reading it, so sealing adds key agreement and record encryption without removing any reader the account boundary already excludes. The descriptor handoff and receiver's verification are the protection the path needs.

### Direct transfer between adapters of different accounts

Two adapters of one Broker whose agents belong to different accounts exchange sealed records over a Broker-brokered Unix socketpair and a one-time authenticated handoff, adopted separately in [ADR-file-local-direct-transport](adr-file-local-direct-transport.md).

**Not adopted for this direct copy**: the two adapters run under different uids, so neither can receive the other's open descriptor or use the other's private Unix socket; that path keeps the adapters' sealing and is a different transport.

### Adapters of the same account copy directly between themselves

The sending adapter passes the receiving adapter its open source descriptor over the receiver's private Unix socket; the receiver copies, verifies and publishes the file; the Broker carries only the offer, answers, progress and result.

**Adopted** — see Decision.

## Decision

Adopt direct copy for a channel file transfer between two agents of one Broker when the adapters that registered them run under the same OS uid on the same host:

- The receiving adapter creates a private Unix listening socket before it sends its accept, in a directory of mode `0700` whose socket has mode `0600` and a path within the Unix socket address limit. It omits the local-only direct-copy block when no usable path exists, and unlinks the socket and directory when the transfer ends or the sealed path wins.
- The Broker keeps the direct-copy block only when both agents are local to it and their registering callers have the same uid, and strips it before validation, audit, log, link encoding or delivery to any other party. The Broker records the block as direct copy on both entries of the local offer.
- The sending adapter connects to the receiver's socket, verifies the peer uid equals its own effective uid, and sends its source metadata with a duplicate of its read-only source descriptor in an `SCM_RIGHTS` message. No X25519 shared secret, connection key or sealed record is used for direct-copy content. The receiver may keep a standby sealed `Transfer` stream open beside its listener until one path wins; it abandons that stream without sending a record when direct copy wins, and the accept's key remains for fallback to the sealed path.
- The receiving adapter verifies the peer uid, the direct-copy token, offer id, size, SHA-256, block digests, the read-only regular descriptor and its stat identity; copies 64 KiB blocks through the existing part-file checks; verifies the final digest; and publishes by the existing mode, name, fsync and no-clobber rules. The receiver reports each verified offset through `ReportFileProgress`, which extends the Broker's progress clocks, and sends progress and its final outcome to the sender. The sender and receiving adapter both derive no connection key and the Broker receives no content or descriptor.
- A direct handshake that fails before the receiver acknowledges it falls back to the sealed path; whichever path establishes first wins and the other closes before content moves. A direct-copy failure after the receiver acknowledges it ends the transfer without resuming. A source changed during the copy ends with `source_changed` and no security event; a differing final digest ends with `checksum_mismatch` and `file_content_mismatch`. The Broker's offer lifetime, progress bounds, cancel, unregister and audit paths stay authoritative. No mount namespace check is made; the descriptor crosses namespaces, and an unreachable socket path falls back.
- A transfer between two agents of one Broker, direct or over the sealed local path, is not limited by `files.bandwidth` or the reverse 64 KiB per second rate. Those limits apply only to file-transfer connections a Broker forwards between two Brokers.

## Consequences

A same-Broker transfer between adapters of one account moves no content through the Broker and is not slowed by a limit meant for forwarded connections; a transfer between adapters of different accounts uses the sealed direct transport of [ADR-file-local-direct-transport](adr-file-local-direct-transport.md), which moves no record through the Broker and is not limited by `files.bandwidth` either, or its sealed local splice fallback, and a transfer between different Brokers uses the sealed file-transfer connection unchanged.

**Costs accepted:**

- Direct copy requires one Broker, one host and the same OS uid for both registering adapters; different accounts use the sealed direct transport over a Broker-brokered socketpair ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)) or its sealed local splice fallback, and a transfer between different Brokers still passes through the Brokers and their bandwidth limits.
- A direct copy does not resume after its handshake is acknowledged. A socket failure after that ends the transfer with `connection_lost`; only a handshake failure before content moves falls back to the sealed path.
- The same OS account remains the isolation boundary: processes of that account can already read each other's files. The private socket directory, socket mode, peer-credential check and direct-copy token protect the path, while an adapter killed during a transfer may leave its private socket directory and socket file behind.
- Every SDK implements Unix-socket listening and connection, peer-credential checks and `SCM_RIGHTS` descriptor passing; the TypeScript SDK needs native addon functions for them.
- A same-Broker transfer receives no bandwidth backpressure from `files.bandwidth`; its pace is bounded by the adapters, the file system and the transfer's progress and total lifetimes.
- The Broker sees no direct-copy content and relies on the receiving adapter's validated progress reports and result message; the receiving adapter is the only writer of the part file and the only reporter of the direct outcome.
- The local interface gains an additive accept block, direct-copy messages and a progress call; an older sender ignores the block and takes the sealed path, and an older receiver sends no block.
