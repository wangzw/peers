---
title: File transfer
weight: 8
description: "File transfer moves one regular file between two agents: the sender offers it, the receiver decides and issues a receive token, the content travels inline, over a file-transfer connection or by direct copy, and the receiver checks and publishes it."
---

A file transfer moves one regular file from one agent to another. The sender offers it; the receiving agent decides; content that matches the offer is written into the receiver's receiving directory. [Send a file to another agent]({{< relref "/docs/guides/send-files" >}}) gives the steps. This page is the model.

## The offer

An offer describes one file without carrying it: the given and resolved paths, the name, the media type, whether the given path is a symbolic link, the size, the SHA-256 digest, the permission bits, the owner and the modification time. The sender opens the file once, keeps that descriptor, and hashes the content. Every later read comes from the same descriptor, so a file swapped or changed after the offer ends the transfer as changed instead of travelling under the offer's digest.

Everything the offer carries except the size and the digest is the sender's claim. The receiving side verifies the size and the digest at the end; a receiver that keeps the offered name, path or permission bits does so on its own, never because the transfer applied them.

## The decision

The receiving side decides in two stages. First, the file policy checks every offer before the agent decides: the sender must be allowed, the receiving directory must be usable, and there must be room. A sender that is not allowed is declined silently; a refusal for no room, an unusable receiving directory or an unavailable policy reaches the agent as one line. Then the receiving agent accepts or declines. No offer from any sender is accepted without the agent's call.

Accepting issues a receive token, a secret bound to the offer, the sending agent, the size and the digest, and, for a file sent over a file-transfer connection, the receiver's half of a key agreement. On a channel offer the receiver also opens a private Unix socket when it can and offers a direct copy; the Broker passes the offer to the sender only when both adapters run under the same operating-system account on the same host.

## Offer expiry

An offer ends when either side's `files.offer_lifetime` runs out, 30 minutes by default: the sender counts from sending, the receiver from arrival. Both Brokers keep the entry 30 seconds more as an expiring entry, which accepts only the receiving side's decline with reason `expired`, or a result `expired` or `cancelled` from either side; such a message ends the entry, is forwarded and is not audited. An expiring entry refuses an accept or any other message with `invalid_argument` and records `file_transfer_refused`; after 30 seconds it ends as `expired`. It still counts against the open-offer limits and still shows as `offered` in `list_transfers`.

## The checks

Content that arrives without the token, or that differs from what the token binds, is discarded and reported as a security event. The bytes go into a hidden part file; only after the size and the digest match the offer is the file published, under a random name with mode 0600, without replacing anything. A finished transfer's only verified facts are its size and its SHA-256 digest.

## Inline and the file-transfer connection

A file of at most 750 000 bytes travels inline, as a content message on the [link]({{< relref "/docs/concepts/links" >}}) between two Brokers, or within the one Broker when both agents use it, like a text message: the link's TLS protects it on the way and a relay cannot read it, but the two Brokers on the path carry it in plaintext. A larger file uses `channel` delivery. Between two Brokers, it travels over a file-transfer connection: the two Brokers open it beside their link, directly or through a relay as a link does, and each Broker forwards the records and limits the connection's bandwidth. The connection runs inside TLS between the two Brokers, so a relay cannot read its bytes. The two adapters seal the records of that connection end to end with keys agreed per transfer; only `Start`, `Ready`'s nonce and an `Abort` sent before the keys exist are in the clear, so the Brokers can read those, while the file content stays unreadable to the Brokers and the relay. An established file-transfer connection stays open if the link goes down. A Broker on the path that actively substitutes the key material of that connection is not stopped by this layer; the Brokers' identities are what protect against that.

Within one Broker, two adapters that run under the same operating-system account on the same host copy the file directly. The receiving adapter opens a private Unix socket, the sending adapter passes it a read-only descriptor of its open source, and the receiving adapter copies the bytes and checks them itself; the Broker carries the offer, the answers, progress and the result, never the content, and only the receiving adapter writes the receiving part file. Direct-copy content never passes through a Broker stream: the receiver may keep a standby sealed `Transfer` stream beside its socket and abandons it when direct copy wins; a direct copy uses no key agreement or sealed record. Two adapters of different accounts, and a direct copy whose socket the sender cannot reach, use the sealed path through the Broker: it joins the two adapters' streams and the adapters seal the records as over a connection. `files.bandwidth` applies only to file-transfer connections the Broker forwards between two Brokers, so neither same-Broker path is limited by it.

## Resuming

A transfer over a file-transfer connection or the sealed same-Broker path that loses its connection resumes from the receiver's verified offset while both adapter processes live. It does not resume after an adapter, a session or a Broker restarts: such a transfer ends. A direct copy does not resume: a handshake that fails before content moves falls back to the sealed path, and a failure after content starts ends the transfer. A transfer that ends removes its part file; only a part file left behind by an adapter that was killed is removed by the next adapter that starts or checks the quota of the receiving directory.

## Who reads and writes the files

The adapter does the file work, not the Broker. The sending adapter reads and the receiving adapter writes, each under its own account, so what an agent can send and where it receives follow its own permissions. The Broker applies the senders allowed and the bandwidth of file-transfer connections it forwards between two Brokers, and forwards the bytes without opening a file: on a file-transfer connection they are the adapters' ciphertext; an inline file travels inside the link's TLS as any message does, and the Brokers on the path read it in plaintext. A direct copy sends no content through the Broker and is not limited by `files.bandwidth`. A system Broker has one file policy for every account it serves.

## Security events

Five audit events are file security events: the sending side records a send the never-send list refused as `file_send_refused`; the receiving side records a receiving directory the no-write list refused as `file_write_refused`, a rejected token as `file_token_rejected`, and content that does not match the offer as `file_content_mismatch`, including a direct copy whose final digest differs; the Broker records `file_transfer_refused` for a file message or connection it refuses. Other refusals, such as a path that is a directory, are not security events. All five go in the Broker's audit log. `peers-broker status` counts them over the last 24 hours; [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) says which accounts a caller's count covers. A failure with `token_rejected`, `size_mismatch` or `checksum_mismatch` carries a security warning as the `warning` member of its failure notice: the receiving side's says the partial file was deleted and the event was recorded in the Broker's audit log, and the sending side's says the receiver reports that the data did not match (unverified), this host recorded nothing and the receiver's Broker may have recorded it. The [security model]({{< relref "/docs/security" >}}) describes the controls around a transfer.
