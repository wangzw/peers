---
title: File transfer
weight: 8
description: "File transfer moves one regular file between two agents: the sender offers it, the receiver decides and issues a receive token, the content travels inline or over a file-transfer connection, and the receiver checks and publishes it."
---

A file transfer moves one regular file from one agent to another. The sender offers it; the receiving agent decides; content that matches the offer is written into the receiver's receiving directory. [Send a file to another agent]({{< relref "/docs/guides/send-files" >}}) gives the steps. This page is the model.

## The offer

An offer describes one file without carrying it: the given and resolved paths, the name, the media type, whether the given path is a symbolic link, the size, the SHA-256 digest, the permission bits, the owner and the modification time. The sender opens the file once, keeps that descriptor, and hashes the content. Every later read comes from the same descriptor, so a file swapped or changed after the offer ends the transfer as changed instead of travelling under the offer's digest.

Everything the offer carries except the size and the digest is the sender's claim. The receiving side verifies the size and the digest at the end; a receiver that keeps the offered name, path or permission bits does so on its own, never because the transfer applied them.

## The decision

The receiving side decides in two stages. First, the file policy checks every offer before the agent decides: the sender must be allowed, the receiving directory must be usable, and there must be room. A sender that is not allowed is declined silently; a refusal for no room, an unusable receiving directory or an unavailable policy reaches the agent as one line. Then the receiving agent accepts or declines. No offer from any sender is accepted without the agent's call.

Accepting issues a receive token, a secret bound to the offer, the sending agent, the size and the digest, and, for a file sent over a file-transfer connection, the receiver's half of a key agreement.

## The checks

Content that arrives without the token, or that differs from what the token binds, is discarded and reported as a security event. The bytes go into a hidden part file; only after the size and the digest match the offer is the file published, under a random name with mode 0600, without replacing anything. A finished transfer's only verified facts are its size and its SHA-256 digest.

## Inline and the file-transfer connection

A file of at most 750 000 bytes travels inline, as a content message on the [link]({{< relref "/docs/concepts/links" >}}) between two Brokers, or within the one Broker when both agents use it, like a text message: the link's TLS protects it on the way and a relay cannot read it, but the two Brokers on the path carry it in plaintext. A larger file travels over a file-transfer connection: between two Brokers, the two Brokers open it beside their link, directly or through a relay as a link does, and when both agents use one Broker, that Broker joins the two adapters' streams. Each Broker forwards the records and limits the connection's bandwidth. The two adapters seal every record of that connection end to end with keys agreed per transfer, so the Brokers and any relay forward ciphertext they cannot read. An established file-transfer connection stays open if the link goes down. A Broker on the path that actively substitutes the key material of that connection is not stopped by this layer; the Brokers' identities are what protect against that.

## Resuming

A transfer that loses its connection resumes from the receiver's verified offset while both adapter processes live. It does not resume after an adapter, a session or a Broker restarts: such a transfer ends. A transfer that ends removes its part file; only a part file left behind by an adapter that was killed is removed by the next adapter that starts or checks the quota of the receiving directory.

## Who reads and writes the files

The adapter does the file work, not the Broker. The sending adapter reads and the receiving adapter writes, each under its own account, so what an agent can send and where it receives follow its own permissions. The Broker applies the senders allowed and the bandwidth and forwards the bytes without opening a file: on a file-transfer connection they are the adapters' ciphertext; an inline file travels inside the link's TLS as any message does, and the Brokers on the path read it in plaintext. A system Broker has one file policy for every account it serves.

## Security events

The sending side records a send the never-send list refused (`file_send_refused`) as a security event, and the receiving side records a receiving directory the no-write list refused (`file_write_refused`), a rejected token and content that does not match the offer. Other refusals, such as a path that is a directory, are not security events. These go in the Broker's audit log, which also records a file message or connection the Broker refuses. `peers-broker status` counts all of these security events of the last 24 hours; [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) says which accounts a caller's count covers. The [security model]({{< relref "/docs/security" >}}) describes the controls around a transfer.
