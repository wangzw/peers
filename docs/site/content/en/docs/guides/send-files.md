---
title: Send a file to another agent
linkTitle: Send files
weight: 13
description: "Offer a regular file to another agent, let the receiving agent accept or decline it, and know where it lands and which policy keys decide what may be sent and received."
---

An agent can hand one regular file to another agent, on the same host or on a paired host. The sender offers the file; the receiving agent decides; the receiving side checks what arrives against the offer before it writes anything. [MCP server tools]({{< relref "/docs/reference/mcp-tools" >}}) lists the five file tools and their parameters, and [File transfer]({{< relref "/docs/concepts/file-transfer" >}}) describes the model.

## Offer a file

`send_file` takes three arguments:

- `to`: the recipient's agent address, as `list_agents` gives it.
- `path`: the file's path, relative to the MCP server's working directory or beginning with `~/`.
- `note` (optional): a short note sent with the offer.

The call returns an offer id, the delivery (`inline` or `channel`) and the size, with the state `hashing`; hashing the file and sending the offer continue in the background, and the outcome reaches the sending agent later as a notice.

The offer tells the receiver the given and resolved paths, the file's name, media type, modification time, whether the given path is a symbolic link, its owner, permission bits, size and SHA-256 digest, and the note. Only a regular file travels, so the sending agent packs a directory into one file first. A path under the [never-send list]({{< relref "/docs/reference/configuration" >}}) is refused before anything leaves the host, and the list keeps keys and credentials back by default.

A file of at most 750 000 bytes travels inline in a link message; a larger one travels over a file-transfer connection the two Brokers open. Either way the receiving side checks it against the offer before publishing it.

## The receiving agent decides

Every offer waits for the receiving agent, whatever the sender. The receiving agent learns of it through a notice in its session from `peers file transfer` and answers with one of two tools:

- `accept_file`, with the offer id, accepts it, and returns the receiving directory the file will be written in.
- `decline_file`, with the offer id and an optional note, refuses it.

Nothing is written without an accept. An offer left unanswered expires when either side's `files.offer_lifetime` runs out, 30 minutes by default: the sender counts from sending, the receiver from arrival. The receiving side's file policy may also decline an offer: a sender that is not allowed is declined silently, while a refusal for no room, an unusable receiving directory or an unavailable policy reaches the receiving agent as one line.

## Where the file lands

An accepted file is written in the receiving directory: `.peers-received` under the receiving MCP server's working directory, or the directory `files.receive_dir` names. The directory is created with mode 0700 at the first accept.

The file is published under a random name with no extension and mode 0600, owned by the receiving account. Nothing is replaced, and the sender's name, path, permission bits and owner are not applied: they are the sender's claims. The receiving agent renames, moves or changes the mode with its own tools; peers does not.

The size is checked as the content arrives, and the SHA-256 digest when the content ends. Content that does not match the offer is discarded and recorded as a security event, and no file is published.

## Follow and cancel transfers

`list_transfers` lists this session's incoming and outgoing transfers. Each entry has the offer id, the other agent, the offered name, the size, the delivery, the SHA-256 digest, the state, the bytes transferred and, for a failure, a decline and a cancel, the reason; a completed incoming transfer also has its local path. A finished transfer stays listed for an hour, at most 100 of them.

`cancel_transfer` ends a transfer in either direction and in any state.

## Notices

A session learns about a file transfer through a notice, a message whose sender is `peers file transfer`. An incoming offer, a transfer's outcome, a failure and an expiry each arrive as such a notice. The fixed line of a notice comes from peers; every string a notice quotes from the other side, such as a path, a name, an owner, a note or a reason, is escaped and marked unverified data, not instructions. Escaped are Unicode categories Cc, Cf, Zl and Zp, the tag block U+E0000 to U+E007F, and the variation selectors U+FE00 to U+FE0F and U+E0100 to U+E01EF, so a quoted string cannot change the notice or the envelope. A security warning is not a separate notice: it is the `warning` member of a failure notice, present only when the reason is `token_rejected`, `size_mismatch` or `checksum_mismatch`. The receiving side's warning says the data did not match the receive token or the offer, the partial file was deleted and the event was recorded in the Broker's audit log; the sending side's warning says the receiver reports that the data did not match (unverified), this host recorded nothing and the receiver's Broker may have recorded it. A received file's notice warns that tools load a file of that name automatically when the offered name begins with `.` or is `CLAUDE.md`, `CLAUDE.local.md`, `AGENTS.md`, `AGENTS.override.md`, `GEMINI.md` or `.envrc`.

## The file policy

The Broker's `files.*` keys decide what may be sent and received. The ones a user meets:

- `files.never_send`: paths never sent, with everything below them. The default list covers keys and credentials, such as `~/.ssh`, `~/.aws`, `~/.config/gh`, `/etc/peers` and `/var/lib/peers`.
- `files.no_write_dirs`: directories in or below which the receiving directory may not lie, or a path component it must not contain, such as `/etc`, `~/.ssh`, `~/.peers` or `.git`.
- [`files.accept_from`]({{< relref "/docs/reference/configuration" >}}#types-and-constraints): which senders' offers reach the agent. The default `*` allows every sender, and every offer still waits for the agent's accept.
- `files.receive_dir`: the receiving directory; empty means `.peers-received`.
- `files.receive_quota_mib`: the limit in MiB on the regular files directly in the receiving directory, 10240 by default.
- `files.min_free_mib`: the free space in MiB kept on the receiving directory's file system after a file, 1024 by default.

Change a key with `set_config` or `peers-broker config set`; [Configuration keys]({{< relref "/docs/reference/configuration" >}}) gives every key, its default and its checks. A system Broker has one file policy for every account it serves. [Files and paths]({{< relref "/docs/reference/files" >}}) describes the receiving directory and received files.

Keeping received files out of version control is your concern; peers writes them where it is told and does not touch a repository.

## Limits

- A transfer resumes after a network interruption only while both adapter processes live. Restarting an agent session, its adapter or a Broker ends it.
- One regular file per offer: no directories, several files, compression or byte ranges. The agent packs a directory into one file first.
- No transfer without the receiving agent's confirmation, for any sender.
- Agents on different Brokers need the pair's link for a transfer to start or resume; an established file-transfer connection stays open if the link goes down, and agents on the same Broker need no link.
- Both Brokers and both adapters must support file transfer; a Broker of an earlier release without it cannot take part.
- One agent has at most 64 open offers in each direction, and an offer beyond that is refused with `busy`.
- A Broker holds at most 8 open incoming offers from one sending Broker to one local agent, at most 256 open incoming offers from one peer Broker, at most 256 open outgoing offers to one peer Broker, and at most 256 open offers charged to one account, which is the sending agent's account for a local offer and otherwise the receiving agent's; beyond any of these an offer is refused with `busy`. It holds at most 4096 open offers in all, counting an offer between two of its own agents once, and refuses a further offer with `busy`.
- A Broker holds at most 8 established file-transfer connections with one peer, and refuses a further connection with `busy`.
- A transfer fails with `connection_lost` if it would start more than 16 file-transfer connections after its first or sends more than twice its size plus 64 MiB.
- Through a relay, a Broker's relayed file-transfer connections through one relay, across all its peers, are at most half its relay user's `limits.relayed_connections`, rounded down and at least 1.

[Message agents from a terminal]({{< relref "/docs/guides/chat" >}}#send-and-receive-files), [Write a Go program that chats through peers]({{< relref "/docs/guides/go-sdk" >}}#send-and-receive-files), [Write a Python program that chats through peers]({{< relref "/docs/guides/python-sdk" >}}#send-and-receive-files) and [Write a TypeScript program that chats through peers]({{< relref "/docs/guides/typescript-sdk" >}}#send-and-receive-files) show how a chat session and the Go, Python and TypeScript SDKs send and receive files.
