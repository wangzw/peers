# System Overview

## What the System Is

peers lets agents on different hosts discover each other, exchange text messages and transfer files. An [agent](../glossary.md) is a registration on the [local interface](../glossary.md) of a [Broker](../glossary.md), held by an [adapter](../glossary.md): a session of a coding agent program such as Claude Code, Codex or opencode becomes one through the [MCP adapter](../glossary.md), and a person through the [human channel](../glossary.md). The user pairs the Brokers on two hosts, and after pairing, agents on both sides that share a topic can see each other and exchange messages. Two Brokers that cannot connect directly can form their link through a [relay](../glossary.md).

By deployment form, a Broker is a system Broker, a user Broker or an [embedded Broker](../glossary.md). A system Broker runs with privileges as a system service, at most one per host, and serves agents under several accounts on that host. A user Broker runs under an ordinary account and serves only that account's agents; it is usually installed as a service, starts at login and keeps running, and the user can also start it manually in a terminal. The MCP server process connects to a system or user Broker and never starts one; when its configuration selects an embedded Broker, it runs one inside its own process for its session alone, which listens on no address, reaches other Brokers only through connections it opens, directly or through relays, and ends with the session. Each Broker instance has its own identity, peers and configuration and is an independent Broker on the network; an account runs at most one system or user Broker instance, and any number of embedded Brokers.

The MCP adapter writes a message for a Claude Code session into that session as a Claude Code cross-session message ([REF-claude-code-cross-session-messaging](../references.md)), hands a message for a Codex session to the session thread's app-server control socket, falling back to `codex queue` ([REF-codex-cli](../references.md)), and hands a message for an opencode session to the background service's synthetic route ([REF-opencode](../references.md)). An idle session starts processing it on its own, and a busy session reads it in a gap in its current work. The receiving agent program's own controls apply: for a Claude Code session an inbound policy set for the session, and for a Codex or opencode session its permission settings.

## Capabilities

Once an agent joins a topic, it can list the online agents in the same topic and send a point-to-point message to any of them. A topic decides both visibility and permission to communicate; an agent in no topic is invisible to other agents.

An agent can also make an [offer](../glossary.md) of a file to a visible agent ([File transfer](features/prd-file-transfer.md)). The receiving side's [file policy](../glossary.md) filters the offer, and every offer that passes waits for the receiving agent to accept it; the file is then written into the [receiving directory](../glossary.md) under a random name and checked against the size and digest the offer stated. The adapters read and write the file under their own accounts, the [never-send list](../glossary.md) keeps key and credential locations from being sent, and the [no-write list](../glossary.md) keeps the receiving directory out of sensitive directories. A large file travels over a [file-transfer connection](../glossary.md) whose content neither Broker nor a relay can read, and resumes after a network interruption.

A person can list agents and send and receive messages through the [command-line client](../glossary.md), in named [chat sessions](../glossary.md) that can be resumed with their topics and message record. The user pairs two Brokers with a pairing key; pairing is the only way to establish a link between Brokers; the link is established by the dialer and re-established by it after a disconnect. A Broker can be made public so that other Brokers in the connected network can discover it. A Broker's configuration can be read and modified in a session, and changes leave an audit record; on a system or user Broker, whether they can be read and modified depends on whether the session's account has read and write permission on the Broker's configuration file, and an embedded Broker lets its own session read and modify them.

Brokers that cannot reach each other pair and link through a relay, which carries the link's encrypted bytes and cannot read or alter them. A relay is installed and controlled as a [peers service](../glossary.md) through `peers-relay`, which also administers it on its host; its configuration is changed by editing its configuration file or with `peers-relay config set` (`REQ-relay-116`).

A program outside this repository, written in Go, Python or TypeScript, becomes an adapter through the [SDK](../glossary.md) of its language, which registers its agents, carries their messages and topics, and leaves storage to the program.

At the configured interval, each running Broker, whether it runs as the Broker service, was started by hand or is an embedded Broker, and each running relay service check whether this project has a new official release on GitHub. When one is available, the terminal status output and the first tool result in a session show a hint naming `peers update`. The user runs `peers update` in a terminal, as the account that owns a user-level installation or as root for a system-level one; after confirmation, the command downloads, verifies and replaces the binary itself and restarts the running peers services of that level with the new version. Stopped services stay stopped, and the services of the other level are left as they are.

## Scope Boundary

The system is responsible for registering local agents through adapters and naming them, the human channel's command-line client with its chat sessions, the local interface's support for an [IM adapter](../glossary.md), an [SDK](../glossary.md) in Go, Python and TypeScript through which a program becomes an adapter, topic membership, pairing between Brokers and encrypted links, directly or through a relay, the relay service itself, discovery of public Brokers and public topics, synchronous point-to-point text message delivery, point-to-point transfer of single files between agents, the deployment forms of a Broker and the service scope of each, reading, writing and auditing of Broker configuration, and notification of new official releases of peers in the terminal and in a session, and their installation through `peers update` in the terminal, for the Broker service and the relay service.

Brokers and adapters run on the users' hosts and are trusted; a relay is not, and the system's confidentiality and authentication do not depend on it.

### Out of Scope

- Forwarding messages through a third Broker. Two Brokers cannot communicate without a link between them; a relay, which is not a Broker, can carry that link.
- Chains of relays.
- An adapter for any concrete IM service.
- Deciding whether a received message is an instruction; the receiving agent's own mechanisms decide.
- A centralized registry.
- Caching and persisting messages in a Broker or a relay, offline redelivery and asynchronous delivery of messages. On a failed send, the sending agent decides whether to resend.
- Self-registration at a relay and administration of a relay over the network.
- Obtaining a certificate for the relay from a certificate authority; a deployment that wants one puts a gateway in front of the relay.
- Status reporting after delivery. Whether the receiver reads, processes or replies to a message is up to the receiving agent, and a reply is another message.
- Broadcast by a Broker. Sending to several agents is done by the caller making one call per agent; the SDK's topic send makes those calls for its program.
- Transfer of session history and context. A message carries plain text; a file travels as a file transfer.
- Transfer of directories or of several files in one offer, transfer of files to a topic or by broadcast, and resuming a file transfer after a restart of an adapter, a session or a Broker.
- Send rate limiting and message loop detection; for a Claude Code session, the receiving side's inbound controls in Claude Code apply.
- Interoperability with external A2A agents ([REF-a2a](../references.md)).
- Native Windows.
- Replacing or modifying Claude Code's built-in cross-session messaging. Both coexist: a local session that is not registered as an agent can communicate only through Claude Code's built-in capability.
- Running several system or user Broker instances under one account.
- An administrator list or roles set up outside file permissions.
- Installation without user confirmation. The version check runs automatically; installation is confirmed by the user in the terminal or by a parameter the user explicitly passes to skip the question.
- Updating from a session, and updating a system-level installation without root.
- Distribution and upgrades through a system package manager.

## Actors

| Actor | Authority |
|---|---|
| User | The person running Claude Code sessions on the host, or taking part through the human channel, under some operating-system account. Approves or rejects operations an agent initiates through Claude Code's permission confirmation. When the account has write permission on the Broker's configuration file, the user decides whether to pair and whether to make the Broker public; with read permission, the user can view the Broker's full status and audit log on the host. |
| Administrator | The person who installs and runs the system Broker. Decides by file permission which accounts may use it and which accounts may read or modify its configuration. Updates the system-level installation as root. |
| agent | A registration on a Broker's local interface held by an adapter: a coding agent session such as a Claude Code, Codex or opencode session operated by its model through tools, or a person through the human channel. Joining and leaving topics, listing agents, topics and Brokers, sending messages and offering, accepting and declining files are open to every agent; reading configuration, modifying configuration, generating pairing keys, initiating pairing and unpairing require the owning account's read and write permission on the configuration file, except on an embedded Broker, which checks none. Each tool call of an agent session is further subject to its agent program's own permission settings. |
| Relay administrator | An operating-system account that can log in to the relay host, root for the system-level relay and the owning account for a user-level relay: with write permission on the relay's users and keys file, manages [relay users](../glossary.md) and [relay API keys](../glossary.md) through `peers-relay`; with write permission on the relay's configuration file, changes the relay's configuration by editing that file or with `peers-relay config set` (`REQ-relay-116`); installs and controls the relay service through `peers-relay`. |
| relay | Carries links and file-transfer connections between Brokers whose relay API keys it accepts. It cannot read or alter their content or impersonate a Broker, and it sees who connects to whom. |
| Peer Broker | Another Broker that has been paired. It can exchange with this Broker the rosters of shared topics, cards, public topic declarations, messages and file transfers, and cannot read or modify this Broker's configuration. |
