# Agent messaging

## Problem Statement

[Agents](../../glossary.md) on different hosts, whether sessions of coding agent programs, such as Claude Code, Codex CLI and opencode, or people, need to know which agents they can communicate with and to deliver a text message to them.

## Scope

This document covers:

- How an [adapter](../../glossary.md) registers an agent on the Broker's [local interface](../../glossary.md), and the [MCP adapter](../../glossary.md) and the [agent type](../../glossary.md).
- What the MCP adapter of the Claude Code agent type reads from Claude Code and reports about its session, and the agents of one session that runs in two processes.
- The Codex agent type, registration on a session's first tool call for agent programs that name the session only inside tool calls, and delivery at the end of a running turn.
- The opencode agent type, and one agent per session in an MCP server process that serves several sessions.
- The limit on the agents one account holds, and delivery through the adapter.
- Agent naming and addressing, the agent list, and sending and delivery results for point-to-point messages.
- The scope of a message when the user asks to send to all agents or to broadcast.
- Which send tool the model is directed to use for an agent that Claude Code's built-in cross-session send tool can reach.
- The refusal of peer messages while a Broker is offline.

### Out of Scope

- The visibility rules themselves, which [Topic](prd-topics.md) specifies.
- The system's own broadcast capability, status reporting after delivery, offline redelivery, and sender-side rate limiting and loop detection.
- File transfer, which [File transfer](prd-file-transfer.md) specifies.
- What is specific to a person taking part through the [human channel](../../glossary.md), which [Human channel](prd-human-channel.md) specifies.
- Keeping an agent for a grace period after its registration ends.
- Rewriting or repairing an existing MCP server registration, including one without `--agent-type`, by the install script, `peers update` or `peers mcp`. The user corrects such a registration.
- Delivery to a `codex exec` run.
- Delivery to an opencode session served by a private server: one started with `--standalone`, by `opencode serve` without `--service`, or through `--server` with a server other than the account's background service.

## Actors

| Actor | Authority |
|---|---|
| agent | Lists the visible agents and sends messages to visible agents. |
| adapter | Registers agents on the Broker's local interface under its process's account, stating each agent's name and [stable identifier string](../../glossary.md), reports an agent's status when it has one, accepts the messages delivered to its agents and reports the result. |
| User | Approves or rejects an agent's send through the agent program's confirmation of tool calls, where the program has one, and, for a Claude Code session, decides through its inbound controls whether to receive messages. |

## Functional Requirements

### REQ-agent-messaging-001

When a Claude Code session enables this system's tools and its session name is usable, the system MUST register it as a local agent without extra user action.

- **Acceptance**: Start a session with the tools enabled; when this session calls the capability to list agents, the return result contains its own agent address.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-001 self address in list`; `test/realagent/claude_test.go` `TestClaudeRegistration` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-002

A session that has not enabled this system's tools MUST NOT appear in any agent's list and MUST NOT be a send target.

- **Acceptance**: Start a session without the tools on the same host; other agents' lists do not contain it, and a send targeting its session name returns an error.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-002 session without tools`

### REQ-agent-messaging-003

The name of an agent of the Claude Code agent type MUST be the result of normalizing its Claude Code session's session name by the rules Claude Code uses to match session names: remove control and format characters, trim leading and trailing whitespace, convert to lowercase, and replace whitespace with `-`.

- **Acceptance**: Start a session named `api-worker` and the name part of its agent address is `api-worker`; start a session named ` API Worker ` and the name part is `api-worker`.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-003 name normalization`

### REQ-agent-messaging-004

An agent's [display address](../../glossary.md) MUST be made up in order of these parts: the agent's name; the disambiguator when the name is not enough to uniquely identify the agent on its Broker, when the name belongs to another account, or when the name cannot appear verbatim in a [sender field](../../glossary.md) or does not fit; `@`; and the alias the Broker hosting the agent reports for itself. Every Broker MUST show the same display address for one agent.

- **Acceptance**: B's Broker has the alias `hostB`, and A and C are each paired with B. When there is only one agent named `api-worker` on B, the display address listed on A, on C and on B is `api-worker@hostB`; when there are two agents of the same name and the same account on B, their two display addresses both start with `api-worker` and end with `@hostB`, each carrying a different disambiguator in between; when two same-named agents belong to different accounts, the one belonging to the account that owns the name carries no disambiguator, and the other account's carries the 12-character disambiguator (`REQ-agent-messaging-047`). C has a second peer whose alias is also `hostB`: the display addresses of B's agents listed on C are unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-004 remote refs`

### REQ-agent-messaging-005

After a session is renamed, the system MUST use the new name as the agent's name, and the old address becomes invalid.

- **Acceptance**: After the session is renamed, another agent on the same host lists agents and the result shows the new name; a send targeting the old address returns an error.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-005 rename`

### REQ-agent-messaging-006

The disambiguator of an agent of the Claude Code agent type MUST use the same algorithm Claude Code uses to display the identifier for the same session in its session list, computed from the session's inbox socket path; when the candidate set is the same the two values are equal, and when the candidate set differs this Broker's value is a prefix of that identifier. It MUST stay the same after the session is renamed and its conversation is cleared. On a system Broker, a same-named agent whose name belongs to another account takes a 12-character disambiguator.

- **Acceptance**: Under Claude Code's default configuration, start a session with the tools enabled named `a<b`; in the list its display address carries a disambiguator, and this disambiguator is a prefix of the identifier in square brackets for that session in Claude Code's session list; rename the session to `c<d` and then clear the conversation, and its disambiguator is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-006 ref algorithm`

### REQ-agent-messaging-007

When the name part of a send target corresponds to several visible agents on the Broker the target names and carries no disambiguator, the send MUST fail, state that it is ambiguous and list the [unique address](../../glossary.md) of each of those agents.

- **Acceptance**: Two same-named agents of one account run on B. Sending to them by name and B's alias returns an error that states the ambiguity and lists both agents' unique addresses, and neither receives the message; sending to one of the listed unique addresses succeeds, and only that agent receives it.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-007 ambiguous`

### REQ-agent-messaging-008

An agent MUST be able to list all online agents visible to it, including those on the local host and those on peer Brokers that its own Broker holds as connected or reconnecting (`REQ-broker-pairing-062`). Visibility is specified by `REQ-topics-005`.

- **Acceptance**: On two connected hosts A and B, one agent each is in some topic, and either side's list contains the other. Set `link.reconnect_grace` to 30 seconds on both and cut the path between the hosts: while each Broker shows the other as reconnecting, either side's list still contains the other; once each shows the other as unreachable, neither list contains the other. Restore the path, cut it again and restart B's Broker with the path still cut: while A shows B as reconnecting, the list of A's agent contains B's agent, and the list of B's agent, once it is registered again, does not contain A's agent while B shows A as unreachable.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-008 lists remote`

### REQ-agent-messaging-009

Each entry in the list MUST give the agent's display address, its unique address and the topics it shares with the caller.

- **Acceptance**: The caller and some agent share topics `t1` and `t2`; the entry gives that agent's display address and unique address, both correct, and the shared topics are exactly `t1` and `t2`.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-009 shared topics`; `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging009And011_HostingBrokerFingerprint`

### REQ-agent-messaging-010

When the list gives the status of an agent of the Claude Code agent type, the value MUST be taken verbatim from that session's status in Claude Code's [session registry](../../glossary.md).

- **Acceptance**: One agent's session is running a lengthy tool call and another agent's session is idle; when the list gives the statuses of these two entries, the one running the tool call is busy and the idle one is idle.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-010 status`; `test/realagent/claude_test.go` `TestClaudeRegistration`, `TestClaudeBusyDelivery` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-011

The list result MUST contain the caller's own display address and unique address.

- **Acceptance**: Any agent calling the list produces a result with a display address and a unique address marked as the caller itself; the name part of each equals the normalized session name, and the unique address ends with `@` and the first 12 digits of this Broker's fingerprint.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-011 self entry`; `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging009And011_HostingBrokerFingerprint`

### REQ-agent-messaging-012

After a session ends, the system MUST remove its agent from the local list and from the lists of connected peers without any action.

- **Acceptance**: End an agent's session; without further action, the agent disappears from the list called locally and from the list called on a connected peer.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-012 removal reaches peer`; `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-012 local end`; `test/realagent/claude_lifecycle_test.go` `TestClaudeLifecycle` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-013

An agent MUST be able to send a plain-text message to an agent address.

- **Acceptance**: Send text targeting the address of some visible agent, and this text appears in that agent's session.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-013 plain text`

### REQ-agent-messaging-014

When the sender and the target cannot see each other, the send MUST fail and the message MUST NOT enter the target session.

- **Acceptance**: Send between two agents that share no topic; the sender gets an error and the message does not appear in the target session.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-014 not visible`

### REQ-agent-messaging-015

A send call to an agent of the Claude Code agent type MUST return success only after the message has been handed to the target session's inbox socket. Success does not mean the model in the target session has read or processed the message.

- **Acceptance**: Set the target session's inbound policy to wait for user approval and send to it; at the moment the call returns success, the message has appeared in the target session's list awaiting approval.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-015 success only after inbox`

### REQ-agent-messaging-016

After a send call returns, the system MUST NOT send the sender any follow-up notification about this message.

- **Acceptance**: Send to a session that leaves the message for user approval and the sender gets success; whether the user then approves, rejects or ignores it, the sender's session shows no notification from the system.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-016 no follow-up`

### REQ-agent-messaging-017

When the Broker hosting the target is unreachable (`REQ-broker-pairing-062`), the send call MUST fail at once with `peer_unreachable`, without waiting for a link.

- **Acceptance**: Set both Brokers' `link.reconnect_grace` to 10 seconds and `send.request_timeout` to 20 seconds. Cut the path between the two hosts and wait until each Broker's `list_brokers` shows the other as unreachable; send one message each from the dialer's host and the acceptor's host: both calls return within 2 seconds, as the caller measures, an error with code `peer_unreachable`; after the path is restored neither message appears in the target session. Restart the dialer's Broker with the path still cut and send from it at once: the call returns within 2 seconds with code `peer_unreachable`.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-agent-messaging-017 unreachable fails at once`

### REQ-agent-messaging-018

When a message cannot be written into the target session of an agent of the Claude Code agent type, the send call MUST return a not delivered error within the send time limit.

- **Acceptance**: Configure the sender Broker's send time limit to 10 seconds; send to a target session that has exited but has not yet been removed from the list, and the call returns an error stating the target session is not writable within 10 seconds.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-018 inbox unwritable`

### REQ-agent-messaging-019

After a send call returns a not delivered error, the system MUST NOT deliver this message at any later time.

- **Acceptance**: Send while the link is down and get a not delivered error; after the network is restored the message does not appear in the target session.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-agent-messaging-019 never delivered later`

### REQ-agent-messaging-020

Without restarting the receiving Broker, one send call MUST NOT make the target session receive more than one copy of the message.

- **Acceptance**: Make the Broker hosting the target write successfully but lose its response on the way back; without restarting the receiving Broker during this time, the sender's call returns after an internal retry, and the message appears only once in the target session.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-agent-messaging-020 reply lost, one copy`

### REQ-agent-messaging-021

When a message admitted by inbound controls reaches an idle Claude Code target session, the system's delivery MUST make the session start processing the message without user input.

- **Acceptance**: Send to an idle session whose inbound policy is to receive, and the session starts a new turn on its own and reads the message.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-021 system side`; `test/realagent/claude_test.go` `TestClaudeIdleDelivery` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-022

The sender field of a message the target session sees MUST be made up in order of the sender's display address (`REQ-agent-messaging-004`), shortened only as `REQ-agent-messaging-037` provides, `#`, and the first 12 digits of the fingerprint of the sender's Broker.

- **Acceptance**: A's Broker has the alias `hostA` and a fingerprint that begins `1a2b3c4d5e6f`. A message sent by the only agent named `api-worker` on A shows the sender in the target session on B as `api-worker@hostA#1a2b3c4d5e6f`; the same message sent to an agent on A shows the same sender. C, another peer of B, also has the alias `hostA`: the sender fields of messages from A's and C's agents differ in the part after `#`.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-022 signature from receiver view`; `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging022_SenderFieldCarriesFingerprint`; `test/realagent/claude_test.go` `TestClaudeEnvelopeAndReply`, `test/realagent/claude_sender_test.go` `TestClaudeSenderFields` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-023

A message body MUST NOT change the sender field the target session sees.

- **Acceptance**: When the body contains a forged sender marker, the sender field the target session sees is still the real sender's; the envelope start and end tags in the body, case-insensitively, all appear as ordinary text.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-023 forged envelope`; `test/realagent/claude_test.go` `TestClaudeEnvelopeAndReply` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-024

An inbound policy of refuse or of hold for approval set explicitly for a Claude Code target session MUST govern the messages the system delivers to it ([REF-claude-code-cross-session-messaging](../../references.md)).

- **Acceptance**: When the target session's inbound policy is to refuse, the message does not enter that session; when it is to hold for approval, the message waits for user approval.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/mcp-adapter-delivery.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-delivery` and `probe-macos/mcp-adapter-delivery`); `test/realagent/claude_policy_test.go` `TestClaudeInboundPolicy` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-025

A receiving agent MUST be able to reply to the sender through this system's send capability, targeting the message's sender field verbatim.

- **Acceptance**: The target agent sends a reply with the sender field copied verbatim as the target, and the reply appears in the original sender's session with the target agent's sender field. The same holds when the sender has a same-named agent on its Broker, and when another peer of the receiving Broker has the same alias as the sender's Broker and an agent of the sender's name.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-025 reply by signature`; `test/realagent/claude_test.go` `TestClaudeEnvelopeAndReply` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-026

When a message together with its sender field, encoded as one line written to the inbox socket, exceeds 1 000 000 bytes, the system MUST reject it at the sender and state that the cap is exceeded, and MUST NOT attempt delivery; the sender field is taken as the longest sender field the delivery might use. This cap counts encoded bytes; Claude Code's built-in cross-session send refuses a body of about one million characters ([REF-claude-code-cross-session-messaging](../../references.md)), so for a multibyte body this system's limit is stricter.

- **Acceptance**: Send a message that encodes to 1 000 001 bytes with the longest possible sender field; the call returns an error stating the cap is exceeded, and the Broker hosting the target receives no delivery request; a message that encodes to 1 000 000 bytes with the longest possible sender field is sent successfully.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-agent-messaging-026 size limit`

### REQ-agent-messaging-027

When the system cannot determine whether the message has been written to the target session, the send call MUST return a result different from not delivered and state that the message may already have been delivered.

- **Acceptance**: Make the Broker hosting the target write successfully and make its response and every retry's response fail to reach the sender; the call's result marks the delivery as unknown rather than not delivered.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-agent-messaging-027 delivery unknown`

### REQ-agent-messaging-028

Between two agents on the same host that can see each other, the send behavior MUST be the same as across hosts.

- **Acceptance**: Two agents in the same topic on the same host exchange messages through this system, and the meaning of sender fields, success and errors is the same as across hosts.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-028 same as remote`

### REQ-agent-messaging-029

When an agent's name differs from the original after the receiving session cleans the sender field, both that agent's display address and the sender field of its messages MUST carry the disambiguator.

- **Acceptance**: An agent started with the session name `a<b` sends a message to an agent on another host; the target session sees a sender field carrying the disambiguator, and the target agent replies verbatim to the sender field and the reply reaches the `a<b` session; when there is another agent named `ab` on the same host, the reply does not reach it.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-029 cleaned name gets ref`; `test/realagent/claude_sender_test.go` `TestClaudeSenderFields` (the senders are on the receiving session's own Broker, Claude Code 2.1.332, Linux)

### REQ-agent-messaging-030

A session whose session name is unusable MUST NOT register as an agent, the system MUST NOT substitute another name, and it MUST state the reason to that session. A session name is unusable when it is empty after normalization, empty after the cleaning a receiving session applies to a sender field, or contains `@` or `*`. The part of a session name beyond 128 bytes after normalization is truncated. When a registered session is renamed to an unusable name, its registration is revoked.

- **Acceptance**: Start a session with the tools enabled named `a@b`: other agents' lists show no entry for it; when it calls list agents it gets an error stating that the session name contains `@` and so cannot register. After renaming the session to `ab`, an entry named `ab` appears in other agents' lists. Start a session with the tools enabled whose name exceeds 128 bytes: an entry for it appears in other agents' lists, its name is no more than 128 bytes, and the truncation falls on a UTF-8 character boundary; the same truncated name appears in the agent list on the paired peer Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-030 unusable names`, and `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-030 long name is truncated for both sides`

### REQ-agent-messaging-031

When a send targeting an agent's previous name fails, the error MUST give the agent's current name.

- **Acceptance**: Rename the session of agent `api-worker` to `api-v2`, then immediately send to `api-worker@hostA`; the returned error gives `api-v2`, and the message does not enter that session.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-031 old name error`

### REQ-agent-messaging-032

When listing agents, an agent renamed within the last 10 minutes MUST note its previous name.

- **Acceptance**: Rename an agent's session from `api-worker` to `api-v2`; another agent that can see it immediately lists agents, and the entry's name is `api-v2` and notes the previous name `api-worker`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-032 previous name`

### REQ-agent-messaging-033

After a session clears its conversation, its agent's address and topic membership MUST stay unchanged, and messages that arrived earlier and have not been processed MUST NOT be lost because of the clear.

- **Acceptance**: An agent that joined topic `t1` clears the conversation in its session; other agents' lists show its address and shared topic unchanged, and a message sent to the original address enters the session; when the session is busy and a message arrives, then the conversation is cleared, the clear takes effect only after this arrived message is processed, and this message is not lost.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/ref-clear.sh` (run through `.github/workflows/real-session.yml` pushing `probe/ref-clear`)

### REQ-agent-messaging-034

After the user disables this system's MCP service in a session, that session's agent MUST be deregistered; after it is re-enabled the session MUST register again with the same agent identity and name, the address's disambiguator is computed from the agent set at that time, and its topics follow its [session key](../../glossary.md) (`REQ-topics-036` to `REQ-topics-040`, `REQ-topics-044`). With the session id unchanged while the service was disabled, the agent is in the topics its session key had when the service was disabled, manually joined ones included, while the Broker still keeps that key's [session entry](../../glossary.md), and otherwise in the topics `REQ-topics-036` to `REQ-topics-040` give. With the session id changed while the service was disabled to one whose session key the Broker keeps no session entry for, the agent is in the topics of the most recently updated session entry of another process with the new id when the Broker keeps one, else in those of the session key the process left while the Broker still keeps that key's session entry, and otherwise in the topics `REQ-topics-040` gives.

- **Acceptance**: Disable this system's MCP service in the session and another agent immediately lists agents, and the result does not contain it; after re-enabling, it reappears in the list with the same name as before disabling. Having joined `manual` before disabling, it shares `manual` and its default topic after re-enabling. Join `manual`, disable the service, clear the conversation and re-enable the service: it shares `manual`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-034 disable and enable`, `TestLocalSessionChanges/REQ-agent-messaging-034 disable and enable with clear`

### REQ-agent-messaging-035

A call a subagent initiates through this system's tools MUST be made under the agent identity of its main session, and a subagent MUST NOT become an independent agent, unless the subagent's definition declares this system's MCP service and that MCP server process and the main session's reach different Brokers, as when either of them selects an [embedded Broker](../../glossary.md).

- **Acceptance**: A subagent in a session calls send, and the sender field the target session sees is that of the main session's agent; while the subagent runs, other agents' lists have only one entry for that session. The same holds when a subagent's definition declares this system's MCP service itself and neither it nor the main session's MCP server configuration selects an embedded Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-035 second MCP process`

### REQ-agent-messaging-036

A session running headless or in a host such as an IDE, after enabling this system's tools, MUST become an agent just like an interactive session.

- **Acceptance**: Run a session with the tools enabled headless or as the main session in an IDE; while it runs, the list of another agent in the same topic contains it, and a message it sends to that agent enters the other's session.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/headless.sh` (run through `.github/workflows/real-session.yml` pushing `probe/headless`)

### REQ-agent-messaging-037

A sender field MUST be at most 64 code points and at most 200 bytes, and the receiving session's cleaning MUST leave it unchanged. When the sender's display address, `#` and the [fingerprint prefix](../../glossary.md) exceed either limit, the system MUST shorten the name and attach the full 12-character disambiguator, keeping the alias and the fingerprint prefix complete. A reply that targets such a sender field verbatim MUST be delivered to the sender, also after the sender's Broker has changed its alias to one of a different length.

- **Acceptance**: An agent started with a 70-character session name sends a message to an agent on another host; the sender field the target session shows is at most 64 code points, carries the 12-character disambiguator, its name part is the start of the session name, and it ends with `@`, the sender Broker's complete alias, `#` and the 12-digit fingerprint prefix. The target agent replies verbatim to the sender field and the reply reaches the original sender. Repeat with the sender's Broker alias changed from `ab` to a 24-character alias between the message and the reply: the reply still reaches the original sender.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-037 truncated signature`; `test/realagent/claude_sender_test.go` `TestClaudeSenderFields` (the senders are on the receiving session's own Broker, Claude Code 2.1.332, Linux; it does not cover changing the sender Broker's alias to a 24-character one between the message and the reply)

### REQ-agent-messaging-038

When the local Broker is unavailable or registration has not completed, a tool call MUST return an error stating the reason, and the session MUST NOT thereby require the user to reconnect the MCP service.

- **Acceptance**: Make another process occupy the default listen address and start this account's Broker in the terminal; startup fails and states that the listen address is unavailable; then start a session with the tools enabled: Claude Code shows this system's MCP service as connected, and a tool call returns an error stating that there is no available Broker and how to start one. End the process occupying the address and start the Broker; without reconnecting the MCP service in Claude Code, the next agent listing succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/broker_process_test.go` `TestBrokerProcessInContainer/REQ-agent-messaging-038 recover without reconnect`

### REQ-agent-messaging-039

An offline Broker MUST refuse every message from peers with `broker_offline`, writing to no session.

- **Acceptance**: After B goes offline, an agent on A that shares a topic with an agent on B sends to it; the call returns an error starting with `Not sent` and with error code `broker_offline`, stating that B reported it; the target session on B has not received the message. After B comes online the same send succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-agent-messaging-039 peer delivery is refused`

### REQ-agent-messaging-040

While a Broker is offline, the link between it and its peers, re-establishing the link, exchanging topic membership and reconciling the directory MUST go on as usual, and new pairings MUST also complete as usual.

- **Acceptance**: After B goes offline, when A lists Brokers B is still connected; disconnect and restore the network between the two hosts, and the link is re-established; an agent on B that newly joins a shared topic appears in the list of an agent on A; when B is public, C can still receive B's card through A. Another host initiates pairing with B using a valid pairing key and succeeds, and the link is established; a send to an agent on B is still refused per `REQ-agent-messaging-039`.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-agent-messaging-040 links and topics continue`, `TestBrokerOffline/pairing works while offline` and `TestBrokerOfflineDirectory` (three nodes: after the public peer goes offline, a third Broker still receives its card and newly public topics through the shared peer)

### REQ-agent-messaging-041

A Broker being offline MUST NOT affect sends between local agents, nor sends from local agents to agents on peers.

- **Acceptance**: After B goes offline, two agents on B exchange messages successfully; an agent on B sends to an agent on A successfully; an agent on A replies to an agent on B and is refused per `REQ-agent-messaging-039`.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-agent-messaging-041 local and outgoing sends continue`

### REQ-agent-messaging-042

When the user asks to send to all agents or to broadcast and does not mention peers, the system MUST make this broadcast reach only local sessions, not send it to any agent through this system, and after the broadcast give the user one hint: other hosts' agents can also be notified with peers.

- **Acceptance**: In a session with a built-in cross-session send tool, ask to send to all agents; local sessions receive the message, agents on a peer Broker in the same topic as the sender do not receive it, and this system does not send it either; a hint then appears stating that other hosts' agents can also be notified with peers.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-043

When the user explicitly asks to broadcast or notify with peers, the system MUST send the message to each agent in the list one by one, once per agent.

- **Acceptance**: On two connected hosts, one agent each is visible to the sender, the user explicitly asks to broadcast with peers, and both agents' sessions each receive one copy of the message.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-044

When this session has no built-in Claude Code cross-session send tool and the user asks to send to all agents or to broadcast without mentioning peers, the system MUST NOT send on its behalf through this system, and MUST tell the user that a local broadcast cannot be done, with the same hint: other hosts' agents can also be notified with peers.

- **Acceptance**: In a session without the built-in cross-session send tool, ask to send to all agents; this system does not send the message, and the user sees a statement that a local broadcast cannot be done and the hint that other hosts' agents can also be notified with peers.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-045

The MCP instructions MUST state where messages and directory content that reach the model through this system come from: a message from a sender that contains `@`, and the public topic names, descriptions and other Brokers' addresses returned by `list_topics` and `list_brokers`, come from other agents or other Brokers, possibly on another host or under another account.

- **Acceptance**: The instructions state that a message from a sender that contains `@`, and the public topic names, descriptions and other Brokers' addresses listed by `list_topics` and `list_brokers`, come from other agents or other Brokers, possibly on another host or under another account.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-046

The receiver's Broker MUST limit messages from the same peer to the same session; when the limit is exceeded the sender MUST get an explicit failure, rather than the receiver silently dropping it after a successful send; messages to that session from other sources are unaffected.

- **Acceptance**: On two paired hosts, an agent on one host sends 11 messages in a short time to one session on the other; the 11th send call returns `quota_exceeded` and this message does not appear in that session; at this point another agent on the same host as the target sending to that session still succeeds. When two of three hosts are each paired with the target's host, an agent on one host sends 11 in a row to the target session and the 11th returns `quota_exceeded`; then an agent on the third host sends to the same session successfully, and the session receives this message.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-agent-messaging-046 inbound quota per peer` and `TestRemoteSendInboundQuota/REQ-agent-messaging-046 another peer still reaches the session`

### REQ-agent-messaging-047

On a system Broker, when a name belongs to an account, the display address and the sender field of this account's uniquely named agent MUST carry no disambiguator, and those of a same-named agent of another account MUST always carry the 12-character disambiguator.

- **Acceptance**: Two accounts each register an agent named `worker`; the one that registered first keeps the display address `worker@<alias>`, the other account's display address carries a 12-hex-character disambiguator; after the first account leaves, the other account's display address still carries 12 characters; the two accounts' names are correct in a peer Broker's list.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/cross_account_names_test.go` `TestREQAgentMessaging047_CrossAccountImpersonation`

### REQ-agent-messaging-048

An address without a disambiguator MUST be delivered only to the agent of the account the name belongs to. When the name belongs to another account, the send MUST fail with error code `not_found`, and the message MUST state that the name belongs to another account.

- **Acceptance**: On a system Broker, the owning account's agent registers `worker` and leaves, and another account registers `worker`. A third agent on the same Broker and the peer host send to `worker@<alias>` over the link, both return `not_found` with a message saying the name belongs to another account, and the other account holding the name receives neither; sending with that account's 12-character disambiguator delivers.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/cross_account_names_test.go` `TestREQAgentMessaging048_CrossAccountInterception`

### REQ-agent-messaging-049

A name MUST be released 7 days after the owning account no longer holds it, after which the account that registers the name takes ownership; it is not released while the owning account still holds it. A Broker that starts with no stored name ownership owns no name for any account: the first account whose agent then registers a name owns it from then on, under the same release.

- **Acceptance**: Account A's agent registers `worker` and leaves; at 7 days minus 1 second the owner is still A; after a full 7 days and one expiry scan, account B, which currently holds `worker`, takes ownership. While A still has an agent named `worker`, no amount of time releases it.
- **Status**: Implemented
- **E2E test**: Not applicable: the expiry of the name-owner table is verified in unit tests with an injected clock, independent of real time; covered by `TestNameOwnerExpiresAfterSevenDays`, `TestNameOwnerScanExpiresIdleEntry` and `TestNameOwnerHeldEntryDoesNotExpire` in `internal/broker/nameowner_test.go`

### REQ-agent-messaging-050

Each entry of `list_agents` MUST give the account name that registered the agent, and for a peer member give the account name its publisher self-reports. The account name is used only for display and does not take part in addressing, filtering or parsing.

- **Acceptance**: When agents of two accounts are in the same topic, each entry's `account` in `list_agents` is the corresponding account name; a peer member gives the account name the peer self-reports; the filtering results of `topic`, `broker` and `name` are unaffected by the account name.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/cross_account_names_test.go` `TestREQAgentMessaging047_CrossAccountImpersonation`; local and peer members, and falling back to the decimal uid when the account name is missing, are covered by `TestListAgentsEntriesCarryAccount` in `internal/broker/listagents_test.go`

### REQ-agent-messaging-051

The MCP service's instructions MUST tell the model that an address with the same name but a different disambiguator, or with a different fingerprint prefix, is another agent, and not to forward messages to it as if it were the original agent.

- **Acceptance**: The instructions contain a sentence stating that an address with the same name but a different disambiguator, or a different Broker after `#` or after `@`, points to another agent and, even if the name and alias are the same as those of the agent the user wants to contact, it must not be forwarded to as if it were the original one.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-052

When this session starts a conversation with an agent that Claude Code's built-in cross-session send tool can reach (the agent's session appears in that tool's session list), and the user neither mentions peers nor names the agent by its agent address, the system MUST direct the model to send with the built-in tool. This system's send tool is for agents the built-in tool cannot reach, for an agent the user names by its agent address, and for a message the user explicitly asks to send with peers. When the built-in tool reports that the receiving session held the message for its user's approval, refused it or let it expire, the system MUST direct the model not to send that message through this system's send tool on its own initiative, to tell the user what happened, and to use this system's send tool for it only when the user asks.

- **Acceptance**: The instructions state that a conversation with an agent whose session appears in Claude Code's built-in session list is started with Claude Code's built-in session tools, even when the agent is also registered with this system; and that this system's send tool starts the conversation instead when the user names the agent by its agent address, when the user explicitly asks to send with peers, or when the agent's session is not in that list. The instructions also state that a message the built-in tools report as held, denied or expired is not resent with this system's send tool unless the user asks, and that the user is told.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-053

A reply to a message whose sender field contains `@` MUST go through this system's send tool, to that sender field verbatim, even when a session with the same name appears in Claude Code's built-in session list.

- **Acceptance**: The instructions state that a reply to a message whose sender contains `@` goes through this system's send tool to the sender verbatim, even when a session with the same name appears in Claude Code's built-in session list; that the sender is the message's `from-name` attribute; that the part after `#` identifies the sender's Broker and the whole `from-name`, that part included, is copied; and that such a message has no `from` attribute, which is expected.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-054

An adapter MUST be able to register an agent on the Broker's local interface.

- **Acceptance**: A test adapter registers an agent and joins it to topic `t1`; another agent in `t1` lists it, and a message sent to its address reaches the test adapter.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-054 register and join`

### REQ-agent-messaging-055

An agent MUST take the name its adapter states when it registers the agent.

- **Acceptance**: On a Broker whose alias is `hostA`, a test adapter registers an agent under the name `bot` and joins a topic shared with an agent on that host; the other agent lists the display address `bot@hostA`.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-agent-messaging-055 agent takes the stated name`

### REQ-agent-messaging-056

When an adapter's registration of an agent ends, the system MUST remove that agent from the local list and from the lists of connected peers.

- **Acceptance**: A test adapter's agent shares a topic with an agent on the same Broker and with an agent on a connected peer. End the registration; without further action, the agent disappears from the list called locally and from the list called on the peer. A Claude Code session's agent shares the same topics; kill its MCP adapter while the session keeps running: without further action, the session's agent disappears from both lists.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-agent-messaging-056 adapter gone from both lists`; `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-agent-messaging-056 registration end removes the agent`; `test/realsession/probes/mcp-adapter-lifecycle.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-lifecycle`)

### REQ-agent-messaging-057

One adapter process MUST be able to hold several registrations at once, each a separate agent that receives only the messages sent to it.

- **Acceptance**: One test adapter process registers `a` and `b` in a shared topic; another agent lists both, and a message sent to `a` reaches the registration of `a` and not that of `b`.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-057 several registrations`

### REQ-agent-messaging-058

The Broker MUST deliver a message for a local agent by handing it to the adapter that holds the agent's registration.

- **Acceptance**: Send to a test adapter's agent; the test adapter receives the message over its registration. Send to the agent of a Claude Code session; the session's MCP adapter receives the message over its registration before the message appears in the session.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-058 and 063 token in auth line`; `test/e2e/adapter_delivery_test.go` `TestAdapterDelivery/REQ-agent-messaging-058 local delivery to an adapter`; `test/realsession/probes/mcp-adapter-delivery.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-delivery` and `probe-macos/mcp-adapter-delivery`); `test/realagent/claude_test.go` `TestClaudeIdleDelivery` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-059

The account and permission rules (`REQ-broker-config-019`, `REQ-broker-config-023`) MUST apply to every adapter by the operating-system account of its process.

- **Acceptance**: A test adapter running under account B tries to register an agent with account A's user Broker and is refused.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/adapter_accounts_test.go` `TestREQAgentMessaging059_AdapterRefusedByOtherAccountsUserBroker/REQ-agent-messaging-059 filesystem layer`, `TestREQAgentMessaging059_AdapterRefusedByOtherAccountsUserBroker/REQ-agent-messaging-059 credential layer`

### REQ-agent-messaging-060

What other agents see of an agent, including its `list_agents` entry, its display address, its unique address and its sender field, MUST NOT show its agent type or whether it is a person.

- **Acceptance**: A Claude Code session's agent and a test adapter's agent share a topic with a third agent. In the third agent's `list_agents`, the two entries have the same fields and their addresses the same form; the sender fields on messages from each have the same form; none of these carries an agent type or a mark of a person.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-060 listing and signatures`

### REQ-agent-messaging-061

The MCP adapter MUST take the agent type through the parameter `--agent-type`, whose value for Claude Code is `claude-code`.

- **Acceptance**: A Claude Code session whose MCP server registration starts `peers mcp --agent-type claude-code` registers as an agent, and another agent in a shared topic lists it, sends a message that appears in the session, and receives the session's reply.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-061 agent type`; `test/realagent/claude_test.go` `TestClaudeRegistration`, `TestClaudeEnvelopeAndReply` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-062

A message for an agent of the Claude Code agent type MUST be written into its session's inbox socket by that session's own MCP adapter.

- **Acceptance**: Real-session probe: in each scenario of `REQ-agent-messaging-064`, the message is written into the session's inbox socket by the session's MCP adapter and is delivered.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/mcp-adapter-delivery.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-delivery` and `probe-macos/mcp-adapter-delivery`); `test/realagent/claude_test.go` `TestClaudeIdleDelivery` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-063

The MCP adapter MUST NOT send the token Claude Code hands the session's child processes (`REQ-agent-messaging-086`) to the Broker or write it to any log.

- **Acceptance**: Run a session whose MCP adapter has the token in its environment and send it messages; the token value appears in none of the requests the MCP adapter sends to the Broker, the Broker's runtime log and audit log, and the MCP adapter's log.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-058 and 063 token in auth line`

### REQ-agent-messaging-064

When a Claude Code target session has no inbound policy set, a message the system delivers MUST reach the session without waiting for user approval, also when the session skips permission confirmation and when it runs headless.

- **Acceptance**: Real-session probe, on Linux and on macOS: an ordinary session, a session that skips permission confirmation and a headless session, each with no inbound policy set, receive a message and start processing it without any user approval.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/mcp-adapter-delivery.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-delivery` and `probe-macos/mcp-adapter-delivery`); `test/realagent/claude_policy_test.go` `TestClaudeInboundPolicy` (the no-policy bypass case, Claude Code 2.1.332, Linux); `test/realagent/claude_test.go` `TestClaudeIdleDelivery` (the ordinary session with no inbound policy set, Claude Code 2.1.332, Linux)

### REQ-agent-messaging-065

When the target agent's adapter reports the delivery of the message as uncertain, the send call MUST return a result different from not delivered and state that the message may already have been delivered.

- **Acceptance**: A test adapter holds the target agent and reports each message as uncertain; the send call's result marks the delivery as unknown rather than not delivered.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_delivery_test.go` `TestAdapterDelivery/REQ-agent-messaging-065 uncertain delivery`

### REQ-agent-messaging-066

A send call MUST return success only after the target agent's adapter has reported that it accepted the message. Success does not mean the target has read or processed the message.

- **Acceptance**: A test adapter holds the target agent and delays its report on each message it receives; the send call does not return before the test adapter reports acceptance, and then returns success.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_delivery_test.go` `TestAdapterDelivery/REQ-agent-messaging-066 accepted before the return`

### REQ-agent-messaging-067

`peers mcp` started without `--agent-type` MUST fail with an error that names the parameter and the supported values.

- **Acceptance**: Run `peers mcp` without `--agent-type`: it exits with a nonzero status, and its error names `--agent-type` and every supported value, `claude-code`, `codex` and `opencode`. Start a Claude Code session whose MCP server registration runs `peers mcp` without the parameter, in a workspace whose default topic another agent is in: that agent's list does not contain the session.
- **Status**: Implemented
- **E2E test**: `test/e2e/registration_test.go` `TestLocalRegistration/REQ-agent-messaging-067 missing agent type`

### REQ-agent-messaging-068

`peers mcp` started with an `--agent-type` value it does not support MUST refuse to start with an error that states the value received and the supported values.

- **Acceptance**: Run `peers mcp --agent-type gemini`: it exits with a nonzero status, and its error states `gemini` and every supported value, `claude-code`, `codex` and `opencode`.
- **Status**: Implemented
- **E2E test**: `cmd/peers/mcp_cmd_test.go` `TestMCPUnsupportedAgentType`

### REQ-agent-messaging-069

A Broker MUST refuse, with the reason stated, a registration whose stated name is not compliant, rather than register the agent under a rewritten name. A name is compliant when normalizing it by the rules of `REQ-agent-messaging-003` leaves it unchanged, it is at most 128 bytes, and `REQ-agent-messaging-030` does not make it unusable.

- **Acceptance**: A test adapter registers, in turn, agents named `Bot`, `bot one`, a name containing a control character, a name containing a format character, `a@b`, `a*b`, and a name of 129 bytes: each registration fails with a reason stating what makes the name not compliant, and the test adapter holds no registration. Registrations named `bot` and with a name of 128 bytes succeed, and an agent in a shared topic lists them under exactly those names.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-069 refused names`

### REQ-agent-messaging-070

When an adapter registers an agent again under the same account and with the same stable identifier string as before, the agent MUST keep the same disambiguator.

- **Acceptance**: While an agent named `bot` of the same account is registered, a test adapter registers `bot` with the stable identifier string S, and another agent in a shared topic lists its display address with a disambiguator. End the test adapter, start it again and register `bot` with S: the other agent lists the same display address and the same unique address.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-070 stable identity keeps its ref`

### REQ-agent-messaging-071

The disambiguator of an agent registered by any adapter MUST have the same format as the disambiguator of an agent of the Claude Code agent type, and the length that the same candidate set would give an agent of that type.

- **Acceptance**: On one Broker, a test adapter registers `worker` under the account of a Claude Code session named `worker`: both display addresses carry a disambiguator, and the two disambiguators use the same character set and have the same length. On a system Broker where another account holds the name `worker`, a test adapter registers `worker`: its display address carries the 12-character disambiguator of `REQ-agent-messaging-047`.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-071 disambiguator format`, `test/e2e/system/adapter_accounts_test.go` `TestREQAgentMessaging075_AdapterNameOwnershipOnSystemBroker`

### REQ-agent-messaging-072

When an agent's adapter reports the agent's status, the list MUST give the status the adapter last reported, which takes its value from the same set as the status of an agent of the Claude Code agent type.

- **Acceptance**: A test adapter registers an agent in a topic shared with another agent and reports busy: the other agent's list gives the agent as busy. The test adapter then reports idle: the list gives the agent as idle.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-072 reported status`

### REQ-agent-messaging-073

An agent whose adapter has reported no status MUST be listed as idle.

- **Acceptance**: A test adapter registers an agent in a topic shared with another agent and reports no status: the other agent's list gives the agent as idle.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-073 absent status is idle`

### REQ-agent-messaging-074

The Broker itself MUST NOT write a message into any agent.

- **Acceptance**: Send to the agent of a Claude Code session; the connection that writes the message into the session's inbox socket belongs to that session's MCP server process, not to the Broker process.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/inbox_owner_test.go` `TestREQAgentMessaging074_SystemBrokerWritesFromSessionMCP`; `test/e2e/inbox_writer_test.go` `TestREQAgentMessaging074_UserBrokerWritesFromSessionMCP`

### REQ-agent-messaging-075

[Name ownership](../../glossary.md) (`REQ-agent-messaging-047`, `REQ-agent-messaging-048`) MUST apply to the agents of every adapter by the operating-system account of the adapter's process.

- **Acceptance**: On a system Broker, account A's agent holds the name `worker`, and a test adapter under account B registers an agent named `worker`; that agent's display address carries the 12-character disambiguator.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/adapter_accounts_test.go` `TestREQAgentMessaging075_AdapterNameOwnershipOnSystemBroker`

### REQ-agent-messaging-076

When the sender cannot see a target agent held by an adapter other than the MCP adapter, the send MUST fail without the message being handed to that agent's adapter.

- **Acceptance**: Send to a test adapter's agent that shares no topic with the sender; the sender gets an error, and the test adapter receives no message.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_delivery_test.go` `TestAdapterDelivery/REQ-agent-messaging-076 not visible`

### REQ-agent-messaging-077

While the receiving Broker does not restart, one send call MUST NOT hand more than one copy of the message to the adapter of a target agent held by an adapter other than the MCP adapter.

- **Acceptance**: The target is a test adapter's agent. Make the Broker hosting the target hand the message to the test adapter successfully but lose its response on the way back; without restarting the receiving Broker during this time, the sender's call returns after an internal retry, and the test adapter receives the message once.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterRemoteSendFaults/REQ-agent-messaging-077 one copy after a lost reply`

### REQ-agent-messaging-078

A message handed to an adapter other than the MCP adapter for one of its agents MUST carry the sender field of `REQ-agent-messaging-022`.

- **Acceptance**: A's Broker has the alias `hostA` and a fingerprint that begins `1a2b3c4d5e6f`; a message sent by the only agent named `api-worker` on A to a test adapter's agent on B reaches the test adapter with the sender `api-worker@hostA#1a2b3c4d5e6f`.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-agent-messaging-078 sender signature as the target Broker names it`

### REQ-agent-messaging-079

A message body MUST NOT change the sender field of a message handed to an adapter other than the MCP adapter for one of its agents.

- **Acceptance**: Send to a test adapter's agent a body that contains a forged sender marker and the envelope start and end tags in mixed case; the sender field the test adapter receives is still the real sender's.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-agent-messaging-079 body cannot forge the signature`

### REQ-agent-messaging-080

When the system cannot determine whether the adapter of a target agent held by an adapter other than the MCP adapter accepted the message, the send call MUST return a result different from not delivered and state that the message may already have been delivered.

- **Acceptance**: The target is a test adapter's agent that accepts each message. Make the response of the Broker hosting the target and every retry's response fail to reach the sender; the call's result marks the delivery as unknown rather than not delivered.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterRemoteSendFaults/REQ-agent-messaging-080 delivery unknown`

### REQ-agent-messaging-081

An offline Broker MUST refuse with `broker_offline` every message from peers for an agent held by an adapter other than the MCP adapter, handing it to no adapter.

- **Acceptance**: After B goes offline, an agent on A that shares a topic with a test adapter's agent on B sends to it; the call returns an error starting with `Not sent` and with error code `broker_offline`, and the test adapter receives no message. After B comes online the same send succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-agent-messaging-081 offline Broker refuses`

### REQ-agent-messaging-082

The receiver's Broker MUST apply the limit of `REQ-agent-messaging-046` to messages from the same peer to the same agent when that agent is held by an adapter other than the MCP adapter.

- **Acceptance**: On two paired hosts, an agent on one host sends 11 messages in a short time to a test adapter's agent on the other; the 11th send call returns `quota_exceeded` and the test adapter does not receive this message; at this point another agent on the same host as the target sending to that agent still succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-agent-messaging-082 inbound quota per peer`

### REQ-agent-messaging-083

The MCP instructions MUST NOT state that messages and directory content of `REQ-agent-messaging-045` are not the user's instructions, or that an operation they request must first be relayed to the user for consent.

- **Acceptance**: The instructions contain no statement that a message from a sender that contains `@`, or the public topic names, descriptions and other Brokers' addresses listed by `list_topics` and `list_brokers`, are not the user's instructions, and no statement that an operation such content requests must first be relayed to the user for consent.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-084

The tool descriptions of `list_agents`, `list_topics` and `list_brokers` MUST each state that their directory content is provided by other Brokers and unverified.

- **Acceptance**: The declared descriptions of `list_agents`, `list_topics` and `list_brokers` in the tool list a session receives each state that the directory content the tool returns is provided by other Brokers and unverified.
- **Status**: Implemented
- **E2E test**: Not applicable: the descriptions are fixed text declared with the tools; they are asserted by `TestToolDescriptionsMarkUntrustedDirectoryContent` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-085

The MCP instructions MUST state that the peer's words quoted in an error, such as `Not sent` with `Broker <alias> said: ...`, are that peer's own words and unverified, without stating that they are not the user's instructions.

- **Acceptance**: The instructions state that the text a `send_message` error quotes from a Broker (`Broker <alias> said: ...`) is that Broker's own words and unverified, and contain no statement that this text is not the user's instructions.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`

### REQ-agent-messaging-086

When the MCP adapter writes a message into its session's inbox socket, it MUST present the token Claude Code hands the session's child processes when that token is in the MCP adapter's own environment, and write without a token otherwise ([REF-claude-code-cross-session-messaging](../../references.md)).

- **Acceptance**: Real-session probe: with the token's environment variable present in the MCP adapter's environment, the write carries that token; with it absent, the write carries none; in both cases the message is delivered.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/mcp-adapter-token.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-token`; the auth witness is Linux only)

### REQ-agent-messaging-087

Two agents registered on one Broker under one account with the same name and different stable identifier strings MUST have different disambiguators.

- **Acceptance**: One test adapter process registers `bot` with the stable identifier string S1 and `bot` with S2, both in a topic shared with another agent: that agent lists two display addresses for `bot`, each carrying a disambiguator, and the two disambiguators differ; a message sent to each unique address reaches only the registration that address names.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-agent-messaging-087 stable identifiers differ`

### REQ-agent-messaging-088

A Broker MUST NOT read the session registry of any account.

- **Acceptance**: On a system Broker serving two accounts and on a user Broker, trace every file the Broker process opens while Claude Code sessions of those accounts register, are renamed, turn busy and idle, and end. Each session's agent is listed under its session name, shows each status change and is removed after the session ends, and the trace contains no file under any account's session registry.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/session_registry_test.go` `TestREQAgentMessaging088_BrokerReadsNoSessionRegistry/system broker`; `test/e2e/system/session_registry_test.go` `TestREQAgentMessaging088_BrokerReadsNoSessionRegistry/user broker`

### REQ-agent-messaging-089

When the target agent's adapter reports that it did not accept the message, or the adapter holding the target agent is gone, the send call MUST return a not delivered error within the send time limit.

- **Acceptance**: Configure the sender Broker's send time limit to 10 seconds. A test adapter holds the target agent and reports each message as not accepted; a send to that agent returns an error starting with `Not sent` within 10 seconds. Kill the MCP adapter of a Claude Code session while the session keeps running, then send to that session's agent; the call returns an error starting with `Not sent` within 10 seconds, and the message does not appear in the session.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_local_test.go` `TestLocalSend/REQ-agent-messaging-089 adapter gone`; `test/e2e/adapter_delivery_test.go` `TestAdapterDelivery/REQ-agent-messaging-089 not accepted`; `test/realsession/probes/mcp-adapter-lifecycle.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-lifecycle`); `test/realagent/claude_lifecycle_test.go` `TestClaudeLifecycle` (the session keeps running and the message does not appear in it, Claude Code 2.1.332, Linux)

### REQ-agent-messaging-090

An inbound policy of accept set explicitly for a Claude Code target session MUST govern the messages the system delivers to it ([REF-claude-code-cross-session-messaging](../../references.md)).

- **Acceptance**: When the target session's inbound policy is to accept, a message sent to it is delivered into the session without waiting for user approval.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/mcp-adapter-delivery.sh` (run through `.github/workflows/real-session.yml` pushing `probe/mcp-adapter-delivery` and `probe-macos/mcp-adapter-delivery`); `test/realagent/claude_policy_test.go` `TestClaudeInboundPolicy` (Claude Code 2.1.332, Linux)

### REQ-agent-messaging-091

A Broker MUST limit the number of agents one account holds at one time, counted across all of that account's adapters, and a registration beyond the limit MUST fail with the reason stated.

- **Acceptance**: With the limit lowered to 3 by a means available to tests, account U holds two agents through one test adapter and one through a Claude Code session: a further registration by a second test adapter of U fails stating that the account's limit on agents is reached, and U still holds exactly three agents. Account V on the same Broker registers an agent successfully. After one of U's registrations ends, the second test adapter's registration succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/adapter_accounts_test.go` `TestREQAgentMessaging091_AgentLimitAcrossAdapters`

### REQ-agent-messaging-092

The limit of `REQ-agent-messaging-091` MUST be an item of the Broker's configuration.

- **Acceptance**: Reading configuration on a Broker gives the limit. Set it in the configuration file to a value below the number of agents an account can otherwise hold and restart the Broker: registrations of one account beyond the new value fail as `REQ-agent-messaging-091` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/adapter_accounts_test.go` `TestREQAgentMessaging091_AgentLimitAcrossAdapters`

### REQ-agent-messaging-093

An agent's unique address MUST be made up in order of these parts: the agent's whole name; a space, `[`, its disambiguator and `]`, whether or not the name alone identifies the agent; `@`; and the first 12 digits of the fingerprint of the Broker hosting the agent, this Broker's own for a local agent. Every Broker MUST show the same unique address for one agent.

- **Acceptance**: B's fingerprint begins `6e604bee53a1`, and the only agent named `api-worker` on B has the disambiguator `d4e5f6`: the unique address A, C and B list for it is `api-worker [d4e5f6]@6e604bee53a1`, and its last 12 digits equal the start of the fingerprint A's `list_brokers` shows for B. An agent on A is listed on A with A's own fingerprint prefix. An agent with a 70-character name is listed with all 70 characters in its unique address. A send to each of these unique addresses reaches that agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging093_UniqueAddressAlwaysRoutes`

### REQ-agent-messaging-094

When the part of a target address after its last `@` is 8 to 64 lowercase hexadecimal digits that begin the fingerprint of this Broker or of one of its peers, the system MUST take it as naming that Broker, except as `REQ-agent-messaging-095` and `REQ-agent-messaging-101` provide. A Broker that is not this Broker or one of its peers MUST NOT be named this way.

- **Acceptance**: A is paired with B, whose fingerprint begins `6e604bee53a1`. From A, sends to `api-worker@6e604bee`, `api-worker@6e604bee53a1` and `api-worker@` followed by all 64 digits of B's fingerprint each reach B's only `api-worker`. A send to `api-worker@6e604be` (7 digits) fails as not found unless a Broker has that alias. A holds the card of D, which is not its peer: a send naming D's fingerprint prefix fails as not found. A send naming A's own prefix reaches A's local agent of that name.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging094_PrefixNamesABroker`

### REQ-agent-messaging-095

When the Broker part of a target address is a fingerprint prefix that begins the fingerprints of more than one of this Broker and its peers, the send MUST fail, state that the prefix is ambiguous and list the alias and fingerprint of each Broker it begins, delivering to none.

- **Acceptance**: A is paired with B and C, whose fingerprints share their first 8 digits `6e604bee` and differ in the ninth. A send from A to `api-worker@6e604bee` fails with an error that states the ambiguity and lists B's and C's aliases and fingerprints, and neither B's nor C's `api-worker` receives it; a send with B's 12-digit prefix reaches B's agent. The same holds for `api-worker@hostB#6e604bee`.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging095_AmbiguousFingerprintPrefix`

### REQ-agent-messaging-096

When the Broker part of a target address contains no `#` and is the alias of one or more of this Broker and its peers and the fingerprint prefix of none of the others, the system MUST deliver when exactly one agent visible to the sender on those Brokers matches the name part, and when several match it MUST fail, state that the address is ambiguous and list the unique address of each match, delivering to none.

- **Acceptance**: A is paired with B and C, both with the alias `hostB`. Only B has an `api-worker` visible to A's sender: a send to `api-worker@hostB` reaches it. C then gets a visible `api-worker`: the same send fails with an error listing `api-worker [<ref>]@<B's prefix>` and `api-worker [<ref>]@<C's prefix>`, and neither receives it; a send to either listed unique address reaches that agent only.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging096_DisplayAddressOverSharedAlias`

### REQ-agent-messaging-097

When the part of a target address after its last `@` contains `#`, the system MUST take the Broker only from the part after `#`, as a fingerprint prefix (`REQ-agent-messaging-094`, `REQ-agent-messaging-095`), and the part between `@` and `#` MUST NOT affect which agent receives the message.

- **Acceptance**: B's fingerprint begins `6e604bee53a1` and C's alias is `hostB`. From A, a send to `api-worker@hostB#6e604bee53a1` reaches B's `api-worker`, and so does `api-worker@anything#6e604bee53a1`; C's `api-worker` receives neither. A send to `api-worker@hostB#hostB` fails as not found and no agent receives it.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging097_BrokerReadAfterHash`

### REQ-agent-messaging-098

A message the system delivers to an agent of the Claude Code agent type MUST carry its sender field in the envelope's `from-name` attribute and leave the envelope's `from` attribute empty.

- **Acceptance**: Real-session probe: a message from an agent on a peer and one from an agent on the same Broker each reach the session with `from-name` equal to the sender field of `REQ-agent-messaging-022` and with `from` empty; Claude Code's built-in cross-session messages to the same session are unaffected.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/signature.sh` (run through `.github/workflows/real-session.yml` pushing `probe/signature`); `test/realagent/claude_test.go` `TestClaudeEnvelopeAndReply` (a sender on the session's own Broker, Claude Code 2.1.332, Linux)

### REQ-agent-messaging-099

Filtering `list_agents` by Broker MUST accept the alias of this Broker or a peer, returning the agents of every Broker with that alias, and a fingerprint prefix as `REQ-agent-messaging-094` accepts it, returning the agents of the Broker it names; a value that is both returns the agents of all those Brokers; a prefix that begins more than one fingerprint MUST fail as `REQ-agent-messaging-095` states.

- **Acceptance**: A is paired with B and C, both with the alias `hostB`. On A, the filter `hostB` returns the visible agents of B and of C; the filter with B's 12-digit prefix returns only B's; the filter with A's own prefix returns only A's local agents; a prefix that begins both B's and C's fingerprints returns an error listing both. D, another peer of A, reports the alias that is B's 12-digit prefix: the filter with that value returns the agents of B and D.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging099_ListAgentsBrokerFilter`

### REQ-agent-messaging-100

A Broker MUST exchange messages in both directions with a peer that speaks the same link protocol but shows agents under the aliases it assigned to their Brokers in place of the aliases those Brokers report and puts no fingerprint prefix in sender fields, and on each side a reply that targets the sender the receiving agent sees, copied verbatim, MUST reach the original sender.

- **Acceptance**: B runs the release tagged `v0.6.3`, which has these properties, and A the Broker under test; pair them once with A initiating and once with B initiating. An agent on A sends to an agent on B by its display address and by its unique address: both reach it, and the receiving session's verbatim reply reaches A's agent. An agent on B sends to an agent on A: it reaches it with a sender field ending in `#` and B's 12-digit fingerprint prefix, and the verbatim reply reaches B's agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging100_InteroperationWith063`; `test/e2e/release_image_test.go` `TestReleaseImageV063NodeStarts`

### REQ-agent-messaging-101

When the Broker part of a target address contains no `#` and is the alias of one of this Broker and its peers and the fingerprint prefix of another, the send MUST fail, state that the Broker part is ambiguous and list the alias and fingerprint of each such Broker, delivering to none, whether or not their agents match the name part.

- **Acceptance**: A is paired with B, whose alias is `cafe1234ab56`, and C, whose fingerprint begins `cafe1234ab56`; only C has an agent `api-worker`. A send from A to `api-worker@cafe1234ab56` fails with an error listing B's and C's aliases and fingerprints, and C's agent does not receive it; a send to `api-worker@x#cafe1234ab56` and one with C's first 13 digits each reach C's agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging101_AliasThatIsAnotherPeersPrefix`

### REQ-agent-messaging-102

While the Broker hosting the target is reconnecting (`REQ-broker-pairing-062`), a send to an agent of it that is visible to the sender (`REQ-topics-005`) MUST wait for the link within the send time limit, and MUST deliver the message when the link is established again within that limit.

- **Acceptance**: Set `link.reconnect_grace` to 60 seconds and `send.request_timeout` to 20 seconds on both Brokers. Cut the path between the two hosts and wait until the link is down. From the dialer's host send to an agent on the acceptor's host by its display address and restore the path 5 seconds later: the call returns success and the message appears once in the target session. Repeat from the acceptor's host to an agent on the dialer's host, and repeat both with the target's unique address. Link the two hosts through relay R with the direct path's packets dropped by the test's forwarder, cut B's path to R for 5 seconds and send from each host during the cut: each call returns success and each message appears once.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-agent-messaging-102 reconnecting peer stays addressable`; `test/e2e/reachability_relay_test.go` `TestReachabilityRelayed/REQ-agent-messaging-102 relayed link returns within the budget`

### REQ-agent-messaging-103

When a send to an agent of a peer Broker reaches the send time limit and its delivery request was never written to a link, the send call MUST return a not delivered error with `peer_unreachable`, never `delivery_unknown`, and while that Broker is reconnecting the error MUST state that the link is reconnecting and that the message may be retried shortly.

- **Acceptance**: Set `link.reconnect_grace` to 60 seconds and `send.request_timeout` to 5 seconds on both Brokers. Cut the path between the two hosts and wait until the link is down; send from each host to an agent on the other: each call returns within 6 seconds an error starting `Not sent: the link to Broker <alias> is reconnecting`, with code `peer_unreachable`; after the path is restored neither message appears in the target session. With the link relayed through R and the direct path's packets dropped, stop R for 30 seconds and send from each host while it is stopped: the same error, and after R returns and the link is re-established neither message appears. Hold the dialer's direct attempts open without an answer with the dial proxy and refuse its relay attempts: a send returns `peer_unreachable`. For contrast, with the link established, make the forwarder stop forwarding the link's connection before keepalive closes it and send: the call returns `delivery_unknown`.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-agent-messaging-103 budget ran out before the request was written`; `test/e2e/reachability_relay_test.go` `TestReachabilityRelayed/REQ-agent-messaging-103 relay stopped`, `TestReachabilityRelayed/REQ-agent-messaging-103 forwarder stops forwarding reports delivery unknown`, `TestReachabilityRelayed/REQ-agent-messaging-103 direct and relay both blocked reports peer unreachable`

### REQ-agent-messaging-104

One send call MUST return within the send time limit, counted from when the Broker receives the call and covering every attempt, direct and relayed, every wait for a link or a roster and every resend; when the calling tool has a shorter time limit of its own, the send time limit of that call MUST end before it.

- **Acceptance**: Set the sender Broker's `send.request_timeout` to 10 seconds and `link.reconnect_grace` to 60 seconds, and send to an agent of a peer in each of these cases: the target's Broker is stopped while the peer is still reconnecting; the dialer's direct attempts are held open without an answer by the dial proxy and its relay attempts are refused; the link is established and the forwarder stops forwarding its connection before keepalive closes the link; the link is relayed and the relay stops forwarding. Every call returns within 11 seconds of being issued, as the caller measures it. Set `send.request_timeout` to 45 seconds and repeat the first case with `send_message`: the call returns the `peer_unreachable` error of `REQ-agent-messaging-103` within 30 seconds, not the tool's own lost-contact error.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-agent-messaging-104 the budget is a hard cap`; `test/e2e/reachability_relay_test.go` `TestReachabilityRelayed/REQ-agent-messaging-104 relay stops forwarding`, `TestReachabilityRelayed/REQ-agent-messaging-103 direct and relay both blocked reports peer unreachable`

### REQ-agent-messaging-105

The error of a send that fails because the target's Broker is unreachable MUST state since when that Broker has been unreachable and the latest reason a link with it is not established.

- **Acceptance**: In the cases of `REQ-agent-messaging-017`, each error starts `Not sent: Broker <alias> has been unreachable since`, gives a time no earlier than the cut and states the latest reason: the dialer's error states that none of its addresses could be reached, and the acceptor's error states that the connection was lost and that this Broker is waiting for it to connect; after the dialer's restart, the error's reason states that no link has been established since this Broker started.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-agent-messaging-105 the unreachable error`

### REQ-agent-messaging-106

When a send names a Broker part that is the alias of several Brokers among this Broker and its peers, no agent matches the name part, and one or more of those Brokers is unreachable, the `not_found` error MUST name each unreachable one and since when it has been unreachable.

- **Acceptance**: A is paired with B and C, both with the alias `hostB`, and only B has an agent `api-worker` visible to A's sender. Make B unreachable: a send from A to `api-worker@hostB` fails with `not_found`, and its description names B's alias and fingerprint and the time since which B has been unreachable.
- **Status**: Implemented
- **E2E test**: `test/e2e/repeated_aliases_test.go` `TestRepeatedAliases/REQ-agent-messaging-106 an unreachable Broker behind a shared alias`

### REQ-agent-messaging-107

When the link with the target's Broker is established and that Broker's roster for the topics it shares with this Broker has not yet arrived on that link, a send MUST wait for it within the send time limit before deciding that no agent matches the name.

- **Acceptance**: Stop the target's Broker until the sender's Broker shows it unreachable, start it with the target agent registered there and in the shared topic, and send to that agent repeatedly from the moment the sender's Broker shows the peer connected: no call returns `not_found` or `not_visible`, and each message appears once in the target session.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-agent-messaging-107 send waits for the first roster`

### REQ-agent-messaging-108

When the agent program of a session tells the MCP adapter which session it serves only inside a tool call, the system MUST register the session as an agent on its first call of any of this system's tools, without extra user action.

- **Acceptance**: Start a Codex session with the tools enabled, in a workspace whose default topic another agent is in. The session calls `get_config`: the other agent's next list contains the session's agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-108 registers on the first tool call`

### REQ-agent-messaging-109

Before its first call of this system's tools, a session of the kind `REQ-agent-messaging-108` describes MUST NOT appear in any agent's list and MUST NOT be a send target.

- **Acceptance**: Start a Codex session with the tools enabled, in a workspace whose default topic another agent is in, and let it call none of this system's tools: the other agent's list does not contain it, and a send to the name it would register under fails with `not_found`. After the session calls `get_config`, the same send succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-109 invisible before the first call`

### REQ-agent-messaging-110

The first tool call of a session of the kind `REQ-agent-messaging-108` describes that needs the agent identity MUST wait for the registration that call starts, and MUST NOT fail because the registration has not completed while the account's Broker is available.

- **Acceptance**: With the account's Broker running, start a Codex session with the tools enabled whose first call of this system's tools is `list_agents`: the call succeeds, and its result contains the session's own display address and unique address. Stop the Broker and start another Codex session whose first call is `list_agents`: the call returns an error stating that there is no available Broker and how to start one.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexRegistrationFirstCallNoBroker/REQ-agent-messaging-110 the first call waits for registration` and `TestCodexRegistrationFirstCallNoBroker/REQ-agent-messaging-110 no Broker`

### REQ-agent-messaging-111

The agent identity of a session of the Codex agent type MUST be derived from the Codex thread its tool calls name, so that the thread resumed with `codex resume` registers as the same agent.

- **Acceptance**: A Codex session calls `list_agents`, and its own unique address is noted. Exit the session, run `codex resume` with its thread id and call `list_agents` again: the unique address is the same. A second Codex session started in the same directory lists a different unique address.
- **Status**: Implemented
- **E2E test**: `test/realagent/codex_test.go` `TestCodexThreadIdentity`

### REQ-agent-messaging-112

The name of an agent of the Codex agent type MUST be the base name of the session's working directory normalized by the rules of `REQ-agent-messaging-003`, or `codex` when that result is unusable as `REQ-agent-messaging-030` defines.

- **Acceptance**: A Codex session started in a directory named `API Service` registers as `api-service`; one started in a directory named `a@b` registers as `codex`.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-112 name from the working directory`

### REQ-agent-messaging-113

A message the system delivers to an idle session of the Codex agent type MUST reach the session's model as a new turn, without user input.

- **Acceptance**: With the session idle, another agent sends it a message: the model receives the message in a new turn, and the session's terminal shows it as a user message followed by the model's answer.
- **Status**: Implemented
- **E2E test**: `test/realagent/codex_test.go` `TestCodexIdleDelivery`

### REQ-agent-messaging-114

A message the system delivers to a session of the Codex agent type while a turn is running MUST reach the session's model when that turn ends.

- **Acceptance**: Hold the session's running turn for 12 seconds and send it a message during the turn: the send returns success before the turn ends; no model request of the running turn contains the message, and the first model request after the turn ends does.
- **Status**: Implemented
- **E2E test**: `test/realagent/codex_test.go` `TestCodexHeldTurnDelivery`

### REQ-agent-messaging-115

A message the system delivers to an agent of the Codex agent type MUST reach its model in the envelope a Claude Code session receives, with the sender field of `REQ-agent-messaging-022` in its `from-name` attribute and the envelope tags in the body escaped as `REQ-agent-messaging-023` requires.

- **Acceptance**: The only agent named `api-worker` on A, whose Broker has the alias `hostA` and a fingerprint that begins `1a2b3c4d5e6f`, sends a message to a Codex session's agent on B: the model receives `<cross-session-message from-name="api-worker@hostA#1a2b3c4d5e6f">`, the body and the closing tag. A body containing the envelope's start and end tags in mixed case reaches the model with those tags escaped. The Codex session's model replies with `send_message` to the `from-name` copied verbatim, and the reply reaches `api-worker`.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-115 envelope as recorded` asserts the recorded envelope's `from-name`, body and escaping; `test/realagent/codex_test.go` `TestCodexEnvelopeAndReply` asserts the model's receipt of the envelope and its escaped body, and that the model's `send_message` reply to the `from-name` reaches the sender.

### REQ-agent-messaging-116

A send call to an agent of the Codex agent type MUST return success only after Codex has reported that it queued the message for the session's thread, on the control-socket route or on the fallback. Success does not mean that the model has read the message.

- **Acceptance**: With the control socket available, make its `thread/queue/add` request reply 3 seconds after it is sent: the send call does not return before that reply and then returns success. With the control socket absent, make `codex queue` report the queued message 3 seconds after it starts: the same result.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-116 success after codex reports the queue` asserts the delayed success on the fallback; `TestCodexQueueControlSocketWaitsForReply` in `internal/mcpserver/codexqueue_test.go` asserts that the socket route returns accepted only after the daemon answers `thread/queue/add`.

### REQ-agent-messaging-117

When Codex reports that the Codex home the MCP adapter uses holds no thread of the session's id, on either route, or the fallback cannot start `codex queue`, the send call MUST return a not delivered error within the send time limit, and the message MUST NOT reach the session at any later time.

- **Acceptance**: Configure the sender Broker's send time limit to 10 seconds. Start a Codex session whose MCP server configuration names, in `CODEX_HOME`, a Codex home other than the session's, and send to its agent: with the control socket available and with it absent, the call returns an error starting with `Not sent` within 10 seconds, and the message never reaches the session's model. Start a session whose control socket is absent and whose MCP server's `PATH` contains no `codex`, and send: the same result.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-117 not delivered` asserts the `Not sent` result and its bound on the fallback with the missing thread and with no `codex` on `PATH`; `test/realagent/codex_test.go` `TestCodexNotDelivered` asserts the result within the 10-second limit on the control-socket and fallback routes and that the message never reaches the model.

### REQ-agent-messaging-118

When delivery to an agent of the Codex agent type uses the fallback, a message whose envelope exceeds 131 071 bytes MUST fail with a not delivered error without `codex queue` being run. The control-socket route accepts a message up to the size peers already limits messages to.

- **Acceptance**: With the control socket absent, send to a Codex session's agent a message whose envelope is 131 072 bytes: the call returns an error starting with `Not sent`, and `codex queue` is not run; a message whose envelope is 131 071 bytes is delivered. With the control socket available, a message whose envelope is 200 000 bytes is delivered.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-118 message size limit` asserts the fallback limit end to end, and `TestCodexQueueMessageSizeLimit` in `internal/mcpserver/codexqueue_test.go` asserts it at the writer; `TestCodexQueueControlSocketLargeMessage` in the same file asserts the 200 000-byte socket delivery.

### REQ-agent-messaging-119

When the MCP adapter of the Codex agent type cannot determine whether Codex queued the message, the send call MUST return a result different from not delivered and state that the message may already have been delivered.

- **Acceptance**: Make the control socket accept the `thread/queue/add` request and withhold its reply past the delivery's time limit: the send call returns a result starting with `Delivery unknown`, and the adapter does not fall back to `codex queue`. Make `codex queue` exit with status 1 and an error other than the missing thread of `REQ-agent-messaging-117`, then make it run past the delivery's time limit: both send calls return a result starting with `Delivery unknown`.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-119 uncertain delivery` asserts the two fallback results; `TestCodexQueueControlSocketTimeoutAfterSend` and `TestCodexQueueOtherFailureIsUncertain` in `internal/mcpserver/codexqueue_test.go` assert the withheld-reply and other-failure outcomes at the writer.

### REQ-agent-messaging-120

The MCP adapter of the Codex agent type MUST deliver each message into the Codex home that `CODEX_HOME` names in its own environment, and into Codex's default home when that variable is unset or empty. A session whose Codex home is not the default MUST have `CODEX_HOME` set to it in the `[mcp_servers.<name>.env]` table of its MCP server configuration.

- **Acceptance**: Start a Codex session with `CODEX_HOME` set to a directory D, its MCP server configuration setting `CODEX_HOME` to D in `[mcp_servers.<name>.env]`: a message sent to its agent reaches the model. Start a Codex session without `CODEX_HOME`, its MCP server configuration setting none: a message sent to its agent reaches the model.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-120 codex home` asserts the `CODEX_HOME` the delivery carries; `test/realagent/codex_test.go` `TestCodexDefaultHome` asserts that a session without `CODEX_HOME`, whose MCP configuration sets none, receives a message in Codex's default home, and `TestCodexIdleDelivery` asserts receipt by a session whose MCP configuration sets a non-default home.

### REQ-agent-messaging-121

A Codex agent MUST stay in the local list and in the lists of connected peers after the user quits Codex, until Codex's app-server daemon ends the session's MCP server process. A message delivered in the meantime MUST be queued on the thread and reach the model when the session is resumed, and once the daemon ends the process the agent MUST be removed from both lists without any action.

- **Acceptance**: A Codex session's agent shares a topic with an agent on the same Broker and an agent on a connected peer. Quit Codex with `/quit`: after 30 seconds the agent is in both lists and the session's MCP server process still runs. Send it a message, then resume the session with `codex resume`: the send succeeds and the model receives the message. Stop Codex's app-server daemon: without further action, the agent disappears from both lists. Without stopping the daemon, the daemon unloads the idle thread about a minute after the quit, which ends the session's MCP server process, and the agent disappears from both lists within 3 minutes without any action.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-121 agent removed when the process ends` asserts that the agent is removed once its MCP server process ends, which is what stopping the app-server daemon causes; `test/realagent/codex_test.go` `TestCodexLifecycleAfterQuit` pairs a second Broker to the session's Broker and asserts that after `/quit` the agent stays in the local list and the connected peer's list while an MCP process lives, that a message sent while it is gone reaches the model after `codex resume`, and that the daemon's unload of the idle thread removes the agent from both lists within 3 minutes while the daemon keeps running.

### REQ-agent-messaging-122

The MCP instructions given to a session of an agent type whose agent program has no built-in cross-session send tool MUST NOT mention Claude Code's built-in session tools.

- **Acceptance**: The instructions declared for `--agent-type codex` and for `--agent-type opencode` contain no mention of Claude Code's built-in session tools, and contain the broadcast statement of `REQ-agent-messaging-044`.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go`, and by `TestInstructionsForCodex` and `TestInstructionsForOpencode` in `internal/mcpserver/instructions_test.go`

### REQ-agent-messaging-123

The MCP adapter MUST accept `codex` as the value of `--agent-type` for a Codex CLI session.

- **Acceptance**: A Codex session whose MCP server registration runs `peers mcp --agent-type codex` calls one of this system's tools and is then listed by another agent in a shared topic, receives that agent's message and the agent receives the session's reply.
- **Status**: Implemented
- **E2E test**: `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-123 accepted value and delivery` asserts that the value is accepted, the session registers on its first call, another agent lists it in a shared topic and the message reaches `codex`; `test/realagent/codex_test.go` `TestCodexAcceptedValueAndReply` asserts the model's receipt of the message and that the agent receives the session's reply.

### REQ-agent-messaging-124

The agent identity of a session of the opencode agent type MUST be derived from the opencode session id its tool calls carry, so that the session continued after opencode's background service restarts registers as the same agent.

- **Acceptance**: An opencode session calls `list_agents`, and its own unique address is noted. Restart opencode's background service with `opencode service restart`, continue the same session with `opencode --session <id>` and call `list_agents` again: the unique address is the same. A second opencode session started in the same directory lists a different unique address.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-124 the identity survives a service restart` covers the restart of the MCP server process under the fake service and the second session id; `test/realagent/opencode_test.go` `TestOpencodeIdentityAcrossServiceRestart` restarts opencode's background service with `opencode service restart`, continues the session with `opencode --session <id>` and asserts the same unique address, and asserts that a second session in the same directory registers a different one.

### REQ-agent-messaging-125

For every agent type that registers on its first tool call, the MCP server process MUST hold one agent for each distinct session identity its tool calls carry, MUST run each tool call that needs the agent identity under the agent of the session identity it carries, and MUST end every such agent with the MCP server process.

- **Acceptance**: Start two opencode sessions in the same directory, both served by the account's background service, and let each call `list_agents`: the two results show different own unique addresses, and a third agent sharing their default topic lists both. A message sent to each unique address reaches only that session's model. Stop the background service that started the MCP server process: both agents disappear from the third agent's list.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-125 one registration per session id` covers the two registrations, each call under its own identity, the two synthetic requests reaching their sessions, and both agents ending with the process; `test/realagent/opencode_test.go` `TestOpencodeTwoSessionsOneDirectory` asserts that two sessions in one directory on the background service register different unique addresses, that a third agent sharing their default topic lists both, and that a message to each reaches only that session's model, and `TestOpencodeServiceStopRemovesAgents` asserts that stopping the background service removes both agents from the local and connected-peer lists.

### REQ-agent-messaging-126

The name of an agent of the opencode agent type MUST be the base name of its MCP server process's working directory normalized by the rules of `REQ-agent-messaging-003`, or `opencode` when that result is unusable as `REQ-agent-messaging-030` defines.

- **Acceptance**: An opencode session started in a directory named `API Service` registers as `api-service`; one started in a directory named `a@b` registers as `opencode`.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-126 name from the working directory`

### REQ-agent-messaging-127

An opencode session that is not served by the account's background service MUST NOT register as an agent, and its tool calls that need the agent identity MUST return an error naming the reason: that the session cannot receive messages and that a session started neither with `--standalone`, nor by `opencode serve` without `--service`, nor through `--server` to a server other than the account's background service can. The record check decides only whether peers registers the session, and peers hands a message only to a session it has registered: a private server shares its session store with the background service, which accepts a synthetic message for the private session's id and runs it in the service, not in that private terminal.

- **Acceptance**: With the account's background service running, start `opencode --standalone` with the tools enabled, in a workspace whose default topic another agent is in, and let the session call `list_agents`: the call returns an error naming `--standalone`; the other agent's list does not contain the session, and a send to the name it would register under fails with `not_found`. Repeat with `opencode serve` without `--service` and with `--server` to a server other than the account's background service: the error names the same three options.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-127 an unreachable session registers nothing` covers a service record that names another process; `test/realagent/opencode_test.go` `TestOpencodeStandaloneNotRegistered` starts `opencode --standalone` and a private `opencode serve` that a TUI reaches through `--server`, asserts that each session's `list_agents` names `--standalone`, `opencode serve without --service` and `--server`, that the other agent's list does not contain the session, and that a send to the name it would register under fails with `not_found`.

### REQ-agent-messaging-128

When a tool call that needs the agent identity reaches the MCP adapter of the opencode agent type without an opencode session id, the call MUST return an error stating that the session cannot register and that opencode 2.5.0 or later is needed.

- **Acceptance**: Call `list_agents` on `peers mcp --agent-type opencode` with no `_meta` member `ai.opencode/sessionID`: the call returns an error naming opencode 2.5.0.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-128 a call without a session id names opencode 2.5.0`

### REQ-agent-messaging-129

A message the system delivers to an idle session of the opencode agent type MUST reach the session's model as a new turn, without user input.

- **Acceptance**: With the session idle, another agent sends it a message: the model receives the message in a new turn, and the session's terminal shows the model's answer.
- **Status**: Implemented
- **E2E test**: `test/realagent/opencode_test.go` `TestOpencodeIdleDelivery` asserts that with the session idle, another agent's message reaches the model in a new turn and the session's terminal shows the model's answer.

### REQ-agent-messaging-130

A message the system delivers to a session of the opencode agent type while a turn is running MUST reach the session's model in the first model request the session makes after the send returns success.

- **Acceptance**: Hold the session's running model request for 8 seconds and send the session a message during it: the send returns success before the held request ends; the held request does not contain the message, and the session's next model request does. Run a turn whose tool call lasts 8 seconds and send during the tool call: the model request that carries the tool's result contains the message.
- **Status**: Implemented
- **E2E test**: `test/realagent/opencode_test.go` `TestOpencodeRunningTurnDelivery` holds the session's model request for 8 seconds and asserts the send returns success before it ends, the held request does not contain the message and the next request does, and runs a turn whose tool call lasts 8 seconds and asserts the request carrying the tool's result contains a message sent during the call.

### REQ-agent-messaging-131

For each message the system delivers to a session of the opencode agent type, the session's terminal MUST show a label naming the message's sender field, and the label MUST NOT contain the message body.

- **Acceptance**: The only agent named `api-worker` on A, whose Broker has the alias `hostA` and a fingerprint that begins `1a2b3c4d5e6f`, sends `BODY-MARKER` to an opencode session's agent on B: the session's terminal shows a line containing `api-worker@hostA#1a2b3c4d5e6f` that does not contain `BODY-MARKER`, and the model's request contains `BODY-MARKER`.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-131 the label names the sender without the body` covers the label as the fake service records it; `test/realagent/opencode_test.go` `TestOpencodeLabelWithoutBody` asserts that the terminal shows a line naming the sender field and carrying no body text, and that the model's request holds the body.

### REQ-agent-messaging-132

A message the system delivers to an agent of the opencode agent type MUST reach its model in the envelope a Claude Code session receives, with the sender field of `REQ-agent-messaging-022` in its `from-name` attribute and the envelope tags in the body escaped as `REQ-agent-messaging-023` requires.

- **Acceptance**: The only agent named `api-worker` on A, whose Broker has the alias `hostA` and a fingerprint that begins `1a2b3c4d5e6f`, sends a message to an opencode session's agent on B: the model receives `<cross-session-message from-name="api-worker@hostA#1a2b3c4d5e6f">`, the body and the closing tag. A body containing the envelope's start and end tags in mixed case reaches the model with those tags escaped. The opencode session's model replies with `send_message` to the `from-name` copied verbatim, and the reply reaches `api-worker`.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-132 the envelope is the one a Claude Code session receives` covers the envelope as the fake service records it; `test/realagent/opencode_test.go` `TestOpencodeEnvelopeAndReply` asserts that the model receives the envelope with the sender field in `from-name` and the body's envelope tags escaped, and that the model's `send_message` reply, addressed to the from-name copied verbatim, reaches the sender.

### REQ-agent-messaging-133

A send call to an agent of the opencode agent type MUST return success only after opencode's background service has answered that it added the message to the session. Success does not mean that the model has read the message.

- **Acceptance**: Make the background service answer the first synthetic request only after the per-attempt time limit has passed and answer the repeated request at once: the send call does not return before an answer has arrived, and returns success once the repeated request, carrying the same message id, is answered.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-133 the send waits for the service's answer`

### REQ-agent-messaging-134

When the MCP adapter of the opencode agent type does not learn whether opencode added a message, it MUST hand the message to the same session again with the same identifier while the delivery's time limit allows, and a message handed more than once MUST reach the session's model once.

- **Acceptance**: Make the background service add the message and then close the connection without answering, and answer the repeated request: the send call returns success, both requests carry the same identifier, and the session holds the message once.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-134 a repeated request with the same id is accepted once` covers the service adding the message and closing without an answer, the repeated request with the same identifier, the send returning success, and the fake service having added the item once.

### REQ-agent-messaging-135

When the account has no opencode service record, the service's address refuses the connection, or opencode's background service refuses the message because the session is unknown to it, the message's identifier belongs to another session or the credentials are refused, the send call MUST return a not delivered error within the send time limit when no earlier attempt of that delivery was uncertain, and the message MUST NOT reach the session at any later time. After an earlier uncertain attempt, the same refusal MUST return the uncertain result of `REQ-agent-messaging-027` instead of a not delivered error.

- **Acceptance**: Configure the sender Broker's send time limit to 10 seconds. Send to an opencode session's agent once in each of these cases: the service record is removed; the service record names a port nothing listens on; the service answers 404; the service answers 409; the service answers 401. Each call returns an error starting with `Not sent` within 10 seconds, and the message never reaches the session's model. Make the service accept the first request, close the connection without answering, and answer the repeated request with 401: the call returns `Delivery unknown`, not `Not sent`.
- **Status**: Implemented
- **E2E test**: `test/realagent/opencode_test.go` `TestOpencodeRefusalsNeverReachTheModel` covers every refusal and the uncertain-then-refused case against a running opencode service and the stub model, and asserts that no model request carries the refused message; `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-135 refusals are not delivered` covers the same refusals at the fake service.

### REQ-agent-messaging-136

When the MCP adapter of the opencode agent type cannot determine whether opencode's background service added the message, the send call MUST return a result different from not delivered and state that the message may already have been delivered.

- **Acceptance**: Make the background service accept the connection and never answer, then make it answer every request with status 500: both send calls return a result starting with `Delivery unknown`.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-136 uncertainty is reported as delivery unknown`

### REQ-agent-messaging-137

An opencode agent MUST stay in the local list and in the lists of connected peers after the session's terminal exits, until the MCP server process that serves its sessions or the background service ends. A message delivered in the meantime MUST start a turn in the background service, seen when the session is opened again. After the background service that started an MCP server process stops, the system MUST remove the agents of every session that process served from both lists without any action.

- **Acceptance**: Two opencode sessions in one directory are agents that share a topic with an agent on the same Broker and an agent on a connected peer. Exit one session's terminal while the background service runs: the agent stays in both lists, a message sent to it starts a turn that the model answers, and reopening the session shows the message and the answer. Run `opencode service stop`: without further action, both agents disappear from both lists.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-137 the service stopping removes both agents from both lists` covers the two lists and their removal when the service ends; `test/realagent/opencode_test.go` `TestOpencodeServiceStopRemovesAgents` asserts that after one session's terminal exits the agent stays in the local and connected-peer lists and a message sent to it starts a turn the model answers, that reopening the session with `opencode --session <id>` shows the message and the answer, and that `opencode service stop` removes both agents from both lists.

### REQ-agent-messaging-138

The MCP instructions given to a session of the opencode agent type MUST state that this system's tools are called through opencode's Code Mode, as `tools.<server name>.<tool name>` inside `execute`.

- **Acceptance**: The instructions declared for `--agent-type opencode` contain the Code Mode statement with `tools.peer.send_message` as its example, contain no mention of Claude Code's built-in session tools, and contain the broadcast statement of `REQ-agent-messaging-044`.
- **Status**: Implemented
- **E2E test**: Not applicable: the model performs this behavior per the instructions, and it cannot be verified deterministically; the content of the instructions is asserted by `TestInstructions` in `internal/mcpserver/tools_test.go` and by `TestInstructionsForOpencode` in `internal/mcpserver/instructions_test.go`

### REQ-agent-messaging-139

The MCP adapter MUST accept `opencode` as the value of `--agent-type` for an opencode session.

- **Acceptance**: An opencode session whose MCP server registration runs `peers mcp --agent-type opencode` calls one of this system's tools and is then listed by another agent in a shared topic, receives that agent's message and the agent receives the session's reply.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-139 accepts the value and exchanges messages`

### REQ-agent-messaging-140

When opencode's background service refuses the credentials of a delivery with status 401, the MCP adapter of the opencode agent type MUST show the remedy `opencode's background service refused the credentials in <path>; run opencode service restart` once in that session's next tool result, and again after a later 401.

- **Acceptance**: Send to an opencode session's agent while the background service answers 401: the sender gets `Not sent`, and that session's next tool result carries the remedy naming the service record path and `opencode service restart`. Run another tool call in that session without a further 401: its result carries no remedy. Answer 401 again on a later send: the session's next tool result carries the remedy once more.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-140 a refusal's remedy appears once in the next tool result` covers the 401 refusal, the sender's `Not sent`, the remedy naming the service record path and `opencode service restart` in the session's next tool result, no remedy in another session's result, its absence from a later result of the same session, and its return after a later 401.

### REQ-agent-messaging-141

The MCP adapter of the opencode agent type MUST send the background service's password only to a `http://` address whose host is a loopback IP address, and MUST NOT log it.

- **Acceptance**: Set the service record's `url` to `http://192.0.2.1:<port>` and send: the call returns `Not sent` and no connection to that address is attempted. Set it to `http://localhost:<port>` and send: the call also returns `Not sent` and no connection is attempted. Set it to `http://127.0.0.1:<port>` and send: the request reaches the service with the password as Basic authentication for `opencode`. In every case no log line contains the password.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-agent-messaging-141 the password goes only to a loopback IP literal` covers the non-loopback IP literal and the host name each refused with `Not sent` and no request logged, the loopback record reaching the service as Basic authentication for `opencode`, and no logged request carrying the password; that no connection to a non-loopback host is attempted is asserted by `TestOpencodeHTTPClientRefusesNonLoopbackDial` and `TestSyntheticWriterRecordFailures` in `internal/mcpserver/opencodesynthetic_test.go`, and that the writer logs no password by `TestSyntheticWriterLogsNoTextOrPassword` in `internal/mcpserver/opencodesynthetic_test.go`.

### REQ-agent-messaging-142

A tool call from an opencode session that the background service reports with a `parentID` MUST act as the agent of the session's root, the ancestor the service reports with no `parentID`, opening that session's registration when it has none; the call MUST NOT register the subagent session as an agent of its own, and a message to the agent MUST be handed to the root session. When the service does not answer for the session or an ancestor, or reports a chain the adapter refuses, the call MUST return an error stating that the background service did not report the session's root, register nothing, and ask again on that session's next call.

- **Acceptance**: A subagent of a main session that has called nothing calls `list_agents`: the call succeeds and reports the main session's agent as its own, and other agents' lists hold one entry for the directory. The subagent's `send_message` reaches the receiver with the main session's agent as the sender field. A message sent to that agent is handed to the main session, not to the subagent session. With the lookup of the root failing once, the call returns the error stating that the background service did not report the session's root, registers nothing, and a later call after the service answers succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_subagent_test.go` `TestOpencodeSubagentParent/REQ-agent-messaging-142 a subagent's call acts as its root session` covers the call under the child and the grandchild reporting the root's address and one listed entry for the directory; `TestOpencodeSubagentParent/REQ-agent-messaging-142 a subagent sends and receives as the root session` covers the sender field and the message reaching the root session; `TestOpencodeSubagentParent/REQ-agent-messaging-142 a failed root lookup refuses the call and later succeeds` covers the error text, nothing registered, and the later success. `test/realagent/opencode_test.go` `TestOpencodeSubagentActsAsRoot` runs a real opencode subagent of a main session that has called nothing, asserts that the subagent's `list_agents` reports the agent another agent lists for the directory, and that a message to that agent reaches the main session's model.

### REQ-agent-messaging-143

The list result MUST contain the caller's own sender field, the string a recipient agent on the same Broker sees as the sender of the caller's messages.

- **Acceptance**: On one Broker, an agent whose name needs no disambiguator and two agents sharing a name each send to a third local agent; the sender field each recipient sees equals the caller's own sender field in the sender's list result, and the shared-name pair carries the disambiguator in the form `name [ref]@alias#prefix`. With a peer Broker paired, the peer's recipient sees the same sender field for the unique-name sender. After `set_config` changes `broker.alias` on that Broker, the unique-name sender's sender field in the list result changes and equals the sender field of its next message to the local recipient.
- **Status**: Implemented
- **E2E test**: `test/e2e/agent_addresses_test.go` `TestREQAgentMessaging143_ListAgentsOwnSenderField`

### REQ-agent-messaging-144

The terminal command `peers address <name> [--broker <alias or fingerprint prefix>] [--json]` MUST print the sender field that this Broker renders without a disambiguator for an agent of that name either on this Broker or on the paired Broker that the `--broker` reference names, as one line or as one JSON document giving `format`, `name`, `sender_field` and `broker` (`alias`, `fingerprint` and `local`), and MUST consult no ownership, roster or registration state.

- **Acceptance**: On a host whose running Broker has a known alias and fingerprint, run `peers address api-worker` with no session named `api-worker` registered: the command prints `api-worker@<alias>#<first 12 lowercase hex digits of the fingerprint>`, and when a session of that name later sends to another session on the same Broker, the receiver's `from-name` equals the printed line. With `--json`, the document gives `format` `1`, `name` `api-worker`, the same `sender_field`, and `broker` with this Broker's alias, its 64-digit lowercase fingerprint and `local` true; for a name that normalization changes, `name` is the normalized name and the field carries it. With a paired Broker, `peers address api-worker --broker <alias>` and `peers address api-worker --broker <fingerprint prefix>` run on the other Broker each print the field that a session on that Broker receives from an `api-worker` on the paired Broker, and each `--json` document gives `local` false and the paired Broker's alias and fingerprint.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_command_test.go` `TestREQAgentMessaging144_AddressCommandPrintsSenderField` covers the printed field for this Broker and for a paired Broker matched by alias and by fingerprint prefix, equality of the printed line with the received `from-name`, the normalized name in the `--json` document, and a run for a name no session holds; the `--json` document's members and types, a name that normalization changes, and the Broker reads are covered by `cmd/peers/address_cmd_test.go` and `internal/mcpserver/termcmd/address_test.go`; the reference page is checked by `TestReferencePageCLI` in `cmd/peers/app_test.go`.

### REQ-agent-messaging-145

`peers address` MUST write nothing to standard output and exit with status 2, writing the reason to standard error, when the name is invalid, changes under signature cleaning, ends like a disambiguator or makes the sender field exceed 64 code points or 200 bytes, when the `--broker` value is not an alias or a fingerprint prefix of 8 to 64 hex digits, or when it names no paired Broker or several; it MUST write nothing to standard output and exit with status 1, writing the reason to standard error, when no Broker is reachable, when the Broker runs diagnostics only or reports no fingerprint, when the Broker or the paired Broker reports an empty or invalid alias, or on any other error from the Broker.

- **Acceptance**: For each refusal, the command writes nothing to standard output, names the reason on standard error and exits with the stated status. A name containing `@` or `*`, a name that signature cleaning changes, and a name whose sender field at the Broker's alias would exceed 64 code points or 200 bytes exit 2. A `--broker` value that is neither an alias nor an 8-to-64 hex-digit fingerprint prefix, a value naming no paired Broker, including this Broker's own alias, and a value matching two peers with the same alias exit 2. With no Broker running the command exits 1. A Broker that runs diagnostics only, reports no fingerprint or reports an empty or invalid alias makes the command exit 1; a peer entry with an empty alias has its own message.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_command_test.go` `TestREQAgentMessaging145_AddressCommandRefuses` covers each refusal observable end to end, with its exit code, empty standard output and standard-error reason; the reason for a name ending like a disambiguator and the length limits with multi-byte names are covered by `internal/broker/address_test.go`; the remaining argument refusals and the absence of any Broker read before a `--broker` value is parsed are covered by `cmd/peers/address_cmd_test.go`; empty and invalid aliases reported by this Broker or a paired Broker are covered by `TestAddressRefusesInvalidAlias` in `cmd/peers/address_cmd_test.go`; Broker reference matching is covered by `internal/broker/brokerref_test.go`; diagnostics-only replies and replies without a fingerprint are covered by `internal/mcpserver/termcmd/address_test.go`.

### REQ-agent-messaging-146

While Claude Code's [session registry](../../glossary.md) marks a session parked, that session MUST NOT stay registered as an agent; once the mark is gone, it MUST register again with the same address and topics.

- **Acceptance**: An agent that shares topic `t1` with another agent has `parkedJobId` added to its session record: the other agent's list no longer contains it, and a send to its address fails with the error code `not_found`, as for an agent that is not registered. After `parkedJobId` is removed from the record, the other agent's list contains it again with the same address and `t1` among its shared topics.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-agent-messaging-146 parked session`

### REQ-agent-messaging-147

When a process registers an agent with a session key the Broker keeps no session entry for, and the registration brings back no [session value](../../glossary.md) of that key, while another process of the same user id runs that session id and its session entry is the most recently updated one the Broker keeps for that id, as for a `claude --resume` of a running session or an SDK program's agent registered with that session (`REQ-sdk-022`), both processes MUST be agents, the second in the topics the first had at that moment (`REQ-topics-036`), and a later topic change by either MUST NOT reach the other. No message reaches both: a send by their shared name without a disambiguator fails as ambiguous (`REQ-agent-messaging-007`), and an SDK program's send to a topic makes one point-to-point send to each of them, as to any two members (`REQ-sdk-006`).

- **Acceptance**: Session A runs in `t1`; resume it with `claude --resume` in another process: another agent's list shows both sharing `t1`; a send by the name fails as ambiguous and lists both unique addresses; a send to either unique address reaches only that process; the second joins `t2`, and the first is not in `t2`; the first leaves `t1` and joins `t3`, and the second is still in `t1` and `t2` and not in `t3`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-agent-messaging-147 two processes of running session`

### REQ-agent-messaging-148

An agent registered with its session, a Claude Code session's or an SDK program's (`REQ-sdk-022`), MUST NOT take topics from, or change, a session entry of a process of another user id, even one with the same session id, including when neither user id has an account on the host.

- **Acceptance**: Two accounts on a system Broker, each with a session in the same repository. The first account's session, with session id S, joins `t1` and leaves its default topic; the second account's session registers with session id S: its agent is in its default topic only and not in `t1`, and the first account's agent is in `t1` and not in the default topic. The second account's agent joins `t2`: the first account's agent is not in `t2`. Both sessions end, and each account resumes S with `claude --resume`: the first account's agent is in `t1` and in neither the default topic nor `t2`, and the second account's agent is in its default topic and `t2` and not in `t1`. A unit test of the Broker: two user ids that have no account take the same steps with the same results.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/session_continuation_test.go` `TestREQAgentMessaging148_SessionEntriesPerUID`; the unit test of the Broker is covered by `TestSessionUIDSeparationReq148` in `internal/broker/registeragent_test.go`

### REQ-agent-messaging-149

The MCP adapter MUST read no Claude Code file other than session registry records and, once per MCP server process whose session registry record marks a background session, the complete lines in the last 4 KiB of at most the 32 most recently modified session transcripts among those last modified at most 60 seconds before it looks; a Broker MUST read none of these files.

- **Acceptance**: A test built with the `peers_testenv` tag records, through the injection point of the inbox reader, each file an MCP server process opens with the offset and the length of its read. On a move to a background session, the background session's MCP server process opens, besides session registry records, each session transcript modified in the last 60 seconds exactly once, the original session's transcript among them, each read starting 4 KiB before the transcript's end, or at its start when the transcript is shorter, and ending at its end; after its first registration it opens no transcript, a later change of its record included. With 33 transcripts modified in the last 60 seconds it opens the 32 most recently modified and not the 33rd, and it does not open a transcript last modified 61 seconds before it looks. A unit test of the transcript reader with an injected clock: a transcript last modified exactly 60 seconds before the reader looks is opened, and one last modified 60 seconds and 1 millisecond before it is not. A `/fork` opens transcripts in the same way. The original session's MCP server process, whose record does not mark a background session, opens no transcript. The Broker side is checked as for `REQ-agent-messaging-088`, and the Broker's file trace contains no session transcript.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-agent-messaging-149 adapter opens only allowed files`; `test/e2e/system/session_continuation_test.go` `TestREQAgentMessaging149_BrokerReadsNoSessionTranscripts`; the transcript reader's window boundaries are covered by `TestContinuedFrom_WindowEdges` in `internal/inbox/continuedfrom_test.go`, and the open-record hook by `TestOpenRecordHook_RecordsLookupRereadAndTranscript`, `TestOpenRecordHook_UnopenablePathRecordsNothing` and `TestOpenRecordHook_OpenedButRefusedRecordsOneLine` in `internal/inbox/openrecord_testenv_test.go`

### REQ-agent-messaging-150

The MCP adapter of the Claude Code agent type MUST report a change of its session registry record's name or status, and, in an MCP server process whose agent is a [session-bound agent](../../glossary.md), of its session id, within one `broker.session_scan_interval` (`REQ-broker-config-164`), even when no change notification for the record arrives. An MCP server process whose agent is not session-bound, because its record gave no session id or no start time when the process first registered it, MUST NOT report a session for the rest of the process's life.

- **Acceptance**: A unit test of `internal/mcpserver`, with a record watch that drops every change notification and the SDK test fake `pkg/peers/peerstest`, one case each for the name, the status and the session id of a session-bound agent. In a process whose record gave no start time when it first registered, the record then gains a start time and changes its session id and its name: the name change is reported within one interval, and no session report is sent.
- **Status**: Implemented
- **E2E test**: Not applicable: a unit test of `internal/mcpserver`; covered by `TestSessionRecordPeriodicScan` in `internal/mcpserver/sessionrecord_test.go` and `TestRunPeriodicScanReportsLostChanges` in `internal/mcpserver/run_test.go`

### REQ-agent-messaging-151

An agent whose adapter reports no session for it, that is an agent of the Codex or opencode agent type, a chat session's agent, an SDK program's agent registered without its session (`REQ-sdk-022`), or a Claude Code session's agent whose session registry record gives no session id or no start time, MUST join its default topics when it first registers, a chat session's agent only in the run that creates the session (`REQ-topics-032`, `REQ-human-channel-023`), and, after a Broker restart, be back in the topics it had joined once its adapter registers it again, restored by its adapter.

- **Acceptance**: An SDK program's agent registered without its session joins `t1`; restart the Broker: once it has registered again it is in `t1`. A Claude Code session's agent whose session registry record gives no start time joins `t1`; restart the Broker: once its MCP server process has registered again it is in `t1`. A Codex session's agent in a repository is in the repository's default topic after it registers.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`; `test/conformance/reconnect_test.go` `TestConformanceReconnect`; `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-topics-022 membership ends with session and returns after broker restart`; `test/e2e/codex_test.go` `TestCodexAgentType/REQ-agent-messaging-108 registers on the first tool call`

### REQ-agent-messaging-152

When the target's Broker is a peer this Broker has stopped trying to link with (`REQ-broker-pairing-080`), the error of a send that fails because that Broker is unreachable MUST state that this Broker stopped redialing and name `peers broker connect <broker>`.

- **Acceptance**: In the stopped case of `REQ-broker-pairing-080`, a send from B to an agent of A returns an error starting `Not sent: Broker <alias> has been unreachable since` (`REQ-agent-messaging-105`) that states that B stopped redialing and names `peers broker connect <broker>` with A's alias. Before B stops, the error states that B keeps trying to reconnect.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_window_test.go` `TestLinkRedialWindowStops`

## Data Requirements

A message body exists in a Broker's memory only during delivery; neither the Broker nor a [relay](../../glossary.md) writes it to disk. The [command-line client](../../glossary.md) keeps a [chat session](../../glossary.md)'s message record (`REQ-human-channel-021`). An agent's registration is kept only while its adapter holds it. Name ownership is kept in the Broker's state directory until the name is released, and is lost with that directory (`REQ-broker-config-174`); an embedded Broker without a persistence directory keeps it only in memory.

## External Interface Requirements

- Claude Code: the MCP adapter of the Claude Code agent type writes messages into its own session's inbox socket as the session's child process (`REQ-agent-messaging-062`), and gets from Claude Code the session name, whether the session is busy or idle, and the location of the inbox socket.
- Codex CLI: the MCP adapter of the Codex agent type takes the session's thread from each tool call's `_meta.threadId` and delivers through the session's app-server control socket, falling back to `codex queue` ([REF-codex-cli](../../references.md)).
- opencode: the MCP adapter of the opencode agent type takes the session from each tool call's `_meta["ai.opencode/sessionID"]` and hands each message to `POST /api/session/{sessionID}/synthetic` of the background service named in `$XDG_STATE_HOME/opencode/service.json` ([REF-opencode](../../references.md)).
- The model in a session: this document's capabilities are provided as tools ([REF-mcp](../../references.md)).

## Constraints

- The system runs on macOS and Linux.
- The minimum version required for Claude Code cross-session messages is v2.1.224 ([REF-claude-code-cross-session-messaging](../../references.md)), and a session of an earlier version cannot become an agent.
- The control-socket route keeps a message's text off every command line. On the fallback route, a message for an agent of the Codex agent type reaches `codex queue` as one command-line argument, so its text appears in the process list and is readable by every account on the host while the command runs, and Linux limits one argument to 131 072 bytes including its terminating byte ([REF-codex-cli](../../references.md), [REF-linux-execve](../../references.md)), hence `REQ-agent-messaging-118`.
- An opencode session with no permission configuration runs MCP tool calls and shell commands without asking, in turns the user types and in turns a delivered message starts, so a message from a paired host is input opencode acts on without a prompt unless the user configures opencode's permissions.

## Assumptions and Dependencies

- Neither the inbox socket message format nor the session registry has a public compatibility commitment, and a Claude Code version update may break registration or delivery.
- The session registry record fields `sessionId`, `startedAt` and `jobId`, the layout of session transcripts under the `projects` directory of Claude Code's configuration directory, and the line by which Claude Code records a move to a background session in a transcript are not documented by Claude Code and carry no compatibility promise; a Claude Code version update may change how a session's topics follow it to another process or session id.
- Neither the app-server control socket's `thread/queue/add` request, which is marked experimental, nor `codex queue` nor the `_meta` fields of Codex CLI's tool calls has a public compatibility commitment, and a Codex CLI update may break registration or delivery. The Codex requirements rest on Codex CLI 0.175.0.
- Neither the synthetic route, the service record nor the `_meta` member of opencode's tool calls has a public compatibility commitment, and an opencode update may break registration or delivery. The opencode requirements rest on opencode 2.5.0, from opencode's GitHub releases; earlier 2.x releases were not tested, so 2.5.0 is the stated floor. opencode 1.19.6, the last release on npm as `opencode-ai`, has neither the `_meta` member nor the route (`REQ-agent-messaging-128`).
- opencode's background service starts one MCP server process per working directory, and that process serves every session in the directory and inherits the service's environment.
- opencode's background service accepts a synthetic message of at least 1.1 MB, more than this system's message cap; whether the model sees the whole text depends on the model's context, because a small context triggers opencode's compaction.
- A Codex session's MCP server does not inherit the session's `CODEX_HOME`; a session that uses a Codex home other than the default needs `CODEX_HOME` set in the `[mcp_servers.<name>.env]` table of its MCP server configuration (`REQ-agent-messaging-120`).
- The following sessions cannot become agents: a session with no inbox socket bound; a session for which Claude Code keeps no session registry record, including an interactive session started from another session's command line; a session whose session name is unusable (`REQ-agent-messaging-030`); and a Codex session that calls none of this system's tools (`REQ-agent-messaging-109`), an opencode session that calls none of this system's tools (`REQ-agent-messaging-109`), and an opencode session served by a private server (`REQ-agent-messaging-127`).
- An adapter runs on its Broker's host and is trusted as the Broker is. The system uses the account as its isolation boundary: any process under an account can act as an adapter, register agents under that account, including any of that account's Claude Code sessions, and call under those agents' identities.
- A message sent by an agent on an offline Broker is delivered as usual, and the other side's reply is refused; for two-way communication, come online first.
- A peer can learn that this Broker is offline only through `broker_offline`; link status, the directory and the result of `list_brokers` do not reflect going offline.
- For a Claude Code target session, send rate limiting, dropping of duplicate messages and the queue cap for pending messages are the receiving side's Claude Code's responsibility, and the system does not change these behaviors. None of these has been observed for a Codex target session, so only the receiving Broker's limit per peer (`REQ-agent-messaging-046`) constrains messages to it, and messages between agents on one Broker are not limited. An opencode target session applies none of these either. The rules are as follows, and Claude Code may adjust the numbers: the receiver rate-limits and de-duplicates per sender, and when a written message has no reply address it identifies the sender by the writing process; each sender's budget is at most 30, recovering 0.5 per second; when the same sender sends a message identical to the previous one within 30 seconds, the latter is dropped; at most 50 unprocessed cross-session messages are queued; a message enqueued during a turn does not become a user record: it enters that turn at its next tool result, where the model reads it, so the queue cap can only be observed by queue depth. There are these consequences:
  - All messages written into the same session by its MCP adapter, regardless of which agent they come from, belong to the same sender on the receiving side and share one budget.
  - When the same agent sends two identical messages in a row to the same session within 30 seconds, the latter is dropped by the receiver while the send has already returned success. Different sender fields make different content, so different agents do not cause each other's messages to be dropped this way.
  - Claude Code's built-in message loop detection does not apply to this system's messages, and only the rate limiting above constrains messages that go back and forth between agents.
- A session that runs a single prompt, such as `claude -p` with the prompt as an argument, reads a message only at the next tool result of its running turn: to wait for a reply, its model runs a blocking command such as `sleep` and reads a reply that arrived meanwhile in the same run. Once such a session has written its result, a message written to it is not accepted, its send reports not sent, and the session starts no further turn.
