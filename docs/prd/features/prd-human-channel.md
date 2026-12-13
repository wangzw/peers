# Human channel

## Problem Statement

A person needs to exchange messages with [agents](../../glossary.md), and with other people, through peers: to see who is reachable, send to an [agent address](../../glossary.md) and read what arrives. The person may be on any host where a [Broker](../../glossary.md) runs. A person also needs to come back to a conversation later and find it with its topics and with what was said.

## Scope

This document covers what is specific to a person taking part through the [human channel](../../glossary.md): the [command-line client](../../glossary.md), its [chat sessions](../../glossary.md), which account a chat session belongs to, how it runs interactively and non-interactively, the machine-readable `--json` output of `peers chat list`, and people on other hosts. The general model of agents, [adapters](../../glossary.md) and delivery is in [Agent messaging](prd-agent-messaging.md), and the command-line client's file transfer commands are in [File transfer](prd-file-transfer.md). A person is an agent like any other: visible only through shared [topics](../../glossary.md) (`REQ-topics-005`), addressed and signed in the same form, and not marked as a person (`REQ-agent-messaging-060`).

The [local interface](../../glossary.md) supports an [IM adapter](../../glossary.md): a long-running process the user starts, which holds one agent for each IM conversation, uses the conversation's identifier as the [stable identifier string](../../glossary.md) of that conversation's agent, and forwards each message it accepts for an agent to that agent's conversation. The capabilities it relies on are general requirements of the local interface: several registrations in one adapter process (`REQ-agent-messaging-057`); the name the adapter states, accepted only when compliant (`REQ-agent-messaging-055`, `REQ-agent-messaging-069`); a [disambiguator](../../glossary.md) derived from the account and the adapter's stable identifier string (`REQ-agent-messaging-070`, `REQ-agent-messaging-087`); removal when a registration ends (`REQ-agent-messaging-056`); delivery to the adapter with the adapter's report (`REQ-agent-messaging-058`, `REQ-agent-messaging-066`, `REQ-agent-messaging-089`, `REQ-agent-messaging-065`); and no [default topic](../../glossary.md) for an adapter without a working directory (`REQ-topics-033`).

### Out of Scope

- An IM adapter for any concrete IM service. peers provides no IM adapter.
- An identity key of a human channel adapter's own, and [pairing](../../glossary.md) or [relay](../../glossary.md) use by a human channel adapter.
- Telling people apart from other agents.
- Operating a running chat session from another process. Long-running automation is an adapter on the local interface.
- Receiving messages on behalf of a chat session that is not running.
- Automatic cleanup of a chat session's message record.
- Session management by an IM adapter. The IM service keeps its conversations and their history.

## Actors

| Actor | Authority |
|---|---|
| User | Runs the command-line client, or an IM adapter of their own, under an operating-system account on their own host. Their agent has the authority every agent has (`REQ-broker-config-023`). Operations that need configuration permission go through the terminal commands of [Broker configuration, audit and operation](prd-broker-config.md). |

## Functional Requirements

### REQ-human-channel-001

The command-line client MUST be provided as the command tree `peers chat` of the `peers` binary.

- **Acceptance**: `peers chat --help` describes the client. Every operation of the command-line client that this document requires is performed by running `peers chat` or one of its subcommands, and the CLI reference page lists `peers chat` and its subcommands.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatCommandTree/REQ-human-channel-001 help and command tree`

### REQ-human-channel-002

While `peers chat` runs a chat session, it MUST register that session as one agent, under the session's name, with the Broker on the user's own host.

- **Acceptance**: Create a chat session named `alice` with `peers chat new alice` and, in the running program, join `t1`: an agent in `t1` lists exactly one new agent, with the [display address](../../glossary.md) `alice@<alias>`, where `<alias>` is the [alias](../../glossary.md) the Broker on the client's host reports for itself, and a [unique address](../../glossary.md) ending in that Broker's [fingerprint prefix](../../glossary.md).
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatMessagingSameHost/REQ-human-channel-002 registers under its name`

### REQ-human-channel-003

The command-line client MUST let the user join and leave topics.

- **Acceptance**: After the user joins `t1` in a running `peers chat`, an agent in `t1` lists the chat session's agent. After the user leaves `t1` in the same running program, and the two share no other topic, that agent no longer lists it.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatMessagingSameHost/REQ-human-channel-003 join and leave`

### REQ-human-channel-004

The command-line client MUST let the user list the agents visible to the client's agent, and list topics, each with the same content as the corresponding listing any agent gets.

- **Acceptance**: On a [peer](../../glossary.md), agent `w1` is in `t1` and agent `w2` only in `t2`; the client's agent is in `t1` only. The client's agent list contains the client's own address and `w1`'s address with shared topic `t1`, and not `w2` (`REQ-agent-messaging-008`, `REQ-agent-messaging-009`, `REQ-agent-messaging-011`). The client's topic list contains `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-004 listings on a peer`

### REQ-human-channel-005

The command-line client MUST let the user send a message to an agent address, with the same results as a send by any agent.

- **Acceptance**: A send to a visible agent by its display address, and another by its unique address, each report success, and the target receives each message with the client's [sender field](../../glossary.md) (`REQ-agent-messaging-022`). A send to an agent that shares no topic with the client's agent fails and the message is not delivered (`REQ-agent-messaging-014`).
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatMessagingSameHost/REQ-human-channel-005 send`

### REQ-human-channel-006

While `peers chat` runs a chat session, it MUST show each message that arrives for the session's agent, together with its sender field.

- **Acceptance**: An agent on a peer sends to the agent of a running chat session: the running `peers chat` shows the message and its sender field, and the sender's call returns success. A send from the running program to the shown sender field reaches the sender.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-006 receives and replies`

### REQ-human-channel-007

While no `peers chat` program runs a chat session, that session's agent MUST NOT exist.

- **Acceptance**: End the `peers chat` program that runs a chat session. Once the removal of `REQ-agent-messaging-056` has taken effect, the session's agent is absent from the list of an agent that shared a topic with it, and a send to its address returns an error starting with `Not sent`. When the session is resumed, no message sent to it in the meantime is shown.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatMessagingSameHost/REQ-human-channel-007 agent exists only while running`

### REQ-human-channel-008

The command-line client MUST NOT hold an identity key of its own.

- **Acceptance**: While the client exchanges messages with an agent on a paired host, the client creates no key material.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-008 no key material`

### REQ-human-channel-012

The command-line client MUST reach other Brokers only through the local interface of a Broker on its own host.

- **Acceptance**: While the client exchanges messages with an agent on a paired host, every connection the client process opens is to the local interface of the Broker on its host.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-012 local interface only`

### REQ-human-channel-013

`peers chat new` MUST create a chat session only under a compliant name (`REQ-agent-messaging-069`).

- **Acceptance**: Creating a chat session named `alice` succeeds and the session runs. Creating one named `Alice`, and one named `a@b`, each fails with the reason stated, and the list of chat sessions (`REQ-human-channel-014`) contains neither.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-013 compliant names`

### REQ-human-channel-014

`peers chat list` MUST list the chat sessions of the account running it, giving each session's name and identifier.

- **Acceptance**: Under account U, create the chat sessions `alice` and `bob` and end both programs. `peers chat list`, run by U while neither session runs and again while `alice` runs, lists both, each with its name and its identifier. Another account V on the same host creates the chat session `carol`: the list V runs shows `carol` and neither `alice` nor `bob`, and the list U runs does not show `carol`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/chat_accounts_test.go` `TestREQHumanChannel014_ListsSessionsOfTheAccount`

### REQ-human-channel-015

`peers chat resume` MUST resume the chat session that its argument names by name or by identifier.

- **Acceptance**: Create the chat session `alice`, note its agent address from the agent list of the running program, and end the program. Run `peers chat resume alice`: the agent list of the running program contains that same address as its own. End it again and run `peers chat resume` with the identifier the list of chat sessions gives for `alice`: the same holds.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-015 resume by name and identifier`

### REQ-human-channel-016

A resumed chat session MUST register the same agent as before: the same name, disambiguator, display address and unique address.

- **Acceptance**: Another agent named `alice` of the same account runs on the client's host throughout, so that the display address of the chat session `alice` carries a disambiguator. An agent on a peer that shares a topic with the chat session lists its display address and unique address. End `peers chat` and resume `alice`: the agent on the peer lists the same display address, disambiguator included, and the same unique address, and a send from it to that unique address is shown by the resumed program.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-016 same agent after resume`

### REQ-human-channel-017

`peers chat rename <old> <new>` MUST rename a chat session that is not running.

- **Acceptance**: Create the chat session `alice`, end the program and run `peers chat rename alice carol`: the list of chat sessions shows `carol` with the identifier `alice` had, and no `alice`. Resuming `carol` registers an agent named `carol`.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-017 rename`

### REQ-human-channel-018

`peers chat delete` MUST delete the chat session that its argument names by name or by identifier, when that session is not running, together with its message record.

- **Acceptance**: In the chat session `alice`, send a message and receive one, end the program and run `peers chat delete alice`: the list of chat sessions no longer contains `alice`. A chat session created afterwards under the name `alice` has a different identifier, and resuming it shows none of the earlier messages. Delete that session with `peers chat delete` and its identifier: the list of chat sessions no longer contains it.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-018 delete`

### REQ-human-channel-019

Renaming or deleting a chat session that is running MUST fail with the reason stated and change nothing.

- **Acceptance**: While `alice` runs, rename it and, separately, delete it from another terminal: each command fails stating that the session is running. The list of chat sessions still shows `alice` with its identifier, and the running program still shows a message sent to its agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-019 rename and delete while running`

### REQ-human-channel-020

While a chat session is running, an attempt to run it in a second process MUST fail with the reason stated.

- **Acceptance**: While `alice` runs, run `peers chat resume` in another terminal with `alice`'s name and, separately, with its identifier: each attempt fails stating that the session is running, and the first program still shows a message sent to its agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-020 second process while running`

### REQ-human-channel-021

Resuming a chat session MUST show the record of the messages it sent and received in its earlier runs.

- **Acceptance**: In the chat session `alice`, send a message to an agent on a peer and receive its reply, then end the program. Resuming `alice` shows both messages.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-021 record replayed on resume`

### REQ-human-channel-022

A chat session, including its message record, MUST be readable only by the account that created it.

- **Acceptance**: Under account U, the chat session `alice` sends messages to an agent on a peer and receives messages from it, each with a distinct text. Under another account V on the same host that is not root, a search of every file V can read on the host finds none of those texts.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/chat_accounts_test.go` `TestREQHumanChannel022_RecordReadableOnlyByTheOwner`

### REQ-human-channel-023

Resuming a chat session MUST restore the topic membership it had when it last ran, including having left its default topic.

- **Acceptance**: Create the chat session `alice` in a repository whose `origin` is `https://github.com/org/repo`; it is in `github.com/org/repo`. In the running program join `t2` and leave without a name, then end the program. Resume `alice` in a repository whose `origin` is `https://github.com/org/other`: listing the topics it is in gives exactly `t2`. A new chat session created in the first repository is in `github.com/org/repo` (`REQ-topics-032`). Create a second chat session in the first repository, leave without a name, end it and resume it in the same repository: it is in no topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-human-channel-023 membership restored`

### REQ-human-channel-024

`peers chat` MUST work non-interactively when its standard input is not a terminal or when the user requests it explicitly.

- **Acceptance**: Run `peers chat new` with its standard input a pipe, and `peers chat resume` with its standard input a terminal and the explicit request to work non-interactively, writing in each case a line that sends a message to a visible agent: in both runs the send is made and its result is written to standard output as a record of `REQ-human-channel-025`.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-human-channel-024 terminal json`

### REQ-human-channel-025

Working non-interactively, `peers chat` MUST read one operation per line from standard input and write each arriving message and each result as one structured record per line to standard output.

- **Acceptance**: Start `peers chat new` with standard input a pipe. Write lines that join `t1`, list agents and send to an agent on a peer, and have that agent reply. Each result and the arriving reply appear on standard output, each as exactly one line, and every line on standard output parses as one structured record.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-025 line mode records`

### REQ-human-channel-027

Joining or leaving a topic without a name in a chat session MUST act on the default topic determined when the session was created, wherever the session is resumed.

- **Acceptance**: Create the chat session `alice` in a repository whose `origin` is `https://github.com/org/repo`, leave without a name and end the program. Resume `alice` in a repository whose `origin` is `https://github.com/org/other` and join without a name: `alice` is in `github.com/org/repo` and not in `github.com/org/other`. Leave without a name: `alice` is no longer in `github.com/org/repo`.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-human-channel-027 default topic wherever resumed`

### REQ-human-channel-028

In a chat session created where there is no default topic, joining or leaving a topic without a name MUST return the error stating that there is no default topic (`REQ-topics-026`), wherever the session is resumed.

- **Acceptance**: Create a chat session in a directory with no project configuration file and no git repository: joining without a name returns that error. End the program and resume the session in a repository whose `origin` is `https://github.com/org/repo`: joining without a name, and leaving without a name, each return the same error, and the session is in no topic it did not join by name.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-human-channel-028 no default topic`

### REQ-human-channel-029

Resuming, renaming and deleting a chat session MUST act only on the chat sessions of the account running the command.

- **Acceptance**: Account U has the chat session `alice`. Account V on the same host resumes, renames and deletes by the name `alice` and by U's identifier for it: none of these runs U's `alice`, U's `alice` keeps its name and identifier, and U still resumes it and is shown its message record.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/chat_accounts_test.go` `TestREQHumanChannel029_TouchesOnlyOwnSessions`

### REQ-human-channel-030

Creating a chat session under, or renaming one to, a name that another chat session of the same account has MUST fail with the reason stated.

- **Acceptance**: Account U has the chat sessions `alice` and `bob`. Creating `alice` fails and renaming `bob` to `alice` fails, each stating that the account already has a chat session of that name. U's list of chat sessions still shows one `alice` and one `bob`, each with its earlier identifier.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-030 duplicate names`

### REQ-human-channel-031

Chat sessions of different accounts on one host MUST be able to have the same name; their agents are told apart by [name ownership](../../glossary.md) (`REQ-agent-messaging-075`).

- **Acceptance**: On a host whose Broker is a system Broker, account U and then account V each create a chat session named `alice` and, in the running program, join `t1`: both succeed. An agent in `t1` lists two agents named `alice`, and the display address of V's chat session carries the 12-character disambiguator.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/chat_accounts_test.go` `TestREQHumanChannel031_SameNameAcrossAccounts`

### REQ-human-channel-032

The command-line client MUST NOT pair with a Broker.

- **Acceptance**: While the client exchanges messages with an agent on a paired host, no Broker's result of listing peers contains the client.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTwoHosts/REQ-human-channel-032 client not a peer`

### REQ-human-channel-033

The command-line client MUST NOT connect to a relay.

- **Acceptance**: While the client exchanges messages with an agent on a host paired through a relay, the client opens no connection to the relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_chat_test.go` `TestRelayChatClientStaysLocal`

### REQ-human-channel-034

`peers chat` MUST provide one subcommand for each action on chat sessions: `new <name>` creates a chat session and runs it, `resume <name-or-id>` runs an existing one, `list` lists them, `rename <old> <new>` renames one and `delete <name-or-id>` deletes one.

- **Acceptance**: `peers chat --help` lists the subcommands `new`, `resume`, `list`, `rename` and `delete`. `peers chat new alice` creates and runs the chat session `alice`; after it ends, `peers chat list` lists it, `peers chat resume alice` runs it again, `peers chat rename alice carol` renames it and `peers chat delete carol` deletes it, each with the result of `REQ-human-channel-013`, `REQ-human-channel-014`, `REQ-human-channel-015`, `REQ-human-channel-017` and `REQ-human-channel-018` respectively.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatCommandTree/REQ-human-channel-034 session cycle`

### REQ-human-channel-035

`peers chat resume` naming a chat session that the account running it does not have MUST fail with the reason stated.

- **Acceptance**: Account U has the chat session `alice` only. `peers chat resume bob`, and `peers chat resume` with an identifier no chat session of U has, each fail stating that no such chat session exists, no agent is registered, and `peers chat list` still lists only `alice`.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-035 unknown session`

### REQ-human-channel-036

`peers chat new` MUST accept one or more topic names, and the new chat session's agent MUST be in each named topic after its first registration, whether or not auto-join is turned off.

- **Acceptance**: In a directory with no project configuration file and no git repository, create the chat session `alice` with the topics `t1` and `t2` named on the command line, and the chat session `bob` there with `t1` named. Without any join operation, listing the topics `alice` is in gives exactly `t1` and `t2`, and the agent list of each session contains the other. End `alice` and resume it: it is in exactly `t1` and `t2`. In a directory whose project configuration file declares the topic `t3` and turns auto-join off, create `carol` with `t1` named: it is in exactly `t1`, and joining without a name joins `t3` (`REQ-human-channel-027`). Creating a chat session with an empty topic name fails with the reason stated, and the list of chat sessions does not contain it.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-human-channel-036 topics at creation`

### REQ-human-channel-037

`peers chat` MUST state that a chat session is in no topic, and how to join one, when the session's agent is in no topic after the first registration of a run, and when a change of membership leaves the agent in no topic.

- **Acceptance**: Create a chat session with standard input a pipe in a directory with no project configuration file and no git repository: after its registration, standard output carries one record stating that the session is in no topic and how to join one. Join `t1`: no such record follows. Leave `t1`: such a record follows the leave's result. End the session and resume it: after its registration such a record appears again. A chat session created in a repository whose `origin` is `https://github.com/org/repo`, with auto-join on, writes no such record. Run in a terminal, the interactive interface shows the same statement as one line at the same moments.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-human-channel-037 no topic notice`

### REQ-human-channel-038

`peers chat list --json` MUST write one document giving `sessions`, each session giving `name`, `id`, `running` as a JSON boolean and `created_at` in RFC 3339 UTC, ordered by name. A session whose file cannot be read MUST still be reported on standard error and left out of `sessions`, and the command MUST exit 0. `--json` on `peers chat new` and `peers chat resume` keeps its meaning of selecting line mode and writes no such document.

- **Acceptance**: After creating the sessions `alice` and `bob`, with `alice` running, `peers chat list --json` gives both, ordered by name, `running` true for `alice` and false for `bob`, each with its identifier and `created_at`. An account with no chat session gives `"sessions": []`. A session whose file cannot be read is reported on standard error, left out of `sessions`, and the command exits 0.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-038 list --json`

## Data Requirements

- A chat session's name, identifier, default topic, topic membership and message record are stored under `~/.peers/chat/` in the creating account's home directory on the user's host and are readable only by that account (`REQ-human-channel-022`). The message record is kept until the session is deleted (`REQ-human-channel-018`) or uninstallation removes that account's chat sessions (`REQ-broker-config-125`, `REQ-broker-config-127`); a system-level uninstallation leaves it in place (`REQ-broker-config-128`).
- A chat session's name and identifier are not secret.
- Message storage outside the command-line client is specified in [Agent messaging](prd-agent-messaging.md).

## Assumptions and Dependencies

- A person on another host runs a Broker there. That Broker pairs with others directly or through a relay, as any Broker does.
- Across hosts, a human channel message travels over the link between two Brokers like any message (`REQ-broker-pairing-013`, `REQ-relay-001`).
- An adapter's agent exists only while the adapter runs (`REQ-agent-messaging-056`). A person who needs to receive messages while away runs an adapter that keeps running.
