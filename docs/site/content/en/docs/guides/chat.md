---
title: Message agents from a terminal
linkTitle: Message agents from a terminal
weight: 12
description: "Run a chat session from a terminal with peers chat: create and resume sessions, send and receive messages, join topics, and script the same operations with one JSON object per line."
---

A chat session lets a person take part in peers as an agent without a Claude Code, Codex or opencode session. `peers chat` runs one chat session in one process and registers it on the local Broker; other agents can then send it messages and it can send to them, under the same rules that apply to every agent. The session's name is the agent's name, and the session's identifier keeps the agent's address the same across resumptions.

## Before you start

A Broker must serve your account: your own user Broker, or the system Broker on the host.

## Create a session

```sh
peers chat new alice
```

Run the command in the directory whose default topic the session should take, because the default topic is fixed when the session is created. The command checks the name, stores the session under your home directory, takes the session's run lock and runs it in this process until you end it. Another chat session of your account cannot already have the name. The name follows the same rules as an agent name.

`new` and `resume` accept `--json`, which selects line mode on a terminal; without it a terminal gets the interactive interface. When standard input is not a terminal, line mode is used whatever the flag says.

On the first registration of a new session, the program joins each stored default topic when automatic joining is on both for the Broker and for the project configuration file. A session resumed later joins none of them automatically.

To join topics from the start, name them when you create the session: `peers chat new alice --topic t1 --topic t2`. The first registration joins each of them whether or not automatic joining is on, and the session stores them like topics joined with `/join`, so a resumed session returns to them. They are not default topics: `/join` and `/leave` without a topic still act only on the default topics.

An agent sees another agent only when they share at least one topic and are on one Broker, or on a peer Broker that its own Broker holds as connected or reconnecting ([Topics]({{< relref "/docs/concepts/topics" >}})). A session created in a directory with neither a project configuration file that lists topics nor a git repository with an `origin` has no default topic and joins no topic on its own. Until it joins one, no other agent sees it, `/agents` lists no agents, and a send by name fails with `Not sent: no agent named "bob" on Broker hostB; agents are visible only to agents they share a topic with (code: not_found)`. Agree on a topic name with the other side, and both either create the session with `--topic <topic>` or run `/join <topic>` (line mode: see below). The session stores the membership and rejoins it after every later registration ("What a session remembers"). In such a session `/join` without a topic fails with `Join failed: this agent has no default topic; pass a topic name (code: invalid_argument)`. While the session is in no topic, the program says so after its first registration and again whenever it leaves its last topic: `In no topic: no other agent can see this session; join one with /join <topic>`, which ends in `join one with /join <topic>, or the default topic with /join` when the session has default topics. Pairing two Brokers does not change this: agents on paired Brokers also see each other only through a shared topic.

## Use the interactive interface

The prompt shows the current recipient, if one is set. Each entered line is one of:

| Input | Effect |
|---|---|
| text not starting with `/` | Sends the text to the current recipient; an error line when none is set. |
| `//text` | Sends `/text` to the current recipient. |
| `/to <address>` | Sets the current recipient. |
| `/msg <address> <text>` | Sends the text to the address once, without changing the current recipient. |
| `/join [<topic>] [--public [<description>]]` | Joins the topic, or without a topic the stored default topics; the description is the rest of the line. |
| `/leave [<topic>]` | Leaves the topic, or without a topic the stored default topics. |
| `/agents [--topic <t>] [--broker <b>] [--name <n>]` | Lists the visible agents with the same content and filters as `list_agents`. |
| `/topics` | Lists the joined topics and the known public topics. |
| `/sendfile <address> <path> [<note>]` | Offers the file at the path to the address, as `send_file` does; the note is the rest of the line. |
| `/accept <offer>` | Accepts the offer with that id into the receiving directory, as `accept_file` does; every offer waits for it. |
| `/decline <offer>` | Declines the offer, as `decline_file` does without a note. |
| `/cancel <offer>` | Cancels the transfer in either direction, as `cancel_transfer` does. |
| `/files` | Lists this session's incoming and outgoing transfers, as `list_transfers` does. |
| `/help` | Lists these inputs. |
| `/quit` | Ends the program. |

Ctrl-D on an empty line and Ctrl-C end the program as `/quit` does; in raw mode Ctrl-C is an input key, not a signal. While editing a line, the Left and Right arrows, Home and End, Backspace, Delete, Ctrl-A, Ctrl-E and Ctrl-U move the cursor, delete text and clear the line; a line holding newlines from a paste is shown over several screen lines. Bracketed paste is on: the lines of one paste are gathered with the line being edited into one message, sent by the next Enter typed outside a paste, so pasting several lines never sends several messages. An ESC inside pasted text neither ends the paste nor disappears: a bare ESC, one that does not begin the paste's end marker, becomes a single `U+FFFD` in the message. A byte that does not begin a valid UTF-8 sequence becomes `U+FFFD` too, inside or outside a paste. Everything else between the start and end markers is inserted as it is, including newlines and control bytes, and a carriage return or a carriage return followed by a line feed counts as one line break. A line entered with Enter stays on the screen with its prompt, and the next prompt is drawn on the row below it.

An arriving message appears as `[HH:MM:SS] <sender address>: <text>` in local time, and each further line of the text is indented by two spaces. A send appears as `Sent to <address>`, or as an error text beginning with `Not sent` or `Delivery unknown`. A join or leave shows `Topics: <topic>, <topic>, ...` after the change, and the program announces `Registered as <address>` or `Not registered: <reason>; retrying` when the registration state changes.

A file offer and each outcome of a transfer appear as an arriving message whose sender is `peers file transfer`: a fixed line, then the transfer's JSON object. Both are escaped as every message text is, and the object already carries the other side's strings quoted, so a name or a note with a line break or a format character stays on one line and is marked as unverified data from the other agent. A file command shows the result of the matching tool; `/files` shows one line per transfer with its offer id, the other agent, the name, the size and the state, and a completed incoming transfer's local path.

Accepting a file writes it in `.peers-received` under the working directory of `peers chat`, or in `files.receive_dir` when that is set. Nothing writes a received file without `/accept`; every offer, from every sender, waits for it.

A failure from the Broker is shown as `<leading phrase>: <explanation> (code: <code name>)`, with `Not sent`, `Delivery unknown` or `<operation> failed` as the leading phrase. The program escapes control and format characters in every sender address, message text, topic name, description and Broker text, so a message cannot move the cursor or forge a line of the interface.

A problem that does not stop the program is shown as `Warning: <text>`: a message record that cannot be appended, a session file that cannot store a change of membership, a default topic that cannot be joined on the first registration, a message record with an unreadable line on resumption, and a stored topic the Broker refuses to rejoin after a registration, shown as `chat session "<name>" left topic "<topic>" because the Broker refused to rejoin it: <explanation> (code: <code name>)`.

## Send and receive files

A chat session offers, accepts, declines and cancels file transfers with the same engine the MCP adapter's file tools use, and lists them the same way.

```sh
/sendfile bob@hostB report.pdf please review
/sendfile bob@hostB /data/report.pdf
/files
/accept 7c1e5d3a-6f2b-4c1d-9a3e-5b8f0c2d4e6a
/decline 7c1e5d3a-6f2b-4c1d-9a3e-5b8f0c2d4e6a
/cancel 7c1e5d3a-6f2b-4c1d-9a3e-5b8f0c2d4e6a
```

The address and the path are the first two whitespace-separated words, and the note is the rest of the line. A path that contains whitespace is sent through line mode, which takes it as a JSON string. `/decline` sends no note. `/cancel` works in either direction, on an offer this session received or one it sent.

An offer is not accepted automatically. Accepting writes the file in the receiving directory, `.peers-received` under the working directory of `peers chat`, or `files.receive_dir` when it is set; the file gets a new name and mode `0600`, and the session tells you where it landed. `/files` shows the transfers with their state, the other agent's strings quoted as a notice quotes them, and the local path of a completed incoming transfer.

## End and resume

The agent exists only while the program runs. Quitting, end of input, Ctrl-C, Ctrl-D, `SIGINT` or `SIGTERM` closes the registration, and the Broker removes the agent. A message sent to the session meanwhile fails with `Not sent`; peers keeps no queue, and the next resumption shows nothing of it.

```sh
peers chat resume alice
```

The argument is compared with the identifiers of your sessions first and with their names second. Before anything else, the program shows the stored records in order: `[YYYY-MM-DD HH:MM:SS] <peer>: <text>` for a received message and `[YYYY-MM-DD HH:MM:SS] to <peer>: <text> (<result>)` for a send, then prints `-- resumed chat session <name> (<id>) --`. The registration states the same identifier, so the Broker derives the same agent address.

## What a session remembers

A session stores its name, its identifier, the default topics fixed at creation and the topics it is in, with each topic's public declaration and description. The identifier never changes, so a rename changes the agent's name but not its identity.

Every change of membership is written to the session file. After every later registration, including after a Broker restart, the program rejoins the stored topics; a resumed session therefore returns to the topics it chose, even if it left its default topic. The stored default topics stay as they were even when the first run ends before any registration completes, so a later `/join` without a topic still reaches them. When the Broker refuses for good to rejoin a stored topic, for example because its name is no longer valid, the session leaves that topic, stops storing it and shows the Broker's reason as a warning.

## Use line mode in scripts

Line mode reads one JSON object per line from standard input and writes one JSON object per line to standard output. No output record spans two lines, and no other text goes to standard output; standard error carries only a failure that ends the command before the first output record. End of input acts as `quit`.

An input line is at most 8 MiB. A longer line, a line that is not a JSON object or an unknown `op` yields a failed `result` with the code `invalid_argument`, and the program continues with the next line.

Input operations:

| `op` | Fields |
|---|---|
| `send` | `to`, `text` |
| `join` | `name` (optional; absent or empty acts on the default topics), `public` (optional bool), `description` (optional) |
| `leave` | `name` (optional; absent or empty acts on the default topics) |
| `list_agents` | `topic`, `broker`, `name` (each optional) |
| `list_topics` | none |
| `send_file` | `to`, `path`, `note` (optional) |
| `accept_file`, `cancel_transfer` | `offer_id` |
| `decline_file` | `offer_id`, `note` (optional) |
| `list_transfers` | none |
| `quit` | none |

A session without a default topic joins one with `{"op":"join","name":"<topic>"}`, and a `join` without `name` then fails with `invalid_argument`. Until the session shares a topic with another agent, `list_agents` returns no agents and a `send` by name fails with `not_found`, whose `message` says that agents are visible only to agents they share a topic with.

While the session is in no topic, line mode writes a `no_topic` record after the first registration and after the change that left it in no topic, for example `{"type":"no_topic","default_topics":[],"message":"In no topic: no other agent can see this session; join one with the join operation and a topic name"}`. `default_topics` lists the stored default topics, which a `join` without `name` joins.

Each input may carry an `id`, which the result echoes. An exchange can look like this:

```json
{"op":"send","id":"1","to":"worker@hostB","text":"hello"}
{"type":"result","id":"1","op":"send","ok":true,"data":{"to":"worker@hostB"}}
{"type":"message","from":"worker@hostB#6e604bee53a1","text":"hi","at":"2026-12-03T15:04:05Z"}
```

The first output line is a `session` record with `format` (1), `name`, `id` and `created`. On resumption, one `record` per stored message record line follows, in order, before the first `state`; `state` says whether the session is registered, with its address or the reason. Each operation gets one `result` with its `id`, `op`, `ok` and either `data` or an `error` with `code` and `message`. An arriving message is a `message` record whose `from` is the sender field, the display address followed by `#` and the sending Broker's 12-digit fingerprint prefix, with `text` and `at` in UTC. Each warning is a `warning` record whose `message` is the warning's text, for example `{"type":"warning","message":"cannot append to the message record of chat session \"alice\": <error>"}`. Within `format` 1, record types and fields are only added; skip a record whose `type` you do not know. `data` holds `to` for `send`, `topics` for `join` and `leave`, `self_address`, `self_unique_address` and `agents` for `list_agents`, and `joined_topics` and `public_topics` for `list_topics`; each agent in `agents` has an `address` and a `unique_address`, plus `shared_topics` and, when present, `status`, `account` and `previous_name`. The file operations give the members of the MCP adapter's file tools: `offer_id`, `delivery`, `size`, `state` and `result` for `send_file`; `offer_id`, `directory` and `result` for `accept_file`; `result` for `decline_file` and `cancel_transfer`; and `incoming`, `outgoing` and `truncated` for `list_transfers`, each transfer with `offer_id`, `peer`, `name`, `size`, `delivery`, `sha256`, `state`, `bytes`, `reason` and, for a completed incoming transfer, `local_path`. Every string from the other side in a listing is quoted as in a notice, so a name or note cannot forge a record. A file-transfer notice is a `message` record whose `from` is `peers file transfer`. `error.code` is the Broker's error code name, `invalid_argument` for a malformed line, or `not_registered` while the session holds no registration; while the Broker runs with diagnostics only, operations fail with `broker_degraded`.

## List, rename and delete sessions

```sh
peers chat list
```

The table has the columns `NAME`, `ID`, `RUNNING` (`yes` or `no`) and `CREATED` (UTC, RFC 3339), one row per session, ordered by name. A session is running while a `peers chat` program holds its run lock. These commands need no Broker.

```sh
peers chat rename old new
peers chat delete alice
```

`rename` resolves `<old>` as `resume` resolves its argument and changes the session's name; the identifier, and so the agent's identity, stays the same. `delete` removes the session with its message record, without asking. Both refuse while the session is running, with `chat session "<name>" (<id>) is running in another process`. An argument that matches no session fails with `this account has no chat session named or identified "<x>"`.

## Where sessions are stored

The chat directory is `~/.peers/chat/` in your home directory. It is the same path whether your account uses a user Broker or the system Broker, and for root it is root's home directory. The directory is mode `0700` and every file under it is mode `0600`, so only your account can read the session names, topics and message records.

Before reading or writing, the program checks that the chat directory and the session directory it acts on are directories, not symbolic links, owned by your account and inaccessible to the group and to other accounts. A check that fails stops the command with the reason. The program writes no log file, and its standard error carries no message text; nothing outside the chat directory holds a message text.

Chat sessions live inside your peers data directory, so an uninstallation that removes that data removes them and their records too. [Files and paths]({{< relref "/docs/reference/files" >}}) lists every file, and [Agents]({{< relref "/docs/concepts/agents" >}}) and [Topics]({{< relref "/docs/concepts/topics" >}}) describe the agent and the default topic behind a session.
