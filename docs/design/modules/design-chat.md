# chat

`chat` is the [command-line client](../../glossary.md) of the [human channel](../../glossary.md): the `peers chat` command tree, through which a person takes part in peers as an [agent](../../glossary.md). It is an [adapter](../../glossary.md) built on the [SDK](sdk/design-sdk.md): an engine over one `peers.Agent` holds the session's registration, performs the person's operations and keeps the record of what it sends and receives, and the terminal interface and the line mode drive that engine. It reaches the [Broker](../../glossary.md) only through the [local interface](../../glossary.md) of the Broker that serves the person's account. It owns the [chat sessions](../../glossary.md) stored under `~/.peers/chat/` in the account's home directory, the running program that turns one chat session into one agent, its file-based store, and the two ways that program is operated: an interactive interface on a terminal and a line mode that reads and writes one JSON object per line. It does not own registration, delivery or topic membership on the Broker, which the SDK, [broker](design-broker.md) and [topic](design-topic.md) own. Mental model: a chat session is a directory that remembers who the agent is, which topics it was in and what it said and heard; `peers chat new` or `peers chat resume` brings that agent to life for as long as the program runs, and nothing on the Broker remembers it afterwards.

A first reader takes Core Concepts, External Interface Contract and the Worked Example in that order; Core Data Structures and the remaining flows are the reference an implementer checks against, and Concurrency and Transaction Boundaries is the final self-check for the races between programs of one account.

## Core Concepts

A chat session has two halves with different lifetimes. The stored half is the session directory: the session's name, its identifier, the [default topic](../../glossary.md) fixed when the session was created, the topics it is in, and its message record. It persists until `peers chat delete` or a user-level `peers uninstall` that removes the account's peers data directory. The running half is one `peers chat` process that holds the session's run lock and one registration on the Broker; the agent exists exactly while that registration lasts (`REQ-human-channel-007`, `REQ-agent-messaging-056`).

The program is split into an engine and its two interfaces. The engine holds the session's `peers.Agent`, runs the person's operations through it, expands a join or leave without a name over the stored default topics, and keeps the running state and the store. The terminal interface and the line mode implement the same `Events` interface and drive the engine. The store, the running state and the session files stay in the engine's package, and `internal/chat/cli` assembles the command's dependencies.

Everything that makes a resumed session the same agent comes from the stored half. The identifier is the [stable identifier string](../../glossary.md) the program states on every registration, so the Broker derives the same [disambiguator](../../glossary.md) and the agent keeps its [unique address](../../glossary.md) and display address (`REQ-agent-messaging-070`, `REQ-human-channel-016`). The stored topic list is the membership the program restores after every registration, so a Broker restart or a resumption in another directory leaves the agent in the topics it chose, including having left its default topic (`REQ-human-channel-023`, `REQ-topics-034`). The Broker keeps none of this: it holds topic membership only in memory and writes no message to disk.

The run lock makes the two halves line up: one session has at most one running program, and every command that changes a stored session (renaming, deleting) needs the run lock too, so a running session's stored half is written only by the program running it.

## Responsibilities

- Provide `peers chat` with the subcommands `new`, `resume`, `list`, `rename` and `delete` (`REQ-human-channel-001`, `REQ-human-channel-034`).
- Create a chat session under a name that passes the compliance check and that no other chat session of the account has, generate its identifier, determine its default topic from the working directory at that moment, and store all three together with the topics named at creation as its first membership (`REQ-human-channel-013`, `REQ-human-channel-030`, `REQ-topics-032`, `REQ-human-channel-036`).
- Resolve a name or identifier to one of the caller's own chat sessions, and fail with the reason when none matches (`REQ-human-channel-015`, `REQ-human-channel-029`, `REQ-human-channel-035`).
- Run one chat session per process: take the session's run lock or fail stating that the session is running, show the message record on resumption, and register the session as one agent under its name and identifier for as long as the program runs (`REQ-human-channel-002`, `REQ-human-channel-020`, `REQ-human-channel-021`).
- Join the stored default topic on the creating run's first registration when both auto-join switches allow it, restore the stored membership after every later registration, and store the membership after every change (`REQ-topics-032`, `REQ-human-channel-023`, `REQ-topics-034`).
- State that the session is in no topic, and how to join one, after the first registration of a run that finds it in no topic and after every membership change that leaves it in no topic (`REQ-human-channel-037`).
- Act on the stored default topic for a join or leave without a name, and return the "no default topic" error when the session was created without one (`REQ-human-channel-027`, `REQ-human-channel-028`).
- Perform a person's operations through the Broker: send to an agent address, join and leave topics, list agents and topics, with the same results any agent gets (`REQ-human-channel-003` to `REQ-human-channel-005`).
- Show each message that arrives for the session's agent with the sender's agent address, append it to the message record, and report to the Broker whether it was accepted (`REQ-human-channel-006`, `REQ-agent-messaging-066`).
- Append every send, with its result, to the message record (`REQ-human-channel-021`).
- Offer, accept, decline and cancel file transfers and list them through the SDK's transfer engine, as the MCP adapter's file tools do, writing every received file in `.peers-received` under the program's working directory, or in `files.receive_dir`, and show each offer and each outcome as a notice from `peers file transfer` with every string from the other side escaped ([sdk-transfer](sdk/design-sdk-transfer.md), `REQ-file-transfer-077`, `REQ-file-transfer-078`).
- Select line mode when standard input is not a terminal or `--json` is given, and run the interactive interface otherwise (`REQ-human-channel-024`, `REQ-human-channel-025`).
- List the caller's chat sessions with name, identifier and whether each is running; rename and delete a chat session that is not running, and refuse while it runs (`REQ-human-channel-014`, `REQ-human-channel-017` to `REQ-human-channel-019`).
- Keep every chat session file readable only by the account that created it (`REQ-human-channel-022`).

### Non-Responsibilities

- Does not register, name or remove agents, compute disambiguators or deliver messages; [broker](design-broker.md) does, and the [SDK](sdk/design-sdk.md) carries the registration stream, re-registration, delivery dispatch and the topic memory for this module.
- Does not decide how a default topic is derived from a directory; [adapter](design-adapter.md) applies the project configuration file and `origin` rules of [ADR-default-topic-from-repository](../../adr/adr-default-topic-from-repository.md). `chat` decides only when it is derived (once, at creation) and stores the result.
- Does not decide visibility or the result of a send; those are the Broker's, and `chat` shows them.
- Does not receive on behalf of a session that is not running, and keeps no queue of messages sent to it meanwhile (`REQ-human-channel-007`).
- Holds no identity key, pairs with no Broker and opens no connection to a [relay](../../glossary.md); the only connection the program opens is to the local socket of a Broker on its own host (`REQ-human-channel-008`, `REQ-human-channel-012`, `REQ-human-channel-032`, `REQ-human-channel-033`).
- Offers no way to operate a running session from another process, which the human channel requirements leave out of scope; automation that needs that is an adapter of its own on the local interface.
- Does not clean up a message record automatically.
- Does not remove the peers data directory at uninstallation; `peers uninstall` does, and the chat sessions go with it because they live inside it.

## External Interface Contract

### Commands

The commands appear in the `Messaging:` help group. `peers chat` without a subcommand prints the group's help. Every subcommand acts only on the chat sessions of the account running it, found under that account's home directory (`REQ-human-channel-029`).

| Command | Flags | Effect |
|---|---|---|
| `peers chat new <name>` | `--json`, `--topic <name>` (repeatable) | Creates a chat session named `<name>` in the current working directory, with the topics named by `--topic` as its first membership, and runs it in this process. |
| `peers chat resume <name-or-id>` | `--json` | Runs an existing chat session. The argument is compared with the identifiers of the account's sessions first and with their names second. |
| `peers chat list` | `--json` | Prints a table with the columns `NAME`, `ID`, `RUNNING` (`yes` or `no`) and `CREATED` (UTC, RFC 3339), one row per session, ordered by name. Needs no Broker. With `--json`, writes one document giving `sessions`, each `name`, `id`, `running` (a JSON boolean) and `created_at` (RFC 3339 UTC), ordered by name, an unreadable session still reported on standard error and left out with exit 0 (REQ-human-channel-038). |
| `peers chat rename <old> <new>` | | Renames a session that is not running. `<old>` is a name or identifier, resolved as `resume` resolves it. Needs no Broker. |
| `peers chat delete <name-or-id>` | | Deletes a session that is not running, with its message record, without asking. Needs no Broker. |

On `new` and `resume`, `--json` selects line mode on a terminal; line mode is selected without it whenever standard input is not a terminal, and otherwise those two run the interactive interface. On `list`, `--json` selects the JSON document instead of the table. A chat session's name and identifier are not secret, and the identifier may be given on the command line (`REQ-human-channel-015`).

`--topic` may be given more than once, and a name given twice counts once; a comma is part of the name. The topics it names are not default topics: they are stored in `topics` at creation and joined on the first registration whatever the auto-join switches say, while a join or leave without a name still acts only on `default_topics`.

Exit codes:

| Code | When |
|---|---|
| 0 | `new` or `resume` ended by `/quit`, the `quit` operation, end of input, Ctrl-C or Ctrl-D in the interactive interface, SIGINT or SIGTERM; `list`, `rename` or `delete` succeeded |
| 1 | A failure listed below, stated on standard error as `<command path>: <text>`; or a running program whose standard output failed |
| 2 | A usage error: a missing or extra argument, an unknown flag |

Failure texts (`<x>` is the argument as given, `<name>` the session's current name):

| Situation | Text |
|---|---|
| `new` or `rename` to a name that is not compliant | The compliance check's error of [envelope](design-envelope.md) as is: `the name ` followed by the first rule the name breaks, without echoing the name |
| `new` with a `--topic` value that is not a legal topic name | `cannot create chat session "<x>": topic name <t> must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`, where `<t>` is the first such value quoted as Go's `%q` quotes it |
| `new` or `rename` to a name another session of the account has | `this account already has a chat session named "<x>"` |
| `resume`, `rename` or `delete` with an argument that matches no session of the account | `this account has no chat session named or identified "<x>"` |
| `resume` of a session another process runs; `rename` or `delete` of a running session | `chat session "<name>" (<id>) is running in another process` |
| The chat directory or a session directory is a symbolic link or not a directory | `<path> is not a directory owned by this account` |
| The chat directory or a session directory is owned by another account | `<path> is owned by uid <uid>, not by this account` |
| The chat directory or a session directory grants the group or others any permission | `<path> must not be accessible to other accounts; fix it with chmod 700 <path>` |
| The chat directory cannot be opened for another reason | `cannot open the chat directory <path>: <error>` |
| A session file written by a newer version | `chat session "<name>" (<id>) was written by a newer version of peers (format <n>)` |
| Any other storage error | `cannot <action> chat session "<name>": <error>` |

No failure on this list changes anything, with one exception: a `delete` whose removal fails after the session directory was renamed has already removed the session from listing and resolution, and the next `new` or `delete` removes what is left. A refused `new` creates no directory, a refused `rename` or `delete` leaves the session as it was (`REQ-human-channel-019`), and a refused `resume` registers no agent (`REQ-human-channel-035`).

### Interactive Interface

The interactive interface puts the terminal in raw mode and edits the line itself; it uses Go's `golang.org/x/term` package only to set raw mode and restore it. It keeps a prompt and the line being typed at the bottom and redraws them whenever the line changes or output is written above them. The prompt shows the current recipient, if one is set. The Left and Right arrows, Home and End (in their CSI, SS3 and `~` forms), Backspace, Delete, Ctrl-A (the start of the line), Ctrl-E (the end of the line) and Ctrl-U (clear the line) edit the line, and any other escape sequence is ignored. A line holding newlines from a paste is shown over several screen lines. A line entered with Enter stays on the screen with its prompt, and the next prompt is drawn on the row below it. Each entered line is one of:

| Input | Effect |
|---|---|
| text not starting with `/` | Sends the text to the current recipient; an error line when none is set |
| `//text` | Sends `/text` to the current recipient |
| `/to <address>` | Sets the current recipient |
| `/msg <address> <text>` | Sends the text to the address once, without changing the current recipient |
| `/join [<topic>] [--public [<description>]]` | Joins the topic, or without a topic the stored default topic; the description is the rest of the line |
| `/leave [<topic>]` | Leaves the topic, or without a topic the stored default topic |
| `/agents [--topic <t>] [--broker <b>] [--name <n>]` | Lists the visible agents with the same content and filters as `list_agents` |
| `/topics` | Lists the joined topics and the known public topics |
| `/sendfile <address> <path> [<note>]` | Offers the file at the path to the address, as `send_file` does; the note is the rest of the line |
| `/accept <offer>` | Accepts the offer with that offer id into the receiving directory, as `accept_file` does; every offer waits for it |
| `/decline <offer>` | Declines the offer, as `decline_file` does without a note |
| `/cancel <offer>` | Cancels the transfer in either direction, as `cancel_transfer` does |
| `/files` | Lists this session's incoming and outgoing transfers, as `list_transfers` does |
| `/help` | Lists these inputs |
| `/quit` | Ends the program |

Ctrl-D on an empty line and Ctrl-C end the program as `/quit` does; in raw mode Ctrl-C is an input key, not a signal. Bracketed paste is on: the lines of one paste are gathered with the line being edited into one message, sent by the next Enter typed outside a paste, so pasting several lines never sends several messages.

An ESC inside pasted text neither ends the paste nor disappears: a bare ESC, one that does not begin the paste's end marker, becomes a single `U+FFFD` in the message. A byte that does not begin a valid UTF-8 sequence becomes `U+FFFD` too, inside or outside a paste. Everything else between the start and end markers is inserted as it is, including newlines and control bytes, and a carriage return or a carriage return followed by a line feed counts as one line break. Backspace and the cursor keys move across a newline that came from a paste like any other character.

Output lines:

- An arriving message: `[HH:MM:SS] <sender field>: <text>`, local time; each further line of the text is indented by two spaces.
- A send: `Sent to <address>`, or the error text beginning with `Not sent` or `Delivery unknown`.
- A file-transfer notice: shown as an arriving message whose sender is `peers file transfer`, its fixed line and its JSON object escaped as every message text is; the JSON object already carries the other side's strings in the escaped and bounded form of [envelope](design-envelope.md)'s `QuoteUntrustedMax`, and the fixed line marks them as unverified data from the other agent.
- A file command: the result of the matching tool, one line per transfer for `/files` with its offer id, other agent, name, size, state and, for a completed incoming transfer, its local path.
- A join or leave: `Topics: <topic>, <topic>, ...` after the change.
- A listing of agents: the caller's own address first, then one line per agent with its address, status and shared topics.
- A change of registration state: `Registered as <address>`, or `Not registered: <reason>; retrying`, where `<reason>` is the last connection text of `localclient`, the Broker's refusal message, or, for a Broker running with diagnostics only, the detail of its `not_registered` event or `the Broker runs with diagnostics only` when it carries none. The first state of a run carries no reason yet and is not shown. After a refusal, the reopen's generic connecting state is not shown again; the refusal line stands until the reopen reaches another state or the registration succeeds.
- The session in no topic: `In no topic: no other agent can see this session; join one with /join <topic>`, ending instead in `join one with /join <topic>, or the default topic with /join` when `default_topics` is not empty, at the moments "Saying That the Session Is in No Topic" sets out.
- A warning: `Warning: <text>`, for the situations "Error and Failure Semantics" lists and, on resumption, before the record lines when the message record has an unreadable line.
- On resumption, before anything else: every record line in order, each as `[YYYY-MM-DD HH:MM:SS] <peer>: <text>` for a received message and `[YYYY-MM-DD HH:MM:SS] to <peer>: <text> (<result>)` for a send, then `-- resumed chat session <name> (<id>) --`.

`/to` and `/msg` accept the sender field as shown.

Every sender address, message text, topic name, description and Broker text is shown with control and format characters escaped (`\xNN`, `\uNNNN`, `\UNNNNNNNN`), as the terminal commands show Broker-supplied text; a line break inside a message text starts an indented continuation line instead. A message from another agent therefore cannot move the cursor, change the terminal's state or forge a line of the interface.

An error from the Broker is shown as `<leading phrase>: <explanation> (code: <code name>)`. The leading phrase is `Not sent` for a send, `Delivery unknown` whenever the code is `delivery_unknown`, and `Join failed`, `Leave failed`, `List agents failed` or `List topics failed` for the other operations; an explanation that already begins with the leading phrase does not repeat it.

### Line Mode

Line mode reads one JSON object per line from standard input and writes one JSON object per line to standard output; no output record spans two lines and no other text goes to standard output (`REQ-human-channel-025`). Standard error carries only the failures that end the command before the first output record, with the exit codes above.

Input operations, each an object with `op` and an optional string `id` that the result echoes:

| `op` | Fields |
|---|---|
| `send` | `to`, `text` |
| `join` | `name` (optional; absent or empty acts on the default topic), `public` (optional bool), `description` (optional) |
| `leave` | `name` (optional; absent or empty acts on the default topic) |
| `list_agents` | `topic`, `broker`, `name` (each optional) |
| `list_topics` | none |
| `send_file` | `to`, `path`, `note` (optional) |
| `accept_file`, `cancel_transfer` | `offer_id` |
| `decline_file` | `offer_id`, `note` (optional) |
| `list_transfers` | none |
| `quit` | none |

An input line is at most 8 MiB. A longer line, a line that is not a JSON object, or an unknown `op` yields a `result` with `ok` false and code `invalid_argument`, and the program continues with the next line. End of input acts as `quit`.

Output records, each an object with `type`:

| `type` | Fields | When |
|---|---|---|
| `session` | `format` (1), `name`, `id`, `created` (bool) | The first line |
| `record` | The fields of a message record line (Core Data Structures) | On resumption, one per stored record line, in order, before the first `state` |
| `state` | `registered` (bool); `address` when registered; `reason` when not | At start and at every change of registration state. `reason` is the text the interactive interface shows for the same state; the first state of a run, which has no reason yet, carries `connecting to the Broker` |
| `result` | `id` (when given), `op`, `ok` (bool), and `data` when `ok` is true or `error` (`code`, `message`) when false | Once per input line, in input order |
| `message` | `from`, `text`, `at` (UTC, RFC 3339) | Per arriving message |
| `no_topic` | `default_topics` (the stored default topics, an empty array when there are none), `message` | When the session is in no topic, at the moments "Saying That the Session Is in No Topic" sets out. `message` is `In no topic: no other agent can see this session; join one with the join operation and a topic name`, ending instead in `join one with the join operation and a topic name, or the default topic with a join without a name` when `default_topics` is not empty |
| `warning` | `message` | Per warning: the situations "Error and Failure Semantics" lists and, on resumption, before the first `record` when the message record has an unreadable line. `message` is the text the interactive interface shows after `Warning: `, without its escaping |

`data` per operation: `send` gives `to`; `join` and `leave` give `topics`, the joined topics after the change; `list_agents` gives `self_address`, `self_unique_address` and `agents`, each with `address`, `unique_address`, `shared_topics`, `status`, `account` and `previous_name`; `list_topics` gives `joined_topics` and `public_topics`, each with `name` and `description`; the file operations give the members of the MCP adapter's file tools. These are the field names of the MCP adapter's structured content for the same operations. A file-transfer notice is a `message` record whose `from` is `peers file transfer`. `error.code` is the Broker's error code name, or `invalid_argument` for a malformed line, or `not_registered` while the session holds no registration, or `broker_degraded` while the Broker runs with diagnostics only; `error.message` is the text the interactive interface would show. Within one `format` value, record types and fields are only added, never removed or renamed, and a reader skips a record whose `type` it does not know.

## Dependencies

`chat` depends on the [SDK](sdk/design-sdk.md) for the registration lifecycle, delivery dispatch with one report per delivery, the restored topic memory, the membership and dropped-topic hooks and the typed send, join, leave and list operations; on [adapter](design-adapter.md) for the default topics of a directory; on [envelope](design-envelope.md) for the name compliance check and the topic-name rule; and on [localclient](design-localclient.md) for the client's types where it needs them. It references neither `broker` nor `mcpserver` nor `inbox`, which keeps the module dependency graph's direction: `cmd/peers` wires the command tree, resolves the chat directory and handles signals, and nothing in the system depends on `chat`. Outside the project it uses Go's `golang.org/x/term` package, already a dependency of `cmd/peers`, for raw mode, restoring the terminal and recognising a terminal, `golang.org/x/text/width` for a rune's width on the terminal, and the operating system's `flock` for the locks.

## UML Diagrams

The stored session is one directory per session holding a session file and a message record; the class diagram fixes what each holds. `ChatDirectory` is `~/.peers/chat/` with its `index.lock`, and `SessionDirectory` is `~/.peers/chat/<id>/` with its `run.lock`. The session file is the only place a session's name, default topic and membership live, and the message record is append-only between creation and deletion.

```mermaid
classDiagram
    class ChatDirectory {
        +LockFile indexLock
    }
    class SessionDirectory {
        +string id
        +LockFile runLock
    }
    class SessionFile {
        +int format
        +string id
        +string name
        +string created_at
        +List~string~ default_topics
        +List~TopicEntry~ topics
    }
    class TopicEntry {
        +string name
        +bool public
        +string description
    }
    class RecordLine {
        +string at
        +string dir
        +string peer
        +string text
        +string result
        +string error
    }
    ChatDirectory "1" *-- "0..*" SessionDirectory
    SessionDirectory "1" *-- "1" SessionFile : session.json
    SessionDirectory "1" *-- "0..*" RecordLine : messages.jsonl
    SessionFile "1" *-- "0..*" TopicEntry
```

The sequence below is `peers chat new` from the command to the first arriving message. Its order carries two constraints: the session is stored before the program registers, so a session that never reached the Broker can still be resumed; and the default topic is computed from the directory at creation, while the decision to auto-join waits for the Broker's `auto_join` in the first registration completion.

```mermaid
sequenceDiagram
    participant P as Person
    participant C as peers chat
    participant S as Session store
    participant R as Adapter runtime
    participant B as Broker
    P->>C: peers chat new alice
    C->>S: under index.lock, check name, store session with default topics and the --topic topics
    C->>S: take run.lock, release index.lock
    C->>R: open registration (name alice, stable id = session id)
    R->>B: RegisterAgent registration
    B-->>R: registration_complete (address, auto_join)
    R-->>C: registered
    C->>R: join default topics when both auto-join switches allow
    R->>B: JoinTopic
    R-->>C: membership changed
    C->>S: rewrite topics in session.json
    B-->>R: delivery
    R->>C: delivery handler
    C->>P: show message
    C->>C: append the incoming record
    C-->>R: accepted
    R-->>B: delivery_report ACCEPTED
```

The running program moves through the registration states below; the state is what line mode reports in `state` records and what the interactive interface announces.

```mermaid
stateDiagram-v2
    state "Connecting" as Connecting
    state "Registered" as Registered
    state "Not registered" as NotRegistered
    state "Ending" as Ending
    [*] --> Connecting: session locked
    Connecting --> Registered: registration_complete
    Connecting --> NotRegistered: Broker unavailable, degraded or refused
    NotRegistered --> Registered: registration_complete
    Registered --> NotRegistered: stream lost or Broker degraded
    Connecting --> Ending: quit, end of input, signal
    Registered --> Ending: quit, end of input, signal
    NotRegistered --> Ending: quit, end of input, signal
    Ending --> [*]: registration closed, run.lock released
```

## Core Data Structures

### Storage Layout

The chat directory is `~/.peers/chat/` in the home directory of the account the program runs as, the home directory being the one `config` resolves for that account (the account database's entry, else `$HOME`). It is the same path whether the account uses a user Broker or the system Broker, and for root it is root's home directory. Every directory below is created with mode 0700 and every file with mode 0600, and `~/.peers` itself is created with 0700 when it does not exist (`REQ-human-channel-022`).

| Path | Mode | Content |
|---|---|---|
| `~/.peers/chat/` | 0700 | The account's chat sessions |
| `~/.peers/chat/index.lock` | 0600 | Empty; locked while a name is checked or a session directory is created, renamed or removed |
| `~/.peers/chat/<id>/` | 0700 | One chat session; `<id>` is its identifier |
| `<id>/session.json` | 0600 | The session file |
| `<id>/messages.jsonl` | 0600 | The message record, created with the first record line |
| `<id>/run.lock` | 0600 | Empty; taken exclusively by the program running the session, and shared by `rename`, `delete` and the `list` probe while they act |
| `~/.peers/chat/.creating-<id>/`, `.deleting-<id>/` | 0700 | A session being created or deleted; never listed, and removed by the next `new` or `delete` when a crash left one behind |

Before reading or writing, `chat` checks the chat directory and the session directory it acts on: each must be a directory, not a symbolic link, owned by the account, and grant the group and others no permission. A check that fails stops the command with the reason; `chat` does not change an existing directory's mode. Nothing outside the chat directory carries a message text: the program writes no log file, and its standard error carries no message text.

### Session File

`session.json` is one JSON object, rewritten whole by writing a temporary file in the same directory, `fsync`, and `rename` over the old file:

| Field | Meaning |
|---|---|
| `format` | 1. A reader refuses a session file whose format is greater than it knows, naming the session; within one format value only fields are added |
| `id` | The identifier: a random UUID, version 4, in canonical lowercase form; equal to the directory name; never changes |
| `name` | The session's name, compliant; the agent's name on every registration |
| `created_at` | UTC, RFC 3339 |
| `default_topics` | The default topic list determined at creation, empty when the directory had none; never changes |
| `topics` | The membership to restore: each entry `name`, `public`, `description`, as the SDK's topic memory holds them; at creation, the topics named with `--topic` in the order first given, each with `public` false and an empty `description` |

### Message Record

`messages.jsonl` holds one JSON object per line, appended in the order the program saw the events and `fsync`ed after each line. It is never truncated or rewritten; it goes only with its session.

| Field | Meaning |
|---|---|
| `at` | UTC, RFC 3339 with milliseconds |
| `dir` | `in` for a received message, `out` for a send |
| `peer` | For `in`, the sender field as the Broker delivered it; for `out`, the target address as the person gave it |
| `text` | The message body |
| `result` | For `out` only: `sent`, `not_sent` or `unknown` |
| `error` | For `out` only, when the result is not `sent`: the error text shown |

A reader skips a line that does not parse as a record (the torn end of a line written when the program was killed) and shows one warning for the file, `the message record of chat session "<name>" has an unreadable line that was skipped`, before the replayed records; an append after such a line first ends it with a newline.

### The Store

The session files are `chat`'s implementation of the [SDK](sdk/design-sdk.md)'s `Store` for the topic memory. `LoadTopics` returns `topics` from `session.json` as the starting membership, and `SaveTopics` rewrites `topics` in `session.json` with the whole membership. `AppendRecord` stores nothing: the engine writes `messages.jsonl` itself under its output lock, so the order of the file is the order of the screen. An incoming record carries `at`, `dir` `in`, the sender field as `peer`, the text and no result; an outgoing record carries `at`, `dir` `out`, the target address as `peer`, the text, the result `sent`, `not_sent` or `unknown` and, when the result is not `sent`, the error text. A failed save is shown as the warning line the record's caller states, inside the store, and then logged; a failed record append is shown by the engine. Neither changes a membership, a send result or a delivery report. The naming, the locks and the resumption stay `chat`'s.

### State at a Glance

| State | What it means | What is happening (the running program) | Mental image |
|---|---|---|---|
| Connecting | The session is locked and no registration has completed in this run yet | Selecting the Broker, dialing it and opening the registration; input is read and operations needing the agent fail with `not_registered` | Unlocking the office before the phone line is connected |
| Registered | The session's agent exists on the Broker | Executing operations, receiving deliveries, restoring or storing membership | At the desk with the phone on |
| Not registered | The registration was lost, refused, or the Broker runs degraded | The SDK reconnects with its backoff, also after a `quota_exceeded` or `internal` refusal; the program reopens a registration refused with `invalid_argument` or `permission_denied` after 5 seconds; operations needing the agent fail with `not_registered` and the reason | The phone line dropped; redialing while still at the desk |
| Ending | Quit, end of input or a signal arrived | Closing the registration, finishing the pending record write, releasing `run.lock`, restoring the terminal | Locking the office on the way out |

## Core Algorithms and Flows

### Worked Example

Account `u` (home `/home/u`) runs a user Broker whose alias is `hostA`; auto-join is on. The working directory `/home/u/src/repo` has no project configuration file and its `origin` is `https://github.com/org/repo`.

| Step | Event | `session.json` after | `messages.jsonl` after |
|---|---|---|---|
| 1 | `peers chat new alice` in `/home/u/src/repo` | Directory `/home/u/.peers/chat/7c9e6679-7425-40de-944b-e07fc1f90ae7/`; `name` `alice`, `default_topics` `["github.com/org/repo"]`, `topics` `[]` | absent |
| 2 | First `registration_complete` with `auto_join` true; the program joins `github.com/org/repo` | `topics` `[{github.com/org/repo, false, ""}]` | absent |
| 3 | `/join t2` | `topics` `[github.com/org/repo, t2]` | absent |
| 4 | `/leave` without a name: leaves every topic of `default_topics` | `topics` `[t2]` | absent |
| 5 | `/msg worker@hostB hello`; the send succeeds | unchanged | one line: `out`, `worker@hostB`, `hello`, `sent` |
| 6 | `worker@hostB` replies `hi`; shown, then appended, then `ACCEPTED` reported | unchanged | second line: `in`, `worker@hostB#9f8e7d6c5b4a`, `hi` |
| 7 | Ctrl-D: the registration closes and the agent is removed; `run.lock` is released | unchanged | unchanged |
| 8 | `peers chat resume alice` in `/home/u/src/other` (`origin` `https://github.com/org/other`): the two record lines are shown, then the resumption line; the registration states the same identifier, so the agent is `alice@hostA` again; after `registration_complete` the program rejoins `t2` and nothing else | unchanged | unchanged |
| 9 | `/join` without a name: joins `github.com/org/repo`, the stored default topic, not `github.com/org/other` | `topics` `[t2, github.com/org/repo]` | unchanged |

Between step 7 and step 8 the agent does not exist: a send to `alice@hostA` fails with `Not sent`, and step 8 shows nothing of it.

### Creating a Session

1. Check the name with the compliance check, then each topic named with `--topic` against the topic name rule the Broker applies (1 to 256 bytes of valid UTF-8 without control characters); the first failure ends the command before anything is stored.
2. Determine the default topic of the working directory through [adapter](design-adapter.md)'s `DefaultTopics`: the topic list by the project configuration file, then `origin`, whatever the auto-join switches say, and whether the project configuration file allows auto-join. The `git` call runs here, once, and never again for this session. When the lookup does not settle, because the `git` call timed out, `peers chat new` fails before storing anything with `cannot create chat session "<name>": git did not report the repository's origin in time; nothing was created, try again`.
3. Lock `index.lock`. Remove any leftover `.creating-*` or `.deleting-*` directory. Read the name of every session; when one equals the new name, unlock and fail.
4. Generate the identifier, create `.creating-<id>/` with `session.json` (`topics` holding the topics named with `--topic`, empty when none) and `run.lock`, `fsync` the files and the directory, take `run.lock`, and rename the directory to `<id>/` while holding it.
5. Sync the chat directory, unlock `index.lock`, and run the session as below with "first run" set.

A crash before step 4's rename leaves only a `.creating-` directory, which is never listed; a crash after it leaves a complete session that has never run.

Names are unique within one account's chat directory only. Sessions of different accounts may share a name; their agents are told apart on the Broker by [name ownership](../../glossary.md) (`REQ-human-channel-031`).

### Resolving a Name or Identifier

Under `index.lock`: when the argument equals the identifier of a session directory, that session; otherwise the session whose stored name equals it; otherwise no session. A session whose `session.json` cannot be read is still found by its identifier, so `delete` can remove it. `resume` takes the found session's `run.lock` exclusively before it unlocks `index.lock`; it fails stating that the session is running only when a program holds the lock exclusively, and waits for a `list` probe's shared hold to end. Only directory entries named as a canonical lowercase UUID are sessions; the argument is compared with those names and never used as a path.

### Running a Session

1. Read `session.json`. On resumption, show the whole message record (interactive) or write one `record` per line (line mode).
2. The store loads the stored `topics` as the agent's starting topic memory, and the program registers one agent through the SDK, stating the session's name as the name, the identifier as the stable identifier string, no inbox socket and no status, so the agent is listed as idle (`REQ-agent-messaging-073`). The Broker is the one that serves the account: the account's running user Broker, otherwise the system Broker.
3. On every `registration_complete`, the SDK rejoins the topics in its memory with their public declaration and description. On the first one of a first run, and only then, the program also joins each topic of `default_topics` that is not already joined, without a public declaration, when the Broker's `auto_join` and the project configuration file's `auto_join` both allow it. A resumed session determines and auto-joins nothing. The topics named with `--topic` are in the topic memory from the start, so the first registration joins them through this rejoining whatever the auto-join switches say, and a default topic that is also among them is joined once. Each automatic join goes through the SDK's `JoinIf`, whose condition runs under the per-agent lock that orders the topic calls, and checks that no join or leave by the person has dropped its topic: the person's join or leave drops its topics before it reaches the SDK, so an automatic join that was about to run does not add back a default topic the person left, even when the leave ran first (`REQ-topics-027`).
4. Every change of the topic memory, whether by the person's join or leave or by the SDK dropping a topic the Broker definitely refused, calls the store's `SaveTopics`, which rewrites `topics` in `session.json`, and then the program's membership hook, which updates the running state it shows. A topic the SDK drops is shown as a warning before its removal is stored (Error and Failure Semantics).
5. Read input and execute operations one at a time, in input order, while deliveries are shown as they arrive.
6. On quit, end of input, Ctrl-C or Ctrl-D, SIGINT or SIGTERM: stop reading input, cancel the operation in progress, close the registration (the Broker removes the agent), wait for the record write in progress, release `run.lock` by closing it, restore the terminal mode, and exit with 0.

When the first run ends before any registration completed, the default topic is never auto-joined; the session keeps `default_topics`, and a join without a name still reaches it.

A registration the Broker refuses with `quota_exceeded`, for example when the account already holds `broker.max_agents_per_account` agents, or with `internal` is shown with the Broker's text and retried by the SDK with its own backoff ([sdk](sdk/design-sdk.md)); one refused with `invalid_argument` or `permission_denied` is shown with the Broker's text, and the program opens the registration again after 5 seconds. An unchanged state text is not shown twice. The program never ends because of the Broker's state.

### Join and Leave Without a Name

A join or leave without a name expands, in the program, into one call per topic of `default_topics`: a join joins each of them with the given public declaration and description, a leave leaves each joined one and skips the rest. When `default_topics` is empty, the operation fails with the Broker's "no default topic" error text, `this agent has no default topic; pass a topic name`, and code `invalid_argument`, without calling the Broker (`REQ-topics-026`). The working directory of the resumed program plays no part.

### Saying That the Session Is in No Topic

The program follows the topic memory as the membership hook last reported it, starting from the stored `topics`. It writes the no-topic line (interactive) or a `no_topic` record (line mode) once per run, after the first `registration_complete` of the run and after the default-topic joins of a first run have returned, when the memory is empty; and whenever a membership change leaves the memory empty after it held a topic: right after the result of the leave that emptied it, or, when the SDK dropped the last topic on a definite refusal during restoration, when the hook reports that. While a join or leave is in flight, a notice waits for that operation's result and is written right after it, and only when the session is still in no topic then. It is not written on later registrations of the same run, nor twice for one emptying, and it is not appended to the message record. The agent is visible to no other agent until it shares a topic with it, on this Broker or on a connected one (`REQ-topics-005`); pairing does not change that (`REQ-human-channel-037`).

### Receiving a Message

The [SDK](sdk/design-sdk.md) calls the handler's `Deliver` with the sender address, the text and a time limit. The handler, serialized with every other output:

1. Writes the message to standard output (an interactive line, or a `message` record).
2. Appends an `in` record line with the time the message was shown.
3. Returns `ACCEPTED`.

The message line and its record are written under one output lock, so the file order is the screen order, and a message the handler shows after the delivery's time limit still gets its record. The outcome follows what was shown, because acceptance is what the sender's success means (`REQ-agent-messaging-066`): a write to standard output that fails before any byte is written returns `NOT_ACCEPTED`, and one that fails after part of the line was written returns `UNCERTAIN`; either failure also ends the program, since nothing can be shown any longer. A failed record append after a successful write still returns `ACCEPTED` and shows a warning line, because the person has seen the message. When standard output blocks (a line-mode reader that stops reading), the handler does not return within the time limit and the SDK reports `UNCERTAIN`, so the sender gets `Delivery unknown`.

### Sending

A send calls the agent's `Send` with the session agent, waits at most 30 seconds, and then appends an `out` record line with the result: `sent` on success, `not_sent` for a send the Broker refused or one that was never made, and `unknown` for `Delivery unknown`, which covers a timeout or a lost connection after the request was written. A context that had already ended before the request was written sends nothing and is recorded `not_sent`. Other operations wait at most 10 seconds. While the session holds no registration, a send fails with `not_registered` without calling the Broker, and is recorded as `not_sent`.

### Renaming and Deleting

Both lock `index.lock`, resolve the argument, and take the session's `run.lock` shared without waiting; a program running the session is the only exclusive holder, so when the lock is held the command fails stating that the session is running, and nothing changes.

- `rename`: check the new name for compliance and against every other session's name, then rewrite `session.json` with the new name. The identifier is unchanged, so the next run registers the same agent identity under the new name (`REQ-human-channel-017`).
- `delete`: rename `<id>/` to `.deleting-<id>/` and remove it. Once the rename is done the session is gone from listing and resolution; a crash during the removal leaves a `.deleting-` directory that the next `new` or `delete` removes (`REQ-human-channel-018`).

Both unlock `run.lock` and `index.lock` at the end.

### Listing

`list` reads every session directory without locking `index.lock`, since each `session.json` is replaced by `rename` and is always whole. A session is reported running when its `run.lock` cannot be taken shared without waiting, which happens only while a program holds it exclusively; the probe releases the lock at once. `rename` and `delete` also take the lock shared, so a concurrent probe never makes them report the session as running. Only `resume`, which must hold the lock exclusively for the session's whole run, can meet a probe's shared hold: when its exclusive attempt finds the lock held, a shared attempt tells the probe from a program, since it succeeds while only a probe holds the lock and fails while a program holds it, so a probe's hold is waited out and only a program is reported as running. A probe that holds the lock for a whole second ends the wait with an error saying another process is still listing the session and that the command can be retried. A session whose `session.json` cannot be read is reported on standard error as `cannot read chat session <id>: <error>`, or with the directory or newer-format text, and left out of the table; the command still exits 0.

### Removal by Uninstallation

Chat sessions live in the account's peers data directory, so a user-level `peers uninstall` that removes `~/.peers` (with `--purge`, or after the data prompt is answered y) removes them and their records; its confirmation names chat sessions and their message records, and an account without a user-level installation can still run it to remove its data (`REQ-broker-config-125` to `REQ-broker-config-127`). A system-level uninstallation, the only kind root runs, touches no account's home directory, so root's chat sessions and every other account's stay (`REQ-broker-config-128`); they are removed only by `peers chat delete`. Uninstallation does not look at run locks: a `peers chat` program running during the removal keeps running with its files unlinked, and what it writes afterwards is gone when it ends.

## Error and Failure Semantics

| Situation | What the person observes |
|---|---|
| No Broker serves the account, or it is unreachable | The program runs; the state shows the selection or connection text of `localclient` and retries in the background; operations needing the agent fail with `not_registered` |
| The Broker runs diagnostics only | State `Not registered` with the Broker's degraded detail; operations fail with `broker_degraded` |
| The local protocol versions differ | State `Not registered` with the `version_mismatch` text; the program reconnects when the Broker restarts |
| The Broker restarts | The registration is lost and reopened with backoff; the same identifier yields the same agent, and the stored membership is rejoined (`REQ-topics-034`) |
| A topic join is refused definitely during restoration | The topic leaves the memory and `session.json`, and a warning line shows the refusal with the Broker's text first: `chat session "<name>" left topic <t> because the Broker refused to rejoin it: <explanation> (code: <code name>)`, where `<t>` is the topic name quoted as Go's `%q` quotes it |
| A default topic join on the first registration of a first run fails | A warning line with the error as a failed join shows it, `Join failed: <explanation> (code: <code name>)`; the program continues |
| A topic join meets `quota_exceeded` during restoration | The topic stays in the memory and in `session.json`, and the SDK retries it |
| The message record cannot be appended | A warning line with `cannot append to the message record of chat session "<name>": <error>`; the program continues |
| `session.json` cannot be rewritten after a membership change | A warning line naming the file with `cannot store the topics of chat session "<name>" in <path>: <error>`; the membership on the Broker is unaffected, and the next successful rewrite stores the current memory |
| Standard output fails | The delivery in progress is reported per Receiving a Message, and the program ends with code 1; this includes a failed write of a warning line, after which a delivery whose message was already written is still `ACCEPTED` |
| A session file of a newer format | The command fails naming the session; nothing is changed |

In line mode each warning line is one `warning` record (Line Mode).

Resending a `send` after `Delivery unknown` may deliver twice, as for any agent. Creating, renaming and deleting are not retried by `chat`; each either completes or leaves the session as it was, except a `delete` whose removal fails after the rename, which reports the failure and leaves a `.deleting-` directory for the next `new` or `delete`.

## Concurrency and Transaction Boundaries

- One process per session: `run.lock` is locked with `flock` (not waiting) by the running program exclusively for its whole run, and shared by `rename`, `delete` and the `list` probe while they act. The lock belongs to the open file and is released when the process exits, however it exits, so a killed program never leaves a session marked running.
- One account's commands are serialized only where names are involved: `index.lock` is locked (exclusive, waiting) while `new` checks the name and creates the directory, while `resume`, `rename` and `delete` resolve the argument, and while `rename` and `delete` act. It is never held while a session runs, so many sessions of one account run at once, each its own agent; together they count against the account's agent limit, `broker.max_agents_per_account`.
- Lock order is `index.lock` before `run.lock`, everywhere, and `resume` takes `run.lock` before releasing `index.lock`. A `delete` therefore either finds the session running and fails, or completes before a concurrent `resume` resolves the argument, which then finds no session.
- Within the running program, the session's files have one writer: output and record appends go through one serialized writer held by the engine, so an arriving message never interleaves with a result or another message, the order of `messages.jsonl` matches the order of the screen, and `session.json` rewrites are serialized. Deliveries are dispatched one at a time by the SDK and wait on that writer; input operations run one at a time. A delivered message is shown and its record appended (with a warning line when the append fails) under that lock; the delivery is then reported `ACCEPTED` after the handler returns.
- The design relies on `flock` semantics on the filesystem holding the home directory; on a network filesystem that does not provide them, two programs could run one session at once.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| `peers chat` command tree and help group | Implemented | `cmd/peers/chat_cmd.go` (`newChatCommand`), `cmd/peers/wire.go` (`realDeps`), `internal/chat/cli/entry.go` (`New`, `Resume`) |
| Session store: layout, permissions check, session file and atomic rewrite | Implemented | `internal/chat/dir.go` (`checkDir`, `prepareChatDir`), `internal/chat/session.go` (`writeSessionFile`, `readSessionFile`) |
| `index.lock` and `run.lock` | Implemented | `internal/chat/lock.go` (`lockIndex`, `tryLockRun`, `trySharedRun`) |
| Creating, resolving, renaming, deleting and listing sessions | Implemented | `internal/chat/store.go` (`Store`), `internal/chat/manage.go` (`List`, `Rename`, `Delete`), `internal/chat/cli/entry.go` (`New`, `Resume`) |
| Running a session as one agent through the SDK | Implemented | `internal/chat/engine.go` (`Engine.Start`, `Engine.Deliver`, `Engine.onComplete`, `Engine.onMembership`, `Engine.onDropped`, `Engine.reopen`) and `internal/chat/operations.go` (`Engine.runOperation`) |
| Default topic at creation, membership storage and restoration | Implemented | `internal/chat/cli/entry.go` (`New`), `internal/chat/store.go` (`Store.Create`), `cmd/peers/chat_cmd.go` (`newChatNewCommand`), `internal/chat/engine.go` (`Engine.onComplete`, `Engine.onMembership`), `internal/chat/sessionstore.go` (`sessionStore.SaveTopics`), `internal/chat/running.go` (`Running.SaveTopics`) |
| No-topic notice | Implemented | `internal/chat/engine.go` (`Engine.membershipChanged`, `Engine.checkFirstRegistrationNoTopic`, `Engine.flushNoTopicLocked`, `Engine.writeNoTopic`), `internal/chat/terminal/interactive.go` (`interactive.NoTopic`), `internal/chat/linemode/linemode.go` (`lineMode.NoTopic`) |
| Message record | Implemented | `internal/chat/record.go` (`appendRecord`, `readRecords`), `internal/chat/running.go` (`Running.Append`, `Running.Records`), `internal/chat/engine.go` (`Engine.Deliver`, `Engine.Do`) |
| Interactive interface | Implemented | `internal/chat/terminal/interactive.go` (`interactive`, `editor`), `internal/chat/terminal/escape.go` (`escapeText`) |
| Line mode | Implemented | `internal/chat/linemode/linemode.go` (`New`, `lineMode.Started`, `lineMode.Replay`, `lineMode.State`, `lineMode.Message`, `lineMode.Result`, `lineMode.Warning`, `lineMode.Serve`) |
| Registration through the SDK | Implemented | `internal/chat/engine.go` (`Engine.openRegistration`), `internal/chat/sessionstore.go` (`sessionStore.LoadTopics`, `sessionStore.SaveTopics`) |
| Session files as the Store for the topic memory | Implemented | `internal/chat/sessionstore.go` (`sessionStore`), `internal/chat/running.go` (`Running.SaveTopics`) |
| `peers chat list --json` | Implemented | `internal/chat/manage.go` (`ListSessions`), `cmd/peers/chat_cmd.go` (`runChatList`, `writeChatListJSON`), `cmd/peers/wire.go` (`realDeps`) |
| File-transfer commands and notices | Implemented | `internal/chat/engine.go` (`Engine.HandleFile`), `internal/chat/operations.go` (`Engine.sendFile`, `Engine.acceptFile`, `Engine.declineFile`, `Engine.cancelTransfer`, `Engine.listTransfers`), `internal/chat/terminal/interactive.go` (`fileLines`), `internal/chat/linemode/linemode.go` (`lineTransfers`) |
