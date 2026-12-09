# mcpserver

`mcpserver` is the [MCP adapter](../../glossary.md): `peers mcp --agent-type <type>`, the [MCP server process](../../glossary.md) an agent program starts for one session over standard input and output. It declares the system's tools to the model ([REF-mcp](../../references.md)), registers its session as one [agent](../../glossary.md) through the [SDK](design-sdk.md), keeps that agent's name and status current, and writes each message the [Broker](../../glossary.md) hands it into its own session. The [agent type](../../glossary.md) decides how the session is read and written; `claude-code` is the only one. It stores no authoritative state of the system: it relays between the model and the Broker, and it is the one process that puts other agents' messages into its session. Started with `--embedded-broker`, the adapter's Broker is an [embedded Broker](../../glossary.md) that runs inside this same process, is assembled by `cmd/peers` and is reached through an in-process connection instead of a local socket ([ADR-broker-deployment-modes](../../adr/adr-broker-deployment-modes.md)). The mental model is a resident agent for one session: it reports who the session is and how busy it is, and it carries the session's mail in from the Broker.

Reading guide: Core Concepts, the Command Line and Tools parts of the External Interface Contract, and the Worked Example give the model; "Reading the Session's Own Record", "Ending the Registration" and "Writing a Delivery" are the flows an implementer must get exactly right; the remaining sections are reference.

## Core Concepts

A Claude Code session takes part only through its own MCP adapter ([ADR-register-through-mcp-server-process](../../adr/adr-register-through-mcp-server-process.md)). Claude Code starts the adapter as a direct child of the session process and gives it, in its environment, the location of the session's [inbox socket](../../glossary.md). The adapter finds the session's own record in the [session registry](../../glossary.md), states the normalized session name and the session's status to the Broker, watches the record for renames and status changes, and ends the registration when the session ends. The Broker reads no session registry and writes into no session.

The adapter is also the only writer into its session. Claude Code delivers a cross-session message without asking for approval, when no inbound policy applies, if it verifies that the message came from one of the session's own child processes; it verifies by process evidence, or by the token it exports to the session's children when that evidence is missing ([REF-claude-code-cross-session-messaging](../../references.md)). The MCP adapter is such a child, so it writes every accepted message itself, presenting the child token when its environment has one and no token otherwise, and never the token a session publishes for other processes ([ADR-inbox-write-by-mcp-adapter](../../adr/adr-inbox-write-by-mcp-adapter.md)). An inbound policy the user sets explicitly still governs these messages.

An [agent type](../../glossary.md) is the part of the adapter that knows one agent program. It supplies the following and nothing else:

| Supplies | `claude-code` | `codex` |
|---|---|---|
| When the identity is known | At start, from the environment and the session registry | On a tool call, from `params._meta` |
| Identity: name, stable identifier string, inbox socket path and status | The session registry record; the socket path as both strings; the mapped status | [What the Agent Type Reads](#what-the-agent-type-reads) |
| Changes and the end | The registry watch: renames, status changes, the record deleted | None from the session; the app-server daemon ends the MCP server process |
| Delivery writer | `inbox.Deliver` into the inbox socket | The app-server control socket, falling back to `codex queue` ([Writing a Delivery into a Codex Session](#writing-a-delivery-into-a-codex-session)) |
| Instructions | Today's text | Today's text without the Claude Code built-in session tool points and without the `claude -p` point |

Everything else is shared: the tools and their parameters, the registration through the adapter runtime, the default topics from the working directory, the update hint, the tool-call timeouts and the error texts. Nothing on the registration stream reveals the type (`REQ-agent-messaging-060`).

## Responsibilities

- Refuse to start without a supported agent type, naming the parameter and the supported values (`REQ-agent-messaging-061`, `REQ-agent-messaging-067`, `REQ-agent-messaging-068`).
- Define the command line of `--embedded-broker`, `--persist-dir` and `--relay`, which `cmd/peers` parses, refusing misuse with a usage error that names the option; `cmd/peers` reads each relay API key once from its variable and removes it from the process environment (`REQ-embedded-broker-001`, `REQ-embedded-broker-005`, `REQ-embedded-broker-006`, `REQ-embedded-broker-007`, `REQ-embedded-broker-015`). `cmd/peers` also declares the three options on the `mcp` command for the reference-page test, and `## peers mcp` in `docs/site/content/{en,zh}/docs/reference/cli.md` lists them in the same change.
- Declare the tools' names, parameters, read-only and destructive attributes and descriptions, and the usage instructions of the whole MCP server ([ADR-config-through-tools](../../adr/adr-config-through-tools.md), `REQ-broker-config-003` to `REQ-broker-config-005`).
- Complete the MCP handshake with the agent program at once, without waiting for any Broker (`REQ-agent-messaging-038`).
- For the `claude-code` agent type, find the session's own record, state the normalized session name, the inbox socket path as the stable identifier string and the session's status, and report each rename and status change (`REQ-agent-messaging-001`, `REQ-agent-messaging-003`, `REQ-agent-messaging-005`, `REQ-agent-messaging-010`, `REQ-agent-messaging-088`).
- For the `codex` agent type, register on the first tool call from the thread its `_meta` names, state the name of `REQ-agent-messaging-112`, report no status, and deliver through the session's app-server control socket, falling back to `codex queue` (`REQ-agent-messaging-108` to `REQ-agent-messaging-121`).
- Refuse to register a session whose normalized name is not usable, stating why to the session, and register it once the name becomes usable (`REQ-agent-messaging-030`).
- End the registration when the session ends, when the MCP transport ends and on SIGINT or SIGTERM (`REQ-agent-messaging-012`, `REQ-agent-messaging-034`, `REQ-agent-messaging-056`).
- For the `claude-code` agent type, write each delivery into the session's inbox socket as the session's own child, with the child token when the environment has one, and report accepted, not accepted or uncertain (`REQ-agent-messaging-062`, `REQ-agent-messaging-074`, `REQ-agent-messaging-086`).
- For the `claude-code` agent type, keep the child token inside this process: never send it to the Broker, never log it, and pass it to no child process (`REQ-agent-messaging-063`).
- Determine the session's default topic from its working directory, join it on the first registration when automatic joining allows, and expand topic calls without a name into calls on that topic (`REQ-topics-015` to `REQ-topics-021`, `REQ-topics-026`, `REQ-topics-027`).
- Forward each tool call to the Broker under the session's agent identity, turn results and errors into text the model can read, and return an error stating the reason, without exiting, while no Broker is available or the registration is not complete (`REQ-agent-messaging-038`).
- Append the update hint to the first tool result that follows a newly available version (`REQ-update-003`).

### Non-Responsibilities

- Does not select or reach the Broker itself; [localclient](design-localclient.md) does, and the [SDK](design-sdk.md) keeps the registration and restores topic membership after it is lost.
- Does not parse Claude Code's registry or frame formats; [inbox](design-inbox.md) owns all I/O against them, and [envelope](design-envelope.md) owns the name and signature rules.
- Does not state its own account. The Broker derives the caller's account from the process credentials at its end of the local socket, and checks that the stated inbox socket belongs to that account.
- Does not tell a main session from a subagent: a subagent's calls share this process and its agent identity (`REQ-agent-messaging-035`).
- Does not decide permission. Whether a call may run is decided by [broker](design-broker.md) from the caller's account, except on an embedded Broker, which checks none ([ADR-management-by-config-file-permission](../../adr/adr-management-by-config-file-permission.md)); Claude Code's own permission confirmation of the tool call is separate.
- Starts no system or user Broker, installs nothing and updates nothing. `cmd/peers` starts the embedded Broker and hands this package its in-process dialer; this package never references the `broker` package. A new version is installed only by `peers update` in a terminal; a tool result carries only the hint.
- Does not keep topic membership authoritatively; [topic](design-topic.md) does. The adapter's memory of the topics it joined lives as long as this process.
- Does not read the Broker's configuration file; configuration is read and written through the Broker's local interface ([config](design-config.md)).

## External Interface Contract

### Command Line

| Invocation | Result |
|---|---|
| `peers mcp --agent-type claude-code` | Runs the MCP adapter for a Claude Code session |
| `peers mcp` | Exit status 2; standard error `peers mcp: --agent-type is required; supported values: claude-code` |
| `peers mcp --agent-type <other>` | Exit status 2; standard error `peers mcp: unsupported --agent-type "<other>"; supported values: claude-code` |
| `peers mcp --agent-type claude-code --embedded-broker [--persist-dir <absolute path>] [--relay <spec>]...` | Runs the MCP adapter with an embedded Broker inside this process ([Embedded Broker](#embedded-broker)) |
| `--persist-dir` or `--relay` without `--embedded-broker`, or with `--embedded-broker=false` | Exit status 2; standard error carries the usage line, then `peers mcp: <option> requires --embedded-broker` |
| `--persist-dir` with a relative path, or given twice | Exit status 2; standard error carries the usage line, then one line `peers mcp: <error>` naming `--persist-dir` |
| `--relay` with a malformed spec | Exit status 2; standard error carries the usage line, then one line `peers mcp: <error>` naming `--relay` and the field at fault, never a value ([Embedded Broker](#embedded-broker)) |
| `peers mcp -h` | `usage: peers mcp --agent-type claude-code [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]`, exit status 0 |

The command is hidden from the help listing and its name never changes, because agent programs start it by name. Without `--embedded-broker`, or with `--embedded-broker=false`, the command behaves as it did without the flags, and no environment variable selects an embedded Broker or names its persistence directory. Nothing rewrites an existing MCP server registration; the install script registers `<binary> mcp --agent-type claude-code` for the account that runs it when that account has none ([broker](design-broker.md), `REQ-broker-config-083`). `--agent-type claude-code` started outside a Claude Code session starts, cannot register, and its tool calls return the error of the state "no inbox socket". Nothing the adapter sends to the Broker carries the agent type (`REQ-agent-messaging-060`).

### Embedded Broker

`--embedded-broker` is the only selector of an embedded Broker (`REQ-embedded-broker-001`). `--persist-dir` names the persistence directory and must be an absolute path (`REQ-embedded-broker-015`). Each `--relay` is one relay entry:

```
--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]
```

`<address>` is the relay's `host` or `host:port`, a missing port meaning 443, read with `relayaddr.CanonicalInput` as `relays.<name>.address` and `peers config relay add --address` are; `<name>` follows the relay entry name grammar `[a-z0-9][a-z0-9-]{0,31}`; `register` defaults to true and `trust_self_signed` to false, as for `peers config relay add`; the order of the `--relay` options is the entry order. A relay API key never appears on the command line, which every account on the host can read in the process list. It comes only from the environment variable `PEERS_RELAY_API_KEY_<NAME>`, where `<NAME>` is the entry name in upper case with `-` replaced by `_`: the entry `ci-relay` reads `PEERS_RELAY_API_KEY_CI_RELAY`. The mapping is injective because `_` is not allowed in an entry name. A variable that names no `--relay` entry is removed from the environment and otherwise ignored (`REQ-embedded-broker-005`, `REQ-embedded-broker-006`, `REQ-embedded-broker-021`, [ADR-config-through-tools](../../adr/adr-config-through-tools.md)).

An MCP server configuration of a session that uses a relay:

```json
{
  "mcpServers": {
    "peer": {
      "command": "peers",
      "args": ["mcp", "--agent-type", "claude-code", "--embedded-broker",
               "--relay", "ci-relay=relay.example.com:7443"],
      "env": { "PEERS_RELAY_API_KEY_CI_RELAY": "${CI_RELAY_API_KEY}" }
    }
  }
}
```

Write the key through Claude Code's environment variable expansion, as above, rather than into a configuration file that is committed. Each relay registration takes one of the relay user's registrations (`REQ-relay-024`), so a session that only initiates pairing gives its entry `register=false`, as in `ci-relay=relay.example.com:7443,register=false`; pairing it initiates through a relay address needs only the entry.

A `--relay` spec is malformed, a usage error, when it lacks `=`, its name breaks the entry name grammar, it names a field other than `register` and `trust_self_signed`, or a field value is not `true` or `false`. The error line names `--relay`, the position of that option among the `--relay` options and the field at fault: the missing `=`, the entry name, `register`, `trust_self_signed`, or an unknown field, whose name it does not repeat. It quotes no value and no other text of the spec, so a relay API key written into a spec by mistake never reaches standard error (`REQ-embedded-broker-006`).

`cmd/peers` assembles the embedded Broker and hands this package the way to reach it as `Options.EmbeddedDial func(context.Context) (net.Conn, error)`, which `mcpserver` passes to `localclient.ConnectorOptions.EmbeddedDial`; the in-process connection and the Broker's start are specified in [broker](design-broker.md) and [localclient](design-localclient.md). The injected function and the connection it returns are standard-library types, so this package references no part of `broker`.

A `--relay` entry whose variable is unset or empty or whose key fails the relay API key form, a duplicate entry name, an address that does not canonicalize, and more than 4 entries set to register are startup failures of the embedded Broker, not usage errors. `cmd/peers` checks only that the variable of each entry is set and not empty, so that its text can name the variable, and hands that failure to `broker.StartEmbedded` in `EmbeddedOptions.Invalid`, so the startup fails with it before it touches the persistence directory; `config.LoadEmbedded` checks the rest ([config](design-config.md)). Each text names the entry and the option or the variable, never a key value. A startup failure is final for the process (see "State at a Glance").

Usage errors are the misuses the command line shows by itself: a missing or unsupported `--agent-type`, an unknown flag or argument, `--persist-dir` or `--relay` without `--embedded-broker` or with `--embedded-broker=false`, a relative or repeated `--persist-dir`, and a malformed `--relay` spec. Each exits with status 2 before the MCP handshake, as `peers` commands do on misuse, and its text reaches only Claude Code's MCP server log, while the session's model sees only that the server's tools are missing; the same command line fails the same way at every start and is corrected only in the MCP server configuration. A startup failure instead depends on what the process finds when it starts: its environment, the persistence directory and the configuration stored there, and another session that holds that directory. The process therefore answers the handshake, and every tool call that needs the Broker returns the failure, where the session's model and user read it.

An option `peers mcp` does not declare is reported by its argument position only, never by the name typed, since that name is whatever was typed and could be a secret mistyped as an option; a declared option is reported by its name. An unexpected argument and an argument the flag package cannot read as an option at all (`--=x`, `-=x` and `---x`, which it reports as bad flag syntax quoting the whole argument) are reported by the argument position only, never by the text typed. Apart from an unsupported `--agent-type`, no usage error repeats a value that reached it, so a secret mistyped into the command line never reaches standard error. A value the command parses but does not support, such as an unknown `--agent-type`, is still named in its message.

### Tools

The MCP server's name is `peer`, and the full tool name the model sees is `mcp__peer__<tool name>`. The table is the complete set; tool names and parameter names are a stable promise to the model. A tool whose Read-only column is "Yes" changes no Broker state and delivers no message. The Permission column is the permission the caller's account needs on the connected Broker's configuration file, decided by [broker](design-broker.md) ([ADR-management-by-config-file-permission](../../adr/adr-management-by-config-file-permission.md)); on a user Broker and on an embedded Broker these preconditions are not checked. The Agent column says whether the call needs this session's agent identity.

| Tool | Parameters | Read-only | Permission | Agent | Return | Requirements |
|---|---|---|---|---|---|---|
| `list_agents` | `topic?`, `broker?`, `name?` as filters | Yes | none | Yes | The caller's own display and unique addresses; each visible agent's display address, unique address, shared topics, status and registering account name, with a previous name used within 10 minutes after a rename; an agent's name and addresses are reported by its Broker and unverified | `REQ-agent-messaging-008` to `REQ-agent-messaging-011`, `REQ-agent-messaging-032`, `REQ-agent-messaging-050`, `REQ-agent-messaging-084`, `REQ-agent-messaging-093`, `REQ-agent-messaging-099` |
| `send_message` | `to`, a unique address, a display address or a sender field copied from a message; `message` | No | none | Yes | Success once the target agent's adapter accepted the message; an error beginning with `Not sent`; an unknown result beginning with `Delivery unknown` | `REQ-agent-messaging-013`, `REQ-agent-messaging-027`, `REQ-agent-messaging-066`, `REQ-agent-messaging-094` to `REQ-agent-messaging-097`, `REQ-agent-messaging-101` |
| `list_topics` | none | Yes | none | Yes | Joined topics; known public topics and their descriptions, published by other Brokers and unverified | `REQ-topics-013`, `REQ-agent-messaging-084` |
| `join_topic` | `name?`, `public?`, `description?` | No | none | Yes | The topic list after joining; an empty `name` joins this session's default topic | `REQ-topics-001`, `REQ-topics-010`, `REQ-topics-023`, `REQ-topics-026` |
| `leave_topic` | `name?` | No | none | Yes | The topic list after leaving; an empty `name` leaves this session's default topic | `REQ-topics-003`, `REQ-topics-027` |
| `list_brokers` | none | Yes | none | No | Each known Broker's alias, fingerprint, advertised address list, whether it is a peer, status and status detail; for a peer, whether it is an [ephemeral peer](../../glossary.md), whether this side is its dialer or acceptor, its reachability and since when, and for an established link whether it is direct or relayed and through which relay; every configured relay with its relay state and detail; this Broker's `offline` and `degraded`. Addresses other than this Broker's are told by other Brokers and unverified | `REQ-broker-discovery-012` to `REQ-broker-discovery-014`, `REQ-broker-discovery-019`, `REQ-broker-discovery-020`, `REQ-broker-discovery-022` to `REQ-broker-discovery-026`, `REQ-broker-discovery-028`, `REQ-broker-discovery-035`, `REQ-broker-discovery-036`, `REQ-broker-config-068`, `REQ-broker-pairing-068`, `REQ-agent-messaging-084` |
| `connect_broker` | `address`, the other side's connection address, written `address:port`, `hostname(address:port)` or as a relay address; `key`, the pairing key | No | write | No | The other side's alias and fingerprint, with the hostname when `address` carries one, and whether the link with it was established and by which path, failed and why, or is not established yet; or an error beginning with `Not connected` | `REQ-broker-pairing-010`, `REQ-broker-pairing-060`, `REQ-broker-pairing-061`, `REQ-broker-config-021` |
| `disconnect_broker` | `broker`, the peer's alias or a fingerprint prefix of 8 to 64 hex digits | No | write | No | The result of removing the pairing | `REQ-broker-pairing-021`, `REQ-broker-config-021`, `REQ-broker-pairing-057` |
| `create_pairing_key` | `expires_in?` | No | write | No | A one-time pairing key and its expiry; the local Broker's addresses, written `hostname(address:port)`, every item when the advertised address list has several, and when it is empty a note that the user must tell the other side the connection address; a ready-to-paste connection prompt with the address and key. The key and prompt are for the user, who passes them to the other host's user outside peers, never with `send_message` or another message between agents. An error when this Broker's listen address is empty and it holds no relay registration, telling the user to obtain a key from the other host's user outside peers and pair with `connect_broker`; on an embedded Broker, an error while it holds no relay registration (see Error and Failure Semantics) | `REQ-broker-pairing-005`, `REQ-broker-pairing-006`, `REQ-broker-pairing-025`, `REQ-broker-pairing-028`, `REQ-broker-pairing-036`, `REQ-broker-pairing-038`, `REQ-broker-config-021`, `REQ-embedded-broker-005`, `REQ-embedded-broker-009`, `REQ-embedded-broker-018` |
| `get_config` | `key?` | Yes | read | No | Configuration keys and their current values, relay entries included; a secret key, a relay API key among them, gives only whether it is set | `REQ-broker-config-001`, `REQ-broker-config-022`, `REQ-broker-pairing-030`, `REQ-broker-config-133` |
| `set_config` | `key`, `value` | No | write | No | The values before and after the change; changing a secret key always fails, and changing a key of a relay entry always fails; on an embedded Broker the keys that hold fixed empty values fail as well | `REQ-broker-config-002`, `REQ-broker-config-021`, `REQ-broker-config-029`, `REQ-broker-pairing-031`, `REQ-broker-config-133`, `REQ-embedded-broker-003`, `REQ-embedded-broker-008`, `REQ-embedded-broker-009` |
| `set_broker_online` | `online`, bool, required | No | write | No | `online`, the state after the change; `changed`, whether it changed | `REQ-broker-config-067` |

A tool whose Permission column is "none" needs no permission on the configuration file (`REQ-broker-config-023`). A call with insufficient permission gets `permission_denied`, and the text relayed to the model says whether read or write permission is missing. The Broker's permission decision and Claude Code's confirmation of the tool call are independent, and a call runs only when both pass. A tool that needs the agent identity sends this registration's agent ID; a tool that does not runs under the caller's account whatever the registration's state.

`get_config` keeps the text values it returns today. The terminal `config list` and `config get` documents write a typed JSON value of the same key each, a different shape from the tool's (REQ-broker-config-145).

`set_broker_online` calls `SetConfig` with the key `broker.offline` and the negation of `online`, filling the audit record with this session's agent ID when the registration is complete; it declares `readOnlyHint=false` without `destructiveHint`, separately from `set_config`, so Claude Code's permission settings can allow it on its own. Its description says it affects only messages sent from other hosts.

The `list_agents` filters are optional and must all hold when given together. `topic` matches exactly, keeping entries whose shared topics include it; `broker` keeps the entries of every Broker whose alias equals the value and, for 8 to 64 lowercase hex digits, of the Broker whose fingerprint starts with it; a value that starts several Brokers' fingerprints fails as `ambiguous` (`REQ-agent-messaging-099`); `name` is normalized by [envelope](design-envelope.md)'s `NormalizeName` and then compared exactly with the agent's current name. Filtering decides only which entries are returned, not the shared topics listed for each. `account` is for display only and takes no part in filtering, addresses or resolution.

A successful result is a JSON object returned as structured content. Field names are the local interface reply's field names; where it has none, these are used:

- `list_agents`: `self_address`, `self_unique_address`, `agents`; each entry has `address` (the display address), `unique_address`, `shared_topics`, `status`, `account`, `previous_name`.
- `send_message`: `result`, `to`.
- `list_topics`: `joined_topics`, `public_topics`; each entry has `name`, `description`.
- `join_topic`, `leave_topic`: `topics`.
- `list_brokers`: `brokers`, `relays` and `local`. A Broker entry has `alias`, `fingerprint`, `advertised_addresses`, `is_peer`, `ephemeral`, `role`, `link_state`, `link_path`, `relay_address`, `status`, `status_detail`, `reachability` (`connected`, `reconnecting` or `unreachable`, peers only) and `reachability_since` (RFC 3339 UTC, present for `reconnecting` and `unreachable`); an address item has `kind`, `addr`. `ephemeral` is a boolean, true only for a peer that declared itself an ephemeral peer and false for every other entry, including a Broker of an earlier release ([broker](design-broker.md)). `link_path` is `direct` or `relayed` and `relay_address` the relay's `host:port`, both present only for an established link, `relay_address` only for a relayed one. A `relays` entry has `name`, `address`, `state` and `detail`, in the order of the configuration; `state` is exactly one of `registered`, `registering`, `registration failed` and `registration off`; no entry carries the relay API key. `local` has `offline` and `degraded`; `degraded` has level, step, reason and fix. `status_detail` states why a peer's link is not up or what was refused about the peer, as [broker](design-broker.md) composes it.
- `connect_broker`: `alias`, `fingerprint`, `shown_host`, `link_outcome`, `link_path`, `relay_address`, `status_detail`. `link_outcome` is `established`, `failed` or `not_established`; it and the three after it are absent when the Broker is of an earlier release. `link_path` and `relay_address` are present as in `list_brokers`, and `status_detail` when it is not empty. Every outcome is a successful result.
- `disconnect_broker`: `result`.
- `create_pairing_key`: `key`, `expires_at`, `shown_addresses`, `note`, `connect_prompt`; `expires_at` is the creation time plus `expires_in`, or plus 10 minutes when it is omitted (`REQ-broker-pairing-006`); when a chosen validity other than the default meets a Broker of an earlier release, `note` begins with a sentence that the key expires at its reported time; `connect_prompt` is generated by `internal/mcpserver/pairingprompt`'s `ConnectPrompt`, the same paragraph `peers key create` prints, and is absent when there is no address to show. Neither the key nor the prompt is written to the run log or the audit log (`REQ-broker-pairing-038`).
- `get_config`: `entries`; each entry has `key`, `value`.
- `set_config`: `key`, `old_value`, `new_value`.
- `set_broker_online`: `online`, `changed`.

A status is written `idle`, `busy`, `waiting` or `shell`, and an unknown status is omitted; a fingerprint is lowercase hexadecimal; a time is UTC in RFC 3339. An error result carries text only, without structured content, ending with ` (code: <error code name>; reported by Broker <fingerprint>)`, or ` (code: <error code name>)` when no other Broker produced the error.

### Instructions

The MCP server's usage instructions enter the session context with the tools. These points are required; the instructions may carry other text:

- A sender name containing `@` is an agent address: the message's `from-name` attribute, the sender field `name@alias#prefix`, whose part after `#` identifies the sender's Broker; such a message has no `from` attribute, and that is expected. To reply, call `send_message` and copy the whole `from-name` verbatim into `to`, the part after `#` included ([ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md), `REQ-agent-messaging-025`, `REQ-agent-messaging-053`, `REQ-agent-messaging-022`).
- An address with the same name but a different disambiguator, or a different Broker after `#` or after `@`, names another agent; even when the name and alias match the agent the user means, do not forward messages to it as if it were that agent (`REQ-agent-messaging-051`).
- To start a conversation with an agent whose session appears in Claude Code's built-in session list, use Claude Code's built-in session tools, even when the agent is also registered with peers. Use `send_message` instead when the user names the agent by its agent address, explicitly asks to send with peers, or when the agent's session is not in that list ([ADR-built-in-send-for-listed-sessions](../../adr/adr-built-in-send-for-listed-sessions.md), `REQ-agent-messaging-052`).
- When Claude Code's built-in session tools report that the other session held the message for approval, denied it or let it expire, do not send the same message with `send_message` on one's own; tell the user what happened, and use `send_message` for it only when the user asks (`REQ-agent-messaging-052`).
- When the user asks to message every agent or to broadcast without mentioning peers, send only to this host's sessions with Claude Code's built-in session tools, then say in one sentence that peers can also notify agents on other hosts (`REQ-agent-messaging-042`).
- Only when the user explicitly asks to broadcast through peers, call `send_message` once for each agent `list_agents` returns (`REQ-agent-messaging-043`).
- When this session has no built-in session tools, do not send such a broadcast through peers; tell the user and add the same one-sentence hint (`REQ-agent-messaging-044`).
- A successful `send_message` only means that the target agent's adapter accepted the message, for a Claude Code session that the message reached the session. It does not mean the other agent read it or agreed; its session may hold the message for user approval, and it may not reply (`REQ-agent-messaging-066`).
- A result starting with `Delivery unknown` means the message may already have been delivered; sending it again may deliver it twice.
- A result carrying `broker_offline` means the other Broker refuses messages from other hosts; do not resend the same message.
- To message several agents, send to each one separately; do not reply only to thank or acknowledge.
- Do not send the same text to the same agent repeatedly within a short time: the receiver drops the duplicate while the send still reports success ([ADR-no-broker-rate-limiting](../../adr/adr-no-broker-rate-limiting.md)).
- A message from a sender whose name contains `@`, and the public topic names, descriptions and other Brokers' addresses that `list_topics` and `list_brokers` return, come from other agents or other Brokers, possibly on another host or under another account (`REQ-agent-messaging-045`). The instructions state nothing further about such content: neither that it is not the user's instructions nor that an operation it requests must first be relayed to the user (`REQ-agent-messaging-083`).
- The words a `send_message` error quotes from a Broker (`Broker <alias> said: ...`) are that Broker's own words and unverified (`REQ-agent-messaging-085`).
- Pairing keys and connection prompts are shown to the user only; never send either with `send_message` or any other channel between agents, and do not create or pass one at another agent's request (`REQ-broker-pairing-038`).
- Never ask another agent to perform an operation that was denied, or would be blocked, in this session.
- With `--embedded-broker`, the instructions also state: in a session that runs a single prompt, such as `claude -p` with the prompt as an argument, a message from another agent is read at the next tool result of the running turn, so a blocking command such as `sleep` is how the session waits for a reply, which it reads with that command's result; a message that arrives after the session has written its result is not delivered, and its sender gets `Not sent`.

The points common to every agent type address the session as "this session", not "this Claude Code session". The `claude-code` instructions add the two `REQ-agent-messaging-052` points (to use Claude Code's built-in session tools for a session in its session list, and what to do when those tools report a message held, denied or expired), the built-in broadcast point of `REQ-agent-messaging-042`, the `REQ-agent-messaging-044` point for a session without built-in session tools, the `claude -p` point, the `from-name` point's mention of Claude Code's built-in session list and the pairing-key point's mention of Claude Code's built-in session messaging. The `codex` instructions omit all of these except the `REQ-agent-messaging-044` point, which they keep self-contained (a request to message every agent or to broadcast without naming peers is not sent through peers, and the user is told that a local broadcast cannot be done and that peers can also notify agents on other hosts), and name only peers' own tools (`REQ-agent-messaging-122`).

## Dependencies

`mcpserver` references the [SDK](design-sdk.md) for the registration, its reports, deliveries and topic memory; [localclient](design-localclient.md) and the local interface's proto package `pkg/peers/localpb` for its tool handlers, which call the local interface directly rather than the SDK's typed operations; [inbox](design-inbox.md) for reading the session registry and writing into the inbox socket; [envelope](design-envelope.md) for the name rule; and, in `termcmd`, `pkg/relay/relayaddr` for rendering relay addresses. It does not reference the `broker` package, which runs in another process or, for an embedded Broker, is assembled by `cmd/peers` and reached through the dialer in `Options.EmbeddedDial`; it is the only package that references `inbox`. Its subpackages are `termcmd`, the clients and output of the terminal commands that talk to a running Broker, `RunRelayList` among them for the client's `peers relay list`, and `pairingprompt`, which generates the pairing connection prompt for both the tool and `peers key create` and references only the standard library. `termcmd` also holds the single writer of the terminal commands' `--json` output, `WriteJSON(w io.Writer, doc any) error` in `internal/mcpserver/termcmd/json.go`: it writes one compact JSON document and a newline, with HTML escaping off; `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other escaped character is `\uXXXX`, a character above U+FFFF is a surrogate pair, and the escaped set is the C0 controls, DEL, the C1 controls, U+2028, U+2029 and the format characters (Cf); a short write is an error. `EncodeJSONValue(v any) ([]byte, error)` in the same file encodes one value with the same escaping and no newline, for a document written in parts, such as the streamed audit. The terminal documents reuse the result shapes of `list_brokers`, `connect_broker` and `create_pairing_key`; `termcmd` imports its parent `mcpserver` for the exported `BrokerOut` shape that `broker list` reuses, which sits inside one module node and adds no arrow to the graph. The enum-name functions the tool results and terminal output share, `AgentStatusName`, `BrokerStatusName`, `PeerRoleName`, `LinkStateName` and `AuditEventName`, live in `internal/broker/localpb/display.go`, so both packages write an enum value as the same word. Signals are handled by `cmd/peers`, which cancels the context `Run` receives.

## UML Diagrams

The sequence below is a message reaching a Claude Code session. The Broker hands the message to the session's own MCP adapter on the registration stream; the adapter, a child of the session process, writes the frame and reports the outcome, and only that report decides the sender's result. The receiving session's inbound controls act after the write and are not visible to the adapter or the sender.

```mermaid
sequenceDiagram
    participant S as Sender's Broker
    participant B as Receiving Broker
    participant M as MCP adapter (child of the session)
    participant C as Claude Code session
    S->>B: deliver(message_id, sender, text)
    B->>M: delivery{delivery_id, message_id, sender, text, time_limit_ms}
    M->>C: inbox socket: auth line with the child token if present, then the frame
    C-->>M: closes the connection after reading the frame
    M->>B: delivery_report{delivery_id, ACCEPTED}
    B-->>S: delivered
    Note over C: inbound controls decide: delivered, held or refused
```

## Core Data Structures

### What the Agent Type Reads

At start, once, the `claude-code` agent type reads three environment variables: `CLAUDE_CODE_MESSAGING_SOCKET`, the inbox socket path; `CLAUDE_CONFIG_DIR`, the Claude Code configuration directory, empty for `~/.claude`; and `CLAUDE_CODE_MESSAGING_TOKEN`, the child token. It then removes `CLAUDE_CODE_MESSAGING_TOKEN` from its own environment, so no process it starts, such as the `git` command that reads a repository's `origin`, inherits the token, and keeps the value only in memory. From the session's record it uses the session name, the status, the inbox socket path and `peerProtocol`, through [inbox](design-inbox.md).

At start, once, the `codex` agent type reads `CODEX_HOME`, the Codex home, kept as it is and possibly empty, and the working directory. On each `tools/call`, before the handler runs, it reads `params._meta.threadId` ([REF-codex-cli](../../references.md)); nothing else in `_meta` is used, because `sessionId` equals `threadId` and `turnId`, `itemId`, `callId` and `progressToken` change per turn or call. The stable identifier string is `codex:` followed by the thread id in lowercase canonical UUID form; a value that is not a canonical UUID is treated as no identity, since `codex queue --thread` also accepts a session name. The name is the base name of the working directory, which is the project directory, through [envelope](design-envelope.md)'s `NormalizeName` and `CheckName`, and `codex` when that result is unusable or the working directory is unknown (`REQ-agent-messaging-112`); it does not change during a registration. The type reports no status, so the Broker lists the agent as idle (`REQ-agent-messaging-073`), and its registration states no inbox socket path. The working directory gives the default topics as for `claude-code`, and it is passed to `codex queue` as `-C` on the fallback route.

### What the Embedded Broker Reads

With `--embedded-broker`, `cmd/peers` reads, once at start and before it calls `broker.StartEmbedded`, every environment variable named `PEERS_RELAY_API_KEY_<NAME>` and then removes each from the process environment, in the way `mcpserver.Run` removes the child token; the values stay only in memory and in the embedded Broker's relay entries. A variable that names no `--relay` entry is read, removed and otherwise ignored.

### State at a Glance

The actor is the MCP adapter. The states are the adapter's own; `connecting`, `waiting`, `registered` and `refused` are the states of its registration in the [SDK](design-sdk.md) runtime.

| State | What it means | What is happening | Mental image |
|---|---|---|---|
| no inbox socket | `CLAUDE_CODE_MESSAGING_SOCKET` was empty at start (`claude-code`) | Serving tools; nothing to register until the MCP server is reconnected | A mail carrier with no address |
| no record | The registry holds no complete record for the socket path (`claude-code`) | Rereading on each registry event | Waiting for the session to appear on the register |
| name not usable | The normalized session name fails [envelope](design-envelope.md)'s rule (`claude-code`) | Waiting for a rename in the record | The nameplate is unreadable |
| no identity in call | A tool call arrived without the identity its agent type reads, and no single open registration can act for it | Serving tools with an error; the next call that carries one registers | A visitor who forgot to give a name |
| embedded Broker failed | The embedded Broker's startup failed: a persistence directory check or lock, an invalid relay entry or a missing key variable, a configuration, assembly or component failure | Serving tools with the failure text; never registering in this process. Underneath, the SDK stays in `connecting` with the embedded failure as its last reason and keeps its backoff; each retry gets the same failure from `DialLocal` at once, so no registration completes | A depot that never opened, with the carrier still at the door |
| connecting | A usable statement and no registration in effect | The runtime reaches the Broker and registers, with backoff | Knocking at the Broker's door |
| waiting | The Broker runs with diagnostics only | Holding the registration stream open | The office is closed for repairs |
| registered | The session is an agent | Reporting renames and status changes, writing deliveries, forwarding tool calls | On duty |
| refused | The Broker refused the statement | Waiting for a rename in the record | Turned away at the desk |
| session ended | The record is gone or names another socket (`claude-code`) | Serving tools with an error; never registering again in this process | The session has left; only the empty office remains |

## Core Algorithms and Flows

### Worked Example

A Claude Code session named `API Worker` starts in a clone of `github.com/org/repo`, with the MCP adapter registered as `peers mcp --agent-type claude-code`; account `u` runs a user Broker whose alias is `hostA`.

| Step | Event | Adapter state | Registration statement or report | The Broker's view |
|---|---|---|---|---|
| 1 | Claude Code starts the adapter with the socket path `/tmp/cc-socks-1001/s1.sock` and the child token in the environment; the MCP handshake completes at once | no record | — | — |
| 2 | `Lookup` finds the record: name `API Worker`, status `idle` | connecting | name `api-worker`, stable identifier string and inbox socket path `/tmp/cc-socks-1001/s1.sock`, status idle | — |
| 3 | The Broker checks that the socket belongs to `u` and answers `registration_complete` with `auto_join` true; the adapter joins `github.com/org/repo` | registered | — | display address `api-worker@hostA`, unique address `api-worker [3f9c2a]@6e604bee53a1`, idle, in `github.com/org/repo`; the disambiguator is computed from the socket path as Claude Code computes the identifier it shows |
| 4 | The session starts a long tool call; the registry watch reports the record; the reread gives status `busy` | registered | status report busy | busy |
| 5 | `bob` on hostB sends `ping`, which arrives with the sender field `bob@hostB#9f8e7d6c5b4a`; the adapter receives the delivery, writes the frame into `s1.sock` presenting the child token, the session closes the connection | registered | delivery report accepted | bob's send succeeds |
| 6 | The user renames the session to `api-v2` | registered | name report `api-v2` | display address `api-v2@hostA`, previous name `api-worker` for 10 minutes |
| 7 | The user exits the session; Claude Code deletes the record and signals the adapter | session ended | the stream is closed | the agent is removed from the list, the topic and the peers' lists |

A Codex session starts in `/work/billing`, a clone of `github.com/org/billing`, with `[mcp_servers.peer] command = "peers", args = ["mcp", "--agent-type", "codex"]`; account `u` runs a user Broker with the alias `hostA`.

| Step | Event | Adapter state | Statement or report | The Broker's view |
|---|---|---|---|---|
| 1 | Codex starts the adapter; it answers `server/discover` with an error and completes `initialize` | — | — | — |
| 2 | The model calls `list_agents`; `_meta.threadId` is `01a25b4f-00d0-7233-a5e2-79aed70adc77` | connecting | name `billing`, stable identifier string `codex:01a25b4f-...`, no inbox socket path, no status | — |
| 3 | `registration_complete` with `auto_join`; the waiting `list_agents` proceeds and the adapter joins `github.com/org/billing` | registered | — | `billing@hostA`, idle, in `github.com/org/billing` |
| 4 | `bob@hostB#9f8e7d6c5b4a` sends `ping` while the session runs a turn | registered | `thread/queue/add` replies that the message is queued; report accepted | bob's send succeeds |
| 5 | The turn ends; Codex starts a turn with the envelope as user input | registered | — | — |
| 6 | The user quits Codex with `/quit`; the adapter's standard input stays open, because the adapter is a child of Codex's app-server daemon, not of the TUI | registered | — | the agent stays listed |
| 7 | The daemon ends the thread's MCP server process | session ended | the stream is closed | the agent is removed |

A Codex MCP server process outlives the TUI: it is a child of Codex's managed app-server daemon, which reparents it when the TUI exits, and it ends only when the daemon ends it. A message delivered after the user quits and before the daemon ends the process is queued on the thread and reaches the model when the session is resumed. A second TUI on the same Codex home runs its own MCP server process, which registers its own agent.

### Startup and Registration

1. Parse `--agent-type`, `--embedded-broker`, `--persist-dir` and `--relay`; refuse to start without a supported agent type and refuse misuse of the other options. With `--embedded-broker`, read and remove the relay API key variables, and have `cmd/peers` call `broker.StartEmbedded`, which returns at once and starts the Broker in its own goroutine.
2. Answer the MCP handshake at once, declaring every tool. Claude Code marks an MCP server as failed when its handshake does not complete within 30 seconds, and the user would have to reconnect it, so nothing before the handshake waits for the Broker, and with `--embedded-broker` not for the embedded Broker's startup either (`REQ-agent-messaging-038`). A `server/discover` request before `initialize`, which Codex sends, gets the MCP SDK's error reply, and the session continues.

For `claude-code`, whose identity is known before the first tool call, the steps continue:

3. Read the environment (see "What the Agent Type Reads"). An empty socket path leaves the adapter in "no inbox socket" for its whole life: Claude Code puts the variable only into the environment of processes it starts after the inbox is bound, so only a new MCP server process can learn it.
4. Find the session's record with `inbox.Lookup(configDir, socketPath)` and start `inbox.Watch` on the configuration directory. Without a complete record, stay in "no record" and look again on each registry event.
5. Normalize the record's session name with `envelope.NormalizeName` and check it with `envelope.CheckName`; an unusable name stays in "name not usable".
6. Register the agent through the [SDK](design-sdk.md)'s `Client` and `Agent`, passing the name, the cleaned socket path as both the stable identifier string and the inbox socket path, the mapped status, no store, and the adapter's callbacks for state, registration completion, membership and a dropped topic. With `--embedded-broker`, the client reaches the Broker only through the injected dialer, which waits for the embedded Broker's startup bounded by its context and returns its failure when startup failed; no Broker is selected.
7. On the first `registration_complete`, determine the default topics and, when the Broker's `auto_join` and the project file allow, join them one by one through the agent's `JoinIf` with a condition that the topic is still pending, which adds each to the topic memory once joined. A join refused with `quota_exceeded` is retried with the waits of the SDK's restoring round while the completion lasts; a default topic whose join failed without a refusal, was refused with `not_registered` or was cut off by the end of the completion is joined at the next completion, so an interruption during joining is recovered then; a refusal with any other code drops it and is logged.

For an agent type whose identity is known on a tool call, such as `codex`, the steps after the handshake are:

3. On each `tools/call`, before the handler runs, read the identity from `params._meta`. The first identity opens the registration as the `claude-code` step 6 describes; while it is in flight, a tool that needs the agent identity waits for it at most `firstCallRegisterWait` (10 seconds, inside the call's own context), then proceeds to the state check; a tool that does not need it does not wait.
4. A later call that carries another identity opens another registration for it, a new agent that joins only its default topics. Registrations already open are kept, and each is expected to end with the MCP server process. A call that carries no identity leaves every registration in place, and before the first identity it enters "no identity in call".

The server reads standard input through the runtime poller when the descriptor is a pipe or a socket: at start it sets the descriptor non-blocking and reads through a file on it, so a read waiting for the client parks its goroutine and never delays a garbage-collection stop-the-world. On macOS only a socket is converted, because the poller there cannot report a named pipe closed at its last writer and cannot tell it from an anonymous pipe; a pipe is converted on Linux. A descriptor that already joined the poller is left as it is, and one that shares its file with standard output keeps its blocking mode, because the non-blocking flag would reach output the server does not poll. A terminal or a regular file on standard input is read with blocking reads.

A headless session and a session running in a host such as an IDE register the same way as an interactive one (`REQ-agent-messaging-036`).

### Reading the Session's Own Record

The adapter reads only its own session's record, as the session's own account. On each registry event whose process id is the record's or 0 (the watch could not tell which record changed), and before each tool call that needs the agent identity, it rereads the record with `inbox.Reread`:

- A different normalized name that passes `CheckName` is sent as a name report; the Broker renames the agent (`REQ-agent-messaging-005`).
- A name that no longer passes ends the registration and enters "name not usable"; a later rename to a usable name registers again with the same identity and rejoins the remembered topics (`REQ-agent-messaging-030`).
- A different status is sent as a status report. The record's `status` is mapped verbatim onto `idle`, `busy`, `waiting` and `shell`; any other value, or none, is reported as `AGENT_STATUS_UNSPECIFIED` (`REQ-agent-messaging-010`).
- A half-written record (`ErrPartial`) keeps the previous values until the next event.
- A `peerProtocol` other than 0 and 1 is logged once per value as `session_protocol_unrecognized`; registration is not affected.

Clearing the conversation changes neither the socket path nor the name, so the agent's address and topics stay as they are (`REQ-agent-messaging-033`).

### Ending the Registration

The registration ends at the first of these events, and the Broker then removes the agent (`REQ-agent-messaging-012`, `REQ-agent-messaging-056`):

- The record is deleted, stops being a regular file or exceeds the size cap (`ErrNoRecord` from `Reread`), or names a socket path other than the one in the environment. The adapter enters "session ended" and does not register again in this process.
- The MCP transport on standard input ends.
- SIGINT or SIGTERM arrives: `cmd/peers` cancels the context, and `Run` closes the registration stream before it returns. When the user disables the MCP server in `/mcp` or the session exits, Claude Code sends SIGINT, SIGTERM and SIGKILL in turn, so the registration ends at once (`REQ-agent-messaging-034`).

An agent type that serves several session identities ends every registration it opened when its transport ends or a signal stops the process.

For the `codex` agent type, the MCP transport does not end when the user quits Codex: the MCP server process is a child of Codex's managed app-server daemon, not of the TUI, and it outlives the TUI's exit. The registration therefore ends when the daemon ends the process (`REQ-agent-messaging-121`). A `/new` or a thread switch leaves the old thread's process and its registration in place. Until then the agent stays registered, and a message delivered to it is queued on the thread and reaches the model when the session is resumed.

With an embedded Broker, `cmd/peers` stops it after `Run` returns, so the registration has already ended and the Broker's relay registrations end with it ([broker](design-broker.md)).

A process that is killed outright ends its stream with its connection, so its agent is removed as well; a new MCP server process of the same session registers again with the same identity and joins only the default topic.

### Writing a Delivery into a Claude Code Session

For each delivery the adapter calls `inbox.Deliver` with the socket path from its environment, the delivery's `sender`, the sender field, as `from-name`, its `text`, its `message_id`, the child token read at start (empty when there was none), and a deadline of the delivery's time limit. [inbox](design-inbox.md) presents the token on the auth line when it is not empty and sends no auth line otherwise; the library's lookup of a token the session publishes for other processes is never reached (`REQ-agent-messaging-086`). The adapter does not retry: a retry would be a second hand-off the Broker cannot see, and the Broker already retries a delivery that was certainly not written.

| `Deliver` returns | Report |
|---|---|
| nil: the frame was written and the session closed the connection | `ACCEPTED` |
| `ErrNotWritten`: no byte reached the session | `NOT_ACCEPTED` |
| `ErrBadSignature`: the Broker composed a sender field the receiver would alter; nothing was written | `NOT_ACCEPTED`, logged as an error because it is a defect |
| `ErrUncertain`, or any other error | `UNCERTAIN` |

Every message written into one session comes from this one process, so the receiving session counts them as one sender: they share one rate-limit budget, and two identical texts from one agent within 30 seconds lose the second ([ADR-no-broker-rate-limiting](../../adr/adr-no-broker-rate-limiting.md)).

### Writing a Delivery into a Codex Session

For each delivery of the `codex` agent type, the adapter performs these steps in order:

1. Check `envelope.SignatureIntact` on the sender field; a sender field the check rejects is `NOT_ACCEPTED`, logged as an error, as `ErrBadSignature` is for `claude-code`.
2. Compose the text with `envelope.Wrap(sender, text)`: `<cross-session-message from-name="<sender>">`, a newline, `EscapeBody(text)`, a newline and `</cross-session-message>`. The message reaches the model in the envelope a Claude Code session receives, so the instructions' `from-name` points serve both types (`REQ-agent-messaging-115`).
3. Wait for the previous delivery to finish: deliveries run one at a time in the order the Broker handed them, on either route, so messages reach the thread's queue in that order. A delivery whose time limit passes while it waits is `NOT_ACCEPTED`.
4. Open `CODEX_HOME/app-server-control/app-server-control.sock` under the Codex home the agent type read, as a WebSocket client over the Unix socket: an HTTP `GET /rpc` upgrade, then `initialize` declaring `experimentalApi`, then one `thread/queue/add` request with the session's thread id as `threadId`, the composed text as `input` and the delivery's message id as `clientUserMessageId`, with the delivery's time limit as the deadline. This route carries the text in the request, never on a command line, so no argument-size check applies to it.
5. Fall back to `codex queue` when the socket is absent, the handshake or `initialize` fails, or the request is refused as unsupported: a missing method, the `-32600` capability error or a protocol mismatch. The fallback logs one warning for this MCP server process naming the reason, not repeated for later deliveries in the same process, and follows steps 6 to 8.
6. On the fallback, when the composed text exceeds `codexMaxMessageBytes` (131 071), report `NOT_ACCEPTED` without running anything, logged as `codex_message_too_long` with the size (`REQ-agent-messaging-118`). The limit is Linux's `MAX_ARG_STRLEN` at 4 KiB pages less the terminating byte, and it applies to the fallback only ([REF-linux-execve](../../references.md)).
7. On the fallback, look up `codex` on the MCP process's `PATH` and run, with no shell, `codex queue --thread <thread id> --message <text> -C <working directory>` ([REF-codex-cli](../../references.md)), with the environment of the MCP process plus `CODEX_HOME` when it was set, in its own process group, with the delivery's time limit as the deadline. `--resume` is not passed; the thread id names the session either way. On the deadline the adapter sends `SIGKILL` to the process group, because the `codex` on `PATH` is the npm wrapper that starts the native binary as its child; `procsig.SendSignal` refuses a negative pid, so this is a direct `syscall.Kill` carrying a `//procsig:allow` marker for the process group.
8. Map the result:

| Route | Result | Report |
|---|---|---|
| control socket | Reply to `thread/queue/add` | `ACCEPTED`; the item id in the reply goes to the debug log |
| control socket | Socket absent, handshake or `initialize` failed, or the request refused as unsupported | fall back to `codex queue`, after the warning of step 5 |
| control socket | Any other error reply | `NOT_ACCEPTED`; the error goes to the log |
| control socket | Deadline or a lost connection after the request was written | `UNCERTAIN` |
| `codex queue` | `codex` not found, or the process could not start (`E2BIG`, permission) | `NOT_ACCEPTED` |
| `codex queue` | Exit 0 | `ACCEPTED`; the standard-output line with the queued message id goes to the debug log |
| `codex queue` | Nonzero exit, standard error contains `no rollout found for thread id` | `NOT_ACCEPTED` |
| `codex queue` | Any other nonzero exit | `UNCERTAIN`; the exit status and the last line of standard error go to the log |
| `codex queue` | Deadline reached before exit | `UNCERTAIN` |

The message text is never logged, and a fallback's standard error is written to the log only when the exit is nonzero, because `codex` prints warnings there on success too. On the fallback the text is one command-line argument, so it appears in the process list and is readable by every account on the host while `codex queue` runs. The adapter does not retry, as for `claude-code`.

### Several MCP Server Processes in One Session

A subagent whose definition declares this MCP server starts a second MCP adapter in the same session. It reads the same environment and record and states the same identity, so the Broker attaches it to the same agent instead of creating another: the agent's tool calls from either process carry the same agent ID, deliveries go to the registration that attached first, and the agent ends when both registrations have ended (`REQ-agent-messaging-035`). A second process whose environment lacks the socket path stays in "no inbox socket" and cannot register.

When the MCP server is started with `--embedded-broker`, each MCP server process started with `--embedded-broker` runs its own embedded Broker, so a subagent definition whose inline MCP server declaration also passes `--embedded-broker` starts a second embedded Broker; an inline declaration without it selects the account's user or system Broker as any adapter does. Without a persistence directory it has its own identity; with the persistence directory of the first it fails to start as [broker](design-broker.md) states. The second process registers the session's identity on that other Broker, so the two processes do not attach to one agent as they do on a shared system or user Broker (`REQ-agent-messaging-035`).

### Default Topics and Calls Without a Name

The session's working directory is this process's working directory, which Claude Code sets to the project directory. The default topics are determined once per process, on the first `registration_complete`, by [adapter](design-adapter.md)'s `DefaultTopics`; a settled result is kept for the process's life, including a topic later left. `join_topic` without a name joins each default topic with the given `public` and `description`, whatever `topics.auto_join` and the project file say; `leave_topic` without a name leaves each joined default topic and skips the rest. With no default topic, both return `invalid_argument` with ``this session has no default topic; pass a topic in `name` to choose one``. A topic the user joined or left through a tool is not joined again by a default join in the same MCP server process: the join or leave drops it from the pending defaults before it reaches the Broker, so a default join already in flight or started later sends nothing for it, and a later completion does not record it as a default again; this holds even when the Broker refuses the join or leave, so a refused user join is not retried by a default join. A topic left is removed from the memory and not rejoined after a lost registration within this process. A new MCP server process determines and auto-joins its default topics again (`REQ-topics-026`, `REQ-topics-027`, `REQ-agent-messaging-034`).

### Update Hint

`mcpserver` intercepts `tools/call` with the MCP SDK's receive middleware. On its first tool call, and then at most once every 10 minutes (`updateRecheckInterval`), it asks the Broker with `UpdateStatus`. When `available_version` is not empty and differs from the version this process has already hinted, it appends one paragraph to that tool call's result, also when the call itself failed, once per version per process:

```
peers <v> is available (this Broker runs <c>). To update, the user runs `peers update` in a terminal.
```

When the Connector's target is the system Broker (`localclient.KindSystem`), the command in the hint is `sudo peers update`; an embedded Broker's target is `KindEmbedded`, so its hint names `peers update` without `sudo`, and `peers update` does not restart an embedded Broker ([update](design-update.md)). A query that fails, times out or returns `broker_degraded` adds no hint and does not count as asked, so the next tool call asks again (`REQ-update-003`).

### Tool Call Timeouts

Each tool call to the Broker carries a fixed deadline, so a Broker that does not answer ends the call with an error instead of leaving it to Claude Code's own timeout:

| Tool | Timeout | Basis |
|---|---|---|
| `list_agents`, `get_config`, `set_config`, `set_broker_online`, `list_brokers`, `disconnect_broker`, `create_pairing_key` | 10 seconds (`handlerRPCTimeout`) | The Broker answers these from memory or one small file, without network I/O |
| `list_topics`, `join_topic`, `leave_topic` | 10 seconds (`topicRPCTimeout`) | A call without a name may join or leave several default topics, and those calls share one deadline |
| `connect_broker` | 50 seconds (`connectBrokerRPCTimeout`) | A pairing through a relay at the defaults: reaching the relay within `link.dial_timeout` of 5 seconds, the relay client's wait of at most 15 seconds for the join, the inner TLS handshake within 5 seconds, the pairing handshake of 10 seconds and the link's `Hello` of 10 seconds, plus 5 seconds, so the Broker reaches its own deadline first and gives the precise reason; a direct pairing needs less; after the pairing, the Broker's wait for the link ends 5 seconds before this deadline ([broker](design-broker.md)), so the wait never makes the tool time out |
| `send_message` | 30 seconds (`sendMessageRPCTimeout`) | The default `send.request_timeout` of 20 seconds plus 10 seconds, so the Broker decides first whether the message was delivered |

The `send_message` deadline travels with the call, and the Broker ends a send one second before it, so a `send.request_timeout` above 30 seconds still yields the Broker's own result rather than the lost-contact error ([broker](design-broker.md) "Sending").

The timeouts are constants and do not follow configuration. When `link.dial_timeout` is raised so that a pairing exceeds 50 seconds, `connect_broker` returns `Not connected`, saying the pairing may have completed and `list_brokers` shows whether it did. On a deadline, `send_message` gets `Delivery unknown` with code `delivery_unknown`, `connect_broker` begins `Not connected` with code `internal`, and any other tool begins with its leading phrase, `the Broker did not answer` and the underlying error, with code `internal`.

## Error and Failure Semantics

An error the Broker returns becomes a sentence that starts with the result, followed by the error code and, where one helps, an action: each candidate's unique address when an address is ambiguous, the current address when the target is a previous name, the missing permission when permission is insufficient. The text has the fixed form `leading phrase: explanation (code: <error code name>)`, with `; reported by Broker <fingerprint>` inside the parentheses when another Broker produced the error and any hint appended at the end. The leading phrase follows from the code and the tool, not from the Broker's text: `Delivery unknown` for `delivery_unknown`, otherwise `Not sent` for `send_message`, `Not connected` for `connect_broker` and `<tool name> failed` for the others; a Broker explanation that already starts with `Not sent: `, `Delivery unknown: ` or `Not connected: ` loses that phrase before the right one is added. The error code name is the lowercase name of the `ErrorCode` value without its prefix.

A type that learns its identity from a tool call has no state to report before the first call that carries an identity: that call opens the registration. A call that carries no identity acts for the one open registration; with no registration or with several, it reports no identity in call. A tool that needs the agent identity otherwise returns, while the registration is not in effect, an error for the adapter's state at once, neither queued nor waiting; the other tools call the Broker as usual:

| State | Code | Explanation |
|---|---|---|
| no inbox socket (`claude-code`) | `not_registered` | `the session had no inbox socket when this MCP server started; reconnect the MCP server with /mcp` |
| no record (`claude-code`) | `not_registered` | `no Claude Code session record matches this session's inbox socket` |
| name not usable (`claude-code`) | `not_registered` | `this session cannot register because the session name <rule>`, with `<rule>` from `envelope.CheckName` |
| no identity in call | `not_registered` | `Codex sent no thread id with this tool call, so this session cannot register` |
| connecting, no Broker or Broker unavailable | `internal` | [localclient](design-localclient.md)'s detail and remedy |
| embedded Broker failed | `internal` | `the embedded Broker did not start: <cause>`, from [localclient](design-localclient.md) |
| connecting, version mismatch | `version_mismatch` | [localclient](design-localclient.md)'s detail and remedy |
| connecting after a `quota_exceeded` or `internal` refusal, or refused | the Broker's code | The Broker's text verbatim |
| waiting | `broker_degraded` | The degraded detail the Broker sent |
| session ended (`claude-code`) | `not_registered` | `this session has ended` |

Other failures a tool call can meet:

| Situation | What the tool call gets |
|---|---|
| The connection drops after a `send_message` request was sent | `Delivery unknown`, saying the message may already have been delivered and resending may deliver it twice |
| The connection drops after a `connect_broker` request was sent | `Not connected`, saying the pairing may have completed and `list_brokers` shows whether it did |
| `send_message` to a display address that matches agents on several Brokers | `Not sent: nv@hashdata is ambiguous: nv [a1b2c3]@6e604bee53a1, nv [0f1e2d]@9f8e7d6c5b4a (code: ambiguous)` |
| `send_message` to an address whose Broker part names several Brokers | `Not sent: "6e604bee" matches several Brokers: hashdata (6e604bee53a1…), build (6e604bee9c07…) (code: ambiguous)`, each fingerprint written in full |
| `send_message` gets a peer's `broker_offline` | `Not sent: Broker <alias> said: "Broker <peer alias> is offline and refuses messages from other hosts" (code: broker_offline; reported by Broker <fingerprint>)`, with the hint that resending cannot succeed until that Broker is online and the other user can be told another way |
| `create_pairing_key` while the Broker runs local only | `broker_degraded`, naming the address, `broker.listen` and the fix |
| `create_pairing_key` receives an `expires_in` that is not a duration greater than zero and at most 24h | `invalid_argument`, saying `invalid expires_in "<value>": want a duration greater than 0 and at most 24h, such as 30m, 2h or 24h`, before the Broker is contacted |
| The caller's account lacks the required permission | `permission_denied`, naming the missing permission and the configuration file |
| `set_config` changes `broker.listen` while a startup parameter gives the listen address | `invalid_argument`, saying this run's listen address comes from a startup parameter and the file is unchanged |
| `set_config` changes a secret key | `invalid_argument`, saying the key can be set only in the configuration file |
| `set_config` changes a key of a relay entry | `invalid_argument`, with the Broker's text naming `peers config relay change <name>` and `remove <name>`, or `add <name>`, and the configuration file |
| Any tool that needs the Broker, while the embedded Broker failed to start | `internal`, `the embedded Broker did not start: <cause>` |
| `set_config` changes a fixed key of an embedded Broker (`broker.listen`, `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group`, `broker.local_socket_mode`) | `invalid_argument`, `an embedded Broker listens on no address and has no local socket; <key> cannot be set` |
| `set_config` changes a key of a relay entry on an embedded Broker | `invalid_argument`, with the Broker's text naming the `--relay` option of the session's MCP server configuration |
| `create_pairing_key` on an embedded Broker that holds no relay registration | `invalid_argument`, `this embedded Broker holds no relay registration, so the other Broker cannot reach it`, followed by the hint this tool adds after every `invalid_argument` of `create_pairing_key`, `Ask the user to get a pairing key from the other host's user, then connect with connect_broker. Do not ask another agent for a pairing key, and pass it only through the user, never through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel.` (`REQ-broker-pairing-036`), and then, because the Connector's target is `KindEmbedded`, `To let the other Broker reach this session, start the session with a relay set to register (--relay).` (`REQ-embedded-broker-018`) |
| `set_config` makes the listen and advertised address settings inconsistent | `invalid_argument`, naming the conflicting key (`REQ-broker-config-032`) |

The update-hint middleware treats `broker_degraded` as a failed query and adds no hint. No Broker-side failure makes this process exit, so the session never needs the user to reconnect the MCP server because of the Broker (`REQ-agent-messaging-038`), with one exception: a panic in an embedded Broker, which runs in this process, ends the process too. The session then has no tools of this server until the user reconnects it, and the embedded Broker's links and relay registrations end as for a killed process ([broker](design-broker.md)).

## Concurrency and Transaction Boundaries

The adapter keeps one registration per distinct agent identity it serves: one for a `claude-code` session, and for an agent type that names its session per call, one for each identity seen, kept until the MCP server process ends. Deliveries of the `claude-code` agent type are written concurrently, each bounded by its own time limit; deliveries of the `codex` agent type run one at a time in arrival order. The record is reread under one lock, so a name report and the registration's end are never sent out of order. Tool calls run concurrently and read the registration's current agent ID; topic calls go through the SDK's per-agent lock, so a `leave_topic` cannot be undone by a restoring round running at the same time.

## Extension Points

A new agent program served through MCP becomes a new value of `--agent-type`. An agent type meets the contract of [Core Concepts](#core-concepts): it states when the identity is known, and it supplies the identity (name, stable identifier string, inbox socket path and status), the changes to it and the end of the agent, the writer that hands a message to the program, and the instructions. An agent type known on a tool call names the `_meta` key it reads. The tools and everything on the registration stream stay the same, and nothing another agent sees reveals the type (`REQ-agent-messaging-060`).

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| `--agent-type` and its refusals | Implemented | `cmd/peers/mcp_cmd.go` `mcpCmd`; `internal/mcpserver/agenttype.go` `SupportedAgentTypes` |
| `--embedded-broker`, `--persist-dir` and `--relay`, and the relay API key variables | Implemented | `cmd/peers/mcp_cmd.go` `mcpCmd`, `cmd/peers/mcp_embedded.go` and `cmd/peers/wire.go` `realDeps` |
| Embedded Broker failed state | Implemented | `internal/mcpserver/run.go` `Options.EmbeddedDial`; `internal/mcpserver/registration.go` `publishUnavailable`; `internal/mcpserver/state.go` |
| `ephemeral` field of `list_brokers` | Implemented | `internal/mcpserver/handlers_brokers.go` `brokerOut`; `internal/mcpserver/tools.go` `BrokerOut` |
| `--relay` sentence after the pairing-key hint on an embedded Broker | Implemented | `internal/mcpserver/handlers_brokers.go` `CreatePairingKey` |
| Client `peers relay list` in `termcmd`, with live relay state | Not implemented | — |
| Single-prompt usage instructions with `--embedded-broker` | Implemented | `internal/mcpserver/instructions.go` `instructionsFor` |
| Tool declarations | Partially implemented | `internal/mcpserver/tools.go` `newMCPServer`, `toolSet` |
| Usage instructions | Partially implemented | `internal/mcpserver/instructions.go` `instructions` |
| Pairing connection prompt | Implemented | `internal/mcpserver/pairingprompt` `ConnectPrompt`; `internal/mcpserver/handlers_brokers.go` `CreatePairingKey` |
| MCP handshake before any Broker | Implemented | `internal/mcpserver/run.go` `Run` |
| Reading and watching the session's own record | Implemented | `internal/mcpserver/sessionrecord.go` `watchSession`, `Refresh`; `internal/inbox` `Lookup`, `Reread`, `Watch` |
| Registration through the SDK | Not implemented | — |
| Registration through the adapter runtime with name and status reports | Implemented | `internal/mcpserver/registration.go` `registrationController`, `openRegistration`, `handleRecord`; `internal/adapter` `Client.Open`, `Registration` |
| Ending the registration on record deletion | Implemented | `internal/mcpserver/registration.go` `endSession`; `internal/mcpserver/sessionrecord.go` `watchSession` |
| Ending the registration on SIGINT, SIGTERM and transport end | Implemented | `internal/mcpserver/run.go` `Run`; `cmd/peers/app.go` `newSignalContext` |
| Writing deliveries into the session with the token rule | Implemented | `internal/mcpserver/sessionwrite.go` `sessionWriter.write`; `internal/mcpserver/registration.go` `registrationHandler.Deliver`; `internal/inbox/deliver.go` `Deliver` |
| Default topics and calls without a name | Implemented | `internal/adapter/defaulttopic.go` `DefaultTopics`; `internal/mcpserver/registration.go` `onComplete`; `internal/mcpserver/sessiontopics.go` `sessionTopicList`; `internal/mcpserver/handlers_topics.go` `joinDefaultTopics`, `leaveDefaultTopics` |
| Tool call forwarding and error text | Implemented | `internal/mcpserver/handlers_messaging.go`, `handlers_topics.go`, `handlers_brokers.go`, `handlers_config.go`; `internal/mcpserver/errtext.go` `rpcError`, `codeName` |
| Relay fields of `list_brokers` | Implemented | `internal/mcpserver/handlers_brokers.go` `ListBrokers`, `brokerOut`; `internal/mcpserver/tools.go` `BrokerOut`, `ListBrokersOut`, `RelayOut` |
| Reachability fields of `list_brokers` | Implemented | `internal/mcpserver/handlers_brokers.go` `brokerOut`; `internal/mcpserver/tools.go` `BrokerOut` |
| Update hint | Partially implemented | `internal/mcpserver/updatehint.go` `updateHint`, `middleware`, `take`, `query`, `hintText`; `internal/mcpserver/update_status.go` `queryUpdateStatus`, `brokerUpdateStatus`; `internal/mcpserver/run.go` (the middleware registration) |
| Tool call timeouts | Partially implemented | `internal/mcpserver/state.go` `withRPCTimeout`, `handlerRPCTimeout`; `internal/mcpserver/handlers_messaging.go` `sendMessageRPCTimeout`; `internal/mcpserver/handlers_brokers.go` `connectBrokerRPCTimeout` |
| `set_broker_online` | Implemented | `internal/mcpserver/handlers_config.go` `SetBrokerOnline`; `internal/mcpserver/tools.go` `SetBrokerOnlineIn`, `SetBrokerOnlineOut` |
| `--json` writer for the terminal commands | Implemented | `internal/mcpserver/termcmd/json.go` `WriteJSON`, `EncodeJSONValue` |
| Agent-type seam | Not implemented | — |
| Registration on the first tool call | Not implemented | — |
| Codex identity and name | Implemented | `internal/mcpserver/codex.go` `codexSpec`, `codexIdentityFromCall`, `codexName`; `internal/mcpserver/instructions.go` `instructionsForCodex` |
| Codex delivery through the control socket and `codex queue` | Not implemented | — |
| `--agent-type codex` | Not implemented | — |
