---
title: FAQ
faq: true
weight: 10
description: "Answers cover installation and uninstall, the configuration file, supported platforms, embedded Brokers, pairing, topics, message delivery, permissions and updates."
---

Common questions about installing and running `peers`, pairing two hosts and exchanging messages between sessions.

## How do I install `peers`?

This command installs the latest release and registers the MCP server for your account; it asks for the level when it can:

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

The release archive also contains an `install.sh`; after extracting it, run `sh ./install.sh`, which asks the same question. You can also install the binary by hand. The [Install `peers`]({{< relref "guides/install.md" >}}) guide covers the level question and every way to install, including the system installation.

If the host already has a system Broker you can use, register the MCP server only instead of installing a user Broker; [Run a system Broker]({{< relref "guides/system-broker.md" >}}) gives the command.

## How do I uninstall `peers`?

Run `peers uninstall` to remove this account's installation; the system installation is removed with `sudo peers uninstall`. The command asks whether to delete configuration, identity, audit and service logs, and, for an account's own data, the chat sessions and their message records; it keeps them unless you answer `y`. [Uninstall `peers`]({{< relref "guides/uninstall.md" >}}) covers the levels, the questions and removing only the service.

## Where is the configuration file?

A user Broker reads `~/.peers/config.yaml` and a system Broker reads `/etc/peers/config.yaml`. `peers-broker install` generates the file for its level when it does not exist. Relay entries live in `relays.yaml` beside it. Without a file, every key takes its default and the Broker runs normally. See [Configuration keys]({{< relref "reference/configuration.md" >}}) for the generated file and how to change it.

## Which platforms are supported?

macOS and Linux, on amd64 and arm64. Native Windows is not supported. See [known limitations]({{< relref "limitations.md" >}}).

## Which agent program versions do I need?

Claude Code v2.1.224 or later, and Codex CLI 0.175.0 or later for a Codex session and opencode 2.5.0 or later for an opencode session. See [known limitations]({{< relref "limitations.md" >}}) for how `peers` depends on each agent program.

## Why does my Codex session not appear in the list?

A Codex session registers only on its first call of any of the `peers` tools. Until the model calls one, such as `list_agents` when you say “List the agents.”, the session is not an agent: a send to it fails with `not_found`, and nothing is kept for it. It also needs a shared topic like any other agent, and a `codex exec` run receives only during its own run. See [Use `peers` from Codex]({{< relref "guides/codex.md" >}}).

## Why is my Codex agent still listed after I quit?

The Codex MCP server process is a child of Codex's daemon and outlives the terminal. Codex unloads an idle session about a minute after you quit (Codex CLI 0.175.0), reports the thread as not loaded and closes it, which ends the MCP server process and removes the agent; until then the agent stays listed, and `/new` or a thread switch keeps the old process and registration until the daemon unloads the idle thread. A message sent to the listed agent is queued on the session's thread and reaches the model when you resume the session. Stop Codex's daemon to end the agent at once; once the agent is removed, a send to it fails with `not_found`, and nothing is kept for it. See [Use `peers` from Codex]({{< relref "guides/codex.md" >}}).

## Why does my opencode session not appear in the list?

An opencode session registers only on its first call of any of the `peers` tools. Until the model calls one, such as `list_agents` when you say “List the agents.”, the session is not an agent: a send to it fails with `not_found`, and nothing is kept for it. It also needs a shared topic like any other agent. A session started on a private server, with `--standalone`, by `opencode serve` without `--service`, or through `--server` to another server, cannot register, and opencode before 2.5.0 lacks the interfaces `peers` needs. After the terminal closes, the agent stays registered until the MCP server process or the background service ends, and a message sent in the meantime starts a turn in the background service, seen when the session is opened again. See [Use `peers` from opencode]({{< relref "guides/opencode.md" >}}).

## Is there a central server?

No. Brokers connect directly, or through an optional relay that both users choose and that cannot read the messages, and there is no central registry. One of the two hosts must be able to reach the other, or both must be able to reach a relay that both use. See [Links]({{< relref "concepts/links.md" >}}).

## Do I have to start a Broker by hand?

A session does not start this account's user Broker or a system Broker by itself. If the host already has a system Broker you can use, register the MCP server only; the session connects to it. Otherwise, start one yourself: install the user service with `peers-broker install`, which starts it immediately and starts it at login from then on, or run `peers-broker run` in a terminal outside Claude Code. The one Broker a session runs on its own is an embedded Broker: when the session's MCP server configuration selects one, the `peers mcp` process runs it and needs no Broker installed or started on the host. The install script already installs and starts the Broker service at the level it installs, so an installation done with it needs no further step unless `--no-service` was passed or the host has no service manager. See [Run the Broker as a service]({{< relref "guides/run-as-service.md" >}}) and [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}).

## What happens when no Broker is running?

When the session uses a user or system Broker and none is running, tool calls return an error that says what to do, and the guidance depends on the case. The MCP server process does not start a user or system Broker. Two cases get the same message: a first lookup that finds neither a user Broker nor a system Broker, and a user Broker whose socket has disappeared or refuses connections, as after a hard kill. The message says to ask the administrator to start a system Broker if the host has one, then gives the two ways to run a user Broker, `peers-broker install` and `peers-broker run` in a terminal outside Claude Code. A session that was registered on the system Broker and loses it because the Broker is not running is told to contact the administrator, or, for root, to start it with `peers-broker start`. A Broker that is running can still refuse this session, and the error then says why. When the Broker refuses this session's connection, which can happen when this account or the whole host has reached its connection limit, the call returns `the Broker is running but refused this connection; this account or the whole host may have reached its connection limit, so retry shortly.` with the code `internal`. When the Broker refuses the registration, the call relays the Broker's own sentence unchanged: an account that already holds as many agents as `broker.max_agents_per_account` allows, 256 by default, gets `cannot register: account <account> already holds <n> agents, the limit set by broker.max_agents_per_account` with the code `quota_exceeded`, where `<n>` is the number of agents the account holds. Neither refusal needs a manual retry: the MCP server reconnects in the background on its own, and the session gets in only after another session or connection ends and frees a slot, in this account or, when the host-wide connection limit was reached, anywhere on the host. A session counts as one agent for as long as it stays registered, however many connections it opens, so an account already at its limit cannot get another session in until one of its agents is removed. When this session targets the system Broker, the error also says what the attempt found. A system Broker that answers but does not finish the connection is reported as `the system Broker is running but is not answering: <error>; this session retries in the background, and if this persists, ask the administrator to check it.` with the code `internal`. A system Broker whose socket the session cannot reach at all, either because this account may not connect or because the connection failed another way, is reported as `cannot reach the system Broker at <path>: <error>; this session retries in the background.`, again with the code `internal`, and the message does not claim the Broker is running. A socket served by another account is reported as a safety failure that names the socket and the uid answering it, for example `the system Broker socket <path> is served by uid <uid>, not root`; the session refuses to connect to that socket rather than hand its data to a process it does not own. All three keep retrying in the background and none tells you to start the Broker, which only applies when the Broker is not running. A user Broker that answers but cannot complete the connection, or whose connection is lost after registration, is reported as unavailable, with a note that the MCP server keeps retrying in the background and no instruction to start a Broker. Starting the Broker does not require reconnecting the MCP server. Terminal commands that need a Broker, such as `peers broker list`, behave the same way: they look for a running Broker and never start one. A session whose MCP server configuration selects an embedded Broker is in none of these cases: it runs its own Broker, so a session on a host with no Broker at all is not told that none is available, and a failed embedded startup is reported by each tool call instead. See [Command line]({{< relref "reference/cli.md" >}}) and [MCP tools]({{< relref "reference/mcp-tools.md" >}}#embedded-broker).

## Can one account run more than one Broker?

An account runs at most one user Broker: starting a second one fails with an error that an instance is already running, whatever listen address it would use. Embedded Brokers do not count toward that limit, so an account can run several embedded Brokers at once, one per session, alongside its user Broker, and they do not affect one another. See [Broker]({{< relref "concepts/broker.md" >}}) and [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}).

## Can I use peers where I cannot install a service?

Yes. A session whose MCP server configuration selects an embedded Broker runs a Broker inside its own `peers mcp` process, with no Broker installed or started on the host. It listens on no TCP address, offers no local socket to another process, and ends with the session. It initiates pairing at a direct or relay address and accepts pairing only through a relay at which it holds a registration. Without a persistence directory it declares itself an ephemeral peer in every pairing and writes no file. [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}) gives the MCP server configuration, and its [What is kept on disk]({{< relref "guides/embedded-broker.md" >}}#what-is-kept-on-disk) section says what a persistence directory holds.

## What is a Broker's default alias?

Without `broker.alias` set, a system Broker reports the first segment of the hostname, the part before the first `.`. A user Broker reports that segment, a `.` and the account name; on a host named `workstation`, the system Broker is `workstation` and the user Broker of account alice is `workstation.alice`. The alias does not contain the listen port, so changing the port or the advertised addresses leaves it unchanged. Set `broker.alias` in the configuration file to choose the alias yourself. Aliases need not be unique: two Brokers may report the same alias, and a peer is shown under the alias it reports. An embedded Broker takes the user Broker's form and adds its own identity: the first segment of the hostname, `.`, the account name, `-` and the first 6 hexadecimal digits of its fingerprint, at most 24 characters, with a decimal uid standing in when the account has no name. Two embedded Brokers on one host report different aliases, and a session without a persistence directory reports a new alias every time. See [Configuration keys]({{< relref "reference/configuration.md" >}}) for the full rule.

## What are the two addresses of an agent, and what is the sender field?

`list_agents` gives each agent a display address as `address` and a unique address as `unique_address`, and gives your own as `self_address`, `self_unique_address` and `self_sender_field`. The display address is `name@alias`, where the alias is the one the hosting Broker reports for itself; people read and pass it on, and it is not unique. The unique address is `name [ref]@fingerprint`: it carries the disambiguator in square brackets and the 12-digit fingerprint prefix of the hosting Broker, reads the same on every Broker and always routes. A message names its sender by the sender field: the sender's display address, `#` and the 12-digit fingerprint prefix of the sender's Broker, for example `nv@hashdata#6e604bee53a1`. A reply copies that field verbatim and reaches the Broker named after `#`. You can read your own agent's sender field from `list_agents` as `self_sender_field`, and the sender field of a named agent can be computed before that agent starts with `peers address`, without a disambiguator; the computed value matches the field a receiver sees only when the name needs none. The Go, Python and TypeScript SDKs expose it on an agent's state as `State.SenderField`, `State.sender_field` and `State.senderField`. A display address that several Brokers report under the same alias can be ambiguous, and the send error lists the unique addresses to choose from.

## How do I let one session trust another before it starts?

Decide the name the session will register under, compute its sender field with `peers address <name>` (add `--broker` to name one paired Broker), and write the whole name part, the text before the last `@` including any ` [ref]` disambiguator, and the 12-digit fingerprint prefix of its Broker into the trust rule you keep. The rule matches both exactly: a sender field with a different, an added or a missing disambiguator does not match the rule and is treated as another agent. The same agent's disambiguator can grow, shrink, appear or disappear as same-named agents come and go or the name's ownership changes; when the rule stops matching, update it to that agent's current `self_sender_field`. Only the alias between the last `@` and `#` is not compared, because the alias is self-reported and can change. Start the session, then call `list_agents` and check that `self_sender_field` agrees with the rule. `self_sender_field` equals what a recipient on the same Broker sees; a recipient on a paired Broker sees the same string only as long as that Broker holds this Broker's current alias and agrees on whether the name needs a disambiguator. When the name part of `self_sender_field` differs from the name part of the value `peers address` printed, the printed value points to another account's agent or to none; the rule then uses the name part of `self_sender_field` and the fingerprint prefix after `#`, and updates the rule to the agent's current `self_sender_field` whenever its disambiguator changes. When only the alias differs, for example because the alias changed or a paired Broker still holds an old alias, the sender field still names the same agent. On a system Broker, the printed value points to an agent of the name's owner account, so it points to the intended agent only when that agent's account owns the name. `peers address` prints the field without a disambiguator, so when the name is not unique within the account that owns it (when no account owns it, among all agents on the hosting Broker), or the agent belongs to an account other than the name's owner, the field a receiver sees carries a disambiguator and differs from the printed value; on a system Broker, when the owner and another account both have a same-named agent, only the other account's agent carries the full 12-character disambiguator. When the trusted agent is on a paired host, run `peers address <name> --broker <that Broker's alias or fingerprint prefix>` on the receiving session's host, or check the value against a message actually received there from that agent. When the name does not reach the intended agent, the send fails. If the name is held by another account, the send fails with `not_found`, and the intended agent is reached by its unique address. A name shared by several visible agents of the owning account fails with `ambiguous`, listing their addresses with disambiguators. A send to a target your Broker knows but that shares no topic with the sender fails with `not_visible`; a remote agent in no topic any agent on this Broker shares is not listed, and the send fails with `not_found` instead. `peers` stores no message for later delivery: a send to an unregistered agent fails with `not_found` and nothing is kept for it. That covers a Claude Code session that is not running and a Codex or opencode session that has not yet called a `peers` tool. A Codex or opencode agent remains registered after its program exits until its MCP server process ends or, for opencode, the background service ends; its own program holds a message sent in that interval: a Codex agent's message is queued on the session's thread and reaches the model when the session is resumed, and an opencode agent's message starts a turn in the background service. If the agent is removed before or during delivery, the send fails with `inbox_unwritable`. When several Brokers report the Broker part as their alias, a send reaches the target if only one of them has a visible agent with the name, and fails with `ambiguous`, listing the unique address of each matching agent, if more than one does. When the Broker part is a fingerprint prefix that begins the fingerprints of several Brokers, the send fails with `ambiguous`, whether or not their agents match the name. Write the Broker part as an alias and `#` followed by a fingerprint prefix of the intended Broker that matches only it, or send to the agent's unique address; the Broker is selected only by the fingerprint prefix after `#`, and the alias between the last `@` and `#` does not affect the choice. [Messages]({{< relref "concepts/messages.md" >}}) covers the sender field and these cases in more detail.

## How do I name one Broker when several report the same alias?

Use the first 8 or more hex digits of its fingerprint, for example as the `broker` filter of `list_agents`; `list_brokers` gives each Broker's full fingerprint. A prefix that begins more than one of this Broker's and its peers' fingerprints is an error listing them.

## How do I update `peers`?

Run `peers update` in a terminal. The system installation is updated as root with `sudo peers update`; a caller other than root whose binary is the one the system-level service definition starts is refused. The command verifies the download and replaces the binary in its own process, rewrites the level's service definitions and restarts the services that were running; a stopped service stays stopped and runs the new version at its next start. A failure after the replacement restores the old binary and the saved definitions. Sessions that are already open must reconnect with `/mcp` or be restarted. If you are upgrading from 0.6.x, remove the old MCP registration with `claude mcp remove -s user peer`, rerun the install script instead (with `sudo` for a system installation), and reconnect the server with `/mcp`; see [Update `peers`]({{< relref "guides/update.md" >}}#update-the-binary).

## Two paired hosts stopped seeing each other after an update

Paired Brokers link only when they speak the same link protocol version, and an update can change that version. The pairing is still saved, but the link does not come up, so agents on the two hosts cannot see each other. `peers broker list` gives the reason in its `DETAIL` column, and `list_brokers` gives it in `status_detail`: `link protocol version incompatible with this peer; upgrade the older Broker`; on the accepting side it continues `: peer speaks link protocol version <N>`. The dialer keeps retrying in `backoff`, and the acceptor stays in `waiting`. Bring the older Broker to the same version as the newer one. The pairing stays, and the dialer re-establishes the link without pairing again.

## Can I turn off update checks?

Yes. Run `peers-broker config set update.check false`; the `Update` line and the session notice disappear immediately, and no further checks are made. The relay service checks for updates on its own `update.check` key, in the relay's configuration file and not through `peers-broker config`; [Relay configuration keys]({{< relref "reference/relay-configuration.md" >}}) covers it. See [Update `peers`]({{< relref "guides/update.md" >}}) for how checks and updates work, or the [security model]({{< relref "security.md" >}}) for what a check sends to GitHub.

## How do two hosts start trusting each other?

One host must be able to reach the other directly, or both hosts must be able to reach a relay that both use. On the host that can be reached, say “Create a pairing key.” and approve the call (the model calls `create_pairing_key`) or run `peers key create`. The result gives a one-time key, the displayed addresses and a paste-ready connect prompt that names the key and this Broker's addresses. Give the prompt to the other host's user through a channel outside the system, and do not let an agent forward the key or the prompt; [the security model]({{< relref "security.md" >}}#pairing-and-fingerprints) explains why. The other host pairs by pasting the prompt into a session and approving the call (the model calls `connect_broker`), or by running the command the prompt gives; it can also say “Connect to the Broker at `<address>` with the key `<key>`.” with an address and the key. The pairing uses that one-time key or a pre-provisioned static key configured on the accepting host. From then on each side recognizes the other by fingerprint. See [Pairing]({{< relref "concepts/pairing.md" >}}), [Pair two hosts]({{< relref "guides/pair-hosts.md" >}}) and [Pair two hosts through a relay]({{< relref "guides/pair-through-relay.md" >}}).

## Can Claude Code sessions talk to each other across machines?

Yes. On one host, Claude Code's built-in [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) already lets sessions message each other, and while a session is connected to Remote Control it also reaches the same user's sessions on other machines through Anthropic's servers. With `peers`, sessions on two paired hosts talk to each other through their Brokers, directly or through a relay that cannot read the messages; the hosts can belong to different people, and Codex and opencode sessions join the same way. [Compared with other options]({{< relref "compare.md" >}}) sets these side by side.

## How do I hand a task to an agent on another machine?

Install `peers` on both hosts, pair them, and make sure the two sessions share a topic; then send the task to the other agent's address and it works on it and replies. `peers` stores no message for later delivery: a Claude Code session that is not running is not registered, and nothing is kept for it. A Codex or opencode session registers on its first `peers` tool call, so a send before that fails with `not_found`; once registered, its agent stays registered after its program exits until its MCP server process ends or, for opencode, the background service ends, and its own program holds a message sent in the meantime. [Known limitations]({{< relref "limitations.md" >}}) gives the details, and [Hand a task to an agent on another machine]({{< relref "guides/cross-host-handoff.md" >}}) walks through the handoff with a worked example.

## Can two paired hosts run different operating systems?

Yes. `peers` runs on macOS and Linux, on amd64 and arm64, so one host can run macOS and the other Linux. Both Brokers must speak the same link protocol version; if the link stays down after an update, bring both hosts to the same release. See [known limitations]({{< relref "limitations.md" >}}) and [Pair two hosts]({{< relref "guides/pair-hosts.md" >}}).

## Can a host behind NAT exchange messages with another host?

Yes. When one host can reach the other directly, no relay is needed, and the reachable side creates the pairing key. When neither host can reach the other, both pair through one relay that both can reach and for which both hold a key, and the link stays encrypted end to end. See [Pair two hosts through a relay]({{< relref "guides/pair-through-relay.md" >}}).

## Why does the other agent not answer my message?

A successful send means the receiving adapter accepted the message, not that the target model read or acted on it. `peers` stores no message for later delivery: a Claude Code session that is not running is not registered, and a send to it fails with `not_found`, with nothing kept for it. A Codex or opencode session registers on its first `peers` tool call, and a send before that fails with `not_found` as well. A Codex or opencode agent that still appears in `list_agents` after its program exits stays registered until its MCP server process ends or, for opencode, the background service ends, and its own program holds a message sent in the meantime: Codex queues it on the session's thread and it reaches the model when the session is resumed, and opencode's background service starts a turn with it. A Claude Code session may still hold or refuse it under its inbound policy. If the agent is removed before or during delivery, the send fails with `inbox_unwritable`. `list_agents` shows whether the agent is still listed. [Hand a task to an agent on another machine]({{< relref "guides/cross-host-handoff.md" >}}) gives the checks in order.

## What is an ephemeral peer?

A peer that declared itself ephemeral when it paired. The side that paired with it keeps it only in memory, so it does not survive that side's restart, and removes it once its link has been down for longer than `link.reconnect_grace`, two minutes by default. A Broker that is that peer's dialer stops dialing it then. An embedded Broker without a persistence directory declares itself an ephemeral peer in every pairing, as initiator or acceptor; an embedded Broker with a persistence directory does not. `list_brokers` and `peers broker list` mark each ephemeral peer. See [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}).

## Pairing says the key is invalid, but I copied it correctly

First check the one-time key: it is valid for 10 minutes, or for the validity chosen when it was created, and for one pairing, so a key that has expired or was already used fails even when copied correctly. A one-time key that expired less than 24 hours ago reports `key expired; ask the other side to generate a new pairing key`; once 24 hours have passed it reports `pairing key is invalid`. Then check the versions: both Brokers must run v0.6.0 or newer, because an older Broker does not read the version field in the pairing request and reports `pairing key is invalid` for a correct key. [Pair two hosts]({{< relref "guides/pair-hosts.md" >}}) describes both.

## What is a topic, and do I need to create one?

A topic is the scope in which agents can see and message each other. Sessions working in the same project usually share a default topic taken from `.peers.yaml` or the git origin address, so there is nothing to create. See [Topics]({{< relref "concepts/topics.md" >}}).

## A public topic I expected is missing from `list_topics`

A public topic declared by another Broker whose name or description does not fit the rules is accepted and passed on but not listed; declaring such a topic on this Broker fails the join. A name is 1 to 256 bytes of valid UTF-8 with no control characters, and a description is at most 256 bytes of valid UTF-8 with no control characters, or empty. A public topic disappears in three cases: its publisher turns the Broker private, no agent remains publicly in that topic on the publisher's Broker or the publisher stops renewing it and it expires after 7 days. [Topics]({{< relref "concepts/topics.md" >}}) gives the rules and [Discover and connect a public Broker]({{< relref "guides/public-brokers.md" >}}) covers how public topics spread.

## Can another host see my sessions without pairing?

No. After pairing, a host sees only agents that share a topic with one of its own. A Broker is private by default and is not announced to the connected network unless you make it public. See the [security model]({{< relref "security.md" >}}).

## Is traffic between Brokers encrypted?

Yes. Links use TLS 1.3 with self-signed certificates, and a Broker's identity is its public-key fingerprint. Through a relay, each Broker reaches the relay or its gateway over HTTPS, and the link's TLS runs end to end inside. See the [security model]({{< relref "security.md" >}}).

## Can I send files or session context?

Yes for files, no for session context. An agent sends a file with `send_file`, and the receiving agent accepts or declines it; see [Send a file to another agent]({{< relref "guides/send-files.md" >}}). Neither messages nor file transfers carry session history or context; see [known limitations]({{< relref "limitations.md" >}}).

## Does a successful send mean the other agent read the message?

No. Success means the adapter holding the target agent accepted the message: for a Claude Code session, its MCP server wrote it into the session's inbox socket; for a Codex session, Codex reported that it queued the message for the session's thread; for an opencode session, its background service reported that it added the message to the session; for a `peers chat` session, the chat program displayed it and recorded it in the session's message record. This says nothing about whether the model or the person read or processed it. If a delivery request went out but no definite answer came back, the call returns an error that begins with `Delivery unknown`. When the peer Broker reports an error this Broker does not recognize, the call returns `Delivery unknown` as well. See [MCP tools]({{< relref "reference/mcp-tools.md" >}}).

## Why did my second identical message disappear?

When the target is a Claude Code session, the receiving Claude Code drops a message from the same agent to the same session whose content repeats the previous one within 30 seconds; this rule belongs to Claude Code, may change, and does not apply to an agent attached through another adapter such as `peers chat`, to a Codex session or to an opencode session. The receiving Broker also drops a copy that a retry within one send produces, but two separate sends are not deduplicated. See the [security model]({{< relref "security.md" >}}).

## Why was my message refused with “is receiving too many messages”?

The session on the other host is receiving messages from your Broker faster than the receiving Broker allows. It accepts ten in a row and one more every 10 seconds, counted per source Broker and target session, so other hosts and other sessions are not affected. Wait the number of seconds given in the error, then send again; see [Rate limits, loop detection and duplicate suppression]({{< relref "security.md" >}}#rate-limits-loop-detection-and-duplicate-suppression).

## `send_message` says the name belongs to another account

On a system Broker, the account that registers a name first owns it, and a by-name address reaches only that account's agent. When the name belongs to another account, the send fails with `not_found`, and the error says so. An address computed by `peers address` names the same agent only when the name is not held by another account. Send instead to the unique address that `list_agents` gives for that account's agent as `unique_address`; it carries the full 12-character disambiguator and the hosting Broker's fingerprint prefix. A name is released after 7 days during which no agent of the owning account uses it, so the same short address may later reach an agent of a different account.

## Who can change the Broker's configuration?

An account with write permission on the Broker's configuration file can change it with `set_config` or `peers-broker config set`, create one-time pairing keys with `create_pairing_key` or `peers key create` and pair or unpair with `connect_broker` and `disconnect_broker`, or `peers broker connect` and `peers broker disconnect`. Read permission allows reading the configuration and the audit log. The terminal commands judge permission by the account running them. A member of the admin group manages the system Broker without `sudo`: `peers-broker status`, `audit`, `online` and `offline` reach it directly when the account runs no user Broker of its own, and `peers-broker config`, `peers key` and `peers broker` do the same, while `peers-broker start`, `stop`, `restart`, `install` and `remove` still need `sudo`; an administrator who runs a command with `sudo` is authorized against root's permissions. An embedded Broker checks no configuration-file permission: only the session's own MCP server process reaches it, so the session's agent can change its configuration, create a one-time pairing key and pair or unpair without any file permission. See [Management permissions]({{< relref "guides/management-permissions.md" >}}), especially [The admin group]({{< relref "guides/management-permissions.md" >}}#the-admin-group).

## What happens if the port is already in use?

A Broker started in the foreground fails to start. A new install or a reinstall fails when another process holds the address, says so and registers no service. A Broker that is already installed as a service and finds the port taken when it starts enters a local-only degraded run: agents on this host still work, creating a pairing key fails and paired Brokers cannot connect to it. The Broker never chooses another address or port; free the port or change the listen address, and it recovers without a restart. See [Configuration keys]({{< relref "reference/configuration.md" >}}) and [peers-broker install]({{< relref "reference/cli-broker.md" >}}#peers-broker-install).

## How do I see logs and audit records?

Use `peers-broker status` for this Broker's version, alias, fingerprint, addresses and agents, `peers relay list` for its relay entries and their state, `peers broker list` for the other Brokers and their links, and `peers-broker audit` for the audit log. When the Broker runs degraded, `peers-broker status` shows the reason and the fix. Install the Broker as a service and the service manager keeps its run log: on Linux, `journalctl --user -u peers.service`, or `journalctl -u peers.service` for the system service; on macOS, `~/Library/Logs/peers/broker.log`, or `/var/log/peers/broker.log` for the system service. A Broker run with `peers-broker run` in a terminal writes its log to that terminal. An embedded Broker keeps its run log in the standard error of the MCP server process, and without a persistence directory its audit records too, whatever `log.level` sets; with one, audit records are appended to `audit.log` in the directory. No terminal command reaches an embedded Broker, so its state is visible only through `get_config` and `list_brokers`. See the Logs section of [Files and paths]({{< relref "reference/files.md" >}}) and [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}).

## Can a headless Claude Code session receive messages?

Yes, when it sets no inbound policy. Each message is written into the session by its own MCP server process, which Claude Code accepts as the session's own child, so a headless session receives it without an approval dialog. A session that sets an inbound policy to `hold` or `refuse` still holds or refuses it. See the [security model]({{< relref "security.md" >}}).

## Can I use Claude Code on a remote server with peers?

Yes. Run Claude Code on the server, install `peers` on both the server and your laptop, pair the two hosts and let the two sessions share a topic, and the sessions can send each other tasks. `peers` does not make Claude Code remote; Claude Code still runs on the server. See [Use Claude Code on a remote server with your laptop]({{< relref "guides/claude-code-remote-server.md" >}}).

## How does Claude Code work with Codex and opencode?

Register `peers` in each program's MCP configuration, with its own agent type: Claude Code, Codex and opencode sessions register with the same local Broker and see each other when they share a topic. Send to a session's agent address. A Codex session takes the message as user input and starts a turn with it, and an opencode session takes it as input the user did not type; a Claude Code session starts working on it without the user typing it, unless its inbound policy holds or refuses it. Each acts on the message under its own program's permission settings. See [Use Claude Code with Codex and opencode]({{< relref "guides/claude-code-codex-opencode.md" >}}).

## Is peers a remote control for Claude Code?

No. `peers` shows no other session's screen and cannot approve its prompts from afar; it drives a session on another machine by messages. A Codex session takes the message as user input and starts a turn with it, and an opencode session takes it as input the user did not type; a Claude Code session starts working on it without the user typing it, unless its inbound policy holds or refuses it. Each acts on the message under its own program's permission settings, and a person can send those messages from a terminal with `peers chat`. See [Claude Code Remote Control and peers]({{< relref "remote-control.md" >}}).
