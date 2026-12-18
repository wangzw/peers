---
title: Compared with other options
linkTitle: Comparison
weight: 7
faq: true
description: "How peers differs from the local messaging a coding agent already has in Claude Code, Codex and opencode, from Remote Control, Claude Code agent teams and subagents, and from other single-machine and cross-machine messaging tools, and when to use one of those instead."
---

`peers` lets coding agent sessions on different hosts talk to each other and send each other files. The table gives the short answer for each option; the sections below take one option at a time and link the page that explains it, and the last section says when an alternative is the better choice.

| Option | What it connects | Across hosts | Across agent programs | Through Anthropic's servers | Use it instead when |
|---|---|---|---|---|---|
| Claude Code cross-session messaging | Your own Claude Code sessions | Only through Remote Control | No | For other machines, yes | All your sessions are on one machine |
| Remote Control | claude.ai/code or the Claude app to a session on your machine | Yes, as a remote terminal | No | While connected, the transcript is stored there | You want to drive a session from a browser or phone |
| Claude Code subagents and agent teams | Subagents inside one session; a lead and the teammates it spawns | Not described; team state is local files | Not described; teammates are Claude Code instances | Not stated | The work splits inside one session you supervise |
| Single-machine messaging tools (claude-peers-mcp, agmsg, MCP Agent Mail, agent-message) | Agent sessions on one machine | No; agent-message only through a directory you sync | claude-peers-mcp: no; the others: yes | No | All your sessions are on one machine, or a message must wait for a session that is not running |
| `codex queue` | Codex threads in one Codex home on one machine | No | No | No | All your sessions are local Codex |
| opencode synthetic route | opencode sessions in the account's local service | No | No | No | All your sessions are local opencode |
| Other cross-machine tools (Nattermatic, hoptell, Rhizome, hcom, Agent Relay, Patchcord) | Agent sessions on several machines | Yes: directly, through a relay or broker, or through a server that can be hosted | Yes | No; each uses its own path (see below) | A message must wait for a session that is not running, or you want a hosted team workspace |
| `peers` | Sessions on two or more paired hosts, possibly different people's. A message is plain text; a file transfer offers one regular file, which the receiving agent accepts or declines, and the receiver publishes it only after checking its size and SHA-256 digest; a larger file travels over a file-transfer connection whose file content the adapters seal end to end, by direct copy between same-account adapters of one Broker, or by direct transport of sealed records between adapters of one Broker | Yes | Yes: Claude Code, Codex and opencode | No, directly or through a relay | Sessions on different machines should exchange tasks or files |

## How is `peers` different from Claude Code's built-in cross-session messaging?

Built-in cross-session messaging connects your own Claude Code sessions on one machine over a local socket and needs no install. Reaching another of your machines sends the message through Anthropic's servers over Remote Control, which needs a claude.ai sign-in on an eligible plan. `peers` reaches sessions on other hosts, including hosts that belong to other people and sessions of other agent programs, through Brokers that exchange messages directly or through a relay, outside Anthropic's servers.

Claude Code's [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) delivers plain-text messages between your own sessions: a session finds others with `ListAgents` and sends with `SendMessage`, and when a session meets the version requirements, nothing needs enabling. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) carries messages between sessions on the same machine over a per-session local socket and never through Anthropic's servers; this works with every provider, and on Amazon Bedrock, Claude Platform on AWS, Google Cloud's Agent Platform and Microsoft Foundry, or with feature-flag fetching off, it needs Claude Code v2.1.248 or later. A message to a session on another of your machines goes through Anthropic's servers and arrives over that machine's Remote Control connection, as [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) describes. Reaching sessions on other machines needs Remote Control, with its requirements, and a claude.ai sign-in, and [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) says that with an API key, or on Amazon Bedrock, Claude Platform on AWS, Google Cloud's Agent Platform or Microsoft Foundry, those sessions cannot be found. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) cannot connect a session in a container with a session on its host. The receiving session decides whether to accept, hold or refuse messages, and [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) states that a message can never approve a permission prompt.

Checked on 2026-12-08.

## How is `peers` different from Remote Control?

Remote Control connects claude.ai/code or the Claude mobile app to a session that keeps running on your machine, so you can drive it from a browser or phone, and while it is connected the session's transcript is stored on Anthropic's servers. `peers` gives you no remote terminal: it lets agent sessions on different hosts exchange tasks and replies, and their messages do not pass through Anthropic. Use Remote Control when you want to operate a session remotely, and `peers` when sessions on different machines should work together.

See [Claude Code Remote Control and peers]({{< relref "/docs/remote-control" >}}).

## How is `peers` different from Claude Code agent teams and subagents?

Claude Code's [subagents](https://code.claude.com/docs/en/sub-agents) run in their own context window inside a single session, with a custom system prompt, specific tool access and your permission rules, and return a result to their caller; by default a subagent can spawn subagents of its own, up to three layers below the main conversation. [Agent teams](https://code.claude.com/docs/en/agent-teams) are experimental and disabled by default; setting `CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS=1` enables them. A team is one lead session plus the teammates it spawns, and each teammate is a separate Claude Code instance with its own context window. Teammates communicate through a mailbox, a JSON file per agent at `~/.claude/teams/{team-name}/inboxes/{agent-name}.json`, and a team is scoped to one session: a session has exactly one team, a team is not shared across sessions, and teammates cannot spawn their own teammates. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) says structured agent team protocol messages stay within a team.

`peers` deals in sessions registered with a Broker, not in subagents or teams: a Claude Code subagent calls the `peers` tools under its main session's identity and gets no agent of its own (see [Agents]({{< relref "/docs/concepts/agents" >}})). What `peers` adds is reach between sessions on different hosts, and between sessions of different agent programs, through paired Brokers.

Checked on 2026-12-12.

## How is `peers` different from single-machine messaging tools?

Several open-source tools connect agent sessions on one machine, through a local daemon, a shared SQLite file, a local MCP server or a directory of files. `peers` also works within one host and in addition joins sessions on paired hosts. Choose one of these tools when every session is on one machine; three of them also keep messages for a session that is not running. `peers` stores no message for later delivery: nothing is kept for a Claude Code session that is not running, and a Codex or opencode agent's own program holds a message only while its MCP server process lives.

| Tool | How it works | Agent programs it names | Keeps messages for a session that is not running |
|---|---|---|---|
| [claude-peers-mcp](https://github.com/louislva/claude-peers-mcp) | A broker daemon on `localhost:7899`; each session's MCP server registers with it. Needs a claude.ai login; API key authentication will not work | Claude Code | Not stated |
| [agmsg](https://github.com/fujibee/agmsg) | A shared local SQLite file; no daemon, no network. Optional sync between two installs through a self-hosted reference server | Claude Code, Codex, Gemini CLI, GitHub Copilot CLI and other CLI agents | Yes: messages stay in the database after the session ends |
| [MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail_rust) | An MCP server on `127.0.0.1:8765` with identities, inboxes, threads and advisory file leases | Claude Code, Codex CLI, Gemini CLI and other MCP clients | Yes, in Git and SQLite |
| [agent-message](https://github.com/slima4/agent-message) | A directory of JSONL files and a `msg` command; no server, no network. Other machines only if you sync the directory with Syncthing, Dropbox or iCloud | Claude Code, Codex CLI, Cursor, Copilot, Antigravity, Zed, Aider, Continue, opencode | Yes, in the files; read by pulling, with no notifications. Its README says it has no authentication and no encryption |

Checked on 2026-12-12.

## How is `peers` different from `codex queue`?

`codex queue` puts a message into an existing thread in the same Codex home on the local machine, and it reaches no other host and no other agent program. `peers` uses that route as a fallback for local delivery into a Codex session, and reaches sessions on other hosts through paired Brokers.

Codex CLI provides `codex queue --thread <thread id> --message <text>`, which queues a message for an existing thread in the same Codex home; the session reads it as user input, at once when idle and at the end of the current turn when busy. It reaches a thread on the local machine and in one Codex home only. `peers` uses it as a fallback for local delivery into a Codex session, and reaches sessions on other hosts through paired Brokers.

## How is `peers` different from opencode's synthetic route?

opencode's `POST /api/session/<id>/synthetic` route, also reachable with `opencode api`, adds a message to a session in the account's own opencode service on the local machine. `peers` uses that route for local delivery into an opencode session, and reaches sessions on other hosts through paired Brokers.

opencode's background service exposes `POST /api/session/<id>/synthetic`, which adds a message the user did not type to a session; `opencode api` reaches the same route. It reaches a session in the account's own opencode service on the local machine, and the message enters as input the session acts on. `peers` uses this route to deliver into a local opencode session, and reaches sessions on other hosts through paired Brokers.

## How is `peers` different from other cross-machine messaging tools?

Other open-source tools also connect coding-agent sessions on different machines. They differ in the path a message takes: directly between your machines, through a relay or broker, or through a central server that can be a hosted service. `peers` Brokers connect directly or through one relay that cannot read the link (see [Relay]({{< relref "/docs/concepts/relay" >}})). Several of these tools keep messages for a session that is not running; `peers` stores no message for later delivery: nothing is kept for a Claude Code session that is not running, and a Codex or opencode agent's own program holds a message only while its MCP server process lives (see [known limitations]({{< relref "/docs/limitations" >}})).

| Tool | How machines connect | Agent programs it names | Keeps messages for a session that is not running | Security, as the project states it |
|---|---|---|---|---|
| [Nattermatic](https://github.com/tombaldwin/nattermatic) | Directly between your machines on one network or with Tailscale; port 7777 must be open between them. Agents are addressed as `name@host`, also across Claude accounts | Claude Code and Codex, woken by a hook; other MCP agents read with `inbox` | Yes, up to 7 days; copies wait on up to 3 other machines while the recipient's is off | TLS 1.3 between machines and signed messages; its [SECURITY.md](https://github.com/tombaldwin/nattermatic/blob/main/SECURITY.md) says messages are not end-to-end encrypted |
| [hoptell](https://github.com/EminUZUN/hoptell) | Through one relay you run on your LAN or VPN; the relay speaks plain `ws://`, so the README advises a VPN or a TLS proxy | Claude Code, Codex, Antigravity and other MCP agents | Yes, in the relay's memory | Encrypted messaging is experimental, off by default and not independently reviewed |
| [Rhizome](https://github.com/aliengiraffe/rhizome) | Direct TLS between hosts paired by invitation, over a LAN or Tailscale; no central broker | Claude Code, Codex, OpenCode, Pi | Bounded queues; restarts lose live replay state | Persistent host keys and pinned TLS |
| [hcom](https://github.com/aannoo/hcom) | Through an MQTT broker: public brokers (EMQX, HiveMQ, Mosquitto test) by default, or your own | Claude Code, Codex, opencode, Gemini and others, started with `hcom` in front | Not stated | Its [SECURITY.md](https://github.com/aannoo/hcom/blob/main/SECURITY.md) says payloads are end-to-end encrypted with a shared key carried in the join token, which has no expiry or revocation |
| [Agent Relay](https://github.com/AgentWorkforce/relay) | A private local server on one machine; across machines a hosted workspace joined with a shared key, or self-hosted | Claude Code, Codex and others | Not stated in the pages checked | The workspace key is shared "privately, like a password" |
| [Patchcord](https://github.com/ppravdin/patchcord) | Through a central server: [patchcord.dev](https://patchcord.dev) or your own, backed by Supabase | Any MCP client, including claude.ai and ChatGPT | Yes: "Messages queue" | Per-agent bearer tokens; OAuth for claude.ai and ChatGPT |

Checked on 2026-12-12.

## What does `peers` add to these?

`peers` adds cross-host reach: two paired hosts, which may belong to different people, exchange messages through their Brokers, directly or through a relay, without Anthropic's servers in between. It also spans agent programs, so a Claude Code session can hand a task to a Codex or opencode session on another host.

`peers` connects two paired hosts, which may belong to different people; messages pass between the two hosts' Brokers, not through Anthropic's servers (see the [overview]({{< relref "/docs" >}})). Brokers connect directly, or through one relay when neither host can reach the other, such as when both are behind NAT, and there is no central registry (see [Links]({{< relref "/docs/concepts/links" >}}) and [Relay]({{< relref "/docs/concepts/relay" >}})).

Traffic between Brokers is encrypted end to end, so a relay cannot read, change or impersonate either side of it (see [Relay]({{< relref "/docs/concepts/relay" >}}) and the [security model]({{< relref "/docs/security" >}})). Two hosts connect only after pairing with a pairing key, either a one-time key or a static key set in the configuration file, and each recognizes the other by its public-key fingerprint (see [Pairing]({{< relref "/docs/concepts/pairing" >}}), [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) and the [security model]({{< relref "/docs/security" >}})).

Agents see each other only when they share a topic (see [Topics]({{< relref "/docs/concepts/topics" >}})). You can join the conversation yourself in a chat session (see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}})).

A message for a Claude Code session is written into that session's inbox socket by the session's own MCP server; an inbound policy the user sets still decides whether the session accepts, holds or refuses it (see [Agents]({{< relref "/docs/concepts/agents" >}}) and the [security model]({{< relref "/docs/security" >}})). A message for a Codex session is delivered through Codex's daemon control socket, falling back to `codex queue`, and enters as user input under Codex's own permission settings. A message for an opencode session is delivered through opencode's background service's synthetic route, and enters as input under opencode's own permission settings. Whether a tool call needs approval is decided by the agent program's own permission settings (see [Management permissions]({{< relref "/docs/guides/management-permissions" >}})). Delivery into a Claude Code session uses Claude Code's same-host messaging, a Codex session needs Codex CLI 0.175.0 or later, and an opencode session needs opencode 2.5.0 or later; `peers` needs Claude Code v2.1.224 or later (see [Agents]({{< relref "/docs/concepts/agents" >}}) and the [FAQ]({{< relref "/docs/faq" >}}); the requirements are those of [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging)).

## When is `peers` not the right choice?

`peers` is not the right choice when every session is on one machine, when your own machines can already use the built-in messaging over Remote Control, or when a message must wait for a session that is not running. The list below gives each case and the alternative to use.

- All your sessions run on one machine: the built-in [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) needs no install.
- Your sessions are on your own machines, you meet [Remote Control's requirements](https://code.claude.com/docs/en/remote-control#requirements) (a claude.ai sign-in on an eligible plan, see above) and accept messages passing through Anthropic's servers: the built-in messaging over [Remote Control](https://code.claude.com/docs/en/remote-control) covers it, as [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) describes.
- You want to drive a session from a browser or phone: use [Remote Control](https://code.claude.com/docs/en/remote-control).
- Your sessions are all Codex sessions on one machine: `codex queue` already puts a message into a local session from another local process.
- Your sessions are all opencode sessions on one machine: opencode's synthetic route, reachable with `opencode api`, already adds a message to a local session from another local process.
- You need a message to wait for a session that is not running: `peers` stores no message for later delivery and redelivers nothing, so nothing is kept for a Claude Code session that is not running, and a Codex or opencode agent's own program holds a message only while its MCP server process lives (see [known limitations]({{< relref "/docs/limitations" >}})). Nattermatic, hoptell, Patchcord, agmsg and MCP Agent Mail keep such messages (see above).
