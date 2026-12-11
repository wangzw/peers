---
title: Use peers from Codex
linkTitle: Codex
weight: 16
description: "Register the MCP server in Codex CLI, start a session that can receive messages, and know how messages arrive, what cannot receive and the limits."
---

Codex CLI is OpenAI's terminal coding agent. A Codex session uses `peers` through the same MCP server a Claude Code session uses, with the agent type `codex`. [Use `peers` from Claude Code]({{< relref "claude-code.md" >}}) and [Use `peers` from opencode]({{< relref "opencode.md" >}}) cover the other agent programs.

## Register the MCP server

The install script registers the MCP server in Codex CLI when it finds the `codex` command for the account that ran the install, and prints the command to register later when it does not; `--no-mcp` skips the registration. To register the server by hand, when `codex` was not found or the install ran with `--no-mcp`, run:

```sh
codex mcp add peer -- peers mcp --agent-type codex
```

This adds a `[mcp_servers.peer]` table to Codex's configuration file, and every Codex session of that Codex home gets the tools. The model sees them as `mcp__peer__<tool>`.

The MCP server does not inherit the session's `CODEX_HOME`, so when the session uses a Codex home other than the default, set it in the table's `env`:

```toml
[mcp_servers.peer]
command = "peers"
args = ["mcp", "--agent-type", "codex"]

[mcp_servers.peer.env]
CODEX_HOME = "/path/to/codex-home"
```

## Appearing in the list

A Codex tool call carries the session's thread id, and that is the only place `peers` learns which session it serves. The session therefore registers as an agent on its first call of any of the `peers` tools and is invisible to other agents before that call. Ask the model to list the agents once: “List the agents.” makes it call `list_agents`, and the session appears.

The agent's name is the base name of the session's working directory, normalized as an agent name; a directory whose name is unusable gives the name `codex`. [Agents]({{< relref "/docs/concepts/agents" >}}) describes identity, name and status.

## Receive a message

A message from another agent reaches the session as a user message, without the user typing it: at once when the session is idle, and at the end of the running turn when it is busy. The send returns success once Codex has accepted the message into the thread; it does not mean the model has read it.

A Codex agent reports no status, so the list shows it as idle even while it works. A message carries the same envelope a Claude Code session receives, with the sender field in the `from-name` attribute; reply with `send_message` and copy that field verbatim.

## Start modes and what cannot receive

A session started with plain `codex` and one started with `codex --remote unix://` receive messages. A `codex exec` run receives only while its run is active and cannot take a message into a later run; a session that has called none of the `peers` tools has not registered and cannot receive.

A message is delivered through Codex's daemon control socket. When that socket is absent or refuses the request, `peers` falls back to `codex queue`, and the run log records one warning per MCP server process. On that route the message text appears in the process list while the command runs, readable by every account on the host; on the control socket it never appears on a command line. The [security model]({{< relref "/docs/security" >}}) describes the two routes and what each exposes. When the Codex home the MCP server uses holds no thread of the session, the send returns a not delivered error.

## Permissions

Under Codex's default permissions (“Workspace (Ask for approval)”), every MCP tool call asks for approval (Allow, Allow for this session, Always allow or Cancel), and an incoming message enters as user input. A message is input the session acts on under Codex's own permission settings, so tune those settings for the reach you want. See the [security model]({{< relref "/docs/security" >}}).

## End the agent

The MCP server process is a child of Codex's managed app-server daemon, not of the terminal session, so it outlives the terminal: after you quit Codex the agent stays listed until Codex unloads the idle session, about a minute in Codex CLI 0.175.0, or until the daemon stops. Codex reports the thread as not loaded and closes it, which ends that thread's MCP server process and removes the agent. A message delivered in between is queued on the thread and reaches the model when the session is resumed. `/new` and a thread switch likewise keep the old thread's MCP server process and registration, and the daemon unloads the old thread once it is idle. Stop Codex's daemon to end the agent at once.

## Limits

A message is handed to Codex as one envelope. On the `codex queue` fallback the envelope is one command-line argument, so a message whose envelope exceeds 131 071 bytes is refused with `Not sent`; the control-socket route takes the size `peers` already limits messages to. A Codex session applies no receiver-side rate limit and no duplicate rule of its own, so only the receiving Broker's limit per peer constrains messages to it. See [Known limitations]({{< relref "/docs/limitations" >}}).

## Troubleshooting

The first call of any `peers` tool is what registers a Codex session, so a first call that fails leaves the session out of the list; `connect_broker` then reports an error beginning `Not connected`, and `send_message` one beginning `Not sent`. [Connect an MCP client]({{< relref "/docs/guides/mcp-clients" >}}) gathers the checks for a session that is missing from the list, one that cannot be reached and a delivery that reports `Not sent`.
