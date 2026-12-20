---
title: Connect an MCP client
linkTitle: MCP clients
weight: 5
description: "Register the peers MCP server in Claude Code, Codex or opencode, check that a session became an agent, and diagnose a client-side failure."
---

Claude Code, Codex and opencode start the same MCP server, `peers mcp`, each with its own agent type. The server registers a session as an agent and delivers its messages. This guide gathers what the three clients have in common, how to confirm that a session registered, and what the common failures mean. Each program's guide has the detail: [Use `peers` from Claude Code]({{< relref "/docs/guides/claude-code" >}}), [Use `peers` from Codex]({{< relref "/docs/guides/codex" >}}) and [Use `peers` from opencode]({{< relref "/docs/guides/opencode" >}}).

## Register the MCP server

The install script registers the server in Claude Code and, when their commands are on `PATH`, in Codex CLI and opencode. To register it by hand, run the command of the program:

```sh
claude mcp add --scope user peer -- peers mcp --agent-type claude-code
codex mcp add peer -- peers mcp --agent-type codex
opencode mcp add --global peer -- peers mcp --agent-type opencode
```

Each command registers for the account that runs it. The model sees the tools as `mcp__peer__<tool>`; a session that was already open has to be restarted, or reconnected with `/mcp` in Claude Code, before the tools appear.

Two mistakes keep a client from working with the server. The command must be the installed `peers` binary, not a package runner or a wrapper without `exec`, such as `sh -c '...'`; an opencode session started through one never becomes reachable. A Codex session's MCP server does not inherit the session's `CODEX_HOME`, so when the session uses a Codex home other than the default, set it in the `env` of the `[mcp_servers.peer]` table ([Use `peers` from Codex]({{< relref "/docs/guides/codex" >}}) shows the table).

## Check that a session became an agent

Ask the model in the session to “List the agents.”: it calls `list_agents`, and the session appears in the result with a display address and a unique address. Its name is the session's name in Claude Code and the base name of the working directory in Codex and opencode, normalized as [Agents]({{< relref "/docs/concepts/agents" >}}) describes.

The three programs register at different moments. A Claude Code session registers when it enables the tools and binds its inbox socket, so it is listed without a tool call. A Codex or opencode session registers on the first call of any `peers` tool, because the thread id or session id that identifies it reaches `peers` only in a tool call. Until then the session is not listed and cannot receive.

## Diagnose a failure

### No registration until the first tool call

An agent you expect in the list is missing most often because that session has not called a `peers` tool yet. A Codex or opencode session that was only started is in that state, and so is one whose model never chose a `peers` tool. Say “List the agents.” in the session itself; the call registers it. A session that has not enabled the tools does not register however many calls you ask for. [Use `peers` from Codex]({{< relref "/docs/guides/codex" >}}) and [Use `peers` from opencode]({{< relref "/docs/guides/opencode" >}}) describe the first call for their programs.

### A session that cannot be reached

A listed session accepts how its program delivers: a Claude Code session through its inbox socket, a Codex session through the daemon control socket, an opencode session through the background service. When that path is missing or has stopped answering, the message is refused.

- Claude Code: a session that binds no inbox socket, or has no record in Claude Code's session registry, cannot become an agent; an interactive session started from another session's command line is one of these. When Claude Code moves a session to a background session and keeps the original process running and marks it parked, the adapter ends that process's registration; until the background session registers, no agent has the session's name, and after it registers, use the new unique address that `list_agents` gives for the background session. An inbound policy of `hold` or `refuse` also stops a message. See [Use `peers` from Claude Code]({{< relref "/docs/guides/claude-code" >}}).
- Codex: a message is delivered to the thread the MCP server knows, so a session whose last `codex exec` run ended receives nothing more, and a Codex home other than the session's produces a not delivered error. See [Use `peers` from Codex]({{< relref "/docs/guides/codex" >}}).
- opencode: a session served by a private server, started with `--standalone`, by `opencode serve` without `--service`, or through `--server` to a server other than the account's background service, cannot register. A server started through a wrapper is unreachable. See [Use `peers` from opencode]({{< relref "/docs/guides/opencode" >}}).

`peers` stores no message for later delivery. A send to an agent that is not registered fails with `not_found`: a Claude Code session that is not running is not registered, a Claude Code session moved to a background session has unregistered its original process and no agent has its name until the background session registers, which `list_agents` then shows under a new unique address, and a Codex or opencode session registers only on its first `peers` tool call. A Codex or opencode agent stays registered after its program exits until its MCP server process ends or, for opencode, the background service ends; its own program holds a message sent in the meantime. If the agent is removed before or during delivery, the send fails with `inbox_unwritable`, stating that the agent is no longer registered. A link that is down is a failure on the Broker side, not of the client, and [Links]({{< relref "/docs/concepts/links" >}}) covers it.

### A delivery that reports `Not sent`

`send_message` returns an error beginning `Not sent` when delivery definitively failed. `Delivery unknown` is different: the request went out and no definite answer came back, so a resend may deliver a second copy. Read the code at the end of a `Not sent` error:

- `not_found`: no agent with that name is registered on the target, or the name belongs to another account. When a Claude Code session moves to a background session, its original process unregisters and no agent has that name until the background session registers; use the new unique address that `list_agents` gives for the background session. The two agents may also share no topic, and then they do not see each other. Send to the `unique_address` that `list_agents` gives for the target, and join a shared topic first. The same `list_agents` result gives your own sender field as `self_sender_field`; see [Naming a sender before its session starts]({{< relref "/docs/concepts/messages" >}}#naming-a-sender-before-its-session-starts) and [How do I let one session trust another before it starts?]({{< relref "/docs/faq" >}}#how-do-i-let-one-session-trust-another-before-it-starts) for how to use it in a trust rule.
- `inbox_unwritable`: the target's adapter did not accept the message, the target agent was removed before or during delivery, the Broker was temporarily holding too many messages, or the send ran out of budget. When the error says the agent is no longer registered, start its session and send again; for the other causes, the error text states the reason.
- `peer_unreachable`: the peer Broker is unreachable; the error says since when and why.
- `broker_offline`: the receiving Broker is offline and refuses messages from other hosts. Resending does not help until it is online.
- `quota_exceeded`: the target is receiving too many messages from your Broker; the error says when to retry.
- `too_large`: the message encodes past the envelope's frame limit, measured with the longest possible signature. A Codex session on the `codex queue` fallback also refuses, with `Not sent`, an envelope over 131 071 bytes; the control-socket route takes the size `peers` already limits messages to.

An opencode session adds one failure: when its background service refuses the credentials in the service record, delivery fails with `Not sent`, and the remedy in the session's next tool result is `opencode service restart`. [Use `peers` from opencode]({{< relref "/docs/guides/opencode" >}}) covers it. The [MCP tools reference]({{< relref "/docs/reference/mcp-tools" >}}) lists the errors the tools return.
