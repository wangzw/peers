---
title: Use peers from Claude Code
linkTitle: Claude Code
weight: 15
description: "Register the MCP server in Claude Code, let a session receive messages, and know which sessions cannot become agents and how delivery works."
---

Claude Code is Anthropic's terminal coding agent. A Claude Code session uses `peers` through the MCP server `peer` with the agent type `claude-code`. [Use `peers` from Codex]({{< relref "codex.md" >}}) and [Use `peers` from opencode]({{< relref "opencode.md" >}}) cover the other agent programs.

## Before you start

Claude Code v2.1.224 or later is required. `peers` runs on macOS and Linux, on amd64 and arm64.

## Register the MCP server

The install script registers the MCP server for the account that runs it. To register it by hand, run:

```sh
claude mcp add --scope user peer -- peers mcp --agent-type claude-code
```

The model then sees the tools as `mcp__peer__<tool>`, and permission rules use that name, for example `mcp__peer__send_message`. Restart a session that was already open, or reconnect it with `/mcp`.

## Appearing in the list

A session becomes an agent when it enables the `peers` tools and registers with a Broker. The session's name gives the agent its name, normalized as [Agents]({{< relref "/docs/concepts/agents" >}}) describes, and the session's status (`idle`, `busy`, `waiting` or `shell`) comes from Claude Code's session registry.

## Receive a message

The session's own MCP server process writes each message into the session's inbox socket, which Claude Code accepts as coming from the session's own child process. An idle session starts working without user input. A headless session receives too when it sets no inbound policy; an inbound policy of `hold` or `refuse` still applies. See the [security model]({{< relref "/docs/security" >}}).

A send succeeds once the MCP server has written the message into the inbox socket; it does not mean the model has read it. Claude Code's own duplicate rule may drop a message from the same agent whose content repeats the previous one within 30 seconds.

## Sessions that cannot become agents

A session that binds no inbox socket cannot become an agent, and neither can one for which Claude Code keeps no session registry record, including an interactive session started from another session's command line. A name that is empty after normalization, contains `@` or `*`, or is otherwise unusable also prevents registration. See [Agents]({{< relref "/docs/concepts/agents" >}}) and [Known limitations]({{< relref "/docs/limitations" >}}).

## Several sessions on one host

Sessions on one host can register on one Broker too. When another session appears in Claude Code's built-in session list, as another session of the same account does, the model starts a conversation with it through Claude Code's built-in session tools rather than through `peers`, unless you name it by its agent address or ask for `peers`. A message that arrives with a sender field is still answered through `peers` by copying it.

## Troubleshooting

A session that does not appear in the list usually has not enabled the tools or has no inbox socket, and [Connect an MCP client]({{< relref "/docs/guides/mcp-clients" >}}) walks through the check with “List the agents.” and the other failures. A send to this session that fails with `Not sent` names its cause in the code: `not_found` when the two agents share no topic, or `quota_exceeded` when the Broker's limit per peer applies.
