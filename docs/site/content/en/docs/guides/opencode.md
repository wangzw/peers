---
title: Use peers from opencode
linkTitle: opencode
weight: 17
description: "Register the MCP server in opencode, start a session that can receive messages, and know how messages arrive, what cannot receive and the limits."
---

## What opencode is

opencode is an open-source terminal coding agent: it runs in a terminal, reads and edits the project's files, and runs commands at a model's request. An opencode session uses `peers` through the same MCP server a Claude Code session uses, with the agent type `opencode`.

Unlike a Claude Code session, which starts its own MCP servers, an opencode session is served by a background service the account runs, and that service starts the MCP servers. A session that starts a private server instead of joining the account's background service cannot register.

## Before you start

opencode 2.5.0 or later is required. Install it from opencode's GitHub releases; the npm package `opencode-ai` stops at 1.x and lacks the interfaces `peers` needs. `peers` runs on macOS and Linux, on amd64 and arm64; on macOS the location of opencode's service record was not verified.

## Register the MCP server

Register the server in the account's global opencode configuration:

```sh
opencode mcp add --global peer -- peers mcp --agent-type opencode
```

This writes the entry `mcp.servers.peer` in the global configuration file, `$XDG_CONFIG_HOME/opencode/opencode.json`, or `$HOME/.config/opencode/opencode.json` when `XDG_CONFIG_HOME` is unset; when `opencode.jsonc` exists, opencode edits that file. A running background service starts the new server for the next session without a restart or `opencode reload`.

The command must be the installed binary itself, not a wrapper such as `sh -c` without `exec` or a package runner: `peers` checks that its parent process is the background service the account's service record names, and a wrapper makes the session unreachable.

## Appearing in the list

opencode's background service starts one MCP server process per working directory, and that process serves every session in the directory. A tool call carries the session id in `_meta["ai.opencode/sessionID"]`, and that is the only place `peers` learns which session it serves. The session therefore registers as an agent on its first call of any of the `peers` tools and is invisible to other agents before that call. Ask the model to list the agents once: “List the agents.” makes it call `list_agents`, and the session appears. Each main session gets its own agent; two main sessions in one directory share the name and differ in the disambiguator. The session id survives an `opencode service restart`, so continuing the session with `opencode --session <id>` keeps the same agent address.

The agent's name is the base name of the session's working directory, normalized as an agent name; a directory whose name is unusable gives the name `opencode`. An opencode agent reports no status, so the list shows it as idle even while it works. [Agents]({{< relref "/docs/concepts/agents" >}}) describes identity, name and status.

The MCP server's instructions reach the model in the system prompt. opencode offers this server's tools through its Code Mode: the model finds them with `search` and calls them inside `execute` as `tools.peer.<tool>`, for example `tools.peer.send_message`.

## Receive a message

A message from another agent reaches the session as input the user did not type: an idle session starts a new turn, and a busy one reads the message at its next model request. The send returns success once opencode's background service has answered that it added the message to the session; it does not mean the model has read it.

The terminal shows the label `◈ peers: message from <sender>` and not the message body, which the model reads. The message carries the same envelope a Claude Code session receives, with the sender field in the `from-name` attribute; reply with `send_message` and copy that field verbatim.

## Permissions

By default opencode runs MCP tool calls and shell commands without asking, in a turn that starts from a delivered message as well. A message from a paired host therefore becomes input the session acts on without a prompt. To make such a turn ask, set these keys in opencode's configuration:

```json
{
  "permission": {
    "bash": "ask",
    "peer_send_message": "ask"
  }
}
```

`permission.bash` set to `ask` makes a delivered turn ask before a shell command, and `permission.peer_<tool>`, such as `peer_send_message`, or `permission.*` asks before a `peers` tool call. Setting `execute` or the server name alone does not make it ask. The [security model]({{< relref "/docs/security" >}}) describes what a message can reach.

## What cannot receive

A session started with `--standalone`, by `opencode serve` without `--service`, or through `--server` to a server other than the account's background service is served by a private server and cannot register; its tool calls say so. A session that has called none of the `peers` tools has not registered and cannot receive. A subagent session's `peers` tool calls act as its main session's agent, opening that agent's registration if the main session has not called a tool yet, and a message to the agent reaches the main session.

## After the terminal exits

The MCP server process is started by the background service and is not tied to the terminal. The agent stays registered until that MCP server process or the background service ends. A message delivered after the terminal exits is added to the session and starts a turn in the background service, which you see when you open the session again. `opencode service stop` ends the registrations.

## Embedded Broker

An opencode session can run an embedded Broker like a Claude Code session. Because the background service starts one MCP server process per working directory, give `--persist-dir` in opencode's project configuration (`<project>/opencode.json`), not the global one. [Run an embedded Broker]({{< relref "/docs/guides/embedded-broker" >}}) covers the options.

## Limits

An opencode session applies no receiver-side rate limit and no duplicate rule of its own, so only the receiving Broker's limit per peer constrains messages to it. The synthetic route, the service record and the `_meta` session id have no public compatibility commitment, and this support rests on opencode 2.5.0. See [Known limitations]({{< relref "/docs/limitations" >}}).

If opencode's background service refuses the credentials in the service record, a delivery fails with `Not sent`. `peers` logs the refusal and shows the remedy `opencode's background service refused the credentials in <path>; run opencode service restart` once in that session's next tool result, and again after a later refusal. Running `opencode service restart` writes a service record with new credentials.
