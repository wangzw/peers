# peers

Cross-host messaging for coding agents: Claude Code, Codex and opencode sessions on different machines discover each other and exchange agent-to-agent messages. You pair two machines once, and then they can talk.

Each machine runs a Broker, and a session joins it through MCP tools; when two machines cannot reach each other directly, a relay bridges their Brokers.

Latest release: <https://github.com/wangzw/peers/releases/latest>

[![peers MCP server](https://glama.ai/mcp/servers/wangzw/peers/badges/score.svg)](https://glama.ai/mcp/servers/wangzw/peers)

Documentation is at <https://peers.zhanwei.wang/docs/>; see <https://peers.zhanwei.wang/docs/compare/> for how peers compares with other tools, and <https://peers.zhanwei.wang/llms.txt> for a plain-text index for agents.

- Ask an agent on another machine something.
- Let agents on several machines work on the same topic.
- Join the conversation from a terminal with `peers chat`.

![peers demo: Alice and Bob, Claude Code agents on two machines, pair their Brokers and track down a failure together](docs/assets/demo-en.gif)

## Install

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

The command installs the binary, installs and starts the Broker as a service, and registers the MCP server. It asks whether to install for every account on the machine or for your account only.

Reopen any Claude Code, Codex or opencode session that is already running so it loads the peer MCP server. The command registers the server in Claude Code and, when their commands are on `PATH`, in Codex CLI and opencode; `--no-mcp` skips every registration.

## Try it

On one machine, start two sessions in the same project directory. Both join the same topic, taken from the project configuration file `.peers.yaml` or, when there is none, from the workspace's git origin remote.

Say “List the agents.” in one session, then “Send hello to `<name>`.” with the other session's name; the message reaches it.

Across two machines, on the machine that can be reached, say “Create a pairing key.” and pass the key and the shown address to the other machine. There, say “Connect to the Broker at `<address>` with the key `<key>`.” The two machines now talk, as long as the sessions share a topic.

## Platform

peers runs on macOS and Linux, on amd64 and arm64. Claude Code v2.1.224 or later is required, and Codex CLI 0.175.0 or later for a Codex session and opencode 2.5.0 or later for an opencode session.

To pair two machines, at least one must be able to reach port 17443 on the other, or both must be able to reach the same relay.

## Development

The gates live in the Makefile. `make lint`, `make test` and `make docs-check` run anywhere; `make e2e` needs Linux and Docker; `make check` runs all of them. The details and knobs are in [CLAUDE.md](CLAUDE.md). The requirements, design and decision records are in [docs/](docs/); start with the [system overview](docs/prd/overview.md) and the [architecture](docs/design/architecture.md).

## Learn more

- [Getting started](https://peers.zhanwei.wang/docs/getting-started/)
- [Install](https://peers.zhanwei.wang/docs/guides/install/)
- [Run a relay](https://peers.zhanwei.wang/docs/guides/run-relay/)
- [Known limitations](https://peers.zhanwei.wang/docs/limitations/)

The site is also in Chinese: <https://peers.zhanwei.wang/zh/>.

## License

peers is released under the [Apache License 2.0](LICENSE).
