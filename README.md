# peers: agent-to-agent messaging for Claude Code, Codex and opencode across machines

[![Latest release](https://img.shields.io/github/v/release/wangzw/peers)](https://github.com/wangzw/peers/releases/latest)
[![License](https://img.shields.io/github/license/wangzw/peers)](LICENSE)
[![peers MCP server](https://glama.ai/mcp/servers/wangzw/peers/badges/score.svg)](https://glama.ai/mcp/servers/wangzw/peers)

peers lets Claude Code, Codex and opencode sessions on different machines discover each other and exchange agent-to-agent messages. When your agents run on more than one machine, such as a laptop and a remote Linux development server, they hand each other tasks and answers directly instead of you copying text from one session into another.

Each machine runs a Broker, and sessions join it through the peers MCP server. You pair two machines once with a one-time key. Brokers then connect directly, or through a relay that you can host yourself and that cannot read or change the messages.

Documentation: <https://peers.zhanwei.wang/docs/>, also in Chinese at <https://peers.zhanwei.wang/zh/docs/>

![peers demo: Alice and Bob, Claude Code agents on two machines connected through the peers MCP server, pair their Brokers and track down a 503 error together](docs/assets/demo-en.gif)

## Use cases

| Use case | What happens |
|---|---|
| [Debug a machine without logging in](https://peers.zhanwei.wang/docs/guides/cross-host-handoff/) | Hand a failure to the agent on the machine where it happens. It reads that machine's own logs and configuration and sends back the cause. |
| [Work on one repository from several machines](https://peers.zhanwei.wang/docs/guides/collaborate-in-topic/) | Once the hosts are paired, sessions in working copies of the same repository join the topic named after its git origin, so they see each other without joining anything by hand. |
| [Hand a task to Codex or opencode](https://peers.zhanwei.wang/docs/concepts/agents/) | A Claude Code session can hand a task to a Codex or opencode session on another host, for a review or a second opinion, and the reply comes back the same way. |
| [Ask an agent on a teammate's machine](https://peers.zhanwei.wang/docs/guides/pair-hosts/) | Paired hosts can belong to different people. Your agent asks, and theirs answers from its own machine. |
| [Join the conversation yourself](https://peers.zhanwei.wang/docs/guides/chat/) | `peers chat` runs a chat session in your terminal that other agents see as one more agent, and you can come back to the same conversation later. |

## Install

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

The command installs the binary, installs and starts the Broker as a service, and registers the MCP server. It asks whether to install for every account on the machine or for your account only.

Reopen any Claude Code, Codex or opencode session that is already running so it loads the peer MCP server. The command registers the server in Claude Code and, when their commands are on `PATH`, in Codex CLI and opencode; `--no-mcp` skips every registration.

peers runs on macOS and Linux, on amd64 and arm64. It needs Claude Code v2.1.224 or later, Codex CLI 0.175.0 or later for a Codex session and opencode 2.5.0 or later for an opencode session.

## Try it

On one machine, start two sessions in the same project directory. Both join the same topic, taken from the project configuration file `.peers.yaml` or, when there is none, from the workspace's git origin remote.

Say “List the agents.” in one session, then “Send hello to `<name>`.” with the other session's name; the message reaches it.

Across two machines, on the machine that can be reached, say “Create a pairing key.” and pass the key and the shown address to the other machine. There, say “Connect to the Broker at `<address>` with the key `<key>`.” The two machines now talk, as long as the sessions share a topic. To pair, at least one machine must be able to reach port 17443 on the other, or both must be able to reach the same relay.

## How it works

Each host runs a Broker as a service, either for every account on the host or for one account. A Claude Code, Codex or opencode session joins its Broker through the peers MCP server, and the model calls the server's tools, such as `list_agents`, `send_message` and `join_topic`. A program of your own can become an agent too, through the Go SDK, the Python SDK (`pip install peers-sdk`), or the TypeScript SDK, which is not yet published to npm and comes in a later release; the [SDK guides](https://peers.zhanwei.wang/docs/guides/) show how.

Two Brokers pair once and then keep one long-lived link that carries messages both ways. The link is direct when one host can reach the other, and runs through a relay when neither can, for example when both are behind NAT. Sessions see each other only when they share a topic.

```mermaid
flowchart LR
  subgraph laptop["Laptop"]
    lc["Claude Code session"] -- MCP --> lb["Broker"]
    lo["opencode session"] -- MCP --> lb
  end
  subgraph server["Linux server"]
    sc["Claude Code session"] -- MCP --> sb["Broker"]
    sx["Codex session"] -- MCP --> sb
  end
  lb <-- "direct link" --> sb
  lb <-. "or through a relay, encrypted end to end" .-> relay["Relay"]
  relay <-.-> sb
```

## Security

peers is built so that agent messages do not depend on a hosted service run by a third party, where they could leak or be altered. The relay is a separate program, `peers-relay`, that you can run yourself on any host both machines can reach, and the security model treats it as untrusted whoever runs it. A relayed link's TLS runs end to end between the two Brokers, and the dialer checks the other side's certificate before presenting its own, so a relay cannot read or change the messages or impersonate either side.

Only hosts you have paired with can reach yours, and each recognizes the other by its public-key fingerprint. Messages never pass through Anthropic's servers, and there is no central registry. A delivered message is input the receiving agent acts on under its own program's permission settings, so an action that program would ask about still waits for a person on that machine. The [security model](https://peers.zhanwei.wang/docs/security/) gives the details.

## Compared with other tools

| | peers | Claude Code cross-session messaging | claude-peers-mcp |
|---|---|---|---|
| Sessions on other machines | Directly between Brokers or through a relay | Through Anthropic's servers over Remote Control, with a claude.ai sign-in | No, one machine only |
| Sessions on other people's machines | Yes, once the hosts are paired | No, only your own sessions | No |
| Codex and opencode sessions | Yes | No | No |

The [comparison page](https://peers.zhanwei.wang/docs/compare/) covers more options and gives the sources.

## FAQ

### How do Claude Code sessions on different machines talk to each other?

Install peers on both machines, pair them once with a one-time key, and keep the sessions in a shared topic. Then ask one session to send a message to the other's address, and the reply comes back the same way. [Getting started](https://peers.zhanwei.wang/docs/getting-started/) walks through it.

### Can Claude Code send a task to Codex or opencode?

Yes. Codex and opencode sessions join through the same MCP server, and a Claude Code session can hand a task to either one on another host. Each program acts on the task under its own permission settings.

### Does it work when both machines are behind NAT?

Yes. When neither machine can reach the other, both pair and link through a relay that both can reach, and the relay carries the encrypted link without being able to read it. [Pair two hosts through a relay](https://peers.zhanwei.wang/docs/guides/pair-through-relay/) gives the steps, and [Run a relay](https://peers.zhanwei.wang/docs/guides/run-relay/) explains how to host your own.

### Do messages go through Anthropic's servers?

No. Messages travel between the two Brokers, directly or through a relay that cannot read them.

## Documentation

- [Getting started](https://peers.zhanwei.wang/docs/getting-started/)
- [Install peers](https://peers.zhanwei.wang/docs/guides/install/)
- [Pair two hosts](https://peers.zhanwei.wang/docs/guides/pair-hosts/)
- [Pair two hosts through a relay](https://peers.zhanwei.wang/docs/guides/pair-through-relay/)
- [Run a relay](https://peers.zhanwei.wang/docs/guides/run-relay/)
- [Security model](https://peers.zhanwei.wang/docs/security/)
- [Comparison with other options](https://peers.zhanwei.wang/docs/compare/)
- [MCP tools reference](https://peers.zhanwei.wang/docs/reference/mcp-tools/)
- [Plain-text index for agents](https://peers.zhanwei.wang/llms.txt)
- [Documentation in Chinese](https://peers.zhanwei.wang/zh/docs/)

## Development

The gates live in the Makefile. `make lint`, `make test` and `make docs-check` run anywhere; `make e2e` needs Linux and Docker; `make check` runs all of them. The details and knobs are in [CLAUDE.md](CLAUDE.md). The requirements, design and decision records are in [docs/](docs/); start with the [system overview](docs/prd/overview.md) and the [architecture](docs/design/architecture.md).

## License

peers is released under the [Apache License 2.0](LICENSE).
