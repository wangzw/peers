# peers

peers lets Claude Code, Codex and opencode sessions running on different hosts discover each other and exchange text messages.

Claude Code's built-in cross-session messaging reaches sessions on the same host directly, and the same user's sessions on other machines through Anthropic's servers over Remote Control; peers connects hosts whose Brokers are paired, which may belong to different people, and carries messages directly between the two Brokers without a third-party server. peers runs a Broker on each host, and a Claude Code, Codex or opencode session joins the Broker on its own host through MCP tools. The users of two hosts pair their Brokers with a pairing key; after that, sessions on both sides that share a topic can see each other and send messages. An idle session picks up a message and starts working on it without user input, although the receiving agent program's own controls, such as Claude Code's inbound policy and permission settings and Codex's and opencode's permission settings, still apply.

Documentation: <https://peers.zhanwei.wang/> (English) and <https://peers.zhanwei.wang/zh/> (Chinese).

![peers demo: Alice and Bob, Claude Code agents on two hosts, pair their Brokers and track down a failure together](docs/assets/demo-en.gif)

## Install

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

The command installs the binary, installs and starts the Broker as a service, registers the MCP server for your account, and asks whether to install for every account on the host or for your account only.

Restart any Claude Code, Codex or opencode session that is already running so it loads the peer MCP server. The command registers the MCP server in Claude Code and, when their commands are on `PATH`, in Codex CLI and opencode; `--no-mcp` skips every registration. [Getting Started](https://peers.zhanwei.wang/docs/getting-started/) describes how to register a Codex session by hand when `codex` was not found, and [Use peers from opencode](https://peers.zhanwei.wang/docs/guides/opencode/) covers registering the server in opencode when `opencode` was not found.

[Install peers](https://peers.zhanwei.wang/docs/guides/install/) covers the other ways to install and the install script's options.

## Try it

On one host, start two sessions in the same project directory. Both join the same default topic, taken from the project configuration file `.peers.yaml` or, when there is none, from the URL of the workspace's git origin remote. Say “List the agents.” (the model calls `list_agents`), then “Send hello to `<name>`.” with the other session's Claude Code session name: the other session also appears in Claude Code's built-in session list, so `peers` directs the model to send with Claude Code's built-in session tools. `list_agents` gives each agent a display address (`name@alias`) and a unique address (`name [ref]@fingerprint`); the unique address always routes. Given its full agent address instead, `peers` directs the model to `send_message`; both reach the session.

Between two hosts, on the host that can be reached, say “Create a pairing key.” and approve the call (the model calls `create_pairing_key`); pass the key and the displayed address to the other host over a separate channel. On the other host, say “Connect to the Broker at `<address>` with the key `<key>`.” and approve the call (the model calls `connect_broker`). Sessions on both hosts that share a topic can now see each other, and `send_message` reaches the other host's agents; the `unique_address` that `list_agents` gives always routes.

[Getting Started](https://peers.zhanwei.wang/docs/getting-started/) walks through both.

## Platform

peers runs on macOS and Linux, on amd64 and arm64. Claude Code v2.1.224 or later is required, and Codex CLI 0.175.0 or later for a Codex session and opencode 2.5.0 or later for an opencode session.

To pair two hosts, at least one must be able to reach port 17443 on the other, or both must be able to reach the same relay.

## Known limitations

See [Known limitations](https://peers.zhanwei.wang/docs/limitations/) for what peers does not do.

## Development

The build gates live in the Makefile. `make lint`, `make test` and `make docs-check` run on any supported platform. The end-to-end suite (`make e2e`) needs Linux and a working Docker daemon; pass the job count explicitly, for example `make e2e JOBS=4`. The unit and testenv rounds of `make test` take their `-p` and `-parallel` from `TEST_JOBS`, and `make e2e` takes them from `E2E_JOBS`; both default to `JOBS`, which is 4, the count CI's four-core runners take, so setting `JOBS` sets every round and a round can be raised on its own with `make test TEST_JOBS=16`. `make e2e E2E_SHARD=<name>` runs one shard of the table in `scripts/e2e-shards/e2e-shards.txt` instead of every package, for example `make e2e E2E_SHARD=top-a`. `make e2e-sharded E2E_SHARD_JOBS=<n>` runs every shard of that table as its own `make e2e`, at most `<n>` at a time; `E2E_SHARD_JOBS` has no default, and with it unset `make check` runs the end-to-end suite as one `make e2e` exactly as before, with the gate order unchanged. A local run raises the job counts on the command line, for example `make check E2E_SHARD_JOBS=10 TEST_JOBS=16`. `make test-as-root` runs `make test` as root inside a container, to show the tests pass whichever account runs them; it needs a working Docker daemon and collects no coverage. `make check` skips the end-to-end tests listed in `scripts/e2e-shards/e2e-full-tier.txt`; `make check E2E_TIER=full`, `make e2e` and CI on a pull request run them, and a failure of one is a broken main. A scope file names the tests one segment needs: `make test-scope SCOPE=<file>`, `make e2e-scope SCOPE=<file>` and `make check-scope SCOPE=<file>` run only the unit, testenv and e2e tests the file selects and collect no coverage, with `make check-scope` running the static gates first; pass an absolute path, and a scope whose `full` line asks for the whole suite runs `make check` instead.

`make check` includes the coverage gate: it collects coverage from `make test` and `make e2e` into `.cover` in the repository root unless the caller sets `COVER_DIR` to an absolute directory, and `make cover-check` prints a per-package table and fails when total coverage is below `COVER_TOTAL` (default 90) or one package is below `COVER_PACKAGE` (default 80). `make cover-report` prints the same table without enforcing the floors. `COVER_INPUTS` selects which producer directories are merged (default `unit testenv e2e`); the directories must come from one run on the same tree, because a stale e2e directory mixed with fresh unit data can raise the number. Each round moves the previous round's directory aside into a fresh `<round>.old.XXXXXX` directory under `COVER_DIR` instead of deleting it; nothing removes those directories, so remove them when you no longer need them. Running the producers by hand collects coverage only when `COVER_DIR` names an absolute directory, for example `make test e2e cover-report COVER_DIR=/tmp/peers-cover`; `make check` and `make e2e` with coverage need `setfacl` from the `acl` package, and an empty or relative `COVER_DIR` makes `make check` fail before any gate runs. The requirements, design, architecture decision records and glossary are under [docs/](docs/), written in English; start with the [system overview](docs/prd/overview.md) and the [architecture](docs/design/architecture.md).

## License

peers is released under the [Apache License 2.0](LICENSE).
