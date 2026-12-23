---
title: Run an embedded Broker
linkTitle: Embedded Broker
weight: 19
description: "An embedded Broker runs inside one session's MCP server process, with no Broker installed on the host; it listens on no address, accepts pairing only through a relay, and leaves nothing behind unless you give it a persistence directory, which can be kept in a private git repository for CI."
---

An embedded Broker runs inside the MCP server process of one session and serves that session's agent alone. It listens on no TCP address, offers no local socket to another process, and ends with its MCP server process. No Broker service needs to be installed or started on the host.

A Codex session can run one the same way; its MCP server process can outlive the terminal, as [Use `peers` from Codex]({{< relref "codex.md" >}}) describes.

An opencode session can run one the same way. opencode's background service starts one MCP server process per working directory, so give `--persist-dir` in opencode's project configuration (`<project>/opencode.json`), not the global one: two directories' processes would otherwise share one persistence directory and the second would fail to start. [Use `peers` from opencode]({{< relref "opencode.md" >}}) describes the registration.

## When to use it

Use an embedded Broker on a CI runner, in a container, on a host with no service manager, or for a disposable session: wherever no Broker is installed or running, and installing or starting one is not possible or not wanted. A session that selects an embedded Broker works on a host that has no Broker at all. Several sessions under one account may each run one, and they run alongside the account's user Broker without affecting it.

## Select it in the MCP server configuration

The agent program starts `peers mcp` from the session's MCP server configuration. `--embedded-broker` is the only selector of an embedded Broker. `--persist-dir` names a persistence directory, which must be an absolute path; it may come from the agent program's environment variable expansion of the checkout's path, such as `${PWD}/ci/peers`. Each `--relay` adds one relay entry:

```text
--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]
```

A session that uses a relay and keeps its data across sessions:

```json
{
  "mcpServers": {
    "peer": {
      "command": "peers",
      "args": ["mcp", "--agent-type", "claude-code", "--embedded-broker",
               "--persist-dir", "/home/ci/.peers-embedded",
               "--relay", "ci-relay=relay.example.com:7443"],
      "env": { "PEERS_RELAY_API_KEY_CI_RELAY": "${CI_RELAY_API_KEY}" }
    }
  }
}
```

Write the relay API key only through the agent program's environment variable expansion, as above, never into a configuration file that is committed. A persistence directory stores the name of the variable that holds the key in `P/relays.yaml`, never the key itself. [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp) gives the option syntax, and [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) lists how the tools behave on an embedded Broker.

## A usage error shows only in the MCP server log

A usage error is a misuse the command line shows by itself: a missing or unsupported `--agent-type`, an unknown option or argument, `--persist-dir` or `--relay` without `--embedded-broker` or with `--embedded-broker=false`, a relative or repeated `--persist-dir`, or a malformed `--relay` spec. It exits with code 2 before the MCP handshake. Its text reaches only the agent program's MCP server log, and the session's model sees only that the server's tools are missing. The same command line fails the same way at every start and is corrected only in the MCP server configuration.

A startup failure instead depends on what the process finds when it starts. It reaches every tool call that needs the Broker, as [When the Broker fails to start](#when-the-broker-fails-to-start) describes.

## Relay addresses and entry names

A `--relay` address is the relay's `host` or `host:port`. A missing port means 443. An IPv6 address goes in brackets, with or without a port, as `[::1]` or `[::1]:7443`; an unbracketed IPv6 address is a startup failure that names the entry. An address written without a port and the same address with port 443 name the same relay. An entry name begins with a lowercase letter or digit and continues with up to 31 lowercase letters, digits or hyphens. At most four entries may be set to register.

An entry set to register keeps a relay registration at the relay and advertises this Broker's relay address there, so another Broker can reach it; `register` defaults to true. An entry with `register=false` lets the Broker dial through the relay but registers nothing and advertises no relay address.

## Relay API keys come only from the environment

For an entry given by a `--relay` option, the key is read only from the environment variable `PEERS_RELAY_API_KEY_<NAME>`, where `<NAME>` is the entry name in upper case with `-` replaced by `_`: the entry `ci-relay` reads `PEERS_RELAY_API_KEY_CI_RELAY`. With a persistence directory, the entry is stored in `P/relays.yaml` with `api_key_env` naming that variable, never the key, and the file is written only when the entries differ from what it holds.

An entry stored in a persistence directory names its variable in `api_key_env`; the key is read from that environment variable of the MCP server process. Another variable name is set with `peers relay change <name> --key-env <variable> --dir <P>` between sessions, and is kept while the session gives no `--relay` option. The variables are read once at start and then removed from the process environment, so no child process inherits them. A `PEERS_RELAY_API_KEY_*` variable that names no entry is removed and otherwise ignored.

A directory whose `relays.yaml` stores a relay API key is refused by the session. The error names `peers relay change <name> --dir <P> --key-env <variable>`, which replaces the key with a variable name; `peers relay remove <name> --dir <P>` removes the entry instead. Both work on a directory no session uses. [When the Broker fails to start](#when-the-broker-fails-to-start) quotes the refusal.

A relay API key never appears on the command line, which every account on the host can read in the process list, and an error never quotes a key or a value of a relay spec.

The embedded Broker reaches its relays through the HTTP proxy its MCP server process names, like any other Broker: set `HTTPS_PROXY` (or `https_proxy`) and `NO_PROXY` (or `no_proxy`) in the server's `env` in the MCP configuration, or in the environment Claude Code starts with. It reads them once at start, so a change needs a session restart. [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}) covers the variables and their selection.

## Pairing

An embedded Broker pairs in one of three ways: from the session, from the environment at start as the dialer, or in a single-prompt session that creates a key for the other side.

### From the session

An embedded Broker initiates pairing with `connect_broker` at a direct address or a relay address, and stays the dialer of the link. It accepts pairing only through a relay registration, so `create_pairing_key` fails while it holds none; the error tells the user to get a key from the other host's user through a channel outside peers and then connect with `connect_broker`, and to start the session with a relay set to register if the other Broker is to reach it. [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) gives the text.

The pairing key travels between the two users outside `peers`; no tool and no agent message carries it. A session that only initiates pairing can give its relay entries `register=false`, because pairing through a relay address needs only the entry and its key, not a registration. To accept a pairing, the session needs an entry set to register.

### From the environment at start

This is headless pairing: a session that pairs at start gives the other Broker's address and a pairing key the other side holds, one-time or pre-provisioned static, in `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY`, through the agent program's environment variable expansion as for a relay API key. The address takes the spellings of `connect_broker`. The server process reads both variables and removes them from its environment once read. They are read only with `--embedded-broker`.

After the embedded Broker has started and its relay client is running, it pairs once as the dialer at that address with that key, including the wait for the link, without a tool call. The attempt is skipped when the persistence directory already holds a peer with which this directory initiated pairing with a pairing key at that address; a peer added from its broker card does not count. A job may therefore keep the variables set, provided the runner keeps the directory or the job commits the changed `peers.json`.

A missing or empty variable makes no attempt, and the notice names the variable. The first tool call that starts before the outcome is known waits for the outcome, for at most `link.dial_timeout`, before the tool runs, so a single-prompt session's first call sees it; when the attempt takes longer, that call's result says the pairing is in progress and the outcome comes with the first tool call that ends with a result, and was not cancelled, after both the outcome is known and the waiting call has ended, and later calls never wait. The outcome is reported once: paired with the peer's alias and fingerprint and the link's outcome; already paired at that address, so the key was not used; not paired, with the reason; or not attempted, naming the missing or empty variable. The notice never contains the key, and a failed pairing is not a tool error: the Broker keeps running, `connect_broker` still works, and no retry is made in that run. Without a persistence directory every run pairs again and needs a fresh key the other side still accepts or its pre-provisioned static key, and the other side keeps it as an ephemeral peer.

### In a single-prompt session

In a session that runs a single prompt and is to accept pairing, allow `mcp__peer__create_pairing_key` for the run; for Claude Code, pass it in `--allowedTools`. The session needs a relay entry set to register. The pairing key and the connect prompt appear only in the tool result, so the model shows them in the run's output, which in CI is the job log: create the key with a short `expires_in` and treat the log as holding a secret until the key is used or expires. The session must stay alive until the other side runs `peers broker connect` or calls `connect_broker`, so the prompt has the model wait with a blocking command for at most the key's validity; [Single-prompt runs](#single-prompt-runs) describes how the session waits. The other side needs a relay entry for the relay in the address.

## Ephemeral peers

Without a persistence directory, an embedded Broker declares itself an ephemeral peer in every pairing, as initiator or acceptor. The other side keeps it only in memory, so the peer does not survive that side's restart, and removes it once its link has been down for longer than `link.reconnect_grace`, two minutes by default. A link interruption longer than that removes the peer while the session still runs, and the two sides pair again with a new key. With a persistence directory, the Broker is not ephemeral, and the other side keeps it across its own restart. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) gives the default of `link.reconnect_grace`.

## What is kept on disk

Without `--persist-dir` the embedded Broker writes no file. Its identity key, peers, directory records, name ownership and configuration live only in the memory of the MCP server process, and each start has a new identity.

With a persistence directory P, the Broker creates P with mode 0700 when it is missing and keeps its configuration and data in P and what it records while it runs in `P/state`. In P it keeps its identity key and certificate, its peer relationships in `peers.json`, each peer with the alias its card or the pairing carried, its configuration in `config.yaml` and its relay entries in `relays.yaml`, each mode 0600. The files are readable and writable only by the account running the session. A later session started with P has the same fingerprint and peers, and its link to a peer is restored without a new pairing key. The session running this embedded Broker never sends a file under P, whatever `files.never_send` holds, because the directory holds this Broker's keys and peer table.

`P/state` holds what the Broker records while it runs: `peers-observed.json` with the aliases and addresses it has learned from peers, `directory.json` with directory records, `name-owners.json`, `audit.log` and `lock`, which names the holder. A missing or empty `P/state` loses no identity, configuration, relay entry or peer: the Broker keeps its fingerprint, alias, configuration, relay addresses, peers and roles, shows each peer under the alias `peers.json` recorded when it was added, and loses until it learns them again only the aliases and addresses peers told it later, the directory records, the name-owner table and its audit records.

At start the Broker sets P, `P/state` and its files to `0700` and `0600` when they belong to the account running the session and give the group or others any permission, writing one warning per path; a checkout's `0755` and `0644` modes are repaired this way. P is refused when it is a symbolic link, is not a directory, is owned by another account, or is the data directory of a system or user Broker. A `P/state` that is a symbolic link, not a directory or owned by another account stops the Broker at start; move it aside or remove it, and the next start creates a new one.

State files an earlier release kept directly in P (`directory.json`, `name-owners.json`, `audit.log` and its generations, and the former lock file `lock`) are not read; each start writes one warning per file naming it and `P/state`, and you may move them into `state/` or remove them.

With a persistence directory and no `--relay` option, the relay entries and the variables they name come from `P/relays.yaml`. Each entry holds `api_key_env` naming the environment variable that holds its relay API key and never the key. A `--relay` option replaces every stored entry and is written to `P/relays.yaml` with `api_key_env` naming `PEERS_RELAY_API_KEY_<NAME>`, only when the entries differ from what the file holds; a `relays` section left in `P/config.yaml` is ignored with a warning in the session's log. A stored entry that holds `api_key` refuses the start, and `peers relay change <name> --key-env <variable> --dir <P>` replaces the key with a variable name while no session uses the directory.

P that another holder uses is refused too. The holder is another embedded Broker session or a `--dir` command, and its record in `P/state/lock` names it: when another session holds P, the tool calls give `the persistence directory <P> is in use by the embedded Broker of MCP server process <pid>; start this session with another persistence directory or none`; when a `--dir` command holds it, `the persistence directory <P> is in use by a peers command given --dir, process <pid>; start this session when it ends`; when the record is missing or unreadable, `the persistence directory <P> is in use by another process; start this session with another persistence directory or none`. The lock is a `flock` on the directory P itself.

The lock holds on one host only. A directory copied to another host, for example through a CI cache, is not detected: the two embedded Brokers have one identity, a relay at which both register keeps only the later registration, and the Broker whose registration ended stops using that relay.

## Prepare a persistence directory for CI

A persistence directory can live in a private git repository and travel with a CI job. Prepare it once on any host, with no Broker installed or running and no network access needed:

```sh
mkdir -p /abs/repo/ci
peers-broker init --dir /abs/repo/ci/peers --alias ci-runner
peers relay add r --address relay.example.com:7443 --register=false --dir /abs/repo/ci/peers
peers broker add '<card printed by peers broker card on B>' --role dialer --dir /abs/repo/ci/peers
peers broker card --dir /abs/repo/ci/peers    # carry this line to B
# on B: peers broker add '<that line>' --role acceptor
git -C /abs/repo add ci/peers && git -C /abs/repo commit -m "Add the CI session's peers directory"
```

Here B is the Broker that keeps running and R is its relay. `peers-broker init` creates only the last level of the directory: it creates the directory with mode `0700` when it is missing and its parent already exists, so the example runs `mkdir -p /abs/repo/ci` first; without the parent it fails with `the persistence directory /abs/repo/ci/peers cannot be created: mkdir /abs/repo/ci/peers: no such file or directory`. It generates the directory's identity key and certificate, writes `broker.alias` to `config.yaml` and creates `state/`. `peers relay add` stores the entry for R with `api_key_env` naming `PEERS_RELAY_API_KEY_R` and no key. The `peers broker add` commands make the directory and B peers. Before the commit, add `state/` to the repository's own ignore rules, for example `/state/` in a `.gitignore` in the directory; `peers` writes no `.gitignore`, and `state/` must stay out of the commit.

For the directory's card, B's `peers broker add` prints a third line: `No address in the card is usable from this side: the card holds none; this side cannot dial ci-runner until it learns an address of ci-runner, from a card of it added here or when ci-runner dials this side.` This is expected: the directory's card carries no address, because its relay entry is set not to register and an embedded Broker listens nowhere; the directory is the dialer and dials B.

The job starts the session with this MCP server configuration, where `--persist-dir` names the directory in the checkout and `PEERS_RELAY_API_KEY_R` comes from the CI secret store:

```json
{
  "mcpServers": {
    "peer": {
      "command": "peers",
      "args": ["mcp", "--agent-type", "claude-code", "--embedded-broker",
               "--persist-dir", "/abs/repo/ci/peers"],
      "env": { "PEERS_RELAY_API_KEY_R": "${CI_RELAY_API_KEY_R}" }
    }
  }
}
```

At each run the embedded Broker repairs the checkout's `0755` and `0644` modes with one warning per path, creates `state/`, and links to B at R without a pairing key; the checkout stays unchanged. A later run on a fresh checkout has the same fingerprint. Until the first link of a run, the session shows B, and finds it in `connect_broker`, `list_agents` and agent addresses, under the alias B's card carried when the directory added it. Once B reports its alias over the link, B is shown under that alias, which `state/` keeps and the commit does not change.

The directory is the dialer and B the acceptor. A session runs only while a job runs, so as the dialer it opens the link when it starts, and B, which keeps running, does not dial a session that is mostly absent. The session reaches B through B's relay address at R, which B's card lists while B's entry for R is set to register; with an entry for R that does not register, the session needs no relay registration of its own.

With this entry set not to register, a peer that comes online after the session's dialer has stopped redialing cannot reach the session: the session holds no relay registration at R, so the peer's dial to the session's relay address fails with `target not registered at the relay`, and the link returns only when the session calls `connect_broker` with `broker` naming B. A job that may run longer than `link.redial_for` (10 minutes by default) should therefore raise `link.redial_for` to the job's length before the commit, for example with `peers-broker config set link.redial_for <duration> --dir /abs/repo/ci/peers`, or register the entry, with `peers relay change r --register=true --dir /abs/repo/ci/peers`, so that B can reach the session at R.

The order of the commands above does not matter for the directory, because no Broker runs on it. When both Brokers run, add on the acceptor's side first, as [Pair two hosts]({{< relref "pair-hosts.md" >}}#pair-by-exchanging-cards) describes.

`state/` holds each run's observations, audit records and holder record; it is not committed and stays on the runner. The directory holds its identity key in the repository, so every reader of the repository can act as this Broker: keep the repository private to the people trusted to act as that Broker, and if they should no longer be able to, unpair the directory on its peers and initialise a new directory with `peers-broker init`. One directory used by two jobs at once shares one identity; on one host the lock refuses the second session, while on different hosts the lock does not reach and at a relay that both use only the later registration is kept.

## Several Brokers side by side

Several embedded Brokers and the account's user Broker run at the same time under one account without affecting one another; ending one session leaves the other links connected. A subagent definition that declares the MCP server inline starts another MCP server process, and with `--embedded-broker` another embedded Broker with its own identity; the two register the session's identity on different Brokers. A second session given the persistence directory of the first fails to start, as above.

## Default alias

An embedded Broker whose alias is not configured reports the first segment of the hostname, a `.`, the name of the account running it, `-` and the first 6 hexadecimal digits of its fingerprint, under every account, root included; a decimal uid stands in when the account has no name. On host `runner1` under account `ci`, an embedded Broker whose fingerprint begins with `3f9a2c` reports `runner1.ci-3f9a2c`. The alias is at most 24 characters; when it would be longer, the hostname part is shortened first, then the account name part, and the `-` and 6 digits are never shortened. Every session without a persistence directory reports a new alias, because its fingerprint is new. A CI runner's hostname changes from run to run, so set the alias with `peers-broker init --alias` or with `broker.alias`.

## Configuration through tools

The session's agent reads configuration with `get_config` and changes it with `set_config`. A change applies without a restart, and no configuration-file permission is checked, because only this session's own agent reaches the Broker. `broker.listen`, `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group` and `broker.local_socket_mode` are fixed empty values and are refused. During a session relay entries change only through the `--relay` options of the MCP server configuration; `set_config` refuses every `relays.<name>.*` key. Between sessions, while no session uses the directory, `peers-broker config set <key> <value> --dir <P>` changes `config.yaml` and `peers relay add`, `change` and `remove` given `--dir <P>` change `relays.yaml`. [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) gives both texts.

## Run log and audit

The run log goes to the standard error of the MCP server process. Without a persistence directory, each audit record is written there too, whatever `log.level` sets; with a directory, audit records are appended to `P/state/audit.log`, which is not committed. No terminal command reaches the running Broker, and the `--dir` commands refuse its directory while it runs, so its state is visible only through the session's tools: `get_config`, and `list_brokers` with its relays.

## Single-prompt runs

In a session that runs a single prompt, such as `claude -p` for a Claude Code session with the prompt as an argument, a message from another agent is read at the next tool result of the running turn. A blocking command such as `sleep` is how the session waits for a reply, and it reads the reply with that command's result. A message that arrives after the session has written its result is not delivered, and its sender gets `Not sent`.

## Ending

Ending the session closes the embedded Broker's links and gives up its relay registrations. If the process is killed, the kernel closes its connections, the relay ends a registration once its stream closes or its timeout passes, and a delivery still in flight may report `delivery_unknown` to its sender. The kernel releases the lock held on the persistence directory itself, and the next session may use the directory; `P/state/lock` names the holder.

## When the Broker fails to start

A startup failure is final for the MCP server process. It covers a refused or locked persistence directory, an unset or empty relay API key variable, a key in the wrong form, a duplicate entry name, an address that does not canonicalize, more than four entries set to register, a stored relay entry whose variable is unset or empty, and a configuration or assembly failure. The process still answers the MCP handshake, and every tool that needs the Broker returns `the embedded Broker did not start: <cause>` until the session restarts; [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) gives the texts. A usage error, by contrast, exits before the handshake and shows only in the MCP server log.

A persistence directory whose `relays.yaml` stores a relay API key fails with `relay entry <name> in <path> stores its relay API key; a persistence directory stores none: replace api_key with api_key_env naming the variable that holds the key, for example with peers relay change <name> --dir <P> --key-env <variable>`; that command works on that directory while no session uses it. A `P/state` that is a symbolic link, not a directory or another account's fails with `the state directory <P>/state is <reason>; move it aside or remove it, and the next start creates a new one`. A directory a `--dir` command holds fails with `the persistence directory <P> is in use by a peers command given --dir, process <pid>; start this session when it ends`.
