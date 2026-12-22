---
title: Uninstall
linkTitle: Uninstall
weight: 24
description: "peers uninstall removes a user or system installation, asks whether to keep the data and leaves removing only the service to peers-broker remove and peers-relay remove."
---

To remove this account's installation, run:

```sh
peers uninstall
```

The system installation, which serves every account on the host, is removed as root:

```sh
sudo peers uninstall
```

The account that runs the command decides the level. Root removes the system installation. Another account removes its own user installation; when the host has only the system installation, the command asks whether to remove it and runs `sudo` when you answer `y`. When an ordinary account has both levels installed, it removes the user one and then says how to remove the system one.

The uninstall also removes the `peers-broker` and `peers-relay` links beside the binary when they point at it, and leaves any other file of those names. It removes the three completion files per shell and the man pages that the install script wrote.

The command removes the relay service of the level before the Broker service. With `--purge` it also removes the relay's configuration file, its users and keys file, its data directory and the relay drop-in directory, so relay API keys issued before the uninstall do not work after a new installation. A data directory that `relay.data_dir` names outside the paths the purge removes is kept, and the command prints `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>`; one inside them, such as a directory under `/etc/peers` at the system level or under `~/.peers` at the user level, is removed with them. At system level it also removes `/var/lib/peers-relay/`, on Linux `/run/peers-relay/`, and on macOS `/var/log/peers-relay/`, and, when the installation created them, the relay account and group, printing `removed account peers-relay` and `removed group peers-relay`; an account and a group that existed before the installation stay. Without `--purge`, all of the relay's files stay.

## Keep or delete the data

The account's peers data directory, `~/.peers`, belongs to the account itself, not to its user-level installation: it holds the configuration, the relay entries file `relays.yaml`, the state directory `state/`, identity, audit and service logs, and the chat sessions with their message records. Root is asked `Also remove configuration, identity, audit and service logs? [y/N]`; any other account is asked `Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in <data directory>? [y/N]`, where `<data directory>` is the absolute path of the account's `~/.peers`. The command keeps the data unless you answer `y`.

An account other than root that gives `--purge` without `--yes` is asked `Remove <data directory>, including the chat sessions and their message records? [y/N]` before anything is read or removed. Any answer other than `y` prints `Nothing was removed.` and exits with code 0.

An account without a user-level installation removes its data with `peers uninstall --purge` when the data directory exists. When the host also has a system installation, the account removes its data first and the command then asks whether to remove the system installation through `sudo`; a refusal of the data question prints `Nothing was removed.` and asks nothing further.

Without a terminal, add `--yes`: it skips the questions and keeps the data, and together with `--purge` it deletes the data. Without a terminal and without `--yes`, the command exits with code 1. For a purge, an account whose only installation is at the system level is told to run `sudo peers uninstall --purge --yes`, which removes the system installation but not the account's own data; `peers uninstall --purge --yes` run as the account removes both.

A system-level uninstallation removes no path under any account's home directory. Every account's chat sessions, root's included, stay, and are removed only by `peers chat delete`. [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall) describes `--purge`, `--yes` and the rest of the behavior.

## Remove the MCP registration of other accounts

The command removes the MCP registration of the account that ran `sudo`, or of the account that runs it when it is not run through `sudo`, from Claude Code, Codex CLI and opencode; a registration that runs another program is left unchanged. In opencode's global configuration it removes the `peer` server only when that runs the binary being removed with `mcp --agent-type opencode`, and it keeps every other member in its order and the file's mode. A configuration with comments, or a `peer` server that runs another program, is left unchanged and the command prints the step to do by hand. Every other account that registered the MCP server removes its own with `claude mcp remove -s user peer` and `codex mcp remove peer`, and removes `peer` from its opencode configuration; when the command runs as root directly, it prints those commands instead.

## Remove only the service

To stop and remove the service but keep the binary, run `peers-broker remove`, or `sudo peers-broker remove` for the system service. Run `peers-relay remove`, with `sudo` at system level, to remove only the relay service; its configuration, users and keys file and data directory stay. [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall) gives the exit codes and the rest of the behavior.

## Embedded Brokers

An embedded Broker lives only as long as the session that runs it. Without a persistence directory it writes no file, so ending the session leaves nothing on disk to remove. With one, the directory and the files in it stay after the session ends: the identity key, peers, configuration and state directory with its observations, directory records, name ownership records and audit log, readable and writable only by the account that ran the session.

`peers uninstall` does not remove a persistence directory: it removes the installation and, with `--purge`, only the data paths of its level, so delete the directory yourself when no session uses it any more. A persistence directory kept in a git repository is removed by removing it from the repository; its `state/` directory is untracked, belongs in the repository's own ignore rules, and stays only in the local checkout. A persistence directory inside `~/.peers` is the exception: `peers uninstall --purge` at the user level removes the whole `~/.peers`, and the directory with it.
