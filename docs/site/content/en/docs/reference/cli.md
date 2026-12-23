---
title: Command line
weight: 2
description: "The peers command runs the MCP server and the terminal commands that manage pairings, relays and the installation."
---

`peers` is the client program. The same binary also answers to `peers-broker` and `peers-relay` through a program-name link beside it; those names run the Broker and relay administration commands, documented in [Broker administration commands]({{< relref "docs/reference/cli-broker" >}}) and [Relay administration commands]({{< relref "docs/reference/cli-relay" >}}). Run `peers -h`, `peers --help` or `peers help` to print the usage below. Every command also accepts `-h` and `--help`. Running `peers` with no arguments prints the usage to standard error and exits with code 2. A usage error, such as an unknown command, an unknown option or the wrong number of arguments, also exits with code 2.

```
peers runs an MCP server for one agent session of the type --agent-type names (Claude Code, Codex or opencode) and the terminal commands that manage pairings, relays and the installation.

Usage:
  peers [flags]
  peers [command]

Pairing:
  broker      Manage the Brokers this host is paired with
  key         Manage the one-time pairing keys

Messaging:
  address     Print the sender field of an agent
  chat        Message agents from a terminal

Relays:
  relay       Add, change, remove and list relay entries

Installation:
  completion  Generate the autocompletion script for the specified shell
  uninstall   Remove the peers installation
  update      Install the latest release of peers

Flags:
  -h, --help      help for peers
      --version   print the version and exit

Use "peers [command] --help" for more information about a command.
```

In command output, a relay named by its `host:port` is written without the port when the port is 443, as `relay.example.com`, and with it otherwise, as `relay.example.com:17444`; an IPv6 host keeps its brackets. A relay address `relay://<host:port>/<rendezvous id>` always carries its port, because it is pasted into commands such as `peers broker connect`, which Brokers of earlier releases that require the port must accept; a value that `peers-broker config get` and `peers-broker config list` print, and a command line printed to be run on another host, carry it too. Where a command takes a relay's `host:port`, such as `--address` of `peers relay add`, the port may be left out and means 443.

Several commands accept `--json`. With it, a command writes one compact JSON document on one line to standard output and nothing else there, whose first member is `format` with the value 1. Within format 1 a release only adds members, enum words and state values; removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change. Standard error and the exit code are those of the same run without `--json`, and no error object is written. A document is complete when the command exits 0, and in the exit-1 states that `peers-broker status`, `peers broker connect` and `peers key create` describe; only a `peers-broker audit` stream that fails after its first event leaves a truncated document. A string is written exactly rather than cleaned as the text output cleans it: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other control or format character is `\uXXXX`, and a character above U+FFFF is a surrogate pair. A configuration secret gives only whether it is set, and a relay API key only its identifier and state. The `--json` of `peers chat new` and `peers chat resume` is a different option: it selects the session's line mode. Each section below, and each section of the two administration pages, states its command's flag and document.

## peers --version

Prints `peers <version>` and exits. A binary built without the version linker flag reports `peers dev`.

## Broker administration commands

The `broker` commands and `key create` connect to a running Broker, without starting one. They choose the Broker by the operating system account that runs them, with no command-line option to select a level: this account's running user Broker first, then the system Broker this account may use. An account that runs its own user Broker and wants to manage the system Broker must run the command with `sudo`. The `relay` commands use the same account-based choice; their sections describe it. [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) explains the choice and the settings.

An account that may not connect to the system Broker's socket gets `cannot reach the system Broker at <path>: permission denied` on standard error and exits with code 1; the message never says whether the Broker runs.

Some commands on this page and on [Broker administration commands]({{< relref "docs/reference/cli-broker" >}}) accept `--dir <dir>`, where `<dir>` is an absolute path: they act on that persistence directory instead of a running Broker, start no Broker and make no network connection, and hold the directory's lock while they run. A directory a session or another `--dir` command holds fails naming that holder. A directory not initialised fails with `<dir> is not initialised; run peers-broker init --dir <dir> --alias <alias>` before anything in it is created or changed. A directory refused by the persistence directory's checks fails naming the path. A directory whose `relays.yaml` an earlier release wrote with a stored key is accepted, so `peers relay change --key-env --dir` can repair it. Where another run names `the <level>-level Broker`, a `--dir` command names `Broker of persistence directory <dir>`.

The commands that change the Broker's state, namely `key create`, `broker connect`, `broker add`, `broker disconnect`, `relay add`, `relay change` and `relay remove`, name the level of the Broker they acted on, `user` or `system`, in the first line they print. A Broker of an earlier release reports no level; the line then says `the Broker` in place of `the <level>-level Broker`, and nothing else changes. The `relay add`, `relay change` and `relay remove` commands are the exception: they need the level to find the relay entries file, so a Broker that reports no level is refused before the command writes anything, with `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`.

The Broker decides the permission of each command from the account that runs it, using the same rules as the matching tool. In the audit records left by the write commands, `account` is the account that ran the command and `actor` is empty. When an administrator runs a command with `sudo`, a system Broker authorizes it against root's permissions. A member of the system Broker's admin group can manage it without `sudo` when the account runs no user Broker of its own; [Manage a Broker by file permission]({{< relref "/docs/guides/management-permissions" >}}) explains the group. These commands do not pass through Claude Code's approval. When the Broker denies a command, its error message, which contains the path of the file it acts on, the configuration file or `relays.yaml`, is written to standard error and the command exits with code 1.

These commands follow the output conventions of `peers-broker status`: an empty value is written `-`.

## peers broker list

```
peers broker list [flags]
```

Lists every other Broker known to a running Broker, including Brokers that are not peers, as a table with the columns `ALIAS`, `FINGERPRINT`, `PEER` (`yes` or `no`), `EPHEMERAL` (`yes` or `no` for a peer, `-` for a Broker that is not a peer), `STATUS`, `REACHABILITY`, `SINCE`, `DIRECTION`, `LINK`, `PATH`, `ADDRESSES` and `DETAIL`. It prints no line about this Broker, and no offline or degraded state line. The `ADDRESSES` column joins the addresses with commas. The rows keep the Broker's order, peers first and each group by alias and then fingerprint; the command does not re-sort them. With no known Broker it prints `Brokers: none`.

`STATUS` is the Broker's discovery state: `connected`, `connectable` or `not_directly_reachable`. `PEER` is `yes` for a paired Broker and `no` for one known only from a broker card; such a Broker shows `-` under `EPHEMERAL`, `REACHABILITY`, `SINCE`, `DIRECTION` and `LINK`, and its `STATUS` comes from its card, normally `connectable`. `EPHEMERAL` is `yes` for a peer that declared itself an ephemeral peer and `no` for any other peer. `LINK` is a peer's link state: `dialing`, `waiting`, `handshaking`, `established`, `backoff`, `rejected` or `stopped`. `stopped` means this Broker is the dialer and has stopped redialing the peer because `link.redial_for` passed without a link; the peer stays paired, and `peers broker connect <broker>` makes this Broker dial it again. `PATH` says whether an established link is direct or goes through a relay: `direct`, `relay <host:port>` naming the relay, or `-` when no link is established. `REACHABILITY` is the state this Broker holds for a peer: `connected` while a link is established; `reconnecting` from the moment its link went down until a link is established again or `link.reconnect_grace` has passed; `unreachable` once that time has passed without a link, and also when no link has been established since this Broker started, when the peer refused the link for a reason a redial cannot overcome, or when every relay tried in a round says the peer is not registered there and has not restarted since the link went down. `SINCE` is the time that state began, in RFC 3339 UTC, and `-` for `connected`. A Broker of an earlier release shows `-` under both.

`DETAIL` gives the reason a peer is not connected, and is `-` when the Broker has none. Besides the reason that starts it for a peer that is `reconnecting` or `unreachable` (below), the Broker fills it in these cases: a peer that was unpaired on the other side, `the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect`; a peer added from its card, on which this Broker is the dialer, that does not hold this Broker as its peer, `<alias> does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect <broker>`; a role mismatch, `both Brokers consider themselves the dialer for this pair; pair again to fix the roles`; both Brokers considering themselves the acceptor, `both Brokers consider themselves the acceptor for this pair; pair again to fix the roles`; an incompatible link protocol version, `link protocol version incompatible with this peer; upgrade the older Broker`, continued on the side that accepted the connection by `: peer speaks link protocol version <N>`; a link this Broker closed because the peer sent more state frames than the inbound limit allows, `the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record`; this Broker's latest attempt through a relay reaching another endpoint, `the endpoint reached through relay <host:port> is not the Broker the address names`; this Broker's latest attempt through a relay finding no registration of the peer there, `target not registered at the relay <host:port>`; this Broker's latest attempt through a relay being refused by the relay, `relay <host:port> refused: this relay user exceeded a limit: <limit> (<value>)`, naming the limit of this Broker's relay user, with ` (<value>)` left out when the relay has not reported the value, `relay <host:port> is full` or `relay <host:port> cannot join the connection at this time`; a peer whose advertised address list was refused, `the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted`; and a peer this Broker has stopped redialing, `this Broker stopped redialing after link.redial_for (<duration>) without a link; it reconnects when the peer connects, or run peers broker connect <broker>`. In these texts `<broker>` is the peer's alias when no other peer reports it and its 12-digit fingerprint prefix otherwise. When more than one reason applies, the texts are joined with `; `. While this Broker waits before its next attempt through a relay because the relay stated a wait when it refused, the refusal text is followed by `dials through this relay wait until <time> as the relay asked`, the time in RFC 3339 UTC and at most 10 minutes after the refusal, with `then` in place of the time when the text before it ends with the same time; the text is left out once that time has passed. For a peer that is `reconnecting` or `unreachable`, `DETAIL` starts with the latest reason a link with it is not established, in the words a send to it reports: `no link has been established since this Broker started`, `none of its addresses could be reached`, `the connection was lost`, `the peer stopped reading and this Broker's send queue filled`, `the peer broke the link protocol`, or one of the texts above; the other texts above follow, and a text equal to that reason is not repeated. For a `connected` peer, other reasons leave `DETAIL` as `-`.

- `--json` prints the list as one JSON document instead of the table (below).
- `--dir <dir>` lists the peers of the persistence directory `<dir>` instead of a running Broker's, each with this side's role in `DIRECTION` and the addresses recorded for it in `ADDRESSES`, the addresses of its card for a peer added from one. No Broker runs on the directory, so `REACHABILITY`, `SINCE`, `LINK` and `PATH` are `-`, and `--json` leaves out `link_state`, `reachability` and `link_path`.

With `--json` the command writes `brokers`, whose entries are exactly the entries `list_brokers` returns, in the Broker's order and with their members and values, an unknown enum value included. The document gives no member about this Broker, its offline or degraded state included, and with no known Broker it gives `"brokers": []`. For example:

```json
{"format":1,"brokers":[{"alias":"hostb","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","advertised_addresses":[{"kind":"direct","addr":"hostb.example:17443"}],"is_peer":true,"ephemeral":false,"status":"connected","role":"acceptor","link_state":"established","link_path":"direct","reachability":"connected"}]}
```

The document gives `format` and `brokers`; each item of `brokers` gives:

| Member | Type | Present | Meaning |
|---|---|---|---|
| `alias` | string | always | the alias the Broker publishes, `""` when it has none |
| `fingerprint` | string | always | the Broker's fingerprint, 64 lowercase hex digits |
| `advertised_addresses` | array | always | the addresses the Broker advertises, each an object with `kind` and `addr`, `[]` when none |
| `is_peer` | boolean | always | whether the Broker is paired with this one |
| `ephemeral` | boolean | always | whether the peer declared itself an ephemeral peer |
| `status` | string | always | the discovery state: `connected`, `connectable` or `not_directly_reachable` |
| `role` | string | peer only | this Broker's role in the pair, `dialer` or `acceptor` |
| `link_state` | string | peer only | `dialing`, `waiting`, `handshaking`, `established`, `backoff`, `rejected` or `stopped` |
| `link_path` | string | established peer link only | `direct` or `relayed` |
| `relay_address` | string | relayed link only | the relay's `host:port`, with its port |
| `reachability` | string | peer only | `connected`, `reconnecting` or `unreachable` |
| `reachability_since` | string | reconnecting or unreachable | when that state began, in RFC 3339 UTC |
| `status_detail` | string | when present | the reason a peer is not connected |

Without `--json` the command takes no options apart from `--dir` and `-h`/`--help`. It requires no permission and shows every peer to every account. A usage error exits with code 2; any other failure exits with code 1. When the Broker runs degraded in diagnostics-only mode, the command writes nothing to standard output and fails with `peers broker list: the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix`, exiting with code 1.

## peers broker connect

```
peers broker connect <address> --key <key> [flags]
peers broker connect <broker> [flags]
```

Pairs this Broker with another Broker, waits for the link to the new peer and prints two lines: `Paired the <level>-level Broker with <alias> (<fingerprint>).`, then the state of the link: `Link established, direct.`, `Link established through relay <host:port>.`, `Link failed: <reason>.` when the link failed for a reason that only a user can remove, or `Link not established yet: <reason>; this Broker keeps trying, and peers broker list shows when it is up.` while this Broker is still trying, with `: <reason>` left out when the Broker gives none. The reasons are the texts of the `DETAIL` column of `peers broker list`, or `the link was removed before it was established; pair again to reconnect` when the peer was removed while the command waited. A `Link failed` line with no reason is printed as `Link failed.`. The command waits at most 15 seconds after the pairing completes. A Broker of an earlier release reports no link state, and the command prints only the first line.

With a peer's name in place of an address and no `--key`, the command makes this Broker reach a peer it is already paired with at once, whatever its role in the pair, waits for the link and prints one line about it, the state line above, without the pairing line. As the dialer, this Broker starts a new `link.redial_for` of redialing, also when it had stopped redialing the peer or the peer had refused it as no longer paired. As the acceptor, it tries every address it holds for the peer a few times over about two minutes and then waits again for the peer to connect. When the link is already established, the command dials nothing and reports the link. The command waits at most 15 seconds, and while this Broker is still trying, the line ends `this Broker keeps trying, and peers broker list shows when it is up.` on the dialer and `this Broker tries twice more within 2 minutes, and the link returns when the peer connects.` on the acceptor. When this Broker knows no address of the peer, as on an acceptor whose dialer has told it none, the command fails with `peers broker connect: peer_unreachable: no address of <alias> is known to this Broker; the link returns when <alias> connects to it`.

- `address` is written `host:port`, a relay address `relay://<host:port>/<rendezvous id>`, or either inside `hostname(...)`, and pairs with that Broker; it needs `--key`. A value that looks like an address with no `--key` fails with `peers broker connect: a pairing key is needed to pair with an address; pass --key <key>`. It may come before or after the options.
- `broker` names a peer this Broker is already paired with, as `peers broker disconnect` does: the peer's alias when no other peer reports it, or 8 or more hexadecimal digits of its fingerprint. An alias that several peers report is refused, and the error lists each candidate as `<alias> (<fingerprint>)`; a name that is not a paired peer fails saying so.
- `--key <key>` is a one-time pairing key created on the other Broker, or its pre-provisioned static key. It is required with an address and refused with a peer's name. The value is required, and only the double-dash form is accepted.
- `--json` prints the result as one JSON document instead of the lines (below).

With `--json` the command writes `level`, `alias`, `fingerprint`, `shown_host`, `link_outcome`, `link_path`, `relay_address` and `status_detail`, named and present as `connect_broker` gives them, with `level` left out when the Broker reports none. For example, an established link through a relay:

```json
{"format":1,"level":"user","alias":"hostb","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","link_outcome":"established","link_path":"relayed","relay_address":"relay.example:443"}
```

The document gives `format` and, when known, `level` (`user` or `system`); the other members are:

| Member | Type | Present | Meaning |
|---|---|---|---|
| `alias` | string | always | the peer Broker's alias |
| `fingerprint` | string | always | the peer Broker's fingerprint, 64 lowercase hex digits |
| `shown_host` | string | when the address carried a hostname | the host shown to the user |
| `link_outcome` | string | unless a Broker of an earlier release reports none | `established`, `failed` or `not_established` |
| `link_path` | string | established link | `direct` or `relayed` |
| `relay_address` | string | relayed link | the relay's `host:port`, with its port |
| `status_detail` | string | when present | the reason the link is not established |

For a peer's name, `--json` writes the same members as for a pairing except `shown_host`, which only a pairing has: `level`, `alias`, `fingerprint`, `link_outcome`, `link_path`, `relay_address` and `status_detail`, present as the table says. A link that came back directly gives `{"format":1,"level":"user","alias":"hostb","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","link_outcome":"established","link_path":"direct"}`.

The `--key` value appears in neither standard output nor standard error.

When this Broker holds a broker card for a host name or globally routable IP address and the Broker there presents a fingerprint that matches none of the cards held for it, the pairing fails with `pairing_rejected`.

A pairing through a relay that fails at the relay fails with `relay_failed`, printed as `peers broker connect: relay_failed: <reason>`, where `<reason>` begins with one of `relay unreachable`, `relay certificate could not be verified`, `relay rejected the API key`, `no API key for the relay named in the address`, `target not registered at the relay`, `the endpoint reached through relay <host:port> is not the Broker the address names`, `relay refused: this relay user exceeded a limit`, `relay is full` or `relay cannot join the connection at this time`. When this Broker has stopped using the relay, the pairing fails without contacting it, and the line names the relay, says whether the relay rejected the API key, and why, or the Broker's registration was superseded by another registration under the same identity, and says that changing that relay's entry, with `peers relay change <name>` or in `relays.yaml`, or restarting the Broker resumes it.

Requires write permission on the Broker's configuration file. The command exits with code 0 when the link is established or when a Broker of an earlier release reports no link state, and with code 1, writing nothing to standard error, when the link failed or is not established yet; with an address, a pairing has completed in each of these cases. In that exit-1 state the `--json` document is written in full, and a pairing failure writes nothing to standard output. Interrupting the command while it waits does not undo a pairing that has completed; `peers broker list` shows whether the peer was added. A usage error exits with code 2; any other failure exits with code 1. A name that is not a paired peer, or an alias several peers report, exits with code 1, its error on standard error and nothing on standard output.

## peers broker card

```
peers broker card [--dir <dir>] [--json]
```

Prints this Broker's broker card, or the card of a persistence directory with `--dir`, as one line of text: a signed record of its fingerprint, alias and advertised address list, relay addresses included. The card is signed by this Broker's identity whether or not the Broker is public, and carries its current `broker.alias` and advertised addresses; it is neither stored nor added to any directory. Another Broker accepts it with `peers broker add`. A card is not secret and carries no pairing key.

With a running Broker the command requires read permission on the configuration file of a system or user Broker; with `--dir` it checks no configuration-file permission.

- `--dir <dir>` prints the card of the persistence directory `<dir>`, an absolute path, instead of a running Broker's. The card lists the directory's relay address at each relay its entries set to register and contacts no relay. No configuration-file permission is checked; the directory is owned by the running account.
- `--json` prints the card as one JSON document instead of the line (below).

With `--json` the command writes `format`, `card`, `fingerprint`, `alias` and `addresses`, where `addresses` is the card's advertised address list in card order, each item giving `kind` and `addr` as `peers broker list --json` writes an advertised address list. For example:

```json
{"format":1,"card":"pcard1.raw.signature","fingerprint":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20","alias":"hosta","addresses":[{"kind":"direct","addr":"hosta.example:17443"}]}
```

A usage error exits with code 2; any other failure exits with code 1.

## peers broker add

```
peers broker add <card> --role <dialer|acceptor> [--dir <dir>] [--json]
```

Records the Broker whose broker card is `<card>` as a peer of this Broker, with this side's role and the card's addresses, replacing an entry with the same fingerprint. It needs no pairing key and performs no handshake with the other Broker. On a running Broker where this side is the dialer, the Broker dials the peer at once; where this side is the acceptor, it dials nothing and waits for the peer to dial it. With `--dir` it records the peer in the directory's files with no Broker running.

The card is the one line `peers broker card` prints; leading and trailing whitespace is ignored. Give `-` to read the card from standard input, to its end; the command reads all of standard input before it reaches any Broker. Text that is not a broker card, a card whose signature does not verify, and this Broker's own card are refused, changing no peer, exiting with code 1 and writing the reason to standard error with nothing on standard output.

The command prints the first line `Added <alias> (<fingerprint>) as a peer of the <level>-level Broker; this side is the <role>.`, or `Replaced the peer <alias> (<fingerprint>) as a peer of the <level>-level Broker; this side is the <role>.` when it replaced an existing entry. It then prints, for an acceptor, `On the other side, add this side's card with --role dialer.`, and for a dialer `On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect <broker> dials it again.` When the card holds no address this side can use, it adds a line. For a dialer, when the card holds relay addresses at relays this side has no relay entry for, it prints `No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for <relay> or the link cannot be dialed.`, naming each such relay joined with `, `. When this side is the acceptor, it dials the card's addresses when its Broker starts and on `peers broker connect <broker>`, so a card none of whose addresses it can dial is reported too. For an acceptor, when the card holds relay addresses at relays this side has no relay entry for, it prints `No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for <relay>, or this side cannot dial <alias> and the link returns only when <alias> dials this side.`, naming each such relay joined with `, `. In either role, when the card holds no address, it prints `No address in the card is usable from this side: the card holds none; this side cannot dial <alias> until it learns an address of <alias>, from a card of it added here or when <alias> dials this side.`

- `--role <dialer|acceptor>` is this side's role in the pair and is required; any other value is a usage error.
- `--dir <dir>` records the peer in the persistence directory `<dir>`, an absolute path, with no Broker running, under the rule given under Broker administration commands above. No configuration-file permission is checked and the directory is owned by the running account; the card from `-` is read before the directory is opened.
- `--json` prints the result as one JSON document instead of the lines (below).

With `--json` the command writes `format`, `fingerprint`, `alias`, `role`, `other_role`, `replaced` and `usable`, where `role` is this side's role as given and `other_role` is the role the other side takes: `acceptor` for a dialer and `dialer` for an acceptor. For example:

```json
{"format":1,"fingerprint":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20","alias":"hostb","role":"dialer","other_role":"acceptor","replaced":false,"usable":true}
```

With a running Broker the command requires write permission on the Broker's configuration file; with `--dir` it checks no configuration-file permission. A refused card writes nothing to standard output. A usage error exits with code 2; any other failure exits with code 1.

## peers broker disconnect

```
peers broker disconnect <broker> [flags]
```

Removes the pairing with a Broker and prints one line, `Unpaired the <level>-level Broker from <broker>.`

- `broker` is the peer's alias when no other peer reports it, or 8 or more hexadecimal digits of its fingerprint. An alias that several peers report is refused, and the error lists each candidate as `<alias> (<fingerprint>)`. The shell completion offers an alias only when exactly one paired Broker reports it, and every paired Broker's full fingerprint.
- `--dir <dir>` removes the peer from the persistence directory `<dir>`, an absolute path, instead of from a running Broker, under the rule given under Broker administration commands above.

The command takes no options apart from `-h`/`--help` and `--dir <dir>`. With a running Broker it requires write permission on the Broker's configuration file; with `--dir` it checks no configuration-file permission. A usage error exits with code 2; any other failure exits with code 1.

## peers key create

```
peers key create [flags]
```

Creates a one-time pairing key on a running Broker and prints the level of the Broker, the key, its expiry time, this Broker's advertised addresses and a paste-ready connect prompt:

```text
One-time pairing key of the user-level Broker:
Key: 4F2A-9C1E-7B3D-5086
Expires: 2026-11-22T09:30:00Z
Addresses:
  workstation(203.0.113.10:17443)

To pair, paste this into a Claude Code session on the other host:
  Connect to the peers Broker at workstation(203.0.113.10:17443) using the one-time pairing key 4F2A-9C1E-7B3D-5086.
Or run this on the other host:
  peers broker connect 'workstation(203.0.113.10:17443)' --key 4F2A-9C1E-7B3D-5086
```

Each address is printed on its own line, indented by two spaces. The name before the parentheses of each address is the machine's system host name, the name the operating system reports for the machine with characters other than letters, digits, `.`, `-` and `_` replaced by `-`; it is the same for every address and is not `broker.alias`, and it is display only. When the Broker has an address to show, the command then prints, after a blank line, the same connect prompt that `create_pairing_key` returns as `connect_prompt`: one sentence to paste into a Claude Code session on the other host, and the equivalent `peers broker connect` command. With more than one address, the sentence lists them all and says to choose whichever address is reachable from the other host (the prompt says “this host”, because it is written from the perspective of the session that pastes it there), while the command uses the first address and a following line, `If that address is not reachable from the other host, use … instead.`, names the rest. The addresses are listed in the order of this Broker's advertised addresses, direct addresses before relay addresses, except that a Broker that listens but has no directly reachable direct address lists its relay addresses first, so that the address the command uses is one the other host can reach. A direct address is directly reachable when its host is a globally routable IP address, or a domain name other than `localhost`, a single-label name or a name under `.localhost`, `.local` or `.home.arpa`; a private address such as `192.168.1.10`, a loopback, link-local or unique-local address, or an address in `100.64.0.0/10` is not. Addresses in the command and in that line are quoted by shell rules, in single quotes when they contain a character such as a parenthesis. A Broker that listens but has no address to show prints no prompt. When the Broker does not listen and holds no relay registration, which happens when `broker.listen` is empty and no `--listen` is given at startup, it rejects the request and the command exits with code 1.

- `--expires-in <duration>` sets how long the key stays valid, written as a Go duration such as `30m`, `2h` or `24h`, greater than zero and at most `24h`; without the option the key is valid for `10m`. `Expires:` and the audit record follow the chosen validity, and whatever the validity, the key stops working after one successful pairing or after `pairing.max_failures` failed verifications. Any other value, an empty one included, is a usage error, `peers key create: invalid --expires-in "<value>": want a duration greater than 0 and at most 24h, such as 30m, 2h or 24h`, and no key is created. A Broker of an earlier release ignores the option and creates a key valid for 10 minutes; when another validity was chosen, the command then prints the key as usual, writes `peers key create: the Broker runs an earlier release and ignored --expires-in, so the key expires at <time>; restart the Broker with this peers version to choose how long a key stays valid` to standard error and exits with code 1.

- `--json` prints the key as one JSON document instead of the text (below).

With `--json` the command writes `level`, `key`, `expires_at`, `shown_addresses` and `connect_prompt`, named and valued as `create_pairing_key` gives them, and never the tool's `note`. `shown_addresses` is `[]` when the Broker has no address to show, and `connect_prompt` is then left out. For example:

```json
{"format":1,"level":"user","key":"4F2A-9C1E-7B3D-5086","expires_at":"2026-11-22T09:30:00Z","shown_addresses":["workstation(203.0.113.10:17443)"],"connect_prompt":"To pair, paste this into a Claude Code session on the other host:\n  Connect to the peers Broker at workstation(203.0.113.10:17443) using the one-time pairing key 4F2A-9C1E-7B3D-5086.\nOr run this on the other host:\n  peers broker connect 'workstation(203.0.113.10:17443)' --key 4F2A-9C1E-7B3D-5086"}
```

The document gives `format` and, when known, `level` (`user` or `system`); the other members are:

| Member | Type | Present | Meaning |
|---|---|---|---|
| `key` | string | always | the one-time pairing key |
| `expires_at` | string | always | the expiry time, in RFC 3339 UTC to the second |
| `shown_addresses` | array | always | the addresses shown to the user, `[]` when none |
| `connect_prompt` | string | when an address is shown | the ready-to-paste connect prompt |

When the Broker runs an earlier release that ignored a chosen `--expires-in`, the document is written and the command then exits with code 1 with the earlier-release line on standard error, as without `--json`.

Requires write permission on the Broker's configuration file. A usage error exits with code 2; any other failure exits with code 1.

## peers relay

```
peers relay [flags]
peers relay [command]
```

Adds, changes, removes and lists the Broker's relay entries in `relays.yaml`, the Broker's relay entries file. It selects the Broker as `peers-broker config` does: this account's running user Broker first, then the system Broker this account may use; or, with `--dir`, the persistence directory.

## peers relay add

```
peers relay add <name> --address <host[:port]> (--key-file <path> | --key-env <variable>) [flags]
```

Adds a relay entry to `relays.yaml`, the Broker's relay entries file beside its configuration file, and waits for the running Broker to adopt it. It edits the file of the level the running Broker reports, or, with no Broker running, the system-level file when run as root; otherwise the account's own user-level file when a user-level Broker service is installed for the account, the system-level file when a system-level Broker service is installed instead, and the account's own user-level file when neither is installed. The command selects the Broker as `peers-broker config` does. The relay entry commands read and write only `relays.yaml`; a `relays` section left in the configuration file is ignored and never read. The command needs `--address` and exactly one of `--key-file` and `--key-env`, except that with `--dir` neither key flag is needed and `--key-env` defaults to `PEERS_RELAY_API_KEY_<NAME>`; giving both, or neither without `--dir`, is a usage error.

- `--address <host[:port]>` is required; a missing port means 443. The address is stored in canonical form, with its port.
- `--key-file <path>` gives the key in a file, or `-` reads standard input; no option takes the key itself, and it is exclusive with `--key-env`. When standard input is a terminal the command writes `Relay API key: ` to standard error and reads one line without echo. A named file must be a regular file that other accounts can neither read nor write, and standard input that is a regular file follows the same rule; restrict it with `chmod 600 <path>`. A named file other accounts can read or write fails with `<path> can be read or written by other accounts; restrict it with chmod 600 <path> and run the command again`, and such a standard input fails with `standard input can be read or written by other accounts; restrict the file it reads with chmod 600 and run the command again`. At most 1 KiB is read, surrounding whitespace is ignored, and the rest must be one relay API key, `prk_` followed by 52 characters, or the command fails.
- `--key-env <variable>` writes the entry with `api_key_env` naming `variable`, the environment variable of the Broker process that holds the relay API key. No key is read, and it is exclusive with `--key-file`. The variable name must be an ASCII letter or `_` followed by up to 127 ASCII letters, digits or `_`; a malformed name is a usage error. A name that has the form of a relay API key is refused as a key given in place of a variable name, and the error does not repeat it.
- `--register` defaults to true; `--register=false` adds the entry with registration off.
- `--trust-self-signed` defaults to false and accepts the relay's self-signed certificate when set.
- `--dir <dir>` acts on the persistence directory `<dir>`: it holds the directory's lock while it edits its `relays.yaml`, refuses `--key-file` with `a persistence directory stores no relay API key; give the key through --key-env <variable> instead of --key-file`, and defaults `--key-env` to `PEERS_RELAY_API_KEY_<NAME>` when neither key flag is given. With `--dir` the first line names `Broker of persistence directory <dir>` and the second line is `No Broker runs on this directory; the change applies when an embedded Broker next starts with it.`.

It prints `Added relay entry <name> (<address>) to the <level>-level Broker's relay entries file <path>.` With no Broker running it then prints `No Broker is running; the change applies when the Broker starts.` and exits 0. Otherwise it waits at most 10 seconds for the Broker to report the new relays digest and at most 60 more seconds for the outcome, through the Broker's retries. For an entry set to register it keeps waiting while the state is `registering`, whatever its detail, and prints `The Broker adopted it; relay <name> is registered.` when the state is `registered`, or `The Broker adopted it; relay <name> is <state>: <detail>.` when it is a state the Broker does not retry by itself, such as `registration failed`. For an entry with registration off it waits until the relay reports the entry's relay user or the Broker stops using the relay, then prints `The Broker adopted it; relay <name> is registration off and the relay accepted its key.` or, when the Broker stopped using the relay, `The Broker adopted it; relay <name> is registration off: <detail>.`. The first time it sees a failed attempt and keeps waiting, it writes one line to standard error: `An attempt to register at relay <name> failed: <detail>; waiting for the next attempt.` for an entry set to register, whose detail gives the time of the next attempt, or `An attempt to confirm the key at relay <name> failed; waiting for the next attempt at <time>.` for an entry with registration off. When the Broker does not adopt the change in time it prints `the running Broker has not adopted the change within 10 seconds; its run log gives the reason`. When the 60 seconds pass without an outcome, or sooner when the Broker's next attempt is not due within them, it prints `The Broker adopted it; relay <name> is registering: <detail>; the Broker keeps trying, and peers-broker status shows the outcome.` for an entry set to register, `relay <name> is still registering; the Broker keeps trying, and peers-broker status shows the outcome` when that entry has no detail, and `relay <name> has not yet confirmed its key; the Broker keeps trying, and peers-broker status shows the outcome` for an entry with registration off. On `SIGINT` or `SIGTERM` while it waits it stops within a second and writes `peers relay add: interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome` to standard error. When the running Broker reports a configuration digest but no relays digest, it predates the relay entries file: the change stays in the file, the command prints `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`, and it exits 1. The command makes no request to a relay.

Requires write permission on `relays.yaml`, and the file's owner, group and mode are kept: a caller who is neither root nor the file's owner fails, naming the owner, and writes nothing. When the file is missing, the command creates it with the configuration file's owner, group and mode, or with the caller as owner and mode `0600` when there is no configuration file. A usage error exits with code 2. It exits 1 on any failure before writing, on a failed or pending outcome and when interrupted while waiting; with registration off it exits 0 only when the relay accepted the key and 1 otherwise. The change stays in the file.

## peers relay change

```
peers relay change <name> [flags]
```

Changes the named relay entry and waits for adoption as `add` does. Which file is used with no Broker running is as for `peers relay add`. It takes any of these:

- `--address <host[:port]>` changes the address, a missing port meaning 443, stored in canonical form with its port.
- `--key-file <path>` changes the key, read as in `add`; it replaces a variable with a key and is exclusive with `--key-env`.
- `--key-env <variable>` changes the key to the variable the entry names, written `api_key_env`; no key is read, it is exclusive with `--key-file`, and the variable name must be an ASCII letter or `_` followed by up to 127 ASCII letters, digits or `_`. A name that has the form of a relay API key is refused as a key given in place of a variable name, and the error does not repeat it. It replaces a stored key with the variable.
- `--register`=<bool> changes whether the Broker advertises the relay.
- `--trust-self-signed`=<bool> changes whether the Broker accepts the relay's self-signed certificate.
- `--dir <dir>` acts on the persistence directory `<dir>` as for `add`: it holds the directory's lock, refuses `--key-file` with the same text, and prints the same second line; `--key-env` replaces a stored key with the variable.

A field not given keeps its value. With none of the five it is accepted only for an entry that still carries an obsolete `relays.<name>.fingerprint` field, which it removes, and otherwise fails as a usage error with `peers relay change needs at least one of --address, --key-file, --key-env, --register and --trust-self-signed`. It prints `Changed relay entry <name> (<address>) in the <level>-level Broker's relay entries file <path>.` and then the same adoption, outcome, standard error and interruption lines as `add`, the interruption line naming `peers relay change`. A name with no entry fails, naming `peers relay add <name>`; the key-file and permission rules are those of `add`. A usage error exits with code 2; any failure before writing, a failed outcome, a pending one and an interruption while waiting exit with code 1, and with registration off it exits 0 only when the relay accepted the key.

## peers relay remove

```
peers relay remove <name>
```

Removes the named relay entry and waits for the Broker to adopt the change. Which file is used with no Broker running is as for `peers relay add`. It prints `Removed relay entry <name> (<address>) from the <level>-level Broker's relay entries file <path>.` and then `No Broker is running; the change applies when the Broker starts.` with no Broker, or, after the Broker adopts it, `The Broker adopted it.` It takes no flag other than `--dir`, and a name with no entry fails. With `--dir <dir>` it holds the persistence directory's lock, names `Broker of persistence directory <dir>` in the first line, and prints the same second line as `add`. On `SIGINT` or `SIGTERM` while it waits it stops within a second and writes `peers relay remove: interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome` to standard error. A usage error exits with code 2; any failure exits with code 1.

- `--dir <dir>` acts on the persistence directory `<dir>`'s `relays.yaml` under the directory's lock, with `Broker of persistence directory <dir>` in the first line and the same second line as `add`.

## peers relay list

```
peers relay list [flags]
```

Prints one row per entry in file order with the columns NAME, ADDRESS, REGISTER, TRUST-SELF-SIGNED, API-KEY, STATE, USER, CONNECTIONS and DETAIL. REGISTER and TRUST-SELF-SIGNED are `true` or `false`, and API-KEY is `env:<variable>` for an entry that names a variable and `set` otherwise; no key is printed. STATE, USER, CONNECTIONS and DETAIL come from the running Broker's relay of the same name and address and are `-` when no Broker runs or no such relay exists; CONNECTIONS is its relayed connections as used/limit, an empty state or detail is `-`, and the USER and CONNECTIONS cells are the ones the Relays table of `peers-broker status` prints. Below the table it prints one line per obsolete field, `ignored: relays.<name>.fingerprint is no longer used; remove it with peers relay change <name>`. A file with no entry prints `No relay entry in <path>.` Which file is used with no Broker running is as for `peers relay add`.

An account without read permission on `relays.yaml` sees only the live columns, NAME, ADDRESS, STATE, USER, CONNECTIONS and DETAIL, read from the running Broker, with the registration, trust and key columns and the `ignored:` lines left out, and the line `Cannot read <path>: permission denied; showing the running Broker's relays only.`; the command exits 0. With no Broker running, an account with read permission gets the file's entries with every live column `-` and the line `No Broker is running; the relay entries are shown with no state.`, and an account without that permission fails as `peers broker list` does with no Broker. No relay API key is printed.

- `--json` prints the result as one JSON document instead of the table: `{"format":1,"level":...,"file":...,"entries":[...]}`, `format` first. `level` is the level whose relay entries file was read, or `embedded` with `--dir`, `file` is that file's path, relays.yaml, and `entries` lists the entries in file order. Each entry has `name`, `address` (canonical, with its port), `register`, `trust_self_signed`, `api_key_set`, which is always `true`, and, for an entry that names a variable, `api_key_env`, the variable's name; no key is ever printed. It also has `state` and `detail` from the running Broker's relay of the same name and address, empty when no Broker runs or no such relay exists, and, once that relay has answered, `user`, `connections` and `connection_limit`, named as the relays of `peers-broker status` name them. Where the table prints an `ignored:` line for an entry, that entry also has `obsolete_fields`, the key names those lines report. An account without read permission on `relays.yaml` gets the live members only: `name`, `address`, `state`, `detail` and, once the relay has answered, `user`, `connections` and `connection_limit`, with `register`, `trust_self_signed`, `api_key_set` and `obsolete_fields` left out; with no Broker running it writes no document and fails as the text does. A file with no entry gives `"entries":[]`. For example:

```json
{"format":1,"level":"user","file":"/home/user/.peers/relays.yaml","entries":[{"name":"home","address":"relay.example.net:17444","register":true,"trust_self_signed":false,"api_key_set":true,"state":"registered","user":"alice","connections":1,"connection_limit":32,"detail":"","obsolete_fields":["relays.home.fingerprint"]}]}
```

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | the document format, `1` |
| `level` | string | always | `user`, `system` or, with `--dir`, `embedded`, the level whose file was read |
| `file` | string | always | the path of relays.yaml, the file that holds the entries |
| `entries` | array | always | the entries in file order; empty when the file has none |
| `entries[].name` | string | always | the entry's name |
| `entries[].address` | string | always | the relay's canonical `host:port` |
| `entries[].register` | boolean | an account with read permission on relays.yaml | whether this Broker advertises the relay |
| `entries[].trust_self_signed` | boolean | an account with read permission on relays.yaml | whether the Broker accepts the relay's self-signed certificate |
| `entries[].api_key_set` | boolean | an account with read permission on relays.yaml | whether the entry has an API key; always `true`, and the key is never printed |
| `entries[].api_key_env` | string | an account with read permission on relays.yaml, for an entry that names a variable | the name of the environment variable that holds the relay API key |
| `entries[].state` | string | always | the matching relay's state, empty when no Broker runs or none matches |
| `entries[].user` | string | a matching relay that has answered | the relay user's name |
| `entries[].connections` | integer | a matching relay that has answered | the user's relayed connections |
| `entries[].connection_limit` | integer | a matching relay that has answered | the user's limit on relayed connections |
| `entries[].detail` | string | always | the matching relay's detail, empty when there is none |
| `entries[].obsolete_fields` | array of strings | an account with read permission on relays.yaml, for an entry the text prints `ignored:` lines for | the key names those lines report |

The text output, the standard error and the exit codes are the same without `--json`. A usage error exits with code 2; any failure exits with code 1.

- `--dir <dir>` reads the entries of the persistence directory `<dir>`'s `relays.yaml` under the directory's lock, with every live column `-` and the line `No Broker is running; the relay entries are shown with no state.`. With `--json`, `level` is `embedded`, `file` is `<dir>/relays.yaml`, and every entry has no live state: `state` and `detail` are empty and `user`, `connections` and `connection_limit` are left out.

## peers chat

```
peers chat [command]
```

Runs a chat session as an agent on this account's Broker. A chat session is stored under `~/.peers/chat/` in the account's home directory, and its agent exists only while the program runs; nothing sent to it while it is not running is kept. `new` and `resume` run a session, and `list`, `rename` and `delete` manage the stored sessions. Every subcommand acts only on the sessions of the account running it.

A chat session's name and identifier are not secret, and `resume`, `rename` and `delete` accept either. The identifier is the name of the session's directory.

A session whose agent is in no topic says so after the first registration of each run and after a change that leaves it in no topic: the interactive interface shows `In no topic: no other agent can see this session; join one with /join <topic>`, ending in `join one with /join <topic>, or the default topic with /join` when the session has default topics, and line mode writes a `no_topic` record with `default_topics` and `message`.

Exit codes: 0 when `new` or `resume` ends at `/quit`, the `quit` operation, end of input, Ctrl-C, Ctrl-D, `SIGINT` or `SIGTERM`, and when `list`, `rename` or `delete` succeeds; 1 for a failure, written as `<command path>: <text>`; 2 for a usage error, such as a missing or extra argument or an unknown option.

After line mode has written its first record, a failure to write to standard output ends the run with code 1 and prints nothing more; the incomplete record on standard output marks where the run ended.

The failure texts are:

- A non-compliant name: `the name <rule>`, the compliance check's first broken rule, without echoing the name.
- A `new` with a `--topic` value that is not a legal topic name: `cannot create chat session "<x>": topic name <t> must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`, where `<t>` is the first such value quoted as Go's `%q` quotes it.
- A name another session already has: `this account already has a chat session named "<x>"`.
- An argument that matches no session: `this account has no chat session named or identified "<x>"`.
- A session another process runs: `chat session "<name>" (<id>) is running in another process`.
- A chat or session directory that is a symbolic link or not a directory: `<path> is not a directory owned by this account`.
- A directory owned by another account: `<path> is owned by uid <uid>, not by this account`.
- A directory that grants the group or others any permission: `<path> must not be accessible to other accounts; fix it with chmod 700 <path>`.
- A chat directory that cannot be opened for another reason: `cannot open the chat directory <path>: <error>`.
- A session file written by a newer version: `chat session "<name>" (<id>) was written by a newer version of peers (format <n>)`.
- Any other storage failure: `cannot <action> chat session "<name>": <error>`.

None of these changes anything, except a `delete` whose removal fails after the session directory was renamed: the session is already gone from listing and resolution, and the next `new` or `delete` removes what is left.

Inside a running session the interactive interface accepts `/sendfile <address> <path> [<note>]`, `/accept <offer>`, `/decline <offer>`, `/cancel <offer>` and `/files`, which do what `send_file`, `accept_file`, `decline_file`, `cancel_transfer` and `list_transfers` do, and line mode takes those five operations. Every offer waits for `/accept` or `accept_file`, and a received file is written in `.peers-received` under the session's working directory, or in `files.receive_dir`. A file-transfer notice is shown as a message from `peers file transfer`. [Message agents from a terminal]({{< relref "/docs/guides/chat" >}}) describes the commands, the line-mode records and where received files go.

## peers chat new

```
peers chat new <name> [flags]
```

Creates a chat session named `<name>` in the current working directory and runs it in this process. The default topic is taken from the working directory at creation and never changes, even when the session is resumed elsewhere.

- `--json` uses line mode on a terminal. Without it, line mode is used whenever standard input is not a terminal, and the interactive interface is used otherwise.
- `--topic <name>` joins the topic `<name>` on the session's first registration, whether or not automatic joining is on, and stores it with the session like a topic joined with `/join`, so a resumed session returns to it. It may be given more than once; a name given twice counts once, and a comma is part of the name. A topic named with `--topic` is not a default topic: `/join` and `/leave` without a topic still act only on the default topics taken from the working directory. A value that is not 1 to 256 bytes of UTF-8 without control characters fails with `cannot create chat session "<name>": topic name "<topic>" must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`.

A missing or extra argument is a usage error. A name another session has fails with `this account already has a chat session named "<name>"`, and a non-compliant name fails with `the name <rule>`; a refused creation creates no session.

## peers chat resume

```
peers chat resume <name-or-id> [flags]
```

Runs an existing chat session. The argument is compared with the identifiers of the account's sessions first and with their names second. The stored message record is shown before anything new arrives.

- `--json` uses line mode on a terminal, as for `new`.

An argument that matches no session fails with `this account has no chat session named or identified "<name-or-id>"`, and a session another process runs fails with `chat session "<name>" (<id>) is running in another process`. A session another process is still listing after a one-second wait fails with `cannot resume chat session "<name>": another process is still listing the session; try again`. A refused resumption registers no agent.

## peers chat list

```
peers chat list [flags]
```

Prints a table with the columns `NAME`, `ID`, `RUNNING` (`yes` or `no`) and `CREATED` (UTC, RFC 3339), one row per session, ordered by name. It needs no Broker. A session is `RUNNING` when its run lock is held. A session whose file cannot be read is reported on standard error and left out of the output; the command still exits with code 0. With no session it prints the header only.

- `--json` prints the result as one JSON document on standard output instead of the table.

The document is one object on one line:

```json
{"format":1,"sessions":[{"name":"alice","id":"0f3c1a2b9d8e","running":true,"created_at":"2026-12-09T08:07:06Z"}]}
```

| Field | Type | When present | Meaning |
|---|---|---|---|
| `format` | number | always | The document format, `1`. |
| `sessions` | array | always | One entry per listed session, ordered by name; an empty store gives `[]`. |
| `name` | string | every session | The session's name. |
| `id` | string | every session | The session's identifier. |
| `running` | boolean | every session | Whether a program holds the session's run lock. |
| `created_at` | string | every session | The creation time, UTC in RFC 3339 to the second. |

Without `--json` the table, its header-only empty case, its standard error lines and its exit codes are unchanged.

## peers chat rename

```
peers chat rename <old> <new> [flags]
```

Renames a session that is not running, from `<old>`, a name or identifier resolved as `resume` resolves it, to `<new>`. The identifier is unchanged. It needs no Broker.

A non-compliant or already taken `<new>` fails as for `new`; an argument that matches no session and a running session fail with the texts above; a refused rename leaves the session as it was.

## peers chat delete

```
peers chat delete <name-or-id> [flags]
```

Deletes a session that is not running, with its message record, without asking. It needs no Broker.

An argument that matches no session and a running session fail with the texts above; a refused delete leaves the session as it was.

## peers address

```
peers address <name> [flags]
```

Prints the sender field that this Broker renders, without a disambiguator, for an agent of `<name>` on this Broker or on the paired Broker named by `--broker`: `<name>@<alias>#<first 12 lowercase hex digits of the fingerprint>`, followed by a newline. The name is normalized as it is when an agent registers. It is the field this Broker shows a local recipient for an agent of that name whose name needs no disambiguator. The command consults no roster, ownership or registration state, so for a name that two agents hold on one Broker, or that another account owns, recipients see a disambiguator and the printed field differs. With `--broker`, the field is what a recipient on this Broker sees for an agent on the paired Broker the value names; it says nothing about what a recipient on any other Broker sees.

- `--broker <alias or fingerprint prefix>` prints the field a recipient on this Broker sees for an agent on the paired Broker the value names. The value is an alias matched exactly, or 8 to 64 hexadecimal digits read case-insensitively as a fingerprint prefix; a value that is both an alias and a prefix is matched both ways. Only paired Brokers are candidates, so this Broker itself never matches; omit the option to print this Broker's field. A value naming no paired Broker exits 2 with `no paired Broker has the alias or fingerprint "<value>"; peers broker list shows the paired Brokers`; a value naming several exits 2 and lists each match as `<alias> (<fingerprint>)`, sorted by fingerprint.
- `--json` prints the result as one JSON document instead of the line (below).

The command selects the Broker as the `broker` commands do: this account's running user Broker first, then the system Broker this account may use.

A refusal writes nothing to standard output and its reason to standard error. The command exits 2 for a name that is invalid, changes under signature cleaning, ends like a disambiguator or makes the field exceed 64 code points or 200 bytes, for a `--broker` value that is not an alias or 8 to 64 hexadecimal digits, and for a `--broker` value naming no paired Broker or several. It exits 1 when no Broker is reachable, when the Broker runs diagnostics only or reports no fingerprint, when this Broker or a paired Broker reports an empty or invalid alias, or on any other error from the Broker. A usage error adds `Run 'peers address --help' for usage.` after the reason line.

With `--json` the command writes one document whose first member is `format`:

```json
{"format":1,"name":"api-worker","sender_field":"api-worker@hostA#cdcdcdcdcdcd","broker":{"alias":"hostA","fingerprint":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","local":true}}
```

The document gives `format`, `name`, `sender_field` and `broker`:

| Member | Type | Present | Meaning |
|---|---|---|---|
| `format` | integer | always | `1` |
| `name` | string | always | the agent's name after normalization |
| `sender_field` | string | always | the sender field without a disambiguator |
| `broker` | object | always | the Broker whose view the field gives |
| `broker.alias` | string | always | the alias used: this Broker's alias, or the paired Broker's alias as this Broker shows it, which is its 12-digit fingerprint prefix when the peer reported no alias |
| `broker.fingerprint` | string | always | the Broker's identity fingerprint, 64 lowercase hex digits |
| `broker.local` | boolean | always | `true` for this Broker, `false` for a paired Broker |

## peers update

```
peers update [flags]
```

Installs the latest formal release and updates the level of the account that runs it: root updates the system level, and any other account its own user level. The command rewrites that level's service definitions in the new format, restarts the services that were running at the start, and rolls the binary and the definitions back when a later step fails.

The command installs only a newer formal release: drafts and prereleases are ignored, there is no option to choose a version and it never downgrades. To install a particular version, run the install script with `--version`; see [Install with one command]({{< relref "install.md" >}}#install-with-one-command).

- `--yes` (`-y`) skips the confirmation question. Without it the command asks `Update? [y/N] ` on standard error and goes ahead on `y` or `yes`, in any case; any other answer prints `Update canceled; nothing was changed.` and exits with code 0. When standard input is not a terminal, the command fails without `--yes` and exits with code 1.
- A usage error exits with code 2. Any other failure exits with code 1. A successful update, an up-to-date result and a canceled update exit with code 0. An update after which the restarted Broker runs degraded exits with code 3 and prints `The Broker is running degraded; run [sudo ]peers-broker status to see why and how to fix it.`

The command prints every version without the leading `v`. It acts on one level only and never stops, restarts or rewrites a service of the other level, even when that service starts the same binary.

The steps, in order:

1. Refuses, before any download, a binary that is not a release build, a caller other than root whose binary is the one the system-level service definition starts, an installed definition of the level that starts another binary, a directory that does not accept a new file, a session that cannot restart a running user-level service on macOS, and a level whose update lock is held.
2. Takes the level's update lock.
3. Looks up the latest formal release. When it is not newer, the command prints `peers <current> is up to date` and exits with code 0; when a running service of the level reports an older version than the binary on disk, it adds `The <level>-level Broker service runs peers <old>; restart it with [sudo ]peers-broker restart.` Run as root, it then prints the notice lines about other accounts' user-level services that the paragraph after the steps describes.
4. Asks the question, unless `--yes` is given.
5. Saves a hard link to the binary beside it and the bytes and mode of every installed definition of the level.
6. Downloads the archive and `checksums.txt`, verifies the archive, extracts the binary and runs its `--version`.
7. Renames the new binary over the target.
8. Runs `<target> internal post-update`, which rewrites every installed definition of the level in the new format, the relay's only when the relay's configuration sets `relay.address`, and otherwise only its start command; a definition of a stopped service is rewritten too, and the service stays stopped. A systemd drop-in is kept, and a plist's `EnvironmentVariables` is carried over. The step is limited to 30 seconds.
9. On Linux, checks that the service manager loaded every rewritten definition.
10. Restarts every service that was running at the start, without waiting between them.
11. Waits up to 60 seconds from the return of the last restart until each restarted service reports the new version.
12. Removes the backup link and prints the result. Run as root, it then prints the notice lines about other accounts' user-level services that the paragraph after the steps describes.

Run as root, after the success lines or after the up-to-date line, the command prints one line for each definition of another account's user-level Broker or relay service that starts the system installation's binary with a command path this release no longer accepts:

```text
The user-level <kind> service of account <account> starts <binary> with a command path the installed release no longer accepts; it fails at its next start until <account> runs <program> install.
```

`<kind>` is `Broker` or `relay`, `<binary>` is the path the definition names, with a tab, a line break, a line separator or a paragraph separator printed as a space and every other control or Unicode format character, and invalid UTF-8, escaped by code point, so the definition cannot write terminal control sequences into root's terminal, and `<program>` is `peers-broker` or `peers-relay`. There is no line when no definition qualifies. A definition or an account list the command cannot read adds a `peers update: …` note on standard error and changes neither the result nor the exit code. The check reads definitions only, changes no account's file or service, and stops after 10 seconds. An update performed by a release before this one, such as one from v0.10.0, prints no line, so run `sudo peers update` once more afterwards.

If a step after the replacement fails, the command rolls back the binary, the definitions and the services it restarted, as described below.

```text
peers <current> is installed at the <level> level; <latest> is available.
Release: <release page URL>
Update? [y/N] y
Installed peers <latest> at <binary path>.
Restarted the <level>-level Broker service; it runs peers <latest>.
Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.
```

The question is written to standard error, and `Release:` appears only when the release has a URL. A line per installed service says whether it was restarted onto the new version or left stopped: `The <level>-level Broker service is not running and was not started; it runs peers <latest> when next started.` With no service installed at the level, the binary line is the only one after the question. The session line appears when the Broker service was restarted. When a Broker that no service manager started answers on the level's local socket, the line `A Broker started outside the service manager (pid <pid>) still runs peers <current>; restart it to run <latest>.` follows.

### The relay service

The command updates the relay service of the same level with the Broker service. When the relay's configuration sets `relay.address`, it rewrites the level's relay definition in the new version's format. It restarts a running relay service after the Broker service and waits for it to report the new version from its status record, and leaves a stopped relay service stopped; it runs the new version when next started. When a later step fails, the binary, every definition of the level and the restarted services are rolled back together, the relay service included. A level with no relay definition is updated as before.

A relay of a release with relay protocol version 1 keeps its definition, runs the new version after the restart and serves nothing until `relay.address` is set, as [Upgrade a relay from protocol version 1]({{< relref "/docs/guides/run-relay" >}}#upgrade-a-relay-from-protocol-version-1) describes.

An installed definition that starts another binary stops the command before any download. For the relay the error is `the <level>-level relay service starts <path>, not <binary>; run <path> update`.

The relay service's lines in the output are:

```text
Restarted the <level>-level relay service; it runs peers <latest>.
The <level>-level relay service is not running and was not started; it runs peers <latest> when next started.
```

When the installed version is already the latest and a running relay service reports an older version, the command adds:

```text
The <level>-level relay service runs peers <old>; restart it with [sudo ]peers-relay restart.
```

When any step after the replacement fails, the command restores the binary and the definitions and restarts the services it restarted, and waits up to 60 seconds for them to report the old version. It prints the reason, then `Rolled back to peers <old>: the binary and the service definitions were restored; <services> run peers <old> again.` and exits with code 1. `<services>` names the restarted services, either `the <level>-level Broker service`, `the <level>-level relay service` or both joined with `and`, with `runs` for one service and `run` for more; with no service in the restart set, the line ends at `were restored.`

When a rollback step fails, the command does not retry. It prints `Rollback failed: <reason>` and then the actual state: `The binary at <path> is peers <v>.`, from running the binary with `--version` for at most 5 seconds, or `The version of the binary at <path> cannot be determined: <reason>.`; one `The service definition at <path> could not be restored.` line for each definition; `The service manager did not reload the restored service definitions: <error>.` when the reload failed; and `Not running: the <level>-level Broker service.`, `Not running: the <level>-level relay service.` or `Not running: the <level>-level Broker service, the <level>-level relay service.` for whichever restarted services are not running, or `Every peers service of the <level> level that was running when the update started is running.` It exits with code 1 and prints no success line.

Before the replacement, `SIGINT`, `SIGTERM` and `SIGHUP` stop the command with nothing changed. After it, the first of them rolls the update back as soon as the step in progress returns, and later signals, those during the rollback included, are ignored. `SIGKILL` can leave the update half done; the backup link stays beside the binary, and the next `peers update` of the level reports it with `peers update: <path> is left from an earlier peers update that did not finish; it was left in place` and leaves it in place.

Refusals, each before any download and with nothing changed:

| Condition | Message |
|---|---|
| The running binary is not a release build | `version "<v>" is not a release build; only release builds can update themselves` |
| The caller is not root and the binary is one a system-level definition starts | `the system-level installation is updated as root; run sudo peers update` |
| An installed definition of the level starts another binary | `the <level>-level Broker service starts <path>, not <binary>; run <path> update` |
| The binary's directory does not accept a new file from the caller | `cannot write to <dir>: <reason>; run peers update as an account that can write it` |
| A running user-level Broker or relay service cannot be restarted from this session (macOS) | `the user-level <kind> service cannot be restarted from this session: <reason>; run peers update in a terminal of the account's graphical login session` |
| Another `peers update` of the level holds the lock | `another peers update of the <level> level is running` |

Failures after the replacement, each of which rolls back:

- `the post-update step failed: <error>`, with ` (stderr: <text>)` appended when the step wrote anything
- `the post-update step did not finish within 30 seconds`
- `the service manager did not load the rewritten definition: <error>`
- `restarting the <level>-level Broker service failed: <error>`
- `the <level>-level Broker service started peers <v>, not peers <latest>`
- `the <level>-level Broker service is not running after its restart`
- `the <level>-level Broker service did not report peers <latest> within <seconds> seconds`
- `interrupted by <SIGINT, SIGTERM or SIGHUP>`

## peers uninstall

```
peers uninstall [flags]
```

Removes an installation: the service, the binary that the service starts, the MCP registration of the account that ran `sudo` (or of the account that runs the command when it is not run through `sudo`), the shell completion files and man pages the install script placed and the runtime directory.

Once the level is decided, the command first prints `Removing the <level>-level installation.`. The service step prints the same line as [peers-broker remove]({{< relref "docs/reference/cli-broker" >}}#peers-broker-remove): `Removed the <level>-level Broker service (<name>).`, where `<name>` is `peers.service` on Linux and `io.github.wangzw.peers` on macOS, or `No Broker service is installed at the <level> level; nothing was removed.` when the level has no service.

The command removes the relay service of the level before the Broker service, each with the removal line or the nothing-to-remove line of [peers-relay remove]({{< relref "docs/reference/cli-relay" >}}#peers-relay-remove) for its kind. `--purge` also removes the relay's configuration file, its users and keys file, its data directory and the relay drop-in directory; relay API keys issued before the uninstall do not work after a new installation. A data directory that `relay.data_dir` names outside the paths the purge removes is kept, and the command prints `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>`; one inside them, such as a directory under `/etc/peers` at the system level or under `~/.peers` at the user level, is removed with them. At system level it also removes `/var/lib/peers-relay/`, on Linux `/run/peers-relay/`, and on macOS `/var/log/peers-relay/`, and, when the installation created them, the relay account and group, printing `removed account peers-relay` and `removed group peers-relay`; an account and a group that existed before the installation stay. Without `--purge` the relay's files stay, and `peers-relay remove` removes only the relay service.

- Run as root to remove the system installation. Another account removes its own user installation; when the host also has the system installation, the command removes the user one and then prints `A system installation is still present; run: sudo peers uninstall --yes`, with `--purge` added when that option was given.
- An account whose host has only the system installation is asked `Remove the system installation through sudo? [y/N]`. Answering `y` runs the command again with `sudo`; `--yes` skips the question and runs it through `sudo` directly. Any other answer prints `Run: sudo peers uninstall --yes` and exits with code 0. Without a terminal and without `--yes`, the command fails, prints the complete `sudo peers uninstall --yes` command to run and exits with code 1. When `--purge` is given, both of those commands carry it: `sudo peers uninstall --purge --yes`.
- An account without a user-level installation can remove its own data with `peers uninstall --purge` when its data directory exists, even on a host with no system installation. The command removes the data only, prints no `Removing the <level>-level installation.` line and removes no installation. When the host also has a system installation, the account removes its data first and the command then asks the sudo question above. Without `--purge`, or when the data directory does not exist, the command proceeds as before: on a host with a system installation it offers the sudo rerun, and otherwise it reports that nothing is installed.
- Without `--purge`, the command asks whether to remove the data and keeps it on any answer other than `y`. Root is asked `Also remove configuration, identity, audit and service logs? [y/N]`. Any other account is asked `Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in <data directory>? [y/N]`, where `<data directory>` is the absolute path of the account's `~/.peers`.
- `--purge` with `--yes` removes the data without asking. Without `--yes`, root is asked nothing and any other account is asked `Remove <data directory>, including the chat sessions and their message records? [y/N]` before anything is read or removed: `y` runs the whole uninstall with the purge, and any other answer prints `Nothing was removed.` and exits with code 0.
- `--yes` (`-y`) skips the questions. It keeps the configuration, identity, audit and service logs unless `--purge` is also given.
- `--purge` removes the data too: the configuration, identity, audit and service logs, and, for an account other than root, the chat sessions and their message records.
- Without a terminal, the command needs `--yes` to proceed, whether or not `--purge` is given; otherwise it fails before removing anything and exits with code 1.
- A system-level uninstallation removes no path under any account's home directory, so it changes no account's peers data directory and no chat session. Every account's chat sessions, root's included, stay, and are removed only by `peers chat delete`.
- For the system installation, answering `y` or giving `--purge` removes the admin group only when the installation created it. Otherwise, or when the group is still in use, the group is kept, and the command prints how to remove it by hand. `--purge` also removes `/var/lib/peers/admin-group`, the record of the group, so a kept group that lists members can make a later system install without `--admin-group` refuse it.
- The MCP registrations of every other account stay; each of those accounts removes the Claude Code one with `claude mcp remove -s user peer`, the Codex CLI one with `codex mcp remove peer` and `peer` from its opencode configuration. For the system installation, the command removes the registration of the account that ran `sudo`; when it runs as root directly, it prints those steps instead.

Before deleting the system installation's binary, the command lists other accounts whose user Broker is running, then deletes the binary anyway. It checks only the Brokers under `/tmp/peers-*`, so an account whose Broker uses the fallback runtime directory is not listed.

A failure stops the command without undoing the steps that already succeeded; the error says which step failed, and running the command again continues from there. When neither the user service nor the system service is installed but the MCP registration points at this binary, it removes this account's installation: the system installation as root, otherwise the user installation; with nothing installed, it reports that and exits with code 0.

Exit codes: 0 for a successful uninstall, for nothing to uninstall, for declining the data confirmation and for declining the sudo uninstall of the system installation; 1 for a failure, including a missing `--yes` when there is no terminal; 2 for a usage error.

## peers completion

```
peers completion [flags]
peers completion [command]
```

Prints the autocompletion script for the named shell to standard output. The shells are `bash`, `zsh`, `fish` and `powershell`. `peers completion` without a shell, and an unknown shell name, are usage errors and exit with code 2. A successful run exits with code 0.

- `--no-descriptions` leaves the descriptions out of the script. Each shell's subcommand accepts it.

The install script writes the completion files for the level it installs: bash in both installations, zsh in the system installation and fish when the host has fish. [Install `peers`]({{< relref "/docs/guides/install" >}}#shell-completions-and-man-pages) describes what the install script writes, and [Files and paths]({{< relref "/docs/reference/files" >}}#shell-completions-and-man-pages) lists the paths.

Some arguments complete dynamically: `broker disconnect` offers an alias only when exactly one paired Broker reports it, and every paired Broker's full fingerprint; `peers-broker config get` and `peers-broker config set` offer the configuration keys, `peers relay change` and `peers relay remove` offer the names of the relay entries in the file they act on, and `completion` offers the shell names. The relay entry completion reads the file the command acts on and offers nothing when it is missing or unreadable.

## peers mcp

```
peers mcp --agent-type <claude-code|codex|opencode> [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]
```

Runs the MCP server over the process's standard input and standard output: it serves one Claude Code or Codex session, or every opencode session of the opencode process that starts it. The agent program starts this process from the MCP registration, so there is normally no reason to run it by hand. The command is hidden from the help listing. The session uses this account's user Broker when one is running; otherwise it uses the system Broker if this account may connect to it. [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) explains the choice and the settings. A running user Broker takes precedence over the system Broker; on an account that can use the system Broker, installing the user service makes its sessions use the user Broker instead of the system Broker. When no Broker is available, tool calls return an error that says what to do; [the no-Broker question in the FAQ]({{< relref "/docs/faq" >}}#what-happens-when-no-broker-is-running) has the details.

- `--agent-type` is required and names the agent program this server adapts. Its values are `claude-code`, `codex` and `opencode`. Without the option, or with any other value, the command prints an error naming the supported values and exits with code 2.
- `--embedded-broker` runs an embedded Broker inside this process instead of selecting this account's user or system Broker. The Broker listens on no TCP address and has no local socket.
- `--persist-dir` names the embedded Broker's persistence directory, which must be an absolute path. Without it the embedded Broker keeps every record in memory. The session that runs the embedded Broker never sends a file under the persistence directory, whatever `files.never_send` holds.
- `--relay` adds one relay entry to the embedded Broker, written `<name>=<address>` with optional `[,register=<true|false>]` and `[,trust_self_signed=<true|false>]`. The option is repeatable; the options' order is the entry order, and `register` defaults to true and `trust_self_signed` to false.

An embedded Broker reads a relay entry's API key only from an environment variable of its process: for an entry given by a `--relay` option it reads `PEERS_RELAY_API_KEY_<NAME>`, where `<NAME>` is the entry name in upper case with `-` replaced by `_` (the entry `ci-relay` reads `PEERS_RELAY_API_KEY_CI_RELAY`); for an entry stored in the persistence directory it reads the variable the entry's `api_key_env` names, which is the same variable when a `--relay` option stored the entry. With a persistence directory the entries are stored there with that `api_key_env`, never the key, and the file is written only when the entries change. The variables are read once at start and removed from the process environment, so no child process inherits them, and a key never appears on the command line, which every account on the host can read in the process list. Without `--embedded-broker`, no such variable is read or removed.

With `--embedded-broker`, the embedded Broker reads `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` once at start and removes both from the process environment, so no child process inherits them. The address takes the spellings of `connect_broker`. After it starts, the embedded Broker pairs once as the dialer, skips the attempt when its persistence directory already holds a peer with which it paired at that address (a peer added from its card does not count), and reports the outcome as [Pairing notice]({{< relref "/docs/reference/mcp-tools" >}}#pairing-notice) describes, the first tool call that starts before the outcome is known waiting for it for at most `link.dial_timeout`. When only one variable is set or one is empty, it makes no attempt and reports the variable that is missing or empty. Without `--embedded-broker`, neither variable is read or removed.

`--persist-dir` or `--relay` without `--embedded-broker` or with `--embedded-broker=false`, a relative or repeated `--persist-dir`, and a malformed `--relay` spec are usage errors. A failed startup of the embedded Broker instead reaches every tool call, so the session's model and user read it; that covers an unset, empty or malformed variable that an entry names, whether the entry comes from a `--relay` option or is stored, a key that fails the relay API key form, a duplicate entry name, an address that does not canonicalize, more than four entries set to register, and a persistence directory whose `relays.yaml` stores a relay API key.

A usage error exits with code 2; a failure to run the server exits with code 1.

## Hidden commands

The binary also carries commands that `peers -h` does not list. They support the installation and are not for use; do not run them by hand.

`peers internal post-update` is the step `peers update` runs in the new binary after it replaces itself. It takes no argument and acts on the level of the account that runs it. It rewrites every installed service definition of that level in the binary's format; it rewrites the relay's only when the relay's configuration sets `relay.address`, and otherwise only its start command. It starts, stops, enables or disables no service. It refuses `--system` and `--user`, alone or with a value attached by `=`, and ignores any other option written `--name=value`; a positional argument is a usage error. A usage error makes it exit with code 1, unlike every other command's code 2. A binary without the subcommand exits with code 2, which `peers update` reads as no post-update step.
