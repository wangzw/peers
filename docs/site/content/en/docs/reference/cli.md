---
title: Command line
weight: 2
description: "The peers command runs the MCP server, the Broker and the terminal commands, and lists every subcommand with its options."
---

The `peers` binary runs the Broker, the MCP server and the terminal commands. Run `peers -h`, `peers --help` or `peers help` to print the usage below. Every command also accepts `-h` and `--help`. Running `peers` with no arguments prints the usage to standard error and exits with code 2. A usage error, such as an unknown command, an unknown option or the wrong number of arguments, also exits with code 2.

```
peers runs an MCP server for one Claude Code session, the local Broker, and the terminal commands that manage pairings and the installation.

Usage:
  peers [flags]
  peers [command]

Pairing:
  broker      Manage the Brokers this host is paired with
  key         Manage the one-time pairing keys

Local Broker:
  config      Read and change the Broker configuration
  service     Run and manage the local Broker service

Messaging:
  chat        Message agents from a terminal

Relay:
  relay       Manage the relay users and relay API keys of this host's relay

Installation:
  completion  Generate the autocompletion script for the specified shell
  uninstall   Remove the peers installation
  update      Install the latest release of peers

Flags:
  -h, --help      help for peers
      --version   print the version and exit

Use "peers [command] --help" for more information about a command.
```

In command output, a relay named by its `host:port` is written without the port when the port is 443, as `relay.example.com`, and with it otherwise, as `relay.example.com:17444`; an IPv6 host keeps its brackets. A relay address `relay://<host:port>/<rendezvous id>` always carries its port, because it is pasted into commands such as `peers broker connect`, which Brokers of earlier releases that require the port must accept; a value that `peers config get` and `peers config list` print, and a command line printed to be run on another host, carry it too. Where a command takes a relay's `host:port`, such as `--address` of `peers config relay add`, the port may be left out and means 443.

Several commands accept `--json`. With it, a command writes one compact JSON document on one line to standard output and nothing else there, whose first member is `format` with the value 1. Within format 1 a release only adds members, enum words and state values; removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change. Standard error and the exit code are those of the same run without `--json`, and no error object is written. A document is complete when the command exits 0, and in the exit-1 states that `peers service status`, `peers broker connect` and `peers key create` describe; only a `peers service audit` stream that fails after its first event leaves a truncated document. A string is written exactly rather than cleaned as the text output cleans it: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other control or format character is `\uXXXX`, and a character above U+FFFF is a surrogate pair. A configuration secret gives only whether it is set, and a relay API key only its identifier and state. The `--json` of `peers chat new` and `peers chat resume` is a different option: it selects the session's line mode. Each section below states its command's flag and document.

## peers --version

Prints `peers <version>` and exits. A binary built without the version linker flag reports `peers dev`.

## peers broker list

```
peers broker list [flags]
```

Lists every other Broker known to a running Broker, including Brokers that are not peers, as a table with the columns `ALIAS`, `FINGERPRINT`, `PEER` (`yes` or `no`), `EPHEMERAL` (`yes` or `no` for a peer, `-` for a Broker that is not a peer), `STATUS`, `REACHABILITY`, `SINCE`, `DIRECTION`, `LINK`, `PATH`, `ADDRESSES` and `DETAIL`. It prints no line about this Broker, and no offline or degraded state line. The `ADDRESSES` column joins the addresses with commas. The rows keep the Broker's order, peers first and each group by alias and then fingerprint; the command does not re-sort them. With no known Broker it prints `Brokers: none`.

`STATUS` is the Broker's discovery state: `connected`, `connectable` or `not_directly_reachable`. `PEER` is `yes` for a paired Broker and `no` for one known only from a broker card; such a Broker shows `-` under `EPHEMERAL`, `REACHABILITY`, `SINCE`, `DIRECTION` and `LINK`, and its `STATUS` comes from its card, normally `connectable`. `EPHEMERAL` is `yes` for a peer that declared itself an ephemeral peer and `no` for any other peer. `LINK` is a peer's link state: `dialing`, `waiting`, `handshaking`, `established`, `backoff` or `rejected`. `PATH` says whether an established link is direct or goes through a relay: `direct`, `relay <host:port>` naming the relay, or `-` when no link is established. `REACHABILITY` is the state this Broker holds for a peer: `connected` while a link is established; `reconnecting` from the moment its link went down until a link is established again or `link.reconnect_grace` has passed; `unreachable` once that time has passed without a link, and also when no link has been established since this Broker started, when the peer refused the link for a reason a redial cannot overcome, or when every relay tried in a round says the peer is not registered there and has not restarted since the link went down. `SINCE` is the time that state began, in RFC 3339 UTC, and `-` for `connected`. A Broker of an earlier release shows `-` under both.

`DETAIL` gives the reason a peer is not connected, and is `-` when the Broker has none. Besides the reason that starts it for a peer that is `reconnecting` or `unreachable` (below), the Broker fills it in eight cases: a peer that was unpaired on the other side, `the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect`; a role mismatch, `both Brokers consider themselves the dialer for this pair; pair again to fix the roles`; an incompatible link protocol version, `link protocol version incompatible with this peer; upgrade the older Broker`, continued on the accepting side by `: peer speaks link protocol version <N>`; a link this Broker closed because the peer sent more state frames than the inbound limit allows, `the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record`; the dialer's latest attempt through a relay reaching another endpoint, `the endpoint reached through relay <host:port> is not the Broker the address names`; the dialer's latest attempt through a relay finding no registration of the peer there, `target not registered at the relay <host:port>`; the dialer's latest attempt through a relay being refused by the relay, `relay <host:port> refused: this relay user exceeded a limit: <limit> (<value>)`, naming the limit of this Broker's relay user, with ` (<value>)` left out when the relay has not reported the value, `relay <host:port> is full` or `relay <host:port> cannot join the connection at this time`; and a peer whose advertised address list was refused, `the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted`. When more than one reason applies, the texts are joined with `; `. While the dialer waits before its next attempt through a relay because the relay stated a wait when it refused, the refusal text is followed by `dials through this relay wait until <time> as the relay asked`, the time in RFC 3339 UTC and at most 10 minutes after the refusal, with `then` in place of the time when the text before it ends with the same time; the text is left out once that time has passed. For a peer that is `reconnecting` or `unreachable`, `DETAIL` starts with the latest reason a link with it is not established, in the words a send to it reports: `no link has been established since this Broker started`, `none of its addresses could be reached`, `the connection was lost`, `the peer stopped reading and this Broker's send queue filled`, `the peer broke the link protocol`, or one of the texts above; the other texts above follow, and a text equal to that reason is not repeated. For a `connected` peer, other reasons leave `DETAIL` as `-`.

- `--json` prints the list as one JSON document instead of the table (below).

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
| `link_state` | string | peer only | `dialing`, `waiting`, `handshaking`, `established`, `backoff` or `rejected` |
| `link_path` | string | established peer link only | `direct` or `relayed` |
| `relay_address` | string | relayed link only | the relay's `host:port`, with its port |
| `reachability` | string | peer only | `connected`, `reconnecting` or `unreachable` |
| `reachability_since` | string | reconnecting or unreachable | when that state began, in RFC 3339 UTC |
| `status_detail` | string | when present | the reason a peer is not connected |

Without `--json` the command takes no options apart from `-h`/`--help`. It requires no permission and shows every peer to every account. A usage error exits with code 2; any other failure exits with code 1. When the Broker runs degraded in diagnostics-only mode, the command writes nothing to standard output and fails with `peers broker list: the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers service status for the reason and the fix`, exiting with code 1.

## peers broker connect

```
peers broker connect <address> [flags]
```

Pairs this Broker with another Broker, waits for the link to the new peer and prints two lines: `Paired the <level>-level Broker with <alias> (<fingerprint>).`, then the state of the link: `Link established, direct.`, `Link established through relay <host:port>.`, `Link failed: <reason>.` when the link failed for a reason that only a user can remove, or `Link not established yet: <reason>; this Broker keeps trying, and peers broker list shows when it is up.` while this Broker is still trying, with `: <reason>` left out when the Broker gives none. The reasons are the texts of the `DETAIL` column of `peers broker list`, or `the link was removed before it was established; pair again to reconnect` when the peer was removed while the command waited. A `Link failed` line with no reason is printed as `Link failed.`. The command waits at most 15 seconds after the pairing completes. A Broker of an earlier release reports no link state, and the command prints only the first line.

- `address` is written `host:port`, a relay address `relay://<host:port>/<rendezvous id>`, or either inside `hostname(...)`. It may come before or after the options.
- `--key <key>` is a one-time pairing key created on the other Broker, or its pre-provisioned static key. The value is required, and only the double-dash form is accepted.
- `--json` prints the pairing result as one JSON document instead of the lines (below).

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

The `--key` value appears in neither standard output nor standard error.

When this Broker holds a broker card for a host name or globally routable IP address and the Broker there presents a fingerprint that matches none of the cards held for it, the pairing fails with `pairing_rejected`.

A pairing through a relay that fails at the relay fails with `relay_failed`, printed as `peers broker connect: relay_failed: <reason>`, where `<reason>` begins with one of `relay unreachable`, `relay certificate could not be verified`, `relay rejected the API key`, `no API key for the relay named in the address`, `target not registered at the relay`, `the endpoint reached through relay <host:port> is not the Broker the address names`, `relay refused: this relay user exceeded a limit`, `relay is full` or `relay cannot join the connection at this time`. When this Broker has stopped using the relay, the pairing fails without contacting it, and the line names the relay, says whether the relay rejected the API key, and why, or the Broker's registration was superseded by another registration under the same identity, and says that changing that relay's entry, with `peers config relay change <name>` or in `relays.yaml`, or restarting the Broker resumes it.

Requires write permission on the Broker's configuration file. The command exits with code 0 when the link is established or when a Broker of an earlier release reports no link state, and with code 1, writing nothing to standard error, when the link failed or is not established yet; the pairing has completed in each of these cases. In that exit-1 state the `--json` document is written in full, and a pairing failure writes nothing to standard output. Interrupting the command while it waits does not undo a pairing that has completed; `peers broker list` shows whether the peer was added. A usage error exits with code 2; any other failure exits with code 1.

## peers broker disconnect

```
peers broker disconnect <broker> [flags]
```

Removes the pairing with a Broker and prints one line, `Unpaired the <level>-level Broker from <broker>.`

- `broker` is the peer's alias when no other peer reports it, or 8 or more hexadecimal digits of its fingerprint. An alias that several peers report is refused, and the error lists each candidate as `<alias> (<fingerprint>)`. The shell completion offers an alias only when exactly one paired Broker reports it, and every paired Broker's full fingerprint.

The command takes no options apart from `-h`/`--help`. Requires write permission on the Broker's configuration file. A usage error exits with code 2; any other failure exits with code 1.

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

## Broker administration commands

The `config` and `broker` commands and `key create` connect to a running Broker, without starting one. They choose the Broker by the operating system account that runs them, with no command-line option to select a level: this account's running user Broker first, then the system Broker this account may use. An account that runs its own user Broker and wants to manage the system Broker must run the command with `sudo`. The `service` commands that talk to a running Broker, namely `status`, `audit`, `online` and `offline`, use the same account-based choice; their sections describe it. [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) explains the choice and the settings.

An account that may not connect to the system Broker's socket gets `cannot reach the system Broker at <path>: permission denied` on standard error and exits with code 1; the message never says whether the Broker runs.

The commands that change the Broker's state, namely `config set`, `config relay add`, `config relay change`, `config relay remove`, `key create`, `broker connect` and `broker disconnect`, and also `service online` and `service offline`, name the level of the Broker they acted on, `user` or `system`, in the first line they print. A Broker of an earlier release reports no level; the line then says `the Broker` in place of `the <level>-level Broker`, and nothing else changes. The `config relay add`, `config relay change` and `config relay remove` commands are the exception: they need the level to find the relay entries file, so a Broker that reports no level is refused before the command writes anything, with `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`.

The Broker decides the permission of each command from the account that runs it, using the same rules as the matching tool. In the audit records left by the write commands, `account` is the account that ran the command and `actor` is empty. When an administrator runs a command with `sudo`, a system Broker authorizes it against root's permissions. A member of the system Broker's admin group can manage it without `sudo` when the account runs no user Broker of its own; [Manage a Broker by file permission]({{< relref "/docs/guides/management-permissions" >}}) explains the group. These commands do not pass through Claude Code's approval. When the Broker denies a command, its error message, which contains the path of the file it acts on, the configuration file or `relays.yaml`, is written to standard error and the command exits with code 1.

These commands follow the output conventions of `peers service status`: an empty value is written `-`.

## peers config list

```
peers config list [flags]
```

Prints every configuration item of a running Broker, one per line as `<key> = <value>`, sorted by `key`.

`pairing.static_key` is printed as `set` or `unset`, never by value. A duration is printed in Go's form, for example `10m0s`; `get_config` trims it to `10m`.

- `--json` prints the result as one JSON document instead of the lines: `{"format":1,"entries":[...]}`, `format` first and `entries` sorted by `key`. Each entry has a `key`, a `type` (`string`, `bool`, `int`, `duration`, `string_list` or `secret`) and, except for a secret, a `value`; a secret has `set` (true or false) and no `value`, and no secret value is ever printed. A duration is in Go's form (`10m0s`) and an empty string list is `[]`. For example:

```json
{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"},{"key":"pairing.static_key","type":"secret","set":true},{"key":"probe.interval","type":"duration","value":"10m0s"}]}
```

The document's members are:

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | the document format, `1` |
| `entries` | array | always | the configuration items, sorted by `key` |
| `entries[].key` | string | always | the configuration key |
| `entries[].type` | string | always | the value's kind |
| `entries[].value` | JSON value of the entry's type | every entry except a secret | the value; a duration is its Go form, and an empty string list is `[]` |
| `entries[].set` | boolean | a secret only | whether the secret is set; its value is never printed |

Requires read permission on the Broker's configuration file; on a user Broker the account has it. The text output, the standard error and the exit codes are the same without `--json`. A usage error exits with code 2; any other failure exits with code 1.

## peers config get

```
peers config get <key> [flags]
```

Prints the named configuration item as `<key> = <value>`. Only one key is read; to print every item, use `peers config list`.

`pairing.static_key` is printed as `set` or `unset`, never by value. A duration is printed in Go's form (`10m0s`), as in `peers config list`, unlike `get_config` (`10m`). An unknown key fails. The shell completion offers the configuration keys.

- `--json` prints the same document as `peers config list`, with one entry. It has `format` first and `entries` with the entry's `key` and `type`, and either `value`, or `set` for a secret. For example:

```json
{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"}]}
```

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | the document format, `1` |
| `entries` | array | always | the one item requested |
| `entries[].key` | string | always | the configuration key |
| `entries[].type` | string | always | the value's kind |
| `entries[].value` | JSON value of the entry's type | every entry except a secret | the value; a duration is its Go form, and an empty string list is `[]` |
| `entries[].set` | boolean | a secret only | whether the secret is set; its value is never printed |

Requires read permission on the Broker's configuration file; on a user Broker the account has it. The text output, the standard error and the exit codes are the same without `--json`, and an unknown key still fails. A usage error exits with code 2; any other failure exits with code 1.

## peers config set

```
peers config set <key> <value> [flags]
```

Changes one configuration item and prints the change as `Changed <key> on the <level>-level Broker: <old> -> <new>`.

- `key` and `value` are both required. The shell completion offers the configuration keys.
- `pairing.static_key` cannot be changed here; it is set in the configuration file only.
- No key of a relay entry, `relays.<name>.<field>`, can be changed here. The command fails, naming `peers config relay change`, `peers config relay remove` or `peers config relay add` and `relays.yaml`; relay entries change only with `peers config relay` or in `relays.yaml`.

When the Broker runs with `--listen`, that option fixes `broker.listen` and `config set` cannot change it; [Configuration keys]({{< relref "docs/reference/configuration" >}}) gives the rule.

Requires write permission on the Broker's configuration file. A usage error exits with code 2; any other failure, including a key the Broker rejects, exits with code 1.

## peers config relay add

```
peers config relay add <name> --address <host[:port]> --key-file <path> [flags]
```

Adds a relay entry to `relays.yaml`, the Broker's relay entries file beside its configuration file, and waits for the running Broker to adopt it. It edits the file of the level the running Broker reports, or, with no Broker running, the system-level file when run as root and the account's own user-level file otherwise. The command selects the Broker as the other `config` commands do. The relay entry commands read and write only `relays.yaml`; a `relays` section left in the configuration file is ignored and never read.

- `--address <host[:port]>` is required; a missing port means 443. The address is stored in canonical form, with its port.
- `--key-file <path>` is required and names a file, or `-` reads standard input; no option takes the key itself. When standard input is a terminal the command writes `Relay API key: ` to standard error and reads one line without echo. A named file must be a regular file that other accounts can neither read nor write, and standard input that is a regular file follows the same rule; restrict it with `chmod 600 <path>`. A named file other accounts can read or write fails with `<path> can be read or written by other accounts; restrict it with chmod 600 <path> and run the command again`, and such a standard input fails with `standard input can be read or written by other accounts; restrict the file it reads with chmod 600 and run the command again`. At most 1 KiB is read, surrounding whitespace is ignored, and the rest must be one relay API key, `prk_` followed by 52 characters, or the command fails.
- `--register` defaults to true; `--register=false` adds the entry with registration off.
- `--trust-self-signed` defaults to false and accepts the relay's self-signed certificate when set.

It prints `Added relay entry <name> (<address>) to the <level>-level Broker's relay entries file <path>.` With no Broker running it then prints `No Broker is running; the change applies when the Broker starts.` and exits 0. Otherwise it waits at most 10 seconds for the Broker to report the new relays digest and at most 60 more seconds for the outcome, through the Broker's retries. For an entry set to register it keeps waiting while the state is `registering`, whatever its detail, and prints `The Broker adopted it; relay <name> is registered.` when the state is `registered`, or `The Broker adopted it; relay <name> is <state>: <detail>.` when it is a state the Broker does not retry by itself, such as `registration failed`. For an entry with registration off it waits until the relay reports the entry's relay user or the Broker stops using the relay, then prints `The Broker adopted it; relay <name> is registration off and the relay accepted its key.` or, when the Broker stopped using the relay, `The Broker adopted it; relay <name> is registration off: <detail>.`. The first time it sees a failed attempt and keeps waiting, it writes one line to standard error: `An attempt to register at relay <name> failed: <detail>; waiting for the next attempt.` for an entry set to register, whose detail gives the time of the next attempt, or `An attempt to confirm the key at relay <name> failed; waiting for the next attempt at <time>.` for an entry with registration off. When the Broker does not adopt the change in time it prints `the running Broker has not adopted the change within 10 seconds; its run log gives the reason`. When the 60 seconds pass without an outcome, or sooner when the Broker's next attempt is not due within them, it prints `The Broker adopted it; relay <name> is registering: <detail>; the Broker keeps trying, and peers service status shows the outcome.` for an entry set to register, `relay <name> is still registering; the Broker keeps trying, and peers service status shows the outcome` when that entry has no detail, and `relay <name> has not yet confirmed its key; the Broker keeps trying, and peers service status shows the outcome` for an entry with registration off. On `SIGINT` or `SIGTERM` while it waits it stops within a second and writes `peers config relay add: interrupted while waiting for the Broker; the change stays in the file, and peers service status shows the outcome` to standard error. When the running Broker reports a configuration digest but no relays digest, it predates the relay entries file: the change stays in the file, the command prints `the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again`, and it exits 1. The command makes no request to a relay.

Requires write permission on `relays.yaml`, and the file's owner, group and mode are kept: a caller who is neither root nor the file's owner fails, naming the owner, and writes nothing. When the file is missing, the command creates it with the configuration file's owner, group and mode, or with the caller as owner and mode `0600` when there is no configuration file. A usage error exits with code 2. It exits 1 on any failure before writing, on a failed or pending outcome and when interrupted while waiting; with registration off it exits 0 only when the relay accepted the key and 1 otherwise. The change stays in the file.

## peers config relay change

```
peers config relay change <name> [flags]
```

Changes the named relay entry and waits for adoption as `add` does. It takes any of these:

- `--address <host[:port]>` changes the address, a missing port meaning 443, stored in canonical form with its port.
- `--key-file <path>` changes the key, read as in `add`.
- `--register`=<bool> changes whether the Broker advertises the relay.
- `--trust-self-signed`=<bool> changes whether the Broker accepts the relay's self-signed certificate.

A field not given keeps its value. With none of the four it is accepted only for an entry that still carries an obsolete `relays.<name>.fingerprint` field, which it removes, and otherwise fails as a usage error with `peers config relay change needs at least one of --address, --key-file, --register and --trust-self-signed`. It prints `Changed relay entry <name> (<address>) in the <level>-level Broker's relay entries file <path>.` and then the same adoption, outcome, standard error and interruption lines as `add`, the interruption line naming `peers config relay change`. A name with no entry fails, naming `peers config relay add <name>`; the key-file and permission rules are those of `add`. A usage error exits with code 2; any failure before writing, a failed outcome, a pending one and an interruption while waiting exit with code 1, and with registration off it exits 0 only when the relay accepted the key.

## peers config relay remove

```
peers config relay remove <name>
```

Removes the named relay entry and waits for the Broker to adopt the change. It prints `Removed relay entry <name> (<address>) from the <level>-level Broker's relay entries file <path>.` and then `No Broker is running; the change applies when the Broker starts.` with no Broker, or, after the Broker adopts it, `The Broker adopted it.` It takes no flag, and a name with no entry fails. On `SIGINT` or `SIGTERM` while it waits it stops within a second and writes `peers config relay remove: interrupted while waiting for the Broker; the change stays in the file, and peers service status shows the outcome` to standard error. A usage error exits with code 2; any failure exits with code 1.

## peers config relay list

```
peers config relay list [flags]
```

Prints one row per entry in file order with the columns NAME, ADDRESS, REGISTER, TRUST-SELF-SIGNED, API-KEY, STATE and DETAIL. REGISTER and TRUST-SELF-SIGNED are `true` or `false`, and API-KEY is always `set`. STATE and DETAIL come from the running Broker's relay of the same name and address and are `-` when no Broker runs or no such relay exists; an empty detail is `-`. Below the table it prints one line per obsolete field, `ignored: relays.<name>.fingerprint is no longer used; remove it with peers config relay change <name>`. A file with no entry prints `No relay entry in <path>.`

- `--json` prints the result as one JSON document instead of the table: `{"format":1,"level":...,"file":...,"entries":[...]}`, `format` first. `level` is the level whose relay entries file was read, `file` is that file's path, relays.yaml, and `entries` lists the entries in file order. Each entry has `name`, `address` (canonical, with its port), `register`, `trust_self_signed` and `api_key_set`, which is always `true`; no key is ever printed. Where the table prints an `ignored:` line for an entry, that entry also has `obsolete_fields`, the key names those lines report. A file with no entry gives `"entries":[]`. For example:

```json
{"format":1,"level":"user","file":"/home/user/.peers/relays.yaml","entries":[{"name":"home","address":"relay.example.net:17444","register":true,"trust_self_signed":false,"api_key_set":true,"obsolete_fields":["relays.home.fingerprint"]}]}
```

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | the document format, `1` |
| `level` | string | always | `user` or `system`, the level whose file was read |
| `file` | string | always | the path of relays.yaml, the file that holds the entries |
| `entries` | array | always | the entries in file order; empty when the file has none |
| `entries[].name` | string | always | the entry's name |
| `entries[].address` | string | always | the relay's canonical `host:port` |
| `entries[].register` | boolean | always | whether this Broker advertises the relay |
| `entries[].trust_self_signed` | boolean | always | whether the Broker accepts the relay's self-signed certificate |
| `entries[].api_key_set` | boolean | always | whether the entry has an API key; always `true`, and the key is never printed |
| `entries[].obsolete_fields` | array of strings | an entry the text prints `ignored:` lines for | the key names those lines report |

Requires read permission on `relays.yaml`. The text output, the standard error and the exit codes are the same without `--json`. A usage error exits with code 2; any failure exits with code 1.

## peers service run

```
peers service run [flags]
```

Runs a Broker, or with `--relay` the relay service of the caller's level, in the foreground until it receives `SIGINT` or `SIGTERM`. The service definitions start the Broker, or the relay, this way.

- The command runs the Broker of the level of the account that runs it: root runs the system Broker and every other account its own user Broker. No option selects the level.
- `--listen <address>` overrides `broker.listen` for this run only. It applies to the Broker only; with `--relay` it is a usage error. The address uses the same syntax as the configuration key, for example `:17443` or `127.0.0.1:17443`. An empty value is rejected with a usage error; to stop listening, set `broker.listen` to an empty value in the configuration file.
- `--allow-degraded` keeps the Broker running after certain startup failures instead of exiting. It applies to the Broker only; with `--relay` it is a usage error. An unavailable listen address, including one rejected by the low-port rule, leaves it serving local sessions in a local-only degraded run; an unavailable data directory or audit log leaves it in a diagnostics-only run. Either way it answers on the local socket and reports the failure. Without the option, a startup failure reports its cause on standard error and exits, and an unavailable listen address exits with code 4. Configuration errors, a `broker.local_socket_group` that does not exist and failures before the account lock exit either way. The service definition always passes the option; a foreground run does not. A local-only run starts listening by itself once the address becomes available or `broker.listen` changes. A diagnostics-only run retries when the configuration file changes and once a minute, and `peers service restart` also works after the fix. Neither recovery restarts the process.
- `--relay` runs the relay service of the caller's level in the foreground instead of the Broker: the relay account runs the system-level relay, root is refused with `a system-level relay runs as account peers-relay; start the service with sudo peers service start --relay, or run it in the foreground with sudo -u peers-relay peers service run --relay` while the relay's configuration sets `relay.address`, and every other account runs its own user-level relay. Its configuration file, users and keys file, data directory, lock file and status record are those listed under [Files and paths]({{< relref "docs/reference/files" >}}).

Without `--listen`, the configured `broker.listen` applies. A usage error exits with code 2. A startup failure exits with the code for its cause: 3 when another Broker of this account already runs and holds the account lock, 4 when the listen address is unavailable, 5 when the configuration is invalid and 8 when the runtime directory is not usable. Any other failure exits with code 1. With `--relay`, a startup failure exits with code 1 and names the configuration item or file at fault, and an orderly stop exits with code 0.

## peers service install

```
peers service install [flags]
```

Installs a service definition, enables the service and starts the Broker immediately. It waits up to 20 seconds for the Broker to answer; a timeout fails the install, reports where the service logs go and includes the reason from the last `startup_failed` entry in that log. Reinstalling replaces the running Broker with the new binary. [Install `peers`]({{< relref "/docs/guides/install" >}}#installation-output) lists what the install reports.

- The command installs the service of the level of the account that runs it: root installs the system service and every other account the user service. No option selects the level.
- `--relay` installs the relay service of the caller's level instead of the Broker service. It generates the relay configuration file and the users and keys file from the relay's templates, owned by the account that runs the install, with mode `0600`; an existing file is left unchanged. Installing the relay provides no administration group: `--admin-group` together with `--relay` is a usage error that exits with code 2 and prints `--admin-group applies only to the system-level Broker service, not to the relay service`.
- The user service starts the Broker when the account logs in. It must not run as root. On macOS it must run in a graphical login session. If `~/.peers/config.yaml` does not exist, it generates the file, owned by the account that runs the install with mode `0600`; an existing file is left unchanged.
- The system service starts the Broker at boot. It must run as root. The command creates the `peers` group when it does not exist, and uses it without changing its members when it does. If `/etc/peers/config.yaml` does not exist, it generates the file, owned by `root` with group `peers` and mode `0660`; an existing file is left unchanged.
- `--admin-group <name>` uses another group and takes effect only in the system installation; given by an account other than root it is a usage error that exits with code 2 and prints `--admin-group applies only to the system-level Broker service; run the command with sudo`. The name may start only with a lowercase letter or an underscore and may contain only lowercase letters, digits, underscores and hyphens. An existing group that lists members is refused when this install generates a new configuration file, `--admin-group` did not name it and no earlier installation recorded it, with `peers service install: cannot use the existing group "<group>" as the administration group: its members <a, b and c> would be able to manage the system Broker; pass --admin-group <group> to accept them, or pass --admin-group with another name`, where a single member is named as `member <a>`; the install writes nothing and exits with code 1. Naming the group with `--admin-group` accepts its members, and a group whose group id is 0 is refused outright. The members are not read when `--admin-group` names the group or when the configuration file already exists; a group an earlier installation recorded in `/var/lib/peers/admin-group` is not refused, but its members are still read and listed.

The summary is:

```
peers <version> Broker service installed (<level> level, starts at <login|boot>)
  binary:      <path>
  config:      <path> (generated|kept)
  admin group: <name> (created | existing | existing, members: <names> | existing, no members listed)
  run log:     <journalctl command | log file>
  audit log:   <path>
  start:       [sudo ]peers service start
  stop:        [sudo ]peers service stop
  restart:     [sudo ]peers service restart
  uninstall:   [sudo ]peers uninstall
```

`admin group:` appears only for the system-level service, and `sudo ` only at the system level.

The generated file is a template that lists every configuration key: keys with a fixed default are written out, and the remaining keys are comments with an example value or an empty placeholder. The install summary's `config:` line ends with `(generated)` when it wrote the file and `(kept)` when the file already existed; a system install that kept an existing file also prints `To delegate administration, run: chgrp <group> <path> && chmod 0660 <path>`. Running that command makes the group own the configuration file of an existing installation, and the group's members then manage the Broker without `sudo`; [Manage a Broker by file permission]({{< relref "/docs/guides/management-permissions" >}}) explains the group. A system installation's summary also has an `admin group:` line naming the group and how the install obtained it:

```
  admin group: peers (created)
  admin group: peers (existing, members: alice, bob)
  admin group: peers (existing, no members listed)
  admin group: peers (existing)
```

`(created)` means this install created the group. `(existing, members: <a, b>)` means it reused a group and read these members, and `(existing, no members listed)` means the group lists none. `(existing)` alone means the install did not read the members: `--admin-group` named the group, or an existing configuration file was kept. Do not assign the file to the group when `broker.listen` uses a port below 1024; [Configuration keys]({{< relref "docs/reference/configuration" >}}#types-and-constraints) gives the rule and the fix.

The relay summary is:

```
peers <version> relay service installed (<level> level, starts at <login|boot> | not started)
  binary:      <path>
  config:      <relay.yaml path> (generated|kept)
  users:       <relay-users.yaml path> (generated|kept)
  run log:     <journalctl command | log file>
  start:       [sudo ]peers service start --relay
  stop:        [sudo ]peers service stop --relay
  restart:     [sudo ]peers service restart --relay
  remove:      [sudo ]peers service remove --relay
  uninstall:   [sudo ]peers uninstall
```

`users:` names the relay's users and keys file. The relay service starts only when its configuration file sets `relay.address`; without it the install writes and registers the definition but leaves it disabled, the first line ends `not started)`, and the command prints these two lines and exits with code 0:

```
The relay service was not started: <config path> does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run [sudo ]peers service start --relay.
```

If a Broker that this service did not start is already running at that level, the install fails and asks you to stop that Broker first.

Before it writes or enables the service, the install checks the listen address it will use. When the address is in use, the install fails without registering a service, and the error gives the address, the configuration file and `broker.listen`. For the relay the address is `relay.listen`, when unset with `self_signed` `:443` when `relay.address` names no port and `:17444` when it names one, and `127.0.0.1:17444` with `off`; the error names the relay configuration file and that key. At the user level a port below 1024 that cannot be bound fails with a line saying that a user-level relay cannot bind it. A reinstall recognizes its own running service, stops it and waits up to 20 seconds for it to release the address; when another process holds the address, an installed service is left alone. A service that a failed install wrote or enabled does not start at boot or login, and when it stopped an existing service, the error gives the command to restore it.

The service definition starts the Broker with `service run` and always passes `--allow-degraded`; it names no level. When the Broker runs degraded after the service is registered, the install keeps the service installed and running, prints `The Broker is running degraded; run [sudo ]peers service status to see why and how to fix it.` on standard error and exits with code 3; the reason and the fix are printed only by `peers service status`. `peers service start` and `peers service restart` exit with code 3 in the same situation.

On Linux the command uses systemd and runs `systemctl daemon-reload`, `systemctl enable` and `systemctl restart`, with `--user` for the user service. On macOS it writes and loads a launchd job. A system-level install resolves symbolic links in the executable's path and writes the real path into the service definition; it does not check the owner or permissions of the executable or of its directories. An executable under the temporary directory is refused.

The service files and paths are listed under [Files and paths]({{< relref "docs/reference/files" >}}); [Guides]({{< relref "docs/guides" >}}) covers installing and running the service.

The install script in the release archive installs the service with this command.

A usage error exits with code 2; a degraded run exits with code 3; any other failure exits with code 1.

## peers service remove

```
peers service remove [flags]
```

Stops and removes only the installed service. The binary and the MCP registration stay, and so do configuration, identity and audit logs; [peers uninstall](#peers-uninstall) removes the whole installation.

The command acts on the level of the account that runs it: root removes the system service and every other account the user service. No option selects the level.

- `--relay` removes the relay service of the caller's level instead of the Broker service.

On success it prints `Removed the <level>-level Broker service (<name>).` for the Broker, or `Removed the <level>-level relay service (<name>).` with `--relay`; `<name>` is `peers.service` or `peers-relay.service` on Linux and `io.github.wangzw.peers` or `io.github.wangzw.peers.relay` on macOS. When the level has no service of the kind the command prints `No Broker service is installed at the <level> level; nothing was removed.` or `No relay service is installed at the <level> level; nothing was removed.` and succeeds, so it can be repeated, except that an account other than root whose user level has nothing of the kind while the system level has a service of that kind exits with code 1 and is told to run `sudo peers service remove` or `sudo peers service remove --relay`.

A usage error exits with code 2; any other failure exits with code 1.

## peers service start, stop and restart

```
peers service start [flags]
peers service stop [flags]
peers service restart [flags]
```

Starts, stops or restarts the installed service.

The command acts on the level of the account that runs it: root selects the system service and every other account the user service. No option selects the level.

- `--relay` acts on the relay service of the caller's level instead of the Broker service.

On success the command prints `The <level>-level Broker service has started.`, `The <level>-level Broker service has stopped.` or `The <level>-level Broker service has restarted.`, or the same lines with `relay` in place of `Broker` when `--relay` is given, with `<level>` `user` or `system`.

On Linux `start` enables the service before starting it, so a service disabled by an earlier failure starts again at the next boot or login. `stop` does not disable the service, so it starts again at the next login or boot. When that level has no installed service of the kind, the command exits with code 1 with `no Broker service is installed at the <level> level; install it with [sudo ]peers service install` or, with `--relay`, `no relay service is installed at the <level> level; install it with [sudo ]peers service install --relay`; an account that has only the system service of the kind installed is instead told `no <kind> service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service <command>[ --relay]`.

With `--relay` at the system level, when the relay account does not exist and the installed relay definition runs the relay as that account, `start` and `restart` exit with code 1, print `cannot start the service: the relay account peers-relay does not exist; run sudo peers service install --relay to create it` or the same beginning `cannot restart the service:`, and run no service-manager command. A relay definition an earlier release installed runs the relay as root and starts and restarts as before.

`start` and `restart` wait for the Broker to answer and check whether it runs degraded, as an install does. A degraded run prints the same one sentence on standard error and exits with code 3; this applies to the Broker only, because the relay has no degraded state. [peers service install](#peers-service-install) gives the reason and the other exit codes. A usage error exits with code 2.

## peers service status

```
peers service status [flags]
```

Connects to a running Broker, without starting one, and describes this Broker: a header, the degraded and offline lines where they apply, the `Agents` table, the `Relays` table and, when a newer release exists, the update line. With `--relay`, it describes the relay service of the caller's level instead.

The header is:

```text
Broker service, <level> level
  version:      peers <current_version>
  alias:        <alias>
  fingerprint:  <64 lowercase hex>
  addresses:    <kind> <addr>, <kind> <addr>
```

`<level>` is `user` or `system`, as the Broker reports it; when the Broker reports no level, the first line is `Broker service` alone. `version` is the version the running Broker reports. `alias` is this Broker's effective alias and `fingerprint` its own fingerprint, 64 lowercase hexadecimal digits. `addresses` is this Broker's advertised address list in order, each item written `kind addr` and the items joined with `, `; an empty list is `-`.

The degraded lines appear only during a degraded run, and the offline line only when the Broker is offline and not in diagnostics only. A degraded run prints `Broker: degraded (local only): <reason>` or `Broker: degraded (diagnostics only): <reason>` and then `Fix: <fix>`. An offline Broker prints `Broker: offline; messages from other hosts are refused. Run peers service online to accept them.`

After one blank line comes the Agents section: `Agents (<n>):` and a table with the columns `ADDRESS`, `ACCOUNT`, `STATUS`, `TOPICS` and `PREVIOUS NAME`, or `Agents: none`. The Broker lists every registered agent; without read permission on its configuration file it lists only the caller's own agents.

After one blank line comes the Relays section: `Relays (<n>):` and a table with the columns `NAME`, `ADDRESS`, `STATE`, `USER`, `CONNECTIONS`, `SENT` and `DETAIL`, or `Relays: none`. It lists every configured relay in configuration order: `NAME` is the entry name, `ADDRESS` the relay's `host:port`, `STATE` its state written `registered`, `registering`, `registration failed` or `registration off`, `USER` the relay user the entry's key belongs to, `CONNECTIONS` that relay user's relayed connections against its limit, written as `3/32`, `SENT` the bytes that relay user has sent through the relay, written `<n> B` below 1 KiB and otherwise with one decimal in IEC units such as `1.2 GiB`, and `DETAIL` the reason for the latest failure, or `-` when there is none. `USER`, `CONNECTIONS` and `SENT` are as the relay last reported them, which the Broker asks at least every 5 minutes, and `-` until the relay has answered. Below the table comes one line for each relay reached through an HTTP proxy: `relay <name>: reached through proxy <host:port>`, naming the proxy's address and never its credentials. Then, before any `ignored:` line, comes one line for each relay that refused a dial to this Broker within the last hour: `relay <name>: a dial to this Broker was refused at <time> because this relay user is at its <limit> limit`, `<time>` in RFC 3339 UTC. No relay API key appears in the table. Every account that can use the Broker sees the header, the state lines, the relays and the update line.

When a newer formal release is available, one blank line and then one more line:

```text
Update: <latest> available (running <current_version>); run [sudo ]peers update
```

`<latest>` is the newest release and `<current_version>` the version the running Broker reports; `sudo ` appears only when the level is `system`. No newer release means no such line. Turning off `update.check` removes the line: the Broker stops checking and stops reporting an available version. [Configuration keys]({{< relref "docs/reference/configuration" >}}) lists the two update keys.
- `--relay` shows the relay service of the caller's level instead of the Broker. It reads the service manager and the relay's status record and never contacts a Broker.
- `--json` prints the result as one JSON document instead of the text lines described here, under the rules the flag's paragraph gives above. The exit codes are those of the run without the flag; a failure that writes no document writes its line to standard error as without the flag.

  While a Broker answers the document is:

  ```json
  {"format":1,"service":"broker","level":"user","state":"running","version":"{{< release >}}","alias":"host-a","fingerprint":"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f","advertised_addresses":[{"kind":"direct","addr":"host-a.example:17443"}],"offline":false,"agents":[],"relays":[],"obsolete_keys":[],"available_version":"0.11.0"}
  ```

  | Member | Type | When present | Meaning |
  |---|---|---|---|
  | `format` | integer | always | 1. |
  | `service` | string | always | `broker`. |
  | `level` | string | when the Broker names one | `user` or `system`. |
  | `state` | string | always | `running` while the Broker answers; otherwise `not_running`, `not_installed` or `no_permission`. |
  | `version` | string | while the Broker answers | The version it reports. |
  | `alias` | string | while the Broker answers | This Broker's effective alias. |
  | `fingerprint` | string | while the Broker answers and has one | This Broker's fingerprint, 64 lowercase hexadecimal digits. |
  | `advertised_addresses` | array of `{kind, addr}` | while the Broker answers | This Broker's addresses in order, `[]` when there are none. |
  | `offline` | boolean | while the Broker answers and is not diagnostics only | Whether it refuses messages from other hosts. |
  | `degraded` | `{level, reason, fix}` | only during a degraded run | `level` is `local_only` or `diagnostics_only`. |
  | `agents` | array of `{address, account, status, topics, previous_name}` | while the Broker answers and is not diagnostics only | The agents, sorted by address; `topics` is sorted and `[]` when there are none, `status` is left out when the Broker does not report one, and `previous_name` appears only when the agent has one. |
  | `relays` | array of `{name, address, state, detail, proxy, user, connections, connection_limit, bytes_sent, notice}` | while the Broker answers and is not diagnostics only | The configured relays in configuration order; `address` keeps its port. `proxy` is the `host:port` of the HTTP proxy the relay is reached through, present only when the environment selects one. `user`, `connections`, `connection_limit` and `bytes_sent` appear once the relay has answered. |
  | `obsolete_keys` | array of strings | always | The ignored keys, `[]` when the Broker ignores none. |
  | `available_version` | string | only when a newer release is known | The newest release. |

  `state` is the lowercase word the table gives, and the relay and agent states are the lowercase words of the `STATE` and `STATUS` columns with their spaces kept. An enum value the command does not know is written as its decimal string. Strings are the exact text the Broker supplies, not the escaped form the text lines use; a control character or Unicode format character is written as a JSON escape. A diagnostics-only run writes only `format`, `service`, the `level` it names, `state`, `version`, `alias`, `fingerprint` when it has one, `advertised_addresses` and `degraded`, and exits with code 1.

  A run without an answering Broker writes one of these documents, nothing to standard error and exits with code 1:

  ```json
  {"format":1,"service":"broker","level":"user","state":"not_running"}
  {"format":1,"service":"broker","level":"system","state":"not_installed"}
  {"format":1,"service":"broker","level":"system","state":"no_permission"}
  ```

  `level` is `user` or `system`: for `not_running` the level whose Broker service is installed, for `not_installed` the caller's own level, and for `no_permission` the level of the socket the account may not reach.

  Without `--json` the output is the text described here, byte for byte.

The command talks to the Broker the account selector chooses, with no option to select a level: this account's running user Broker first, then the system Broker this account may use. `sudo` is needed only when this account runs a user-level Broker and the command must act on the system Broker.

In a diagnostics-only degraded run the command prints only the header, with the alias the reply carries and `-` for the empty fingerprint and addresses, the degraded line and the `Fix:` line, and exits with code 1.

When no running Broker is found, the command prints the state of the installed Broker services to standard output, writes nothing to standard error and exits with code 1:

- an account other than root whose user level has an installed Broker service:

  ```text
  Broker service, user level
    state:        installed, not running; start it with peers service start
  ```

- otherwise, when the system level has one:

  ```text
  Broker service, system level
    state:        installed, not running; start it with sudo peers service start
  ```

- otherwise `No Broker service is installed at the user or system level; install one with peers service install.` For root, which has no user level, it is `No Broker service is installed at the system level; install one with peers service install.`

When the account may not connect to the system Broker's socket, the command prints this state line to standard output, writes nothing to standard error and exits with code 1:

```text
Broker service, system level
  state:        cannot reach the system Broker at <path>: permission denied
```

The line names the socket and the refused permission and never says whether the Broker runs, which this account cannot observe.

Text that the Broker supplies is printed with escapes: a tab, a line break, a line separator or a paragraph separator becomes a space, and any other control character or Unicode format character is shown as `\xNN`, `\uNNNN` or `\UNNNNNNNN`, by its code point.

The command exits with code 0 when the Broker answers, including in a local-only degraded run; with code 1 for a diagnostics-only run, no running Broker or any other failure; and with code 2 for a usage error.

With `--relay` the command prints the relay service and its status record:

```
Relay service, <level> level
  state:        running (pid <pid>)
  note:         the relay has not updated its status since <RFC 3339 UTC>
  version:      peers <version>
  address:      <address>
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       <listen address>
  data dir:     <data directory>
  started:      <RFC 3339 UTC>
  users:        <n> (<k> API keys)
  connections:  <n> (<u> unauthenticated; <e> evicted since start)
  registrations: <n>
  pending dials: <n>
  relayed connections: <n> of <max> (<t> waiting for bandwidth, <r> of them for the relay-wide limit)
  bytes forwarded: <bytes forwarded>
  memory:       <bytes per relayed connection> per relayed connection
  pending restart: <key>, <key> (take effect at the next start)

Warnings:
  <message>

Usage (<n>):
  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA
  <user>  <n>            <n>          <bytes>  -

Update: <available> available (running <version>); run [sudo ]peers update
```

`state` is `running (pid <pid>)` when the relay's status record describes the running service and it serves, `running (pid <pid>), not serving` when the record describes a relay that holds because its `listen` is empty, `running (pid <pid>); its status record cannot be read: <reason>` when a record exists at one of the level's paths but the reader refused it, `starting` when the service manager runs the relay and no record describes it, and `not running; start it with [sudo ]peers service start --relay` when it is installed but stopped or disabled. The `bytes forwarded:` line, the `memory:` line and the `Usage` section appear only while the relay runs; the record gives one `Usage` row per relay user, and the section reads `Usage: none` when it lists none.

`note:` appears only when the record's `updated_at` is more than 30 seconds old and gives that time. `address:` appears only when the record carries an address, and `tls:` only when it carries a deployment mode: `self_signed`, with the date until which the generated certificate is valid when the record carries one, or `off` behind a gateway. `listen:` is the bound address. `data dir:` is the data directory the running relay uses: the directory `relay.data_dir` names, or the level's default. `pending restart:` appears only when `pending_restart` is not empty and names the changed keys that take effect at the next start, in record order, joined by `, `. `Warnings:` appears after a blank line only when the record carries warnings, one message per line in record order. `Update:` appears after a blank line only when the relay reports an available version. Only a serving relay prints `address:`, `tls:`, `listen:` and the counts; a holding relay prints only `note:`, `version:`, `started:`, `Warnings:` and `Update:`; an unreadable record prints nothing else.

Text the relay supplies is printed with the same escapes as text the Broker supplies, described above. The output names no certificate fingerprint, has no `Agents` or `Peers` table and names no relay user or key. Times are written in RFC 3339 UTC.

With `--json`, the relay form writes one document instead of the text above, one compact line on standard output whose first member is `format` 1, under the rules the flag's paragraph gives above:

```json
{"format":1,"service":"relay","level":"system","state":"running","pid":4242,"stale":false,"record":{"pid":4242,"version":"{{< release >}}","started_at":"2026-12-09T10:00:00Z","updated_at":"2026-12-09T10:05:00Z","listen":":17444","address":"relay.example.com:17444","tls":"self_signed","self_signed_not_after":"2027-03-03T00:00:00Z","users":2,"keys":3,"connections":5,"unauthenticated":1,"evictions":0,"registrations":4,"pending_dials":0,"relayed_connections":1,"max_relayed_connections":512,"throttled_connections":0,"relay_throttled_connections":0,"bytes_forwarded":1258291,"memory":{"per_relayed_connection":245760},"usage":[{"user":"alice","registrations":1,"relayed_connections":2,"control_connections":3,"bytes_sent":2048,"relayed_connections_opened":0,"throttled_ms":0}],"warnings":[]}}
```

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | 1. |
| `service` | string | always | `relay`. |
| `level` | string | always | `user` or `system`, the level the text names. |
| `state` | string | always | `running`, `holding`, `starting`, `record_unreadable`, `not_running` or `not_installed`. |
| `pid` | integer | when the state carries one | The relay's process id: `running`, `holding`, `starting` and `record_unreadable`. |
| `stale` | boolean | while a record describes the relay | Whether the record is more than 30 seconds old. |
| `detail` | string | `record_unreadable` | The reason the record cannot be read. |
| `record` | object | while a record describes the relay | The record's fields the text shows, named as the [status record file]({{< relref "docs/reference/files" >}}) names them, with `warnings`, `usage` and `available_version`; the fields that belong only to a serving relay are left out for a holding one, as the text leaves them out. |

`record.usage` is one item per relay user in the record's order, with the members the status record file names, and `record.warnings` is one item per warning with `code` and `message`. A list with no items is `[]`, and a member whose value does not apply is left out.

A relay that is not running or not installed writes one of these documents, nothing to standard error and exits with code 1:

```json
{"format":1,"service":"relay","level":"user","state":"not_running"}
{"format":1,"service":"relay","level":"user","state":"not_installed"}
```

A `record_unreadable` document names the reason in `detail`, and a `holding` document carries its `pid` and `record`; both exit 1. `running` and `starting` exit 0. A user-level run that finds the relay only at the system level fails on standard error with empty standard output, as without the flag. Without `--json` the output is the text described here, byte for byte.

With no relay service at the level the command prints `No relay service is installed at the <level> level; install one with [sudo ]peers service install --relay.`, or the `sudo` hint of the control commands when the caller is not root and the system level has one. With `--relay` the command exits with code 0 when the relay is running or starting, 1 when it holds, its record cannot be read, it is not running or no relay service is installed, and 2 for a usage error.

A usage error exits with code 2; any other failure exits with code 1.

## peers service online and offline

```
peers service online [flags]
peers service offline [flags]
```

`peers service offline` makes this Broker refuse messages sent by other hosts, and `peers service online` accepts them again. They print `The <level>-level Broker is now offline.` and `The <level>-level Broker is now online.` respectively. When the Broker was already in the requested state, the command prints `The <level>-level Broker was already offline; nothing changed.` or `The <level>-level Broker was already online; nothing changed.`; it sends the change either way.

The commands talk to the Broker the account selector chooses, with no option to select a level: this account's running user Broker first, then the system Broker this account may use.

A message that another host sends to an agent on an offline Broker is refused with the error code `broker_offline`, reported by this Broker. Agents on this host still reach each other, and an agent on this host can still send to another host, but the receiver's reply is refused; run `peers service online` before a two-way exchange. Links, topic membership, directories and new pairings keep working. A peer learns that this Broker is offline only when a send is refused; its Broker list and link state do not show it.

The state is the `broker.offline` configuration key, so it survives a restart. The commands need write permission on the configuration file, like any other configuration change; without it, they fail with `permission_denied` and an error that includes the path of the configuration file. Each change is written to the audit log with the account that ran the command. A usage error exits with code 2; any other failure exits with code 1.

## peers service audit

```
peers service audit [flags]
```

Prints the audit log from a running Broker, one line per event, in time order, then exits. It does not start a Broker and does not follow new events while it runs. It reads the kept rotated generations beside the audit file as well as the current file, so the output continues across a rotation until a generation is removed.

Each line holds the event time as RFC 3339 in UTC, the event name, then the non-empty fields `actor`, `account`, `peer`, `key`, `old`, `new`, `count` and `detail`, in that order; an empty field is left out. `peer` is `<alias>(<fingerprint>)` when the alias is known and the fingerprint otherwise. A value that contains a space, a quote or an equals sign is quoted. The event names are `config_set`, `config_file_changed`, `pairing_key_created`, `pairing_succeeded`, `pairing_failed`, `link_up`, `link_down`, `unpaired`, `connection_rejected`, `rejected_by_peer`, `config_rejected`, `address_list_refused` and `card_invalid`. `update_applied`, `update_failed` and `local_alias_assigned` appear only in audit logs written by older versions: this version reads them and writes none.

The command talks to the Broker the account selector chooses, with no option to select a level: this account's running user Broker first, then the system Broker this account may use.

- `--limit <n>` reads at most `n` events, the newest ones, still printed oldest first. `0` means every event and is the default. The maximum is `4294967295`; a value that is not a number or exceeds the maximum is a usage error.
- `--json` prints the log as one JSON document instead of the lines: `{"format":1,"events":[...]}`, `format` first and the events oldest first. Each event has a `time` (RFC 3339 in UTC), an `event` with the same name the text output uses, and only the non-empty members among `actor`, `account`, `peer` (`alias` and `fingerprint`), `key`, `old_value`, `new_value`, `count` and `detail`. `old_value` and `new_value` are typed configuration values without a key, `{"type":...,"value":...}`, or `{"type":"secret","set":true|false}` for a secret. `--limit` applies as without `--json`. The document is streamed as the events arrive and holds no event list. For example:

```json
{"format":1,"events":[{"time":"2026-11-18T10:00:00Z","event":"config_set","actor":"root","account":"wangzw","key":"broker.alias","old_value":{"type":"string","value":"hostA"},"new_value":{"type":"string","value":"hostB"}}]}
```

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | the document format, `1` |
| `events` | array | always | the events, oldest first; empty when the log is empty |
| `events[].time` | string | always | the event time, RFC 3339 in UTC |
| `events[].event` | string | always | the event name, as in the text output |
| `events[].actor`, `events[].account`, `events[].key`, `events[].detail` | string | when non-empty | the same fields as the text output |
| `events[].peer` | object | when the alias or fingerprint is known | `alias` and `fingerprint`, each left out when empty |
| `events[].old_value`, `events[].new_value` | object | when the event has one | a typed configuration value without a key; a secret carries only `set` |
| `events[].count` | integer | when non-zero | how many records the event merges |

Nothing is written before the first event or the end of an empty stream, so a failure before the first event leaves standard output empty. A failure after events leaves a truncated document that does not parse, then the usual standard error line and exit code 1. Without `--json` the text output, the standard error and the exit codes are unchanged.

Rejected connections are merged before they are written. Rejected connections from one source, where a source is one IPv4 address or one IPv6 /64, are written at most once every ten minutes, and the record carries a `count` when it stands for more than one rejection. The Broker keeps at most 256 such merge windows open at a time, shared with repeated pairing failures; rejections from sources beyond that are folded into a single record whose `detail` is `other sources`, and `count` says how many were merged. Repeated pairing failures of two kinds merge the same way, keyed by source and by reason: a source refused for too many requests and the same source refused for an incompatible link protocol version each get their own record, merged within ten minutes, and each open window counts against the same 256-window limit. Failures for an invalid or expired key or a failed verification are written one record per failure. Refused advertised address lists merge per peer and invalid broker cards per publisher, each within ten minutes from its first event, and each open window counts against the same 256-window limit. A kind whose windows are full folds further sources into its own record whose `detail` is `other sources`.

Reading the audit log requires read permission on the Broker's configuration file. On a user Broker the account has that permission. A usage error exits with code 2; any other failure exits with code 1.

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
## peers relay

```
peers relay [flags]
peers relay [command]
```

Manages the relay users and relay API keys stored in this host's relay users and keys file. Every command edits the file of one level and talks to no process: root and the relay account act on the system-level file `/etc/peers/relay-users.yaml`, which only root can change, and any other account acts on its own user-level file `~/.peers/relay-users.yaml`. No command takes a level option or reads a home directory when run as root. The commands appear in the `Relay:` group of `peers --help`. The running relay picks a change up by watching the file. Every changing command states the level and the file it changed. `peers relay key issue`, `peers relay key revoke`, `peers relay user disable`, `peers relay user enable`, `peers relay user remove` and `peers relay user add --issue-key` also wait until the running relay of the same level has adopted the change, so it is in effect when the command returns; when the relay does not confirm it within 10 seconds, the command exits 1.

The commands are `user add`, `user list`, `user disable`, `user enable`, `user remove`, `key issue`, `key list` and `key revoke`. None starts, stops or supervises the relay; `peers service … --relay` does that.

A missing users file fails with `no <level>-level relay is installed for this account: <path> does not exist; install one with peers service install --relay`, with `sudo` before `peers` at the system level. A listing that cannot read the file fails with `cannot read <path>: permission denied`; a changing command that cannot write it fails with `cannot change <path>: permission denied` and leaves the file unchanged. A changing command that finds the file is a symbolic link fails with `cannot change <path>: the file is a symbolic link to <target>; peers relay replaces only a regular file`. A replacement that cannot keep the file's owner, group or mode fails with `cannot change <path>: cannot give the new file the owner <owner>, group <group> and mode <mode> of the file it replaces: <cause>`; one that cannot create its temporary file fails with `cannot change <path>: cannot create a file in <directory>: <cause>`; one that another writer kept replacing after three reopenings fails with `cannot change <path>: another writer kept replacing it; try again`. A changing command replaces the file with a new one that keeps its owner, group and mode and carries no ACL. Every other failure prints its own error text: an unknown user or key id, a name that already exists, or a name or note outside the users and keys file's rules.

Exit status is 0 on success, including a `disable` or `enable` that found nothing to change, 1 on any failure and 2 on a usage error.

## peers relay user add

```
peers relay user add <user> [flags]
```

Creates an enabled relay user with no relay API keys and prints `Created relay user <user> in the <level>-level relay's users file <path>.` Without `--issue-key` it does not wait for the relay.

With `--issue-key` it also issues the new user one key: after the line above it prints the lines of `peers relay key issue`, with or without `--key-file`: the first line, the key or the `Wrote …` line, the hint that tells how a Broker connects to this relay, and the adoption line. `--key-note` or `--key-file` without `--issue-key` is a usage error: `--key-note applies only with --issue-key` or `--key-file applies only with --issue-key`.

- `--note <text>` records a note with the user, shown by `peers relay user list`.
- `--issue-key` issues the new user a relay API key in the same step.
- `--key-note <text>` records a note with the issued key; it applies only with `--issue-key`.
- `--key-file <path>` writes the issued key to a new file instead of showing it; it applies only with `--issue-key`.

A usage error exits with code 2; any other failure exits with code 1.

## peers relay user list

```
peers relay user list [flags]
```

Prints a first line naming the users and keys file and where the usage columns came from, then a table with the columns `NAME`, `STATE` (`enabled` or `disabled`), `KEYS` (the number of relay API keys that are not revoked), `REGISTRATIONS`, `CONNECTIONS`, `SENT`, `QUOTA` and `NOTE`, sorted by name. `REGISTRATIONS` is the relay registrations the user holds, `CONNECTIONS` its open relayed connections, and `SENT` the payload bytes it has sent, in binary units; `QUOTA` is `-` in this release, because a traffic quota cannot be set. An empty note is written `-`. With no user the command prints `Relay users: none` after the first line.

While a relay runs, the first line is `Relay users in the <level>-level relay's users file <path>:`, and `REGISTRATIONS`, `CONNECTIONS` and `SENT` come from its status record; a user the record does not list shows `-` in all three. While no relay runs, `REGISTRATIONS` and `CONNECTIONS` are `-` and `SENT` comes from the saved usage, `0 B` for a user the saved usage does not hold or when nothing was saved, and the first line is one of `Relay users in the <level>-level relay's users file <path> (the relay is not running; usage as saved at <saved_at>):`, `Relay users in the <level>-level relay's users file <path> (the relay is not running; no usage saved yet):` and `Relay users in the <level>-level relay's users file <path> (usage not shown: <reason>):`. An unreadable status record, usage file or configuration file, or an invalid `relay.data_dir`, leaves the usage columns `-` and is not a failure of the command.

With `--json` the command writes one JSON document on a line instead of the table, `"format": 1` first:

```json
{"format":1,"level":"system","users_file":"/etc/peers/relay-users.yaml","usage":{"source":"running"},"users":[{"name":"alice","state":"enabled","keys":2,"note":"home lab","registrations":2,"relayed_connections":1,"bytes_sent":4096}]}
```

The document's members are:

| Member | Type | When present | Meaning |
| --- | --- | --- | --- |
| `format` | number | always | The format of the document, `1`; a reader relies only on the members it knows. |
| `level` | string | always | `user` or `system`, the level whose users file was read. |
| `users_file` | string | always | The path of the users and keys file. |
| `usage.source` | string | always | Where the counts come from: `running`, `saved`, `none_saved` or `unavailable`. |
| `usage.saved_at` | string | `usage.source` is `saved` | When the usage was saved, RFC 3339 UTC to the second. |
| `usage.reason` | string | `usage.source` is `unavailable` | Why the usage is not shown. |
| `users` | array | always | One object per relay user, sorted by name; `[]` when there is none. |
| `users[].name` | string | always | The relay user's name. |
| `users[].state` | string | always | `enabled` or `disabled`. |
| `users[].keys` | number | always | The number of the user's relay API keys that are not revoked. |
| `users[].note` | string | always | The user's note, `""` when empty. |
| `users[].registrations` | number | see below | The relay registrations the user holds. |
| `users[].relayed_connections` | number | see below | The user's open relayed connections. |
| `users[].bytes_sent` | number | see below | The payload bytes the user has sent. |

A count the usage source does not give is left out and never written as `0`. While the relay runs, all three counts come from its status record, and a user the record does not list has none of them. While it does not run, `registrations` and `relayed_connections` are left out and `bytes_sent` is the saved value, `0` for a user the saved usage does not hold or when nothing was saved. When the usage is unavailable, none of the three is present.

- `--json` prints the result as one JSON document instead of the table.

Apart from `-h`/`--help` and `--json`, the command takes no options. It needs read permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers relay user disable

```
peers relay user disable <user> [flags]
```

Sets a relay user's `disabled` flag and prints `Disabled relay user <user> in the <level>-level relay's users file <path>.` Then it prints `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the disabling of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`. A user that is already disabled is left unchanged and the command prints `Relay user <user> is already disabled; the <level>-level relay's users file <path> was not changed.` It exits with code 0 in both cases and does not wait when nothing changed.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers relay user enable

```
peers relay user enable <user> [flags]
```

Clears a relay user's `disabled` flag and prints `Enabled relay user <user> in the <level>-level relay's users file <path>.` Then it prints `The running <level>-level relay (pid <pid>) has adopted the change; the active keys of relay user <user> are accepted now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the enabling of relay user <user>: <reason>; the user's keys stay refused until the relay adopts the file`. A user that is already enabled is left unchanged and the command prints `Relay user <user> is already enabled; the <level>-level relay's users file <path> was not changed.` It exits with code 0 in both cases and does not wait when nothing changed.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers relay user remove

```
peers relay user remove <user> [flags]
```

Deletes a relay user and its relay API keys and prints `Removed relay user <user> from the <level>-level relay's users file <path>.` When the user held one key the sentence reads `Removed relay user <user> and its relay API key from …`; with more than one it reads `Removed relay user <user> and its <n> relay API keys from …`. Then it prints `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the removal of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers relay key issue

```
peers relay key issue <user> [flags]
```

Generates a relay API key for a relay user, stores its hash in the users and keys file, and waits until the running relay of the same level has adopted it. On success it prints the key, a hint that tells how a Broker connects to this relay with it, and the adoption line:

```text
Issued relay API key <id> to relay user <user> in the <level>-level relay's users file <path>.
prk_…
This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:
  peers config relay add <name> --address <address> --key-file - --trust-self-signed
and paste the key when it asks.
The relay's certificate is self-signed; --trust-self-signed accepts it.
The running <level>-level relay (pid <pid>) has adopted the key; it is in effect now.
```

The adoption line is one of four forms:

- `The running <level>-level relay (pid <pid>) has adopted the key; it is in effect now.` for an enabled relay user.
- `The running <level>-level relay (pid <pid>) has adopted the key; it takes effect when relay user <user> is enabled.` for a disabled relay user.
- `No <level>-level relay is running; the key takes effect when the relay starts.` for an enabled relay user with no running relay.
- `No <level>-level relay is running; the key takes effect when the relay starts and relay user <user> is enabled.` for a disabled relay user with no running relay.

The hint comes from the relay configuration file of the same level, `/etc/peers/relay.yaml` or `~/.peers/relay.yaml`, read after the key is printed; reading it never fails the command. In the command line, `<address>` is `relay.address` in canonical form, with its port; `<name>` is the first label of its host, or `relay` when the host is an IP address or the label is not a valid relay entry name; `<address>` and a key file's `<path>` are put in single quotes when they hold a character a shell treats specially, such as the brackets of an IPv6 address. The hint takes one of these forms:

- With `relay.tls` set to `self_signed`, its default, the command line ends with ` --trust-self-signed` and the line `The relay's certificate is self-signed; --trust-self-signed accepts it.` follows the hint.
- With `relay.tls` set to `off`, the command line ends at `--key-file -` and that line is left out.
- When the file sets no `relay.address`, no command is printed and the hint is the one line `This key is not shown again. This relay has no relay.address yet and serves nothing; set relay.address in <config path> and restart it, then run peers config relay add on the Broker's host.`
- When the file cannot be read, does not parse, or sets an invalid `relay.address` or `relay.tls`, the hint is the one line `This key is not shown again. Cannot read <config path>: <cause>; run peers config relay add on the Broker's host with the relay.address and relay.tls of that file.`

The wait ends when the relay's status record reports the adopted file, and is bounded by 10 seconds. When the adoption is not confirmed within that bound, the command is interrupted, or the status record cannot be read, the lines before the adoption line are still printed (the first line, the key or the `Wrote …` line, and the hint), and the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted relay API key <id>: <reason>; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts`. `(pid <pid>)` is left out when no record was read.

Without `--key-file` the key appears on the second line alone; only `peers relay key issue` and `peers relay user add --issue-key`, both without `--key-file`, print a key. Issuing a key to a disabled user is allowed.

With `--key-file <path>` the key goes to a new file instead: the output is the first line, then `Wrote relay API key <id> to <path>.`, then the hint and the adoption line, with no key. The hint then begins `To connect a Broker that speaks relay protocol version 2, run on its host:`, its command line ends `--key-file <path>`, followed by ` --trust-self-signed` for a self-signed relay, its next line reads `after copying <path> to that host with mode 0600.`, and its one-line forms leave out `This key is not shown again. `. The file is created with mode 0600 and is owned by the account that ran the command. When it already exists the command fails with `cannot write the relay API key to <path>: the file exists; no key was issued`; any other failure to create or write it fails with `cannot write the relay API key to <path>: <cause>; no key was issued`, and no key is issued. A failed users-file replacement that leaves the users file unchanged removes the key file. When the users file was changed but its directory could not be synced, the key is kept: the file stays when `--key-file` named one, and without it the key is printed as usual, followed in both cases by the hint; the command reports the key's id and then fails with `<path> was changed, but its directory <directory> could not be synced: <cause>`, exiting 1.

- `--note <text>` records a note with the key, shown by `peers relay key list`.
- `--key-file <path>` writes the key to a new file with mode 0600 instead of showing it.

A usage error exits with code 2; any other failure exits with code 1.

## peers relay key list

```
peers relay key list [<user>] [flags]
```

Prints the first line `Relay API keys in the <level>-level relay's users file <path>:`, or with a user `Relay API keys of relay user <user> in the <level>-level relay's users file <path>:`, then a table with the columns `ID`, `USER`, `STATE`, `NOTE` and `CREATED`, sorted by user, then creation time, then id. `STATE` is `active` or `revoked <RFC 3339 UTC>`; revoked keys stay listed. `CREATED` is the issue time in RFC 3339 UTC at whole seconds; an empty note and an absent creation time are written `-`. With no key the command prints `Relay API keys: none` after the first line.

Given a user, the command lists that user's keys only and fails when the file holds no such user. No key or hash appears in the table.

With `--json` the command writes one JSON document on a line instead of the table, `"format": 1` first:

```json
{"format":1,"level":"system","users_file":"/etc/peers/relay-users.yaml","user":"alice","keys":[{"id":"a1","user":"alice","state":"active","note":"laptop","created_at":"2026-12-03T10:00:00Z"},{"id":"b1","user":"alice","state":"revoked","revoked_at":"2026-12-05T09:00:00Z","note":""}]}
```

The document's members are:

| Member | Type | When present | Meaning |
| --- | --- | --- | --- |
| `format` | number | always | The format of the document, `1`; a reader relies only on the members it knows. |
| `level` | string | always | `user` or `system`, the level whose users file was read. |
| `users_file` | string | always | The path of the users and keys file. |
| `user` | string | when a user is given | The relay user whose keys were listed. |
| `keys` | array | always | One object per relay API key, in the order of the table; `[]` when there is none. |
| `keys[].id` | string | always | The key's id. |
| `keys[].user` | string | always | The relay user the key belongs to. |
| `keys[].state` | string | always | `active` or `revoked`. |
| `keys[].revoked_at` | string | `state` is `revoked` | When the key was revoked, RFC 3339 UTC to the second. |
| `keys[].note` | string | always | The key's note, `""` when empty. |
| `keys[].created_at` | string | when known | When the key was issued, RFC 3339 UTC to the second; left out when the file does not record it. |

The document names key ids and states only: neither a relay API key nor its hash appears.

- `--json` prints the result as one JSON document instead of the table.

Apart from `-h`/`--help` and `--json`, the command takes no options. It needs read permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers relay key revoke

```
peers relay key revoke <key id> [flags]
```

Marks a relay API key revoked; the key stays listed by `peers relay key list` with its state, and the relay refuses it. It prints `Revoked relay API key <id> of relay user <user> in the <level>-level relay's users file <path>.`, then `The running <level>-level relay (pid <pid>) has adopted the revocation; the key is refused now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the revocation of relay API key <id>: <reason>; Brokers using the key may keep working until the relay adopts the file`. A key already revoked prints `Relay API key <id> of relay user <user> is already revoked; the <level>-level relay's users file <path> was not changed.`, exits 0 and does not wait. The id is compared after it is lowercased. An argument shaped like a relay API key is refused, so a key value is never echoed.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers update

```
peers update [flags]
```

Installs the latest formal release and updates the level of the account that runs it: root updates the system level, and any other account its own user level. The command rewrites that level's service definitions in the new format, restarts the services that were running at the start, and rolls the binary and the definitions back when a later step fails.

The command installs only a newer formal release: drafts and prereleases are ignored, there is no option to choose a version and it never downgrades. To install a particular version, run the install script with `--version`; see [Install with one command]({{< relref "install.md" >}}#install-with-one-command).

- `--yes` (`-y`) skips the confirmation question. Without it the command asks `Update? [y/N] ` on standard error and goes ahead on `y` or `yes`, in any case; any other answer prints `Update canceled; nothing was changed.` and exits with code 0. When standard input is not a terminal, the command fails without `--yes` and exits with code 1.
- A usage error exits with code 2. Any other failure exits with code 1. A successful update, an up-to-date result and a canceled update exit with code 0. An update after which the restarted Broker runs degraded exits with code 3 and prints `The Broker is running degraded; run [sudo ]peers service status to see why and how to fix it.`

The command prints every version without the leading `v`. It acts on one level only and never stops, restarts or rewrites a service of the other level, even when that service starts the same binary.

The steps, in order:

1. Refuses, before any download, a binary that is not a release build, a caller other than root whose binary is the one the system-level service definition starts, an installed definition of the level that starts another binary, a directory that does not accept a new file, a session that cannot restart a running user-level service on macOS, and a level whose update lock is held.
2. Takes the level's update lock.
3. Looks up the latest formal release. When it is not newer, the command prints `peers <current> is up to date` and exits with code 0; when a running service of the level reports an older version than the binary on disk, it adds `The <level>-level Broker service runs peers <old>; restart it with [sudo ]peers service restart.`
4. Asks the question, unless `--yes` is given.
5. Saves a hard link to the binary beside it and the bytes and mode of every installed definition of the level.
6. Downloads the archive and `checksums.txt`, verifies the archive, extracts the binary and runs its `--version`.
7. Renames the new binary over the target.
8. Runs `<target> internal post-update`, which rewrites every installed definition of the level in the new format, the relay's only when the relay's configuration sets `relay.address`; a definition of a stopped service is rewritten too, and the service stays stopped. A systemd drop-in is kept, and a plist's `EnvironmentVariables` is carried over. The step is limited to 30 seconds.
9. On Linux, checks that the service manager loaded every rewritten definition.
10. Restarts every service that was running at the start, without waiting between them.
11. Waits up to 60 seconds from the return of the last restart until each restarted service reports the new version.
12. Removes the backup link and prints the result.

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
The <level>-level relay service runs peers <old>; restart it with [sudo ]peers service restart --relay.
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

Once the level is decided, the command first prints `Removing the <level>-level installation.`. The service step prints the same line as [peers service remove](#peers-service-remove): `Removed the <level>-level Broker service (<name>).`, where `<name>` is `peers.service` on Linux and `io.github.wangzw.peers` on macOS, or `No Broker service is installed at the <level> level; nothing was removed.` when the level has no service.

The command removes the relay service of the level before the Broker service, each with the removal line or the nothing-to-remove line of [peers service remove](#peers-service-remove) for its kind. `--purge` also removes the relay's configuration file, its users and keys file, its data directory and the relay drop-in directory; relay API keys issued before the uninstall do not work after a new installation. A data directory that `relay.data_dir` names outside the paths the purge removes is kept, and the command prints `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>`; one inside them, such as a directory under `/etc/peers` at the system level or under `~/.peers` at the user level, is removed with them. At system level it also removes `/var/lib/peers-relay/`, on Linux `/run/peers-relay/`, and on macOS `/var/log/peers-relay/`, and, when the installation created them, the relay account and group, printing `removed account peers-relay` and `removed group peers-relay`; an account and a group that existed before the installation stay. Without `--purge` the relay's files stay, and `peers service remove --relay` removes only the relay service.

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

Some arguments complete dynamically: `broker disconnect` offers an alias only when exactly one paired Broker reports it, and every paired Broker's full fingerprint; `config get` and `config set` offer the configuration keys and `completion` offers the shell names.

## peers mcp

```
peers mcp --agent-type <claude-code|codex|opencode> [--embedded-broker [--persist-dir <absolute path>] [--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]]...]
```

Runs the MCP server for one Claude Code, Codex or opencode session over the process's standard input and standard output. The agent program starts this process from the MCP registration, so there is normally no reason to run it by hand. The command is hidden from the help listing. The session uses this account's user Broker when one is running; otherwise it uses the system Broker if this account may connect to it. [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) explains the choice and the settings. A running user Broker takes precedence over the system Broker; on an account that can use the system Broker, installing the user service makes its sessions use the user Broker instead of the system Broker. When no Broker is available, tool calls return an error that says what to do; [the no-Broker question in the FAQ]({{< relref "/docs/faq" >}}#what-happens-when-no-broker-is-running) has the details.

- `--agent-type` is required and names the agent program this server adapts. Its values are `claude-code`, `codex` and `opencode`. Without the option, or with any other value, the command prints an error naming the supported values and exits with code 2.
- `--embedded-broker` runs an embedded Broker inside this process instead of selecting this account's user or system Broker. The Broker listens on no TCP address and has no local socket.
- `--persist-dir` names the embedded Broker's persistence directory, which must be an absolute path. Without it the embedded Broker keeps every record in memory.
- `--relay` adds one relay entry to the embedded Broker, written `<name>=<address>` with optional `[,register=<true|false>]` and `[,trust_self_signed=<true|false>]`. The option is repeatable; the options' order is the entry order, and `register` defaults to true and `trust_self_signed` to false.

The embedded Broker reads a relay entry's API key from the environment variable `PEERS_RELAY_API_KEY_<NAME>`, where `<NAME>` is the entry name in upper case with `-` replaced by `_`: the entry `ci-relay` reads `PEERS_RELAY_API_KEY_CI_RELAY`. The variables are read once at start and removed from the process environment, so no child process inherits them, and a key never appears on the command line, which every account on the host can read in the process list. Without `--embedded-broker`, no such variable is read or removed.

`--persist-dir` or `--relay` without `--embedded-broker` or with `--embedded-broker=false`, a relative or repeated `--persist-dir`, and a malformed `--relay` spec are usage errors. A failed startup of the embedded Broker instead reaches every tool call, so the session's model and user read it; that covers an unset or empty relay API key variable, a key that fails the relay API key form, a duplicate entry name, an address that does not canonicalize, and more than four entries set to register.

A usage error exits with code 2; a failure to run the server exits with code 1.

## Hidden commands

The binary also carries commands that `peers -h` does not list. They support the installation and are not for use; do not run them by hand.

`peers internal post-update` is the step `peers update` runs in the new binary after it replaces itself. It takes no argument and acts on the level of the account that runs it. It rewrites every installed service definition of that level in the binary's format, the relay's only when the relay's configuration sets `relay.address`, and starts, stops, enables or disables no service. It refuses `--system` and `--user`, alone or with a value attached by `=`, and ignores any other option written `--name=value`; a positional argument is a usage error. A usage error makes it exit with code 1, unlike every other command's code 2. A binary without the subcommand exits with code 2, which `peers update` reads as no post-update step.
