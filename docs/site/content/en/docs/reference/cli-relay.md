---
title: Relay administration commands
weight: 4
description: "The peers-relay program runs the relay service and manages its users and API keys."
---

`peers-relay` runs the relay service, installs, controls and inspects it, and manages its users and API keys. It is a program name of the `peers` binary, selected through the `peers-relay` link beside it. Run `peers-relay -h`, `peers-relay --help` or `peers-relay help` to print the usage below. Every command also accepts `-h` and `--help`. Running `peers-relay` with no arguments prints the usage to standard error and exits with code 2. A usage error also exits with code 2.

```
peers-relay runs the relay service, installs, controls and inspects it, and manages its users and API keys.

Usage:
  peers-relay [flags]
  peers-relay [command]

Service:
  install     Install the relay service
  remove      Remove the relay service
  restart     Restart the relay service
  run         Run the relay in the foreground
  start       Start the relay service
  status      Show the status of the relay service
  stop        Stop the relay service

Users and keys:
  key         Manage the relay API keys
  user        Manage the relay users

Configuration:
  config      Read and change the relay configuration

Flags:
  -h, --help      help for peers-relay
      --version   print the version and exit

Use "peers-relay [command] --help" for more information about a command.
```

## peers-relay --version

Prints `peers <version>` and exits. A binary built without the version linker flag reports `peers dev`.

## peers-relay

```
peers-relay [flags]
peers-relay [command]
```

Manages the relay users and relay API keys stored in this host's relay users and keys file. Every command edits the file of one level and talks to no process: root and the relay account act on the system-level file `/etc/peers/relay-users.yaml`, which only root can change, and any other account acts on its own user-level file `~/.peers/relay-users.yaml`. No command takes a level option or reads a home directory when run as root. The commands appear in the `Users and keys:` group of `peers-relay --help`. The running relay picks a change up by watching the file. Every changing command states the level and the file it changed. `peers-relay key issue`, `peers-relay key revoke`, `peers-relay user disable`, `peers-relay user enable`, `peers-relay user remove` and `peers-relay user add --issue-key` also wait until the running relay of the same level has adopted the change, so it is in effect when the command returns; when the relay does not confirm it within 10 seconds, the command exits 1.

The commands are `user add`, `user list`, `user disable`, `user enable`, `user remove`, `key issue`, `key list` and `key revoke`. None starts, stops or supervises the relay; `peers-relay run`, `install`, `remove`, `start`, `stop`, `restart` and `status` do that.

Some arguments complete dynamically: `user disable`, `user enable`, `user remove`, `key issue` and `key list` offer the relay user names, `key revoke` offers the ids of keys not revoked, and `config get` and `config set` offer the fixed configuration keys. The user and key completions read the same users and keys file the commands read; a missing or unreadable file completes nothing.

A missing users file fails with `no <level>-level relay is installed for this account: <path> does not exist; install one with peers-relay install`, with `sudo` before `peers-relay` at the system level. A listing that cannot read the file fails with `cannot read <path>: permission denied`; a changing command that cannot write it fails with `cannot change <path>: permission denied` and leaves the file unchanged. A changing command that finds the file is a symbolic link fails with `cannot change <path>: the file is a symbolic link to <target>; peers-relay replaces only a regular file`. A replacement that cannot keep the file's owner, group or mode fails with `cannot change <path>: cannot give the new file the owner <owner>, group <group> and mode <mode> of the file it replaces: <cause>`; one that cannot create its temporary file fails with `cannot change <path>: cannot create a file in <directory>: <cause>`; one that another writer kept replacing after three reopenings fails with `cannot change <path>: another writer kept replacing it; try again`. A changing command replaces the file with a new one that keeps its owner, group and mode and carries no ACL. Every other failure prints its own error text: an unknown user or key id, a name that already exists, or a name or note outside the users and keys file's rules.

Several commands on this page accept `--json`. With it, a command writes one compact JSON document on one line to standard output and nothing else there, whose first member is `format` with the value 1. Within format 1 a release only adds members, enum words and state values; removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change. Standard error and the exit code are those of the same run without `--json`, and no error object is written. A document is complete when the command exits 0, and in the exit-1 states that `peers-relay status` describes. A string is written exactly rather than cleaned as the text output cleans it: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other control or format character is `\uXXXX`, and a character above U+FFFF is a surrogate pair. Neither a relay API key nor its hash is ever written. Each section below states its command's flag and document.

Exit status is 0 on success, including a `disable` or `enable` that found nothing to change, 1 on any failure and 2 on a usage error.

## peers-relay user add

```
peers-relay user add <user> [flags]
```

Creates an enabled relay user with no relay API keys and prints `Created relay user <user> in the <level>-level relay's users file <path>.` Without `--issue-key` it does not wait for the relay.

With `--issue-key` it also issues the new user one key: after the line above it prints the lines of `peers-relay key issue`, with or without `--key-file`: the first line, the key or the `Wrote …` line, the hint that tells how a Broker connects to this relay, and the adoption line. `--key-note` or `--key-file` without `--issue-key` is a usage error: `--key-note applies only with --issue-key` or `--key-file applies only with --issue-key`.

- `--note <text>` records a note with the user, shown by `peers-relay user list`.
- `--issue-key` issues the new user a relay API key in the same step.
- `--key-note <text>` records a note with the issued key; it applies only with `--issue-key`.
- `--key-file <path>` writes the issued key to a new file instead of showing it; it applies only with `--issue-key`.

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay user list

```
peers-relay user list [flags]
```

Prints a first line naming the users and keys file and where the usage columns came from, then a table with the columns `NAME`, `STATE` (`enabled` or `disabled`), `KEYS` (the number of relay API keys that are not revoked), `REGISTRATIONS`, `CONNECTIONS`, `SENT`, `QUOTA` and `NOTE`, sorted by name. `REGISTRATIONS` is the relay registrations the user holds, `CONNECTIONS` its open relayed connections, and `SENT` the payload bytes it has sent, in binary units; `QUOTA` shows `<used> / <quota>` in binary units for a relay user with a traffic quota while the relay runs, and `-` for a user without one or when the relay does not run. An empty note is written `-`. With no user the command prints `Relay users: none` after the first line.

While a relay runs, the first line is `Relay users in the <level>-level relay's users file <path>:`, and `REGISTRATIONS`, `CONNECTIONS`, `SENT` and `QUOTA` come from its status record; a user the record does not list shows `-` in every column. While no relay runs, `REGISTRATIONS`, `CONNECTIONS` and `QUOTA` are `-` and `SENT` comes from the saved usage, `0 B` for a user the saved usage does not hold or when nothing was saved, and the first line is one of `Relay users in the <level>-level relay's users file <path> (the relay is not running; usage as saved at <saved_at>):`, `Relay users in the <level>-level relay's users file <path> (the relay is not running; no usage saved yet):` and `Relay users in the <level>-level relay's users file <path> (usage not shown: <reason>):`. An unreadable status record, usage file or configuration file, or an invalid `relay.data_dir`, leaves the usage columns `-` and is not a failure of the command.

With `--json` the command writes one JSON document on a line instead of the table, `"format": 1` first:

```json
{"format":1,"level":"system","users_file":"/etc/peers/relay-users.yaml","usage":{"source":"running"},"users":[{"name":"alice","state":"enabled","keys":2,"note":"home lab","registrations":2,"relayed_connections":1,"bytes_sent":4096,"quota":10485760,"quota_used":4096,"quota_resets_at":"2027-01-01T00:00:00Z"}]}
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
| `users[].quota` | number | see below | The payload bytes the user may send in one quota period; present only while the source is the running relay and the user has a traffic quota. |
| `users[].quota_used` | number | see below | The payload bytes the user has sent in the current quota period; present with `quota`. |
| `users[].quota_resets_at` | string | see below | When the user's current quota period ends, in RFC 3339 UTC; present with `quota`. |

A count the usage source does not give is left out and never written as `0`. While the relay runs, `registrations`, `relayed_connections` and `bytes_sent` come from its status record, and a user the record does not list has none of them; `quota`, `quota_used` and `quota_resets_at` are present only when the user has a traffic quota. While it does not run, `registrations`, `relayed_connections` and the three quota members are left out and `bytes_sent` is the saved value, `0` for a user the saved usage does not hold or when nothing was saved. When the usage is unavailable, none of them is present.

- `--json` prints the result as one JSON document instead of the table.

Apart from `-h`/`--help` and `--json`, the command takes no options. It needs read permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers-relay user disable

```
peers-relay user disable <user> [flags]
```

Sets a relay user's `disabled` flag and prints `Disabled relay user <user> in the <level>-level relay's users file <path>.` Then it prints `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the disabling of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`. A user that is already disabled is left unchanged and the command prints `Relay user <user> is already disabled; the <level>-level relay's users file <path> was not changed.` It exits with code 0 in both cases and does not wait when nothing changed.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers-relay user enable

```
peers-relay user enable <user> [flags]
```

Clears a relay user's `disabled` flag and prints `Enabled relay user <user> in the <level>-level relay's users file <path>.` Then it prints `The running <level>-level relay (pid <pid>) has adopted the change; the active keys of relay user <user> are accepted now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the enabling of relay user <user>: <reason>; the user's keys stay refused until the relay adopts the file`. A user that is already enabled is left unchanged and the command prints `Relay user <user> is already enabled; the <level>-level relay's users file <path> was not changed.` It exits with code 0 in both cases and does not wait when nothing changed.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers-relay user remove

```
peers-relay user remove <user> [flags]
```

Deletes a relay user and its relay API keys and prints `Removed relay user <user> from the <level>-level relay's users file <path>.` When the user held one key the sentence reads `Removed relay user <user> and its relay API key from …`; with more than one it reads `Removed relay user <user> and its <n> relay API keys from …`. Then it prints `The running <level>-level relay (pid <pid>) has adopted the change; the keys of relay user <user> are refused now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the removal of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers-relay key issue

```
peers-relay key issue <user> [flags]
```

Generates a relay API key for a relay user, stores its hash in the users and keys file, and waits until the running relay of the same level has adopted it. On success it prints the key, a hint that tells how a Broker connects to this relay with it, and the adoption line:

```text
Issued relay API key <id> to relay user <user> in the <level>-level relay's users file <path>.
prk_…
This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:
  peers relay add <name> --address <address> --key-file - --trust-self-signed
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
- When the file sets no `relay.address`, no command is printed and the hint is the one line `This key is not shown again. This relay has no relay.address yet and serves nothing; set relay.address in <config path> and restart it, then run peers relay add on the Broker's host.`
- When the file cannot be read, does not parse, or sets an invalid `relay.address` or `relay.tls`, the hint is the one line `This key is not shown again. Cannot read <config path>: <cause>; run peers relay add on the Broker's host with the relay.address and relay.tls of that file.`

The wait ends when the relay's status record reports the adopted file, and is bounded by 10 seconds. When the adoption is not confirmed within that bound, the command is interrupted, or the status record cannot be read, the lines before the adoption line are still printed (the first line, the key or the `Wrote …` line, and the hint), and the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted relay API key <id>: <reason>; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts`. `(pid <pid>)` is left out when no record was read.

Without `--key-file` the key appears on the second line alone; only `peers-relay key issue` and `peers-relay user add --issue-key`, both without `--key-file`, print a key. Issuing a key to a disabled user is allowed.

With `--key-file <path>` the key goes to a new file instead: the output is the first line, then `Wrote relay API key <id> to <path>.`, then the hint and the adoption line, with no key. The hint then begins `To connect a Broker that speaks relay protocol version 2, run on its host:`, its command line ends `--key-file <path>`, followed by ` --trust-self-signed` for a self-signed relay, its next line reads `after copying <path> to that host with mode 0600.`, and its one-line forms leave out `This key is not shown again. `. The file is created with mode 0600 and is owned by the account that ran the command. When it already exists the command fails with `cannot write the relay API key to <path>: the file exists; no key was issued`; any other failure to create or write it fails with `cannot write the relay API key to <path>: <cause>; no key was issued`, and no key is issued. A failed users-file replacement that leaves the users file unchanged removes the key file. When the users file was changed but its directory could not be synced, the key is kept: the file stays when `--key-file` named one, and without it the key is printed as usual, followed in both cases by the hint; the command reports the key's id and then fails with `<path> was changed, but its directory <directory> could not be synced: <cause>`, exiting 1.

- `--note <text>` records a note with the key, shown by `peers-relay key list`.
- `--key-file <path>` writes the key to a new file with mode 0600 instead of showing it.

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay key list

```
peers-relay key list [<user>] [flags]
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

## peers-relay key revoke

```
peers-relay key revoke <key id> [flags]
```

Marks a relay API key revoked; the key stays listed by `peers-relay key list` with its state, and the relay refuses it. It prints `Revoked relay API key <id> of relay user <user> in the <level>-level relay's users file <path>.`, then `The running <level>-level relay (pid <pid>) has adopted the revocation; the key is refused now.` or `No <level>-level relay is running; the change takes effect when the relay starts.` When the relay does not confirm the change within 10 seconds, the command exits 1 with `cannot confirm that the running <level>-level relay (pid <pid>) adopted the revocation of relay API key <id>: <reason>; Brokers using the key may keep working until the relay adopts the file`. A key already revoked prints `Relay API key <id> of relay user <user> is already revoked; the <level>-level relay's users file <path> was not changed.`, exits 0 and does not wait. The id is compared after it is lowercased. An argument shaped like a relay API key is refused, so a key value is never echoed.

The command takes no options apart from `-h`/`--help`. It needs write permission on the users and keys file. A usage error exits with code 2; any other failure exits with code 1.

## peers-relay config list

```
peers-relay config list [flags]
```

Prints the fixed keys of the relay's configuration file with the value the file sets or the default, each entry as its `<key> = <value>` line followed by the key's description indented four spaces, sorted by `key`. Every `user_limits.<user>.<limit>` the file sets is listed too, in the same key order. A derived default is printed at its effective value: `relay.listen` as the address the relay binds, `relay.data_dir` as the level's data directory and `limits.control_connections` as four times `limits.registrations`. An address is printed in canonical form, with its port. An empty value is printed `-`, a duration in Go's form such as `10s`, a boolean as `true` or `false`, an integer in decimal and a list as `[127.0.0.1, 10.0.0.0/8]`.

The file is `~/.peers/relay.yaml` at the user level and `/etc/peers/relay.yaml` at the system level; the command reads the one of the level of the account that runs it and needs read permission on it; without that permission it fails with `<path>: permission denied`. A file that does not exist fails with `<path>: the relay configuration file does not exist; run peers-relay install to create it`. A file the relay would refuse fails, naming every error the loader reports in file order.

- `--json` prints the result as one JSON document instead of the lines: `{"format":1,"entries":[...]}`, `format` first and `entries` sorted by `key`. Each entry has a `key`, a `type` (`string`, `bool`, `int`, `duration` or `string_list`) and a `value` of that JSON type; a duration is in Go's form (`10s`) and an empty string list is `[]`. For example:

```json
{"format":1,"entries":[{"key":"log.level","type":"string","value":"debug"},{"key":"relay.trusted_gateways","type":"string_list","value":["127.0.0.1"]}]}
```

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay config get

```
peers-relay config get <key> [flags]
```

Prints the named configuration item as its `<key> = <value>` line followed by the key's description indented four spaces, with the value spellings of `peers-relay config list`; an address is in canonical form, with its port. An unknown key fails. The obsolete keys `relay.tls_cert_file` and `relay.tls_key_file` fail, each naming the key as no longer used. The shell completion offers the fixed keys. The command needs read permission on the configuration file of its level, as `peers-relay config list` states.

- `--json` prints the same document as `peers-relay config list`, with one entry. For example:

```json
{"format":1,"entries":[{"key":"relay.address","type":"string","value":"relay.example.test:17444"}]}
```

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay config set

```
peers-relay config set <key> <value> [flags]
```

Changes one key of the relay's configuration file. The command parses `value` as one YAML value: an integer key takes an integer, a duration key a duration such as `15m`, a boolean key `true` or `false`, and `relay.trusted_gateways` a flow sequence such as `[127.0.0.1, 10.0.0.0/8]`. It edits the YAML document, so the file keeps its comments and the order of its keys, and a key the template leaves commented out is uncommented in place. It validates the whole resulting configuration with the relay's loader before writing; a key or value the loader refuses fails, names every error and leaves the file unchanged. It replaces the file atomically, keeping its owner, group and mode (`0600` at the user level, root, group `peers-relay` and mode `0640` at the system level). When the change alters the effective listen address, the command first probes it by binding and closing it, as `peers-relay install` does, and refuses an address that cannot be bound with the installation's wording, leaving the file unchanged; an unchanged address is not probed, so a running relay holding its port does not make the set fail.

On success it prints `Changed <key> in the <level>-level relay configuration file <path>: <old> -> <new>`. For `relay.address`, `relay.tls`, `relay.listen` and `relay.data_dir`, which apply only at the next start, setting a different value prints a second line: `The change applies at the next start of the relay service; restart it with peers-relay restart.` and the command returns without waiting. Every other key applies while the relay runs; after writing, the command waits up to 10 seconds for the running relay's status record to report adopting the new file, so the change is in effect when it returns. When the relay has adopted the change, the command prints a second line: `The running <level>-level relay (pid <pid>) has adopted the change.` No relay running, and a relay that is not serving because it holds without `relay.address`, end the wait at once without that line. When the relay does not confirm the adoption within 10 seconds, the command exits 1 with the failure text the `user` and `key` commands use.

The command needs write permission on the configuration file: at the user level the account's own, at the system level root's, so a system-level `config set` runs as root. The shell completion offers the fixed keys. A missing file fails with the hint to `peers-relay install`; a file that is a symbolic link is refused; a replacement that cannot keep the file's owner, group or mode fails with nothing replaced. A usage error exits with code 2; any other failure exits with code 1.

## peers-relay run

```
peers-relay run [flags]
```

Runs the relay service of the caller's level in the foreground until it receives `SIGINT` or `SIGTERM`. The service definition starts the relay this way. The relay account runs the system-level relay, root is refused with `a system-level relay runs as account peers-relay; start the service with sudo peers-relay start, or run it in the foreground with sudo -u peers-relay peers-relay run` while the relay's configuration sets `relay.address`, and every other account runs its own user-level relay. Its configuration file, users and keys file, data directory, lock file and status record are those listed under [Files and paths]({{< relref "docs/reference/files" >}}).

A startup failure exits with the code for its cause and names the configuration item or file at fault: 3 when another relay of the level already runs and holds its lock, 4 when the listen address is unavailable, 5 when the configuration is invalid and 8 when the runtime or data directory is not usable. Any other failure exits with code 1, and an orderly stop exits with code 0. A usage error exits with code 2. The relay has no degraded mode: a startup failure ends it.

## peers-relay install

```
peers-relay install [flags]
```

Installs the relay service definition, enables the service and starts the relay immediately. It waits up to 20 seconds for the relay to report itself ready; a timeout fails the install, reports where the service logs go and includes the reason from the last `startup_failed` entry in that log. It generates the relay configuration file and the users and keys file from the relay's templates, owned by the account that runs the install, with mode `0600`; an existing file is left unchanged. The relay has no administration group: `peers-relay install` defines no `--admin-group` flag, so giving it is an unknown flag, `unknown flag: --admin-group`, and exits with code 2. The command installs the service of the level of the account that runs it: root installs the system-level relay and every other account its own user-level relay. No option selects the level.

The relay summary is:

```
peers <version> relay service installed (<level> level, starts at <login|boot> | not started)
  binary:      <path>
  config:      <relay.yaml path> (generated|kept)
  users:       <relay-users.yaml path> (generated|kept)
  run log:     <journalctl command | log file>
  start:       [sudo ]peers-relay start
  stop:        [sudo ]peers-relay stop
  restart:     [sudo ]peers-relay restart
  remove:      [sudo ]peers-relay remove
  uninstall:   [sudo ]peers uninstall
```

`users:` names the relay's users and keys file. The relay service starts only when its configuration file sets `relay.address`; without it the install writes and registers the definition but leaves it disabled, the first line ends `not started)`, and the command prints these two lines and exits with code 0:

```
The relay service was not started: <config path> does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run [sudo ]peers-relay start.
```

Before it writes or enables the service, the install checks the listen address it will use. When the address is in use, the install fails without registering a service, and the error gives the address, the relay configuration file and `relay.listen`. For the relay the address is `relay.listen`, when unset with `self_signed` `:443` when `relay.address` names no port and `:17444` when it names one, and `127.0.0.1:17444` with `off`. At the user level a port below 1024 that cannot be bound fails with a line saying that a user-level relay cannot bind it. A reinstall recognizes its own running service, stops it and waits up to 20 seconds for it to release the address; when another process holds the address, an installed service is left alone. A service that a failed install wrote or enabled does not start at boot or login, and when it stopped an existing service, the error gives the command to restore it.

On Linux the command uses systemd and runs `systemctl daemon-reload`, `systemctl enable` and `systemctl restart`, with `--user` for the user service. On macOS it writes and loads a launchd job. A system-level install resolves symbolic links in the executable's path and writes the real path into the service definition; it does not check the owner or permissions of the executable or of its directories. An executable under the temporary directory is refused.

The service files and paths are listed under [Files and paths]({{< relref "docs/reference/files" >}}).

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay remove

```
peers-relay remove [flags]
```

Stops and removes only the installed relay service. The binary, configuration, users and keys file and data directory stay; `peers uninstall` removes the whole installation.

The command acts on the level of the account that runs it: root removes the system-level relay and every other account its own user-level relay. No option selects the level.

On success it prints `Removed the <level>-level relay service (<name>).`, where `<name>` is `peers-relay.service` on Linux and `io.github.wangzw.peers.relay` on macOS. When the level has no relay service the command prints `No relay service is installed at the <level> level; nothing was removed.` and succeeds, so it can be repeated, except that an account other than root whose user level has nothing while the system level has one exits with code 1 and is told to run `sudo peers-relay remove`.

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay start, stop and restart

```
peers-relay start [flags]
peers-relay stop [flags]
peers-relay restart [flags]
```

Starts, stops or restarts the installed relay service.

The command acts on the level of the account that runs it: root selects the system-level relay and every other account its own user-level relay. No option selects the level.

On success the command prints `The <level>-level relay service has started.`, `The <level>-level relay service has stopped.` or `The <level>-level relay service has restarted.`, with `<level>` `user` or `system`.

`start` and `restart` wait up to 20 seconds for the relay to report itself ready; a timeout fails the command, reports where the service logs go and includes the reason from the last `startup_failed` entry in that log.

On Linux `start` enables the service before starting it, so a service disabled by an earlier failure starts again at the next boot or login. `stop` does not disable the service, so it starts again at the next login or boot. When that level has no installed relay service, the command exits with code 1 with `no relay service is installed at the <level> level; install it with [sudo ]peers-relay install`; an account that has only the system relay service installed is instead told `no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-relay <command>`.

At the system level, when the relay account does not exist and the installed relay definition runs the relay as that account, `start` and `restart` exit with code 1, print `cannot start the service: the relay account peers-relay does not exist; run sudo peers-relay install to create it` or the same beginning `cannot restart the service:`, and run no service-manager command. A relay definition an earlier release installed runs the relay as root and starts and restarts as before.

A usage error exits with code 2; any other failure exits with code 1.

## peers-relay status

```
peers-relay status [flags]
```

Describes the relay service of the caller's level: a header and, while it runs, its address, TLS mode, listen address, data directory, start time, counts and usage. It reads the service manager and the relay's status record and never contacts a Broker.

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
  <user>  <n>            <n>          <bytes>  <used> / <quota>

Update: <available> available (running <version>); run [sudo ]peers update
```

`state` is `running (pid <pid>)` when the relay's status record describes the running service and it serves, `running (pid <pid>), not serving` when the record describes a relay that holds because its `listen` is empty, `running (pid <pid>); its status record cannot be read: <reason>` when a record exists at one of the level's paths but the reader refused it, `starting` when the service manager runs the relay and no record describes it, and `not running; start it with [sudo ]peers-relay start` when it is installed but stopped or disabled. The `bytes forwarded:` line, the `memory:` line and the `Usage` section appear only while the relay runs; the record gives one `Usage` row per relay user, and the section reads `Usage: none` when it lists none. In the `Usage` section, `QUOTA` shows `<used> / <quota>` in binary units for a relay user with a traffic quota and `-` for one without a quota.

`note:` appears only when the record's `updated_at` is more than 30 seconds old and gives that time. `address:` appears only when the record carries an address, and `tls:` only when it carries a deployment mode: `self_signed`, with the date until which the generated certificate is valid when the record carries one, or `off` behind a gateway. `listen:` is the bound address. `data dir:` is the data directory the running relay uses: the directory `relay.data_dir` names, or the level's default. `pending restart:` appears only when `pending_restart` is not empty and names the changed keys that take effect at the next start, in record order, joined by `, `. `Warnings:` appears after a blank line only when the record carries warnings, one message per line in record order. `Update:` appears after a blank line only when the relay reports an available version. Only a serving relay prints `address:`, `tls:`, `listen:` and the counts; a holding relay prints only `note:`, `version:`, `started:`, `Warnings:` and `Update:`; an unreadable record prints nothing else.

Text the relay supplies is printed with the same escapes as text the Broker supplies, described on the [Broker administration commands]({{< relref "docs/reference/cli-broker" >}}) page. The output names no certificate fingerprint, has no `Agents` or `Peers` table and names no relay user or key. Times are written in RFC 3339 UTC.

- `--json` prints the result as one JSON document instead of the text above.

With `--json`, the command writes one document instead of the text above, one compact line on standard output whose first member is `format` 1, under the rules the flag's paragraph gives above:

```json
{"format":1,"service":"relay","level":"system","state":"running","pid":4242,"stale":false,"record":{"pid":4242,"version":"{{< release >}}","started_at":"2026-12-09T10:00:00Z","updated_at":"2026-12-09T10:05:00Z","listen":":17444","address":"relay.example.com:17444","tls":"self_signed","self_signed_not_after":"2027-03-03T00:00:00Z","config_digest":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","obsolete_keys":[],"config_error":"","users_error":"","users":2,"keys":3,"connections":5,"unauthenticated":1,"evictions":0,"registrations":4,"pending_dials":0,"relayed_connections":1,"max_relayed_connections":512,"throttled_connections":0,"relay_throttled_connections":0,"bytes_forwarded":1258291,"memory":{"per_relayed_connection":245760},"usage":[{"user":"alice","registrations":1,"relayed_connections":2,"control_connections":3,"bytes_sent":4096,"relayed_connections_opened":0,"throttled_ms":0,"quota":10485760,"quota_used":4096,"quota_resets_at":"2027-01-01T00:00:00Z"}],"warnings":[]}}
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
| `record` | object | while a record describes the relay | The record's fields the text shows, plus `obsolete_keys`, `config_error`, `users_error`, `config_digest`, `warnings`, `usage` and `available_version`, named as the [status record file]({{< relref "docs/reference/files" >}}) names them; the fields that belong only to a serving relay are left out for a holding one, as the text leaves them out. |

`record.usage` is one item per relay user in the record's order, with the members the status record file names, including `quota`, `quota_used` and `quota_resets_at` for a user with a traffic quota, and `record.warnings` is one item per warning with `code` and `message`. `record.obsolete_keys` is always present and lists the obsolete keys the adopted configuration file sets, `[]` when it sets none; `record.config_error` and `record.users_error` are always present and give why the configuration file or the users and keys file on disk is not adopted, empty while it is. A list with no items is `[]`, and any other member whose value does not apply is left out.

A relay that is not running or not installed writes one of these documents, nothing to standard error and exits with code 1:

```json
{"format":1,"service":"relay","level":"user","state":"not_running"}
{"format":1,"service":"relay","level":"user","state":"not_installed"}
```

A `record_unreadable` document names the reason in `detail`, and a `holding` document carries its `pid` and `record`; both exit 1. `running` and `starting` exit 0. A user-level run that finds the relay only at the system level fails on standard error with empty standard output, as without the flag. Without `--json` the output is the text described here, byte for byte.

With no relay service at the level the command prints `No relay service is installed at the <level> level; install one with [sudo ]peers-relay install.`, or the `sudo` hint of the control commands when the caller is not root and the system level has one. The command exits with code 0 when the relay is running or starting, 1 when it holds, its record cannot be read, it is not running or no relay service is installed, and 2 for a usage error.

A usage error exits with code 2; any other failure exits with code 1.
