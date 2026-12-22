---
title: Broker administration commands
weight: 3
description: "The peers-broker program runs the local Broker service and reads and changes its configuration."
---

`peers-broker` runs the local Broker, installs, controls and inspects its service, and reads and changes its configuration. It is a program name of the `peers` binary, selected through the `peers-broker` link beside it. Run `peers-broker -h`, `peers-broker --help` or `peers-broker help` to print the usage below. Every command also accepts `-h` and `--help`. Running `peers-broker` with no arguments prints the usage to standard error and exits with code 2. A usage error also exits with code 2.

```
peers-broker runs the local Broker, installs, controls and inspects its service, and reads and changes its configuration.

Usage:
  peers-broker [flags]
  peers-broker [command]

Service:
  install     Install the local Broker service
  remove      Remove the local Broker service
  restart     Restart the local Broker service
  run         Run the local Broker in the foreground
  start       Start the local Broker service
  status      Show the status of the selected Broker
  stop        Stop the local Broker service

Broker:
  audit       Read the audit log from the selected Broker
  offline     Make the selected Broker refuse messages from other hosts
  online      Make the selected Broker accept messages from other hosts

Configuration:
  config      Read and change the Broker configuration
  init        Initialise a persistence directory for an embedded Broker

Flags:
  -h, --help      help for peers-broker
      --version   print the version and exit

Use "peers-broker [command] --help" for more information about a command.
```

## peers-broker --version

Prints `peers <version>` and exits. A binary built without the version linker flag reports `peers dev`.

## Broker administration commands

The `config`, `status`, `audit`, `online` and `offline` commands talk to a running Broker, without starting one; `run` starts one. They choose the Broker by the operating system account that runs them, with no command-line option to select a level: this account's running user Broker first, then the system Broker this account may use. An account that runs its own user Broker and wants to manage the system Broker must run the command with `sudo`. [Run a system Broker]({{< relref "/docs/guides/system-broker" >}}) explains the choice and the settings. `init` neither needs nor starts a running Broker; it initialises a persistence directory. `config list`, `config get` and `config set` also accept `--dir <dir>`, which acts on the persistence directory as [Command line]({{< relref "/docs/reference/cli" >}}#broker-administration-commands) describes, and with `--dir` the `config set` change line names `Broker of persistence directory <dir>` in place of the `<level>-level Broker`.

An account that may not connect to the system Broker's socket gets `cannot reach the system Broker at <path>: permission denied` on standard error and exits with code 1; the message never says whether the Broker runs.

Several commands on this page accept `--json`. With it, a command writes one compact JSON document on one line to standard output and nothing else there, whose first member is `format` with the value 1. Within format 1 a release only adds members, enum words and state values; removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change. Standard error and the exit code are those of the same run without `--json`, and no error object is written. A document is complete when the command exits 0, and in the exit-1 states that `peers-broker status` and `peers-broker audit` describe; only the audit stream that fails after its first event leaves a truncated document. A string is written exactly rather than cleaned as the text output cleans it: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other control or format character is `\uXXXX`, and a character above U+FFFF is a surrogate pair. A configuration secret gives only whether it is set. Each section below states its command's flag and document.

The commands that change the Broker's state, namely `config set`, and also `online` and `offline`, name the level of the Broker they acted on, `user` or `system`, in the first line they print. A Broker of an earlier release reports no level; the line then says `the Broker` in place of `the <level>-level Broker`, and nothing else changes.

The Broker decides the permission of each command from the account that runs it, using the same rules as the matching tool. In the audit records left by the write commands, `account` is the account that ran the command and `actor` is empty. When an administrator runs a command with `sudo`, a system Broker authorizes it against root's permissions. A member of the system Broker's admin group can manage it without `sudo` when the account runs no user Broker of its own; [Manage a Broker by file permission]({{< relref "/docs/guides/management-permissions" >}}) explains the group. These commands do not pass through Claude Code's approval. When the Broker denies a command, its error message, which contains the path of the configuration file, is written to standard error and the command exits with code 1.

These commands follow the output conventions of `peers-broker status`: an empty value is written `-`.

## peers-broker init

```
peers-broker init --dir <dir> --alias <alias> [--json]
```

Initialises persistence directory `<dir>` for an embedded Broker without starting or reaching a Broker: it creates `<dir>` with mode `0700` when it is missing and its parent exists, generates the Broker identity, writes `broker.alias` to `config.yaml`, and creates `state/`.

It prints two lines: `Initialised persistence directory <dir>: fingerprint <fingerprint>, alias <alias>.` and `Add relay entries with peers relay add <name> --dir <dir>, print its card with peers broker card --dir <dir>, and commit the directory except state/.`

A directory that already holds an identity is refused, naming the fingerprint it holds, and every file in it is unchanged. A refused initialisation writes nothing to standard output.

- `--dir <dir>` is the persistence directory to initialise, an absolute path; it is required.
- `--alias <alias>` is the alias the Broker reports, 1 to 24 characters from letters, digits, `.`, `-` and `_`; it is required, because a CI runner's hostname changes per run.
- `--json` prints one JSON document instead of the two lines, with `format` (`1`), `dir` (the absolute directory), `fingerprint` and `alias`.

A usage error, including a missing `--alias`, a missing `--dir` or a relative `--dir`, exits with code 2 and creates nothing; a refused initialisation or any other failure exits with code 1.

## peers-broker config list

```
peers-broker config list [flags]
```

Prints every configuration item of a running Broker, sorted by `key`. Each item is its `<key> = <value>` line followed, when the key has a description, by that description indented four spaces; a key without one, such as a relay entry's key, writes the value line only.

`pairing.static_key` is printed as `set` or `unset`, never by value. A duration is printed in Go's form, for example `10m0s`; `get_config` trims it to `10m`.

- `--dir <dir>` acts on the persistence directory `<dir>`, an absolute path, instead of a running Broker: it lists that directory's configuration through `OpenDir` under the directory's lock, with the embedded Broker's fixed keys and relay key refusals. The directory must be initialised, and no configuration-file permission is checked.
- `--json` prints the result as one JSON document instead of the lines: `{"format":1,"entries":[...]}`, `format` first and `entries` sorted by `key`. Each entry has a `key`, a `type` (`string`, `bool`, `int`, `duration`, `string_list` or `secret`) and, except for a secret, a `value`; a secret has `set` (true or false) and no `value`, and no secret value is ever printed. A duration is in Go's form (`10m0s`) and an empty string list is `[]`. For example:

```json
{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"},{"key":"directory.reconcile_interval","type":"duration","value":"10m0s"},{"key":"pairing.static_key","type":"secret","set":true}]}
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

## peers-broker config get

```
peers-broker config get <key> [flags]
```

Prints the named configuration item as its `<key> = <value>` line and, when the key has a description, that description indented four spaces. Only one key is read; to print every item, use `peers-broker config list`.

`pairing.static_key` is printed as `set` or `unset`, never by value. A duration is printed in Go's form (`10m0s`), as in `peers-broker config list`, unlike `get_config` (`10m`). An unknown key fails. The shell completion offers the configuration keys.

- `--dir <dir>` reads the persistence directory `<dir>`, an absolute path, through `OpenDir` under its lock instead of a running Broker, with the embedded Broker's fixed keys and relay key refusals; no configuration-file permission is checked.
- `--json` prints the same document as `peers-broker config list`, with one entry. It has `format` first and `entries` with the entry's `key` and `type`, and either `value`, or `set` for a secret. For example:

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

## peers-broker config set

```
peers-broker config set <key> <value> [flags]
```

Changes one configuration item and prints the change as `Changed <key> on the <level>-level Broker: <old> -> <new>`. With `--dir <dir>` the change line names `Broker of persistence directory <dir>` in place of the `<level>-level Broker`.

- `key` and `value` are both required. The shell completion offers the configuration keys.
- `--dir <dir>` changes the persistence directory `<dir>`, an absolute path, instead of a running Broker: it writes `P/config.yaml` through `OpenDir` under the directory's lock, with the embedded Broker's fixed keys and relay key refusals, and appends the `config_set` audit record to `<dir>/state/audit.log` with the account running the command. No configuration-file permission is checked.
- `pairing.static_key` cannot be changed here; it is set in the configuration file only.
- No key of a relay entry, `relays.<name>.<field>`, can be changed here. The command fails, naming `peers relay change`, `peers relay remove` or `peers relay add` and `relays.yaml`; relay entries change only with `peers relay` or in `relays.yaml`.

When the Broker runs with `--listen`, that option fixes `broker.listen` and `config set` cannot change it; [Configuration keys]({{< relref "docs/reference/configuration" >}}) gives the rule.

Requires write permission on the Broker's configuration file. A usage error exits with code 2; any other failure, including a key the Broker rejects, exits with code 1.

## peers-broker run

```
peers-broker run [flags]
```

Runs the Broker in the foreground until it receives `SIGINT` or `SIGTERM`. The service definitions start the Broker this way.

- The command runs the Broker of the level of the account that runs it: root runs the system Broker and every other account its own user Broker. No option selects the level.
- `--listen <address>` overrides `broker.listen` for this run only. The address uses the same syntax as the configuration key, for example `:17443` or `127.0.0.1:17443`. An empty value is rejected with a usage error; to stop listening, set `broker.listen` to an empty value in the configuration file.
- `--allow-degraded` keeps the Broker running after certain startup failures instead of exiting. An unavailable listen address, including one rejected by the low-port rule, leaves it serving local sessions in a local-only degraded run; an unavailable data directory, its state directory included, or audit log leaves it in a diagnostics-only run. Either way it answers on the local socket and reports the failure. Without the option, a startup failure reports its cause on standard error and exits, and an unavailable listen address exits with code 4. Configuration errors, a `broker.local_socket_group` that does not exist and failures before the account lock exit either way. The service definition always passes the option; a foreground run does not. A local-only run starts listening by itself once the address becomes available or `broker.listen` changes. A diagnostics-only run retries when the configuration file changes and once a minute, and `peers-broker restart` also works after the fix. Neither recovery restarts the process.

Without `--listen`, the configured `broker.listen` applies. A usage error exits with code 2. A startup failure exits with the code for its cause: 3 when another Broker of this account already runs and holds the account lock, 4 when the listen address is unavailable, 5 when the configuration is invalid and 8 when the runtime directory is not usable. Any other failure exits with code 1.

## peers-broker install

```
peers-broker install [flags]
```

Installs a service definition, enables the service and starts the Broker immediately. It waits up to 20 seconds for the Broker to answer; a timeout fails the install, reports where the service logs go and includes the reason from the last `startup_failed` entry in that log. Reinstalling replaces the running Broker with the new binary. [Install `peers`]({{< relref "/docs/guides/install" >}}#installation-output) lists what the install reports.

- The command installs the service of the level of the account that runs it: root installs the system service and every other account the user service. No option selects the level.
- The user service starts the Broker when the account logs in. It must not run as root. On macOS it must run in a graphical login session. If `~/.peers/config.yaml` does not exist, it generates the file, owned by the account that runs the install with mode `0600`; an existing file is left unchanged.
- The system service starts the Broker at boot. It must run as root. The command creates the `peers` group when it does not exist, and uses it without changing its members when it does. If `/etc/peers/config.yaml` does not exist, it generates the file, owned by `root` with group `peers` and mode `0660`; an existing file is left unchanged.
- `--admin-group <name>` uses another group and takes effect only in the system installation; given by an account other than root it is a usage error that exits with code 2 and prints `--admin-group applies only to the system-level Broker service; run the command with sudo`. The name may start only with a lowercase letter or an underscore and may contain only lowercase letters, digits, underscores and hyphens. An existing group that lists members is refused when this install generates a new configuration file, `--admin-group` did not name it and no earlier installation recorded it, with `peers-broker install: cannot use the existing group "<group>" as the administration group: its members <a, b and c> would be able to manage the system Broker; pass --admin-group <group> to accept them, or pass --admin-group with another name`, where a single member is named as `member <a>`; the install writes nothing and exits with code 1. Naming the group with `--admin-group` accepts its members, and a group whose group id is 0 is refused outright. The members are not read when `--admin-group` names the group or when the configuration file already exists; a group an earlier installation recorded in `/var/lib/peers/admin-group` is not refused, but its members are still read and listed.

The summary is:

```
peers <version> Broker service installed (<level> level, starts at <login|boot>)
  binary:      <path>
  config:      <path> (generated|kept)
  admin group: <name> (created | existing | existing, members: <names> | existing, no members listed)
  run log:     <journalctl command | log file>
  audit log:   <path>
  start:       [sudo ]peers-broker start
  stop:        [sudo ]peers-broker stop
  restart:     [sudo ]peers-broker restart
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

If a Broker that this service did not start is already running at that level, the install fails and asks you to stop that Broker first.

Before it writes or enables the service, the install checks the listen address it will use. When the address is in use, the install fails without registering a service, and the error gives the address, the configuration file and `broker.listen`. At the user level a port below 1024 that cannot be bound fails with a line saying that a user-level Broker cannot bind it. A reinstall recognizes its own running service, stops it and waits up to 20 seconds for it to release the address; when another process holds the address, an installed service is left alone. A service that a failed install wrote or enabled does not start at boot or login, and when it stopped an existing service, the error gives the command to restore it.

The service definition starts the Broker with `peers-broker run` and always passes `--allow-degraded`; it names no level. When the Broker runs degraded after the service is registered, the install keeps the service installed and running, prints `The Broker is running degraded; run [sudo ]peers-broker status to see why and how to fix it.` on standard error and exits with code 3; the reason and the fix are printed only by `peers-broker status`. `peers-broker start` and `peers-broker restart` exit with code 3 in the same situation.

On Linux the command uses systemd and runs `systemctl daemon-reload`, `systemctl enable` and `systemctl restart`, with `--user` for the user service. On macOS it writes and loads a launchd job. A system-level install resolves symbolic links in the executable's path and writes the real path into the service definition; it does not check the owner or permissions of the executable or of its directories. An executable under the temporary directory is refused.

The service files and paths are listed under [Files and paths]({{< relref "docs/reference/files" >}}); [Guides]({{< relref "docs/guides" >}}) covers installing and running the service.

The install script in the release archive installs the service with this command.

A usage error exits with code 2; a degraded run exits with code 3; any other failure exits with code 1.

## peers-broker remove

```
peers-broker remove [flags]
```

Stops and removes only the installed service. The binary and the MCP registration stay, and so do configuration, identity and audit logs; [peers uninstall]({{< relref "docs/reference/cli" >}}#peers-uninstall) removes the whole installation.

The command acts on the level of the account that runs it: root removes the system service and every other account the user service. No option selects the level.

On success it prints `Removed the <level>-level Broker service (<name>).`, where `<name>` is `peers.service` on Linux and `io.github.wangzw.peers` on macOS. When the level has no service the command prints `No Broker service is installed at the <level> level; nothing was removed.` and succeeds, so it can be repeated, except that an account other than root whose user level has nothing while the system level has a service of that kind exits with code 1 and is told to run `sudo peers-broker remove`.

A usage error exits with code 2; any other failure exits with code 1.

## peers-broker start, stop and restart

```
peers-broker start [flags]
peers-broker stop [flags]
peers-broker restart [flags]
```

Starts, stops or restarts the installed service.

The command acts on the level of the account that runs it: root selects the system service and every other account the user service. No option selects the level.

On success the command prints `The <level>-level Broker service has started.`, `The <level>-level Broker service has stopped.` or `The <level>-level Broker service has restarted.`, with `<level>` `user` or `system`.

On Linux `start` enables the service before starting it, so a service disabled by an earlier failure starts again at the next boot or login. `stop` does not disable the service, so it starts again at the next login or boot. When that level has no installed service, the command exits with code 1 with `no Broker service is installed at the <level> level; install it with [sudo ]peers-broker install`; an account that has only the system service installed is instead told `no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers-broker <command>`.

`start` and `restart` wait for the Broker to answer and check whether it runs degraded, as an install does. A degraded run prints the same one sentence on standard error and exits with code 3. [peers-broker install](#peers-broker-install) gives the reason and the other exit codes. A usage error exits with code 2.

## peers-broker status

```
peers-broker status [flags]
```

Connects to a running Broker, without starting one, and describes this Broker: a header, the degraded and offline lines where they apply, the `Agents` table, the `Relays` table and, when a newer release exists, the update line.

The header is:

```text
Broker service, <level> level
  version:      peers <current_version>
  alias:        <alias>
  fingerprint:  <64 lowercase hex>
  addresses:    <kind> <addr>, <kind> <addr>
```

`<level>` is `user` or `system`, as the Broker reports it; when the Broker reports no level, the first line is `Broker service` alone. `version` is the version the running Broker reports. `alias` is this Broker's effective alias and `fingerprint` its own fingerprint, 64 lowercase hexadecimal digits. `addresses` is this Broker's advertised address list in order, each item written `kind addr` and the items joined with `, `; an empty list is `-`.

The degraded lines appear only during a degraded run, and the offline line only when the Broker is offline and not in diagnostics only. A degraded run prints `Broker: degraded (local only): <reason>` or `Broker: degraded (diagnostics only): <reason>` and then `Fix: <fix>`. An offline Broker prints `Broker: offline; messages from other hosts are refused. Run peers-broker online to accept them.`

After one blank line comes the Agents section: `Agents (<n>):` and a table with the columns `ADDRESS`, `ACCOUNT`, `STATUS`, `TOPICS` and `PREVIOUS NAME`, or `Agents: none`. The Broker lists every registered agent; without read permission on its configuration file it lists only the caller's own agents.

After one blank line comes the Relays section: `Relays (<n>):` and a table with the columns `NAME`, `ADDRESS`, `STATE`, `USER`, `CONNECTIONS`, `SENT` and `DETAIL`, or `Relays: none`. It lists every configured relay in configuration order: `NAME` is the entry name, `ADDRESS` the relay's `host:port`, `STATE` its state written `registered`, `registering`, `registration failed` or `registration off`, `USER` the relay user the entry's key belongs to, `CONNECTIONS` that relay user's relayed connections against its limit, written as `3/32`, `SENT` the bytes that relay user has sent through the relay, written `<n> B` below 1 KiB and otherwise with one decimal in IEC units such as `1.2 GiB`, and `DETAIL` the reason for the latest failure, or `-` when there is none. `USER`, `CONNECTIONS` and `SENT` are as the relay last reported them, which the Broker asks at least every 5 minutes, and `-` until the relay has answered. Below the table comes one line for each relay reached through an HTTP proxy: `relay <name>: reached through proxy <host:port>`, naming the proxy's address and never its credentials. Then, before any `ignored:` line, comes one line for each relay that refused a dial to this Broker within the last hour: `relay <name>: a dial to this Broker was refused at <time> because this relay user is at its <limit> limit`, `<time>` in RFC 3339 UTC. No relay API key appears in the table. Every account that can use the Broker sees the header, the state lines, the relays and the update line.

After the `ignored:` lines and before the update line comes one line:

```text
file transfer: <n> security events in the last 24 hours; see peers-broker audit
file transfer: <n> security events in the last 24 hours; ask the Broker's administrator for the audit records
```

A caller with read permission on the configuration file gets the first ending and a count over every account; any other caller gets the second and a count over its own account only. The count is kept in memory and starts empty when the Broker starts. It counts whole minutes, and `since` is the later of the Broker's start and the start of the earliest minute kept. The line is written whenever the Broker answers with a count, except in diagnostics only; a Broker of an earlier release reports none, and then the line and the JSON member are left out.

When a newer formal release is available, one blank line and then one more line:

```text
Update: <latest> available (running <current_version>); run [sudo ]peers update
```

`<latest>` is the newest release and `<current_version>` the version the running Broker reports; `sudo ` appears only when the level is `system`. No newer release means no such line. Turning off `update.check` removes the line: the Broker stops checking and stops reporting an available version. [Configuration keys]({{< relref "docs/reference/configuration" >}}) lists the two update keys.

- `--json` prints the result as one JSON document instead of the text lines described here, under the rules the flag's paragraph gives above. The exit codes are those of the run without the flag; a failure that writes no document writes its line to standard error as without the flag.

  While a Broker answers the document is:

  ```json
  {"format":1,"service":"broker","level":"user","state":"running","version":"{{< release >}}","alias":"host-a","fingerprint":"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f","advertised_addresses":[{"kind":"direct","addr":"host-a.example:17443"}],"offline":false,"agents":[],"relays":[],"obsolete_keys":[],"file_security_events":{"count":0,"since":"2026-12-14T00:00:00Z"},"available_version":"0.17.0"}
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
  | `file_security_events` | `{count, since}` | while the Broker answers with the count and is not diagnostics only | The count the file transfer line shows and the start of its period, `since` in RFC 3339. The count is kept in memory and starts empty when the Broker starts; it counts whole minutes, and `since` is the later of the Broker's start and the start of the earliest minute kept. |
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
    state:        installed, not running; start it with peers-broker start
  ```

- otherwise, when the system level has one:

  ```text
  Broker service, system level
    state:        installed, not running; start it with sudo peers-broker start
  ```

- otherwise `No Broker service is installed at the user or system level; install one with peers-broker install.` For root, which has no user level, it is `No Broker service is installed at the system level; install one with peers-broker install.`

When the account may not connect to the system Broker's socket, the command prints this state line to standard output, writes nothing to standard error and exits with code 1:

```text
Broker service, system level
  state:        cannot reach the system Broker at <path>: permission denied
```

The line names the socket and the refused permission and never says whether the Broker runs, which this account cannot observe.

Text that the Broker supplies is printed with escapes: a tab, a line break, a line separator or a paragraph separator becomes a space, and any other control character or Unicode format character is shown as `\xNN`, `\uNNNN` or `\UNNNNNNNN`, by its code point.

The command exits with code 0 when the Broker answers, including in a local-only degraded run; with code 1 for a diagnostics-only run, no running Broker or any other failure; and with code 2 for a usage error.

## peers-broker online and offline

```
peers-broker online [flags]
peers-broker offline [flags]
```

`peers-broker offline` makes this Broker refuse messages sent by other hosts, and `peers-broker online` accepts them again. They print `The <level>-level Broker is now offline.` and `The <level>-level Broker is now online.` respectively. When the Broker was already in the requested state, the command prints `The <level>-level Broker was already offline; nothing changed.` or `The <level>-level Broker was already online; nothing changed.`; it sends the change either way.

The commands talk to the Broker the account selector chooses, with no option to select a level: this account's running user Broker first, then the system Broker this account may use.

A message that another host sends to an agent on an offline Broker is refused with the error code `broker_offline`, reported by this Broker. Agents on this host still reach each other, and an agent on this host can still send to another host, but the receiver's reply is refused; run `peers-broker online` before a two-way exchange. Links, topic membership, directories and new pairings keep working. A peer learns that this Broker is offline only when a send is refused; its Broker list and link state do not show it.

The state is the `broker.offline` configuration key, so it survives a restart. The commands need write permission on the configuration file, like any other configuration change; without it, they fail with `permission_denied` and an error that includes the path of the configuration file. Each change is written to the audit log with the account that ran the command. A usage error exits with code 2; any other failure exits with code 1.

## peers-broker audit

```
peers-broker audit [flags]
```

Prints the audit log from a running Broker, one line per event, in time order, then exits. It does not start a Broker and does not follow new events while it runs. It reads the kept rotated generations beside the audit file as well as the current file, so the output continues across a rotation until a generation is removed.

Each line holds the event time as RFC 3339 in UTC, the event name, then the non-empty fields `actor`, `account`, `peer`, `target`, `key`, `old`, `new`, `count` and `detail`, in that order; an empty field is left out. `peer` is `<alias>(<fingerprint>)` when the alias is known and the fingerprint otherwise. `target` is the local agent a file event names, written `<unique address>(<account>)`. `actor` is the initiating agent's unique address, and it is empty when no agent initiated the event. A value that contains a space, a quote or an equals sign is quoted. The event names are `config_set`, `config_file_changed`, `pairing_key_created`, `pairing_succeeded`, `pairing_failed`, `link_up`, `link_down`, `unpaired`, `connection_rejected`, `rejected_by_peer`, `config_rejected`, `address_list_refused`, `card_invalid`, `peer_added`, `file_token_rejected`, `file_content_mismatch`, `file_send_refused`, `file_write_refused` and `file_transfer_refused`. `update_applied`, `update_failed` and `local_alias_assigned` appear only in audit logs written by older versions: this version reads them and writes none.

The command talks to the Broker the account selector chooses, with no option to select a level: this account's running user Broker first, then the system Broker this account may use.

- `--limit <n>` reads at most `n` events, the newest ones, still printed oldest first. `0` means every event and is the default. The maximum is `4294967295`; a value that is not a number or exceeds the maximum is a usage error.
- `--json` prints the log as one JSON document instead of the lines: `{"format":1,"events":[...]}`, `format` first and the events oldest first. Each event has a `time` (RFC 3339 in UTC), an `event` with the same name the text output uses, and only the non-empty members among `actor`, `account`, `peer` (`alias` and `fingerprint`), `target` (`address` and `account`), `key`, `old_value`, `new_value`, `count` and `detail`. `old_value` and `new_value` are typed configuration values without a key, `{"type":...,"value":...}`, or `{"type":"secret","set":true|false}` for a secret. `--limit` applies as without `--json`. The document is streamed as the events arrive and holds no event list. For example:

```json
{"format":1,"events":[{"time":"2026-11-18T10:00:00Z","event":"config_set","actor":"alice [a1b2c3]@000102030405","account":"wangzw","key":"broker.alias","old_value":{"type":"string","value":"hostA"},"new_value":{"type":"string","value":"hostB"}}]}
```

| Member | Type | When present | Meaning |
|---|---|---|---|
| `format` | integer | always | the document format, `1` |
| `events` | array | always | the events, oldest first; empty when the log is empty |
| `events[].time` | string | always | the event time, RFC 3339 in UTC |
| `events[].event` | string | always | the event name, as in the text output |
| `events[].actor`, `events[].account`, `events[].key`, `events[].detail` | string | when non-empty | the same fields as the text output |
| `events[].peer` | object | when the alias or fingerprint is known | `alias` and `fingerprint`, each left out when empty |
| `events[].target` | object | when a file event names a local agent | `address` and `account`, each left out when empty |
| `events[].old_value`, `events[].new_value` | object | when the event has one | a typed configuration value without a key; a secret carries only `set` |
| `events[].count` | integer | when non-zero | how many records the event merges |

Nothing is written before the first event or the end of an empty stream, so a failure before the first event leaves standard output empty. A failure after events leaves a truncated document that does not parse, then the usual standard error line and exit code 1. Without `--json` the text output, the standard error and the exit codes are unchanged.

Rejected connections are merged before they are written. Rejected connections from one source, where a source is one IPv4 address or one IPv6 /64, are written at most once every ten minutes, and the record carries a `count` when it stands for more than one rejection. The Broker keeps at most 256 such merge windows open at a time, shared with repeated pairing failures; rejections from sources beyond that are folded into a single record whose `detail` is `other sources`, and `count` says how many were merged. Repeated pairing failures of two kinds merge the same way, keyed by source and by reason: a source refused for too many requests and the same source refused for an incompatible link protocol version each get their own record, merged within ten minutes, and each open window counts against the same 256-window limit. Failures for an invalid or expired key or a failed verification are written one record per failure. Refused advertised address lists merge per peer and invalid broker cards per publisher, each within ten minutes from its first event, and each open window counts against the same 256-window limit. The five file events merge in their own ten-minute windows, kept apart from the 256-window limit, keyed by the event, the peer, the account and the reason, so a flood of other events cannot strip a file event of its peer. A kind whose windows are full folds further sources into its own record whose `detail` is `other sources`.

Reading the audit log requires read permission on the Broker's configuration file. On a user Broker the account has that permission. A usage error exits with code 2; any other failure exits with code 1.
