---
title: Update
linkTitle: Update
weight: 23
description: "peers checks GitHub for new releases automatically, and you install one from a terminal; the command rewrites the service definitions of one level, restarts the services that were running and rolls everything back when a later step fails."
---

`peers` checks for newer releases of itself, and you install them from a terminal. The check is automatic; `peers update` asks for confirmation unless you pass `--yes`, and the command performs the whole update of the caller's level in its own process.

## Check for new releases

A release build of the Broker checks GitHub shortly after it starts: it waits about one minute, checks once, and then checks every 24 hours by default. The check runs in the Broker process, so one Broker covers every session that connects to it.

When a newer release exists, you see it in two places. The last line of `peers-broker status` is the following, where `<latest>` is the newest release, `<current>` the version the running Broker reports, and `sudo ` appears only for a system-level Broker:

```text
Update: <latest> available (running <current>); run [sudo ]peers update
```

When a newer release is available, a tool result in the session ends with:

```text
peers <latest> is available (this Broker runs <installed>). To update, the user runs `peers update` in a terminal.
```

For a system-level Broker the hint names `sudo peers update` instead. The hint names only the command and no tool.

A session shows the notice once for a given version. If a newer release appears while the session stays open, a later tool call shows the notice again. The MCP server queries the Broker for the update state on its first tool call and then at most once every 10 minutes. A build that is not a formal release, such as a binary built from source without `-ldflags`, does not check and never shows either line.

Two configuration keys control the check: `update.check` turns it on and off, and `update.check_interval` sets the period, 24 hours by default and at least one hour. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) gives their values and defaults.

## Update the binary

`peers update` installs only a newer formal release. To install a particular version, including an older one to roll back, run the install script with `--version`; see [Install with one command]({{< relref "install.md" >}}#install-with-one-command). After rolling back to 0.6.x, register the MCP server again without `--agent-type`, which that release does not accept: remove it with `claude mcp remove -s user peer` and rerun that release's install script, or register the server by hand.

Run the command in a terminal:

```sh
peers update
```

It acts on the level of the account that runs it: root updates the system level, and any other account its own user level. Run `sudo peers update` to update the system installation. The update changes no account's MCP server registration of peers in Claude Code, Codex CLI or opencode.

The command performs the update in its own process. It first refuses, before downloading anything, a binary that is not a release build, a caller other than root whose binary is the one the system-level service definition starts, an installed definition that starts another binary, a directory that does not accept a new file, a session that cannot restart a running user-level service on macOS, and a level whose update lock is held. It then looks up the latest formal release and asks before changing anything; answering `y` or `yes` goes ahead, and any other answer cancels the update and leaves everything as it was. When the installed version is already the latest, the command prints `peers {{< release >}} is up to date` and exits without changing anything.

After you confirm, the command saves a hard link to the old binary and the bytes and mode of every installed definition of the level. It downloads the archive for this platform and architecture, checks it against `checksums.txt`, and runs the new binary to confirm that it reports the expected version. It then replaces the binary and runs the new binary's hidden post-update step, which rewrites every installed definition of the level in the new format; it rewrites the relay's only when the relay's configuration sets `relay.address`, and otherwise only its start command. A systemd drop-in and a macOS plist's `EnvironmentVariables` are kept. A definition of a stopped service is rewritten too, and the service stays stopped: it runs the new version when you next start it. On Linux the command then checks that the service manager loaded the rewritten definitions. Finally it restarts every service that was running at the start and waits up to 60 seconds for each one to report the new version. The question is written to standard error.

An installation whose service definitions carry a level option in their start command, which `peers-broker run` does not accept, fails to start. For such an installation, rerun the install script, with `sudo` for a system installation, instead of running `peers update`: the script installs the new release and rewrites the definitions. Replacing the binary by hand does not. An MCP registration that passes no `--agent-type` fails as well; the install script keeps it, so remove it with `claude mcp remove -s user peer`, rerun the script and reconnect the server with `/mcp`. [Install from the release archive]({{< relref "install.md" >}}#install-from-the-release-archive) gives the steps.

The output looks like this:

```text
peers <current> is installed at the <level> level; <latest> is available.
Release: <release page URL>
Update? [y/N] y
Installed peers <latest> at <binary path>.
Restarted the <level>-level Broker service; it runs peers <latest>.
Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.
```

Add `--yes` to skip the question. When standard input is not a terminal, as in a script or a scheduled job, the command requires `--yes` and otherwise fails with `standard input is not a terminal; pass --yes to proceed without asking`. The command prints versions without the leading `v`.

An update does not read or write any account's MCP registration: the `peer` server in Claude Code, in Codex CLI and in opencode's global configuration stays exactly as the install script wrote it.

A line per installed service says whether it was restarted onto the new version or left stopped. With no service installed at the level, the binary line is the only one after the question. The session line appears when the Broker service was restarted. A Broker that you started by hand, outside the service manager, is not a service: the command does not restart it, and adds `A Broker started outside the service manager (pid <pid>) still runs peers <current>; restart it to run <latest>.`

`peers update` updates one level only. It never stops, restarts or rewrites a service of the other level, even when that service starts the same binary; such a service keeps running the old code until it next restarts. The command holds an exclusive lock in the level's runtime directory, so one update of a level runs at a time: a second one fails with `another peers update of the <level> level is running` and changes nothing.

[Command line]({{< relref "/docs/reference/cli" >}}) gives the full description of the command.

### Update a user installation

Run `peers update` as the account that owns the installation. A running user-level Broker service is restarted onto the new version. A stopped one is left stopped, and runs the new version when you next start it. The update changes no service of the system level.

On macOS, a running user-level Broker service or relay service is updated only from a terminal of the account's graphical login session. An update from another session, such as an SSH connection, is refused before the question and before anything is downloaded, with `the user-level <kind> service cannot be restarted from this session: <reason>; run peers update in a terminal of the account's graphical login session`, where `<kind>` is `Broker` or `relay`.

### Update the system installation

The system-level installation is updated as root. Run:

```sh
sudo peers update
```

A caller other than root whose binary is the one the system-level service definition starts is refused with `the system-level installation is updated as root; run sudo peers update`, before the question and before anything is downloaded. A running system-level Broker service is restarted onto the new version, and a stopped one is left stopped. The update changes no user-level service, even one that starts the same binary.

Run as root, the update also reads every other account's user-level Broker and relay service definitions, and changes none of them. It prints one line for each definition that starts the system installation's binary with a command path this release no longer accepts, after the success lines, or after the `up to date` line when the installation is already current:

```text
The user-level <kind> service of account <account> starts <binary> with a command path the installed release no longer accepts; it fails at its next start until <account> runs <program> install.
```

`<kind>` is `Broker` or `relay`, `<binary>` is the path the definition names, and `<program>` is `peers-broker` or `peers-relay`. There is no line when no definition qualifies. An account list or a definition the command cannot read does not fail the update: it adds a `peers update: …` note on standard error, and the result and the exit code stay as they would be without the check. The check writes nothing, changes no owner or mode, runs no service-manager command and stops after 10 seconds; accounts it does not reach are not checked. On Linux it lists the accounts the NSS configuration enumerates; in each home it looks only at the user-level slots under `~/.config`, standing in for an `XDG_CONFIG_HOME` that root cannot know for another account, and a home on an automounted file system is mounted by the look. An account from an NSS source that does not enumerate, one whose `XDG_CONFIG_HOME` is not `~/.config`, or one whose home cannot be reached is therefore not named.

Downloads use the proxy environment variables of the process that runs `peers update`.

### Update the relay service

The relay service of the level is updated with the Broker service. When the relay's configuration sets `relay.address`, the command rewrites the level's relay definition in the new version's format. A running relay service is restarted after the Broker service and must report the new version from its status record before the update succeeds; a stopped relay service is left stopped and runs the new version when you next start it. When a later step fails, the rollback restores the relay definition and restarts the relay service it restarted. A level with no relay definition is updated as before.

A Broker and a relay of different releases cannot relay: since v0.14.0 a relayed dial states its connection type, `link` or `file`, and an earlier release sends none. Upgrade a relay and every Broker that uses it together; [Check the relay from outside]({{< relref "run-relay.md" >}}#check-the-relay-from-outside) shows the check.

From a release whose relay speaks relay protocol version 1, which is v0.8.0 and earlier, the update completes as usual and the Broker service runs the new release. The relay service is restarted and runs the new release, but it serves nothing: its configuration has no `relay.address`, and the new release's relay holds. A key the new release would refuse once `relay.address` is set, such as a `relay.max_connections` below `relay.max_unauthenticated`, does not stop the relay; the warning names it. The configuration file a version 1 relay leaves is in the state this release accepts while holding, the account's with mode `0600` at user level and root's with mode `0600` at system level, so the warning names no group or mode for it; the installation gives it the group and mode the relay serves with. The relay's line in the output is the usual `Restarted the <level>-level relay service; it runs peers <latest>.`, and `[sudo ]peers-relay status` then shows:

```text
Relay service, <level> level
  state:        running (pid <pid>), not serving
  version:      peers <latest>
  started:      <RFC 3339 UTC>

Warnings:
  relay.address is not set in <relay configuration file>, so the relay serves nothing: set it to the host:port Brokers use to reach this relay, update the Brokers that use this relay to this release, then run [sudo ]peers-relay install
  no longer used and ignored: relay.tls_cert_file, relay.tls_key_file; remove them from <relay configuration file>
```

To make the relay serve version 2, follow [Upgrade a relay from protocol version 1]({{< relref "run-relay.md" >}}#upgrade-a-relay-from-protocol-version-1).

An installed relay definition that starts another binary is refused before anything is downloaded, with `the <level>-level relay service starts <path>, not <binary>; run <path> update`.

The relay service's line in the output is `Restarted the <level>-level relay service; it runs peers <latest>.` when it was running, or `The <level>-level relay service is not running and was not started; it runs peers <latest> when next started.` when it was stopped. When the installed version is already the latest and a running relay service reports an older version, the command adds `The <level>-level relay service runs peers <old>; restart it with [sudo ]peers-relay restart.`

### Update from a release before the program names

v0.7.0 through v0.10.0 install one binary and service definitions that start it directly, with no `peers-broker` or `peers-relay` link. Updating such an installation needs no extra step: the update creates both links beside the binary and rewrites every service definition of the level to start its program through its link, so the Broker definition starts `<dir>/peers-broker run --allow-degraded` and the relay definition starts `<dir>/peers-relay run`. A service that was running is restarted onto the new release through its rewritten definition and keeps running; a stopped service stays stopped and runs the new release when it is next started. A relay whose configuration does not set `relay.address` has only its start command rewritten, so it holds without serving once restarted until `relay.address` is set, as [Update the relay service](#update-the-relay-service) describes. The update completes without a rollback and without action by the user.

Each command path these releases removed maps to the program that now owns it. The removed paths are not aliases: running one exits with code 2.

| Removed command | New command |
|---|---|
| `peers service <cmd>` | `peers-broker <cmd>` |
| `peers service <cmd> --relay` | `peers-relay <cmd>` |
| `peers config list`, `peers config get`, `peers config set` | `peers-broker config list`, `peers-broker config get`, `peers-broker config set` |
| `peers config relay ...` | `peers relay ...` |
| `peers relay user ...`, `peers relay key ...` | `peers-relay user ...`, `peers-relay key ...` |

A user-level service whose definition starts the system installation's binary is not rewritten by a system-level update, which changes one level only: it keeps running the old version until it restarts, and then it fails, because the new binary no longer accepts the old command path. Reinstall it as that account with `peers-broker install` for the Broker service, or `peers-relay install` for the relay service, and it then runs the new version through the program-name link.

An update performed by v0.10.0, or by any release before this one, prints no notice, because the procedure that runs is that release's. After it finishes, run `sudo peers update` once more: that run executes the installed release, finds the system installation up to date, and names each account whose user-level service it leaves on the removed command path, together with the `peers-broker install` or `peers-relay install` that account runs to reinstall it.

Relay entries also move into `relays.yaml` in this release. A `relays` section left in the configuration file is ignored, and the Broker logs a warning that names `relays.yaml`; the update does not move the entries across. Move each one into `relays.yaml` by hand, or recreate it with `peers relay add`. Until an entry is in `relays.yaml`, the Broker uses no relay from the old section.

### Update from a release before the state directory

The state directory is the `state` subdirectory of the data directory. An updated Broker moves no file and reads none of the state files an earlier release kept in the data directory: `directory.json`, `name-owners.json`, at the user level and in a persistence directory `audit.log` and its generations, and in a persistence directory the former `lock`. It warns about each of them at every start, naming the file and its state directory, and you may move them into `state/` or remove them. The configuration file, relay entries file and identity files stay where they are and are read as before. Of an earlier `peers.json` the Broker reads each peer's relationship and, for a dialer, the address it paired at; the other members, such as a stored alias, a local alias or the addresses a peer told after pairing, are ignored and left out when a management operation next writes the file.

At the first start the directory refills from peers; the name-owner table starts empty, so on a system Broker a name passes to whichever account's agent registers it first, and the earlier owner's agents then carry the disambiguator until the name is released. An administrator avoids that by moving `name-owners.json` into `/var/lib/peers/state/` before starting the new release. Peers are shown under their fingerprint prefix until they report their alias again. A dialer reads only the pairing address of an earlier `peers.json`, so a dialer whose pairing address no longer reaches its peer has to pair again or add the peer's fresh card. A persistence directory whose `relays.yaml` stores a relay API key does not start until `peers relay change <name> --key-env <variable> --dir <P>` replaces the key with a variable name. [Files and paths]({{< relref "/docs/reference/files" >}}) gives the new locations.

### Update with no Broker service

With no Broker service at the level, the command replaces the binary and starts nothing. The binary line is the only line after the question, and a running Broker that was started by hand keeps the old version until you restart it.

## Rollback and interruption

Any failure after the binary is replaced restores the old binary and the saved definitions, restarts the services the update restarted, and waits up to 60 seconds for them to report the old version. The command then prints the reason and `Rolled back to peers <old>: the binary and the service definitions were restored; <services> run peers <old> again.`, where `<services>` names the restarted Broker and relay services, and exits with code 1. The level is back on the version it had before the update.

A rollback after an update from a release before the program names restores the old binary and the definitions saved before the update. The `peers-broker` and `peers-relay` links that the update created stay beside the binary; they are relative links to `peers`, so the restored release ignores them and they do no harm.

When a rollback step itself fails, the command does not retry. It prints `Rollback failed: <reason>` and the actual state: the version of the binary on disk, each definition it could not restore with its path, and whether the services that were running are running. It exits with code 1 and prints no success statement; check `peers --version` and `peers-broker status` before running the update again.

Before the binary is replaced, `SIGINT`, `SIGTERM` and `SIGHUP` cancel the update with nothing changed. After the replacement, the first of them rolls the update back, and later signals, during the rollback included, are ignored. `SIGKILL` can leave the update half done; the backup link stays beside the binary, and the next `peers update` of the level reports it: when that update succeeds it removes the link, and otherwise it leaves the link in place.

An update keeps a hard link named `.peers-rollback-<random>` beside the binary while it runs. A successful update removes it, and a failed one renames it back over the binary. A command killed with `SIGKILL` can leave the link behind, together with the staged new binary. When `peers update` takes the update lock it records any such files beside the binary; a successful run removes them all and prints `peers update: <path> was left from an earlier peers update that did not finish; removed` for each link, while a run that fails or rolls back leaves them in place and reports the link. The link is a second name for the old binary, not a copy, so it takes disk space until it is removed; you can remove it by hand once the installation runs the version you expect. [Files and paths]({{< relref "/docs/reference/files" >}}#update-files) lists the link, the staged file and the update lock.

## Reconnect open sessions

The update restarts the services that were running, so a running Broker restarts onto the new version and its connections recover automatically. Sessions that are already open keep the old MCP server, so each one must reconnect with `/mcp` or be reopened before it uses the new version. A stopped service is not started; sessions use the new version once you start it and they connect to it.

An update can also change the link protocol version. Paired Brokers link only when they speak the same version, so when an update changes it, every host paired with this one must reach the same version before the link comes back; the pairing is kept, and the dialer re-establishes the link once the other host is updated.

## Which command applies to your installation

| Installation | Command | What happens |
|---|---|---|
| User installation: installed without the system service, by answering n or pressing Enter at `Install for every account on this host? [y/N]`, by running without a terminal as a non-root account, by running with `--user` or by placing the binary in `~/.local/bin` yourself | `peers update` | The running user-level Broker service is restarted onto the new version; a stopped one is left stopped and runs it when next started. |
| System installation: installed with `--system`, by answering y at the level question, as root or by a manual `sudo install` into `/usr/local/bin` | `sudo peers update` | The running system-level Broker service is restarted onto the new version; a stopped one is left stopped and runs it when next started. |
| No Broker service | `peers update` for a user installation, or `sudo peers update` for a system installation | The command replaces the binary, and nothing is started or restarted. |

A binary built from source with the release version in `-ldflags` follows the row for the installation it belongs to. A binary built without `-ldflags` reports the version `dev`; it is not a release build, and the command fails with `version "dev" is not a release build; only release builds can update themselves`. Install a release to update in place.

If the binary is a symbolic link, the command resolves the link and replaces the file it points to.

## Turn off update checks

To stop the Broker from checking:

```sh
peers-broker config set update.check false
```

The notice disappears at once: `peers-broker status` no longer prints the `Update` line, and sessions no longer show the update notice. A host without access to GitHub can leave the check off; `peers update` contacts GitHub only when you run it yourself.

[The security model]({{< relref "/docs/security" >}}) describes the network access the check makes.
