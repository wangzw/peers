---
title: Update
linkTitle: Update
weight: 8
description: "peers checks GitHub for new releases automatically, and you install an update from a terminal; a running Broker keeps the old version until it restarts."
---

`peers` checks for newer releases of itself, and you install them from a terminal. The check is automatic; `peers update` asks for confirmation unless you pass `--yes`, and the command replaces the binary in its own process.

## Check for new releases

A release build of the Broker checks GitHub shortly after it starts: it waits about one minute, checks once, and then checks every 24 hours by default. The check runs in the Broker process, so one Broker covers every session that connects to it.

When a newer release exists, you see it in two places. The last line of `peers service status` is the following, where `<latest>` is the newest release and `<installed>` the installed version:

```text
Update: <latest> available (current <installed>); run peers update
```

When a newer release is available, a tool result in the session ends with:

```text
peers <latest> is available (this Broker runs <installed>). To update, the user runs `peers update` in a terminal.
```

For a system-level Broker the hint names `sudo peers update` instead. The hint names only the command and no tool.

A session shows the notice once for a given version. If a newer release appears while the session stays open, a later tool call shows the notice again. The MCP server queries the Broker for the update state on its first tool call and then at most once every 10 minutes. A build that is not a formal release, such as a binary built from source without `-ldflags`, does not check and never shows either line.

Two configuration keys control the check: `update.check` turns it on and off, and `update.check_interval` sets the period, 24 hours by default and at least one hour. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) gives their values and defaults.

## Update the binary

`peers update` installs only a newer formal release. To install a particular version, including an older one to roll back, run the install script with `--version`; see [Install with one command]({{< relref "install.md" >}}#install-with-one-command).

Run the command in a terminal:

```sh
peers update
```

It first refuses a binary that is not a release build. It then refuses a caller other than root whose binary is the one the system-level service definition starts. After that it asks before changing anything; answering `y` or `yes` goes ahead, and any other answer cancels the update and leaves the binary as it was. Only after you confirm does it look up the latest release and replace the binary.

Add `--yes` to skip the question. When standard input is not a terminal, as in a script or a scheduled job, the command requires `--yes` and otherwise fails with `standard input is not a terminal; pass --yes to proceed without asking`. When the installed version is already the latest, the command prints `peers {{< release >}} is up to date` and exits without changing anything.

[Command line]({{< relref "/docs/reference/cli" >}}) gives the full description of the command.

### Update a user installation

Run `peers update` as the account that owns the installation. After you confirm and it finds a newer release, the command prints the installed and available versions and the release page, downloads the archive for this platform and architecture, and checks it against `checksums.txt`. It runs the new binary to confirm that it reports the expected version, then replaces the binary while keeping the original mode and owner. It prints:

```text
peers <installed> is installed. Update to the latest release? [y/N] y
peers <installed> is installed; version <latest> is available.
Release: https://github.com/wangzw/peers/releases/tag/v<latest>
The new binary takes effect the next time the Broker starts.
```

The command starts or restarts no service, because the service may have been stopped on purpose. A running Broker keeps the old version until it restarts; a Broker that is not running picks up the new version at its next start.

### Update the system installation

The system-level installation is updated as root. Run:

```sh
sudo peers update
```

A caller other than root whose binary is the one the system-level service definition starts is refused with `the system-level installation is updated as root; run sudo peers update`, before the question and before anything is downloaded. An account whose binary is a different file, or a host with no system-level definition, is not refused by this rule.

The command does the same work as for a user installation and starts or restarts no service. The new binary takes effect the next time the system-level Broker restarts.

Downloads use the proxy environment variables of the process that runs `peers update`.

### Update with no running Broker

Every update is performed by the command itself, so no running Broker is needed. The command checks that the directory holding the binary is writable and stops before any download when it is not, telling you to run `sudo peers update` for a system installation.

## Reconnect open sessions

Replacing the binary changes no running process. A running Broker keeps the old version until it restarts, and the sessions connected to it keep the old MCP server until the Broker restarts and each one reconnects with `/mcp` or is reopened. A Broker that is not running uses the new version when it next starts and the sessions connect to it.

An update can also change the link protocol version. Paired Brokers link only when they speak the same version, so when an update changes it, every host paired with this one must reach the same version before the link comes back; the pairing is kept, and the dialer re-establishes the link once the other host is updated.

## Which command applies to your installation

| Installation | Command | What happens |
|---|---|---|
| User installation: installed without the system service, by answering n or pressing Enter at `Install for every account on this host? [y/N]`, by running without a terminal as a non-root account, by running with `--user` or by placing the binary in `~/.local/bin` yourself | `peers update` | The command replaces the binary, and it takes effect at the next start. |
| System installation: installed with `--system`, by answering y at the level question, as root or by a manual `sudo install` into `/usr/local/bin` | `sudo peers update` | The command replaces the binary as root, and it takes effect at the next restart. |
| No running Broker | `peers update` for a user installation, or `sudo peers update` for a system installation | The command replaces the binary, and nothing is started or restarted. |

A binary built from source with the release version in `-ldflags` follows the row for the installation it belongs to. A binary built without `-ldflags` reports the version `dev`; it is not a release build, and the command fails with `version "dev" is not a release build; only release builds can update themselves`. Install a release to update in place.

If the binary is a symbolic link, the command resolves the link and replaces the file it points to.

## Turn off update checks

To stop the Broker from checking:

```sh
peers config set update.check false
```

The notice disappears at once: `peers service status` no longer prints the `Update` line, and sessions no longer show the update notice. A host without access to GitHub can leave the check off; `peers update` contacts GitHub only when you run it yourself.

[The security model]({{< relref "/docs/security" >}}) describes the network access the check makes.
