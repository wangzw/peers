---
title: Install
linkTitle: Install
weight: 1
description: "Install peers at system or user level from the install script, release archive or manual setup, and cover shell completions, man pages and building from source."
---

This guide covers the install level, installing a particular version, installing from the release archive, the install script's options, the installation output, install failures, manual installation and building from source. [Getting started]({{< relref "/docs/getting-started" >}}) gives the one-command installation; to keep an installation up to date with `peers update`, see [Update `peers`]({{< relref "update.md" >}}).

## Choose the install level

The one-command installation and the release archive's `sh ./install.sh` install either level. Run as root, the script installs the system service without asking. Any other account with a terminal and no option that names the level is asked `Install for every account on this host? [y/N]`: `y` installs the system service through `sudo`, and any other answer installs for that account. Without a terminal, a non-root account gets a user installation. When the host already has the system service, the question becomes `Upgrade the system installation? [Y/n]`: pressing Enter or answering y upgrades the system installation, and answering n leaves the host unchanged, exits with code 0 and prints `install.sh: the system installation was left unchanged.` `--system` and `--user` skip the question; giving both is a usage error, and `--user` as root is refused with a message to drop it. If `sudo` is not available after a `y` answer, the script fails with `a system install needs sudo, which was not found; install sudo, or pass --user for a user install`. When the installation fails under `sudo`, the script prints `install.sh: the system installation did not complete.` and `Fix the error above and run the script again.`; when `sudo` does not run the installer, for example after a wrong password, it prints `install.sh: the system installation did not complete: sudo did not run the installer.` and `Fix the problem sudo reported above, or pass --user for a user install.` Both exit with code 1.

Whichever level you installed, a `peers` command takes its level from the account that runs it: run as root, which includes `sudo`, it acts on the system level, and run as any other account, on that account's user level. No command takes an option that selects a level. Commands that talk to a running Broker, `peers-broker status`, `peers-broker audit`, `peers-broker online` and `peers-broker offline`, reach the Broker that serves the account: its user Broker when one is running, and otherwise the system Broker.

## Install with one command

To install a particular version, set it first and pass `--version`:

```sh
VERSION={{< release >}}
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh -s -- --version "$VERSION"
```

`--version` must come before every other argument. It names a published version to install; when that version has no release archive to install, the script stops with `version <version> not found`. Every other argument is passed unchanged to the archive's `install.sh`, so the options in the next section work here as well.

The command needs macOS or Linux on amd64 or arm64; `curl` to fetch the script, while the script itself uses `curl` or `wget` to download the archive; `tar`; `sha256sum` or `shasum`; and access to github.com. The system installation needs `sudo`.

Unless `--version` names a release, the script resolves the latest stable release; it downloads this platform's archive and the same release's `checksums.txt` into a temporary directory, verifies the archive, extracts it and runs the `install.sh` it contains. Every download the script makes goes over HTTPS; with either `curl` or `wget`, it refuses a redirect to an http address. If a download fails or the checksum does not match, it stops and leaves the host unchanged, and the temporary directory is removed when the script exits or is interrupted. An interrupted download of the script itself runs nothing, because the work starts on its last line.

Piping a script into a shell means trusting it as much as downloading the archive by hand from GitHub Releases. Releases are not signed, and `checksums.txt` comes from the same release as the archive, so a matching checksum catches a damaged download but does not prove that the release is trustworthy. To inspect the script first, download it, read it and run it from the directory that holds it:

```sh
curl -fsSLO https://github.com/wangzw/peers/releases/latest/download/install.sh
sh install.sh
```

The script does the same work as the `install.sh` in the archive, described in the next section.

## Install from the release archive

`peers` is distributed as a `tar.gz` archive on [GitHub Releases](https://github.com/wangzw/peers/releases/latest). Download the archive for your platform and architecture together with `checksums.txt` from the same release:

```sh
VERSION={{< release >}}
curl -LO https://github.com/wangzw/peers/releases/download/v${VERSION}/peers_${VERSION}_<os>_<arch>.tar.gz
curl -LO https://github.com/wangzw/peers/releases/download/v${VERSION}/checksums.txt
```

Replace `<os>_<arch>` with `darwin_amd64`, `darwin_arm64`, `linux_amd64` or `linux_arm64`. The checksum and extraction examples below use the arm64 archive; replace `arm64` with `amd64` on an amd64 host.

Check the archive against `checksums.txt` before using it. On Linux:

```sh
VERSION={{< release >}}
grep peers_${VERSION}_linux_arm64.tar.gz checksums.txt | sha256sum -c -
```

On macOS, use `shasum` instead:

```sh
VERSION={{< release >}}
grep peers_${VERSION}_darwin_arm64.tar.gz checksums.txt | shasum -a 256 -c -
```

Create a directory and extract the archive into it: the archive has no top-level directory, so without one its contents, including the `peers` binary, `LICENSE`, `README.md`, `install.sh`, `third_party/`, `THIRD_PARTY_LICENSES/` and `man/`, land directly in the current directory:

```sh
VERSION={{< release >}}
mkdir peers-${VERSION}
tar -xzf peers_${VERSION}_darwin_arm64.tar.gz -C peers-${VERSION}
```

Replace `darwin` with `linux` on Linux.

Enter the extracted directory and run the script:

```sh
VERSION={{< release >}}
cd peers-${VERSION}
sh ./install.sh
```

The script asks for the level as the online command does; [Choose the install level](#choose-the-install-level) covers the question.

The user installation puts the binary into `~/.local/bin`, installs and starts the user service and registers the MCP server with Claude Code and, when the `codex` and `opencode` commands are on `PATH`, Codex CLI and opencode for your account. The system installation puts the binary into `/usr/local/bin`, installs and starts the system service and registers the MCP server with the same programs for the account that ran the install; it also creates the `peers` group and asks whether to add that account to it. Both levels put the symbolic links `peers-broker` and `peers-relay` beside the binary, each a relative link to `peers`. [The admin group]({{< relref "management-permissions.md" >}}#the-admin-group) covers the group, the question and its effect.

On Linux, the script installs the service only when systemd runs. In a container, in WSL without systemd or on a minimal distribution, it installs the binary, generates the configuration file, registers the MCP server, prints the reason that no Broker service was registered and exits 0. Start the Broker with the summary's `start:` command and leave it running: nothing starts it at boot or login, and the script starts nothing in the background.

The script accepts these options:

| Option | Effect |
|---|---|
| `--system` | Install the system service without the level question; the script re-runs itself through `sudo` when it is not root. |
| `--user` | Install for your account without the level question. Cannot be combined with `--system`. |
| `--prefix <dir>` | Install the binary into `<dir>` instead of the default, `~/.local/bin` for the user installation or `/usr/local/bin` for the system installation. Without it, when a service of the same level is already installed, the binary goes into the directory of the binary that service runs. |
| `--no-service` | Do not install the Broker service; the configuration file is still generated. [Start the Broker](#start-the-broker) yourself. |
| `--no-mcp` | Do not register the MCP server with any agent program, Claude Code, Codex CLI or opencode. |
| `--admin-group <name>` | Manage the system Broker through the group `<name>` instead of the default `peers` group; the name may start only with a lowercase letter or an underscore and may contain only lowercase letters, digits, underscores and hyphens. Valid only with `--system`. |
| `--join-admin-group` | Add the account that ran the install to the admin group without asking. Valid only with `--system`. |
| `--no-admin-group` | Do not ask whether to add the account that ran the install to the admin group. Valid only with `--system`. |

Giving both `--join-admin-group` and `--no-admin-group` is a usage error.

The script is safe to run again: without `--prefix`, it replaces the binary in the directory the installed service runs it from, restarts the service with it and does not register the MCP server twice. If the installed service's definition cannot be read or names a directory that no longer exists, the script prints a warning that names the definition file and installs into the default directory. If the server is already registered with a different command, the script keeps the existing registration; to change it, run `claude mcp remove -s user peer` and run the script again. An existing Codex CLI registration is kept the same way; to change it, run `codex mcp remove peer` and run the script again. For opencode, the script reads the account's global opencode configuration and leaves an existing `peer` server unchanged, saying so when its command differs; a configuration that carries comments, is not valid JSON or cannot be read is left alone and the script prints the command to run instead. A registration made by an earlier release lacks `--agent-type`, which `peers mcp` now requires; the script keeps such a registration too, so remove it with `claude mcp remove -s user peer`, run the script (or the registration command) again and reconnect the server with `/mcp`. It never accesses the network; everything it installs comes from the extracted archive.

With `--no-mcp`, the script registers with none of the programs, and you run the registration commands in the manual section yourself. When it cannot find `claude`, it prints the `claude mcp add --scope user peer -- <binary> mcp --agent-type claude-code` command to run, when it cannot find `codex`, the `codex mcp add peer -- <binary> mcp --agent-type codex` command, and when it cannot find `opencode`, the `opencode mcp add --global peer -- <binary> mcp --agent-type opencode` command. When it runs as root without `sudo` and has no account to register for, it prints all three commands.

If the configuration file for the level does not exist, `peers-broker install` creates it with every configuration key listed: `~/.peers/config.yaml` for the user service, and `/etc/peers/config.yaml` for the system service. An installation that registers no service, through `--no-service` or because the host has no service manager, generates it itself through `peers internal write-config`: at the user level `~/.peers/config.yaml` with mode `0600` in `~/.peers` created with mode `0700`, and at the system level `/etc/peers/config.yaml` owned by root with mode `0600` in `/etc/peers` created with mode `0755`, with no admin group. A later `sudo peers-broker install` leaves this file unchanged, so its group and mode stay `0600` and no admin group can manage the Broker; to grant one access, follow [Manage a Broker by file permission]({{< relref "management-permissions.md" >}}#the-admin-group). [Configuration keys]({{< relref "/docs/reference/configuration" >}}) describes the file.

On macOS, the script clears the quarantine attribute from the binary itself, so a browser download needs no extra step. If the user installation directory is not on `PATH`, the script says so; add it to `PATH` to run `peers` by name. The user service on macOS needs a graphical login session; on a host without one, install the system service or use `--no-service`.

The system installation installs the binary owned by root with mode `0755`, and creates the binary's directory, with any missing parent, when it does not exist. It does not check who owns the binary's directory or the directories above it: an account that can write one of them can replace the binary, and the system Broker runs the replacement as root at its next start. Choose a `--prefix` that only administrators can write.

## Shell completions and man pages

The install script writes shell completions for `peers`, `peers-broker` and `peers-relay` from the installed binary: one completion for each program name in every shell it supports. The system installation includes the bash, zsh and fish completions; the user installation includes the bash and fish ones and prints the commands that enable the zsh completions by hand. The fish completion is installed only when `fish` is on the host, in either installation.

To generate a completion script yourself, run `<program> completion <shell>`, where `<program>` is `peers`, `peers-broker` or `peers-relay`, and write its output where your shell reads completions; `bash`, `zsh`, `fish` and `powershell` are supported.

The system installation also writes the man pages for the three program names: the client's in section 1, `/usr/local/share/man/man1`, and those of `peers-broker` and `peers-relay` in section 8, `/usr/local/share/man/man8`, so `man peers`, `man peers-broker` and `man peers-relay` work, and `man 8 peers-broker` opens the program page. The pages are in the archive's `man/` directory.

The system installation writes the shell completions and man pages whatever the owner and the group or other write permission of their directories and of the directories above them, so an account that can write one of those directories can change the files afterwards. Starting from `/usr/local`, it creates a missing directory with mode `0755`, and a component that is a symbolic link or not a directory makes the install skip that kind of file; a symbolic link in a file's own place is replaced, not followed. Each skipped kind gets one warning, the man pages one for each section that the archive has pages for, and the rest of the installation still completes. A completion for a program name in a shell is skipped with

```
install.sh: warning: skipped the <shell> completion for <program>: <reason>; install it with: <prefix>/<program> completion <shell> > <path>
```

and the man pages of a section with

```
install.sh: warning: skipped the man pages: <reason>; copy them from the man/ directory of the release archive into <dir>
```

A completion or man page that cannot be written gets a warning: one for each completion, that is one per program name and shell, and one for each man-page section, naming every page of that section that failed. The completion warning is

```
install.sh: warning: could not write the <shell> completion for <program> to <path>
```

and the man-page warning is

```
install.sh: warning: could not write the man pages <page>, <page> into <dir>; copy them from the man/ directory of the release archive
```

A user installation writes into its own directories the same way, without walking `/usr/local`.

## Installation output

A successful installation's summary begins with `peers <version> Broker service installed (<level> level, starts at <login|boot>)`. When the script replaces an installed version, it prints one line before the summary: `Upgraded from <old>.` when the new version is later, `Downgraded from <old>.` when it is earlier, `Reinstalled peers <version>.` when it is the same, and `Replaced peers <old>.` when the two versions cannot be ordered. The summary reports the level, the binary path, the version, the configuration file path, the location of the run log, the audit log path and the commands to start, stop, restart and uninstall the Broker. A system installation's summary also has an `admin group:` line naming the admin group and how the install obtained it: `(created)`, `(existing, members: <a, b>)`, `(existing, no members listed)` or `(existing)` when the install did not read the members. The start, stop, restart and uninstall commands use `sudo` for the system installation. [Files and paths]({{< relref "/docs/reference/files" >}}) lists the configuration, run log, audit log and runtime paths.

An installation that registers no service, through `--no-service` or because the host has no service manager, prints this summary instead:

```
peers <version> installed (no service)
  binary:     <path>
  config:     <path> (generated|kept)
  start:      [sudo ]<binary directory>/peers-broker run
  MCP:        <state>
  Codex:      <state>
  opencode:   <state>
```

and closes with `No service starts the Broker; run the start command in a terminal and leave it running.` The `config:` line gives the path of the configuration file and `(generated)` or `(kept)` for whether this install wrote it. `MCP:` reports the Claude Code registration, `Codex:` the Codex CLI one and `opencode:` the opencode one, in both this summary and one that names a service.

A failed installation names the cause: an address that is already in use is reported with the address, the configuration file and `broker.listen`; a service manager error gives the command and its output; missing permissions give the path and the missing permission; and a Broker that exits during startup gives the reason from its run log. Only when the service is running and the Broker has entered a degraded run does the install keep the service, print one sentence pointing at `peers-broker status` and exit with code 3; a service that a failed install wrote or enabled does not start at boot or login. [peers-broker install]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-install) and [the port question in the FAQ]({{< relref "/docs/faq" >}}#what-happens-if-the-port-is-already-in-use) give the details.

To remove an installation, see [peers uninstall]({{< relref "/docs/reference/cli" >}}#peers-uninstall); to start, stop or restart its service, see [service start, stop and restart]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-start-stop-and-restart).

## Install manually

Download, verify and extract the archive as described in the previous section, then install the binary by hand. The commands below run from the directory that contains the extracted `peers-${VERSION}` directory, so run `cd ..` first if you entered it in the previous section.

On macOS, a browser download carries the quarantine attribute, and because the binaries are not signed or notarized, macOS blocks the binary until the attribute is removed. Clear it from the extracted binary if a browser downloaded the archive:

```sh
VERSION={{< release >}}
xattr -d com.apple.quarantine peers-${VERSION}/peers
```

A command-line download with `curl` or `wget` does not set the attribute.

If you install the system service, use the `sudo install` step in [Run the Broker as a service]({{< relref "run-as-service.md" >}}) instead of the `mv` below.

Move the binary into a directory on your `PATH`:

```sh
VERSION={{< release >}}
mkdir -p ~/.local/bin
mv peers-${VERSION}/peers ~/.local/bin/
peers --version
```

The printed version matches the version you downloaded. `peers-broker --version` and `peers-relay --version` print the same `peers <version>` line.

Create the two program-name links beside the binary, so `peers-broker` and `peers-relay` reach the same binary:

```sh
ln -s peers ~/.local/bin/peers-broker
ln -s peers ~/.local/bin/peers-relay
```

### Register the MCP server

Register the server once for your account with the program you use. For Claude Code:

```sh
claude mcp add --scope user peer -- peers mcp --agent-type claude-code
```

For Codex CLI:

```sh
codex mcp add peer -- peers mcp --agent-type codex
```

A Codex session that uses a Codex home other than the default needs `CODEX_HOME` in the registration, `codex mcp add peer --env CODEX_HOME=<dir> -- peers mcp --agent-type codex`, because the session does not pass the variable to the MCP server it starts.

The server name must be `peer` in both programs. Claude Code shows the tools as `mcp__peer__<tool>`, and you write permission rules with that name. If `peers` is not on your `PATH`, use its absolute path.

Check each registration:

```sh
claude mcp get peer
codex mcp get peer
```

The Claude Code output shows `Scope: User config`, and the Codex CLI output shows the command and its arguments. A session started afterwards finds the server as `peer`.

For opencode, register the same server in the account's global configuration:

```sh
opencode mcp add --global peer -- peers mcp --agent-type opencode
```

opencode's background service picks up a new server for its next session without a restart or `opencode reload`, so new opencode sessions get peers on their first tool call.

### Start the Broker

[Installing with one command]({{< relref "/docs/getting-started" >}}) or with the archive script starts the service for you. If you installed with `--no-service`, on a host without a service manager, or by hand, start the Broker yourself.

Sessions connect to a Broker but never start one, except a session that runs an embedded Broker inside its own MCP server process ([Run an embedded Broker]({{< relref "embedded-broker.md" >}})), which needs no installation. If the host already has a system Broker you can use, skip this step; the session connects to it.

Otherwise, install the user service; the install starts it right away, and from then on it starts at login:

```sh
peers-broker install
```

The user installation must not run as root, and on macOS it needs a graphical login session; on a host without one, install the system service with `sudo peers-broker install`, or ask an administrator to run it; see [Run a system Broker]({{< relref "system-broker.md" >}}). Alternatively, run the Broker in a terminal outside Claude Code and leave it running:

```sh
peers-broker run
```

It creates a missing `~/.peers` with mode `0700`; a `~/.peers` made by hand that gives the group or others any permission, and the files it keeps there, are tightened to `0700` and `0600` by the Broker at start, with a warning per path.

Starting the Broker does not require reconnecting the MCP server. [Run the Broker as a service]({{< relref "run-as-service.md" >}}) covers the user and the system level, and how to uninstall the service.

## Build from source

To build from source you need Go 1.27.5. Clone the repository and build:

```sh
VERSION={{< release >}}
git clone https://github.com/wangzw/peers
cd peers
go build -trimpath -ldflags "-X main.version=$VERSION" -o peers ./cmd/peers
```

Without `-ldflags`, `peers --version` prints `peers dev`, and `peers update` does not update such a binary. Installing with `go install …@version` is not supported, because `go.mod` uses a `replace` directive that points at a vendored dependency.

The build leaves `peers` in the current directory; follow the manual installation steps above to put it on `PATH`, register the MCP server and start the Broker.
