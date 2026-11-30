# Install the system binary without an ownership check

## Context

A [system Broker](../glossary.md) runs as root and starts the binary its service definition names. An account that can write that binary, or a directory on its path, can replace it, and the next Broker start runs the replacement as root.

A system installation can guard against this by refusing a binary unless the binary and every directory above it are owned by root and not writable by group or others. The same refusal also required the binary to be executable by others and every directory above it to be searchable by others; that part guards nothing, but on Linux the system Broker starts each account's helper as that account, which needs both. On macOS, `/usr/local/bin`, the default directory of the system installation, is commonly owned by an ordinary account and writable by the `admin` group, so such a refusal stops the default system installation there. The accounts that can write that directory on such a host are administrators, and an administrator can already run commands as root through `sudo`.

## Options Considered

### Refuse a binary or directory that is not root-owned and closed to group and others

The system installation checks the binary and every directory above it and stops when one fails.

**Rejected**: the default system installation fails on a Mac whose `/usr/local/bin` belongs to an ordinary account, and the administrator has to find or build a qualifying directory by hand.

### Install into a dedicated root-owned directory

The system installation uses a directory of its own, such as `/opt/peers/bin`, created as root, and adds it to the command search path, on macOS through `/etc/paths.d`.

**Rejected**: it adds a platform-specific default directory, a search-path entry that installation and uninstallation must manage, and a move for every existing installation in `/usr/local/bin`, while an explicit `--prefix` in a directory an ordinary account owns still fails.

### Accept a directory writable by the admin group

The check treats write access by the `admin` group as safe.

**Rejected**: a directory owned by an ordinary account still fails, and the check gains a special case for one group name on one platform.

### Keep the check and change only its messages

The refusal stays; the messages stop suggesting the directory that failed.

**Rejected**: the default system installation on such a Mac still fails.

### Keep the check of the binary file and drop only the directory checks

`peers service install --system` still refuses a binary that is not owned by root, is writable by group or others, or is not executable by others.

**Rejected**: the user ruled on 2026-11-30 that the owner and directory-chain checks are unnecessary; a binary owned by an ordinary account fails the same way the directory did, and the refusal adds nothing the administrator's use of `sudo` does not already grant.

### Install the binary as root and check nothing

The installation writes the binary owned by root with mode `0755` and inspects neither the binary nor the directories above it.

**Adopted**; see Decision.

## Decision

Adopt a system installation that writes the binary owned by root, group 0, mode `0755`, creates a missing binary directory and its missing parents as root with mode `0755`, and checks neither the binary nor its directories for owner or write permission, in the install script and in `peers service install --system` alike. The install script still installs the binary as root, group 0, mode `0755`; `peers service install --system` accepts a binary owned by another account or writable by group or others, and the system service runs it as root. `peers service install --system` keeps resolving symbolic links in the binary's path, so the service definition names the real file, and keeps refusing a binary inside the temporary directory.

## Consequences

The system installation succeeds in any directory root can write, including the default `/usr/local/bin` on a Mac where an ordinary account owns it.

**Costs accepted:**

- An account that can write the binary's directory or a directory above it can replace the binary, and the next Broker start runs that code as root; so can a file it swaps in while the system Broker updates itself, since the update stages and runs the new binary in that directory. On a typical Mac those accounts are administrators who can already use `sudo`, but replacing the binary needs no password, so code running as such an account reaches root without one.
- A binary owned by another account or writable by group or others is accepted by `peers service install --system` and run as root by the system service; the account that owns or can write it can change what runs as root.
- A binary that other accounts cannot execute, or a directory on its path that they cannot search, is accepted as well. On Linux the system Broker then cannot start the helper of those accounts, since it runs the binary as each account, and those accounts cannot run the CLI or the MCP server from that path. The install script does not produce this itself, since it installs the binary and creates missing directories with mode `0755`; it arises from an existing `--prefix` directory or a binary placed by hand.
- The installation neither refuses nor warns about such a binary or directory; an administrator who chooses `--prefix` learns of the exposure only from the documentation.

## Invalidation Conditions

The system Broker stops running as root, or the default binary directory of a supported platform is commonly writable by accounts that cannot already gain root.
