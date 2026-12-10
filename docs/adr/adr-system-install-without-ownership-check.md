# Install system files without an ownership check

## Context

The system Broker and the system-level relay run from the binary their service definitions name: the system Broker runs as root and the system-level relay as the relay account. An account that can write that binary, or a directory on its path, can replace it, and the next start of such a service runs the replacement as root. The system installation also writes shell completions and man pages under `/usr/local/share`; every account's shell reads the completions and `man` reads the pages, and an account that can write their directory can change them at any time after an installation.

A system installation can guard against this by refusing a binary unless the binary and every directory above it are owned by root and not writable by group or others. Such a refusal can also require the binary to be executable by others and every directory above it to be searchable by others; that part guards nothing, but other accounts need both to run the command line and the MCP adapter from that path. A guard of the same kind for completions and man pages skips each file whose directory, or a directory above it, is owned by neither root nor the account that ran `sudo`, or is writable by group or others. On macOS, `/usr/local/bin`, the default directory of the system installation, is commonly owned by an ordinary account and writable by the `admin` group, and `/usr/local/share` is commonly writable by that group, so such refusals stop the default system installation and skip every completion and man page. The accounts that can write those directories on such a host are administrators, and an administrator can already run commands as root through `sudo`.

A symbolic link is a different exposure: a link at a directory level or at a file's place, followed by root's write, sends that write to any path root can write, whatever the file being installed.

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

`peers-broker install` and `peers-relay install` run as root still refuse a binary that is not owned by root, is writable by group or others, or is not executable by others.

**Rejected**: a binary owned by an ordinary account fails the same way the directory did, and the refusal adds nothing the administrator's use of `sudo` does not already grant.

### Skip completions and man pages in a directory that fails the check

The installation completes but leaves out each completion and man page whose directory, or a directory above it, is not owned by root or the account that ran `sudo`, or is writable by group or others, with a warning for each.

**Rejected**: on a Mac whose `/usr/local/share` is writable by the `admin` group it leaves out every completion and man page, and the skip protects nothing, since an account that can write those directories can change the files after any installation.

### Drop the symbolic-link guard as well

The installation follows a symbolic link at a directory level or at a file's place like any other path.

**Rejected**: a link placed by an account that can write a directory on the path would let that account choose which file root writes, which no check of owner or permission covers.

### Install as root, check no owner or permission, refuse to follow symbolic links

The installation writes the binary owned by root with mode `0755` and inspects neither the binary nor the directories above it. It writes completions and man pages with mode `0644` into their directories whatever their owner and permissions, skips the files under a directory level that is a symbolic link, and replaces rather than follows a symbolic link at a file's place. It reads the owner of a directory only to choose which account writes.

**Adopted**; see Decision.

## Decision

Adopt a system installation that checks no owner or write permission of what it installs or where, in the install script and in `peers-broker install` and `peers-relay install` run as root alike, for the Broker service and the relay service. The install script installs the binary owned by root, group 0, mode `0755`, and creates a missing binary directory and its missing parents as root with mode `0755`; `peers-broker install` and `peers-relay install` run as root accept a binary owned by another account or writable by group or others, and the system-level service runs it as root. It keeps resolving symbolic links in the binary's path, so the service definition names the real file, and keeps refusing a binary inside the temporary directory. The install script writes completions and man pages whatever the owner and the group or other write permission of their directories and of the directories above them; it skips a kind of file when a directory level on its path is a symbolic link, and does not follow a symbolic link at a file's place.

## Consequences

The system installation succeeds in any directory root can write, including the default `/usr/local/bin` on a Mac where an ordinary account owns it, and installs every completion and man page when `/usr/local/share` is writable by the `admin` group.

**Costs accepted:**

- An account that can write the binary's directory or a directory above it can replace the binary, and the next start of the system Broker runs that code as root, and the next start of the system-level relay runs it as the relay account; so can a file it swaps in while `peers update` runs as root, since the update stages and runs the new binary in that directory. On a typical Mac those accounts are administrators who can already use `sudo`, but replacing the binary needs no password, so code running as such an account reaches root without one.
- A binary owned by another account or writable by group or others is accepted by `peers-broker install` or `peers-relay install` run as root and run by the system Broker as root and by the system-level relay as the relay account; the account that owns or can write it can change what runs as root or as the relay account.
- A binary that other accounts cannot execute, or a directory on its path that they cannot search, is accepted as well; those accounts then cannot run the command line or the MCP adapter from that path. The install script does not produce this itself, since it installs the binary and creates missing directories with mode `0755`; it arises from an existing `--prefix` directory or a binary placed by hand.
- An account that can write a completion or man-page directory, or a directory above it, can replace those files at any time, and a shell running as root that completes `peers` runs a replaced completion as root; the same account can change the man pages every account reads. By racing the installer, such an account can also make root's write of them land elsewhere. This is the same set of accounts the binary's cost above names.
- When a completion or man-page directory is missing under a share directory another account owns, root creates the missing levels, owned by root with mode `0755`, and uninstalling leaves them in place.
- The installation neither refuses nor warns about such a binary or directory; an administrator who chooses `--prefix`, or whose share directories are writable by a group, learns of the exposure only from the documentation.

## Invalidation Conditions

The system Broker stops running as root, or the default binary or share directory of a supported platform is commonly writable by accounts that cannot already gain root.
