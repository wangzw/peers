# Update in the process that runs `peers update`, from this project's GitHub releases

## Context

peers discovers and installs new versions of itself: a running Broker or relay checks for a newer official release and shows a hint, and the user installs it with `peers update` in a terminal after confirming (`REQ-update-001` to `REQ-update-004`). Installing a new version replaces a binary that [peers services](../glossary.md) of two kinds run, and at the system level they run it as root. The binary that performs an update downloads and runs new code; for a system installation this is the most privileged external input in the system.

The project publishes on GitHub. A release carries per-platform `tar.gz` archives and a `checksums.txt`, and no signature. Versions are compared only between official releases; prereleases, drafts and non-release builds do not take part.

An update must be decided by a person, must not silently replace a running process, and must leave the services of a level on one version: the restarted services all run the new version, or the old binary and definitions are back and the services that were running run the old version (`REQ-update-011`, `REQ-update-035`, `REQ-update-036`). The command can report that outcome only if it is still running when the restarted services come up.

## Options Considered

### Silent install

A running service downloads, verifies and replaces the binary when it finds a new version, with no user involved.

**Rejected**: installation must be confirmed (`REQ-update-004`), and a compromised download source would reach every host with no person in the loop.

### Show the version only

The hint and the command show the new version, and the user installs it by hand.

**Rejected**: the command must download, verify and replace the binary itself (`REQ-update-004`).

### A running service performs the update for its caller

The terminal command or a session's tool asks a running Broker over the local interface to download and replace its own binary and to exit for the service manager to restart it; write permission on the Broker's configuration file is enough to ask.

**Rejected**: it gives an account that is not root, such as a member of the admin group, a path to replace a binary that root runs, and it keeps code that downloads and installs releases inside a long-running root process that every permitted account can call. The service that replaces its own binary exits before it can see whether its successor starts, so nothing remains to roll back when the new version fails to come up. A Broker cannot restart the relay service, which runs independently of it, so the services of a level could not move together.

### Start an update from a session

A tool lets the model start the update, with Claude Code's confirmation of the tool call as the human decision.

**Rejected**: a session runs as an ordinary account, so it could update a system installation only through a running service, the option rejected above; and adding the tool to the auto-approve list removes the only human confirmation before code is installed. A session receives the hint and the command to run (`REQ-update-003`).

### Update every level of the host in one run

Root updates the system level and every account's user level, restarting all services that run the binary.

**Rejected**: a user-level service belongs to its account, and its configuration, environment and timing of restarts are that account's decision; a service of another level that runs the same file keeps its old code until it restarts and reports the version it runs (`REQ-update-019`, `REQ-update-031`).

### Distribute and upgrade through a system package manager

Homebrew, apt or another package manager installs and upgrades peers.

**Not adopted**: it requires packaging and a release process per package manager, which the present scope does not need. It is compatible with the adopted option and can be added beside it.

### Release signing and verification

Releases are signed with a project key and the updater verifies the signature before installing.

**Not adopted**: it requires keeping and publishing a signing key, and releases are not signed. It is compatible with the adopted option and can be added to it without replacing it.

### The process that runs `peers update` updates one level from this project's GitHub releases

The command, run by the account whose level it updates, or by root for the system level, downloads, verifies and replaces the binary itself, lets the new binary rewrite the definitions, restarts the services of that level that were running, waits for them to report the new version, and rolls everything back on any later failure.

**Adopted**; see Decision.

## Decision

Adopt updating in the process that runs `peers update`. It acts on one level, the level of the account that runs it ([ADR-level-from-account](adr-level-from-account.md)): a system installation is updated only as root, and an account that is not root updates only binaries it can write. It refuses, before any download, an identity that does not own the level. No running service performs any part of an update, the local interface has no call that starts one, and no tool starts one.

The only source is the official GitHub releases of the hard-coded repository `wangzw/peers`, over HTTPS. The latest version comes from `GET /repos/wangzw/peers/releases/latest` of the GitHub REST API ([REF-github-rest-api](../references.md)), which returns no prerelease or draft; after the user confirms, the command fetches that tag through `GET /repos/wangzw/peers/releases/tags/<tag>`, so a newer release published in between does not change what is installed. The archive must be named exactly `peers_<version>_<GOOS>_<GOARCH>.tar.gz`. It is compared by SHA-256 with its line in `checksums.txt`; both downloads have size limits written as named constants; extraction takes only the regular file `peers` and refuses path traversal and symbolic links; the extracted binary must print exactly `peers <version>` for `--version` before it replaces the target, through a temporary file in the target's directory that keeps the original's mode and owner and is synced and renamed.

The command keeps the old binary under a hard link and the old service definitions in memory until every service it restarted reports the new version within 60 seconds. Any failure after the replacement restores both and brings the services that were running back on the old version; a failed restore is reported with the actual state and not retried.

## Consequences

An update relies only on this project's release channel and the user's identity on the host; no service needs code that installs releases, and no account gains through peers a way to change a binary it could not write itself. The command that replaced the binary is still running when the services come up, so it can roll back and report a failure honestly.

**Costs accepted:**

- When GitHub, the project's account or its release pipeline is compromised, SHA-256 adds no trust independent of them; the trust equals a manual download. The release job pins its actions to commits and uses no cache to narrow this path.
- A member of the admin group cannot update a system installation; root, through `sudo`, has to.
- Every running service of the level restarts during an update, and a failure rolls back also the services that came up on the new version. Restarting the relay service drops every relay registration and relayed connection on it.
- An update must be run on the host, in a terminal, by the account that owns the level or by root. The download uses the proxy settings of that process's environment, which `sudo` resets unless they are kept.
- A service of the other level that runs the replaced file keeps its old code until its own account or root restarts it.
- Only one archive naming is recognized; renaming release artifacts would stop earlier releases from installing later ones. An oversized archive is refused even when otherwise legitimate.
- Open sessions keep their MCP server process, and so the old code, until they are reopened.
- Non-release builds such as `dev` and `e2e` neither check nor update.

## Invalidation Conditions

Releases start carrying a signature, which the command then verifies before installing. Releases move off GitHub Releases or change their artifact naming. A requirement appears to update a host without a person in a terminal, such as unattended fleets, which this decision does not serve.
