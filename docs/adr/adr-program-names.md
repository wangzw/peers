# One binary with three program names chosen by the invocation name

## Context

The command line serves two kinds of user. A session or person works with a local Broker and its peers, and an administrator installs and controls the Broker service and the relay service. These differ in the level they act on and in the files they touch: service control creates and removes operating-system accounts, writes service definitions, and at the system level runs as root through sudo. Keeping both under one command tree makes the service commands reachable from the client's tree, and a service command then has to say which kind of service it acts on.

The release ships one binary, and an update replaces that binary and restarts the services it runs. A release archive carries one executable and its install script. The service definitions the binary writes start a peers service through a path, and the update rewrites them in the new release's format.

Every command tree offers the same `--version`, shell completion and man pages, generated from the tree it belongs to. The client's `peers broker` and `peers relay` groups get no page of their own: their subcommand pages name `peers(1)` as parent, and the pages of the two service programs, `peers-broker` and `peers-relay`, are in man section 8.

## Options Considered

### Keep one tree and select the service kind with a subcommand or a parameter

Keep every command under `peers`, and separate a service command by a noun such as `service` or by a parameter such as `--relay`.

**Rejected**: an administrator's commands stay in the same tree as the client's, so a command that writes service definitions or system accounts sits beside commands an ordinary session runs; the service kind has to be named on every call; and a parameter that selects a kind reintroduces the level-selection parameter the command line refuses.

### Ship three binaries

Build a separate executable for the client, the Broker service and the relay service.

**Rejected**: an update, an archive and an uninstall would each handle three files instead of one, and the three would have to agree on a version on every release.

### Make the Broker and relay names hard links to the binary

Install `peers-broker` and `peers-relay` as hard links to `peers`.

**Rejected**: the update replaces the binary by renaming a new file over its path, which leaves hard links pointing at the old inode, and the release extraction refuses a link entry.

### Install wrapper scripts named `peers-broker` and `peers-relay`

Install small scripts that run the binary with a marker argument.

**Rejected**: each wrapper is another file to install, update and remove, and it adds a process between the caller and the binary.

### Install symbolic links and choose the tree by argv[0]

Install `peers-broker` and `peers-relay` as relative symbolic links to the binary beside it, and choose the command tree by the base name of argv[0].

**Adopted**; see Decision.

## Decision

Adopt one binary with three program names. `peers-broker` and `peers-relay` are relative symbolic links to the binary in the binary's own directory, so replacing the binary by rename keeps them valid. The base name of argv[0] chooses the command tree: `peers-broker` and `peers-relay` run the Broker service's and the relay service's administration commands, and any other name, `peers` included, runs the client commands. No old path is kept as an alias or given a pointer message; an old path fails as an unknown command. The links are created beside the binary wherever it is installed, so at the system level the link sits in the directory that holds the binary: whoever can replace the link can replace the binary. The commands each program name carries are in [design-broker](../../design/modules/design-broker.md).

## Consequences

A release ships one executable, an update replaces one file and one version covers the client and both services. The program name becomes part of the interface: install and update create the links, uninstall removes only links that resolve to the binary, and every service definition and self-exec starts the binary through a link with the program name as argv[0]. A binary copied without its links runs the client tree.

**Costs accepted:**

- Every creator of the links applies the same rule: create an absent name, leave a link whose target text equals the binary's base name, replace any other symbolic link, fail for any other file, and refuse a client whose base name is `peers-broker` or `peers-relay`.
- A caller that starts the binary by a path without its program-name link runs the client tree, so a service definition and a self-exec must name the link and set argv[0].
- The pages of `peers-broker` and `peers-relay`, every subcommand included, are in man section 8 and the client's pages in section 1, so a client page and a program page that share a command path, such as the client's `peers relay remove` and the relay's `peers-relay remove`, are different files; the generator fails on a duplicate page name within a section and never drops a page to resolve one.
- Three shell completions are installed and removed for each supported shell.
- Removing or renaming a command path or a program name is a breaking change.

## Invalidation Conditions

The platform stops honoring the base name of argv[0] for symbolic links, or the release stops shipping one executable that installs the links beside itself.
