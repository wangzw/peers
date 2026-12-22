# Let a relay entry name the environment variable that holds its key

## Context

A [relay API key](../glossary.md) is a bearer secret: whoever holds it uses the relay as its [relay user](../glossary.md) ([ADR-relay-bearer-key-and-tokens](adr-relay-bearer-key-and-tokens.md)). A [relay entry](../glossary.md) is kept in the [relay entries file](../glossary.md) `relays.yaml` ([ADR-relay-entries-file](adr-relay-entries-file.md)), and an entry that holds the key makes the file a secret.

An [embedded Broker](../glossary.md) takes its relay entries from the `--relay` options of its session's MCP server configuration, and the key of each from an environment variable of the MCP server process, because a command line is readable by every account on the host. With a [persistence directory](../glossary.md) it stores its entries there, so that a later session without `--relay` options has them. A persistence directory that a CI session uses is kept in a repository and checked out for every run, and a key stored in it is in the repository's history for everyone who can read the repository. A CI service gives a job its secrets as environment variables from a secret store, and a service manager can give a system or user Broker's process environment variables from a drop-in definition.

The requirement that a relay API key's value is never written into a data directory binds the persistence directory, which a repository carries. A system or user Broker's `relays.yaml` lies beside its configuration file with that file's owner and mode, and may hold the key; at the user level that file is in `~/.peers`, which is also the user Broker's data directory.

A persistence directory also serves the terminal commands given `--dir`, which print its broker card with the relay addresses its entries register at, with no Broker running and no key at hand.

## Options Considered

### Store the key in the entry

An embedded Broker writes the key it read from the environment into its persistence directory's `relays.yaml`, as system and user Brokers store theirs.

**Rejected**: a directory committed to a repository then carries the key, and every reader of the repository, and every copy of its history, can use the relay as that user.

### Store no relay entry in a persistence directory

A persistence directory holds no relay entry, and every session gives all of them with `--relay` options.

**Rejected**: the directory alone no longer says at which relays its Broker registers, so its card cannot list its relay addresses when no session runs, and every MCP server configuration has to repeat the entries.

### Use a variable derived from the entry name when the entry holds no key

An entry without `api_key` takes its key from `PEERS_RELAY_API_KEY_<NAME>`, derived from the entry name.

**Rejected**: the file does not say where a key comes from, so an entry whose key was forgotten and an entry whose key is external look the same; renaming an entry silently changes the variable it reads, and a secret that a CI service exposes under another name cannot be used.

### Name a key file in the entry

An entry names a file that holds the key, read at start.

**Not adopted**: the secrets a CI service and a service manager give a process arrive as environment variables, and a key file beside a checkout is one more path that can be committed by mistake. Nothing in this context needs a file; a file reference can be added beside the variable without displacing it.

### Name the variable in the entry

An entry holds either `api_key` or `api_key_env`, the name of an environment variable of the Broker's process that holds the key. A persistence directory accepts only `api_key_env`.

**Adopted** — see Decision.

### For a persistence directory an earlier release wrote with a stored key: read it and warn

An embedded Broker keeps using a stored `api_key` in a persistence directory and writes a warning naming the entry.

**Rejected**: a directory that works with its key stored gives its user no reason to remove the key, so a repository that already carries one keeps carrying it, and the rule that a persistence directory holds no key would hold only for new directories.

### For a persistence directory an earlier release wrote with a stored key: rewrite it at start

An embedded Broker started on such a directory replaces `api_key` with `api_key_env` naming `PEERS_RELAY_API_KEY_<NAME>`.

**Rejected**: it is a migration, which no level performs; the Broker would choose a variable name the CI service may not provide, and the key would stay in the repository's history while the file looked clean.

### For a persistence directory an earlier release wrote with a stored key: refuse to start, repairable from the terminal

An embedded Broker refuses to start, naming the entry and the command that replaces the key with a variable name; that command, given the directory, accepts the directory as it is.

**Adopted** — see Decision.

## Decision

Adopt `api_key_env` in a relay entry at every level, exclusive with `api_key`: the Broker reads the key from the named variable of its own process, and an unset, empty or malformed variable is an error naming the entry and the variable, never the value (`REQ-broker-config-170`, `REQ-broker-config-171`). An embedded Broker removes each variable it reads from its process environment; a system or user Broker reads the variable at start and at each reload of `relays.yaml` and leaves it in its environment.

A persistence directory, being what a repository carries, uses only this form: an embedded Broker started with `--relay` options stores each entry with `api_key_env` naming its `PEERS_RELAY_API_KEY_<NAME>` variable, and the commands given `--dir` write only `api_key_env` (`REQ-embedded-broker-031`, `REQ-embedded-broker-041`). An embedded Broker refuses to start on a directory whose `relays.yaml` stores `api_key`, naming the entry and `peers relay change <name> --key-env <variable> --dir <P>`, which, like `peers relay remove --dir`, accepts that directory (`REQ-embedded-broker-032`). While such an entry remains, those two edits of it are the only `--dir` edits of that file accepted, so no other edit writes the file again with a stored key in it.

## Consequences

A persistence directory holds no secret beyond its identity key and can be committed to a private repository, and a CI job gives the key from its secret store. A system or user Broker can take its key from a service manager instead of a readable file.

**Costs accepted:**

- An embedded Broker whose variable is missing does not start: its session's MCP server keeps running and every tool call that needs the Broker returns the error. A system or user Broker whose variable is missing does not start, or on reloading `relays.yaml` does not adopt the change. The key is no longer in the place the entry is.
- An existing persistence directory whose `relays.yaml` stores a key stops working, and accepts no other relay entry edit, until its user runs the named `--dir` command for each entry that stores one; nothing rewrites the file on its own, and a key already committed stays in the repository's history, where its owner has to rotate it.
- A system or user Broker's variable stays in its process environment for the life of the process, readable by its own account and by root, and is set in the service definition, which `peers-broker install` does not write.
- Removing a variable from an embedded Broker's environment keeps it from the processes the MCP server starts, not from the account's other processes or root, which can read the environment the process started with.
- An entry has two forms, and the relay entry commands, `get_config` and `peers relay list` show which one an entry uses.

## Invalidation Conditions

The decision rests on the secrets of CI jobs and services arriving as environment variables. When a secret store in use delivers a relay API key only as a mounted file, a file reference in the entry is needed beside `api_key_env`.
