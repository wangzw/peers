# Architecture Decision Records

This directory records the architecture decisions in force in peers whose reasoning must not be lost. A decision earns a record when, without it, later development would meet more than one plausible reading of the design, would take the choice for an oversight and undo it, or would lose a reason that neither the design documents nor the code shows. Each record states the constraints that forced the decision, the options considered, the option adopted and the price accepted for it.

## Project naming

| Decision |
|---|
| [Rename the project to peers](adr-rename-peers.md) |

## Topology and participants

| Decision |
|---|
| [Use direct links between Brokers only](adr-direct-links-only.md) |
| [Deploy a Broker as a system service, a user service or inside one session](adr-broker-deployment-modes.md) |
| [Take the level and the Broker a command acts on from the account that runs it](adr-level-from-account.md) |
| [Install system files without an ownership check](adr-system-install-without-ownership-check.md) |
| [Derive the default alias from the hostname and account](adr-default-alias-host-and-account.md) |
| [Locate agents by Broker fingerprint and show them by Broker alias](adr-two-agent-addresses.md) |
| [Listen by default and keep the address on conflict](adr-listen-by-default.md) |
| [Do not exit on a partial startup failure after the account lock](adr-degraded-run.md) |
| [Own each name by the account that registered it first](adr-name-ownership-by-account.md) |

## Agents and adapters

| Decision |
|---|
| [Make an agent a registration held by an adapter, and deliver through that adapter](adr-agents-as-adapter-registrations.md) |
| [Register a session as an agent through its MCP adapter, which reads the session's own record](adr-register-through-mcp-server-process.md) |
| [Keep a Claude Code session's name and topics in Broker memory by process and session id, and copy them to a new key](adr-session-value-copied-to-new-key.md) |
| [Register an agent on the first tool call that carries its identity](adr-register-on-first-tool-call.md) |
| [Derive an agent's identity from the account and a stable identifier string, in one hash with Claude Code's](adr-agent-identity-from-stable-identifier.md) |
| [Offer a Go SDK by moving the local interface's contract, client and adapter runtime under pkg/](adr-agent-sdk-under-pkg.md) |
| [Leave an SDK agent's persistence to the program through a store interface](adr-sdk-persistence-by-program.md) |
| [Offer the SDK in Python and TypeScript as native packages over the local interface, released with peers](adr-native-sdks-over-local-interface.md) |
| [Hold every SDK to one conformance suite run against a running Broker](adr-sdk-conformance-suite.md) |
| [Check the answering account on a socket the SDK opens itself before the gRPC client uses it](adr-sdk-account-check-on-own-socket.md) |

## Message delivery

| Decision |
|---|
| [Brokers deliver synchronously without buffering or resending](adr-synchronous-delivery.md) |
| [Hold each peer as connected, reconnecting or unreachable](adr-peer-reachability-grace.md) |
| [Count a message as sent once the target's adapter accepts it](adr-inbox-write-is-success.md) |
| [Write into a Claude Code session from its own MCP adapter, with the child token when present](adr-inbox-write-by-mcp-adapter.md) |
| [Deliver into a Codex session through the app-server control socket](adr-codex-delivery-through-control-socket.md) |
| [Deliver into an opencode session through the background service's synthetic route](adr-opencode-delivery-through-synthetic-route.md) |
| [Do not rate-limit or detect message loops in the Broker](adr-no-broker-rate-limiting.md) |
| [Reuse A2A's Message structure, with its text, file and data parts, as the link message body](adr-a2a-message-body.md) |
| [Refuse peer delivery while the Broker is offline](adr-offline-refuses-peer-delivery.md) |
| [Start conversations through Claude Code's built-in send tool when its session list shows the agent](adr-built-in-send-for-listed-sessions.md) |

## File transfer

| Decision |
|---|
| [Read and write transferred files in the adapters, never in the Broker](adr-file-content-in-adapters.md) |
| [Carry large files on a separate connection the Brokers forward](adr-file-channel-forwarded-by-brokers.md) |
| [Seal file-transfer records end to end in the adapters with a key agreed by X25519](adr-file-records-sealed-by-adapters.md) |
| [Copy same-uid files directly between adapters of one Broker](adr-file-local-direct-copy.md) |
| [Transfer sealed records directly between adapters of one Broker through a Broker-brokered Unix socketpair](adr-file-local-direct-transport.md) |

## Trust and links

| Decision |
|---|
| [Establish trust between self-signed certificates with a pairing key](adr-pairing-key-trust.md) |
| [Take the pre-provisioned static key from the configuration file](adr-static-pairing-key.md) |
| [Make two Brokers peers without a pairing key by exchanging signed broker cards](adr-pre-pairing-by-card-exchange.md) |
| [Carry links over a gRPC bidirectional stream](adr-grpc-stream-links.md) |
| [Default the advertised address to the default route's interface address](adr-advertised-address.md) |
| [Fail a pairing whose endpoint matches no held card for a globally unique address](adr-card-mismatch-fails-pairing.md) |
| [Let the side that initiates pairing re-establish the link](adr-initiator-redials.md) |
| [Bound the dialer's redialing and let either side dial at startup](adr-bounded-redial-startup-dial.md) |
| [Keep a peer that declares itself ephemeral only in memory](adr-ephemeral-peer.md) |
| [Limit unauthenticated connections by source](adr-unauthenticated-connection-limits.md) |
| [Limit authenticated peers by source](adr-peer-resource-limits.md) |

## Relay

| Decision |
|---|
| [Connect unreachable Brokers through an untrusted relay that splices bytes](adr-connection-layer-relay.md) |
| [Give the relay an HTTP control plane with a registration event stream and a negotiated data plane](adr-relay-http-control-plane.md) |
| [Authenticate Brokers by a bearer relay API key and data connections by one-time relay tokens](adr-relay-bearer-key-and-tokens.md) |
| [Admit unauthenticated connections by eviction and bound authenticated ones per relay user](adr-relay-admission-by-eviction.md) |
| [Bound relayed connections and bandwidth per relay user and relay-wide, and charge bytes to the sender](adr-relay-limits-and-metering.md) |
| [Implement the relay server as an importable engine with points of extension](adr-relay-importable-engine.md) |
| [Verify a relay's certificate as an HTTPS client does, with an explicit per-relay control for a self-signed certificate](adr-relay-tls-at-gateway.md) |
| [Administer relay users and keys through a file on the relay host](adr-relay-users-file.md) |
| [Store a relay API key as a plain SHA-256 hash of a 256-bit random key](adr-relay-api-key-plain-hash.md) |
| [Run a system-level relay as a dedicated unprivileged account](adr-relay-unprivileged-account.md) |

## Visibility

| Decision |
|---|
| [Scope agent visibility by topic](adr-topic-scoped-visibility.md) |
| [Derive the default topic from the project declaration or the repository address](adr-default-topic-from-repository.md) |
| [Compare shared topics by a salted digest](adr-salted-topic-digest.md) |

## Discovery

| Decision |
|---|
| [Keep Brokers private by default](adr-brokers-private-by-default.md) |
| [Propagate public information as signed records through hop-by-hop reconciliation](adr-signed-directory-reconciliation.md) |

## Configuration

| Decision |
|---|
| [Read and write Broker configuration through tools and leave confirmation to Claude Code](adr-config-through-tools.md) |
| [Gate management operations on the caller's permission on the configuration file](adr-management-by-config-file-permission.md) |
| [Delegate system Broker administration to a group](adr-admin-group.md) |
| [Keep relay entries in their own file](adr-relay-entries-file.md) |
| [Keep configuration and data apart from state, in a state subdirectory of the data directory](adr-data-and-state-directories.md) |
| [Let a relay entry name the environment variable that holds its key](adr-relay-key-by-variable.md) |
| [Bound the audit log and the macOS run logs by rotating them in the process that writes them](adr-rotate-logs-in-writing-process.md) |

## Updates

| Decision |
|---|
| [Update in the process that runs `peers update`, from this project's GitHub releases](adr-self-update.md) |
| [Keep a post-update contract between the old and new binaries](adr-post-update-contract.md) |
| [Load a rewritten launchd definition only by restarting the service](adr-launchd-definition-loaded-on-restart.md) |

## Command line

| Decision |
|---|
| [Build the command line on cobra and group commands by noun and verb](adr-cli-framework.md) |
| [A terminal command's `--json` output is one versioned document per run](adr-terminal-json-output.md) |
| [One binary with three program names chosen by the invocation name](adr-program-names.md) |

## External dependencies

| Decision |
|---|
| [Read accounts and groups from the system account database](adr-account-database-source.md) |
| [Reuse claude-code-socket-transport to write the inbox socket](adr-reuse-socket-transport-library.md) |

## Website and releases

| Decision |
|---|
| [Index only the website's latest release at the root](adr-versioned-website-indexing.md) |
| [Check the reference pages against the code with package tests](adr-reference-pages-checked-by-tests.md) |
| [Build every published release of the website from its own tag](adr-versioned-website-build.md) |

## Testing

| Decision |
|---|
| [Tests change no network configuration, capture no packets, assume neither sudo nor their account, and use root only where a requirement says so](adr-tests-change-no-host-state.md) |
| [Inject test faults through the product's dialer](adr-e2e-faults-through-dial-proxy.md) |
| [Keep slow, covered end-to-end tests out of the gate in a full tier](adr-full-tier-end-to-end-tests.md) |

## Scripts and checks

| Decision |
|---|
| [A recursive deletion names only fixed literal absolute paths](adr-recursive-deletion-names-fixed-paths.md) |
| [Run the merge train's gate as CI on a pull request per segment](adr-merge-train-gate-on-pull-request-ci.md) |

## Superseded

| Decision |
|---|
| [Carry each relayed connection on its own pair of connections to the relay](adr-relay-one-connection-per-leg.md) |
