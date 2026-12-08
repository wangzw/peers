# Implement the relay server as an importable engine with points of extension

## Context

The relay is run by the `peers` binary as a service, and its end-to-end tests need a relay they can start, configure and inspect without installing a service or writing the product's files. Tools that exercise the relay's limits need the same. The relay's protocol, admission, limits and forwarding do not read files: everything they need from the host — relay users, limits, a usage store, log output, a dialer tag key, a clock and randomness — can be supplied as values.

The protocol will change within its version and a later version will replace it. A package that other programs import cannot change incompatibly without notice, while an engine that follows the protocol can.

## Options Considered

### Keep the relay logic in the product program

The program that serves `peers service run --relay` holds the protocol, the limits and the forwarding.

**Rejected**: a test or a tool could run a relay only by writing the product's files and installing the service, the program would own protocol logic that has nothing to do with files, and no program outside this module could embed a relay.

### One importable package for everything

The engine, the wire contract and the WebSocket framing live in one package.

**Rejected**: the wire contract is also imported by the Broker's relay client, which needs none of the server, and the WebSocket framing is a self-contained transport; one package would make each importer depend on the rest.

### An engine package, a wire-contract package and a WebSocket package

The engine is the package `pkg/relay`, which holds the protocol server, admission, limits and forwarding and reads no file; the wire contract is its subpackage `pkg/relay/relayproto`, shared by the engine and the Broker's relay client; the WebSocket framing is its subpackage `pkg/relay/relayws`, used by the engine and the tests.

**Adopted** — see Decision.

### Declare the engine's interface stable

Every exported name of the engine is stable from its first release.

**Rejected**: the engine follows a protocol whose version 2 still gains endpoints, fields and refusal reasons, and an exported name may need to change; stability would either freeze the protocol or force a major release for each change.

## Decision

Adopt an importable relay engine, the package `relay` at `pkg/relay` (the module `relayserver`), with its wire contract and WebSocket framing as its subpackages `pkg/relay/relayproto` and `pkg/relay/relayws`, beside the relay address package `pkg/relay/relayaddr`: `relayserver` serves relay protocol version 2 on a `net.Listener` or as an `http.Handler`, and takes its relay users, limits, usage store, event sink, dialer tag key, clock and randomness through interfaces; `relayproto` holds the protocol's paths, bodies, checks and decoders; `relayws` holds the WebSocket framing of a data connection. The product program in `internal/relay` supplies the files, the deployment modes, the certificate, the status record and the connection log, and binds the engine to them.

`relayproto` follows the protocol's evolution rule: fields, events, endpoints and data-plane protocols are only added within version 2, and a change of meaning takes a new path prefix. `relayserver` and `relayws` are unstable: an incompatible change is allowed in a minor release and listed in `CHANGELOG.md`.

## Consequences

A test starts a relay with an in-memory listener, fixed limits and a recording event sink, without a configuration file, a users file or a service. A tool embeds a relay as an `http.Handler`. The protocol's shape is defined once for the engine and the Broker's client. The engine can change as the protocol changes, and a program that imports it follows a minor release's notes.

**Costs accepted:**

- Two packages of interface types — users, limits, usage, events, clock — stand between the engine and its program, and a change that crosses them reaches both.
- An engine that is unstable forces an importer outside this module to watch release notes for incompatible changes.
- The wire contract package grows with every endpoint and body the protocol gains, and the engine and the client must both be updated when it changes.
