# Offer a Go SDK by moving the local interface's contract, client and adapter runtime under pkg/

## Context

A program outside this module cannot import a package under `internal/`, so no such program can become an [adapter](../glossary.md) through the code the system already has. The adapter runtime holds guarantees that are easy to get wrong and must stay identical for every adapter: exactly one report per delivery, an agent's topics kept across registrations, restored by the SDK after every registration of an agent that reports no session and by the Broker for a [session-bound agent](../glossary.md), at most 64 unreported deliveries per registration, and re-registration with backoff. Agents are registrations an adapter holds on the [local interface](../glossary.md) ([ADR-agents-as-adapter-registrations](adr-agents-as-adapter-registrations.md)).

The local interface's gRPC method paths carry the proto package: `/internal.broker.localpb.Local/Hello`. The protobuf registry rejects two copies of the same full names in one binary, so the proto cannot be split or duplicated.

The relay engine was made importable by moving it under `pkg/` and marking it unstable ([ADR-relay-importable-engine](adr-relay-importable-engine.md)).

## Options Considered

### Keep everything under internal and write a fresh SDK

The existing runtime stays internal and a new SDK, with its own runtime, sits beside it.

**Rejected**: two implementations of the same subtle runtime fork the protocol logic, and the two drift apart on delivery reports, topic restoration and backoff.

### Move with a new proto package

The local interface's proto moves under `pkg/` under a new proto package name.

**Rejected**: every method path changes, so every Broker and client of the 0.x line fails to interoperate, `Hello` included.

### Move keeping the proto package

The proto, the client, the envelope rules and the adapter runtime move under `pkg/`, and the proto keeps its package name.

**Adopted** — see Decision.

### Move and declare the API stable

The moved packages are stable from their first release.

**Rejected**: the runtime and the local interface still evolve, an exported name may need to change, and stability would force a major release for each change, as the relay engine's record sets out.

## Decision

Adopt a Go SDK at `pkg/peers` (the module `sdk`). The local interface's proto and client, the envelope rules and the scriptable fake Local server move under `pkg/peers`; the proto keeps its Go package name and its proto package, so the method paths stay the same and generated clients and servers of the 0.x line keep interoperating. The adapter runtime becomes the SDK package `peers` at `pkg/peers`, with typed operations and errors over the same registration stream. `internal/adapter` keeps the default-topic rules. The Broker and every internal user import the public packages, since `internal/` may import `pkg/` and `pkg/` imports nothing under `internal/`.

The SDK, its client, envelope and `peerstest` are unstable: an incompatible change is allowed in a minor release and listed in the changelog. The proto package evolves additively within local interface version 1.

## Consequences

A program outside this module imports `pkg/peers` and reaches the Broker through the same code every adapter in the module uses, with the same wire bytes. One runtime serves the MCP adapter, the command-line client, the test adapter and third-party programs.

**Costs accepted:**

- The proto package name no longer matches its directory; the method paths carry it, and a reader meets the mismatch once.
- Packages under `internal/` import packages under `pkg/`, so the graph gains arrows from the Broker and the adapters to the SDK's packages.
- The SDK's exported API changes incompatibly from time to time until a later release declares it stable, and importers outside the module must read release notes.
- `peerstest` is public, so programs outside the module can build tests on it, and its shape is a promise of its own.
