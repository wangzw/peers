# Offer the SDK in Python and TypeScript as native packages over the local interface, released with peers

## Context

Programs that want their agents to take part in peers are written in Python and TypeScript as well as Go. The [SDK](../glossary.md) exists in Go at `pkg/peers` ([ADR-agent-sdk-under-pkg](adr-agent-sdk-under-pkg.md)); it holds the adapter runtime whose guarantees must stay identical for every adapter: exactly one report per delivery, an agent's topics kept across registrations, restored by the SDK after every registration of an agent that reports no session and by the Broker for a [session-bound agent](../glossary.md), re-registration with backoff, the Broker selection and its texts. The [local interface](../glossary.md) is gRPC over a Unix socket, defined by one proto file whose proto package the method paths carry. It evolves additively within a local interface version, together with the Broker, the texts the SDK shows and the rules it follows.

A program's handler and store are called by the runtime, so whatever runs the runtime must call back into the program's own language and event loop. Python programs run on asyncio or threads; Node.js programs on one event loop.

## Options Considered

### Wrap the Go SDK through a foreign function interface

The Go SDK is built as a C shared library and wrapped with a Python and a Node.js binding.

**Rejected**: the Go runtime runs inside the program's process with its own threads and signal handling, which breaks a Python process that forks and conflicts with Node's ownership of the process; every handler and store call crosses from Go threads into the program's event loop; and every Python and Node release on every platform needs a shared library built for it.

### Wrap the `peers` command line

The Python and TypeScript packages run `peers` as a child process and exchange JSON with it.

**Rejected**: no command holds a registration and hands deliveries to a caller for an answer, so the command line would gain a second long-lived protocol beside the local interface to keep stable; and the program's host would need a `peers` binary of the matching version on its search path.

### Generated clients only

The packages carry only the messages and clients generated from the proto, and each program implements the runtime.

**Rejected**: every program reimplements the runtime, which the Go SDK exists to prevent.

### Native packages in separate repositories

Each language's SDK is implemented natively and lives in its own repository with its own versions and releases.

**Rejected**: the local interface, the texts and the SDK rules change in the same commit as the Broker; separate repositories would release SDKs that no Broker of the same version was tested with, and a change to the contract would span several repositories.

### Native packages in this repository, released with peers

Each language's SDK is implemented natively over the local interface, its messages and client generated from the proto file itself, in this repository, and published with every release under the release's version.

**Adopted** — see Decision.

## Decision

Adopt native SDKs for Python and for TypeScript on Node.js, at `sdk/python` and `sdk/typescript`, each implementing the SDK contract over messages and a gRPC client generated from `pkg/peers/localpb/local.proto` with its proto package unchanged, for Linux and macOS. Each release of peers publishes them to the Python Package Index and the npm registry under the release's version.

## Consequences

A Python or Node.js program installs one package and needs neither a Go toolchain nor the `peers` command; its handler and store run on its own event loop. A release ships a Broker and SDKs built and tested from the same commit.

**Costs accepted:**

- The runtime exists once per language, and the implementations can drift; one conformance suite holds them together ([ADR-sdk-conformance-suite](adr-sdk-conformance-suite.md)), and a change to the contract changes every implementation.
- The repository, its checks and its CI carry Python and Node.js toolchains, their lock files and their generated code beside Go's.
- Every release publishes the SDK packages, whose versions cannot be withdrawn and reused, including releases that change no SDK.
- Reaching the Broker from each language is that language's own problem; on Node.js it brings native code into the package ([ADR-sdk-account-check-on-own-socket](adr-sdk-account-check-on-own-socket.md)).
