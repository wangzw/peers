# Hold every SDK to one conformance suite run against a running Broker

## Context

The SDK contract is implemented in Go, Python and TypeScript ([ADR-native-sdks-over-local-interface](adr-native-sdks-over-local-interface.md)). Its rules are easy to get subtly wrong and differ in ways only a program notices: which texts an error carries, when an agent counts as refused, which store calls happen and in what order, how a late handler is reported. The requirements check texts by substring and outcomes by kind, the same for every language.

The Broker's release build reads no environment variable for its paths, and the SDK's selection reads none either, so a test that wants an SDK to select a Broker by its own rules must run that Broker at the paths a host uses. The Go SDK's end-to-end probe relies on test-only hooks built into the Go SDK, which a package published for Python or Node.js must not carry.

## Options Considered

### Unit tests per language against a fake server in that language

Each SDK is tested only by its own unit tests, against a fake Local server written for those tests.

**Rejected**: each fake encodes its author's reading of the Broker, so two SDKs can pass their own tests and still differ from each other and from the Broker.

### A shared fake Local server

The Go test package `peerstest` runs as a process every language's tests talk to.

**Rejected**: a fake still is not the Broker, so it adds a reading of the Broker rather than removing one, which is the problem the Context states. Per-language fakes already cover the behaviour a real Broker cannot produce.

### Scenarios written in each language

Each SDK has its own end-to-end tests against a real Broker, in its own test framework.

**Rejected**: the scenarios are written three times and drift like the implementations they test.

### One scenario set driving every SDK against a running Broker

The scenarios are written once in Go and drive, for each language, a small program built on that language's SDK over a line protocol, against a Broker built as released, at the paths a host uses, and with the SDK installed as a program installs it.

**Adopted** — see Decision.

## Decision

Adopt one conformance suite, `test/conformance`, whose scenarios are written once and run against a running Broker with a driver per language, a per-language program that speaks the line protocol, the Go SDK included. Expectations are stated against the contract. Behaviour a running Broker cannot produce or a program cannot observe stays in each SDK's unit tests.

## Consequences

A difference between languages, or between an SDK and the Broker, is a failing scenario that names the language. A new language joins by writing a driver, and every scenario runs for it.

**Costs accepted:**

- Running the suite needs a container runtime on Linux, and an image with Python, Node.js, a C compiler and every SDK's development dependencies; a run takes minutes.
- Each language carries a driver that follows the protocol, and a protocol change touches every driver.
- The timing of backoff and deferral, the per-connection account check, the details of delivery reports, which only the Broker's debug log shows, and answers no released Broker gives are checked only by each language's own unit tests.
- macOS runs only the scenarios that do not depend on the Broker selection, against a test build of the Broker.
