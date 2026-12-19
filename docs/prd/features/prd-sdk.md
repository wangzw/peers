# SDK

## Problem Statement

A program other than a supported agent program, such as Claude Code, Codex or opencode, and the [command-line client](../../glossary.md) has no supported way to become an [adapter](../../glossary.md). A tool that wants its own agents to take part in peers, an [IM adapter](../../glossary.md) for example, can reach the [Broker](../../glossary.md) only by reimplementing the [local interface](../../glossary.md) and the adapter's runtime: registration, re-registration, delivery reports and topic restoration. Such tools are written in Go, in Python and in TypeScript. The [SDK](../../glossary.md) is the supported way for such a program to take part, in each of these languages.

## Scope

This document covers what a program outside this repository, written in Go, in Python or in TypeScript on Node.js, can do through the SDK of its language: select the Broker of its account, register agents, send and receive their messages, join and leave topics, list agents and topics, report status and name, and keep the state it chooses to persist. `REQ-sdk-001` to `REQ-sdk-014` state what the Go SDK must do; `REQ-sdk-015` and `REQ-sdk-016` require the same of the Python and the TypeScript SDK. The general model of agents, adapters and delivery is in [Agent messaging](prd-agent-messaging.md); topics are in [Topic](prd-topics.md); sending and receiving files through the SDKs is in [File transfer](prd-file-transfer.md).

### Out of Scope

- An embedded Broker run by the program.
- Configuration, pairing, relay and other Broker administration.
- A storage format or a default storage. Persistence is the program's.
- Languages other than Go, Python and TypeScript, and JavaScript runtimes other than Node.js.
- Hosts other than Linux and macOS for the Python and TypeScript SDKs.
- Broadcast by a Broker.
- A stable API promise.

## Actors

| Actor | Authority |
|---|---|
| program | Runs under an operating-system account on a host that runs a Broker, written in Go, Python or TypeScript; registers agents and sends and receives on their behalf, with every agent's authority. |
| agent | A registration the program holds: joins and leaves topics, sends, receives, lists agents and topics, reports its status and name. |
| Broker | Serves the local interface; derives each agent's identity from the caller's account, decides visibility and each send's result, and enforces the agent limits and permissions every agent has. |

## Functional Requirements

### REQ-sdk-001

A Go program outside this module MUST be able to register agents, send and receive their messages, join and leave topics, and list agents and topics through the SDK alone, importing no other part of the system.

- **Acceptance**: A program whose only imports of this module are the SDK's packages exchanges messages with a Claude Code session's agent and with another such program.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms` and `TestSDKAndClaudeAgent`; `test/conformance/interop_test.go` `TestConformanceInterop`

### REQ-sdk-002

The SDK MUST select this account's Broker by the rules the terminal commands use (`REQ-broker-config-038`), and when none is available MUST return an error saying so and how to start one.

- **Acceptance**: With no Broker running, the error says no Broker is available for this account and names `peers-broker install`.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`; `test/conformance/selection_test.go` `TestConformanceSelection`

### REQ-sdk-003

An agent MUST be registered under the program's name and stable identifier string, its disambiguator derived from the account and that string, and a registration MUST NOT take a parameter that names an account; a non-compliant name MUST be refused before anything is sent.

- **Acceptance**: Two runs with the same stable identifier string get the same unique address and a different string a different one; a non-compliant name fails with no registration on the Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/local_checks_test.go` `TestConformanceLocalChecks`

### REQ-sdk-004

The program MUST be able to report and change its agent's status and name.

- **Acceptance**: Another agent's listing shows the reported status, and after a rename the new name with the former one.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/messaging_test.go` `TestConformanceMessaging`

### REQ-sdk-005

A send to an agent address MUST give the results any agent gets (`REQ-agent-messaging-065`, `REQ-agent-messaging-066`, `REQ-agent-messaging-089`) as distinguishable errors, and a send that ends without the Broker's answer MUST report delivery unknown.

- **Acceptance**: Success, not found, not visible and delivery unknown are each told apart by the program.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/messaging_test.go` `TestConformanceMessaging`

### REQ-sdk-006

A send to a topic MUST make one point-to-point send to each agent visible to the sender in that topic and give one result per recipient.

- **Acceptance**: With two members besides the sender, each receives one copy and the results name both.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/messaging_test.go` `TestConformanceMessaging`

### REQ-sdk-007

Each arriving message MUST reach the program with its sender field, and the program's answer MUST decide the sender's result: accepted gives success, not accepted gives not sent, and no answer within the time limit gives delivery unknown.

- **Acceptance**: Three programs giving the three answers give the sender the three results.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/messaging_test.go` `TestConformanceMessaging`

### REQ-sdk-008

Join, JoinIf and Leave MUST require a topic name: a call with an empty name MUST fail locally with code `invalid_argument` and the text `this agent has no default topic; pass a topic name`, without calling the Broker.

- **Acceptance**: An empty name to `Join`, `JoinIf` or `Leave` fails with that code and text, and nothing reaches the Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost` and `pkg/peers/agent_test.go` `TestTopicCallsRefuseEmptyName`; `test/conformance/local_checks_test.go` `TestConformanceLocalChecks`

### REQ-sdk-009

An agent registered without its session (`REQ-sdk-022`) MUST have its joined topics joined again after it registers again within the program's run. An agent registered with its session MUST, after it registers again, be in the topics of its [session key](../../glossary.md). With its session id unchanged, these are the topics it had joined, except as `REQ-topics-022` provides after a Broker restart. With its session id changed while it was not registered, they are the topics of the new session key's own [session entry](../../glossary.md) when the Broker still keeps one; otherwise those of the first of these sources the Broker keeps: the most recently updated session entry with the id of the session the agent reports continuing, or, when it reports none, the most recently updated session entry of another process with the new session id; the session entry, among those of the session keys its process has left, that ended last, which is that of the session key it left while the Broker keeps it; and otherwise no topic, since an SDK program's agent has no default topic (`REQ-topics-033`, `REQ-topics-040`). A reported continued session that no session entry has passes to the same process's source, not to the new session id.

- **Acceptance**: After a Broker restart the agent is in its topics again with no program action. For an agent registered with its session, the conformance suite's driver command that cuts one agent's registration stream, the Broker still running, cuts it, and the agent's next registration reports the change each case gives. In `t1`, its session id changed to `X` while the Broker keeps another process's session entry of `X` in `t2`: it registers again in `t2` and not in `t1`. The same with an `X` the Broker keeps no session entry for: it registers again in `t1`. In `t1`, its session id changed to `X` together with the report that it continues `Y`, while the Broker keeps other processes' session entries of `X` in `t2` and of `Y` in `t3`: it registers again in `t3` and in neither `t1` nor `t2`. The same with a `Y` the Broker keeps no session entry for: it registers again in `t1` and not in `t2`. In `t1` under session id `S`, the agent reports a fresh session id `X` while registered and stays in `t1`, joins `t2`, and its stream is cut with its session id changed back to `S`: it registers again in `t1` and not in `t2`. A unit test of the Broker, with auto-join on: a registration whose session report gives no default topic, as an SDK program's gives none, whose session id changed to one no session entry has, that reports no continued session and brings back no session value, from a process of which the Broker keeps no session entry, is in no topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`; `test/conformance/reconnect_test.go` `TestConformanceReconnect`; `internal/broker/registeragent_test.go` `TestSessionDefaultTopicsAutoJoin`

### REQ-sdk-010

Agent and topic listings MUST have the content any agent gets.

- **Acceptance**: As `REQ-human-channel-004`.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/messaging_test.go` `TestConformanceMessaging`

### REQ-sdk-011

Closing the agent, or the program's exit, MUST remove the agent.

- **Acceptance**: It disappears from other agents' listings.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`; `test/conformance/messaging_test.go` `TestConformanceMessaging`

### REQ-sdk-012

A local interface version mismatch MUST be reported as the agent's error, and the program MUST keep running.

- **Acceptance**: Against a Broker speaking another version the agent reports the mismatch; a unit test covers it.
- **Status**: Implemented
- **E2E test**: `pkg/peers/agent_test.go` `TestStateVersionMismatchFromHello`; `test/conformance/version_mismatch_test.go` `TestConformanceVersionMismatch`

### REQ-sdk-013

Given no storage, the SDK MUST write no file.

- **Acceptance**: A program given no storage, with its home directory and its working directory in empty directories, leaves both empty after joining, sending and receiving.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`; `test/conformance/store_test.go` `TestConformanceStore`

### REQ-sdk-014

Given storage by the program, the SDK MUST restore the agent's topics from it when the program starts again, save them after each change, and record each message sent and each message accepted. For an agent registered with its session (`REQ-sdk-022`), the Broker gives its topics, and the SDK MUST neither restore nor save them through the storage, which still records each message.

- **Acceptance**: Given storage, after a restart the agent is in its topics with no join, and the storage holds one record per send and per accepted message and none for a message not accepted. Given storage that records every call made to it, an agent registered with its session joins `t1`, leaves it, sends a message, accepts one, and registers again after a Broker restart: the storage was asked neither to load nor to save topics, and it holds one record per send and per accepted message. Given storage whose loading and saving of topics fail, registering an agent with its session succeeds and joining `t1` succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`; `test/conformance/store_test.go` `TestConformanceStore`

### REQ-sdk-015

A Python program on Linux or macOS MUST be able to do through the Python SDK what `REQ-sdk-001` to `REQ-sdk-014` require of the Go SDK.

- **Acceptance**: On Linux and on macOS, a Python program that depends only on the Python SDK exchanges messages with a Go SDK program. For each acceptance of `REQ-sdk-002` to `REQ-sdk-014`, a Python program that takes the same steps observes the same outcome as the Go program; on macOS this holds for every one of them except the choice between a user Broker and the system Broker in `REQ-sdk-002`.
- **Status**: Implemented
- **E2E test**: `test/conformance/local_checks_test.go` `TestConformanceLocalChecks`; `test/conformance/selection_test.go` `TestConformanceSelection`; `test/conformance/reconnect_test.go` `TestConformanceReconnect`; `test/conformance/messaging_test.go` `TestConformanceMessaging`; `test/conformance/version_mismatch_test.go` `TestConformanceVersionMismatch`; `test/conformance/store_test.go` `TestConformanceStore`; `test/conformance/interop_test.go` `TestConformanceInterop`

### REQ-sdk-016

A TypeScript or JavaScript program on Node.js on Linux or macOS MUST be able to do through the TypeScript SDK what `REQ-sdk-001` to `REQ-sdk-014` require of the Go SDK.

- **Acceptance**: On Linux and on macOS, a Node.js program that depends only on the TypeScript SDK exchanges messages with a Go SDK program and with a Python SDK program. For each acceptance of `REQ-sdk-002` to `REQ-sdk-014`, a Node.js program that takes the same steps observes the same outcome as the Go program; on macOS this holds for every one of them except the choice between a user Broker and the system Broker in `REQ-sdk-002`.
- **Status**: Implemented
- **E2E test**: `test/conformance/local_checks_test.go` `TestConformanceLocalChecks`; `test/conformance/selection_test.go` `TestConformanceSelection`; `test/conformance/reconnect_test.go` `TestConformanceReconnect`; `test/conformance/messaging_test.go` `TestConformanceMessaging`; `test/conformance/version_mismatch_test.go` `TestConformanceVersionMismatch`; `test/conformance/store_test.go` `TestConformanceStore`; `test/conformance/interop_test.go` `TestConformanceInterop`

### REQ-sdk-017

Each release of peers MUST publish the Python SDK to the Python Package Index under the release's version.

- **Acceptance**: After release `vX.Y.Z`, installing the Python SDK at version `X.Y.Z` from the Python Package Index succeeds on Linux and on macOS, and the installed package reports version `X.Y.Z`.
- **Status**: Implemented
- **E2E test**: `.github/workflows/release.yml` (`sdk-verify` and `publish-pypi` jobs)

### REQ-sdk-018

Each release of peers MUST publish the TypeScript SDK to the npm registry under the release's version.

- **Acceptance**: After release `vX.Y.Z`, installing the TypeScript SDK at version `X.Y.Z` from the npm registry succeeds on Linux and on macOS, on x86-64 and on arm64, and the installed package reports version `X.Y.Z`.
- **Status**: Implemented
- **E2E test**: `.github/workflows/release.yml` (`sdk-verify` and `publish-npm` jobs)

### REQ-sdk-019

The Python and TypeScript SDKs MUST reach the Broker over its local interface themselves, needing neither the `peers` command nor the Go SDK on the program's host.

- **Acceptance**: With no `peers` command on the program's search path and no Go toolchain on the host, a program built on each of the Python and TypeScript SDKs registers an agent with a running Broker and exchanges messages, and neither installed package contains an executable or library built from Go.
- **Status**: Implemented
- **E2E test**: `test/conformance/interop_test.go` `TestConformanceInterop`

### REQ-sdk-020

For the same calls against the same Broker, the SDKs of all languages MUST give the program the same results: the same agent states, the same error codes, the same texts the SDK itself produces, the same results of a send for each outcome the receiving handler reaches, and the same store calls.

- **Acceptance**: The same sequence of calls against the same running Broker, made through the Go, the Python and the TypeScript SDK, gives the program at each step the same agent state, the same error code, the same text the SDK itself produces, the same result of a send for each outcome the receiving handler reaches, and the same store calls in the same order. On Linux this holds for every step; on macOS for every step except the choice between a user Broker and the system Broker.
- **Status**: Implemented
- **E2E test**: `test/conformance/local_checks_test.go` `TestConformanceLocalChecks`; `test/conformance/selection_test.go` `TestConformanceSelection`; `test/conformance/reconnect_test.go` `TestConformanceReconnect`; `test/conformance/messaging_test.go` `TestConformanceMessaging`; `test/conformance/quota_test.go` `TestConformanceQuota`; `test/conformance/many_agents_test.go` `TestConformanceManyAgents`; `test/conformance/degraded_test.go` `TestConformanceDegraded`; `test/conformance/version_mismatch_test.go` `TestConformanceVersionMismatch`; `test/conformance/store_test.go` `TestConformanceStore`; `test/conformance/interop_test.go` `TestConformanceInterop`

### REQ-sdk-021

Each SDK MUST give the program the agent's own sender field, the string a recipient on the agent's Broker receives as the sender of its messages, in the agent's state and in the result of a listing.

- **Acceptance**: In each language the state of a registered agent carries a non-empty sender field, the listing's own sender field equals it, a message the agent sends arrives with a sender equal to it, after a rename the state carries the new value, and against a Broker that does not report it the field is empty.
- **Status**: Implemented
- **E2E test**: `test/conformance/messaging_test.go` `TestConformanceMessaging`; `test/conformance/interop_test.go` `TestConformanceInterop`; `pkg/peers/agent_test.go` `TestSenderFieldEmptyWhenCompletionOmitsIt`

### REQ-sdk-022

The Go, Python and TypeScript SDKs MUST let a program register an agent with its session, reporting the agent's process and session id when it registers and when they change, MUST give the program the [session value](../../glossary.md) the Broker sends for the agent's session key, and MUST bring that value back to the Broker at each registration. The SDKs MUST also give the program the last session value an agent holds, and MUST accept, when the program registers a new agent for the same session key, that value to bring back at the new agent's registrations.

- **Acceptance**: In the conformance suite, for each language: register an agent with its session, join `t1` and restart the Broker; the agent is in `t1` again, and the program was given a session value holding `t1`. Register an agent with its session and join `t1`, read the session value it holds, close it, restart the Broker, and register a new agent with the same session and that value: the new agent is in `t1`.
- **Status**: Implemented
- **E2E test**: `test/conformance/session_bound_test.go` `TestConformanceSession`

## External Interface Requirements

The SDK is offered as:

- Go: the module `github.com/wangzw/peers`, the package `pkg/peers` and its subpackages.
- Python: the distribution `peers-sdk` on the Python Package Index, whose import package is `peers`.
- TypeScript: the package `@wangzw85/peers` on the npm registry, for Node.js, with type declarations.

Each speaks the local interface version negotiated at `Hello`. Each is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog and is never made in a patch release.

## Assumptions and Dependencies

- The program runs on a host that runs a system or user Broker it may connect to; the SDK starts no Broker.
- The SDK, the Broker and the adapters come from the same release and speak the same local interface version (`REQ-broker-config-016`). Registration with a session (`REQ-sdk-022`) belongs to the same local interface version that earlier releases speak, so a mix of releases is not refused: an agent registered with its session against a Broker of an earlier release registers without topics and without an error.
- A Go program is built with a Go toolchain that satisfies the module's Go directive; a Python program runs on a Python interpreter, and a Node.js program on a Node.js runtime, that satisfies the version its SDK package declares.
