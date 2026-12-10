# Go SDK

## Problem Statement

A program other than a supported agent program, such as Claude Code, Codex or opencode, and the [command-line client](../../glossary.md) has no supported way to become an [adapter](../../glossary.md). A tool that wants its own agents to take part in peers, an [IM adapter](../../glossary.md) for example, can reach the [Broker](../../glossary.md) only by reimplementing the [local interface](../../glossary.md) and the adapter's runtime: registration, re-registration, delivery reports and topic restoration. The [SDK](../../glossary.md) is the supported way for such a program to take part.

## Scope

This document covers what a Go program outside this module can do through the SDK: select the Broker of its account, register agents, send and receive their messages, join and leave topics, list agents and topics, report status and name, and keep the state it chooses to persist. The general model of agents, adapters and delivery is in [Agent messaging](prd-agent-messaging.md); topics are in [Topic](prd-topics.md).

### Out of Scope

- An embedded Broker run by the program.
- Configuration, pairing, relay and other Broker administration.
- A storage format or a default storage. Persistence is the program's.
- Languages other than Go.
- Broadcast by a Broker.
- A stable API promise.

## Actors

| Actor | Authority |
|---|---|
| program | Runs under an operating-system account on a host that runs a Broker; registers agents and sends and receives on their behalf, with every agent's authority. |
| agent | A registration the program holds: joins and leaves topics, sends, receives, lists agents and topics, reports its status and name. |
| Broker | Serves the local interface; derives each agent's identity from the caller's account, decides visibility and each send's result, and enforces the agent limits and permissions every agent has. |

## Functional Requirements

### REQ-sdk-001

A Go program outside this module MUST be able to register agents, send and receive their messages, join and leave topics, and list agents and topics through the SDK alone, importing no other part of the system.

- **Acceptance**: A program whose only imports of this module are the SDK's packages exchanges messages with a Claude Code session's agent and with another such program.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms` and `TestSDKAndClaudeAgent`

### REQ-sdk-002

The SDK MUST select this account's Broker by the rules the terminal commands use (`REQ-broker-config-038`), and when none is available MUST return an error saying so and how to start one.

- **Acceptance**: With no Broker running, the error says no Broker is available for this account and names `peers-broker install`.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`

### REQ-sdk-003

An agent MUST be registered under the program's name and stable identifier string, its disambiguator derived from the account and that string, and a registration MUST NOT take a parameter that names an account; a non-compliant name MUST be refused before anything is sent.

- **Acceptance**: Two runs with the same stable identifier string get the same unique address and a different string a different one; a non-compliant name fails with no registration on the Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-004

The program MUST be able to report and change its agent's status and name.

- **Acceptance**: Another agent's listing shows the reported status, and after a rename the new name with the former one.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-005

A send to an agent address MUST give the results any agent gets (`REQ-agent-messaging-065`, `REQ-agent-messaging-066`, `REQ-agent-messaging-089`) as distinguishable errors, and a send that ends without the Broker's answer MUST report delivery unknown.

- **Acceptance**: Success, not found, not visible and delivery unknown are each told apart by the program.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-006

A send to a topic MUST make one point-to-point send to each agent visible to the sender in that topic and give one result per recipient.

- **Acceptance**: With two members besides the sender, each receives one copy and the results name both.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-007

Each arriving message MUST reach the program with its sender field, and the program's answer MUST decide the sender's result: accepted gives success, not accepted gives not sent, and no answer within the time limit gives delivery unknown.

- **Acceptance**: Three programs giving the three answers give the sender the three results.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-008

Join, JoinIf and Leave MUST require a topic name: a call with an empty name MUST fail locally with code `invalid_argument` and the text `this agent has no default topic; pass a topic name`, without calling the Broker.

- **Acceptance**: An empty name to `Join`, `JoinIf` or `Leave` fails with that code and text, and nothing reaches the Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost` and `pkg/peers/agent_test.go` `TestTopicCallsRefuseEmptyName`

### REQ-sdk-009

An agent's joined topics MUST be joined again after it registers again within the program's run.

- **Acceptance**: After a Broker restart the agent is in its topics again with no program action.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`

### REQ-sdk-010

Agent and topic listings MUST have the content any agent gets.

- **Acceptance**: As `REQ-human-channel-004`.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-011

Closing the agent, or the program's exit, MUST remove the agent.

- **Acceptance**: It disappears from other agents' listings.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKTwoPrograms`

### REQ-sdk-012

A local interface version mismatch MUST be reported as the agent's error, and the program MUST keep running.

- **Acceptance**: Against a Broker speaking another version the agent reports the mismatch; a unit test covers it.
- **Status**: Implemented
- **E2E test**: `pkg/peers/agent_test.go` `TestStateVersionMismatchFromHello`

### REQ-sdk-013

Given no storage, the SDK MUST write no file.

- **Acceptance**: A program given no storage, with its home directory and its working directory in empty directories, leaves both empty after joining, sending and receiving.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`

### REQ-sdk-014

Given storage by the program, the SDK MUST restore the agent's topics from it when the program starts again, save them after each change, and record each message sent and each message accepted.

- **Acceptance**: Given storage, after a restart the agent is in its topics with no join, and the storage holds one record per send and per accepted message and none for a message not accepted.
- **Status**: Implemented
- **E2E test**: `test/e2e/sdk_test.go` `TestSDKSameHost`

## External Interface Requirements

The SDK is the Go module `github.com/wangzw/peers`, the package `pkg/peers` and its subpackages. It speaks the local interface version negotiated at `Hello`. It is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog and is never made in a patch release.

## Assumptions and Dependencies

- The program runs on a host that runs a system or user Broker it may connect to; the SDK starts no Broker.
- The SDK and the Broker speak the same local interface version (`REQ-broker-config-016`).
- The program is built with a Go toolchain that satisfies the module's Go directive.
