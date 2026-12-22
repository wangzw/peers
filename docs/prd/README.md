# peers requirements documentation

This documentation set describes the behavior peers must have as seen from outside: how agents on different hosts (sessions of coding agent programs such as Claude Code, Codex and opencode, and people through the human channel) discover each other and exchange messages, and how the Broker that carries these communications pairs directly or through a relay, discovers and is configured.

## Index

- [System Overview](overview.md): what the system is, which capabilities it offers, and the overall scope boundary
- [Glossary](../glossary.md): project-agreed terms, shared by every document type
- [References](../references.md): public external sources cited by the documentation

### Journeys

| Journey | Document |
|---|---|
| Two hosts pair for the first time | [Two hosts pair for the first time](journeys/journey-pair-brokers.md) |
| Collaborate across hosts in one topic | [Collaborate across hosts in one topic](journeys/journey-collaborate-in-topic.md) |
| Discover and connect to a public Broker | [Discover and connect to a public Broker](journeys/journey-connect-public-broker.md) |
| Pair two hosts through a relay | [Pair two hosts through a relay](journeys/journey-pair-through-relay.md) |
| Message agents as a human | [Message agents as a human](journeys/journey-message-agents-as-human.md) |
| Pair a session's embedded Broker through a relay | [Pair a session's embedded Broker through a relay](journeys/journey-pair-embedded-broker-through-relay.md) |
| Run a CI session from a pre-paired persistence directory | [Run a CI session from a pre-paired persistence directory](journeys/journey-ci-session-with-paired-directory.md) |

### Capabilities

| Capability | Document |
|---|---|
| Agent messaging | [Agent messaging](features/prd-agent-messaging.md) |
| File transfer | [File transfer](features/prd-file-transfer.md) |
| Topic | [Topic](features/prd-topics.md) |
| Broker pairing and connection | [Broker pairing and connection](features/prd-broker-pairing.md) |
| Broker discovery | [Broker discovery](features/prd-broker-discovery.md) |
| Broker configuration, audit and operation | [Broker configuration, audit and operation](features/prd-broker-config.md) |
| Embedded Broker | [Embedded Broker](features/prd-embedded-broker.md) |
| Automatic updates | [Automatic updates](features/prd-update.md) |
| Relay | [Relay](features/prd-relay.md) |
| Human channel | [Human channel](features/prd-human-channel.md) |
| SDK | [SDK](features/prd-sdk.md) |
