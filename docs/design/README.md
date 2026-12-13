# peers design documentation

peers lets agents on different hosts, Claude Code sessions and people among them, discover each other and exchange text messages and files, also between hosts that can reach each other only through a relay.

## Index

- [Architecture](architecture.md): the overall system structure, cross-cutting design and architecture invariants
- [Architecture decision records](../adr/README.md): the architecture decisions in force, with the options and costs weighed for each
- [Glossary](../glossary.md): project-agreed terms, shared by every document type
- [References](../references.md): public external sources cited by the documentation

### Modules

| Module | Document |
|---|---|
| `broker` | [broker](modules/design-broker.md) |
| `adapter` | [adapter](modules/design-adapter.md) |
| `sdk` | [sdk](modules/sdk/README.md) |
| `localclient` | [localclient](modules/design-localclient.md) |
| `envelope` | [envelope](modules/design-envelope.md) |
| `macacl` | [macacl](modules/design-macacl.md) |
| `mcpserver` | [mcpserver](modules/design-mcpserver.md) |
| `inbox` | [inbox](modules/design-inbox.md) |
| `chat` | [chat](modules/design-chat.md) |
| `topic` | [topic](modules/design-topic.md) |
| `link` | [link](modules/design-link.md) |
| `pairing` | [pairing](modules/design-pairing.md) |
| `directory` | [directory](modules/design-directory.md) |
| `config` | [config](modules/design-config.md) |
| `relayaddr` | [relayaddr](modules/design-relayaddr.md) |
| `relayproto` | [relayproto](modules/design-relayproto.md) |
| `relayws` | [relayws](modules/design-relayws.md) |
| `relayclient` | [relayclient](modules/design-relayclient.md) |
| `relayserver` | [relayserver](modules/design-relayserver.md) |
| `relay` | [relay](modules/design-relay.md) |
| `service` | [service](modules/design-service.md) |
| `update` | [update](modules/design-update.md) |
