# Pair a session's embedded Broker through a relay

## Who

The user of a Claude Code session E whose MCP server runs an [embedded Broker](../../glossary.md), and the user of a Claude Code session on host B, which registers with B's [Broker](../../glossary.md); they may be the same person, or an application may act for both. Each can approve tool calls in their session. B's account has write permission on the configuration file of B's Broker. Each holds a [relay API key](../../glossary.md) for the same [relay](../../glossary.md) R.

## Precondition

- E's MCP server configuration selects an embedded Broker without a persistence directory and gives R with its relay API key. No Broker needs to be installed or running on E's host.
- B's Broker is running, names R with its relay API key in its configuration, and the [relay state](../../glossary.md) it lists for R is registered.
- E's agent and an agent on B have joined the same topic.
- There is a channel outside the system, chosen by the users or by the application that runs the sessions, that can carry a pairing key from B's side to E's side.

## Steps

1. B's user asks the agent on B to generate a one-time pairing key, and approves it in the permission confirmation.
2. B's user sees the pairing key, its expiry time and the [relay address](../../glossary.md) of B's Broker at R.
3. The relay address and the pairing key reach session E through the channel outside the system.
4. E's agent initiates pairing with this relay address and pairing key, and E's user approves it in the permission confirmation.
5. E's user sees the successful pairing result, which carries the alias and fingerprint of B's Broker.
6. B's user asks the agent on B to list Brokers and sees E's embedded Broker as a peer marked ephemeral, its alias ending in `-` and 6 hexadecimal digits, its status connected and its [link](../../glossary.md) relayed through R.
7. The agent on each side sends a message to the agent on the other side and sees the successful send result.
8. Session E ends.
9. Once `link.reconnect_grace` has passed, B's user lists Brokers again and E's embedded Broker is no longer listed.

## Outcome

Session E exchanged messages with an agent on B without a Broker installed on E's host; afterwards neither E's host nor B's peer table holds anything of E's embedded Broker.

## Alternate Paths

- The pairing key travels from E's side to B's side instead: E's Broker holds a relay registration at R, as its `--relay` entry for R leaves `register` at its default, E's agent generates the key at step 1 and sees E's relay address at R, and B's agent initiates pairing with them. At step 6 B lists E as ephemeral with B as the dialer, and after step 9 B no longer dials E.
- E's MCP server configuration gives a persistence directory P: at step 6 B lists E as not ephemeral, and after step 9 B still lists it. A new session started with P has the same fingerprint, and its link to B is established without a pairing key.
- A second session started with P while E runs: every tool call of the second session returns an error naming P and E's MCP server process.

## Requirements Exercised

- `REQ-embedded-broker-001`
- `REQ-embedded-broker-004`
- `REQ-embedded-broker-005`
- `REQ-embedded-broker-006`
- `REQ-embedded-broker-010`
- `REQ-embedded-broker-012`
- `REQ-embedded-broker-014`
- `REQ-embedded-broker-015`
- `REQ-embedded-broker-016`
- `REQ-embedded-broker-017`
- `REQ-broker-pairing-066`
- `REQ-broker-pairing-067`
- `REQ-broker-pairing-068`
- `REQ-broker-pairing-041`
- `REQ-broker-pairing-042`
- `REQ-broker-pairing-044`
- `REQ-broker-discovery-019`
- `REQ-relay-003`
- `REQ-agent-messaging-013`

## End-to-End Test

`test/e2e/journey_embedded_test.go` `TestJourneyPairEmbeddedBrokerThroughRelay/steps and outcome`; the alternate paths are covered by `TestJourneyPairEmbeddedBrokerThroughRelay/the embedded side holds the key` and `TestJourneyPairEmbeddedBrokerThroughRelay/a persistence directory keeps the peer`.
