# Pair two hosts through a relay

## Who

The user on host A and the user on host B, who may be the same person. Each person has a Claude Code session with this system's tools enabled on their own host and can approve tool calls in that session. Both accounts have write permission on the configuration file of the [Broker](../../glossary.md) their sessions register with. Each user holds a [relay API key](../../glossary.md) for the same [relay](../../glossary.md) R.

## Precondition

- The Brokers on both hosts are running, and they are not yet paired with each other.
- Neither host can connect to the other directly. Both can reach R.
- Each Broker's configuration names R with that user's relay API key, and the [relay state](../../glossary.md) A's Broker lists for R is registered.
- On each host, an agent has joined the same topic.
- There is a trusted channel outside the system between the two users that can carry a pairing key.

## Steps

1. A's user asks the agent in the session to generate a one-time pairing key, and approves it in the permission confirmation.
2. A's user sees the pairing key, its expiry time, the [relay address](../../glossary.md) of A's Broker at R, and a connection prompt that contains this relay address.
3. A's user hands the relay address and the pairing key to B's user through a channel outside the system.
4. B's user asks the agent in the session to initiate pairing with this relay address and pairing key, and approves it in the permission confirmation.
5. B's user sees the successful pairing result, which carries A's alias and fingerprint.
6. Each user asks the agent to list Brokers, and both see the other marked as a peer with a status of connected, its [link](../../glossary.md) relayed through R.
7. The agent on each host that joined the shared topic sends a message to the agent on the other host and sees the successful send result.

## Outcome

A and B are each other's peers, connected by a [relayed link](../../glossary.md) through R, and their agents that share a topic exchange messages.

## Alternate Paths

- B's Broker has no relay R configured: at step 5 B's user sees the reason "no API key for the relay named in the address", and neither side stores the other's identity.
- R rejects B's relay API key: at step 5 B's user sees the reason "relay rejected the API key", stating which cause applies: R does not know the key, the key was revoked, or the relay user of the key is disabled.
- B's Broker has stopped using R after R rejected its relay API key: at step 5 B's user sees that the pairing failed because B's Broker has stopped using R, why, and that changing R's entry, with `peers config relay change` or in the configuration file, or restarting the Broker resumes it; no connection to R is made.
- R joins B to an endpoint that is not A's Broker: at step 5 B's user sees the reason "endpoint reached through the relay is not the Broker the address names", and neither side stores the other's identity.
- A's Broker has lost its registration at R by step 4: at step 5 B's user sees the reason "target not registered at the relay".
- B's [relay user](../../glossary.md) has reached a limit at R: at step 5 B's user sees the reason "relay refused: this relay user exceeded a limit", and the pairing is not retried.
- R carries as many relayed connections as it allows: at step 5 B's user sees the reason "relay is full", and the pairing is not retried.
- R presents a self-signed certificate and B's entry for R does not trust it: at step 5 B's user sees the reason "relay certificate could not be verified", naming `peers config relay change <name> --trust-self-signed` as the remedy, and R receives no request carrying the key.
- A direct path between the two hosts becomes available after pairing: within the direct probe interval, without user action, both users list Brokers again and see the link as direct.
- After pairing, B's connection to R goes down and comes back while the direct path is still blocked: without user action, both users list Brokers again and see the link connected and relayed through R.
- A's Broker also listens on an address B can reach: B's user may use that address at step 4 instead, and at step 6 both users see the link as direct.

## Requirements Exercised

- `REQ-broker-pairing-041`
- `REQ-broker-pairing-044`
- `REQ-broker-pairing-042`
- `REQ-broker-pairing-046`
- `REQ-broker-pairing-038`
- `REQ-broker-pairing-018`
- `REQ-relay-003`
- `REQ-relay-011`
- `REQ-relay-012`
- `REQ-relay-014`
- `REQ-relay-015`
- `REQ-relay-016`
- `REQ-relay-051`
- `REQ-relay-057`
- `REQ-relay-058`
- `REQ-broker-discovery-019`
- `REQ-broker-discovery-020`
- `REQ-broker-config-072`
- `REQ-broker-config-074`
- `REQ-agent-messaging-013`

## End-to-End Test

`test/e2e/relay_journey_test.go` `TestJourneyPairThroughRelay`; the alternate paths that report a reason are also covered by `test/e2e/relay_pair_failures_test.go` `TestRelayPairingFailureReasons`, `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`, `test/e2e/relay_pair_limits_test.go` `TestRelayPairingLimitRefusals` and `test/e2e/relay_stopped_test.go` `TestRelayStoppedPairing`.
