# Run a CI session from a pre-paired persistence directory

## Who

A user who keeps a private git repository from which a CI service runs a headless Claude Code session whose MCP server runs an [embedded Broker](../../glossary.md), and who runs a user [Broker](../../glossary.md) B on their own host. The user holds a [relay API key](../../glossary.md) for [relay](../../glossary.md) R in the CI service's secret store and in B's relay entries, and has write permission on the configuration file of B. The user prepares the session's [persistence directory](../../glossary.md) P on a host H where no Broker is installed or running and Claude Code is not installed.

## Precondition

- B is running and its [relay state](../../glossary.md) for R is registered.
- The CI job checks out the repository and starts the session with `--embedded-broker`, `--persist-dir` naming P in the checkout, and R's relay API key in `PEERS_RELAY_API_KEY_R` from the secret store.

## Steps

1. On H, the user runs `peers-broker init --dir P --alias ci-runner` and sees P's fingerprint.
2. The user runs `peers relay add r --address <R> --dir P` and sees that the entry names `PEERS_RELAY_API_KEY_R` and stores no key.
3. The user prints B's card with `peers broker card` on B, carries it to H and runs `peers broker add <B's card> --role dialer --dir P`; the output states that B adds this side's card with `--role acceptor`.
4. The user prints P's card with `peers broker card --dir P`, carries it to B and runs `peers broker add <P's card> --role acceptor` there; `peers broker list` on B lists `ci-runner` as a peer that is not ephemeral, with B as the acceptor.
5. The user adds a rule ignoring P's `state/` to the repository's own ignore rules, such as `/state/` in a `.gitignore` in P, and commits P to the repository without `state/`.
6. A CI run starts the session; the user sees in B's `peers broker list` that `ci-runner` is connected, with no pairing key given.
7. An agent on B and the session's agent exchange messages.
8. The run ends; `git status` in the checkout reports no change.
9. A later run, on a fresh checkout with no `state/`, repeats steps 6 to 8 with the same fingerprint and relay address.

## Outcome

Every run of the CI session links with B without a pairing key, the repository holds no relay API key and no run changes it.

## Alternate Paths

- P is not pre-paired, and the runner keeps P between runs or the job commits P's changed `peers.json`: the job gives B's relay address in `PEERS_PAIR_ADDRESS` and a one-time pairing key B generated in `PEERS_PAIR_KEY`; the first run pairs with B and its first tool result reports it, and a later run with the same variables reports that it is already paired and leaves the key unused.

## Requirements Exercised

- `REQ-embedded-broker-006`
- `REQ-embedded-broker-015`
- `REQ-embedded-broker-026`
- `REQ-embedded-broker-028`
- `REQ-embedded-broker-031`
- `REQ-embedded-broker-034`
- `REQ-embedded-broker-035`
- `REQ-embedded-broker-037`
- `REQ-embedded-broker-041`
- `REQ-broker-config-165`
- `REQ-broker-config-166`
- `REQ-broker-config-167`
- `REQ-broker-config-168`
- `REQ-broker-pairing-071`
- `REQ-broker-pairing-072`
- `REQ-broker-pairing-075`
- `REQ-broker-pairing-085`
- `REQ-broker-pairing-086`

## End-to-End Test

`test/e2e/journey_ci_directory_test.go` `TestJourneyCISessionWithPairedDirectory/steps and outcome`; `test/e2e/journey_ci_directory_test.go` `TestJourneyCISessionWithPairedDirectory/not pre-paired`
