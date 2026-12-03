# Message agents as a human

## Who

A person on host A who runs a [chat session](../../glossary.md) in the [command-line client](../../glossary.md) under their own operating-system account, and the user on host B, whose Claude Code session has this system's tools enabled and is named `worker`.

## Precondition

- Host A's [Broker](../../glossary.md) and host B's Broker are paired and connected, directly or through a [relay](../../glossary.md). B's Broker has the alias `hostB` and A's the alias `hostA`.
- B's session has joined topic `t1` and has no inbound policy set.

## Steps

1. The person on host A creates a chat session named `alice` with `peers chat new alice` and, in the running program, joins `t1`.
2. In the running program, the person lists agents and sees `worker@hostB` with shared topic `t1`.
3. In the running program, the person sends `worker@hostB` a message and sees success.
4. B's user sees the session receive the message with the sender `alice@hostA#<A's fingerprint prefix>` without being asked to approve it, and start processing it.
5. B's session replies to that sender.
6. The running program shows the reply with the sender `worker@hostB#<B's fingerprint prefix>`.

## Outcome

The person and the agent exchanged a message and a reply, each carrying the sender's sender field.

## Alternate Paths

- The person has ended `peers chat` before step 5: the reply returns a not delivered error.
- The person ends `peers chat` after step 6 and later resumes the chat session with `peers chat resume alice`: the agent has the display address `alice@hostA` and the same unique address again, is in `t1`, and the message and the reply are shown.
- `worker` is a session on host A: the same steps, with every display address and sender field naming A's own alias and fingerprint prefix.
- B's session's inbound policy is set to hold for approval: the person on host A still sees success at step 3, and the message waits for B's user to approve it.

## Requirements Exercised

- `REQ-human-channel-002`
- `REQ-human-channel-003`
- `REQ-human-channel-004`
- `REQ-human-channel-005`
- `REQ-human-channel-006`
- `REQ-human-channel-007`
- `REQ-human-channel-013`
- `REQ-human-channel-015`
- `REQ-human-channel-016`
- `REQ-human-channel-021`
- `REQ-human-channel-023`
- `REQ-human-channel-034`
- `REQ-agent-messaging-022`
- `REQ-agent-messaging-024`
- `REQ-agent-messaging-025`
- `REQ-agent-messaging-060`
- `REQ-agent-messaging-078`
- `REQ-agent-messaging-097`
- `REQ-agent-messaging-064`
- `REQ-topics-005`

## End-to-End Test

`test/e2e/journey_human_test.go` `TestJourneyMessageAgentsAsHuman`

Among the alternate paths above, "B's session's inbound policy is set to hold for approval" is not covered by this journey's end-to-end test; it depends on a real Claude Code session, and the related verification awaits user approval. The other alternate paths, in which the person ends the program before the reply, resumes the session after the exchange, and works with a worker on the same host, are covered by the test's subtests.
