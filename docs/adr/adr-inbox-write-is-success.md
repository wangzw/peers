# Count a message as sent once the target's adapter accepts it

## Context

Sending is a synchronous call that returns success, not sent, or Delivery unknown ([ADR-synchronous-delivery](adr-synchronous-delivery.md)), so the point at which it returns success must be settled. The message is handed to the [adapter](../glossary.md) holding the target agent, which reports whether it accepted it ([ADR-agents-as-adapter-registrations](adr-agents-as-adapter-registrations.md)). What happens after the adapter takes the message differs by kind of agent:

- For a Claude Code session, the adapter writes the message into the session's [inbox socket](../glossary.md). Claude Code may then hand it to the model at once, queue it because the session is busy, hold it for user approval or drop it under the inbound policy ([REF-claude-code-cross-session-messaging](../references.md)). When the writer includes a local socket as a reply address, the session reports these states back to it, and a refusal or expiry may come minutes after the write ([REF-claude-code-socket-transport](../references.md)).
- For a person, the command-line client shows the message; whether the person reads it is unknowable.
- For an IM conversation, the IM service posts it; whether anyone reads it is the service's business.
- For the Codex agent type, the adapter sends the request over the session's app-server control socket, falling back to `codex queue`; the corresponding acceptance point is Codex reporting the message queued ([ADR-codex-delivery-through-control-socket](adr-codex-delivery-through-control-socket.md)).
- For the opencode agent type, the adapter posts the message to the session's background service through its synthetic route; the acceptance point is the service answering that it added the message ([ADR-opencode-delivery-through-synthetic-route](adr-opencode-delivery-through-synthetic-route.md)).

## Options Considered

### Wait for a final state before returning

The send waits until the target reports the message delivered to the model, refused or expired.

**Rejected**: a message held for approval blocks the call until the user acts or the hold expires, which can take minutes; a person or an IM conversation has no such state at all.

### Wait briefly and return the first state

After the hand-off, wait a few seconds and return the first state the target reports; on timeout return an unknown state, and report no later change.

**Rejected**: the target session may still be busy with an earlier turn, so an early state does not show how the message was finally handled, and the receiving side would bind a local socket per message to receive the states. Whether the other side handled the message is shown by the other agent's reply.

### Bind a proxy inbox for each remote agent

The receiving Broker binds a local socket per remote agent as the reply address, receiving the states and letting the session reply with Claude Code's built-in send tool.

**Rejected**: the Broker would bind and keep a local socket for every remote agent, while a reply can be sent with peers' send tool.

### Return success when the target's adapter reports acceptance

The send succeeds when the adapter holding the target agent reports that it accepted the message; for a Claude Code session the adapter accepts once the frame is written into the inbox socket and the session closes the connection. No reply address is carried and no reported state is received; a reply is a separate message the target sends.

**Adopted** — see Decision.

## Decision

Adopt the adapter's acceptance as the point of success: a message counts as sent when the target agent's adapter reports that it accepted it, which for a Claude Code session means the frame was written into the session's inbox socket. peers ignores any delivery state a session could report and binds no local socket for a remote agent.

## Consequences

For a Claude Code session, success means what it means for Claude Code's built-in cross-session send: the message reached the session, not that the model read it. After the hand-off, the receiving Broker keeps no state about the message beyond its deduplication record.

**Costs accepted:**

- The sender cannot tell whether a message was handed to the model, held for approval or dropped under the inbound policy; with the target session set to refuse, the message disappears silently.
- After reading a frame, the receiving session also applies per-sender rate limiting and deduplication, and drops are not reported: a message over the rate limit, and the second of two identical messages one agent sends to the same session within 30 seconds, disappear after the send already returned success ([ADR-no-broker-rate-limiting](adr-no-broker-rate-limiting.md)).
- The sender learns that a message was handled only from a reply, and the other side may not reply.
- A message a session receives carries no reply address, so the model must reply with peers' send tool to the whole sender field; that depends on the tool instructions working, because the model's default is Claude Code's built-in send tool, which cannot reach such an address.
- Success means something different for each kind of agent, and the sender cannot tell which kind it reached.
