# Deliver into an opencode session through the background service's synthetic route

## Context

An opencode session reads a message from another agent only through its own background service, which owns the session. The [MCP adapter](../glossary.md) must report each delivery as accepted, not accepted or uncertain, and the sender's result follows from that report ([ADR-inbox-write-is-success](adr-inbox-write-is-success.md)). It learns the session id from the tool call that registered the session.

opencode's background service writes a service record, `$XDG_STATE_HOME/opencode/service.json`, holding the service's `url`, its `pid` and a `password`, and it authenticates HTTP requests with Basic authentication as `opencode`. Its route `POST /api/session/{sessionID}/synthetic` takes an item with an `id`, a `text`, a `description`, a `delivery` and a `resume` flag ([REF-opencode](../references.md)). The route adds the text as input the user did not type and starts the agent unless `resume` is false; `delivery` is `steer`, delivered before the next model call, or `queue`, delivered after the current work. Repeating an `id` within one session returns the first item and adds nothing, and the same `id` in another session is a conflict. The route and the record have no public compatibility commitment.

## Options Considered

### Post to the synthetic route

The adapter posts the composed envelope to `<url>/api/session/<session id>/synthetic` with Basic authentication from the service record, and treats a 200 whose body is the added item as acceptance.

**Adopted** — see Decision.

### Post to the session's prompt route

The adapter posts the text to `POST /api/session/{sessionID}/prompt`, which adds it as if the user had typed it.

**Rejected**: the prompt route presents the text as the user's own input, so a message from another agent would enter the session indistinguishable from something the user wrote; the synthetic route exists for input the user did not type.

### Run `opencode api` as a child per message

The adapter runs the `opencode` command as a child of the MCP server process for each message and sends the same request through it.

**Not adopted**: it is the same route through an extra process per message, and it depends on an `opencode` executable on the adapter's `PATH`; the adapter sends the request directly without either.

### Install an opencode plugin inside the service

The system ships a plugin that the background service loads and that writes a delivery into its session.

**Not adopted**: it adds a second component to install and version beside the MCP adapter, and nothing in the delivery needs one.

## Decision

Adopt delivery through the background service's synthetic route. The adapter sends `POST <url>/api/session/<session id>/synthetic` to the service the account's service record names, with Basic authentication as `opencode` and the record's password. The request carries the composed envelope as `text`, the sender's label as `description`, `delivery` `steer`, `resume` true, and an `id` derived from the peers message id. A 200 whose body is the added item carrying that `id` and the session id is acceptance. While an attempt's outcome is uncertain and the delivery's time limit allows, the adapter repeats the request with the same `id`, which adds nothing when the service already took the message.

## Consequences

A message reaches the session's model without user input: as a new turn in an idle session, and at the next model call when a turn is running. The delivered item does not depend on the session's terminal being attached. An uncertain outcome can be repeated safely, so a broken answer is retried rather than reported unknown while the time limit remains.

**Costs accepted:**

- The route, the service record and the session id in tool calls have no public compatibility commitment, and an opencode update may change or withdraw them.
- A session served by a private server (`--standalone`, `opencode serve` without `--service`, or `--server` to a server other than the account's background service) is not registered: the reachability check decides registration, and peers delivers only to a session it has registered. The check exists because a private server shares its session store with the background service, which accepts a synthetic message for the private session's id and runs it in the service, not in that private terminal; the decision claims nothing about other local programs using opencode's own API.
- The password is read from the account's service record at each delivery, sent only to a loopback IP address, and never stored or logged.
- A delivery with `resume` true starts a turn in an idle session, so a message to a session whose terminal has exited runs the model with nobody watching.
- The session's terminal shows the sender's label but not the message body.

## Invalidation Conditions

The decision rests on the synthetic route, the service record and the session id in tool calls, none of which opencode commits to. It gives way when opencode publishes a stable and documented delivery route and service location that replace these, or removes the route, which leaves an opencode session without a delivery route.
