# Derive an agent's identity from the account and a stable identifier string, in one hash with Claude Code's

## Context

A [Broker](../glossary.md) must tell its agents apart, keep each agent's identity across the adapter registering it again, and separate agents that share a name with a [disambiguator](../glossary.md). Agents are held by different adapters, and only some are Claude Code sessions.

Facts and constraints in play:

- The identifier Claude Code shows in square brackets in its session list is the first 12 hexadecimal digits of the SHA-256 of `session:` followed by the session's inbox socket path, cut to the shortest prefix of at least 6 digits that distinguishes it among all candidates (observed on Claude Code v2.1.327). It does not change when the session is renamed or its conversation is cleared, while the session identifier does change on a clear. A Claude Code agent's disambiguator must use the same algorithm, so that the address matches what the user sees (`REQ-agent-messaging-006`).
- Every other adapter supplies a string of its own that it states again whenever it registers the agent, such as a chat session's identifier, an IM conversation's identifier or a Codex thread id. The disambiguator is derived from the caller's account together with that string, has the format and length of a Claude Code agent's, and stays the same across the adapter's restarts (`REQ-agent-messaging-070`, `REQ-agent-messaging-071`).
- The account is the isolation boundary: an agent's identity must not be obtainable by another account, also while that agent is absent, because other agents keep its address.
- The Broker learns the caller's account from the process credentials on the local socket and can check that a socket the caller names is owned by that account.
- Claude Code binds a session's inbox socket inside a directory that belongs to the session's account and that no other account can write, so no other account can create a socket at that path, also after the session ends.

## Options Considered

### Hash the account and the string for every adapter

The agent ID is the hash of the caller's account and the stated string, for Claude Code agents too.

**Rejected**: a Claude Code agent's disambiguator would no longer match the identifier Claude Code shows for the session.

### Hash the string alone, and refuse an ID another account holds at that moment

The agent ID is the hash of the string; a registration whose ID belongs to another account's current agent is refused.

**Rejected**: while an agent is absent, another account could register the same string and answer to the address the agent's correspondents still hold.

### Have the adapter state Claude Code's displayed identifier, hashed with the account

The MCP adapter computes the identifier Claude Code shows and states it as its string; the Broker hashes it with the account like any other.

**Rejected**: the hash with the account changes the value, so the disambiguator again differs from what Claude Code shows.

### Use the process id and process start marker for Claude Code sessions

A session is distinguished by its process id and start marker, and the disambiguator is derived from them.

**Rejected**: it needs the start marker separately, and the derived identifier differs from the one Claude Code shows.

### Two input forms under one hash

An agent registered with an inbox socket the caller's account owns takes the socket form: the identity input is the cleaned socket path, exactly what Claude Code hashes, and the account is bound by the Broker's ownership check of the socket. Every other agent takes the plain form: the identity input is `acct/`, the caller's uid in decimal, `/` and the string, so the account is part of what is hashed. The agent ID is the SHA-256 of `session:` followed by the input, and the disambiguator is derived from the IDs as Claude Code derives its identifier.

**Adopted** — see Decision.

## Decision

Adopt one hash over two input forms: the agent ID is the lowercase hexadecimal SHA-256 of `session:` followed by the cleaned inbox socket path when the adapter states a socket its account owns, and followed by `acct/<uid>/<stable identifier string>` otherwise; the disambiguator is the shortest prefix, of 6 to 12 digits, that distinguishes the ID among the Broker's agents. An agent's name is what its adapter states; for a Claude Code session it is the session name normalized by Claude Code's matching rules, and a session whose normalized name is unusable does not register, with no substitute name. A Codex session takes the plain form, its stable identifier string being `codex:` followed by its thread id, and an opencode session takes the plain form with `opencode:` followed by its session id.

## Consequences

A Claude Code agent's disambiguator equals, or is a prefix of, the identifier Claude Code shows, and survives renames and clears; several MCP server processes of one session that reach the same Broker state the same socket and belong to one agent. Any other adapter's agent keeps its ID across restarts and cannot be taken by another account, because the input of the plain form contains the uid, and the input of the socket form is a path only the owning account can bind a socket at. The two forms cannot produce the same input: a cleaned absolute path starts with `/`, a plain input with `acct/`. An agent's unique address always carries its disambiguator ([ADR-two-agent-addresses](adr-two-agent-addresses.md)).

**Costs accepted:**

- When Claude Code changes the algorithm behind its displayed identifier, Claude Code agents' disambiguators stop matching it.
- An adapter chooses its string freely, so it can search cheaply for a string whose ID shares a long prefix with another agent's ID. That lengthens the other agent's disambiguator and can make a short address someone holds ambiguous until the set of agents changes; a send to it then fails as ambiguous and never reaches the wrong agent.
- The more agents a Broker holds besides Claude Code sessions, the more often a session's disambiguator on the Broker is longer than the identifier Claude Code shows, which uses only the sessions as candidates.
- On a system Broker, a same-named agent of an account that does not own the name carries the 12-digit disambiguator, which may differ from the identifier Claude Code shows ([ADR-name-ownership-by-account](adr-name-ownership-by-account.md)).
- A rename changes the address, so a party holding the old one must fetch the new one; a session whose name contains `@` or `*` cannot take part.

## Invalidation Conditions

The socket form rests on Claude Code deriving its displayed identifier from the inbox socket path as observed. If Claude Code derives it from something else, the socket form no longer buys the match and a single plain form serves every adapter. If Claude Code binds inbox sockets where another account can create a file at an absent session's path, the socket form no longer keeps an absent agent's identity within its account.
