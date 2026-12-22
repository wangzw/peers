# Bound the dialer's redialing and let either side dial at startup

## Context

After the [link](../glossary.md) of a peer pair goes down, only the [dialer](../glossary.md) re-establishes it, and the [acceptor](../glossary.md) waits for it to connect in ([ADR-initiator-redials](adr-initiator-redials.md)). A [peer](../glossary.md) is kept until a user unpairs it (`REQ-broker-pairing-017`), and some peers never come back: a host switched off for good, a Broker reinstalled with a new identity, an [embedded Broker](../glossary.md) whose persistence directory is no longer used. A dialer that redials with no limit on the total duration dials each of them for as long as it is paired; through a [relay](../glossary.md), every round also takes a dial from the relay user's allowance and loads the relay. Removing a peer after its link has been down for a set time is not an answer: a long-lived peer that is only offline would then need a new pairing key ([ADR-ephemeral-peer](adr-ephemeral-peer.md)).

A dialer that stops redialing leaves the link down when the peer comes back, and the side that comes back may be the acceptor, which does not dial after a drop. When a Broker starts, it may hold many peers, and a peer's addresses include private addresses of networks this host is not on: a dial to such an address cannot reach the peer and may reach an unrelated host that the identity check then rejects. Dialing at startup costs connections, TLS handshakes and relay dials at the moment the host is starting, and at that moment a network interface, a VPN or a relay registration may not be up yet. A user Broker's systemd unit and the launchd definitions start without waiting for the network (`internal/service/units.go`, `systemdUserTemplate` has no `network-online` dependency and the launchd definitions start at load), and a VPN or a Wi-Fi network can come up after `network-online` is reached.

## Options Considered

### Redial without a limit on the total duration

The dialer keeps redialing until the peer is unpaired or, for an ephemeral peer, removed.

**Rejected**: a peer that never comes back is dialed for as long as it stays paired, and the cost grows with every such peer a Broker holds; through a relay it is charged to the relay user.

### Redial at a long fixed interval once the backoff has run out

After the usual backoff, the dialer keeps redialing at a long interval, such as once an hour, with no end.

**Rejected**: the dialing of a peer that never comes back still has no end, and a peer that does come back waits up to the interval for its link.

### Bound the redialing and dial nothing else

The dialer redials for a bounded time and then stops; the link returns only when a user asks for a redial or the pair pairs again.

**Rejected**: an acceptor that comes back after its dialer stopped finds no link and has no way to make one, and the user on the other host has to notice and act, including for a peer that came back by restarting on schedule.

### Bound the redialing, and at startup dial every peer at every address until a link is up

At startup each Broker dials each of its peers, whichever its role, over every candidate address, with the dialer's backoff and no other limit.

**Rejected**: the work at startup grows with the number of peers and addresses and has no bound, and a share of it goes to addresses that cannot reach the peer from this host by construction, such as private addresses of another network.

### Bound the redialing, and at startup dial only addresses judged once at start

As the adopted option, except that which addresses a Broker dials at startup is decided once, when it starts, and a peer with none is not dialed until a user acts.

**Rejected**: a Broker that starts before its network, VPN or relay entry is up judges every address unreachable and leaves the peer without a link although the address becomes reachable seconds later.

### Bound the redialing, and at startup dial, in bounded rounds, the addresses this side can expect to reach

The dialer redials for at most `link.redial_for` and then stops. At startup each side dials each peer, whichever its role, trying in each round only the addresses it can expect to reach at that moment: the dialer within the same bound, the acceptor a few rounds spread over minutes. Every Broker bounds its rounds in flight, and a user can make a Broker redial a peer at once.

**Adopted**; see Decision.

## Decision

Adopt a bounded redial window for the dialer and a bounded startup dial by either side.

- After its link goes down, the dialer redials the peer for at most `link.redial_for`; the same bound applies after this Broker starts, after the peer's card is added with this side as the dialer, after a pairing that left the link down, and after a redial a user asks for. When it ends without a link, the dialer stops redialing, keeps the peer with this side as its dialer, and lists it as stopped. An inbound connection from the peer, a new pairing, adding the peer's card again, a user's redial and a relay among the peer's addresses becoming usable to this Broker end the stop.
- At startup each Broker dials each peer whichever its role: the dialer within its redial window, the acceptor in at most 3 rounds spread over 2 minutes. Each round tries only the peer's addresses of these kinds at the moment the round starts, the list exhaustive: a relay address at a relay for which this Broker holds a relay API key it has not stopped using; a direct address whose host is a domain name, one that names one host from every network or a local one such as `localhost`, a single-label name or a name under `.local`, which names this host or a host on its local network; a direct address whose host is a globally routable IP address; a direct address whose IP address is a loopback address or lies inside the network of one of this host's interfaces; an address recorded with the relationship when the peer was paired or its card added, which is the address this side dialed at pairing, the list the peer told at pairing and the list of its card, a relay address among them only at such a relay; and the address over which this side last opened a link with the peer.
- Every round of every peer, at startup or not, counts against a bound on the rounds a Broker has in flight.
- `peers broker connect <broker>` without `--key`, and the tool `connect_broker` with `broker` alone, make a Broker dial a paired peer at once, whichever its role; with `address` and `key` they pair as before.

For the acceptor to have something to dial, each side of a pair tells the other its advertised address list ([ADR-advertised-address](adr-advertised-address.md)). Two connections that the two sides open to each other at once resolve to one connection. The role keeps deciding only which side redials after a drop ([ADR-initiator-redials](adr-initiator-redials.md)).

## Consequences

A peer that never comes back costs its dialer at most `link.redial_for` of redialing after each loss, after each of its own starts, and each time a relay at which the peer has a relay address becomes usable to the dialer again, which happens at every return of the dialer's registration there, after a sleep, a change of network or a restart of the relay; it costs its acceptor 3 rounds at each start. The link of a pair returns without user action when either side restarts and can reach the other by a relay it can use, a host name, a public address, an address of its own host or networks, an address recorded when the pair was paired or the card added, or the address it last linked over, whichever side stopped and whichever side restarted, also when the network comes up after the Broker: within `link.redial_for` of the dialer's start, or within about 2 minutes of the acceptor's start. The side that opened the link's current connection holds the path it took, so it, not the dialer, probes direct addresses while the connection is relayed and opens file-transfer connections ([ADR-file-channel-forwarded-by-brokers](adr-file-channel-forwarded-by-brokers.md)).

**Costs accepted:**

- An interruption longer than `link.redial_for` during which neither Broker restarts, such as a network outage or a host that sleeps, leaves the link down after it ends, until one side restarts, the peer connects in, a relay among the peer's addresses becomes usable again or a user runs `peers broker connect <broker>`.
- A dialer no other Broker can reach, such as one behind address translation that neither listens on a public address nor registers at a relay, whose acceptor stays down longer than `link.redial_for`, is stopped when the acceptor returns, and the acceptor's startup dial has no address that reaches it: the link returns only when the dialer restarts, a relay among the acceptor's addresses becomes usable to the dialer or a user runs `peers broker connect <broker>`. This is avoided when the dialer registers at a relay and the acceptor holds a relay entry with a relay API key for that same relay, which need not register; a registration of the dialer alone does not avoid it, because a Broker dials no relay address at a relay for which it holds no relay API key.
- An acceptor whose network, VPN or relay registration comes up more than about 2 minutes after it starts, while its dialer has stopped, spends its startup rounds before it can reach the dialer, and nothing else makes it dial again: the link returns only when the dialer restarts, the acceptor restarts, a relay among the acceptor's addresses becomes usable to the dialer or a user runs `peers broker connect <broker>`.
- A peer all of whose addresses are private addresses outside every network of this host's interfaces, as on a routed private network or an overlay network that gives each host a single address, is dialed at startup only at such an address recorded when the pair was paired or the card added, or at the address over which this side last opened a link with it. The last connected address, and every address the peer told after it was recorded, are kept in the state directory and lost with it, as in each CI checkout: a dialer with a fresh state directory whose peer is reachable only at such an address makes no attempt in the window that begins at its start, and does not link during that run until a user runs `peers broker connect <broker>`.
- The addresses recorded with the relationship are dialed at startup whatever their kind, so each startup round also tries those that cannot reach the peer from this host, such as a private address of another network the peer advertised when it was recorded: a few more attempts at each start, each failing within its per-attempt deadline or reaching an unrelated host that the identity check rejects, within the acceptor's 3 rounds, the dialer's redial window and the bound on rounds in flight.
- Every round of every peer waits for a free round slot, so after an outage that drops many links at once a peer's first round can start later than its backoff alone would have it, by as long as the rounds ahead of it take.
- When the side with the larger fingerprint restarts without its connections closing, the connection the other side opened stays installed there until keepalive closes it, and the restarted side's new connections are refused until then; the acceptor's later startup rounds, 30 seconds and 2 minutes after its start, outlast that at the default keepalive settings.
- The acceptor's startup dial reaches a dialer of an earlier release only to be refused as a role mismatch, so a pair with such a dialer behaves as before, and that dialer still redials with no limit on the total duration. A dialer of this release paired with an acceptor of an earlier release stops after `link.redial_for`, and the earlier acceptor never dials, so the link returns only when the dialer restarts, a relay among the acceptor's addresses becomes usable to it or a user runs `peers broker connect <broker>` on it.
- Two Brokers of this release that both hold themselves the acceptor of a pair never link: each one's startup dial is refused, and the pair pairs again. When one of them runs an earlier release, which does not check the opener's role, the other's startup dial links them, and after a drop neither redials.

## Invalidation Conditions

This decision stops holding when links mostly come back only through `peers broker connect <broker>`: interruptions longer than `link.redial_for` without a restart turn out common, or common topologies keep peers' addresses outside the kinds a Broker dials at startup.
