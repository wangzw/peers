# Let the side that initiates pairing re-establish the link

## Context

Once a link between two [Broker](../glossary.md) instances that are peers is established it is symmetric in both directions ([ADR-grpc-stream-links](adr-grpc-stream-links.md)), and after it drops one side has to start the connection again. A peer pair should have only one link: roster exchange and directory reconciliation both work per link, so two connections that coexist either repeat the exchange or one of them has to be closed. At pairing the dialer connected to the other side at the address the user gave and with the pairing key, which shows that this direction can connect; the opposite direction may not, because the dialer may sit behind address translation or may not listen at all. After a network interruption both ends of the link notice the drop almost at the same time, while both are still running.

## Options Considered

### Either side that knows the other's address redials after a drop, with a rule to choose between two coexisting connections

After the link drops every side that knows the other's address connects; when two connections are established at once, a rule the two ends agree on keeps one of them.

**Rejected**: both ends notice the same drop at once, so every drop would produce two connections and the rule would decide between them every time, not only when both sides happen to start together. The side that cannot reach the other, behind address translation or without a listener, would spend every redial on addresses it cannot reach, and through a relay each pair would make twice the dials after every drop.

### The side that initiates pairing redials after a drop, and the acceptor only waits

At pairing the two roles are fixed: the side that initiates pairing is the dialer, and the side that accepts pairing is the acceptor. After the link drops only the dialer reconnects.

**Adopted**; see Decision.

## Decision

The side that initiates pairing is the dialer: after the link drops it re-establishes it, within the bound of [ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md). The side that accepts pairing is the acceptor: after the link drops it does not dial and waits for the dialer to connect in; it opens a link connection only in its startup dial and on a redial a user asks for ([ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md)). The roles are fixed at pairing, and the same pair of Brokers fixes them again by the new initiator when it pairs again. A peer added from its broker card takes on each side the role that side's user names when adding the card, and adding the card again fixes it again ([ADR-pre-pairing-by-card-exchange](adr-pre-pairing-by-card-exchange.md)). A new connection opened by the same side as the installed one replaces it. A dialer stops redialing an ephemeral peer when it removes that peer ([ADR-ephemeral-peer](adr-ephemeral-peer.md)).

## Consequences

After a drop only one side dials, so the two ends do not race to reconnect and the pair does not hold two connections after every drop. That pairing completes shows the dialer can reach the acceptor, and redialing after a drop follows the same direction. The address the dialer uses to reconnect is told to it by the acceptor ([ADR-advertised-address](adr-advertised-address.md)).

**Costs accepted:**

- When the acceptor changes its address after the link drops and before it is re-established, and the dialer does not get the new address from a broker card, the dialer cannot reach it. The link returns when the acceptor restarts and its startup dial reaches the dialer, or when a user asks the acceptor to redial; otherwise the pair has to pair again. When the acceptor's address changes, the link usually drops before the next enumeration of local addresses, so the new address is not told in time; an acceptor whose address changes has to configure its advertised address by domain name to avoid this.
- The roles are fixed at pairing or when the cards are added. When the side with the stable address is the dialer and the other side moves while both run, the link returns only when the moving side restarts or its user redials and reaches the other side, and otherwise the pair has to pair again, or add each other's cards again, to swap roles.
- A peer added from its card has no completed pairing to show that the dialer can reach the acceptor: the users choose the direction, and a direction that cannot connect leaves the pair without a link after each drop until the acceptor reaches the dialer when it restarts or its user redials, or the cards are added again with the roles swapped.
- While the link is down, a message the acceptor sends can only wait within its send budget for the dialer to connect in.
- When the dialer unpairs, the acceptor is not notified and still lists the other side as a peer, its startup dial refused, until the acceptor's user unpairs too, unless the dialer is an ephemeral peer, which the acceptor removes once its link has been down for longer than `link.reconnect_grace` ([ADR-ephemeral-peer](adr-ephemeral-peer.md)).
- When the last step of the pairing handshake is lost, or two Brokers initiate pairing with each other at once using each other's keys, both may take themselves to be the dialer, the link cannot be established because the roles disagree, and the pair has to pair again. Two sides that add each other's cards with the same role disagree in the same way: two dialers fail to link and two acceptors never link, until the cards are added again with complementary roles.

## Invalidation Conditions

This decision stops holding when it becomes common for the acceptor to change its address while the link is down and both sides keep running, so that the link mostly has to be recovered by a redial on the acceptor or by pairing again.
