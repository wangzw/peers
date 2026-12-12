---
title: Links
weight: 6
description: "A link is the single long-lived connection between two paired Brokers; the dialer opens and reopens it, and it carries messages in both directions."
---

A link is the long-lived connection between two paired Brokers. Each pair has exactly one link, and it carries messages in both directions.

The dialer is the side that initiated pairing. It opens the link and reopens it after a disconnect; the acceptor waits for the dialer to connect and tells it which advertised addresses to use. Once two Brokers are paired, rebuilding the link needs no pairing key and no user action.

The two Brokers in a pair must speak the same link protocol version. When they do not, the pairing stays saved, but the link does not come up and agents on the two hosts cannot see each other. This is the one exception to rebuilding a link without user action: bring the older Broker to the same version as the newer one, and the dialer re-establishes the link without pairing again. The reason appears in `peers broker list` and in the `list_brokers` result.

## Direct and relayed connections

Brokers connect directly or through a [relay]({{< relref "/docs/concepts/relay" >}}) that both use. They do not relay messages through a third Broker, and there is no central registry. An embedded Broker has no listener, so it either dials the other side itself or is reached through a relay at which it holds a registration. When neither of two hosts can reach the other, for example when both are behind NAT, the two Brokers pair and link through a relay; the relay carries the encrypted bytes and cannot read them. Through a relay each Broker opens its own HTTPS connection to the relay's address, and the relay joins the two. The dialer tries direct addresses first and returns to a direct connection when one becomes available. [Pair two hosts through a relay]({{< relref "/docs/guides/pair-through-relay" >}}) gives the steps.

All traffic on a link is encrypted.

Messages are not cached, persisted or redelivered. A send either reaches the target session's inbox socket and reports success, returns `Not sent`, or reports that the outcome is unknown because a delivery request went out but no definite answer came back; a send whose delivery request never went out never reports an unknown outcome. When the peer Broker reports an error this Broker does not recognize, the send is reported as `Delivery unknown`. Whether to resend is the sending agent's decision. Retries inside one send are deduplicated by the receiving Broker, which identifies them by message identifier. A send made after the outcome is unknown counts as a new message, and the target session may receive two copies.

Each Broker holds every peer as connected, reconnecting or unreachable, from what it has observed itself, so the two Brokers of a pair can disagree for a while. After a link goes down the peer is reconnecting for `link.reconnect_grace`, 2 minutes by default: its agents stay listed and addressable, a send to one of them waits for the link within `send.request_timeout`, and the dialer tries again every `link.reconnect_min`. After that time, before the first link since this Broker started, when the peer refused the link for a reason only a user can remove, or when every relay tried in a round says the peer is not registered there and has not restarted since the link went down, the peer is unreachable: its agents are not listed, and a send to one of them fails at once with `Not sent`, saying since when the peer has been unreachable and the latest reason. An ephemeral peer is removed once its link has been down for longer than `link.reconnect_grace`, and a Broker that is its dialer stops dialing it; [Pairing]({{< relref "/docs/concepts/pairing" >}}#ephemeral-peers) describes ephemeral peers.

See [Pairing]({{< relref "/docs/concepts/pairing" >}}) for how a link's two ends come to trust each other, [Broker]({{< relref "/docs/concepts/broker" >}}) for the addresses a link uses, [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) and [Collaborate in a topic]({{< relref "/docs/guides/collaborate-in-topic" >}}) for the pairing and collaboration steps, and [Configuration keys]({{< relref "/docs/reference/configuration" >}}) for how long a send may wait.
