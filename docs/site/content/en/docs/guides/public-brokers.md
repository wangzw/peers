---
title: Discover and connect a public Broker
linkTitle: Connect a public Broker
weight: 17
description: "A public Broker publishes a broker card with its fingerprint, alias and addresses so other hosts can find it; it becomes a peer only through pairing with a pairing key or through card exchange."
---

A Broker is private by default. A public Broker publishes a broker card with its fingerprint, alias and advertised addresses, and the broker card spreads across the connected network. Public topics declared on a public Broker are visible in the same way. A public Broker becomes a peer through pairing with a pairing key or through card exchange. Exporting a private Broker's card does not make it public.

## Make a Broker public

Set `broker.public` to `true` in the Broker's configuration file. If your account has write permission, say “Set broker.public to true.” (the model calls `set_config`), or run:

```sh
peers-broker config set broker.public true
```

A private Broker can still learn about public Brokers; the difference is whether others can find it.

A public Broker republishes its card daily, and the card expires after 7 days without renewal. Turning the setting off removes the card from connected Brokers, and the Broker's public topics disappear with it.

## Find a public Broker

Say “List the Brokers this Broker knows.” (the model calls `list_brokers`), or run `peers broker list`. Each entry gives the Broker's alias, fingerprint, advertised addresses, whether it is a peer and one status:

| Status | Meaning |
|---|---|
| `connected` | There is a link to this Broker now. |
| `connectable` | There is no link, but at least one advertised address is usable. A relay address is usable only when this Broker holds a relay API key for its relay. |
| `not_directly_reachable` | There is no link and no usable advertised address is known. |

A public Broker you have not paired with appears with `is_peer: false` and, normally, status `connectable`.

An alias is not unique. When several Brokers report the same alias, name one by the first 8 or more hex digits of its fingerprint: `list_agents` accepts such a prefix as its `broker` filter, and `list_brokers` gives each Broker's full fingerprint. A prefix that begins more than one of this Broker's and its peers' fingerprints is an error listing them.

Public topics appear in `list_topics`, with a name and an optional description. They are visible across the whole connected network, not only to the declaring Broker's peers. A name declared by several publishers appears once, and a declaration whose name or description does not fit the rules is not listed; [Topics]({{< relref "/docs/concepts/topics" >}}) gives the rules.

## Pair and join a topic

1. Say “Connect to the Broker at `<address>` with the key `<key>`.”, using one of the public Broker's advertised addresses and a one-time pairing key created on the other side or its pre-provisioned static key (the model calls `connect_broker`), or run `peers broker connect <address> --key <key>`. Get the connect prompt, or the key and an address, from the other host's user through a channel outside `peers`, then paste the prompt into a session or run the command it gives; do not let an agent receive the key or the prompt for you, and see [the security model]({{< relref "/docs/security" >}}#pairing-and-fingerprints) for why. Being discoverable does not make a public Broker trusted.
2. If this Broker holds a broker card that lists the address you used, and that address is a host name or a globally routable IP address, the Broker that answers there must present the fingerprint of one of those cards. Otherwise the pairing fails inside the TLS handshake, before this Broker presents its certificate or sends any pairing material, neither side records the other, and the error names the publisher of each card held for that address:

   ```text
   Not connected: the Broker at <address> presented fingerprint <fingerprint>, which matches no card this Broker holds for that address; cards held for it: <alias> (<fingerprint>); a card is reported by its publisher and stays valid until 7 days after its publisher last renewed it, so pairing with this address succeeds once this Broker holds the card of the Broker at that address or once these cards expire (code: pairing_rejected)
   ```

   Nothing overrides the check. A card is self-reported, so a card that lists another Broker's address blocks pairing with that address for everyone who holds it. Pair through another address of the Broker you mean that no such card lists, or wait until this Broker holds that Broker's own card or the named cards expire. Private, link-local, loopback and unique-local addresses are not checked, because such an address names a different host in each network; nor are the host name `localhost`, a single-label host name or a host name under `.localhost`, `.local` or `.home.arpa`, which each host or local network resolves on its own.
3. Say “Join the topic `<topic-name>`.” with the public topic's name (the model calls `join_topic`). If the other side declared a description, `list_topics` showed it before you joined.
4. Say “List the agents.” (the model calls `list_agents`), then “Send hello to `<address>`.” with the agent's `unique_address` (the model calls `send_message`).

Pairing with a public Broker is the same handshake as any other pairing. A public Broker can also become a peer by exchanging broker cards, with no handshake and no pairing key, as [Pair two hosts]({{< relref "pair-hosts.md" >}}#pair-by-exchanging-cards) describes. Discovery only tells you where it is and what it calls itself.

## When the public Broker does not listen

If the public Broker has an empty `broker.listen` and no relay entry set to `register: true`, it does not listen, its advertised address list is empty, and `list_brokers`, or `peers broker list`, shows it as `not_directly_reachable`. A Broker that does not listen but has a relay entry set to `register: true` advertises that relay address, and once it holds the relay registration it can create a pairing key itself. Without a relay registration, pairing has to start from the other side: say “Create a pairing key.” on your Broker (the model calls `create_pairing_key`) or run `peers key create`, pass the connect prompt, or the key and your Broker's address, to the other host's user, and the other side pastes the prompt into a session and approves the call (the model calls `connect_broker`) or runs the `peers broker connect` command it gives. Do not let an agent forward the key or the prompt. A Broker that does not listen and holds no relay registration cannot create a pairing key itself.
