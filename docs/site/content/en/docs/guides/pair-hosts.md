---
title: Pair two hosts
linkTitle: Pair two hosts
weight: 7
description: "Pair two Brokers by creating a one-time key on the accepting host, connecting from the other host and checking that the link is up, or by exchanging broker cards, so sessions on the two machines that share a topic can find and message each other."
---

Pairing makes two Brokers trust each other by their fingerprints. Two Brokers become peers in one of two ways: by pairing with a key that one side creates and both sides share, or by exchanging broker cards, each side's user carrying the other's signed card to it. No certificate authority is involved, and trust is built one pair at a time.

## Before you start

- Both Brokers are running and are not paired yet.
- On the host that will accept the pairing, the Broker listens on its default address: port 17443 on every local address. The other host can reach one of the accepting Broker's advertised addresses; that other host may be behind NAT.
- Hosts that cannot reach each other directly pair through a relay that both use; [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}) covers it.
- The two users have a trusted channel outside `peers` for the connect prompt and the key.
- The account running each session or command has write permission on its Broker's configuration file. A user Broker belongs to that account, so it does. On a system Broker, the admin group holds write permission: a member of the group runs the commands on that side directly, and an account that is not in the group asks an administrator to add it to the group or to run the commands on its behalf. An account whose own user Broker is running uses `sudo` to reach the system Broker. [The admin group]({{< relref "management-permissions.md" >}}#the-admin-group) covers the group and the permission rules. An embedded Broker checks no configuration-file permission.
- An embedded Broker can initiate a direct pairing but cannot be the accepting side of one, because it listens on no address. [Run an embedded Broker]({{< relref "embedded-broker.md" >}}) covers how it pairs, through a relay. A persistence directory can be prepared in advance by exchanging cards, with no Broker running: see [Pair by exchanging cards](#pair-by-exchanging-cards) and [Prepare a persistence directory for CI]({{< relref "embedded-broker.md" >}}#prepare-a-persistence-directory-for-ci).

## Create the pairing key

On the accepting host, say “Create a pairing key.” and approve the call (the model calls `create_pairing_key`), or run:

```sh
peers key create
```

Either way the result gives:

- a one-time key that expires after 10 minutes by default and stops working after one successful pairing; for a longer validity, up to 24 hours, say “Create a pairing key valid for 2 hours.” or run `peers key create --expires-in 2h`;
- the Broker's advertised addresses, each shown with its host name in front: the machine's system host name, the name the operating system reports for the machine, with characters other than letters, digits, `.`, `-` and `_` replaced by `-`, not `broker.alias`;
- a paste-ready connect prompt that names the key and the addresses.

Pass the connect prompt to the other host's user through a channel outside `peers`, and do not let an agent forward the key or the prompt; [the security model]({{< relref "/docs/security" >}}#pairing-and-fingerprints) explains why. The address is not secret and may travel separately from the key.

## Connect from the other host

On the other host, paste the connect prompt into a session and approve the call (the model calls `connect_broker`), or run:

```sh
peers broker connect <address> --key <key>
```

The prompt includes this command with the address and key filled in: you can run it on the other host directly, or paste the whole prompt into a session there. The address is written `host:port`, or `hostname(host:port)` exactly as the other side showed it; the host name in that form is for the user and is not used for the connection. An address written `hostname(host:port)` needs shell quoting when you type it into a command by hand; the command in the prompt is already quoted.

Either way the result gives the accepting Broker's alias and fingerprint and whether the link is up. The call returns once the link is established or has failed, or 15 seconds after the pairing; `peers broker connect` then prints, for example:

```text
Paired the user-level Broker with <alias> (<fingerprint>).
Link established, direct.
```

When the link failed, the second line gives the reason, for example `Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.`, and the command exits with code 1. When the link is still coming up, the line begins `Link not established yet` and says that this Broker keeps trying; check the link as the next section describes.

## Check the link

Say “List the Brokers this Broker knows.” on both hosts (the model calls `list_brokers`), or run `peers broker list`. Each side lists the other as a peer with status `connected`. For a peer, the result also gives this Broker's role: the side that pairs by calling `connect_broker` with the key, or by running `peers broker connect <address> --key <key>`, is the `dialer`, and the side that created the key is the `acceptor`.

The dialer re-establishes the link after a network interruption without any user action, for up to `link.redial_for`, 10 minutes by default. The acceptor does not redial after a drop, so the two-way link only needs one reachable direction. When either Broker restarts, it dials the other itself at the addresses it can expect to reach: a relay address it can use, a host name, a public address, an address of its own host or networks, an address recorded when the two were paired or the other's card was added (a relay address among them only when it can use that relay), or the address it last connected over.

## Pair by exchanging cards

Two Brokers can also become peers without a pairing key, by exchanging broker cards. A broker card is one line of text, printed by `peers broker card` and signed by its Broker; it is not secret, but it must arrive unaltered, because the signature binds its alias and addresses to its fingerprint and trust rests on the user carrying it unaltered. Do not publish a card in the directory; an exported card is signed so that no Broker's directory accepts it.

On each side, print the card and carry it to the other side's user:

```sh
peers broker card
```

On each side, add the other side's card with the role this side takes:

```sh
peers broker add '<card>' --role <dialer|acceptor>
```

The roles are complementary. The side whose address the other can reach is the acceptor; of two sides that can reach each other, a Broker that runs only at times, such as a CI session, is the dialer. When both Brokers run, add on the acceptor's side first, because the dialer dials as soon as its card is added; if the dialer's side adds first, its attempt is refused and it stops dialing until its user adds the card again or runs `peers broker connect <broker>` (see [Special cases](#special-cases)). The command prints the role the other side must take, and for a dialer the order to follow:

```text
Added <alias> (<fingerprint>) as a peer of the <level>-level Broker; this side is the <role>.
```

When it replaces an existing peer with the same fingerprint, the first line starts `Replaced the peer <alias> (<fingerprint>) …` instead. The second line is, for an acceptor, `On the other side, add this side's card with --role dialer.`, and for a dialer, `On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect <broker> dials it again.` A command given `--dir` says `Broker of persistence directory <dir>` where the others say `the <level>-level Broker`.

Once both sides have added, the link comes up without a key: a running dialer dials at once, and an acceptor dials nothing. Nothing passes between the two Brokers until that first link, which authenticates by fingerprint as after pairing. Until then each side shows the other, and finds it, under the alias the other's card carries. Adding a card requires write permission on the configuration file, or ownership of the persistence directory with `--dir`; printing a card requires read permission on the configuration file. A Broker that adds a card holding a relay address needs a relay entry for that relay to dial it, which a dialer always does and an acceptor does at startup and on `peers broker connect <broker>`; `peers broker add` says so when no address in the card is usable from this side. [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}#embedded-broker) describes the embedded Broker's entries. A persistence directory can be prepared this way before any session starts; [Prepare a persistence directory for CI]({{< relref "embedded-broker.md" >}}#prepare-a-persistence-directory-for-ci) shows the whole setup.

## Special cases

- The key expired or was used. A one-time key is valid for 10 minutes, or for the validity chosen when it was created, and for one pairing. Using it later returns an error that the key is invalid or expired, and neither side stores the other's identity. Create a new key and start again.
- Pairing is refused as too frequent. A pairing request that matches no key is limited per source, requests through one relay have a further cap, and all sources together another; over any of these limits, the other side refuses with `try again later`. The limits are checked before the static key, so a request that holds the static key is refused the same way once one of them is reached. A request that matches the static key does not add to the count unless it arrives through a relay. The model sees `Not connected: try again later (code: pairing_rejected)`, and `peers broker connect` prints `peers broker connect: pairing_rejected: try again later`. Wait a minute and try again.
- The two Brokers speak different link protocol versions. At the pairing stage the message names `the other Broker`, unlike the link-stage message below, which names `this peer`. The model sees `Not connected: link protocol version incompatible with the other Broker; upgrade the older Broker (code: pairing_rejected)`, and `peers broker connect` prints `peers broker connect: pairing_rejected: link protocol version incompatible with the other Broker; upgrade the older Broker`. Upgrade the older Broker so both sides use the same link protocol version. A Broker older than v0.6.0 that initiates against this Broker reports a protocol error, and this Broker records a `pairing_failed` event in the audit log whose `detail` is `version incompatible`. When this Broker connects to an older Broker instead, the older Broker reports `pairing key is invalid` even when the key is correct.
- The shown address does not work. The addresses returned with the key may not be reachable from the other side, for example when the accepting host is behind port forwarding. When the prompt lists more than one address, its last line names the rest as replacements. Say “Connect to the Broker at `<address>` with the key `<key>`.” with an address that the other side can reach (the model calls `connect_broker`), or use it in `peers broker connect`.
- Pairing through a relay fails at the relay. The model sees `Not connected: <reason> (code: relay_failed)`, and `peers broker connect` prints `peers broker connect: relay_failed: <reason>`; the full list of reasons is in [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#brokers) and in [`peers broker connect`]({{< relref "/docs/reference/cli" >}}#peers-broker-connect). When this Broker has stopped using the relay, the pairing fails without contacting it, and the text names the relay, says whether the relay rejected the API key, and why, or the Broker's registration was superseded by another registration under the same identity, and says that changing that relay's entry, with `peers relay change <name>` or in `relays.yaml`, or restarting the Broker resumes it.
- The network drops. Once the Brokers are paired, the dialer reconnects without a key, for up to `link.redial_for`. Wait a moment and say “List the Brokers this Broker knows.” again (the model calls `list_brokers`), or run `peers broker list`; the peer returns to `connected`.
- The peer is listed as `stopped`. This Broker is the dialer and stopped redialing because `link.redial_for` passed without a link; `DETAIL` and `status_detail` say so. The peer stays paired, and the link returns when the peer connects in, for example when its Broker restarts and can reach this one, or when a relay through which the peer can be reached becomes usable to this Broker, because a relay entry for that relay is added or its address or relay API key changes, or this Broker's registration at that relay returns. Once the other host is reachable, say “Redial the Broker `<alias>`.” (the model calls `connect_broker` with `broker`) or run `peers broker connect <alias>`; the result says whether the link is up. On the acceptor the same request makes it try the dialer a few times.
- The detail says both Brokers consider themselves the acceptor. Each side holds the other as a peer it accepts, so neither redials and the attempts each makes at startup are refused. Unpair on both sides and pair again, or add each other's cards again with complementary roles.
- The link never comes up and the detail says the versions are incompatible. Two Brokers link only when they speak the same link protocol version. The `DETAIL` column of `peers broker list` and `status_detail` from `list_brokers` show `link protocol version incompatible with this peer; upgrade the older Broker`; on the side that accepted the connection it continues `: peer speaks link protocol version <N>`. The dialer retries in `backoff` for `link.redial_for` and then shows `stopped`, and the acceptor stays in `waiting`, after the rounds of its startup dial when it has just started. The Broker's run log contains `link: protocol version mismatch`. Bring the older Broker to the same version as the newer one; the link comes back when the updated Broker restarts and reaches the other, or after `peers broker connect <alias>` on either side, and you do not pair again.
- You deploy many hosts the same way. Instead of a one-time key, the accepting Broker can have a pre-provisioned static key in its configuration file, under `pairing.static_key`. The value is 16 to 128 characters, does not expire and works for any number of pairings. The tools never generate it, set it or return it; before the deployment, uncomment the `static_key` line in the configuration file and fill in a key such as the output of `openssl rand -hex 32`. A file written by running the Broker or `peers-broker config set` directly has no such line; in that case add `static_key: "<key>"` under `pairing:`. Then say “Connect to the Broker at `<address>` with the key `<key>`.” with that key (the model calls `connect_broker`), or run `peers broker connect <address> --key <key>`.
- A broker card lists the address. When this Broker holds a broker card that lists a host name or globally routable IP address you pair with, and the Broker there presents a fingerprint that matches none of the cards held for it, the pairing fails with `pairing_rejected` and the message names each card's publisher. [Public Brokers]({{< relref "/docs/guides/public-brokers" >}}) shows the message and what to do.
- Both cards were added with the same role. Two Brokers that each added the other's card with `--role dialer` fail to link as two Brokers that both consider themselves the dialer do, with the same detail; two acceptors never link, and once either of them restarts, its `peers broker list` shows that both consider themselves the acceptor (see the bullet that says both Brokers consider themselves the acceptor). Add the cards again on both sides with complementary roles: adding a card replaces the peer with the same fingerprint, so it also swaps the roles.
- The dialer's side added its card first. When both Brokers run and the dialer's side adds the other's card before the acceptor's side adds its card, the dialer's attempt is refused and it stops dialing. It shows in the `DETAIL` column of `peers broker list` that the other side does not hold this Broker as its peer, and links once its user adds the card again, or runs `peers broker connect <broker>`, after the other side has added its card.
