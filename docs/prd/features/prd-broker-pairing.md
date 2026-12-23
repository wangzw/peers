# Broker pairing and connection

## Problem Statement

Before the [Brokers](../../glossary.md) on two hosts communicate, each user needs to confirm that the other is the one they intend to connect to, that later communication cannot be read by a third party, and that the other's identity cannot be impersonated by a third party. This confirmation must not require a certificate authority set up in advance, nor that both sides have an advertised address the other can reach.

## Scope

This document covers a Broker's identity and alias, the generation and use of pairing keys, pairing, adding a peer from its [broker card](../../glossary.md), keeping and restoring links, dialing peers at startup, ending and resuming redialing, unpairing, and how a Broker keeps and removes an [ephemeral peer](../../glossary.md), including pairing and links through a [relay](../../glossary.md) as a Broker takes part in them, and the machine-readable `--json` output of `peers broker connect`, `peers key create`, `peers broker card`, `peers broker add` and `peers broker connect <broker>` with a peer's name in place of an address. The relay itself is specified in [Relay](prd-relay.md).

### Out of Scope

- Forwarding connections or messages through a third Broker. A relay is not a Broker.
- Trust through certificates issued by a certificate authority.
- The system deciding on its own which Broker to connect to. The first connection is always initiated by the user.
- Overriding the card fingerprint check of `REQ-broker-pairing-023`.

## Actors

| Actor | Authority |
|---|---|
| User | Decides which Broker to pair with, hands the local Broker's address and pairing key, or its broker card, to the other user through a channel outside the system, and approves operations an agent initiates through Claude Code's permission confirmation. |
| agent | On the user's request, generates pairing keys, initiates pairing and unpairs. These operations require that the agent's account has write permission on the Broker's configuration file, as `REQ-broker-config-021` specifies, except on an embedded Broker, which checks no permission (`REQ-embedded-broker-009`). |
| Peer | After pairing, keeps a link with this Broker. |

## Functional Requirements

### REQ-broker-pairing-001

Every Broker MUST have a fingerprint as its identity, and the fingerprint MUST stay the same after the Broker restarts, changes its alias or changes its listen address; an embedded Broker without a persistence directory has a new fingerprint each time it starts (`REQ-embedded-broker-011`).

- **Acceptance**: Record the Broker's fingerprint, then restart it, change its alias and change its listen address in turn; each time the fingerprint read afterward is the same as at the start.
- **Status**: Implemented
- **E2E test**: `test/e2e/aliases_test.go` `TestAliases/REQ-broker-pairing-001 fingerprint stable`

### REQ-broker-pairing-002

When a Broker's alias is not configured, a system Broker MUST take the first segment of the host's system hostname (the part before the first `.`), and a user Broker MUST be made up in order of the first segment of the hostname, a `.` and the owning account name. The alias is independent of the listen address, the listen port and the advertised address. Characters in the hostname and the account name that are not in the alias character set are replaced with `-`.

- **Acceptance**: On a host whose hostname is `hostA.example.com`, start a system Broker with the default configuration, and a peer sees the [display addresses](../../glossary.md) of agents under it ending in `@hostA`; start a user Broker under the account `alice`, and the display addresses end in `@hostA.alice`. Change the user Broker's listen port to 17444, configure its listen address empty, and configure its advertised address to `a.example:443`; in all three cases the display address ending is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/aliases_test.go` `TestAliases`, `TestLongHostnameAlias`; `test/e2e/system/alias_default_test.go` `TestREQBrokerPairing002_DefaultAliasHostAndAccount`

### REQ-broker-pairing-003

A Broker's alias MUST be changeable through configuration.

- **Acceptance**: After the alias is changed to `build-box`, the local agents see their own display addresses ending in `@build-box`, and so does every peer.
- **Status**: Implemented
- **E2E test**: `test/e2e/aliases_test.go` `TestAliases/REQ-broker-pairing-003 configured alias`

### REQ-broker-pairing-005

An agent MUST be able to have the local Broker generate a one-time pairing key.

- **Acceptance**: After the call, it gets a one-time pairing key and its expiry time; another host can initiate pairing with the local Broker's address and this key, without any other information.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_pair_test.go` `TestJourneyPairBrokers`

### REQ-broker-pairing-006

A one-time pairing key MUST expire when the validity chosen at its generation has passed: a duration greater than zero and at most 24 hours, and 10 minutes when none is chosen; the expiry time the result gives MUST be the generation time plus that validity. A chosen validity of zero, a negative one or one longer than 24 hours MUST be refused with an error that names these bounds, and no key is generated. The validity MUST NOT change that the key becomes invalid after one successful pairing (`REQ-broker-pairing-007`) or after `pairing.max_failures` failed verifications.

- **Acceptance**: Generate a key without choosing a validity: pairing with it at the ninth minute after generation succeeds, and pairing with another such key at the eleventh minute returns a key expired error. Generate a key valid for 2 hours through `create_pairing_key` and a key valid for 24 hours through `peers key create`: each result gives an expiry time that validity after generation; pairing with the 2-hour key at 1 hour 59 minutes succeeds, and with another 2-hour key at 2 hours 1 minute returns a key expired error. A key valid for 24 hours is generated; a validity of 24 hours 1 second, of zero or of minus one minute is refused through both, with an error naming the bounds, and the Broker's audit log gains no `pairing_key_created` record. A key valid for 24 hours becomes invalid after one successful pairing, and another after `pairing.max_failures` failed verifications.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-006 key within validity`, `TestPairingKeys/REQ-broker-pairing-006 chosen validity` and `TestPairingKeys/REQ-broker-pairing-006 refused validity`; the time limits and a long key's single use are covered by `TestREQBrokerPairing006_NineMinutesSucceedsElevenMinutesExpired` in `internal/pairing/pairkey_test.go` and by `TestREQBrokerPairing006_KeyExpiredAtElevenMinutes`, `TestREQBrokerPairing006_ChosenLifetime`, `TestREQBrokerPairing006_LifetimeBounds`, `TestREQBrokerPairing006_LongKeyStillSingleUse` and `TestREQBrokerPairing006_LongKeyMaxFailures` in `internal/pairing/pairkey_test.go`

### REQ-broker-pairing-007

A one-time pairing key MUST become invalid after one pairing completes successfully.

- **Acceptance**: Using the same one-time pairing key, initiate pairing from two hosts in turn with the Broker that generated it; the first succeeds and the second returns a key invalid error.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-007 one-time key used once`

### REQ-broker-pairing-008

When the configuration file sets no pre-provisioned static key, only a valid one-time pairing key can make pairing succeed.

- **Acceptance**: A Broker started with the default configuration has no pre-provisioned static key; when another host initiates pairing with any string that is not a valid one-time pairing key, it always returns a key invalid error, and neither side stores the other's identity.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-008 no static key`

### REQ-broker-pairing-009

Once a pre-provisioned static key is set in the configuration file, it MUST be usable for any number of pairings and MUST NOT expire over time.

- **Acceptance**: Set a pre-provisioned static key in the Broker's configuration file; three different hosts pair in turn with the local Broker's address and this key, all succeeding; 11 minutes after it is set, a fourth host pairs with it and likewise succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-009 static key many times`; "still usable after 11 minutes" is covered by `TestREQBrokerPairing009_StaticKeyNotExpired` in `internal/pairing/pairkey_test.go`

### REQ-broker-pairing-010

An agent MUST be able, with the other side's address and pairing key, to have the local Broker initiate pairing with the other.

- **Acceptance**: Calling with the other side's address and one-time pairing key returns pairing success along with the other side's alias and fingerprint; calling with the other side's address and its configured pre-provisioned static key gives the same result; using the displayed address text (`hostname(address:port)`) verbatim as the address gives the same result, with the hostname in the display not used for connecting; the key is still passed separately.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_pair_test.go` `TestJourneyPairBrokers`; `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-010 static key and plain address`

### REQ-broker-pairing-011

When the pairing key is wrong, expired or already used, pairing MUST fail with the reason stated, and each side MUST NOT store the other's identity.

- **Acceptance**: Initiate pairing with a wrong key and the call returns a key invalid error; afterward neither side's result of listing peers contains the other.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-011 wrong key stores nothing`

### REQ-broker-pairing-012

A third party that does not know the pairing key MUST NOT make pairing succeed even if it can intercept and alter the network traffic between the two sides.

- **Acceptance**: Place between the two Brokers an intermediate node that can read and write all traffic between them but does not know the pairing key, and initiate pairing with the correct pairing key; pairing fails, and neither side stores the identity of the other or of the intermediate node.
- **Status**: Implemented
- **E2E test**: `test/e2e/security_test.go` `TestMITM/REQ-broker-pairing-012 man in the middle`

### REQ-broker-pairing-013

Everything transmitted between Brokers MUST be encrypted.

- **Acceptance**: The connections between two connected Brokers are dialed through the test's dial proxy; record every byte of each, in both directions, and no plaintext of any message body, agent name or topic name appears in it.
- **Status**: Implemented
- **E2E test**: `test/e2e/security_test.go` `TestLinkEncrypted/REQ-broker-pairing-013 encrypted`

### REQ-broker-pairing-014

The system MUST NOT initiate a connection to a Broker that is not its peer, unless this connection is directly triggered by an agent's pairing call.

- **Acceptance**: After a Broker learns a public Broker's card, with no pairing call, it makes no connection to that Broker's advertised addresses.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryNoDialToCardHolder`; `test/e2e/discovery_address_test.go` `TestNoDialToCardAddress`

### REQ-broker-pairing-015

A connection request from a Broker that neither holds a valid pairing key nor is a peer MUST be rejected.

- **Acceptance**: An unpaired Broker connects without a key, the connection is rejected, and the connected-to side's result of listing peers does not contain it.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-015 unpaired without key rejected`

### REQ-broker-pairing-016

After pairing completes, re-establishing a link between the two peers MUST NOT require a pairing key.

- **Acceptance**: After pairing succeeds, disconnect the network and restore it; the link is re-established without either side providing a pairing key, and the original one-time pairing key has become invalid.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-016 relink without key`

### REQ-broker-pairing-017

A pairing relationship with a peer that is not an [ephemeral peer](../../glossary.md) MUST survive a Broker restart, except a restart of an embedded Broker without a persistence directory, which keeps no peer across starts (`REQ-embedded-broker-010`, `REQ-embedded-broker-011`).

- **Acceptance**: After pairing, restart one of the Brokers; after the restart, its result of listing peers still contains the other.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-017 survives restart`

### REQ-broker-pairing-018

After the link between peers goes down, the dialer MUST keep trying to re-establish it without user action. While the peer is reconnecting (`REQ-broker-pairing-062`), the first attempt MUST follow the loss after only a random offset and each later wait MUST be `link.reconnect_min`; otherwise the wait MUST start at `link.reconnect_min`, grow up to `link.reconnect_max` and return to `link.reconnect_min` once the link is established. Every wait MUST carry a random offset. The addresses an attempt tries are specified by `REQ-relay-014`, the relays it does not dial through by `REQ-relay-034`, and attempts started at once by `REQ-broker-pairing-063` and `REQ-broker-pairing-064`; retrying stops only where `REQ-broker-pairing-035`, `REQ-broker-pairing-067` or `REQ-broker-pairing-080` stops it.

- **Acceptance**: Keep `link.reconnect_min` at `1s` and `link.reconnect_max` at `1m`, and set `link.reconnect_grace` to 20 seconds. Cut the direct path between the two hosts and keep it cut: the first attempt after the link goes down starts within 1 second; during the first 20 seconds every later wait between the dialer's attempts lies between 1 and 1.5 seconds; after that the waits grow, and they reach and then stay between 1 and 1.5 minutes. Restore the path at an arbitrary moment within the first 20 seconds: both sides show connected within `link.dial_timeout` plus 3 seconds of the restore, with no user action. Cut the path again and restore it after the waits reached `link.reconnect_max`: both sides show connected within 100 seconds of the restore, with no user action. Two dialers whose links are cut at the same moment do not make their attempts at the same instants.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-018 redial after restore`, `test/e2e/link_grace_test.go` `TestLinkGraceRedial`; the waits and their offsets are also covered by the unit tests in `internal/link/order_test.go` and `internal/link/dial_test.go`

### REQ-broker-pairing-019

After a Broker restarts, it MUST restore its links with its peers without pairing again: as dialer it dials the peer, and as acceptor it accepts the peer's dialing. It MUST restore without user action the link with each peer reachable at an address that `REQ-broker-pairing-086` lets it dial at startup. How soon a dialer dials is specified by `REQ-broker-pairing-018`, for how long by `REQ-broker-pairing-080`, and the dial a Broker makes at startup whichever its role by `REQ-broker-pairing-085`.

- **Acceptance**: Restart a Broker with two peers on its network, P1, with which it initiated the pairing, and P2, which initiated the pairing with it; with no user action and no new pairing, its links with both peers are restored: the link with P1 by its dialing, and the link with P2 by P2's dialing or by its own startup dial.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinksRestartWithTwoPeers`

### REQ-broker-pairing-020

When the party that initiated pairing can connect out to the other, both sides MUST be able to send messages to each other.

- **Acceptance**: Host B is behind NAT with no advertised address host A can reach, and host A has an advertised address B can reach; after B initiates pairing with A, an agent on A sends a message to an agent on B successfully, and the reverse likewise succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/send_remote_test.go` `TestRemoteSendFaults/REQ-broker-pairing-020 both directions behind NAT`

### REQ-broker-pairing-021

An agent MUST be able to have the local Broker unpair from a peer; after unpairing the link goes down and that Broker is no longer a peer of this one.

- **Acceptance**: After unpairing, the local result of listing peers does not contain the other, and agents on the other Broker disappear from the local agents' lists.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-021 disconnect`

### REQ-broker-pairing-022

After unpairing, the unpaired Broker MUST be rejected when it connects again, until it pairs again.

- **Acceptance**: B initiates pairing with A using A's address and pairing key. After A unpairs from B, B's automatic reconnect is rejected by A; after B re-pairs with a new valid pairing key, the link is restored. When A has a pre-provisioned static key, B re-pairing with it likewise restores the link.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-022 re-pair after unpair`

### REQ-broker-pairing-023

When the advertised address used to initiate pairing is a host name or a globally routable IP address, this Broker holds a card for that address, and the fingerprint the other side presents during pairing matches none of the cards it holds for that address, the pairing MUST fail with a reason that names the alias and fingerprint of the publisher of each card it holds for that address, neither side storing the other's identity. A private, link-local, loopback or unique-local address is not checked, and neither is the host name `localhost`, a single-label host name, or a host name under `.localhost`, `.local` or `.home.arpa`.

- **Acceptance**: C holds public Broker A's card, which lists the host name X. C initiates pairing with X and a valid pairing key while X leads to a Broker D that presents another fingerprint: the call fails, states that the fingerprint presented matches no card held for X and names A's alias and fingerprint as the publisher of that card, and neither C's nor D's result of listing peers contains the other. The same holds when the card lists a globally routable IP address in place of X. C holds two cards that list X with different fingerprints, and the Broker reached at X presents one of them: the pairing succeeds. C holds no card that lists X: pairing with X and a valid pairing key succeeds whatever fingerprint the other side presents. A's card lists a private IPv4 address, a link-local address, a loopback address and a unique-local IPv6 address, and pairing with each of them reaches a Broker that presents another fingerprint: each pairing with a valid pairing key succeeds. The same holds when A's card lists `localhost`, a single-label host name, a name under `.local` and a name under `.home.arpa`. In the failing case no parameter of `connect_broker` or `peers broker connect` and no further call completes the pairing.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_public_broker_test.go` `TestJourneyConnectPublicBroker/card_mismatch`

### REQ-broker-pairing-025

The system MUST NOT generate a pre-provisioned static key, and the operation that generates pairing keys produces only one-time pairing keys.

- **Acceptance**: On a Broker with no pre-provisioned static key set, generate pairing keys several times; each time the result is a one-time pairing key with an expiry time, and neither the Broker's configuration file nor the data the Broker keeps on disk contains a reusable pairing key; after a pre-provisioned static key is set in the configuration file, pairing with it succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-025 never generates a static key`

### REQ-broker-pairing-027

The acceptor MUST NOT connect out to the other side, except in its startup dial (`REQ-broker-pairing-085`), on a redial a user asks for (`REQ-broker-pairing-082`), and over the path of a link connection it opened (`REQ-relay-136`, `REQ-file-transfer-121`).

- **Acceptance**: Both hosts run with the default configuration; A generates a pairing key and B initiates pairing with A's address and this key. Disconnect and restore the network between the two hosts; the link is re-established, and during this time A initiates no connection to B. Have B's dials towards A refused by the test's dial proxy, then disconnect and restore the network; the link is no longer restored, and during this time A still initiates no connection to B.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-027 acceptor never dials`

### REQ-broker-pairing-028

The result of generating a one-time pairing key MUST, besides the key, show the local system hostname and each item in the advertised address list, with the first item first, and the displayed content is not part of the key; when the advertised address list is empty while the Broker is listening, it MUST still generate the key and state that there is no address to show.

- **Acceptance**: On a Broker whose system hostname is `hostA`, whose default-route interface address is `192.0.2.10` and which has no advertised address configured, generate a one-time pairing key; the result gives the key separately from `hostA(192.0.2.10:17443)`, and the key itself contains neither the hostname nor the address; after the advertised address is configured to `a.example:443` and a key is generated, it shows `hostA(a.example:443)`; after adding the advertised address `a.vpn.example` and generating, it shows `hostA(a.example:443)` and `hostA(a.vpn.example:443)` in order; when the host has no default route, listens on every address and has no advertised address configured, generation still succeeds, and the result states that there is no address to show and that the user must tell the other side the address to connect to.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_pair_test.go` `TestJourneyPairBrokers`; `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-pairing-028 shown addresses`

### REQ-broker-pairing-029

A pre-provisioned static key shorter than 16 characters or longer than 128 characters MUST be rejected; the Broker MUST NOT start with it, and MUST NOT adopt a value changed to such during operation.

- **Acceptance**: Set the pre-provisioned static key to 15 characters in the configuration file and start the Broker; startup fails and the error names this option; set to 16 or 128 characters, it starts and can pair with it. During operation, change it to 129 characters in the configuration file; the Broker does not adopt the new value, pairing with the original key still succeeds, and pairing with the new value fails.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-029 static key length`

### REQ-broker-pairing-030

The result of reading configuration and the runtime log MUST NOT contain the value of the pre-provisioned static key.

- **Acceptance**: Set a pre-provisioned static key in the configuration file and read configuration through a tool; the result only states that it is set; then replace it in the configuration file and complete a pairing with the new value. Searching the result of reading configuration and the runtime log for the old and new values finds neither.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_cluster_test.go` `TestConfigToolsCluster/StaticKeyReadHasNoSecret`

### REQ-broker-pairing-031

The system MUST NOT allow a pre-provisioned static key to be set or modified through a tool.

- **Acceptance**: An agent whose account has write permission on the configuration file sets, modifies or deletes the pre-provisioned static key through a tool; each time it returns an error stating that this option can only be set in the configuration file; neither the configuration file content nor the effective key changes.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_cluster_test.go` `TestConfigToolsCluster/StaticKeyToolsDoNotChange`

### REQ-broker-pairing-032

After a pre-provisioned static key is deleted from the configuration file, the Broker MUST stop accepting pairings with that key without restarting (`REQ-broker-config-017`).

- **Acceptance**: Check in turn: with a pre-provisioned static key set in the configuration file, another host pairs with it successfully; delete this option from the configuration file without restarting the Broker, and afterward a third host initiating pairing with the same key is rejected, with the returned reason being key invalid, and neither side stores the other's identity; the result of reading configuration shows this option unset; the audit log gains one record that this option changed, and the record contains no key value; the peer that previously paired with it is still a peer, and its link with this Broker is unaffected.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_cluster_test.go` `TestConfigToolsCluster/StaticKeyRemovedRejects`

### REQ-broker-pairing-033

After the pre-provisioned static key in the configuration file is changed to another valid value, the Broker MUST, without restarting (`REQ-broker-config-017`), accept only the new value, and pairing with the old value MUST be rejected.

- **Acceptance**: A pre-provisioned static key is set in the configuration file and a peer has already paired with it; change it to another valid value without restarting the Broker. Then initiate pairing with the old value and the new value separately; the old value is rejected with the returned reason being key invalid, the new value succeeds; the peer paired before the change is still a peer, and the link is unaffected.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-033 replace static key`

### REQ-broker-pairing-034

After the acceptor's advertised address list changes while the link is up, the dialer MUST re-establish the link after a disconnect using the changed list. A dialer whose state directory has started empty since then, after an upgrade from a release that kept every file in the data directory or after the state directory was lost, uses instead the addresses recorded with the relationship until the acceptor tells its list again (`REQ-broker-config-167`, `REQ-broker-config-173`).

- **Acceptance**: B initiates pairing with A's address and a pairing key A generated, and A's advertised address list has only `192.0.2.10:17443`. While the link is up, add the advertised address `198.51.100.7` to A, and A's advertised address list in B's result of listing Brokers now contains both; then have B's dials towards `192.0.2.10` refused by the test's dial proxy, disconnect and restore the network between the two hosts, and with no user action the link is re-established over `198.51.100.7:17443`.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-034 acceptor addresses change`, `TestLinks/REQ-broker-pairing-034 recorded list after empty state directory`

### REQ-broker-pairing-035

A dialer unpaired by its peer MUST, after the peer rejects an attempt to re-establish the link, stop re-establishing the link until this Broker restarts, pairs with that peer again, has that peer's card added again, is asked by a user for a redial (`REQ-broker-pairing-093`) or is connected to by that peer, and, when listing Brokers, mark that the peer has unpaired, or, for a peer added from its broker card, that the peer does not hold this Broker as its peer, which it does not until it has added this Broker's card, and that adding that peer's card here again, or a redial, retries. The peer's record is kept until this side unpairs or pairs again, or, for an ephemeral peer, until it is removed as `REQ-broker-pairing-067` specifies.

- **Acceptance**: Set on B `link.reconnect_max` to 10 seconds, keeping `link.reconnect_grace` and `link.redial_for` at their defaults. B initiates pairing with A's address and pairing key. After A unpairs from B, B's next attempt to re-establish the link is rejected by A; in the next 60 seconds B initiates no further connection to A, and in B's result of listing Brokers the entry for A marks that the peer has unpaired, and A stays listed until B unpairs from A. B adds C's card with `--role dialer` while C has not added B's card: B's attempt is rejected, and B's entry for C states that C does not hold B as its peer and that adding C's card again on B, or `peers broker connect <broker>` on B, retries, and does not state that C unpaired.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-pairing-035 rejected dialer stops`; "initiates no further connection within 10 minutes" is covered by `TestREQBrokerPairing035_RejectedStopsRedialing` in `internal/link/dial_test.go`; the card part is covered by `test/e2e/link_redial_commands_test.go` `TestREQBrokerPairing035_CardPeerRemedy`

### REQ-broker-pairing-036

A Broker whose listen address is empty and that holds no [relay registration](../../glossary.md) MUST fail to generate a pairing key, and the error MUST require the user to obtain a pairing key from the other host's user through a channel other than peers and then use `connect_broker` to initiate pairing, and MUST NOT ask other agents for a pairing key. An embedded Broker, which never listens, is covered by `REQ-embedded-broker-018` instead.

- **Acceptance**: Configure the listen address empty and have the Broker generate a one-time pairing key; the call returns an error requiring the user to obtain a pairing key from the other host's user through a channel other than peers and then use `connect_broker` to initiate pairing, and states that other agents must not be asked for a pairing key; afterward initiating pairing with it using any string does not succeed.
- **Status**: Implemented
- **E2E test**: `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-pairing-036 no listen no key`

### REQ-broker-pairing-037

An alias MUST NOT exceed 24 characters, and a longer configuration MUST be rejected; when the default alias exceeds 24 characters, the system MUST shorten the hostname part of it.

- **Acceptance**: Change the alias through a tool to a 25-character value and the call fails with the alias unchanged; change it to a 24-character value and the call succeeds. On a host whose system hostname is 30 letters, start a system Broker with the default configuration, and the peer sees display addresses of agents under it ending in `@` and the first 24 characters of the hostname, the alias totaling 24 characters.
- **Status**: Implemented
- **E2E test**: Changing the alias through a tool is covered by `TestConfigTools/AliasTooLong` in `test/e2e/config_tools_test.go`; default alias shortening is covered by `TestLongHostnameAlias` in `test/e2e/aliases_test.go`

### REQ-broker-pairing-038

When generating a one-time pairing key succeeds and the host has an address it can give out, the result MUST, beyond the key, the expiry time and the addresses, carry a connection prompt that can be pasted directly, with the address and key already filled in. The same prompt MUST appear in the structured result field `connect_prompt` of `create_pairing_key` and in the output of the terminal command `peers key create`, with the same content in both. The prompt first gives a natural-language request to send to the other host's session, then the equivalent terminal command `peers broker connect <address> --key <key>`. When there are several addresses to give out, the prompt MUST list all of them and state that any one the other side can reach may be chosen, and the terminal command gives the first address and states that the remaining addresses can be substituted. When there is no address to give out, the result MUST NOT output a prompt: when the Broker is listening but cannot show an address it still generates the key and states that there is no address to show, and when the Broker neither listens nor holds a relay registration the key generation fails with the existing error. The key and the prompt MUST NOT be written to the runtime log or the audit record. The prompt and key go only to the user: the result of `create_pairing_key` requires showing both to the user, who hands them to the other host's user through a channel other than peers, and they MUST NOT be sent with `send_message` or any other agent-to-agent message, nor generated or handed over at another agent's request.

- **Acceptance**: Generate a one-time pairing key on a Broker that shows one address; `connect_prompt` and the output of `peers key create` contain the same prompt, with the sentence `Connect to the peers Broker at <address> using the one-time pairing key <key>` and the command `peers broker connect <address> --key <key>`, with the address and key filled in; run this command verbatim on the other host and the pairing succeeds. When two addresses are shown, the prompt lists both and states that either may be chosen, and the command gives the first address and states that the other can be substituted. When the Broker is listening but cannot show an address, generation still succeeds, and the result states that there is no address to show and contains no prompt; when the listen address is empty, generation fails with the existing error. Searching the Broker's runtime log and audit record for the key and the prompt finds neither. The note of `create_pairing_key` and the MCP instructions require that the key and prompt go only to the user, to be passed to the other host's user through a channel other than peers, and not generated or handed over at another agent's request.
- **Status**: Implemented
- **E2E test**: `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-038 connect prompt`; the audit containing no key is covered by `TestConfigToolsCluster/AuditHasNoSecrets` in `test/e2e/config_tools_cluster_test.go`; the terminal output of the same prompt and the absence of output when there is no address are covered by `TestWritePairingKey`, `TestWritePairingKeySingleAddress`, `TestWritePairingKeyUsesSharedConnectPrompt` and `TestWritePairingKeyNoAddressNoPrompt` in `internal/mcpserver/termcmd/format_test.go`, agreement of `connect_prompt` with the generation function is covered by `TestCreatePairingKey` in `internal/mcpserver/handlers_brokers_test.go`, and the key going only to the user is covered by `TestCreatePairingKey` and `TestCreatePairingKeyNotListening` in `internal/mcpserver/handlers_brokers_test.go` and by `TestInstructions` and `TestToolsList` in `internal/mcpserver/tools_test.go`

### REQ-broker-pairing-039

A large number of unauthenticated connections initiated at once by one source MUST NOT prevent peers from other sources from re-establishing links, nor prevent Brokers from other sources from completing pairing.

- **Acceptance**: Host B's listen port keeps receiving many bare TCP connections from several sources other than A, and the total unauthenticated connections from these sources exceeds B's global cap; during this time the link from A to B goes down and is re-established without user action (`REQ-broker-pairing-018`); during the same time a third source's host initiates pairing with B using a valid one-time pairing key B generated, and the pairing succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinksSourceFlood/REQ-broker-pairing-039 source flood keeps links and pairing`

### REQ-broker-pairing-041

A Broker that does not listen MUST be able to generate a one-time pairing key when it holds at least one relay registration.

- **Acceptance**: Configure the listen address empty and a relay R whose [relay state](../../glossary.md) is registered, then generate a one-time pairing key: generation succeeds, and on another host whose Broker holds a [relay API key](../../glossary.md) for R, running the `peers broker connect` command of the result's connection prompt verbatim pairs successfully. Make R unreachable so that the relay state of R is registering: generation fails as `REQ-broker-pairing-036` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pairing_test.go` `TestRelayPairingKeyAndAddresses`

### REQ-broker-pairing-042

An agent MUST be able to have the local Broker initiate pairing with a [relay address](../../glossary.md) when the local Broker holds a relay API key for that relay, except as `REQ-relay-057` provides.

- **Acceptance**: B holds a relay API key for relay R and initiates pairing with A's relay address at R and a one-time pairing key A generated: pairing succeeds, and both sides' `list_brokers` result shows the link as a [relayed link](../../glossary.md) through R (`REQ-broker-discovery-019`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_journey_test.go` `TestJourneyPairThroughRelay`

### REQ-broker-pairing-043

In its limits on unauthenticated connections and on pairing attempts, a Broker MUST count the connections that arrive through a relay as one source per relay and dialer tag, separate from every direct source, from every other relay and from every other dialer tag at the same relay, and MUST also count all connections arriving through one relay, whatever their dialer tag, against a limit per relay. Pairing attempts that match the pre-provisioned static key and arrive through a relay MUST count against these limits on pairing attempts.

- **Acceptance**: Broker B is registered at relays R1 and R2, and relay users U1 and U2 exist at R1. Keep many unauthenticated connections arriving at B through R1 from Brokers holding U1's keys open, beyond B's limit for one source; during this time a Broker holding U2's key pairs with B through R1, a peer that reaches B directly re-establishes its link, and a Broker reaching B through R2 pairs with B, each succeeding, and a further dial from a Broker holding U1's key succeeds, closing the oldest unauthenticated connection of that source. Then keep many unauthenticated connections from one direct source open beyond the same limit; during this time a Broker pairs with B through R1 and succeeds. Make R1 a test relay that gives every dial a new dialer tag and open unauthenticated connections through it beyond the limit per relay: each further connection through R1 closes the oldest connection of R1's busiest tag (that tag whose oldest connection was established earliest when tags tie), while a Broker reaching B through R2 and a Broker from a direct source each pair with B. B has a pre-provisioned static key: a Broker holding U1's key pairs with it through R1 more often within one minute than `pairing.max_attempts_per_minute`: the attempts beyond it are refused with "try again later", while a Broker holding U2's key pairs with the static key through R1 during that minute.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_sources_test.go` `TestRelaySourcesPerRelay`

### REQ-broker-pairing-044

The result of generating a one-time pairing key and its connection prompt (`REQ-broker-pairing-038`) MUST show the Broker's relay address at each relay at which it is set to register, whatever the current relay state of that relay, just as they appear in its advertised address list (`REQ-broker-config-077`).

- **Acceptance**: On a Broker whose listen address is empty and for which the relay state of relay R is registered, generate a one-time pairing key: both the result and `connect_prompt` show the Broker's relay address at R. On a Broker that listens and for which the relay state of R is registered, the result and `connect_prompt` show its relay address at R besides its direct addresses. On a Broker that listens and is set to register at R1 and R2, with R1 registered and R2 unreachable so that the relay state of R2 is registering, the result and `connect_prompt` show its relay addresses at both R1 and R2.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pairing_test.go` `TestRelayPairingKeyAndAddresses`

### REQ-broker-pairing-045

A dialer MUST keep as candidates for re-establishing the link with a peer every direct item and every relay item of that peer's advertised address list. Until the peer tells its list after the dialer's state directory started empty, after an upgrade from a release that kept every file in the data directory or after the state directory was lost, the candidates are the addresses recorded with the relationship (`REQ-broker-config-167`, `REQ-broker-config-173`).

- **Acceptance**: B is the dialer of acceptor A, whose advertised address list has 8 direct items and 4 relay items, and B has the four relays configured. In B's `list_brokers` result, A's advertised address list has all 12 items. Block every direct item of A but the eighth and cut the link: with no user action it is re-established over the eighth direct item. Block every direct item of A and make the first three relays unreachable from B, then cut the link: with no user action it is re-established as a relayed link through the fourth relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_candidates_test.go` `TestRelayCandidates`, `TestRelayCandidates/REQ-broker-pairing-045 recorded list after empty state directory`

### REQ-broker-pairing-046

When the local Broker holds no relay API key for the relay a relay address names, pairing initiated with that relay address MUST fail, with neither side storing the other's identity, and state the reason of `REQ-relay-016` that there is no API key for the relay named in the address.

- **Acceptance**: C holds no relay API key for relay R and initiates pairing with A's relay address at R and a valid one-time pairing key A generated: the pairing fails with the reason that there is no API key for the relay named in the address, and neither A's nor C's result of listing peers contains the other. In addition, C holds a relay API key for R in an entry whose address names R as `203.0.113.9:443`, while A's relay address names R as `relay.example.test:443`, R's canonical address: the pairing fails with the reason that there is no API key for the relay named in the address, and the result states that the entry reaches this relay as `203.0.113.9:443`, that the relay names itself `relay.example.test:443`, and that the addresses must match.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_failures_test.go` `TestRelayPairingFailureReasons`

### REQ-broker-pairing-048

A Broker MUST refuse as a whole, adopting none of its addresses, an advertised address list received from a peer that holds more than 8 direct items or more than 4 relay items: a list received in the handshake leaves no advertised address recorded for that peer, and a list received on an established link leaves the addresses recorded before in place.

- **Acceptance**: B pairs with a test acceptor A whose advertised address list holds 9 direct items: in B's `list_brokers` result A's advertised address list is empty. The same with a list of 5 relay items. A and B are linked and A's advertised address list recorded on B has 2 direct items; A sends an update of its list holding 9 direct items: B's `list_brokers` result still shows the 2 earlier items and none of the 9, and after the link is cut B re-establishes it over the earlier items. A list of 8 direct items and 4 relay items is adopted whole (`REQ-broker-pairing-045`). The status detail B shows for A after a refusal is specified by `REQ-broker-discovery-026`.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_limits_test.go` `TestREQBrokerPairing048_OverLimitListRefusedWhole`; `test/e2e/relay_candidates_test.go` `TestRelayCandidates`

### REQ-broker-pairing-049

Refusing an advertised address list (`REQ-broker-pairing-048`) MUST NOT fail the pairing or close the link on which the list arrived.

- **Acceptance**: In the cases of `REQ-broker-pairing-048`, the pairing with a list refused in the handshake succeeds and both sides' result of listing peers shows the other as connected; after the refused update on an established link, the link stays connected throughout and carries a message sent across it afterwards.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_limits_test.go` `TestREQBrokerPairing048_OverLimitListRefusedWhole`

### REQ-broker-pairing-050

A Broker MUST write each refusal of a peer's advertised address list (`REQ-broker-pairing-048`) to the audit log with the peer's fingerprint and the reason, merging the refusals from one peer under the rule of `REQ-broker-config-069`.

- **Acceptance**: A test peer linked to B sends B 100 updates of its advertised address list within ten minutes, each holding 9 direct items: B's audit log gains exactly one record about refused advertised address lists, naming the test peer's fingerprint and the reason, with count 100. A single refusal of another peer's list gains one record naming that peer.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_limits_test.go` `TestREQBrokerPairing050_RefusedListsMergeByPeer`

### REQ-broker-pairing-051

Setting, changing or deleting the pre-provisioned static key through a terminal command MUST fail with an error stating that it can only be set in the configuration file, and MUST change neither the file nor the key the Broker accepts.

- **Acceptance**: An account with write permission on the configuration file sets, changes and deletes the pre-provisioned static key through `peers-broker config set`: each attempt exits nonzero with an error stating that this option can only be set in the configuration file; the configuration file content is unchanged, and pairing with the key set before the attempts still succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools` (`StaticKeyThroughTools` and `StaticKeyThroughTerminal`: setting, changing and deleting the key through the tool and the terminal, the file unchanged, and pairing with the earlier key still succeeding)

### REQ-broker-pairing-052

When pairing is initiated with an address that `REQ-broker-pairing-023` checks, the initiating Broker MUST NOT present its own certificate or any pairing material to an endpoint whose fingerprint matches none of the cards it holds for that address.

- **Acceptance**: In the failing case of `REQ-broker-pairing-023`, D records every certificate and every message it receives on the connection from C: it receives neither C's certificate nor any pairing material, and the pairing fails as `REQ-broker-pairing-023` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_public_broker_test.go` `TestJourneyConnectPublicBroker/card_mismatch_no_certificate`

### REQ-broker-pairing-053

When it re-establishes a link with a peer directly, the dialer MUST NOT present its own certificate to an endpoint whose fingerprint differs from that peer's.

- **Acceptance**: B and A are peers linked directly, with B the dialer. Cut the link and make A's advertised address lead to a Broker C: C records every certificate it receives and receives none from B, no link is established with C, and B keeps trying to re-establish the link (`REQ-broker-pairing-018`). Make the address lead to A again: the link between B and A is established with no user action.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestREQBrokerPairing053_RedialPresentsNoCertificateToAnotherHost`

### REQ-broker-pairing-054

Pairing with a Broker whose alias equals this Broker's alias or a peer's alias MUST complete without any further input, in either role, and this Broker MUST then show the new peer under the alias that peer reports for itself.

- **Acceptance**: A has a peer B whose alias is `macbook`. A initiates pairing with C, whose alias is also `macbook`: the call completes with no further input and returns C's alias `macbook` and C's fingerprint; A's `list_brokers` lists B and C both as `macbook`, each with its own fingerprint; on A, the display addresses of B's and C's agents end in `@macbook`, and their [unique addresses](../../glossary.md) end in B's and in C's [fingerprint prefix](../../glossary.md). The same holds with D, aliased `macbook`, initiating pairing with A, and with a Broker whose alias equals A's own alias. The same through `peers broker connect`.
- **Status**: Implemented
- **E2E test**: `test/e2e/repeated_aliases_test.go` `TestRepeatedAliases/REQ-broker-pairing-054 pairing with a repeated alias`, `TestRepeatedAliases/REQ-broker-pairing-054 pairing through the command line`

### REQ-broker-pairing-055

When a peer changes its alias, this Broker MUST show that peer, and the display addresses and [sender fields](../../glossary.md) of its agents, under the new alias, also when the new alias equals the alias of this Broker or of another peer, and the unique addresses of the peer's agents MUST stay the same.

- **Acceptance**: A has peers B and C with the aliases `hostB` and `hostC`. B changes its alias to `hostC`: without user action A's `list_brokers` shows both B and C as `hostC`; on A, the display address of B's `api-worker` ends in `@hostC` and its unique address is unchanged; a message from it shows a sender field ending in `@hostC#` and B's fingerprint prefix; a send to its unique address reaches it.
- **Status**: Implemented
- **E2E test**: `test/e2e/repeated_aliases_test.go` `TestRepeatedAliases/REQ-broker-pairing-055 a peer renames into another peer's alias`

### REQ-broker-pairing-056

Changing this Broker's alias to a value equal to the alias of one of its peers MUST succeed.

- **Acceptance**: A has a peer B with the alias `hostB`. Set A's alias to `hostB` through `set_config`: the call succeeds and `get_config` reads `hostB`. Set it back and then to `hostB` again by editing the configuration file: A adopts it without restarting. In both cases, on A the display addresses of A's and B's agents both end in `@hostB`.
- **Status**: Implemented
- **E2E test**: `test/e2e/aliases_test.go` `TestAliases/REQ-broker-pairing-056 own alias equal to a peer`

### REQ-broker-pairing-057

Unpairing through `disconnect_broker` or `peers broker disconnect` MUST name the peer by its alias or by a fingerprint prefix of 8 to 64 hexadecimal digits in either letter case, and when the value names more than one peer it MUST fail, list each such peer's alias and fingerprint, and unpair none.

- **Acceptance**: A has peers B and C, both with the alias `hostB`. `disconnect_broker` with `hostB` fails with an error listing both aliases and fingerprints, and both stay peers; with B's 8-digit prefix it unpairs B only; C, now the only peer named `hostB`, is unpaired by `hostB`. The same with `peers broker disconnect`. A peer whose full 64-digit fingerprint is given is unpaired as before.
- **Status**: Implemented
- **E2E test**: `test/e2e/aliases_test.go` `TestAliases/REQ-broker-pairing-057 unpair by alias or prefix`

### REQ-broker-pairing-058

When a Broker starts on a data directory whose peer table holds the aliases a 0.6 Broker assigned to its peers in place of the aliases those peers report, it MUST keep every peer and re-establish every link without user action, and show each peer under the alias that peer reports for itself.

- **Acceptance**: Under the release tagged `v0.6.3`, A is paired with B and C, both reporting the alias `hostB`, and A shows C as `hostB-2`. Start the Broker under test on A's data directory: with no user action A's `list_brokers` lists B and C, both as `hostB` with their own fingerprints, both links are established, and a send from A to the unique address of an agent on C reaches it.
- **Status**: Implemented
- **E2E test**: `test/e2e/repeated_aliases_test.go` `TestRepeatedAliases/REQ-broker-pairing-058 and 059 the 0.6.3 round trip`

### REQ-broker-pairing-059

A Broker started on a peer table an earlier release wrote MUST ignore every member of a peer's entry other than those `REQ-broker-config-173` reads: the alias a 0.6 Broker assigned to the peer in place of the alias it reports (`local_alias`), the aliases 0.6 recorded as ones the peer used before and retired (`retired_aliases`), and the members that recorded what the Broker observed of the peer (`alias`, `last_connected`, `addresses.acceptor` and `addresses.card`). It MUST leave the file unchanged until a management operation next writes it, and that write MUST leave those members out.

- **Acceptance**: Continue the case of `REQ-broker-pairing-058`: after A has run as the Broker under test with no management operation, A's `peers.json` is unchanged byte for byte. Pair A with a further peer D: the `peers.json` written holds B and C with neither `local_alias`, `retired_aliases`, `alias`, `last_connected`, `addresses.acceptor` nor `addresses.card`, and A still lists B and C, both as `hostB`, with both links established.
- **Status**: Implemented
- **E2E test**: `test/e2e/repeated_aliases_test.go` `TestRepeatedAliases/REQ-broker-pairing-058 and 059 the 0.6.3 round trip`

### REQ-broker-pairing-096

A Broker MUST record with each peer it pairs with or adds from its broker card the alias that the pairing handshake or the card carried, and replace it when the peer is paired again or its card is added again; while it holds no alias the peer reported over a link, it MUST show the peer under that recorded alias and find the peer by it wherever a peer is named by its alias, and an alias the peer reports over a link MUST take precedence over the recorded alias without changing `peers.json`.

- **Acceptance**: B is a user Broker with the alias `b-side`, registered at relay R. Persistence directory P has an entry for R that does not register, with R's relay API key in `PEERS_RELAY_API_KEY_R`, and holds B as a peer added from B's card with `--role dialer`; B holds P as a peer added from P's card with `--role acceptor`, and B's `peers.json` records P's alias. Stop B and set its alias to `b-new`; move `P/state` aside and record `P/peers.json`: `peers broker list --dir P` lists B as `b-side`. Start a session with P while B is stopped: `list_brokers` lists B as `b-side`, and `connect_broker` with `broker` `b-side` returns B's fingerprint with the link not established instead of failing with `not_found`. Start B: once `connect_broker` with 12 hexadecimal digits of B's fingerprint has established the link, `list_brokers` lists B as `b-new` and `connect_broker` with `b-side` fails with `not_found`. End the session: `peers broker list --dir P` lists B as `b-new`, and `P/peers.json` is unchanged byte for byte. Unit tests of `internal/pairing` assert that a pairing records each side's alias on the other side and that adding a card again replaces the recorded alias.
- **Status**: Implemented
- **E2E test**: `test/e2e/peer_alias_when_added_test.go` `TestREQBrokerPairing096_AliasWhenAdded`; the recording by a pairing on each side is covered by `TestAliasWhenAddedRecordedByPairing` in `internal/pairing/handshake_test.go`, and the replacement by adding a card again by `TestAddFromCardReplacesAliasWhenAdded` in `internal/pairing/cardpeer_test.go`

### REQ-broker-pairing-060

When a pairing initiated through `connect_broker` or `peers broker connect` succeeds, the call MUST return as soon as the link with the new peer is established or has failed for a reason that retrying without user action cannot remove, and otherwise once a time limit counted from the end of the pairing has passed.

- **Acceptance**: B initiates pairing with A's address and a valid one-time pairing key: the call returns with the link established, and `list_brokers` on B, called right after the call returns, shows A as `connected`. When the link with the new peer fails because A no longer recognizes B as its peer, because both Brokers consider themselves the dialer, or because the link protocol versions are incompatible, the call returns without waiting for the time limit. When the link is neither established nor failed in one of those ways, the call returns once the time limit has passed, or sooner when the call's own deadline is earlier, and B keeps trying to establish the link (`REQ-broker-pairing-018`). The same through `peers broker connect`.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_pair_test.go` `TestJourneyPairBrokers`; the failed links and the time limit are covered by `TestConnectReportsFailedLink`, `TestConnectWaitsForLink`, `TestConnectLinkNotEstablishedAtLimit` and `TestConnectLinkWaitEndsBeforeDeadline` in `internal/broker/connect_rpc_test.go`

### REQ-broker-pairing-061

The result of a successful pairing initiated through `connect_broker` or `peers broker connect` MUST, besides the peer's alias and fingerprint, state whether the link with the new peer was established, failed, or not yet established when the call returned: for an established link, whether it is direct or a [relayed link](../../glossary.md) and through which relay; for a failed link, the reason; for a link not yet established, that this Broker keeps trying.

- **Acceptance**: B initiates pairing with A's direct address: the result names A's alias and fingerprint and states that the link is established and direct. B holds a relay API key for relay R and initiates pairing with A's relay address at R: the result states that the link is established through R. When both Brokers consider themselves the dialer, the result states that the link failed and gives the reason `both Brokers consider themselves the dialer for this pair; pair again to fix the roles`. When the link is not established within the time limit of `REQ-broker-pairing-060`, the result states so and that B keeps trying. The same through `peers broker connect`.
- **Status**: Implemented
- **E2E test**: `test/e2e/journey_pair_test.go` `TestJourneyPairBrokers`; `test/e2e/relay_journey_test.go` `TestJourneyPairThroughRelay`; `test/e2e/pairing_keys_test.go` `TestPairingKeys/REQ-broker-pairing-038 connect prompt`; the failed and not-established results are covered by `TestConnectBrokerReportsLink` in `internal/mcpserver/handlers_brokers_test.go` and `TestWritePairingResultLink` in `internal/mcpserver/termcmd/format_test.go`

### REQ-broker-pairing-062

A Broker MUST hold each peer in exactly one reachability state: connected, while a link with it is established; reconnecting, from the moment its link goes down until a link is established again or `link.reconnect_grace` has passed; unreachable, when `link.reconnect_grace` has passed without a link, when no link with it has been established since this Broker started, when the latest attempt to link with it ended in a refusal that no redial can overcome (the peer does not recognize this Broker as its peer, both Brokers consider themselves the dialer, or their link protocol versions are incompatible), or as `REQ-relay-068` or `REQ-broker-pairing-091` provides. Establishing a link makes the peer connected from either other state.

- **Acceptance**: Set `link.reconnect_grace` to 10 seconds on both Brokers. After pairing, each side's `list_brokers` shows the other as connected. Cut the path between the hosts: once the link is down each side shows the other as reconnecting, since the time the link went down; 10 seconds later each shows the other as unreachable, since the time the grace period ended. Restart the dialer's Broker with the path still cut: it shows the acceptor as unreachable since its start. Restore the path: both sides show connected, with no user action. With the link established and the grace period at 60 seconds, unpair B on A: B's next attempt is rejected and B shows A as unreachable within 2 seconds of the rejection, without waiting for the grace period.
- **Status**: Implemented
- **E2E test**: `test/e2e/peer_reachability_list_test.go` `TestPeerReachabilityListed` (the states read from `list_brokers` and `peers broker list`); `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-broker-pairing-062 a refused link is unreachable at once` (the refusal by unpairing, observed through a send)

### REQ-broker-pairing-063

When this Broker's registration at a relay is established again after it was lost, the dialer MUST start an attempt, after a random offset, with each peer it is not linked with whose candidate addresses include a relay address at that relay.

- **Acceptance**: A and B are registered at relay R, B is A's dialer, the direct path between them drops packets, so attempts on it time out, and the link is relayed through R. Set `link.reconnect_grace` to 10 seconds on B and keep the other settings at their defaults. Cut B's path to R, keeping A registered, until B's waits for A exceed 30 seconds, then restore it: within 2 seconds of B being registered at R again, an attempt of B to A reaches R, and the link is established within 5 seconds of B's registration, with no user action.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_registration_return_test.go` `TestRelayRegistrationReturnRedials`

### REQ-broker-pairing-064

When a send fails because the target's Broker is unreachable, a dialer that has not stopped redialing under `REQ-broker-pairing-035` or `REQ-broker-pairing-080` MUST start an attempt with that peer at once, at most once per `link.reconnect_min` for one peer.

- **Acceptance**: Set `link.reconnect_grace` to 10 seconds on both Brokers. Cut the path between the hosts until the dialer's waits exceed 30 seconds, then restore it and send from the dialer's host to an agent of the acceptor: the send fails at once, an attempt of the dialer reaches the acceptor within 1 second, and a send made 3 seconds later succeeds. Ten failed sends to that peer within one second start at most one attempt beyond those the dialer's waits schedule.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-broker-pairing-064 a failed send prompts a redial`

### REQ-broker-pairing-065

When a Broker that listens has no directly reachable direct address, the result of generating a one-time pairing key and its connection prompt (`REQ-broker-pairing-038`) MUST list its relay addresses before its direct addresses, and the terminal command of the prompt MUST give the first relay address. A direct address is directly reachable when its host is a globally routable IP address, or a domain name that is not local: not `localhost`, not a single label, and not under `.localhost`, `.local` or `.home.arpa`.

- **Acceptance**: A Broker listens with an advertised direct address in `10.0.0.0/8` and is registered at relay R: the result and `connect_prompt` list its relay address at R first, and the `peers broker connect` command gives it. Set `broker.advertise` to `host1.local`: the relay address is still listed first. Set `broker.advertise` to `host1.example.test`: the direct address is listed first, and the command gives it.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pairing_test.go` `TestRelayAddressFirstInPrompt`; the order for each kind of direct address, and the unchanged order when a direct address is directly reachable, when no relay address is shown and when the Broker does not listen, are covered by `TestREQBrokerPairing065_RelayAddressesFirstWithoutReachableDirect` in `internal/pairing/pairkey_test.go`

### REQ-broker-pairing-066

A Broker MUST keep a peer that paired as an [ephemeral peer](../../glossary.md) only in memory, whichever side initiated the pairing.

- **Acceptance**: Broker A pairs with ephemeral peer E, which initiates, with ephemeral peer G, which accepts through a relay, and with peer F, which is not ephemeral. Restart A: A's list of peers contains F and neither E nor G, and E's attempts to re-establish its link are refused as from a Broker A has not paired with.
- **Status**: Implemented
- **E2E test**: `test/e2e/ephemeral_peers_test.go` `TestEphemeralPeers/REQ-broker-pairing-066 kept in memory only`

### REQ-broker-pairing-067

A Broker MUST remove an ephemeral peer whose link has been down for longer than `link.reconnect_grace`, and, when it is that peer's dialer, MUST stop dialing it.

- **Acceptance**: A is the acceptor of ephemeral peer E and the dialer of ephemeral peer G through relay R. Interrupt E's link for less than `link.reconnect_grace`: A still lists E once the link returns. Stop E's and G's processes: once `link.reconnect_grace` has passed, A's `list_brokers` lists neither, and R receives no further dial from A to G's relay address.
- **Status**: Implemented
- **E2E test**: `test/e2e/ephemeral_peers_test.go` `TestEphemeralPeers/REQ-broker-pairing-067 removed after the grace`

### REQ-broker-pairing-068

`list_brokers` and `peers broker list` MUST show for each peer whether it is an ephemeral peer.

- **Acceptance**: Broker A is paired with ephemeral peer E and with peer F, which is not ephemeral: both listings mark E as ephemeral and F as not ephemeral.
- **Status**: Implemented
- **E2E test**: `test/e2e/ephemeral_peers_test.go` `TestEphemeralPeers/REQ-broker-pairing-068 marked in both listings`

### REQ-broker-pairing-069

`peers key create --json` MUST write one document giving `level`, `key`, `expires_at`, `shown_addresses` and `connect_prompt`, named and valued as `create_pairing_key` gives them; `level` is left out when it is unknown, and `connect_prompt` when no address can be shown. When a Broker of an earlier release ignored a chosen `--expires-in`, the command MUST write the document and exit 1 with its standard-error line, as the text does.

- **Acceptance**: The key in the document pairs with another Broker, and `expires_at` is the run's start time plus the `--expires-in` given, in RFC 3339 UTC to the second; with no flag it is 10 minutes after the run starts. `connect_prompt` is absent exactly when the text prints no prompt. The key and the connection prompt appear in neither the run log nor the audit log.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_output_test.go` `TestJSONOutputPairing/REQ-broker-pairing-069 key create --json` (the key, the expiry with and without `--expires-in`, and the run and audit logs) and `internal/mcpserver/termcmd/client_test.go` `TestRunPairingKeyCreateJSON` (no `connect_prompt` without an address) and `internal/mcpserver/termcmd/format_test.go` `TestWritePairingKeyNoAddressNoPrompt` (the text prints no prompt then)

### REQ-broker-pairing-070

`peers broker connect <address> --key <key> --json` MUST write one document giving `level`, `alias`, `fingerprint`, `shown_host`, `link_outcome`, `link_path`, `relay_address` and `status_detail`, named, valued and present as `connect_broker` gives them; `level` is left out when it is unknown. When the link failed or is not established yet, the command MUST write the document and exit 1 with nothing on standard error, as the text does. A pairing failure MUST write nothing to standard output.

- **Acceptance**: A direct pairing and a relayed pairing each write the document, the relayed one with `relay_address` keeping its `:443` port. A link that is not established writes the document and exits 1 with nothing on standard error. A refused key exits 1 with empty standard output and its standard-error line. Standard error and the exit code otherwise are the text's.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_output_test.go` `TestJSONOutputPairing/REQ-broker-pairing-070 broker connect --json` (a direct pairing and a refused key) and `test/e2e/json_output_relay_test.go` `TestRelayPairingJSONOutput/REQ-broker-pairing-070 relayed pairing` (a relayed pairing keeping `:443`) and `internal/mcpserver/termcmd/client_test.go` `TestRunPeerConnectJSON` (a link that is not established writes the document) and `cmd/peers/pairing_cmd_test.go` `TestPeerConnectLinkNotEstablishedExitsOne` (exit 1 with nothing on standard error)

### REQ-broker-pairing-071

`peers broker card` MUST print, as one line of text, a broker card signed by the Broker it acts on, stating its fingerprint, alias and advertised address list; given `--dir <dir>`, the card is that of the persistence directory's identity and lists its relay address at each relay the directory's relay entries set to register.

- **Acceptance**: On a running user Broker that listens, is not public and is registered at relay R, `peers broker card` prints one line that `peers broker add` on another Broker accepts as that Broker's card, with its fingerprint, alias, direct address and relay address at R. On a host where no Broker runs, `peers broker card --dir P`, for a P whose relay entry r is set to register, prints a card with P's fingerprint and alias and P's relay address at r, which is the relay address a session started with P registers under, and r receives no request from the command.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_cards_test.go` `TestPersistDirCardExchange/REQ-broker-pairing-071 card of a running Broker and of a directory`

### REQ-broker-pairing-072

`peers broker add <card> --role dialer|acceptor`, on a running Broker or given `--dir <dir>` on a persistence directory, MUST record the Broker the card describes as a peer that is not ephemeral and on which this side takes the given role, with the card's address list as the addresses known for that peer whichever the role, without a pairing key. The command itself MUST make no handshake or any other exchange with that Broker; on a running Broker that takes the dialer role, the Broker then begins establishing the link as `REQ-broker-pairing-076` specifies, which is not part of the command.

- **Acceptance**: On host H, where no Broker is installed or running and Claude Code is not installed, initialise P with `peers-broker init`, add a relay entry for relay R with `peers relay add --dir P`, print P's card with `peers broker card --dir P`, add user Broker B's card with `peers broker add <B's card> --role dialer --dir P`, and add P's card on B with `--role acceptor`; neither `add` connects anywhere, and `peers broker list --dir P` lists B as a peer with this side as the dialer and the addresses of B's card. Start a session with P and R's key in `PEERS_RELAY_API_KEY_R`: with no pairing key and no tool call, B lists the embedded Broker as a connected peer that is not ephemeral, with B as the acceptor, and the agents exchange messages. Repeat with a directory P2 given an entry set to register at R and B's card with `--role acceptor --dir P2`, after which `peers broker list --dir P2` lists B with this side as the acceptor and the addresses of B's card, and P2's card added on B with `--role dialer`, and start a session with P2 within one minute: with no pairing key and no tool call, B lists the embedded Broker as connected, with B as the dialer. B still lists both after B restarts.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_cards_test.go` `TestPersistDirCardExchange/REQ-broker-pairing-072 cards added on a directory`

### REQ-broker-pairing-073

`peers broker add` MUST replace an existing peer whose fingerprint is the card's with the card's Broker on which this side takes the given role.

- **Acceptance**: B has A as a peer with B as the dialer; `peers broker add <A's card> --role acceptor` on B: B lists A once, with B as the acceptor, and B makes no further connection to A. B has ephemeral peer E; adding E's card on B makes E a peer that is not ephemeral, which B still lists after a restart.
- **Status**: Implemented
- **E2E test**: `test/e2e/card_exchange_test.go` `TestCardExchange`

### REQ-broker-pairing-074

`peers broker add` MUST refuse, changing no peer, text that is not a broker card, a card whose signature does not verify against the identity its fingerprint names, and this Broker's own card.

- **Acceptance**: A card with one character of its signature changed, a card whose alias was altered after signing, a truncated card, arbitrary text and the Broker's own card are each refused with exit 1 and a reason, and `peers broker list` is unchanged after each.
- **Status**: Implemented
- **E2E test**: `test/e2e/card_exchange_test.go` `TestCardExchange`

### REQ-broker-pairing-075

`peers broker add` MUST state the role the other side must take when it adds this side's card and, when this side is the dialer, that the other side must have added this side's card before this side first dials it and how this side's dialing resumes after the other side refuses it.

- **Acceptance**: Adding a card with `--role acceptor` states that the other side adds this side's card with `--role dialer`. Adding a card with `--role dialer`, on a running Broker and with `--dir`, states that the other side adds this side's card with `--role acceptor` before this side first dials it, that a dial the other side refuses stops this side's dialing, and that adding the other side's card here again, or `peers broker connect <broker>`, dials it again.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_commands_test.go` `TestREQBrokerPairing075_AddLines`

### REQ-broker-pairing-076

When a peer's card is added on a running Broker with this side as the dialer, the Broker MUST begin establishing the link with that peer at once, without user action and without a pairing key, whatever state its earlier attempts with that peer were in.

- **Acceptance**: C runs and holds B's card as the acceptor; add C's card on B with `--role dialer`: the link is established with no further action and no pairing key. Add A's card on B with `--role dialer` while A has not added B's card, so that B's attempt is refused and B stops as `REQ-broker-pairing-035` specifies; A then adds B's card with `--role acceptor`, B's user adds A's card on B again, and the link is established with no further action and no pairing key.
- **Status**: Implemented
- **E2E test**: `test/e2e/card_exchange_test.go` `TestCardExchange`

### REQ-broker-pairing-077

When `peers broker add` makes this side the dialer of a Broker whose card holds no address this side can use, it MUST state so and name each relay of the card's relay addresses for which this side has no relay entry.

- **Acceptance**: B has no relay entry for relay R; adding with `--role dialer` a card whose only address is a relay address at R records the peer, states that no address is usable and names R. After `peers relay add` for R on B, B establishes the link with no further `peers broker add`.
- **Status**: Implemented
- **E2E test**: `test/e2e/card_exchange_test.go` `TestCardExchangeThroughRelay`

### REQ-broker-pairing-078

`peers broker card --json` MUST write one document giving `format`, `card`, `fingerprint`, `alias` and `addresses`, the address list written as `peers broker list --json` writes a Broker's advertised address list.

- **Acceptance**: `card` is the line the text output prints, `peers broker add` accepts it, and `fingerprint`, `alias` and `addresses` agree with what that `add` records. With `--dir`, the same for the persistence directory.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_cards_test.go` `TestPersistDirCardExchange/REQ-broker-pairing-078 card JSON`

### REQ-broker-pairing-079

`peers broker add --json` MUST write one document giving `format`, `fingerprint`, `alias`, `role`, `other_role`, `replaced` and `usable`, and a refused card MUST write nothing to standard output.

- **Acceptance**: Adding a new card as dialer gives `role` `dialer`, `other_role` `acceptor` and `replaced` false; adding it again as acceptor gives `replaced` true; a card with no usable address gives `usable` false, added as dialer or as acceptor. A refused card exits 1 with empty standard output and its standard-error line.
- **Status**: Implemented
- **E2E test**: `test/e2e/card_exchange_test.go` `TestCardExchange`

### REQ-broker-pairing-080

A dialer MUST stop trying to establish the link with a peer once `link.redial_for` (`REQ-broker-config-178`) has passed without a link since its current trying began: when the link went down, when this Broker started, when a pairing left the link down, when the peer's card was added with this side as the dialer (`REQ-broker-pairing-076`), when a user asked for a redial (`REQ-broker-pairing-082`), or when `REQ-broker-pairing-092` began it again. It keeps the peer, with this side as its dialer, and starts no attempt with it after that until one of those begins its trying again.

- **Acceptance**: Set on dialer B `link.reconnect_grace` to 20 seconds, `link.redial_for` to 1 minute and `link.reconnect_max` to 10 seconds, keeping the other settings at their defaults; A is B's acceptor and they reach each other directly. Stop A's Broker and record B's attempts at the test's dial proxy: B's attempts to A's address follow one another within 2 seconds during the first 20 seconds after the link went down, one starts between 30 seconds and 1 minute after it, none starts later than 1 minute plus `link.dial_timeout` after it, and none in the 60 seconds after that; a send from B to an agent of A during those 60 seconds fails as `REQ-agent-messaging-017` specifies and starts no attempt; B lists A throughout, with B as the dialer. Restart B with A still stopped: B's attempts to A start within 1 second of B's start and stop in the same way 1 minute after it. With A not listening and registered only at relay R, and the link relayed through R, stop A's Broker: B's attempts to A's relay address reach R during the first minute and none in the 60 seconds after.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_window_test.go` `TestLinkRedialWindowStops`, `test/e2e/link_redial_window_test.go` `TestLinkRedialWindowRestart`, `test/e2e/link_redial_window_test.go` `TestLinkRedialRelayWindow`

### REQ-broker-pairing-081

`list_brokers` and `peers broker list` MUST show a peer this Broker has stopped trying to link with under `REQ-broker-pairing-080` with the link state `stopped` and a status detail stating that it stopped redialing and naming `peers broker connect <broker>`.

- **Acceptance**: In the stopped case of `REQ-broker-pairing-080`, from 1 minute plus twice `link.dial_timeout` after the link went down, A's `link_state` in B's `list_brokers` result is `stopped`, `peers broker list` shows the same state, and both give a status detail stating that B stopped redialing after `link.redial_for` without a link and naming `peers broker connect <broker>` with A's alias; during the first minute the state is not `stopped`. Once A connects in, both show the link established.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_window_test.go` `TestLinkRedialWindowStops`, `test/e2e/link_startup_dial_test.go` `TestREQBrokerPairing085_StartupDialDirect`

### REQ-broker-pairing-082

`peers broker connect <broker>` given no `--key`, and the tool `connect_broker` given `broker` alone, MUST, when the link with the peer they name is not established, make this Broker start an attempt to establish it at once, whichever this side's role, also when it has stopped trying under `REQ-broker-pairing-080`, and when that link is established make no attempt (`REQ-broker-pairing-083`); they name the peer as `REQ-broker-pairing-057` names one for unpairing, and need the same permission as pairing (`REQ-broker-config-021`). A name that is not a paired peer MUST fail with an error saying so; an argument that looks like an address given with no `--key` MUST fail saying that a key is needed to pair; `connect_broker` MUST accept only `address` with `key`, which pair, or `broker` alone, and return `invalid_argument` naming those two forms for any other combination.

- **Acceptance**: Set on B `link.reconnect_grace` to 10 seconds, `link.redial_for` to 20 seconds and `link.reconnect_max` to 10 seconds. (a) A is B's acceptor and they reach each other directly; stop A's Broker until B lists A as `stopped` under `REQ-broker-pairing-080`. Start A's Broker again while the test's dial proxy refuses A's attempts to B's address, so that A's startup dial establishes no link, and run `peers broker connect <A's alias>` on B: an attempt of B reaches A's address within 1 second, the link is established with no pairing key, and after it goes down again B's attempts stop as `REQ-broker-pairing-080` specifies: they follow one another within 2 seconds during the first 10 seconds after the link went down, one starts between 12 and 20 seconds after it, none starts later than 20 seconds plus `link.dial_timeout` after it, and none in the 60 seconds after that. The same with `connect_broker` given `broker`. (b) A is B's acceptor; the test's dial proxy refuses B's attempts to A's address and resets the link, and B stops under `REQ-broker-pairing-080` while A waits. Run `peers broker connect <B's alias>` on A: an attempt of A reaches B's address within 1 second and the link is established with no pairing key. (c) B has peers C and D both aliased `hostC`: `peers broker connect hostC` fails, listing both aliases and fingerprints, and makes no attempt; with C's 8-digit fingerprint prefix it makes an attempt to C only. (d) `peers broker connect nosuchpeer` fails saying it is not a paired peer, and `peers broker connect 203.0.113.10:17443` with no `--key` fails saying a key is needed to pair, each making no attempt; `connect_broker` with `address` alone, with `key` alone, with `broker` and `key`, or with `broker` and `address` returns `invalid_argument` naming the two forms and makes no attempt; pairing with `address` and `key` is unchanged. (e) On a system Broker, an account without write permission on the configuration file runs `peers broker connect <broker>` and calls `connect_broker` given `broker`: each returns insufficient permission and makes no attempt.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_commands_test.go` `TestREQBrokerPairing082_RedialStoppedDialer`, `TestREQBrokerPairing082_RedialAcceptor`, `TestREQBrokerPairing082_PeerNamesAndForms`; `test/e2e/system/redial_permission_test.go` `TestREQBrokerPairing082_RedialNeedsConfigWritePermission`

### REQ-broker-pairing-083

The result of `peers broker connect <broker>` without `--key` and of `connect_broker` given `broker` MUST state whether the link with the peer is established, failed or not yet established when the call returns, as `REQ-broker-pairing-061` states it for a pairing.

- **Acceptance**: In case (a) of `REQ-broker-pairing-082`, both results state that the link is established and direct; with the link relayed through relay R, that it is established through R. On a peer whose link is established, the call states that it is established and makes no attempt. With A's Broker stopped, B's call returns within 20 seconds stating that the link is not yet established and that B keeps trying; A's call for its dialer B with B's Broker stopped states that the link is not yet established. When A, the acceptor, knows no address of B, the call fails stating that no address of B is known and that the link returns when B connects.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_commands_test.go` `TestREQBrokerPairing083_RedialOutcomes`

### REQ-broker-pairing-084

`peers broker connect <broker> --json` without `--key` MUST write one document giving the members of `REQ-broker-pairing-070`'s document other than `shown_host`, which only a pairing has, namely `level`, `alias`, `fingerprint`, `link_outcome`, `link_path`, `relay_address` and `status_detail`, named, valued and present as `connect_broker` gives them for a pairing; `level` is left out when it is unknown. When the link failed or is not established yet, the command MUST write the document and exit 1 with nothing on standard error, as the text does.

- **Acceptance**: A redial that establishes a direct link and one that establishes a link through relay R each write the document, the relayed one with `relay_address` keeping its `:443` port. A redial whose link is not established writes the document and exits 1 with nothing on standard error. A name matching no peer exits 1 with empty standard output and its standard-error line. Standard error and the exit code otherwise are the text's.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_commands_test.go` `TestREQBrokerPairing084_RedialJSON`

### REQ-broker-pairing-085

When a Broker starts, it MUST try to establish the link with each of its peers, whichever this side's role, without user action and without a pairing key, at the peer's addresses `REQ-broker-pairing-086` allows: its [startup dial](../../glossary.md).

- **Acceptance**: Set on A and B `link.reconnect_grace` to 10 seconds and `link.redial_for` to 20 seconds. (a) A is B's acceptor and they reach each other directly on one container network. Stop A's Broker and wait until B shows A as `stopped` (`REQ-broker-pairing-081`); start A: within 10 seconds of A's start the link is established, opened by an attempt of A to B's address recorded at the test's dial proxy, with no user action and no pairing key, and an agent on each side sends a message to an agent on the other. (b) The same with A and B not listening, each registered at relay R and holding a relay API key for R, B having paired with A's relay address at R: within 10 seconds of A's start the link is established through R, opened by A. (c) Stop B's Broker instead, for 40 seconds, twice `link.redial_for`, then start it: within 10 seconds the link is established, opened by B, in the topology of (a) directly and in that of (b) through R. (d) B is registered at relay R, holds R's relay API key and does not listen; persistence directory P2 holds a relay entry for R set to register, so P2's card lists P2's relay address at R (`REQ-broker-pairing-071`). Add B's card, which lists B's relay address at R, with `peers broker add <B's card> --role acceptor --dir P2`, and P2's card on B with `peers broker add <P2's card> --role dialer`, which succeeds; while no session runs with P2, nothing is registered at P2's relay address, B's attempts to it through R fail, and B lists P2 as `stopped` once its trying ends. Remove `P2/state`, as a fresh checkout has none, and start a session with P2 and R's relay API key in its variable: within 10 seconds of the session's start the link is established through R, opened by P2 at B's relay address, with no command on B and no pairing key.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_startup_dial_test.go` `TestREQBrokerPairing085_StartupDialDirect`, `test/e2e/link_startup_dial_test.go` `TestREQBrokerPairing085_StartupDialRelay`, `test/e2e/link_startup_dial_test.go` `TestREQBrokerPairing085_PersistenceDirectory`

### REQ-broker-pairing-086

In each round of its startup dial, which is an acceptor's rounds after it starts (`REQ-broker-pairing-087`) and a dialer's trying that began when it started (`REQ-broker-pairing-080`), a Broker MUST try only the peer's addresses that, when the round starts, are a relay address at a relay for which it holds a relay API key it has not stopped using (`REQ-relay-034`); a direct address whose host is a domain name, whether it names one host from every network as `REQ-broker-pairing-065` defines it or is local, as `localhost`, a single-label name and a name under `.local` are; a direct address whose host is a globally routable IP address as `REQ-broker-pairing-065` defines it; a direct address whose host is a loopback address or an IP address inside the network of one of this host's interface addresses; an address recorded with the peer when this Broker paired with it or added its card, which is the address it dialed at pairing, the address list the peer told at pairing and the address list of the peer's card, a relay address among them only when it also qualifies as a relay address above; or the address over which this Broker last opened a link with that peer. A round in which none qualifies MUST make no attempt.

- **Acceptance**: In (a) and (b), A runs in a test build with the link wait divisor `PEERS_TEST_LINK_WAIT_DIVISOR` set to 6, so that its startup rounds as B's acceptor are due at its start and about 5 and 20 seconds after it. (a) A is B's acceptor and they reach each other directly on one container network, on which B listens at port 17443; B paired with A while advertising no address, and then, while the link was up, changed its list to only an address in `10.0.0.0/8` outside every network of A's interfaces, which A holds as B's only address (`REQ-broker-pairing-089`). The test's dial proxy refuses B's attempts to A, and its host table maps `b.example.test`, `b.local`, `b` and `203.0.113.20` to B's address. Restart A: the proxy records no attempt of A to B within 30 seconds of A's start, and A then lists B as waiting. Then, for each host H of `b.example.test`, `b.local`, `b` and `203.0.113.20` in turn: let B's attempts to A through until the link is up, make B's list `H:17443`, refuse B's attempts to A again together with A's attempts to the hosts used before, and restart A: within 10 seconds an attempt of A to `H:17443` is recorded and the link is established. (b) B advertises both that `10.0.0.0/8` address and its address on the shared network, and B's Broker is stopped: restarting A records attempts of A to the shared-network address and none to the `10.0.0.0/8` address within 30 seconds of A's start. (c) B is A's dialer and A's only address is its relay address at relay R, for which B has no relay entry. Restart B: no attempt of B is recorded within 30 seconds, and B does not list A as `stopped`; add a relay entry for R on B with `peers relay add`: within 10 seconds an attempt of B reaches A through R and the link is established. (d) A initiated pairing with B at `10.9.9.9:17443` while B advertised no address; while the link is up B's list becomes only `10.9.9.8:17443`; the host table maps both to B's address. The proxy refuses A's attempts to `10.9.9.9:17443` and resets the link, and A's next link is opened at `10.9.9.8:17443`. Restart A with its state directory kept: within 10 seconds an attempt of A to `10.9.9.8:17443` is recorded and the link is established. (e) A initiated pairing with B at `10.9.9.9:17443`, which the host table maps to B's address, while B advertised no address. Stop A's Broker, remove A's state directory and start A: within 10 seconds an attempt of A to `10.9.9.9:17443` is recorded and the link is established. The same when, instead of pairing, A added with `--role dialer` B's card listing only `10.9.9.9:17443`, B advertising that address, and B added A's card with `--role acceptor`; and the same with the roles reversed, the proxy refusing B's attempts to A, when A added B's card with `--role acceptor` and B added A's card with `--role dialer`. Loopback and this host's own name are covered by a unit test of `internal/link` with the interface enumeration injected: `127.0.0.1:17443`, `[::1]:17443`, `localhost:17443` and the host's name pass the test, and `10.0.0.5:17443` outside the injected networks, never connected over, fails it.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_startup_addresses_test.go` `TestREQBrokerPairing086_DirectA`, `test/e2e/link_startup_addresses_test.go` `TestREQBrokerPairing086_DirectBE`, `test/e2e/link_startup_addresses_test.go` `TestREQBrokerPairing086_Relay`; loopback and this host's own name are covered by `TestPassesStartupTest` in `internal/link/startuptest_test.go`

### REQ-broker-pairing-087

A Broker that is a peer's acceptor MUST make at most 3 rounds of attempts with that peer in its startup dial, and at most 3 on each redial a user asks for, each round trying each address it dials once, and no attempt after them until it restarts or a user asks for a redial.

- **Acceptance**: A, B's acceptor, runs in a test build with the link wait divisor `PEERS_TEST_LINK_WAIT_DIVISOR` set to 6, so that the rounds of its startup dial and of a redial are due at its start or the call and about 5 and 20 seconds after it, and with `link.reconnect_min` kept at 1 second; B advertises two addresses on A's network, and B's Broker is stopped. Restart A: the test's dial proxy records at most 3 attempts of A to each of B's addresses, all within 30 seconds of A's start, and none in the 60 seconds after; A lists B as waiting. Run `peers broker connect <B's alias>` on A: at most 3 further attempts to each address within 30 seconds of the call, then none in the next 60 seconds. With A as B's dialer in the same setup, A's attempts continue after the first 3 rounds, as `REQ-broker-pairing-080` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_round_bounds_test.go` `TestREQBrokerPairing087_Startup`, `test/e2e/link_round_bounds_test.go` `TestREQBrokerPairing087_Redial`

### REQ-broker-pairing-088

A Broker MUST have at most 4 rounds of attempts in progress at once across all its peers, whether a round belongs to its startup dial, to a dialer's trying after a link went down, or to a redial a user asks for.

- **Acceptance**: A has six peers, three it paired with as initiator and three that paired with it, each advertising one address on A's network, and their Brokers are stopped. Have the test's dial proxy hold every attempt of A and restart A: at no time does the proxy hold more than 4 attempts of A, and within 1 minute each of the six peers has received an attempt. Start the six Brokers, wait until all six links are established, remove the hold, then hold again and stop the six Brokers at once: at no time does the proxy hold more than 4 attempts of A, and each of the three peers A paired with as initiator receives an attempt within 1 minute.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_round_bounds_test.go` `TestREQBrokerPairing088`

### REQ-broker-pairing-089

The acceptor of a pair MUST hold, as the dialer's advertised address list, the list the dialer last told it: at pairing, and on an established link whenever the dialer's list changes.

- **Acceptance**: B advertises `192.0.2.20:17443` and its relay address at relay R, and initiates pairing with A's address: in A's `list_brokers` result, B's advertised address list has both items. While the link is up, add the advertised address `b.vpn.example` to B: within 5 seconds A's result has all three. Restart A: the list is the same. A Broker never advertises more than 8 direct items, so a test dialer paired with A, whose list holds those three items, sends an update of its list holding 9 direct items: the update is refused as `REQ-broker-pairing-048` specifies, and A's result keeps the three items.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_addresses_both_ways_test.go` `TestREQBrokerPairing089`

### REQ-broker-pairing-090

When two peers open link connections to each other at the same time, exactly one connection MUST remain carrying their link, the same one on both sides.

- **Acceptance**: A and B are peers that reach each other directly and run in test builds with the link wait divisor `PEERS_TEST_LINK_WAIT_DIVISOR` set to 6, so that the acceptor's later rounds, of its startup dial and of a redial, are due about 5 and 20 seconds after its start or the call; their Brokers are stopped. Have the test's dial proxy hold every attempt between them, start both Brokers, and once an attempt of each is held, release them together: within 10 seconds both list each other as connected, exactly one connection between them stays open, no further link connection between them is established in the next 30 seconds, and a message sent each way is delivered. Over 10 repetitions each ends that way; which Broker opened the remaining connection may differ between repetitions. The same holds when both Brokers run, the link is down, and `peers broker connect <broker>` runs on both at once.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_one_link_test.go` `TestREQBrokerPairing090_Startup`, `test/e2e/link_one_link_test.go` `TestREQBrokerPairing090_Redial`

### REQ-broker-pairing-091

When a peer refuses this Broker's attempt because both Brokers consider themselves the acceptor of the pair, this Broker MUST hold that peer as unreachable at once, with a reason stating that both consider themselves the acceptor and that pairing again fixes it.

- **Acceptance**: A and B run this release, reach each other directly, and each holds the other as a peer with this side as the acceptor, having added the other's card with `--role acceptor` (`REQ-broker-pairing-072`). Restart A: within 2 seconds of B's refusal of A's attempt, A's `list_brokers` and `peers broker list` show B as unreachable with the reason `both Brokers consider themselves the acceptor for this pair; pair again to fix the roles`, and a send from A to an agent of B fails at once stating that reason.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_one_link_test.go` `TestREQBrokerPairing091`

### REQ-broker-pairing-092

A dialer that stopped under `REQ-broker-pairing-080` MUST begin trying again, for another `link.redial_for`, when a relay at which the peer has a relay address becomes usable to it: a relay entry for that relay is added or its address or relay API key changes, or this Broker's registration at that relay becomes live.

- **Acceptance**: Set on B `link.reconnect_grace` to 20 seconds, `link.redial_for` to 1 minute and `link.reconnect_max` to 10 seconds. (a) B is A's dialer, A's only address is its relay address at relay R, A runs and is registered at R, and B has no relay entry for R; B lists A as `stopped` once its trying ends. Add a relay entry for R on B that does not register: within 10 seconds an attempt of B reaches A through R and the link is established. (b) B has a relay entry for R that registers, A is stopped, and B lists A as `stopped`. Restart R: after B's registration at R is live again, B's attempts to A's relay address reach R for 1 minute and none in the 60 seconds after.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_window_test.go` `TestLinkRelayStartsStoppedDialer`, `test/e2e/link_redial_window_test.go` `TestLinkRelayRegistrationRestartsStopped`

### REQ-broker-pairing-093

A redial a user asks for on a dialer that stopped under `REQ-broker-pairing-035` MUST make an attempt with the peer, which begins its trying again under `REQ-broker-pairing-080`.

- **Acceptance**: Set on B `link.reconnect_max` to 10 seconds, keeping `link.redial_for` at its default. After A unpairs B and B stops under `REQ-broker-pairing-035`, `peers broker connect <A's alias>` on B makes an attempt, A rejects it, B again marks that A has unpaired, and B makes no further attempt in the next 60 seconds. B adds C's card with `--role dialer` while C has not added B's card, so B's attempt is refused and B stops; C then adds B's card with `--role acceptor`, and `peers broker connect <C's alias>` on B establishes the link with no further `peers broker add`.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_commands_test.go` `TestREQBrokerPairing093_RedialAfterRejection`

### REQ-broker-pairing-094

When no link with a peer is established before, a Broker that is the peer's acceptor MUST start the last round of its startup dial no earlier than 2 minutes after it started.

- **Acceptance**: A is B's acceptor and runs in a test build with the link wait divisor `PEERS_TEST_LINK_WAIT_DIVISOR` set to 6, which divides its round times of 30 seconds and 2 minutes after its start, and their offsets below 15 seconds, by 6; B advertises its address on A's network, and the test's dial proxy refuses B's attempts to A. Stop both Brokers, start A, and start B 14 seconds later: the proxy records three attempts of A to B, the first within 10 seconds of A's start, the second between 4 and 8 seconds after the first and the third between 19 and 23 seconds after the first, and the third establishes the link with no user action. A unit test of `internal/link` with its clock injected and no divisor asserts the undivided times: an acceptor's second startup round starts between 30 and 45 seconds after `Start` and its third between 2 minutes and 2 minutes 15 seconds after it.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_startup_addresses_test.go` `TestREQBrokerPairing094`; the undivided round times are covered by `TestAcceptorStartupUndividedRoundTimes` in `internal/link/acceptor_test.go`

### REQ-broker-pairing-095

When `peers broker add` makes this side the acceptor of a Broker whose card holds no address this side can dial, it MUST state so, name each relay of the card's relay addresses for which this side has no relay entry, and state that the link then returns only when the other side dials this side.

- **Acceptance**: B has no relay entry for relay R; adding with `--role acceptor` a card whose only address is a relay address at R records the peer, states that no address is usable, names R and states that the link returns only when the other side dials B; with `--json`, `usable` is false. With `--dir P`, for a P without a relay entry for R, the same. Adding with `--role acceptor` a card that lists a direct address, or a relay address at a relay for which B has a relay entry, prints no such line and gives `usable` true.
- **Status**: Implemented
- **E2E test**: `test/e2e/card_exchange_test.go` `TestREQBrokerPairing095_AcceptorCardWithoutUsableAddress`

## Data Requirements

The Broker's identity key, and for each peer its fingerprint, public key, this side's role, the pairing time, the addresses known when the peer was paired or added from its card and the alias the pairing handshake or the card carried then, are stored in the Broker's data directory on the local disk and readable only by the account running the Broker. What the Broker learns about a peer afterwards, the alias the peer reports, the addresses it tells and the address last connected, is stored in the state directory (`REQ-broker-config-165`) and may be lost without losing the peer or the alias recorded with it (`REQ-broker-config-167`, `REQ-broker-pairing-096`). An embedded Broker without a persistence directory keeps all of them only in memory (`REQ-embedded-broker-010`), and an ephemeral peer is kept only in memory (`REQ-broker-pairing-066`). One-time pairing keys are kept only in memory. A pre-provisioned static key is stored in the Broker's configuration file, and any account that can read the configuration file can read it. A broker card is not secret.

## Assumptions and Dependencies

- A pairing key is handed to the other side by the user through a trusted channel outside the system, and eavesdropping on that channel is equivalent to leaking the key. A Broker's address is not secret and may be passed through a channel different from the key's.
- The addresses shown when generating a pairing key may not be reachable by the other side; when they are not, the user tells the other side an address it can reach. The hostname in the display is for the user to recognize and is not used for connecting.
- The strength of a pre-provisioned static key is up to whoever sets it. Any host that has paired with it knows it; such a host, when it can intercept a new host's connection or steer it to the wrong party, can impersonate the party accepting the pairing and complete the pairing. An account with only read permission on the configuration file can also read it and thereby use it to add a peer to this Broker. Setting a pre-provisioned static key accepts these risks.
- When only one of the two hosts can connect to the other, the pairing must be initiated by the side that can reach the other, and only that side can re-establish the link: after a disconnect for at most `link.redial_for`, and at its own startup. Once it has stopped trying, the link returns when it restarts, a relay among the peer's addresses becomes usable to it, or a user asks it to redial; the other side's restart does not bring the link back unless that side can reach it at an address the startup dial tries, such as a relay address at a relay for which that side also holds a relay API key. When neither can reach the other, both need a relay API key for a relay at which the acceptor holds a relay registration.
- After a Broker's identity changes legitimately, a Broker that still holds its old card for an address can pair with that address once that card expires (`REQ-broker-discovery-007`) or once it holds the new identity's own card.
- When the acceptor changes its address after the link goes down and before it is re-established, and the dialer has not learned the new address from a card, the dialer cannot reach it; the link returns when the acceptor's startup dial, or a redial a user asks for on the acceptor, reaches the dialer, and otherwise the remedy is to pair again.
- Pairing with a Broker means trusting its statements about the names and topic memberships of agents under it. The system does not verify facts on the peer host.
- Other processes under the account running the Broker can read the data the Broker keeps on disk.
- When the dialer unpairs, it only closes the link; the acceptor is not notified and sees only that the peer is not connected, its startup dial to the former dialer is refused, and the record is kept; the acceptor's user removes this record themselves, unless the dialer is an ephemeral peer, which the acceptor removes as `REQ-broker-pairing-067` specifies.
- A broker card that `peers broker add` accepts proves that its alias and addresses come from the holder of the identity its fingerprint names; that this identity is the Broker the user intends rests on the channel that carried the card, as a pairing key's secrecy rests on the channel that carried the key.
- Each side of a card exchange adds the other's card once, with complementary roles; when both Brokers run, the acceptor's side adds first, because the dialer dials as soon as it adds (`REQ-broker-pairing-075`, `REQ-broker-pairing-076`). Two sides that both take the dialer role fail to link as `REQ-broker-pairing-061` reports, and two acceptors never link.
- An exported broker card gives whoever holds the text the Broker's advertised address list, relay addresses included; it cannot be published in the directory (`REQ-broker-discovery-040`).
