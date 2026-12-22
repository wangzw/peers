# Broker discovery

## Problem Statement

When a user wants to connect to a [Broker](../../glossary.md), they need to know which Brokers are on the network and whether each can be reached. At the same time, a Broker that does not want to be known must not be propagated merely because it paired with someone.

## Scope

This document covers a Broker being public or not, the propagation and expiry of cards within the connected network, and the listing and status of known Brokers: whether `list_brokers` shows a peer's link as direct or relayed and through which [relay](../../glossary.md), the [relay state](../../glossary.md) and the detail of each configured relay that `list_brokers` and the Relays table of `peers-broker status` show, what `peers broker list` shows about other Brokers, the status detail `list_brokers` and `peers broker list` show for a peer whose re-establishment attempt a relay joined to another endpoint or refused because of a limit, or whose advertised address list this Broker refused, when a Broker counts as connectable through a [relay address](../../glossary.md), when a card counts as invalid because of the number of its addresses, the audit record of such a card, and the machine-readable `--json` output of `peers broker list`.

### Out of Scope

- Propagation of agents and rosters, which [Topic](prd-topics.md) specifies.
- Actively probing whether a Broker is reachable to decide its status under `REQ-broker-discovery-013`. The direct probe of a [relayed link](../../glossary.md) (`REQ-relay-015`) does not affect that status.
- Automatically initiating pairing based on discovery results.
- Showing configured relays and their relay states in `peers broker list`; the Relays table of `peers-broker status` shows them (`REQ-broker-discovery-020`).

## Actors

| Actor | Authority |
|---|---|
| User | Decides whether the local Broker is public, and lists the Brokers the local Broker knows with `peers broker list`. |
| agent | Lists every Broker the local Broker knows and their status. |
| Peer | Passes to this Broker the cards it holds. |

## Functional Requirements

### REQ-broker-discovery-001

A Broker that is not explicitly set public in configuration MUST be not public.

- **Acceptance**: Brokers A and B started with the default configuration are paired, and C is connected to B with no link to A; C's result of listing known Brokers does not contain A.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryPrivateByDefault`

### REQ-broker-discovery-002

Once set public, a Broker MUST publish a card whose content is its fingerprint, alias and advertised address list, and the list may be empty.

- **Acceptance**: After it is set public, the result of a Broker with no link to it listing known Brokers contains it, with the fingerprint, alias and advertised address list matching its actual values; for a public Broker whose listen address is configured empty and that has no relay configured, its advertised address list in the result is empty.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`; `test/e2e/discovery_test.go` `TestDiscoveryPublicWithoutListen`

### REQ-broker-discovery-003

A public Broker's card MUST reach every Broker in the connected network, not only its peers.

- **Acceptance**: A is connected to B, B to C and C to D, with no links among the other pairs; after A is set public, D's result of listing known Brokers contains A.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`; `test/e2e/journey_public_broker_test.go` `TestJourneyConnectPublicBroker/main`

### REQ-broker-discovery-004

A Broker MUST NOT pass any information about another non-public Broker to a Broker other than that Broker's peers.

- **Acceptance**: Non-public A is connected to B and B to C, with no link between A and C; neither the return result of any tool on C nor C's log shows A's fingerprint, alias or advertised address.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryPrivateByDefault`

### REQ-broker-discovery-005

A non-public Broker MUST likewise be able to learn the cards of other Brokers in the connected network.

- **Acceptance**: Non-public A is connected to B, and B holds the card of public Broker C; A's result of listing known Brokers contains C.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryPrivateBrokerLearnsCards`

### REQ-broker-discovery-006

A Broker MUST reject cards whose content a forwarding Broker has altered, and cards not published by the Broker the card names.

- **Acceptance**: A peer passes a card whose advertised address list was altered, and a card that uses another's fingerprint; the receiver's result of listing known Brokers does not contain either card.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryRejectsTamperedCards`

### REQ-broker-discovery-007

A card's validity period MUST be 7 days, counted from its publication or most recent renewal.

- **Acceptance**: A card still appears in other Brokers' results on the sixth day after publication; the publisher then stays offline, and on the eighth day the card no longer appears.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_expiry_test.go` `TestCardExpiresAfterSevenDays`

### REQ-broker-discovery-008

An online public Broker MUST renew its card once a day.

- **Acceptance**: A public Broker stays online for 10 days, and during this time its card always appears in other Brokers' results.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_expiry_test.go` `TestCardRenewedDaily`

### REQ-broker-discovery-009

After a Broker changes from public to not public, its card MUST disappear within 60 seconds from the known-Broker results of the Brokers continuously connected to it, and MUST NOT reappear because another Broker still holds the old card. A Broker not connected to it at the time is not covered by this and receives the revocation only after it reconnects and reconciles.

- **Acceptance**: After A becomes public its card reaches C; A changes to not public, and after 60 seconds C's result no longer contains A; then a Broker holding A's old card is reconnected to the network, and C's result still does not contain A.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryRevokeWithin60s`

### REQ-broker-discovery-010

A Broker MUST NOT accept cards from a source other than a peer.

- **Acceptance**: An unpaired Broker cannot make any card appear in this Broker's result of listing known Brokers.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryRejectsUnpairedSource`

### REQ-broker-discovery-011

The number of records the directory keeps MUST have a configurable cap. After the cap is reached, a card passed by a Broker that has no card yet MUST be rejected, and renewal of stored cards is unaffected.

- **Acceptance**: Set the cap to 3 and have a peer pass 5 distinct valid cards; this Broker's result of listing known Brokers contains 3 of them; when renewals of these 3 cards arrive they are accepted, and they remain in the result past their original validity period.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_expiry_test.go` `TestDirectoryTotalLimitKeepsRenewals`

### REQ-broker-discovery-012

An agent MUST be able to list every Broker the local Broker knows, including all peers and the non-peers whose cards this Broker holds. Each entry gives that Broker's advertised address list; for a peer, it also states whether this side is its dialer or its acceptor.

- **Acceptance**: This Broker has two non-public peers, one paired by this side and the other having paired with this side; this Broker also holds a non-peer's card. The result contains all three Brokers, each entry carrying that Broker's advertised address list, empty for one whose advertised address is unknown; the peer paired by this side is marked as this side being the dialer, and the peer that paired with this side is marked as this side being the acceptor.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-discovery-012 peers listed` covers peers and roles; the non-peer card half is covered by `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`.

### REQ-broker-discovery-013

Each listed Broker MUST be marked with exactly one status: connected, connectable or not directly reachable. Connected means there is currently a link to it; connectable means there is currently no link and at least one usable advertised address of it is known; not directly reachable means there is currently no link and no usable advertised address of it is known. A direct address is usable; which relay addresses are usable is specified by `REQ-broker-discovery-021`.

- **Acceptance**: Construct Brokers for each of these situations, and the status in the result corresponds one-to-one with the situation.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-discovery-013 three statuses`

### REQ-broker-discovery-014

Each listed Broker MUST be marked as to whether it is currently a peer of this Broker.

- **Acceptance**: The Brokers marked as peers in the result exactly match this Broker's current peers; after unpairing, that Broker is no longer marked as a peer.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-discovery-014 peer flag` covers peers; the non-peer half is covered by `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`.

### REQ-broker-discovery-015

The number of records accepted over one peer MUST have a separate configurable cap, so that a single peer cannot fill the directory.

- **Acceptance**: Set the directory cap to 10 and the per-peer cap to 4; one peer passes 10 valid records and only 4 are accepted, and cards passed later by another peer are still accepted.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryPerLinkLimit`

### REQ-broker-discovery-016

After a public Broker's advertised address list changes, it MUST republish its card so that other Brokers in the connected network get the new list.

- **Acceptance**: Public Broker A is connected to B and B to C, with no link between A and C; without restarting A, the address A reads for the interface carrying its default route changes from `198.51.100.4` to `198.51.100.9`, and afterward A's advertised address list in C's result of listing known Brokers becomes `198.51.100.9:17443`.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_address_test.go` `TestCardFollowsAddressChange`

### REQ-broker-discovery-017

When a card contains an address kind this Broker does not recognize, the Broker MUST ignore that address and still accept and propagate the card, and the remaining addresses in the card remain usable.

- **Acceptance**: B is connected to C; B's peer A passes a valid card whose advertised address list contains one item of an address kind B does not recognize and one `198.51.100.4:17443`. B's result of listing known Brokers contains the card's publisher with an advertised address list of `198.51.100.4:17443` and a status of connectable; C's result of listing known Brokers likewise contains the publisher.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryUnknownAddressKind`

### REQ-broker-discovery-018

When a card contains a direct address item written in a nonconforming way, this Broker MUST ignore that address item and still accept and propagate the card, and the remaining addresses in the card remain usable.

- **Acceptance**: B is connected to C; B's peer A passes a valid card whose advertised address list contains one address with an ESC character and one `198.51.100.4:17443`. B's result of listing known Brokers contains the card's publisher with an advertised address list of only `198.51.100.4:17443`; C's result of listing known Brokers likewise contains the publisher.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryMalformedDirectAddress`; unit tests `TestValidDirectAddr` in `internal/directory/validate_test.go` and `TestBrokersSkipsMalformedDirectAddresses` in `internal/directory/views_test.go`

### REQ-broker-discovery-019

For each connected peer, `list_brokers` MUST show whether the link is direct or relayed and, for a relayed link, through which relay.

- **Acceptance**: Broker A is linked to peer B directly and to peer C through relay R: in A's `list_brokers` result, B is shown as direct and C as relayed through R. After the link with C moves to a direct connection as `REQ-relay-015` specifies, it shows C as direct.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`

### REQ-broker-discovery-020

`list_brokers`, in the `relays` item of its result, and `peers-broker status`, in its Relays table, MUST show the relay state of each relay configured on this Broker as exactly one of registered, registering, registration failed and registration off.

- **Acceptance**: Configure five relays on one Broker, R1 to R4 set to register and R5 with registration off (`REQ-broker-config-073`): R1 reachable and accepting the Broker's [relay API key](../../glossary.md), R2 unreachable, R3 rejecting the key, and R4 a test relay that ends the [relay registration](../../glossary.md) the Broker currently uses and states that it was superseded. The `relays` item of `list_brokers` and the Relays table of `peers-broker status` show R1 as registered, R2 as registering, R3 as registration failed, R4 as registration failed and R5 as registration off, and no other relay state value appears in either. Restart the Broker with R2 still unreachable: R2 is shown as registering.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_states_test.go` `TestRelayStatesShown`

### REQ-broker-discovery-021

A relay address MUST count as a usable advertised address under `REQ-broker-discovery-013` exactly when this Broker holds a relay API key for that relay.

- **Acceptance**: A Broker with no link whose only known advertised address is a relay address at relay R is marked connectable when this Broker holds a relay API key for R, and not directly reachable when it holds none.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_cards_test.go` `TestREQBrokerDiscovery021_RelayAddressUsableWithKey`

### REQ-broker-discovery-022

For a relay whose relay state is registering or registration failed, `list_brokers` in the `relays` item and `peers-broker status` in the Relays table MUST show, in a detail separate from the relay state, the reason for the latest failure of the relay registration, naming the limit for a limit refusal and the cause for a key refusal, and, while the Broker waits before its next attempt, until when it waits.

- **Acceptance**: Build one case per reason, each with relay R set to register: R unreachable; R not speaking relay protocol version 2; R presenting a certificate the Broker cannot verify (`REQ-relay-006`); R presenting a self-signed certificate with the trust control off; R not knowing the key; R holding the key as revoked; R's relay user of the key disabled; R refusing the registration because the relay user's limit on registrations is exceeded (`REQ-relay-024`); R ending the registration the Broker currently uses and stating that it was superseded by another registration under the same identity, with R a test relay; R naming itself by a canonical address other than the entry's address (`REQ-relay-080`); R sending a value of a form the Broker does not accept (`REQ-relay-107`). The relay state of R is registering for the first four cases, the limit case and the value case, and registration failed for the three key cases, the superseded case and the address case. In each case the detail states that case's reason, distinguishable from every other case; the limit case names the limit and its value, the self-signed case names `peers relay change <name> --trust-self-signed`, the address case names both addresses, and while the Broker waits the detail states until when. The detail is text for people; the check is that each reason is stated, not that the text matches a fixed string.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_states_test.go` `TestRelayRegistrationFailureDetails`

### REQ-broker-discovery-023

For a relay whose relay state is registration off, `list_brokers` in the `relays` item and `peers-broker status` in the Relays table MUST show in its detail the reason for the latest failure of dialing through that relay, until a dial through that relay succeeds or that relay's entry in the configuration changes.

- **Acceptance**: Relay R has registration off, and the direct path from this Broker to a peer whose advertised address list has a relay address at R is blocked. While R is unreachable, the dial through R fails, and the detail of R in the `relays` item of `list_brokers` and in the Relays table of `peers-broker status` states that R is unreachable. Make R reachable: once a dial through R succeeds, the detail of R is empty. Make R unreachable again until the detail states the failure, then change R's entry in the configuration file while keeping registration off: the detail of R is empty.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_stopped_test.go` `TestRelayDialDetails`

### REQ-broker-discovery-024

When the dialer's latest attempt to re-establish the link with a peer through a relay reached an endpoint that is not that peer, that peer's `status_detail` in `list_brokers` and its status detail in `peers broker list` MUST state that the endpoint reached through the relay is not the Broker the address names.

- **Acceptance**: B and A are peers linked through relay R, with B the dialer. A test relay joins B's next attempt to re-establish the link to a different Broker C (the setup of `REQ-relay-004`). A's `status_detail` in B's `list_brokers` result and A's status detail in B's `peers broker list` state that the endpoint reached through the relay is not the Broker the address names, and A's status is not connected.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`

### REQ-broker-discovery-025

For a relay with registration off through which the Broker has stopped dialing (`REQ-relay-034`), `list_brokers` in the `relays` item and `peers-broker status` in the Relays table MUST state in the relay's detail that dialing through that relay has stopped because the relay rejected the API key.

- **Acceptance**: Relay R has registration off and rejects the Broker's relay API key, and the direct path from the Broker to a peer whose advertised address list has a relay address at R is blocked. After a dial through R is refused, the relay state of R in the `relays` item of `list_brokers` and in the Relays table of `peers-broker status` is registration off (`REQ-relay-034`), and the detail of R in both states that dialing through R has stopped and that R rejected the API key. Change R's entry in relays.yaml to an API key R accepts, keeping registration off: the detail of R is empty.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_stopped_test.go` `TestRelayDialDetails`

### REQ-broker-discovery-026

When this Broker has refused a peer's advertised address list (`REQ-broker-pairing-048`), that peer's `status_detail` in `list_brokers` and its status detail in `peers broker list` MUST state that the peer's advertised address list exceeded the limit and was not adopted.

- **Acceptance**: B pairs with a test acceptor A whose advertised address list holds 9 direct items: A's `status_detail` in B's `list_brokers` result and A's status detail in B's `peers broker list` state that A's advertised address list exceeded the limit and was not adopted. With A and B linked and A's list within the limits, A sends an update holding 5 relay items: A's detail in both outputs states the same.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_limits_test.go` `TestREQBrokerPairing048_OverLimitListRefusedWhole`

### REQ-broker-discovery-027

A Broker MUST treat a card whose advertised address list holds more than 8 direct items or more than 4 relay items as it treats a card that fails signature verification, neither storing, forwarding nor listing it.

- **Acceptance**: B is connected to C; B's peer A passes a validly signed card whose advertised address list holds 9 direct items, and another validly signed card from a different publisher whose list holds 5 relay items. Neither B's nor C's result of listing known Brokers contains the publisher of either card. A validly signed card whose list holds 8 direct items and 4 relay items is listed by B and by C with all 12 items.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_limits_test.go` `TestREQBrokerDiscovery027_OverLimitCardInvalid`

### REQ-broker-discovery-028

When the dialer's latest attempt to re-establish the link with a peer through a relay was refused by the relay for a limit, for a used-up traffic quota or because the relay is full, that peer's `status_detail` in `list_brokers` and its status detail in `peers broker list` MUST state the relay's reason, naming the limit when it is one of the dialer's own relay user.

- **Acceptance**: B is the dialer of peer A, the direct path between them is blocked and the link is relayed through R. With B's relay user at R at its limit on [relayed connections](../../glossary.md), cut the link: A's `status_detail` in B's `list_brokers` result and A's status detail in B's `peers broker list` state that the relay refused because this relay user exceeded a limit, naming the limit and its value (`REQ-relay-016`). With A's relay user at R at its limit instead, cut the link: A's detail in both states that the relay cannot join the connection at this time, and names neither A's relay user nor the limit. With B's relay user at R at its traffic quota (`REQ-relay-099`), cut the link: A's detail in both states that the relay refused because this relay user's traffic quota is used up, and when the period ends (`REQ-relay-016`); this case is built once the quota is implemented. With R at `relay.max_relayed_connections`, cut the link: A's detail in both states that the relay is full. In each case A's status is not connected. The detail is text for people; the check is that each reason is stated, not that the text matches a fixed string.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits` (the relay-full case answers with the scripted relay's refusal; the relay's own count is proven by `test/e2e/relayreg/admission_test.go` `TestREQRelay090_RelayFull`); the traffic quota case is built with `REQ-relay-099`

### REQ-broker-discovery-029

A Broker MUST write each card it treats as invalid under `REQ-broker-discovery-027` to the audit log with the card's publisher as the source and the reason, merging such cards from one publisher under the rule of `REQ-broker-config-069`.

- **Acceptance**: B's peer A passes B 100 validly signed cards of one publisher P within ten minutes, each holding 9 direct items: B's audit log gains exactly one record about invalid cards, naming P's fingerprint, not A's, and the reason, with count 100. A single such card of another publisher gains one record naming that publisher.
- **Status**: Implemented
- **E2E test**: `test/e2e/address_limits_test.go` `TestREQBrokerDiscovery029_InvalidCardsMergeByPublisher`

### REQ-broker-discovery-030

`peers broker list` MUST show for each peer the link state that `list_brokers` gives for it.

- **Acceptance**: Broker B has three peers: A1 with an established link, A2 for which B is the dialer and whose link is down, and A3 for which B is the acceptor and whose link is down. For each of them, `peers broker list` shows the same link state as the `link_state` of that peer in B's `list_brokers` result taken at the same time: established for A1, backoff for A2 while B waits between attempts, and waiting for A3.
- **Status**: Implemented
- **E2E test**: `test/e2e/status_division_test.go` `TestStatusAndBrokerListDivision/REQ-broker-discovery-030 broker list shows each peer's link state`

### REQ-broker-discovery-031

For each connected peer, `peers broker list` MUST show whether the link is direct or relayed and, for a relayed link, through which relay.

- **Acceptance**: Broker A is linked to peer B directly and to peer C through relay R: in A's `peers broker list` output, B is shown as direct and C as relayed through R. After the link with C moves to a direct connection as `REQ-relay-015` specifies, it shows C as direct.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`

### REQ-broker-discovery-032

`peers broker list` MUST show for each listed Broker the status detail that `list_brokers` gives for it in `status_detail`.

- **Acceptance**: Build a peer that has unpaired this Broker (`REQ-broker-pairing-035`) and each case of `REQ-broker-discovery-024`, `REQ-broker-discovery-026` and `REQ-broker-discovery-028`: in each, the detail `peers broker list` shows for that peer states the same reason as its `status_detail` in `list_brokers`. A listed Broker whose `status_detail` is empty is shown with no detail.
- **Status**: Implemented
- **E2E test**: `test/e2e/status_division_test.go` `TestStatusAndBrokerListDivision/REQ-broker-discovery-032 broker list shows each peer's status detail` (the unpaired and empty-detail cases); `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint` (`REQ-broker-discovery-024`); `test/e2e/address_limits_test.go` `TestREQBrokerPairing048_OverLimitListRefusedWhole` (`REQ-broker-discovery-026`); `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits` (`REQ-broker-discovery-028`)

### REQ-broker-discovery-033

`peers broker list` MUST list every peer with its status to an account without read permission on the Broker's configuration file.

- **Acceptance**: A system Broker is paired with peers P1 and P2, and P2 is then made unreachable. An account without read permission on the Broker's configuration file runs `peers broker list`: the output lists P1 with a status of connected and P2 with a status other than connected.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/peer_list_access_test.go` `TestREQBrokerDiscovery033_PeerListWithoutConfigRead`

### REQ-broker-discovery-034

`peers-broker status` MUST show its Relays table in full to every account that can use the Broker, also to an account without read permission on the Broker's configuration file or relays.yaml.

- **Acceptance**: On a system Broker with relays R1 and R2 configured, an account without read permission on the Broker's configuration file or relays.yaml runs `peers-broker status`: the Relays table lists R1 and R2 with the same relay state and detail as the output of `peers-broker status` run by an account with read permission. Neither output contains the relay API key of R1 or R2 (`REQ-broker-config-076`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_status_test.go` `TestREQBrokerDiscovery034_SystemBrokerRelays`

### REQ-broker-discovery-035

`list_brokers` MUST give each peer its reachability state (`REQ-broker-pairing-062`) as one of `connected`, `reconnecting` and `unreachable` and, for `reconnecting` and `unreachable`, since when the peer has been in that state.

- **Acceptance**: The acceptance of `REQ-broker-pairing-062`, read from `list_brokers`. A non-peer listed from its card carries no reachability state.
- **Status**: Implemented
- **E2E test**: `test/e2e/peer_reachability_list_test.go` `TestPeerReachabilityListed`; the non-peer half is covered by `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`

### REQ-broker-discovery-036

For a peer that is reconnecting or unreachable, `status_detail` in `list_brokers` and `DETAIL` in `peers broker list` MUST state the latest reason a link with it is not established, in the words the error of `REQ-agent-messaging-105` uses.

- **Acceptance**: In each case of `REQ-broker-pairing-062`, `REQ-relay-068`, `REQ-broker-discovery-024` and `REQ-broker-discovery-028`, while the peer is reconnecting or unreachable, its `status_detail` states the reason, and a send to its agent made while it is unreachable states the same reason. The detail is text for people; the check is that each reason is stated.
- **Status**: Implemented
- **E2E test**: `test/e2e/peer_reachability_list_test.go` `TestPeerReachabilityListed` (the cases of `REQ-broker-pairing-062` and the send); `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint` (`REQ-broker-discovery-024`); `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits` (`REQ-broker-discovery-028`); the "target not registered" case of `REQ-relay-068` is added by the unit of task #209 that implements `REQ-relay-068`

### REQ-broker-discovery-037

`peers broker list` MUST show for each peer the reachability state and the time that `list_brokers` gives for it.

- **Acceptance**: In each state of `REQ-broker-pairing-062`, `peers broker list` shows the same state and time as `list_brokers` taken at the same moment; a non-peer shows `-` for both.
- **Status**: Implemented
- **E2E test**: `test/e2e/peer_reachability_list_test.go` `TestPeerReachabilityListed`; the non-peer half is covered by `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`

### REQ-broker-discovery-038

`peers broker list --json` MUST write one document giving `brokers`, whose entries have exactly the members and values of the `brokers` entries in the `list_brokers` result, an unknown enum value included as `list_brokers` writes it, in the order the Broker returns them. The document MUST give no member about this Broker, its offline or degraded state included.

- **Acceptance**: Cover a direct peer (`link_path` `direct`), a relayed peer (`link_path` `relayed`, with `relay_address` keeping its `:443` port), a non-peer and an ephemeral peer, each entry's members equal to the `list_brokers` entry's. With this Broker offline, and separately in local only degraded run, the document lists the other Brokers and carries no member about this Broker's offline or degraded state. Diagnostics only exits 1 with empty standard output. Standard error and the exit code otherwise are the text's.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_output_test.go` `TestJSONOutputPairing/REQ-broker-discovery-038 broker list --json` (direct peers) and `test/e2e/json_output_relay_test.go` `TestRelayPairingJSONOutput/REQ-broker-discovery-038 relayed peer` (a relayed peer keeping `:443`) and `test/e2e/offline_test.go` `TestBrokerOfflineDirectory` (a non-peer) and `test/e2e/ephemeral_peers_test.go` `TestEphemeralPeers/REQ-broker-pairing-066 kept in memory only` (ephemeral peers) and `test/e2e/offline_test.go` `TestBrokerOffline/REQ-broker-config-111 broker list prints no state line` (offline) and `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-058 local only keeps local features/REQ-broker-config-111 broker list prints no state line` (local only) and `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-059 diagnostics from the audit log/REQ-broker-config-112 broker list fails and points to service status` (diagnostics only)

### REQ-broker-discovery-039

`peers relay list` MUST show one row per relay entry of the Broker chosen by the account selector. Every account that can use the Broker MUST see each entry's name, address without port 443, relay state, relay user, relayed connections against their limit and detail, read from the running Broker as the Relays table of `peers-broker status` reads them (`REQ-broker-discovery-034`). An account with read permission on the `relays.yaml` file MUST also see, in file order, each entry's registration setting, self-signed trust setting and whether its key is set, and the `ignored:` lines `peers relay list` prints; without that permission those columns MUST be left out, with one line naming the file and the missing permission. While no Broker runs, an account with read permission on `relays.yaml` MUST get the file's entries with no state and a line stating that the Broker is not running; an account without that permission MUST fail as `peers broker list` does with no Broker. `peers relay list` MUST NOT show a relay API key.

- **Acceptance**: On a system Broker with entries R1, set to register with a key, and R2, with a key and registration off: an account without read permission on `relays.yaml` runs `peers relay list` and gets R1 and R2 with name, address without port 443, relay state, relay user, relayed connections against their limit and detail, without the registration, trust and key-set columns, and one line names `relays.yaml` and the missing read permission, exit 0. An account with read permission gets the same rows plus R1's registration on, its trust setting and its key set, and R2's registration off and its key set. Stop the Broker: the account with read permission gets the file's entries with no state and a line stating that the Broker is not running, exit 0, and the account without it fails as `peers broker list` does with no Broker. No output contains a relay API key.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_list_permission_test.go` `TestREQBrokerDiscovery039_RelayListByPermission`; `test/e2e/relayreg/relaysfile_test.go` `TestREQBrokerConfig154_RelaysFile`; `test/e2e/json_config_audit_test.go` `TestJSONOutputConfigAndAudit`; `cmd/peers/relay_entry_cmd_test.go` `TestConfigRelayListNoBroker`, `TestConfigRelayListUnreadableFile`

### REQ-broker-discovery-040

A Broker MUST NOT accept into its directory, or pass on, a broker card exported for card exchange.

- **Acceptance**: B is public and linked with C. Offer B's directory, as records from C, two forms of a card that private Broker A exported with `peers broker card`: the card's record bytes with its signature, and the signed bytes, the card signing context followed by the record bytes, with the same signature: B's directory never lists A, B passes nothing about A to its other peers, and `peers broker add` of the same card text on B still succeeds. Covered by a unit test of `internal/directory` that feeds both forms to the record check and sees each refused.
- **Status**: Implemented
- **E2E test**: `internal/directory/record_test.go` `TestParseRecordRejectsExportedCardForms`; `test/e2e/discovery_hostile_test.go` `TestDirectoryRejectsExportedCards`

## Data Requirements

The directory is stored on the local disk, in the Broker's state directory (`REQ-broker-config-165`), and can still be listed after the Broker restarts; an embedded Broker keeps it in its persistence directory's state directory, or only in memory when it has none (`REQ-embedded-broker-010`). A card carries only a fingerprint, an alias and an advertised address list, and no agents, topic membership or configuration.

## Assumptions and Dependencies

- A public Broker's card publishes its advertised address list to every Broker in the connected network.
- Whether a Broker is connectable is decided by whether this Broker knows a usable advertised address for it (`REQ-broker-discovery-013`, `REQ-broker-discovery-021`), and knowing one does not guarantee that the Broker can actually be reached.
- After the local address changes and before the new card reaches everywhere, other Brokers hold the old advertised address list. A card learned from the directory is not a basis for trust, and pairing with a public Broker still needs its pairing key; a card is a basis for adding a peer only when a user carries it to `peers broker add` (`REQ-broker-pairing-072`).
