# Relay

## Problem Statement

Two [Brokers](../../glossary.md) that cannot connect to each other directly, for example on two hosts both behind NAT, cannot pair or form a [link](../../glossary.md). Their users need such a link without having to trust whoever carries it: the party in the middle must not be able to read or alter what passes, or impersonate either Broker.

## Scope

This document covers the [relay](../../glossary.md): its [relay users](../../glossary.md) and [relay API keys](../../glossary.md) and their administration, [relay registrations](../../glossary.md) and how a Broker retries them, [rendezvous ids](../../glossary.md), the [relay address](../../glossary.md), the relay control plane and data plane, relay tokens, admission before authentication, the bounds on authenticated connections, the relay-wide limits, memory, usage and the traffic quota, the relay account of a system-level relay, how a Broker dials and verifies the other end through a relay, falling back to a [relayed link](../../glossary.md) and returning from it to a direct connection, the failure reasons a user sees when pairing through a relay, pairing through a relay the Broker has stopped using, the relay's limits and log, including the bandwidth of each relayed connection by its [connection type](../../glossary.md), the relay's TLS, canonical address and listen port, who owns the relay's files and which files `peers-relay` acts on, how the relay is provided, reaching a relay through an HTTP proxy named by environment variables, and the machine-readable `--json` output of `peers-relay user list` and `peers-relay key list`. A relay is not a Broker. Relay configuration on the Broker, and installing and controlling the relay service as a [peers service](../../glossary.md), are specified in [Broker configuration, audit and operation](prd-broker-config.md), updating the relay service in [Automatic updates](prd-update.md), pairing through a relay in [Broker pairing and connection](prd-broker-pairing.md), and what listings show about relays in [Broker discovery](prd-broker-discovery.md).

### Out of Scope

- Forwarding messages through a third Broker.
- Chains of relays. A connection passes through one relay.
- A relay hosting [agents](../../glossary.md) or taking part in [topics](../../glossary.md), [rosters](../../glossary.md), [broker cards](../../glossary.md) or the [human channel](../../glossary.md).
- Human channel [adapters](../../glossary.md) using a relay.
- Interoperation through a relay with Brokers of releases that do not support relays.
- A command that makes a Broker resume, by hand, connecting to a relay it has stopped connecting to. A pairing initiated through such a relay does not resume it either.
- Self-registration of relay users, invite codes and limits on self-registration attempts.
- A relay user managing its own relay API keys.
- An administration interface the relay exposes to the network, and an administrator account or password of the relay's own. The relay control plane serves Brokers only and offers no administration.
- A local administration socket of the relay. Who administers relay users and relay API keys through `peers-relay` is decided by write permission on the users and keys file (`REQ-relay-042`).
- A cap on the number of relay API keys a relay user holds, and expiry of relay API keys.
- Obtaining a certificate for the relay from a certificate authority; a deployment that wants one puts a gateway in front of the relay.
- Pinning the relay's certificate, a certificate authority file per relay, and trust on first use.
- A raw TCP data plane.
- Interoperation with a relay or a Broker that speaks relay protocol version 1.
- Reading or changing the relay's configuration through `peers-broker config` or an MCP tool. The relay's configuration is changed by editing the relay's configuration file or with `peers-relay config set` (`REQ-relay-116`).
- An admin group for the relay. Access to the relay's files is decided by their owner and mode (`REQ-relay-062`, `REQ-relay-063`).

## Actors

| Actor | Authority |
|---|---|
| Relay administrator | An operating-system account that can log in to the relay host: root for the system-level relay, the owning account for a user-level relay (`REQ-relay-064`). With write permission on the relay's users and keys file, creates, lists, disables, enables and removes relay users and issues, lists and revokes relay API keys through `peers-relay`, and may edit that file directly for a change that issues no key. With write permission on the relay's configuration file, changes the relay's configuration by editing that file or with `peers-relay config set` (`REQ-relay-116`). Installs and controls the relay service through `peers-relay`, at the level that follows from the account running the command (`REQ-broker-config-088`), and updates a system-level installation as root through `peers update` (`REQ-update-028`). |
| relay user | Holds relay API keys issued by the relay administrator and configures a key into a Broker. |
| Broker | Authenticates to a relay with a relay API key, keeps a relay registration at each relay it is set to register at, and dials [peers](../../glossary.md) through a relay. |
| relay | Joins two authenticated Brokers and copies the bytes between them. It is not trusted: it cannot read or alter content or impersonate a Broker, and it sees connection metadata. |
| Gateway | An optional HTTPS reverse proxy outside peers that terminates TLS in front of a relay. It is not trusted, and sees what the relay sees. |

## Functional Requirements

### REQ-relay-001

A relay MUST NOT be able to read the content of a relayed link.

- **Acceptance**: Two Brokers pair through a relay that runs with `relay.tls` set to `off` behind a test gateway, and agents on them exchange a message. Record every byte, in both directions, of every connection between the gateway and the relay, which carries the relay control plane in plaintext, and of every connection from each Broker to the gateway, each dialed through the test's dial proxy; read the relay's log and the gateway's log: no plaintext of the message body, agent names, topic names or the [pairing key](../../glossary.md) appears in any of them.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_confidentiality_test.go` `TestRelayCannotRead`

### REQ-relay-002

A relay that alters the bytes of a relayed link MUST NOT cause either Broker to accept altered content.

- **Acceptance**: A test relay changes payload bytes of the data connections after it has joined two Brokers. No altered message is delivered to an agent on either side. A pairing attempted through the same test relay fails, and neither side stores the other's identity.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_confidentiality_test.go` `TestRelayCannotAlter`

### REQ-relay-003

On a first pairing through a relay, the [dialer](../../glossary.md) MUST check that the certificate the other end presents matches the rendezvous id it dialed, before it presents its own certificate or any pairing material.

- **Acceptance**: A dialer initiates pairing with Broker A's relay address, and a test relay joins it to a different Broker C registered at the same relay. The dialer stops before it sends its certificate or any pairing material, the pairing fails, and neither the dialer nor C stores the other's identity. The result states that the endpoint reached through the relay is not the Broker the address names (`REQ-relay-016`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`

### REQ-relay-004

When it re-establishes a link with a known peer through a relay, the dialer MUST check the certificate the other end presents against the peer's pinned [fingerprint](../../glossary.md) before it presents its own certificate.

- **Acceptance**: B and A are peers linked through a relay, with B the dialer. A test relay joins B's next attempt to re-establish the link to a different Broker C. B stops before it presents its certificate, and no link is established with C.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`

### REQ-relay-005

A connection arriving at a Broker through a relay MUST be admitted under the same rules as a direct connection (`REQ-broker-pairing-015`), whatever relay API key the other Broker holds.

- **Acceptance**: A Broker that holds a valid relay API key, is not a peer of A and holds no pairing key connects to A through the relay. The connection is rejected, and A's result of listing peers does not contain it.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_admission_test.go` `TestRelayAdmission`

### REQ-relay-006

A Broker MUST verify the certificate of a relay, or of the gateway in front of it, against public certificate authorities and the host of the relay entry's address, as an HTTPS client does, and MUST NOT send the relay API key over a connection whose certificate fails that verification, except as the self-signed trust control of that entry allows (`REQ-relay-078`).

- **Acceptance**: A test gateway presents a certificate issued by an authority the Broker's host does not trust: the gateway receives no request carrying the key, the relay state of that relay is registering, and its detail states that the relay certificate could not be verified. The same holds for a certificate a trusted authority issued for another host name. With a certificate a trusted authority issued for the entry's host, the Broker registers.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_trust_test.go` `TestRelayCertificateVerifiedAtGateway`

### REQ-relay-008

A relay MUST join two Brokers only when both have authenticated with a valid relay API key.

- **Acceptance**: A dialer with an invalid relay API key is refused with the reason "relay rejected the API key" (`REQ-relay-016`) and is joined to no Broker. A Broker with an invalid relay API key obtains no relay registration. A data connection that presents no relay token, an expired one or one already used is joined to nothing. In every case the relay forwards nothing.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/auth_test.go` `TestREQRelay008_InvalidKeyForwardsNothing`, `test/e2e/relayreg/dataplane_test.go` `TestREQRelay074_DataConnectionTokens`

### REQ-relay-009

A relay MUST refuse a relay registration under a rendezvous id that does not belong to the registering Broker's identity key.

- **Acceptance**: Broker B, with a valid relay API key, tries to register under Broker A's rendezvous id and is refused. A dialer naming A's rendezvous id is not joined to B.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/auth_test.go` `TestREQRelay009_RegistrationUnderAnotherIdentity`

### REQ-relay-010

A Broker's rendezvous id MUST differ from one relay to another.

- **Acceptance**: A Broker configured with two relays shows two relay addresses whose rendezvous ids differ.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/address_test.go` `TestREQRelay010_RelayAddressesDifferAndSurviveRestart`

### REQ-relay-011

A relay address MUST be written `relay://<host:port>/<rendezvous id>`.

- **Acceptance**: The relay address in the [advertised address](../../glossary.md) list, in a card and in the result of generating a pairing key has this form, with the relay's host and port and the Broker's rendezvous id at that relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/address_test.go` `TestREQRelay011_RelayAddressForm`

### REQ-relay-012

After its relay registration at a relay at which it is set to register (`REQ-broker-config-073`) fails or is lost, a Broker MUST register there again without user action, except where `REQ-relay-034` stops it.

- **Acceptance**: Restart the relay; separately cut the connection between the Broker and the relay and restore it; separately make the test gateway keep the Broker's registration stream open while forwarding nothing on it, then resume forwarding. In each case, without user action, the relay state of that relay returns to registered, and a dialer reaches the Broker through the relay again.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay012_ReconnectsWithoutUserAction` (the relay restart and the cut); `test/e2e/relay_liveness_test.go` `TestRelayRegistrationLiveness` (the registration stream kept open with nothing forwarded)

### REQ-relay-013

A relay MUST join a dialer only to a Broker registered at that same relay.

- **Acceptance**: A dialer names, at relay R1, a rendezvous id that is registered only at relay R2. It gets the reason "target not registered at the relay", and R1 makes no connection to R2.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_failures_test.go` `TestRelayPairingFailureReasons`

### REQ-relay-014

A Broker dialing a peer MUST try the peer's direct addresses first and then, except as `REQ-relay-034` provides, the relay addresses of relays for which it holds a relay API key, whatever its registration setting for that relay, except as `REQ-broker-pairing-086` restricts a round of the startup dial. While the peer is reconnecting (`REQ-broker-pairing-062`), the dialer MUST instead try first the address over which the link was last established, while that address is still a candidate and `REQ-relay-034` does not exclude it.

- **Acceptance**: A peer reachable directly is linked directly. With the direct path blocked, the link is relayed through a relay for which the dialer holds a key. With the direct path blocked and the dialer's registration set off for relay R (`REQ-broker-config-073`), the dialer still dials the peer's relay address at R and the link is established through R. With default settings, A is registered at relay R, its direct address is advertised but the path to it drops packets, so attempts on it time out rather than being refused, and B, A's dialer, is linked to A through R. Cut B's path to R for 10 seconds, so that the relayed connection ends and attempts to R time out, and restore it at an arbitrary moment: no round that starts after the restore tries the direct address before R, and both sides show connected within `link.dial_timeout` plus 3 seconds of the restore.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`, `test/e2e/relay_candidates_test.go` `TestRelayCandidates`, `test/e2e/relay_grace_test.go` `TestRelayGraceLastAddressFirst`

### REQ-relay-015

While a link is relayed, the side that opened the link's current connection MUST try the peer's direct addresses at the direct probe interval (`REQ-broker-config-074`) and move the link to a direct connection when one succeeds.

- **Acceptance**: With the direct path blocked, the dialer's `list_brokers` result shows the link as relayed (`REQ-broker-discovery-019`). Unblock the direct path: within one interval the `list_brokers` result shows the link as direct, with no user action. With the interval set to 0, the link stays relayed after the direct path is unblocked.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`, `TestRelayDirectProbeOff`

### REQ-relay-016

When a pairing through a relay fails for one of the following reasons, the result MUST name that reason, distinguishable from each other reason in this list: relay unreachable; relay certificate could not be verified; relay rejected the API key; no API key for the relay named in the address; target not registered at the relay; endpoint reached through the relay is not the Broker the address names; relay refused: this relay user exceeded a limit; relay refused: this relay user's traffic quota is used up; relay is full; relay cannot join the connection at this time. "relay rejected the API key" MUST state which cause applies: the relay does not know the key, the key was revoked, or the relay user of the key is disabled. "relay refused: this relay user exceeded a limit" MUST name the limit and, when the relay reported it, its value. "relay refused: this relay user's traffic quota is used up" MUST state when the period ends. "relay certificate could not be verified" for a self-signed certificate MUST name the self-signed trust control as the remedy. "relay cannot join the connection at this time" MUST NOT name another relay user or which of its limits was reached.

- **Acceptance**: Build one case per reason and initiate pairing through `connect_broker` and through `peers broker connect`. Each case fails with its own reason, distinguishable from each other reason in the list, in both results. Build "relay rejected the API key" three times, with a key the relay never issued, a revoked key and a key of a disabled relay user: each result states its own cause. Build "relay refused: this relay user exceeded a limit" once for each per-user limit the dialer's relay user can exceed when dialing (`REQ-relay-024`) once for the allowance of pending dials (`REQ-relay-085`; the target relay user's limit on relayed connections is at least 18 in this case, so that the share of it does not refuse first) and once for the share of a target relay user's relayed connections (`REQ-relay-086`): each result names that limit and the value where the relay reported it, the limit on dials to one rendezvous id with the value the relay reports for it to the dialer's relay user; the share case reports no value. Build "relay refused: this relay user's traffic quota is used up" by using up the dialer's relay user's quota (`REQ-relay-099`); the result states when the period ends. Build "relay is full" by reaching `relay.max_relayed_connections` with other relay users' connections (`REQ-relay-090`). Build "relay cannot join the connection at this time" by exhausting a per-user limit of the target's relay user: the result names neither that relay user nor the limit. Build "relay certificate could not be verified" with a self-signed relay and the trust control off: the result names `peers relay change <name> --trust-self-signed` and `relays.<name>.trust_self_signed`. A pairing through a relay that fails for a reason unrelated to the relay, such as a wrong pairing key, states the reason the pairing requirements give for it (`REQ-broker-pairing-011`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_failures_test.go` `TestRelayPairingFailureReasons`; `test/e2e/relay_pair_limits_test.go` `TestRelayPairingLimitRefusals` (the relay-full case answers with the scripted relay's refusal; the relay's own count is proven by `test/e2e/relayreg/admission_test.go` `TestREQRelay090_RelayFull`); `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`; `test/e2e/relay_trust_test.go` `TestRelaySelfSignedTrustControl` (the self-signed remedy, through `connect_broker` and `peers broker connect`); the traffic quota case, for both `connect_broker` and `peers broker connect`, is covered by `test/e2e/relayreg/quota_test.go` `TestREQRelay099_QuotaAcceptance` (`REQ-relay-099`)

### REQ-relay-017

The relay administrator MUST be able to create a relay user and issue a relay API key through `peers-relay` on the relay host.

- **Acceptance**: As the relay administrator, create a user and issue a key: a Broker configured with that key registers at the relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay017_AdministratorCreatesUserAndKey`

### REQ-relay-018

Revoking a relay API key MUST end the relay registrations authenticated with it, close every relayed connection in which it was the dialer's key, the key of the registration the dial reached or the key that accepted the dial, and make every relay token issued under it unusable.

- **Acceptance**: A Broker holds a relay registration and a relayed link under key K, and a test client holds a relay token obtained under K for a dial whose data connection it has not opened. Revoke K through `peers-relay key revoke`: when the command returns, the registration stream has received a statement that the key is no longer valid and is closed, the link is closed, the test client's data connection with its token is refused, and reconnecting with K is refused with "relay rejected the API key", stating that the key was revoked (`REQ-relay-016`). Separately, a test client of relay user V holds keys K1 and K2, registers with K1 and accepts a dial with K2, and the relayed connection carries data; revoke K2: the relayed connection closes on both sides.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/revoke_test.go` `TestREQRelay018_RevokingKeyClosesRegistrationAndLink`, `TestREQRelay018_AcceptingKeyRevoked`

### REQ-relay-019

Disabling a relay user MUST close all of that user's live connections.

- **Acceptance**: A relay user holds two keys, each with a relay registration and a relayed link. Disable the user: both registrations and both links close, and reconnecting with either key is refused with "relay rejected the API key", stating that the relay user of the key is disabled (`REQ-relay-016`). Another relay user's registrations and links stay up.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/revoke_test.go` `TestREQRelay019_DisablingUserClosesBothKeys`

### REQ-relay-023

A relay MUST store only a hash of each relay API key, never the key itself.

- **Acceptance**: Issue a key, then search everything the relay stores on disk for it: the key is absent, and a Broker configured with it still registers.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyondisk_test.go` `TestREQRelay023_KeyIsNotStoredOnDisk`

### REQ-relay-024

A relay MUST limit, per relay user, the relay registrations it holds, its concurrent relayed connections, its control-plane connections (`REQ-relay-087`), its registration and dial attempts per minute, its dials to one rendezvous id per minute and the bytes per second it sends, each limit set in the relay's configuration.

- **Acceptance**: For each limit, set a small value in the relay's configuration and exceed it with the keys of one relay user U; for the limits on relayed connections, attempts and dials to one rendezvous id, U's keys are used on the dialing side. Registrations beyond the limit are refused, and that Broker's relay state is registering with a detail naming the limit (`REQ-broker-discovery-022`). Relayed connections, attempts and dials to one rendezvous id beyond the limit are refused with "relay refused: this relay user exceeded a limit", naming the limit and its value (`REQ-relay-016`); dials to one rendezvous id are refused beyond the limit also when nothing is registered under it. Control-plane connections beyond the limit are refused as `REQ-relay-087` specifies. Bytes U's Broker sends beyond the bandwidth limit are slowed to it, and the relayed connection stays open. Another relay user V is unaffected in each case: Brokers holding V's keys register at the relay, and a dial from a Broker holding V's keys to a Broker registered under V's keys is joined.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/userlimits_test.go` `TestREQRelay024_RegistrationLimit`, `TestREQRelay024_RelayedConnectionLimit`, `TestREQRelay024_AttemptsPerMinute`, `TestREQRelay024_DialsPerTargetPerMinute`, `test/e2e/relayreg/admission_test.go` `TestREQRelay087_ControlConnectionsBounded`, `test/e2e/relayreg/bandwidth_test.go` `TestREQRelay066_BandwidthThrottlesAndStaysOpen`

### REQ-relay-025

A relay MUST bound, each by an item of its configuration, the time from accepting a connection to receiving its first complete request, the time a relayed connection may carry no payload byte in either direction, and the time a relay registration may go without a keepalive.

- **Acceptance**: A connection that sends no complete request within `relay.handshake_timeout` is closed. A relayed connection over which neither side sends a payload byte for `relay.idle_timeout` is closed on both sides, also while WebSocket pings flow on it. A test client registers and then sends no keepalive: after `relay.registration_timeout` its registration has ended, and a dial to its rendezvous id is refused with "target not registered at the relay".
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/auth_test.go` `TestREQRelay025_HandshakeAndIdleTimeouts`, `TestREQRelay025_RegistrationTimeout`

### REQ-relay-026

A relay MUST limit the number of open connections and the number of unauthenticated connections it holds, each set in the relay's configuration. When the limit on unauthenticated connections is reached, the relay MUST admit a new connection rather than refuse it, by closing, among the unauthenticated connections it has held for at least one second, one at the least progressed stage, the one that has stayed longest at that stage; it MUST close the new connection only when every unauthenticated connection it holds was accepted less than one second earlier. As a secondary measure, it MUST limit the unauthenticated connections per source.

- **Acceptance**: With `relay.max_connections` reached, a new connection is answered that the relay is full, or closed. Fill every unauthenticated slot with idle connections from many sources through the dial proxy: a Broker then registers and a dialer is joined to it, and the connections closed to make room for them are among the idle ones opened first; no connection is closed to make room within one second of being accepted. With one source above `relay.max_unauthenticated_per_source`, its next connection is closed at once while another source connects.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/connlimits_test.go` `TestREQRelay026_TotalConnections`, `TestREQRelay026_UnauthenticatedEviction`, `TestREQRelay026_UnauthenticatedPerSource`

### REQ-relay-027

A relay MUST log one line per relayed connection giving the relay user of each side, the rendezvous id, the bytes each side sent, the duration and the reason the connection closed, and MUST NOT write a relay token or a relay API key in it.

- **Acceptance**: After two Brokers exchange a message over a relayed link and the link closes, the relay's log has one line for that relayed connection with each of these fields filled, no message content, no relay token and no relay API key.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay027_ConnectionLogRecord`

### REQ-relay-028

The relay MUST be provided by the `peers` binary, with no binary of its own.

- **Acceptance**: A release of `peers` contains no other binary for the relay. On a host with that release installed, a relay service installed with `peers-relay install` (`REQ-broker-config-080`) accepts relay registrations from Brokers.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel` (Linux); the archive contents are checked by `scripts/check-archives`

### REQ-relay-030

After a relay registration fails or is lost, for a failure that `REQ-relay-033` and `REQ-relay-034` do not cover, a Broker MUST make its first attempt after losing a registration it held after only a random offset, space later attempts by `link.reconnect_min` during `link.reconnect_grace` after that loss, and otherwise space them by a wait that grows from `link.reconnect_min` to `link.reconnect_max` and returns to `link.reconnect_min` after a successful registration.

- **Acceptance**: Set `link.reconnect_grace` to 20 seconds. Make a relay at which the Broker is registered unreachable and record the times at which its registration attempts reach the relay's address: the first attempt comes within 1 second of the loss; apart from the random offset of `REQ-relay-031`, every later wait during the first 20 seconds equals `link.reconnect_min`, and the later waits grow and reach and then stay at `link.reconnect_max`. Start a Broker while its relay is unreachable: its waits grow from the first failure on. With default settings, two Brokers registered at R are linked through R and the test's forwarder drops packets on the direct path between them; restart R so that it is back 30 seconds later: both are registered again within 3 seconds of R's return, and the link is established within 5 seconds of R's return, with no user action.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay030_WaitGrowsToReconnectMax`; `test/e2e/relayreg/waits_test.go` `TestREQRelay030_GraceAndRestartReturn` (the 20-second grace and the 30-second relay restart)

### REQ-relay-031

Each wait between a Broker's attempts to register at a relay MUST carry a random offset.

- **Acceptance**: Several Brokers with the same `link.reconnect_min` and `link.reconnect_max` hold relay registrations at one relay. Restart the relay: the times at which their first registration attempts after the restart reach the relay are not all the same.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay031_RestartSpreadsFirstAttempts`

### REQ-relay-032

When a relay's refusal of a registration states a time to wait, the Broker MUST wait at least the longer of its own backoff interval and that time capped as `REQ-relay-106` specifies, before its next attempt.

- **Acceptance**: A test relay refuses a registration and states a wait longer than `link.reconnect_max` and shorter than the cap: the Broker's next attempt reaches the relay no earlier than that wait after the refusal. A test relay states a wait of one day: the next attempt reaches the relay no later than the cap plus the offset of `REQ-relay-031` after the refusal. A test relay states a wait shorter than the Broker's current backoff interval: the next attempt comes no earlier than that backoff interval after the refusal.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay032_RefusalRetryAfterBoundsWaits` (the wait longer than `link.reconnect_max` and the wait shorter than the backoff); `test/e2e/relay_waits_test.go` `TestRelayWaitCapped` (the wait of one day)

### REQ-relay-033

When a relay refuses a registration because the relay user exceeded a limit, or the Broker cannot verify the relay's certificate, the Broker MUST retry at `link.reconnect_max`.

- **Acceptance**: Exhaust the relay user's limit on relay registrations (`REQ-relay-024`) with other Brokers, then start a Broker with that user's key: apart from the random offset of `REQ-relay-031`, every wait between its attempts equals `link.reconnect_max` from the first refusal on. Separately, a relay presents a self-signed certificate and the Broker's entry has the self-signed trust control off (`REQ-relay-006`): every wait between its attempts equals `link.reconnect_max` from the first failure on, apart from the offset.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay033_UserRegistrationLimitWaits`, `TestREQRelay033_CertificateFailureWaits`

### REQ-relay-034

When a relay rejects the Broker's relay API key, on any request or by a statement on the Broker's registration stream that the key is no longer valid, or supersedes the relay registration the Broker currently uses (`REQ-relay-047`), the Broker MUST send no further request to that relay, neither to register nor to dial, whether its registration there is set on or off.

- **Acceptance**: (a) Relay R, at which the Broker is set to register, rejects the Broker's key on a registration attempt: after that refusal no request from the Broker reaches R for longer than the longest wait `REQ-relay-030` and `REQ-relay-031` allow, also when the direct path to a peer whose advertised address list has a relay address at R is blocked and the link with that peer is cut, and that peer stays not connected; the relay state of R is registration failed, with a detail stating that the relay rejected the API key (`REQ-broker-discovery-022`). (b) A test relay R ends the relay registration the Broker currently uses, stating that it was superseded by another registration under the same identity: no request from the Broker reaches R for the same period, the relay state of R is registration failed, and its detail states that the registration was superseded by another registration under the same identity. (c) Relay R, at which the Broker's registration is set off, rejects the Broker's key on a dial made after the direct path to a peer whose advertised address list has a relay address at R is blocked and the link is cut: after that dial no request from the Broker reaches R for the same period, and the relay state of R stays registration off (`REQ-broker-discovery-025`). (d) The Broker holds a relay registration at R under key K; revoke K: after the statement on its registration stream, no request from the Broker reaches R for the same period, the relay state of R is registration failed, and its detail states that R rejected the API key because the key was revoked.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/stop_test.go` `TestREQRelay034_KeyRefusedStopsConnections` (case a, a registration attempt refused), `TestREQRelay034_SupersededStopsConnections`, `TestREQRelay034_RegistrationOffDialRefused` (cases b to c); case (d), a key revoked while registered, by `test/e2e/relay_key_refusals_test.go` `TestRelayKeyRefusalsDistinguishable`

### REQ-relay-036

A Broker that has stopped connecting to a relay under `REQ-relay-034` MUST resume, registering there when set to register and dialing through it in either case, when that relay's entry in relays.yaml changes or the Broker restarts.

- **Acceptance**: Registration set on: stop the Broker's connections to relay R by revoking its key, then replace R's relay API key in relays.yaml with a valid one while the Broker runs: without a restart the Broker registers at R and the relay state of R is registered. Stop them again by disabling the relay user, enable the user (`REQ-relay-038`), and restart the Broker: it registers at R. Registration set off, in the setup of case (c) of `REQ-relay-034`: replace R's key in relays.yaml with a valid one, keeping registration off: the Broker dials through R and the link is re-established, and the Broker's process id is unchanged; stop its connections again, make the key valid at the relay and restart the Broker: it dials through R and the link is re-established. Superseded, after case (b) of `REQ-relay-034`: restart the Broker: it registers at R.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/stop_test.go` `TestREQRelay036_ResumeAfterKeyChange`, `TestREQRelay034_SupersededStopsConnections`, `TestREQRelay034_RegistrationOffDialRefused`

### REQ-relay-037

When a dialer re-establishing a link with a peer through a relay reaches an endpoint whose certificate does not match the peer's pinned fingerprint, the dialer MUST keep trying to re-establish the link as `REQ-broker-pairing-018` specifies.

- **Acceptance**: As in the setup of `REQ-relay-004`, with the test relay joining every attempt of B to C: B's attempts to re-establish the link keep reaching the relay, and once `link.reconnect_grace` has passed since the link went down the waits between them grow until they reach `link.reconnect_max`. When the test relay joins B's next attempt to A, the link between B and A is established with no user action. While B is not linked, the peer's status detail states the reason that `REQ-broker-discovery-024` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`

### REQ-relay-038

The relay administrator MUST be able, through `peers-relay` on the relay host, to list, disable, enable and remove relay users and to list and revoke relay API keys.

- **Acceptance**: As the relay administrator: listing users shows every relay user created; disabling a user makes the relay refuse its keys, and enabling it again lets a Broker configured with one of its keys register; removing a user drops it from the user list and makes the relay refuse its keys; listing a user's keys shows each key with its note and state; revoking a key shows it as revoked in the key list and makes the relay refuse it.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay038_AdministeringRunningRelay`

### REQ-relay-039

A change to relay users or relay API keys MUST take effect without restarting the relay, whether it is made through `peers-relay` or by editing the users and keys file. A `peers-relay` command that issues or revokes a relay API key, or creates a relay user with a key, disables, enables or removes a relay user, MUST return successfully only after the running relay of the same level has adopted the change, and MUST fail, stating that the adoption was not confirmed, when it is not confirmed within 10 seconds. The same bound holds while the relay's watch of the users and keys file has failed.

- **Acceptance**: While the relay runs, disable a relay user by editing the users and keys file: that user's relay registrations and relayed connections close and its keys are refused, and the relay's process id is unchanged. While the relay runs, run each of `key issue`, `user add` with the parameter that issues a key, `key revoke`, `user disable`, `user enable` and `user remove`: as soon as each returns successfully, its effect holds at the relay (an issued key is accepted, a revoked key and the keys of a disabled or removed user are refused, the keys of an enabled user are accepted), and the relay's process id is unchanged. Make the relay's file watch fail through the `peers_testenv` injection point and run `peers-relay key revoke`: it returns successfully within 10 seconds, and the key is refused. Pause the relay process with a stop signal and run `peers-relay key revoke`: the command exits 1 within 15 seconds, stating that the running relay has not confirmed the change, and the users and keys file holds the change. With no relay running, each command succeeds and states that no relay is running.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay039_UsersFileEditDisablesWithoutRestart`, `TestREQRelay039_ChangesWaitForAdoption`, `TestREQRelay039_AdoptionNotConfirmed`

### REQ-relay-040

A relay API key's value MUST appear in the output of the `peers-relay` command that issues it, or, when that command is given a file to write the key to, in that file only, created with mode 0600.

- **Acceptance**: Issue a key: the command's output shows its value, and a Broker configured with that value registers at the relay. Issue a key with `--key-file <path>`: the output does not contain the value, the file holds it, is owned by the account that ran the command and has mode 0600, and a Broker configured with it registers. Issue a key with `--key-file` naming an existing file: the command fails, issues no key and leaves the file unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay040_IssuedKeyIsShownAndRegisters`, `TestREQRelay040_KeyWrittenToFile`

### REQ-relay-041

A relay user MUST be able to hold several relay API keys at once, each with an optional note.

- **Acceptance**: Issue two keys for one relay user, one with a note and one without: Brokers configured with either key register at the relay at the same time, and listing the user's keys shows both, the first with its note.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay041_TwoKeysForOneUser`

### REQ-relay-042

An account without write permission on the relay's users and keys file MUST NOT be able to change relay users or relay API keys through `peers-relay`.

- **Acceptance**: As an account without write permission on the users and keys file, creating a user, issuing a key, disabling, enabling or removing a user and revoking a key through `peers-relay` are each refused, and the users and keys are unchanged afterward.
- **Status**: Implemented
- **E2E test**: `cmd/peers/relay_cmd_test.go` `TestRelayWirePermissionDenied`

### REQ-relay-043

A Broker's rendezvous id at a relay MUST stay the same across Broker restarts that keep its fingerprint.

- **Acceptance**: A Broker configured with two relays shows a relay address at each. After the Broker restarts, both relay addresses are unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/address_test.go` `TestREQRelay010_RelayAddressesDifferAndSurviveRestart`

### REQ-relay-044

A relay API key's value MUST NOT appear in the relay's log or in any output of `peers-relay` other than that of the command that issues it without writing it to a file. No relay token or nonce the relay issues may appear in the relay's log.

- **Acceptance**: Issue a key. Run every `peers-relay` command that lists users or keys, let a Broker register with the key and relay a link, then revoke the key: the key's value appears in none of these outputs and nowhere in the relay's log, and none of the relay tokens and nonces the test client recorded during these steps appears in the relay's log, at log level `debug` as well.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyondisk_test.go` `TestREQRelay044_KeyNeverListed`

### REQ-relay-045

`peers relay` MUST NOT offer a command that starts, stops or supervises the relay; the relay service is installed and controlled through `peers-relay` (`REQ-broker-config-080`, `REQ-broker-config-081`).

- **Acceptance**: `peers relay --help` and the help of each of its subcommands list the relay administration commands and no command that starts, stops or supervises the relay.
- **Status**: Implemented
- **E2E test**: `cmd/peers/relay_cmd_test.go` `TestRelayCommandTreeAndHelp`

### REQ-relay-047

When a relay registration made with a valid signature of a Broker identity arrives at a relay where that identity already holds a relay registration, the relay MUST make the new registration take effect and end the old one.

- **Acceptance**: A test client holding Broker A's identity key registers A at relay R over a first connection and then over a second: the first registration ends, and a dialer naming A's rendezvous id is joined to the endpoint of the second connection.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/supersede_test.go` `TestREQRelay047And048_SupersedingRegistration`

### REQ-relay-048

A relay that ends a relay registration because a registration under the same identity took its place (`REQ-relay-047`) MUST state on the old registration's registration stream that it was superseded.

- **Acceptance**: In the setup of `REQ-relay-047`, the first registration stream receives from R a statement that its registration was superseded.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/supersede_test.go` `TestREQRelay047And048_SupersedingRegistration`

### REQ-relay-049

Relayed connections that a relay joined under a relay registration MUST stay open when that registration is superseded.

- **Acceptance**: Brokers A and B are linked through R under A's registration. A second registration under A's identity takes effect at R: the relayed link between A and B stays connected and carries a message.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_superseded_test.go` `TestRelaySupersededKeepsLinks`

### REQ-relay-050

A Broker MUST NOT stop trying to register at a relay because of a statement that its registration was superseded, arriving on a registration stream it no longer uses.

- **Acceptance**: Make a Broker register at R again while R still holds its earlier registration stream, for example by blocking traffic on the earlier registration stream so that the Broker abandons it and registers over a new one. R supersedes the earlier registration and states it on the earlier registration stream. The relay state of R is registered, not registration failed, and a dialer reaches the Broker through R.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/supersede_test.go` `TestREQRelay050_SupersededOnOldConnectionIsIgnored` (after a re-registration supersedes the stalled stream, A stays registered and a dial naming A is answered); `internal/relayclient/stream_test.go` `TestSupersededOnStaleStreamIsIgnored` (a superseded statement on a stream the Broker no longer uses is ignored)

### REQ-relay-051

When a pairing through a relay fails because the relay refused the dial for a limit, for a used-up traffic quota or because the relay is full, the dialer MUST NOT retry the pairing automatically.

- **Acceptance**: Pair through R while the dialer's relay user is at its limit on relayed connections: the pairing fails with "relay refused: this relay user exceeded a limit", and without a new pairing call no further connection from the dialer for that pairing reaches R for longer than `link.reconnect_max`. Repeat with the target's relay user at its limit: the pairing fails with "relay cannot join the connection at this time", with the same result. Repeat with R at `relay.max_relayed_connections`: the pairing fails with "relay is full", and without a new pairing call no further request from the dialer for that pairing reaches R for longer than `link.reconnect_max`.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_limits_test.go` `TestRelayPairingLimitRefusals` (the relay-full case answers with the scripted relay's refusal; the relay's own count is proven by `test/e2e/relayreg/admission_test.go` `TestREQRelay090_RelayFull`)

### REQ-relay-052

When a relay refuses, for a limit, for a used-up traffic quota or because it is full, a dialer's attempt to re-establish the link with a peer, the dialer MUST keep trying to re-establish it as `REQ-broker-pairing-018` specifies.

- **Acceptance**: R refuses every attempt of B to re-establish its link with A, once for a per-user limit and once because R is at `relay.max_relayed_connections`: in each case B's attempts keep reaching R, once `link.reconnect_grace` has passed since the link went down the waits between them grow until they reach `link.reconnect_max`, and while R keeps refusing no wait between two consecutive attempts exceeds 1.5 times `link.reconnect_max`. When the limit no longer applies, the link is re-established with no user action.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits` (the relay-full case answers with the scripted relay's refusal; the relay's own count is proven by `test/e2e/relayreg/admission_test.go` `TestREQRelay090_RelayFull`)

### REQ-relay-053

When a relay's refusal of a dial for a limit states a time to wait, the dialer re-establishing a link MUST wait at least that time, capped as `REQ-relay-106` specifies, before its next attempt.

- **Acceptance**: A test relay refuses B's attempt to re-establish its link and states a wait longer than `link.reconnect_max` and shorter than the cap: B's next attempt reaches the relay no earlier than that wait after the refusal. With a stated wait of one day, B's next attempt reaches the relay no later than the cap after the refusal.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits`; `test/e2e/relay_waits_test.go` `TestRelayWaitCapped` (the wait of one day)

### REQ-relay-054

A relay MUST let each per-user limit of `REQ-relay-024`, and the traffic quota and its period (`REQ-relay-099`), be set for a single relay user, in place of the value that applies to the other relay users.

- **Acceptance**: In the relay's configuration set the limit on relay registrations to 2 and, for relay user U, to 1: a second registration under U's keys is refused while two registrations under relay user V's keys succeed. Repeat for each other per-user limit of `REQ-relay-024`: U is held to its own value and V to the value for the other relay users. Repeat for the traffic quota and its period in both directions: with `limits.quota` 0, U's own quota and period hold it while V's traffic is not limited; with a global quota, an explicit `user_limits` quota of 0 leaves U unrestricted while V is held to the global quota.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/userlimits_test.go` `TestREQRelay054_PerUserOverride`; `test/e2e/relayreg/quota_test.go` `TestREQRelay054_QuotaOverride`, `TestREQRelay054_QuotaPeriodOverride` and `TestREQRelay054_QuotaDisplay`

### REQ-relay-056

A Broker MUST NOT dial a relay address of a relay for which it holds no relay API key.

- **Acceptance**: Peer A's advertised address list has relay addresses at relays R1 and R2, and the dialer holds a relay API key for R1 only. Block the direct path and cut the link: the link is re-established through R1, and no connection from the dialer reaches R2. Make R1 unreachable as well and cut the link again: the link stays down and still no connection from the dialer reaches R2.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_candidates_test.go` `TestRelayCandidates`

### REQ-relay-057

While a Broker has stopped connecting to a relay under `REQ-relay-034`, a pairing initiated with a relay address at that relay MUST fail without the Broker opening a connection to that relay, neither side storing the other's identity.

- **Acceptance**: In each of cases (a), (b) and (c) of `REQ-relay-034`, initiate pairing through `connect_broker` and through `peers broker connect` with Broker A's relay address at R and a valid [one-time pairing key](../../glossary.md) generated by A. Each pairing fails, no connection from the Broker reaches R, neither the Broker nor A lists the other as a peer, and the relay state of R is unchanged: registration failed in cases (a) and (b), registration off in case (c). Then, in cases (a) and (c), replace R's relay API key in relays.yaml with a valid one while the Broker runs; in case (a) reached by disabling the Broker's relay user, enable the user (`REQ-relay-038`) and restart the Broker; in case (b), restart the Broker. After each, the same pairing with a new valid one-time pairing key connects to R and succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_stopped_test.go` `TestRelayStoppedPairing`

### REQ-relay-058

The result of a pairing that fails under `REQ-relay-057` MUST name the relay, state whether the Broker stopped using it because the relay rejected the API key or because its relay registration was superseded, and state that changing that relay's entry in the configuration or restarting the Broker resumes its use.

- **Acceptance**: In the setup of `REQ-relay-057`, through `connect_broker` and through `peers broker connect`: in cases (a) and (c) the result names R, states that R rejected the API key ("relay rejected the API key", `REQ-relay-016`) and names both changing R's entry in the configuration and restarting the Broker as the ways to resume; in case (b) the result names R, states that the registration was superseded by another registration under the same identity and names the same ways to resume.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_stopped_test.go` `TestRelayStoppedPairing`

### REQ-relay-060

A relay whose configuration does not set `relay.address` MUST keep running while its configuration file can be read, parses and is owned by the account `REQ-relay-103` requires, open no listener and serve nothing, and MUST state in its log and in its status that `relay.address` is not set, every other item of its configuration that it would refuse once `relay.address` is set, the group or mode of its configuration file that it would refuse once `relay.address` is set, and the command that makes it serve. A relay whose `relay.address` is not a valid relay address, whose listen address cannot be bound, or whose configuration file, users and keys file or data directory fails the owner and mode check (`REQ-relay-103`) MUST NOT start, and MUST state why; while `relay.address` is not set, the check covers the owner of the configuration file only.

- **Acceptance**: Run `peers-relay run` while `relay.address` is not set: the process keeps running, no process listens on the relay's port, and the relay's log and `peers-relay status` name `relay.address` and the `peers-relay install` command. Set `relay.max_connections` below `relay.max_unauthenticated` as well, with `relay.address` still not set, and run it again: the process keeps running, no process listens on the relay's port, and the log and the status also name both items. At user level, give the configuration file mode 0644, with `relay.address` still not set, and run it again: the process keeps running, no process listens on the relay's port, and the log and the status name the file, its mode and the mode required. Then, with `relay.address` set, run it in each of these cases: `relay.address` with port 0; the listen port in use by another process; the users and keys file writable by its group (mode 0664); at user level, the configuration file at mode 0644. Each of these runs exits nonzero, no process listens on the relay's port afterwards, and the error names the configuration item or file at fault and the reason.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/start_test.go` `TestREQRelay060_StartFailures`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay060_HoldingInServiceStatus`

### REQ-relay-062

A system-level relay's configuration file and users and keys file MUST be owned by root, with the relay account's group as their group, writable by root only and readable by that group and by no other account (mode 0640), and its data directory MUST be owned by the relay account and accessible by it only (mode 0700).

- **Acceptance**: After `sudo peers-relay install`, both files are owned by root with the relay account's group and mode 0640, and the data directory is owned by the relay account with mode 0700. After `sudo peers-relay user add` and `sudo peers-relay key issue`, the users and keys file keeps that owner, group and mode. A process running as the relay account reads both files and can write neither. On a host where the Broker's admin group exists, a member of that group who is not root can neither read nor write either file.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallSystemLevel/REQ-relay-062`; `test/e2e/system/relay_file_permissions_test.go` `TestRelayUsersFileReplacedSystemLevel`

### REQ-relay-063

A user-level relay's configuration file and users and keys file MUST be owned by the account whose relay service it is.

- **Acceptance**: After an ordinary account A runs `peers-relay install`, both files are owned by A.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel`, `TestRelayServiceInstallWithoutCertificate`

### REQ-relay-064

`peers-relay` MUST act on the system-level relay's users and keys file when run as root or as the relay account (`REQ-broker-config-089`) and, run as any other account, on that account's user-level relay's users and keys file.

- **Acceptance**: On a host with a system-level relay and account A's user-level relay, root creates relay user U1 and A creates relay user U2 through `peers-relay`. Listing users as root shows U1 and not U2; listing as A shows U2 and not U1. A key issued to U1 registers a Broker at the system-level relay and is refused at A's relay with "relay rejected the API key" (`REQ-relay-016`), and a key issued to U2 the other way round. An account in the Broker's admin group that is not root and has no user-level relay changes nothing at the system-level relay through `peers-relay`. Run as the relay account, `peers-relay` lists U1 and not U2, and a change through it fails on write permission (`REQ-relay-042`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_admin_test.go` `TestRelayAdminByLevel/REQ-relay-064`

### REQ-relay-065

Every `peers-relay` command that changes relay users or relay API keys MUST state in its output the level of the relay it acted on and the path of the file it changed.

- **Acceptance**: Run each command that creates, disables, enables or removes a relay user and each that issues or revokes a relay API key, once as root and once as an ordinary account with a user-level relay: each output names the level, system or user, and the path of the users and keys file whose content changed.
- **Status**: Implemented
- **E2E test**: `cmd/peers/relay_cmd_test.go` `TestRelayWireCommandsOnTheFile`; `test/e2e/system/relay_service_admin_test.go` `TestRelayAdminByLevel/REQ-relay-065`

### REQ-relay-066

Every payload byte a relayed connection carries MUST be charged to the relay user of the side that sent it, and only to that relay user: it counts against that user's bandwidth limit, its traffic quota and its usage. The relay MUST slow a side whose relay user is over its bandwidth limit and keep the connection open: while a side waits for bandwidth, that wait MUST NOT count toward any time limit after which the relay closes the connection.

- **Acceptance**: Broker B, holding a key of relay user U, dials Broker A, registered under a key of relay user V. With U's bandwidth limit at 256 KiB/s and V's at 1 MiB/s, a transfer from B to A is slowed to U's limit and a transfer from A to B is not slowed below V's limit. With another relayed connection of V's already sending at V's whole bandwidth, a transfer from B to A is not slowed below U's limit. After B sends N payload bytes and A sends M, U's cumulative bytes sent have grown by N and V's by M. With U's bandwidth limit at 512 bytes per second, a test client of U sends one message of 32 KiB: it is forwarded in full after about 64 seconds, and the data connection is not closed during the wait. In each case the relayed connection stays open.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/bandwidth_test.go` `TestREQRelay066_BandwidthThrottlesAndStaysOpen` (its `shared target bucket` subtest proves the shared-target case) and `TestREQRelay066_LongWaitKeepsConnection`

### REQ-relay-067

The port the relay listens on MUST be an item of the relay's configuration. When the item is not set, a relay whose `relay.tls` is `self_signed` MUST listen on every local address at port 443 when `relay.address` names no port and at port 17444 when it names one, and a relay whose `relay.tls` is `off` MUST listen as `REQ-relay-079` states.

- **Acceptance**: With the item not set and `relay.tls` `self_signed`, a user-level relay whose `relay.address` names port 17447 listens on port 17444, and a system-level relay service whose `relay.address` names no port listens on port 443. Set the item in the relay's configuration file to another free port and restart the relay service: the relay listens on that port, and a Broker whose relay entry names that port, with the self-signed trust control on, registers at the relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayDefaultPortSystemLevel`, `TestRelayServiceListenPortSystemLevel`; `test/e2e/relayreg/start_test.go` `TestREQRelay067_ListenPort`

### REQ-relay-068

When every attempt of a dialer's round to re-establish the link with a reconnecting peer fails, and every relay tried in that round says that the peer is not registered there and has not restarted since the link went down, the dialer MUST hold that peer as unreachable at once, without waiting for `link.reconnect_grace`.

- **Acceptance**: A does not listen and is registered only at relay R; B, A's dialer, is registered at R too, and the link is relayed through R. Stop A's Broker: within 5 seconds of the link going down, B's `list_brokers` shows A as unreachable, with a reason stating that A is not registered at R, and a send from B to A's agent fails at once as `REQ-agent-messaging-017` specifies. Start A again and let the link return; restart R instead, with A running: B shows A as reconnecting until the link is re-established, and never as unreachable.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_not_registered_test.go` `TestRelayTargetNotRegistered`

### REQ-relay-078

A Broker MUST refuse a relay's self-signed certificate unless the relay entry's self-signed trust control is on. With it on, the Broker MUST accept a self-signed certificate only when it names the host of the entry's address and is within its validity period, and MUST NOT pin, record or compare the certificate between connections.

- **Acceptance**: Relay R listens with a self-signed certificate. With an entry whose trust control is off, R receives no request carrying the key, the relay state is registering and its detail states that the relay presents a self-signed certificate, naming `peers relay change <name> --trust-self-signed` and `relays.<name>.trust_self_signed`. Turn the control on in relays.yaml: the Broker registers. Delete R's certificate files and restart R so that it generates a new certificate: the Broker registers again with no configuration change. A self-signed certificate naming another host is refused with the control on.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_trust_test.go` `TestRelaySelfSignedTrustControl`

### REQ-relay-095

A relay MUST use, for each relayed connection, a fixed amount of forwarding memory, one buffer per direction allocated once when forwarding starts, independent of the bytes the connection carries. The relay's documentation and its status MUST state the memory one relayed connection takes.

- **Acceptance**: Transfer 1 GiB through one relayed connection: the relay allocates two forwarding buffers for it over the whole transfer. The page Run a relay and `peers-relay status` state the same memory per relayed connection for the relay's mode.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/usage_test.go` `TestREQRelay095_PerConnectionMemory`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay095_MemoryInServiceStatus`; `pkg/relay` `TestForwardPassesMessages` for the two forwarding buffers

### REQ-relay-096

At start and whenever its connection caps change, a relay MUST compare the memory its caps allow with the memory available to it: the limit of its control group when one is set, the host's physical memory otherwise. The memory the caps allow is `relay.max_relayed_connections` times the memory its documentation states per relayed connection, plus the connections `relay.max_connections` leaves beside two per relayed connection times the memory stated per other connection. When the caps allow more than half of the available memory, the relay MUST warn in its log and in its status, naming the item whose term is the larger and a value of it that brings the total within half.

- **Acceptance**: With the memory available to the relay set to 128 MiB through the `peers_testenv` injection point, start a relay with `relay.max_relayed_connections` 4096: the log and the status carry the warning, naming `relay.max_relayed_connections` and a value. Set it to that value in the configuration file: the warning leaves the status without a restart.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/usage_test.go` `TestREQRelay096_StartupMemoryCheck`

### REQ-relay-097

A relay MUST show, for each relay user, the bytes it has sent through the relay since the relay user was created and its current relayed connections, in `peers-relay status` and in `peers-relay user list`, and MUST write one usage line per relay user with traffic to its log every `relay.usage_log_interval`.

- **Acceptance**: A Broker of relay user U sends N payload bytes over a relayed link: both outputs show for U at least N bytes sent and one relayed connection, and for relay user V without traffic zero and zero. Within one `relay.usage_log_interval` the log has a line for U giving the bytes sent in the interval, the cumulative bytes and the current relayed connections, and no line for V. With no relay running, `peers-relay user list` shows the cumulative bytes and no current connections.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/usage_test.go` `TestREQRelay097_UsageVisible`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay097_UsageInServiceStatus`

### REQ-relay-098

A relay MUST keep each relay user's cumulative bytes sent across restarts, losing at most the counts of the last minute when it does not stop normally.

- **Acceptance**: After U's Broker sends N bytes, stop the relay with `peers-relay stop` and start it: `peers-relay user list` shows at least N for U. Send M more bytes, wait two minutes without traffic, and kill the relay process with SIGKILL: after a start, U shows at least N + M.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay098_UsageSurvivesRestart`

### REQ-relay-099

A relay MUST let its configuration set a traffic quota, for every relay user and for a single relay user: the bytes a relay user may send through the relay in one period of a day, a week or a month, each period ending at 00:00 UTC (weeks on Monday, months on the first), a quota of 0 meaning none. While a relay user's quota for the current period is used up, the relay MUST refuse its dials, stating that its traffic quota is used up and when the period ends, MUST refuse dials to its registrations as a limit of the target's relay user, and MUST close its relayed connections. When the period ends, the count starts from zero.

- **Acceptance**: Set `limits.quota` to 10 MiB and `limits.quota_period` to `day` for relay user U. U's Broker sends 10 MiB over a relayed link: the link closes, and a new pairing from U's Broker fails with "relay refused: this relay user's traffic quota is used up", stating the next 00:00 UTC; a pairing from relay user V's Broker to U's Broker fails with "relay cannot join the connection at this time"; links of V with relay user W stay up. Advance the relay's clock past 00:00 UTC through the `peers_testenv` injection point: U's Broker pairs again. With `limits.quota` 0, U is not limited.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/quota_test.go` `TestREQRelay099_QuotaAcceptance` and `TestREQRelay099_ZeroQuotaNotLimited`; `pkg/relay` `TestServerQuotaCrossingClosesConnections`, `TestServerQuotaDialerRefusal`, `TestServerQuotaTargetRefusalAtDial`, `TestServerQuotaTargetRefusalAtSplice`

### REQ-relay-100

A relay MUST tell a Broker whose relay API key it refuses which of three causes applies: it does not know the key, the key was revoked, or the key's relay user is disabled. The Broker MUST show that cause in the relay's detail and in the result of a pairing through the relay.

- **Acceptance**: Three Brokers present, respectively, a key the relay never issued, a revoked key and a key of a disabled relay user: each relay detail states its own cause, and a pairing through the relay from each fails with "relay rejected the API key" stating that cause. A key of a removed relay user is reported as unknown.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_key_refusals_test.go` `TestRelayKeyRefusalsDistinguishable`

### REQ-relay-101

Besides watching its users and keys file, a relay MUST compare that file's digest with the content it adopted at least once a minute and adopt a changed file. While watching the file fails, the relay MUST read the file often enough that a change is adopted within the bound of `REQ-relay-039`, and MUST show in its status that watching the file failed and why.

- **Acceptance**: Through the `peers_testenv` injection point, make the relay's file watch deliver no notification without reporting a failure, then disable a relay user by editing the file: within 70 seconds that user's keys are refused. Make the watch fail: `peers-relay status` states that watching the users and keys file failed and the reason, and a relay user disabled by editing the file has its keys refused within 10 seconds.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay101_DigestCheckFindsSilentChange`, `TestREQRelay101_WatchFailureFallsBack`; `test/e2e/system/relay_service_control_test.go` `TestRelayServiceStatusUsersWatchFailed`

### REQ-relay-102

`peers-relay` MUST replace the users and keys file atomically, so that the relay and every other reader see either the old or the new content in full, and MUST keep the file's owner, group and mode.

- **Acceptance**: Run 200 `peers-relay` changes in a loop while a Broker registers again and again with a key present throughout: the key is never refused, and the relay's log has no failure to read the file. After these changes the file keeps its owner, group and mode, at user level and at system level (`REQ-relay-062`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay102_ReplacementUnderLoad` (user level), `test/e2e/system/relay_file_permissions_test.go` `TestRelayUsersFileReplacedSystemLevel` (system level)

### REQ-relay-105

`peers-relay user add` MUST be able to issue a relay API key to the new relay user in the same step, under the rules of `peers-relay key issue`.

- **Acceptance**: `peers-relay user add alice --issue-key --key-note laptop` creates relay user alice, prints one key, waits until the running relay has adopted it as `REQ-relay-039` specifies, and a Broker configured with the key registers. With `--issue-key --key-file <path>` the key is written to the file as `REQ-relay-040` specifies and not printed.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay105_UserAddIssuesKey`

### REQ-relay-106

A Broker MUST cap at 10 minutes a wait that a relay states in a refusal. While it waits before its next attempt at a relay, it MUST show in that relay's detail that it is waiting and until when, and while a dialer waits before its next attempt to re-establish a link through a relay, it MUST show the same in that peer's status detail.

- **Acceptance**: A test relay refuses a registration and states a wait of one day: the Broker's next attempt reaches the relay no later than 10 minutes plus the offset of `REQ-relay-031` after the refusal, and meanwhile the relay's detail states that the Broker waits and a time no later than that. A test relay refuses B's attempt to re-establish its link with A, stating a wait of one day: B's next attempt reaches the relay no later than 10 minutes after the refusal, and A's status detail in B's `list_brokers` result and in `peers broker list` states until when B waits.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_waits_test.go` `TestRelayWaitCapped`

### REQ-relay-107

A Broker MUST check every value a relay sends against a fixed form before it shows, logs or uses it, MUST treat a value of any other form as a protocol error, reporting the relay unreachable and naming the field but never its content, and MUST NOT follow a redirect from a relay.

- **Acceptance**: A test relay answers with, in turn, a relay user name holding a newline and an instruction to agents, a canonical address with a space in it, a limit name the protocol does not define, a dial id of 200 characters, and a 307 redirect to `http://` at the same host: in each case the relay's detail states a protocol error naming the field, none of these values appears in any `list_brokers` result, terminal output or the Broker's run log above level `debug`, no request reaches the redirect's target, and no request path the test relay receives contains the long dial id.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_protocol_test.go` `TestRelayValuesValidated`

### REQ-relay-069

A relay MUST serve relay protocol version 2, an HTTP/1.1 API through which a Broker authenticates with its relay API key, registers, receives dial notifications, dials and accepts, and MUST offer no other HTTP version. A Broker MUST send every request to a relay over HTTPS, to the relay itself or to a gateway in front of it.

- **Acceptance**: Run the relay once with `relay.tls` set to `off` behind a test gateway that terminates TLS, and once with `relay.tls` set to `self_signed` and no gateway. In both, two Brokers pair and exchange a message through the relay, and every byte recorded through the dial proxy between each Broker and the address of its relay entry belongs to TLS records: no HTTP request line, header or relay API key appears in plaintext. Against the relay in `self_signed` mode, a TLS client that offers ALPN `h2` and `http/1.1` negotiates `http/1.1`, and one that offers only `h2` completes no handshake.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/controlplane_test.go` `TestREQRelay069_ControlPlaneOverHTTPS`

### REQ-relay-070

A relay MUST answer a request under another protocol version's path with the protocol versions it supports, and a Broker that reaches a relay that does not speak relay protocol version 2 MUST report the relay unreachable, stating that the relay does not speak relay protocol version 2.

- **Acceptance**: A request to a path under `/v1/` on a relay is answered 404 with the supported versions `[2]`. A Broker's relay entry names a test server that answers every `/v2/` path with 404 and the supported versions `[3]`: the relay state is registering, its detail states that the relay does not speak relay protocol version 2, and a pairing through that address fails with "relay unreachable" stating the same.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_protocol_test.go` `TestRelayProtocolVersionStated`

### REQ-relay-071

A relay MUST refuse a request that carries an `Origin` header before it checks the request's credential, and close its connection, and MUST send `Cache-Control: no-store` and no CORS header on every response.

- **Acceptance**: A test client sends `GET /v2/me` with a valid relay API key and an `Origin` header: the answer is a refusal, the connection is closed, and the relay counts no request against the key's relay user. Every response the test client receives in the acceptance of `REQ-relay-069` carries `Cache-Control: no-store` and no header beginning with `Access-Control-`.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/controlplane_test.go` `TestREQRelay071_BrowserRequestsRefused`

### REQ-relay-072

A relay MUST end a relay registration that has received no keepalive for `relay.registration_timeout`, and a Broker MUST treat its relay registration as lost when nothing arrives on its registration stream for three heartbeat intervals, or when the relay answers a keepalive that the registration has ended.

- **Acceptance**: Make the test gateway keep a registered Broker's connections open while forwarding nothing on them: within three heartbeat intervals the Broker's relay state is registering, within `relay.registration_timeout` a dial to its rendezvous id is refused with "target not registered at the relay", and once forwarding resumes the Broker registers again without user action.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_liveness_test.go` `TestRelayRegistrationLiveness`

### REQ-relay-073

A relay registration and an idle relayed link MUST stay up through a gateway whose idle timeout on streamed responses and WebSocket connections is 30 seconds.

- **Acceptance**: Behind a test gateway with a 30-second idle timeout, a registered Broker with no dial stays registered for 10 minutes without registering again, and a relayed link between two Brokers that exchange no message stays established for 10 minutes.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/dataplane_test.go` `TestREQRelay073_GatewayIdleTimeout`

### REQ-relay-074

A relay MUST join a data connection to a relayed connection only when the data connection presents, as its first credential, a relay token the relay issued through its control plane for that dial and that side, within the token's lifetime and not used before. A relay token MUST be bound to the relay user and the relay API key that obtained it, to one dial and to its purpose, dial or accept, and MUST NOT be bound to a client address.

- **Acceptance**: With a test client holding a valid key: a data connection presenting a relay token after `relay.token_lifetime` is refused as expired; presenting a token whose slot another data connection already took is refused as used; presenting a token with its purpose byte or dial id altered is refused as invalid; presenting a token obtained before a relay restart is refused as invalid. A token presented from a source address other than the one that obtained it, through the dial proxy, is accepted. In every refused case nothing is forwarded.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/dataplane_test.go` `TestREQRelay074_DataConnectionTokens`

### REQ-relay-075

A relay MUST state, in the dial notification, in its answer to a dial and in its answer to an accept, the same list of data-plane protocols at which the relay token is valid, in its order of preference. A Broker MUST open its data connection with the first stated protocol it supports, only at the host and port of its relay entry; a dialer that supports none of them MUST open no data connection, and a target that supports none of them MUST decline the dial without accepting it, giving as its reason that it supports none of the stated protocols.

- **Acceptance**: A test relay states only an unknown protocol: the dialer opens no data connection and reports "relay unreachable" with the cause that no data-plane protocol is supported, and the target declines the dial with the reason that it supports none of the stated protocols and sends no accept for it. A test relay states an unknown protocol followed by `websocket`: the link is established over WebSocket. A test relay states a `websocket` endpoint at another host: the Broker opens no connection to that host.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_protocol_test.go` `TestRelayDataPlaneNegotiated`

### REQ-relay-076

A relay MUST carry each side of a relayed connection as a WebSocket connection to the same host and port as its control plane, with the relay token in the upgrade request's `Authorization` header and never in the URL, and MUST forward the two Brokers' end-to-end TLS bytes unchanged.

- **Acceptance**: Through a test gateway that logs request lines and forwards WebSocket upgrades, two Brokers pair and exchange messages: the gateway's log has upgrade requests to `/v2/connect` whose request lines carry no relay token, and the bytes the relay reads from one side equal the bytes the other side receives.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/dataplane_test.go` `TestREQRelay076_WebSocketDataPlane`

### REQ-relay-077

A relay whose configuration sets `relay.tls` to `self_signed` MUST listen with HTTPS using a certificate it generates itself, naming the host of `relay.address`, and MUST keep the same certificate across restarts until that host changes or the certificate files are missing.

- **Acceptance**: Start a relay with `relay.tls` set to `self_signed`: it listens with HTTPS, and the certificate a client receives is self-signed and names the host of `relay.address`. Restart it: the certificate is the same. Change the host of `relay.address` and restart: the certificate is new and names the new host. The relay's configuration has no item naming a certificate file or a key file.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/selfsigned_test.go` `TestREQRelay077_SelfSignedCertificate`; `test/e2e/relayreg/start_test.go` `TestREQRelay104_RemovedKeysTolerated` (the last clause of the acceptance: no item names a certificate file or a key file; the keys REQ-relay-104 lists are ignored)

### REQ-relay-079

A relay whose configuration sets `relay.tls` to `off` MUST listen with plain HTTP, by default on the loopback interface, and, when its listen address is not a loopback address, MUST warn at every start, in its log and in its status, that the hop from the gateway must be the loopback interface or an encrypted network, naming `relay.listen`.

- **Acceptance**: Start a relay with `relay.tls` set to `off` and `relay.listen` not set: it listens on `127.0.0.1:17444`, with no warning. Set `relay.listen` to `:17444` and restart: the log and `peers-relay status` carry the warning, naming `relay.listen`.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/controlplane_test.go` `TestREQRelay079_PlainHTTPBehindGateway`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay079_WarningInServiceStatus`

### REQ-relay-080

A relay MUST require `relay.address` and report it, in canonical form, to every authenticated Broker. It MUST refuse a relay registration that names the relay by any other address, stating its canonical address, and the Broker MUST then stop registering at that relay until the entry changes or the Broker restarts, stating that the relay names itself by its canonical address while the entry names it otherwise, and that the two must match. A text that suggests a command setting the entry's address to the canonical address MUST present that address as the relay's own statement and tell the reader to check that it is the relay they intend before running the command.

- **Acceptance**: R's `relay.address` is `relay.example.test`. A Broker's entry names R as `203.0.113.9`: the relay state of R is registration failed, the detail names both addresses, written `relay.example.test` and `203.0.113.9`, and states that they must match, and no further registration attempt reaches R; where the detail suggests `peers relay change <name> --address relay.example.test`, it says that this is the address the relay states for itself and tells the reader to check it before running the command. Change the entry's address to `relay.example.test` in relays.yaml: the Broker registers without a restart, and its relay address at R is `relay://relay.example.test:443/<rendezvous id>`.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_address_test.go` `TestRelayCanonicalAddress`

### REQ-relay-110

Where a person writes a relay's address, in `relays.<name>.address` of a Broker's configuration, in `--address` of `peers relay add` and `peers relay change`, and in the relay's `relay.address`, the port MAY be left out, and a missing port MUST mean port 443; an IPv6 address MUST be written in brackets, with or without a port. An address written without a port and the same address with port 443 MUST name the same relay, and the rendezvous id, the relay address in the advertised address list, in a card and in a one-time pairing key, the canonical address the relay reports, and the address that `peers relay add` and `change` write to relays.yaml MUST carry the port, 443 included, exactly as for the address written with `:443`. The `--relay` option of an [embedded Broker](../../glossary.md) is covered by `REQ-embedded-broker-021`.

- **Acceptance**: A system-level relay R has `relay.address` set to `127.0.0.1` and no `relay.listen`. On the same host, `peers relay add r --address 127.0.0.1 --key-file - --trust-self-signed` writes `127.0.0.1:443` as the entry's address, the Broker registers at R, and its advertised addresses include `relay://127.0.0.1:443/<rendezvous id>`; `peers relay change r --address 127.0.0.1:443` leaves that relay address unchanged. An entry whose address is `[::1]` loads as `[::1]:443`, and one whose address is `::1` is refused, naming `relays.<name>.address` and stating that an IPv6 address must be written in brackets.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayDefaultPortSystemLevel`; unit tests `TestRelayAddressDefaultPort` in `internal/config/relays_test.go` (the IPv6 clauses)

### REQ-relay-111

Text written for people that names a relay by its host and port MUST write a relay on port 443 without the port and a relay on any other port with it: the lines and the table of `peers relay add`, `change`, `remove` and `list`, the Relays table of `peers-broker status`, the `PATH` column of `peers broker list`, the link line of `peers broker connect`, the address line of `peers-relay status`, and every hint, detail, warning and error that names a relay's host and port. A relay address `relay://<host:port>/<rendezvous id>` MUST keep its port wherever it is shown, and so MUST a command line printed to be run on another host and a configuration value that `get_config` or `peers-broker config get` gives.

- **Acceptance**: In the setup of `REQ-relay-110`, `peers relay add` prints `Added relay entry r (127.0.0.1) to the user-level Broker's relay entries file <path>.`; `peers relay list` and the Relays table of `peers-broker status` show `127.0.0.1` under `ADDRESS`; `peers-relay status` shows `address:` `127.0.0.1`; the header of `peers-broker status` shows `relay://127.0.0.1:443/<rendezvous id>`; `peers-broker config get relays.r.address` gives `127.0.0.1:443`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayDefaultPortSystemLevel`

### REQ-relay-081

A relay MUST refuse a rendezvous id that is not exactly 32 characters from the lowercase Crockford Base32 alphabet, before using it or writing it to its log.

- **Acceptance**: A test client registers and dials with rendezvous ids of 31 and 33 characters, with uppercase letters and with a newline: each request is refused as malformed. It registers and dials with a 4 KiB string: each request is refused as over the request size limit. The relay's log, at level `debug`, contains none of these values.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/registration_test.go` `TestREQRelay081_RendezvousIDFormat`

### REQ-relay-082

A relay MUST accept a relay registration only with a statement signed by the Broker's identity key over a nonce the relay issued to the registering relay user and has not accepted before, the relay's canonical address and the rendezvous id. It MUST refuse a public key that is not the canonical encoding of an Ed25519 point or that is of small order.

- **Acceptance**: A test client records a valid registration request. Sending it again at the same relay is refused; sending it to another relay is refused; a nonce relay user U obtained, presented in a registration under relay user V's key, is refused; a nonce presented after 30 seconds is refused; a registration with a small-order public key, and one with a non-canonical encoding, are refused. In each refused case the rendezvous id gains no registration.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/registration_test.go` `TestREQRelay082_RegistrationStatementBound`

### REQ-relay-083

A relay MUST give the target of each dial notification an opaque dialer tag that is the same for every dial from one relay user to registrations of one other relay user, differs for another dialer relay user or another target relay user, stays the same across relay restarts, and reveals neither relay user's name.

- **Acceptance**: Test clients: U dials T's registration twice, and again after a relay restart: the three tags are equal. W dials T's registration: the tag differs. U dials X's registration: the tag differs from U's tag at T. No tag contains the bytes of a relay user's name.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/registration_test.go` `TestREQRelay083_DialerTag`

### REQ-relay-084

A deadline that belongs to one relay user's request or connection MUST NOT end another relay user's registration, request or connection.

- **Acceptance**: A test client of relay user U dials the Broker of relay user V repeatedly and never opens its data connection, each dial reaching `relay.accept_timeout` or `relay.pair_timeout`: V's Broker stays registered throughout, without registering again, and a dial from a Broker of relay user W to V's Broker is joined during that time.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/registration_test.go` `TestREQRelay084_TimingIsolation`

### REQ-relay-085

A dial whose two data connections the relay has not yet joined MUST count against the dialer's relay user's limit on relayed connections and against an allowance of 8 such dials from the dialer's relay user to registrations of any one other relay user, and MUST NOT count against the target's relay user's limit on relayed connections.

- **Acceptance**: (a) V's limit on relayed connections is 32, so the dialer's share of it is 16, and U's limit is 16. A test client of U dials registrations of V's Broker 8 times and opens none of its data connections: U's ninth such dial is refused with "relay refused: this relay user exceeded a limit", naming the pending dials. After the pending dials end, U's dial to V's Broker is joined. (b) V's limit on relayed connections is 4. Test clients of two relay users, U1 and U2, each hold 2 pending dials to V's Broker and open none of their data connections: a dial from a Broker of a third relay user W to V's Broker is still joined.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admission_test.go` `TestREQRelay085_PendingDialsChargedToDialer`

### REQ-relay-086

The dials from one dialer's relay user to registrations of one other relay user whose two data connections the relay has not yet joined, together with that dialer's relay user's relayed connections to them during the first 20 seconds after the relay joins their two data connections, MUST NOT exceed half of that other relay user's limit on relayed connections, rounded down and at least 1. The relay MUST check this share when it receives a dial, and MUST refuse a dial beyond it with "relay refused: this relay user exceeded a limit", naming the share of one relay user's relayed connections and stating no value; it MUST NOT refuse the join of a dial's two data connections for the share. Dials to registrations of the dialer's own relay user MUST NOT count toward the share.

- **Acceptance**: V's limit on relayed connections is 8 and U's is 32. A test client of U dials registrations of V's Broker four times and opens none of the data connections: its fifth dial is refused with "relay refused: this relay user exceeded a limit", naming the share and no value. After those dials end, the test client dials V's Broker four times, opens both data connections through to the join each time and then sends nothing: a fifth dial made while the four are joined is refused the same way, while a Broker of relay user W dials V's Broker and is joined. A test client of U dials a registration of U's own Broker six times within 20 seconds and opens both data connections each time: all six are joined. Six Brokers holding U's keys pair with V's Broker through the relay, four of them at once and the other two more than 20 seconds after the fourth join, each end-to-end handshake completing: all six relayed connections are joined and stay up.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admission_test.go` `TestREQRelay086_DialerShareOfTargetLimit`

### REQ-relay-087

A relay MUST limit, per relay user, the connections whose latest request authenticated with one of that user's relay API keys, to a limit set in its configuration, refusing a request beyond it with the name of that limit. A connection from an address in `relay.trusted_gateways` MUST count against that limit only while it carries an open registration stream or a request in flight, so that idle connections a gateway keeps for reuse are charged to no relay user. The relay MUST close the connection after every answer that refuses a credential or a permission (401, 403), names nothing the caller may act on (404), refuses for a rate or connection limit (429), or is given before the request authenticated, and MUST count an accept or decline of a dial that does not exist or is not the caller's as an attempt of the caller's relay user.

- **Acceptance**: With `limits.control_connections` 4 for relay user U, a test client of U opens five connections, each sending one `GET /v2/me` and staying open: the fifth request is refused, naming the limit on control-plane connections, and its connection is closed, while the other four stay open. A keepalive for a registration id that does not exist is answered and its connection closed. Accepts of random dial ids beyond `limits.attempts_per_minute` within one minute are refused as attempts. A request with an unsupported method sent before any credential is answered and its connection closed. Behind a test gateway listed in `relay.trusted_gateways` that spreads requests over a pool of 20 upstream connections and keeps them open, a Broker of U with one registration and `limits.control_connections` 4 sends its keepalives over many of these connections for 5 minutes: no request is refused for the limit on control-plane connections. Throughout, a Broker of relay user V registers at the relay and is joined by a dialer of V.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admission_test.go` `TestREQRelay087_ControlConnectionsBounded`

### REQ-relay-088

While more than half of the relay's unauthenticated slots are in use, the relay MUST shorten the time it allows an unauthenticated connection to send its first complete request, linearly with occupancy, down to one fifth of `relay.handshake_timeout`, and at least one second, when every slot is in use.

- **Acceptance**: With `relay.handshake_timeout` 10 seconds and `relay.max_unauthenticated` 100: with 40 idle connections held, a further idle connection is closed 10 seconds after it opened; with 100 held, every idle connection is closed within 2 seconds of the moment all slots filled.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/connlimits_test.go` `TestREQRelay088_DeadlinesShortenUnderPressure`

### REQ-relay-089

A relay MUST take the source of a connection from the header `relay.client_address_header` only when the connection comes from an address in `relay.trusted_gateways`, and from the connection's peer address otherwise.

- **Acceptance**: A test gateway listed in `relay.trusted_gateways` forwards several clients, setting `X-Forwarded-For`: client A above `relay.max_unauthenticated_per_source` has its next connection closed while client B, through the same gateway, connects. Remove the gateway from the list: all its clients count as one source, and `peers-relay status` shows that forwarding headers arrived from a peer that is not trusted.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/connlimits_test.go` `TestREQRelay089_TrustedGatewaySource`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay089_UntrustedForwardingInServiceStatus`

### REQ-relay-090

A relay MUST limit the relayed connections it carries in total, pending dials included, to `relay.max_relayed_connections`, and refuse a dial beyond it with the reason that the relay is full.

- **Acceptance**: With `relay.max_relayed_connections` 2 and two relayed links up between Brokers of other relay users, a third pairing through the relay fails with "relay is full", naming no relay user, and both links stay up.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admission_test.go` `TestREQRelay090_RelayFull`

### REQ-relay-091

A relay MUST limit the bytes per second it forwards in total to `relay.bandwidth`, slowing every relayed connection when the total is reached and closing none.

- **Acceptance**: With `relay.bandwidth` 1 MiB/s and every relay user's bandwidth limit above it, two relayed connections of different relay users transfer at once: their combined rate does not exceed 1 MiB/s over any 10-second window, each receives a share, and both stay open.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/bandwidth_test.go` `TestREQRelay091_RelayWideBandwidth`

### REQ-relay-092

Against its bandwidth limits, a relay MUST charge each message a relayed connection carries at least 512 bytes, MUST close a data connection that sends a message with no payload, and MUST answer at most one WebSocket ping per data connection per second. It MUST close, as a protocol error, a data connection that sends a fragmented message, and one that sends more than 2 control frames per second beyond the ping it answers. Usage and the traffic quota MUST count payload bytes only.

- **Acceptance**: With relay user U's bandwidth limit at 64 KiB/s, a test client of U sends one-byte messages as fast as it can for 10 seconds: at most 1408 of them are forwarded (ten seconds at 128 messages per second, and the one second's worth the bucket holds), and U's cumulative bytes sent grow by the number forwarded. A test client sends a binary message with no payload: its data connection is closed with a protocol error. A test client sends one ping per second for a minute: it receives a pong for each, and its data connection stays open. A test client sends 100 pings within one second: it receives at most one pong for them, and its data connection is closed with a protocol error. A test client sends a message in two fragments, and another sends a message of empty fragments that never ends: each data connection is closed with a protocol error, and nothing of either message is forwarded.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/bandwidth_test.go` `TestREQRelay092_BandwidthMinimumCost`; `pkg/relay` `TestLedgerBandwidthMinimumCost`

### REQ-relay-093

With no per-user limits in its configuration, a relay MUST allow each relay user at most 32 relayed connections, at most 1 MiB of bytes sent per second, at most 600 registration and dial attempts per minute and at most 120 dials per minute to one rendezvous id. These rates MUST admit the redials of a Broker that re-establishes links with several peers through the relay at `link.reconnect_min` while each peer is reconnecting.

- **Acceptance**: With the default configuration, relay user U holds 32 relayed connections, reached without meeting the share of one target relay user's limit or the allowance of pending dials, by spreading the dials over several target relay users, or by completing the handshakes of dials to one target more than 20 seconds apart; the 33rd dial is refused, naming the limit and the value 32. A single transfer from a Broker of U proceeds at no more than 1 MiB/s. A test client of U dials one rendezvous id 121 times within one minute: the 121st dial is refused, naming the limit on dials to one rendezvous id and the value 120. A Broker of U is linked through the relay with three peers whose Brokers are registered there; stop the three peer Brokers, keep `link.reconnect_min` at `1s` and `link.reconnect_grace` at `2m`: during the grace period no dial of U's Broker is refused for a limit, and each peer Broker started again within it is linked again at the next redial.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admission_test.go` `TestREQRelay093_DefaultLimits`

### REQ-relay-094

A relayed connection whose dialer and target authenticated as the same relay user MUST count twice against that relay user's limit on relayed connections once its data connections are joined.

- **Acceptance**: With relay user U's limit on relayed connections at 4, test clients of U dial a registration of U twice and both are joined; a third such dial is refused, naming the limit.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admission_test.go` `TestREQRelay094_SelfDialCountsTwice`

### REQ-relay-103

A relay MUST check, at start and before adopting a changed file, its configuration file and its users and keys file: at user level each MUST be a regular file owned by the account the relay runs as and granting group and others no permission (mode 0600); at system level each MUST be a regular file owned by root, with the relay account's group as its group, writable by root only and granting others no permission. At start it MUST also check that its data directory is owned by the account it runs as and grants group and others no permission. A failing check at start MUST stop the relay from starting (`REQ-relay-060`), naming the file, its owner, group and mode, and the owner, group and mode required; at a reload the relay MUST keep the content it adopted before and show the failure in its status and its log. While `relay.address` is not set, the relay checks only the owner of its configuration file, and states a group or mode of that file that it would refuse once `relay.address` is set (`REQ-relay-060`).

- **Acceptance**: At user level, with `relay.address` set, with the users and keys file at mode 0664, and separately with the configuration file at mode 0640, the relay does not start, and the error names the file, its owner, group and mode and the mode required. While the relay runs, set the file to mode 0620 and issue a key by editing the file: the key is refused, and the status and the log state the file, its mode and that the change was not adopted. Restore mode 0600: the key is accepted. At system level, with the users and keys file at mode 0644, or with its group other than the relay account's group, the relay does not start, and the error names the required owner, group and mode. A users and keys file that is a symbolic link is refused at either level.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/start_test.go` `TestREQRelay103_FilePermissionsChecked`, `test/e2e/system/relay_file_permissions_test.go` `TestRelayFilePermissionsSystemLevel`

### REQ-relay-104

A relay whose configuration file sets `relay.tls_cert_file` or `relay.tls_key_file` MUST start, treat those keys as no longer used and ignore them, and warn at every start and every adoption of the file, in its log and in its status, naming each such key. Any other key the relay does not know MUST still make the file invalid.

- **Acceptance**: Add `relay.tls_cert_file` and `relay.tls_key_file` to a valid relay configuration file and start the relay: it starts, and its log and `peers-relay status` carry a warning for each key that names it and states that it is no longer used and ignored. Add an unknown key `relay.example`: the relay does not start, naming that key.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/start_test.go` `TestREQRelay104_RemovedKeysTolerated`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay104_RemovedKeysInServiceStatus`

### REQ-relay-108

A relay's configuration file MAY name the relay's data directory with `relay.data_dir`, an absolute path that applies at the next start; while the key is not set the data directory is `~/.peers/relay/` at user level and `/var/lib/peers-relay/` at system level. A relay MUST keep its dialer tag key, its usage file and its backup, and in `self_signed` mode its certificate and key, in the data directory in use, MUST neither read nor create them in the default directory while `relay.data_dir` names another one, and MUST NOT move files from a directory it used before. `peers-relay user list` MUST read the saved usage of a relay that does not run from the directory its configuration file names.

- **Acceptance**: At user level, create a directory D owned by the account with mode 0700 and set `relay.data_dir` to D, with `relay.address` set and `relay.tls` `self_signed`, before the relay's first start; start the relay: D holds `dialer-tag.key`, `tls/cert.pem` and `tls/key.pem`, the default data directory does not exist, and the status record names D as the data directory. After relay user U's Broker sends N bytes, restart the relay: `peers-relay user list` shows at least N for U. Stop the relay: D holds `usage.json`, and `peers-relay user list` shows at least N for U. Start it and change `relay.data_dir` while it runs: it keeps using D and lists `relay.data_dir` among the keys pending a restart.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/datadir_test.go` `TestREQRelay108_NamedDataDirectory`

### REQ-relay-109

A directory that `relay.data_dir` names MUST exist when the relay starts and MUST pass the owner, group and mode check that `REQ-relay-062` and `REQ-relay-103` set for the data directory. A missing directory, a symbolic link, a path that is not a directory, or a directory that fails that check MUST stop the relay from starting (`REQ-relay-060`) with an error that names the path, and the relay MUST NOT create the directory. A value that is not an absolute path MUST make the configuration file invalid, naming the key.

- **Acceptance**: At user level with `relay.address` set: with `relay.data_dir` naming a path that does not exist, the relay does not start, the error names the path and `relay.data_dir` and says it does not exist, and the path still does not exist; with it naming a symbolic link to a directory of mode 0700, the relay does not start and the error names the path as a symbolic link; with it naming a directory of mode 0750, the relay does not start and the error names the directory, its mode and the mode required; with `relay.data_dir: relay-data`, the relay does not start, naming the key.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/datadir_test.go` `TestREQRelay109_NamedDataDirectoryChecked`

### REQ-relay-112

When the relay sets aside `usage.json` or `usage.json.bak` as `<name>.unreadable-<time>`, it MUST, after writing the `relay: usage file unreadable` line, keep only the three newest set-aside regular files of that name and remove the older ones. A directory or other non-regular entry with a matching name is neither counted nor removed.

- **Acceptance**: With four older `usage.json.unreadable-*` files and four older `usage.json.bak.unreadable-*` files present and an unreadable `usage.json`, start the relay. The three newest `usage.json.unreadable-*` files and the three newest `usage.json.bak.unreadable-*` files remain, counted separately, and the Error line names the new set-aside; a non-regular entry with a matching name is left as it is.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/usagesetaside_test.go` `TestREQRelay112_SetAsideUsageFilesPruned`

### REQ-relay-113

`peers-relay user list --json` MUST write one document giving `level`, `users_file`, `usage` and `users`. `usage` gives `source`, one of `running`, `saved`, `none_saved` and `unavailable`, and, for `saved`, `saved_at`, and, for `unavailable`, `reason`. `users` lists each relay user sorted by name, giving `name`, `state` (`enabled` or `disabled`), `keys`, `note`, `registrations`, `relayed_connections` and `bytes_sent`. `keys`, `registrations`, `relayed_connections` and `bytes_sent` are integers, `keys` counting the user's keys that are not revoked. While the source is the running relay and the user has a traffic quota, an entry also gives `quota` (bytes per period), `quota_used` (bytes used in the current period) and `quota_resets_at` (when the period ends, in RFC 3339 UTC); all three are left out otherwise, including in every document whose source is not the running relay. The text table's `QUOTA` column shows `<used> / <quota>` using the commands' byte formatting while the relay runs and the user has a quota, and `-` otherwise. A count the source does not give MUST be left out, never written as 0, except that while the relay does not run a user absent from saved usage gives `bytes_sent` 0 and leaves out `registrations` and `relayed_connections`. The document MUST NOT carry a relay API key or a key hash.

- **Acceptance**: Cover each usage source: `running`, `saved`, `none_saved` and `unavailable`, the last with its `reason`. A count the source does not give is absent. `keys` is an integer. An entry from the running relay gives `quota`, `quota_used` and `quota_resets_at` when the user has a quota and leaves all three out otherwise, and no document from another source gives any of them. While the relay does not run, a user absent from saved usage reads `bytes_sent` 0 with `registrations` and `relayed_connections` absent. Standard output contains no `prk_` and no hash taken from the users file.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/json_test.go` `TestREQRelay113_UserListJSON`, `test/e2e/relayreg/quota_test.go` `TestREQRelay054_QuotaDisplay` (the quota members and text column) and `cmd/peers/relay_cmd_test.go` `TestRelayUserListJSON` (the `none_saved` and `unavailable` usage sources, the latter with its `reason`)

### REQ-relay-114

`peers-relay key list --json` MUST write one document giving `level`, `users_file`, `user` when an argument names one, and `keys`, each key giving `id`, `user`, `state` (`active` or `revoked`), `revoked_at` when the key is revoked, `note` and `created_at`, the times in RFC 3339 UTC. The document MUST NOT carry a relay API key or a key hash.

- **Acceptance**: With an argument and without one, the document gives the expected `keys` and, in the first case, `user`. A revoked key reads `state` `revoked` and gives its `revoked_at`. An unknown user exits 1 with empty standard output. Standard output contains no `prk_` and no hash taken from the users file.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/json_test.go` `TestREQRelay114_KeyListJSON`

### REQ-relay-115

`peers-relay config list` and `peers-relay config get <key>` MUST show the relay configuration file's keys and values, an address in canonical form with its port, to an account with read permission on that file, and MUST fail naming the file to an account without it. `peers-relay config list --json` and `peers-relay config get --json` MUST write the configuration document of `REQ-broker-config-145`: `entries` sorted by `key` for `list` and one entry for `get`, each entry giving `key`, `type` and `value`. The relay configuration file holds no secret key: every key's value is shown, an address in canonical form with its port, and no entry carries `set`; the relay's API keys live in its users and keys file as a hash of each key (`REQ-relay-023`).

- **Acceptance**: At user level with `relay.address` set, the owning account runs `peers-relay config list`: every key the file sets is listed with its value. `peers-relay config get relay.address` gives the canonical address with its port. An account without read permission on the file runs both commands: each fails, names the file and the missing permission, and shows no value. With `--json`, `list` writes the configuration's `entries` sorted by `key` and `get` writes one entry, each giving `key`, `type` and the value the file writes, and no entry carrying `set`, since the relay configuration file holds no secret key.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_config_cmd_test.go` `TestREQRelay115_RelayConfigCommands` (the text, the JSON entries with their values and no `set`, the canonical address and the read-permission acceptance at user level); `cmd/peers/relay_config_cmd_test.go` `TestRelayConfigListJSON` and `TestRelayConfigGetJSON`; `internal/relay/configedit_test.go` `TestConfigValuePermissions` (the read permission failure, skipped when run as root)

### REQ-relay-116

`peers-relay config set <key> <value>` MUST validate the whole resulting configuration as the relay's loader does and, when the value or the key is invalid, or when the account lacks write permission on the relay's configuration file, MUST fail naming the cause and write nothing. At the system level the command runs as root, since it writes the system-level relay's configuration file.

- **Acceptance**: At user level, the owning account sets a key to a valid different value: the command succeeds and the next `peers-relay config get` gives the new value. Set `relay.listen` to an invalid value: the command fails, names the key and the problem, and the file is unchanged. Set an unknown key: the command fails, names the key, and the file is unchanged. Run the command as an account without write permission on the file: it fails, names the file and the missing permission, and the file is unchanged. At the system level, `sudo peers-relay config set` writes `/etc/peers/relay.yaml`.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_config_cmd_test.go` `TestREQRelay115_RelayConfigCommands` (the invalid value, unknown key and write-permission acceptance at user level); `test/e2e/system/relay_config_system_test.go` `TestREQRelay116_RelayConfigSystemFile` (the system-level acceptance as root); `internal/relay/configedit_test.go` `TestSetConfigValueValidation` and `TestConfigValuePermissions`

### REQ-relay-117

A valid `peers-relay config set` MUST replace the relay's configuration file atomically with its owner, group and mode kept (`REQ-relay-103`) and with the file's comments and the order of its keys kept. When the change applies only at the next start, the command MUST say so in its output. A running relay MUST adopt the change as it adopts an edited configuration file.

- **Acceptance**: At user level with the relay running and the file owned by the account with mode 0600 and carrying comments: the owning account sets a key that applies at the next start and one the relay adopts while it runs. The output states that the first key applies at the next start; the file keeps its owner, group and mode and its comments and key order; the relay's log states that it reloaded the configuration, its status record keeps the same process id, and its pending restart list names the first key; after the next start the first key's new value takes effect.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_config_cmd_test.go` `TestREQRelay115_RelayConfigCommands` (comments, key order, owner and mode kept, the next-start report, the reload log, the unchanged process id and the pending restart list, and the value after the restart); `internal/relay/configedit_test.go` `TestSetConfigValueKeepsTemplate`, `TestSetConfigValueKeepsMode`, `TestConfigNextStartKeys` and `TestSetConfigValueConcurrent`

### REQ-relay-118

Every connection a Broker makes to a relay MUST go through the HTTP proxy the environment names for that relay, whether it is a control request, a registration stream or a data connection. The proxy for a relay MUST be the one `HTTPS_PROXY` or `https_proxy` names for `https://<relay host:port>`, and `NO_PROXY` or `no_proxy` MUST bypass it, as Go's proxy-selection rules decide the match ([REF-httpproxy](../../references.md)).

- **Acceptance**: With `HTTPS_PROXY` naming a user-space CONNECT proxy, the proxy sees the control requests, the registration stream and the data connections of one relayed link and no other connection of the Broker. With `NO_PROXY` naming the relay's host, the proxy sees none.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` covers the control requests, registration stream and data connections of a relayed link through the proxy, that the proxy sees no other connection, and the `NO_PROXY` bypass; the selection rules are also covered by `TestProxySelection` and `TestProxyTunnelsRelayConnections` in `internal/relayclient/proxy_test.go`

### REQ-relay-119

`HTTP_PROXY` MUST NOT select the proxy for a relay.

- **Acceptance**: With only `HTTP_PROXY` set to a user-space CONNECT proxy and `HTTPS_PROXY` unset, the proxy sees none of the Broker's relay connections, and every relay connection is direct.
- **Status**: Implemented
- **E2E test**: Covered by the unit test `TestProxySelection` in `internal/relayclient/proxy_test.go`

### REQ-relay-120

A relay whose host is a loopback address or `localhost` MUST be reached directly, whatever the proxy variables name.

- **Acceptance**: With `HTTPS_PROXY` naming a user-space CONNECT proxy and the relay entry naming `127.0.0.1:<port>`, and separately `localhost:<port>`, the proxy sees no connection and the relay is reached directly.
- **Status**: Implemented
- **E2E test**: Covered by the unit tests `TestProxySelection` and `TestStatusProxyEmptyWhenDirect` in `internal/relayclient/proxy_test.go`

### REQ-relay-121

The Broker MUST read the proxy environment once when the process starts, so a changed proxy variable takes effect only after a restart.

- **Acceptance**: Changing `HTTPS_PROXY` while the Broker runs changes nothing until it restarts, after which its connections go through the new proxy.
- **Status**: Implemented
- **E2E test**: Covered by the unit test `TestProxyEnvironmentReadOnce` in `internal/relayclient/proxy_test.go` for reading the variables once, and by the "407 authentication required" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` for the restart that picks up the changed URL

### REQ-relay-122

Every dial that is not a connection to a relay MUST stay direct, a direct link between Brokers and a pairing dial to a direct address alike.

- **Acceptance**: With `HTTPS_PROXY` naming a user-space CONNECT proxy, a direct link between two Brokers and a pairing dial to a Broker's direct address reach the peer without the proxy, which sees no connection.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` ("direct dials stay direct") pairs two Brokers directly with the proxy named and checks that it sees no connection

### REQ-relay-123

To reach a relay through a proxy, the Broker MUST open an HTTP `CONNECT <relay host:port>` tunnel ([REF-rfc9110-connect](../../references.md)) through which TLS to the relay runs end to end, when the proxy URL's scheme is `http` or `https`.

- **Acceptance**: A user-space CONNECT proxy sees one `CONNECT <relay host:port>` for a relay connection and then the TLS handshake to the relay, which completes inside the tunnel. A proxy URL with the `https` scheme works.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy`; the tunnel itself is also covered by `TestProxyTunnelFailures`, `TestProxyBytesAfterAnswer` and `TestTLSToTheProxy` in `internal/relayclient/proxy_test.go`

### REQ-relay-124

TLS to an `https` proxy MUST be verified against the client's root certificate set, the system roots in production.

- **Acceptance**: A proxy URL with the `https` scheme whose certificate the client does not trust fails the relay connection; with the test authority added to the roots the connection completes.
- **Status**: Implemented
- **E2E test**: Covered by the unit test `TestTLSToTheProxy` in `internal/relayclient/proxy_test.go`

### REQ-relay-125

A user and password in the proxy URL MUST be sent as `Proxy-Authorization: Basic`.

- **Acceptance**: A proxy that requires credentials accepts a proxy URL carrying the matching user and password, and the request it receives carries `Proxy-Authorization: Basic`.
- **Status**: Implemented
- **E2E test**: Covered by the "407 authentication required" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy`, which registers once the matching password is used, and by the unit test `TestProxyTunnelFailures` in `internal/relayclient/proxy_test.go`

### REQ-relay-126

The Broker's check of the relay's certificate inside the tunnel MUST be exactly that of a direct connection (`REQ-relay-006`, `REQ-relay-078`), so the relay API key and relay tokens MUST NOT be sent over a connection whose relay certificate fails it, and a proxy that intercepts TLS MUST fail that check.

- **Acceptance**: A CONNECT proxy that presents its own certificate in place of the relay's gives "relay certificate could not be verified", and the proxy sees no request carrying the relay API key.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` ("certificate inside the tunnel"); the same check is covered by the unit test `TestProxyCertificateCheckInsideTunnel` in `internal/relayclient/proxy_test.go`

### REQ-relay-127

A proxy value whose URL cannot be parsed, or whose scheme is other than `http` or `https`, a bare `http://` or `https://` included, MUST make every relay dial fail, with a detail naming the environment variable that carried it.

- **Acceptance**: A proxy value with the `socks5` scheme, one that cannot be parsed, and a bare `http://` or `https://` each make a relay dial fail with a detail naming the environment variable that carried it. Each sentence is asserted whole.
- **Status**: Implemented
- **E2E test**: Covered by the unit tests `TestProxyUnusableValue` and `TestUnusableProxyVariableFailsEveryDial` in `internal/relayclient/proxy_test.go`, which assert each fixed sentence whole for an unsupported scheme and for a value that cannot be parsed, a bare `http://` or `https://` included

### REQ-relay-128

A failed proxy step of a relay connection MUST be reported as the relay being unreachable, with a detail that states which step failed: the proxy could not be reached, the proxy refused the `CONNECT` with its status code, the proxy requires authentication, answering 407, TLS to an `https` proxy failed verification, or the proxy URL's scheme is unsupported. The detail MUST appear wherever that relay's failure appears: in the relay state detail of `peers-broker status`, in the `relays` item of `list_brokers`, and in the reason of a failed pairing (`REQ-relay-016`).

- **Acceptance**: Build one case for each detail: an unreachable proxy, a `CONNECT` refused with a status code, a 407 answer, a proxy TLS verification failure and an unsupported scheme. Each appears in the relay state detail of `peers-broker status`, in the `relays` item of `list_brokers` and in the reason a pairing through the relay fails.
- **Status**: Implemented
- **E2E test**: The "407 authentication required" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` checks the detail in `peers-broker status` and in the `relays` item of `list_brokers`, and its "pairing failure carries the proxy reason" case checks that the reason of a pairing through the relay carries the proxy sentence; each fixed sentence is covered by `TestProxyTunnelFailures`, `TestTLSToTheProxy`, `TestProxyUnusableValue`, `TestProxyErrorTexts` and `TestUnusableProxyVariableFailsEveryDial` in `internal/relayclient/proxy_test.go`

### REQ-relay-129

For a relay reached through a proxy, `peers-broker status` MUST write one line `relay <name>: reached through proxy <host:port>` below the Relays table, naming the proxy's host and port.

- **Acceptance**: With `HTTPS_PROXY` naming a proxy, `peers-broker status` writes `relay <name>: reached through proxy <host:port>` for each relay reached through it, in table order.
- **Status**: Implemented
- **E2E test**: The "registration, relayed link and messages" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` checks the line; the position and order are covered by `TestWriteStatusRelays` in `internal/mcpserver/termcmd/format_test.go`

### REQ-relay-130

With `--json`, each item of `relays` in the `peers-broker status` document MUST give `proxy`, the `host:port` of the proxy through which that relay is reached, when the environment selects one. The member is additive within format 1.

- **Acceptance**: `peers-broker status --json` parses as one object with `format` 1; each relay reached through a proxy gives `proxy` as that proxy's host and port, and a relay reached directly omits it.
- **Status**: Implemented
- **E2E test**: The "registration, relayed link and messages" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` checks that the document parses as one object with `format` 1 and that its relay carries `proxy` with the proxy's host:port, and its "NO_PROXY bypass" case checks that the proxied relay carries it and the directly reached relay omits it

### REQ-relay-131

No output MUST name the proxy's user or password: not `peers-broker status`, its `--json` document, the `relays` item of `list_brokers`, a pairing failure, or the run log.

- **Acceptance**: The proxy's password occurs in no standard output, tool result or run-log line.
- **Status**: Implemented
- **E2E test**: The "407 authentication required" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` checks `peers-broker status`, `list_brokers` and the run log for the password, and its "pairing failure carries the proxy reason" case checks a pairing failure's reason for it; the texts are also covered by `TestProxyCredentialsNeverReachTexts`, `TestProxyInfoLineNamesProxy` and `TestProxyUnusableValue` in `internal/relayclient/proxy_test.go`

### REQ-relay-132

When a relay is reached through a proxy, the run log MUST record that relay entry and the proxy's host and port, and MUST NOT record the proxy's user or password.

- **Acceptance**: With a run log at level Info, the run log has one line, its `level` is `info`, its event is `relay_proxy_reached`, it carries the entry's name and the proxy's `host:port`, its `message` is `relay <name>: reached through proxy <host:port>`, and the proxy's password occurs in no line.
- **Status**: Implemented
- **E2E test**: The "407 authentication required" case of `test/e2e/relay_proxy_test.go` `TestRelayThroughHTTPProxy` checks the single `relay_proxy_reached` line, its message and its fields; the line is also covered by `TestProxyInfoLineNamesProxy` in `internal/relayclient/proxy_test.go`

### REQ-relay-133

A relay MUST limit each relayed connection whose [connection type](../../glossary.md) is a link, in each direction, to `limits.link_connection_bandwidth` bytes per second, which MUST default to 1 MiB/s and be overridable per relay user, in addition to the relay user's and the relay-wide bandwidth limits (`REQ-relay-024`, `REQ-relay-091`).

- **Acceptance**: With `limits.link_connection_bandwidth` at 256 KiB/s and the relay user's bandwidth at 4 MiB/s, a transfer of messages over one relayed link proceeds at no more than 256 KiB/s in each direction and the link stays open; with a per-user override of 512 KiB/s for that relay user, at no more than 512 KiB/s. Without configuration, the value is 1 MiB/s.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/connection_bandwidth_test.go` `TestREQRelay133_LinkConnectionBandwidth`

### REQ-relay-134

A relay MUST limit each relayed connection whose connection type is a [file-transfer connection](../../glossary.md), in each direction, to `limits.file_connection_bandwidth` bytes per second, which MUST default to 512 KiB/s, be overridable per relay user and be set apart from `limits.link_connection_bandwidth`, in addition to the relay user's and the relay-wide bandwidth limits.

- **Acceptance**: With `limits.file_connection_bandwidth` at 256 KiB/s, `limits.link_connection_bandwidth` at 1 MiB/s and the relay user's bandwidth at 4 MiB/s, a relayed 16 MiB file transfer takes at least 60 seconds while a message sent over the relayed link between the same Brokers during it is delivered. Without configuration, the value is 512 KiB/s, and two relayed transfers of one relay user at once together proceed at no more than the relay user's bandwidth of 1 MiB/s.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQRelay134_FileConnectionBandwidth`

### REQ-relay-135

A relay MUST take a relayed connection's connection type from the dialing Broker's dial request, MUST pass it to the target Broker with the dial notification, and MUST refuse as invalid a dial request that does not state it.

- **Acceptance**: A Broker's relayed link and relayed file transfer are each charged against the per-connection limit of their type. A test client sends a dial request without a connection type: it is refused as invalid, and no dial notification reaches the target. The target Broker's record of each dial notification names the type the dialer declared.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQRelay135_ConnectionType`

### REQ-relay-136

While a link whose current connection the pair's acceptor opened is relayed, the acceptor MUST try the dialer's direct addresses at the direct probe interval (`REQ-broker-config-074`) and move the link to a direct connection when one succeeds.

- **Acceptance**: A is B's acceptor, both are registered at relay R and hold relay API keys for R, and A holds B's direct address (`REQ-broker-pairing-089`). Set on B `link.reconnect_grace` to 20 seconds and `link.redial_for` to 1 minute, and the interval to 1 minute on A. Have the test's dial proxy refuse A's and B's attempts to each other's direct addresses, stop A's Broker until B shows A as `stopped` (`REQ-broker-pairing-081`), and start A: the link is established through R, opened by A. Remove the refusal: within one interval the dial proxy records A opening a direct connection to B, A's and B's `list_brokers` results show the link as direct within 5 seconds after that connection opened, and B makes no attempt to A's direct addresses.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_opener_paths_test.go` `TestREQRelay136`

## Data Requirements

A relay keeps relay registrations, nonces, dials and relay tokens in memory only, so after a restart it holds none until Brokers register again. It stores no message content. It stores its relay users and a hash of each relay API key (`REQ-relay-023`), with each key's note, in its users and keys file; write permission on that file decides who administers relay users and keys (`REQ-relay-042`). The users and keys file keeps a revoked key's hash, marked revoked. The users and keys file, the relay's configuration file and its data directory belong to the relay service and are apart from the Broker's (`REQ-broker-config-090`). At system level the configuration file and the users and keys file are root's alone (`REQ-relay-062`); at user level they belong to the account whose relay it is (`REQ-relay-063`). Write permission on the relay's configuration file decides who changes the relay's configuration, which is done by editing that file or with `peers-relay config set` (`REQ-relay-116`). In its data directory the relay keeps the certificate and key it generates in `self_signed` mode and the secret from which it computes dialer tags. Its log holds one line per relayed connection (`REQ-relay-027`). A Broker keeps the fact that it has stopped connecting to a relay (`REQ-relay-034`) only in memory; a restart clears it.

## External Interface Requirements

Public certificate authorities: a Broker verifies the certificate of a relay or its gateway against them (`REQ-relay-006`), unless the entry's self-signed trust control accepts the relay's self-signed certificate (`REQ-relay-078`). Gateway: when one is deployed, it forwards HTTP/1.1 including WebSocket upgrades, streams event responses without buffering, keeps an idle timeout of at least 30 seconds on streamed responses and WebSocket connections, appends the client's address to `relay.client_address_header` or writes over it on every request, and does not log the `Authorization` header. HTTP proxy: when the environment names one for a relay, the Broker reaches the relay through an HTTP CONNECT tunnel (`REQ-relay-123`).

## Assumptions and Dependencies

- A relay and its gateway see who connects to whom, when and how much, and every relay API key and relay token presented. From a registration's public key a relay computes the Broker's fingerprint, so it can recognize one Broker at every relay where it registers; a rendezvous id per relay does not make a Broker's registrations unlinkable. A relay can link a dialer to a relay registration when the dialer also registers there, since registrations are per rendezvous id. A relay user can learn whether a Broker is registered at its relay by dialing its rendezvous id, rate-limited per dialer and rendezvous id. A party that holds both relay tokens of one dial, as the relay and its gateway do, can join the two data connections to each other. A relay user can hold up to half of another relay user's relayed connections with connections whose end-to-end handshake never completes, each for as long as the target Broker waits for that handshake, and can make the target Broker send the first bytes of that handshake, charged to the target's relay user. A relay can refuse, drop, delay or cut connections and claim that a target is not registered. None of this lets it read or alter content or impersonate a Broker.
- A relay API key is a bearer secret: whoever holds it can use the relay as its relay user. The key travels in every control-plane request, inside HTTPS, and is valid only at the relay that issued it. It does not let its holder pair with or reach a Broker (`REQ-relay-005`).
- A send in flight when a link moves from relayed to direct may return "Delivery unknown" (`REQ-agent-messaging-027`).
- A relay address in a public card reveals which relay a Broker uses and its rendezvous id there.
- A relay slows a side of a relayed connection whose sending relay user exceeds its bandwidth limit, and every side when the relay-wide limit is reached; it refuses nothing for bandwidth (`REQ-relay-066`, `REQ-relay-091`). Neither Broker is told, since the relay cannot speak inside the end-to-end encrypted connection; the slowing shows only in the relay's own log and status.
- Restarting the relay service, including the restart an update performs, drops every relay registration and relayed connection and every relay token on that relay; Brokers register again and re-establish their links as `REQ-relay-012`, `REQ-relay-030` and `REQ-broker-pairing-018` specify.
- The self-signed trust control gives up the protection of the relay API key against an active network attacker in exchange for needing no certificate authority; the end-to-end protection of links is the same either way.
- A trusted gateway's address list must not be a wide range, since every address in it can name its own source (`REQ-relay-089`).
