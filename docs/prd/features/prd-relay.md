# Relay

## Problem Statement

Two [Brokers](../../glossary.md) that cannot connect to each other directly, for example on two hosts both behind NAT, cannot pair or form a [link](../../glossary.md). Their users need such a link without having to trust whoever carries it: the party in the middle must not be able to read or alter what passes, or impersonate either Broker.

## Scope

This document covers the [relay](../../glossary.md): its [relay users](../../glossary.md) and [relay API keys](../../glossary.md) and their administration, [relay registrations](../../glossary.md) and how a Broker retries them, [rendezvous ids](../../glossary.md), the [relay address](../../glossary.md), how a Broker dials and verifies the other end through a relay, falling back to a [relayed link](../../glossary.md) and returning from it to a direct connection, the failure reasons a user sees when pairing through a relay, pairing through a relay the Broker has stopped using, the relay's limits and log, the relay's certificate and listen port, who owns the relay's files and which files `peers relay` acts on, and how the relay is provided. A relay is not a Broker. Relay configuration on the Broker, and installing and controlling the relay service as a [peers service](../../glossary.md), are specified in [Broker configuration, audit and operation](prd-broker-config.md), updating the relay service in [Automatic updates](prd-update.md), pairing through a relay in [Broker pairing and connection](prd-broker-pairing.md), and what listings show about relays in [Broker discovery](prd-broker-discovery.md).

### Out of Scope

- Forwarding messages through a third Broker.
- Chains of relays. A connection passes through one relay.
- A relay hosting [agents](../../glossary.md) or taking part in [topics](../../glossary.md), [rosters](../../glossary.md), [broker cards](../../glossary.md) or the [human channel](../../glossary.md).
- Human channel [adapters](../../glossary.md) using a relay.
- Interoperation through a relay with Brokers of releases that do not support relays.
- A command that makes a Broker resume, by hand, connecting to a relay it has stopped connecting to. A pairing initiated through such a relay does not resume it either.
- Self-registration of relay users, invite codes and limits on self-registration attempts.
- A relay user managing its own relay API keys.
- An administration interface the relay exposes to the network, and an administrator account or password of the relay's own.
- A local administration socket of the relay. Who administers relay users and relay API keys through `peers relay` is decided by write permission on the users and keys file (`REQ-relay-042`).
- A cap on the number of relay API keys a relay user holds, and expiry of relay API keys.
- Generating the relay's certificate, or obtaining one automatically from a certificate authority. The user supplies the certificate and its key (`REQ-relay-059`).
- Reading or modifying the relay's configuration through `peers config` or a tool, and modifying it through `peers relay`. The relay's configuration is changed by editing the relay's configuration file.
- An admin group for the relay. Access to the relay's files is decided by their owner and mode (`REQ-relay-062`, `REQ-relay-063`).

## Actors

| Actor | Authority |
|---|---|
| Relay administrator | An operating-system account that can log in to the relay host: root for the system-level relay, the owning account for a user-level relay (`REQ-relay-064`). With write permission on the relay's users and keys file, creates, lists, disables, enables and removes relay users and issues, lists and revokes relay API keys through `peers relay`, and may edit that file directly for a change that issues no key. With write permission on the relay's configuration file, changes the relay's configuration by editing that file, including the certificate file and key file it names. Installs and controls the relay service through `peers service`, at the level that follows from the account running the command (`REQ-broker-config-088`), and updates a system-level installation as root through `peers update` (`REQ-update-028`). |
| relay user | Holds relay API keys issued by the relay administrator and configures a key into a Broker. |
| Broker | Authenticates to a relay with a relay API key, keeps a relay registration at each relay it is set to register at, and dials [peers](../../glossary.md) through a relay. |
| relay | Joins two authenticated Brokers and copies the bytes between them. It is not trusted: it cannot read or alter content or impersonate a Broker, and it sees connection metadata. |

## Functional Requirements

### REQ-relay-001

A relay MUST NOT be able to read the content of a relayed link.

- **Acceptance**: Two Brokers pair through a relay, and agents on them exchange a message. Record every byte, in both directions, of every connection to the relay's address, each dialed through the test's dial proxy, and read the relay's log: no plaintext of the message body, agent names, topic names or the [pairing key](../../glossary.md) appears in either.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_confidentiality_test.go` `TestRelayCannotRead`

### REQ-relay-002

A relay that alters the bytes of a relayed link MUST NOT cause either Broker to accept altered content.

- **Acceptance**: A test relay changes bytes of the stream after it has joined two Brokers. No altered message is delivered to an agent on either side. A pairing attempted through the same test relay fails, and neither side stores the other's identity.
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
- **Status**: Not implemented
- **E2E test**: `test/e2e/relayreg/certificate_test.go` `TestREQRelay006_UntrustedCertificateKeepsRegistering` checks the three cases against a relay without a gateway; the case behind a test gateway arrives with the end-to-end tests of relay protocol version 2.

### REQ-relay-008

A relay MUST join two Brokers only when both have authenticated with a valid relay API key.

- **Acceptance**: A dialer with an invalid relay API key is refused with the reason "relay rejected the API key" (`REQ-relay-016`) and is joined to no Broker. A Broker with an invalid relay API key obtains no relay registration. In both cases the relay forwards nothing.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/auth_test.go` `TestREQRelay008_InvalidKeyForwardsNothing`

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

- **Acceptance**: Restart the relay, and separately cut the connection between the Broker and the relay and restore it. In each case, without user action, the relay state of that relay returns to registered, and a dialer reaches the Broker through the relay again.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay012_ReconnectsWithoutUserAction`

### REQ-relay-013

A relay MUST join a dialer only to a Broker registered at that same relay.

- **Acceptance**: A dialer names, at relay R1, a rendezvous id that is registered only at relay R2. It gets the reason "target not registered at the relay", and R1 makes no connection to R2.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_failures_test.go` `TestRelayPairingFailureReasons`

### REQ-relay-014

A dialer MUST try a peer's direct addresses first and then, except as `REQ-relay-034` provides, the relay addresses of relays for which it holds a relay API key, whatever its registration setting for that relay. While the peer is reconnecting (`REQ-broker-pairing-062`), the dialer MUST instead try first the address over which the link was last established, while that address is still a candidate and `REQ-relay-034` does not exclude it.

- **Acceptance**: A peer reachable directly is linked directly. With the direct path blocked, the link is relayed through a relay for which the dialer holds a key. With the direct path blocked and the dialer's registration set off for relay R (`REQ-broker-config-073`), the dialer still dials the peer's relay address at R and the link is established through R. With default settings, A is registered at relay R, its direct address is advertised but the path to it drops packets, so attempts on it time out rather than being refused, and B, A's dialer, is linked to A through R. Cut B's path to R for 10 seconds, so that the relayed connection ends and attempts to R time out, and restore it at an arbitrary moment: no round that starts after the restore tries the direct address before R, and both sides show connected within `link.dial_timeout` plus 3 seconds of the restore.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`, `test/e2e/relay_candidates_test.go` `TestRelayCandidates`, `test/e2e/relay_grace_test.go` `TestRelayGraceLastAddressFirst`

### REQ-relay-015

While a link is relayed, the dialer MUST try the peer's direct addresses at the direct probe interval (`REQ-broker-config-074`) and move the link to a direct connection when one succeeds.

- **Acceptance**: With the direct path blocked, the dialer's `list_brokers` result shows the link as relayed (`REQ-broker-discovery-019`). Unblock the direct path: within one interval the `list_brokers` result shows the link as direct, with no user action. With the interval set to 0, the link stays relayed after the direct path is unblocked.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`, `TestRelayDirectProbeOff`

### REQ-relay-016

When a pairing through a relay fails for one of the following reasons, the result MUST name that reason, distinguishable from each other reason in this list: relay unreachable; relay certificate could not be verified; relay rejected the API key; no API key for the relay named in the address; target not registered at the relay; endpoint reached through the relay is not the Broker the address names; relay refused: this relay user exceeded a limit; relay cannot join the connection at this time.

- **Acceptance**: Build one case per reason and initiate pairing through `connect_broker` and through `peers broker connect`. Each case fails with its own reason, distinguishable from each other reason in the list, in both results. Build the case "relay refused: this relay user exceeded a limit" by exhausting a per-user limit of the dialer's relay user (`REQ-relay-024`). Build the case "relay cannot join the connection at this time" twice, once by exhausting a per-user limit of the target's relay user and once by reaching the relay's total connection limit (`REQ-relay-026`): both give the same reason, and neither result names the other relay user or which limit was reached. A pairing through a relay that fails for a reason unrelated to the relay, such as a wrong pairing key, states the reason the pairing requirements give for it (`REQ-broker-pairing-011`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_failures_test.go` `TestRelayPairingFailureReasons`; `test/e2e/relay_pair_limits_test.go` `TestRelayPairingLimitRefusals`; `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`

### REQ-relay-017

The relay administrator MUST be able to create a relay user and issue a relay API key through `peers relay` on the relay host.

- **Acceptance**: As the relay administrator, create a user and issue a key: a Broker configured with that key registers at the relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay017_AdministratorCreatesUserAndKey`

### REQ-relay-018

Revoking a relay API key MUST close the live connections authenticated with it.

- **Acceptance**: A Broker holds a relay registration and a relayed link under key K. Revoke K: the registration and the link close, and reconnecting with K is refused with "relay rejected the API key" (`REQ-relay-016`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/revoke_test.go` `TestREQRelay018_RevokingKeyClosesRegistrationAndLink`

### REQ-relay-019

Disabling a relay user MUST close all of that user's live connections.

- **Acceptance**: A relay user holds two keys, each with a relay registration and a relayed link. Disable the user: both registrations and both links close, and reconnecting with either key is refused with "relay rejected the API key" (`REQ-relay-016`). Another relay user's registrations and links stay up.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/revoke_test.go` `TestREQRelay019_DisablingUserClosesBothKeys`

### REQ-relay-023

A relay MUST store only a hash of each relay API key, never the key itself.

- **Acceptance**: Issue a key, then search everything the relay stores on disk for it: the key is absent, and a Broker configured with it still registers.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyondisk_test.go` `TestREQRelay023_KeyIsNotStoredOnDisk`

### REQ-relay-024

A relay MUST limit, per relay user, the number of relay registrations, the concurrent [relayed connections](../../glossary.md), the connection attempts per minute and the bandwidth, each limit set in the relay's configuration.

- **Acceptance**: For each limit, set a small value in the relay's configuration and exceed it with the keys of one relay user U; for the limits on relayed connections and on connection attempts, U's keys are used on the dialing side. Registrations beyond the limit are refused, and that Broker's relay state is registering with a detail stating that the relay refused because a limit was exceeded (`REQ-broker-discovery-022`). Relayed connections and connection attempts beyond the limit are refused with "relay refused: this relay user exceeded a limit" (`REQ-relay-016`). Traffic beyond the bandwidth limit is slowed to it, and the relayed connection stays open. Another relay user V is unaffected in each case: Brokers holding V's keys register at the relay, and a dial from a Broker holding V's keys to a Broker registered under V's keys is joined.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/userlimits_test.go` `TestREQRelay024_RegistrationLimit`, `TestREQRelay024_RelayedConnectionLimit`, `TestREQRelay024_AttemptsPerMinute`, `test/e2e/relayreg/bandwidth_test.go` `TestREQRelay066_BandwidthThrottlesAndStaysOpen` and `internal/relay/splice_test.go` `TestSpliceBandwidthTargetLower`, `TestSpliceBandwidthDialerLower`, `TestSpliceBandwidthSharedTarget` (the rate the lower limit implies)

### REQ-relay-025

A relay MUST limit the handshake time and the idle time of each connection, each limit set in the relay's configuration.

- **Acceptance**: A connection that does not complete its handshake within the configured handshake time is closed. A relayed connection that carries no bytes for longer than the configured idle time is closed.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/auth_test.go` `TestREQRelay025_HandshakeAndIdleTimeouts`

### REQ-relay-026

A relay MUST limit the total number of connections and the number of unauthenticated connections per source, each limit set in the relay's configuration.

- **Acceptance**: With the total reached, a new connection is refused. With one source above its unauthenticated limit, that source's next connection is refused while another source still connects.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/connlimits_test.go` `TestREQRelay026_TotalConnections`, `TestREQRelay026_UnauthenticatedPerSource`

### REQ-relay-027

A relay MUST log one line per connection giving the relay user, the rendezvous id, the byte counts, the duration and the reason the connection closed.

- **Acceptance**: After two Brokers exchange a message over a relayed link and the link closes, the relay's log has one line for that connection with each of these fields filled, and no message content.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay027_ConnectionLogRecord`

### REQ-relay-028

The relay MUST be provided by the `peers` binary, with no binary of its own.

- **Acceptance**: A release of `peers` contains no other binary for the relay. On a host with that release installed, a relay service installed with `peers service install` and the parameter that selects the relay service (`REQ-broker-config-080`) accepts relay registrations from Brokers.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel` (Linux); the archive contents are checked by `scripts/check-archives`

### REQ-relay-030

After a relay registration fails or is lost, for a failure that `REQ-relay-033` and `REQ-relay-034` do not cover, a Broker MUST space its registration attempts by a wait that grows from `link.reconnect_min` to `link.reconnect_max` and returns to `link.reconnect_min` after a successful registration.

- **Acceptance**: Make the relay unreachable and record the times at which the Broker's registration attempts reach the relay's address: apart from the random offset of `REQ-relay-031`, the first wait equals `link.reconnect_min`, the waits grow, and they reach and then stay at `link.reconnect_max`. Make the relay reachable so that the Broker registers, then make it unreachable again: apart from the offset, the first wait equals `link.reconnect_min` again.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay030_WaitGrowsToReconnectMax`

### REQ-relay-031

Each wait between a Broker's attempts to register at a relay MUST carry a random offset.

- **Acceptance**: Several Brokers with the same `link.reconnect_min` and `link.reconnect_max` hold relay registrations at one relay. Restart the relay: the times at which their first registration attempts after the restart reach the relay are not all the same.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay031_RestartSpreadsFirstAttempts`

### REQ-relay-032

When a relay's refusal of a registration states a time to wait, the Broker MUST wait at least the longer of that time and its own backoff interval before its next attempt.

- **Acceptance**: A test relay refuses a registration and states a wait longer than `link.reconnect_max`: the Broker's next attempt reaches the relay no earlier than that wait after the refusal. A test relay refuses and states a wait shorter than the Broker's current backoff interval: the next attempt comes no earlier than that backoff interval after the refusal.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay032_RefusalRetryAfterBoundsWaits`

### REQ-relay-033

When a relay refuses a registration because the relay user exceeded a limit, or the Broker cannot verify the relay's certificate, the Broker MUST retry at `link.reconnect_max`.

- **Acceptance**: Exhaust the relay user's limit on relay registrations (`REQ-relay-024`) with other Brokers, then start a Broker with that user's key: apart from the random offset of `REQ-relay-031`, every wait between its attempts equals `link.reconnect_max` from the first refusal on. Separately, a relay presents a self-signed certificate and the Broker's entry has the self-signed trust control off (`REQ-relay-006`): every wait between its attempts equals `link.reconnect_max` from the first failure on, apart from the offset.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/waits_test.go` `TestREQRelay033_UserRegistrationLimitWaits`, `TestREQRelay033_CertificateFailureWaits`

### REQ-relay-034

When a relay rejects the Broker's relay API key, on a registration attempt or on a dial, or supersedes the relay registration the Broker currently uses (`REQ-relay-047`), the Broker MUST open no further connection to that relay, neither to register nor to dial, whether its registration there is set on or off.

- **Acceptance**: (a) Relay R, at which the Broker is set to register, rejects the Broker's key on a registration attempt: after that refusal no connection from the Broker reaches R for longer than the longest wait `REQ-relay-030` and `REQ-relay-031` allow, also when the direct path to a peer whose advertised address list has a relay address at R is blocked and the link with that peer is cut, and that peer stays not connected; the relay state of R is registration failed, with a detail stating that the relay rejected the API key (`REQ-broker-discovery-022`). (b) A test relay R ends the relay registration the Broker currently uses, stating that it was superseded by another registration under the same identity: no connection from the Broker reaches R for the same period, the relay state of R is registration failed, and its detail states that the registration was superseded by another registration under the same identity. (c) Relay R, at which the Broker's registration is set off, rejects the Broker's key on a dial made after the direct path to a peer whose advertised address list has a relay address at R is blocked and the link is cut: after that dial no connection from the Broker reaches R for the same period, and the relay state of R stays registration off (`REQ-broker-discovery-025`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/stop_test.go` `TestREQRelay034_KeyRefusedStopsConnections`, `TestREQRelay034_SupersededStopsConnections`, `TestREQRelay034_RegistrationOffDialRefused`

### REQ-relay-036

A Broker that has stopped connecting to a relay under `REQ-relay-034` MUST resume, registering there when set to register and dialing through it in either case, when that relay's entry in the configuration changes or the Broker restarts.

- **Acceptance**: Registration set on: stop the Broker's connections to relay R by revoking its key, then replace R's relay API key in the configuration file with a valid one while the Broker runs: without a restart the Broker registers at R and the relay state of R is registered. Stop them again by disabling the relay user, enable the user (`REQ-relay-038`), and restart the Broker: it registers at R. Registration set off, in the setup of case (c) of `REQ-relay-034`: replace R's key in the configuration file with a valid one, keeping registration off: the Broker dials through R and the link is re-established, and the Broker's process id is unchanged; stop its connections again, make the key valid at the relay and restart the Broker: it dials through R and the link is re-established. Superseded, after case (b) of `REQ-relay-034`: restart the Broker: it registers at R.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/stop_test.go` `TestREQRelay036_ResumeAfterKeyChange`, `TestREQRelay034_SupersededStopsConnections`, `TestREQRelay034_RegistrationOffDialRefused`

### REQ-relay-037

When a dialer re-establishing a link with a peer through a relay reaches an endpoint whose certificate does not match the peer's pinned fingerprint, the dialer MUST keep trying to re-establish the link as `REQ-broker-pairing-018` specifies.

- **Acceptance**: As in the setup of `REQ-relay-004`, with the test relay joining every attempt of B to C: B's attempts to re-establish the link keep reaching the relay, and once `link.reconnect_grace` has passed since the link went down the waits between them grow until they reach `link.reconnect_max`. When the test relay joins B's next attempt to A, the link between B and A is established with no user action. While B is not linked, the peer's status detail states the reason that `REQ-broker-discovery-024` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_wrong_endpoint_test.go` `TestRelayWrongEndpoint`

### REQ-relay-038

The relay administrator MUST be able, through `peers relay` on the relay host, to list, disable, enable and remove relay users and to list and revoke relay API keys.

- **Acceptance**: As the relay administrator: listing users shows every relay user created; disabling a user makes the relay refuse its keys, and enabling it again lets a Broker configured with one of its keys register; removing a user drops it from the user list and makes the relay refuse its keys; listing a user's keys shows each key with its note and state; revoking a key shows it as revoked in the key list and makes the relay refuse it.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay038_AdministeringRunningRelay`

### REQ-relay-039

A change to relay users or relay API keys MUST take effect without restarting the relay, whether it is made through `peers relay` or by editing the users and keys file. A `peers relay` command that issues or revokes a relay API key, or creates a relay user with a key, disables, enables or removes a relay user, MUST return successfully only after the running relay of the same level has adopted the change, and MUST fail, stating that the adoption was not confirmed, when it is not confirmed within 10 seconds. The same bound holds while the relay's watch of the users and keys file has failed.

- **Acceptance**: While the relay runs, disable a relay user by editing the users and keys file: that user's relay registrations and relayed connections close and its keys are refused, and the relay's process id is unchanged. While the relay runs, run each of `key issue`, `user add` with the parameter that issues a key, `key revoke`, `user disable`, `user enable` and `user remove`: as soon as each returns successfully, its effect holds at the relay (an issued key is accepted, a revoked key and the keys of a disabled or removed user are refused, the keys of an enabled user are accepted), and the relay's process id is unchanged. Make the relay's file watch fail through the `peers_testenv` injection point and run `peers relay key revoke`: it returns successfully within 10 seconds, and the key is refused. Pause the relay process with a stop signal and run `peers relay key revoke`: the command exits 1 within 15 seconds, stating that the running relay has not confirmed the change, and the users and keys file holds the change. With no relay running, each command succeeds and states that no relay is running.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay039_UsersFileEditDisablesWithoutRestart`, `TestREQRelay039_ChangesWaitForAdoption`, `TestREQRelay039_AdoptionNotConfirmed`

### REQ-relay-040

A relay API key's value MUST appear in the output of the `peers relay` command that issues it, or, when that command is given a file to write the key to, in that file only, created with mode 0600.

- **Acceptance**: Issue a key: the command's output shows its value, and a Broker configured with that value registers at the relay. Issue a key with `--key-file <path>`: the output does not contain the value, the file holds it, is owned by the account that ran the command and has mode 0600, and a Broker configured with it registers. Issue a key with `--key-file` naming an existing file: the command fails, issues no key and leaves the file unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay040_IssuedKeyIsShownAndRegisters`, `TestREQRelay040_KeyWrittenToFile`

### REQ-relay-041

A relay user MUST be able to hold several relay API keys at once, each with an optional note.

- **Acceptance**: Issue two keys for one relay user, one with a note and one without: Brokers configured with either key register at the relay at the same time, and listing the user's keys shows both, the first with its note.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay041_TwoKeysForOneUser`

### REQ-relay-042

An account without write permission on the relay's users and keys file MUST NOT be able to change relay users or relay API keys through `peers relay`.

- **Acceptance**: As an account without write permission on the users and keys file, creating a user, issuing a key, disabling, enabling or removing a user and revoking a key through `peers relay` are each refused, and the users and keys are unchanged afterward.
- **Status**: Implemented
- **E2E test**: `cmd/peers/relay_wire_test.go` `TestRelayWirePermissionDenied`

### REQ-relay-043

A Broker's rendezvous id at a relay MUST stay the same across Broker restarts.

- **Acceptance**: A Broker configured with two relays shows a relay address at each. After the Broker restarts, both relay addresses are unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/address_test.go` `TestREQRelay010_RelayAddressesDifferAndSurviveRestart`

### REQ-relay-044

A relay API key's value MUST NOT appear in the relay's log or in any output of `peers relay` other than that of the command that issues it.

- **Acceptance**: Issue a key. Run every `peers relay` command that lists users or keys, let a Broker register with the key and relay a link, then revoke the key: the value appears in none of these outputs and nowhere in the relay's log.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyondisk_test.go` `TestREQRelay044_KeyNeverListed`

### REQ-relay-045

`peers relay` MUST NOT offer a command that starts, stops or supervises the relay; the relay service is installed and controlled through `peers service` (`REQ-broker-config-080`, `REQ-broker-config-081`).

- **Acceptance**: `peers relay --help` and the help of each of its subcommands list the relay's administration commands and no command that starts, stops or supervises the relay.
- **Status**: Implemented
- **E2E test**: `cmd/peers/relay_cmd_test.go` `TestRelayCommandTreeAndHelp`

### REQ-relay-047

When a relay registration made with a valid signature of a Broker identity arrives at a relay where that identity already holds a relay registration, the relay MUST make the new registration take effect and end the old one.

- **Acceptance**: A test client holding Broker A's identity key registers A at relay R over a first connection and then over a second: the first registration ends, and a dialer naming A's rendezvous id is joined to the endpoint of the second connection.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/supersede_test.go` `TestREQRelay047And048_SupersedingRegistration`

### REQ-relay-048

A relay that ends a relay registration because a registration under the same identity took its place (`REQ-relay-047`) MUST state on the old registration's connection that it was superseded.

- **Acceptance**: In the setup of `REQ-relay-047`, the first connection receives from R a statement that its registration was superseded.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/supersede_test.go` `TestREQRelay047And048_SupersedingRegistration`

### REQ-relay-049

Relayed connections that a relay joined under a relay registration MUST stay open when that registration is superseded.

- **Acceptance**: Brokers A and B are linked through R under A's registration. A second registration under A's identity takes effect at R: the relayed link between A and B stays connected and carries a message.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_superseded_test.go` `TestRelaySupersededKeepsLinks`

### REQ-relay-050

A Broker MUST NOT stop trying to register at a relay because of a statement that its registration was superseded, arriving on a connection it no longer uses for its relay registration.

- **Acceptance**: Make a Broker register at R again while R still holds its earlier registration connection, for example by blocking traffic on the earlier connection so that the Broker abandons it and registers over a new one. R supersedes the earlier registration and states it on the earlier connection. The relay state of R is registered, not registration failed, and a dialer reaches the Broker through R.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/supersede_test.go` `TestREQRelay050_SupersededOnOldConnectionIsIgnored` (the end-to-end case; the earlier connection's Superseded is not observable there, so that the Broker ignores it is asserted by `internal/relayclient/register_test.go` `TestRegSupersededStaleLeg`)

### REQ-relay-051

When a pairing through a relay fails because the relay refused the dial for a limit, the dialer MUST NOT retry the pairing automatically.

- **Acceptance**: Pair through R while the dialer's relay user is at its limit on relayed connections: the pairing fails with "relay refused: this relay user exceeded a limit", and without a new pairing call no further connection from the dialer for that pairing reaches R for longer than `link.reconnect_max`. Repeat with the target's relay user at its limit: the pairing fails with "relay cannot join the connection at this time", with the same result.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_pair_limits_test.go` `TestRelayPairingLimitRefusals`

### REQ-relay-052

When a relay refuses, because of a limit, a dialer's attempt to re-establish the link with a peer, the dialer MUST keep trying to re-establish it as `REQ-broker-pairing-018` specifies.

- **Acceptance**: R refuses every attempt of B to re-establish its link with A for a limit: B's attempts keep reaching R, once `link.reconnect_grace` has passed since the link went down the waits between them grow until they reach `link.reconnect_max`, and while R keeps refusing no wait between two consecutive attempts exceeds 1.5 times `link.reconnect_max`. When the limit no longer applies, the link is re-established with no user action.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits`

### REQ-relay-053

When a relay's refusal of a dial for a limit states a time to wait, the dialer re-establishing a link MUST wait at least that time before its next attempt.

- **Acceptance**: A test relay refuses B's attempt to re-establish its link and states a wait longer than `link.reconnect_max`: B's next attempt reaches the relay no earlier than that wait after the refusal.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_relink_limits_test.go` `TestRelayRelinkLimits`

### REQ-relay-054

A relay MUST let each per-user limit of `REQ-relay-024` be set for a single relay user, in place of the value that applies to the other relay users.

- **Acceptance**: In the relay's configuration set the limit on relay registrations to 2 and, for relay user U, to 1: a second registration under U's keys is refused while two registrations under relay user V's keys succeed. Repeat for each other per-user limit: U is held to its own value and V to the value for the other relay users.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/userlimits_test.go` `TestREQRelay054_PerUserOverride`

### REQ-relay-056

A dialer MUST NOT dial a relay address of a relay for which it holds no relay API key.

- **Acceptance**: Peer A's advertised address list has relay addresses at relays R1 and R2, and the dialer holds a relay API key for R1 only. Block the direct path and cut the link: the link is re-established through R1, and no connection from the dialer reaches R2. Make R1 unreachable as well and cut the link again: the link stays down and still no connection from the dialer reaches R2.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_candidates_test.go` `TestRelayCandidates`

### REQ-relay-057

While a Broker has stopped connecting to a relay under `REQ-relay-034`, a pairing initiated with a relay address at that relay MUST fail without the Broker opening a connection to that relay, neither side storing the other's identity.

- **Acceptance**: In each of cases (a), (b) and (c) of `REQ-relay-034`, initiate pairing through `connect_broker` and through `peers broker connect` with Broker A's relay address at R and a valid [one-time pairing key](../../glossary.md) generated by A. Each pairing fails, no connection from the Broker reaches R, neither the Broker nor A lists the other as a peer, and the relay state of R is unchanged: registration failed in cases (a) and (b), registration off in case (c). Then, in cases (a) and (c), replace R's relay API key in the configuration file with a valid one while the Broker runs; in case (a) reached by disabling the Broker's relay user, enable the user (`REQ-relay-038`) and restart the Broker; in case (b), restart the Broker. After each, the same pairing with a new valid one-time pairing key connects to R and succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_stopped_test.go` `TestRelayStoppedPairing`

### REQ-relay-058

The result of a pairing that fails under `REQ-relay-057` MUST name the relay, state whether the Broker stopped using it because the relay rejected the API key or because its relay registration was superseded, and state that changing that relay's entry in the configuration or restarting the Broker resumes its use.

- **Acceptance**: In the setup of `REQ-relay-057`, through `connect_broker` and through `peers broker connect`: in cases (a) and (c) the result names R, states that R rejected the API key ("relay rejected the API key", `REQ-relay-016`) and names both changing R's entry in the configuration and restarting the Broker as the ways to resume; in case (b) the result names R, states that the registration was superseded by another registration under the same identity and names the same ways to resume.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_stopped_test.go` `TestRelayStoppedPairing`

### REQ-relay-059

A relay MUST present to Brokers the certificate read from the certificate file that the relay's configuration names and prove possession of the private key read from the key file it names, one configuration item naming the certificate file and one naming the key file.

- **Acceptance**: Name in the relay's configuration a certificate issued by a test certificate authority and its key, and start the relay: the certificate a connecting Broker receives has that certificate's fingerprint, and a Broker that trusts that test certificate authority registers at the relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/certificate_test.go` `TestREQRelay059_ProbeReportsCertificateFingerprint`

### REQ-relay-060

A relay whose configuration does not name both a certificate file and a key file, or whose named files cannot be read as a certificate and its matching key, MUST NOT start, and MUST state why.

- **Acceptance**: Run `peers service run` with the parameter that selects the relay service in each case: no certificate file named; no key file named; a named certificate file that does not exist; a key that does not match the certificate. Each run exits nonzero, no process listens on the relay's port afterwards, and the error names the configuration item or file at fault and the reason.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/start_test.go` `TestREQRelay060_StartFailures`

### REQ-relay-061

When the certificate file or the key file that the relay's configuration names changes while the relay runs, the relay MUST present the new certificate on connections made afterwards, without restarting.

- **Acceptance**: While the relay runs, replace both files with another valid certificate and its key: a Broker that connects afterwards receives the new certificate's fingerprint, and the relay's process id is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/certificate_test.go` `TestREQRelay061_CertificateReplacedWhileRunning`

### REQ-relay-062

A system-level relay's configuration file and users and keys file MUST be owned by root and readable and writable by root only (mode 0600).

- **Acceptance**: After `sudo peers service install` with the parameter that selects the relay service, both files are owned by root with mode 0600. On a host where the Broker's admin group exists, a member of that group who is not root can neither read nor write either file.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallSystemLevel`, `TestRelayServiceInstallWithoutCertificate`

### REQ-relay-063

A user-level relay's configuration file and users and keys file MUST be owned by the account whose relay service it is.

- **Acceptance**: After an ordinary account A runs `peers service install` with the parameter that selects the relay service, both files are owned by A.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel`, `TestRelayServiceInstallWithoutCertificate`

### REQ-relay-064

`peers relay` MUST act on the system-level relay's users and keys file when run as root and, run as any other account, on that account's user-level relay's users and keys file.

- **Acceptance**: On a host with a system-level relay and account A's user-level relay, root creates relay user U1 and A creates relay user U2 through `peers relay`. Listing users as root shows U1 and not U2; listing as A shows U2 and not U1. A key issued to U1 registers a Broker at the system-level relay and is refused at A's relay with "relay rejected the API key" (`REQ-relay-016`), and a key issued to U2 the other way round. An account in the Broker's admin group that is not root and has no user-level relay changes nothing at the system-level relay through `peers relay`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_admin_test.go` `TestRelayAdminByLevel/REQ-relay-064`

### REQ-relay-065

Every `peers relay` command that changes relay users or relay API keys MUST state in its output the level of the relay it acted on and the path of the file it changed.

- **Acceptance**: Run each command that creates, disables, enables or removes a relay user and each that issues or revokes a relay API key, once as root and once as an ordinary account with a user-level relay: each output names the level, system or user, and the path of the users and keys file whose content changed.
- **Status**: Implemented
- **E2E test**: `cmd/peers/relay_wire_test.go` `TestRelayWireCommandsOnTheFile`; `test/e2e/system/relay_service_admin_test.go` `TestRelayAdminByLevel/REQ-relay-065`

### REQ-relay-066

Every byte a relayed connection carries MUST count against the bandwidth limit of both relay users, the dialer's and the dialed Broker's, and the relay MUST slow the connection when either is over its limit.

- **Acceptance**: Broker B, holding a key of relay user U, dials Broker A, registered under a key of relay user V, through the relay. With V's bandwidth limit set below U's, transfer over the relayed connection is slowed to V's limit; with U's below V's, to U's limit. With another relayed connection of V's already using V's whole bandwidth, the connection between B and A is slowed although U is below its limit. In each case the relayed connection stays open.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/bandwidth_test.go` `TestREQRelay066_BandwidthThrottlesAndStaysOpen` (all three connections stay open and the first two are slowed; the shared bucket alone cannot be attributed from the relay-wide count, so that case is proven by the unit tests) and `internal/relay/splice_test.go` `TestSpliceBandwidthTargetLower`, `TestSpliceBandwidthDialerLower`, `TestSpliceBandwidthSharedTarget` (the rate the lower limit implies and the shared bucket)

### REQ-relay-067

The port the relay listens on MUST be an item of the relay's configuration.

- **Acceptance**: With the item not set, a system-level relay service and a user-level relay service each listen on port 17444. Set the item in the relay's configuration file to another free port and restart the relay service: the relay listens on that port, and a Broker whose relay entry names that port registers at the relay.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceListenPortSystemLevel` (system level); `test/e2e/relayreg/start_test.go` `TestREQRelay067_ListenPort` (user level)

### REQ-relay-068

When every attempt of a dialer's round to re-establish the link with a reconnecting peer fails, and every relay tried in that round says that the peer is not registered there and has not restarted since the link went down, the dialer MUST hold that peer as unreachable at once, without waiting for `link.reconnect_grace`.

- **Acceptance**: A does not listen and is registered only at relay R; B, A's dialer, is registered at R too, and the link is relayed through R. Stop A's Broker: within 5 seconds of the link going down, B's `list_brokers` shows A as unreachable, with a reason stating that A is not registered at R, and a send from B to A's agent fails at once as `REQ-agent-messaging-017` specifies. Start A again and let the link return; restart R instead, with A running: B shows A as reconnecting until the link is re-established, and never as unreachable.
- **Status**: Not implemented
- **E2E test**: None yet; the tests arrive with the unit that implements it. The relay client does not yet report that a relay says the target is not registered there.

### REQ-relay-078

A Broker MUST refuse a relay's self-signed certificate unless the relay entry's self-signed trust control is on. With it on, the Broker MUST accept a self-signed certificate only when it names the host of the entry's address and is within its validity period, and MUST NOT pin, record or compare the certificate between connections.

- **Acceptance**: Relay R listens with a self-signed certificate. With an entry whose trust control is off, R receives no request carrying the key, the relay state is registering and its detail states that the relay presents a self-signed certificate, naming `peers config relay change <name> --trust-self-signed` and `relays.<name>.trust_self_signed`. Turn the control on in the configuration file: the Broker registers. Delete R's certificate files and restart R so that it generates a new certificate: the Broker registers again with no configuration change. A self-signed certificate naming another host is refused with the control on.
- **Status**: Not implemented
- **E2E test**: `test/e2e/relayreg/certificate_test.go` `TestREQRelay078_SelfSignedTrustControl` checks the refusal, the control turned on, a new self-signed certificate and one naming another host against a relay that is given its certificates; the case of a relay that generates its own certificate arrives with the end-to-end tests of relay protocol version 2.

### REQ-relay-101

Besides watching its users and keys file, a relay MUST compare that file's digest with the content it adopted at least once a minute and adopt a changed file. While watching the file fails, the relay MUST read the file often enough that a change is adopted within the bound of `REQ-relay-039`, and MUST show in its status that watching the file failed and why.

- **Acceptance**: Through the `peers_testenv` injection point, make the relay's file watch deliver no notification without reporting a failure, then disable a relay user by editing the file: within 70 seconds that user's keys are refused. Make the watch fail: `peers service status` with the parameter that selects the relay service states that watching the users and keys file failed and the reason, and a relay user disabled by editing the file has its keys refused within 10 seconds.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay101_DigestCheckFindsSilentChange`, `TestREQRelay101_WatchFailureFallsBack`; `test/e2e/system/relay_service_control_test.go` `TestRelayServiceStatusUsersWatchFailed`

### REQ-relay-102

`peers relay` MUST replace the users and keys file atomically, so that the relay and every other reader see either the old or the new content in full, and MUST keep the file's owner, group and mode.

- **Acceptance**: Run 200 `peers relay` changes in a loop while a Broker registers again and again with a key present throughout: the key is never refused, and the relay's log has no failure to read the file. After these changes the file keeps its owner, group and mode, at user level and at system level (`REQ-relay-062`).
- **Status**: Not implemented
- **E2E test**: `test/e2e/relayreg/administer_test.go` `TestREQRelay102_ReplacementUnderLoad` (user level); the system-level case is not implemented

### REQ-relay-105

`peers relay user add` MUST be able to issue a relay API key to the new relay user in the same step, under the rules of `peers relay key issue`.

- **Acceptance**: `peers relay user add alice --issue-key --key-note laptop` creates relay user alice, prints one key, waits until the running relay has adopted it as `REQ-relay-039` specifies, and a Broker configured with the key registers. With `--issue-key --key-file <path>` the key is written to the file as `REQ-relay-040` specifies and not printed.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/admin_test.go` `TestREQRelay105_UserAddIssuesKey`

## Data Requirements

A relay keeps relay registrations in memory only, so after a restart it holds none until Brokers register again. It stores no message content. It stores its relay users and a hash of each relay API key (`REQ-relay-023`), with each key's note, in its users and keys file; write permission on that file decides who administers relay users and keys (`REQ-relay-042`). The users and keys file keeps a revoked key's hash, marked revoked. The users and keys file, the relay's configuration file and its data directory belong to the relay service and are apart from the Broker's (`REQ-broker-config-090`). At system level the configuration file and the users and keys file are root's alone (`REQ-relay-062`); at user level they belong to the account whose relay it is (`REQ-relay-063`). Write permission on the relay's configuration file decides who changes the relay's configuration, which is done by editing that file. The certificate and its private key are stored in files the user supplies and the relay's configuration names (`REQ-relay-059`). Its log holds one line per connection (`REQ-relay-027`). A Broker keeps the fact that it has stopped connecting to a relay (`REQ-relay-034`) only in memory; a restart clears it.

## External Interface Requirements

Public certificate authorities: a Broker verifies the certificate of a relay or its gateway against them (`REQ-relay-006`), unless the entry's self-signed trust control accepts the relay's self-signed certificate (`REQ-relay-078`).

## Assumptions and Dependencies

- A relay runs only with a certificate file and a key file named in its configuration (`REQ-relay-060`); every acceptance in this document in which a relay runs has them named.
- A relay sees who connects to whom, when and how much. It can refuse, drop, delay or cut connections and claim that a target is not registered. None of this lets it read or alter content or impersonate a Broker.
- A relay API key is a bearer secret: whoever holds it can use the relay as its relay user. It does not let its holder pair with or reach a Broker (`REQ-relay-005`).
- A send in flight when a link moves from relayed to direct may return "Delivery unknown" (`REQ-agent-messaging-027`).
- A relay address in a public card reveals which relay a Broker uses and its rendezvous id there.
- A relay holds a relayed connection that exceeds the bandwidth limit of either relay user, the dialer's or the dialed Broker's, to that limit and does not refuse it (`REQ-relay-024`, `REQ-relay-066`). Neither Broker is told, since the relay cannot speak inside the end-to-end encrypted connection; the slowing shows only in the relay's own log and status.
- Restarting the relay service, including the restart an update performs, drops every relay registration and relayed connection on that relay; Brokers register again and re-establish their links as `REQ-relay-012`, `REQ-relay-030` and `REQ-broker-pairing-018` specify.
