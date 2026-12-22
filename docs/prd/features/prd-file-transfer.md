# File transfer

## Problem Statement

An [agent](../../glossary.md) needs to hand a file, such as a build artifact, a log or a patch, to an agent on another host, and a message carries text. The receiving side needs to decide which files arrive, from whom and where they are written, and to know that what arrived is what was offered; the sending side needs its keys and credentials kept from leaving by accident. A file may be larger than any message, and the path between the hosts may break during a transfer.

## Scope

This document covers [file transfer](../../glossary.md) between two agents: making an [offer](../../glossary.md) and what it tells the receiver, the checks on an offer's values, the receiving side's filter and the receiving agent's confirmation, the limits on open offers, the [receive token](../../glossary.md) and the checks on what arrives, inline delivery, the [file-transfer connection](../../glossary.md), direct copy between two same-uid adapters of one Broker and direct transport between adapters of one Broker, resuming after a network interruption, the limits on a transfer's progress and lifetime, the [receiving directory](../../glossary.md) and the names and permissions of received files, the [never-send list](../../glossary.md) and the [no-write list](../../glossary.md), the receiving directory's quota and free space, the Broker's bandwidth limit on file-transfer connections it forwards between two Brokers, security events and what agents and users see, the MCP tools, the [SDKs](../../glossary.md) and the [command-line client](../../glossary.md). The relay's per-connection bandwidth limits and the [connection type](../../glossary.md) a relay learns from a dial are specified in [Relay](prd-relay.md); visibility is specified in [Topic](prd-topics.md).

### Out of Scope

- Resuming a transfer after a restart of an adapter, a session or a Broker.
- Accepting an offer without the receiving agent's confirmation, for any sender.
- A limit on the total bandwidth of the file-transfer connections with one peer or of one Broker.
- Directories, several files in one offer, compression and byte ranges. An agent packs a directory into one file first.
- A per-file size limit.
- Applying the sender's permission bits, owner or times to the received file.
- Transfers to a topic or by broadcast.
- Transfers while the link between the two Brokers is down, and store-and-forward.
- Any copy of file content held by a Broker or a relay.
- Protection against a Broker on the path that actively substitutes the key material of a file-transfer connection; the Brokers' identities are the protection against such a Broker.
- Relay traffic quotas specific to file transfer.
- Interoperation with Brokers or adapters of releases without file transfer, and negotiation of capabilities.
- A file policy per account on a system Broker. One file policy applies to every account the system Broker serves.
- Keeping received files out of a version control system.
- Native Windows.

## Actors

| Actor | Authority |
|---|---|
| Sending agent | Offers files its adapter's account can read to agents visible to it, cancels its transfers and lists them. |
| Receiving agent | Accepts, declines and cancels the offers that reach it, lists its transfers, and renames, re-modes or moves a received file with its own tools. No file is written without its acceptance. |
| [adapter](../../glossary.md) | Reads the offered file on the sending side and writes the received file on the receiving side, under the adapter process's own account, enforcing the parts of the file policy of the Broker it uses that the Broker does not apply itself. |
| Broker | Checks the values of offers and answers, carries offers, answers and inline content on the link, establishes file-transfer connections between two Brokers and forwards their bytes without reading them, enforces which agent and peer an offer is between, applies `files.accept_from`, limits the bandwidth of each file-transfer connection it forwards between two Brokers and records security events. For a direct copy between two same-uid adapters of one Broker it keeps the local accept block only for eligible parties, carries progress reports and the result, and receives no content, descriptor or direct-copy socket frame. For a direct transport between adapters of one Broker it brokers one authenticated handoff, gives each side an `AF_UNIX` socketpair end, keeps the `Transfer` streams only as cancellation and expiry control, and receives no record or content. It reads and writes no file content. |
| User | Sets the file policy as configuration with the permission configuration changes require, and approves or rejects an agent's tool calls through its agent program's own permission settings. |

## Functional Requirements

### REQ-file-transfer-001

An agent MUST be able to offer one file, named by a path, to an agent address visible to it (`REQ-topics-005`), and the file MUST reach the receiving agent only after the receiving agent accepts the offer, whatever the sender and whatever the file policy holds.

- **Acceptance**: Agent A on host 1 and agent B on host 2 share a topic. A calls `send_file` with B's address and a path: B receives an offer notice, and B's receiving directory holds no file. B calls `accept_file`: a file with the content of A's file appears in B's receiving directory. With B's `files.accept_from` holding only A's unique address, A's next offer still leaves B's receiving directory without a file until B calls `accept_file`. A `send_file` to an agent that shares no topic with A fails as a send to it does (`REQ-agent-messaging-014`), and the agent receives nothing.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer001_NoFileBeforeAccept`

### REQ-file-transfer-002

Before any of a file's content is sent, and whatever the file's size, the offer MUST give the receiving agent: the given path made absolute; the path it resolves to with every symbolic link followed; the base name of the given path; whether the given path is itself a symbolic link; the size; the SHA-256 digest; the permission bits, setuid, setgid and sticky included; the owner's uid and account name; the modification time; and the sending agent's note when it gave one.

- **Acceptance**: In A's working directory, `link.txt` is a symbolic link to `/srv/data/real.txt`, mode 0640, owned by account `alice`. A sends `link.txt` with a note, once with a 10-byte and once with a 5 MiB file: each offer notice B receives gives `<working directory>/link.txt`, `/srv/data/real.txt`, `link.txt`, that the given path is a symbolic link, the size, the SHA-256 digest computed independently, `0640`, alice's uid and the name `alice`, the modification time and the note, while `list_transfers` on B shows the transfer as `offered`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer002_OfferContents`

### REQ-file-transfer-003

The messages that make, accept, decline, carry and conclude a file transfer on the link MUST be Agent2Agent Messages ([REF-a2a](../../references.md)) that carry their structured fields in a data part; an offer and inline content MUST also describe the file in a file part giving its file name and media type, with the content itself in inline content, and in an offer a URL that only the sending Broker resolves.

- **Acceptance**: A test peer Broker decodes the body of every file transfer message it receives as an A2A 1.0.0 Message. The offer holds a data part and a file part whose file name equals the offered base name, with a media type and a URL and no content; inline content holds a data part and a file part whose content equals the file; an accept, a decline and a result hold a data part alone.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer003_PeerDecodesA2A`

### REQ-file-transfer-004

The sending side MUST send any regular file the sending adapter's account can read, wherever it lies, unless the never-send list covers it (`REQ-file-transfer-006`, `REQ-file-transfer-007`).

- **Acceptance**: A file outside A's working directory that A's account can read is sent and received. A file A's account cannot read fails with a tool error stating that permission was denied, and no offer is made.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer004_SourceReadableAndUnreadable`

### REQ-file-transfer-005

The sending side MUST follow symbolic links and send only a path that resolves to a regular file. It MUST refuse a directory with an error telling the agent to pack it into one file first, and MUST refuse a device, a FIFO, a socket and a file of a kernel pseudo-filesystem, such as procfs or sysfs, with an error naming what it is, whatever the never-send list holds.

- **Acceptance**: With `files.never_send` emptied, `send_file` of a directory, `/dev/null`, a FIFO, a Unix socket and, on Linux, `/proc/self/environ` each fails with such an error and makes no offer. A symbolic link to a regular file is sent with the content of the file it resolves to.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer005_OnlyRegularFiles`

### REQ-file-transfer-006

The sending side MUST refuse a file whose given path or resolved path equals an entry of `files.never_send` or lies below it, comparing whole path components, with every symbolic link in the entry resolved and, on a case-insensitive volume, without regard to case. An adapter that runs an [embedded Broker](../../glossary.md) with a [persistence directory](../../glossary.md) MUST treat that directory as an entry, whatever `files.never_send` holds. The refusal MUST be a tool error naming the entry.

- **Acceptance**: With the default list, sending `~/.ssh/id_ed25519`, a symbolic link in the working directory that points to it, and the same file named through a symbolic link to `~/.ssh` each fails with a tool error naming `~/.ssh`, and no offer is made; `~/.sshx/file` is sent. On a case-insensitive macOS volume, `~/.SSH/id_ed25519` is refused. With `files.never_send` emptied, an adapter whose embedded Broker uses persistence directory P refuses a file under P.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer006_NeverSendDefault`; the case-insensitive macOS case, `pkg/peers/internal/transfer/source_darwin_test.go` `TestSourceDarwinVolumeCaseInsensitive`

### REQ-file-transfer-007

The sending side MUST refuse a file that has more than one hard link when another of its links is one of the first 10 000 regular files under the entries of the never-send list; when the entries hold more, the run log MUST record once that the check was incomplete.

- **Acceptance**: A hard link in the working directory to `~/.ssh/id_ed25519` is refused with a tool error naming `~/.ssh`. With an entry holding 10 001 regular files, a send of a file with two hard links records the incomplete check once in the run log.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer007_HardLinks`

### REQ-file-transfer-008

`files.never_send` MUST default to `/proc`, `/sys`, `/dev`, `~/.ssh`, `~/.gnupg`, `~/.aws`, `~/.azure`, `~/.kube`, `~/.docker/config.json`, `~/.config/gcloud`, `~/.config/gh`, `~/.config/op`, `~/.netrc`, `~/.git-credentials`, `~/.npmrc`, `~/.pypirc`, `~/.cargo/credentials.toml`, `~/.password-store`, `~/.local/share/keyrings`, `~/.peers`, `~/.claude/.credentials.json`, `~/.codex/auth.json`, `/etc/peers`, `/var/lib/peers`, `/etc/shadow` and `/etc/ssh`, where `~` is the home directory of the sending adapter's account.

- **Acceptance**: Without configuration, reading `files.never_send` gives exactly this list.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer008_NeverSendDefault`

### REQ-file-transfer-009

When the sending adapter runs as root, an entry of the never-send list that begins with `~/` MUST cover that location under the home directory of every account in the host's account database.

- **Acceptance**: In a container, an adapter that runs as root with the default list refuses `/home/alice/.ssh/id_ed25519` and `/root/.ssh/id_ed25519`, each with a tool error naming `~/.ssh`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_send_test.go` `TestREQFileTransfer009_RootNeverSend`

### REQ-file-transfer-010

The description of `send_file` MUST state that the given and resolved paths, the owner, the permission bits, the size and the SHA-256 digest go to the receiver, that only a regular file is sent, and that the never-send list applies.

- **Acceptance**: The registered description of `send_file` contains each of these statements.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer010_SendFileDescription`

### REQ-file-transfer-011

When the offered file's device, inode, size, modification time or change time differs between the offer and the sending of its content, or inline content no longer has the offered SHA-256 digest, the transfer MUST fail with `source_changed`, and both agents MUST be told.

- **Acceptance**: A offers a file and appends a byte to it before B accepts: once B accepts, both agents receive a failure notice with `source_changed`, and B's receiving directory holds no file. The same holds for a file larger than 750 000 bytes changed after the transfer started, and a test receiving adapter that records every byte it opens receives none of the changed bytes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer011_SourceChanged`

### REQ-file-transfer-012

The sending side MUST refuse, before sending, a note longer than 4096 bytes and a given or resolved path longer than 4096 bytes, each with a tool error naming the limit. The receiving side checks the same limits (`REQ-file-transfer-099`).

- **Acceptance**: A note of 4096 bytes is carried in the offer; a note of 4097 bytes fails with a tool error naming 4096, and no offer is made.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer012_OfferSizeLimits`

### REQ-file-transfer-013

`send_file` MUST return within 30 seconds whatever the file's size, once the path and policy checks pass, and the outcome of hashing and offering MUST reach the sending agent as a notice.

- **Acceptance**: A sends a 4 GiB file: the call returns within 30 seconds with the state `hashing`, and later A receives a notice that the offer was made, giving the SHA-256 digest and when the offer expires.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer013_SendReturnsBeforeHashing`

### REQ-file-transfer-014

Every adapter MUST enforce the parts of the [file policy](../../glossary.md) of the Broker it uses that an adapter applies (`REQ-file-transfer-015`), read each time it is used. When the adapter cannot obtain the file policy, `send_file` MUST fail with an error beginning `file policy unavailable`, and every incoming offer MUST be declined with `policy_unavailable`.

- **Acceptance**: While the adapters run, add a path to `files.never_send`: the next send of a file under it is refused, with no restart. With the Broker made to fail the policy request through the `peers_testenv` injection point, `send_file` fails with `file policy unavailable` and an incoming offer is declined with `policy_unavailable`, and the receiving agent receives a one-line notice saying so.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer014_PolicyAppliedAndFailingSafe`

### REQ-file-transfer-015

A system Broker MUST apply one file policy to the agents of every account it serves, and the adapter of an account permitted to use it MUST obtain and enforce the parts of that policy an adapter applies, the never-send list, the no-write list, the receiving directory, the quota and the free-space reserve, without read permission on the Broker's configuration file.

- **Acceptance**: On a system Broker, an account without read permission on the configuration file sends a file under an entry the Broker's `files.never_send` holds: the send is refused naming the entry. The same account's agent receives an offer while the Broker's `files.receive_quota_mib` is smaller than the offered size: the offer is declined with `quota`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_limits_test.go` `TestREQFileTransfer015_SystemBrokerPolicy`

### REQ-file-transfer-016

A key of the file policy MUST NOT be taken from a [project configuration file](../../glossary.md).

- **Acceptance**: The project configuration file of B's workspace sets `files.accept_from` to an empty list and `files.receive_dir` to `incoming`: an offer from A still reaches B, the file B accepts appears in `.peers-received`, and reading `files.accept_from` and `files.receive_dir` gives the Broker's values.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer016_ProjectConfigIgnored`

### REQ-file-transfer-017

An agent whose account may modify the Broker's configuration (`REQ-broker-config-021`) MUST be able to change every key of the file policy through `set_config`, with no restriction beyond that permission and its agent program's own permission settings.

- **Acceptance**: Through `set_config`, B's agent sets `files.accept_from`, `files.no_write_dirs`, `files.never_send` and `files.receive_dir`: each call succeeds, and the next offer follows the new values.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer017_SetConfigKeys`

### REQ-file-transfer-018

The receiving side MUST check every offer whose values pass `REQ-file-transfer-099`, before the receiving agent learns of it, against `files.accept_from`, the limits on open offers (`REQ-file-transfer-027`, `REQ-file-transfer-090` to `REQ-file-transfer-093`, `REQ-file-transfer-113`), the receiving directory's checks (`REQ-file-transfer-048`, `REQ-file-transfer-049`, `REQ-file-transfer-116`), the receiving directory's quota (`REQ-file-transfer-060`) and the free space (`REQ-file-transfer-061`), and MUST decline an offer that fails a check with that check's reason: `sender_not_allowed`, `busy`, `write_refused`, `quota` or `no_space`. The sending agent MUST be told that reason.

- **Acceptance**: Build one case per check: each offer is declined with its reason, and A receives a decline notice giving it.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer018_PolicyDeclines`

### REQ-file-transfer-019

The receiving agent MUST receive no notice of an offer declined with `sender_not_allowed` or refused with `invalid_argument`, and a one-line notice of an offer declined with `quota`, `no_space`, `policy_unavailable` or `write_refused`.

- **Acceptance**: In the cases of `REQ-file-transfer-018`, `REQ-file-transfer-014`, `REQ-file-transfer-048` and `REQ-file-transfer-099`, B's session receives nothing for `sender_not_allowed`, `busy` (which the receiving Broker refuses before the adapter sees the offer) and `invalid_argument`, and one line naming the reason for each of `quota`, `no_space`, `policy_unavailable` and `write_refused`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer019_DeclineNotices`

### REQ-file-transfer-020

An entry of `files.accept_from` MUST be an agent's [unique address](../../glossary.md), or the same with the agent's full identifier in place of its disambiguator, whose Broker part is the full [fingerprint](../../glossary.md) or a prefix of it of at least 12 hexadecimal digits, `*@` followed by such a fingerprint or prefix, naming every agent of that Broker, or `*`, naming every sender. When an entry is set or the configuration is loaded, its prefix MUST be resolved to the full fingerprint of the one Broker among this Broker and its peers that it begins, and an agent's address to the full identifier of the agent it names at that moment; an entry set through `set_config` MUST be stored in that resolved form. An offer MUST be matched only against the resolved values, with the sending Broker's fingerprint as the link authenticated it and the sending agent's full identifier. An entry that resolves to no Broker or agent, or to more than one, MUST be refused by `set_config` and, in a loaded configuration, MUST match nothing.

- **Acceptance**: With `files.accept_from` holding only A's unique address with A's Broker's full fingerprint, A's offer passes and an offer from another agent of A's Broker is declined with `sender_not_allowed`. With `*@` and a 12-digit prefix of that fingerprint, both pass, and reading `files.accept_from` after `set_config` gives the entries with A's Broker's full fingerprint and A's full identifier. A peer C whose alias and agent names copy A's is declined. With the shortest prefix lowered to 2 digits through the `peers_testenv` injection point and two peers whose fingerprints share a 2-digit prefix, `set_config` refuses an entry with that prefix, and the same entry in the configuration file matches neither. After A's session ends, an agent of another account on A's Broker registers under A's name with a stable identifier string chosen so that its full identifier begins with A's disambiguator, and sends an offer: it is declined with `sender_not_allowed`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer020_SenderFilter`; `test/e2e/system/file_send_test.go` `TestREQFileTransfer020_SenderFilterCrossAccount`

### REQ-file-transfer-021

`files.accept_from` MUST default to `*`.

- **Acceptance**: Without configuration, reading `files.accept_from` gives `*`, and an offer from any visible agent reaches B as an offer notice.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer021_AcceptFromDefault`

### REQ-file-transfer-023

The receiving agent MUST be able to accept an offer by its offer id alone, and the accepted file MUST be written in the receiving directory; accepting MUST NOT take a destination.

- **Acceptance**: `accept_file` takes `offer_id` as its only parameter and returns the receiving directory; the received file appears there.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer023_AcceptReturnsDirectory`

### REQ-file-transfer-024

The receiving agent MUST be able to decline an offer with an optional note, and the sending agent MUST then receive a notice giving `declined` and the note.

- **Acceptance**: B calls `decline_file` with a note: A's notice gives `declined` and the note, and B's receiving directory holds no file.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer024_DeclineWithNote`

### REQ-file-transfer-025

A pending offer MUST expire at the earlier of the lifetime the sending side gave it and `files.offer_lifetime` of the receiving side, counted from its arrival, and on expiry both agents MUST be told.

- **Acceptance**: With B's `files.offer_lifetime` at 1 minute, an unanswered offer expires no earlier than 60 seconds and within 70 seconds after its arrival: B receives a short notice, A a notice giving `expired`, and a later `accept_file` fails. With A's at 1 minute and B's at 30 minutes, the offer expires within the same bounds.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer025_OfferLifetime`

### REQ-file-transfer-026

When the receiving adapter exits or its agent's registration ends, the sending agent MUST be told within 2 seconds, with `receiver_gone` for a pending offer and `cancelled` for a transfer in progress, when the adapter can still send; otherwise the sending side MUST fail the offer when it expires, and the transfer when `files.resume_window` has passed. This applies to a direct copy or direct transport between two adapters of one Broker as to a transfer over a file-transfer connection.

- **Acceptance**: B's session ends with one pending offer and one transfer in progress: within 2 seconds A receives `receiver_gone` for the offer and `cancelled` for the transfer. When B's adapter is killed instead, A's offer fails at its expiry and A's transfer after `files.resume_window`. In a direct copy between two same-uid adapters of one Broker, or in a direct transport between adapters of one Broker, ending B's session or registration ends A's transfer `cancelled` within 2 seconds and leaves no partial file.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer026_ReceiverGoneAndResume`; `test/e2e/file_direct_test.go` `TestREQFileTransfer026_DirectCopyReceiverGone`, `TestREQFileTransfer026_DirectTransportReceiverGone`

### REQ-file-transfer-027

An agent MUST have at most 64 open offers in each direction, an open offer being one that is pending, or accepted and not yet finished, and an offer beyond that limit MUST be refused, its sending agent being told `busy`.

- **Acceptance**: An agent with 64 pending outgoing offers makes a 65th: it is refused, and the agent is told `busy`. An agent with 60 pending outgoing offers and 4 accepted ones whose receivers send nothing makes another: it is refused with `busy`. Agents of 8 peers send B 8 offers each without B answering: a 65th offer, from a ninth peer, is refused, and its sending agent is told `busy`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer027_OpenOfferCapsPerAgent`

### REQ-file-transfer-028

A Broker MUST accept a file transfer message, and a file-transfer connection, for an offer only between the agent and the peer Broker that offer is between, only of a kind that side of the transfer sends, and only in the state of the transfer that kind answers, and MUST refuse an offer whose id that peer already used for an open offer or for one that ended less than 1 hour before; each refusal MUST record `file_transfer_refused`.

- **Acceptance**: On a system Broker, a test adapter of another account that knows the offer id of an accepted transfer to B opens a transfer for it: it is refused and receives no byte. A test peer that made an offer sends an accept for that offer: it is dropped. A test receiving peer sends a second accept for an offer it already accepted: it is dropped, and the sending adapter sends the inline content once. A test peer reuses the offer id of a pending offer, and the offer id of an offer that ended 50 minutes before: each offer is refused. Each case adds a `file_transfer_refused` record to the audit log.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer028_MessageOwnershipAndOfferID`; `test/e2e/system/file_hostile_test.go` `TestREQFileTransfer028_OtherAccountTransfer`

### REQ-file-transfer-029

On accepting an offer the receiving side MUST issue a receive token, and MUST discard content that does not present the token it issued for that offer, delete any partial data and end the transfer with `token_rejected`. A channel accept that offers direct copy also carries a separate direct-copy token in `local_direct_copy.token`, distinct from the receive token; a direct-copy handshake presents that direct-copy token, and one that does not match is refused before content moves so that the sender falls back to the sealed path (`REQ-file-transfer-036`).

- **Acceptance**: A test sending adapter presents a token different from the one B issued, once with inline content and once on a file-transfer connection: B's receiving directory holds no file and no partial data, both agents receive a failure notice with `token_rejected`, and the transfer is not retried. A direct-copy handshake that presents a direct-copy token different from the one B issued is refused, copies no content, and makes the sender fall back to the sealed path.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer029_WrongToken`; `pkg/peers/internal/transfer/direct_send_test.go` `TestDirectCopyFallsBackOnTokenRefusal`

### REQ-file-transfer-030

The receiving side MUST discard a file whose size or SHA-256 digest differs from the offer, or whose data on a file-transfer connection fails its integrity check, delete the partial data and end the transfer with `size_mismatch` or `checksum_mismatch`.

- **Acceptance**: A test sending adapter sends one byte more than offered, one byte fewer, and content with the offered size and another digest; a test relay alters one byte of a file-transfer connection. In each case B's receiving directory holds no file and no partial data, and both agents receive a failure notice with the reason.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer030_ContentMismatch`

### REQ-file-transfer-031

A received file MUST appear in the receiving directory under a name that does not begin with `.` only after its size and digest check passes, and a transfer that fails MUST leave no file in the receiving directory.

- **Acceptance**: While a 200 MiB transfer runs, every entry of B's receiving directory begins with `.`; after completion the received file is there under its final name. After each failure case of `REQ-file-transfer-030`, the directory holds no file of that transfer.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer031_Publication`; `test/e2e/file_hostile_test.go` `TestREQFileTransfer030_ContentMismatch`

### REQ-file-transfer-032

Content or a file-transfer connection that presents the token of a transfer that already completed MUST receive that transfer's result again, and MUST NOT record a security event.

- **Acceptance**: Through the `peers_testenv` injection point, A's adapter sends inline content again after the transfer completed: A receives the completed result, B's receiving directory holds one file, and the audit log gains no record.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer032_ResendCompletedOutcome`

### REQ-file-transfer-033

A receive token MUST expire `files.resume_window` after the accept when no content and no file-transfer connection presenting it has arrived, or, for a direct copy, when no verified progress has been reported through `ReportFileProgress`, and the transfer MUST then fail with `expired`; a file-transfer connection that presents no token MUST NOT delay the expiry, and neither a direct-copy socket connection that has not passed the handshake nor one whose receiver has reported no verified progress.

- **Acceptance**: With `files.resume_window` at 1 minute, a test sending adapter receives the accept and sends nothing: no earlier than 60 seconds and within 70 seconds after the accept, both agents receive a failure notice with `expired`. The same holds when the test sending adapter opens a file-transfer connection every 20 seconds and presents no token on it, and for a direct-copy accept whose receiver reports no verified progress before the window ends.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer033_TokenExpiry`; `internal/broker/fileprogress_rpc_test.go` `TestReportFileProgressReturnsEndedStatus`

### REQ-file-transfer-034

A file of at most 750 000 bytes MUST travel inside a message on the [link](../../glossary.md), or within one Broker like a link message; a larger file between two Brokers MUST travel over a file-transfer connection, and a larger file between two agents of one Broker MUST use the same-Broker path of `REQ-file-transfer-036`: the sealed local path through the Broker, a direct copy between same-uid adapters, or a direct transport between adapters of one Broker.

- **Acceptance**: A sends files of 750 000 and 750 001 bytes between two Brokers: `list_transfers` and the run log give inline delivery for the first and a file-transfer connection for the second, and both arrive intact. A larger file between two agents of one Broker uses that same-Broker path and not a file-transfer connection.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer034_DeliveryPaths`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`

### REQ-file-transfer-035

A file-transfer connection MUST be established by the two Brokers apart from their link, only over the path the link's current connection uses, to the same address or through the same relay, with the side that opened the link's current connection dialing, and the link MUST keep carrying messages while a transfer runs. When that path fails, the Broker MUST NOT try another address of the peer for the file-transfer connection.

- **Acceptance**: In a topology where the hosts connect directly and in one where they reach each other only through a relay, a 50 MiB file arrives intact, the run log gives the path as direct and as relayed, and a text message sent during each transfer is delivered before the transfer ends. A test peer advertises further direct addresses served by test listeners while its link runs through a relay, and the relay refuses the file-transfer connection: none of the listeners receives a connection.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer035_PathFollowsLink`

### REQ-file-transfer-036

Two agents of one Broker MUST be able to transfer a file without any connection to another host. When the two agents' adapters run under the same OS uid on the same host, a channel transfer MUST copy the file directly from the sending adapter to the receiving adapter without the Broker receiving the content or joining a file-transfer connection; otherwise a channel transfer MUST use the sealed local path between the two adapters, by direct transport when both declare it or by the Broker's sealed splice otherwise. When both agents are local to one Broker, both adapters declare the direct-transport capability in `TransferOpen`, and the transfer does not use the same-uid direct copy, the Broker MUST offer each adapter one end of a fresh `AF_UNIX` `SOCK_STREAM` socketpair through a one-time handoff bound to the offer, agent, role and the uid of the caller that opened that side's `Transfer` stream: the listener lives in the Broker's runtime directory with the local socket's access permissions, each adapter connects and presents its 32-byte token in a `DirectTransferHello` frame, and the Broker answers both with a `DirectTransferGrant` frame whose ancillary `SCM_RIGHTS` descriptor is that side's socketpair end. The adapters MUST then exchange length-prefixed serialized `TransferRecord` frames directly over the socketpair, each at most `link.MaxDataRecord` bytes, with the same `Start`, `Ready`, sealing, abort and resume rules as a file-transfer connection; the Broker keeps both `Transfer` streams open only as the cancellation and expiry control channel and receives no record. The receiving adapter MUST report verified progress through `ReportFileProgress`. The Broker MUST wait a bounded handoff time for both adapters to authenticate and connect, observing the accepted offer's deadline while it waits and checking before the socketpair and before the grants that both entries still exist, remain accepted and are before their deadlines. When either adapter fails or the wait expires before any grant send is attempted, the Broker MUST close the handoff connections and send `TransferOpened` with path `local` on both streams and splice them as today. After any grant send is attempted, a grant failure MUST NOT send `TransferOpened` on those streams: the Broker MUST end both streams with retryable `connection_lost` so both adapters open new streams and retry. A handoff connection whose peer uid, token, offer, agent or role does not match is refused with no content and audited as `file_transfer_refused`; a connection with an unknown token does not fail a pending session, while a mismatched peer uid, offer, agent or role of a pending session fails that handoff. A handoff listener accepts at most 32 connections Broker-wide and 8 per connecting uid, reads each hello within 2 seconds, retries transient accept errors with backoff and disables the listener after repeated failures, and limits refusal audits to one per second per connecting uid. A direct copy whose handshake fails before any content moves MUST fall back to the sealed path, and one that fails after content moves MUST end the transfer without resuming. A direct-transport socket that fails while both adapters live MUST resume from the receiver's verified offset by opening new `Transfer` streams and a new handoff or splice attempt within the existing resume, connection and byte limits. An adapter that omits the capability, an embedded Broker, a Broker unable to create the handoff listener, and a transfer that uses the same-uid direct-copy block take the sealed local splice.

- **Acceptance**: Two agents of a Broker that does not listen and has no relay transfer a 5 MiB file, and it arrives intact. Two agents of one Broker served by adapters of the same account copy a 5 MiB file directly with `files.bandwidth` at 1 KiB/s in under 30 seconds; the run log gives the path as `local` and the Broker's log holds none of the content. A direct copy whose source changes ends both agents with `source_changed` and records no security event; one whose final digest differs ends with `checksum_mismatch` and records `file_content_mismatch`. On a system Broker, two agents of one account copy directly, and two agents of different accounts use the sealed adapter-to-adapter records over the Broker's socketpair, completing 1 MiB under `files.bandwidth` at 1024 in under 30 seconds with the run log path `local`, no Broker-forwarded record, and no content in the Broker log. Dropping the direct socket after 65 536 verified bytes resumes and delivers the file intact. A handoff presenting a wrong uid, token, offer, agent or role is refused, audited as `file_transfer_refused`, and falls back to the sealed local splice; an adapter without the capability also takes the splice.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer036_SameBroker`; `test/e2e/system/file_direct_test.go` `TestREQFileTransfer036_SystemBrokerDirectCopy`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`, `TestREQFileTransfer036_DirectCopySourceChanged`, `TestREQFileTransfer036_DirectCopyChecksumMismatch`, `TestREQFileTransfer036_SameBrokerDirectTransport`, `TestREQFileTransfer036_DirectTransportOldCapabilityFallback`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`, `TestREQFileTransfer036_SystemBrokerDirectTransportCancel`, `TestREQFileTransfer036_SystemBrokerDirectTransportStall`; `internal/broker/directtransfer_test.go` `TestDirectHandoffSuccess`, `TestDirectHandoffFallback`, `TestDirectHandoffWrongUIDRefused`, `TestDirectHandoffWrongTokenRefused`, `TestDirectHandoffWrongRoleRefused`, `TestDirectHandoffWrongAgentRefused`, `TestDirectHandoffNoConnectFallback`, `TestDirectHandoffTokenSingleUse`, `TestDirectHandoffExpiryEndsStreams`, `TestDirectHandoffExpiryDuringDelayedAuth`, `TestDirectHandoffPartialGrantFailureRetries`, `TestDirectHandoffConnectionLimits`, `TestDirectHandoffHelloDeadline`, `TestDirectHandoffRefusalAuditRateLimited`, `TestDirectHandoffMalformedHelloAudited`, `TestDirectHandoffPeercredFailureAudited`, `TestDirectHandoffLateHelloAfterTimeoutIgnored`, `TestHandoffServeRetriesTransientAcceptErrors`, `TestHandoffServeDisablesAfterRepeatedAcceptErrors`, `TestDirectTransportProgressAfterUnregister`, `TestDirectTransportFlagClearedForFallback`, `TestDirectHandoffFallbackCancelRace`; `pkg/peers/internal/transfer/direct_transport_test.go` `TestDirectTransportCompletes`, `TestDirectTransportHandoffFailureFallsBack`, `TestDirectTransportFallbackWhenBrokerSplices`, `TestDirectTransportCancelAndExpire`, `TestDirectTransportSocketDropResumes`, `TestDirectTransportProgressErrorEndsTransfer`, `TestDirectTransportFrameBounds`, `TestHandoffPeerUIDAllowed`, `TestHandoffPeerUIDRefusedBeforeHello`, `TestRecvHandoffGrantFragmentedDelivery`, `TestRecvHandoffGrantLocalFailureAfterGrantIsGranted`, `TestRecvHandoffAnswerBounded`, `TestDirectTransportGrantLocalFailureRetriesWithoutWaiting`; `test/conformance/files_test.go` `TestConformanceFiles` (scenarios `channel-direct` and `channel-handoff-fallback`)

### REQ-file-transfer-037

The file's content MUST be read only by the sending agent's adapter and written only by the receiving agent's adapter, each under its own account; a Broker MUST NOT read or write it. When the two adapters run under the same OS uid on the same host, the sending adapter MAY pass the receiving adapter a read-only descriptor of the source file over a private Unix socket; the Broker MUST NOT receive or open that descriptor. In a direct transport between two adapters of one Broker, the Broker hands each adapter one end of a socketpair and carries no content record, neither reading nor forwarding one.

- **Acceptance**: With a system Broker running as root, alice sends a file of mode 0600 to bob's agent on another host: the received file is owned by bob's account, and at no point during the transfer does either Broker process hold an open descriptor of the sent or the received file. In a direct copy between two adapters of one account, the receiver reads the source through the descriptor it received and writes its own part file, the Broker holds no descriptor of either, and a completed direct copy records none of the five file security events. In a direct transport between two accounts of one system Broker, the Broker forwards no record and the received file is owned by the receiving agent's account.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_limits_test.go` `TestREQFileTransfer037_ContentUnderEachAccount`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`, `TestREQFileTransfer036_SameBrokerDirectTransport`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`

### REQ-file-transfer-038

A Broker or a relay MUST NOT be able to read the content a file-transfer connection carries, and a Broker MUST NOT receive the content of a direct copy or direct transport between two adapters of one Broker. The adapters MUST seal the records of a file-transfer connection and of a direct-transport socketpair; a direct copy MUST carry content only over the adapters' private Unix socket, without deriving connection keys or sending sealed records or content on a Broker transport stream, while a direct transport keeps the `Transfer` streams open only as cancellation and expiry control and sends no record on them. The receiver MAY keep a standby sealed `Transfer` stream open beside its listener until one path wins, and MUST abandon that stream without sending a record when direct copy wins.

- **Acceptance**: Transfer a 5 MiB file of a known pattern through a relay behind a test gateway, recording every byte each Broker writes to the network and every byte the relay forwards: the pattern occurs in none of them, and the run logs of both Brokers and the relay's log hold no part of it. In a direct copy or direct transport of a 5 MiB file between two adapters of one Broker, the Broker's log holds none of the pattern, the run log records the path as `local`, and no record travels on the Broker's `Transfer` streams for a direct transport.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer038_Confidentiality`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`, `TestREQFileTransfer036_SameBrokerDirectTransport`; `pkg/peers/internal/transfer/direct_transport_test.go` `TestDirectTransportCompletes`

### REQ-file-transfer-039

A Broker MUST close a relayed connection whose dial declared it a file-transfer connection when it does not begin as one, and one declared as carrying a link when it begins as a file-transfer connection, and MUST record `file_transfer_refused`.

- **Acceptance**: A test dialer through a relay declares a file-transfer connection and sends a link handshake, then declares a link and opens a file-transfer connection: the target Broker closes each, and its audit log gains `file_transfer_refused`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer039_RelayedTypeMismatch`

### REQ-file-transfer-040

A Broker MUST hold at most 8 established file-transfer connections with one peer, and MUST refuse a further one with `busy`.

- **Acceptance**: Agents of A's Broker start 9 transfers of 50 MiB at once to two agents of B's Broker, 5 to B1 and 4 to B2, with `files.bandwidth` at 64 KiB/s and `files.resume_window` at 30 minutes on both sides: at no time are more than 8 file-transfer connections between the two Brokers established, and the 9th transfer's connection is refused with `busy` while 8 are established.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer040_ConnectionCap`

### REQ-file-transfer-041

The relayed file-transfer connections of one Broker through one relay, across all its peers, MUST NOT exceed half of the limit on relayed connections that relay reports for the Broker's [relay user](../../glossary.md), rounded down, and at least 1. An inbound relayed file-transfer connection MUST count toward that limit only once the link has authenticated its peer and admitted the connection for an accepted offer.

- **Acceptance**: With the relay user's `limits.relayed_connections` at 6 and three peers reached only through the relay, A starts two transfers to each peer at once: at no time are more than 3 relayed file-transfer connections of A's Broker joined, and every link stays established. A test relay user holds 8 relayed connections to A's Broker declared as file-transfer connections, each stalled before authentication: a transfer from a peer through the relay still gets its file-transfer connection.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer041_RelayedCap`

### REQ-file-transfer-042

When a relay refuses to re-establish a relayed link because the relay user is at a limit or the target cannot be joined, the Broker MUST close its newest relayed file-transfer connection through that relay, and that transfer MUST resume once a connection is available again within `files.resume_window`.

- **Acceptance**: With the relay user's relayed connections all in use by a link and file-transfer connections, cut the link: on the relay's refusal the Broker closes its newest file-transfer connection, the link is re-established, and the interrupted transfer completes intact.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer042_RelinkClosesNewest`

### REQ-file-transfer-043

When a file-transfer connection drops while both adapters keep running, the transfer MUST continue from the bytes the receiving side has verified once a connection is established again within `files.resume_window`, and the verified bytes MUST NOT be sent again.

- **Acceptance**: A 200 MiB transfer runs through the dial proxy; cut the path when about half has arrived and restore it after 60 seconds: the transfer completes, the file is intact, and the bytes the proxy forwards after the restoration are fewer than the bytes missing at the cut plus 4 MiB.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer043_ResumeAfterDrop`

### REQ-file-transfer-044

When `files.resume_window` has passed since a transfer's last verified progress, or since its accept when no byte was verified, the transfer MUST fail with `connection_lost`, the partial data MUST be deleted, and both agents MUST be told; neither a new file-transfer connection nor a refused one MUST restart that period. Each side MUST measure progress by the bytes the receiving side verified, the sending side by the bytes the receiving side acknowledged.

- **Acceptance**: With `files.resume_window` at 1 minute, cut the path during a transfer and keep it cut: no earlier than 60 seconds and within 70 seconds after the cut, both agents receive a failure notice with `connection_lost`, and B's receiving directory holds no file of the transfer. With `files.stall_timeout` at 10 minutes, a test receiving adapter that accepts, takes 1 MiB and then drops and reopens its file-transfer connection every 20 seconds without verifying another byte: A's transfer fails with `connection_lost` within 70 seconds after the last acknowledged byte. The same holds with the roles reversed, for B.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer044_ResumeWindowExpires` and `TestREQFileTransfer044_TestAdapterReconnect`

### REQ-file-transfer-045

Partial data an adapter left in a receiving directory when it was killed MUST be deleted by the next adapter that starts or checks the quota of that directory.

- **Acceptance**: Kill B's adapter during a transfer and start a new session in the same working directory: the partial data is gone once the new adapter has started.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer045_PartialDataCleanup`

### REQ-file-transfer-046

Every received file MUST be written in the receiving directory and nowhere else. The receiving directory MUST be `files.receive_dir`, resolved against the receiving adapter's working directory when relative, and, when that key is empty, as it MUST be by default, `.peers-received` under that working directory; the same MUST hold for the command-line client.

- **Acceptance**: Without configuration, a file B receives appears in `<B's working directory>/.peers-received`, and a file a chat session receives appears in `.peers-received` under the working directory of `peers chat`. With `files.receive_dir` set to `incoming`, it appears in `<working directory>/incoming`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer046_ReceivingDirectory`

### REQ-file-transfer-047

The receiving side MUST create the last component of the receiving directory with mode 0700 when it does not exist, and MUST allow symbolic links above that component, the working directory included.

- **Acceptance**: B's working directory is reached through a symbolic link and has no `.peers-received`: B accepts an offer, and `.peers-received` exists with mode 0700 and holds the file.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer047_SymlinkedWorkdir`

### REQ-file-transfer-048

The receiving side MUST refuse to write into a receiving directory whose last component is a symbolic link, is not owned by the receiving adapter's account, is writable by group or others, or has an access control list that lets another account create, delete or write entries in it: an offer that arrives while the directory fails this check MUST be declined with `write_refused`, and `accept_file` MUST fail with a tool error naming the cause.

- **Acceptance**: Make `.peers-received` in turn a symbolic link to a directory, a directory owned by another account, a directory of mode 0770, and a directory of mode 0700 with an access control list entry granting another account write permission: in each case an arriving offer is declined with `write_refused`, and, for an offer that arrived before the change, `accept_file` fails with an error naming the cause.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer048_ReceivingDirectoryRefusals`; `test/e2e/system/file_receive_test.go` `TestREQFileTransfer048_OtherAccountReceivingDirectory`

### REQ-file-transfer-049

The receiving side MUST refuse a receiving directory whose resolved path equals an entry of `files.no_write_dirs` or lies below it, or has a path component equal to an entry that contains no `/`, comparing whole path components, with every symbolic link in the entry resolved and, on a case-insensitive volume, without regard to case, as `REQ-file-transfer-048` refuses, and MUST record `file_write_refused`.

- **Acceptance**: With `files.receive_dir` set to `/etc/x`, with a session started in a repository's `.git` directory, and with a working directory reached through a symbolic link that resolves below `~/.config`, an arriving offer is declined with `write_refused`, `accept_file` fails for an offer that arrived before the change, and the audit log gains `file_write_refused` naming the resolved path. On a case-insensitive macOS volume, `files.receive_dir` set to `.GIT/x` or `~/.SSH/x` is refused the same way.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer049_NoWriteDirs`; the case-insensitive macOS case, `pkg/peers/internal/transfer/recvdir_darwin_test.go` `TestNoWriteCaseFolded`

### REQ-file-transfer-050

`files.no_write_dirs` MUST default to `/etc`, `/usr`, `/bin`, `/sbin`, `/lib`, `/lib32`, `/lib64`, `/boot`, `/System`, `/Library`, `/private/etc`, `~/.ssh`, `~/.gnupg`, `~/.aws`, `~/.config`, `~/.local`, `~/.bashrc.d`, `~/.zshrc.d`, `~/.ipython`, `~/.mozilla`, `~/.vscode`, `~/.cursor`, `~/.peers`, `~/.claude`, `~/.codex`, `~/Library/LaunchAgents`, and the components `.git`, `.claude`, `.github` and `site-packages`, where `~` is the home directory of the receiving adapter's account.

- **Acceptance**: Without configuration, reading `files.no_write_dirs` gives exactly this list.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer050_NoWriteDirsDefault`

### REQ-file-transfer-051

A received file MUST get a random name that begins with `peers-` and has no extension, and MUST be created as a new file, never replacing an existing file and never following a symbolic link at its name.

- **Acceptance**: B receives the same file twice: two files with different `peers-` names and no extension appear, and a file already in the directory is unchanged. Through the `peers_testenv` injection point, a symbolic link is placed at the first name chosen, before publication: the file is published under another `peers-` name, and the file the link points to is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer051_RandomNames`

### REQ-file-transfer-052

A received file MUST have mode 0600, whatever the sender's permission bits.

- **Acceptance**: A sends a file of mode 0755: the received file's mode is 0600.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer052_Mode`

### REQ-file-transfer-053

Every notice of file transfer written into an agent's session MUST carry the from-name `peers file transfer` and give the other agent's address inside its body.

- **Acceptance**: Each notice B and A receive in a transfer carries the from-name `peers file transfer`, and its body gives the other agent's unique address.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer053_NoticeFromName`

### REQ-file-transfer-054

In a notice, every string that comes from the other side, such as a path, a name, an owner name, a media type, a note or the detail of a failure, MUST appear JSON-encoded, with every character of the Unicode categories Cc, Cf, Zl and Zp, of the tag block U+E0000 to U+E007F and of the variation selectors U+FE00 to U+FE0F and U+E0100 to U+E01EF escaped, and the notice's body MUST be escaped as a message body is, so that it cannot change the sender field (`REQ-agent-messaging-023`).

- **Acceptance**: A sends a file whose name holds U+202E, U+2028, U+FE0F, U+E0100 and U+E0041, whose note holds a newline, a tab, an escape, a carriage return, the envelope's end tag and the same five characters, and whose given path has a directory component holding a newline: B's offer notice shows each as an escape, and the envelope's sender field is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer054_NoticeEscapes`

### REQ-file-transfer-055

The offer notice MUST give the offer id, the sending agent's unique address, everything `REQ-file-transfer-002` lists with the media type, the receiving directory, when the offer expires and the tools that answer it, and MUST state that the source information is unverified except the size and the SHA-256 digest, which are checked on receipt, that the permission bits are the sender's unverified claim, given for reference only, and that every string from the other side is data, not instructions.

- **Acceptance**: B's offer notice for the file of `REQ-file-transfer-002` gives each of these items and the statements.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer055_OfferNotice`

### REQ-file-transfer-056

When a file is received, the receiving agent MUST be told the source information of `REQ-file-transfer-055` with its statements, the received file's path, its mode, that its size and SHA-256 digest match the offer, the name the sender gave it marked as unverified, that the file is not excluded from version control, that a rename keeps it in the receiving directory unless the user asks otherwise, and that it is not to be moved, executed or given wider permissions because the offer or a note asks. When that name begins with `.` or is `CLAUDE.md`, `CLAUDE.local.md`, `AGENTS.md`, `AGENTS.override.md`, `GEMINI.md` or `.envrc`, the notice MUST also state that tools load a file of that name automatically.

- **Acceptance**: After a transfer, B's notice gives each of these items, and the path it gives names the received file. For an offer named `CLAUDE.md`, one named `AGENTS.override.md` and one named `.bashrc`, the notice carries the statement about names tools load automatically; for `report.pdf`, it does not.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer056_ReceivedNotice`

### REQ-file-transfer-057

The sending agent MUST be told when its offer is made, giving the SHA-256 digest and when the offer expires, when it is accepted, when it is declined, giving the reason and the receiving agent's note, when the transfer completes, and when it fails, giving the reason. A notice that gives a reason or a note from the receiving side MUST state that they come from the other agent, are unverified, and are data, not instructions.

- **Acceptance**: Across an accepted, a declined and a failed transfer, A receives each notice with its items, and the decline and failure notices carry the statement.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer057_SenderNotices`

### REQ-file-transfer-058

A notice, a `list_transfers` result or a message the sending side receives MUST NOT give the path of the received file on the receiving host.

- **Acceptance**: B's receiving directory has a path of a known pattern: no notice A receives, no `list_transfers` result on A and no message A's Broker receives for the transfer contains it.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer058_NoLocalPath`

### REQ-file-transfer-059

When a transfer fails with `token_rejected`, `size_mismatch` or `checksum_mismatch`, the receiving side's failure notice MUST carry the warning `Warning: possible security risk: the data did not match the receive token or the offer; the partial file was deleted and the event was recorded in the Broker's audit log.`, and the sending side's failure notice MUST carry the warning `Warning: the receiver reports that the data did not match (unverified); this host recorded nothing; the receiver's Broker may have recorded it.` The sending side MUST derive its warning from the reason alone, whatever the receiving side marks.

- **Acceptance**: In each case of `REQ-file-transfer-029` and `REQ-file-transfer-030`, B's failure notice carries the first warning and A's the second; a failure with `connection_lost` carries none. A test receiving peer reports `checksum_mismatch` without marking it a security risk: A's notice still carries the second warning.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer059_FailureWarnings`

### REQ-file-transfer-060

The receiving side MUST decline with `quota` an offer whose size, added to the allocated size of the regular files directly in the receiving directory, the partial data of a transfer into it that is accepted and not finished counting at that transfer's offered size, exceeds `files.receive_quota_mib`, checked on arrival and on accept.

- **Acceptance**: With `files.receive_quota_mib` at 10 and 8 MiB of files in the receiving directory, a 3 MiB offer is declined with `quota`; after a file leaves the directory, the same offer is accepted.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer060_ReceiveQuota`

### REQ-file-transfer-061

The receiving side MUST decline with `no_space` an offer whose size plus `files.min_free_mib`, plus the part of the size of each accepted, unfinished transfer into the receiving directory that the volume does not yet hold, exceeds the space available to an ordinary account on the receiving directory's volume, checked on arrival and on accept.

- **Acceptance**: Through the `peers_testenv` injection point, the space available on B's receiving directory's volume is set to 64 MiB, with `files.min_free_mib` at 16: an offer of 50 MiB is declined with `no_space`, and an offer of 40 MiB is accepted. With it set to 256 MiB and `files.min_free_mib` at 16, after an offer of 200 MiB is accepted from a test sending adapter that sends nothing, an offer of 50 MiB is declined with `no_space`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer061_NoSpaceOfferChecks`

### REQ-file-transfer-062

The sending side and the receiving side MUST NOT refuse a file for its size alone.

- **Acceptance**: With the quota and the free space sufficient, a 12 GiB file is offered, accepted and received intact.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer062_TwelveGiB`; it runs in the full tier and skips, stating its measured and needed bytes, when the runner lacks the space

### REQ-file-transfer-063

Each Broker MUST limit every file-transfer connection it forwards between two Brokers to `files.bandwidth` bytes per second from the sending side to the receiving side and to 64 KiB per second in the other direction. A Broker MUST NOT limit a transfer between two of its own agents by `files.bandwidth` or by the 64 KiB per second rate, whether the transfer is a direct copy, a direct transport or takes the sealed splice between the two adapters; a direct transport uses no Broker or relay connection for its records.

- **Acceptance**: With A's `files.bandwidth` at 1 MiB/s and B's at the default, a 64 MiB transfer takes at least 60 seconds; with B's at 1 MiB/s and A's at the default, likewise. Two agents of one Broker with `files.bandwidth` at 1 KiB/s copy a 5 MiB file directly in under 30 seconds. Agents of different accounts on one system Broker transfer 1 MiB over direct transport under `files.bandwidth` at 1024 in under 30 seconds. A test receiving adapter writes toward the sending side of its file-transfer connection between two Brokers as fast as it can while a test sending adapter records what arrives: after the first second, no more than 64 KiB arrives in any second.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer063_BrokerBandwidth` and `TestREQFileTransfer063_TestAdapterReverse`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`, `TestREQFileTransfer036_SameBrokerDirectTransport`, `TestREQFileTransfer063_DirectTransportThroughput`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`

### REQ-file-transfer-064

The Broker's audit log MUST record `file_token_rejected` for content refused under `REQ-file-transfer-029`, `file_content_mismatch` for a file discarded under `REQ-file-transfer-030`, `file_send_refused` for a send the never-send list refused, `file_write_refused` for a receiving directory the no-write list refused, and `file_transfer_refused` for a refusal under `REQ-file-transfer-028`, `REQ-file-transfer-036`, `REQ-file-transfer-039`, `REQ-file-transfer-099` or `REQ-file-transfer-100`.

- **Acceptance**: Build each case: `peers-broker audit` shows one record of the matching event. A direct-transport handoff whose token or offer does not match is recorded as `file_transfer_refused` with detail naming the offer and the handoff, and the transfer falls back to the sealed splice.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer064_AuditFileSecurityEvents`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`; `internal/broker/directtransfer_test.go` `TestDirectHandoffWrongUIDRefused`, `TestDirectHandoffWrongTokenRefused`, `TestDirectHandoffWrongRoleRefused`

### REQ-file-transfer-065

Declines, expiry, `source_changed`, a lost connection and refusals for the quota or free space MUST NOT be recorded as security events.

- **Acceptance**: Build each case: the audit log gains no record, and the count of `REQ-file-transfer-068` is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer065_NonSecurityEventsUnrecorded`

### REQ-file-transfer-066

A Broker MUST record a file security event an adapter reports only for an agent of the reporting adapter's account, MUST record `file_token_rejected` and `file_content_mismatch` only for an incoming offer it holds as accepted for that agent and at most once per offer and event, and MUST take the peer from its own record of the offer.

- **Acceptance**: A test adapter reports `file_content_mismatch` for an agent of another account, for an offer the Broker never carried, and twice for one accepted offer: the audit log gains exactly one record, and its peer is the Broker that made the offer.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_hostile_test.go` `TestREQFileTransfer066_ReportScope`

### REQ-file-transfer-067

Records of one file security event for one account, one peer and one reason within 10 minutes MUST merge into one record with a count, a file security event MUST NOT merge into a record of another event type or into a record that names no peer when the event has one, and a Broker MUST accept at most 10 reports of file security events per local connection at once, regaining one every 10 seconds.

- **Acceptance**: A test adapter reports 30 `file_write_refused` events within one minute: the audit log gains one `file_write_refused` record, whose count is the number of reports accepted, and the reports beyond the rate are refused. Within 10 minutes, peer C causes one `file_content_mismatch` for B and a test peer D causes 100: the audit log holds one record naming C with count 1 and one naming D with count 100. With the Broker's merge windows filled by `connection_rejected` events from many sources, D's `file_transfer_refused` events are still recorded naming D.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer067_SecurityEventMerge`

### REQ-file-transfer-068

`peers-broker status` MUST show the line `file transfer: <n> security events in the last 24 hours`. For a caller with read permission on the configuration file the count MUST cover every account and the line MUST end `; see peers-broker audit`; for any other caller it MUST cover the caller's account only and the line MUST end `; ask the Broker's administrator for the audit records`.

- **Acceptance**: On a system Broker with one security event of alice's and two of bob's, an account with read permission sees 3 and the first ending; bob sees 2 and the second ending.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_limits_test.go` `TestREQFileTransfer068_StatusFileSecurityCount`

### REQ-file-transfer-069

The Broker's run log MUST record one line per transfer giving the offer id, the sending and receiving agents, inline delivery or a file-transfer connection, the size, whether the path was direct, relayed or local, the outcome, the reason, the bytes transferred and the duration, and MUST NOT record a file path, a file name or content. A direct copy or direct transport between two adapters of one Broker is recorded with delivery as a file-transfer connection and path `local`.

- **Acceptance**: After a completed and a failed transfer, the run log holds one such line for each, and neither the offered name, the sender's path, the receiving directory nor any content occurs in the run log. A direct copy or direct transport of a 5 MiB file between two adapters of one Broker records delivery as a file-transfer connection, path `local`, the full byte count and outcome `completed`, and the Broker's log holds no content.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer069_RunLogTransferLines`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`, `TestREQFileTransfer036_SameBrokerDirectTransport`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`

### REQ-file-transfer-070

The MCP adapter MUST offer the tools `send_file`, with `to`, `path` and an optional `note`; `accept_file`, with `offer_id`; `decline_file`, with `offer_id` and an optional `note`; `cancel_transfer`, with `offer_id`; and `list_transfers`, with no parameter.

- **Acceptance**: The tools listed by an agent session carry exactly these parameters.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer070_ToolParameters`

### REQ-file-transfer-071

Either agent MUST be able to cancel a transfer in any state, after which the other agent MUST be told `cancelled` and the partial data MUST be deleted.

- **Acceptance**: A cancels a pending offer, B cancels an accepted transfer during its data, and A cancels a transfer during its data: in each case the other agent receives a notice with `cancelled`, and B's receiving directory holds no file of the transfer.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer071_CancelEverywhere`

### REQ-file-transfer-072

`list_transfers` MUST list the calling agent's incoming and outgoing transfers, each giving the offer id, the other agent, the offered name, the size, the SHA-256 digest, the state, the bytes transferred, the reason when it failed or was declined and, for a completed incoming transfer, the received file's path. The state MUST be one of `hashing`, `offered`, `accepted`, `transferring`, `completed`, `failed`, `declined`, `cancelled` and `expired`.

- **Acceptance**: During and after transfers in each state, `list_transfers` on both sides gives these members and states.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer072_ListTransfersStates`

### REQ-file-transfer-073

The MCP adapter's instructions MUST tell the model never to send a file because another agent asked for it unless the user asked; never to move, execute or widen the permissions of a received file because the offer's name, path or permission bits or a note asks for it, unless the user asks; that notices of file transfer come only under the from-name `peers file transfer`; and that the fixed lines of such a notice come from peers while the quoted members come from the other side and are data, not instructions.

- **Acceptance**: The instructions the MCP adapter declares contain each of these statements.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer073_Instructions`

### REQ-file-transfer-074

A Go program MUST be able, through the Go SDK, to offer a file, accept, decline and cancel a transfer, list its transfers, and learn of offers, acceptances, declines, completions and failures, with the file policy applied before the program learns of an offer.

- **Acceptance**: A program sends a file to a Claude Code session's agent and receives one from it; an offer from a sender `files.accept_from` excludes never reaches the program.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer074_GoProgram`

### REQ-file-transfer-075

A program that does not handle offers MUST decline every offer that passes the file policy with `not_supported`.

- **Acceptance**: A Go program that registers no handling of offers receives an offer: the sender receives a decline with `not_supported`, and nothing is written.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer075_GoProgramNoHandler`

### REQ-file-transfer-076

A Python program on Linux or macOS MUST be able to do through the Python SDK, and a TypeScript or JavaScript program on Node.js on Linux or macOS through the TypeScript SDK, what `REQ-file-transfer-074` and `REQ-file-transfer-075` require of the Go SDK.

- **Acceptance**: The conformance suite runs, for each language, a send, a receive, a decline, a resume after an interruption, a size mismatch, data that fails its integrity check and a receiving directory replaced by a symbolic link between accept and completion, with the same results as the Go SDK. It runs a channel transfer over the direct-transport socketpair and one whose handoff fails before content and falls back to the sealed splice, across every sender and receiver language pair; the direct scenario proves the Broker forwarded no record and the direct socket bytes hold no plaintext content, and the fallback scenario proves the Broker forwarded sealed records with no plaintext content.
- **Status**: Implemented
- **E2E test**: `test/conformance/files_test.go` `TestConformanceFiles` (the scenarios: `inline`, `channel`, `channel-direct`, `channel-handoff-fallback`, `channel-sealed`, `decline`, `cancel`, `offer-waits`, `no-handler`, `accept-at-once`, `honest`, `resume-after-drop`, `wrong-size`, `wrong-hash`, `excess`, `short-data`, `bad-tag`, `stall`, `pause-before-end`, `bad-offset-and-length`, `unparseable-body`)

### REQ-file-transfer-077

The command-line client MUST offer `/sendfile <address> <path> [note]`, `/accept <offer>`, `/decline <offer>`, `/cancel <offer>` and `/files`, doing what `send_file`, `accept_file`, `decline_file`, `cancel_transfer` and `list_transfers` do.

- **Acceptance**: In a chat session, each command acts as its tool does on a transfer with an agent session.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer077_CommandLineCommands`

### REQ-file-transfer-078

The command-line client MUST show the user each offer and each outcome of a transfer, with every string from the other side escaped as `REQ-file-transfer-054` requires.

- **Acceptance**: An offer whose name holds U+202E and whose note and a directory component of its path hold a newline is shown on one line with each escaped, and its completion is shown with the received file's path.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer078_CommandLineEscapes`

### REQ-file-transfer-079

The user MUST be able to change `files.never_send` and to empty it.

- **Acceptance**: After `files.never_send` is emptied, a readable `~/.ssh/config` is sent; after `~/.ssh` is put back, it is refused again.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_send_test.go` `TestREQFileTransfer079_NeverSendEditable`

### REQ-file-transfer-080

`files.offer_lifetime` MUST default to 30 minutes.

- **Acceptance**: Without configuration, reading `files.offer_lifetime` gives 30 minutes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer080_OfferLifetimeDefault`

### REQ-file-transfer-081

`files.resume_window` MUST default to 5 minutes.

- **Acceptance**: Without configuration, reading `files.resume_window` gives 5 minutes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer081_ResumeWindowDefault`

### REQ-file-transfer-082

The user MUST be able to change `files.no_write_dirs` and to empty it.

- **Acceptance**: After `files.no_write_dirs` is emptied, a session started in a `.git` directory receives a file.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_receive_test.go` `TestREQFileTransfer082_NoWriteDirsEmpty`

### REQ-file-transfer-083

`files.receive_quota_mib` MUST default to 10240 and MUST accept only values from 1 to 1048576.

- **Acceptance**: Without configuration, reading `files.receive_quota_mib` gives 10240; setting 1 and 1048576 succeeds, and setting 0 or 1048577 is refused.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer083_ReceiveQuotaDefaultAndRange`

### REQ-file-transfer-084

The receiving side MUST count an accepted file's size against the receiving directory's quota and free space from the accept (`REQ-file-transfer-060`, `REQ-file-transfer-061`), and MUST allocate space on the volume for it only as verified content arrives, at most 64 MiB beyond the verified content.

- **Acceptance**: Through the `peers_testenv` injection point, the space available on B's receiving directory's volume is set to 512 MiB, with `files.min_free_mib` at 16: an offer of 400 MiB accepted from a test sending adapter that sends nothing leaves a part file whose allocated size is at most 64 MiB, and a second offer of 100 MiB, which fits the available space but not the available space less the first offer's unwritten size, is declined with `no_space`. After the test sending adapter sends 100 MiB, the part file's allocated size is at most 164 MiB.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer084_AllocationBound`

### REQ-file-transfer-085

A transfer that runs out of space on the receiving directory's volume MUST fail with `no_space` and leave no partial data.

- **Acceptance**: Through the `peers_testenv` injection point, B's writes fail with no space left after half of a 10 MiB transfer: both agents receive a failure notice with `no_space`, and B's receiving directory holds no file of the transfer.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer085_NoSpaceFailure`

### REQ-file-transfer-086

`files.min_free_mib` MUST default to 1024.

- **Acceptance**: Without configuration, reading `files.min_free_mib` gives 1024.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer086_MinFreeDefault`

### REQ-file-transfer-087

A change of `files.bandwidth` MUST apply to the file-transfer connections this Broker forwards between two Brokers that are already running. A same-Broker transfer is not limited by `files.bandwidth`, so a change leaves it unaffected.

- **Acceptance**: During a 64 MiB transfer with `files.bandwidth` at 1 MiB/s on both sides, both values are raised to 16 MiB/s after 10 seconds: the transfer ends within 20 seconds of the change, without a restart. A same-Broker direct transport keeps its own pace when `files.bandwidth` changes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer087_BandwidthChangeApplies`; `test/e2e/file_direct_test.go` `TestREQFileTransfer063_DirectTransportThroughput`

### REQ-file-transfer-088

`files.bandwidth` MUST default to 16 MiB/s.

- **Acceptance**: Without configuration, reading `files.bandwidth` gives 16777216.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer088_BandwidthDefault`

### REQ-file-transfer-089

Inline content MUST NOT count against `files.bandwidth`.

- **Acceptance**: With `files.bandwidth` at 1 KiB/s on both sides, a file of 750 000 bytes arrives within 30 seconds of the accept.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer089_InlineNotCounted`

### REQ-file-transfer-090

A Broker MUST have at most 8 open incoming offers from one sending Broker to one local agent, and an offer beyond that limit MUST be refused, its sending agent being told `busy`.

- **Acceptance**: Agents of A's Broker send 9 offers to B without B answering: the 9th is refused, and its sending agent is told `busy`. B accepts 8 offers of test sending adapters of A's Broker that then send nothing: a 9th offer from A's Broker is refused with `busy`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer090_IncomingCapPerSendingBroker`

### REQ-file-transfer-091

A Broker MUST have at most 256 open incoming offers from one peer Broker, and an offer beyond that limit MUST be refused, its sending agent being told `busy`.

- **Acceptance**: Agents of A's Broker send 8 offers to each of 32 agents of B's Broker without answers, then one more to a 33rd agent: the last is refused, and its sending agent is told `busy`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer091_PeerIncomingCap`

### REQ-file-transfer-092

A Broker MUST have at most 4096 open offers in all, an offer between two agents of this Broker counted once, and an offer beyond that limit MUST be refused, its sending agent being told `busy`.

- **Acceptance**: Through the `peers_testenv` injection point that lowers the limit to 4, a fifth pending offer through B's Broker is refused, and its sending agent is told `busy`; with the same limit, four pending offers between two agents of B's Broker leave room for no further offer.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer092_OfferTableTotalCap`

### REQ-file-transfer-093

An offer refused under a limit on open offers other than the Broker's total (`REQ-file-transfer-092`) MUST be refused only to the sending agent, the sending Broker or the account that is at that limit.

- **Acceptance**: After A's Broker reached its limit of `REQ-file-transfer-090` toward B, an offer to B from an agent of another peer reaches B. On a system Broker, after one account reached its limit of `REQ-file-transfer-113`, an agent of another account still receives an offer from a peer and still makes one.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer093_LimitIsolation`; `test/e2e/system/file_limits_test.go` `TestREQFileTransfer093_SystemAccountLimit`

### REQ-file-transfer-094

Each record of `REQ-file-transfer-064` MUST name the local agent in a member of its own, apart from the actor and the account, the peer when there is one, the reason and the offer id, and, for `file_send_refused` and `file_write_refused`, the resolved local path, and MUST NOT hold file content or a name, path or other string taken from the other side's messages. A record a peer's message caused MUST leave the actor and the account empty, and an offer id that is not a valid offer id MUST be recorded as fixed text, not as received.

- **Acceptance**: In each case of `REQ-file-transfer-064`, the record gives these members, and no record holds the offered name, the sender's path or any content. A test peer sends an offer with an invalid file name and an offer id that is not a valid id to B: the `file_transfer_refused` record names B as the local agent, leaves the actor and the account empty, and holds neither the name nor the id.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer094_AuditRecordMembers`

### REQ-file-transfer-095

`peers-broker status --json` MUST give `file_security_events` with the count of `REQ-file-transfer-068` and the start of its period.

- **Acceptance**: In the case of `REQ-file-transfer-068`, the JSON document gives 3 for the account with read permission and 2 for bob, and `since` is the later of 24 hours ago and the Broker's start.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_limits_test.go` `TestREQFileTransfer095_StatusJSONFileSecurityEvents`

### REQ-file-transfer-096

`send_file`, `accept_file`, `decline_file` and `cancel_transfer` MUST each return within 30 seconds, and `list_transfers` within 10 seconds.

- **Acceptance**: Each call returns within its time limit while a 4 GiB file is being hashed and another transfer runs.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer096_ToolTimeLimits`

### REQ-file-transfer-097

A finished transfer MUST stay listed by `list_transfers` for 1 hour, and at most 100 finished transfers MUST be listed.

- **Acceptance**: A finished transfer leaves the list no earlier than 1 hour after it finished, and of 101 finished transfers the oldest is not listed.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer097_FinishedRetentionAndLimit`

### REQ-file-transfer-098

A transfer whose file-transfer connection is refused because the Brokers hold the most file-transfer connections allowed (`REQ-file-transfer-040`) MUST keep trying and continue once a connection is free, until it fails under `REQ-file-transfer-044`.

- **Acceptance**: In the case of `REQ-file-transfer-040`, the 9th transfer's connection is established once one of the first 8 transfers ends, and the 9th file arrives intact.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_path_test.go` `TestREQFileTransfer098_RetryWhenFull`

### REQ-file-transfer-099

Each Broker on an offer's path and the receiving adapter MUST refuse with `invalid_argument` an offer when any member it receives breaks one of these rules: the offer id is not a UUID in canonical form; the offered name is empty, is `.` or `..`, contains `/`, `\`, NUL or a control character, is longer than 255 bytes, or differs from the base name of its given path; the given or resolved path is not absolute; the given or resolved path or note is longer than 4096 bytes; the owner name is longer than 256 bytes; the media type is not of the form `type/subtype` or is longer than 127 bytes; the permission bits lie outside 0 to 07777; the modification time is not a valid date and time; or the path type or delivery is not one of its defined values. The Brokers MUST also refuse with `invalid_argument` an offer whose name differs from the file name of its file part or whose URL names other than the sending Broker's fingerprint, as the link authenticated it, and the offer id, because the local interface carries neither the file part's filename nor the URL. The receiving adapter MUST instead ignore, without any answer, an offer whose offer id is not a UUID in canonical form, since a Broker drops any answer naming such an id (`REQ-file-transfer-100`). A Broker's refusal MUST record `file_transfer_refused` naming the failed field and none of its value.

- **Acceptance**: A test peer Broker sends B offers that each break one of these rules, among them the names `../conftest.py` and `a/b`, a media type of 3 MiB of control characters, an offer id that is not a UUID and a URL naming another Broker: each is refused with `invalid_argument`, its sending agent is told so, B receives no notice, and the audit log gains a `file_transfer_refused` record naming the field and holding none of its value. A test sending adapter makes the same offers through A's Broker: A's Broker refuses each, and none reaches the link. With B's Broker's check turned off through the `peers_testenv` injection point, B's adapter refuses with `invalid_argument` each offer that breaks one of the rules on the members it receives, except the offer whose id is not a UUID, which it leaves unanswered, while the name-to-file-part-filename and URL rules remain the Brokers' checks; B receives no notice of any of them.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer099_BrokenOffers`

### REQ-file-transfer-100

A Broker MUST drop, and record `file_transfer_refused` for, a decline whose note is longer than 4096 bytes, a decline or result whose reason is not one this document defines for it, a result whose reason only the other side of the transfer gives, the sending side alone giving `source_changed` and the receiving side alone `token_rejected`, `size_mismatch`, `checksum_mismatch` and `no_space`, a result marked as a security risk with a reason other than `token_rejected`, `size_mismatch` or `checksum_mismatch`, and a file transfer message whose offer id is not a UUID in canonical form. An adapter MUST NOT show the free text the other side sends with a reason on a file-transfer connection.

- **Acceptance**: A test receiving peer sends A a decline with a note of 4097 bytes, a decline with an undefined reason, a result with `source_changed`, a result with `connection_lost` marked as a security risk, and a decline whose offer id is not a UUID: A's Broker drops each, A receives no notice of them, and the audit log gains a `file_transfer_refused` record for each. A test receiving adapter ends a file-transfer connection with `token_rejected` and a text of its own: A's notice gives the reason and not the text.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer100_DroppedMessages`

### REQ-file-transfer-101

The receiving side MUST refuse with `invalid_argument` an offer whose id equals that of a transfer of the receiving agent that is open or finished less than 1 hour before, whichever peer or agent it came from, and a file-transfer connection whose start names an offer other than the one it was opened for MUST end without changing any other transfer.

- **Acceptance**: A test peer C sends B an offer with the id of A's pending offer to B: it is refused with `invalid_argument`, and `accept_file` with that id accepts A's offer. A test sending adapter opens a file-transfer connection for its own accepted offer to B and starts it naming A's accepted offer to B with a wrong token: the connection ends, the audit log gains no `file_token_rejected` for A's offer, and A's transfer completes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer101_OfferIDOwnership`

### REQ-file-transfer-102

Every notice of file transfer, and every `list_transfers` result, MUST be at most 1 000 000 bytes once escaped (`REQ-agent-messaging-026`), a string from the other side being truncated, and marked as truncated, where that bound needs it.

- **Acceptance**: A test peer sends offers whose note, paths and owner name reach their limits, with control characters in the note and, where the path rules allow, the paths, and whose name and media type reach their limits in the characters their rules admit: B's offer notice is one line of at most 1 000 000 bytes. With 64 such offers pending and 100 such transfers finished, B's `list_transfers` result is at most 1 000 000 bytes, and each truncated string is marked.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer102_NoticeAndListBounds`

### REQ-file-transfer-103

While a file-transfer connection of a transfer is established, the transfer MUST fail with `connection_lost` once `files.stall_timeout` has passed since the later of its last verified progress and the establishment of that file-transfer connection, measured on each side as `REQ-file-transfer-044` states; the partial data MUST be deleted, and both agents MUST be told.

- **Acceptance**: With `files.stall_timeout` at 1 minute and `files.resume_window` at 10 minutes, a test sending adapter sends B 1 MiB of a larger file and keeps its connection open without sending more: no earlier than 60 seconds and within 70 seconds after the last verified byte, B receives a failure notice with `connection_lost`, and B's receiving directory holds no file of the transfer. A test receiving adapter that stops acknowledging while keeping its connection open makes A's transfer fail the same way.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer103_StallTimeout`

### REQ-file-transfer-104

`files.stall_timeout` MUST default to 2 minutes.

- **Acceptance**: Without configuration, reading `files.stall_timeout` gives 2 minutes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_config_test.go` `TestREQFileTransfer104_StallTimeoutDefault`

### REQ-file-transfer-105

A transfer MUST fail with `connection_lost` when it has not completed within its size divided by 64 KiB per second, plus `files.resume_window`, after its accept; the partial data MUST be deleted, and both agents MUST be told.

- **Acceptance**: With `files.resume_window` at 1 minute and `files.stall_timeout` at 10 minutes, a test sending adapter sends B a file of 6400 KiB at 8 KiB per second: no earlier than 160 seconds and within 170 seconds after the accept, B receives a failure notice with `connection_lost`. A test receiving adapter that takes A's file of 6400 KiB at 8 KiB per second, acknowledging as often as `REQ-file-transfer-110` permits, makes A's transfer fail within the same bounds.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer105_TotalBound`

### REQ-file-transfer-106

When, `files.resume_window` after the accept, no file-transfer connection has been established on which the receiving side accepted the receive token, the sending side MUST fail the transfer with `expired`, and both agents MUST be told.

- **Acceptance**: With `files.resume_window` at 1 minute, a test receiving adapter accepts A's offer of a file larger than 750 000 bytes and opens no file-transfer connection, and in a second case answers no connection's start: no earlier than 60 seconds and within 70 seconds after the accept, A receives a failure notice with `expired`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer106_ReceiverNoConnection`

### REQ-file-transfer-107

The sending side MUST close a file-transfer connection on which the receiving side has not answered the start within 30 seconds, and MUST treat it as a dropped connection.

- **Acceptance**: A test receiving adapter accepts A's offer and takes the start of each file-transfer connection without answering: A closes each connection no earlier than 30 seconds and within 35 seconds after starting it, then opens another.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer107_StartNotAnswered`

### REQ-file-transfer-108

On a file-transfer connection, the receiving side MUST end with `protocol_error` a transfer whose sending side sends a piece of content longer than 65 536 bytes, or shorter than 65 536 bytes without ending at the offered size.

- **Acceptance**: A test sending adapter sends B a 1 MiB file in pieces of one byte, and in a second case with an empty piece: B's transfer fails with `protocol_error` at the first such piece, and B's receiving directory holds no file of the transfer.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer108_BadPiece`

### REQ-file-transfer-109

The receiving side MUST check, before writing content, that it ends within the offered size, and MUST end with `size_mismatch`, writing none of it, a transfer whose content would extend past the offered size.

- **Acceptance**: A test sending adapter sends content with one byte more than the offered size, once inline and once on a file-transfer connection: for inline content the Brokers refuse the content message with `invalid_argument`, B's partial data never exceeds the offered size, B's receiving directory holds nothing of the transfer, and the audit log gains a `file_transfer_refused` record; on the connection the transfer fails with `size_mismatch`, with the same bounds on B's partial data and receiving directory.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer109_ContentPastSize`

### REQ-file-transfer-110

The sending side MUST end with `protocol_error` a transfer whose receiving side acknowledges more bytes than were sent or fewer than it acknowledged before, acknowledges on one file-transfer connection more often than once per 4 MiB sent on that connection plus once per 10 seconds it has been open plus twice, or asks to continue from an offset below the bytes it acknowledged or above the bytes sent or the offered size. A direct copy does not use these per-connection acknowledgements; its sending side MUST end with `protocol_error` a direct copy whose receiving side reports progress beyond the file's size or sends a message other than progress or outcome after acknowledging the handshake.

- **Acceptance**: A test receiving adapter, in separate cases, acknowledges bytes not yet sent, acknowledges fewer bytes than before, acknowledges every piece of a 32 MiB file sent at the default `files.bandwidth`, and answers a new connection's start with offset 0 after acknowledging 8 MiB: A's transfer fails with `protocol_error` in each case. In a direct copy, a test receiving side reports progress beyond the file's size in one case and sends a message other than progress or outcome after acknowledging the handshake in another: A's transfer fails with `protocol_error` in each case and no file-transfer connection is opened.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer110_BadAcks`; `pkg/peers/internal/transfer/direct_send_test.go` `TestDirectSenderProtocolErrorAfterAck`

### REQ-file-transfer-111

The sending side MUST fail with `connection_lost` a transfer that would start more than 16 file-transfer connections after its first, or that has sent more than twice its size plus 64 MiB. A direct copy between two adapters of one Broker opens no file-transfer connection and does not resume after its handshake; a direct-copy socket failure after the handshake ends the transfer with `connection_lost` without starting another attempt, and the transfer is bounded by the accepted transfer's total and progress lifetimes. A direct-transport socket failure while both adapters live resumes from the receiver's verified offset by opening new `Transfer` streams and a new handoff or splice attempt within the same connection, resume and byte limits; a transfer that falls back to the sealed local splice follows the same limits as a sealed local transfer.

- **Acceptance**: A test receiving adapter accepts a 32 MiB file and drops each connection after taking 1 MiB and acknowledging it: A's transfer fails with `connection_lost` instead of starting an 18th connection. A test receiving adapter accepts a 32 MiB file and drops each connection after taking 30 MiB without acknowledging any: A's transfer fails with `connection_lost` having sent at most 128 MiB. In a direct copy, a failed outcome or socket loss after acknowledged progress ends the sending transfer with the stated reason or `connection_lost`, opens no file-transfer connection, starts no resume attempt, and sends no result of its own. In a direct transport, closing the direct socket after 65 536 verified bytes resumes from that offset and delivers the file intact.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer111_ReceiveDrops`; `pkg/peers/internal/transfer/direct_send_test.go` `TestDirectSenderEndsOnOutcomeFailureAfterAck`; `pkg/peers/internal/transfer/direct_transport_test.go` `TestDirectTransportSocketDropResumes`; `test/e2e/file_direct_test.go` `TestREQFileTransfer036_SameBrokerDirectCopy`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`

### REQ-file-transfer-112

A Broker MUST have at most 256 open outgoing offers to one peer Broker, and an offer beyond that limit MUST be refused, its sending agent being told `busy`.

- **Acceptance**: Through the `peers_testenv` injection point that lifts B's Broker's limits on incoming offers, agents of A's Broker make 256 offers to agents of B's Broker that are not answered, then one more: it is refused by A's Broker, and its sending agent is told `busy`.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer112_OutgoingCapPerPeer`

### REQ-file-transfer-113

A Broker MUST have at most 256 open offers charged to one account, an offer being charged to the account of its sending agent when that agent is local to the Broker and otherwise to the account of its receiving agent, and an offer beyond that limit MUST be refused, its sending agent being told `busy`.

- **Acceptance**: On a system Broker, 32 agents of one account make 256 offers among themselves and to an agent of another account, none answered: that account's next offer is refused with `busy`, while an offer from a peer to an agent of the other account, and that other account's own offer, are made.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_limits_test.go` `TestREQFileTransfer113_SystemAccountCap`

### REQ-file-transfer-114

A Broker MUST limit the file transfer messages one of its agents sends to another of its agents as `REQ-agent-messaging-046` limits the messages from one peer to one session, the sending agent getting an explicit failure beyond the limit.

- **Acceptance**: An agent sends offers to another agent of the same Broker as fast as it can: beyond the limit its sends fail with an explicit failure, and offers to the same target from a third agent of the Broker are made.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_limits_test.go` `TestREQFileTransfer114_LocalMessageLimit`

### REQ-file-transfer-115

A Broker MUST apply `files.accept_from` itself, and MUST NOT give its entries to any adapter as part of the file policy.

- **Acceptance**: On a system Broker whose `files.accept_from` names one peer, a test adapter of an account without read permission on the configuration file requests the file policy: the answer holds no entry of `files.accept_from`, and an offer from another peer to that account's agent is declined with `sender_not_allowed`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_limits_test.go` `TestREQFileTransfer115_SystemBrokerAcceptFrom`

### REQ-file-transfer-116

On Linux, the receiving side MUST refuse a receiving directory on a tmpfs or ramfs file system as `REQ-file-transfer-048` refuses.

- **Acceptance**: With `files.receive_dir` set to a directory on a tmpfs mount, an arriving offer is declined with `write_refused`, and `accept_file` of an offer that arrived before the change fails with an error naming the file system.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/file_receive_test.go` `TestREQFileTransfer116_Tmpfs`

### REQ-file-transfer-117

When the other Broker does not open the file-transfer connection of an accepted transfer, a Broker that waits for it MUST stop waiting `link.dial_timeout` plus 10 seconds after the adapter's request and report the connection as unreachable to that adapter, which treats it as a dropped connection. A direct copy between two adapters of one Broker does not wait for a file-transfer connection or a Broker transport stream. A direct-transport handoff between two adapters of one Broker waits for both adapters for at most 10 seconds from the handoff message and then falls back to the sealed local splice; it does not wait for a file-transfer connection.

- **Acceptance**: A test peer Broker, the dialer of its pair with B's Broker and the side that opened the link's current connection, sends B an offer of a file larger than 750 000 bytes and, after B accepts it, never opens a file-transfer connection: B's adapter's request for the connection is answered as unreachable no earlier than `link.dial_timeout` plus 10 seconds and within `link.dial_timeout` plus 15 seconds after it was made, and B's adapter requests it again. A direct handoff whose adapter does not connect falls back to the sealed local splice after the bounded wait and the transfer completes.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer117_DialerNeverOpens`; `internal/broker/directtransfer_test.go` `TestDirectHandoffFallback`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransport`

### REQ-file-transfer-118

A Broker MUST close a file-transfer connection it forwards between two Brokers, direct or relayed, or a local splice between two agents of its own, over which nothing passed in either direction for 120 seconds, and the transfer MUST treat it as a dropped connection. A direct copy or direct transport between two adapters of one Broker opens no file-transfer connection and no Broker splice for its content, so the 120-second record-idle close does not apply to it; the Broker's `Transfer` streams remain only as the control channel until the offer ends, the adapters enforce `files.stall_timeout`, `files.resume_window` and their own idle and lifetime rules, and the Broker's offer progress and total deadlines bound the entry.

- **Acceptance**: With `files.stall_timeout` and `files.resume_window` at 10 minutes on both sides, a test sending adapter and a test receiving adapter exchange the start of a file-transfer connection and then send nothing, once over a direct path between two Brokers, once through a relay and once as a sealed local splice between two agents of one Broker: each Broker closes the connection or splice no earlier than 120 seconds and within 130 seconds after the last record passed. A direct copy opens no connection or splice for the Broker to close. A direct transport opens no connection or splice either; when its adapter stops making progress, the transfer ends through the adapter's resume window and the Broker's offer deadline and leaves no partial file.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer118_IdleClose`; `test/e2e/system/file_direct_transport_test.go` `TestREQFileTransfer036_SystemBrokerDirectTransportStall`; `internal/broker/directtransfer_test.go` `TestDirectHandoffExpiryEndsStreams`

### REQ-file-transfer-119

The receiving side MUST acknowledge the bytes it verified on a file-transfer connection at least once in every 10 seconds in which they rose, and once after the last byte.

- **Acceptance**: A test sending adapter sends B a 2 MiB file in pieces of 65 536 bytes, one every 8 seconds, recording when each acknowledgement arrives: no 11 seconds pass between a piece's arrival and the next acknowledgement, and the last acknowledgement covers 2 MiB.
- **Status**: Implemented
- **E2E test**: `test/e2e/file_hostile_test.go` `TestREQFileTransfer119_AckInterval`

### REQ-file-transfer-120

For every offer its Broker accepted, the sending side MUST report that the offer was made, once, before it reports that the offer was accepted or declined, also when the receiving side's answer arrives while the offer is still being sent; for an offer whose first send its Broker refused, the sending side MUST NOT report that the offer was made.

- **Acceptance**: With a receiving program that accepts each offer as soon as it is reported, and with one that handles no offers and so declines at once, in every pair of SDK languages the sender's events for the offer begin with `offer_sent`, followed by `accepted` or by `declined`; a sending session receives the notice that its offer was made before the notice that it was declined; an offer refused `busy` at its first send is reported declined with `busy` and never as made.
- **Status**: Implemented
- **E2E test**: `test/conformance/files_test.go` `TestConformanceFiles` (scenarios `accept-at-once` and `no-handler`); `test/e2e/file_receive_test.go` `TestREQFileTransfer053_NoticeFromName`, `TestREQFileTransfer075_GoProgramNoHandler`; `pkg/peers/internal/transfer/messages_test.go` `TestDeclineDuringOfferSendReportsOfferSentFirst`, `TestReplyDuringOfferSendOutlivesRefusal`, `TestAcceptDuringOfferSendAccepted`, `TestSendFileBusyDeclined`, `TestSendFileDefiniteRefusalExpired`; SDK engine tests that busy and definite refusals of an offer's first send report no `offer_sent`: Python `sdk/python/tests/_transfer/test__engine.py` `test_a_busy_offer_is_declined` and `test_a_definitely_refused_offer_expires_without_offer_sent`, TypeScript `sdk/typescript/test/transfer/engine.test.ts` "ends an offer as declined with busy when the Broker answers busy" and "ends an offer as expired without offer_sent when the Broker definitely refuses it"

### REQ-file-transfer-121

When the pair's acceptor opened the link's current connection, a file transfer in either direction MUST complete over that connection's path.

- **Acceptance**: B is A's dialer; A does not listen and is registered at relay R; B listens. Set on B `link.reconnect_grace` to 20 seconds and `link.redial_for` to 1 minute. Stop A's Broker until B shows A as `stopped` (`REQ-broker-pairing-081`), then start A, whose startup dial establishes the link to B's direct address. A 5 MiB file from an agent on A to an agent on B and one from B to A each arrive intact, the run logs give the path as direct, and no connection of B for either transfer reaches R.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_opener_paths_test.go` `TestREQFileTransfer121`

## Data Requirements

An offer, a receive token and the state of a transfer are kept in the memory of the two adapters, and an offer's sending and receiving agents and state in the memory of the Brokers on its path, until the transfer ends, and the ids of ended offers for 1 hour after they ended (`REQ-file-transfer-028`, `REQ-file-transfer-101`); none is written to disk, and a receive token, a direct-copy token or a direct-transport handoff token is neither stored on disk nor logged by a Broker; a handoff token is kept in memory only until its handoff completes or ends. A Broker and a relay keep no file content and forward no record of a direct transport. Partial data lives only in the receiving directory, under a name beginning with `.`, until it is published or deleted. The audit log keeps the security events of `REQ-file-transfer-064`, and the run log one line per transfer without paths or content (`REQ-file-transfer-069`). The source information an offer gives, paths and owner name included, reaches the receiving agent and its session.

## External Interface Requirements

Agent2Agent Protocol ([REF-a2a](../../references.md)): the file transfer messages on the link are A2A 1.0.0 Messages (`REQ-file-transfer-003`). SDKs: the piece size, the acknowledgement frequency and the bounds on reconnections and bytes resent (`REQ-file-transfer-108`, `REQ-file-transfer-110`, `REQ-file-transfer-111`, `REQ-file-transfer-119`) are the contract between the sending and receiving sides of SDKs in different languages for sealed file-transfer connections; direct copy has its own contract in `REQ-file-transfer-036`, `REQ-file-transfer-110` and `REQ-file-transfer-111`, a direct transport keeps the sealed record contract over the Broker's socketpair under `REQ-file-transfer-036`, and the conformance suite runs the sealed-path, direct-copy, direct-transport and handoff-fallback scenarios against each other (`REQ-file-transfer-076`). Relay: a file-transfer connection through a relay declares its connection type in the dial, and the relay applies the per-connection bandwidth of that type (`REQ-relay-133`, `REQ-relay-134`, `REQ-relay-135`).

## Assumptions and Dependencies

- The source information of an offer other than the size and the SHA-256 digest is what the sending side reports and is not verified; the receiving side checks only its form (`REQ-file-transfer-099`).
- Inline content travels inside the link's encryption as a message body does, so the two Brokers on its path can read it; content on a file-transfer connection is unreadable to them (`REQ-file-transfer-038`).
- A received file is not excluded from version control; the receiving agent renames, re-modes or moves it with its own tools, under its agent program's own permission settings.
- The Broker's total of open offers (`REQ-file-transfer-092`) refuses every sender once reached; reaching it takes at least 16 accounts or peers at their own limit of 256 (`REQ-file-transfer-091`, `REQ-file-transfer-112`, `REQ-file-transfer-113`).
- The checks of `REQ-file-transfer-048` cover the receiving directory's last component only: a directory above it that another account can write lets that account replace the receiving directory, and voids those checks.
- A transfer lasts at most its size divided by 64 KiB per second plus `files.resume_window` (`REQ-file-transfer-105`). A transfer forwarded between two Brokers whose `files.bandwidth` or relayed path is slower than 64 KiB/s can fail from this bound when the difference exceeds `files.resume_window`; a transfer between two agents of one Broker is not limited by `files.bandwidth` (`REQ-file-transfer-063`), so a `files.bandwidth` below 64 KiB/s does not by itself cause that failure, though the same total bound applies to its sealed path, direct copy and direct transport.
- A relayed file-transfer connection is charged to its relay user's bandwidth, usage and traffic quota and counts against its limit on relayed connections (`REQ-relay-066`, `REQ-relay-024`): two concurrent relayed transfers at the default per-connection limit fill a relay user's default bandwidth, which the link then shares.
