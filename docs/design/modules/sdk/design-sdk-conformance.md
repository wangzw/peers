# sdk-conformance

The conformance suite is the Go test package at `test/conformance`, built with the `conformance` tag, that runs one set of scenarios against a running Broker with the SDK of every language ([ADR-sdk-conformance-suite](../../../adr/adr-sdk-conformance-suite.md)). Each language has a driver under `test/conformance/drivers/`: a per-language program built on that language's SDK, as a program outside this repository would use it, that speaks the suite's line protocol and which the suite starts and talks to over its standard input and output. The suite owns the scenarios, the line protocol, the drivers, the shared test vectors and the container the Broker and the drivers run in; it owns none of the SDK contract, which [sdk](design-sdk.md) and [localclient](../design-localclient.md) state, and none of the Broker's rules. The mental model is an examiner and its candidates: the scenario asks the same questions of each driver, and each answer must be the one the contract gives.

Reading guide: Core Concepts, External Interface Contract and the Worked Example give the model; the scenario table and the division with unit tests are reference.

## Core Concepts

A scenario is written once, in Go, as a sequence of commands to one or more drivers and expectations on what they answer, on what the Broker shows and on the files the drivers leave. The suite runs it once per language, starting that language's driver wherever the scenario starts a program, and once with drivers of different languages where the scenario is about two programs talking. An expectation is stated against the contract, not against another language's answer, so a scenario that fails names the language whose answer is wrong.

The Broker is a real one. In the container mode, used on Linux, the suite starts a container with the Broker built as released, running as the image's ordinary account at the paths a host uses, and the drivers find it by the SDK's own selection; scenarios about selection, other accounts and the system Broker run only here. In the host mode, used where no container runtime exists, which is macOS, the suite starts a Broker built with `peers_testenv` whose runtime directory is moved under a test directory, and gives each driver the socket path explicitly, exercising the SDK's socket path option. Every scenario that does not depend on the selection runs in both modes.

## Responsibilities

- Run every scenario with the Go, Python and TypeScript drivers, the TypeScript drivers on every Node.js release line the run has, and report each failure under the scenario, the language and, for TypeScript, the Node.js line (`REQ-sdk-020`).
- Install each SDK the way a program does, from the wheel and the npm tarball built from the working tree, without network, and run each driver with no `peers` command on its search path and no Go toolchain (`REQ-sdk-019`).
- In the container mode, start a release build of the Broker as the image's ordinary account and let the SDK select it, so that no test hook takes part in the selection; the account the suite itself runs under, root included, changes nothing inside the container.
- In the host mode, skip every scenario with a stated reason when the suite runs as root, because `peers-broker run` run as root is the system Broker (`REQ-broker-config-118`).
- Compare the texts the SDK produces byte for byte, up to the language's rendering of a cause, and the Broker's texts as the Broker gives them.
- Check every SDK's name and stable identifier rules against the shared vectors in `test/conformance/testdata/`.
- Use root only inside the container, only to run the system Broker of the selection scenarios, naming `REQ-broker-config-118`.
- Run the file-transfer scenarios between every ordered pair of languages on one Broker: an inline transfer, a direct-copy channel transfer between same-uid adapters, a direct-transport channel transfer whose same-uid direct-copy block the Broker strips, a channel transfer whose direct-transport handoff fails before content and falls back to the sealed splice, a declined offer, a cancelled transfer, whose other side gets a `cancelled` file event, an offer that waits for the receiving program's `accept_file` and is never accepted without it, and an offer to a program that handles no files, declined `not_supported`. In the direct-transport and handoff-fallback scenarios the test build of the Broker marks every forwarded record and can dump the first records and a bounded prefix of the direct socket's bytes; the direct scenario fails when the Broker forwarded a record or the direct socket dump holds the file's plaintext content marker, and the fallback scenario fails unless the Broker forwarded a record whose dump holds no plaintext marker. Run a channel transfer and a transfer resumed after a drop over a cross-Broker or explicitly forced-sealed path as well, so cross-language sealed `TransferRecord` interoperation and resume stay covered when the one-Broker same-uid channel path uses direct copy or direct transport.
- Run the file-transfer scenarios whose sender must misbehave with the Go driver's `raw_transfer` against each receiving language: a resumed transfer, content whose size or SHA-256 differs from its offer, a `Data` record reaching one byte past the offered size, a short `Data` record that is not the last, a record that fails authentication, a `Data` body whose offset is past the verified offset and whose bytes are longer than the record rules allow, a sealed body that authenticates but is not one `SealedBody` with one body set, a sender that stops after `Ready` until `files.stall_timeout` ends the transfer on both sides, and a receiving directory replaced by a symbolic link between the accept and the publication. Each scenario is checked by the notices, the outcomes, the received file's bytes, name and mode, and the Broker's audit records ([sdk-transfer](design-sdk-transfer.md), `REQ-file-transfer-075`, `REQ-file-transfer-076`).

### Non-Responsibilities

- Does not test behaviour that a black-box program cannot observe or a real Broker cannot produce. Each SDK's unit tests, against a fake Local server in that SDK's language, cover:
  - `RegisterAgent` answered as unimplemented;
  - a registration refused with `invalid_argument` or `permission_denied`, the agent staying refused, and a rename registering it again;
  - the re-registration backoff sequence and its reset only at `registration_complete`;
  - the restoring round's deferral of `quota_exceeded` refusals and its jittered wait bounds, the 10-second bound on each of its joins, the retry without the public declaration, and the `BrokerError` given to the dropped-topic callback;
  - the cancellation of the registered callback's task or signal when its completion ends, and successive calls not overlapping;
  - the delivery report details of [sdk](design-sdk.md) "Texts the SDK Produces", which only the Broker's debug log shows;
  - the account check on a reconnection, with an expected uid the test sets;
  - the peer credentials read on macOS, where the host mode reaches only a socket the check accepts: the uid read equal to the effective uid exactly, the `xucred` version, and the refusal path with an expected uid the test sets;
  - the TypeScript gate on Node.js 24 handing the session a response its server writes in one write, a success and a trailers-only error;
  - both forms of a version mismatch from `Hello`, the 3-second `Hello` bound, and the wait for the connection to close before connecting again;
  - the 1-second probe bound, the system socket's retry waits and, on macOS, the 5-second `getconf` bound and its caching;
  - on macOS, the text given when no Broker of the account runs (`REQ-sdk-002`);
  - every connection being a Unix socket from the SDK's one connection factory or transport factory;
  - the serialization of store calls and their completion after the caller's cancellation;
  - the choice by account lock when both user candidates answer;
  - the file-transfer rules only a faulty Broker or a modified receiving side can exercise: the engine's own offer check, the sender's checks of `Ready.offset`, `Ack` and `Done`, its resume and byte caps and its `Ready` deadline, the sender ignoring a received `security_warning`, and a block that changes after hashing.
- Does not replace `test/e2e/sdk_test.go`, which runs the Go SDK beside a Claude Code session's agent across hosts; that test starts the same Go driver and line protocol, built with `peers_testenv` so that it selects the Broker of the test's node.
- Does not test the Broker's own rules beyond what a scenario needs to observe the SDK.

## External Interface Contract

### Running the Suite

`make test-conformance` runs `go test -tags conformance ./test/conformance/`. The mode is the container mode where Docker is available and the host mode otherwise; `CONFORMANCE_MODE=host` forces the host mode. `CONFORMANCE_LANGUAGES`, a comma-separated subset of `go,python,typescript`, limits the languages; by default all run. The Python driver installs the SDK from a wheel built from the working tree. In the host mode that build needs Python 3.11 or later as `python3` on the search path, and it reaches the Python Package Index to fetch the SDK's locked dependencies. `CONFORMANCE_PYTHON_WHEEL` names an absolute path to a `peers_sdk-*.whl`: when it is set, the Python entry installs that file, with its dependencies from the same pinned set as a source build, instead of building one; a relative path, a missing file or a file whose name is not a `peers_sdk-*.whl` fails the run before any scenario. The tests a requirement cites are top-level functions, each running its scenarios as subtests named `<scenario>/<language>`; a TypeScript scenario runs once on each Node.js release line the run has, as `<scenario>/typescript/node<major>`, and a pair scenario in which one side is TypeScript, named `<scenario>/<sender>-<receiver>`, runs once on a line both sides share, as `<scenario>/<sender>-<receiver>/node<major>`, while a pair of Go and Python sides keeps `<scenario>/<sender>-<receiver>`:

| Test | Scenarios | Requirements | Mode |
|---|---|---|---|
| `TestConformanceLocalChecks` | the name and stable identifier vectors; an empty topic name to the three topic calls and to the topic send; operations before registration; two runs with the same stable identifier string get the same unique address, and a different string a different one; `raw_transfer` refused by the drivers other than Go | `REQ-sdk-003`, `REQ-sdk-008` | both |
| `TestConformanceSelection` | no Broker gives the no-Broker text, and a Broker started later is used without program action; the preferred runtime directory occupied by another account; a user socket answered by another account; the system Broker used when no user Broker runs; a system socket this account may not connect to | `REQ-sdk-002`, `REQ-broker-config-026`, `REQ-broker-config-027`, `REQ-broker-config-038` | container |
| `TestConformanceReconnect` | a Broker restart re-registers the same unique address and restores the topics | `REQ-sdk-009` | both |
| `TestConformanceReconnect` | after the user Broker stops, a running system Broker is not used | `REQ-broker-config-037` | container |
| `TestConformanceMessaging` | send results; the three handler outcomes, a late handler and a raising handler as the sender's results; topic send; listings; the sender field in the state and the listing, equal to the `from` of a message the agent sends and another receives, before and after a rename; status and rename; close removes the agent | `REQ-sdk-004` to `REQ-sdk-007`, `REQ-sdk-010`, `REQ-sdk-011`, `REQ-sdk-021` | both |
| `TestConformanceQuota` | beyond `broker.max_agents_per_account` the agent stays connecting with `quota_exceeded` and registers once another agent of the account closes | `REQ-agent-messaging-091` | both |
| `TestConformanceManyAgents` | 65 agents in one driver all register | `REQ-sdk-020` | both |
| `TestConformanceDegraded` | a Broker running with diagnostics only leaves the agent waiting with `broker_degraded`, and the agent registers after it recovers | `REQ-sdk-020` | both |
| `TestConformanceVersionMismatch` | a Broker speaking another local protocol version leaves the agent connecting with `version_mismatch`, `wait_registered` returns it, and the driver keeps running | `REQ-sdk-012` | both |
| `TestConformanceStore` | no store writes no file; a file store restores topics after a driver restart and holds one record per send and per accepted message; a failing store changes no result | `REQ-sdk-013`, `REQ-sdk-014` | both |
| `TestConformanceInterop` | drivers of every language the run includes, on one Broker, exchange messages pairwise, and each receiver's `from` equals the sender driver's sender field | `REQ-sdk-001`, `REQ-sdk-015`, `REQ-sdk-016`, `REQ-sdk-019`, `REQ-sdk-021` | both |
| `TestConformanceFiles` | the file-transfer scenarios between every ordered pair of languages (`inline`, direct-copy `channel`, direct-transport `channel-direct`, `channel-handoff-fallback` with Broker-forwarded-record and sealed-bytes evidence, `decline`, `cancel`, `offer-waits`, `accept-at-once`, `no-handler`), a sealed `channel` transfer and a sealed `channel` resume after a drop over a cross-Broker or explicitly forced-sealed path, and the Go driver's `raw_transfer` plans against each receiving language (`honest`, `resume-after-drop`, `wrong-size`, `wrong-hash`, `excess`, `short-data`, `bad-tag`, `stall`, `pause-before-end`, `bad-offset-and-length`, `unparseable-body`) | `REQ-file-transfer-075`, `REQ-file-transfer-076`, `REQ-file-transfer-120` | both |

The system-Broker scenario of `TestConformanceReconnect` runs only in the container mode: the host mode runs a test build as this account's Broker, so there is no system Broker to select.

### The Line Protocol

A driver is started as `<driver> [--socket <path>]`; with `--socket` it passes the path to its SDK's socket path option, without it the SDK selects the Broker. It reads one JSON object per line from standard input and writes one JSON object per line to standard output; standard error is free text for the test log. It runs until standard input ends or it receives `exit`, then closes its client and exits 0; it exits 2 after writing a `fatal` event for a line it cannot parse.

Every command has `cmd` and `id`; an agent command also has `agent`, a key the driver uses for the agent, `a` when absent. Every command is answered by exactly one `result` event with the same `id`, written after the SDK call returned.

| `cmd` | Fields | Result fields |
|---|---|---|
| `register` | `name`, `stable_id`, `status`, `topics`, `handler`, `handler_ms`, `store`, `store_path` | none |
| `wait_registered` | `timeout_ms` | none |
| `state` | none | the state fields of the `state` event |
| `send` | `to`, `text`, `timeout_ms` | none |
| `send_topic` | `topic`, `text`, `timeout_ms` | `results`: `[{to, ok, sentinel, error}]` |
| `join` | `topic`, `public`, `description`, `timeout_ms` | `joined` |
| `join_if` | `topic`, `public`, `description`, `cond` | `done` |
| `leave` | `topic` | `joined` |
| `leave_joined` | `topics` | `joined` |
| `list_agents` | `topic`, `broker`, `filter_name` | `self`, `self_unique`, `self_sender`, `agents`: `[{address, unique_address, previous_name, account, shared_topics, status}]` |
| `list_topics` | none | `joined`, `public`: `[{name, description, publisher_fingerprint, publisher_alias, declarers}]` |
| `set_status` | `status` | none |
| `rename` | `name` | none |
| `close` | none | none |
| `client_close` | none | none |
| `check_name` | `name` | none |
| `send_file` | `to`, `path`, `note`, `timeout_ms` | `offer_id`, `delivery`, `size`, `state` |
| `accept_file` | `offer_id`, `timeout_ms` | `directory` |
| `decline_file` | `offer_id`, `note`, `timeout_ms` | none |
| `cancel_transfer` | `offer_id`, `timeout_ms` | none |
| `transfers` | none | `incoming`, `outgoing`: `[{offer_id, peer, name, sha256, size, bytes, state, reason, local_path, security_warning}]` |
| `raw_transfer` | `offer_id`, `peer`, `path`, `plan`, `drop_after`, `pause_ms`; accepted by the Go driver only | `bytes`, `ready_offsets` (the offset of every `Ready` the receiver sent, one per connection, in order), `result` (the receiver's `FileResult` as `{state, reason, security_warning}`, or `null` when none arrived before the plan ended) |
| `exit` | none | none |

`register` also takes `file_handler`, `none` for a program that handles no file, so that every offer is declined `not_supported`, `record`, which writes a `file` event for each file event and leaves the decision to the scenario's `accept_file` and `decline_file`, or `accept`, which writes a `file` event for each file event and accepts each offer as soon as its `offered` event is reported. `raw_transfer` makes the Go driver open a `Transfer` stream through `Agent.Local()` and speak the transfer protocol of [sdk-transfer](design-sdk-transfer.md) itself as the sending side of an accepted offer, following `plan`: `honest`, `drop` (close the stream after `drop_after` bytes and reopen it), `wrong_size`, `wrong_hash`, `excess` (one byte of `Data` past `size`), `short_data` (a `Data` record of fewer than 65 536 bytes that does not end at `size`), `stall` (send nothing after `Ready`), `bad_tag` (a `Data` record whose authentication tag is altered), `pause_before_end` (wait `pause_ms` before `End`, while the scenario replaces the receiving directory), `bad_offset_and_length` (the first `Data` after `Ready` has an offset one past the verified offset and 65 537 bytes) and `unparseable_body` (one record sealed from bytes that are not one `SealedBody` with one body set); waiting for an Ack or a Ready that does not come within the plan's bound is an error answer, never a silent return; the receiving side is the SDK under test.

`handler` is one of `accept`, `refuse` (returns not accepted), `uncertain`, `late` (returns accepted only after its time limit has ended), `raise` (raises, throws or panics) and `slow` (waits `handler_ms`, then accepts). `store` is empty for none, `file` for the file store at `store_path`, or `failing` for a store whose `load_topics` returns the topics in `store_path` and whose other calls fail. A missing `timeout_ms` gives the call no deadline.

Events, written as they happen:

| `event` | Fields |
|---|---|
| `result` | `id`, `ok`, `sentinel`, `error`, and the result fields of the command |
| `state` | `agent`, `phase`, `sentinel`, `error`, `unavailable_phase`, `agent_id`, `address`, `unique_address`, `sender_field`, `auto_join` |
| `registered` | `agent`, `first`, `auto_join` |
| `membership` | `agent`, `topics` |
| `dropped` | `agent`, `topic`, `sentinel`, `error` |
| `message` | `agent`, `message_id`, `from`, `text`, `handler`; written when the handler is called |
| `file` | `agent`, `kind`, the transfer's fields as `transfers` gives them, and `notice`; written when the file handler is called |
| `fatal` | `error` |

`sentinel` names the error the SDK returned: the error code's name (`not_found`, `delivery_unknown`, `version_mismatch` and so on) for an error of a code; `invalid_name` for a name refusal; `broker_unavailable` for an unavailable Broker, with `unavailable_phase` one of `no_broker`, `unavailable`, `rejected` and `version_mismatch`; `timeout` for a call whose time ended before its request was written; empty for no error and for any other error. `error` is the error's text as the SDK renders it. `phase` and `status` are the lowercase names of the contract, as the TypeScript values spell them.

## Dependencies

The suite depends on the Go SDK's public packages, through the Go driver; on `test/realagent/driver` to build images and run containers; on `cmd/peers`, built as released for the container mode and with `peers_testenv` for the host mode and the version-mismatch scenario; on the sources under `sdk/python` and `sdk/typescript`, which it builds into the packages a program installs; and on Docker in the container mode. The suite and `test/e2e/sdk_test.go` share the Go form of the protocol in `test/conformance/lineproto`, which the Go driver does not use. It is a test package under `test/`: no product package references it, and it references no package under `internal/` except `internal/testkit/transfertest`, the transfer-record and sealing test support the Go driver's `raw_transfer` uses.

## Core Data Structures

The file store a driver keeps at `store_path` is one JSON document, rewritten whole after every store call, so a scenario reads it the same way for every language:

```json
{
  "topics": [{"name": "t1", "public": false, "description": ""}],
  "records": [
    {"dir": "outgoing", "at": "2026-12-12T08:00:00Z", "id": "", "peer": "worker@hostB",
     "text": "hello", "result": "sent", "error": ""}
  ]
}
```

The vectors are `test/conformance/testdata/names.json`, a list of `{name, error}` where `error` is the full refusal text or empty for a compliant name, `test/conformance/testdata/stable_ids.json`, a list of `{stable_id, ok}`, and `test/conformance/testdata/notice-quoting.json`, a list of `{name, input_hex, max, output_hex}` where the two hex strings are the input bytes and the bytes `envelope.QuoteUntrustedMax` must return for them at `max`. Strings that hold control or format characters are written with JSON escapes. `TestConformanceVectors` checks the notice cases through `envelope.QuoteUntrustedMax`, and the Go driver checks the name and stable identifier vectors through `envelope.CheckName` and `Client.Register`, so the vectors and the Go rule cannot disagree.

`test/conformance/testdata/file-transfer-sealing.json` holds the known-answer vectors of a file-transfer connection's sealing, and every SDK's engine tests against the same file. Each entry is an object with `name`, `kind` (`seal` or `open`), `offer_id`, `start_nonce_hex` and `ready_nonce_hex` (the 16-byte nonces the two sides' `Start` and `Ready` records carry, shared by the entry's direction), `own_private_hex` (the sealing side's 32-byte X25519 private key), `other_public_hex` (the other side's 32-byte public key), `sender` (the direction: true when the key is derived as sender to receiver and the ciphertext is the sender's, false when it is receiver to sender; for an `open` entry it names the direction whose key must open `sealed_hex`), `counter` (the body's position in that direction, the AEAD nonce), `sealed_hex` (the ChaCha20-Poly1305 ciphertext and tag), and `ok` (`true` for a `seal` entry, and for an `open` entry whether the ciphertext must open). A `seal` entry also carries `body_hex` (the serialized `SealedBody`), `key_hex` (the 32-byte HKDF output for the direction), `record_hex` (the serialized `TransferRecord{sealed}` carrying `sealed_hex`), and `record_bytes` (the length of that record). An `open` entry with `ok` false covers tampered ciphertext, a wrong counter, a wrong direction and a wrong offer id. The Go engine's `TestSealingVectors` checks every entry and `TestSealingVectorFileMatchesImplementation` requires the committed file to be byte for byte what the Go implementation derives, so a deleted or edited entry fails; the Python and TypeScript SDKs read the same file.

## Core Algorithms and Flows

### Worked Example

`TestConformanceMessaging/handler-outcomes/python` in the container mode.

| Step | Action | What the suite observes |
|---|---|---|
| 1 | Build the container image once for the run and start a fresh container for the scenario; build `peers` for Linux on the host and copy it and the language's program directory into the container; the Python program directory was built once for the run in a build container from the image, from the sources of `sdk/python`, with the wheel installed from the image's wheelhouse | the wheel and its dependencies install with no network |
| 2 | Start `peers-broker run` as `conformance` with an empty home | `/tmp/peers-<uid>/broker.sock` appears, `<uid>` being that account's |
| 3 | Start three Python drivers and register `acc` with handler `accept`, `ref` with `refuse`, `late` with `late`; start a Go driver as the sender | each writes `state` with phase `registered` |
| 4 | The sender sends `hi` to each of the three | the `message` events arrive at the three drivers |
| 5 | The sender's results | `acc`: ok; `ref`: sentinel `inbox_unwritable`; `late`: sentinel `delivery_unknown` |
| 6 | `exit` every driver; stop the Broker; remove the scenario's container | every driver exits 0 |

The same steps run with the TypeScript drivers on each Node.js line of the image and with the Go drivers as `handler-outcomes/typescript/node22`, `handler-outcomes/typescript/node24` and `handler-outcomes/go`.

### Running a Scenario in the Container Mode

The suite builds one image per run from `test/conformance/conformance.Dockerfile` and a build context holding the SDKs' lock files: a base image pinned by digest, Python at the Python SDK's minimum version, Node.js 22 (the TypeScript SDK's minimum release line) with its headers and Node.js 24 (the newest release line the TypeScript SDK supports), a C compiler for the addon, a wheelhouse of every Python package the Python lock file names, downloaded from it (the image installs no Python development dependency; the build container's venv installs the dependencies it needs from the wheelhouse), and an npm cache filled from the npm lock file, the ordinary account `conformance` and a second ordinary account `other`, and `/run/user` writable by every account with the sticky bit so that a scenario can create the fallback runtime base as `conformance`. Each scenario, language and runtime line gets its own fresh container from that image, started with no network, without `NET_RAW`, with no host directory mounted, labelled with the run, as the account `conformance`, its main process a `sleep` for the seconds left until the test binary's deadline plus a minute, so a container whose run was killed ends and removes itself; the suite removes each container it started by its recorded id when the scenario ends. Before a language's first scenario its build step produces a program directory on the host. The Python entry builds it in a build container started from the image with no network: it copies the sources of `sdk/python` in, builds the wheel offline from the image's wheelhouse, creates a virtual environment at the program directory's fixed path, installs the wheel and its dependencies into it with `pip install --no-index --find-links`, copies `driver.py` in, and copies the directory out, so the environment's absolute paths hold in every scenario container. The TypeScript entry runs `npm ci --offline --ignore-scripts` from the image's cache, builds the addon once with `npm run build:addon` and `npm_config_nodedir` naming the Node.js 22 directory (at Node-API version 8 the same binary loads on both lines), runs `npm pack` for the tarball, writes a program directory whose `package.json` the suite writes, prefills its `node_modules` with the build copy's so npm resolves the tarball's dependency versions offline, installs the tarball into it with `npm install --offline`, which prunes the prefilled development dependencies, and compiles the driver there with the copy's `tsc`. After a language's program directory is built, either mode scans it for Go's build-info magic and fails that language's build if any file carries it (`REQ-sdk-019`). The suite copies `peers`, built on the host for Linux, and each language's program directory into each scenario's container with `docker cp`. Each driver runs through `docker exec -i` as `conformance`, with a search path that holds the language runtime, for a TypeScript driver the `node` of one Node.js line, and neither `peers` nor `go`; the no-store scenario gives its driver a dedicated empty home and working directory, while the other drivers use the account's home and a shared working directory. The suite reads the files a scenario checks, store files included, through `docker exec`. Another account's actions run through `docker exec -u other`; the system Broker runs through `docker exec -u root`, the only root use, marked with `REQ-broker-config-118`. The version-mismatch scenario alone runs a Broker built with `peers_testenv` and `PEERS_TEST_LOCAL_PROTOCOL_VERSION` set to another version.

### Running a Scenario in the Host Mode

The suite builds `peers` with `peers_testenv`, starts `peers-broker run` with `PEERS_TEST_RUNTIME_ROOT` and `PEERS_TEST_HOME` under the test's directories, the runtime root in the short directory a Unix socket path needs, and starts each driver with `--socket` naming that Broker's socket. The drivers are installed into program directories under the test's temporary directory from the same wheel and tarball, and run each with its own empty home and working directory and the same search path as in the container mode; the TypeScript drivers run on the host's Node.js, its only line in the run; the TypeScript entry runs the same `npm ci --offline --ignore-scripts`, `npm pack` and `npm install --offline` steps offline from the npm cache `make sdk-deps` filled and builds the addon with `npm run build:addon` and `npm_config_nodedir` naming the host Node.js's own headers. Each program directory is scanned for Go's build-info magic as in the container mode (`REQ-sdk-019`). The Python entry needs Python 3.11 or later as `python3` on the search path; it fills a wheelhouse under the test's temporary directory from the SDK's lock file, the host mode's one use of the network, builds the wheel there, and creates the program directory with `--no-index`. Run as root, the host mode skips every scenario and says why: `peers-broker run` as root is the system Broker (`REQ-broker-config-118`), whose paths and rules the host-mode scenarios do not assume.

## Error and Failure Semantics

A driver that writes no `result` for a command within the command's timeout plus 10 seconds, or 30 seconds when the command has none, fails the scenario with the commands and events of that driver in the test log. A driver that exits before `exit`, writes `fatal` or writes a line that is not one JSON object fails the scenario the same way. A failure to build an SDK artifact or the image fails every scenario of that language with the build's output, and the other languages still run.

## Concurrency and Transaction Boundaries

Each scenario on each runtime line runs in its own fresh container and starts and stops the Brokers it needs itself. The scenarios of one top-level test run as parallel subtests under `go test -parallel`, which defaults to GOMAXPROCS, and the languages run in parallel the same way. A scenario that needs several drivers starts them before its first command and ends them all before it returns, so no driver outlives its scenario.

## Extension Points

A further language joins with a driver under `test/conformance/drivers/<language>` speaking the line protocol, a build step that produces its package as a program would install it, its runtime and development dependencies in the image, and its name in `CONFORMANCE_LANGUAGES`; every existing scenario then runs for it. A language may name several release lines of its runtime, as TypeScript names Node.js 22 and 24, and every scenario then runs once on each line, as a subtest of its own.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Line protocol and the Go driver | Implemented | `test/conformance/lineproto` `Command`, `test/conformance/drivers/go` `main` |
| Python driver | Implemented | `test/conformance/drivers/python/driver.py` `main` |
| TypeScript driver | Implemented | `test/conformance/drivers/typescript/driver.ts` `main` |
| Container mode and image | Implemented | `test/conformance/container_test.go` `startContainer` and `test/conformance/conformance.Dockerfile` |
| Host mode | Implemented | `test/conformance/host_test.go` `startHostBroker` |
| Scenarios and vectors | Implemented | `test/conformance/suite_test.go` `forEachLanguage` and `test/conformance/vectors_test.go` `TestConformanceVectors` |
| File-transfer commands, direct-copy, direct-transport, handoff-fallback and forced-sealed channel scenarios, the Go driver's raw transfer and the file-transfer scenarios | Implemented | `test/conformance/files_test.go` `TestConformanceFiles`, `test/conformance/drivers/go/main.go` `rawTransfer`, `internal/testkit/transfertest` `Session`, `Stream` |
