# Topic

## Problem Statement

After pairing, the two hosts may each have several sessions doing unrelated work. An agent needs a scope that limits who can see it and who can send it messages, and agents working in the same project should be in the same scope without extra action.

## Scope

This document covers joining and leaving a [topic](../../glossary.md), the visibility rules, a topic being public or not, how the default topic is determined for agents whose [adapter](../../glossary.md) has a working directory, and how the topics of a [session-bound agent](../../glossary.md), a Claude Code session's or an SDK program's, are kept after its process leaves its session and follow it to another process or session id.

### Out of Scope

- topic administrators, invitations and approvals. Knowing the name is enough to join.
- Broadcasting a message to an entire topic by a Broker; the SDK's topic send is one point-to-point send per member ([SDK](prd-sdk.md)).
- Visibility distinguished by peer. An agent in a topic is visible to every connected peer that has a member in that topic.

## Actors

| Actor | Authority |
|---|---|
| agent | Joins and leaves topics, declares a topic public, lists the topics it is in and the known public topics. |
| User | Declares the project's topics in the project configuration file, and turns auto-join off in the Broker configuration or the project configuration file. |

## Functional Requirements

### REQ-topics-001

An agent MUST be able to join a topic by name.

- **Acceptance**: After an agent joins under the name `release`, listing the topics it is in contains `release`.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-001 join`

### REQ-topics-002

Joining a topic MUST NOT require approval from any other agent or the user, and joining a topic no one has joined before MUST likewise succeed.

- **Acceptance**: Joining under a name no one has used before succeeds; another agent joining under the same name also succeeds, and the two see each other.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-002 join new name without approval`

### REQ-topics-003

An agent MUST be able to leave a topic it has joined.

- **Acceptance**: After leaving, listing the topics it is in does not contain that topic; in the list of an agent that shares only this topic with it, it no longer appears.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-003 leave`

### REQ-topics-004

An agent MUST be able to belong to several topics at once.

- **Acceptance**: An agent joins `t1` and then `t2`; listing the topics it is in contains both `t1` and `t2`.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-004 many topics`

### REQ-topics-005

An agent sees another agent if and only if they share at least one topic and either they are on the same Broker or the viewer's Broker holds the other agent's Broker as connected or reconnecting (`REQ-broker-pairing-062`). Each Broker decides from its own record. While a peer is reconnecting, its agents' membership is the latest one this Broker received from it, and this Broker's own agents' joining and leaving applies at once.

- **Acceptance**: Two agents in the same topic each appear in the other's list; once one leaves that topic and they share no other topic, they disappear from each other's lists. With `link.reconnect_grace` set to 30 seconds, cut the path between their Brokers: while each holds the other as reconnecting each agent still appears in the other's list, and once each holds the other as unreachable neither does. While the path is cut and the peer is reconnecting, the agent on A leaves the topic: the agent on B disappears at once from the list of the agent on A. Cut the path again and restart B's Broker: while A holds B as reconnecting, A's agent lists B's agent, and B's agent, once registered again, does not list A's agent while B holds A as unreachable.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-topics-005 iff shared and connected or reconnecting`

### REQ-topics-006

An agent that belongs to no topic MUST NOT appear in any other agent's list.

- **Acceptance**: An agent that is registered but has joined no topic does not appear in the list of any agent, local or remote.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-006 no topic means invisible`; `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-topics-006 no topic invisible`

### REQ-topics-007

Topics with the same name on different Brokers MUST be treated as the same topic.

- **Acceptance**: On two connected hosts, one agent each joins a topic under the same name, and the two see each other.
- **Status**: Implemented
- **E2E test**: `test/e2e/visibility_remote_test.go` `TestRemoteVisibility/REQ-topics-007 same name across brokers`

### REQ-topics-008

A topic that is not declared public MUST be not public.

- **Acceptance**: An agent joins a new topic without declaring it public, and the result of listing public topics on other Brokers does not contain it.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryPrivateByDefault`

### REQ-topics-009

The system MUST NOT reveal the name of a non-public topic to a Broker that has no member in that topic.

- **Acceptance**: On host A an agent joins the non-public topic `secret-x`, and on connected host B no agent has joined it; neither the return result of any tool on B nor B's log shows `secret-x`.
- **Status**: Implemented
- **E2E test**: `test/e2e/security_test.go` `TestPrivateTopicNamesStayHome/REQ-topics-009 private topic name`

### REQ-topics-010

When its Broker is public, an agent MUST be able to declare a topic public while joining it. The declaration may or may not carry a description.

- **Acceptance**: After an agent on a public Broker publicly joins a topic and gives a description, the result of listing public topics on connected other Brokers contains the name and the description; without a description, the result contains the name with an empty description.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestPublicTopicVisibleAcrossNetwork`; `test/e2e/journey_public_broker_test.go` `TestJourneyConnectPublicBroker/main`

### REQ-topics-011

A public topic's name and description MUST be visible to agents on every Broker in the connected network, not only the declarer's peers.

- **Acceptance**: A is connected to B and B to C, with no link between A and C; a public topic declared on A appears in C's result of listing public topics.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestPublicTopicVisibleAcrossNetwork`; `test/e2e/journey_public_broker_test.go` `TestJourneyConnectPublicBroker/main`

### REQ-topics-012

A public topic declaration MUST follow the same validity period and renewal rules as a card (`REQ-broker-discovery-007`, `REQ-broker-discovery-008`).

- **Acceptance**: The declarer goes offline and no longer renews; past the validity period, other Brokers' result of listing public topics does not contain that topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_expiry_test.go` `TestPublicTopicExpiresWithDeclarer`

### REQ-topics-013

An agent MUST be able to list the topics it has joined and the public topics the local Broker knows.

- **Acceptance**: The result distinguishes "joined" from "public but not joined", and each matches the actual situation.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestPublicTopicVisibleAcrossNetwork`; `test/e2e/journey_public_broker_test.go` `TestJourneyConnectPublicBroker/main`

### REQ-topics-014

A topic's roster MUST NOT be sent to any Broker except a connected peer that also has a member in that topic.

- **Acceptance**: On host A the agent named `api-worker` is in topic `t1`, and on connected host B no agent is in `t1`; neither the return result of any tool on B nor B's log shows `api-worker`. After an agent on B joins `t1`, this agent on A appears in its list.
- **Status**: Implemented
- **E2E test**: `test/e2e/security_test.go` `TestPrivateTopicNamesStayHome/REQ-topics-014 member list`; `test/e2e/security_test.go` `TestEchoedTopicDigestsRevealNothing/REQ-topics-014 echoed digests`

### REQ-topics-015

When auto-join is not turned off and the project configuration file of the session's workspace declares a topic list, an agent MUST automatically join every topic in the list after registration, unless its topics come from a [session entry](../../glossary.md) the Broker keeps.

- **Acceptance**: The project configuration file declares `t1` and `t2`; an agent started in this project, without any join operation, lists the topics it is in and the result is exactly `t1` and `t2`. A session started in this project leaves `t1` and ends; resumed with `claude --resume`, its agent is in `t2` and not in `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-015 project topics`

### REQ-topics-016

When auto-join is not turned off, the project configuration file declares no topic list, and the session's workspace is a git repository with an `origin` remote, an agent MUST automatically join the topic named after the normalized result of that remote address after registration, unless its topics come from a session entry the Broker keeps, or, for a Claude Code process that reports its session, reading that remote address had not answered when its session key started in its default topics (`REQ-topics-040`).

- **Acceptance**: An agent started in a repository whose `origin` is `https://github.com/org/repo`, without any join operation, is in exactly the topic `github.com/org/repo`. A session started in that repository leaves `github.com/org/repo` and ends; resumed with `claude --resume`, its agent is not in `github.com/org/repo`.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-016 origin topic`

### REQ-topics-017

Different spellings of one repository's address MUST normalize to the same topic name, in the form of the lowercase hostname followed by the repository path, with no protocol, user information, port or `.git` suffix.

- **Acceptance**: `git@github.com:org/repo.git`, `ssh://git@GitHub.com:22/org/repo.git` and `https://github.com/org/repo` all normalize to `github.com/org/repo`.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-017 spellings`

### REQ-topics-018

When the project configuration file declares no topic list and the workspace is not a git repository with an `origin` remote, the system MUST NOT auto-join the agent to any topic.

- **Acceptance**: An agent started in a non-git directory is in no topic and does not appear in any other agent's list.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-018 non-git`

### REQ-topics-019

An auto-joined topic MUST be not public.

- **Acceptance**: After an agent auto-joins the default topic, other Brokers' result of listing public topics does not contain it.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryPrivateByDefault`

### REQ-topics-020

After auto-join is turned off in the Broker configuration, an agent newly registered on that Broker MUST NOT auto-join any topic.

- **Acceptance**: After it is turned off, an agent started in a repository with `origin` is in no topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-020 broker auto_join off`

### REQ-topics-021

After auto-join is turned off in the project configuration file, an agent registered in that project MUST NOT auto-join any topic.

- **Acceptance**: With auto-join turned off in the project configuration file and the Broker configuration left on, an agent started in this project is in no topic, and an agent started in another project still auto-joins its default topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-021 project auto_join off`

### REQ-topics-022

When a Claude Code session's process ends, its agent's topic membership MUST disappear from every view. When that process reports its session, the Broker keeps the membership invisibly, without a public declaration and in memory only, as the session entry of the process's [session key](../../glossary.md) (`REQ-topics-042`, `REQ-topics-043`); when it reports none (`REQ-agent-messaging-151`), the Broker keeps nothing. After a Broker restart, an agent of the [MCP adapter](../../glossary.md) whose adapter reports no session for it is restored by its adapter once its MCP server process registers again. For a Claude Code process that reports its session, the restarted Broker keeps no session entry; an accepted registration of an MCP server process that brings back the topics of its session key from before the restart makes the Broker keep them as that key's session entry when it keeps none for that key yet, and the agent's topics then follow `REQ-topics-036` to `REQ-topics-041` and `REQ-topics-044`: with the session id unchanged, the Broker keeps the session entry of its session key and the agent is in that entry's topics; with the session id changed during the downtime, the agent is in the topics of the most recently updated session entry of another process with the new id when the Broker keeps one, else in those of the session key the process left; and a registration that brings nothing back, as from an MCP server process started during the downtime, gets the topics those requirements give when it registers, so that when it registers before the MCP server process that brings the topics back, the topics brought back later are ignored. A clear of the conversation during the downtime follows this requirement, not `REQ-agent-messaging-033`, whose unchanged membership covers a clear while the Broker runs.

- **Acceptance**: After an agent manually joins `t1`, end the session; restart a session in the same workspace and the new agent is in only the auto-joined topics, not `t1`. After restarting the Broker, an agent that had joined topics before the restart restores its original membership once its MCP server process registers again, both for a session whose registry record gives a session id and a start time and for one whose record gives no start time. The session joins `t1` and leaves its default topics; stop the Broker, clear the session's conversation, and start the Broker: once the MCP server process registers again the agent is in `t1` and not in its default topics. The session joins `t1` and leaves its default topics; stop the Broker, start a subagent's MCP server process in the session, and start a Broker built with the `peers_testenv` tag whose injection point holds back each registration that brings topics back until the test releases it, so that this process registers before the session's own MCP server process; once it has registered, release the registration held back: once the session's own MCP server process has registered too, the agent is in its default topics and not in `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_lifecycle_test.go` `TestLocalSessionChanges/REQ-topics-022 membership ends with session and returns after broker restart`, `TestLocalSessionChanges/REQ-topics-022 clear during broker downtime`; `test/e2e/session_continuation_test.go` `TestLocalSessionRestartMemoryOrder`

### REQ-topics-023

When its Broker is not public, a call declaring a topic public MUST fail and state that the Broker must first be set public, and the agent MUST NOT join that topic because of this call.

- **Acceptance**: An agent on a non-public Broker joins a topic publicly and the call returns an error; the agent's topics are unchanged, and other Brokers' result of listing public topics does not contain that topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestPublicTopicRejectedOnPrivateBroker`

### REQ-topics-024

After a Broker changes from public to not public, its previous public topic declarations MUST disappear from the result of listing public topics on every Broker in the connected network.

- **Acceptance**: A is connected to B and B to C, with no link between A and C; an agent on A joins `infra-help` publicly and C's result of listing public topics contains it; after A changes to not public, while this agent is still in `infra-help`, C's result of listing public topics no longer contains `infra-help`.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestPublicTopicGoneWhenBrokerPrivate`

### REQ-topics-025

When a Broker no longer has any agent that joined a topic publicly, the Broker's public declaration of that topic MUST disappear from other Brokers' result of listing public topics in the connected network.

- **Acceptance**: A is connected to B, only one agent on A joined `infra-help` publicly, and no other Broker in the network declares it; after this agent leaves `infra-help`, B's result of listing public topics no longer contains it; after it publicly joins again it reappears, and after ending this agent's session it disappears again.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestPublicTopicFollowsLastMember`

### REQ-topics-026

When joining a topic without a name, an agent MUST join its session's default topic.

- **Acceptance**: An agent started in a repository whose `origin` is `https://github.com/org/repo` first leaves `github.com/org/repo` by name and then joins without a name; listing the topics it is in contains `github.com/org/repo`; when the project configuration file declares `t1` and `t2`, joining without a name makes the result contain both. When the session has no default topic, the call returns an error stating that the session has no default topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-026 join default without name` and `TestLocalTopics/REQ-topics-026 join default with broker auto_join off`

### REQ-topics-027

When leaving a topic without a name, an agent MUST leave its session's default topic. Afterward an agent whose adapter reports no session for it (`REQ-agent-messaging-151`) MUST NOT automatically rejoin it within this session, and an agent whose topics are kept, copied or brought back from the leaving agent's session entry MUST NOT automatically join it. A Claude Code process that reports its session joins its default topic automatically only when its session key starts in its default topics (`REQ-topics-040`); after a Broker restart this includes a session key whose first accepted registration brings back nothing, as from a subagent's MCP server process that registers before the session's own MCP server process, when no other session entry gives it topics (`REQ-topics-022`).

- **Acceptance**: An agent started in a repository whose `origin` is `https://github.com/org/repo` leaves without a name; listing the topics it is in does not contain `github.com/org/repo`; after restarting the Broker, once the MCP server process registers again it still does not; open a new session in the same workspace, and the new agent's topics contain `github.com/org/repo`. End the leaving session and resume it with `claude --resume` within 7 days: its agent is not in `github.com/org/repo`. End it, restart the Broker and resume it with `claude --resume`: its agent is in `github.com/org/repo`. After the leave the agent joins `t1`; stop the Broker, start a subagent's MCP server process in the session, and start a Broker built with the `peers_testenv` tag whose injection point holds back each registration that brings topics back until the test releases it, so that this process registers before the session's own MCP server process; once it has registered, release the registration held back: once the session's own MCP server process has registered too, the agent is in `github.com/org/repo` again and not in `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_local_test.go` `TestLocalTopics/REQ-topics-027 leave default without name`; `test/e2e/session_continuation_test.go` `TestLocalSessionRestartMemoryOrder`; the leave that runs before the first run's automatic join is covered by the unit test `TestAutoJoinSkipsADefaultTopicLeftFirst` in `internal/chat/engine_test.go`

### REQ-topics-028

The number of topics with local members, the number of local members in each topic, and the number of topic changes one account makes in a short time MUST all have caps; when a cap is reached the system MUST reject the call that exceeds it, state to try again later, and not change membership. A system Broker MUST also break down the local topic budget by account, so that one account cannot take up every topic.

- **Acceptance**: When the host already has 512 topics with members, joining the 513th topic fails and states that the limit has been reached; when a topic already has 4096 local members, joining one more agent fails; on a system Broker, when one account already has 128 topics with members, that account joining another new topic fails, while an agent already in one of the account's topics joining again still succeeds; after one account changes topics more than 64 times in a row, the call fails and states to try again later, membership is unchanged, and after waiting one second, 4 more changes succeed; another account's changes are unaffected.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_limits_test.go` `TestTopicChangeLimits` covers the rate limit on one account's topic changes, membership unchanged after a rejection, and recovery after waiting; the number of local topics, the number of local members per topic and the per-account cap of a system Broker are covered by the unit tests `TestJoinTopicCountLimit` and `TestJoinMemberLimit` in `internal/topic/local_test.go`, `TestLinkStaysUpSharingTopicsToLimit` in `internal/topic/state_test.go`, `TestJoinTopicQuotaExceeded`, `TestJoinTopicPerAccountLimit` and `TestUserBrokerHasNoPerAccountLimit` in `internal/broker/topics_rpc_test.go`, and `TestJoinTopicRateLimited` and `TestLeaveTopicRateLimited` in `internal/broker/topicratelimit_test.go`

### REQ-topics-029

A roster sent by any peer MUST NOT make the entries this Broker keeps for that peer grow without bound; a member entry whose name or previous name exceeds the length cap MUST NOT be stored.

- **Acceptance**: A paired peer sends several roster frames in a row under the same shared topic, accumulating more than 4096 new members; this Broker keeps no more than 4096 members for that peer, and an entry with a 129-byte name appears in no result; when five shared topics each have 4096 members, the fifth topic's roster is dropped as a whole frame, and the entries kept for that peer total no more than 16384; when the peer then sends one recognizable member, that member is visible, the link is still connected, and the Broker log records that the roster frame and member entries were dropped.
- **Status**: Implemented
- **E2E test**: `test/e2e/topics_limits_test.go` `TestTopicRosterBounds` covers the cap on a peer's bulk roster, the dropping of a 129-byte name, and the link staying connected after a rejection; the exact boundary of the cumulative count is covered by the unit tests `TestRosterDeltaCumulativeLimit`, `TestRosterMemberNameLength` and `TestPeerRosterCumulativeLimit` in `internal/topic/registry_test.go`

### REQ-topics-030

A public topic declaration with a nonconforming name or description MUST NOT appear in the result of listing public topics.

- **Acceptance**: Accept over a link a public topic declaration with a 60 KiB description, a declaration whose name contains a newline, and a declaration whose name is 300 bytes; the result of listing public topics does not contain them, and all three records are still forwarded to the next Broker connected to the receiver.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryPublicTopicReceiveLimits/REQ-topics-030 malformed declarations are not listed`; unit tests `TestPublicTopicsSkipsInvalidDeclarations` in `internal/directory/views_test.go` and `TestValidPublicTopicName` in `internal/directory/validate_test.go`

### REQ-topics-031

For a public topic with the same name, the description MUST be taken first from this Broker's declaration, then from a peer's declaration, and the result MUST give which Broker the description came from and the number of valid declarations of that name; a distant other publisher cannot replace the description given by this Broker or a peer by setting the version number to the maximum value.

- **Acceptance**: This Broker declares `x` (description A, version 1) and another non-peer publisher declares `x` (description B, version `math.MaxUint64`); the result of listing public topics gives description A, the publisher as this Broker, and a declaration count of 2; when a peer and a non-peer both declare the same-named topic, it gives the peer's description with the publisher as that peer; when only a non-peer declares it, it still takes the declaration with the highest version number.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_hostile_test.go` `TestDirectoryPublicTopicReceiveLimits/REQ-topics-031 peer description over a maximum version`; unit tests `TestPublicTopicsPrefersSelfAndPeerDescriptions` in `internal/directory/views_test.go` and `TestListTopicsReportsPublisher` in `internal/broker/topics_rpc_test.go`

### REQ-topics-032

When an adapter other than the MCP adapter that has a working directory creates an agent, that agent's default topic MUST be determined from that working directory and auto-joined by the rules that `REQ-topics-015` to `REQ-topics-021` apply to a session's workspace. For a [chat session](../../glossary.md) this happens once, when the session is created: the default topic is stored with the session (`REQ-human-channel-027`), and resuming the session determines and joins nothing (`REQ-human-channel-023`).

- **Acceptance**: Create a chat session with `peers chat new alice` in a repository whose `origin` is `https://github.com/org/repo` and whose project configuration file declares no topic list: without any join operation its agent is in exactly `github.com/org/repo`. With the project configuration file declaring `t1` and `t2`, a new chat session's agent is in exactly `t1` and `t2`. With auto-join turned off in the Broker configuration, and separately in the project configuration file, a new chat session's agent is in no topic.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-topics-032 default topic at creation`

### REQ-topics-033

An agent whose adapter has no working directory MUST have no default topic.

- **Acceptance**: A test adapter registers an agent without a working directory, with auto-join on in the Broker configuration: after registration the agent is in no topic, and joining a topic without a name returns the error stating that there is no default topic (`REQ-topics-026`).
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_registration_test.go` `TestAdapterRegistration/REQ-topics-033 no default topic`; `test/conformance/session_bound_test.go` `TestConformanceSession`

### REQ-topics-034

After a Broker restart, an agent held by an adapter other than the MCP adapter, where that adapter kept running across the restart, MUST be in the topics it was in before the restart once its adapter registers it again, except an SDK program's agent registered with its session (`REQ-sdk-022`) whose session id changed while it was not registered, whose topics `REQ-sdk-009` gives.

- **Acceptance**: A running chat session `alice`, created in a repository whose `origin` is `https://github.com/org/repo`, joins `t1` and `t2` and leaves `github.com/org/repo`. Restart the Broker while `peers chat` keeps running: once it has registered `alice` again, listing the topics `alice` is in gives exactly `t1` and `t2`.
- **Status**: Implemented
- **E2E test**: `test/e2e/chat_test.go` `TestChatTopicsAndLineMode/REQ-topics-034 broker restart`, `test/e2e/adapter_registration_test.go` `TestAdapterTopicsAfterBrokerRestart`

### REQ-topics-035

When the link with a reconnecting peer is established again, that peer's agents that left a shared topic or ended while the link was down MUST disappear from this Broker's lists, and its agents that joined a shared topic meanwhile MUST appear, without user action.

- **Acceptance**: Set `link.reconnect_grace` to 60 seconds. a1 on A shares topic `t1` with b1 on B. Cut the path between A and B; while it is cut, b1 leaves `t1` and b2 on B joins `t1`. Restore the path within 30 seconds: a1's list no longer contains b1 and contains b2.
- **Status**: Implemented
- **E2E test**: `test/e2e/reachability_send_test.go` `TestReachabilitySends/REQ-topics-035 changes while reconnecting`

### REQ-topics-036

When a process registers a session-bound agent with a session key the Broker keeps no session entry for, its registration brings back no [session value](../../glossary.md) of that key (`REQ-topics-022`, `REQ-topics-045`), its adapter reports no session the process continues (`REQ-topics-037`), and the Broker keeps a session entry of another process with the key's session id, as after `claude --resume` or `claude --continue`, or when an SDK program registers an agent with the session id of a session another process ran (`REQ-sdk-022`), its agent MUST be in the topics of the most recently updated such entry, each public or not as in that entry, a public one with that entry's description.

- **Acceptance**: On a public Broker, session A joins `t1`, joins `t2` publicly with a description, leaves its default topic and ends; resumed with `claude --resume` in a new process, an observer sees it sharing `t1` and `t2`, the result of listing public topics shows `t2` with that description, and it is not in the default topic. Session A, in `t1`, runs in process P1; resumed with `claude --resume` in P2, which starts in `t1`, P2 joins `t3` and ends; then P1 ends; resumed again in P3: P3 shares `t1` and `t3`, the topics P2 had, although P1 ended last. Session A joins `t1` and ends; an SDK program registers an agent with its session, giving its own process and A's session id: an observer sees the agent sharing `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-036 resume copies the original session entry`; `test/conformance/session_bound_test.go` `TestConformanceSession`

### REQ-topics-037

When a process registers a session-bound agent with a session key the Broker keeps no session entry for, its registration brings back no session value of that key, its adapter reports the session the process continues, and the Broker keeps a session entry with that session's id, its agent MUST be in the topics of the most recently updated session entry with that id. The MCP adapter of the Claude Code agent type reports the session a process continues only when, within the reads `REQ-agent-messaging-149` allows, it finds a single line by which Claude Code records in a transcript a move to a background session that continues as the process's session id.

- **Acceptance**: Session A is in `t1`; the test writes the line by which Claude Code records the move in A's transcript and starts the background session's registry record: the new agent shares `t1`. The same with the line naming a session id the Broker keeps no session entry for: the new agent is in its default topic only (`REQ-topics-040`).
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-037 background move copies original session`

### REQ-topics-038

When the process of a session-bound agent changes its session id in process to a session key the Broker keeps no session entry for, its report brings back no session value of that key, and the Broker keeps a session entry of another process with the new id, as for an in-process `/resume` of another conversation or an SDK program's report of the new session id while its agent is registered, its agent MUST be in exactly the topics of the most recently updated such entry: it MUST NOT stay in a topic of the session key it left that this entry lacks, and it MUST stay a member, without leaving and joining again, of a topic both have.

- **Acceptance**: Session X joins `t1` and ends; session A, in `t2`, resumes X in process: A shares `t1` and is not in `t2`. Session X joins `t1` and `t3` and ends; session A, in `t2` and `t3`, resumes X in process: A shares `t1` and `t3` and is not in `t2`, and a unit test of the Broker with the same steps finds that the change neither removes A from `t3` nor adds it again. Session X joins `t1` and ends; an SDK program's agent registered with its session, in `t2`, reports X's session id while registered, its stream not cut: once the program is given the session value of its new session key, the agent shares `t1` and is not in `t2`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-038 in-process resume of another conversation`; `test/conformance/session_bound_test.go` `TestConformanceSession`; the unit test of the Broker is `TestSessionKeyChangeInProcessResumeOfEndedSession` in `internal/broker/sessionevents_test.go`

### REQ-topics-039

When the process of a session-bound agent changes its session id in process to a session key the Broker keeps no session entry for, its report brings back no session value of that key, and the Broker keeps no session entry with the new id, as for `/clear`, an in-process `/resume` of a conversation the Broker keeps nothing for, or an SDK program's report of a fresh session id while its agent is registered, its agent MUST stay in the topics of the session key it left.

- **Acceptance**: Session A, in `t1`, changes to a fresh session id: A still shares `t1`. Session A, in `t1`, changes to the session id of an ended process's session entry in `t2`: A shares `t2` and is not in `t1` (`REQ-topics-038`). Session X joins `t2` and ends; session A then joins `t1`, so that A's topics last changed after X's; A resumes X in process, sharing `t2` (`REQ-topics-038`), and then changes to a fresh session id: A shares `t2` and is not in `t1`, the topics of the session key it left last, although the topics of the session key it left before changed later. An SDK program's agent registered with its session, in `t1`, reports a fresh session id while registered: once the program is given the session value of its new session key, the agent still shares `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-039 in-process session id changes`; `test/conformance/session_bound_test.go` `TestConformanceSession`

### REQ-topics-040

A session-bound agent whose process registers it with a session key the Broker keeps no session entry for, and whose registration brings back no session value of that key, MUST start in its default topics, joined as `REQ-topics-015` to `REQ-topics-021` require, when the Broker keeps none of these: when its adapter reports the session the process continues (`REQ-topics-037`), a session entry with that session's id; when it reports none, as after a move to a background session whose transcript line the adapter does not find, a session entry of another process with the key's session id; and a session entry of a session key the same process has left. An SDK program's agent, whose adapter has no working directory, has no default topic (`REQ-topics-033`) and starts in no topic.

- **Acceptance**: Session A is in `t1`; `/fork` of A: the fork is in the default topic only, and A still shares `t1`. A background session whose recorded move names a session id the Broker keeps no session entry for: the default topic only. A background session whose recorded move names A's id but lies outside the last 4 KiB of A's transcript: the default topic only. A background session whose recorded move names A's id while 32 other transcripts were modified after A's within the last 60 seconds: the default topic only; with 31 others it shares `t1`. A background session whose recorded move names A's id in the last line of A's transcript, a line without a terminating newline: the default topic only. Session Z joins `t2` and ends; a background session whose move A's transcript records in two lines, the first naming A's id and the second Z's: the default topic only, in neither `t1` nor `t2`. For contrast, a background session whose recorded move names A's id shares `t1` (`REQ-topics-037`). An SDK program whose working directory is in a repository whose `origin` is `https://github.com/org/repo`, against a Broker with auto-join on, registers an agent with its session, giving its own process and a fresh session id: the agent is in no topic, and joining or leaving without a name fails locally as `REQ-sdk-008` requires.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-040 default topics when the key starts new`; `test/conformance/session_bound_test.go` `TestConformanceSession`

### REQ-topics-041

A process of a session-bound agent whose process id equals that of the process of a session entry the Broker keeps, but whose start time, as its adapter reports it, differs MUST be treated as another process: its agent MUST NOT take that entry's topics as the same process's, and takes topics only as `REQ-topics-036` and `REQ-topics-037` provide, or as a session value of its own session key its registration brings back (`REQ-topics-022`, `REQ-topics-045`), else starts in its default topics (`REQ-topics-040`).

- **Acceptance**: Process P, in `t1`, ends. A session registry record with P's process id, another start time and a fresh session id registers in the default topic only. A record with P's process id, another start time and P's session id shares `t1`, as `REQ-topics-036` provides. An SDK program registers an agent with its session, giving process id P, start time T and session id S, joins `t1` and closes the agent; an agent it registers with P, another start time and a fresh session id is in no topic; for contrast, one it registers with P, T and a fresh session id shares `t1`.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-041 reused process id is another process`; `test/conformance/session_bound_test.go` `TestConformanceSession`

### REQ-topics-042

The Broker MUST forget a session entry no agent holds 7 days after the entry ended: when the last agent holding its session key ended or left it, or, for an entry a registration brought back (`REQ-topics-045`) and no agent has held since, when the Broker took it.

- **Acceptance**: A unit test of the Broker with an injected clock, a session in `t1` that has left its default topic and whose process ends: resumed 7 days less 1 second after its process ended, it is in `t1` and not in the default topic; resumed 7 days, or 7 days and 1 second, after its process ended, it is in the default topic only. A session in `t1` whose topics last changed 8 days before a Broker restart, and whose process changes its session id during the restart's downtime, so that its MCP server process brings back the topics of the session key it left: resumed 7 days less 1 second after the Broker took them, it is in `t1`; resumed 7 days after the Broker took them, it is in the default topic only.
- **Status**: Implemented
- **E2E test**: Not applicable: session-entry expiry is verified in unit tests with an injected clock, independent of real time; covered by `TestSessionEntryExpiresSevenDaysAfterItEnded` in `internal/broker/registeragent_test.go`

### REQ-topics-043

When the session entries no agent holds would exceed the cap on their number for one user id, each user id counted on its own even when it has no account on the host, the cap on their number in the Broker, or the cap on the topic memberships they hold in the Broker, the Broker MUST forget the entry that ended first, among that user id's entries for the cap on one user id and among all entries for the other caps, an entry's end being dated as `REQ-topics-042` dates it, until every cap holds.

- **Acceptance**: A unit test of the Broker, one case per cap, with that cap lowered to 2, counted in entries or in topic memberships as the cap counts, and the other caps at their values: three session keys of different processes and session ids each join one topic, the first joining last, so that its topics changed after those of the second and the third, and are then left in turn, first to third, at the same instant of the injected clock; a later registration of the first that brings back no session value takes no topic from its entry, while registrations of the second and the third are in their topics again. For the cap on one user id lowered to 2 after a Broker restart: two session keys, each in one topic, are left in turn; then a registration whose session id changed during the downtime brings back the session value of the session key its process left, a value whose topics last changed before those of the other two, so that the Broker keeps that value as the entry of a key no agent holds, dated from when it took it; a later registration of the first key left that brings back no session value takes no topic from its entry, and a registration of another process with the brought-back key's session id that brings back nothing is in that value's topic (`REQ-topics-036`). For the cap on one user id, two user ids that have no account each keep two entries, and a third entry of one of them forgets none of the other's.
- **Status**: Implemented
- **E2E test**: Not applicable: ended session-entry caps and eviction are verified in unit tests with an injected clock, independent of real time; covered by `TestSessionEntryCapsForgetTheEntryEndedFirst` in `internal/broker/registeragent_test.go`

### REQ-topics-044

When the process of a session-bound agent changes back to a session key it left and the Broker still keeps that key's session entry, as for an in-process `/resume` back to a conversation the process ran or an SDK program's report of a session id its agent reported before, its agent MUST be in exactly the topics that key had when the process left it: it MUST NOT stay in a topic of the session key it leaves that the returning key lacks, and it MUST stay a member, without leaving and joining again, of a topic both have.

- **Acceptance**: Session A is in `t1`; `/clear`; A joins `t2`; an in-process `/resume` back to the original session id: A shares `t1` and is not in `t2`. Session A is in `t1` and `t3`; `/clear`; A leaves `t1`; an in-process `/resume` back to the original session id: A shares `t1` and `t3`, and a unit test of the Broker with the same steps finds that the change neither removes A from `t3` nor adds it again.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_continuation_test.go` `TestLocalSessionContinuation/REQ-topics-044 resume back to a held key`; the unit test of the Broker with the same steps is `TestSessionKeyChangeReturnToHeldKeyAfterLeavingTopic` in `internal/broker/sessionevents_test.go`; `TestSessionKeyChangeKeepsSharedTopic` in `internal/broker/sessionevents_test.go` covers shared topics on a copy and a return

### REQ-topics-045

When an accepted registration of a session-bound agent brings back the session value of a session key the Broker keeps no session entry for, whether the Broker restarted (`REQ-topics-022`), forgot the entry 7 days after it ended (`REQ-topics-042`) or forgot it for a cap (`REQ-topics-043`), the Broker MUST keep that value as the key's session entry, so that a registration with that session key is in the value's topics, and MUST NOT give the key topics by `REQ-topics-036` to `REQ-topics-041`.

- **Acceptance**: A unit test of the Broker with an injected clock. A session-bound agent in `t1` that has left its default topic ends its registration, and the test keeps the last session value the Broker sent it. 7 days after the registration ended, a registration with the same session key that brings back that value is in `t1` and not in the default topic; in the same steps with a registration that brings back nothing in its place, it is in the default topic only. With the cap on one user id lowered to 1, the agent's entry is forgotten when another session key of the same user id is left, and a registration of the first session key that brings back its value is in `t1`. While an agent of another process registered with the same session id is in `t2`, 7 days after the registration ended a registration of the first session key that brings back its value is in `t1` and not in `t2`.
- **Status**: Implemented
- **E2E test**: Not applicable: restoring a session key from its memory is verified in unit tests with an injected clock, independent of real time; covered by `TestSessionMemoryRestoresAKeyWithoutEntry` in `internal/broker/registeragent_test.go`

## Data Requirements

A Broker keeps topic membership only in memory and does not write it to disk. The topics of a session key a session-bound agent's process has left, a Claude Code session's or an SDK program's, are kept invisibly in that memory, as the [session entry](../../glossary.md) of that key, for 7 days after it was left and within the caps on such entries, and are lost when the Broker restarts unless a registration brings them back (`REQ-topics-022`, `REQ-topics-042`, `REQ-topics-043`, `REQ-topics-045`); a chat session stores its own default topic and topic membership with the session (`REQ-human-channel-023`). A project's topic declarations are kept in the project configuration file and managed with the repository.

## Assumptions and Dependencies

- The confidentiality of a non-public topic is limited to its name being hard to guess. A peer can have its own agent join under a guessed name and thereby learn whether this Broker has a member in that topic.
- The default topic's name is decided by the repository address, and anyone who can access the same repository can derive it.
